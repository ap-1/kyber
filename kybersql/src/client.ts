// The connection to Postgres: kybersql sends every statement through postgres.js 4.1, which owns the
// sockets, TLS, authentication, the pool, pipelining and the protocol. What kybersql keeps is how a
// live query goes in and how its rows come out.
//
// Every parameter is text the server reads as whatever the statement makes it. Each is declared
// `unknown` (oid 705), which the server resolves as it would an undeclared parameter, and which
// postgres.js sends as the text it is given. Left undeclared, postgres.js would describe the
// statement first and write each value for the type the server named.
//
// A `Link` is a postgres.js client and what kybersql needs of it: the pool, a way to open a
// connection of its own (the live queries' listener) and an end.
import { translate } from "./errors.ts";

/** A column of a result. */
export interface Field {
  name: string;
  /** The oid of the table the column comes from, or 0. */
  table: number;
  /** The column's attribute number in that table, or 0. */
  column: number;
  /** The oid of the column's type. */
  type: number;
}

/** What a statement returned: its columns, its rows, its command tag and how many rows it touched. */
export interface Result<Row = (string | null)[]> {
  fields: Field[];
  rows: Row[];
  command: string;
  count: number | null;
}

/** The query postgres.js returns: a promise of its rows, read as objects or as arrays of values, by the parsers it is given. */
export interface PgQuery extends Promise<PgRows> {
  values(): PgQuery;
  parsers(parsers: Parsers): PgQuery;
  cancel(): Promise<void>;
}
/** A column as `.parsers()` gives it, with the parser its client would read it with. */
interface PgColumn {
  name: string;
  type: number;
  parser: ((text: string) => unknown) | null;
}
/** The parser of each of a statement's columns: null keeps the server's text. */
export type Parsers = (column: PgColumn) => ((text: string) => unknown) | null;
type PgRows = unknown[][] & { columns?: { name: string; table: number; number: number; type: number }[]; command: string; count: number | null };

/** What kybersql calls on a postgres.js client, a reserved connection or a transaction. */
export interface PgHandle {
  unsafe(text: string, args?: unknown[], options?: { prepare?: boolean; simple?: boolean }): PgQuery;
  typed(value: unknown, type: number): unknown;
  /** Sends queries in one round trip with one Sync: outside a transaction, one implicit transaction. */
  batch(queries: PgQuery[]): Promise<unknown>;
}

/** A postgres.js client: the pool, plus what kybersql calls on the pool alone. */
export interface PgClient extends PgHandle {
  reserve(): Promise<PgHandle & { release(): void }>;
  begin<T>(mode: string, fn: (tx: PgHandle) => Promise<T>): Promise<T>;
  end(options?: { timeout?: number | null }): Promise<void>;
  readonly parameters: Record<string, string>;
  /** The pool's queue: how many statements and reservations wait for a connection. */
  readonly stats: { readonly waiting: number };
}

/** The type postgres.js declares each parameter as, so that the server resolves it, and sends as it is. */
export const UNKNOWN = 705;

/**
 * Runs an internal statement unnamed. The server resolves each parameter's type and returns every column as text.
 * `named` prepares it once on its connection where the client prepares statements, for one kybersql sends over and over
 * on the same connections (the listener's read at every delivery, an await's): each later run is a Bind and an Execute,
 * with no parse, analysis, plan or description of its columns. postgres.js names it only where the client's `prepare`
 * allows, and `prepare: false` is the setting for a pooler that cannot keep a statement. Its parameters are kyber's own
 * functions' arguments, which no migration of the caller's tables retypes as it can a caller's write's: it is a read in
 * `prepareWrites`'s sense, as is any statement that calls a function.
 *
 * A named statement can stop fitting its connection, and the server refuses it at Bind, before it runs: it has no such
 * statement (26000), after a DISCARD ALL or DEALLOCATE ALL on the session, or a pooler that gave the connection another
 * backend; or a function it calls now returns another row type (0A000, from RevalidateCachedQuery), after kyber was
 * updated, or dropped and created again. postgres.js prepares it again and reruns it itself where it can (nothing else in
 * flight on the connection, outside a transaction). Where it cannot, it reports the error, and so it does where it
 * describes the statement again and finds the same column types, keeping the refused statement, which the server would
 * then refuse at every run on that connection. Either way the statement runs again here, once, unnamed, which no cached
 * plan can refuse, and since the refusal came before it ran, it runs once in all. A refused plan also has its text named
 * afresh from then on, with a comment that counts the refusals, so that no connection uses the refused statement again;
 * after a 26000 postgres.js has dropped the statement, and prepares it at the next run.
 */
export function execute(h: PgHandle, statement: string, params: readonly (string | null)[], shared = false, named = false): Promise<Result> {
  const refusal = refuse(statement, shared);
  if (refusal) return Promise.reject(refusal);
  const refused = named ? refusals.get(statement) : undefined;
  const args = new Array<unknown>(params.length);
  for (let i = 0; i < params.length; i++) args[i] = h.typed(params[i], UNKNOWN);
  let q: PgQuery;
  try {
    q = h.unsafe(refused ? `${statement}\n-- ${refused}` : statement, args, named ? NAMED : UNNAMED).values().parsers(asText);
  } catch (e) {
    return Promise.reject(translate(e));
  }
  if (!named) return q.then(result<(string | null)[]>, rethrow);
  return q.then(result<(string | null)[]>, (e: unknown) => {
    const { code, routine, where } = e as { code?: string; routine?: string; where?: string };
    // An error with a `where` came from a statement nested in this one, which may have run for a while: it stands.
    if (where || !(code === "26000" || (code === "0A000" && routine === "RevalidateCachedQuery"))) return rethrow(e);
    // Counted once for each text refused: the runs already in flight under it may be refused too.
    if (code === "0A000" && refusals.get(statement) === refused) refusals.set(statement, (refused ?? 0) + 1);
    return execute(h, statement, params, shared);
  });
}

/** How many times the server refused a plan of each text `execute` names: a few internal statements, each refused once per catalog change at most. */
const refusals = new Map<string, number>();

/** An identity a statement runs as: a role, and settings, as `set_config`'s names and values, the role first; the statement that sets them, and its parameters. */
export interface As {
  readonly names: readonly string[];
  readonly values: readonly string[];
  readonly text: string;
  readonly params: readonly (string | null)[];
  /** The statement that sets them on a lane (lanes.ts): it runs only where the session holds the token of the reset sent just before it, its last parameter after `params`. */
  readonly marked: string;
  /** Told of each statement that sets them, once it is sent with the statement it is for. */
  readonly sent?: (set: Promise<unknown>) => void;
}

/** An identity of these names and values: one `set_config` each, local to the transaction it runs in, in one statement. */
export function as(names: readonly string[], values: readonly string[]): As {
  const params: string[] = [];
  const sets = names.map((n, i) => {
    params.push(n, values[i]!);
    return `set_config($${2 * i + 1}, $${2 * i + 2}, true)`;
  });
  const text = `select ${sets.join(", ")}`;
  return { names, values, text, params, marked: `${text} where case when current_setting('${RESET_TOKEN}', true) = $${params.length + 1} then true else current_setting('${NOT_RESET}')::boolean end` };
}

/**
 * What puts a session back as it started, after an identity's transaction has ended, so that what
 * the transaction's COMMIT runs (a deferred trigger, the rest of a WITH HOLD cursor's query) still
 * runs as the identity. One message, in the order that lets the rest run as the connection's own
 * role: RESET SESSION AUTHORIZATION, the role too; RESET ALL, every setting to its value at the
 * connection's start, its startup options and kybersql's DateStyle among them, a custom name to
 * empty; then the session's cursors, notifications, advisory locks, temporary tables, sequences'
 * last values (currval, lastval), and its prepared statements made in SQL, by name, which leaves
 * postgres.js's own, made in the protocol.
 */
export const SESSION_RESET = [
  "reset session authorization",
  "reset all",
  "close all",
  "unlisten *",
  "select pg_advisory_unlock_all()",
  "discard temp",
  "discard sequences",
  "do $kybersql$ declare n text; begin for n in select name from pg_prepared_statements where from_sql loop execute format('deallocate %I', n); end loop; end $kybersql$",
].join("; ");

/**
 * The setting a lane's reset (lanes.ts) leaves its token in, last. A session's setting is undone with the transaction that set it, so the token is there only once everything before it in the reset has run and committed: a reset that failed part way, or was cancelled at any point, leaves the token of the one before.
 */
const RESET_TOKEN = "kybersql.lane_reset";
/** The setting As.marked reads where the token is not the one it expects, which nothing defines: its error is the refusal. */
const NOT_RESET = "kybersql.session_not_reset";

/** SESSION_RESET, then `token`, which the statement sent behind it expects. */
export function laneReset(token: string): string {
  return `${SESSION_RESET}; select set_config('${RESET_TOKEN}', '${token}', false)`;
}

/** The token the first statement on a lane expects. */
export function laneStart(token: string): string {
  return `select set_config('${RESET_TOKEN}', '${token}', false)`;
}

/** Refused where the session does not hold `token`: the lane's last reset did not take. */
export function laneCheck(token: string): string {
  return `select case when current_setting('${RESET_TOKEN}', true) = '${token}' then true else current_setting('${NOT_RESET}')::boolean end`;
}

/** Whether an error is As.marked's refusal: the session it was sent on was not put back. */
export function notReset(e: unknown): boolean {
  const { code, message } = e as { code?: unknown; message?: unknown };
  return code === "42704" && typeof message === "string" && message.includes(`"${NOT_RESET}"`);
}

/** A statement's signal, and the cancel request its abort sent, which no later statement on the connection must meet: its connection is closed, not given back. */
export interface Cancel {
  readonly signal: AbortSignal;
  request?: Promise<void>;
}

export const UNNAMED = { prepare: false, simple: false };
/** Named where the client prepares: postgres.js names a statement only where both the client and the statement allow it. */
const NAMED = { prepare: true, simple: false };

/**
 * Runs a transaction's own statement (BEGIN, COMMIT, ROLLBACK, which take no parameters and return
 * no rows) as one simple Query message, as postgres.js runs its own: one message where an unnamed
 * statement takes five, and none of a statement's reading. Resolves the server's command tag, which
 * for a COMMIT of a failed transaction is ROLLBACK.
 */
export function control(h: PgHandle, statement: string): Promise<string> {
  let q: PgQuery;
  try {
    q = h.unsafe(statement, [], { simple: true });
  } catch (e) {
    return Promise.reject(translate(e));
  }
  return q.then(commandOf, rethrow);
}

const commandOf = (r: PgRows): string => r.command;

/** postgres.js's Result as a plain array of its rows. Read its accessors first: a large one becomes that array. */
function plain(r: PgRows): unknown[][] {
  const n = r.length;
  if (n <= COPIED) {
    // A few rows are copied into a plain array, which costs less than changing the result's prototype.
    const rows = new Array<unknown[]>(n);
    for (let i = 0; i < n; i++) rows[i] = r[i]!;
    return rows;
  }
  // postgres.js's Result is an Array subclass whose fields are private: given Array's prototype,
  // it is the plain array of rows kybersql returns, without a copy (a copy of 25,000 rows through
  // its species took an eighth of a read).
  Object.setPrototypeOf(r, Array.prototype);
  return r;
}

/** The most rows `result` copies rather than reusing postgres.js's array: below it a copy is cheaper (about 40 against 170 ns at ten rows). */
const COPIED = 32;

/** Every column as the server's text. */
export const asText: Parsers = () => null;

/** A typed query's columns: their parsers, one function for the query, so that postgres.js reuses the reader it compiled for them. */
export interface Typed {
  readonly parsers: Parsers;
}

/** Why a statement is refused before it is sent, if it is: COPY FROM STDIN, or a BEGIN on the shared pool. */
export function refuse(statement: string, shared: boolean): Error | undefined {
  const word = leadingWord(statement);
  if (word === "copy") return /\bfrom\s+stdin\b/i.test(bare(statement)) ? new TypeError(COPY_REFUSED) : undefined;
  if (shared && beginsTransaction(statement))
    return Object.assign(new Error("A transaction begins with db.transaction(), not a BEGIN on the shared pool, whose connection other statements share"), { code: "UNSAFE_TRANSACTION" });
  return undefined;
}

/** Whether a statement begins a transaction: BEGIN, or START TRANSACTION. */
export function beginsTransaction(statement: string): boolean {
  const word = leadingWord(statement);
  return word === "begin" || (word === "start" && /^[\s;]*start\s+transaction\b/i.test(bare(statement)));
}

/** A text's statements, split at each semicolon outside literals, quoted identifiers, comments and dollar quotes, with the empty ones left out. */
export function statementsIn(text: string): string[] {
  const out: string[] = [];
  let from = 0;
  let i = 0;
  while (i < text.length) {
    const c = text.charCodeAt(i);
    if (c === 45 && text.charCodeAt(i + 1) === 45) {
      const end = lineEnd(text, i);
      i = end < 0 ? text.length : end;
    } else if (c === 47 && text.charCodeAt(i + 1) === 42) i = pastComment(text, i);
    else if (c === 39) i = pastQuote(text, i, "'", escapeString(text, i));
    else if (c === 34) i = pastQuote(text, i, '"', false);
    else if (c === 36 && !(i > 0 && isWordChar(text.charCodeAt(i - 1)))) i = pastDollar(text, i);
    else if (c === 59) {
      out.push(text.slice(from, i));
      from = ++i;
    } else i++;
  }
  out.push(text.slice(from));
  return out.filter((s) => bare(s).trim() !== "");
}

/** Whether a statement would end the transaction it is sent in, as COMMIT does: ROLLBACK TO a savepoint does not. */
export function endsTransaction(statement: string): boolean {
  const word = leadingWord(statement);
  if (word === "commit" || word === "end" || word === "abort") return true;
  if (word === "rollback") return !/^[\s;]*rollback(\s+(work|transaction))?\s+to\b/i.test(bare(statement));
  return word === "prepare" && /^[\s;]*prepare\s+transaction\b/i.test(bare(statement));
}

export const rethrow = (e: unknown): never => {
  throw translate(e);
};

function fields(r: PgRows): Field[] {
  const columns = r.columns ?? [];
  const out = new Array<Field>(columns.length);
  for (let i = 0; i < columns.length; i++) {
    const c = columns[i]!;
    out[i] = { name: c.name, table: c.table, column: c.number, type: c.type };
  }
  return out;
}

export function result<Row>(r: PgRows): Result<Row> {
  if (!Array.isArray(r)) refuseCopy(r);
  const f = fields(r);
  const command = r.command;
  const count = r.count;
  return { fields: f, rows: plain(r) as Row[], command, count };
}

/**
 * Whether a statement may write: the word INSERT, UPDATE, DELETE or MERGE anywhere in it outside
 * string literals, quoted identifiers and comments, so that a WITH that writes counts too. An
 * unquoted name that is one of those words counts as well: it errs toward a write.
 */
export function writes(text: string): boolean {
  const n = text.length;
  let i = 0;
  while (i < n) {
    const c = text.charCodeAt(i);
    if (c === 39) i = pastQuote(text, i, "'", escapeString(text, i));
    else if (c === 34) i = pastQuote(text, i, '"', false);
    else if (c === 45 && text.charCodeAt(i + 1) === 45) {
      i = lineEnd(text, i);
      if (i < 0) return false;
    } else if (c === 47 && text.charCodeAt(i + 1) === 42) i = pastComment(text, i);
    else if (c === 36) i = pastDollar(text, i);
    else if ((c | 32) >= 97 && (c | 32) <= 122 || c === 95) {
      let j = i + 1;
      while (j < n && isWordChar(text.charCodeAt(j))) j++;
      const word = j - i <= 6 ? text.slice(i, j).toLowerCase() : "";
      if (word === "insert" || word === "update" || word === "delete" || word === "merge") return true;
      i = j;
    } else if (isWordChar(c)) {
      // A number, or a parameter: no keyword starts inside one.
      while (i < n && isWordChar(text.charCodeAt(i))) i++;
    } else i++;
  }
  return false;
}

const isWordChar = (c: number) => ((c | 32) >= 97 && (c | 32) <= 122) || (c >= 48 && c <= 57) || c === 95 || c === 36 || c > 127;

/** Where the line comment at `i` ends, -1 where nothing ends it: at a line feed or a carriage return, either of which ends one for the server. */
function lineEnd(text: string, i: number): number {
  for (; i < text.length; i++) {
    const c = text.charCodeAt(i);
    if (c === 10 || c === 13) return i;
  }
  return -1;
}

/** Past a literal or identifier quoted with `q`, which a doubled quote continues, and in an E'' string a backslash too. */
function pastQuote(text: string, i: number, q: string, escapes: boolean): number {
  for (i++; i < text.length; i++) {
    const c = text[i];
    if (escapes && c === "\\") i++;
    else if (c === q) {
      if (text[i + 1] === q) i++;
      else return i + 1;
    }
  }
  return i;
}

/** Past a dollar-quoted string that starts at `i`, or past the `$` alone where none does (a parameter, `$1`). */
function pastDollar(text: string, i: number): number {
  const m = /^\$([A-Za-z_\u0080-\uffff][\w\u0080-\uffff]*)?\$/.exec(text.slice(i, i + 64));
  if (!m) return i + 1;
  const end = text.indexOf(m[0], i + m[0].length);
  return end < 0 ? text.length : end + m[0].length;
}

/**
 * A statement's first word, lowercased, past what the server skips to find it: whitespace, empty
 * statements, line comments and block comments, which nest.
 */
export function leadingWord(text: string): string {
  const n = text.length;
  let i = 0;
  while (i < n) {
    const c = text.charCodeAt(i);
    if (c === 32 || (c >= 9 && c <= 13) || c === 59) i++;
    else if (c === 45 && text.charCodeAt(i + 1) === 45) {
      i = lineEnd(text, i);
      if (i < 0) return "";
    } else if (c === 47 && text.charCodeAt(i + 1) === 42) i = pastComment(text, i);
    else break;
  }
  let j = i;
  while (j < n) {
    const c = text.charCodeAt(j) | 32;
    if (c < 97 || c > 122) break;
    j++;
  }
  return text.slice(i, j).toLowerCase();
}

/** Past the block comment that starts at `i`, those inside it included. */
function pastComment(text: string, i: number): number {
  let depth = 0;
  while (i < text.length) {
    if (text.startsWith("/*", i)) {
      depth++;
      i += 2;
    } else if (text.startsWith("*/", i)) {
      i += 2;
      if (--depth === 0) return i;
    } else i++;
  }
  return i;
}

const COPY_REFUSED = "COPY FROM STDIN and COPY TO STDOUT stream their data, which kybersql's statements do not take";
/**
 * A statement with its comments and string literals taken out, for what a word in it means. COPY FROM
 * STDIN is refused before it is sent on this reading, however it is written, since in the extended
 * protocol the server ignores the statement's Sync while it waits for the data, and a CopyFail would
 * leave the connection waiting for another.
 */
export function bare(text: string): string {
  let out = "";
  let i = 0;
  while (i < text.length) {
    const c = text.charCodeAt(i);
    if (c === 45 && text.charCodeAt(i + 1) === 45) {
      const end = lineEnd(text, i);
      i = end < 0 ? text.length : end;
      out += " ";
    } else if (c === 47 && text.charCodeAt(i + 1) === 42) {
      i = pastComment(text, i);
      out += " ";
    } else if (c === 39) {
      i = pastQuote(text, i, "'", escapeString(text, i));
      out += "''";
    } else if (c === 34) {
      // A quoted identifier names what it names, a function among them: its name stays, unquoted.
      const end = pastQuote(text, i, '"', false);
      out += ` ${text.slice(i + 1, end - 1).replaceAll('""', '"')} `;
      i = end;
    } else if (c === 36 && !(i > 0 && isWordChar(text.charCodeAt(i - 1)))) {
      const end = pastDollar(text, i);
      out += end === i + 1 ? "$" : "''";
      i = end;
    } else out += text[i++];
  }
  return out;
}

/**
 * A statement with each parameter `$n` that `types` names a type for cast to it, `($n::type)`, outside
 * string literals, quoted identifiers and comments: the statement a server reads, with every parameter
 * sent untyped, as it reads the original with those parameters sent as those types.
 */
export function castParameters(text: string, types: readonly (string | undefined)[]): string {
  let out = "";
  let from = 0;
  let i = 0;
  while (i < text.length) {
    const c = text.charCodeAt(i);
    if (c === 45 && text.charCodeAt(i + 1) === 45) {
      const end = lineEnd(text, i);
      i = end < 0 ? text.length : end;
    } else if (c === 47 && text.charCodeAt(i + 1) === 42) i = pastComment(text, i);
    else if (c === 39) i = pastQuote(text, i, "'", escapeString(text, i));
    else if (c === 34) i = pastQuote(text, i, '"', false);
    else if (c === 36 && !(i > 0 && isWordChar(text.charCodeAt(i - 1)))) {
      let j = i + 1;
      while (j < text.length && text.charCodeAt(j) >= 48 && text.charCodeAt(j) <= 57) j++;
      const type = j > i + 1 && !isWordChar(text.charCodeAt(j)) ? types[Number(text.slice(i + 1, j)) - 1] : undefined;
      if (type) {
        out += `${text.slice(from, i)}(${text.slice(i, j)}::${type})`;
        from = j;
        i = j;
      } else i = j > i + 1 ? j : pastDollar(text, i);
    } else i++;
  }
  return out + text.slice(from);
}

/** Whether the quote at `i` opens an E'' string, in which a backslash escapes: an `E` before it that is a word of its own. */
function escapeString(text: string, i: number): boolean {
  const e = text.charCodeAt(i - 1);
  return (e === 69 || e === 101) && !(i > 1 && isWordChar(text.charCodeAt(i - 2)));
}

/**
 * COPY FROM STDIN or TO STDOUT, which postgres.js answers with a stream of the data: kybersql's
 * statements return rows, so the copy is ended (FROM STDIN with CopyFail, which fails it and leaves
 * the connection ready; TO STDOUT read to its end and dropped) and the statement refused.
 */
function refuseCopy(stream: unknown): never {
  const s = stream as { readable?: boolean; writable?: boolean; destroy(e?: Error): void; resume(): void; on(event: string, fn: () => void): void };
  const message = COPY_REFUSED;
  // The stream's own error is the one the statement rejects with.
  s.on("error", () => {});
  if (s.writable) s.destroy(new Error(message));
  else if (s.readable) s.resume();
  throw new TypeError(message);
}

/** A postgres.js client kybersql runs its statements on. */
export interface Link {
  readonly sql: PgClient;
  /** The settings its connections' startup parameters give them, for a live query; none known for a client made elsewhere. */
  session?(): Record<string, string>;
  /** A client of one connection of its own, its startup parameters with `params` added. */
  open(params: Record<string, string>): PgClient;
  /** A pool of its own to the same server, its startup parameters with `params` added; none for a client made elsewhere. */
  with?(params: Record<string, string>): Link;
  end(): Promise<void>;
}
