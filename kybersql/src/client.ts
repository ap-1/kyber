// The connection to Postgres: kybersql sends every statement through postgres.js 4.0, which owns the
// sockets, TLS, authentication, the pool, pipelining and the protocol. What kybersql keeps is how a
// statement goes in and how its rows come out:
//
// - Every parameter is text the server reads as whatever the statement makes it, as libpq binds
//   one: each is declared `unknown` (oid 705), which the server resolves as it would an undeclared
//   parameter, and which postgres.js sends as the text it is given. Left undeclared, postgres.js
//   would describe the statement first and rewrite each value for the type the server named (a
//   string for a `json` parameter would be written again as a JSON string).
// - A caller's statement is named and cached on each connection, as postgres.js does it, unless the
//   client says `prepare: false`: its RowDescription arrives once per connection, and the columns
//   it gave, each with its parser (`slot`), read every later run's rows (`execute`).
// - Every value is decoded once, as postgres.js reads it. A client kybersql makes gives every
//   column a parser of its own (`slot`), which reads the value as the row's query wants it: SQL
//   written by hand, kybersql's value for the column's type (values.ts, one value per type), so its
//   rows come out of postgres.js's row reader, which it compiles per shape, already in kybersql's
//   representation (`executeRows`); a Standard Query that gives its columns' decoders and an
//   `output`, each column by its own decoder, and its rows go to `output`; and whatever needs the
//   server's text (any other Standard Query, a live query, the catalog) the text (`execute`). A
//   postgres.js client made elsewhere parses as its owner set it up: it would be read as each
//   value's bytes (`.raw()`), past its parsers (`Link.decodes` false).
//
// A `Link` is a postgres.js client and what kybersql needs of it: the pool, its row form, a way to
// open a connection of its own (the live queries' listener) and an end. Today
// every Link is one kybersql made from its URL and options (`connect`).
import tls from "node:tls";
import postgres from "postgres";
import { fieldsByCode, translate } from "./errors.ts";
import { type ConnectionOptions, sessionSettings } from "./options.ts";
import { decoderFor } from "./values.ts";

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

/** What a statement returned: its columns, its rows as text, its command tag and how many rows it touched. */
export interface Result {
  fields: Field[];
  rows: (string | null)[][];
  command: string;
  count: number | null;
}

/** The query postgres.js returns: a promise of its rows, read as objects, as arrays of values or of their bytes. */
interface PgQuery extends Promise<PgRows> {
  values(): PgQuery;
  raw(): PgQuery;
  cancel(): Promise<void>;
}
type PgRows = unknown[][] & { columns?: { name: string; table: number; number: number; type: number }[]; command: string; count: number | null };

/** What kybersql calls on a postgres.js client, a reserved connection or a transaction. */
export interface PgHandle {
  unsafe(text: string, args?: unknown[], options?: { prepare?: boolean; simple?: boolean }): PgQuery;
  typed(value: unknown, type: number): unknown;
  /** The client's options, on the pool. */
  readonly options?: { readonly max: number };
}

/** A postgres.js client: the pool, plus what kybersql calls on the pool alone. */
export interface PgClient extends PgHandle {
  reserve(): Promise<PgHandle & { release(): void }>;
  begin<T>(mode: string, fn: (tx: PgHandle) => Promise<T>): Promise<T>;
  end(options?: { timeout?: number | null }): Promise<void>;
  readonly parameters: Record<string, string>;
}

/** The type postgres.js declares each parameter as, so that the server resolves it, and sends as it is. */
const UNKNOWN = 705;

/**
 * Runs one statement on a postgres.js handle: every parameter text (or null) the server reads as
 * the parameter's type, every value back as text. `named` says it is a caller's statement, named
 * and cached on each connection by its text unless the client says `prepare: false`; the rest
 * (the catalog's, and every live query's call) are unnamed, as libpq's PQexecParams sends one:
 * Parse, Bind, Describe, Execute and Sync in one round trip, never cached on the connection.
 *
 * `shared` says `h` is the pool, shared by every caller: a statement that begins a transaction
 * there is refused before it is sent, whatever the pool's size, since the statements behind it on
 * that connection would run inside it.
 */
export function execute(h: PgHandle, text: boolean, statement: string, params: readonly (string | null)[], shared = false, cancel?: Cancel, named = false): Promise<Result> {
  const refusal = refuse(statement, shared);
  if (refusal) return Promise.reject(refusal);
  const args = new Array<unknown>(params.length);
  for (let i = 0; i < params.length; i++) args[i] = h.typed(params[i], UNKNOWN);
  let q: PgQuery;
  try {
    q = h.unsafe(statement, args, named ? NAMED : UNNAMED);
    q = text ? readAs(q, TEXT) : q.raw();
  } catch (e) {
    return Promise.reject(translate(e));
  }
  // postgres.js's query is a Promise subclass, which `await` would resolve through one more job: then() is one hop.
  const failed = cancel ? cancelled(q, cancel) : rethrow;
  return q.then(text ? textResult : rawResult, named ? (e) => (runsAgain(h, q, e, statement) ? (cancel?.signal.aborted ? Promise.reject(cancel.signal.reason) : execute(h, text, statement, params, shared, cancel)) : failed(e)) : failed);
}

/**
 * Runs one statement as `execute` does, its rows as postgres.js builds them: objects whose values
 * its parsers decoded, which are kybersql's on a client it made (`Link.decodes`). A column named
 * `__proto__` is an own property there (postgres.js defines it), and of two columns with one name
 * the last wins. A column of a type the database created is its text, for the caller to decode.
 * Given `typed`, each column of that name is read by its decoder instead, and any other is its text.
 */
export function executeRows<T>(h: PgHandle, statement: string, params: readonly (string | null)[], shared: boolean, done: (r: Rows) => T | PromiseLike<T>, typed?: Typed, cancel?: Cancel, named = true): Promise<T> {
  const refusal = refuse(statement, shared);
  if (refusal) return Promise.reject(refusal);
  const args = new Array<unknown>(params.length);
  for (let i = 0; i < params.length; i++) args[i] = h.typed(params[i], UNKNOWN);
  let q: PgQuery;
  try {
    q = readAs(h.unsafe(statement, args, named ? NAMED : UNNAMED), typed ? TYPED_ROWS : OBJECTS, typed);
  } catch (e) {
    return Promise.reject(translate(e));
  }
  // `done` takes the rows in the same job that reads them: one hop fewer than a then() of its own.
  const failed = cancel ? cancelled(q, cancel) : rethrow;
  return q.then(
    (r) => done(objectResult(r)),
    named ? (e) => (runsAgain(h, q, e, statement) ? (cancel?.signal.aborted ? Promise.reject(cancel.signal.reason) : executeRows(h, statement, params, shared, done, typed, cancel, false)) : failed(e)) : failed,
  );
}

/**
 * Whether a named statement whose plan the server refused, on a connection outside a transaction,
 * can run again, unnamed. The server refuses the cached plan (0A000, from RevalidateCachedQuery)
 * before the statement executes, and postgres.js reports the error in the cases it does not retry:
 * it describes the statement again and compares the columns' types alone, so a column renamed is no
 * change to it; and every statement pipelined behind the first to fail finds the entry stale.
 *
 * It runs again once, unnamed, which no cached plan can refuse, so nothing with effects can run twice:
 * - an error with a `where` came from a statement nested in the one sent, which may have run for a
 *   while, committing in a procedure or calling out of the database, and stands;
 * - a statement that begins CALL, DO or EXECUTE can run others of its own, and stands, whatever the error says;
 * - in a transaction the error stands, since the server has aborted it.
 *
 * An entry postgres.js kept is marked as it marks one it knows is stale, so that the next run there
 * prepares the statement again. One it left stale means it could not retry: a client of one
 * connection, with statements behind this one whose order it keeps, and there the error stands.
 * Pinned to postgres.js 4.0.0.
 */
function runsAgain(h: PgHandle, q: PgQuery, e: unknown, statement: string): boolean {
  const { routine, where } = e as { routine?: string; where?: string };
  if (routine !== "RevalidateCachedQuery" || where) return false;
  const { connection, wire } = q as unknown as { connection?: { status: string; prepared: Map<string, { state: string }> }; wire?: { statement: { name: string } } };
  if (!connection || !wire || connection.status !== "I") return false;
  const word = leadingWord(statement);
  if (word === "call" || word === "do" || word === "execute") return false;
  const entry = connection.prepared.get(wire.statement.name);
  if (entry?.state !== "ready") return (h.options?.max ?? 1) > 1;
  entry.state = "stale";
  return true;
}

/** A statement's signal, and the cancel request its abort sent, which the connection's next statement must not meet. */
export interface Cancel {
  readonly signal: AbortSignal;
  request?: Promise<void>;
}

/**
 * Cancels a query when its signal aborts: on its way, it is never sent; running, the server is asked
 * to stop it. A cancel request names a backend, not a statement, so whoever sends one must hold the
 * connection for it alone (`Postgres.query` does; in a transaction the statements are the caller's).
 * Returns what its rejection goes through: the signal's reason in place of the error cancelling it
 * gives, so that the caller sees what it asked for, once the statement has stopped.
 */
function cancelled(q: PgQuery, cancel: Cancel): (e: unknown) => never {
  const { signal } = cancel;
  const abort = () => void (cancel.request = q.cancel().catch(() => {}));
  signal.addEventListener("abort", abort, { once: true });
  const done = () => signal.removeEventListener("abort", abort);
  q.then(done, done);
  return (e) => {
    if (signal.aborted && (e as { code?: string }).code === "57014") throw signal.reason;
    throw translate(e);
  };
}

/** A statement's rows as `executeRows` gives them to `done`. */
export interface Rows {
  fields: Field[];
  rows: Record<string, unknown>[];
  command: string;
  count: number | null;
}

/**
 * A statement in the extended protocol, named where the client prepares (postgres.js names one only
 * where its pool's option and the statement's both say so), and one never named; postgres.js copies
 * the options it is given.
 */
const NAMED = { prepare: true, simple: false };
const UNNAMED = { prepare: false, simple: false };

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

function objectResult(r: PgRows): Rows {
  if (!Array.isArray(r)) refuseCopy(r);
  // Read before the prototype changes, which takes these accessors with it.
  const f = fields(r);
  const command = r.command;
  const count = r.count;
  return { fields: f, rows: plain(r) as unknown as Record<string, unknown>[], command, count };
}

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

/** The most rows `objectResult` copies rather than reusing postgres.js's array: below it a copy is cheaper (about 40 against 170 ns at ten rows). */
const COPIED = 32;

/**
 * How postgres.js reads a query's rows, decided as it starts each one. postgres.js 4.0 reads
 * `query.isRaw` once at the start of every DataRow (connection.js, `DataRow`) and nowhere else, and
 * `.raw()` and `.values()` set it. On its Query prototype `isRaw` becomes an accessor that keeps
 * what they set, as a plain property would, for every query; for one of kybersql's (`READ`), it
 * says arrays of values for a query that wants text and objects otherwise, and sets the mode every
 * column's parser reads for that row's values (`slot`), which postgres.js then reads synchronously:
 * the server's text; kybersql's value for each type; or, for a typed query, its own columns'
 * decoders. One pool serves them all, row by row, whatever runs on its connections at once, and no
 * query's decoders reach another's rows. Pinned to postgres.js 4.0.0, and held to it by the tests.
 */
function readAs(q: PgQuery, m: Mode, typed?: Typed): PgQuery {
  const proto = Object.getPrototypeOf(q) as object;
  if (!Object.prototype.hasOwnProperty.call(proto, PATCHED)) patch(proto);
  (q as unknown as Record<symbol, unknown>)[READ] =
    m === TEXT
      ? readText
      : m === OBJECTS
        ? readObjects
        : () => {
            mode = TYPED_ROWS;
            typedNow = typed;
            return undefined;
          };
  return q;
}

/** What a row's values are read as: the server's text, kybersql's value for each type, or a typed query's columns. */
type Mode = 1 | 2 | 3;
const TEXT = 1;
const OBJECTS = 2;
const TYPED_ROWS = 3;
// Registered symbols, so that two copies of kybersql in one process (two versions of it, say), which
// share one postgres.js, read each other's queries: the accessor either installs calls the query's own.
const READ = Symbol.for("kybersql.read");
const RAW = Symbol.for("kybersql.postgres.js isRaw");
const PATCHED = Symbol.for("kybersql.patched");

/** The mode of the row postgres.js is reading now, and a typed query's columns. */
let mode: Mode = OBJECTS;
let typedNow: Typed | undefined;
const readText = () => {
  mode = TEXT;
  return "values";
};
const readObjects = () => {
  mode = OBJECTS;
  return undefined;
};

/** A typed query's columns: each one's decoder, by its name. */
export interface Typed {
  readonly decoders: ReadonlyMap<string, (text: string) => unknown>;
}

function patch(proto: object): void {
  Object.defineProperty(proto, PATCHED, { value: true });
  Object.defineProperty(proto, "isRaw", {
    get(this: Record<symbol, unknown>) {
      const read = this[READ] as (() => unknown) | undefined;
      return read ? read() : this[RAW];
    },
    set(this: Record<symbol, unknown>, v: unknown) {
      this[RAW] = v;
    },
    configurable: true,
  });
}

/**
 * A column's parser: postgres.js asks for one per column of every result (`events.parser(type)` in
 * connection.js, `column`), then names the column (`transform.column.from`), so each column gets a
 * parser of its own, which learns its name. It reads a value as the row's mode says: the text; the
 * type's value (kybersql's decoder for its oid); or the typed query's decoder of the column by that
 * name, looked up once per query and kept. A NULL never reaches it.
 */
interface Slot {
  (text: string): unknown;
  /** The column's name (a function's own `name` is read-only). */
  column: string;
  for: Typed | undefined;
  fn: (text: string) => unknown;
}
let naming: Slot | undefined;
const asIs = (x: string) => x;

function slot(oid: number): Slot {
  const builtin = decoderFor(oid);
  const s = ((text: string) => {
    if (mode === TEXT) return text;
    if (mode === OBJECTS) return builtin(text);
    const typed = typedNow!;
    if (s.for !== typed) {
      s.for = typed;
      s.fn = typed.decoders.get(s.column) ?? asIs;
    }
    return s.fn(text);
  }) as Slot;
  s.column = "";
  s.for = undefined;
  s.fn = asIs;
  naming = s;
  return s;
}

/** The column's name, given to the parser postgres.js asked for just before it. */
function named(name: string): string {
  if (naming) {
    naming.column = name;
    naming = undefined;
  }
  return name;
}

type Bytes = Buffer & { utf8Slice(start: number, end: number): string };

/** An integer's text read from its bytes, as postgres.js reads one, where kybersql's value is that number. */
function integer(x: Bytes, i: number, end: number): number {
  const negative = x[i] === 45;
  let n = 0;
  for (negative && i++; i < end; i++) n = n * 10 + x[i]! - 48;
  return negative ? -n : n;
}

/**
 * Read from its bytes where the row wants kybersql's values: `bool`, `int2`, `int4` and `oid`, as
 * postgres.js reads them; their text otherwise, through the column's parser.
 */
function byteDecoder(oid: number, parse: Slot): ((x: Bytes, i: number, end: number) => unknown) | null {
  if (oid === 16) return (x, i, end) => (mode === OBJECTS ? x[i] === 116 : parse(x.utf8Slice(i, end)));
  if (oid === 21 || oid === 23 || oid === 26) return (x, i, end) => (mode === OBJECTS ? integer(x, i, end) : parse(x.utf8Slice(i, end)));
  return null;
}

/**
 * postgres.js's types, as its option `shared_types` takes them (index.js, `Postgres`): a parser of
 * its own for each column, which reads by the row's mode; parameters, every one declared `unknown`,
 * sent as they are. Pinned to postgres.js 4.0.0.
 */
const TYPES = {
  parser: slot,
  decoder: byteDecoder,
  serializer: () => asIs,
  resolve: (type: unknown) => type,
  load: () => Promise.resolve(),
  named: false,
  parsers: {},
  serializers: {},
};

/** Why a statement is refused before it is sent, if it is: COPY FROM STDIN, or a BEGIN on the shared pool. */
export function refuse(statement: string, shared: boolean): Error | undefined {
  const word = leadingWord(statement);
  if (word === "copy") return /\bfrom\s+stdin\b/i.test(bare(statement)) ? new TypeError(COPY_REFUSED) : undefined;
  if (shared && (word === "begin" || (word === "start" && /^[\s;]*start\s+transaction\b/i.test(bare(statement)))))
    return Object.assign(new Error("A transaction begins with db.transaction(), not a BEGIN on the shared pool, whose connection other statements share"), { code: "UNSAFE_TRANSACTION" });
  return undefined;
}

/** Whether a statement would end the transaction it is sent in, as COMMIT does: ROLLBACK TO a savepoint does not. */
export function endsTransaction(statement: string): boolean {
  const word = leadingWord(statement);
  if (word === "commit" || word === "end" || word === "abort") return true;
  if (word === "rollback") return !/^[\s;]*rollback(\s+(work|transaction))?\s+to\b/i.test(bare(statement));
  return word === "prepare" && /^[\s;]*prepare\s+transaction\b/i.test(bare(statement));
}

const rethrow = (e: unknown): never => {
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

function textResult(r: PgRows): Result {
  if (!Array.isArray(r)) refuseCopy(r);
  const f = fields(r);
  const command = r.command;
  const count = r.count;
  return { fields: f, rows: plain(r) as (string | null)[][], command, count };
}

function rawResult(r: PgRows): Result {
  if (!Array.isArray(r)) refuseCopy(r);
  // Each value is a Buffer of its own (postgres.js copies it out of the socket's): read as UTF-8 in place.
  const raw = r as unknown as ((Buffer & { utf8Slice(start: number, end: number): string }) | null)[][];
  const rows = new Array<(string | null)[]>(raw.length);
  for (let i = 0; i < raw.length; i++) {
    const row = raw[i]!;
    const out = new Array<string | null>(row.length);
    for (let j = 0; j < row.length; j++) {
      const v = row[j]!;
      out[j] = v === null ? null : v.utf8Slice(0, v.length);
    }
    rows[i] = out;
  }
  return { fields: fields(r), rows, command: r.command, count: r.count };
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
      i = text.indexOf("\n", i);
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
function bare(text: string): string {
  let out = "";
  let i = 0;
  while (i < text.length) {
    if (text.startsWith("--", i)) {
      const end = text.indexOf("\n", i);
      i = end < 0 ? text.length : end;
      out += " ";
    } else if (text.startsWith("/*", i)) {
      i = pastComment(text, i);
      out += " ";
    } else if (text[i] === "'") {
      const end = text.indexOf("'", i + 1);
      i = end < 0 ? text.length : end + 1;
      out += "''";
    } else out += text[i++];
  }
  return out;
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
  /** Whether its rows can be read as arrays of the server's text (`readAs`); else as each value's bytes. */
  readonly text: boolean;
  /** Whether its parsers are kybersql's decoders, so that `executeRows` gives kybersql's values. */
  readonly decodes: boolean;
  /** The settings its connections' startup parameters give them, for a live query; none known for a client made elsewhere. */
  session?(): Record<string, string>;
  /** A client of one connection of its own, its startup parameters with `params` added. */
  open(params: Record<string, string>): PgClient;
  end(): Promise<void>;
}

/** postgres.js's options for kybersql's connection options: one value per type, kybersql's. */
function pgOptions(o: ConnectionOptions, max: number): postgres.Options<Record<string, postgres.PostgresType>> {
  const socket = o.host.startsWith("/");
  return {
    ...(socket ? { path: `${o.host}/.s.PGSQL.${o.port}` } : { host: o.hosts ? o.hosts.map((h) => h.host) : o.host }),
    port: o.hosts && !socket ? o.hosts.map((h) => h.port) : o.port,
    user: o.user,
    ...(o.password !== undefined ? { password: o.password } : {}),
    database: o.database,
    ssl: ssl(o),
    ...(o.sslNegotiation ? { sslnegotiation: o.sslNegotiation } : {}),
    ...(o.channelBinding ? { channel_binding: o.channelBinding } : {}),
    ...(o.targetSessionAttrs && o.targetSessionAttrs !== "any" ? { target_session_attrs: o.targetSessionAttrs } : {}),
    max,
    connect_timeout: (o.connectTimeoutMs ?? 30_000) / 1000,
    // Named statements unless the client says otherwise: see `execute`.
    prepare: o.prepare !== false,
    fetch_types: false,
    // Every column's parser is kybersql's (`TYPES`), named as postgres.js names the column.
    ...({ shared_types: TYPES } as {}),
    transform: { column: { from: named } },
    // DateStyle is pinned for the decoders: a role's default could otherwise change a date's text.
    connection: { DateStyle: "ISO", ...o.params },
    onnotice: o.onnotice ? (n) => o.onnotice!(fieldsByCode(n as unknown as Record<string, unknown>)) : false,
  };
}



/**
 * TLS as libpq's sslmode: `prefer` tries it and goes on without, `require` insists without
 * verifying, `verify-ca` verifies the chain, and `verify-full` the chain and the host, an IP
 * address against the certificate's IP addresses.
 */
function ssl(o: ConnectionOptions): postgres.Options<{}>["ssl"] {
  switch (o.ssl) {
    case "disable":
      return false;
    case "prefer":
      return "prefer";
    case "require":
      return o.tls ? { rejectUnauthorized: false, ...o.tls } : "require";
    case "verify-ca":
      return { rejectUnauthorized: true, checkServerIdentity: () => undefined, ...o.tls };
    case "verify-full":
      // postgres.js leaves the server name out for an IP address; the identity is checked against the host connected to.
      return { rejectUnauthorized: true, checkServerIdentity: (host: string, cert: tls.PeerCertificate) => tls.checkServerIdentity(o.hosts ? host : o.host, cert), ...o.tls };
  }
}

/**
 * A client of one connection, kybersql's own, from connection options: the live queries' listener,
 * which lives as long as it is used.
 */
export function single(o: ConnectionOptions, params: Record<string, string>): PgClient {
  const options = pgOptions(o, 1);
  return create({ ...options, idle_timeout: null, max_lifetime: null, connection: { ...options.connection, ...params } });
}

/**
 * A postgres.js client. postgres.js reads PGTARGETSESSIONATTRS itself where no option names it, and
 * refuses libpq's default, `any`, which kybersql has read and passes as no option: the variable is
 * left out while the client reads its options.
 */
function create(options: postgres.Options<Record<string, postgres.PostgresType>>): PgClient {
  const env = process.env;
  if (env.PGTARGETSESSIONATTRS !== "any") return postgres(options) as unknown as PgClient;
  delete env.PGTARGETSESSIONATTRS;
  try {
    return postgres(options) as unknown as PgClient;
  } finally {
    env.PGTARGETSESSIONATTRS = "any";
  }
}


/** A Link to a client kybersql makes, from its connection options; `max` connections at most. */
export function connect(o: ConnectionOptions, max: number): Link {
  const sql = create(pgOptions(o, max));
  return { sql, text: true, decodes: true, session: () => sessionSettings(o.params), open: (params) => single(o, params), end: () => sql.end() };
}
