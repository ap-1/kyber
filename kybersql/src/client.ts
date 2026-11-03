// The connection to Postgres: kybersql sends every statement through postgres.js 4.0, which owns the
// sockets, TLS, authentication, the pool, pipelining and the protocol. What kybersql keeps is how a
// statement goes in and how its rows come out:
//
// - Every parameter is text the server reads as whatever the statement makes it, as libpq binds
//   one: each is declared `unknown` (oid 705), which the server resolves as it would an undeclared
//   parameter, and which postgres.js sends as the text it is given. Left undeclared, postgres.js
//   would describe the statement first and rewrite each value for the type the server named (a
//   string for a `json` parameter would be written again as a JSON string).
// - Every value is decoded once, by kybersql's decoders (values.ts, one value per type). A client
//   kybersql makes runs them as postgres.js's own parsers (`types`), so that a row of SQL written by
//   hand comes out of postgres.js's row reader, which it compiles per shape, already in kybersql's
//   representation (`executeRows`). What needs the server's text (a Standard Query's rows, a live
//   query's, the catalog's) is read through the same parsers switched to text for its rows
//   (`readAs`, `execute`). A postgres.js client made elsewhere parses as its owner set it up: it
//   would be read as each value's bytes (`.raw()`), past its parsers (`Link.decodes` false).
//
// A `Link` is a postgres.js client and what kybersql needs of it: the pool, its row form, a way to
// open a connection of its own (a live query's listener or replication stream) and an end. Today
// every Link is one kybersql made from its URL and options (`connect`).
import tls from "node:tls";
import postgres from "postgres";
import { fieldsByCode, translate } from "./errors.ts";
import type { ConnectionOptions } from "./options.ts";
import { builtinParsers, POSTGRESJS_EXACT, readAsText } from "./values.ts";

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
 * the parameter's type, every value back as text. Every statement is unnamed, as libpq's
 * PQexecParams sends one: Parse, Bind, Describe, Execute and Sync in one round trip, planned for
 * its own values, never cached on the connection. So a transaction pooler that hands each
 * transaction another backend never meets a statement it does not have, and no DDL leaves a cached
 * plan whose result no longer fits ("cached plan must not change result type").
 *
 * `shared` says `h` is the pool, shared by every caller: a statement that begins a transaction
 * there is refused before it is sent, whatever the pool's size, since the statements behind it on
 * that connection would run inside it.
 */
export function execute(h: PgHandle, text: boolean, statement: string, params: readonly (string | null)[], shared = false): Promise<Result> {
  const refusal = refuse(statement, shared);
  if (refusal) return Promise.reject(refusal);
  const args = new Array<unknown>(params.length);
  for (let i = 0; i < params.length; i++) args[i] = h.typed(params[i], UNKNOWN);
  let q: PgQuery;
  try {
    q = h.unsafe(statement, args, EXTENDED);
    q = text ? readAs(q, true) : q.raw();
  } catch (e) {
    return Promise.reject(translate(e));
  }
  // postgres.js's query is a Promise subclass, which `await` would resolve through one more job: then() is one hop.
  return q.then(text ? textResult : rawResult, rethrow);
}

/**
 * Runs one statement as `execute` does, its rows as postgres.js builds them: objects whose values
 * its parsers decoded, which are kybersql's on a client it made (`Link.decodes`). A column named
 * `__proto__` is an own property there (postgres.js defines it), and of two columns with one name
 * the last wins. A column of a type the database created is its text, for the caller to decode.
 */
export function executeRows<T>(h: PgHandle, statement: string, params: readonly (string | null)[], shared: boolean, done: (r: Rows) => T | PromiseLike<T>): Promise<T> {
  const refusal = refuse(statement, shared);
  if (refusal) return Promise.reject(refusal);
  const args = new Array<unknown>(params.length);
  for (let i = 0; i < params.length; i++) args[i] = h.typed(params[i], UNKNOWN);
  let q: PgQuery;
  try {
    q = readAs(h.unsafe(statement, args, EXTENDED), false);
  } catch (e) {
    return Promise.reject(translate(e));
  }
  // `done` takes the rows in the same job that reads them: one hop fewer than a then() of its own.
  return q.then((r) => done(objectResult(r)), rethrow);
}

/** A statement's rows as `executeRows` gives them to `done`. */
export interface Rows {
  fields: Field[];
  rows: Record<string, unknown>[];
  command: string;
  count: number | null;
}

/** An unnamed statement in the extended protocol (`execute`); postgres.js copies the options it is given. */
const EXTENDED = { prepare: false, simple: false };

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
  const n = r.length;
  let rows: Record<string, unknown>[];
  if (n <= COPIED) {
    // A few rows are copied into a plain array, which costs less than changing the result's prototype.
    rows = new Array(n);
    for (let i = 0; i < n; i++) rows[i] = r[i] as unknown as Record<string, unknown>;
  } else {
    // postgres.js's Result is an Array subclass whose fields are private: given Array's prototype,
    // it is the plain array of rows kybersql returns, without a copy (a copy of 25,000 rows through
    // its species took an eighth of a read).
    rows = r as unknown as Record<string, unknown>[];
    Object.setPrototypeOf(r, Array.prototype);
  }
  return { fields: f, rows, command, count };
}

/** The most rows `objectResult` copies rather than reusing postgres.js's array: below it a copy is cheaper (about 40 against 170 ns at ten rows). */
const COPIED = 32;

/**
 * How postgres.js reads the query's rows, decided as it starts each one. postgres.js 4.0 reads
 * `query.isRaw` once at the start of every DataRow (connection.js, `DataRow`) and nowhere else, and
 * `.raw()` and `.values()` set it. On its Query prototype `isRaw` becomes an accessor that keeps
 * what they set, as a plain property would, for every query; for one of kybersql's (`MODE`), it
 * says arrays of values for a query that wants text and objects otherwise, and switches kybersql's
 * parsers (values.ts, `readAsText`) to text or to decoding for that row's values, which postgres.js
 * then reads synchronously. One pool serves both, row by row, whatever runs on its connections at
 * once. A per-query mark costs a property; an accessor or prototype per query cost a twentieth of
 * a short statement. Pinned to postgres.js 4.0.0, and held to it by the tests.
 */
function readAs(q: PgQuery, text: boolean): PgQuery {
  const proto = Object.getPrototypeOf(q) as object;
  if (!patched.has(proto)) patch(proto);
  (q as unknown as Record<symbol, number>)[MODE] = text ? TEXT : OBJECTS;
  return q;
}

const MODE = Symbol("kybersql read mode");
const RAW = Symbol("postgres.js isRaw");
const TEXT = 1;
const OBJECTS = 2;
const patched = new WeakSet<object>();
function patch(proto: object): void {
  patched.add(proto);
  Object.defineProperty(proto, "isRaw", {
    get(this: Record<symbol, unknown>) {
      const mode = this[MODE];
      if (mode === TEXT) {
        readAsText(true);
        return "values";
      }
      if (mode === OBJECTS) {
        readAsText(false);
        return undefined;
      }
      return this[RAW];
    },
    set(this: Record<symbol, unknown>, v: unknown) {
      this[RAW] = v;
    },
    configurable: true,
  });
}

/** Why a statement is refused before it is sent, if it is: COPY FROM STDIN, or a BEGIN on the shared pool. */
function refuse(statement: string, shared: boolean): Error | undefined {
  if (!LEADING.test(statement)) return undefined;
  if (COPY_IN.test(statement) && STDIN.test(statement)) return new TypeError(COPY_REFUSED);
  if (shared && BEGINS.test(statement))
    return Object.assign(new Error("A transaction begins with sql.transaction(), not a BEGIN on the shared pool, whose connection other statements share"), { code: "UNSAFE_TRANSACTION" });
  return undefined;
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
  const rows = r as unknown as (string | number | boolean | null)[][];
  // postgres.js decoded these from their bytes even here: their text again, exactly as the server wrote it.
  for (let j = 0; j < f.length; j++) {
    const type = f[j]!.type;
    if (!POSTGRESJS_EXACT.has(type)) continue;
    const bool = type === 16;
    for (let i = 0; i < rows.length; i++) {
      const v = rows[i]![j];
      if (v !== null && v !== undefined) rows[i]![j] = bool ? (v ? "t" : "f") : String(v);
    }
  }
  return { fields: f, rows: rows as (string | null)[][], command: r.command, count: r.count };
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

/** Statements whose first word asks for a closer look: COPY, BEGIN, START. */
const LEADING = /^(?:\s+|--[^\n]*(?:\n|$)|\/\*[\s\S]*?\*\/)*(?:copy|begin|start)\b/i;
/** BEGIN, or START TRANSACTION, after any comments. */
const BEGINS = /^(?:\s+|--[^\n]*(?:\n|$)|\/\*[\s\S]*?\*\/)*(?:begin|start\s+transaction)\b/i;

const COPY_REFUSED = "COPY FROM STDIN and COPY TO STDOUT stream their data, which kybersql's statements do not take";
/**
 * A COPY statement, after any comments: one FROM STDIN is refused before it is sent, since in the
 * extended protocol the server ignores the statement's Sync while it waits for the data, and a
 * CopyFail would leave the connection waiting for another.
 */
const COPY_IN = /^(?:\s+|--[^\n]*(?:\n|$)|\/\*[\s\S]*?\*\/)*copy\b/i;
const STDIN = /\bfrom\s+stdin\b/i;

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
    // Unnamed statements: see `execute`.
    prepare: false,
    fetch_types: false,
    types: PARSERS,
    // DateStyle is pinned for the decoders: a role's default could otherwise change a date's text.
    connection: { DateStyle: "ISO", ...o.params },
    onnotice: o.onnotice ? (n) => o.onnotice!(fieldsByCode(n as unknown as Record<string, unknown>)) : false,
  };
}

/** kybersql's decoder for every built-in type, and every oid postgres.js would parse otherwise, as postgres.js's parsers. */
const PARSERS: Record<string, postgres.PostgresType> = builtinParsers();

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
 * A client of one connection, kybersql's own, from connection options: a live query's listener or
 * replication stream, which lives as long as it is used.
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
  if (env.PGTARGETSESSIONATTRS !== "any") return made(postgres(options));
  delete env.PGTARGETSESSIONATTRS;
  try {
    return made(postgres(options));
  } finally {
    env.PGTARGETSESSIONATTRS = "any";
  }
}

/**
 * The client, its `types` dropped once it has built its parsers from them. postgres.js 4.0 reads
 * them there, and after that only to make a helper per entry (`sql.types.<name>`) for every
 * connection it reserves and every transaction it opens, which kybersql never calls: with
 * kybersql's entries, those helpers were a twentieth of a short transaction. The parsers stay as
 * built, which the tests read in transactions as on the pool. Pinned to postgres.js 4.0.0.
 */
function made(sql: ReturnType<typeof postgres>): PgClient {
  (sql.options as { types: unknown }).types = {};
  return sql as unknown as PgClient;
}

/** A Link to a client kybersql makes, from its connection options; `max` connections at most. */
export function connect(o: ConnectionOptions, max: number): Link {
  const sql = create(pgOptions(o, max));
  return { sql, text: true, decodes: true, open: (params) => single(o, params), end: () => sql.end() };
}
