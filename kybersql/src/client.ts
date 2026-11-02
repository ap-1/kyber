// The connection to Postgres: kybersql sends every statement through postgres.js 4.0, which owns the
// sockets, TLS, authentication, the pool, pipelining and the protocol. What kybersql keeps is how a
// statement goes in and how its rows come out:
//
// - Every parameter is text the server reads as whatever the statement makes it, as libpq binds
//   one: each is declared `unknown` (oid 705), which the server resolves as it would an undeclared
//   parameter, and which postgres.js sends as the text it is given. Left undeclared, postgres.js
//   would describe the statement first and rewrite each value for the type the server named (a
//   string for a `json` parameter would be written again as a JSON string).
// - Every value comes back as the server's text, which kybersql decodes itself (values.ts): a client
//   kybersql makes parses no type (`types` maps every oid postgres.js would parse to the text), and
//   its rows are read as arrays (`.values()`). A postgres.js client made elsewhere parses as its
//   owner set it up, so its rows would be read as each value's bytes (`.raw()`), past its parsers
//   and transforms; `Link.text` says which.
//
// A `Link` is a postgres.js client and what kybersql needs of it: the pool, its row form, a way to
// open a connection of its own (a live query's listener or replication stream) and an end. Today
// every Link is one kybersql made from its URL and options (`connect`).
import tls from "node:tls";
import postgres from "postgres";
import { fieldsByCode, translate } from "./errors.ts";
import type { ConnectionOptions } from "./options.ts";
import { TEXT_OIDS } from "./values.ts";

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

/** The query postgres.js returns: a promise, read as arrays of values or of their bytes. */
interface PgQuery extends PromiseLike<PgRows> {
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
 * the parameter's type, every value back as text. `prepare` names the statement on the connection,
 * so that its next run is one round trip; a live query's capture runs unnamed, so that each run is
 * planned with its own values.
 */
export async function execute(h: PgHandle, text: boolean, statement: string, params: readonly (string | null)[], prepare = true): Promise<Result> {
  if (COPY_IN.test(statement) && STDIN.test(statement)) throw new TypeError(COPY_REFUSED);
  const args = new Array<unknown>(params.length);
  for (let i = 0; i < params.length; i++) args[i] = h.typed(params[i], UNKNOWN);
  let r: PgRows;
  try {
    const q = h.unsafe(statement, args, { prepare, simple: false });
    r = await (text ? q.values() : q.raw());
  } catch (e) {
    throw translate(e);
  }
  if (!Array.isArray(r)) refuseCopy(r);
  const columns = r.columns ?? [];
  const fields = new Array<Field>(columns.length);
  for (let i = 0; i < columns.length; i++) {
    const c = columns[i]!;
    fields[i] = { name: c.name, table: c.table, column: c.number, type: c.type };
  }
  const rows = text ? (r as (string | null)[][]) : (r as (Uint8Array | null)[][]).map((row) => row.map((v) => (v === null ? null : Buffer.from(v.buffer, v.byteOffset, v.byteLength).toString("utf8"))));
  return { fields, rows, command: r.command, count: r.count };
}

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
  /** Whether its rows come back as arrays of text; else as each value's bytes. */
  readonly text: boolean;
  /** A client of one connection of its own, its startup parameters with `params` added. */
  open(params: Record<string, string>): PgClient;
  end(): Promise<void>;
}

/** postgres.js's options for kybersql's connection options: one value per type, as text. */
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
    prepare: true,
    fetch_types: false,
    types: TEXT_TYPES,
    // DateStyle is pinned for the decoders: a role's default could otherwise change a date's text.
    connection: { DateStyle: "ISO", ...o.params },
    onnotice: o.onnotice ? (n) => o.onnotice!(fieldsByCode(n as unknown as Record<string, unknown>)) : false,
  };
}

/** Every oid postgres.js would parse, kept as the server's text: kybersql decodes each value itself. */
const asText = Object.assign((x: string) => x, { identity: true });
const TEXT_TYPES: Record<string, postgres.PostgresType> = {
  text: { to: 25, from: [...TEXT_OIDS], serialize: (x: unknown) => x, parse: asText },
};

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
  return postgres({ ...options, idle_timeout: null, max_lifetime: null, connection: { ...options.connection, ...params } }) as unknown as PgClient;
}

/** A Link to a client kybersql makes, from its connection options; `max` connections at most. */
export function connect(o: ConnectionOptions, max: number): Link {
  const sql = postgres(pgOptions(o, max)) as unknown as PgClient;
  return { sql, text: true, open: (params) => single(o, params), end: () => sql.end() };
}
