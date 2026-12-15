// The postgres.js-compatible client, also exported as default: `postgres(url, options)` makes a
// postgres.js instance from the options as postgres.js reads them, and hands it back with four
// additions: live queries, `sql.as(identity)`, Standard Queries through `sql.query()` and
// `sql.watch()`, and `replicas`, which sends a read to a read replica once that replica has what the
// primary had. Everything else is postgres.js's own code, so a codebase written for postgres.js
// changes its import and nothing else.
//
//   import { postgres } from "kybersql";
//   const sql = postgres(process.env.DATABASE_URL, { transform: postgres.camel });
//   const todos = await sql`select id, title from todos where owner = ${me} order by id`;
//   await using live = await sql`select id, title from todos where owner = ${me} order by id`.watch({ onAdded(e) {} });
//   await sql.as({ role: "authenticated", settings: { "request.jwt.claims": claims } })`select * from todos`;
//
// kybersql changes no prototype of postgres.js's. Each `sql` it hands out is a function of its own
// that calls postgres.js's and gives each query its own `watch` and `changes` methods.
// A query that has to run somewhere postgres.js would not send it (on a replica, or behind an
// identity's role and settings) gets a handler of kybersql's before it runs, and a copy of it runs
// there: the same text, values and modifiers, made by the postgres.js instance it runs on, whose
// outcome settles the query the caller holds. A copy is what can run again where the first place
// fails, since a query settles once.
//
// Live queries (live.ts) run on a small pool of kybersql's own
// beside the instance (`own`), with no `transform` and no `types` of the caller's, since postgres.js
// applies those to every row it reads; their rows are read as the instance reads an awaited query's.
import { readFile } from "node:fs";
import pg from "postgres";
import { type As, beginsTransaction, castParameters, control, endsTransaction, execute, type Field, type Link, type PgClient, type PgHandle, refuse, SESSION_RESET, statementsIn, writes } from "./client.ts";
import { type Connection, Connections } from "./connections.ts";
import { connectionUrl } from "./connection-url.ts";
import { ConnectionError, translate } from "./errors.ts";
import { close, type Identity, identityOf, putBack, settled } from "./identity.ts";
import { Lanes } from "./lanes.ts";
import { endpoint, HTTPS_ROUTE, type Options as HttpsOptions } from "./https.ts";
import { type AdaptedList, type AdaptedQuery, adaptedProps, adaptedQuery, type AdaptedResult } from "./adapted.ts";
import { closeOnOverflow, type LiveEvent, LiveManager, type LiveQuery, type LiveQueryOptions, sameColumns, STALE_STATEMENT, staleColumns, type Statement, type WatchOptions } from "./live.ts";
import { sessionSettings } from "./options.ts";
import { checkReplica, learnReplica, readOnly, replicaFault, replicaGone, Replicas, reserveReplica } from "./replicas.ts";
import { type PostgresQuery, type StandardQueryV1, standardQuery, type StandardTypedV1, type StandardWatchV1 } from "./standard.ts";
import { fromStandard, type ListResult } from "./statement.ts";
import { decoderFor, encode } from "./values.ts";

/** A postgres.js query, as kybersql reads, routes and copies it. */
interface Query extends Promise<any> {
  readonly strings: readonly string[] & { readonly raw?: readonly string[] };
  readonly args: unknown[];
  handler: Handler;
  readonly options: { prepare?: boolean; simple?: boolean };
  readonly tagged: boolean;
  executed: boolean;
  readonly settled: boolean;
  /** Where the caller wrote it, which postgres.js appends to its error's stack. */
  readonly origin?: string;
  /** Whether `query_timeout` ran out on it, which postgres.js then reports as QUERY_TIMEOUT. */
  timedOut?: boolean;
  isRaw?: boolean | "values";
  ownParsers?: unknown;
  built?: Built | null;
  parts?: Query[];
  cursorFn?: unknown;
  cursorRows?: number;
  forEachFn?: unknown;
  streaming?: boolean;
  onlyDescribe?: boolean;
  /** Whether it has been sent and has not settled, which a cursor's iterator reads before each batch. */
  active?: boolean;
  aborts?: (() => void) | null;
  cancel?: () => Promise<void>;
  watch?: WatchFn;
  changes?: typeof changes;
  build(): Built;
  resolve(x: unknown): void;
  reject(e: unknown): void;
  execute(): Query;
  describe(): Promise<{ types: number[] }>;
  values(): Query;
  raw(): Query;
  parsers(p: unknown): Query;
}

/** A query's text and the values it is sent with, as postgres.js builds them. */
interface Built {
  text: string;
  values: unknown[];
  oids: number[];
}

/** What runs a query: the pool's, a reserved connection's, a transaction's, or one of kybersql's. */
type Handler = ((q: Query) => void) & { options: Parsed; debug?: unknown; cancel?: ((q: Query) => Promise<void>) | undefined };

/** A postgres.js instance, reserved connection or transaction, as kybersql calls it. */
type PgSql = ((strings: unknown, ...args: unknown[]) => any) & Record<string | symbol, any>;

/** postgres.js's options, as it parses them. */
interface Parsed {
  max: number;
  debug?: unknown;
  connection: Record<string, string>;
  parsers: Record<number, ((x: string) => unknown) & { identity?: boolean }>;
  serializers: Record<number, (x: unknown) => unknown>;
  types?: Record<string, pg.PostgresType>;
  transform: {
    undefined?: unknown;
    column: { from?: (name: string) => string };
    value: { from?: (value: unknown, column: unknown) => unknown };
    row: { from?: (row: Record<string, unknown> | unknown[]) => unknown };
  };
}

/** What the factory takes: postgres.js's options, and kybersql's own. */
export type Options<T extends Record<string, pg.PostgresType> = {}> = pg.Options<T> & {
  /** A URL to run live queries on, a physical standby with kyber installed. */
  watchUrl?: string;
  /**
   * URLs of read replicas, physical standbys of this server. A query outside a transaction whose
   * text only reads goes to one of them in turn, once that replica has replayed every commit the
   * primary had made visible when the query was sent; where it has not within 50 ms, or cannot
   * answer, the query runs on the primary. Each replica has a pool of `max` connections.
   */
  replicas?: string[];
  /**
   * Whether a statement that writes, with parameters, is prepared, as postgres.js prepares every
   * statement: true by default. With false it is parsed afresh each time, since a prepared statement
   * keeps the parameter types of its first parse, and after a column's type changes would still read
   * a value as the old type.
   */
  prepareWrites?: boolean;
  /**
   * Whether a statement with a signal runs on a connection of its own, which is closed if the signal
   * aborts it: false by default. A cancel request names a connection, not a statement, and can arrive
   * after the statement has ended, stopping the next one there instead. It applies outside a
   * transaction and a reserved connection. As an identity, a statement with a signal always runs so.
   */
  isolateCancels?: boolean;
  /**
   * How long the client's connections outlive it, in seconds, from 1 to 86,400: 30 by default. Its
   * proxy is renewed every third of this, and a process that dies stops renewing it.
   */
  proxyLapse?: number;
};

/** A query of the compatible `sql`: postgres.js's, and live. */
export type PendingQuery<T extends readonly pg.MaybeRow[]> = pg.PendingQuery<T> & {
  /**
   * The query, live: resolves once its first result is in, with a handle to it, then delivers every
   * commit that changes the result as events. Its rows are read as an awaited query's are, with the
   * instance's parsers, `types` and `transform`.
   */
  watch(options?: WatchOptions<T>): Promise<LiveQuery<T>>;
  /** Row changes after the first result. Each loop starts on its first read and closes on exit. */
  changes(options?: LiveQueryOptions<T>): AsyncIterable<LiveEvent<T>>;
};

/** postgres.js's `types` option, as the types of the values `sql.typed` takes: postgres.js's own reading of it. */
type ParsedTypes<T extends Record<string, pg.PostgresType>> =
  Record<string, pg.PostgresType> extends T
    ? {}
    : { [K in keyof T]: T[K] extends pg.PostgresType<infer R> ? (unknown extends R ? (0 extends 1 & R ? R : pg.SerializableParameter) : R) : never };

/** A transaction's result, its promises awaited where it is a list of them, as postgres.js's `begin` resolves. */
type Unwrapped<T> = T extends readonly any[] ? { -readonly [K in keyof T]: Awaited<T[K]> } : T;

/** A Standard Query, such as a Reylo `.sql` import: its input in, its output back. */
interface StandardCall {
  query<Q extends PostgresQuery>(query: Q, ...args: [...StandardQueryV1.InferArgs<Q>, options?: { signal?: AbortSignal }]): Promise<StandardTypedV1.InferOutput<Q>>;
}

/** What makes live queries: the client, an identity, and a reserved connection. */
interface Live<TTypes extends Record<string, unknown>> extends StandardCall {
  <T extends readonly (object | undefined)[] = pg.Row[]>(template: TemplateStringsArray, ...parameters: readonly pg.ParameterOrFragment<TTypes[keyof TTypes]>[]): PendingQuery<T>;
  unsafe<T extends any[] = (pg.Row & Iterable<pg.Row>)[]>(query: string, parameters?: pg.ParameterOrJSON<TTypes[keyof TTypes]>[], options?: pg.UnsafeQueryOptions): PendingQuery<T>;
  unsafe<T extends any[] = (pg.Row & Iterable<pg.Row>)[]>(query: string, options: pg.UnsafeQueryOptions): PendingQuery<T>;
  /** A tagged template query, live: `sql.watch\`…\`` is `` sql`…`.watch() ``. */
  watch<T extends readonly (object | undefined)[] = pg.Row[]>(
    template: TemplateStringsArray,
    ...parameters: readonly pg.ParameterOrFragment<TTypes[keyof TTypes]>[]
  ): Promise<LiveQuery<T>>;
  /** A plain SQL string, live: `sql.watch("select … where owner = $1", [owner], options)`. */
  watch<T extends readonly (object | undefined)[] = pg.Row[]>(
    query: string,
    parameters?: readonly pg.ParameterOrJSON<TTypes[keyof TTypes]>[],
    options?: WatchOptions<T>,
  ): Promise<LiveQuery<T>>;
  /** A plain SQL string with no parameters, live: `sql.watch("select …", options)`. */
  watch<T extends readonly (object | undefined)[] = pg.Row[]>(
    query: string,
    options: WatchOptions<T>,
  ): Promise<LiveQuery<T>>;
  /** A query, live: `sql.watch(sql\`…\`, options)` is `` sql`…`.watch(options) ``. */
  watch<T extends readonly pg.MaybeRow[]>(query: PendingQuery<T>, options?: WatchOptions<T>): Promise<LiveQuery<T>>;
  /** A query an adapter made of another library's, such as an ORM's, live: its rows as that library maps them. */
  watch<Q extends AdaptedQuery>(query: Q, options?: WatchOptions<AdaptedResult<Q>, AdaptedList<Q>>): Promise<LiveQuery<AdaptedResult<Q>, AdaptedList<Q>>>;
  /** A Standard Query, live: a list in the order the server returns it, as SQL written by hand is. */
  watch<Q extends PostgresQuery>(
    query: Q,
    ...args: [...StandardQueryV1.InferArgs<Q>, options?: WatchOptions<StandardTypedV1.InferOutput<Q>, ListResult<Q>>]
  ): Promise<LiveQuery<StandardTypedV1.InferOutput<Q>, ListResult<Q>>>;
}

/**
 * What a query library's `query.watch(sql, input, options)` takes and returns on the compatible
 * `sql`, by the Standard Watch types it sets: as `sql.watch(query, input, options)`.
 */
export interface WatchTypes extends StandardWatchV1.Types {
  readonly options: WatchOptions<this["output"], this["isList"]>;
  readonly result: Promise<LiveQuery<this["output"], this["isList"]>>;
  readonly requires: unknown;
}

/** The compatible `sql`: a postgres.js instance, with live queries, identities, Standard Queries and replicas. */
export type Sql<TTypes extends Record<string, unknown> = {}> = Live<TTypes> & {
  /** Standard Watch: a query library's `query.watch(sql, …)` calls `watch.subscribe`, which is `sql.watch(query, …)`. */
  readonly "~standard": StandardWatchV1.Props<"postgres", WatchTypes>;
  /** The client's queries, transactions and live queries, each run as `identity`, over the same pool. */
  as(identity: Identity): Sql<TTypes>;
  /**
   * Opens a row of kyber.connections for one of the app's own clients, under this client's proxy.
   * Rows written as `sql.as({ settings: conn.settings })` whose column defaults to
   * kyber.connection_id() are written for it, and end with it: at `close()`, at the client's
   * `end()`, or once the process stops renewing its proxy. Needs kyber preloaded.
   */
  openConnection(): Promise<Connection>;
  begin<T>(cb: (sql: TransactionSql<TTypes>) => T | Promise<T>): Promise<Unwrapped<T>>;
  begin<T>(options: string, cb: (sql: TransactionSql<TTypes>) => T | Promise<T>): Promise<Unwrapped<T>>;
  reserve(): Promise<ReservedSql<TTypes>>;
} & pg.Sql<TTypes>;

/**
 * A transaction of the compatible `sql`: postgres.js's, with Standard Queries. A live query does not
 * start in one, since what it reads would be the transaction's, uncommitted.
 */
export type TransactionSql<TTypes extends Record<string, unknown> = {}> = StandardCall & {
  begin<T>(cb: (sql: TransactionSql<TTypes>) => T | Promise<T>): Promise<Unwrapped<T>>;
  begin<T>(options: string, cb: (sql: TransactionSql<TTypes>) => T | Promise<T>): Promise<Unwrapped<T>>;
  savepoint<T>(cb: (sql: TransactionSql<TTypes>) => T | Promise<T>): Promise<Unwrapped<T>>;
  savepoint<T>(name: string, cb: (sql: TransactionSql<TTypes>) => T | Promise<T>): Promise<Unwrapped<T>>;
} & pg.TransactionSql<TTypes>;

/** A reserved connection of the compatible `sql`: postgres.js's, its queries live as the client's. */
export type ReservedSql<TTypes extends Record<string, unknown> = {}> = Live<TTypes> & pg.ReservedSql<TTypes>;

/** What an `sql` of kybersql's runs on: the caller's instance, and kybersql's own beside it. */
interface Parts {
  /** The instance made from the caller's options. */
  readonly pg: PgSql;
  /** Its pool's handler, which runs a query as postgres.js would. */
  readonly base: Handler;
  /** postgres.js's Query, which every instance shares. */
  readonly Query: new (strings: readonly string[], args: unknown[], handler: Handler, options?: object) => Query;
  readonly manager: LiveManager;
  /** kybersql's own pool beside the instance, with no `transform` or `types` of the caller's. */
  readonly own: Link;
  readonly types: ReturnType<typeof liveTypes>;
  readonly lanes: Lanes;
  readonly replicas: Replicas | undefined;
  /** Whether `end()` has been called: a query is then left to postgres.js, which refuses it. */
  ending: boolean;
  /** The proxy the client's connections are opened under. */
  readonly connections: Connections;
  /** `prepareWrites`: false parses a statement that writes, with parameters, afresh each time. */
  readonly prepareWrites: boolean;
  /** `isolateCancels`: a statement with a signal on a connection of its own. */
  readonly isolateCancels: boolean;
}

/** A value as the text Postgres reads for it, or null: kybersql's encoding (values.ts). */
const asText = (x: unknown) => encode(x) as string;

/** A date or time as DateStyle ISO, Postgres's default, prints it: its year first (`2026-03-04`, `0044-03-15 BC`, `10000-01-01`), or infinity. */
const ISO_DATESTYLE = /^(?:\d{4,}-\d\d-\d\d|-?infinity$)/;
/** An interval as IntervalStyle postgres, Postgres's default, prints it: years, months or days by name (`-1 days`), or a time with two digits' hours (`04:05:06`), or infinity. */
const POSTGRES_INTERVALSTYLE = /^(?:[-+]?\d+ (?:year|mon|day)s?(?: |$)|[-+]?\d{2,}:\d\d:\d\d|-?infinity$)/;

/**
 * An exact decoder for a type whose text a setting shapes, which refuses text in another shape: a
 * role's or a database's DateStyle or IntervalStyle would otherwise give text where a value is
 * promised. The client does not pin the setting because DateStyle also orders
 * the fields of a date the app writes (`'03/04/2026'`), and IntervalStyle the signs of an interval's.
 */
function styled(oid: number, type: string, setting: string, value: string, shape: RegExp): (x: string) => unknown {
  const decode = decoderFor(oid);
  return (x) => {
    if (shape.test(x)) return decode(x);
    throw new TypeError(`The exact ${type} reads ${setting} ${value}, Postgres's default, and the session printed ${JSON.stringify(x)}: set ${setting} to ${value}${setting === "DateStyle" ? " with the order the app writes dates in, such as 'ISO, DMY'," : ""} for the role or the database, or in the client's connection options`);
  };
}

/**
 * kybersql's exact values, as postgres.js `types`: `postgres(url, { types: exact })` reads a
 * `timestamptz` as the instant in UTC as ISO 8601 text to the microsecond, a `timestamp` and a
 * `date` as their text, an `int8` as a BigInt, an `interval` as an ISO 8601 duration and a `bytea`
 * as a Uint8Array, in live rows as in awaited ones, where postgres.js's own values are a Date, a
 * string, Postgres's text and a Buffer. Arrays of them are arrays of the same. A date, a time or an
 * interval in another DateStyle or IntervalStyle than Postgres's default is refused. Spread it beside
 * a codebase's own types: `types: { ...exact, mine }`.
 */
export const exact = {
  int8: { to: 20, from: [20], serialize: asText, parse: decoderFor(20) },
  timestamptz: { to: 1184, from: [1184], serialize: asText, parse: styled(1184, "timestamptz", "DateStyle", "ISO", ISO_DATESTYLE) },
  timestamp: { to: 1114, from: [1114], serialize: asText, parse: styled(1114, "timestamp", "DateStyle", "ISO", ISO_DATESTYLE) },
  date: { to: 1082, from: [1082], serialize: asText, parse: styled(1082, "date", "DateStyle", "ISO", ISO_DATESTYLE) },
  interval: { to: 1186, from: [1186], serialize: asText, parse: styled(1186, "interval", "IntervalStyle", "postgres", POSTGRES_INTERVALSTYLE) },
  bytea: { to: 17, from: [17], serialize: asText, parse: decoderFor(17) },
} satisfies Record<string, pg.PostgresType>;

/** postgres.js's own error, as its generic errors are made. */
function generic(code: string, message: string): Error {
  return Object.assign(new Error(`${code}: ${message}`), { code });
}

const cancelled = () => generic("57014", "canceling statement due to user request");

/** The type each parameter is declared as, so that the server resolves it, and postgres.js sends as it is. */
const UNKNOWN = 705;
/** Every column as the server's text. */
const textColumns = () => null;
/** Parameters go as the text they are: of postgres.js's types only `json` would write a string again. */
const asIs = (x: unknown) => x;

/**
 * Options for kybersql's own pools beside an instance: the caller's connection, with none of what
 * changes how postgres.js reads a row or hears from the server, since kybersql reads its own rows as
 * text and the caller's hooks are for the caller's statements.
 */
function ownOptions(o: Record<string, unknown>, max: number): Record<string, unknown> {
  return {
    ...o,
    max,
    transform: undefined,
    types: { json: { to: 114, from: [114, 3802], serialize: asIs, parse: asIs } },
    fetch_types: false,
    eager_types: false,
    infer: false,
    onnotice: false,
    onnotify: undefined,
    onclose: undefined,
    onparameter: undefined,
    debug: false,
    no_subscribe: true,
  };
}

/** Where to connect to another server of the same cluster: the options without the server they name. */
function elsewhere(o: Record<string, unknown>): Record<string, unknown> {
  const { host: _host, port: _port, path: _path, database: _database, db: _db, ...rest } = o;
  return rest;
}

/** A postgres.js instance from a URL and options, as postgres.js reads both. */
function instance(url: string | undefined, options: Record<string, unknown>): PgSql {
  return (url === undefined ? pg(options) : pg(...connectionUrl(url, options))) as unknown as PgSql;
}

/** A Link (client.ts) to a postgres.js instance kybersql makes from a URL and options. */
function linkOf(url: string | undefined, options: Record<string, unknown>, session: () => Record<string, string>): Link {
  const sql = instance(url, options) as unknown as PgClient;
  const connection = (options.connection ?? {}) as Record<string, string>;
  return {
    sql,
    session,
    open: (params) => instance(url, { ...options, max: 1, idle_timeout: null, max_lifetime: null, unref_sockets: true, connection: { ...connection, ...params } }) as unknown as PgClient,
    with: (params) => linkOf(url, { ...options, connection: { ...connection, ...params } }, session),
    end: () => sql.end(),
  };
}

/** The handler a postgres.js instance, reserved connection or transaction runs its queries with. */
function handlerOf(sql: PgSql): Handler {
  return (sql.unsafe("") as Query).handler;
}

/**
 * The compatible `sql`: a postgres.js instance made from `url` and `options` as postgres.js reads
 * them, with live queries, identities, Standard Queries and `replicas`.
 */
export function postgres<T extends Record<string, pg.PostgresType> = {}>(options?: Options<T>): Sql<ParsedTypes<T>>;
/** A URL that is undefined is postgres.js's environment variables and defaults, as with no URL. */
export function postgres<T extends Record<string, pg.PostgresType> = {}>(url: string | undefined, options?: Options<T>): Sql<ParsedTypes<T>>;
export function postgres(a?: string | Options, b?: Options): Sql<{}> {
  const url = typeof a === "string" ? a : undefined;
  const given = ((typeof a === "string" || a === undefined ? b : a) ?? {}) as Options;
  const { watchUrl, replicas: replicaUrls, prepareWrites = true, isolateCancels = false, proxyLapse = 30, ...options } = given;
  if (typeof prepareWrites !== "boolean") throw new TypeError("prepareWrites is true or false");
  if (typeof isolateCancels !== "boolean") throw new TypeError("isolateCancels is true or false");
  if (replicaUrls !== undefined && (!Array.isArray(replicaUrls) || replicaUrls.some((r) => typeof r !== "string" || r === "")))
    throw new TypeError("replicas is a list of URLs, one for each read replica");
  if (watchUrl !== undefined && (typeof watchUrl !== "string" || watchUrl === "")) throw new TypeError("watchUrl is the URL of a standby to run live queries on");
  if (typeof proxyLapse !== "number" || !(proxyLapse >= 1 && proxyLapse <= 86400)) throw new TypeError("proxyLapse is a number of seconds, from 1 to 86,400");
  // A host can advertise its live route in libpq's options, before the first connection.
  const query = new URLSearchParams(url?.split("?")[1]?.split("#")[0]);
  const route = query.getAll("options").at(-1);
  const routed = route === "-c kyber.live=routed" || route === HTTPS_ROUTE;
  const primary = routed && !query.has("sslnegotiation") && !process.env.PGSSLNEGOTIATION ? { sslnegotiation: "direct", ...options } : options;
  const inner = instance(url, {
    ...primary,
    onparameter(key: string, value: string) {
      if (!watchUrl && key === "kyber.live" && value === "routed") manager.warm();
      options.onparameter?.(key, value);
    },
  });
  const parsed = inner.options as Parsed;
  const max = Math.max(1, parsed.max);
  // A live query runs under the settings a query of this instance would: its connection's, and the options it starts with. postgres.js pins nothing, so a role's or a database's default reaches both alike.
  const session = () => sessionSettings(parsed.connection);
  // As many connections as the instance's, opened as they are needed: subscribing and unsubscribing hundreds of live queries waits on them.
  const own = linkOf(url, ownOptions(primary, max), session);
  const watching = watchUrl ? linkOf(watchUrl, ownOptions(elsewhere(options), max), session) : undefined;
  const replicas = replicaUrls?.length ? new Replicas(own, replicaUrls.map((r) => linkOf(r, { ...elsewhere(options), max }, session))) : undefined;
  const lanes = new Lanes(inner as unknown as PgClient, max);
  const stream = route === HTTPS_ROUTE && !watchUrl ? endpoint(inner.options as unknown as HttpsOptions) : undefined;
  const manager = new LiveManager(own, watching, { endpoint: stream });
  if (routed && !watchUrl) manager.warm();
  const probe = inner.unsafe("") as Query;
  const connections = new Connections(own.sql, proxyLapse);
  const parts: Parts = { pg: inner, base: probe.handler, Query: probe.constructor as Parts["Query"], manager, own, types: liveTypes(inner), lanes, replicas, ending: false, prepareWrites, isolateCancels, connections };
  const end = async (o?: { timeout?: number }) => {
    parts.ending = true;
    // postgres.js's end first, which refuses every query after it and holds to `timeout`, the lanes' statements included.
    const closing = inner.end(o);
    await Promise.all([closing, lanes.end(), Promise.all([manager.end(), replicas?.end(), connections.end()]).then(() => Promise.all([watching?.end(), own.end()]))]);
  };
  return client(parts, end, undefined) as unknown as Sql<{}>;
}

Object.assign(postgres, pg);

/** The compatible `sql`'s own types, under the names postgres.js's namespace gives them. */
type CompatSql<T extends Record<string, unknown>> = Sql<T>;
type CompatTransactionSql<T extends Record<string, unknown>> = TransactionSql<T>;
type CompatReservedSql<T extends Record<string, unknown>> = ReservedSql<T>;
type CompatPendingQuery<T extends readonly pg.MaybeRow[]> = PendingQuery<T>;
type OptionsOf<T extends Record<string, pg.PostgresType>> = Options<T>;

/**
 * postgres.js's namespace, as the factory carries it: its helpers and transforms (`postgres.camel`,
 * `postgres.BigInt`, `postgres.PostgresError`), and its types (`postgres.Row`, `postgres.Sql`), the
 * compatible `sql`'s where kybersql adds to them.
 */
export declare namespace postgres {
  export type Sql<TTypes extends Record<string, unknown> = {}> = CompatSql<TTypes>;
  export type TransactionSql<TTypes extends Record<string, unknown> = {}> = CompatTransactionSql<TTypes>;
  export type ReservedSql<TTypes extends Record<string, unknown> = {}> = CompatReservedSql<TTypes>;
  export type PendingQuery<T extends readonly pg.MaybeRow[]> = CompatPendingQuery<T>;
  export type Options<T extends Record<string, pg.PostgresType> = {}> = OptionsOf<T>;
  export import AuthNotImplementedError = pg.AuthNotImplementedError;
  export import BigInt = pg.BigInt;
  export import camel = pg.camel;
  export import Column = pg.Column;
  export import ColumnInfo = pg.ColumnInfo;
  export import ColumnList = pg.ColumnList;
  export import ConnectionError = pg.ConnectionError;
  export import ConnectionParameters = pg.ConnectionParameters;
  export import ConnectTrace = pg.ConnectTrace;
  export import Error = pg.Error;
  export import EscapableArray = pg.EscapableArray;
  export import ExecutionResult = pg.ExecutionResult;
  export import Fragment = pg.Fragment;
  export import fromCamel = pg.fromCamel;
  export import fromKebab = pg.fromKebab;
  export import fromPascal = pg.fromPascal;
  export import GenericError = pg.GenericError;
  export import Helper = pg.Helper;
  export import ISql = pg.ISql;
  export import JSONValue = pg.JSONValue;
  export import kebab = pg.kebab;
  export import LargeObject = pg.LargeObject;
  export import ListenMeta = pg.ListenMeta;
  export import ListenRequest = pg.ListenRequest;
  export import MaybeRow = pg.MaybeRow;
  export import Notice = pg.Notice;
  export import NoticeEvent = pg.NoticeEvent;
  export import NotSupportedError = pg.NotSupportedError;
  export import Parameter = pg.Parameter;
  export import ParameterOrFragment = pg.ParameterOrFragment;
  export import ParameterOrJSON = pg.ParameterOrJSON;
  export import ParsedOptions = pg.ParsedOptions;
  export import pascal = pg.pascal;
  export import PendingDescribeQuery = pg.PendingDescribeQuery;
  export import PendingQueryModifiers = pg.PendingQueryModifiers;
  export import PendingRawQuery = pg.PendingRawQuery;
  export import PendingRequest = pg.PendingRequest;
  export import PendingValuesQuery = pg.PendingValuesQuery;
  export import PoolEvent = pg.PoolEvent;
  export import PoolStats = pg.PoolStats;
  export import PostgresError = pg.PostgresError;
  export import PostgresType = pg.PostgresType;
  export import QueryParsers = pg.QueryParsers;
  export import QueryTrace = pg.QueryTrace;
  export import RawRowList = pg.RawRowList;
  export import RelationInfo = pg.RelationInfo;
  export import ReplicationEvent = pg.ReplicationEvent;
  export import ResultMeta = pg.ResultMeta;
  export import ResultQueryMeta = pg.ResultQueryMeta;
  export import Row = pg.Row;
  export import RowList = pg.RowList;
  export import Serializable = pg.Serializable;
  export import SerializableParameter = pg.SerializableParameter;
  export import SocketLike = pg.SocketLike;
  export import SSL = pg.SSL;
  export import State = pg.State;
  export import Statement = pg.Statement;
  export import SubscriptionHandle = pg.SubscriptionHandle;
  export import toCamel = pg.toCamel;
  export import toKebab = pg.toKebab;
  export import toPascal = pg.toPascal;
  export import TransactionInfo = pg.TransactionInfo;
  export import TransactionTrace = pg.TransactionTrace;
  export import Transform = pg.Transform;
  export import TransformOptions = pg.TransformOptions;
  export import UnsafeQueryOptions = pg.UnsafeQueryOptions;
  export import ValuesRowList = pg.ValuesRowList;
}

/** What an `sql` of kybersql's copies from the one postgres.js made: everything but a function's own. */
const FUNCTION_OWN = new Set<string | symbol>(["length", "name", "prototype", "arguments", "caller"]);

/** Where each query written as a template was written, by its strings, as postgres.js keeps it. */
const ORIGINS = new WeakMap<object, string>();
/** This file's directory, as a stack frame names it. */
const HERE = ((url) => (url.protocol === "file:" ? [url.href, decodeURIComponent(url.pathname)] : [url.href]))(new URL(".", import.meta.url));
const ours = (line: string) => HERE.some((here) => line.includes(here) && !line.slice(line.indexOf(here) + here.length).split(":")[0]!.includes("/"));

/**
 * A query written as a template, its origin where the caller wrote it: postgres.js takes the first
 * frame past its own, which is kybersql's here, and appends it to the stack of the query's error.
 * Called from the `sql` the caller called. Left alone with `debug`, whose origin is the whole stack.
 */
function located<Q extends Query>(q: Q): Q {
  if (q.handler.debug) return q;
  let origin = ORIGINS.get(q.strings);
  if (origin === undefined) {
    const limit = Error.stackTraceLimit;
    Error.stackTraceLimit = 8;
    try {
      const lines = String(new Error().stack).split("\n");
      const caller = lines.findIndex((x, i) => i > 0 && !ours(x));
      origin = caller < 0 ? "" : `${lines[0]}\n${lines[caller]}`;
    } catch {
      origin = "";
    } finally {
      Error.stackTraceLimit = limit;
    }
    ORIGINS.set(q.strings, origin);
  }
  Object.defineProperty(q, "origin", { value: origin, writable: true, configurable: true });
  return q;
}

/** A function calling `call`, with every member of `from` (getters as getters), then `members` over them. */
function callable(call: (...args: any[]) => unknown, from: PgSql, members: Record<string | symbol, unknown>): PgSql {
  const sql = call as PgSql;
  for (const key of Reflect.ownKeys(from)) if (!FUNCTION_OWN.has(key) && !(key in members)) Object.defineProperty(sql, key, Object.getOwnPropertyDescriptor(from, key)!);
  for (const key of Reflect.ownKeys(members)) Object.defineProperty(sql, key, { value: members[key], writable: true, configurable: true, enumerable: true });
  return sql;
}

/**
 * The client as its own role or as an identity: postgres.js's instance with its queries given
 * `watch`, and routed where kybersql sends them (to a replica, behind an identity) when it does.
 */
function client(p: Parts, end: (o?: { timeout?: number }) => Promise<void>, identity: Identity | undefined): PgSql {
  const as = identity && identityOf(identity);
  const watch = watcher(p, as ? identity : undefined);
  // As the client's own role, with no replicas and neither statement option, a query runs where postgres.js sends it, untouched.
  const route = as || p.replicas || p.isolateCancels || !p.prepareWrites ? router(p, as) : undefined;
  const inner = p.pg;
  const mark = <Q extends Query>(q: Q): Q => {
    watchable(q, watch);
    if (route) q.handler = route;
    return q;
  };
  const live = (q: unknown, ...rest: unknown[]) => dispatchWatch(p, inner, watch, as ? identity : undefined, q, rest);
  const sql = callable(
    function sql(strings: unknown, ...args: unknown[]) {
      const r = inner(strings, ...args);
      return Array.isArray((strings as { raw?: unknown })?.raw) ? mark(located(r)) : r;
    },
    inner,
    {
      unsafe: (...a: unknown[]) => mark(inner.unsafe(...a)),
      // A file's text is read where it runs; as an identity it runs where that does.
      file: as ? (path: unknown, args?: unknown, options?: unknown) => fileQuery(p, route!, path, args, options) : inner.file,
      batch: route
        ? (queries: Query[]) => {
            const q = inner.batch(queries) as Query;
            q.handler = route;
            return q;
          }
        : inner.batch,
      notify: as ? async (channel: string, payload: unknown) => await sql`select pg_notify(${channel}, ${`${payload}`})` : inner.notify,
      begin: as ? (mode: unknown, fn?: unknown) => beginAs(p, as, mode, fn) : (mode: unknown, fn?: unknown) => (fn === undefined ? inner.begin(inTransaction(p, mode as Fn)) : inner.begin(mode, inTransaction(p, fn as Fn))),
      reserve: async () => (as ? reservedAs(p, as, identity!, watch) : reserved(p, await inner.reserve(), watch)),
      as: (other: Identity) => client(p, end, other),
      openConnection: () => p.connections.open(),
      query: (q: unknown, input?: unknown, options?: { signal?: AbortSignal }) => standardRun(sql, inner, q, input, options),
      watch: live,
      "~standard": { version: 1, vendor: "kybersql", watch: { dialect: "postgres", subscribe: live } },
      end,
      [Symbol.asyncDispose]: () => end(),
    },
  );
  return sql;
}

type Fn = (sql: PgSql) => unknown;
type WatchFn = (this: Query, options?: object) => Promise<LiveQuery<unknown>>;

/** A change stream uses the query's watch, including its routing and transaction checks. */
function watchable<Q extends Query>(q: Q, watch: WatchFn): Q {
  q.watch = watch;
  q.changes = changes;
  return q;
}

function changes(this: Query, options?: { signal?: AbortSignal }): AsyncIterable<unknown> {
  const query = this;
  return {
    [Symbol.asyncIterator]() {
      // An async generator alone queues return() behind a pending next(), possibly forever.
      const cancel = new AbortController();
      let live: LiveQuery<unknown> | undefined;
      async function* read() {
        const signal = options?.signal ? AbortSignal.any([options.signal, cancel.signal]) : cancel.signal;
        try {
          live = await query.watch!({ ...options, [closeOnOverflow]: true, signal });
          yield* live;
        } catch (error) {
          if (error !== cancel.signal.reason || !cancel.signal.aborted) throw error;
        } finally {
          await live?.close();
          live = undefined;
        }
      }
      const reader = read();
      return {
        next: () => reader.next(),
        async return() {
          if (live) await live.close();
          else cancel.abort();
          return reader.return(undefined);
        },
      };
    },
  };
}

function isQuery(x: unknown): x is Query {
  return typeof x === "object" && x !== null && typeof (x as Query).build === "function" && "handler" in x;
}

/** Refuses a live query inside a transaction, which could not see what the transaction has written and not committed. */
function inTransactionWatch(): Promise<never> {
  return Promise.reject(new TypeError("A live query cannot start inside a transaction, whose writes it could not see: start it on sql, outside sql.begin()"));
}

/** A transaction's or savepoint's callback, given the transaction with Standard Queries and `watch` refused. */
function inTransaction(p: Parts, fn: Fn): Fn {
  return (tx) => fn(transaction(p, tx));
}

/** postgres.js's transaction or savepoint, its queries given `watch` (which refuses), and Standard Queries. */
function transaction(p: Parts, tx: PgSql): PgSql {
  const mark = <Q extends Query>(q: Q): Q => afresh(p, watchable(q, inTransactionWatch));
  const nested = (f: (...a: unknown[]) => unknown) => (...a: unknown[]) => f(...a.map((x) => (typeof x === "function" ? inTransaction(p, x as Fn) : x)));
  const sql: PgSql = callable(
    function sql(strings: unknown, ...args: unknown[]) {
      const r = tx(strings, ...args);
      return Array.isArray((strings as { raw?: unknown })?.raw) ? mark(located(r)) : r;
    },
    tx,
    {
      unsafe: (...a: unknown[]) => mark(tx.unsafe(...a)),
      batch: (queries: Query[]) => afresh(p, tx.batch(queries)),
      savepoint: nested(tx.savepoint),
      begin: nested(tx.begin),
      query: (q: unknown, input?: unknown, options?: { signal?: AbortSignal }) => standardRun(sql, p.pg, q, input, options),
      watch: inTransactionWatch,
    },
  );
  return sql;
}

/**
 * A reserved connection, its queries live as the client's: a live query runs on kybersql's own
 * connections, not this one. Where `ended` is given, a query that runs once it says so is refused,
 * as postgres.js refuses one on a released reserve.
 */
function reserved(p: Parts, r: PgSql, watch: WatchFn, identity?: Identity, ended?: () => boolean): PgSql {
  const gate = <Q extends Query>(q: Q): Q => {
    if (!ended) return q;
    const next = q.handler;
    q.handler = Object.assign((x: Query) => (ended() ? fail(x, generic("UNSAFE_TRANSACTION", "The reserve has ended")) : next(x)), { options: next.options, debug: next.debug, cancel: next.cancel });
    return q;
  };
  const mark = <Q extends Query>(q: Q): Q => gate(afresh(p, watchable(q, watch)));
  const sql: PgSql = callable(
    function sql(strings: unknown, ...args: unknown[]) {
      const x = r(strings, ...args);
      return Array.isArray((strings as { raw?: unknown })?.raw) ? mark(located(x)) : x;
    },
    r,
    {
      unsafe: (...a: unknown[]) => mark(r.unsafe(...a)),
      batch: (queries: Query[]) => gate(afresh(p, r.batch(queries))),
      ...(ended && {
        file: (...a: unknown[]) => gate(r.file(...a)),
        notify: async (channel: string, payload: unknown) => await sql`select pg_notify(${channel}, ${`${payload}`})`,
      }),
      query: (q: unknown, input?: unknown, options?: { signal?: AbortSignal }) => standardRun(sql, p.pg, q, input, options),
      watch: (q: unknown, ...rest: unknown[]) => dispatchWatch(p, r, watch, identity, q, rest),
    },
  );
  return sql;
}

/** Dispatches `sql.watch(...)` across tagged templates, plain SQL strings, PendingQuery, adapted queries and Standard Queries. */
function dispatchWatch(p: Parts, inner: PgSql, watch: WatchFn, identity: Identity | undefined, q: unknown, rest: unknown[]): Promise<LiveQuery<unknown>> {
  if (Array.isArray((q as { raw?: unknown })?.raw)) {
    return watch.call(located(inner(q, ...rest)), undefined);
  }
  if (typeof q === "string") {
    const [first, second] = rest;
    const hasParams = Array.isArray(first);
    const params = hasParams ? (first as unknown[]) : [];
    const options = (hasParams ? second : first) as object | undefined;
    return watch.call(inner.unsafe(q, params), options);
  }
  if (isQuery(q)) return q.watch!.call(q, rest[0] as object | undefined);
  try {
    if (adaptedQuery(q) && !standardQuery(q)) {
      const adapted = adaptedProps(q);
      const options = (rest[0] ?? {}) as object;
      const as = identity ? { ...options, as: { ...identity } } : options;
      return watchStatement(p, () => inner.unsafe(adapted.text, [...adapted.params] as never[]), as, adapted);
    }
    const options = identity ? { ...((rest[1] ?? {}) as object), as: { ...identity } } : ((rest[1] ?? {}) as WatchOptions<unknown>);
    return p.manager.subscribe(standardStatement(q, rest[0]), options);
  } catch (e) {
    return Promise.reject(e);
  }
}

/**
 * A reserved connection as an identity: its role and settings set for the session once it is
 * reserved, and the session put back before it goes back to the pool, so that nothing the identity
 * left on it reaches the pool's next statement there.
 */
async function reservedAs(p: Parts, as: As, identity: Identity, watch: WatchFn): Promise<PgSql> {
  const r: PgSql = await p.pg.reserve();
  const params: string[] = [];
  const sets = as.names.map((name, i) => {
    params.push(name, as.values[i]!);
    return `set_config($${2 * i + 1}, $${2 * i + 2}, false)`;
  });
  try {
    await execute(r as never, `select ${sets.join(", ")}`, params);
  } catch (e) {
    await putBack(r as never, settled(control(r as never, SESSION_RESET)), 0);
    r.release();
    throw e;
  }
  let released = false;
  // A statement after release() would run as the pool's role, or leave what it sets for the pool's next statement.
  const sql = reserved(p, r, watch, identity, () => released);
  sql.release = () => {
    if (released) return;
    released = true;
    void putBack(r as never, settled(control(r as never, SESSION_RESET)), 0).finally(() => r.release());
  };
  sql[Symbol.dispose] = sql.release;
  sql[Symbol.asyncDispose] = async () => sql.release();
  return sql;
}

// ---- Live queries ----------------------------------------------------------------------------

/**
 * postgres.js shares its type registry with its replication client. Use that same registry for
 * live rows: loading a second snapshot would read a type created after the first as an array in
 * one query and as text in the other. Read the catalog on the connection that has the rows,
 * never through the application pool: a caller can hold its last connection until a watch or a
 * sync finishes. Nor can a reader holding a connection queue behind a load waiting for it.
 */
function liveTypes(sql: PgSql) {
  if (sql.options.fetch_types === false) return;
  const types: {
    named: boolean;
    unknown(oids: number[]): boolean;
    load(run: (text: string) => Promise<unknown>): Promise<unknown>;
  } = sql.subscribe.sql.options.shared_types;
  const load = types.load;
  let loaded = false;
  types.load = async (run) => {
    if (loaded) return;
    await load(run);
    loaded = true;
  };
  return {
    named: types.named,
    async learn(h: PgHandle, oids?: number[]) {
      if (!loaded && (!oids || types.unknown(oids))) await types.load((text) => h.unsafe(text));
    },
  };
}

/** `.watch()` for the queries of an `sql`: as its client's role, or as `identity`. */
function watcher(p: Parts, identity: Identity | undefined): WatchFn {
  return function watch(this: Query, options?: object) {
    return watchStatement(p, () => this, identity ? { ...(options ?? {}), as: { ...identity } } : (options ?? {}));
  };
}

/**
 * A postgres.js query, live. Where a describe of its text found its parameters' types before, it is subscribed at once
 * with those, while another describe checks them: the round trip a describe costs overlaps the subscription's. Where
 * they have changed since (a column's type altered, a search_path that finds another table), it is made again with the
 * types found and subscribed again, and nothing of the first subscription is shown.
 */
async function watchStatement(p: Parts, query: () => Query, options: object, adapted?: AdaptedQuery.Props): Promise<LiveQuery<unknown>> {
  const statement = await liveStatement(p, query(), adapted, true);
  try {
    return await p.manager.subscribe(statement, options as WatchOptions<unknown>);
  } catch (e) {
    // A value serialized for a type its parameter no longer has can fail as the first run reads it: the error is the types'.
    if (e !== STALE_STATEMENT && (!statement.check || (await statement.check))) throw e;
    return p.manager.subscribe(await liveStatement(p, query(), adapted, false), options as WatchOptions<unknown>);
  }
}

/** What describes of a text with its values' own types found for its parameters, by the text and those types. */
interface Described {
  /** The types the last describe found; undefined before one has, or after one failed. */
  types?: number[] | undefined;
  /** The describe in flight, which every live query of the text that starts meanwhile shares: the types it finds, or undefined where it failed. */
  pending?: Promise<number[] | undefined> | undefined;
}

/** Each instance's describes, the most recently used last, up to DESCRIBED_MAX texts. */
const DESCRIBED = new WeakMap<Parts, Map<string, Described>>();
const DESCRIBED_MAX = 1000;

/** The entry for `key`, moved to the end, made if there is none. */
function describedFor(p: Parts, key: string): Described {
  let texts = DESCRIBED.get(p);
  if (!texts) DESCRIBED.set(p, (texts = new Map()));
  const entry = texts.get(key) ?? {};
  texts.delete(key);
  texts.set(key, entry);
  if (texts.size > DESCRIBED_MAX) texts.delete(texts.keys().next().value!);
  return entry;
}

const sameTypes = (a: readonly number[], b: readonly number[]) => a.length === b.length && a.every((t, i) => t === b[i]);

/**
 * A postgres.js query as a live statement: its text, and its values as the text postgres.js would
 * send for each parameter's type, which it learns by describing the statement first (one round trip
 * when the live query starts); its rows read as the instance reads an awaited query's, then mapped as
 * an adapted query says. With `assume`, a text described before takes the types found then, and the
 * statement's `check` is a describe now: no round trip before the subscription.
 */
async function liveStatement(p: Parts, q: Query, adapted: AdaptedQuery.Props | undefined, assume: boolean): Promise<Statement<unknown>> {
  if (q.executed) throw new TypeError("This query has run: a live query starts from one that has not, as sql`…`.watch()");
  if (q.parts || q.cursorFn || q.cursorRows || q.forEachFn || q.streaming || q.onlyDescribe)
    throw new TypeError("A live query is a query's rows: a batch, a cursor, forEach, a stream and describe cannot be watched");
  if (q.isRaw) throw new TypeError("A live query's rows are objects: a query with .values() or .raw() cannot be watched");
  if (p.types?.named) await p.types.learn(p.own.sql);
  const built = q.build();
  const options = q.handler.options;
  // A text the server cannot prepare (two statements, a syntax error) is subscribed as it is, for kyber's verdict on it.
  let oids = built.oids;
  let check: Promise<boolean> | undefined;
  if (built.values.length) {
    const described = describedFor(p, `${built.oids.join(",")}\0${built.text}`);
    const describe = () =>
      (described.pending ??= (() => {
        // A warm connection saves a handshake. Choose it at dispatch, not while building the
        // query: reserve() can take the last one in the microtask before postgres.js sends it.
        const description = copyOn(p.pg, q);
        description.handler = Object.assign((x: Query) => {
          const { idle, waiting } = p.pg.stats;
          x.handler = idle && !waiting ? p.base : handlerOf(p.own.sql as unknown as PgSql);
          x.handler(x);
        }, p.base);
        return description.describe().then(
          (d) => (described.types = d.types),
          () => (described.types = undefined),
        );
      })().finally(() => (described.pending = undefined)));
    const assumed = assume ? described.types : undefined;
    if (assumed) {
      oids = assumed;
      check = describe().then((found) => found !== undefined && sameTypes(found, assumed));
    } else oids = (await describe()) ?? built.oids;
    if (oids.some((oid) => oid >= FIRST_NORMAL_OID)) await p.types?.learn(p.own.sql, oids);
  }
  const bind = new Set(adapted?.raw?.bind);
  const params = built.values.map((v, i) => {
    if (v === null || v === undefined) return null;
    const serialize = bind.has(oids[i]!) ? undefined : options.serializers[oids[i]!];
    return asParameter(serialize ? serialize(v) : v);
  });
  // A live query's parameters are sent untyped, so each that postgres.js sends as a type (a Date, a Buffer, sql.json()) is cast to it in the text.
  const text = built.oids.some((o) => o) ? castParameters(built.text, await typeNames(p, built.oids)) : built.text;
  const own = q.ownParsers;
  // Live queries of this instance with the same text and values share a subscription where they read rows alike: by its parsers and transforms, a query's own parsers, or an adapter's `share`.
  let statement: Statement<unknown>;
  if (adapted) {
    const { result } = adapted;
    const read = { positional: adapted.rows === "array", map: adapted.row, raw: new Set(adapted.raw?.read) };
    statement = {
      text,
      params,
      decode: (rows, fields) => (result ? result(readRows(rows, fields, options, undefined, read)) : readRows(rows, fields, options, undefined, read)),
      // Without a share, a subscription of its own.
      source: adapted.share ?? {},
      rowwise: !result,
      cardinality: result ? "maybeOne" : "many",
    };
  } else statement = { text, params, decode: (rows, fields) => readRows(rows, fields, options, own), source: (own as object | undefined) ?? options, rowwise: true };
  statement.learn = (fields, h) => (fields.some((f) => f.type >= FIRST_NORMAL_OID) ? p.types?.learn(h, fields.map((f) => f.type)) : undefined);
  if (check) statement.check = check;
  return statement;
}

/** The names of the built-in types, by oid, as typeNames gives them: they never change. */
const BUILT_IN_NAMES = new Map<number, string>();
/** Below this oid, a type is the server's own (FirstNormalObjectId). */
const FIRST_NORMAL_OID = 16384;

/** Each oid's type by its schema-qualified name, quoted where it needs it, or undefined for 0. */
async function typeNames(p: Parts, oids: readonly number[]): Promise<(string | undefined)[]> {
  const unknown = [...new Set(oids.filter((o) => o && !BUILT_IN_NAMES.has(o)))];
  const found = new Map<number, string>();
  if (unknown.length) {
    const r = await execute(p.own.sql as never, "select t.oid::text, format('%I.%I', n.nspname, t.typname) from pg_type t join pg_namespace n on n.oid = t.typnamespace where t.oid = any($1::oid[])", [`{${unknown.join(",")}}`]);
    for (const [oid, name] of r.rows as [string, string][]) {
      found.set(Number(oid), name);
      if (Number(oid) < FIRST_NORMAL_OID) BUILT_IN_NAMES.set(Number(oid), name);
    }
  }
  return oids.map((o) => {
    if (!o) return undefined;
    const name = BUILT_IN_NAMES.get(o) ?? found.get(o);
    if (name === undefined) throw new TypeError(`A parameter's type, oid ${o}, is not in this database: a live query cannot send it as that type`);
    return name;
  });
}

/** A serialized value as a parameter's text. */
function asParameter(x: unknown): string | null {
  if (x === null || x === undefined) return null;
  if (typeof x === "string") return x;
  if (x instanceof Uint8Array) return `\\x${Buffer.from(x.buffer, x.byteOffset, x.byteLength).toString("hex")}`;
  return `${x}`;
}

/** Whether the instance's `types` read a bytea themselves, which postgres.js then reads as text, never in binary. */
function ownsBytea(options: Parsed): boolean {
  return Object.values(options.types ?? {}).some((t) => t.to === 17 || t.from === 17 || (Array.isArray(t.from) && t.from.includes(17)));
}

const byteaOf = decoderFor(17) as (x: string) => Uint8Array;

/**
 * postgres.js's own bytea parser, which reads the hex format, given the escape format as hex too:
 * postgres.js reads a bytea of its own type in binary once the statement is prepared, so as the
 * bytes it is whatever `bytea_output` says, and a live row's is text.
 */
function eitherFormat(parse: ((x: string) => unknown) | undefined): Parsed["parsers"][number] | undefined {
  return parse && ((x) => parse(x.startsWith("\\x") ? x : `\\x${Buffer.from(byteaOf(x)).toString("hex")}`));
}

/** A query's own parsers, as `.parsers()` gives them: a function of the column, or parsers by type oid. */
type OwnParsers = ((column: object) => ((x: string) => unknown) | null | undefined) | Record<number, ((x: string) => unknown) | null | undefined>;

type Column = { name: string; parser: ((x: string) => unknown) | null; table: number; number: number; type: number };

/** What readRows made of a result's columns, by its fields: a live query's every delivery has the same. `unparsed` are the types it found no parser for. */
const COLUMNS = new WeakMap<readonly Field[], { options: Parsed; own: unknown; raw: ReadonlySet<number> | undefined; unparsed: number[]; columns: Column[] }>();

/** Whether a type the columns were read without has a parser now: postgres.js's registry only adds them, as it learns a type. */
function learnedSince(unparsed: readonly number[], options: Parsed): boolean {
  for (let i = 0; i < unparsed.length; i++) if (options.parsers[unparsed[i]!] !== undefined) return true;
  return false;
}

/** Each column's name and parser, as readRows reads it: made again where the instance has learned a parser for a type it had none for. An adapter that reads a type's text itself (`raw`) gets the text. */
function columnsOf(fields: Field[], options: Parsed, own: unknown, raw?: ReadonlySet<number>): Column[] {
  const kept = COLUMNS.get(fields);
  if (kept && kept.options === options && kept.own === own && kept.raw === raw && !learnedSince(kept.unparsed, options)) return kept.columns;
  const toName = options.transform.column.from;
  const bytea = ownsBytea(options) ? options.parsers[17] : eitherFormat(options.parsers[17]);
  const columns: Column[] = fields.map((f) => {
    const parser = raw?.has(f.type) ? undefined : f.type === 17 ? bytea : options.parsers[f.type];
    return { name: toName ? toName(f.name) : f.name, parser: parser && !parser.identity ? parser : null, table: f.table, number: f.column, type: f.type };
  });
  if (own) {
    const parsers = own as OwnParsers;
    for (const c of columns) c.parser = (typeof parsers === "function" ? parsers(c) || null : c.type in parsers ? parsers[c.type] || null : c.parser) as typeof c.parser;
  }
  COLUMNS.set(fields, { options, own, raw, unparsed: fields.filter((f) => !raw?.has(f.type) && options.parsers[f.type] === undefined).map((f) => f.type), columns });
  return columns;
}

/**
 * Rows of the server's text read as postgres.js reads a row of an awaited query: each value by the
 * query's own parser for its column where `.parsers()` gave one, else the instance's for its type,
 * then `transform.value.from`, under the name `transform.column.from` gives, then `transform.row.from`
 * (connection.js's DataRow and Parsed).
 */
function readRows(rows: (string | null)[][], fields: Field[], options: Parsed, own?: unknown, read?: { positional: boolean; map?: ((row: any) => unknown) | undefined; raw: ReadonlySet<number> }): unknown[] {
  const { transform } = options;
  const columns = columnsOf(fields, options, own, read?.raw);
  const value = transform.value.from;
  const row = transform.row.from;
  const out = new Array<unknown>(rows.length);
  for (let r = 0; r < rows.length; r++) {
    const raw = rows[r]!;
    // An adapter that reads rows by position, as postgres.js's .values() gives them: two columns may share a name.
    const o: Record<string, unknown> | unknown[] = read?.positional ? new Array<unknown>(columns.length) : {};
    for (let j = 0; j < columns.length; j++) {
      const c = columns[j]!;
      const text = raw[j];
      let v: unknown = text === null || text === undefined ? null : c.parser ? c.parser(text) : text;
      if (value) v = value(v, c);
      if (Array.isArray(o)) o[j] = v;
      else if (c.name === "__proto__") Object.defineProperty(o, c.name, { value: v, writable: true, enumerable: true, configurable: true });
      else o[c.name] = v;
    }
    const parsed = row ? row(o) : o;
    out[r] = read?.map ? read.map(parsed) : parsed;
  }
  return out;
}

// ---- Standard Queries ------------------------------------------------------------------------

/** A Standard Query and its input as a live statement; anything else refused, saying what goes where. */
function standardStatement(value: unknown, input: unknown): Statement<unknown> {
  if (!standardQuery(value)) throw new TypeError("query and watch take a Standard Query, such as a Reylo import; a postgres.js query is awaited, or watched with .watch()");
  return fromStandard(value, input, undefined);
}

/**
 * Runs a Standard Query on an `sql` of kybersql's, as a postgres.js query of its own, so that it goes
 * where that `sql`'s queries go: its parameters as text the server reads as their types, and every
 * value back as the server's text, read raw so that no `transform` of the caller's reaches it, for its
 * `decode`, or for its columns' decoders and its `output` where it has them. A typed query's result
 * whose columns are not the ones it was typed for is refused. It is prepared
 * as a named statement, unless the client parses a write afresh (`prepareWrites: false`).
 */
function standardRun(sql: PgSql, inner: PgSql, value: unknown, input: unknown, options: { signal?: AbortSignal } | undefined): Promise<unknown> {
  try {
    const s = standardStatement(value, input);
    const q = (sql.unsafe(s.text, s.params.map((x) => (x === null ? null : inner.typed(x, UNKNOWN))), { prepare: true }) as Query).raw();
    // A transaction has no options of its own: its queries have their instance's.
    const { transform } = q.handler.options;
    // postgres.js hands every row to it, a raw row too, so the server's text would not reach the query's decoders.
    if (transform.row.from) throw new TypeError("sql.query() reads a Standard Query's rows as the server's text, which a transform.row would rewrite: run it on an instance with no transform.row");
    if (options?.signal) (q as unknown as { signal(s: AbortSignal): void }).signal(options.signal);
    const toName = transform.column.from;
    return q.then((raw: (Uint8Array | null)[][] & { columns: { name: string }[] }) => {
      const rows = raw.map((r) => r.map((v) => (v === null ? null : Buffer.from(v.buffer, v.byteOffset, v.byteLength).toString("utf8"))));
      const typed = s.typed;
      if (!typed) return s.decode(rows, []);
      const fields = raw.columns;
      // Its columns' names as the caller's transform gives them, which postgres.js names the result's.
      if (!sameColumns(fields as Field[], toName ? typed.names.map(toName) : typed.names)) throw new TypeError(staleColumns(fields as Field[], typed.names));
      const decoders = typed.names.map((name) => typed.decoders.parsers({ name } as never) as ((x: string) => unknown) | null);
      return typed.output(
        rows.map((r) => {
          const o: Record<string, unknown> = {};
          for (let j = 0; j < r.length; j++) {
            const v = r[j];
            const decoded = v === null || v === undefined ? null : decoders[j] ? decoders[j]!(v) : v;
            if (typed.names[j] === "__proto__") Object.defineProperty(o, "__proto__", { value: decoded, writable: true, enumerable: true, configurable: true });
            else o[typed.names[j]!] = decoded;
          }
          return o;
        }),
      );
    });
  } catch (e) {
    return Promise.reject(e);
  }
}

// ---- Copies of a query -------------------------------------------------------------------------

/** A query to run where `on` (an instance, a reserved connection or a transaction) sends its own: the same text, values and modifiers. */
function copyOn(on: PgSql, q: Query): Query {
  const c = (q.tagged ? on(q.strings, ...q.args) : on.unsafe(q.strings[0], q.args, q.options)) as Query;
  Object.assign(c.options, q.options);
  // Its error points where the caller wrote the original, not where kybersql made the copy.
  if (q.tagged) Object.defineProperty(c, "origin", { value: q.origin, writable: true, configurable: true });
  if (q.isRaw) c.isRaw = q.isRaw;
  if (q.ownParsers !== undefined) c.ownParsers = q.ownParsers;
  // Its rows reach the caller through the original's callbacks, read as each batch arrives: a cursor's
  // iterator sets a new one for each, and goes on only while the original is active, as the copy is.
  if (q.cursorFn) {
    c.cursorFn = (rows: unknown) => (q.cursorFn as (rows: unknown) => unknown)(rows);
    Object.defineProperty(q, "active", { get: () => c.active, set: () => {}, configurable: true });
  }
  if (q.cursorRows) c.cursorRows = q.cursorRows;
  if (q.forEachFn) c.forEachFn = (row: unknown, result: unknown) => (q.forEachFn as (row: unknown, result: unknown) => unknown)(row, result);
  if (q.built) c.built = q.built;
  return c;
}

/** Settles a query with what its copy settled with. */
function settleFrom(q: Query, c: Promise<unknown>): Promise<void> {
  return c.then(
    (x) => {
      if (!q.settled) q.resolve(x);
    },
    (e) => {
      if (!q.settled) q.reject(e);
    },
  );
}

/** A query's copy sent behind an identity. */
interface Behind {
  /** The batch the copy went in, which a cancel goes to: postgres.js cancels a batch in its turn on the connection. */
  sent: Query;
  /** What the caller's query settles with: a batch's results in order. */
  result: Promise<unknown>;
  /** A batch's copies, each with its own outcome. */
  copies: Promise<unknown>[];
}

/**
 * Sends a query's copy (a batch's, each of its queries') on a reserved connection behind the
 * statement that sets an identity, in one batch: outside a transaction one implicit transaction,
 * whose end ends them. Its errors read as the caller's query's would: a query's own with no place in
 * a batch, and a batch's numbered from its first query, the identity's statement left out.
 */
function behind(on: PgSql, as: As, q: Query): Behind {
  const set = (on.unsafe(as.text, as.params.map((x) => on.typed(x, UNKNOWN)), { prepare: true, simple: false }) as Query).values().parsers(textColumns);
  const made = q.parts ? q.parts.map((x) => copyOn(on, x)) : [copyOn(on, q)];
  const sent = on.batch([set, ...made]) as Query;
  sent.catch(() => {});
  as.sent?.(set);
  const placed = new WeakSet<object>();
  const place = (e: unknown) => {
    if (e === null || typeof e !== "object" || placed.has(e)) return e;
    placed.add(e);
    const x = e as { index?: number; skipped?: boolean };
    if (typeof x.index !== "number") return e;
    if (!q.parts) delete x.index, delete x.skipped;
    else if (x.index > 0) x.index -= 1;
    else delete x.index;
    return e;
  };
  if (!q.parts) {
    const result = made[0]!.then(
      (x: unknown) => x,
      (e: unknown) => {
        // The batch's timer is the query's: postgres.js reports it as QUERY_TIMEOUT.
        if (sent.timedOut) q.timedOut = true;
        throw place(e);
      },
    );
    return { sent, result, copies: [] };
  }
  const copies = made.map((c) =>
    c.then(
      (x: unknown) => x,
      (e: unknown) => {
        throw place(e);
      },
    ),
  );
  for (const c of copies) c.catch(() => {});
  const result = sent.then(
    ([, ...results]: unknown[]) => results,
    (e: unknown) => {
      throw place(e);
    },
  );
  return { sent, result, copies };
}

/** Sends a query's copy on a connection of its own as it is: a batch's queries as one batch. */
function sentOn(on: PgSql, q: Query): Behind {
  if (!q.parts) {
    const c = copyOn(on, q).execute();
    return { sent: c, result: c, copies: [] };
  }
  const made = q.parts.map((x) => copyOn(on, x));
  const sent = on.batch(made) as Query;
  return { sent, result: sent, copies: made };
}

/** Marks a statement that writes, with parameters, to be parsed afresh, where the client is made with `prepareWrites: false`: a batch's each. */
function parseAfresh(p: Parts, q: Query): void {
  if (p.prepareWrites) return;
  for (const x of q.parts ?? [q]) {
    const built = (() => {
      try {
        return x.build();
      } catch {
        // postgres.js reports why, where it sends it.
        return undefined;
      }
    })();
    if (built && built.values.length > 0 && writes(built.text)) x.options.prepare = false;
  }
}

/** A query of postgres.js's own transaction or reserved connection, its statements parsed afresh as `parseAfresh` says. */
function afresh<Q extends Query>(p: Parts, q: Q): Q {
  if (p.prepareWrites) return q;
  const next = q.handler;
  q.handler = Object.assign(
    (x: Query) => {
      parseAfresh(p, x);
      next(x);
    },
    { options: next.options, debug: next.debug, cancel: next.cancel },
  );
  return q;
}

/** Settles a batch's queries, and the batch, from its copy's results, as postgres.js settles a batch. */
function settleBatch(q: Query, results: Promise<unknown>, copies?: Promise<unknown>[]): Promise<void> {
  return results.then(
    (rs) => {
      q.parts!.forEach((part, i) => part.settled || part.resolve((rs as unknown[])[i]));
      q.settled || q.resolve(rs);
    },
    async (e) => {
      const each = copies ? await Promise.allSettled(copies) : [];
      q.parts!.forEach((part, i) => {
        const x = each[i];
        if (!part.settled) part.reject(x && x.status === "rejected" ? x.reason : e);
        part.catch(() => {});
      });
      q.settled || q.reject(e);
    },
  );
}

/** Rejects a query that has not run, a batch's queries with it, as postgres.js rejects a batch's. */
function fail(q: Query, e: unknown): void {
  if (q.settled) return;
  for (const part of q.parts ?? []) {
    if (part.settled) continue;
    part.reject(e);
    part.catch(() => {});
  }
  q.reject(e);
}

/** A query read from a file, run where `handler` sends it, as postgres.js's `sql.file` reads one. */
function fileQuery(p: Parts, handler: Handler, path: unknown, args: unknown = [], options: unknown = {}): Query {
  if (!Array.isArray(args)) (options = args), (args = []);
  const o = options as { simple?: boolean };
  const read = Object.assign(
    (q: Query) => {
      readFile(path as string, "utf8", (e, text) => {
        if (e) return q.reject(e);
        (q as unknown as { strings: string[] }).strings = [text];
        q.handler = handler;
        handler(q);
      });
    },
    { options: handler.options, debug: handler.debug, cancel: handler.cancel },
  );
  const q = new p.Query([], args as unknown[], read, { ...o, simple: "simple" in o ? o.simple : (args as unknown[]).length === 0 });
  return q;
}

// ---- Routing: replicas and identities ----------------------------------------------------------

/** Where a routed query is, so that a cancel reaches it. */
interface Route {
  /** Handed to postgres.js's own handler, whose cancel reaches it. */
  base?: boolean;
  /** Its copy, or the batch its copy went in. */
  copy?: Query | undefined;
  /** A cancel may go to the copy: on a replica, once its checks have answered. */
  ready?: boolean;
  /** Cancelled: it does not start, or start again. */
  cancelled?: boolean;
}

const routes = new WeakMap<Query, Route>();

function routeOf(q: Query): Route {
  let route = routes.get(q);
  if (!route) routes.set(q, (route = {}));
  return route;
}

/** Whether a query streams its rows to the caller, or only describes, which kybersql does not move off the connection postgres.js gives it. */
function special(q: Query): boolean {
  return !!(q.cursorFn || q.cursorRows || q.forEachFn || q.streaming || q.onlyDescribe);
}

/** A query's text, or undefined where it cannot be built, which postgres.js reports where it sends it. */
function textOf(q: Query): string | undefined {
  try {
    return q.build().text;
  } catch {
    return undefined;
  }
}

/** Why a statement as an identity is refused outside its transactions, where it would begin or end one. */
const AS_TRANSACTION = "A transaction as an identity begins with sql.as(identity).begin(): a statement that begins or ends one would leave the transaction that sets the identity";

/** Why a statement in a transaction as an identity is refused where it would end the transaction. */
const ENDS_TRANSACTION = "A transaction ends with its function: it commits when the function resolves, and rolls back when it throws";

/** Whether any of a text's statements begins or ends a transaction. */
function controlsTransaction(text: string): boolean {
  return statementsIn(text).some((s) => beginsTransaction(s) || endsTransaction(s));
}

/** An error as kybersql's own reading of it sees it (errors.ts), a lost connection a ConnectionError, the error itself untouched. */
function translated(e: unknown): unknown {
  if (!(e instanceof Error)) return e;
  const look = Object.assign(Object.create(Object.getPrototypeOf(e) as object) as Error, e);
  Object.defineProperties(look, {
    message: { value: e.message, writable: true, configurable: true },
    cause: { value: (e as { cause?: unknown }).cause, writable: true, configurable: true },
  });
  return translate(look);
}

/**
 * The handler of an `sql` whose queries kybersql routes: a read outside a transaction to a replica,
 * where the client has replicas; and as an identity, every query behind the identity's role and
 * settings, on a lane (lanes.ts), or on a connection of its own where it has a signal, since a cancel
 * names a backend and on a lane could stop another caller's statement.
 */
function router(p: Parts, as: As | undefined): Handler {
  const base = p.base;
  /** To postgres.js's own handler, which runs it as postgres.js would, and refuses it once the client has ended. */
  const toBase = (q: Query) => {
    routeOf(q).base = true;
    base(q);
  };
  /** On the primary: as postgres.js sends it, or as an identity. */
  const primary = (q: Query) => {
    if (q.settled) return;
    const route = routeOf(q);
    route.copy = undefined;
    route.ready = false;
    if (!as) return p.isolateCancels && q.aborts ? void alone(p, undefined, q) : toBase(q);
    if (q.aborts) return void alone(p, as, q);
    let last: Behind | undefined;
    let lone = false;
    p.lanes
      .run(
        as,
        (h, as) => {
          // Cancelled between two tries.
          if (route.cancelled) fail(q, cancelled());
          if (q.settled) return Promise.resolve();
          last = behind(h as unknown as PgSql, as, q);
          route.copy = last.sent;
          route.ready = true;
          return last.result;
        },
        () => {
          lone = true;
          return alone(p, as, q);
        },
      )
      .then(
        (x) => {
          if (lone || q.settled) return;
          if (q.parts) return settleBatch(q, Promise.resolve(x), last?.copies);
          q.resolve(x);
        },
        (e) => {
          if (q.settled) return;
          if (q.parts) return settleBatch(q, Promise.reject(e), last?.copies);
          q.reject(e);
        },
      );
  };
  const handler = Object.assign(
    (q: Query) => {
      if (q.settled) return;
      if (routeOf(q).cancelled) return fail(q, cancelled());
      if (p.ending) return toBase(q);
      parseAfresh(p, q);
      if (as && special(q)) {
        if (q.streaming) return fail(q, new TypeError("COPY as an identity is not supported: run it as the client's own role"));
        if (q.onlyDescribe) return toBase(q);
        return void viaTransaction(p, as, q);
      }
      if (q.parts) {
        if (!as) return toBase(q);
        for (const part of q.parts) {
          const text = textOf(part);
          if (text !== undefined && controlsTransaction(text)) return fail(q, generic("UNSAFE_TRANSACTION", AS_TRANSACTION));
        }
        return primary(q);
      }
      if (special(q)) return toBase(q);
      const text = textOf(q);
      // Built again by postgres.js, which reports why it cannot be.
      if (text === undefined) return toBase(q);
      if (as) {
        if (controlsTransaction(text)) return fail(q, generic("UNSAFE_TRANSACTION", AS_TRANSACTION));
        const refusal = refuse(text, false);
        if (refusal) return fail(q, refusal);
        // Several statements in one text, which postgres.js sends with the simple protocol, and a batch would refuse.
        if (q.options.simple && q.build().values.length === 0 && statementsIn(text).length > 1) return void viaTransaction(p, as, q);
      }
      if (p.replicas && readOnly(text)) return void onReplica(p, p.replicas, q, as, primary);
      primary(q);
    },
    {
      options: base.options,
      debug: base.debug,
      cancel: (q: Query) => {
        const route = routeOf(q);
        if (route.base) return base.cancel!(q);
        if (q.settled) return Promise.resolve();
        route.cancelled = true;
        // Sent: the cancel goes to the server, once a replica's checks ahead of the copy have answered.
        if (route.copy) return route.ready && !route.copy.settled ? route.copy.cancel!() : Promise.resolve();
        // Not sent, and it will not be. One not yet run is refused when it runs, as postgres.js refuses it.
        if (q.executed) fail(q, cancelled());
        return Promise.resolve();
      },
    },
  );
  return handler;
}

/**
 * Runs a query on a connection of its own: as an identity, behind the identity's role and settings,
 * with the session put back right behind it. Closes the connection instead where a cancel was sent,
 * since its request can arrive after the statement has ended.
 */
async function alone(p: Parts, as: As | undefined, q: Query): Promise<void> {
  const route = routeOf(q);
  let h: PgSql;
  try {
    h = await p.pg.reserve();
  } catch (e) {
    return fail(q, e);
  }
  if (q.settled) return void h.release();
  const b = as ? behind(h, as, q) : sentOn(h, q);
  route.copy = b.sent;
  route.ready = true;
  const reset = as ? settled(control(h as never, SESSION_RESET)) : undefined;
  const at = settled(b.result);
  try {
    await (q.parts ? settleBatch(q, b.result, b.copies) : settleFrom(q, b.result));
  } finally {
    if (route.cancelled) void close(h as never, 1);
    else {
      if (reset) await putBack(h as never, reset, (await at).at);
      h.release();
    }
  }
}

/**
 * A query as an identity inside a transaction of its own that sets the identity: one that streams its
 * rows, and a text of several statements, which postgres.js sends with the simple protocol.
 */
async function viaTransaction(p: Parts, as: As, q: Query): Promise<void> {
  const route = routeOf(q);
  try {
    await beginAs(p, as, "", (tx: PgSql) => {
      if (q.settled) return;
      const c = copyOn(tx, q);
      route.copy = c;
      route.ready = true;
      return settleFrom(q, c.execute());
    });
  } catch (e) {
    fail(q, e);
  }
}

/**
 * Reads a query on a replica, once the replica has replayed the primary's position for it
 * (replicas.ts), and through `primary` where it has not, or cannot answer. A cancel goes to the copy only once
 * the checks pipelined ahead of it have answered, since a cancel names the backend; one that came
 * before keeps the query off the primary too.
 */
async function onReplica(p: Parts, replicas: Replicas, q: Query, as: As | undefined, primary: (q: Query) => void): Promise<void> {
  const route = routeOf(q);
  const fallBack = () => {
    if (q.settled) return;
    if (route.cancelled) return fail(q, cancelled());
    primary(q);
  };
  const replica = replicas.pick();
  if (!replica) return fallBack();
  const position = await replicas.position();
  if (q.settled) return;
  if (!position) return fallBack();
  let h: Awaited<ReturnType<typeof reserveReplica>>;
  try {
    h = await reserveReplica(replica, undefined);
  } catch {
    replicas.skip(replica);
    return fallBack();
  }
  if (!h) return fallBack();
  if (q.settled) return void h.release();
  let learned: Awaited<ReturnType<typeof learnReplica>>;
  try {
    learned = await learnReplica(replicas, replica, h, position);
  } catch {
    learned = undefined;
  }
  if (learned !== "ok") {
    if (learned === undefined) replicas.skip(replica);
    void close(h, 0);
    return fallBack();
  }
  if (q.settled) return void h.release();
  const on = h as unknown as PgSql;
  const check = checkReplica(replicas, replica, h, position);
  const b = as ? behind(on, as, q) : undefined;
  const copy = b ? b.sent : copyOn(on, q).execute();
  const result: Promise<unknown> = b ? b.result : copy;
  route.copy = copy;
  const reset = as ? settled(control(h, SESSION_RESET)) : undefined;
  const ranAt = settled(result);
  const outcome = result.then(
    (value: unknown) => ({ value }),
    (error: unknown) => ({ error }),
  );
  let cancelSent = false;
  const giveBack = async () => {
    await outcome;
    if (cancelSent) void close(h, 1);
    else {
      if (reset) await putBack(h, reset, (await ranAt).at);
      h.release();
    }
  };
  const verdict = await check.verdict;
  if (verdict !== "ok") {
    if (verdict === "off") replicas.skip(replica);
    cancelSent = true;
    void copy.cancel!().catch(() => {});
    void giveBack();
    return fallBack();
  }
  route.ready = true;
  if (route.cancelled) (cancelSent = true), void copy.cancel!().catch(() => {});
  const done = await outcome;
  cancelSent ||= !!route.cancelled;
  await giveBack();
  if (q.settled) return;
  if ("value" in done) return q.resolve(done.value);
  // A lost connection is the replica's.
  const seen = translated(done.error);
  if (replicaGone(seen)) replicas.skip(replica);
  if (!replicaFault(seen)) return q.reject(done.error);
  fallBack();
}

// ---- Transactions as an identity ---------------------------------------------------------------

/**
 * A transaction as an identity: postgres.js's `sql.begin`, on a connection reserved from the pool,
 * which sets the identity once after its BEGIN and puts the session back after its COMMIT or
 * ROLLBACK, so that what COMMIT runs (a deferred trigger) runs as the identity, and nothing the
 * transaction left on the session reaches the pool's next statement there. Its scope is postgres.js's
 * own (index.js's `scope`): savepoints, nested `begin`, `rollback()`, `prepare()`, an array of queries
 * returned pipelined, and queries after its end refused.
 */
async function beginAs(p: Parts, as: As, mode: unknown, fn: unknown): Promise<unknown> {
  if (fn === undefined) (fn = mode), (mode = "");
  const h: PgSql = await p.pg.reserve();
  const send = handlerOf(h);
  let savepoints = 0;
  let prepare: string | null = null;
  /** Begun, and not yet committed or rolled back. */
  let open = false;
  try {
    const began = control(h as never, `begin ${String(mode).replace(/[^a-z ]/gi, "")}`);
    const set = execute(h as never, as.text, as.params);
    set.catch(() => {});
    await began;
    open = true;
    await set;
    return await scope(fn as Fn);
  } finally {
    if (open) await control(h as never, "rollback").catch(() => {});
    await putBack(h as never, settled(control(h as never, SESSION_RESET)), 0);
    h.release();
  }

  async function scope(fn: Fn, name?: string, inside = false, above: () => boolean = () => false, outer: () => boolean = () => false): Promise<unknown> {
    let uncaught: unknown;
    let result: unknown;
    let rolled: Promise<void> | null = null;
    let after: Error | null = null;
    let ending = false;
    if (above()) throw rolledBack();
    const stopped = () => !!rolled || above();
    const over = () => ending || outer();
    const handler: Handler = Object.assign(
      (q: Query) => {
        if (stopped()) return q.reject(after || (after = rolledBack()));
        if (over()) return q.reject(generic("UNSAFE_TRANSACTION", "The transaction has ended"));
        q.catch((e: unknown) => uncaught || (uncaught = e));
        // A COMMIT or ROLLBACK of its own would end the transaction that sets the identity, and what followed would run without it.
        if ((q.parts ?? [q]).some((x) => statementsIn(textOf(x) ?? "").some(endsTransaction))) return fail(q, new TypeError(ENDS_TRANSACTION));
        parseAfresh(p, q);
        send(q);
      },
      { options: send.options, debug: send.debug, cancel: send.cancel },
    );
    const scoped = sqlOf(p, handler);
    scoped.savepoint = savepoint;
    scoped.begin = nested;
    scoped.rollback = () => rolled || (rolled = control(h as never, name ? `rollback to ${identifier(name)}` : "rollback").then(() => {}));
    scoped.prepare = (x: string) => {
      if (inside) throw generic("NESTED_TRANSACTION_MODE", "A nested transaction can not be prepared, only the outermost one");
      prepare = x.replace(/[^a-z0-9$\-_. ]/gi, "");
    };
    if (name) await control(h as never, `savepoint ${identifier(name)}`);
    try {
      result = await new Promise((resolve, reject) => {
        const x = fn(scoped);
        Promise.resolve(Array.isArray(x) ? Promise.all(x) : x).then(resolve, reject);
      });
      if (uncaught && !stopped()) throw uncaught;
    } catch (error) {
      ending = true;
      if (stopped()) await (rolled as Promise<void> | null)?.catch(() => {});
      // On a connection that has closed there is nothing to roll back, and the body's error is the one to report, as postgres.js reports it.
      else
        await control(h as never, name ? `rollback to ${identifier(name)}` : "rollback").catch((e: unknown) => {
          if (!(e instanceof ConnectionError)) throw e;
        });
      if (!name) open = false;
      throw (error as { code?: string }).code === "25P02" && uncaught ? uncaught : error;
    }
    if (stopped()) {
      await rolled;
      if (!name && rolled) open = false;
      if (after) throw after;
      return result;
    }
    if (!name) {
      ending = true;
      const tag = await control(h as never, prepare ? `prepare transaction '${prepare.replace(/'/g, "''")}'` : "commit");
      open = false;
      if (!prepare && tag !== "COMMIT") throw generic("TRANSACTION_ROLLED_BACK", "The server rolled back the transaction instead of committing it");
    }
    return result;

    function savepoint(name: unknown, fn?: unknown): Promise<unknown> {
      // A query written as a template, in a savepoint of its own, as postgres.js takes it.
      if (name && Array.isArray((name as { raw?: unknown }).raw)) {
        const a = [...arguments] as [unknown, ...unknown[]];
        return savepoint((s: PgSql) => s(...a));
      }
      if (fn === undefined) (fn = name), (name = null);
      return scope(fn as Fn, `s${savepoints++}${name ? `_${name}` : ""}`, false, stopped, over);
    }

    function nested(inner: unknown, fn?: unknown): Promise<unknown> {
      if (fn === undefined) (fn = inner), (inner = "");
      if (normal(inner) && normal(inner) !== normal(mode)) throw generic("NESTED_TRANSACTION_MODE", "A nested transaction runs in a savepoint, which can not change the transaction mode");
      return scope(fn as Fn, `s${savepoints++}`, true, stopped, over);
    }
  }
}

function rolledBack(): Error {
  return generic("TRANSACTION_ROLLED_BACK", "The query was not sent, the transaction was rolled back with sql.rollback()");
}

function normal(x: unknown): string {
  return String(x || "")
    .toLowerCase()
    .replace(/[^a-z ]/g, "")
    .replace(/\s+/g, " ")
    .trim();
}

function identifier(x: string): string {
  return `"${x.replace(/"/g, '""')}"`;
}

/**
 * An `sql` whose queries go to `handler`, as postgres.js's `Sql(handler)` makes one: its own queries
 * and those of `unsafe`, `file` and `batch`, and the instance's helpers, which run nothing. Its
 * queries refuse `watch`: it is a transaction's.
 */
function sqlOf(p: Parts, handler: Handler): PgSql {
  const inner = p.pg;
  const mark = <Q extends Query>(q: Q): Q => watchable(q, inTransactionWatch);
  const sql: PgSql = callable(
    function sql(strings: unknown, ...args: unknown[]) {
      return Array.isArray((strings as { raw?: unknown })?.raw) ? mark(located(new p.Query(strings as string[], args, handler))) : inner(strings, ...args);
    },
    inner,
    {
      unsafe(string: string, args: unknown = [], options: unknown = {}) {
        if (arguments.length === 2 && !Array.isArray(args)) (options = args), (args = []);
        const o = options as { simple?: boolean };
        return mark(new p.Query([string], args as unknown[], handler, { prepare: false, ...o, simple: "simple" in o ? o.simple : (args as unknown[]).length === 0 }));
      },
      file: (path: unknown, args?: unknown, options?: unknown) => fileQuery(p, handler, path, args, options),
      batch(queries: Query[]) {
        if (!Array.isArray(queries)) throw generic("BATCH_NOT_ARRAY", "sql.batch takes an array of queries");
        queries.forEach((x, i) => {
          if (!(x instanceof p.Query)) throw generic("BATCH_NOT_QUERY", `Item ${i} of the batch is not a query`);
          if (x.executed) throw generic("BATCH_EXECUTED", `Item ${i} of the batch has already run`);
          if (special(x)) throw generic("BATCH_UNSUPPORTED", `Item ${i} of the batch is a cursor, stream, forEach or describe`);
        });
        const q = new p.Query([], [], handler, {});
        q.parts = queries;
        queries.forEach((x) => ((x.executed = true), (x.cancel = () => q.cancel!())));
        return q;
      },
      notify: async (channel: string, payload: unknown) => await sql`select pg_notify(${channel}, ${`${payload}`})`,
      query: (q: unknown, input?: unknown, options?: { signal?: AbortSignal }) => standardRun(sql, inner, q, input, options),
      watch: inTransactionWatch,
    },
  );
  for (const key of ["listen", "subscribe", "largeObject", "reserve", "end", "close", "begin", "as", Symbol.asyncDispose]) delete sql[key];
  return sql;
}
