// kybersql: a Postgres client whose queries can also be read live. Its statements go through
// postgres.js (client.ts); its values (values.ts), Standard Queries and live queries (live.ts) are
// its own, and nothing of postgres.js is on its public types.
//
//   const db = new Postgres(process.env.DATABASE_URL, { max: 10 });
//   const todos = await db.query(listTodos, { owner });                                   // any Standard Query, such as a Reylo import
//   const rows = await db.query<{ n: bigint }>("select count(*) as n from todos where owner = $1", [owner]);   // plain SQL, its row typed by hand
//   await db.transaction(async (tx) => { await tx.query(addTodo, { owner, title }); });
//   await using live = await db.watch(listTodos, { owner }, { onAdded(e) {} });           // the same query, live
//   await db.end();
import { type As, as as identityAs, type Cancel, connect, control, endsTransaction, execute, executeRows, refuse, SESSION_RESET, writes, type Field, type Link, type Naming, type PgHandle, type Typed } from "./client.ts";
import { Lanes } from "./lanes.ts";
import { LiveManager, type LiveQuery, sameColumns, staleColumns, type Statement, type WatchOptions } from "./live.ts";
import { type Options, resolve } from "./options.ts";
import { checkReplica, learnReplica, readOnly, replicaFault, replicaGone, Replicas, reserveReplica } from "./replicas.ts";
import { type PostgresQuery, type StandardQueryV1, standardQuery, type StandardTypedV1 } from "./standard.ts";
import { type Decoder, encode, FIRST_CREATED_OID, Types } from "./values.ts";

import { ConnectionError, translate } from "./errors.ts";
export { ConnectionError, PostgresError } from "./errors.ts";
export type { LiveBatch, LiveEvent, LiveQuery, LiveQueryOptions, LiveStatus, LiveWait, RowEvent, SyncOptions, ValueEvent, WatchHandlers, WatchOptions } from "./live.ts";
export { LiveError } from "./live.ts";
export type { Options } from "./options.ts";
export type { PostgresQuery, StandardQueryV1, StandardTypedV1 } from "./standard.ts";

/** A row of SQL written by hand: each column by name, decoded by its type. */
export type Row = Record<string, unknown>;

/** What a statement takes with the call. */
export interface QueryOptions {
  /** Cancels the statement when aborted: it rejects with the signal's reason once the server has stopped it. `AbortSignal.timeout(ms)` is a timeout for one call. */
  signal?: AbortSignal;
}

/**
 * Why a Standard Query cannot be watched: its output is a list, and its query does not say its
 * order is total (`ordered: true`), so its rows' positions would not be the result's.
 */
export interface WatchNeedsATotalOrder {
  /** The property's name is the message, which the type check shows as the property it misses. */
  readonly "A watched list needs a total order: end its ORDER BY with a column unique among its rows, so that its query is ordered: true": true;
}

/**
 * Whether a Standard Query's result is a list of rows: not where its type says the statement returns
 * one row at most, since that row's value may be an array, else by whether its output is an array.
 */
export type ListResult<Q extends PostgresQuery> = Q["~standard"]["query"] extends { readonly cardinality: "one" | "maybeOne" | "none" }
  ? false
  : [StandardTypedV1.InferOutput<Q>] extends [readonly unknown[]]
    ? true
    : false;

/** `Q`, when it can be watched: its output is one row or a value, or a list its query orders totally. */
export type Watchable<Q extends PostgresQuery> = 0 extends 1 & StandardTypedV1.InferOutput<Q>
  ? Q
  : [ListResult<Q>] extends [true]
    ? Q["~standard"]["query"] extends { readonly ordered: true }
      ? Q
      : WatchNeedsATotalOrder
    : Q;

/**
 * Whom statements run as: a role the client's own may `SET ROLE` to, and settings for it
 * (`{ "request.jwt.claims": … }`), so that row-level security filters each as that user's own.
 */
export interface Identity {
  role?: string;
  settings?: Record<string, string>;
}

/** What `db.as()` gives: the client's statements, live queries and transactions, each run as an identity, over the client's own pool. */
export interface Queryable {
  /** A statement as text, with `$1`, `$2` placeholders and its row typed by hand: every row the statement returned. */
  query<R = Row>(text: string, params?: readonly unknown[], options?: QueryOptions): Promise<R[]>;
  /** A Standard Query, such as a Reylo `.sql` import: its input in, its output back. */
  query<Q extends PostgresQuery>(query: Q, ...args: [...StandardQueryV1.InferArgs<Q>, options?: QueryOptions]): Promise<StandardTypedV1.InferOutput<Q>>;
  /** A statement as text, live, its row typed by hand. */
  watch<R = Row>(text: string, params?: readonly unknown[], options?: WatchOptions<R[]>): Promise<LiveQuery<R[]>>;
  /** A Standard Query, live. */
  watch<Q extends PostgresQuery>(
    query: Watchable<Q>,
    ...args: [...StandardQueryV1.InferArgs<Q>, options?: WatchOptions<StandardTypedV1.InferOutput<Q>, ListResult<Q>>]
  ): Promise<LiveQuery<StandardTypedV1.InferOutput<Q>, ListResult<Q>>>;
  /** An interactive transaction, every statement in it as the identity. */
  transaction<T>(fn: (tx: Transaction) => Promise<T>, options?: TransactionOptions): Promise<T>;
}

/** A transaction, or a savepoint inside one: the statements it runs, and transactions nested in it. */
export interface Transaction {
  /** A statement as text, with `$1`, `$2` placeholders and its row typed by hand: every row the statement returned. */
  query<R = Row>(text: string, params?: readonly unknown[], options?: QueryOptions): Promise<R[]>;
  /** A Standard Query, such as a Reylo `.sql` import: its input in, its output back. */
  query<Q extends PostgresQuery>(query: Q, ...args: [...StandardQueryV1.InferArgs<Q>, options?: QueryOptions]): Promise<StandardTypedV1.InferOutput<Q>>;
  /** A savepoint: released when `fn` resolves, rolled back to when it throws, the transaction around it going on either way. */
  transaction<T>(fn: (tx: Transaction) => Promise<T>): Promise<T>;
}

export interface TransactionOptions {
  isolationLevel?: "ReadUncommitted" | "ReadCommitted" | "RepeatableRead" | "Serializable";
  readOnly?: boolean;
  deferrable?: boolean;
}

/** How a client reads rows written by hand: each column's decoder by its type, the created types learned from the catalog. */
interface RowDecoder {
  /** Rows of the server's text, decoded: a live query's, or any client's whose parsers are not kybersql's. */
  decode(rows: (string | null)[][], fields: Field[]): Row[];
  /** Rows postgres.js built with kybersql's decoders, the columns of created types decoded in place. */
  direct(rows: Record<string, unknown>[], fields: Field[]): Row[];
  /**
   * Learns the types the database created among the columns, through `h` (`shared` when it is the
   * pool); undefined when every one is known, and rejects when the catalog query fails.
   */
  learn(fields: Field[], h: PgHandle, shared: boolean): Promise<void> | undefined;
}

/** Builds one row from its values' text and each column's decoder. */
type RowBuilder = (raw: (string | null)[], decoders: Decoder[]) => Row;

/** The builders of the result shapes met so far, by column names; a client that writes SQL as it goes keeps the latest thousand. */
const builders = new Map<string, RowBuilder>();

/**
 * A row builder for these column names: an object literal with a property per column, so that
 * every row of a shape shares one hidden class. A name is a computed key, so `__proto__` is an own
 * property like any other, never the row's prototype (a JSON value there would lend its keys to
 * the row). A name that repeats keeps its last column, as an assignment would.
 */
function builder(fields: Field[]): RowBuilder {
  let key = "";
  for (const f of fields) key += `${f.name.length}:${f.name}`;
  let b = builders.get(key);
  if (b === undefined) {
    const props = fields.map((f, i) => `[${JSON.stringify(f.name)}]: raw[${i}] === null ? null : d[${i}](raw[${i}])`);
    b = new Function("raw", "d", `return { ${props.join(", ")} };`) as RowBuilder;
    if (builders.size >= 1000) builders.clear();
    builders.set(key, b);
  }
  return b;
}

function rowDecoder(types: Types): RowDecoder {
  return {
    /** Rows written by hand, as objects whose values are decoded by each column's type. */
    decode(rows, fields) {
      const decoders = new Array<Decoder>(fields.length);
      for (let i = 0; i < fields.length; i++) decoders[i] = types.decoder(fields[i]!.type);
      const build = builder(fields);
      const out = new Array<Row>(rows.length);
      for (let r = 0; r < rows.length; r++) out[r] = build(rows[r]!, decoders);
      return out;
    },
    direct(rows, fields) {
      for (let i = 0; i < fields.length; i++) {
        const f = fields[i]!;
        if (f.type < FIRST_CREATED_OID) continue;
        // Of two columns with one name the row holds the last.
        if (fields.findIndex((g, j) => j > i && g.name === f.name) !== -1) continue;
        const d = types.decoder(f.type);
        if ((d as { identity?: boolean }).identity) continue;
        const name = f.name;
        for (const row of rows) {
          const v = row[name];
          if (v !== null && v !== undefined) row[name] = d(v as string);
        }
      }
      return rows as Row[];
    },
    learn(fields, h, shared) {
      const oids = fields.map((f) => f.type);
      if (types.missing(oids).length === 0) return undefined;
      return types.learn(oids, (q) => execute(h, q, []).then((r) => r.rows), shared);
    },
  };
}

/** A Standard Query's members, refused when the query is for another database. */
function postgresQuery(value: unknown): StandardQueryV1.Query {
  const q = standardQuery(value);
  if (!q) throw new TypeError("query and watch take a Standard Query or a string");
  if (q.dialect !== "postgres") throw new TypeError(`This query is written for ${q.dialect}, not postgres`);
  return q;
}

/** A Standard Query and its input as a statement: `encode` binds, `decode` maps every row. */
function fromStandard<T>(value: unknown, input: unknown, cancel: Cancel | undefined): Statement<T> {
  const q = postgresQuery(value);
  const params = q.encode(input);
  if (params.length === 0 && typeof input === "object" && input !== null && Object.keys(input).length > 0)
    throw new TypeError("This query takes no input, so what was passed for it would be dropped: options go after it, as query(q, undefined, { signal })");
  for (const p of params)
    if (p !== null && typeof p !== "string") throw new TypeError(`A Postgres query's encode must return text or null, not ${typeof p}`);
  return { text: q.text, params: params as (string | null)[], decode: (rows) => q.decode(rows) as T, cancel, source: q, ...(q.key ? { key: q.key } : {}), ordered: q.ordered === true, ...(q.cardinality ? { cardinality: q.cardinality } : {}), ...typedOf<T>(q) };
}

/** A statement as text and its parameters: each value bound as text, every row decoded by its columns' types. */
function fromText(text: string, params: unknown, cancel: Cancel | undefined, rows: RowDecoder): Statement<any> {
  if (params !== undefined && !Array.isArray(params)) throw new TypeError("A statement's parameters are an array, one value per placeholder");
  return { text, params: params === undefined ? [] : params.map(encode), decode: rows.decode, learn: rows.learn, direct: rows.direct, cancel, source: rows, rowwise: true };
}

/** What `query` and `watch` take, as a statement: a string with an array, or a Standard Query with its input. */
function statementOf(q: unknown, input: unknown, signal: AbortSignal | undefined, rows: RowDecoder): Statement<any> {
  const cancel = signal ? { signal } : undefined;
  return typeof q === "string" ? fromText(q, input, cancel, rows) : fromStandard(q, input, cancel);
}

/** A typed query's columns as parsers, one function for the query, each column by its name. */
function parsersOf(columns: readonly StandardQueryV1.Column[]): Typed {
  const decoders = new Map(columns.map((c) => [c.name, c.decode.bind(c) as (text: string) => unknown]));
  return { parsers: (c) => decoders.get(c.name) ?? null };
}

/** What a query's members give for decoding each value once, kept per query; none where two columns share a name, which rows keyed by name cannot hold. */
const typings = new WeakMap<object, { decoders: Typed; names: readonly string[] } | null>();
function typedOf<T>(q: StandardQueryV1.Query): { typed?: NonNullable<Statement<T>["typed"]> } {
  const columns = q.columns;
  const output = q.output;
  if (!columns || typeof output !== "function") return {};
  let t = typings.get(q);
  if (t === undefined) {
    const names = columns.map((c) => c.name);
    t = new Set(names).size === names.length ? { decoders: parsersOf(columns), names } : null;
    typings.set(q, t);
  }
  return t ? { typed: { ...t, output: (rows) => output.call(q, rows) as T } } : {};
}

/**
 * Runs a statement on a postgres.js handle (`shared` when it is the pool): its rows as text, the
 * created types among its columns learned, then decoded. The statement has run by the time a type
 * is looked up, and may have written: a lookup that fails leaves those columns their text, as
 * every other type the client does not know is, rather than reporting a statement that ran as one
 * that failed. The next result with that type looks it up again.
 */
function run<T>(h: PgHandle, link: Link, s: Statement<T>, where: Naming["where"], as?: As): Promise<T> {
  const cancel = s.cancel;
  if (cancel?.signal.aborted) return Promise.reject(cancel.signal.reason);
  const shared = where === "pool";
  const unnamed = link.naming[where].unnamed;
  // A statement that writes with parameters is parsed afresh each time: a named one keeps the parameter types of its first parse, so after a column is retyped a value could be stored as another.
  const naming = (unnamed.size > 0 && unnamed.has(s.text)) || (s.params.length > 0 && writes(s.text)) ? undefined : link.naming[where];
  const typed = s.typed;
  if (typed) return executeRows(h, s.text, s.params, shared, (r) => typed.output(sameColumns(r.fields, typed.names) ? r.rows : stale(r.fields, typed.names)), typed.decoders, cancel, naming, as);
  const direct = s.direct;
  if (direct)
    return executeRows(
      h,
      s.text,
      s.params,
      shared,
      (r) => {
        const learning = s.learn?.(r.fields, h, shared);
        if (!learning) return direct(r.rows, r.fields);
        return learning.then(
          () => direct(r.rows, r.fields),
          () => direct(r.rows, r.fields),
        );
      },
      undefined,
      cancel,
      naming,
      as,
    );
  return execute(h, s.text, s.params, shared, cancel, naming, as).then((r) => {
    const learning = s.learn?.(r.fields, h, shared);
    if (!learning) return s.decode(r.rows, r.fields);
    return learning.then(
      () => s.decode(r.rows, r.fields),
      () => s.decode(r.rows, r.fields),
    );
  });
}

/**
 * The settings that change the text of a value this client decodes (values.ts), so that a value
 * would read as another, or as its text: DateStyle (dates and timestamps), IntervalStyle
 * (intervals), extra_float_digits (a float's digits, below 1 fewer than it holds), and
 * client_encoding (every value, read as UTF-8). bytea_output is not among them: both of its forms
 * are read. TimeZone is not either: a timestamptz is read as the instant its offset says.
 */
const DECODING = new Set(["datestyle", "intervalstyle", "extra_float_digits", "client_encoding"]);

/** An identity as set_config's names and values, refused where it is not one; undefined where it sets nothing. */
function identityOf(identity: unknown): As | undefined {
  if (identity === null || typeof identity !== "object") throw new TypeError("as() takes an identity: { role, settings }");
  const { role, settings, ...rest } = identity as Identity;
  const extra = Object.keys(rest);
  if (extra.length) throw new TypeError(`An identity has a role and settings, not ${extra.join(", ")}`);
  if (role !== undefined && (typeof role !== "string" || role === "")) throw new TypeError("An identity's role is a role's name");
  const names: string[] = [];
  const values: string[] = [];
  if (role !== undefined) names.push("role"), values.push(role);
  for (const [name, value] of Object.entries(settings ?? {})) {
    if (typeof value !== "string") throw new TypeError(`An identity's setting ${name} is text, not ${typeof value}`);
    if (name.toLowerCase() === "role" || name.toLowerCase() === "session_authorization") throw new TypeError(`An identity's role is its role, not the setting ${name}`);
    if (DECODING.has(name.toLowerCase())) throw new TypeError(`An identity cannot set ${name}, which changes the text this client reads a value from`);
    names.push(name);
    values.push(value);
  }
  return names.length ? identityAs(names, values) : undefined;
}

/**
 * Gives a reserved connection back closed: left in a transaction, postgres.js closes it on release.
 * `cancels` is how many cancel requests may still reach it, each of which can stop one BEGIN.
 */
async function close(h: PgHandle & { release(): void }, cancels = 0): Promise<void> {
  for (let i = 0; i <= cancels; i++) if (await control(h, "begin").then(() => true, () => false)) break;
  h.release();
}

/**
 * Runs a statement with a signal on a connection of its own. A cancel request names a backend, not a
 * statement: pipelined, it could stop whatever runs next there, another caller's write among them,
 * and a statement already on the wire behind a slow one could not be taken back. Here nothing is
 * behind it. Once its abort has sent one, the connection is closed rather than given back: the
 * request can still arrive after the statement has ended (postgres.js stops waiting for the server
 * to take it after its cancel_timeout), and would stop whatever ran there next.
 */
async function alone<T>(link: Link, s: Statement<T>, as?: As): Promise<T> {
  const cancel = s.cancel;
  const signal = cancel?.signal;
  if (signal?.aborted) throw signal.reason;
  const refusal = refuse(s.text, true);
  if (refusal) throw refusal;
  const h = await new Promise<Awaited<ReturnType<Link["sql"]["reserve"]>>>((resolve, reject) => {
    const abort = () => reject(signal!.reason);
    signal?.addEventListener("abort", abort, { once: true });
    link.sql.reserve().then(
      (h) => {
        signal?.removeEventListener("abort", abort);
        // Aborted while it waited for a connection: it has been told, and the connection was never used.
        if (signal?.aborted) h.release();
        else resolve(h);
      },
      (e) => {
        signal?.removeEventListener("abort", abort);
        reject(translate(e));
      },
    );
  });
  const ran = run(h, link, s, "alone", as);
  // As an identity, the session is put back once the statement's transaction has ended, pipelined right behind it on this connection, whatever its outcome.
  const reset = as ? settled(control(h, SESSION_RESET)) : undefined;
  const ranAt = settled(ran);
  try {
    return await ran;
  } finally {
    // Closed, the session goes with it: nothing to put back.
    if (cancel?.request) void close(h, 1);
    else {
      if (reset) await putBack(h, reset, (await ranAt).at);
      h.release();
    }
  }
}

/**
 * Whether a statement may be read on a replica, by its text (replicas.ts): SQL written by hand and a
 * Standard Query alike. Where a Standard Query comes to say for itself whether it reads or writes,
 * this is the one place to take its word.
 */
function readsOnReplica(s: Statement<unknown>): boolean {
  return readOnly(s.text);
}

/**
 * Runs a statement that only reads on a replica, once the replica has replayed the primary's
 * position for it (replicas.ts), and through `primary` where it has not, or cannot answer: no
 * replica to be had, no position, no connection within a moment, a check that failed or did not
 * answer in time, or the replica's own error (replicaFault). The statement's own error, on a replica
 * that passed the checks, is the statement's. A connection reserved for it alone, as `alone` does,
 * so that no other caller's statement waits behind the wait: the checks and the statement are
 * pipelined on it, and as an identity the session is put back right behind them.
 *
 * A cancel request names the backend, and sent while the checks run would stop them instead of the
 * statement, so the statement is cancelled only once they have answered: by its signal, or because
 * they failed, and then the read runs on the primary without waiting for the replica's answer.
 */
async function onReplica<T>(replicas: Replicas, s: Statement<T>, as: As | undefined, primary: () => Promise<T>): Promise<T> {
  const signal = s.cancel?.signal;
  if (signal?.aborted) throw signal.reason;
  const replica = replicas.pick();
  if (!replica) return primary();
  const position = await replicas.position();
  if (signal?.aborted) throw signal.reason;
  if (!position) return primary();
  let h: Awaited<ReturnType<typeof reserveReplica>>;
  try {
    h = await reserveReplica(replica, signal);
  } catch (e) {
    if (signal?.aborted) throw signal.reason;
    replicas.skip(replica);
    return primary();
  }
  // Busy with as many reads as its pool holds: this one runs on the primary, and the replica is not passed over.
  if (!h) return primary();
  let learned: Awaited<ReturnType<typeof learnReplica>>;
  try {
    learned = await learnReplica(replicas, replica, h, position);
  } catch (e) {
    learned = undefined;
  }
  if (learned !== "ok") {
    // Did not answer in time, or failed: whatever it is still doing, the connection is not given back to be used.
    if (learned === undefined) replicas.skip(replica);
    void close(h, 0);
    if (signal?.aborted) throw signal.reason;
    return primary();
  }
  const check = checkReplica(replica, h, position);
  const gate = new AbortController();
  const cancel: Cancel = { signal: gate.signal };
  const ran = run(h, replica.link, { ...s, cancel }, "alone", as);
  const reset = as ? settled(control(h, SESSION_RESET)) : undefined;
  const ranAt = settled(ran);
  const outcome = ran.then(
    (value) => ({ value }),
    (error: unknown) => ({ error }),
  );
  /** Gives the connection back once the statement and the reset behind it have answered, or closes it where a cancel request may reach it yet. */
  const giveBack = async () => {
    await outcome;
    if (cancel.request) void close(h, 1);
    else {
      if (reset) await putBack(h, reset, (await ranAt).at);
      h.release();
    }
  };
  const abort = () => void check.verdict.then(() => gate.abort(signal!.reason));
  signal?.addEventListener("abort", abort, { once: true });
  // Aborted while the replica's version was asked: the listener came too late to hear it.
  if (signal?.aborted) abort();
  const verdict = await check.verdict;
  if (verdict !== "ok") {
    signal?.removeEventListener("abort", abort);
    if (verdict === "off") replicas.skip(replica);
    gate.abort(new Error("The replica has not replayed the primary's position"));
    void giveBack();
    if (signal?.aborted) throw signal.reason;
    return primary();
  }
  let result: { value: T } | { error: unknown };
  try {
    result = await outcome;
  } finally {
    signal?.removeEventListener("abort", abort);
    await giveBack();
  }
  if (signal?.aborted) throw signal.reason;
  if ("value" in result) return result.value;
  if (replicaGone(result.error)) replicas.skip(replica);
  if (!replicaFault(result.error)) throw result.error;
  return primary();
}

/** Runs a statement as an identity on one of the client's lanes (lanes.ts), pipelined with others' there. */
function onLane<T>(lanes: Lanes, link: Link, s: Statement<T>, as: As): Promise<T> {
  const refusal = refuse(s.text, true);
  if (refusal) return Promise.reject(refusal);
  return lanes.run(as, (h, as) => run(h, link, s, "alone", as), () => alone(link, s, as));
}

/** A promise's outcome, and when it came: rejecting never. */
function settled(p: Promise<unknown>): Promise<{ ok: boolean; at: number }> {
  return p.then(
    () => ({ ok: true, at: performance.now() }),
    () => ({ ok: false, at: performance.now() }),
  );
}

/**
 * Waits for a reset sent behind a statement as an identity, and sends it again where it did not
 * take: it failed (a cancel can land on it, since a cancel names the backend), or something of the
 * statement's ran on the connection after it (a refused plan's rerun). A connection whose session
 * could not be put back is not given back to the pool as it is: it is left in a transaction, which
 * postgres.js closes on release.
 */
async function putBack(h: PgHandle, reset: Promise<{ ok: boolean; at: number }>, after: number): Promise<void> {
  const first = await reset;
  if (first.ok && first.at >= after) return;
  for (let i = 0; i < 2; i++) if ((await settled(control(h, SESSION_RESET))).ok) return;
  await control(h, "begin").catch(() => {});
}



/** A result whose columns are not the ones its query was typed for: the database changed since. */
function stale(fields: readonly Field[], names: readonly string[]): never {
  throw new TypeError(staleColumns(fields, names));
}

const ISOLATION = { ReadUncommitted: "READ UNCOMMITTED", ReadCommitted: "READ COMMITTED", RepeatableRead: "REPEATABLE READ", Serializable: "SERIALIZABLE" };

/** The BEGIN a transaction starts with, its options included. */
function transactionMode(o: TransactionOptions): string {
  let mode = "";
  if (o.isolationLevel) {
    const level = ISOLATION[o.isolationLevel];
    if (!level) throw new TypeError(`isolationLevel "${o.isolationLevel}" is not one of ${Object.keys(ISOLATION).join(", ")}`);
    mode += ` isolation level ${level}`;
  }
  if (o.readOnly !== undefined) mode += o.readOnly ? " read only" : " read write";
  if (o.deferrable !== undefined) mode += o.deferrable ? " deferrable" : " not deferrable";
  return `begin${mode.toLowerCase()}`;
}

/** What a statement on a transaction that has ended rejects with. */
const ended = () => Object.assign(new Error("The transaction has ended"), { code: "UNSAFE_TRANSACTION" });

/** A transaction's statements, on the connection it holds; a nested one's are the same connection's, inside a savepoint. */
class Tx implements Transaction {
  readonly #h: PgHandle;
  readonly #link: Link;
  readonly #rows: RowDecoder;
  /** How many savepoints the whole transaction has made, which names each, and its statements' signals. */
  readonly #made: { n: number; cancels: Cancel[] };
  #ended = false;
  /** The nested transaction open on it, which ends with it. */
  #inner: Tx | undefined;

  constructor(h: PgHandle, link: Link, rows: RowDecoder, made: { n: number; cancels: Cancel[] } = { n: 0, cancels: [] }) {
    this.#h = h;
    this.#link = link;
    this.#rows = rows;
    this.#made = made;
  }

  /** From here it refuses statements: what it was for has committed or rolled back. */
  static end(tx: Tx): void {
    tx.#ended = true;
    if (tx.#inner) Tx.end(tx.#inner);
  }

  /** How many cancel requests its statements' aborts sent: each may reach the connection yet. */
  static cancels(tx: Tx): number {
    return tx.#made.cancels.filter((c) => c.request).length;
  }

  query(q: unknown, input?: unknown, options?: QueryOptions): Promise<any> {
    if (this.#ended) return Promise.reject(ended());
    // It would run inside the nested transaction, and be undone with it after resolving.
    if (this.#inner) return Promise.reject(new TypeError("This transaction has a nested transaction open: run the statement on that one, or await it first"));
    try {
      const s = statementOf(q, input, options?.signal, this.#rows);
      // The COMMIT that follows would answer COMMIT with nothing open, and the function's writes would read as committed.
      if (endsTransaction(s.text)) throw new TypeError("A transaction ends with its function: it commits when the function resolves, and rolls back when it throws");
      if (s.cancel) this.#made.cancels.push(s.cancel);
      return run(this.#h, this.#link, s, "transaction");
    } catch (e) {
      // A value that cannot be bound rejects the statement, as a server's error would, rather than throwing where it is written.
      return Promise.reject(e);
    }
  }

  async transaction<T>(fn: (tx: Transaction) => Promise<T>): Promise<T> {
    if (this.#ended) throw ended();
    // Savepoints are a stack on one connection: a second opened beside the first would end with it.
    if (this.#inner) throw new TypeError("This transaction already has a nested transaction open: await it before starting another");
    const name = `kybersql_${++this.#made.n}`;
    const h = this.#h;
    const inner = new Tx(h, this.#link, this.#rows, this.#made);
    this.#inner = inner;
    const undo = async () => {
      await control(h, `rollback to savepoint ${name}`);
      await control(h, `release savepoint ${name}`);
    };
    try {
      await control(h, `savepoint ${name}`);
      let value: T;
      try {
        value = await fn(inner);
      } catch (e) {
        // Ended before what ends it is sent: a statement issued behind it would run outside it.
        Tx.end(inner);
        if (!this.#ended) await undo().catch(() => {});
        throw e;
      }
      Tx.end(inner);
      if (this.#ended) throw ended();
      try {
        await control(h, `release savepoint ${name}`);
      } catch (e) {
        // A statement in it failed and `fn` caught that: the transaction refuses everything until it is rolled back to here.
        if ((e as { code?: string }).code !== "25P02") throw e;
        await undo();
        throw new Error("The nested transaction did not commit: a statement in it failed");
      }
      return value;
    } finally {
      Tx.end(inner);
      this.#inner = undefined;
    }
  }
}

/** A Postgres client: a pool of connections, statements as text or Standard Queries, transactions and live queries. */
/** The client's statements, live queries and transactions, as an identity or as the client's own role. */
class Scope implements Queryable {
  readonly #link: Link;
  readonly #rows: RowDecoder;
  readonly #manager: LiveManager;
  readonly #lanes: Lanes;
  readonly #as: As | undefined;
  readonly #identity: Identity | undefined;
  readonly #replicas: Replicas | undefined;

  constructor(link: Link, rows: RowDecoder, manager: LiveManager, lanes: Lanes, replicas: Replicas | undefined, identity?: Identity) {
    this.#link = link;
    this.#rows = rows;
    this.#manager = manager;
    this.#lanes = lanes;
    this.#replicas = replicas;
    this.#as = identity && identityOf(identity);
    this.#identity = this.#as && identity;
  }

  query(q: unknown, input?: unknown, options?: QueryOptions): Promise<any> {
    try {
      const s = statementOf(q, input, options?.signal, this.#rows);
      const replicas = this.#replicas;
      if (replicas && readsOnReplica(s)) return onReplica(replicas, s, this.#as, () => this.#onPrimary(s));
      return this.#onPrimary(s);
    } catch (e) {
      // A value that cannot be bound rejects the statement, as a server's error would, rather than throwing where it is written.
      return Promise.reject(e);
    }
  }

  /** Runs a statement on the primary: with a signal on a connection of its own, as an identity on a lane, else on the pool. */
  #onPrimary<T>(s: Statement<T>): Promise<T> {
    if (s.cancel) return alone(this.#link, s, this.#as);
    return this.#as ? onLane(this.#lanes, this.#link, s, this.#as) : run(this.#link.sql, this.#link, s, "pool");
  }

  watch(q: unknown, input?: unknown, options?: any): Promise<any> {
    try {
      if (options && "as" in options) throw new TypeError("A live query runs as an identity through as(): db.as({ role, settings }).watch(…)");
      const identity = this.#identity;
      return this.#manager.subscribe(statementOf(q, input, undefined, this.#rows), identity ? { ...(options ?? {}), as: { ...identity } } : (options ?? {}));
    } catch (e) {
      return Promise.reject(e);
    }
  }

  async transaction<T>(fn: (tx: Transaction) => Promise<T>, options: TransactionOptions = {}): Promise<T> {
    const begin = transactionMode(options);
    const link = this.#link;
    // A connection of the pool's for this transaction alone, with kybersql's own BEGIN and COMMIT:
    // a statement that failed and that the function caught (and recovered from, with a
    // savepoint) is the function's business, and only the server's answer to COMMIT says whether
    // the transaction committed. Released, postgres.js closes a connection left in a transaction.
    let h: Awaited<ReturnType<Link["sql"]["reserve"]>>;
    try {
      h = await link.sql.reserve();
    } catch (e) {
      throw translate(e);
    }
    const tx = new Tx(h, link, this.#rows);
    try {
      const began = control(h, begin);
      // The identity for the whole transaction, its savepoints included: local to it, so it ends with it.
      const as = this.#as ? execute(h, this.#as.text, this.#as.params) : undefined;
      let value: T;
      try {
        await began;
        await as;
        value = await fn(tx);
      } catch (e) {
        // Ended before what ends it is sent: a statement issued behind it would run outside the transaction, and persist.
        Tx.end(tx);
        const rolledBack = control(h, "rollback").catch(() => {});
        // As an identity, the session is put back once the transaction has ended: what a rollback leaves (a session's advisory lock, a statement prepared in SQL) too.
        const reset = this.#as ? settled(control(h, SESSION_RESET)) : undefined;
        await rolledBack;
        if (reset) await putBack(h, reset, 0);
        throw e;
      }
      Tx.end(tx);
      // A COMMIT of a failed transaction answers ROLLBACK: it did not commit. What COMMIT runs (a deferred trigger, a WITH HOLD cursor's query) runs as the identity, and the session is put back behind it.
      const committed = control(h, "commit");
      const reset = this.#as ? settled(control(h, SESSION_RESET)) : undefined;
      let tag: string;
      try {
        tag = await committed;
      } finally {
        if (reset) await putBack(h, reset, 0);
      }
      if (tag === "ROLLBACK") throw new Error("The transaction did not commit: a statement in it failed");
      return value;
    } finally {
      // A cancel request a statement's abort sent may arrive yet, and would stop whatever ran there next: the connection is closed instead.
      const cancels = Tx.cancels(tx);
      if (cancels) void close(h, cancels);
      else h.release();
    }
  }
}

export class Postgres {
  readonly #link: Link;
  readonly #rows: RowDecoder;
  readonly #manager: LiveManager;
  /** The connections identities' statements are pipelined on. */
  readonly #lanes: Lanes;
  /** The client's own statements, as its own role. */
  readonly #own: Scope;
  /** The server live queries go to, when not this client's own. */
  readonly #elsewhere: Link | undefined;
  /** The read replicas statements that only read go to, when given. */
  readonly #replicas: Replicas | undefined;

  /** A URL, or options, or both, the options winning; libpq's environment variables fill in what neither names. Connects at the first statement. */
  constructor(url?: string | Options, options: Options = {}) {
    if (typeof url === "object") [url, options] = [undefined, url];
    const max = Math.max(1, options.max ?? 10);
    this.#link = connect(resolve(url, options), max);
    this.#lanes = new Lanes(this.#link.sql, max);
    this.#rows = rowDecoder(new Types());
    const { host: _host, port: _port, database: _database, ...credentials } = options;
    this.#elsewhere = options.watchUrl ? connect(resolve(options.watchUrl, credentials), Math.max(1, options.max ?? 10)) : undefined;
    const replicas = options.replicas;
    if (replicas !== undefined && (!Array.isArray(replicas) || replicas.some((r) => typeof r !== "string" || r === "")))
      throw new TypeError("replicas is a list of URLs, one for each read replica");
    this.#replicas = replicas?.length ? new Replicas(this.#link, replicas.map((r) => connect(resolve(r, credentials), max))) : undefined;
    this.#manager = new LiveManager(this.#link, this.#elsewhere);
    this.#own = new Scope(this.#link, this.#rows, this.#manager, this.#lanes, this.#replicas);
  }

  /** A statement as text, with `$1`, `$2` placeholders and its row typed by hand: every row the statement returned. */
  query<R = Row>(text: string, params?: readonly unknown[], options?: QueryOptions): Promise<R[]>;
  /** A Standard Query, such as a Reylo `.sql` import: its input in, its output back. */
  query<Q extends PostgresQuery>(query: Q, ...args: [...StandardQueryV1.InferArgs<Q>, options?: QueryOptions]): Promise<StandardTypedV1.InferOutput<Q>>;
  query(q: unknown, input?: unknown, options?: QueryOptions): Promise<any> {
    return this.#own.query(q, input, options);
  }

  /**
   * A statement as text, live, its row typed by hand: resolves once its first result is in, with a
   * handle to it, then delivers every commit that changes it as events, as a Standard Query's does.
   * Nothing checks that its order is total: its ORDER BY should end with a column unique among its rows.
   */
  watch<R = Row>(text: string, params?: readonly unknown[], options?: WatchOptions<R[]>): Promise<LiveQuery<R[]>>;
  /**
   * A Standard Query, live: resolves once its first result is in, with a handle to it (its
   * `initialData` and its current `data`), then delivers every commit that changes the result as
   * events, to the handlers in `options` and to the handle's readers. A list must be ordered
   * totally: its query's type says so, and one that does not is refused.
   */
  watch<Q extends PostgresQuery>(
    query: Watchable<Q>,
    ...args: [...StandardQueryV1.InferArgs<Q>, options?: WatchOptions<StandardTypedV1.InferOutput<Q>, ListResult<Q>>]
  ): Promise<LiveQuery<StandardTypedV1.InferOutput<Q>, ListResult<Q>>>;
  watch(q: unknown, input?: unknown, options?: any): Promise<any> {
    return this.#own.watch(q, input, options);
  }

  /**
   * An interactive transaction: BEGIN, then `fn` with a transaction to run statements on, then
   * COMMIT when it resolves and ROLLBACK when it throws.
   */
  transaction<T>(fn: (tx: Transaction) => Promise<T>, options?: TransactionOptions): Promise<T> {
    return this.#own.transaction(fn, options);
  }

  /**
   * The client's statements, live queries and transactions, each run as `identity`: its role, which
   * the client's own must be able to `SET ROLE` to, and its settings, each local to the statement or
   * transaction it is for, over this client's pool. Live queries with the same statement,
   * parameters, role and settings share one rerun.
   */
  as(identity: Identity): Queryable {
    return new Scope(this.#link, this.#rows, this.#manager, this.#lanes, this.#replicas, identity);
  }

  /** Closes every connection, the live queries' included, once what was sent is answered. */
  async end(): Promise<void> {
    await this.#manager.end();
    await this.#elsewhere?.end();
    await this.#replicas?.end();
    await this.#lanes.end();
    await this.#link.end();
  }
}
