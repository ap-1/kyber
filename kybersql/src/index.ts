// kybersql: a Postgres client whose queries can also be read live. Its statements go through
// postgres.js (client.ts); its values (values.ts), Standard Queries and live queries (live.ts) are
// its own.
//
//   const sql = new Postgres(process.env.DATABASE_URL);
//   const users = await sql`select id, name from users where team = ${team}`;
//   const user = await sql.query(getUser, { id: 1 });              // any Standard Query, such as a Reylo import
//   await using todos = await sql.watch(listTodos, { owner }, { onAdded(e) {} });   // the same query, live
import { connect, control, execute, executeRows, type Field, type Link, type PgHandle, type Typed } from "./client.ts";
import { LiveManager, type LiveQuery, type Statement, type WatchOptions } from "./live.ts";
import { type Options, resolve } from "./options.ts";
import { type PostgresQuery, type StandardQueryV1, standardQuery, type StandardTypedV1 } from "./standard.ts";
import { type Decoder, encode, FIRST_CREATED_OID, Types } from "./values.ts";

export type { Field } from "./client.ts";
import { translate } from "./errors.ts";
export { ConnectionError, PostgresError } from "./errors.ts";
export type { LiveBatch, LiveEvent, LiveQuery, LiveQueryOptions, LiveStatus, RowEvent, SyncOptions, ValueEvent, WatchHandlers, WatchOptions } from "./live.ts";
export { LiveError } from "./live.ts";
export type { LiveSettings, Options } from "./options.ts";
export type { StandardQueryV1, StandardTypedV1 } from "./standard.ts";

/** A row of SQL written by hand: each column by name, decoded by its type. */
export type Row = Record<string, unknown>;

/** The statements every `sql` and transaction runs. */
export interface Queryable {
  /** SQL written by hand: each interpolated value is bound as a parameter. The rows are typed by hand. */
  <T = Row[]>(strings: TemplateStringsArray, ...values: unknown[]): PendingQuery<T>;
  /** A Standard Query, such as a Reylo `.sql` import: its input in, its output back. */
  query<Q extends PostgresQuery>(query: Q, ...input: StandardQueryV1.InferArgs<Q>): Promise<StandardTypedV1.InferOutput<Q>>;
  /** A statement as text, with `$1`, `$2` placeholders. */
  query<T = Row[]>(text: string, params?: readonly unknown[]): Promise<T>;
  /** A statement as text, with `$1`, `$2` placeholders, which can also be read live. */
  unsafe<T = Row[]>(text: string, params?: readonly unknown[]): PendingQuery<T>;
}

/**
 * Why a Standard Query cannot be watched: its output is a list, and its query does not say its
 * order is total (`ordered: true`), so its rows' positions would not be the result's.
 */
export interface WatchNeedsATotalOrder {
  /** The property's name is the message, which the type check shows as the property it misses. */
  readonly "A watched list needs a total order: end its ORDER BY with a column unique among its rows, so that its query is ordered: true": true;
}

/** `Q`, when it can be watched: its output is one row or a value, or a list its query orders totally. */
export type Watchable<Q extends PostgresQuery> = 0 extends 1 & StandardTypedV1.InferOutput<Q>
  ? Q
  : [StandardTypedV1.InferOutput<Q>] extends [readonly unknown[]]
    ? Q["~standard"]["query"] extends { readonly ordered: true }
      ? Q
      : WatchNeedsATotalOrder
    : Q;

export interface Sql extends Queryable {
  /**
   * A Standard Query, live: resolves once its first result is in, with a handle to it (its
   * `initialData` and its current `data`), then delivers every commit that changes the result as
   * events, to the handlers in `options` and to the handle's readers. A list must be ordered
   * totally: its query's type says so, and one that does not is refused.
   */
  watch<Q extends PostgresQuery>(
    query: Watchable<Q>,
    ...args: [...StandardQueryV1.InferArgs<Q>, options?: WatchOptions<StandardTypedV1.InferOutput<Q>>]
  ): Promise<LiveQuery<StandardTypedV1.InferOutput<Q>>>;
  /**
   * An interactive transaction: BEGIN, then `fn` with a transaction to run statements on, then
   * COMMIT when it resolves and ROLLBACK when it throws.
   */
  transaction<T>(fn: (tx: Transaction) => Promise<T>, options?: TransactionOptions): Promise<T>;
  /** Closes every connection, the live queries' included, once what was sent is answered. */
  end(): Promise<void>;
  readonly options: Readonly<Options>;
}

export interface Transaction extends Queryable {}

export interface TransactionOptions {
  isolationLevel?: "ReadUncommitted" | "ReadCommitted" | "RepeatableRead" | "Serializable";
  readOnly?: boolean;
  deferrable?: boolean;
}

/** A statement written by hand, sent when it is awaited, or read live with `.watch()`. */
export class PendingQuery<T> implements PromiseLike<T> {
  readonly text: string;
  readonly params: readonly (string | null)[];
  readonly #run: (s: Statement<T>) => Promise<T>;
  readonly #watch: ((s: Statement<T>, o: WatchOptions<T>) => Promise<LiveQuery<T>>) | undefined;
  readonly #rows: RowDecoder;
  #promise: Promise<T> | undefined;

  constructor(
    text: string,
    params: readonly (string | null)[],
    run: (s: Statement<T>) => Promise<T>,
    watch: ((s: Statement<T>, o: WatchOptions<T>) => Promise<LiveQuery<T>>) | undefined,
    rows: RowDecoder,
  ) {
    this.text = text;
    this.params = params;
    this.#run = run;
    this.#watch = watch;
    this.#rows = rows;
  }

  #statement(): Statement<T> {
    return {
      text: this.text,
      params: this.params,
      decode: this.#rows.decode as (rows: (string | null)[][], fields: Field[]) => T,
      learn: this.#rows.learn,
      direct: this.#rows.direct as (rows: Record<string, unknown>[], fields: Field[]) => T,
    };
  }

  then<A = T, B = never>(onfulfilled?: ((value: T) => A | PromiseLike<A>) | null, onrejected?: ((reason: unknown) => B | PromiseLike<B>) | null): Promise<A | B> {
    this.#promise ??= this.#run(this.#statement());
    return this.#promise.then(onfulfilled, onrejected);
  }
  catch<B = never>(onrejected?: ((reason: unknown) => B | PromiseLike<B>) | null): Promise<T | B> {
    return this.then(undefined, onrejected);
  }
  finally(onfinally?: (() => void) | null): Promise<T> {
    return this.then().finally(onfinally);
  }

  /**
   * The same statement, live: resolves once its first result is in, with a handle to it, then
   * delivers every commit that changes it as events, as `sql.watch` does.
   */
  watch(options: WatchOptions<T> = {} as WatchOptions<T>): Promise<LiveQuery<T>> {
    if (!this.#watch) return Promise.reject(new TypeError("A live query runs on `sql`, not inside a transaction"));
    return this.#watch(this.#statement(), options);
  }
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

function rowDecoder(types: Types, text: boolean): RowDecoder {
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
      return types.learn(oids, (q) => execute(h, text, q, []).then((r) => r.rows), shared);
    },
  };
}

/** A Standard Query's members, refused when the query is for another database. */
function postgresQuery(value: unknown): StandardQueryV1.Query {
  const q = standardQuery(value);
  if (!q) throw new TypeError("sql.query takes a Standard Query or a string");
  if (q.dialect !== "postgres") throw new TypeError(`This query is written for ${q.dialect}, not postgres`);
  return q;
}

/** A Standard Query and its input as a statement: `encode` binds, `decode` maps every row. */
function fromStandard<T>(value: unknown, input: unknown): Statement<T> {
  const q = postgresQuery(value);
  const params = q.encode(input);
  for (const p of params)
    if (p !== null && typeof p !== "string") throw new TypeError(`A Postgres query's encode must return text or null, not ${typeof p}`);
  return { text: q.text, params: params as (string | null)[], decode: (rows) => q.decode(rows) as T, ...(q.key ? { key: q.key } : {}), ordered: q.ordered === true, ...typedOf<T>(q) };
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
    t = new Set(names).size === names.length ? { decoders: { decoders: new Map(columns.map((c) => [c.name, c.decode.bind(c) as (text: string) => unknown])) }, names } : null;
    typings.set(q, t);
  }
  return t ? { typed: { ...t, output: (rows) => output.call(q, rows) as T } } : {};
}

function queryable(
  run: <T>(s: Statement<T>) => Promise<T>,
  watch: (<T>(s: Statement<T>, o: WatchOptions<T>) => Promise<LiveQuery<T>>) | undefined,
  rows: RowDecoder,
): Queryable {
  const pending = <T>(text: string, values: readonly unknown[], encoded: () => (string | null)[]): PendingQuery<T> => {
    try {
      return new PendingQuery<T>(text, encoded(), run, watch, rows);
    } catch (e) {
      // A value that cannot be bound rejects the statement, as a server's error would, rather than throwing where it is written.
      const fail = (): Promise<never> => Promise.reject(e);
      return new PendingQuery<T>(text, values.map(() => null), () => Promise.reject(e), fail, rows);
    }
  };
  const tag = <T>(strings: TemplateStringsArray, ...values: unknown[]): PendingQuery<T> => {
    let text = strings[0]!;
    for (let i = 0; i < values.length; i++) text += `$${i + 1}${strings[i + 1]}`;
    return pending<T>(text, values, () => values.map(encode));
  };
  return Object.assign(tag, {
    query(q: unknown, input?: unknown): Promise<any> {
      try {
        if (typeof q === "string") return run({ text: q, params: ((input as unknown[] | undefined) ?? []).map(encode), decode: rows.decode, learn: rows.learn, direct: rows.direct });
        return run(fromStandard(q, input));
      } catch (e) {
        return Promise.reject(e);
      }
    },
    unsafe<T>(text: string, params: readonly unknown[] = []): PendingQuery<T> {
      return pending<T>(text, params, () => params.map(encode));
    },
  }) as Queryable;
}

/**
 * Runs a statement on a postgres.js handle (`shared` when it is the pool): its rows as text, the
 * created types among its columns learned, then decoded. The statement has run by the time a type
 * is looked up, and may have written: a lookup that fails leaves those columns their text, as
 * every other type the client does not know is, rather than reporting a statement that ran as one
 * that failed. The next result with that type looks it up again.
 */
function run<T>(h: PgHandle, link: Link, s: Statement<T>, shared: boolean): Promise<T> {
  const typed = s.typed;
  if (typed && link.decodes)
    return executeRows(h, s.text, s.params, shared, (r) => typed.output(sameColumns(r.fields, typed.names) ? r.rows : stale(r.fields, typed.names)), typed.decoders);
  const direct = s.direct;
  if (direct && link.decodes)
    return executeRows(h, s.text, s.params, shared, (r) => {
      const learning = s.learn?.(r.fields, h, shared);
      if (!learning) return direct(r.rows, r.fields);
      return learning.then(
        () => direct(r.rows, r.fields),
        () => direct(r.rows, r.fields),
      );
    });
  return execute(h, link.text, s.text, s.params, shared).then((r) => {
    const learning = s.learn?.(r.fields, h, shared);
    if (!learning) return s.decode(r.rows, r.fields);
    return learning.then(
      () => s.decode(r.rows, r.fields),
      () => s.decode(r.rows, r.fields),
    );
  });
}

/** Whether a result's columns are a typed query's, by count and name in order: then each value was read by its own column's decoder. */
function sameColumns(fields: readonly Field[], names: readonly string[]): boolean {
  if (fields.length !== names.length) return false;
  for (let i = 0; i < names.length; i++) if (fields[i]!.name !== names[i]) return false;
  return true;
}

/** A result whose columns are not the ones its query was typed for: the database changed since. */
function stale(fields: readonly Field[], names: readonly string[]): never {
  throw new TypeError(`The statement returned the columns ${fields.map((f) => f.name).join(", ") || "(none)"} where its query was typed for ${names.join(", ") || "(none)"}: the database has changed since the query was typed.`);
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

/**
 * A Postgres client: a pool of connections, statements written by hand or Standard Queries, and
 * live queries. The client is itself the tagged template, so `new Postgres(url)` returns a function
 * whose prototype is this class's.
 */
export interface Postgres extends Sql {}
export class Postgres {
  constructor(url?: string | Options, options: Options = {}) {
    return Object.setPrototypeOf(client(url, options), new.target.prototype) as Postgres;
  }
}
// A client is a function, so it keeps Function's methods under the class's own.
Object.setPrototypeOf(Postgres.prototype, Function.prototype);

function client(url: string | Options | undefined, options: Options): Sql {
  if (typeof url === "object") [url, options] = [undefined, url];
  const resolved = resolve(url, options);
  const max = Math.max(1, options.max ?? 10);
  return over(connect(resolved, max), max, options);
}

/** The client over a postgres.js Link: what `sql` runs, its transactions and its live queries. */
function over(link: Link, max: number, options: Options): Sql {
  const types = new Types();
  const rows = rowDecoder(types, link.text);
  // Live queries on a server of their own, with this client's credentials unless its URL names others.
  const { host: _host, port: _port, database: _database, ...credentials } = options;
  const elsewhere = typeof options.live === "string" ? connect(resolve(options.live, credentials), max) : undefined;
  const manager = new LiveManager(link, max, types, typeof options.live === "string" ? {} : (options.live ?? {}), elsewhere);

  const onPool = <T>(s: Statement<T>): Promise<T> => run(link.sql, link, s, true);
  const watch = <T>(s: Statement<T>, o: WatchOptions<T>): Promise<LiveQuery<T>> => manager.subscribe(s, o);
  const sql = queryable(onPool, watch, rows) as Sql;

  return Object.assign(sql, {
    options,
    watch(q: unknown, ...args: unknown[]): Promise<LiveQuery<any>> {
      // The input is optional when the query takes none, so the options are told apart by position:
      // two arguments are the input and the options.
      const [input, opts] = args.length >= 2 ? args : [args[0], undefined];
      try {
        return manager.subscribe(fromStandard(q, input), ((opts ?? {}) as WatchOptions<any>));
      } catch (e) {
        return Promise.reject(e);
      }
    },
    async transaction<T>(fn: (tx: Transaction) => Promise<T>, o: TransactionOptions = {}): Promise<T> {
      const begin = transactionMode(o);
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
      try {
        const began = control(h, begin);
        const tx = queryable(<T>(s: Statement<T>) => run(h, link, s, false), undefined, rows) as Transaction;
        let value: T;
        try {
          await began;
          value = await fn(tx);
        } catch (e) {
          await control(h, "rollback").catch(() => {});
          throw e;
        }
        // A COMMIT of a failed transaction answers ROLLBACK: it did not commit.
        if ((await control(h, "commit")) === "ROLLBACK") throw new Error("The transaction did not commit: a statement in it failed");
        return value;
      } finally {
        h.release();
      }
    },
    async end(): Promise<void> {
      await manager.end();
      await elsewhere?.end();
      await link.end();
    },
  });
}
