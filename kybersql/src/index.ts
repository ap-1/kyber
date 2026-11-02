// kybersql: a Postgres client whose queries can also be read live.
//
//   const sql = new Postgres(process.env.DATABASE_URL);
//   const users = await sql`select id, name from users where team = ${team}`;
//   const user = await sql.query(getUser, { id: 1 });              // any Standard Query, such as a Reylo import
//   for await (const e of sql.live(listTodos, { owner })) …        // the same query, live
import type { Connection, Result } from "./connection.ts";
import { LiveManager, type LiveQuery, type LiveQueryOptions, type Statement } from "./live.ts";
import { type Options, resolve } from "./options.ts";
import { Pool } from "./pool.ts";
import type { Field } from "./protocol.ts";
import { type PostgresQuery, type StandardQueryV1, standardQuery, type StandardTypedV1 } from "./standard.ts";
import { decoderFor, encode } from "./values.ts";

export { ConnectionError } from "./connection.ts";
export type { LiveBatch, LiveEvent, LiveQuery, LiveQueryOptions, LiveStatus, SyncOptions } from "./live.ts";
export { LiveError } from "./live.ts";
export type { LiveSettings, Options } from "./options.ts";
export type { Field } from "./protocol.ts";
export { PostgresError } from "./protocol.ts";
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

export interface Sql extends Queryable {
  /** A Standard Query, live: its output now, then again after every commit that changes it. */
  live<Q extends PostgresQuery>(
    query: Q,
    ...args: [...StandardQueryV1.InferArgs<Q>, options?: LiveQueryOptions<StandardTypedV1.InferOutput<Q>>]
  ): LiveQuery<StandardTypedV1.InferOutput<Q>>;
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

/** A statement written by hand, sent when it is awaited, or read live with `.live()`. */
export class PendingQuery<T> implements PromiseLike<T> {
  readonly text: string;
  readonly params: readonly (string | null)[];
  readonly #run: (s: Statement<T>) => Promise<T>;
  readonly #live: ((s: Statement<T>, o: LiveQueryOptions<T>) => LiveQuery<T>) | undefined;
  #promise: Promise<T> | undefined;

  constructor(
    text: string,
    params: readonly (string | null)[],
    run: (s: Statement<T>) => Promise<T>,
    live: ((s: Statement<T>, o: LiveQueryOptions<T>) => LiveQuery<T>) | undefined,
  ) {
    this.text = text;
    this.params = params;
    this.#run = run;
    this.#live = live;
  }

  #statement(): Statement<T> {
    return { text: this.text, params: this.params, decode: decodeRows as (rows: (string | null)[][], fields: Field[]) => T };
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

  /** The same statement, live: its rows now, then again after every commit that changes them. */
  live(options: LiveQueryOptions<T> = {}): LiveQuery<T> {
    if (!this.#live) throw new TypeError("A live query runs on `sql`, not inside a transaction");
    return this.#live(this.#statement(), options);
  }
}

/** Rows written by hand, as objects whose values are decoded by each column's type. */
function decodeRows(rows: (string | null)[][], fields: Field[]): Row[] {
  const decoders = fields.map((f) => decoderFor(f.type));
  // A column named `__proto__` is an own property like any other: assigned, it would set the row's
  // prototype, and a JSON value there would lend its keys to the row.
  const proto = fields.map((f) => f.name === "__proto__");
  return rows.map((raw) => {
    const row: Row = {};
    for (let i = 0; i < fields.length; i++) {
      const v = raw[i];
      const value = v === null || v === undefined ? null : decoders[i]!(v);
      if (proto[i]) Object.defineProperty(row, "__proto__", { value, enumerable: true, writable: true, configurable: true });
      else row[fields[i]!.name] = value;
    }
    return row;
  });
}

/** The text and parameters of a tagged template: each value becomes `$n`. */
function template(strings: TemplateStringsArray, values: unknown[]): [string, (string | null)[]] {
  let text = strings[0]!;
  for (let i = 0; i < values.length; i++) text += `$${i + 1}${strings[i + 1]}`;
  return [text, values.map(encode)];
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
  return { text: q.text, params: params as (string | null)[], decode: (rows) => q.decode(rows) as T };
}

function queryable(
  run: <T>(s: Statement<T>) => Promise<T>,
  live: (<T>(s: Statement<T>, o: LiveQueryOptions<T>) => LiveQuery<T>) | undefined,
): Queryable {
  const tag = <T>(strings: TemplateStringsArray, ...values: unknown[]): PendingQuery<T> => {
    const [text, params] = template(strings, values);
    return new PendingQuery<T>(text, params, run, live);
  };
  return Object.assign(tag, {
    query(q: unknown, input?: unknown): Promise<any> {
      if (typeof q === "string") return run({ text: q, params: ((input as unknown[] | undefined) ?? []).map(encode), decode: decodeRows });
      try {
        return run(fromStandard(q, input));
      } catch (e) {
        return Promise.reject(e);
      }
    },
    unsafe<T>(text: string, params: readonly unknown[] = []): PendingQuery<T> {
      return new PendingQuery<T>(text, params.map(encode), run, live);
    },
  }) as Queryable;
}

async function execute<T>(c: Connection, s: Statement<T>): Promise<T> {
  const r: Result = await c.query(s.text, s.params);
  return s.decode(r.rows, r.fields);
}

const ISOLATION = { ReadUncommitted: "READ UNCOMMITTED", ReadCommitted: "READ COMMITTED", RepeatableRead: "REPEATABLE READ", Serializable: "SERIALIZABLE" };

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
  const pool = new Pool(resolved, options.max ?? 10);
  const manager = new LiveManager(pool, resolved, options.live ?? {});

  const run = async <T>(s: Statement<T>): Promise<T> => execute(await pool.shared(), s);
  const live = <T>(s: Statement<T>, o: LiveQueryOptions<T>): LiveQuery<T> => manager.subscribe(s, o);
  const sql = queryable(run, live) as Sql;

  return Object.assign(sql, {
    options,
    live(q: unknown, ...args: unknown[]): LiveQuery<any> {
      // The input is optional when the query takes none, so the options are told apart by position:
      // two arguments are the input and the options.
      const [input, opts] = args.length >= 2 ? args : [args[0], undefined];
      return manager.subscribe(fromStandard(q, input), (opts as LiveQueryOptions<unknown> | undefined) ?? {});
    },
    async transaction<T>(fn: (tx: Transaction) => Promise<T>, o: TransactionOptions = {}): Promise<T> {
      const c = await pool.reserve();
      try {
        let begin = "BEGIN";
        if (o.isolationLevel) begin += ` ISOLATION LEVEL ${ISOLATION[o.isolationLevel]}`;
        if (o.readOnly !== undefined) begin += o.readOnly ? " READ ONLY" : " READ WRITE";
        if (o.deferrable !== undefined) begin += o.deferrable ? " DEFERRABLE" : " NOT DEFERRABLE";
        const began = c.query(begin);
        const tx = queryable(<T>(s: Statement<T>) => execute(c, s), undefined) as Transaction;
        let value: T;
        try {
          await began;
          value = await fn(tx);
        } catch (e) {
          if (!c.closed) await c.query("ROLLBACK").catch(() => {});
          throw e;
        }
        // A COMMIT of a failed transaction answers ROLLBACK: it did not commit.
        const done = await c.query("COMMIT");
        if (done.command === "ROLLBACK") throw new Error("The transaction did not commit: a statement in it failed");
        return value;
      } finally {
        pool.release(c);
      }
    },
    async end(): Promise<void> {
      await manager.end();
      await pool.end();
    },
  });
}
