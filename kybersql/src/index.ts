// kybersql: a Postgres client whose queries can also be read live. Its statements go through
// postgres.js (client.ts); its values (values.ts), Standard Queries and live queries (live.ts) are
// its own.
//
//   const sql = new Postgres(process.env.DATABASE_URL);
//   const users = await sql`select id, name from users where team = ${team}`;
//   const user = await sql.query(getUser, { id: 1 });              // any Standard Query, such as a Reylo import
//   for await (const e of sql.watch(listTodos, { owner })) …       // the same query, live
import { connect, execute, type Field, type Link, type PgHandle } from "./client.ts";
import { LiveManager, type LiveQuery, type LiveQueryOptions, type Statement } from "./live.ts";
import { type Options, resolve } from "./options.ts";
import { type PostgresQuery, type StandardQueryV1, standardQuery, type StandardTypedV1 } from "./standard.ts";
import { encode, Types } from "./values.ts";

export type { Field } from "./client.ts";
import { translate } from "./errors.ts";
export { ConnectionError, PostgresError } from "./errors.ts";
export type { LiveBatch, LiveEvent, LiveQuery, LiveQueryOptions, LiveStatus, SyncOptions } from "./live.ts";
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

export interface Sql extends Queryable {
  /** A Standard Query, live: its output now, then again after every commit that changes it. */
  watch<Q extends PostgresQuery>(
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

/** A statement written by hand, sent when it is awaited, or read live with `.watch()`. */
export class PendingQuery<T> implements PromiseLike<T> {
  readonly text: string;
  readonly params: readonly (string | null)[];
  readonly #run: (s: Statement<T>) => Promise<T>;
  readonly #watch: ((s: Statement<T>, o: LiveQueryOptions<T>) => LiveQuery<T>) | undefined;
  readonly #rows: RowDecoder;
  #promise: Promise<T> | undefined;

  constructor(
    text: string,
    params: readonly (string | null)[],
    run: (s: Statement<T>) => Promise<T>,
    watch: ((s: Statement<T>, o: LiveQueryOptions<T>) => LiveQuery<T>) | undefined,
    rows: RowDecoder,
  ) {
    this.text = text;
    this.params = params;
    this.#run = run;
    this.#watch = watch;
    this.#rows = rows;
  }

  #statement(): Statement<T> {
    return { text: this.text, params: this.params, decode: this.#rows.decode as (rows: (string | null)[][], fields: Field[]) => T, learn: this.#rows.learn };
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
  watch(options: LiveQueryOptions<T> = {}): LiveQuery<T> {
    if (!this.#watch) throw new TypeError("A live query runs on `sql`, not inside a transaction");
    return this.#watch(this.#statement(), options);
  }
}

/** How a client reads rows written by hand: each column's decoder by its type, the created types learned from the catalog. */
interface RowDecoder {
  decode(rows: (string | null)[][], fields: Field[]): Row[];
  /** Learns the types the database created among the columns, through `h`; undefined when every one is known. */
  learn(fields: Field[], h: PgHandle): Promise<void> | undefined;
}

function rowDecoder(types: Types, text: boolean): RowDecoder {
  return {
    /** Rows written by hand, as objects whose values are decoded by each column's type. */
    decode(rows, fields) {
      const decoders = fields.map((f) => types.decoder(f.type));
      // A column named `__proto__` is an own property like any other: assigned, it would set the
      // row's prototype, and a JSON value there would lend its keys to the row.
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
    },
    learn(fields, h) {
      if (types.missing(fields.map((f) => f.type)).length === 0) return undefined;
      return types.learn(
        fields.map((f) => f.type),
        async (q) => (await execute(h, text, q, [])).rows,
      );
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
  return { text: q.text, params: params as (string | null)[], decode: (rows) => q.decode(rows) as T };
}

function queryable(
  run: <T>(s: Statement<T>) => Promise<T>,
  watch: (<T>(s: Statement<T>, o: LiveQueryOptions<T>) => LiveQuery<T>) | undefined,
  rows: RowDecoder,
): Queryable {
  const pending = <T>(text: string, values: readonly unknown[], encoded: () => (string | null)[]): PendingQuery<T> => {
    try {
      return new PendingQuery<T>(text, encoded(), run, watch, rows);
    } catch (e) {
      // A value that cannot be bound rejects the statement, as a server's error would, rather than throwing where it is written.
      const fail = (): never => {
        throw e;
      };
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
        if (typeof q === "string") return run({ text: q, params: ((input as unknown[] | undefined) ?? []).map(encode), decode: rows.decode, learn: rows.learn });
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

/** Runs a statement on a postgres.js handle: its rows as text, the created types among its columns learned, then decoded. */
async function execute_<T>(h: PgHandle, text: boolean, s: Statement<T>): Promise<T> {
  const r = await execute(h, text, s.text, s.params);
  const learning = s.learn?.(r.fields, h);
  if (learning) await learning;
  return s.decode(r.rows, r.fields);
}

const ISOLATION = { ReadUncommitted: "READ UNCOMMITTED", ReadCommitted: "READ COMMITTED", RepeatableRead: "REPEATABLE READ", Serializable: "SERIALIZABLE" };

/** The mode a transaction begins in: BEGIN's options, as postgres.js's begin(mode) takes them. */
function transactionMode(o: TransactionOptions): string {
  let mode = "";
  if (o.isolationLevel) {
    const level = ISOLATION[o.isolationLevel];
    if (!level) throw new TypeError(`isolationLevel "${o.isolationLevel}" is not one of ${Object.keys(ISOLATION).join(", ")}`);
    mode += ` isolation level ${level}`;
  }
  if (o.readOnly !== undefined) mode += o.readOnly ? " read only" : " read write";
  if (o.deferrable !== undefined) mode += o.deferrable ? " deferrable" : " not deferrable";
  return mode.trim().toLowerCase();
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
  const manager = new LiveManager(link, max, types, options.live ?? {});

  const run = <T>(s: Statement<T>): Promise<T> => execute_(link.sql, link.text, s);
  const watch = <T>(s: Statement<T>, o: LiveQueryOptions<T>): LiveQuery<T> => manager.subscribe(s, o);
  const sql = queryable(run, watch, rows) as Sql;

  return Object.assign(sql, {
    options,
    watch(q: unknown, ...args: unknown[]): LiveQuery<any> {
      // The input is optional when the query takes none, so the options are told apart by position:
      // two arguments are the input and the options.
      const [input, opts] = args.length >= 2 ? args : [args[0], undefined];
      return manager.subscribe(fromStandard(q, input), (opts as LiveQueryOptions<unknown> | undefined) ?? {});
    },
    async transaction<T>(fn: (tx: Transaction) => Promise<T>, o: TransactionOptions = {}): Promise<T> {
      const mode = transactionMode(o);
      // postgres.js rolls back a transaction a statement in it failed, even one whose error the
      // function caught, and rejects with that error; or rejects TRANSACTION_ROLLED_BACK when the
      // server answers COMMIT with ROLLBACK. Either way it did not commit, which is what kybersql says.
      const failed = new Set<unknown>();
      let resolved = false;
      try {
        return await link.sql.begin(mode, async (h) => {
          const tx = queryable(
            <T>(s: Statement<T>) =>
              execute_(h, link.text, s).catch((e) => {
                // postgres.js's own error, which it rethrows, is the cause of kybersql's.
                failed.add((e as { cause?: unknown } | null)?.cause ?? e);
                throw e;
              }),
            undefined,
            rows,
          ) as Transaction;
          const value = await fn(tx);
          resolved = true;
          return value;
        });
      } catch (e) {
        const rolledBack = (e as { code?: unknown } | null)?.code === "TRANSACTION_ROLLED_BACK";
        if (resolved && (rolledBack || failed.has(e))) throw new Error("The transaction did not commit: a statement in it failed", { cause: translate(e) });
        // What the function threw is the caller's own; postgres.js's (BEGIN, COMMIT, a lost connection) is translated.
        throw translate(e, false);
      }
    },
    async end(): Promise<void> {
      await manager.end();
      await link.end();
    },
  });
}
