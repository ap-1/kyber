// A Standard Query and its input as a statement (live.ts's Statement): what the `Postgres` class and
// the postgres.js-compatible `sql` (compat.ts) both run and watch.
import type { Cancel, Typed } from "./client.ts";
import type { Statement } from "./live.ts";
import { type PostgresQuery, type StandardQueryV1, type StandardTypedV1, standardQuery } from "./standard.ts";

/** A Standard Query's members, refused when the query is for another database. */
export function postgresQuery(value: unknown): StandardQueryV1.Query {
  const q = standardQuery(value);
  if (!q) throw new TypeError("query and watch take a Standard Query or a string");
  if (q.dialect !== "postgres") throw new TypeError(`This query is written for ${q.dialect}, not postgres`);
  return q;
}

/** A Standard Query and its input as a statement: `encode` binds, `decode` maps every row. */
export function fromStandard<T>(value: unknown, input: unknown, cancel: Cancel | undefined): Statement<T> {
  const q = postgresQuery(value);
  const params = q.encode(input);
  if (params.length === 0 && typeof input === "object" && input !== null && Object.keys(input).length > 0)
    throw new TypeError("This query takes no input, so what was passed for it would be dropped: options go after it, as query(q, undefined, { signal })");
  for (const p of params)
    if (p !== null && typeof p !== "string") throw new TypeError(`A Postgres query's encode must return text or null, not ${typeof p}`);
  return { text: q.text, params: params as (string | null)[], decode: (rows) => q.decode(rows) as T, cancel, source: q, ...(q.key ? { key: q.key } : {}), ordered: q.ordered === true, ...(q.cardinality ? { cardinality: q.cardinality } : {}), ...typedOf<T>(q) };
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
