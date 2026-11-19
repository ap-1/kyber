// A Standard Query and its input as a statement (live.ts's Statement): what the `Postgres` class and
// the postgres.js-compatible `sql` (compat.ts) both run and watch.
import type { Cancel, Typed } from "./client.ts";
import type { Statement } from "./live.ts";
import { type StandardQueryV1, standardQuery } from "./standard.ts";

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
  return { text: q.text, params: params as (string | null)[], decode: (rows) => q.decode(rows) as T, cancel, ...(q.key ? { key: q.key } : {}), ordered: q.ordered === true, ...(q.cardinality ? { cardinality: q.cardinality } : {}), ...typedOf<T>(q) };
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

