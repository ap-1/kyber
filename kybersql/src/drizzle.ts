// Drizzle selects and relational queries as kybersql adapted queries: the SQL Drizzle compiles, and
// the rows mapped as Drizzle maps an awaited query's, by Drizzle's own row mappers.
import { type AdaptedQuery, intern } from "./adapted.ts";
import * as drizzle from "drizzle-orm";
import { fillPlaceholders, is, Subquery } from "drizzle-orm";
// A namespace, so that a Drizzle whose pg-core lacks one of these still loads, for live to refuse it by its version.
import * as pg from "drizzle-orm/pg-core";
import { PgCountBuilder } from "drizzle-orm/pg-core/query-builders/count";
import { PgRelationalQuery } from "drizzle-orm/pg-core/query-builders/query";
import { PgRaw } from "drizzle-orm/pg-core/query-builders/raw";
import { npmVersion } from "drizzle-orm/version";

/** A Drizzle select: `db.select()…`, `db.selectDistinct()…` or a set operation. */
interface DrizzleSelect<T = unknown> {
  readonly _: { readonly dialect: "pg"; readonly selectMode: string; readonly result: T };
  toSQL(): { sql: string; params: unknown[] };
}

/** A Drizzle relational query: `db.query.users.findMany(…)` or `findFirst(…)`. */
interface DrizzleRelational<T = unknown> {
  readonly _: { readonly dialect: "pg"; readonly result: T; readonly selectMode?: never; readonly table?: never };
  prepare(name: string): unknown;
  toSQL(): { sql: string; params: unknown[] };
}

interface LiveOptions {
  /** The values of the query's `sql.placeholder()`s, by name, as `execute()` takes them. */
  placeholders?: Record<string, unknown>;
}

/** What Drizzle's postgres-js driver reads as text, for its columns to map: dates, times and timestamps, their arrays, and numeric arrays. */
const READ = [1082, 1083, 1114, 1115, 1182, 1184, 1185, 1231] as const;
/** What it sends as Drizzle encoded it: those, and JSON, which Drizzle has made text already. */
const BIND = [...READ, 114, 3802] as const;

// Drizzle's own row mapper and field order, as its prepared selects call them: exported, but left out of its type declarations.
const { mapResultRow, orderSelectedFields } = drizzle as unknown as {
  mapResultRow(fields: Field[], row: unknown[], joins: Record<string, boolean> | undefined): unknown;
  orderSelectedFields(fields: Record<string, unknown>): Field[];
};
type Field = { path: string[]; field: unknown };

/**
 * A Drizzle select or relational query, for `sql.watch`: its rows as Drizzle returns
 * them from the same query awaited.
 */
export function live<Q extends DrizzleSelect | DrizzleRelational>(query: Q, options: LiveOptions = {}): AdaptedQuery<Q["_"]["result"]> {
  if (!npmVersion.startsWith("0.45.")) throw new TypeError(`kybersql/drizzle reads the queries of drizzle-orm 0.45: this is ${npmVersion}, which maps its rows otherwise`);
  if (is(query, PgCountBuilder)) throw new TypeError("db.$count() is not a query kybersql/drizzle maps: watch db.select({ count: count() }).from(table).where(…), whose result is [{ count }]");
  if (is(query, pg.PgInsertBase) || is(query, pg.PgUpdateBase) || is(query, pg.PgDeleteBase)) throw new TypeError("A live query is one SELECT: not an insert, update or delete");
  if (is(query, PgRaw)) throw new TypeError("db.execute() runs SQL Drizzle does not map: watch the SQL itself, as sql.watch(text, parameters)");
  if (is(query, Subquery)) throw new TypeError("A subquery (.as()) is part of another select: watch the select, or a select from it");
  if (is(query, pg.PgPreparedQuery)) throw new TypeError("A prepared query has no select to read: watch the select itself, with live(select, { placeholders })");
  const { sql, params } = query.toSQL();
  const filled = fillPlaceholders(params, options.placeholders ?? {});
  const raw = { read: READ, bind: BIND };
  if (is(query, PgRelationalQuery)) {
    // The mapper Drizzle prepares for a relational query maps each row alone, and findFirst's takes the first row it maps.
    const mapper = (query.prepare("kybersql") as unknown as { customResultMapper: (rows: unknown[][]) => unknown }).customResultMapper;
    const first = !Array.isArray(mapper([]));
    return adapted(sql, filled, raw, first ? { result: (rows) => mapper(rows as unknown[][]) } : { row: (row) => (mapper([row as unknown[]]) as unknown[])[0] });
  }
  if (!is(query, pg.PgSelectBase)) throw new TypeError("kybersql/drizzle takes a Drizzle select or relational query of drizzle-orm/pg-core");
  // What Drizzle's own prepared select maps rows by: the selection in order, and which joined tables may be null.
  const config = (query as unknown as { _: { config: { fields: Record<string, unknown> } } })._.config;
  const joins = (query as unknown as { joinsNotNullableMap?: Record<string, boolean> }).joinsNotNullableMap;
  const fields = orderSelectedFields(config.fields);
  return adapted(sql, filled, raw, { row: (row) => mapResultRow(fields, row as unknown[], joins), share: shareOf(fields, joins) });
}

type Read<T> = { row?: (row: any) => unknown; result?: (rows: any[]) => T; share?: object | undefined };

function adapted<T>(text: string, params: unknown[], raw: NonNullable<AdaptedQuery.Props["raw"]>, read: Read<T>): AdaptedQuery<T> {
  const props: AdaptedQuery.Props<T> = {
    version: 1,
    text,
    params,
    rows: "array",
    raw,
    ...(read.row ? { row: read.row } : {}),
    ...(read.result ? { result: read.result } : {}),
    ...(read.share ? { share: read.share } : {}),
  };
  return { "~kybersql": props };
}

/**
 * One object for selects Drizzle maps alike: the same field objects at the same paths and the same
 * join nullability. A table's columns are the same objects however often a query is
 * built; a `sql` field, or a column read through an alias, is a new one each time, so a select with one
 * shares only with itself.
 */
function shareOf(fields: Field[], joins: Record<string, boolean> | undefined): object {
  return intern(fields.map(({ field }) => field as object), JSON.stringify([fields.map(({ path }) => path), joins ?? null]));
}
