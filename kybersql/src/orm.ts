// Drizzle and Kysely queries as live statements. Neither ORM is a dependency of kybersql, and this
// module imports neither, so that a bundle of an app using neither never has to resolve them.
// Drizzle's classes are told apart by the kinds they declare under Symbol.for("drizzle:entityKind"),
// as drizzle-orm's own `is()` tells them apart, and a Kysely select by what kybersql/kysely recorded
// when it compiled the select.
import type { FeedOptions } from "./feed.ts";
import type { WatchOptions } from "./live.ts";

/** A Drizzle select: `db.select()…`, `db.selectDistinct()…` or a set operation, as drizzle-orm 0.45 declares it. */
export interface DrizzleSelect<T> {
  readonly _: { readonly dialect: "pg"; readonly selectMode: string; readonly result: T };
  prepare(name: string): unknown;
}

/** A Drizzle relational query: `db.query.users.findMany(…)` or `findFirst(…)`. */
export interface DrizzleRelational<T> {
  readonly _: { readonly dialect: "pg"; readonly result: T; readonly selectMode?: never; readonly table?: never };
  prepare(name: string): unknown;
  toSQL(): unknown;
}

/** A Drizzle select or relational query, prepared: `.prepare(name)`. */
export interface DrizzlePrepared<T> {
  getQuery(): { readonly sql: string };
  execute(placeholderValues?: Record<string, unknown>): Promise<T>;
  readonly _?: never;
}

/** A Drizzle row count: `db.$count(table, filter)`. */
export interface DrizzleCount {
  readonly params: { readonly source: unknown; readonly session: unknown };
  then: PromiseLike<number>["then"];
}

/** A Kysely select built from `liveQueries(db)` (kybersql/kysely). */
export interface KyselySelect<T> {
  toOperationNode(): { readonly kind: "SelectQueryNode" };
  compile(): unknown;
  execute(): Promise<T>;
}

/** A query of either ORM that `watch` takes. */
export type OrmQuery = DrizzleSelect<unknown> | DrizzleRelational<unknown> | DrizzlePrepared<unknown> | DrizzleCount | KyselySelect<unknown>;

/** What an ORM query resolves to when awaited, which its live query's `data` is. */
export type OrmResult<Q> = Q extends DrizzleCount
  ? number
  : Q extends { readonly _: { readonly result: infer T } }
    ? T
    : Q extends { execute(...args: never[]): Promise<infer T> }
      ? T
      : never;

/** Whether an ORM query's result is a list of rows. */
export type OrmList<Q> = [OrmResult<Q>] extends [readonly unknown[]] ? true : false;

/** What a watched list may say of its order. */
export interface Ordered {
  /**
   * Its ORDER BY ends with columns unique among its rows, such as a primary key, so each row's
   * position is the result's: refused if the statement has no ORDER BY of its own. Without it, a
   * list is watched as SQL written by hand is, and one with no ORDER BY is a multiset.
   */
  ordered?: true;
}

type Placeholders<Q> = Q extends DrizzleSelect<unknown> | DrizzleRelational<unknown> | DrizzlePrepared<unknown>
  ? {
      /** The values of the query's `sql.placeholder()`s, by name, as `execute()` takes them. */
      placeholders?: Record<string, unknown>;
    }
  : unknown;

/** The options `watch` takes for an ORM query: a list's may say its order is total. */
export type OrmArgs<Q> = OrmList<Q> extends true
  ? [options?: WatchOptions<OrmResult<Q>, true> & Ordered & Placeholders<Q>]
  : [options?: WatchOptions<OrmResult<Q>, false> & Placeholders<Q>];

/** A row of an ORM query whose result is a list. */
export type OrmRow<Q> = OrmResult<Q> extends readonly (infer R)[] ? R : never;

/** The options `feed` takes for an ORM query. */
export type OrmFeedArgs<Q> = [options?: FeedOptions<OrmRow<Q>> & Placeholders<Q>];

/** How rows the client read become an ORM query's result. */
export interface Selection {
  text: string;
  params: unknown[];
  /** Whether rows are read as arrays, by position, as Drizzle reads them with `.values()`. */
  positional: boolean;
  /** Each row's output, from the row the client read. */
  map?: ((row: unknown) => unknown) | undefined;
  /** The result, from its rows the client read and `map` mapped. */
  whole?: ((rows: unknown[]) => unknown) | undefined;
  /** Whether a subset of the rows decodes as those rows would among all of them. */
  rowwise: boolean;
  /** Whether the result is a list of rows. */
  list: boolean;
  /** Whether the list's order is total, as the caller says with `ordered: true`. */
  ordered?: boolean;
  /** What reads rows alike: live queries share a subscription only where it is the same. */
  source: object;
}

/** What kybersql/kysely records for each select it compiles: how a row of it maps, by its plugins. */
export interface KyselyRead {
  /** The objects the mapping depends on: the plugins that map rows, in order. */
  keys: readonly object[];
  map?: ((row: unknown) => unknown) | undefined;
  whole?: ((rows: unknown[]) => unknown) | undefined;
  rowwise: boolean;
}

/** Compiled Kysely selects, by the object `compile()` returned, as kybersql/kysely compiled them. */
export const kyselyReads = new WeakMap<object, KyselyRead | Error>();

const entityKind = Symbol.for("drizzle:entityKind");
const tableName = Symbol.for("drizzle:Name");

type Kinded = { [entityKind]?: unknown };
type Decoder = { mapFromDriverValue(value: unknown): unknown };
type Field = { path: string[]; field: unknown };
type Prepared = {
  client?: { options?: object };
  fields?: Field[];
  joinsNotNullableMap?: Record<string, boolean>;
  customResultMapper?: (rows: unknown[][]) => unknown;
  queryMetadata?: { type?: string };
  getQuery(): { sql: string; params: unknown[] };
};

/** Whether `value` is of the Drizzle class of this kind, or a subclass of it, as drizzle-orm's `is()` decides. */
function is(value: unknown, kind: string): boolean {
  if (typeof value !== "object" || value === null) return false;
  for (let c = Object.getPrototypeOf(value)?.constructor as Kinded | undefined; c; c = Object.getPrototypeOf(c) as Kinded | undefined)
    if (Object.prototype.hasOwnProperty.call(c, entityKind) && c[entityKind] === kind) return true;
  return false;
}

/** Whether `value` is a Kysely query builder: what it compiles is checked to be a select. */
function kyselyQuery(value: unknown): value is { toOperationNode(): { kind: string }; compile(): unknown } {
  const q = value as { toOperationNode?: unknown; compile?: unknown; execute?: unknown } | null;
  return typeof q === "object" && q !== null && typeof q.toOperationNode === "function" && typeof q.compile === "function" && typeof q.execute === "function";
}

/** Whether `watch` reads `value` as an ORM query. */
export function ormQuery(value: unknown): boolean {
  return drizzleKinds.some((kind) => is(value, kind)) || drizzleOne(value) || kyselyQuery(value);
}

/** Whether `value` is a query of drizzle-orm 1.0, whose queries are read through codecs of its own. */
function drizzleOne(value: unknown): boolean {
  return is(value, "PgRelationalQueryV2") || is(value, "PgBasePreparedQuery") || is(value, "PgAsyncCountBuilder") || (is(value, "PgSelectQueryBuilder") && !is(value, "PgSelect"));
}

/** The Drizzle queries watch reads, and those it refuses with a reason of their own. */
const drizzleKinds = ["PgSelect", "PgRelationalQuery", "PgPreparedQuery", "PgCountBuilder", "PgInsert", "PgUpdate", "PgDelete", "PgRaw", "Subquery"];

/**
 * An ORM query's statement, and how the rows the client reads for it become what the ORM returns
 * from the same query awaited. `options` is the watching client's, which read those rows.
 */
export function selection(query: unknown, placeholders: Record<string, unknown> | undefined, options: object): Selection {
  if (kyselyQuery(query) && !is(query, "PgSelect")) {
    if (placeholders !== undefined) throw new TypeError("A Kysely query has no placeholders: bind its values in the select");
    return kyselySelection(query, options);
  }
  if (drizzleOne(query)) throw new TypeError("watch takes the queries of drizzle-orm 0.45 (>=0.45.2 <0.46): drizzle-orm 1.0 reads its rows through codecs of its own, which a live query does not apply yet");
  if (is(query, "PgCountBuilder")) {
    if (placeholders !== undefined) throw new TypeError("db.$count() has no placeholders: bind its values in the filter");
    return countSelection(query, options);
  }
  if (is(query, "PgInsert") || is(query, "PgUpdate") || is(query, "PgDelete")) throw new TypeError("watch takes a Drizzle select, not an insert, update or delete: a live query is one SELECT");
  if (is(query, "PgRaw")) throw new TypeError("db.execute() runs SQL Drizzle does not map: watch the SQL itself, as sql.watch(text, parameters)");
  if (is(query, "Subquery")) throw new TypeError("A subquery (.as()) is part of another select: watch the select, or a select from it");
  const relational = is(query, "PgRelationalQuery");
  const prepared = (is(query, "PgPreparedQuery") ? query : (query as { prepare(name: string): unknown }).prepare("kyber")) as Prepared;
  if (!is(prepared, "PostgresJsPreparedQuery") || prepared.client?.options !== options)
    throw new TypeError("Build the Drizzle query with drizzle(sql), from drizzle-orm/postgres-js, on the client that watches it");
  const { sql, params } = prepared.getQuery();
  const filled = fill(params, placeholders ?? {});
  const mapper = prepared.customResultMapper;
  if (mapper) {
    // A relational query's mapper maps each row alone, and findFirst's takes the first row it maps.
    const list = relational ? (query as { mode?: string }).mode !== "first" : Array.isArray(mapper([]));
    const signature = relational ? relationalSignature(query) : undefined;
    const source = signature ? intern([options, ...signature.keys], `relational ${list} ${signature.text}`) : intern([options, mapper], "relational");
    return { text: sql, params: filled, positional: true, ...mapping(source, { whole: (rows) => mapper(rows as unknown[][]) }), rowwise: list, list, source };
  }
  const { fields, joinsNotNullableMap: joins } = prepared;
  if (prepared.queryMetadata?.type !== "select" || !Array.isArray(fields) || !fields.length)
    throw new TypeError("watch takes a Drizzle select, not an insert, update or delete: a live query is one SELECT");
  const keys: object[] = [options];
  const shape: unknown[] = [joins ?? null];
  for (const { path, field } of fields) {
    keys.push(decoderKey(decoderOf(field)));
    shape.push(path, joins && path.length === 2 && is(field, "Column") ? (field as { table: Record<symbol, string> }).table[tableName] : null);
  }
  const source = intern(keys, `select ${JSON.stringify(shape)}`);
  return { text: sql, params: filled, positional: true, ...mapping(source, { map: (row) => mapRow(fields, row as unknown[], joins) }), rowwise: true, list: true, source };
}

const mappings = new WeakMap<object, Pick<Selection, "map" | "whole">>();

/**
 * The mapping of a source's rows: the first one made for it, which every later query with the same
 * source maps alike. A Drizzle mapper holds the query it was built for, so this keeps one of them for
 * each mapping, not one for each live query.
 */
function mapping(source: object, made: Pick<Selection, "map" | "whole">): Pick<Selection, "map" | "whole"> {
  let kept = mappings.get(source);
  if (!kept) mappings.set(source, (kept = made));
  return kept;
}

/** A Kysely select as kybersql/kysely compiled it, with its plugins' mapping of each row. */
function kyselySelection(query: { toOperationNode(): { kind: string }; compile(): unknown }, options: object): Selection {
  if (query.toOperationNode().kind !== "SelectQueryNode") throw new TypeError("watch takes a Kysely select, not an insert, update or delete: a live query is one SELECT");
  const compiled = query.compile() as { sql: string; parameters: readonly unknown[] };
  const read = kyselyReads.get(compiled);
  if (!read) throw new TypeError("Build the Kysely select with liveQueries(db), from kybersql/kysely: a select from db itself hides which of its plugins map its rows");
  if (read instanceof Error) throw read;
  return {
    text: compiled.sql,
    params: [...compiled.parameters],
    positional: false,
    map: read.map,
    whole: read.whole,
    rowwise: read.rowwise,
    list: true,
    // Rows no plugin maps are the client's own, as handwritten SQL's are.
    source: read.keys.length ? intern([options, ...read.keys], "kysely") : options,
  };
}

/** `db.$count()`, as Drizzle's session counts: the `count` column of its one row, as a number. */
function countSelection(query: unknown, options: object): Selection {
  const { session } = query as { session?: { client?: { options?: object }; dialect?: { sqlToQuery(sql: unknown): { sql: string; params: unknown[] } } } };
  if (!is(session, "PostgresJsSession") || session?.client?.options !== options || !session.dialect)
    throw new TypeError("Build the Drizzle query with drizzle(sql), from drizzle-orm/postgres-js, on the client that watches it");
  const { sql, params } = session.dialect.sqlToQuery((query as { sql: unknown }).sql);
  return {
    text: sql,
    params: fill(params, {}),
    positional: false,
    whole: (rows) => Number((rows as Record<string, unknown>[])[0]!["count"]),
    rowwise: false,
    list: false,
    source: intern([options], "count"),
  };
}

/** What decodes a selected field's values, as Drizzle's mapResultRow finds it. */
function decoderOf(field: unknown): Decoder {
  if (is(field, "Column")) return field as Decoder;
  if (is(field, "SQL")) return (field as { decoder: Decoder }).decoder;
  if (is(field, "Subquery")) return (field as { _: { sql: { decoder: Decoder } } })._.sql.decoder;
  return (field as { sql: { decoder: Decoder } }).sql.decoder;
}

/**
 * A decoder as the object its decoding depends on. A column decodes by its class and its builder's
 * config, which an aliased table's column, a new proxy each time it is read, passes through; and
 * `.mapWith(fn)` wraps `fn` in a new object each time it is called.
 */
function decoderKey(decoder: Decoder): object {
  if (is(decoder, "Column")) return (decoder as { config?: object }).config ?? decoder;
  return Object.keys(decoder).length === 1 && typeof decoder.mapFromDriverValue === "function" ? decoder.mapFromDriverValue : decoder;
}

/**
 * A row of values, by position, as Drizzle's mapResultRow (drizzle-orm 0.45 utils.ts) maps it: each
 * value at its field's path, decoded, and an outer-joined table's object null where all its columns are.
 */
export function mapRow(fields: readonly Field[], row: readonly unknown[], joins: Record<string, boolean> | undefined): Record<string, unknown> {
  const nullify: Record<string, string | false> = {};
  const result: Record<string, unknown> = {};
  for (let i = 0; i < fields.length; i++) {
    const { path, field } = fields[i]!;
    let node = result;
    for (let j = 0; j < path.length - 1; j++) {
      const chunk = path[j]!;
      if (!(chunk in node)) node[chunk] = {};
      node = node[chunk] as Record<string, unknown>;
    }
    const raw = row[i];
    const value = (node[path[path.length - 1]!] = raw === null ? null : decoderOf(field).mapFromDriverValue(raw));
    if (joins && is(field, "Column") && path.length === 2) {
      const object = path[0]!;
      const table = (field as { table: Record<symbol, string> }).table[tableName]!;
      if (!(object in nullify)) nullify[object] = value === null ? table : false;
      else if (typeof nullify[object] === "string" && nullify[object] !== table) nullify[object] = false;
    }
  }
  if (joins) for (const [object, table] of Object.entries(nullify)) if (typeof table === "string" && !joins[table]) result[object] = null;
  return result;
}

/** Placeholders' values in a Drizzle query's parameters, as drizzle-orm's fillPlaceholders gives them. */
export function fill(params: readonly unknown[], values: Record<string, unknown>): unknown[] {
  return params.map((p) => {
    const value = is(p, "Placeholder") ? p : is(p, "Param") && is((p as { value: unknown }).value, "Placeholder") ? (p as { value: unknown }).value : undefined;
    if (value === undefined) return p;
    const { name } = value as { name: string };
    if (!(name in values)) throw new Error(`No value for placeholder "${name}" was provided`);
    return value === p ? values[name] : (p as { encoder: { mapToDriverValue(v: unknown): unknown } }).encoder.mapToDriverValue(values[name]);
  });
}

type SelectionItem = { tsKey: string; isJson: boolean; relationTableTsKey?: string; field?: unknown; selection?: SelectionItem[] };

/**
 * What a relational query's mapping depends on (Drizzle's mapRelationalRow): its schema and table,
 * and for each selected item its key, whether it is a relation and of which table, and its decoder.
 */
function relationalSignature(query: unknown): { keys: object[]; text: string } | undefined {
  const q = query as { schema?: object; tableConfig?: object; _toSQL?(): { query?: { selection?: SelectionItem[] } } };
  const selection = q._toSQL?.().query?.selection;
  if (!q.schema || !q.tableConfig || !Array.isArray(selection)) return undefined;
  const keys: object[] = [q.schema, q.tableConfig];
  const walk = (items: SelectionItem[]): unknown[] =>
    items.map((s) => {
      if (s.isJson) return [s.tsKey, s.relationTableTsKey, walk(s.selection ?? [])];
      keys.push(decoderKey(decoderOf(s.field)));
      return s.tsKey;
    });
  const text = JSON.stringify(walk(selection));
  return { keys, text };
}

type Leaves = Map<string, WeakRef<object>>;
type Node = { next: WeakMap<object, Node>; leaves: Leaves };
const roots = new WeakMap<object, Node>();
const forget = new FinalizationRegistry<{ leaves: Leaves; text: string; ref: WeakRef<object> }>(({ leaves, text, ref }) => {
  if (leaves.get(text) === ref) leaves.delete(text);
});

/**
 * One object for the same mapping: the same objects in order, and the same text. Each object holds
 * its branch weakly, so a mapping is forgotten once something it depends on is, and the object
 * itself is held weakly too: once no live query holds it, nothing is shared through it.
 */
function intern(keys: readonly object[], text: string): object {
  let level = roots;
  let node: Node | undefined;
  for (const key of keys) {
    node = level.get(key);
    if (!node) level.set(key, (node = { next: new WeakMap(), leaves: new Map() }));
    level = node.next;
  }
  let source = node!.leaves.get(text)?.deref();
  if (!source) {
    const ref = new WeakRef((source = {}));
    node!.leaves.set(text, ref);
    forget.register(source, { leaves: node!.leaves, text, ref });
  }
  return source;
}

/**
 * Whether a statement's text has an ORDER BY of its own: outside every parenthesis, string, quoted
 * name and comment, so not a window's, an aggregate's or a subquery's.
 */
export function ownOrderBy(text: string): boolean {
  let depth = 0;
  let last = "";
  for (let i = 0; i < text.length; ) {
    const c = text[i]!;
    if (c === "-" && text[i + 1] === "-") {
      const end = text.indexOf("\n", i);
      i = end === -1 ? text.length : end + 1;
    } else if (c === "/" && text[i + 1] === "*") {
      let nested = 1;
      for (i += 2; i < text.length && nested; i++) {
        if (text[i] === "/" && text[i + 1] === "*") (nested++, i++);
        else if (text[i] === "*" && text[i + 1] === "/") (nested--, i++);
      }
    } else if (c === "'" || c === '"') {
      // An E'' string escapes with a backslash too.
      const backslash = c === "'" && /(^|[^\w$])[eE]$/.test(text.slice(Math.max(0, i - 2), i));
      for (i++; i < text.length; i++) {
        if (backslash && text[i] === "\\") i++;
        else if (text[i] === c) {
          if (text[i + 1] === c) i++;
          else break;
        }
      }
      i++;
      last = "";
    } else if (c === "$") {
      const tag = /^\$(?:[A-Za-z_\u0080-￿][\w\u0080-￿]*)?\$/.exec(text.slice(i));
      if (tag) {
        const end = text.indexOf(tag[0], i + tag[0].length);
        i = end === -1 ? text.length : end + tag[0].length;
      } else for (i++; i < text.length && /\d/.test(text[i]!); i++);
      last = "";
    } else if (/[A-Za-z_\u0080-￿]/.test(c)) {
      const start = i;
      for (i++; i < text.length && /[\w$\u0080-￿]/.test(text[i]!); i++);
      const word = text.slice(start, i).toLowerCase();
      if (depth === 0 && last === "order" && word === "by") return true;
      last = word;
    } else {
      if (c === "(") depth++;
      else if (c === ")") depth--;
      if (!/\s/.test(c)) last = "";
      i++;
    }
  }
  return false;
}
