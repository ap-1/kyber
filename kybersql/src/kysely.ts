// Kysely selects as kybersql adapted queries: the SQL Kysely compiles, and each row mapped as the
// database's plugins map an awaited query's.
import { type AdaptedQuery, intern } from "./adapted.ts";
import * as kysely from "kysely";
import { type Kysely, type KyselyPlugin, QueryCreator, type QueryExecutor, type SelectQueryBuilder } from "kysely";

/**
 * Builds selects that `live` takes, with the database's executor and plugins: a live query maps each
 * row as those plugins map an awaited query's rows.
 */
export function liveQueries<DB>(db: Kysely<DB>): QueryCreator<DB> {
  return new QueryCreator({ executor: tracked(db.getExecutor()) });
}

/**
 * A Kysely select built from `liveQueries(db)`, for `sql.watch`: its rows as Kysely
 * returns them from the same select executed.
 */
export function live<Q extends SelectQueryBuilder<any, any, any>>(query: Q): AdaptedQuery<Awaited<ReturnType<Q["execute"]>>> {
  if (query.toOperationNode().kind !== "SelectQueryNode") throw new TypeError("A live query is one SELECT: not an insert, update or delete");
  const compiled = query.compile();
  const read = reads.get(compiled);
  if (!read) throw new TypeError("Build the select with liveQueries(db), from kybersql/kysely: a select from db itself hides which of its plugins map its rows");
  if (read instanceof Error) throw read;
  const props: AdaptedQuery.Props<Awaited<ReturnType<Q["execute"]>>> = {
    version: 1,
    text: compiled.sql,
    params: [...compiled.parameters],
    ...(read.map ? { row: read.map } : {}),
    // Rows no plugin maps are read as SQL written by hand on the client is, and share as it does.
    share: intern(read.keys),
  };
  return { "~kybersql": props };
}

/** How the plugins of the executor that compiled a select map each of its rows. */
interface Read {
  /** The objects the mapping depends on: the plugins that map rows, in order. */
  keys: readonly object[];
  map?: ((row: unknown) => unknown) | undefined;
}

/** Compiled selects, by the object `compile()` returned, as `liveQueries` compiled them. */
const reads = new WeakMap<object, Read | Error>();

// A select builder hides its executor. Record what maps the rows on each compiled query, not on
// the database: withPlugin on one select gives it plugins another select of the database lacks.
function tracked(executor: QueryExecutor): QueryExecutor {
  return {
    get adapter() {
      return executor.adapter;
    },
    get plugins() {
      return executor.plugins;
    },
    transformQuery: executor.transformQuery.bind(executor),
    executeQuery: executor.executeQuery.bind(executor),
    provideConnection: executor.provideConnection.bind(executor),
    stream: executor.stream.bind(executor),
    compileQuery(node, queryId) {
      const query = executor.compileQuery(node, queryId);
      reads.set(query, readOf(executor));
      return query;
    },
    withConnectionProvider: (provider) => tracked(executor.withConnectionProvider(provider)),
    withPlugin: (plugin) => tracked(executor.withPlugin(plugin)),
    withPlugins: (plugins) => tracked(executor.withPlugins(plugins)),
    withPluginAtFront: (plugin) => tracked(executor.withPluginAtFront(plugin)),
    withoutPlugins: () => tracked(executor.withoutPlugins()),
  };
}

// Plugins whose transformResult returns the result it is given. SafeNullComparisonPlugin is new in Kysely 0.29.
const unchanged = new Set(
  ([kysely.WithSchemaPlugin, kysely.DeduplicateJoinsPlugin, kysely.HandleEmptyInListsPlugin, (kysely as { SafeNullComparisonPlugin?: unknown }).SafeNullComparisonPlugin] as ({ prototype: KyselyPlugin } | undefined)[])
    .filter((c) => c !== undefined)
    .map((c) => c.prototype.transformResult),
);

const byExecutor = new WeakMap<QueryExecutor, Read | Error>();

function readOf(executor: QueryExecutor): Read | Error {
  let read = byExecutor.get(executor);
  if (!read) byExecutor.set(executor, (read = readOfPlugins(executor)));
  return read;
}

/**
 * How an executor's plugins map a result's rows, as a mapping of each row alone. Kysely awaits
 * transformResult on the whole result, and a live query reads only the rows a commit changed, so it
 * takes only plugins known to map each row alone, at once, and refuses the rest with the reason.
 */
function readOfPlugins(executor: QueryExecutor): Read | Error {
  if (!(executor.adapter instanceof kysely.PostgresAdapter)) return new TypeError("A live query is a select of a PostgreSQL Kysely: this one's dialect is another database's");
  const keys: object[] = [];
  const maps: ((row: unknown) => unknown)[] = [];
  for (const plugin of executor.plugins) {
    const transform = plugin.transformResult;
    if (unchanged.has(transform)) continue;
    if (plugin instanceof kysely.CamelCasePlugin && transform === kysely.CamelCasePlugin.prototype.transformResult) {
      // transformResult maps each row with mapRow, which a subclass may override, as its camelCase.
      const camel = plugin as unknown as { mapRow(row: unknown): unknown };
      keys.push(plugin);
      maps.push((row) => camel.mapRow(row));
    } else if (plugin instanceof kysely.ParseJSONResultsPlugin && transform === kysely.ParseJSONResultsPlugin.prototype.transformResult) {
      // Kysely 0.28 keeps its options as `opt`.
      type Options = kysely.ParseJSONResultsPluginOptions & { shouldParse?: unknown };
      const kept = plugin as { options?: Options; opt?: Options };
      const options: Options = kept.options ?? kept.opt ?? {};
      // A shouldParse of its own is given each value's path, which starts at the row's index in the
      // whole result, and its errors fail the awaited query, where a live query maps changed rows alone.
      if (options.shouldParse) return refuse(plugin, "with its own shouldParse, which is given each row's index in the whole result");
      // Mapping a row in place gives what a new row would have: each row decoded is a new object.
      const parse = new kysely.ParseJSONResultsPlugin({ ...options, objectStrategy: "in-place" });
      keys.push(plugin);
      maps.push((row) => {
        const rows = [row];
        // Its transformResult does all its work before it returns, in place.
        void parse.transformResult({ queryId: { queryId: "" } as kysely.QueryId, result: { rows } } as Parameters<KyselyPlugin["transformResult"]>[0]);
        return rows[0];
      });
    } else {
      return refuse(plugin, "");
    }
  }
  if (!maps.length) return { keys };
  return { keys, map: maps.length === 1 ? maps[0] : (row) => maps.reduce((value, map) => map(value), row) };
}

function refuse(plugin: KyselyPlugin, why: string): TypeError {
  const name = (plugin as { constructor?: { name?: string } }).constructor?.name || "a plugin";
  return new TypeError(
    `A live query cannot apply ${name}.transformResult${why ? ` ${why}` : ""}: it maps the rows a commit changes, one at a time, so it applies only the plugins known to map each row alone (CamelCasePlugin, ParseJSONResultsPlugin) and those that leave results as they are. Build the select from liveQueries(db.withoutPlugins()), adding back the plugins it needs`,
  );
}
