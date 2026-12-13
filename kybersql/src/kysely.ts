import { CamelCasePlugin, DeduplicateJoinsPlugin, type Kysely, type KyselyPlugin, QueryCreator, type QueryExecutor, WithSchemaPlugin } from "kysely";
import { kyselyResults } from "./orm.ts";

/** Build selects with the database's executor, including its result plugins. */
export function liveQueries<DB>(db: Kysely<DB>): QueryCreator<DB> {
  return new QueryCreator({ executor: tracked(db.getExecutor()) });
}

// Select builders hide their executor. Remember the plugins on the compiled query, not the
// database: withPlugin on a builder can give two selects on one database different results.
function tracked(executor: QueryExecutor): QueryExecutor {
  return {
    get adapter() { return executor.adapter; },
    get plugins() { return executor.plugins; },
    transformQuery: executor.transformQuery.bind(executor),
    executeQuery: executor.executeQuery.bind(executor),
    provideConnection: executor.provideConnection.bind(executor),
    stream: executor.stream.bind(executor),
    compileQuery(node, id) {
      const query = executor.compileQuery(node, id);
      kyselyResults.set(query, () => resultMapper(executor.plugins));
      return query;
    },
    withConnectionProvider: (provider) => tracked(executor.withConnectionProvider(provider)),
    withPlugin: (plugin) => tracked(executor.withPlugin(plugin)),
    withPlugins: (plugins) => tracked(executor.withPlugins(plugins)),
    withPluginAtFront: (plugin) => tracked(executor.withPluginAtFront(plugin)),
    withoutPlugins: () => tracked(executor.withoutPlugins()),
  };
}

// Kysely awaits transformResult on the entire result. A watch can decode just the rows a
// commit changed. Only transforms known to act synchronously on each row are equivalent.
function resultMapper(plugins: readonly KyselyPlugin[]) {
  const maps: ((row: unknown) => unknown)[] = [];
  for (const plugin of plugins) {
    if (plugin.transformResult === WithSchemaPlugin.prototype.transformResult ||
        plugin.transformResult === DeduplicateJoinsPlugin.prototype.transformResult) continue;
    if (plugin instanceof CamelCasePlugin && plugin.transformResult === CamelCasePlugin.prototype.transformResult) {
      const camel = plugin as unknown as { mapRow(row: unknown): unknown };
      maps.push((row) => camel.mapRow(row));
    } else {
      throw new TypeError(`Cannot watch a Kysely query with ${plugin.constructor.name}.transformResult: a live query needs a known row-by-row mapping, not a transform of the whole result`);
    }
  }
  if (!maps.length) return {};
  return { map: (row: unknown) => maps.reduce((value, map) => map(value), row) };
}
