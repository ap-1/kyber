// Structural types keep the optional ORMs (and their other drivers) out of a consumer's declarations.
export interface KyselySelect<T> {
  toOperationNode(): { readonly kind: "SelectQueryNode" };
  compile(): { sql: string; parameters: readonly unknown[]; query: { kind: string } };
  execute(): Promise<T>;
}

export interface DrizzlePrepared<T> {
  getQuery(): { sql: string; params: unknown[] };
  execute(placeholders?: Record<string, unknown>): Promise<T>;
}

export interface DrizzleSelect<T> {
  readonly _: { readonly dialect: "pg"; readonly selectMode: string };
  prepare(name: string): DrizzlePrepared<T>;
}

type Select = KyselySelect<unknown[]> | DrizzleSelect<unknown[]> | DrizzlePrepared<unknown[]>;

export function isSelect(value: unknown): value is Select {
  return typeof value === "object" && value !== null && "execute" in value &&
    ("compile" in value || "getQuery" in value || "prepare" in value);
}

export interface Selection {
  text: string;
  params: unknown[];
  map?: (values: unknown) => unknown;
}

export async function selection(query: Select, placeholders: Record<string, unknown> | undefined, options: object): Promise<Selection> {
  if ("compile" in query) {
    const compiled = query.compile();
    if (compiled.query.kind !== "SelectQueryNode") throw new TypeError("A live Kysely query must be a select");
    if (placeholders !== undefined) throw new TypeError("Bind Kysely parameters in the select");
    return { text: compiled.sql, params: [...compiled.parameters] };
  }

  // Drizzle 0.45's PostgresJsPreparedQuery.execute calls fillPlaceholders and maps .values()
  // through mapResultRow. Only the prepared query has the ordered paths and join nullability.
  const prepared = "getQuery" in query ? query : query.prepare("kyber");
  const { fields, joinsNotNullableMap, queryMetadata, client } = prepared as DrizzlePrepared<unknown[]> & {
    fields?: { path: string[] }[];
    joinsNotNullableMap?: object;
    queryMetadata?: { type: string };
    client?: { options: object };
  };
  if (queryMetadata?.type !== "select" || !Array.isArray(fields) || !fields.length || !joinsNotNullableMap)
    throw new TypeError("A live Drizzle query must be a drizzle-orm 0.45 postgres-js select");
  if (client?.options !== options) throw new TypeError("Build the Drizzle select with drizzle(sql) on the same kybersql client");
  const joins = { ...joinsNotNullableMap };
  const { sql, params } = prepared.getQuery();
  const { fillPlaceholders } = await import("drizzle-orm");
  const { mapResultRow } = await import("drizzle-orm/utils") as unknown as {
    mapResultRow(fields: object[], row: unknown[], joins: object): unknown;
  };
  return {
    text: sql,
    params: fillPlaceholders(params, placeholders ?? {}),
    map(values) {
      if (!Array.isArray(values) || values.length !== fields.length)
        throw new TypeError("A live Drizzle query needs one result column per selected field");
      return mapResultRow(fields, values, joins);
    },
  };
}
