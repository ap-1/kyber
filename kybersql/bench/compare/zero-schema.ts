// Zero's schema and its one synced query, shared by the benchmark's clients and its query endpoint.
import { createBuilder, createSchema, defineQueries, defineQuery, number, string, table } from "@rocicorp/zero";
import { z } from "zod";

const items = table("items").columns({ id: number(), owner: number(), title: string(), body: string() }).primaryKey("id");
export const schema = createSchema({ tables: [items] });
const zql = createBuilder(schema);
export const queries = defineQueries({
  items: {
    byOwner: defineQuery(z.object({ owner: z.number() }), ({ args: { owner } }) => zql.items.where("owner", owner).orderBy("id", "asc")),
  },
});
