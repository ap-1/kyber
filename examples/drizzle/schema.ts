import { boolean, integer, pgTable, text } from "drizzle-orm/pg-core";

export const todos = pgTable("todos", {
  id: integer().generatedAlwaysAsIdentity().primaryKey(),
  title: text().notNull(),
  done: boolean().notNull().default(false),
});
