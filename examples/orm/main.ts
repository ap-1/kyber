// Run against a throwaway database with CREATE EXTENSION kyber.
import postgres from "kybersql";
import { liveQueries } from "kybersql/kysely";
import { drizzle } from "drizzle-orm/postgres-js";
import { integer, pgTable, text } from "drizzle-orm/pg-core";
import { Kysely } from "kysely";
import { PostgresJSDialect } from "kysely-postgres-js";

const url = process.env.KYBER_TEST_PG;
if (!url) throw new Error("Set KYBER_TEST_PG to a throwaway database");
await using sql = postgres(url);
await using other = postgres(url); // Drizzle changes its client's date parsers.
await sql`create table orm_todos (id int primary key, title text not null)`;
try {
  await sql`insert into orm_todos values (1, 'tea')`;
  const todos = pgTable("orm_todos", { id: integer().primaryKey(), title: text().notNull() });
  const db = drizzle(sql);
  const list = db.select({ id: todos.id, task: todos.title }).from(todos).orderBy(todos.id);
  await using a = await sql.watch(list, { ordered: true });

  const ky = new Kysely<{ orm_todos: { id: number; title: string } }>({
    dialect: new PostgresJSDialect({ postgres: other }),
  });
  const first = liveQueries(ky).selectFrom("orm_todos").select(["id", "title as task"]).orderBy("id").limit(1);
  await using b = await other.watch(first, { ordered: true });

  console.log("before", a.data, b.data);
  await sql`insert into orm_todos values (0, 'coffee')`;
  await Promise.all([a.sync(), b.sync()]);
  console.log("after", a.data, b.data);
} finally {
  await sql`drop table orm_todos`;
}
