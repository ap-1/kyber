// Run against a throwaway database with CREATE EXTENSION kyber.
import { inspect } from "node:util";
import postgres from "kybersql";
import { liveQueries } from "kybersql/kysely";
import { asc, eq, relations } from "drizzle-orm";
import { drizzle } from "drizzle-orm/postgres-js";
import { boolean, integer, pgTable, text } from "drizzle-orm/pg-core";
import { CamelCasePlugin, Kysely } from "kysely";
import { PostgresJSDialect } from "kysely-postgres-js";

const lists = pgTable("orm_lists", { id: integer().primaryKey(), name: text().notNull() });
const todos = pgTable("orm_todos", {
  id: integer().primaryKey(),
  listId: integer("list_id").notNull(),
  title: text().notNull(),
  done: boolean().notNull().default(false),
});
const listRelations = relations(lists, ({ many }) => ({ todos: many(todos) }));
const todoRelations = relations(todos, ({ one }) => ({ list: one(lists, { fields: [todos.listId], references: [lists.id] }) }));
type Database = { ormTodos: { id: number; listId: number; title: string; done: boolean } };

const url = process.env.KYBER_TEST_PG;
if (!url) throw new Error("Set KYBER_TEST_PG to a throwaway database");
await using sql = postgres(url);
await sql`create table orm_lists (id int primary key, name text not null)`;
await sql`create table orm_todos (id int primary key, list_id int not null references orm_lists, title text not null, done boolean not null default false)`;
try {
  await sql`insert into orm_lists values (1, 'home')`;
  await sql`insert into orm_todos (id, list_id, title) values (1, 1, 'tea'), (2, 1, 'post')`;
  const db = drizzle(sql, { schema: { lists, todos, listRelations, todoRelations } });
  const ky = liveQueries(new Kysely<Database>({ dialect: new PostgresJSDialect({ postgres: sql }), plugins: [new CamelCasePlugin()] }));

  const open = db
    .select({ id: todos.id, title: todos.title, list: lists.name })
    .from(todos)
    .innerJoin(lists, eq(lists.id, todos.listId))
    .where(eq(todos.done, false))
    .orderBy(todos.id)
    .limit(10);
  await using page = await sql.watch(open, {
    ordered: true,
    onAdded: ({ row, newIndex }) => console.log("added", newIndex, row),
    onRemoved: ({ row, oldIndex }) => console.log("removed", oldIndex, row),
  });
  await using home = await sql.watch(db.query.lists.findFirst({ where: eq(lists.id, 1), with: { todos: { columns: { title: true, done: true }, orderBy: [asc(todos.id)] } } }));
  await using left = await sql.watch(db.$count(todos, eq(todos.done, false)));
  await using latest = await sql.watch(ky.selectFrom("ormTodos").select(["id", "listId", "title"]).orderBy("id", "desc").limit(1), { ordered: true });

  const show = () => inspect({ page: page.data, home: home.data, left: left.data, latest: latest.data }, { depth: null });
  console.log("before", show());
  await sql`insert into orm_todos (id, list_id, title) values (3, 1, 'bins')`;
  await sql`update orm_todos set done = true where id = 1`;
  await Promise.all([page.sync(), home.sync(), left.sync(), latest.sync()]);
  console.log("after", show());
} finally {
  await sql`drop table orm_todos, orm_lists`;
}
