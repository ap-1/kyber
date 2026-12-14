// kybersql's README examples for Drizzle and Kysely, made whole and run against a server with kyber, from the packed package with both ORMs installed: type-checked in a fresh project, where the only errors allowed are in Drizzle's own declarations, and run, compiled, by Node 22.
//
//   DATABASE_URL=postgres://… node orm.ts
import postgres from "kybersql";
import { live } from "kybersql/drizzle";
import { live as liveSelect, liveQueries } from "kybersql/kysely";
import { count, eq, placeholder, relations } from "drizzle-orm";
import { drizzle } from "drizzle-orm/postgres-js";
import { boolean, integer, pgTable, text } from "drizzle-orm/pg-core";
import { CamelCasePlugin, Kysely } from "kysely";
import { PostgresJSDialect } from "kysely-postgres-js";

const url = process.env.DATABASE_URL;
if (!url) throw new Error("DATABASE_URL names the server");
const deadline = setTimeout(() => {
  console.error("the README's ORM examples did not finish within 120 s");
  process.exit(1);
}, 120_000);
deadline.unref();

function check(ok: boolean, what: string): void {
  if (!ok) throw new Error(`README example failed: ${what}`);
  console.log(`ok: ${what}`);
}
const same = (a: unknown, b: unknown) => JSON.stringify(a) === JSON.stringify(b);

const lists = pgTable("lists", { id: integer().primaryKey(), name: text().notNull() });
const todos = pgTable("todos", {
  id: integer().primaryKey(),
  listId: integer("list_id").notNull(),
  title: text().notNull(),
  done: boolean().notNull().default(false),
});
const listRelations = relations(lists, ({ many }) => ({ todos: many(todos) }));
const todoRelations = relations(todos, ({ one }) => ({ list: one(lists, { fields: [todos.listId], references: [lists.id] }) }));
type Database = { todos: { id: number; listId: number; title: string; done: boolean } };

const sql = postgres(url, { onnotice: () => {} });
try {
  await sql`drop table if exists todos, lists`;
  await sql`create table lists (id int primary key, name text not null)`;
  await sql`create table todos (id int primary key, list_id int not null references lists, title text not null, done boolean not null default false)`;
  await sql`insert into lists values (1, 'home'), (2, 'work')`;
  await sql`insert into todos (id, list_id, title) values (1, 1, 'tea'), (2, 2, 'post')`;
  await sql`do $$ begin if not exists (select from pg_roles where rolname = 'authenticated') then create role authenticated; end if; end $$`;
  await sql`grant select on todos, lists to authenticated`;
  await sql`alter table todos enable row level security`;
  await sql`create policy own_list on todos for select to authenticated using (list_id = (current_setting('request.jwt.claims')::json->>'list')::int)`;
  const claims = JSON.stringify({ list: 2 });

  {
    const db = drizzle(sql, { schema: { lists, todos, listRelations, todoRelations } });
    const open = db.select().from(todos).where(eq(todos.done, false)).orderBy(todos.id);
    await using page = await sql.watch(live(open));
    check(same(page.initialData, await open), "a Drizzle select starts from the rows await returns");

    await using home = await sql.watch(live(db.query.lists.findFirst({ where: eq(lists.id, 1), with: { todos: true } })));
    const left = db.select({ n: count() }).from(todos).where(eq(todos.done, false));
    await using counted = await sql.watch(live(left));
    check(home.data?.todos.length === 1 && same(counted.data, [{ n: 2 }]), "a relational query and a count are live");

    const inList = db.select().from(todos).where(eq(todos.listId, placeholder("list"))).orderBy(todos.id);
    await using mine = await sql.watch(live(inList, { placeholders: { list: 1 } }));
    check(same(mine.data, await inList.prepare("in_list").execute({ list: 1 })), "a select takes its placeholders");

    const ky = liveQueries(new Kysely<Database>({ dialect: new PostgresJSDialect({ postgres: sql }), plugins: [new CamelCasePlugin()] }));
    await using latest = await sql.watch(liveSelect(ky.selectFrom("todos").select(["id", "listId"]).orderBy("id", "desc").limit(10)));
    check(same(latest.data, [{ id: 2, listId: 2 }, { id: 1, listId: 1 }]), "a Kysely select's rows are in camelCase");

    await using theirs = await sql.as({ role: "authenticated", settings: { "request.jwt.claims": claims } }).watch(live(open));
    check(same(theirs.data, [{ id: 2, listId: 2, title: "post", done: false }]), "sql.as(identity).watch() runs as that user, under row-level security");

    await sql`insert into todos (id, list_id, title) values (3, 1, 'bins')`;
    await sql`update todos set done = true where id = 1`;
    await Promise.all([page.sync(), home.sync(), counted.sync(), mine.sync(), latest.sync(), theirs.sync()]);
    check(same(page.data, await open), "every commit reaches the Drizzle select");
    check(home.data?.todos.length === 2 && same(counted.data, [{ n: 2 }]), "and the relational query and the count");
    check(same(mine.data, await inList.prepare("in_list_again").execute({ list: 1 })), "and the select with placeholders");
    check(same(latest.data, [{ id: 3, listId: 1 }, { id: 2, listId: 2 }, { id: 1, listId: 1 }]), "and the Kysely select");
    check(theirs.data.length === 1, "and the identity's select, which sees only its own list");
  }
  await sql`drop table todos, lists`;
} finally {
  await sql.end();
}
console.log("every README ORM example ran");
