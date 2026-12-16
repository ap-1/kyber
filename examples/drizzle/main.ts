import { asc, eq } from "drizzle-orm";
import { drizzle } from "drizzle-orm/postgres-js";
import { postgres } from "kybersql";
import { live } from "kybersql/drizzle";
import { todos } from "./schema.ts";

const url = process.env.DATABASE_URL;
if (!url) throw new Error("Set DATABASE_URL to a Postgres database with kyber installed");

await using sql = postgres(url);
const db = drizzle(sql);

const openTodos = db
  .select()
  .from(todos)
  .where(eq(todos.done, false))
  .orderBy(asc(todos.id));

await using watch = await sql.watch(live(openTodos), {
  key: (row) => row.id,
  onAdded: (e) => console.log(`added: #${e.row.id} ${e.row.title}`),
  onChanged: (e) => console.log(`renamed: ${e.previous.title} → ${e.row.title}`),
  onRemoved: (e) => console.log(`completed: #${e.row.id} ${e.row.title}`),
});

console.log("initial open todos:", watch.data.length);

const [todo] = await db.insert(todos).values({ title: "Try kybersql/drizzle" }).returning();
await watch.sync();

await db.update(todos).set({ title: "Ship kybersql/drizzle" }).where(eq(todos.id, todo!.id));
await watch.sync();

await db.update(todos).set({ done: true }).where(eq(todos.id, todo!.id));
await watch.sync();

await db.delete(todos).where(eq(todos.id, todo!.id));
await watch.sync();
