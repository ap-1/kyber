// A Reylo import on kybersql: run once, then live. Every type here comes from the database.
import { Postgres } from "kybersql";
import addTodo from "../queries/add_todo.sql";
import countOpen from "../queries/count_open.sql";
import finishTodo from "../queries/finish_todo.sql";
import listTodos from "../queries/list_todos.sql";

const sql = new Postgres(process.env.DATABASE_URL);

// An ordinary query: the import's input in, its output back.
const todos = await sql.query(listTodos, { owner: "ada" });
//    ^? { id: string; title: string; done: boolean; created_at: string }[]
console.log(`ada has ${todos.length} open: ${todos.map((t) => t.title).join(", ")}`);

// The same query, live: its rows now, then an event for each change a commit makes.
const live = sql.watch(listTodos, { owner: "ada" }, { key: (t) => t.id });
// A query with exactly one row is live as a value.
const open = sql.watch(countOpen, { owner: "ada" });

let events = 0;
for await (const e of live) {
  switch (e.kind) {
    case "snapshot":
      console.log(`snapshot: ${e.rows.length} rows`);
      // Writes from anywhere: this process, another one, psql.
      void (async () => {
        const { txid } = await sql.query(addTodo, { owner: "ada", title: "Write the docs" });
        console.log(`added in transaction ${txid}`);
        await sql.query(finishTodo, { id: e.rows.at(-1)!.id });
      })();
      break;
    case "added":
      console.log(`added at ${e.index}: ${e.row.title}`);
      break;
    case "changed":
      console.log(`changed at ${e.index} (was ${e.from}): ${e.row.title}`);
      break;
    case "removed":
      console.log(`removed at ${e.index}: ${e.row.title}`);
      break;
  }
  if (++events === 3) break;
}
console.log(`open: ${open.value?.open ?? (await first(open.values())).open}`);
await sql.end();

async function first<T>(values: AsyncIterable<T>): Promise<T> {
  for await (const v of values) return v;
  throw new Error("no value");
}
