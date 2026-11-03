// A Reylo import on kybersql: run once, then live. Every type here comes from the database.
import { Postgres } from "kybersql";
import addTodo from "../queries/add_todo.sql";
import countOpen from "../queries/count_open.sql";
import finishTodo from "../queries/finish_todo.sql";
import listTodos from "../queries/list_todos.sql";
import { ordered } from "./ordered.ts";

const sql = new Postgres(process.env.DATABASE_URL);

// An ordinary query: the import's input in, its output back.
const todos = await sql.query(listTodos, { owner: "ada" });
//    ^? { id: string; title: string; done: boolean; created_at: string }[]
console.log(`ada has ${todos.length} open: ${todos.map((t) => t.title).join(", ")}`);

// The same query, live: its first result now, then each change a commit makes, to the handlers.
let changes = 0;
let done!: () => void;
const finished = new Promise<void>((r) => (done = r));
const count = () => ++changes === 2 && done();
await using live = await sql.watch(ordered(listTodos), { owner: "ada" }, {
  key: (t) => t.id,
  onAdded: (e) => (console.log(`added at ${e.newIndex}: ${e.row.title}`), count()),
  onChanged: (e) => (console.log(`changed at ${e.newIndex} (was ${e.oldIndex}): ${e.row.title}`), count()),
  onRemoved: (e) => (console.log(`removed at ${e.oldIndex}: ${e.row.title}`), count()),
});
console.log(`first result: ${live.initialData.length} rows`);
// A query with exactly one row is live as a value.
await using open = await sql.watch(countOpen, { owner: "ada" });

// Writes from anywhere: this process, another one, psql.
const { txid } = await sql.query(addTodo, { owner: "ada", title: "Write the docs" });
console.log(`added in transaction ${txid}`);
await sql.query(finishTodo, { id: live.initialData.at(-1)!.id });
await finished;
await open.sync();
console.log(`open: ${open.data.open}`);
await live.close();
await open.close();
await sql.end();
