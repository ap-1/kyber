// What the type check proves of a Reylo import on kyberpg: nothing here runs.
import type { kyberpg } from "kyberpg";
import countOpen from "../queries/count_open.sql";
import listTodos from "../queries/list_todos.sql";

declare const sql: ReturnType<typeof kyberpg>;

export async function checks() {
  const todos = await sql.query(listTodos, { owner: "ada" });
  const todo: { id: string; title: string; done: boolean; created_at: string } = todos[0]!;
  // @ts-expect-error: owner is text
  await sql.query(listTodos, { owner: 1 });
  // @ts-expect-error: owner is required
  await sql.query(listTodos, {});

  for await (const e of sql.live(listTodos, { owner: "ada" })) {
    if (e.kind === "snapshot") e.rows satisfies (typeof todo)[];
    if (e.kind === "added" || e.kind === "removed") e.row.title satisfies string;
    if (e.kind === "changed") e.from satisfies number;
  }
  for await (const e of sql.live(countOpen, { owner: "ada" })) {
    // A query with exactly one row has value events only.
    if (e.kind === "changed") e.value.open satisfies bigint;
    // @ts-expect-error: no row events for a value
    if (e.kind === "added") void e;
  }
  return todo;
}
