// What the type check shows of a Reylo import on kybersql: nothing here runs.
import type { Postgres } from "kybersql";
import countOpen from "../queries/count_open.sql";
import listRecent from "../queries/list_recent.sql";
import listTodos from "../queries/list_todos.sql";
import { ordered } from "./ordered.ts";

declare const sql: Postgres;

export async function checks() {
  const todos = await sql.query(listTodos, { owner: "ada" });
  const todo: { id: string; title: string; done: boolean; created_at: string } = todos[0]!;
  // @ts-expect-error: owner is text
  await sql.query(listTodos, { owner: 1 });
  // @ts-expect-error: owner is required
  await sql.query(listTodos, {});

  await using live = await sql.watch(ordered(listTodos), { owner: "ada" }, {
    onAdded: (e) => e.row.title satisfies string,
    onChanged: (e) => [e.oldIndex, e.newIndex] satisfies number[],
    onRemoved: (e) => e.row.id satisfies string,
    onValue: (value) => value satisfies (typeof todo)[],
  });
  live.initialData satisfies Readonly<(typeof todo)[]>;
  live.data satisfies (typeof todo)[];
  for await (const e of live) {
    if (e.kind === "added" || e.kind === "removed") e.row.title satisfies string;
    if (e.kind === "changed") e.previous.title satisfies string;
    // @ts-expect-error: no event for the first result
    if (e.kind === "snapshot") void e;
  }

  // @ts-expect-error: a list whose ORDER BY ends with no unique column has no total order
  await sql.watch(listRecent, { owner: "ada" });

  // A query with exactly one row has value events only.
  await using open = await sql.watch(countOpen, { owner: "ada" }, { onChanged: (e) => e.value.open - e.previous.open satisfies bigint });
  open.data.open satisfies bigint;
  // @ts-expect-error: no row handlers on a one-row query
  await sql.watch(countOpen, { owner: "ada" }, { onAdded() {} });
  return todo;
}
