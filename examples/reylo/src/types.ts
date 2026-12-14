// What the type check shows of a Reylo import on kybersql: nothing here runs.
import type { Sql } from "kybersql";
import countOpen from "../queries/count_open.sql";
import getTodo from "../queries/get_todo.sql";
import listRecent from "../queries/list_recent.sql";
import listTodos from "../queries/list_todos.sql";

declare const sql: Sql;

export async function checks() {
  const todos = await sql.query(listTodos, { owner: "ada" });
  const todo: { id: string; title: string; done: boolean; created_at: string } = todos[0]!;
  // @ts-expect-error: owner is text
  await sql.query(listTodos, { owner: 1 });
  // @ts-expect-error: owner is required
  await sql.query(listTodos, {});
  // A query of at most one row, by its primary key: the row or null.
  const one = await sql.query(getTodo, { id: todo.id }, { signal: AbortSignal.timeout(1000) });
  one satisfies typeof todo | null;
  // @ts-expect-error: it may be null
  one.title;

  // Plain SQL, its row typed by hand.
  const rows = await sql.unsafe<{ n: bigint }[]>("select count(*) as n from todos where owner = $1", ["ada"]);
  rows[0]!.n satisfies bigint;
  await using plain = await sql.unsafe<{ id: string; title: string }[]>("select id, title from todos where owner = $1 order by id", ["ada"]).watch({
    key: (r) => r.id,
    onAdded: (e) => e.row.title satisfies string,
  });
  plain.data satisfies { id: string; title: string }[];
  await sql.begin(async (tx) => {
    (await tx.query(countOpen, { owner: "ada" })).open satisfies bigint;
    await tx.savepoint(async (sp) => (await sp.unsafe<{ n: bigint }[]>("select 1 as n"))[0]!.n satisfies bigint);
  });

  await using live = await sql.watch(listTodos, { owner: "ada" }, {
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

  // A list whose ORDER BY can tie is live like any other, in the order Postgres returns it.
  await using recent = await sql.watch(listRecent, { owner: "ada" }, { onAdded: (e) => e.row.title satisfies string });
  for (const row of recent.data) row.title satisfies string;

  // A query with exactly one row has value events only.
  await using open = await sql.watch(countOpen, { owner: "ada" }, { onChanged: (e) => e.value.open - e.previous.open satisfies bigint });
  open.data.open satisfies bigint;
  // @ts-expect-error: no row handlers on a one-row query
  await sql.watch(countOpen, { owner: "ada" }, { onAdded() {} });
  return todo;
}
