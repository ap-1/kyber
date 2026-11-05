// What the type check shows of a Reylo import on kybersql: nothing here runs.
import type { Postgres } from "kybersql";
import countOpen from "../queries/count_open.sql";
import getTodo from "../queries/get_todo.sql";
import listRecent from "../queries/list_recent.sql";
import listTodos from "../queries/list_todos.sql";

declare const db: Postgres;

export async function checks() {
  const todos = await db.query(listTodos, { owner: "ada" });
  const todo: { id: string; title: string; done: boolean; created_at: string } = todos[0]!;
  // @ts-expect-error: owner is text
  await db.query(listTodos, { owner: 1 });
  // @ts-expect-error: owner is required
  await db.query(listTodos, {});
  // A query of at most one row, by its primary key: the row or null.
  const one = await db.query(getTodo, { id: todo.id }, { signal: AbortSignal.timeout(1000) });
  one satisfies typeof todo | null;
  // @ts-expect-error: it may be null
  one.title;

  // Plain SQL, its row typed by hand.
  const rows = await db.query<{ n: bigint }>("select count(*) as n from todos where owner = $1", ["ada"]);
  rows[0]!.n satisfies bigint;
  await using plain = await db.watch<{ id: string; title: string }>("select id, title from todos where owner = $1 order by id", ["ada"], {
    key: (r) => r.id,
    onAdded: (e) => e.row.title satisfies string,
  });
  plain.data satisfies { id: string; title: string }[];
  await db.transaction(async (tx) => {
    (await tx.query(countOpen, { owner: "ada" })).open satisfies bigint;
    await tx.transaction(async (sp) => (await sp.query<{ n: bigint }>("select 1 as n"))[0]!.n satisfies bigint);
  });

  await using live = await db.watch(listTodos, { owner: "ada" }, {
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
  await db.watch(listRecent, { owner: "ada" });

  // A query with exactly one row has value events only.
  await using open = await db.watch(countOpen, { owner: "ada" }, { onChanged: (e) => e.value.open - e.previous.open satisfies bigint });
  open.data.open satisfies bigint;
  // @ts-expect-error: no row handlers on a one-row query
  await db.watch(countOpen, { owner: "ada" }, { onAdded() {} });
  return todo;
}
