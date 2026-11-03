// What the type check shows of watch(): nothing here runs. The typecheck holds each line, and each
// expected error to the line below it.
import type { LiveQuery, Postgres, StandardQueryV1 } from "../src/index.ts";

declare const sql: Postgres;
type Todo = { id: string; title: string };
type Query<Output, Extra = {}> = StandardQueryV1<{ owner: string }, Output, "postgres"> & {
  readonly "~standard": { readonly query: StandardQueryV1.Query<Output, "postgres"> & Extra };
};
declare const ordered: Query<Todo[], { readonly ordered: true }>;
declare const unordered: Query<Todo[]>;
declare const count: Query<{ open: bigint }>;
declare const maybe: Query<Todo | null>;

export async function checks() {
  const todos = await sql.watch(ordered, { owner: "ada" }, {
    key: (t) => t.id,
    onAdded(e) {
      e.row.title satisfies string;
      e.newIndex satisfies number;
    },
    onChanged(e) {
      e.previous.title satisfies string;
      e.oldIndex satisfies number;
    },
    onRemoved(e) {
      e.oldIndex satisfies number;
    },
    onValue(value) {
      value satisfies Todo[];
    },
  });
  todos satisfies LiveQuery<Todo[]>;
  todos.initialData satisfies Readonly<Todo[]>;
  todos.data satisfies Todo[];
  for await (const e of todos) {
    if (e.kind === "added") e.newIndex satisfies number;
    // @ts-expect-error: no snapshot event
    if (e.kind === "snapshot") void e;
  }
  await todos.close();

  // @ts-expect-error: a list whose query does not say its order is total
  await sql.watch(unordered, { owner: "ada" });

  const open = await sql.watch(count, { owner: "ada" }, { onChanged: (e) => e.previous.open satisfies bigint, onValue: (v) => v.open satisfies bigint });
  open.data.open satisfies bigint;
  for await (const e of open) e.value.open satisfies bigint;
  // @ts-expect-error: no row handlers on a one-row query
  await sql.watch(count, { owner: "ada" }, { onAdded() {} });
  // @ts-expect-error: no row handlers on a one-row query
  await sql.watch(maybe, { owner: "ada" }, { onRemoved() {} });
}
