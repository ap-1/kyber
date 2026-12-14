// What the type check shows of the client's calls: nothing here runs. The typecheck holds each line,
// and each expected error to the line below it.
import type { LiveQuery, Sql, StandardQueryV1, StandardWatchV1, WatchOptions } from "../src/index.ts";
import type { Postgres, PostgresRow as Row, Queryable, Transaction } from "./reference/index.ts";

declare const sql: Postgres;
/** The client, `postgres()`. */
declare const pg: Sql;
declare const tx: Transaction;
declare const signal: AbortSignal;
type Todo = { id: string; title: string };
type Query<Output, Extra = {}> = StandardQueryV1<{ owner: string }, Output, "postgres"> & {
  readonly "~standard": { readonly query: StandardQueryV1.Query<Output, "postgres"> & Extra };
};
declare const ordered: Query<Todo[], { readonly ordered: true }>;
declare const unordered: Query<Todo[]>;
declare const count: Query<{ open: bigint }>;
declare const maybe: Query<Todo | null>;
// One row whose value is an array, and a list of bare values.
declare const oneArray: Query<number[], { readonly cardinality: "one" }>;
declare const bareList: Query<string[], { readonly cardinality: "many"; readonly ordered: true }>;
declare const bareListUnordered: Query<string[], { readonly cardinality: "many" }>;
declare const noInput: StandardQueryV1<{}, Todo[], "postgres">;
// As Reylo types a query with no parameters.
declare const reyloEmpty: StandardQueryV1<Record<never, never>, Todo[], "postgres">;
declare const emptyOrdered: StandardQueryV1<Record<never, never>, Todo[], "postgres"> & { readonly "~standard": { readonly query: { readonly ordered: true } } };
declare const emptyOne: StandardQueryV1<Record<never, never>, { n: bigint }, "postgres">;
declare const undefinedInput: StandardQueryV1<undefined, Todo[], "postgres">;
declare const voidInput: StandardQueryV1<void, Todo[], "postgres">;
declare const orUndefined: StandardQueryV1<{ owner: string } | undefined, Todo[], "postgres">;
declare const optional: StandardQueryV1<{ owner?: string }, Todo[], "postgres">;
declare const anyInput: StandardQueryV1<any, Todo[], "postgres">;
declare const unknownInput: StandardQueryV1<unknown, Todo[], "postgres">;

/** Holds only where the two types are the same, in both directions, `any` apart. */
type Equal<A, B> = (<X>() => X extends A ? 1 : 2) extends <X>() => X extends B ? 1 : 2 ? true : false;
const same = <A, B>(_: Equal<A, B> extends true ? true : never) => {};

export async function queries() {
  // A Standard Query: its output, by its cardinality, and its input checked.
  const todos = await sql.query(ordered, { owner: "ada" });
  same<typeof todos, Todo[]>(true);
  const todo = await sql.query(maybe, { owner: "ada" }, { signal });
  same<typeof todo, Todo | null>(true);
  const one = await tx.query(count, { owner: "ada" });
  same<typeof one, { open: bigint }>(true);
  same<Awaited<ReturnType<typeof sql.query<typeof maybe>>>, Todo | null>(true);
  const none = await sql.query(noInput);
  same<typeof none, Todo[]>(true);
  await sql.query(noInput, undefined, { signal });
  // @ts-expect-error: owner is text
  await sql.query(ordered, { owner: 1 });
  // @ts-expect-error: owner is required
  await sql.query(ordered, {});
  // @ts-expect-error: the input is required
  await sql.query(ordered);
  // @ts-expect-error: a Standard Query's input is not an array of parameters
  await sql.query(ordered, ["ada"]);
  // @ts-expect-error: a query's options hold no row type of their own
  await sql.query(ordered, { owner: "ada" }, { key: "id" });

  // A statement as text: the row named, and the rows are an array of it.
  const counted = await sql.query<{ n: bigint }>("select count(*) as n from todos where owner = $1", ["ada"]);
  same<typeof counted, { n: bigint }[]>(true);
  counted[0]!.n satisfies bigint;
  const inTx = await tx.query<Todo>("select id, title from todos", [], { signal });
  same<typeof inTx, Todo[]>(true);
  // Not named: each row is a Row.
  const rows = await sql.query("select 1 as one");
  same<typeof rows, Row[]>(true);
  // @ts-expect-error: the parameters are an array
  await sql.query("select $1", "ada");
  // @ts-expect-error: the parameters are an array
  await sql.query<{ n: bigint }>("select $1", { owner: "ada" });
  // @ts-expect-error: a row type is for a statement as text
  await sql.query<{ n: bigint }>(ordered, { owner: "ada" });
  // @ts-expect-error: a statement is a string or a Standard Query
  await sql.query(1);

  // A query that takes nothing: an object in the input's place is refused, options meant for the next argument above all.
  await sql.query(reyloEmpty);
  await sql.query(reyloEmpty, undefined);
  await sql.query(reyloEmpty, undefined, { signal });
  // @ts-expect-error: the options go after the input
  await sql.query(reyloEmpty, { signal });
  // @ts-expect-error: it takes nothing
  await sql.query(reyloEmpty, { nonsense: 1 });
  // @ts-expect-error: the options go after the input
  await sql.query(noInput, { signal });
  // @ts-expect-error: the options go after the input
  await sql.watch(emptyOrdered, { onAdded() {}, signal });
  // @ts-expect-error: the options go after the input
  await sql.watch(emptyOne, { onValue() {} });
  await sql.watch(emptyOrdered, undefined, { onAdded: (e) => e.row.id satisfies string });
  await sql.watch(emptyOne, undefined, { onValue: (v) => v.n satisfies bigint });

  // An input that may be undefined is optional as it is.
  await sql.query(undefinedInput);
  await sql.query(undefinedInput, undefined, { signal });
  await sql.query(voidInput);
  await sql.query(orUndefined);
  await sql.query(orUndefined, { owner: "ada" });
  // @ts-expect-error: owner is text
  await sql.query(orUndefined, { owner: 1 });
  // An input with optional keys alone is optional, and options are not one.
  await sql.query(optional);
  await sql.query(optional, { owner: "ada" }, { signal });
  // @ts-expect-error: the options go after the input
  await sql.query(optional, { signal });
  // Any and unknown take anything.
  await sql.query(anyInput, { anything: 1 });
  await sql.query(unknownInput, { anything: 1 });
  await sql.query(unknownInput);
}

export async function identities() {
  const user = sql.as({ role: "authenticated", settings: { "request.jwt.claims": "{}" } });
  user satisfies Queryable;
  const todos = await user.query(ordered, { owner: "ada" });
  same<typeof todos, Todo[]>(true);
  const n = await user.query<{ n: bigint }>("select count(*) as n from todos");
  same<typeof n, { n: bigint }[]>(true);
  const live = await user.watch(ordered, { owner: "ada" }, { onAdded: (e) => e.row.title satisfies string });
  same<typeof live, LiveQuery<Todo[]>>(true);
  await user.transaction(async (tx) => tx satisfies Transaction);
  // @ts-expect-error: a live query's identity comes from as()
  await sql.watch(ordered, { owner: "ada" }, { as: { role: "authenticated" } });
  // @ts-expect-error: an identity's settings are text
  sql.as({ settings: { n: 1 } });
  // @ts-expect-error: an identity has a role and settings
  sql.as({ user: "x" });
  // @ts-expect-error: as() is the client's alone
  user.as({});
  // @ts-expect-error: only the client ends
  user.end;
}

export async function transactions() {
  const value = await sql.transaction(async (t) => {
    t satisfies Transaction;
    const nested = await t.transaction(async (sp) => {
      await sp.query(count, { owner: "ada" });
      return sp.query<{ n: bigint }>("select 1 as n");
    });
    same<typeof nested, { n: bigint }[]>(true);
    // @ts-expect-error: a nested transaction is a savepoint, and has no isolation level
    await t.transaction(async () => {}, { isolationLevel: "Serializable" });
    return 7;
  }, { isolationLevel: "Serializable", readOnly: true });
  same<typeof value, number>(true);
}

/** Nothing else is on the client or on a transaction. */
export function surface() {
  // @ts-expect-error: no tagged template
  sql`select 1`;
  // @ts-expect-error: no tagged template
  tx`select 1`;
  // @ts-expect-error: a string goes to query
  sql.unsafe;
  // @ts-expect-error: none of postgres.js's
  sql.reserve;
  // @ts-expect-error: none of postgres.js's
  sql.listen;
  // @ts-expect-error: none of postgres.js's
  sql.begin;
  // @ts-expect-error: a transaction is not live
  tx.watch;
  // @ts-expect-error: only the client ends
  tx.end;
  // @ts-expect-error: the statement's promise is a promise, with no cursor or stream
  sql.query("select 1").cursor;
  // @ts-expect-error: nor a way to cancel it but the signal
  sql.query("select 1").cancel;
}

export async function live() {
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
    onError: (e) => e satisfies unknown,
    signal,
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
  // @ts-expect-error: what its subscription calls is not on the handle
  todos.deliver;

  // A list whose query says nothing of its order: watched as SQL written by hand is, in the server's order.
  const unorderedTodos = await sql.watch(unordered, { owner: "ada" }, { onAdded: (e) => e.row.title satisfies string });
  same<typeof unorderedTodos, LiveQuery<Todo[], true>>(true);

  const open = await sql.watch(count, { owner: "ada" }, { onChanged: (e) => e.previous.open satisfies bigint, onValue: (v) => v.open satisfies bigint });
  open.data.open satisfies bigint;
  for await (const e of open) e.value.open satisfies bigint;
  // @ts-expect-error: no row handlers on a one-row query
  await sql.watch(count, { owner: "ada" }, { onAdded() {} });
  // @ts-expect-error: no row handlers on a one-row query
  await sql.watch(maybe, { owner: "ada" }, { onRemoved() {} });

  // One row whose value is an array: a value, by its cardinality, with no order to say and no row handlers.
  const ids = await sql.watch(oneArray, { owner: "ada" }, { onChanged: (e) => e.value satisfies number[], onValue: (v) => v satisfies number[] });
  ids satisfies LiveQuery<number[], false>;
  ids.data satisfies number[];
  for await (const e of ids) e.previous satisfies number[];
  // @ts-expect-error: no row handlers on a one-row query
  await sql.watch(oneArray, { owner: "ada" }, { onAdded() {} });
  // @ts-expect-error: no key on a one-row query, whose value is not rows
  await sql.watch(oneArray, { owner: "ada" }, { key: (r: number) => r });
  // A list of bare values: rows, by its cardinality, each a value.
  const names = await sql.watch(bareList, { owner: "ada" }, { onAdded: (e) => e.row satisfies string });
  for await (const e of names) if (e.kind === "added") e.row satisfies string;
  const unorderedNames = await sql.watch(bareListUnordered, { owner: "ada" }, { onAdded: (e) => e.row satisfies string });
  unorderedNames.data satisfies string[];

  // A statement as text, its row named: handlers and the handle have that row, and no order is checked.
  const named = await sql.watch<Todo>("select id, title from todos where owner = $1 order by id", ["ada"], {
    key: (r) => r.id,
    onAdded(e) {
      e.row.title satisfies string;
      e.newIndex satisfies number;
      // @ts-expect-error: the row is what was named
      e.row.nope;
    },
    onChanged: (e) => e.previous.id satisfies string,
    onRemoved: (e) => e.row.id satisfies string,
    onValue: (value) => value satisfies Todo[],
    signal,
  });
  same<typeof named, LiveQuery<Todo[]>>(true);
  named.data[0]!.title satisfies string;
  named.initialData satisfies Readonly<Todo[]>;
  for await (const e of named) if (e.kind === "added") e.row.title satisfies string;
  // Not named: each row is a Row.
  const plain = await sql.watch("select 1 as one", [], { key: (r) => r.one, onAdded: (e) => e.row satisfies Row });
  same<typeof plain, LiveQuery<Row[]>>(true);
  await sql.watch("select 1 as one");
  // @ts-expect-error: the parameters are an array
  await sql.watch("select $1", "ada");
  // @ts-expect-error: a row's list has row handlers, and no value's
  await sql.watch<Todo>("select id, title from todos", [], { onChanged: (e) => e.value });
}

// The client, postgres(): a Standard Query in and out, and live by the same rules as the class's.
export async function factory() {
  const query = pg<Todo[]>`select id, title from todos order by id`;
  for await (const change of query.changes({ key: (row) => row.id, signal })) {
    change.row.title satisfies string;
    if (change.kind === "changed") change.previous.id satisfies string;
  }
  // @ts-expect-error: callbacks belong on watch()
  query.changes({ onValue: () => {} });
  // @ts-expect-error: not a row field
  query.changes({ key: (row) => row.nope });
  const todos = await pg.query(ordered, { owner: "ada" });
  same<typeof todos, Todo[]>(true);
  const live = await pg.watch(ordered, { owner: "ada" }, { key: (t) => t.id, onAdded: (e) => e.row.title satisfies string });
  same<typeof live, LiveQuery<Todo[]>>(true);
  const open = await pg.watch(count, { owner: "ada" });
  open.data.open satisfies bigint;
  await pg.watch(unordered, { owner: "ada" });
  await pg.as({ role: "reader" }).watch(bareListUnordered, { owner: "ada" });
  // @ts-expect-error: its input is { owner: string }
  await pg.watch(ordered, { owner: 1 });
}

// Standard Watch: what a query library such as Reylo reads off `sql["~standard"].watch` for
// `query.watch(sql, input, options)`, with the members it sets for the query.
type TypesOf<C> = C extends { readonly "~standard": { readonly watch: { readonly types?: infer T } } } ? NonNullable<T> : never;
type Watched<C, Output, IsList extends boolean, Ordered extends boolean, K extends "options" | "result" | "requires"> = TypesOf<C> & {
  readonly input: { owner: string };
  readonly output: Output;
  readonly cardinality: StandardQueryV1.Cardinality;
  readonly isList: IsList;
  readonly ordered: Ordered;
} extends infer X
  ? X[K & keyof X]
  : never;

export function standardWatch() {
  same<typeof pg["~standard"]["watch"]["dialect"], "postgres">(true);
  pg["~standard"].watch satisfies StandardWatchV1.Watch<"postgres", any>;
  pg.as({ role: "reader" })["~standard"].vendor satisfies string;
  // A list its query orders totally: its rows in place, with row handlers.
  same<Watched<Sql, Todo[], true, true, "result">, Promise<LiveQuery<Todo[], true>>>(true);
  same<Watched<Sql, Todo[], true, true, "options">, WatchOptions<Todo[], true>>(true);
  same<Watched<Sql, Todo[], true, true, "requires">, unknown>(true);
  // One row: a value, never a list.
  same<Watched<Sql, { open: bigint }, false, false, "result">, Promise<LiveQuery<{ open: bigint }, false>>>(true);
  same<Watched<Sql, { open: bigint }, false, false, "requires">, unknown>(true);
  // A list in any order, and one whose list-ness is not known, require nothing more.
  same<Watched<Sql, Todo[], true, false, "requires">, unknown>(true);
  same<Watched<Sql, Todo[], boolean, false, "requires">, unknown>(true);
}
