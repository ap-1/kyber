// A Reylo import on kybersql, live. Each test has an owner of its own.
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { after, test } from "node:test";
import { postgres, exact, type LiveBatch } from "kybersql";
import { orderBy, where } from "reylo";
import addTodo from "../queries/add_todo.sql";
import countOpen from "../queries/count_open.sql";
import finishTodo from "../queries/finish_todo.sql";
import getTodo from "../queries/get_todo.sql";
import listRecent from "../queries/list_recent.sql";
import listTodos from "../queries/list_todos.sql";
import ownerTodos from "../queries/owner_todos.sql";

const sql = postgres(process.env.DATABASE_URL, { types: exact });
after(() => sql.end());

/** The batches of a live query, one at a time. */
function reader<T>(batches: AsyncIterable<LiveBatch<T>>) {
  const it = batches[Symbol.asyncIterator]();
  return async () => {
    const next = await Promise.race([it.next(), new Promise<never>((_, reject) => setTimeout(() => reject(new Error("no batch within 5 s")), 5000))]);
    assert.equal(next.done, false);
    return next.value as LiveBatch<T>;
  };
}

test("an import runs on kybersql with .run()'s input and output", async () => {
  const owner = randomUUID();
  const { id, txid } = await sql.query(addTodo, { owner, title: "one" });
  assert.match(id, /^[0-9a-f-]{36}$/);
  assert.match(txid!, /^\d+$/);
  const rows = await sql.query(listTodos, { owner });
  assert.deepEqual(
    rows.map((r) => [r.title, r.done]),
    [["one", false]],
  );
  assert.match(rows[0]!.created_at, /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d+)?Z$/);
  const count = await sql.query(countOpen, { owner });
  assert.equal(count.open, 1n);
});

test("a query of at most one row gives the row or null, and plain SQL its rows, in a transaction and a savepoint too", async () => {
  const owner = randomUUID();
  const { id } = await sql.query(addTodo, { owner, title: "one" });
  assert.equal((await sql.query(getTodo, { id }))?.title, "one");
  assert.equal(await sql.query(getTodo, { id: randomUUID() }), null);
  assert.deepEqual([...(await sql.unsafe<{ n: bigint }[]>("select count(*) as n from todos where owner = $1", [owner]))], [{ n: 1n }]);
  await sql.begin(async (tx) => {
    await tx.query(addTodo, { owner, title: "two" });
    await assert.rejects(
      tx.savepoint(async (sp) => {
        await sp.query(addTodo, { owner, title: "undone" });
        throw new Error("undone");
      }),
      /undone/,
    );
  });
  assert.deepEqual((await sql.query(listTodos, { owner })).map((t) => t.title), ["two", "one"]);
});

test("plain SQL is live too, its row typed by hand", async () => {
  const owner = randomUUID();
  const added: string[] = [];
  await using live = await sql.unsafe<{ id: string; title: string }[]>("select id, title from todos where owner = $1 order by created_at, id", [owner]).watch({ key: (t) => t.id, onAdded: (e) => added.push(e.row.title) });
  assert.deepEqual(live.initialData, []);
  const { txid } = await sql.query(addTodo, { owner, title: "plain" });
  await live.awaitTxId(txid!);
  assert.deepEqual(added, ["plain"]);
});

test("an import gives its columns' decoders and an output, so kybersql decodes each value once, as decode() would", async () => {
  const owner = randomUUID();
  await sql.query(addTodo, { owner, title: "once" });
  const query = listTodos["~standard"].query;
  assert.deepEqual(query.columns?.map((c) => c.name), ["id", "title", "done", "created_at"]);
  assert.equal(typeof query.output, "function");
  // The same import without them takes the text path: decode() over every row.
  const textOnly = { "~standard": { ...listTodos["~standard"], query: { ...query, text: query.text, encode: query.encode, decode: query.decode, columns: undefined, output: undefined } } } as unknown as typeof listTodos;
  assert.deepStrictEqual(await sql.query(listTodos, { owner }), await sql.query(textOnly, { owner }));
  assert.deepStrictEqual(await sql.query(countOpen, { owner }), await sql.query({ "~standard": { ...countOpen["~standard"], query: { ...countOpen["~standard"].query, text: countOpen["~standard"].query.text, encode: countOpen["~standard"].query.encode, decode: countOpen["~standard"].query.decode, columns: undefined, output: undefined } } } as unknown as typeof countOpen, { owner }));
});

test("live: the first result, then an event for each commit, keyed by id, each batch naming its transaction", async () => {
  const owner = randomUUID();
  await sql.query(addTodo, { owner, title: "first" });
  const added: string[] = [];
  const live = await sql.watch(listTodos, { owner }, { key: (t) => t.id, onAdded: (e) => added.push(e.row.title) });
  const next = reader(live.batches());
  assert.equal(live.initialData.length, 1);
  assert.ok(Object.isFrozen(live.initialData));

  const second = await sql.query(addTodo, { owner, title: "second" });
  const b1 = await next();
  assert.deepEqual(b1.events.map((e) => e.kind), ["added"]);
  const e1 = b1.events[0]!;
  if (e1.kind === "added") {
    assert.equal(e1.newIndex, 0); // newest first
    assert.equal(e1.row.title, "second");
    assert.equal(e1.key, second.id);
  }
  assert.ok(b1.txids.includes(second.txid!));
  assert.deepEqual(added, ["second"]);
  assert.deepEqual(live.data.map((t) => t.title), ["second", "first"]);

  await sql.query(finishTodo, { id: second.id });
  const b2 = await next();
  assert.deepEqual(b2.events.map((e) => [e.kind, (e as { oldIndex: number }).oldIndex]), [["removed", 0]]);
  await live.close();
});

test("live: a list whose ORDER BY can tie is watched, its rows those .run() returns", async () => {
  const owner = randomUUID();
  const live = await sql.watch(listRecent, { owner });
  for (const title of ["one", "two", "three"]) await sql.query(addTodo, { owner, title });
  await live.sync();
  const titles = (rows: readonly { title: string }[]) => rows.map((t) => t.title).sort();
  assert.deepEqual(titles(live.data), titles(await sql.query(listRecent, { owner })));
  await live.close();
});

test("live: an import extended with a filter and a sort is watched, in the sort's order", async () => {
  const owner = randomUUID();
  const titled = ownerTodos.extend(where`${ownerTodos.$title} like ${"a%"}`, orderBy`${ownerTodos.$title}`);
  const live = await sql.watch(titled, { owner });
  for (const title of ["a2", "b1", "a1", "a2"]) await sql.query(addTodo, { owner, title });
  await live.sync();
  assert.deepEqual(live.data.map((t) => t.title), ["a1", "a2", "a2"]);
  assert.deepEqual(live.data.map((t) => t.title), (await sql.query(titled, { owner })).map((t) => t.title));
  await live.close();
});

test("live: a query with one row is a value", async () => {
  const owner = randomUUID();
  const live = await sql.watch(countOpen, { owner });
  const next = reader(live.batches());
  assert.equal(live.initialData.open, 0n);
  await sql.query(addTodo, { owner, title: "x" });
  const b = await next();
  assert.deepEqual(b.events, [{ kind: "changed", value: { open: 1n }, previous: { open: 0n }, txids: b.txids }]);
  await live.close();
});
