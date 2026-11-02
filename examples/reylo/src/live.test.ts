// A Reylo import on kybersql, live. Each test has an owner of its own.
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { after, test } from "node:test";
import { Postgres, type LiveBatch } from "kybersql";
import addTodo from "../queries/add_todo.sql";
import countOpen from "../queries/count_open.sql";
import finishTodo from "../queries/finish_todo.sql";
import listTodos from "../queries/list_todos.sql";

const sql = new Postgres(process.env.DATABASE_URL);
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

test("live: the snapshot, then an event for each commit, keyed by id, each batch naming its transaction", async () => {
  const owner = randomUUID();
  await sql.query(addTodo, { owner, title: "first" });
  const live = sql.watch(listTodos, { owner }, { key: (t) => t.id });
  const next = reader(live.batches());
  const snapshot = await next();
  assert.deepEqual(snapshot.events.map((e) => e.kind), ["snapshot"]);
  assert.equal(snapshot.value.length, 1);

  const added = await sql.query(addTodo, { owner, title: "second" });
  const b1 = await next();
  assert.deepEqual(b1.events.map((e) => e.kind), ["added"]);
  const e1 = b1.events[0]!;
  if (e1.kind === "added") {
    assert.equal(e1.index, 0); // newest first
    assert.equal(e1.row.title, "second");
    assert.equal(e1.row.id, added.id);
  }
  assert.ok(b1.txids.includes(added.txid!));

  await sql.query(finishTodo, { id: added.id });
  const b2 = await next();
  assert.deepEqual(b2.events.map((e) => [e.kind, (e as { index: number }).index]), [["removed", 0]]);
  await live.close();
});

test("live: a query with one row is a value", async () => {
  const owner = randomUUID();
  const live = sql.watch(countOpen, { owner });
  const next = reader(live.batches());
  assert.equal((await next()).value.open, 0n);
  await sql.query(addTodo, { owner, title: "x" });
  const b = await next();
  assert.deepEqual(b.events, [{ kind: "changed", value: { open: 1n }, txids: b.txids }]);
  await live.close();
});
