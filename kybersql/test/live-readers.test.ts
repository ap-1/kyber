import assert from "node:assert/strict";
import { setImmediate } from "node:timers/promises";
import { after, before, beforeEach, describe, test } from "node:test";
import postgres, { type StandardQueryV1 } from "../src/index.ts";
import { faults } from "../src/live.ts";
import { liveSkip, sameRows } from "./helpers.ts";
import { Postgres } from "./reference/index.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await liveSkip(url);

describe("independent live handles and readers", { skip }, () => {
  const db = new Postgres(url!);
  const text = "select id from live_readers order by id";
  type Row = { id: number };
  before(async () => {
    await db.query("drop table if exists live_readers");
    await db.query("create table live_readers(id int primary key)");
  });
  beforeEach(async () => {
    await db.query("delete from live_readers");
    await db.query("insert into live_readers values (1), (2), (3)");
  });
  after(async () => {
    await db.query("drop table live_readers");
    await db.end();
  });

  test("a duplicate and a literal NUL key stay distinct after sync", async () => {
    // A Standard Query decodes the whole result, so the driver compares the two lists
    // even when the worker sent just the removal.
    const q: StandardQueryV1<{}, Row[], "postgres"> & { "~standard": { query: { ordered: true } } } = {
      "~standard": {
        version: 1,
        vendor: "test",
        query: {
          dialect: "postgres",
          text,
          ordered: true,
          cardinality: "many",
          encode: () => [],
          decode: (rows) => rows.map(([id]) => ({ id: Number(id) })),
        },
      },
    };
    const removed: number[] = [];
    await using a = await db.watch(q, undefined, {
      key: (row) => row.id === 3 ? "a\u00001" : "a",
      onRemoved: (e) => removed.push(e.row.id),
    });
    await using b = await db.watch(q);
    assert.equal(a.initialData, b.initialData, "plain frozen rows still share a snapshot");
    await db.query("delete from live_readers where id = 2");
    await a.sync();
    const fresh = await db.query<Row>(text);
    sameRows(b.data, fresh, text);
    sameRows(a.data, fresh, text);
    assert.deepEqual(removed, [2]);
    assert.equal(a.repairCount, 0);
  });

  test("initialData isolates mutable values without replacing their parsers", async () => {
    class Label {
      #value: string;
      constructor(value: string) { this.#value = value; }
      read() { return this.#value; }
    }
    const sql = postgres(url!, { types: { label: { from: 25, parse: (s: string) => new Label(s) } } });
    try {
      const q = () => sql<{ bytes: Buffer }[]>`select decode('ff', 'hex') as bytes from live_readers order by id`.watch();
      await using a = await q();
      await using b = await q();
      const row = a.initialData[0]!;
      assert.ok(Buffer.isBuffer(row.bytes));
      row.bytes[0] = 0;
      for (const other of [b.initialData[0]!, b.data[0]!, a.data[0]!]) {
        assert.deepEqual(other.bytes, Buffer.from([255]));
      }
      assert.ok(Object.isFrozen(b.initialData[0]));
      const dates = () => sql<{ stamp: Date }[]>`select '2020-01-01 UTC'::timestamptz as stamp from live_readers order by id`.watch();
      await using first = await dates();
      first.initialData[0]!.stamp.setUTCFullYear(2030);
      await using later = await dates();
      assert.equal(later.initialData[0]!.stamp.getUTCFullYear(), 2020);
      const labels = () => sql<{ label: Label }[]>`select 'ok'::text as label from live_readers order by id`.watch();
      await using one = await labels();
      await using two = await labels();
      assert.notEqual(one.initialData[0]!.label, two.initialData[0]!.label);
      assert.equal(two.initialData[0]!.label.read(), "ok");
    } finally {
      await sql.end();
    }
  });

  test("a rejection with no reason, reader or onError still emits a warning", async (t) => {
    const warnings = t.mock.method(process, "emitWarning", () => {});
    await using live = await db.watch<Row>(text, [], { onAdded: () => Promise.reject() });
    await using sibling = await db.watch<Row>(text);
    await db.query("insert into live_readers values (4)");
    await sibling.sync();
    await setImmediate();
    assert.equal(live.status, "error");
    assert.ok(warnings.mock.calls.some(({ arguments: args }) => String(args[1]) === "KyberWarning" && String(args[0]).startsWith("A live query ended:")));
  });

  for (const mode of ["events", "batches"] as const) {
    test(mode + ": a handler's rejection without a reason ends readers and waits", async () => {
      const errors: unknown[] = [];
      await using live = await db.watch<Row>(text, [], {
        onAdded: () => Promise.reject(),
        onError: (e) => errors.push(e),
      });
      await using sibling = await db.watch<Row>(text);
      const iterate = () => (mode === "events" ? live : live.batches())[Symbol.asyncIterator]();
      const it = iterate();
      const reads = Promise.allSettled([it.next().then((r) => r.done), it.next()]);
      await db.query("insert into live_readers values (4)");
      await sibling.sync();
      await setImmediate();
      assert.deepEqual(errors, [undefined]);
      assert.equal(live.status, "error");
      const rejected = { status: "rejected", reason: undefined };
      assert.deepEqual(await Promise.race([reads, setImmediate("pending")]), [{ status: "fulfilled", value: false }, rejected]);
      assert.equal((await it.next()).done, true);
      const late = iterate();
      const waits = Promise.allSettled([live.sync(), live.awaitTxId("1"), late.next()]);
      assert.deepEqual(await Promise.race([waits, setImmediate("pending")]), [rejected, rejected, rejected]);
      assert.equal((await late.next()).done, true);
    });

    test(mode + ": close leaves queued changes ahead of done", async () => {
      await using live = await db.watch<Row>(text);
      const it = (mode === "events" ? live : live.batches())[Symbol.asyncIterator]();
      await db.query("insert into live_readers values (4)");
      await live.sync();
      await live.close();
      assert.equal((await it.next()).done, false);
      assert.equal((await it.next()).done, true);
    });

    for (const end of ["return", "throw", "close", "error", "overflow", "delivery"] as const) {
      test(mode + ": two outstanding reads on " + end, async () => {
        const error = new Error("handler failed");
        await using live = await db.watch<Row>(text, [], {
          onAdded: () => { if (end === "error") throw error; },
        });
        const it = (mode === "events" ? live : live.batches())[Symbol.asyncIterator]();
        let settled = 0;
        const read = () => it.next().then(({ done, value }) => {
          if (done) return "done";
          return String("events" in value ? value.value.at(-1)!.id : value.row.id);
        }, (e: unknown) => e === error ? "error" : String(e)).finally(() => settled++);
        const first = read();
        const second = read();
        if (end === "return") await it.return!();
        else if (end === "throw") await assert.rejects(it.throw!(error), error);
        else if (end === "close") await live.close();
        else {
          if (end === "overflow") faults.readerMaxBytes = 1;
          try {
            await db.query("insert into live_readers values (4)");
            if (end === "error") await assert.rejects(live.sync(), error);
            else await live.sync();
          } finally {
            faults.readerMaxBytes = undefined;
          }
          if (end === "delivery") {
            await db.query("insert into live_readers values (5)");
            await live.sync();
          }
        }
        // Any reads woken by the above have run before the next turn, without a timeout.
        await setImmediate();
        assert.equal(settled, 2);
        const reads = await Promise.all([first, second]);
        if (end === "overflow") {
          assert.match(reads[0]!, /fell behind/);
          assert.equal(reads[1], "done");
        } else if (end === "delivery") assert.deepEqual(reads, ["4", "5"]);
        else if (end === "error") assert.deepEqual(reads, ["4", "error"]);
        else assert.deepEqual(reads, ["done", "done"]);
        if (end !== "delivery") assert.equal((await it.next()).done, true);
      });
    }
  }
});
