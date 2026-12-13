import assert from "node:assert/strict";
import { test } from "node:test";
import { Postgres } from "../src/index.ts";
import { faults } from "../src/live.ts";
import { liveSkip, sleep } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await liveSkip(url);

test("progress covers unrelated commits but leaves a hole for a rollback", { skip }, async () => {
  const db = new Postgres(url!, { max: 4 });
  try {
    await db.query("drop table if exists progress_holes");
    await db.query("create table progress_holes(id int primary key)");
    const live = await db.watch("select id from progress_holes where id < 0");
    const write = "insert into progress_holes values ($1) returning pg_current_xact_id()::text as x";
    let aborted = "";
    await assert.rejects(db.transaction(async (tx) => {
      aborted = (await tx.query<{ x: string }>(write, [0]))[0]!.x;
      throw new Error("undo");
    }), /undo/);
    let newest = 0n;
    faults.progress = (x, mask) => {
      if (mask & 1n) newest = x;
    };
    const [row] = await db.query<{ x: string }>(write, [1]);
    const end = Date.now() + 5000;
    while (newest < BigInt(row!.x) && Date.now() < end) await sleep(5);
    assert.ok(newest >= BigInt(row!.x), "the listener got progress without an edit");
    const checked: string[] = [];
    faults.status = (x) => checked.push(x);
    await live.awaitTxId(row!.x);
    assert.deepEqual(checked, []);
    await assert.rejects(live.awaitTxId(aborted), /rolled back/);
    assert.deepEqual(checked, [aborted]);
    await live.close();
  } finally {
    faults.status = faults.progress = undefined;
    await db.end();
  }
});

test("each writer sees its own commit through a shared result during DDL and asynchronous writes", { skip }, async () => {
  const db = new Postgres(url!, { max: 8, connection: { synchronous_commit: "off" } });
  try {
    await db.query("drop table if exists progress_writes");
    await db.query("create table progress_writes(id int primary key, n int)");
    await db.query("insert into progress_writes select i, 0 from generate_series(1,4) i");
    const watch = () => db.watch<{ id: number; n: number }>("select id, n from progress_writes order by id");
    const live = await watch();
    const writers = Array.from({ length: 4 }, async (_, i) => {
      const handle = await watch();
      for (let n = 1; n <= 40; n++) {
        const [row] = await db.query<{ x: string }>("update progress_writes set n=$1 where id=$2 returning pg_current_xact_id()::text as x", [n, i + 1]);
        await handle.awaitTxId(row!.x);
        assert.equal(handle.data[i]!.n, n);
        assert.equal(live.data[i]!.n, n);
      }
      await handle.close();
    });
    const ddl = async () => {
      for (let i = 0; i < 10; i++) {
        await db.query("alter table progress_writes add column spare integer");
        await db.query("alter table progress_writes drop column spare");
      }
    };
    await Promise.all([...writers, ddl()]);
    await live.close();
  } finally {
    await db.end();
  }
});
