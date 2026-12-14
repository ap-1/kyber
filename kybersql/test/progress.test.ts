import assert from "node:assert/strict";
import { test } from "node:test";
import { Postgres } from "./reference/index.ts";
import { faults } from "../src/live.ts";
import { dropWithWorker, liveSkip, Reader, sleep } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await liveSkip(url);

test("an await no delivery answers costs one trip cold and none once proofs come, and a rollback's is refused", { skip }, async () => {
  const db = new Postgres(url!, { max: 4 });
  const asked: string[] = [];
  try {
    await db.query("drop table if exists progress_holes");
    await db.query("create table progress_holes(id int primary key)");
    const live = await db.watch("select id from progress_holes where id < 0");
    const write = "insert into progress_holes values ($1) returning pg_current_xact_id()::text as x";
    faults.status = (x) => asked.push(x);
    // Cold: the listener is not woken for proofs, so the first await asks, once, and nudges it.
    const [first] = await db.query<{ x: string }>(write, [1]);
    await live.awaitTxId(first!.x);
    assert.ok(asked.length <= 1, `the first await asked ${asked.length} times`);
    asked.length = 0;
    // Woken: commits that reach no query are answered by the worker's proofs, with no request of their own.
    for (let i = 2; i <= 21; i++) {
      const [row] = await db.query<{ x: string }>(write, [i]);
      await live.awaitTxId(row!.x);
    }
    assert.deepEqual(asked, []);
    // A rollback is no commit: its await is refused, where a proof that took finished for committed would resolve it.
    let aborted = "";
    await assert.rejects(db.transaction(async (tx) => {
      aborted = (await tx.query<{ x: string }>(write, [0]))[0]!.x;
      throw new Error("undo");
    }), /undo/);
    const started = Date.now();
    await assert.rejects(live.awaitTxId(aborted, { timeout: 10_000 }), /rolled back/);
    assert.ok(Date.now() - started < 2000, `the rollback took ${Date.now() - started} ms to refuse`);
    assert.deepEqual(asked, [aborted]);
    await live.close();
  } finally {
    faults.status = undefined;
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

test("a commit a batch's snapshot shows before decoding reaches it is named by the run that shows it, right after a catalog change too (KYBER_FAULTS)", { skip, timeout: 180_000 }, async (t) => {
  const admin = new Postgres(url!, { max: 1 });
  const name = "kyber_test_named";
  try {
    const [{ setting }] = (await admin.query<{ setting: string | null }>("select current_setting('kyber.snapshot_pause', true) as setting")) as [{ setting: string | null }];
    if (setting === null) return t.skip("kyber was built without -DKYBER_FAULTS, which has the pause this needs");
    await dropWithWorker(admin, name);
    await admin.query(`create database ${name} template template0`);
    // Each batch stops before its snapshot, after the worker last decoded: a commit made then is shown by its runs before decoding reaches it.
    await admin.query(`alter database ${name} set kyber.snapshot_pause = 1000`);
    // Runs alone: a probe already waits for decoding to reach what its snapshot shows.
    await admin.query(`alter database ${name} set kyber.delta_path = off`);
    const db = new Postgres(Object.assign(new URL(url!), { pathname: `/${name}` }).href, { max: 4 });
    try {
      await db.query("create extension kyber");
      await db.query("create table named (id int primary key, v int not null)");
      await db.query("insert into named values (1, 0)");
      const text = "select id, v from named where id = 1";
      const live = await db.watch<{ id: number; v: number }>(text, []);
      const reader = new Reader(live);
      const write = async (v: number) => (await db.query<{ x: string }>("update named set v = $1 where id = 1 returning pg_current_xact_id()::text as x", [v]))[0]!.x;
      /** The worker's stop before a batch's snapshot it is in, counted from its start, or 0. */
      const stop = async () => {
        const [row] = await admin.query<{ query: string }>(`select query from pg_stat_activity where datname = '${name}' and backend_type = 'kyber worker' and wait_event = 'PgSleep'`);
        return Number(/^kyber\.snapshot_pause (\d+)$/.exec(row?.query ?? "")?.[1] ?? 0);
      };
      /** Until the worker stops before a batch's snapshot, a stop after `after`. */
      const paused = async (after = 0) => {
        let n = 0;
        for (let i = 0; i < 1000 && (n = await stop()) <= after; i++) await sleep(10);
        assert.ok(n > after, "the worker never stopped before a batch's snapshot");
        return n;
      };
      const named = async (x: string) => {
        for (let i = 0; i < 100 && !reader.batches.some((b) => b.txids.includes(x)); i++) await sleep(50);
        return reader.batches.filter((b) => b.txids.includes(x));
      };

      // A commit lands while the worker stops before the snapshot of the batch that runs for the one before it.
      const first = await write(1);
      await paused();
      const second = await write(2);
      await live.awaitTxId(second);
      const byRun = await named(second);
      assert.equal(byRun.length, 1, `${second} was named by ${byRun.length} batches`);
      assert.deepEqual(byRun[0]!.value, [{ id: 1, v: 2 }], "the batch that names it is the one that shows it");
      assert.deepEqual(byRun[0]!.txids, [first, second]);

      // Right after a catalog change, which decoding cannot pass inside a batch: the batch waits for the next pass, which decodes first.
      await db.query("alter table named alter column v set default 90");
      await paused();
      const third = await write(3);
      await live.awaitTxId(third);
      const afterDdl = await named(third);
      assert.equal(afterDdl.length, 1, `${third} was named by ${afterDdl.length} batches`);
      assert.deepEqual(afterDdl[0]!.value, [{ id: 1, v: 3 }], "the batch that names it is the one that shows it");

      // A catalog change in five passes in a row: the batch waits four, runs in the fifth, and the commit it showed is named in a change of its own once decoded.
      const channel = "7700000099";
      const [sub] = (await db.query<{ id: string; epoch: string }>("select id::text, epoch::text from kyber.subscribe($1, $2)", [channel, text])) as [{ id: string; epoch: string }];
      let after = "0";
      const bodies: { sub: string; body: Record<string, unknown> }[] = [];
      const drain = async (ms: number) => {
        const rows = await db.query<{ seq: string; sub: string; body: string }>("select seq::text, sub::text, body from kyber.next($1, $2, $3, $4)", [channel, after, ms, sub.epoch]);
        for (const r of rows) {
          after = r.seq;
          if (r.sub === sub.id) bodies.push({ sub: r.sub, body: JSON.parse(r.body) as Record<string, unknown> });
        }
      };
      for (let i = 0; i < 50 && !bodies.some((b) => Array.isArray(b.body.rows)); i++) await drain(200);
      await db.query("alter table named alter column v set default 80");
      let at = await paused();
      for (let i = 0; i < 4; i++) {
        await db.query(`alter table named alter column v set default ${70 - i}`);
        at = await paused(at);
      }
      const fourth = await write(4);
      await live.awaitTxId(fourth);
      for (let i = 0; i < 50 && !bodies.some((b) => (b.body.txids as string[] | undefined)?.includes(fourth)); i++) await drain(200);
      const showed = bodies.findIndex((b) => Array.isArray(b.body.edits) && JSON.stringify(b.body.edits).includes('"4"'));
      const naming = bodies.filter((b) => (b.body.txids as string[] | undefined)?.includes(fourth));
      assert.ok(showed >= 0, `no body showed ${fourth}: ${JSON.stringify(bodies)}`);
      assert.equal(naming.length, 1, `${fourth} was named by ${naming.length} bodies: ${JSON.stringify(bodies)}`);
      assert.deepEqual(naming[0]!.body.edits, [], "named by a change of its own");
      assert.ok(bodies.indexOf(naming[0]!) > showed, "after the body that showed it");
      assert.equal(naming[0]!.body.digest, bodies[showed]!.body.digest, "with the digest of the result it leaves as it was");
      await db.query("select kyber.unsubscribe($1)", [sub.id]);
      await live.close();
      await reader.done;
    } finally {
      await db.end();
    }
    await dropWithWorker(admin, name);
  } finally {
    await admin.end();
  }
});
