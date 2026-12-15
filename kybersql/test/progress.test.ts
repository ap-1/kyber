import assert from "node:assert/strict";
import { test } from "node:test";
import { Postgres } from "./reference/index.ts";
import { faults } from "../src/live.ts";
import { decodeLogically, dropWithWorker, faultsTest, liveSkip, onRing, Reader, sameAsRun, sleep } from "./helpers.ts";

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
    // Woken: commits that reach no query are answered by the worker's proofs, with no request of their own. An await asks
    // once no proof has come for 20 ms, which a runner that stalls meets in a correct run: waiting longer here, one that
    // asks is one no proof answered.
    faults.proofWaitMs = 5_000;
    for (let i = 2; i <= 21; i++) {
      const [row] = await db.query<{ x: string }>(write, [i]);
      await live.awaitTxId(row!.x);
    }
    faults.proofWaitMs = undefined;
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
    faults.proofWaitMs = undefined;
    await db.end();
  }
});

test("an await of a commit to a table no live query reads is answered by a proof, its tables dropped and made again first", { skip }, async () => {
  const db = new Postgres(url!, { max: 4 });
  const asked: string[] = [];
  try {
    // On the commit ring such a commit writes no frame, which is how the worker learned of a commit: none was proven,
    // and every await asked once no proof had come for 20 ms.
    for (let i = 0; i < 2; i++) {
      await db.query("drop table if exists progress_read, progress_unread");
      await db.query("create table progress_unread(id int)");
      await db.query("create table progress_read(id int primary key)");
    }
    const live = await db.watch("select id from progress_read where id = 0");
    const write = "insert into progress_unread values ($1) returning pg_current_xact_id()::text as x";
    faults.status = (x) => asked.push(x);
    const [first] = await db.query<{ x: string }>(write, [1]);
    await live.awaitTxId(first!.x);
    assert.ok(asked.length <= 1, `the first await asked ${asked.length} times`);
    asked.length = 0;
    faults.proofWaitMs = 5_000;
    for (let i = 2; i <= 11; i++) {
      const [row] = await db.query<{ x: string }>(write, [i]);
      await live.awaitTxId(row!.x);
    }
    faults.proofWaitMs = undefined;
    assert.deepEqual(asked, []);
    await live.close();
  } finally {
    faults.status = undefined;
    faults.proofWaitMs = undefined;
    await db.end();
  }
});

test("a proof the listener brings only after the next commit answers that commit's await", { skip }, async () => {
  const db = new Postgres(url!, { max: 4 });
  const asked: string[] = [];
  let newest = 0n;
  let held: Promise<void> | undefined;
  let release = () => {};
  try {
    await db.query("drop table if exists progress_late");
    await db.query("create table progress_late(id int primary key)");
    let proofs = 0;
    faults.progress = (n) => void ((newest = n), proofs++);
    const live = await db.watch("select id from progress_late where id < 0");
    const write = "insert into progress_late values ($1) returning pg_current_xact_id()::text as x";
    faults.status = (x) => asked.push(x);
    for (const until = Date.now() + 10_000; proofs === 0 && Date.now() < until; ) await sleep(5);
    assert.ok(proofs > 0, "a first proof came");
    const [first] = await db.query<{ x: string }>(write, [1]);
    // The listener, which has read again since the first result, reads after the first await only once the second commit
    // is decoded: its first proof since covers that commit.
    held = new Promise((resolve) => (release = resolve));
    faults.listen = () => held ?? Promise.resolve();
    await live.awaitTxId(first!.x);
    assert.ok(asked.length <= 1, `the first await asked ${asked.length} times`);
    asked.length = 0;
    const [second] = await db.query<{ x: string }>(write, [2]);
    await live.sync();
    held = undefined;
    release();
    for (const until = Date.now() + 10_000; newest < BigInt(second!.x) && Date.now() < until; ) await sleep(5);
    assert.ok(newest >= BigInt(second!.x), "a proof of the second commit came");
    faults.proofWaitMs = 5_000;
    await live.awaitTxId(second!.x);
    assert.deepEqual(asked, [], "the proof answered the second await");
    await live.close();
  } finally {
    release();
    faults.listen = undefined;
    faults.progress = undefined;
    faults.status = undefined;
    faults.proofWaitMs = undefined;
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

faultsTest("waiting for decoding after DDL costs neither an expensive query nor a first result its turn", { skip, timeout: 60_000 }, async () => {
  const admin = new Postgres(url!, { max: 1 });
  const name = "kyber_test_turn";
  try {
    await dropWithWorker(admin, name);
    await admin.query(`create database ${name} template template0`);
    for (const setting of ["kyber.snapshot_pause = 1000", "kyber.rerun_max_share = 100", "kyber.delta_path = off"]) await admin.query(`alter database ${name} set ${setting}`);
    const db = new Postgres(Object.assign(new URL(url!), { pathname: `/${name}` }).href, { max: 1 });
    try {
      await db.query("create extension kyber");
      await decodeLogically(db, admin, name);
      await db.query("set kyber.deliver_together = off");
      await db.query("create table turns (v int) with (autovacuum_enabled = false)");
      await db.query("insert into turns values (0)");
      // Past the 10 ms that makes a query expensive, as in limits.test.ts.
      await db.query("create function busy() returns int language plpgsql as $$ declare slept text; begin slept := pg_sleep(0.03)::text; return 1; end $$");
      const channel = "7700000098";
      const subscribe = async (text: string) => (await db.query<{ id: string; epoch: string }>("select id::text, epoch::text from kyber.subscribe($1, $2)", [channel, text]))[0]!;
      const slow = await subscribe("select busy(), v from turns");
      let after = "0";
      const next = async () => {
        for (let i = 0; i < 50; i++) {
          const rows = await db.query<{ seq: string; sub: string; body: string }>("select seq::text, sub::text, body from kyber.next($1, $2, 200, $3)", [channel, after, slow.epoch]);
          for (const row of rows) {
            if (row.sub === "-1") continue;
            after = row.seq;
            return { sub: row.sub, body: JSON.parse(row.body) };
          }
        }
        assert.fail("no delivery");
      };
      assert.deepEqual((await next()).body.rows, [["1", "0"]]);
      const other = await subscribe("select busy() + 1, v from turns");
      assert.deepEqual((await next()).body.rows, [["2", "0"]]);
      const interrupt = async (value: number) => {
        for (let i = 0; i < 1000; i++) {
          const paused = await admin.query(`select 1 from pg_stat_activity where datname = '${name}' and backend_type = 'kyber worker' and wait_event = 'PgSleep' and query like 'kyber.snapshot_pause %'`);
          if (paused.length) return db.query(`alter table turns alter column v set default ${value}`);
          await sleep(10);
        }
        assert.fail("the worker never stopped before its snapshot");
      };
      // The update gives an expensive query the lead. DDL before the snapshot puts the batch off, so the new subscription joins the queue before either runs.
      await db.query("update turns set v = 1");
      await interrupt(2);
      const fresh = await subscribe("select v from turns");
      const first = await next();
      assert.ok(first.sub === slow.id || first.sub === other.id, "the expensive query lost its turn");
      // This time the first result leads, ahead of the other expensive query. Put that batch off too.
      await interrupt(3);
      assert.equal((await next()).sub, fresh.id);
    } finally {
      await db.end();
    }
  } finally {
    await dropWithWorker(admin, name);
    await admin.end();
  }
});

faultsTest("a commit a batch's snapshot shows before decoding reaches it is named by the run that shows it, right after a catalog change too", { skip, timeout: 180_000 }, async (t) => {
  const admin = new Postgres(url!, { max: 1 });
  const name = "kyber_test_named";
  try {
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
      /** Until the worker is past its stop before a batch's snapshot: the snapshot is taken. */
      const resumed = async () => {
        const doing = async () => (await admin.query<{ query: string }>(`select query from pg_stat_activity where datname = '${name}' and backend_type = 'kyber worker'`))[0]?.query ?? "";
        for (let i = 0; i < 1000 && /^kyber\.snapshot_pause /.test(await doing()); i++) await sleep(10);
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
      const ring = await onRing(db);
      await db.query("alter table named alter column v set default 80");
      let at = await paused();
      for (let i = 0; i < 4; i++) {
        // On the commit ring a batch reads a catalog change made while it stops before its snapshot, and runs: no pass follows one. Each lands after the snapshot there, and its frame starts the next.
        if (ring) await resumed();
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
      if (ring) {
        // The commit ring reads commits with no catalog of its own, so a catalog change never stops a batch catching up: the body that shows it names it.
        assert.equal(bodies.indexOf(naming[0]!), showed, "named by the body that showed it");
      } else {
        assert.deepEqual(naming[0]!.body.edits, [], "named by a change of its own");
        assert.ok(bodies.indexOf(naming[0]!) > showed, "after the body that showed it");
        assert.equal(naming[0]!.body.digest, bodies[showed]!.body.digest, "with the digest of the result it leaves as it was");
      }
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

faultsTest("a commit a batch's snapshot does not show, which writes what a run in that batch reads for the first time, reaches its query", { skip, timeout: 180_000 }, async () => {
  const admin = new Postgres(url!, { max: 1 });
  const name = "kyber_test_caught";
  try {
    await dropWithWorker(admin, name);
    await admin.query(`create database ${name} template template0`);
    // Each batch that catches up stops first, after its snapshot: a commit made then is one the snapshot does not show, and the catch-up reads it before the batch's runs.
    await admin.query(`alter database ${name} set kyber.catch_up_pause = 1500`);
    // A change on probation is run, and this needs one probed.
    await admin.query(`alter database ${name} set kyber.delta_probation = 0`);
    const db = new Postgres(Object.assign(new URL(url!), { pathname: `/${name}` }).href, { max: 4 });
    try {
      await db.query("create extension kyber");
      // No autovacuum, on any table here: its message makes a classification stale, which costs a run.
      await db.query("create table caught (id int primary key, v int not null) with (autovacuum_enabled = false)");
      await db.query("insert into caught select g, 0 from generate_series(1, 2000) g");
      await db.query("create table marker (m int not null) with (autovacuum_enabled = false)");
      await db.query("insert into marker values (3000)");
      await db.query("create table other (id int primary key) with (autovacuum_enabled = false)");
      await db.query("analyze caught");
      // On the commit ring, a batch catches up only when it probes: this query's changes are probed.
      const probed = await db.watch<{ id: number; v: number }>("select id, v from caught where id < 3 order by id", []);
      // This one runs at every change (`offset 0` keeps it off the delta path). Its first run reads no row of the table, and locks none.
      const text = "select id, v from caught where id >= (select m from marker) order by id offset 0";
      const live = await db.watch<{ id: number; v: number }>(text, []);
      await probed.sync({ timeout: 30_000 });
      await live.sync({ timeout: 30_000 });
      assert.equal(live.data.length, 0);
      /** The worker's stops before a batch catches up, counted from its start, or 0. */
      const stop = async () => {
        const [row] = await admin.query<{ query: string }>(`select query from pg_stat_activity where datname = '${name}' and backend_type = 'kyber worker' and wait_event = 'PgSleep'`);
        return Number(/^kyber\.catch_up_pause (\d+)$/.exec(row?.query ?? "")?.[1] ?? 0);
      };
      const paused = async (after = 0) => {
        let n = 0;
        for (let i = 0; i < 2000 && (n = await stop()) <= after; i++) await sleep(10);
        assert.ok(n > after, "the worker never stopped before a batch's catch-up");
        return n;
      };
      const probes = async () => (JSON.parse((await db.query<{ s: string }>("select kyber.server()::text as s"))[0]!.s) as { probes: number }).probes;
      let v = 0;
      for (let was = await probes(); v < 20 && (await probes()) === was; ) {
        await db.query("update caught set v = $1 where id = 1", [++v]);
        await probed.sync({ timeout: 30_000 });
      }
      assert.ok(v < 20, "the query's changes were never probed");
      // One commit reaches both queries, so one batch takes both: the marker moves, which the running query's last run read, so it runs again, reading every row; and the other query's change is probed, so the batch catches up.
      const before = await stop();
      await db.transaction(async (tx) => {
        await tx.query("update marker set m = 1");
        await tx.query("update caught set v = $1 where id = 1", [++v]);
      });
      await paused(before);
      // That batch has its snapshot, which shows the marker's move and not this commit, which writes a row the query's last run took no lock for. The batch reads it before the query's run in it ends.
      await db.query("update caught set v = 99 where id = 5");
      await live.sync({ timeout: 30_000 });
      await probed.sync({ timeout: 30_000 });
      await sameAsRun(live.data, db, text, "the commit after the run's snapshot reached the query");
      assert.deepEqual(live.data.find((r) => r.id === 5), { id: 5, v: 99 });
      assert.deepEqual(probed.data, [{ id: 1, v }, { id: 2, v: 0 }]);

      // Again, and this time the commit after the snapshot writes a table the query does not read, which another query does, so the ring holds its rows: it costs the query no run.
      await db.query("insert into other select g from generate_series(1, 2000) g");
      await db.query("analyze other");
      const others = await db.watch<{ id: number }>("select id from other where id > 3000 order by id", []);
      await others.sync({ timeout: 30_000 });
      // Until its changes are probed, so that the one below is no run.
      let o = 3000;
      for (let was = await probes(); o < 3020 && (await probes()) === was; ) {
        await db.query("insert into other values ($1)", [++o]);
        await others.sync({ timeout: 30_000 });
      }
      assert.ok(o < 3020, "the other query's changes were never probed");
      const reruns = async () => (JSON.parse((await db.query<{ s: string }>("select kyber.server()::text as s"))[0]!.s) as { reruns: number }).reruns;
      await live.sync({ timeout: 30_000 });
      const ran = await reruns();
      const before2 = await stop();
      await db.transaction(async (tx) => {
        await tx.query("update marker set m = 2");
        await tx.query("update caught set v = $1 where id = 1", [++v]);
      });
      await paused(before2);
      await db.query("insert into other values ($1)", [++o]);
      await live.sync({ timeout: 30_000 });
      await others.sync({ timeout: 30_000 });
      await probed.sync({ timeout: 30_000 });
      await sleep(500);
      await sameAsRun(live.data, db, text);
      assert.equal(others.data.length, o - 3000);
      assert.equal((await reruns()) - ran, 1, "the marker's move ran the query once, and the other table's commit not at all");

      // Again, and this time the commit after the snapshot is another database's DDL, which the commit ring brings to every database's worker: it wrote nothing of this one's, and what it changed of the catalogs every database shares reaches the queries by its invalidation messages. Each CREATE DATABASE and DROP DATABASE on the server cost a run here.
      await live.sync({ timeout: 30_000 });
      const ran2 = await reruns();
      const before3 = await stop();
      await db.transaction(async (tx) => {
        await tx.query("update marker set m = 3");
        await tx.query("update caught set v = $1 where id = 1", [++v]);
      });
      await paused(before3);
      // A table of the admin session's own, in its database: nothing is left on the server.
      await admin.transaction(async (tx) => {
        await tx.query("create temp table kyber_caught_elsewhere (id int) on commit drop");
      });
      await live.sync({ timeout: 30_000 });
      await probed.sync({ timeout: 30_000 });
      await sleep(500);
      await sameAsRun(live.data, db, text);
      assert.equal((await reruns()) - ran2, 1, "the marker's move ran the query once, and another database's DDL not at all");
      await others.close();
      await live.close();
      await probed.close();
    } finally {
      await db.end();
    }
    await dropWithWorker(admin, name);
  } finally {
    await admin.end();
  }
});

/**
 * A commit the batch's snapshot does not show writes the org a probe in that batch reads for the first time. Made while
 * the batch stops before it catches up (`catch_up_pause`), it renames the org, and the catch-up reads it before the
 * probe. Made while the probe stops before it reads (`probe_pause`), it inserts the org the probe then finds missing:
 * it met none of the probe's WatchLocks, no row the query holds names that org, and its frame comes after the batch.
 */
const probedFirst = (pause: "catch_up_pause" | "probe_pause", name: string) => async () => {
  const missing = pause === "probe_pause";
  const admin = new Postgres(url!, { max: 1 });
  try {
    await dropWithWorker(admin, name);
    await admin.query(`create database ${name} template template0`);
    // Each batch stops after its snapshot, before it catches up or before its probes read: a commit made then is one the snapshot does not show.
    await admin.query(`alter database ${name} set kyber.${pause} = 1000`);
    const db = new Postgres(Object.assign(new URL(url!), { pathname: `/${name}` }).href, { max: 4 });
    try {
      await db.query("create extension kyber");
      // Room on every page, so that a change to an org's name stays on its page and adds no index entry: only a lock on that row would hear it. No autovacuum: its message makes a classification stale, which costs a run.
      await db.query("create table org (id int primary key, name text not null) with (autovacuum_enabled = false, fillfactor = 50)");
      await db.query("create table item (id int primary key, owner int not null, org int not null) with (autovacuum_enabled = false)");
      await db.query("create index on item (owner)");
      await db.query("insert into org select g, 'org ' || g from generate_series(1, 2000) g");
      await db.query("insert into item select g, g % 5, 1 from generate_series(1, 500) g");
      await db.query("analyze org, item");
      // A nested loop: a run reads org 1 alone, by its key, and a probe of a row whose org moved reads that org for the first time.
      const scan = db.as({ settings: { enable_hashjoin: "off", enable_mergejoin: "off", enable_seqscan: "off" } });
      const text = "select i.id, o.name from item i join org o on o.id = i.org where i.owner = $1 order by i.id";
      const probes = async () => (JSON.parse((await db.query<{ s: string }>("select kyber.server()::text as s"))[0]!.s) as { probes: number }).probes;
      // The statement goes on the path, by one owner's changes.
      const first = await scan.watch<{ id: number; name: string }>(text, [0], { key: (r) => r.id });
      await first.sync({ timeout: 30_000 });
      let n = 0;
      for (let was = await probes(); n < 20 && (await probes()) === was; ) {
        await db.query("update item set org = $1 where id = 5", [++n % 2 === 0 ? 1 : 2]);
        await first.sync({ timeout: 30_000 });
      }
      assert.ok(n < 20, "the statement's changes were never probed");
      /** The worker's stops, counted from its start, or 0 while it is not stopped. */
      const stop = async () => {
        const [row] = await admin.query<{ query: string }>(`select query from pg_stat_activity where datname = '${name}' and backend_type = 'kyber worker' and wait_event = 'PgSleep'`);
        return row?.query.startsWith(`kyber.${pause} `) ? Number(row.query.slice(pause.length + 7)) : 0;
      };
      // Each owner's query is new, so no probe has read an org for it since its run: its first change moves a row to an org, and while the batch that probes it is stopped, that org is renamed, or inserted.
      for (const owner of [1, 2, 3, 4]) {
        const live = await scan.watch<{ id: number; name: string }>(text, [owner], { key: (r) => r.id });
        await live.sync({ timeout: 30_000 });
        const org = (missing ? 3000 : 100) + owner;
        const before = await stop();
        await db.query("update item set org = $1 where id = $2", [org, owner]);
        let at = 0;
        for (let i = 0; i < 2000 && (at = await stop()) <= before; i++) await sleep(10);
        assert.ok(at > before, `the worker never stopped (${pause})`);
        await db.query(missing ? "insert into org values ($1, 'renamed')" : "update org set name = 'renamed' where id = $1", [org]);
        await live.sync({ timeout: 30_000 });
        await sameAsRun(live.data, scan, text, [owner], `owner ${owner}: the org written after the probe's snapshot reached the query`);
        assert.deepEqual(live.data.find((r) => r.id === owner), { id: owner, name: "renamed" });
        await live.close();
      }
      await first.close();
    } finally {
      await db.end();
    }
    await dropWithWorker(admin, name);
  } finally {
    await admin.end();
  }
};

faultsTest("a commit a batch's snapshot does not show, which writes a joined table's row that a probe in that batch reads for the first time, reaches its query", { skip, timeout: 180_000 }, probedFirst("catch_up_pause", "kyber_test_probed"));

faultsTest("a commit made while a probe waits to read, which inserts the joined row the probe then finds missing, reaches its query", { skip, timeout: 180_000 }, probedFirst("probe_pause", "kyber_test_probed_late"));
