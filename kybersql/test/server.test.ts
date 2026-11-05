// What takes a server of its own: settings that would stop or hold up every other test's commits.
import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";
import { LiveError, Postgres } from "../src/index.ts";
import { type OwnServer, ownServer, ownServerSkip, sleep } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await ownServerSkip(url);

describe("on a server of its own", { skip }, () => {
  let server: OwnServer;
  before(async () => {
    server = await ownServer(url!);
  });
  after(() => server.stop());

  test("a commit decoded before a query subscribes, which its snapshot does not show, reaches it", async () => {
    const local = { connection: { synchronous_commit: "local" } };
    const admin = new Postgres(server.url, { max: 2, ...local });
    const db = new Postgres(server.url, { max: 3, ...local });
    await admin.query("create table sy (id int primary key)");
    await admin.query("insert into sy values (0)");
    const warm = await db.watch("select count(*)::int4 as n from sy where id < 0"); // the worker is decoding
    await admin.query("alter system set synchronous_standby_names = 'nobody'");
    await admin.query("select pg_reload_conf()");
    await sleep(300);
    // In the WAL, so decoded, and not yet visible: its backend waits for a standby before it leaves the proc array.
    const writer = new Postgres(server.url, { max: 1, connection: { synchronous_commit: "on" } });
    const writing = writer.query("insert into sy values (1)").catch(() => {});
    const stopWaiting = () => admin.query("select pg_cancel_backend(pid) from pg_stat_activity where wait_event = 'SyncRep'");
    try {
      for (let i = 0; i < 100 && (await admin.query("select 1 from pg_stat_activity where wait_event = 'SyncRep'")).length === 0; i++) await sleep(20);
      await sleep(200);
      assert.deepEqual(await admin.query<{ id: number }>("select id from sy order by id"), [{ id: 0 }]);
      const added: number[] = [];
      const live = await db.watch<{ id: number }>("select id from sy order by id", [], { onAdded: (e) => added.push(e.row.id) });
      assert.deepEqual(live.initialData, [{ id: 0 }]);
      // At once: sync() must wait for the rerun the commit needs, however soon it is asked.
      await stopWaiting();
      await writing;
      await live.sync({ timeout: 8000 });
      assert.deepEqual(live.data, [{ id: 0 }, { id: 1 }]);
      assert.deepEqual(added, [1]);
      await live.close();
      await warm.close();
    } finally {
      await stopWaiting();
      await writing;
      await admin.query("alter system reset synchronous_standby_names");
      await admin.query("select pg_reload_conf()");
      await Promise.all([writer.end(), db.end(), admin.end()]);
    }
  });

  test("a commit decoded before a rerun whose read set stays as it was, which its snapshot does not show, reaches the query", async () => {
    const local = { connection: { synchronous_commit: "local" } };
    const admin = new Postgres(server.url, { max: 2, ...local });
    const db = new Postgres(server.url, { max: 3, ...local });
    await admin.query("create table same_read (id int primary key, n int not null)");
    await admin.query("insert into same_read values (1, 0), (2, 0)");
    // Off the delta path, which would apply the change: each commit here runs it, and each run reads the same two rows.
    const live = await db.watch<{ id: number; n: number }>("select id, n from same_read order by id offset 0", [], { key: (r) => r.id });
    await admin.query("alter system set synchronous_standby_names = 'nobody'");
    await admin.query("select pg_reload_conf()");
    await sleep(300);
    // In the WAL, so decoded, and not yet visible: the query waits for it, still dirty.
    const writer = new Postgres(server.url, { max: 1, connection: { synchronous_commit: "on" } });
    const writing = writer.query("update same_read set n = 1 where id = 1").catch(() => {});
    const stopWaiting = () => admin.query("select pg_cancel_backend(pid) from pg_stat_activity where wait_event = 'SyncRep'");
    try {
      for (let i = 0; i < 100 && (await admin.query("select 1 from pg_stat_activity where wait_event = 'SyncRep'")).length === 0; i++) await sleep(20);
      await sleep(200);
      // A commit it can show: the run takes the other's name off the query, and only its read set's registration can say the other reached it.
      await admin.query("update same_read set n = 2 where id = 2");
      await live.sync({ timeout: 8000 }).catch(() => {});
      await sleep(300);
      assert.deepEqual(live.data, [{ id: 1, n: 0 }, { id: 2, n: 2 }]);
      await stopWaiting();
      await writing;
      await live.sync({ timeout: 8000 });
      assert.deepEqual(live.data, [{ id: 1, n: 1 }, { id: 2, n: 2 }]);
      await live.close();
    } finally {
      await stopWaiting();
      await writing;
      await admin.query("alter system reset synchronous_standby_names");
      await admin.query("select pg_reload_conf()");
      await Promise.all([writer.end(), db.end(), admin.end()]);
    }
  });

  test("a reloaded setting a result reads reaches every live query, with no write", async () => {
    const admin = new Postgres(server.url, { max: 2 });
    try {
      await admin.query("create schema later");
      await admin.query("create table rl (id int primary key)");
      await admin.query("create table later.rl (id int primary key)");
      await admin.query("insert into rl values (1)");
      await admin.query("insert into later.rl values (2)");
      const live = await admin.watch<{ id: number }>("select id from rl order by id");
      assert.deepEqual(live.initialData, [{ id: 1 }]);
      await admin.query("alter system set search_path = later, public");
      await admin.query("select pg_reload_conf()");
      // A new session reads the file's search_path, and so does every rerun from the reload on.
      const fresh = new Postgres(server.url, { max: 1, prepare: false });
      try {
        assert.deepEqual(await fresh.query("select id from rl order by id"), [{ id: 2 }]);
      } finally {
        await fresh.end();
      }
      for (let i = 0; i < 100 && live.data[0]?.id !== 2; i++) await sleep(50);
      assert.deepEqual(live.data, [{ id: 2 }]);
      await live.close();
    } finally {
      await admin.query("alter system reset search_path");
      await admin.query("select pg_reload_conf()");
      await admin.end();
    }
  });

  test("a commit decoded before a query subscribes reaches it, however many transactions the query's snapshot lists", async () => {
    // Prepared transactions stay in progress with no session holding them, so a snapshot can list hundreds, and its line in the read set runs to thousands of bytes. A snapshot lists them after every session's transaction, in the order they were prepared or its reverse, so the first and the last are at either end.
    server.restart({ max_prepared_transactions: "600" });
    const local = { connection: { synchronous_commit: "local" } };
    const admin = new Postgres(server.url, { max: 2, prepare: false, ...local });
    const writer = new Postgres(server.url, { max: 1, prepare: false, connection: { synchronous_commit: "on" } });
    const stopWaiting = () => admin.query("select pg_cancel_backend(pid) from pg_stat_activity where wait_event = 'SyncRep'");
    let writing: Promise<unknown> = Promise.resolve();
    try {
      await admin.query("create table many (id int primary key)");
      // The worker's slot first: making one waits for every transaction in progress to end.
      const warm = await admin.watch("select count(*)::int4 as n from many where id < 0");
      server.psql(Array.from({ length: 600 }, (_, i) => `begin; insert into many values (${i + 1}); prepare transaction 'many_${i + 1}';`).join("\n"));
      // A transaction after them that ends: a snapshot lists only what is in progress below the newest that ended.
      await admin.query("create table many_later (id int)");
      await admin.query("insert into many_later values (1)");
      const committed: number[] = [];
      for (const id of [1, 600]) {
        await admin.query("alter system set synchronous_standby_names = 'nobody'");
        await admin.query("select pg_reload_conf()");
        await sleep(300);
        // In the WAL, so decoded, and not yet visible: COMMIT PREPARED waits for a standby before the transaction leaves the proc array.
        writing = writer.query(`commit prepared 'many_${id}'`).catch(() => {});
        for (let i = 0; i < 100 && (await admin.query("select 1 from pg_stat_activity where wait_event = 'SyncRep'")).length === 0; i++) await sleep(20);
        await sleep(200);
        const live = await admin.watch<{ id: number }>(`select id, ${id} as round from many order by id`);
        assert.deepEqual(live.initialData.map((r) => r.id), committed);
        await stopWaiting();
        await writing;
        committed.push(id);
        await live.sync({ timeout: 8000 });
        assert.deepEqual(live.data.map((r) => r.id), committed, `after the commit of ${id}`);
        await live.close();
        // A reload runs every live query again, so it comes only after: it would show the commit whether or not it reached the query.
        await admin.query("alter system reset synchronous_standby_names");
        await admin.query("select pg_reload_conf()");
      }
      await warm.close();
    } finally {
      await stopWaiting();
      await writing;
      await admin.query("alter system reset synchronous_standby_names");
      await admin.query("select pg_reload_conf()");
      server.psql("select 'rollback prepared ' || quote_literal(gid) from pg_prepared_xacts \\gexec");
      await Promise.all([writer.end(), admin.end()]);
      server.restart();
    }
  });

  test("not preloaded: a live query refuses to start, saying what to set, while queries run", async () => {
    server.restart({ shared_preload_libraries: "" });
    const db = new Postgres(server.url, { max: 2 });
    try {
      assert.deepEqual(await db.query("select 1 as one"), [{ one: 1 }]);
      await assert.rejects(db.watch("select 1 as one"), (e) => e instanceof LiveError && /shared_preload_libraries = 'kyber'/.test(e.message) && /restart/.test(e.message));
    } finally {
      await db.end();
      server.restart();
    }
  });

  test("wal_level too low: a live query refuses to start, saying what to set", async () => {
    // From Postgres 19 a slot switches logical WAL on at replica, so only minimal is too low there.
    const probe = new Postgres(server.url, { max: 1 });
    const replicaWorks = Number((await probe.query<{ v: string }>("select current_setting('server_version_num') as v"))[0]!.v) >= 190000;
    await probe.end();
    server.restart(replicaWorks ? { wal_level: "minimal", max_wal_senders: "0" } : { wal_level: "replica" });
    const db = new Postgres(server.url, { max: 2 });
    try {
      await assert.rejects(db.watch("select 1 as one"), (e) => e instanceof LiveError && /wal_level = logical/.test(e.message) && /restart/.test(e.message));
      await assert.rejects(db.query("select * from kyber.subscribe(1, 'select 1')"), replicaWorks ? /wal_level = replica or logical/ : /wal_level = logical/);
      assert.deepEqual(await db.query("select 1 as one"), [{ one: 1 }]);
    } finally {
      await db.end();
      server.restart();
    }
  });
});
