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
      await sleep(200);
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

  test("wal_level below logical: a live query refuses to start, saying what to set", async () => {
    server.restart({ wal_level: "replica" });
    const db = new Postgres(server.url, { max: 2 });
    try {
      await assert.rejects(db.watch("select 1 as one"), (e) => e instanceof LiveError && /wal_level = logical/.test(e.message) && /restart/.test(e.message));
      await assert.rejects(db.query("select * from kyber.subscribe(1, 'select 1')"), /wal_level = logical/);
      assert.deepEqual(await db.query("select 1 as one"), [{ one: 1 }]);
    } finally {
      await db.end();
      server.restart();
    }
  });
});
