// The worker's logical slot, on a server of the test's own with default settings but for the preload
// (and wal_level = logical before Postgres 19): restarts, crashes, invalidation and the settings they
// change would reach every other test on a shared server. Its binaries are those of the test server,
// and its port free from the test server's plus 60.
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { appendFileSync, cpSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { after, before, describe, test } from "node:test";
import { type LiveQuery, type LiveWait } from "../src/index.ts";
import { Postgres } from "./reference/index.ts";
import { faults } from "../src/live.ts";
import { freePort, liveSkip, Reader } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skipped = await liveSkip(url);
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
/** Holds every listener back until the function it returns is called: one that read on a server started without kyber's settings would subscribe again, or be told it cannot, and end its live query. */
const readNothing = () => {
  let open!: () => void;
  const gate = new Promise<void>((r) => (open = r));
  faults.listen = () => gate;
  return () => {
    faults.listen = undefined;
    open();
  };
};
const until = async (what: string, ms: number, check: () => Promise<boolean>): Promise<void> => {
  const deadline = Date.now() + ms;
  while (!(await check())) {
    if (Date.now() > deadline) assert.fail(`Not within ${ms} ms: ${what}`);
    await sleep(50);
  }
};

describe("the worker's slot, on a server of its own", { skip: skipped, concurrency: false }, () => {
  let bin = "";
  let version = 0;
  let dir = "";
  let port = 0;
  let ring = false;
  let admin: Postgres;
  // Every client a test makes, ended at the end, so that a test that fails midway leaves nothing to keep the process alive.
  const clients: Postgres[] = [];
  const client = (...args: ConstructorParameters<typeof Postgres>): Postgres => {
    const c = new Postgres(...args);
    clients.push(c);
    return c;
  };
  const pgOn = (data: string, on: number, args: string[], tolerate = false) => {
    try {
      execFileSync(join(bin, "pg_ctl"), ["-D", data, "-o", `-p ${on} -k /tmp`, "-l", `${data}.log`, "-w", ...args], { stdio: "ignore", env: { ...process.env, LANG: "en_US.UTF-8" } });
    } catch (e) {
      if (!tolerate) throw e;
    }
  };
  const pg = (args: string[], tolerate = false) => pgOn(dir, port, args, tolerate);
  const at = (db: string) => `postgres://postgres@127.0.0.1:${port}/${db}`;
  const open = (db: string, max = 4) => client(at(db), { max });
  let n = 0;
  /** A database of its own for a test, with the extension and one table. */
  const fresh = async (): Promise<{ name: string; sql: Postgres }> => {
    const name = `slot_${++n}`;
    await admin.query(`create database ${name}`);
    const sql = open(name);
    await sql.query("create extension kyber");
    await sql.query("create table t (id int primary key, v int not null)");
    await sql.query("insert into t select g, 0 from generate_series(1, 100) g");
    return { name, sql };
  };
  const slot = async (name: string): Promise<{ active: boolean; restart_lsn: string | null; wal_status: string | null } | undefined> =>
    (await admin.query<{ active: boolean; restart_lsn: string | null; wal_status: string | null }>(`select active, restart_lsn::text, wal_status from pg_replication_slots where database = '${name}'`))[0];
  const workerPid = async (name: string): Promise<number | undefined> =>
    (await admin.query<{ pid: number }>(`select pid from pg_stat_activity where datname = '${name}' and backend_type = 'kyber worker'`))[0]?.pid;
  /** Holds a transaction with an xid open, in another database, until the returned function is called. */
  const holdOpen = async (): Promise<() => Promise<void>> => {
    const conn = client(at("postgres"), { max: 1 });
    let release!: () => void;
    const released = new Promise<void>((r) => (release = r));
    const opened = new Promise<void>((r, reject) => {
      conn
        .transaction(async (tx) => {
          await tx.query("select pg_current_xact_id()");
          r();
          await released;
        })
        .catch(reject);
    });
    await opened;
    return async () => {
      release();
      await conn.end();
    };
  };

  before(async () => {
    const test = client(url!, { max: 1 });
    const [row] = (await test.query<{ bindir: string; v: number; core: string }>("select (select setting from pg_config where name = 'BINDIR') as bindir, current_setting('server_version_num')::int / 10000 as v, kyber.core_info() as core")) as [{ bindir: string; v: number; core: string }];
    await test.end();
    bin = row.bindir;
    version = row.v;
    ring = (JSON.parse(row.core) as { core_hooks: boolean }).core_hooks;
    // Clear of the ports the test file that makes its own servers starts from.
    port = await freePort(Number(new URL(url!).port) + 60);
    dir = `/tmp/kyber-slot-${port}`;
    pg(["-m", "immediate", "stop"], true);
    rmSync(dir, { recursive: true, force: true });
    execFileSync(join(bin, "initdb"), ["-D", dir, "-U", "postgres", "--auth=trust", "-E", "UTF8", "--locale=C"], { stdio: "ignore", env: { ...process.env, LANG: "en_US.UTF-8" } });
    // Its tests count the delta path's own changes: none is run on probation as well. On the patched Postgres's commit ring the worker reads no WAL and holds no slot, and the slot is what this file tests: its server decodes, but for the ring's own case at the end.
    appendFileSync(join(dir, "postgresql.conf"), `shared_preload_libraries = 'kyber'\nkyber.delta_probation = 0\n${version < 19 ? "wal_level = logical\n" : ""}${ring ? "kyber.core_mode = logical\n" : ""}`);
    pg(["start"]);
    admin = client(at("postgres"), { max: 2 });
  });
  after(async () => {
    for (const c of clients) await c.end().catch(() => {});
    pg(["-m", "immediate", "stop"], true);
    rmSync(dir, { recursive: true, force: true });
    rmSync(`${dir}.log`, { force: true });
  });

  test("a default install: a live query needs nothing but the preload", async () => {
    const { name, sql } = await fresh();
    const live = await sql.watch<{ v: number }>("select v from t where id = 1", []);
    const reader = new Reader(live);
    await reader.next();
    await sql.query("update t set v = 1 where id = 1");
    await live.sync();
    assert.deepEqual(live.data, [{ v: 1 }]);
    assert.equal((await slot(name))?.active, true);
    await live.close();
    await sql.end();
    await admin.query(`drop database ${name}`);
  });

  test("the first subscribe with a transaction open: returns at once, names the session, and the first result comes when it ends", async () => {
    const { name, sql } = await fresh();
    const release = await holdOpen();
    try {
      const waits: LiveWait[] = [];
      const started = Date.now();
      const watching = sql.watch<{ v: number }>("select v from t where id = 1", [], { onWaiting: (w) => waits.push(w) });
      // Past the 30 s after which it used to fail, it would still be waiting; a few are enough to see it says so.
      await until("the client was told what it waits for", 20_000, async () => waits.length > 0);
      const [wait] = waits as [LiveWait];
      assert.equal(wait.for, "transactions");
      assert.equal(wait.blockers.length, 1);
      assert.ok(wait.blockers[0]!.pid! > 0);
      assert.ok(wait.blockers[0]!.xact_seconds! > 0);
      const [{ s }] = (await sql.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }];
      assert.equal(JSON.parse(s).waiting.blockers[0].pid, wait.blockers[0]!.pid);
      await release();
      const live = await watching;
      assert.deepEqual(live.initialData, [{ v: 0 }]);
      assert.ok(Date.now() - started >= 1000);
      await live.close();
    } finally {
      await release();
      await sql.end();
    }
    await admin.query(`drop database ${name} with (force)`);
  });

  test("a cancel of a worker waiting for its slot, or a database's lock_timeout, ends no live query: the next worker waits on", async () => {
    const { name, sql } = await fresh();
    // Read by each worker as it starts, as a role's and a database's settings are.
    await admin.query(`alter database ${name} set lock_timeout = '200ms'`);
    const release = await holdOpen();
    try {
      const waits: LiveWait[] = [];
      const watching = sql.watch<{ v: number }>("select v from t where id = 1", [], { onWaiting: (w) => waits.push(w) });
      await until("the client was told what it waits for", 20_000, async () => waits.length > 0);
      await sleep(1000);
      const pid = (await workerPid(name))!;
      assert.ok(pid);
      await admin.query(`select pg_cancel_backend(${pid})`);
      await until("another worker waits", 10_000, async () => ![undefined, pid].includes(await workerPid(name)));
      await release();
      const live = await watching;
      assert.deepEqual(live.initialData, [{ v: 0 }]);
      await live.close();
    } finally {
      await release();
      await sql.end();
    }
    await admin.query(`drop database ${name} with (force)`);
  });

  test("the first subscribe in a transaction that has written is refused at once: its slot would wait on that transaction", async () => {
    const { name, sql } = await fresh();
    await assert.rejects(
      sql.transaction(async (tx) => {
        await tx.query("update t set v = 1 where id = 1");
        await tx.query("select * from kyber.subscribe(1, 'select 1')");
      }),
      /cannot start in a transaction that has written/,
    );
    assert.equal(await workerPid(name), undefined, "and no worker started");
    await sql.end();
    await admin.query(`drop database ${name}`);
  });

  test("a wait for a slot no client asks after ends within a lease, and leaves nothing", { timeout: 120_000 }, async () => {
    const { name, sql } = await fresh();
    const release = await holdOpen();
    try {
      await sql.query("select * from kyber.subscribe(1, 'select 1')");
      await until("the worker is waiting", 5000, async () => (await workerPid(name)) !== undefined);
      await sql.end();
      await until("the worker gave up", 90_000, async () => (await workerPid(name)) === undefined);
      assert.equal(await slot(name), undefined);
    } finally {
      await release();
    }
    await admin.query(`drop database ${name} with (force)`);
  });

  test("a worker that ends takes its slot with it: the next waits on a transaction open now, says so, and misses no commit", async () => {
    const { name, sql } = await fresh();
    const live = await sql.watch<{ v: number }>("select v from t where id = 1", []);
    const writer = client(at(name), { max: 1 });
    // A transaction whose first change the old worker decoded, and whose commit only the new one will.
    let commit!: () => void;
    const committed = new Promise<void>((r) => (commit = r));
    let wrote!: () => void;
    const hasWritten = new Promise<void>((r) => (wrote = r));
    const open = writer.transaction(async (tx) => {
      await tx.query("update t set v = 5 where id = 1");
      wrote();
      await committed;
    });
    await hasWritten;
    await live.sync();
    const pid = (await workerPid(name))!;
    await admin.query(`select pg_terminate_backend(${pid})`);
    await until("the next worker says what it waits for", 10_000, async () => {
      const [{ s }] = (await sql.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }];
      const server = JSON.parse(s);
      return server.worker !== 0 && server.worker !== pid && server.waiting?.blockers?.length > 0;
    });
    assert.deepEqual(live.data, [{ v: 0 }]);
    commit();
    await open;
    await until("the commit reached it", 20_000, async () => live.data[0]?.v === 5);
    await live.sync();
    assert.deepEqual(live.data, [{ v: 5 }]);
    await live.close();
    await writer.end();
    await sql.end();
    await admin.query(`drop database ${name} with (force)`);
  });

  test("past max_slot_wal_keep_size, Postgres ends the worker: a new one makes a new slot, and every live query reads again", { timeout: 120_000 }, async () => {
    const { name, sql } = await fresh();
    await sql.query("create table filler (pad text)");
    await admin.query("alter system set max_slot_wal_keep_size = '16MB'");
    await admin.query("select pg_reload_conf()");
    const live = await sql.watch<{ v: number }>("select v from t where id = 3", []);
    // A rerun blocked on a lock, so that the worker stops confirming while WAL goes past what the slot may keep. A rerun gives up on a lock and on its run by default, and this one has to stay blocked.
    await admin.query("alter system set kyber.rerun_lock_timeout = 0");
    await admin.query("alter system set kyber.rerun_timeout = 0");
    await admin.query("select pg_reload_conf()");
    await sleep(300);
    await sql.query("create table at_lock (id int primary key)");
    await sql.query("insert into at_lock values (1)");
    const slow = await sql.watch<{ v: number }>("select l.id, t.v from at_lock l, t where t.id = 10 and l.id = 1", []);
    const holder = client(at(name), { max: 1 });
    let unlock!: () => void;
    const unlocked = new Promise<void>((r) => (unlock = r));
    let locked!: () => void;
    const holding = new Promise<void>((r) => (locked = r));
    const held = holder.transaction(async (tx) => {
      await tx.query("lock at_lock in access exclusive mode");
      locked();
      await unlocked;
    });
    await holding;
    const reader = new Reader(live);
    await reader.next();
    const pid = (await workerPid(name))!;
    await sql.query("update t set v = 1 where id = 10");
    await until("the rerun waits on the lock", 5000, async () => (await admin.query(`select 1 from pg_stat_activity where pid = ${pid} and wait_event_type = 'Lock'`)).length > 0);
    for (let i = 0; i < 5; i++) {
      await sql.query("insert into filler select repeat('x', 100) from generate_series(1, 200000)");
      await admin.query("select pg_switch_wal()");
      await admin.query("checkpoint");
      if ((await workerPid(name)) !== pid) break;
    }
    await until("Postgres ended the worker", 30_000, async () => (await workerPid(name)) !== pid);
    assert.match(readFileSync(`${dir}.log`, "utf8"), /(terminating process|invalidating)[^\n]*(slot|kyber_worker)/);
    unlock();
    await held;
    await holder.end();
    // The client is told by the new epoch, subscribes again, and a new slot takes the query on.
    const batch = await reader.next(30_000);
    assert.equal(batch.resynced, true);
    assert.ok(["reserved", "extended", "unreserved"].includes((await slot(name))!.wal_status!), "a new slot, not the lost one");
    await sql.query("update t set v = 3 where id = 3");
    await live.sync();
    assert.deepEqual(live.data, [{ v: 3 }]);
    await live.close();
    await slow.close();
    await admin.query("alter system reset max_slot_wal_keep_size");
    await admin.query("alter system reset kyber.rerun_lock_timeout");
    await admin.query("alter system reset kyber.rerun_timeout");
    await admin.query("select pg_reload_conf()");
    await sql.end();
    await admin.query(`drop database ${name} with (force)`);
  });

  test("the last subscription gone, the worker drops its slot and ends within a minute and a bit, and takes nothing with it", { timeout: 120_000 }, async () => {
    const { name, sql } = await fresh();
    const live = await sql.watch<{ v: number }>("select v from t where id = 4", []);
    assert.equal((await slot(name))?.active, true);
    await live.close();
    await until("the worker ended", 90_000, async () => (await workerPid(name)) === undefined);
    assert.equal(await slot(name), undefined, "no slot left to hold WAL");
    await sql.end();
    await admin.query(`drop database ${name}`);
  });

  test("DROP DATABASE, promptly, with its worker running, with no subscription, and waiting for its slot", async () => {
    const drops = async (name: string, sql: Postgres, force = true) => {
      await sql.end().catch(() => {});
      const started = Date.now();
      await admin.query(`drop database ${name} ${force ? "with (force)" : ""}`);
      assert.ok(Date.now() - started < 5000, `took ${Date.now() - started} ms`);
      assert.equal(await slot(name), undefined);
    };
    // Running, with a subscription whose client is gone or still there.
    {
      const { name, sql } = await fresh();
      await sql.watch<{ v: number }>("select v from t where id = 1", []);
      await drops(name, sql);
    }
    // Plain, with its client gone: the worker alone would keep it out.
    {
      const { name, sql } = await fresh();
      await sql.watch<{ v: number }>("select v from t where id = 1", []);
      await drops(name, sql, false);
    }
    // No subscription left, before the minute is up.
    {
      const { name, sql } = await fresh();
      const live = await sql.watch<{ v: number }>("select v from t where id = 1", []);
      await live.close();
      await drops(name, sql);
    }
    // Waiting for its slot, a transaction open elsewhere.
    {
      const { name, sql } = await fresh();
      const release = await holdOpen();
      await sql.query("select * from kyber.subscribe(1, 'select 1')");
      await drops(name, sql);
      await release();
    }
  });

  test("a first run that does not show a DDL commit yet, decoded already, hears of it, and sync waits for it", { timeout: 60_000 }, async () => {
    const { name, sql } = await fresh();
    await sql.query("create table parent (id int primary key, v text) partition by range (id)");
    await sql.query("create table p1 partition of parent for values from (0) to (100)");
    await sql.query("create table p2 (id int primary key, v text)");
    await sql.query("insert into parent values (1, 'in p1')");
    await sql.query("insert into p2 values (150, 'in p2')");
    // The worker is decoding already, for another query.
    const warm = await sql.watch<{ v: number }>("select v from t where id = 1", []);
    const ddl = client(at(name), { max: 1 });
    try {
      // A commit in the WAL that no snapshot shows, for as long as a synchronous standby does not answer. ATTACH takes a lock a read passes.
      await admin.query("alter system set synchronous_standby_names = 'nobody'");
      await admin.query("select pg_reload_conf()");
      await sleep(300);
      const attaching = ddl.query("alter table parent attach partition p2 for values from (100) to (200)").then(() => {});
      await until("the commit waits for the standby", 10_000, async () => (await admin.query(`select 1 from pg_stat_activity where datname = '${name}' and wait_event = 'SyncRep'`)).length > 0);
      await warm.sync({ timeout: 5000 }).catch(() => {});
      const live = await sql.watch<{ id: number }>("select id from parent order by id", [], { key: (r) => r.id });
      assert.deepEqual(live.data, [{ id: 1 }]);
      // Let go by a cancel, which leaves the commit in place: a reload would rerun every query, and hide what this is for.
      await admin.query(`select pg_cancel_backend(pid) from pg_stat_activity where datname = '${name}' and wait_event = 'SyncRep'`);
      await attaching;
      await live.sync();
      assert.deepEqual(live.data, [{ id: 1 }, { id: 150 }]);
      await live.close();
    } finally {
      await admin.query("alter system reset synchronous_standby_names");
      await admin.query("select pg_reload_conf()");
      await admin.query(`select pg_cancel_backend(pid) from pg_stat_activity where datname = '${name}' and wait_event = 'SyncRep'`).catch(() => {});
      await warm.close().catch(() => {});
      await sql.end().catch(() => {});
      await ddl.end().catch(() => {});
      await admin.query(`drop database if exists ${name} with (force)`);
    }
  });

  test("a commit a synchronous standby holds back past the last 16,384 decoded still reaches a rerun and a first run", { timeout: 180_000 }, async () => {
    const { name, sql } = await fresh();
    await sql.query("create table held (id int primary key, v text not null)");
    await sql.query("insert into held values (2, 'two')");
    await sql.query("create table busy (id int)");
    // An aggregate, so that a run answers each commit: the delta path applies changes in commit order, and would wait for the held one.
    const rerun = await sql.watch<{ vs: string }>("select string_agg(id || ' ' || v, ', ' order by id) as vs from held", []);
    const held = client(at(name), { max: 1 });
    const others = client(at(name), { max: 1 });
    try {
      await admin.query("alter system set synchronous_standby_names = 'nobody'");
      await admin.query("select pg_reload_conf()");
      await sleep(300);
      const inserting = held.query("insert into held values (1, 'held back')").then(() => {});
      await until("the commit waits for the standby", 10_000, async () => (await admin.query(`select 1 from pg_stat_activity where datname = '${name}' and wait_event = 'SyncRep'`)).length > 0);
      // More commits that write than the decoder keeps, none of them waiting for the standby.
      await others.query("set synchronous_commit = local");
      await others.query("do $$ begin for i in 1..17000 loop insert into busy values (i); commit; end loop; end $$");
      await others.query("update held set v = 'two, after' where id = 2");
      const [{ end }] = (await admin.query<{ end: string }>("select pg_current_wal_insert_lsn()::text as end")) as [{ end: string }];
      await until("the worker decoded them", 60_000, async () => (await admin.query(`select 1 from pg_replication_slots where database = '${name}' and confirmed_flush_lsn >= '${end}'`)).length > 0);
      // The rerun for the update, which does not show the held commit, and a first run that does not either.
      await until("the update reached the rerun", 30_000, async () => rerun.data[0]?.vs === "2 two, after");
      const first = await sql.watch<{ id: number }>("select id from held where v <> '' order by id", [], { key: (r) => r.id });
      assert.deepEqual(first.data, [{ id: 2 }]);
      // Let go by a cancel, which keeps the commit: a reload would rerun every query.
      await admin.query(`select pg_cancel_backend(pid) from pg_stat_activity where datname = '${name}' and wait_event = 'SyncRep'`);
      await inserting;
      await rerun.sync();
      await first.sync();
      assert.deepEqual({ rerun: rerun.data, first: first.data }, { rerun: [{ vs: "1 held back, 2 two, after" }], first: [{ id: 1 }, { id: 2 }] });
      await first.close();
    } finally {
      await admin.query("alter system reset synchronous_standby_names");
      await admin.query("select pg_reload_conf()");
      await admin.query(`select pg_cancel_backend(pid) from pg_stat_activity where datname = '${name}' and wait_event = 'SyncRep'`).catch(() => {});
      await rerun.close().catch(() => {});
      await sql.end().catch(() => {});
      await held.end().catch(() => {});
      await others.end().catch(() => {});
      await admin.query(`drop database if exists ${name} with (force)`);
    }
  });

  test("a commit a synchronous standby holds back, still in the recent ring behind commits that show, reaches a first run", { timeout: 120_000 }, async () => {
    const { name, sql } = await fresh();
    await sql.query("create table held (id int primary key, v text not null)");
    await sql.query("insert into held values (2, 'two')");
    await sql.query("create table busy (id int)");
    await sql.query("create table quiet (id int primary key)");
    // A worker, with its slot, decoding before anything is held.
    const warm = await sql.watch("select id from quiet order by id", []);
    const held = client(at(name), { max: 1 });
    const others = client(at(name), { max: 1 });
    try {
      await admin.query("alter system set synchronous_standby_names = 'nobody'");
      await admin.query("select pg_reload_conf()");
      await sleep(300);
      const inserting = held.query("insert into held values (1, 'held back')").then(() => {});
      await until("the commit waits for the standby", 10_000, async () => (await admin.query(`select 1 from pg_stat_activity where datname = '${name}' and wait_event = 'SyncRep'`)).length > 0);
      // Commits after it that do not wait, which a first run's snapshot shows: the scan of the ring stops at the newest of them, and the held one is found by its xid.
      await others.query("set synchronous_commit = local");
      await others.query("do $$ begin for i in 1..200 loop insert into busy values (i); commit; end loop; end $$");
      const [{ end }] = (await admin.query<{ end: string }>("select pg_current_wal_insert_lsn()::text as end")) as [{ end: string }];
      await until("the worker decoded them", 60_000, async () => (await admin.query(`select 1 from pg_replication_slots where database = '${name}' and confirmed_flush_lsn >= '${end}'`)).length > 0);
      const first = await sql.watch<{ id: number }>("select id from held where v <> '' order by id", [], { key: (r) => r.id });
      assert.deepEqual(first.data, [{ id: 2 }]);
      // Let go by a cancel, which keeps the commit: a reload would rerun every query.
      await admin.query(`select pg_cancel_backend(pid) from pg_stat_activity where datname = '${name}' and wait_event = 'SyncRep'`);
      await inserting;
      await first.sync();
      assert.deepEqual(first.data, [{ id: 1 }, { id: 2 }]);
      await first.close();
    } finally {
      await admin.query("alter system reset synchronous_standby_names");
      await admin.query("select pg_reload_conf()");
      await admin.query(`select pg_cancel_backend(pid) from pg_stat_activity where datname = '${name}' and wait_event = 'SyncRep'`).catch(() => {});
      await warm.close().catch(() => {});
      await sql.end().catch(() => {});
      await held.end().catch(() => {});
      await others.end().catch(() => {});
      await admin.query(`drop database if exists ${name} with (force)`);
    }
  });

  test("a commit a synchronous standby holds back, its xid past every one that shows, reaches a first run though a commit after it shows", { timeout: 120_000 }, async () => {
    const { name, sql } = await fresh();
    await sql.query("create table held (id int primary key, v text not null)");
    await sql.query("insert into held values (2, 'two')");
    await sql.query("create table busy (id int)");
    await sql.query("create table quiet (id int primary key)");
    // A worker, with its slot, decoding before anything is held.
    const warm = await sql.watch("select id from quiet order by id", []);
    const held = client(at(name), { max: 1 });
    const other = client(at(name), { max: 1 });
    try {
      await admin.query("alter system set synchronous_standby_names = 'nobody'");
      await admin.query("select pg_reload_conf()");
      await sleep(300);
      // The other transaction takes its xid first, so the held one's is the higher.
      let release: () => void = () => {};
      let wrote: () => void = () => {};
      const written = new Promise<void>((r) => (wrote = r));
      const committed = other.transaction(async (tx) => {
        await tx.query("set local synchronous_commit = local");
        await tx.query("insert into busy values (1)");
        wrote();
        await new Promise<void>((r) => (release = r));
      });
      await written;
      const inserting = held.query("insert into held values (1, 'held back')").then(() => {});
      await until("the commit waits for the standby", 10_000, async () => (await admin.query(`select 1 from pg_stat_activity where datname = '${name}' and wait_event = 'SyncRep'`)).length > 0);
      // Its commit record comes after the held one's, and it shows: a snapshot's xmax is past it alone, so the held commit is in no list of transactions in progress.
      release();
      await committed;
      const [{ end }] = (await admin.query<{ end: string }>("select pg_current_wal_insert_lsn()::text as end")) as [{ end: string }];
      await until("the worker decoded both", 60_000, async () => (await admin.query(`select 1 from pg_replication_slots where database = '${name}' and confirmed_flush_lsn >= '${end}'`)).length > 0);
      const first = await sql.watch<{ id: number }>("select id from held where v <> '' order by id", [], { key: (r) => r.id });
      assert.deepEqual(first.data, [{ id: 2 }]);
      // Let go by a cancel, which keeps the commit: a reload would rerun every query.
      await admin.query(`select pg_cancel_backend(pid) from pg_stat_activity where datname = '${name}' and wait_event = 'SyncRep'`);
      await inserting;
      await first.sync();
      assert.deepEqual(first.data, [{ id: 1 }, { id: 2 }]);
      await first.close();
    } finally {
      await admin.query("alter system reset synchronous_standby_names");
      await admin.query("select pg_reload_conf()");
      await admin.query(`select pg_cancel_backend(pid) from pg_stat_activity where datname = '${name}' and wait_event = 'SyncRep'`).catch(() => {});
      await warm.close().catch(() => {});
      await sql.end().catch(() => {});
      await held.end().catch(() => {});
      await other.end().catch(() => {});
      await admin.query(`drop database if exists ${name} with (force)`);
    }
  });

  // A first run registers its read set before its query has a place on the delta path. A commit decoded by then that the run does not show is reported at that registration, and the worker holds no change of it: only a run answers it. With that unsaid, the query's next turn applied the later commit's change alone and named both commits, and the held commit's row stayed as the first run saw it. A new subscription under writes meets this in the moment between a commit's flush and its showing, and wherever a batch's probes decode commits made after its snapshot.
  test("a commit a first run does not show is answered by a run, though a later commit's change is at hand for the delta path", { timeout: 120_000 }, async () => {
    const { name, sql } = await fresh();
    // Past probation, whose run answers every change, and with no check to mend the result.
    for (const setting of ["kyber.delta_probation = 0", "kyber.delta_check_seconds = 0", "kyber.delta_scrub_share = 0"]) await admin.query(`alter database ${name} set ${setting}`);
    await sql.query("create table quiet (id int primary key)");
    // A worker, with its slot, decoding before anything is held.
    const warm = await sql.watch<{ id: number }>("select id from quiet order by id", []);
    const held = client(at(name), { max: 1 });
    const others = client(at(name), { max: 1 });
    const server = async () => JSON.parse(((await sql.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s) as { deltas: number };
    try {
      await admin.query("alter system set synchronous_standby_names = 'nobody'");
      await admin.query("select pg_reload_conf()");
      await sleep(300);
      const holding = held.query("update t set v = 1 where id = 1").then(() => {});
      await until("the commit waits for the standby", 10_000, async () => (await admin.query(`select 1 from pg_stat_activity where datname = '${name}' and wait_event = 'SyncRep'`)).length > 0);
      // A commit after it that does not wait: once it reaches its query, the worker has decoded the held one.
      await others.query("set synchronous_commit = local");
      await others.query("insert into quiet values (1)");
      await until("the worker decoded past the held commit", 10_000, async () => warm.data.length === 1);
      const text = "select id, v from t where id <= 2 order by id";
      const first = await sql.watch<{ id: number; v: number }>(text, []);
      assert.deepEqual(first.data, [
        { id: 1, v: 0 },
        { id: 2, v: 0 },
      ]);
      // A commit to another row, which shows: its change is at hand, and the query's turn comes while the held commit still waits.
      await others.query("update t set v = 2 where id = 2");
      await until("the later commit reached the query", 10_000, async () => first.data[1]?.v === 2);
      // Let go by a cancel, which keeps the commit: a reload would rerun every query.
      await admin.query(`select pg_cancel_backend(pid) from pg_stat_activity where datname = '${name}' and wait_event = 'SyncRep'`);
      await holding;
      await first.sync();
      assert.deepEqual(first.data, [
        { id: 1, v: 1 },
        { id: 2, v: 2 },
      ]);
      // With nothing left that its last run does not show, its next change is applied on the path.
      const { deltas } = await server();
      await others.query("update t set v = 3 where id = 2");
      await first.sync();
      assert.deepEqual(first.data, await sql.query(text));
      assert.equal((await server()).deltas, deltas + 1, "the statement takes changes on the delta path");
      await first.close();
    } finally {
      await admin.query("alter system reset synchronous_standby_names");
      await admin.query("select pg_reload_conf()");
      await admin.query(`select pg_cancel_backend(pid) from pg_stat_activity where datname = '${name}' and wait_event = 'SyncRep'`).catch(() => {});
      await warm.close().catch(() => {});
      await sql.end().catch(() => {});
      await held.end().catch(() => {});
      await others.end().catch(() => {});
      await admin.query(`drop database if exists ${name} with (force)`);
    }
  });

  // The cost rule weighs a query's turn when its batch begins, and a turn whose commit is not visible yet waits for a later batch: decoded at its flush, as a commit a synchronous standby holds back is, and as any commit can be in the moment before it is visible, which a worker that looks for commits on its own (without the preload) meets. Counted again in each batch it waits through, the turn would move the sixteenth on, and the probe that measures again would not come for sixteen more.
  test("a turn the cost rule weighed counts once while its commit waits for a synchronous standby: the sixteenth change is still probed", { timeout: 120_000 }, async () => {
    const { name, sql } = await fresh();
    for (const setting of ["kyber.delta_check_seconds = 0", "kyber.delta_scrub_share = 0", "synchronous_commit = local"]) await admin.query(`alter database ${name} set ${setting}`);
    await admin.query("alter system set synchronous_standby_names = 'nobody'");
    await admin.query("select pg_reload_conf()");
    const db = open(name);
    const held = client(at(name), { max: 1 });
    try {
      // A window of three rows whose driving row has 5000 partners: a run reads three of them, a probe for that row all 5000. Its changes leave the rows as they were, since a statement whose every change replaces its whole result rests off the path.
      await db.query("create table items (id int primary key, title text not null)");
      await db.query("create table tags (item int not null, name text not null)");
      await db.query("create index on tags (item, name)");
      await db.query("insert into items select g, 'i' || g from generate_series(1, 100) g");
      await db.query("insert into tags select 1, 'n' || lpad(g::text, 5, '0') from generate_series(1, 5000) g");
      await db.query("insert into tags select g, 'n' from generate_series(2, 100) g");
      await db.query("analyze items, tags");
      const text = "select i.id, t.name from items i join tags t on t.item = i.id order by i.id, t.name limit 3";
      const live = await db.watch(text, []);
      // A change to tags (which has no replica identity) runs: the first prepares the kept plan, the second records a warm run_cost without planning the probe yet.
      await db.query("update tags set name = name where item = 2");
      await live.sync();
      await db.query("update tags set name = name where item = 2");
      await live.sync();
      const server = async () => JSON.parse(((await db.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s) as { deltas: number; reruns: number; delta_breaks: number };
      // Each change's turn, by what the worker counted: a probe (P), a run the rule chose (B), another run (R).
      let seen = await server();
      let turns = "";
      const turn = async () => {
        await live.sync();
        const now = await server();
        turns += now.deltas > seen.deltas ? "P" : now.delta_breaks > seen.delta_breaks ? "B" : "R";
        seen = now;
      };
      while (!/PPPPB{15}$/.test(turns) && turns.length < 40) {
        await db.query("update items set title = title || 'x' where id = 1");
        await turn();
      }
      assert.match(turns, /^PPPPB{15}$/, "three probes measured, then fifteen changes run");
      // The sixteenth change commits, and waits for the standby; other commits make the worker look meanwhile.
      await held.query("set synchronous_commit = on");
      const holding = held.query("update items set title = title || 'x' where id = 1").then(() => {});
      await until("the commit waits for the standby", 10_000, async () => (await admin.query(`select 1 from pg_stat_activity where datname = '${name}' and wait_event = 'SyncRep'`)).length > 0);
      for (let i = 0; i < 20; i++) {
        await db.query("update t set v = v + 1 where id = 1");
        await sleep(50);
      }
      // Let go by a cancel, which keeps the commit.
      await admin.query(`select pg_cancel_backend(pid) from pg_stat_activity where datname = '${name}' and wait_event = 'SyncRep'`);
      await holding;
      await turn();
      assert.equal(turns, `PPPPB${"B".repeat(14)}P`, "the sixteenth change is probed, so that what a probe costs is measured again");
      assert.deepEqual(live.data, await db.query(text));
      await live.close();
    } finally {
      await admin.query("alter system reset synchronous_standby_names");
      await admin.query("select pg_reload_conf()");
      await admin.query(`select pg_cancel_backend(pid) from pg_stat_activity where datname = '${name}' and wait_event = 'SyncRep'`).catch(() => {});
      await sql.end().catch(() => {});
      await db.end().catch(() => {});
      await held.end().catch(() => {});
      await admin.query(`drop database if exists ${name} with (force)`);
    }
  });

  test("CREATE DATABASE with TEMPLATE = DEFAULT", async () => {
    await admin.query("create database slot_default_template template = default");
    await admin.query("drop database slot_default_template");
  });

  test("CREATE DATABASE from a template whose worker has no subscription", async () => {
    const { name, sql } = await fresh();
    const live = await sql.watch<{ v: number }>("select v from t where id = 1", []);
    await live.close();
    await sql.end().catch(() => {});
    await admin.query(`create database ${name}_copy template ${name}`);
    assert.equal(await slot(`${name}_copy`), undefined);
    await admin.query(`drop database ${name}_copy`);
    await admin.query(`drop database ${name}`);
  });

  test("a server stopped with a live query keeps no slot, without kyber or wal_level = logical too, and the client comes back after a restart", { timeout: 120_000 }, async () => {
    const { name, sql } = await fresh();
    const live = await sql.watch<{ v: number }>("select v from t where id = 5", []);
    assert.equal((await slot(name))?.active, true);
    const slots = () => readdirSync(join(dir, "pg_replslot"));
    const conf = join(dir, "postgresql.conf");
    const settings = readFileSync(conf, "utf8");
    await admin.end().catch(() => {});
    const resume = readNothing();
    pg(["-m", "fast", "stop"]);
    try {
      assert.deepEqual(slots(), [], "nothing is left on disk by a clean stop");
      // What a host does: take the preload out, and wal_level down, and start.
      appendFileSync(conf, "shared_preload_libraries = ''\nwal_level = replica\n");
      pg(["start"]);
      const bare = client(at("postgres"), { max: 1 });
      assert.deepEqual(await bare.query("select slot_name from pg_replication_slots"), []);
      await bare.end();
      pg(["-m", "fast", "stop"]);
    } finally {
      writeFileSync(conf, settings);
    }
    pg(["start"]);
    resume();
    admin = client(at("postgres"), { max: 2 });
    await sql.query("update t set v = 9 where id = 5").catch(() => sql.query("update t set v = 9 where id = 5"));
    await until("the query read again", 20_000, async () => live.data[0]?.v === 9);
    await live.close();
    await sql.end();
    await until("no slot a minute after the last subscription", 90_000, async () => (await slot(name)) === undefined);
    await admin.query(`drop database ${name} with (force)`);
  });

  test("a client whose server restarts without the preload comes back, its live query running without it", { timeout: 120_000 }, async () => {
    const { name, sql } = await fresh();
    const errors: unknown[] = [];
    const live = await sql.watch<{ v: number }>("select v from t where id = 5", [], { onError: (e) => errors.push(e) });
    const conf = join(dir, "postgresql.conf");
    const settings = readFileSync(conf, "utf8");
    await admin.end().catch(() => {});
    pg(["-m", "fast", "stop"]);
    try {
      appendFileSync(conf, "shared_preload_libraries = ''\n");
      pg(["start"]);
      // A connection the restart ended fails its statement once, as any statement's would.
      await sql.query("update t set v = 11 where id = 5").catch(() => sql.query("update t set v = 11 where id = 5"));
      await until("the query read again", 30_000, async () => live.data[0]?.v === 11);
      assert.equal(live.status, "live");
      assert.deepEqual(errors, []);
      const [row] = (await sql.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }];
      assert.equal(JSON.parse(row.s).preloaded, false);
      await live.close();
      pg(["-m", "fast", "stop"]);
    } finally {
      writeFileSync(conf, settings);
    }
    pg(["start"]);
    admin = client(at("postgres"), { max: 2 });
    await sql.end();
    await until("no slot once the server is back", 30_000, async () => (await slot(name)) === undefined);
    await admin.query(`drop database ${name} with (force)`);
  });

  test("a crash leaves no slot, with or without kyber on the next start, and the client comes back", { timeout: 90_000 }, async () => {
    const { name, sql } = await fresh();
    const live = await sql.watch<{ v: number }>("select v from t where id = 6", []);
    const conf = join(dir, "postgresql.conf");
    const settings = readFileSync(conf, "utf8");
    await admin.end().catch(() => {});
    const resume = readNothing();
    pg(["-m", "immediate", "stop"]);
    try {
      assert.ok(readdirSync(join(dir, "pg_replslot")).length > 0, "a crash leaves the slot's directory");
      appendFileSync(conf, "shared_preload_libraries = ''\nwal_level = replica\n");
      pg(["start"]);
      const bare = client(at("postgres"), { max: 1 });
      assert.deepEqual(await bare.query("select slot_name from pg_replication_slots"), [], "and the start removes it");
      await bare.end();
      pg(["-m", "fast", "stop"]);
    } finally {
      writeFileSync(conf, settings);
    }
    pg(["start"]);
    resume();
    admin = client(at("postgres"), { max: 2 });
    await until("the update reached it", 30_000, async () => {
      await sql.query("update t set v = v + 1 where id = 6").catch(() => {});
      await sleep(200);
      return (live.data[0]?.v ?? 0) > 0;
    });
    await live.close();
    await sql.end().catch(() => {});
    await admin.query(`drop database ${name} with (force)`);
  });

  test("a copy of a cluster stopped with a live query, or crashed with one, starts with no slot and no worker, and its own first subscribe makes its own", { timeout: 90_000 }, async () => {
    const { name, sql } = await fresh();
    const live = await sql.watch<{ v: number }>("select v from t where id = 7", []);
    for (const mode of ["fast", "immediate"]) {
      await admin.end().catch(() => {});
      pg(["-m", mode, "stop"]);
      const copyDir = `${dir}-copy`;
      const copyPort = await freePort(port + 1);
      rmSync(copyDir, { recursive: true, force: true });
      cpSync(dir, copyDir, { recursive: true });
      rmSync(join(copyDir, "postmaster.pid"), { force: true });
      pg(["start"]);
      admin = client(at("postgres"), { max: 2 });
      const on = (db: string) => `postgres://postgres@127.0.0.1:${copyPort}/${db}`;
      const copy = client(on("postgres"), { max: 1 });
      try {
        pgOn(copyDir, copyPort, ["start"]);
        assert.deepEqual(await copy.query("select slot_name from pg_replication_slots"), [], "nothing holds the copy's WAL or catalog_xmin");
        assert.equal((await copy.query("select 1 from pg_stat_activity where backend_type = 'kyber worker'")).length, 0, "nothing on disk starts a worker in a copy");
        const there = client(on(name), { max: 2 });
        const copied = await there.watch<{ v: number }>("select v from t where id = 7", []);
        assert.equal((await copy.query("select 1 from pg_replication_slots")).length, 1, "its own slot");
        const v = copied.data[0]!.v + 1;
        await there.query(`update t set v = ${v} where id = 7`);
        await copied.sync();
        assert.deepEqual(copied.data, [{ v }]);
        await copied.close();
        await there.end();
      } finally {
        await copy.end().catch(() => {});
        pgOn(copyDir, copyPort, ["-m", "immediate", "stop"], true);
        rmSync(copyDir, { recursive: true, force: true });
        rmSync(`${copyDir}.log`, { force: true });
      }
    }
    await until("the original goes on", 20_000, async () => {
      await sql.query("update t set v = 100 where id = 7").catch(() => {});
      await sleep(200);
      return live.data[0]?.v === 100;
    });
    await live.close();
    await sql.end();
    await admin.query(`drop database ${name} with (force)`);
  });

  /**
   * Starts a database's worker with `during` committed while its slot's snapshot builder is in BUILDING_SNAPSHOT, and `straddle` written after that and left open at the consistent point. A slot in the server that already decodes would leave saved snapshots a new one starts from, so none does. Returns its first live query, and the function that commits what was left open.
   */
  const throughTheWindow = async (name: string, sql: Postgres, during: string[], straddle: string): Promise<{ first: LiveQuery<{ id: number }[]>; commit: () => Promise<void>; more: (text: string) => Promise<unknown> }> => {
    // Autovacuum's ANALYZE is a catalog commit, the one thing that ends the builder's use of its snapshot.
    await admin.query("alter system set autovacuum = off");
    await admin.query("select pg_reload_conf()");
    await until("no autovacuum worker is left", 20_000, async () => (await admin.query("select 1 from pg_stat_activity where backend_type = 'autovacuum worker'")).length === 0);
    await admin.query("select pg_terminate_backend(pid) from pg_stat_activity where backend_type = 'kyber worker'");
    await until("no slot is left", 20_000, async () => (await admin.query("select 1 from pg_replication_slots")).length === 0);
    const session = async (): Promise<{ query: (text: string) => Promise<unknown>; commit: () => Promise<void> }> => {
      let release!: () => void;
      const released = new Promise<void>((r) => (release = r));
      let done!: Promise<void>;
      const tx = await new Promise<{ query: (text: string) => Promise<unknown> }>((resolve, reject) => {
        done = open(name, 1)
          .transaction(async (t) => {
            resolve(t);
            await released;
          })
          .then(() => {}, reject);
      });
      return {
        query: (text) => tx.query(text) as Promise<unknown>,
        commit: () => {
          release();
          return done;
        },
      };
    };
    const xid = async (s: Awaited<ReturnType<typeof session>>) => ((await s.query("select pg_current_xact_id()::text as x")) as { x: string }[])[0]!.x;
    const waitsOn = (x: string) =>
      until(`the worker waits on ${x}`, 20_000, async () => (await admin.query(`select 1 from pg_locks l join pg_stat_activity s using (pid) where s.backend_type = 'kyber worker' and not l.granted and l.locktype = 'transactionid' and l.transactionid::text = '${x}'`)).length === 1);
    const a = await session();
    const held = await xid(a);
    const started = sql.watch<{ id: number }>("select id from started order by id", []);
    await waitsOn(held);
    const b = await session();
    const second = await xid(b);
    for (const statement of during) await sql.query(statement);
    await a.commit();
    await waitsOn(second);
    const c = await session();
    await c.query(straddle);
    await b.commit();
    const first = await started;
    await first.sync();
    return { first, commit: () => c.commit(), more: (text) => c.query(text) };
  };

  test("a column added while the slot is built is there for every query after, and every write reaches them", { timeout: 90_000 }, async () => {
    const { name, sql } = await fresh();
    await sql.query("create table started (id int primary key)");
    await sql.query("create table w (id int primary key, a text)");
    await sql.query("insert into w values (0, 'seed')");
    const { first, commit } = await throughTheWindow(name, sql, ["alter table w add column b int"], "insert into w values (1, 'open at the consistent point', 2)");
    await commit();
    await sql.query("insert into w values (2, 'after it', 3)");
    await first.sync();
    const star = await sql.watch<Record<string, unknown>>("select * from w order by id", []);
    assert.deepEqual(star.data[0], { id: 0, a: "seed", b: null }, "the catalog as it is, not as decoding read it");
    const named = await sql.watch<{ id: number; b: number | null }>("select id, b from w where b = 4 order by id", []);
    assert.deepEqual(named.data, []);
    await sql.query("insert into w values (3, 'and after', 4)");
    await star.sync();
    await named.sync();
    assert.equal(star.data.length, 4);
    assert.deepEqual(star.data[3], { id: 3, a: "and after", b: 4 });
    assert.deepEqual(named.data, [{ id: 3, b: 4 }]);
    for (const live of [star, named, first]) await live.close();
    await sql.end();
    await admin.query(`drop database ${name} with (force)`);
  });

  test("a transaction open at the consistent point has a query on the delta path run, with what it holds of another's, and what follows takes deltas on the catalog as it is", { timeout: 90_000 }, async () => {
    const { name, sql } = await fresh();
    await sql.query("create table started (id int primary key)");
    const { first, commit } = await throughTheWindow(name, sql, ["alter table t add column b int"], "update t set v = 1 where id = 2");
    let live: LiveQuery<{ id: number; v: number; b: number | null }[]> | undefined;
    let committed = false;
    try {
      const server = async () => JSON.parse(((await sql.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0]!.s) as { reruns: number; deltas: number; delta_queries: number };
      const text = "select id, v, b from t where id <= 3 order by id";
      const onPath = (await server()).delta_queries;
      live = await sql.watch<{ id: number; v: number; b: number | null }>(text, []);
      // A result is delivered before the worker publishes its counts.
      await live.sync();
      assert.equal((await server()).delta_queries, onPath + 1, "the query takes the path");
      const fresh_ = () => sql.query<{ id: number; v: number; b: number | null }>(text);
      const before = await server();
      // Decoded together or not, the commit that cannot be read truly leaves nothing of the other's for a delta to apply on its own.
      committed = true;
      await Promise.all([sql.query("update t set v = 5 where id = 1"), commit()]);
      await live.sync();
      await first.sync();
      const after = await server();
      assert.deepEqual(live.data, await fresh_());
      assert.deepEqual(live.data.map((r) => r.v), [5, 1, 0]);
      assert.ok(after.reruns - before.reruns >= 2, `the query and the one that reads nothing it wrote: ${after.reruns - before.reruns} reruns`);
      assert.equal(live.repairCount, 0);
      // No catalog commit since, so the builder hands out the same snapshot, and a replay reads the column through what it mends. A cached plan's first use after the window may cost a run, so it writes until one takes.
      let took = false;
      for (let i = 0; i < 5 && !took; i++) {
        const a = await server();
        await sql.query(`update t set b = ${10 + i} where id = 3`);
        await live.sync();
        const b = await server();
        took = b.deltas > a.deltas;
        assert.deepEqual(live.data, await fresh_());
        assert.equal(live.data[2]!.b, 10 + i);
      }
      assert.ok(took, "a change decoded after the consistent point goes down the delta path");
      assert.equal(live.repairCount, 0);
    } finally {
      if (!committed) await commit().catch(() => {});
      for (const l of [live, first]) if (l) await l.close().catch(() => {});
      await sql.end();
      await admin.query(`drop database ${name} with (force)`);
    }
  });

  test("a transaction open at the consistent point and streamed after it reaches every query at its commit", { timeout: 90_000 }, async () => {
    const { name, sql } = await fresh();
    await sql.query("create table started (id int primary key)");
    await sql.query("create table nk (id int, a text)");
    await sql.query("create table big (id int, a text)");
    await sql.query("create table other (id int primary key)");
    await admin.query("alter system set logical_decoding_work_mem = '64kB'");
    await admin.query("select pg_reload_conf()");
    try {
      const { first, commit, more } = await throughTheWindow(name, sql, ["truncate nk", "insert into nk values (1, 'stays'), (2, 'open at the consistent point')"], "delete from nk where id = 2");
      const live = await sql.watch<{ id: number }>("select id from nk order by id", []);
      const elsewhere = await sql.watch<{ id: number }>("select id from other order by id", []);
      const streamed = async () => Number(((await admin.query<{ n: string }>("select coalesce(sum(stream_txns), 0)::text as n from pg_stat_replication_slots")) as [{ n: string }])[0].n);
      const had = await streamed();
      await more("insert into big select g, repeat('x', 200) from generate_series(1, 5000) g");
      await until("the transaction is streamed", 30_000, async () => (await streamed()) > had);
      // Only its commit counts: nothing it has written shows yet.
      await live.sync();
      assert.deepEqual(live.data.map((r) => r.id), [1, 2]);
      // Registered after its last block, this one hears of it only through the transaction's record of what it reached.
      const late = await sql.watch<{ id: number }>("select count(*)::int as id from big", []);
      assert.deepEqual(late.data, [{ id: 0 }]);
      const reran = async () => (JSON.parse(((await sql.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0]!.s) as { reruns: number }).reruns;
      const before = await reran();
      await commit();
      for (const l of [live, elsewhere, late]) await l.sync();
      assert.deepEqual(live.data.map((r) => r.id), [1]);
      assert.deepEqual(late.data, [{ id: 5000 }]);
      assert.ok((await reran()) - before >= 4, "each query runs, the one that reads nothing it wrote too");
      await sql.query("delete from nk where id = 1");
      await live.sync();
      assert.deepEqual(live.data, [], "no catalog commit since, and the change still counts");
      for (const l of [live, elsewhere, late, first]) await l.close();
    } finally {
      await admin.query("alter system reset logical_decoding_work_mem");
      await admin.query("select pg_reload_conf()");
    }
    await sql.end();
    await admin.query(`drop database ${name} with (force)`);
  });

  test("a DELETE with no tuple logged, on a table rewritten while the slot is built, reaches its query, and so does one open at the consistent point", { timeout: 90_000 }, async () => {
    const { name, sql } = await fresh();
    await sql.query("create table started (id int primary key)");
    await sql.query("create table nk (id int, a text)");
    const { first, commit } = await throughTheWindow(name, sql, ["truncate nk", "insert into nk values (1, 'stays'), (2, 'open at the consistent point'), (3, 'after it')"], "delete from nk where id = 2");
    const live = await sql.watch<{ id: number }>("select id from nk order by id", []);
    assert.deepEqual(live.data.map((r) => r.id), [1, 2, 3]);
    await commit();
    await live.sync();
    assert.deepEqual(live.data.map((r) => r.id), [1, 3]);
    await sql.query("delete from nk where id = 3");
    await live.sync();
    assert.deepEqual(live.data.map((r) => r.id), [1], "no catalog commit since, and the change still counts");
    for (const l of [live, first]) await l.close();
    await sql.end();
    await admin.query("alter system reset autovacuum");
    await admin.query("select pg_reload_conf()");
    await admin.query(`drop database ${name} with (force)`);
  });

  test("a row decoded from before a column was retyped, after a rerun already took in the retype", { timeout: 60_000 }, async () => {
    const { name, sql } = await fresh();
    // A rerun gives up on a lock and on its run by default, and this one has to stay blocked.
    await admin.query("alter system set kyber.rerun_lock_timeout = 0");
    await admin.query("alter system set kyber.rerun_timeout = 0");
    await admin.query("select pg_reload_conf()");
    await sleep(300);
    await sql.query("create table at_lock (id int primary key)");
    await sql.query("insert into at_lock values (1)");
    // Enough rows that the query reads by its index, so that each change is deformed to be matched.
    await sql.query("create table at_row (id int primary key, a int, c int, b text)");
    await sql.query("insert into at_row select g, g, 0, 'x' from generate_series(1, 2000) g");
    await sql.query("analyze at_row");
    const live = await sql.watch<{ c: number }>("select t.c from at_lock l, at_row t where t.id = 5 and l.id = 1", []);
    const pid = (await workerPid(name))!;
    const holder = client(at(name), { max: 1 });
    let unlock!: () => void;
    const unlocked = new Promise<void>((r) => (unlock = r));
    const held = holder.transaction(async (tx) => {
      await tx.query("lock at_lock in access exclusive mode");
      // The worker waits on the lock, in the middle of a rerun.
      await sql.query("update at_row set c = c + 1 where id = 5");
      await until("the worker waits on the lock", 10_000, async () => (await admin.query(`select 1 from pg_stat_activity where pid = ${pid} and wait_event_type = 'Lock'`)).length > 0);
      // Decoding has not reached this row yet when the rerun takes in the retype.
      await sql.query("update at_row set a = -4 where id = 6");
      await sql.query("alter table at_row alter column a type text using a::text");
      await unlocked;
    });
    await until("the retype committed", 10_000, async () => (await admin.query<{ t: string }>(`select 1 from pg_stat_activity where datname = '${name}' and query like 'alter table at_row%' and state = 'active'`)).length === 0);
    await sleep(200);
    unlock();
    await held;
    await holder.end();
    await live.sync({ timeout: 20_000 });
    assert.deepEqual(live.data, [{ c: 1 }]);
    assert.equal(await workerPid(name), pid, "the worker read the old row with the layout it had");
    await live.close();
    await admin.query("alter system reset kyber.rerun_lock_timeout");
    await admin.query("alter system reset kyber.rerun_timeout");
    await admin.query("select pg_reload_conf()");
    await sql.end();
    await admin.query(`drop database ${name} with (force)`);
  });

  test("Postgres 19 at wal_level = replica: the first slot switches logical WAL on with no restart, the last slot's end switches it off", { timeout: 180_000 }, async () => {
    if (version < 19) return;
    const effective = async () => (await admin.query<{ effective_wal_level: string }>("show effective_wal_level"))[0]!.effective_wal_level;
    // The slots of the tests before are gone, and the checkpointer switches logical WAL off lazily.
    await until("no slot is left", 120_000, async () => (await admin.query("select 1 from pg_replication_slots")).length === 0);
    await admin.query("checkpoint");
    await until("logical WAL off before the test", 30_000, async () => (await effective()) === "replica");
    const { name, sql } = await fresh();
    const live = await sql.watch<{ v: number }>("select v from t where id = 1", []);
    assert.equal(await effective(), "logical");
    await sql.query("update t set v = 1 where id = 1");
    await live.sync();
    assert.deepEqual(live.data, [{ v: 1 }]);
    await live.close();
    await until("the worker ended and dropped its slot", 90_000, async () => (await slot(name)) === undefined);
    await admin.query("checkpoint");
    await until("logical WAL off", 30_000, async () => (await effective()) === "replica");
    await sql.end();
    await admin.query(`drop database ${name}`);
  });

  test("on the commit ring, a commit a synchronous standby holds back reaches a rerun and a first run once it is visible, with no slot, and holds back no other database", { timeout: 120_000 }, async (t) => {
    if (!ring) return t.skip(process.env.KYBER_CORE_PG ? "the test server is not the patched Postgres KYBER_CORE_PG names" : "KYBER_CORE_PG is not set");
    const { name, sql } = await fresh();
    // This database's worker reads the commit ring, as the patched Postgres's does by default.
    await admin.query(`alter database ${name} set kyber.core_mode = 'auto'`);
    await sql.query("create table held (id int primary key, v text not null)");
    await sql.query("insert into held values (2, 'two')");
    await sql.query("create table busy (id int)");
    // An aggregate, so that a run answers each commit.
    const rerun = await sql.watch<{ vs: string }>("select string_agg(id || ' ' || v, ', ' order by id) as vs from held", []);
    const held = client(at(name), { max: 1 });
    const others = client(at(name), { max: 1 });
    // Another database on the ring, with a live query of its own.
    const elsewhere = await fresh();
    await admin.query(`alter database ${elsewhere.name} set kyber.core_mode = 'auto'`);
    const there = await elsewhere.sql.watch<{ v: number }>("select v from t where id = 1", []);
    const local = client(at(elsewhere.name), { max: 1 });
    try {
      for (const db of [sql, elsewhere.sql]) assert.equal((JSON.parse((await db.query<{ s: string }>("select kyber.server()::text as s"))[0]!.s) as { gear: number }).gear, 2);
      await admin.query("alter system set synchronous_standby_names = 'nobody'");
      await admin.query("select pg_reload_conf()");
      await sleep(300);
      const inserting = held.query("insert into held values (1, 'held back')").then(() => {});
      await until("the commit waits for the standby", 10_000, async () => (await admin.query(`select 1 from pg_stat_activity where datname = '${name}' and wait_event = 'SyncRep'`)).length > 0);
      // The other database's worker reads past it: its frame is no other database's, and it changes no catalog.
      await local.query("set synchronous_commit = local");
      await local.query("update t set v = 1 where id = 1");
      await there.sync({ timeout: 10_000 });
      assert.deepEqual(there.data, [{ v: 1 }], "the other database's live query took its commit");
      // Commits after it that do not wait: the held one's frame is not in the ring until it is visible, and these go by it.
      await others.query("set synchronous_commit = local");
      await others.query("do $$ begin for i in 1..200 loop insert into busy values (i); commit; end loop; end $$");
      await others.query("update held set v = 'two, after' where id = 2");
      await until("the update reached the rerun", 30_000, async () => rerun.data[0]?.vs === "2 two, after");
      const first = await sql.watch<{ id: number }>("select id from held where v <> '' order by id", [], { key: (r) => r.id });
      assert.deepEqual(first.data, [{ id: 2 }]);
      assert.equal(await slot(name), undefined, "the ring's worker holds no slot");
      // Let go by a cancel, which keeps the commit.
      await admin.query(`select pg_cancel_backend(pid) from pg_stat_activity where datname = '${name}' and wait_event = 'SyncRep'`);
      await inserting;
      await rerun.sync();
      await first.sync();
      assert.deepEqual({ rerun: rerun.data, first: first.data }, { rerun: [{ vs: "1 held back, 2 two, after" }], first: [{ id: 1 }, { id: 2 }] });
      await first.close();
    } finally {
      await admin.query("alter system reset synchronous_standby_names");
      await admin.query("select pg_reload_conf()");
      await admin.query(`select pg_cancel_backend(pid) from pg_stat_activity where datname = '${name}' and wait_event = 'SyncRep'`).catch(() => {});
      await rerun.close().catch(() => {});
      await there.close().catch(() => {});
      await sql.end().catch(() => {});
      await elsewhere.sql.end().catch(() => {});
      await held.end().catch(() => {});
      await others.end().catch(() => {});
      await local.end().catch(() => {});
      await admin.query(`drop database if exists ${name} with (force)`);
      await admin.query(`drop database if exists ${elsewhere.name} with (force)`);
    }
  });
});
