// The worker's logical slot, on a server of the test's own with default settings but for the preload
// (and wal_level = logical before Postgres 19): restarts, crashes, invalidation and the settings they
// change would reach every other test on a shared server. Its binaries are those of the test server,
// and its port free from the test server's plus 60.
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { appendFileSync, cpSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { after, before, describe, test } from "node:test";
import { Postgres, type LiveWait } from "../src/index.ts";
import { freePort, liveSkip, Reader } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skipped = await liveSkip(url);
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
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
    const [row] = (await test.query<{ bindir: string; v: number }>("select (select setting from pg_config where name = 'BINDIR') as bindir, current_setting('server_version_num')::int / 10000 as v")) as [{ bindir: string; v: number }];
    await test.end();
    bin = row.bindir;
    version = row.v;
    // Clear of the ports the test file that makes its own servers starts from.
    port = await freePort(Number(new URL(url!).port) + 60);
    dir = `/tmp/kyber-slot-${port}`;
    pg(["-m", "immediate", "stop"], true);
    rmSync(dir, { recursive: true, force: true });
    execFileSync(join(bin, "initdb"), ["-D", dir, "-U", "postgres", "--auth=trust", "-E", "UTF8", "--locale=C"], { stdio: "ignore", env: { ...process.env, LANG: "en_US.UTF-8" } });
    appendFileSync(join(dir, "postgresql.conf"), `shared_preload_libraries = 'kyber'\n${version < 19 ? "wal_level = logical\n" : ""}`);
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

  test("a worker that restarts resumes its slot, with no wait on a transaction open now, and misses no commit", async () => {
    const { name, sql } = await fresh();
    const live = await sql.watch<{ v: number }>("select v from t where id = 1", []);
    const writer = client(at(name), { max: 1 });
    const before = (await slot(name))!;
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
    await until("a new worker has its slot", 10_000, async () => {
      const [{ s }] = (await sql.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }];
      const server = JSON.parse(s);
      return server.worker !== 0 && server.worker !== pid && server.waiting === undefined && (await slot(name))?.active === true;
    });
    assert.ok((await slot(name))!.restart_lsn! >= before.restart_lsn!, "the same slot, resumed");
    await live.sync({ timeout: 5000 });
    assert.deepEqual(live.data, [{ v: 0 }]);
    commit();
    await open;
    await live.sync();
    assert.deepEqual(live.data, [{ v: 5 }]);
    await live.close();
    await writer.end();
    await sql.end();
    await admin.query(`drop database ${name} with (force)`);
  });

  test("a resumed slot misses no commit that is behind its position but not yet visible", async () => {
    const { name, sql } = await fresh();
    const live = await sql.watch<{ v: number }>("select v from t where id = 2", []);
    const writer = client(at(name), { max: 1 });
    const closing: (() => Promise<unknown>)[] = [];
    try {
      // A commit in the WAL that no snapshot shows, for as long as a synchronous standby does not answer.
      await admin.query("alter system set synchronous_standby_names = 'nobody'");
      await admin.query("select pg_reload_conf()");
      // The setting reaches backends through the checkpointer: writes to another row until one waits.
      const probe = client(at(name), { max: 1 });
      void (async () => {
        for (;;) await probe.query("update t set v = v + 1 where id = 99");
      })().catch(() => {});
      await until("a commit waits for the standby", 10_000, async () => (await admin.query(`select 1 from pg_stat_activity where datname = '${name}' and wait_event = 'SyncRep'`)).length > 0);
      const writing = writer.query("update t set v = 7 where id = 2").then(() => {});
      await until("this commit does too", 5000, async () => (await admin.query(`select 1 from pg_stat_activity where datname = '${name}' and wait_event = 'SyncRep'`)).length > 1);
      closing.push(() => probe.end());
      // The worker confirms past it, and a new one resumes from there.
      await until("the worker confirmed past the commit", 5000, async () => {
        const [row] = (await admin.query<{ ok: boolean }>(`select confirmed_flush_lsn >= pg_current_wal_flush_lsn() as ok from pg_replication_slots where database = '${name}'`)) as [{ ok: boolean }];
        return row.ok;
      });
      const pid = (await workerPid(name))!;
      await admin.query(`select pg_terminate_backend(${pid})`);
      await until("the query ran again under a new worker", 10_000, async () => {
        const [{ s }] = (await sql.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }];
        const server = JSON.parse(s);
        return server.worker !== 0 && server.worker !== pid && server.reruns > 0;
      });
      assert.deepEqual(live.data, [{ v: 0 }]);
      await admin.query("alter system reset synchronous_standby_names");
      await admin.query("select pg_reload_conf()");
      await writing;
      await live.sync();
      assert.deepEqual(live.data, [{ v: 7 }]);
    } finally {
      await admin.query("alter system reset synchronous_standby_names");
      await admin.query("select pg_reload_conf()");
      await live.close();
      await writer.end();
      await sql.end();
      for (const close of closing) await close().catch(() => {});
    }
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

  test("DROP DATABASE, promptly, with its worker running, with no subscription, waiting for its slot, and with its slot kept and nobody there", async () => {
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
    // Its slot kept, no worker.
    {
      const { name, sql } = await fresh();
      const keep = open(name);
      await keep.watch<{ v: number }>("select v from t where id = 1", []);
      const pid = (await workerPid(name))!;
      await keep.end().catch(() => {});
      await admin.query(`select pg_terminate_backend(${pid})`);
      await until("the worker ended", 5000, async () => (await workerPid(name)) === undefined);
      assert.equal((await slot(name))?.active, false);
      await drops(name, sql);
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
      await warm.close();
    }
    await sql.end();
    await ddl.end();
    await admin.query(`drop database ${name} with (force)`);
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

  test("a server restart: the slot is kept for the clients that come back, with no wait on a transaction open by then; with none back, it goes", { timeout: 300_000 }, async () => {
    const { name, sql } = await fresh();
    const live = await sql.watch<{ v: number }>("select v from t where id = 5", []);
    const reader = new Reader(live);
    await reader.next();
    assert.equal((await slot(name))?.active, true);
    await admin.end().catch(() => {});
    pg(["-m", "fast", "restart"]);
    admin = client(at("postgres"), { max: 2 });
    assert.equal((await slot(name))?.active === undefined, false, "the slot outlived the restart");
    const release = await holdOpen();
    try {
      await sql.query("update t set v = 9 where id = 5");
      // The driver reconnects, sees a new epoch, and reads again while the transaction stays open.
      await until("the query read again", 20_000, async () => live.data[0]?.v === 9);
      await live.close();
    } finally {
      await release();
      await sql.end().catch(() => {});
    }
    await until("the worker dropped it, a minute after the last subscription", 90_000, async () => (await slot(name)) === undefined);

    // Again, and this time no client comes back: no worker starts, and the first transaction a minute on drops it.
    const second = await fresh();
    await second.sql.watch<{ v: number }>("select v from t where id = 5", []);
    await admin.end().catch(() => {});
    pg(["-m", "fast", "restart"]);
    await second.sql.end().catch(() => {});
    admin = client(at("postgres"), { max: 2 });
    assert.notEqual(await slot(second.name), undefined, "the slot waits for its clients");
    await until("the first transaction after the minute dropped it", 90_000, async () => (await slot(second.name)) === undefined);
    assert.equal(await workerPid(second.name), undefined, "and it took no worker");
    await admin.query(`drop database ${name}`);
    await admin.query(`drop database ${second.name}`);
  });

  test("a crash: the worker killed, the server restarts, and the slot resumes for the client that comes back", { timeout: 60_000 }, async () => {
    const { name, sql } = await fresh();
    const live = await sql.watch<{ v: number }>("select v from t where id = 6", []);
    const pid = (await workerPid(name))!;
    await admin.end().catch(() => {});
    process.kill(pid, "SIGKILL");
    await until("the server is back", 20_000, async () => {
      try {
        const probe = client(at("postgres"), { max: 1 });
        await probe.query("select 1");
        await probe.end();
        return true;
      } catch {
        return false;
      }
    });
    admin = client(at("postgres"), { max: 2 });
    assert.notEqual(await slot(name), undefined, "the slot outlived the crash");
    const release = await holdOpen();
    try {
      await until("the update reached it", 30_000, async () => {
        await sql.query("update t set v = v + 1 where id = 6").catch(() => {});
        await sleep(200);
        return (live.data[0]?.v ?? 0) > 0;
      });
      await live.close();
    } finally {
      await release();
      await sql.end().catch(() => {});
    }
    await admin.query(`drop database ${name} with (force)`);
  });

  test("a slot whose last resume never finished its first decoding is replaced, not resumed: a commit that crashes a worker must not crash every next one", { timeout: 60_000 }, async () => {
    const { name, sql } = await fresh();
    const keep = open(name);
    await keep.watch<{ v: number }>("select v from t where id = 9", []);
    const pid = (await workerPid(name))!;
    await keep.end().catch(() => {});
    await admin.query(`select pg_terminate_backend(${pid})`);
    await until("the worker ended, leaving its slot", 5000, async () => (await workerPid(name)) === undefined);
    const [{ slot_name, confirmed }] = (await admin.query<{ slot_name: string; confirmed: string }>(`select slot_name, confirmed_flush_lsn::text as confirmed from pg_replication_slots where database = '${name}' and not active`)) as [{ slot_name: string; confirmed: string }];
    // What a worker that crashes in its first decoding leaves: a note of the position it resumed from.
    writeFileSync(join(dir, "pg_replslot", slot_name, "kyber_resuming"), `${confirmed}\n`);
    const live = await sql.watch<{ v: number }>("select v from t where id = 9", []);
    assert.match(readFileSync(`${dir}.log`, "utf8"), new RegExp(`making a new slot: "${slot_name}"`));
    await sql.query("update t set v = 2 where id = 9");
    await live.sync();
    assert.deepEqual(live.data, [{ v: 2 }]);
    await live.close();
    await sql.end();
    await admin.query(`drop database ${name} with (force)`);
  });

  test("a copy of the stopped cluster: its first transaction drops the slot it inherited, no worker starts, and its own first subscribe makes its own", { timeout: 300_000 }, async () => {
    const { name, sql } = await fresh();
    const live = await sql.watch<{ v: number }>("select v from t where id = 7", []);
    const original = (await admin.query<{ slot_name: string }>(`select slot_name from pg_replication_slots where database = '${name}'`))[0]!.slot_name;
    assert.match(original, /^kyber_worker_/);
    await admin.end().catch(() => {});
    pg(["-m", "fast", "stop"]);
    const copyDir = `${dir}-copy`;
    const copyPort = await freePort(port + 1);
    rmSync(copyDir, { recursive: true, force: true });
    cpSync(dir, copyDir, { recursive: true });
    rmSync(join(copyDir, "postmaster.pid"), { force: true });
    pg(["start"]);
    admin = client(at("postgres"), { max: 2 });
    pgOn(copyDir, copyPort, ["start"]);
    const on = (db: string) => `postgres://postgres@127.0.0.1:${copyPort}/${db}`;
    const copy = client(on("postgres"), { max: 1 });
    try {
      // Connecting is a transaction: nothing in the copy is left holding its WAL or its catalog_xmin.
      await until("the inherited slot went", 5000, async () => (await copy.query("select 1 from pg_replication_slots")).length === 0);
      assert.equal((await copy.query("select 1 from pg_stat_activity where backend_type = 'kyber worker'")).length, 0, "nothing on disk starts a worker in a copy");
      const there = client(on(name), { max: 2 });
      const copied = await there.watch<{ v: number }>("select v from t where id = 7", []);
      const [{ slot_name: own }] = (await copy.query<{ slot_name: string }>("select slot_name from pg_replication_slots")) as [{ slot_name: string }];
      assert.match(own, /^kyber_worker_/);
      assert.notEqual(own, original, "its own slot");
      await there.query("update t set v = 8 where id = 7");
      await copied.sync();
      assert.deepEqual(copied.data, [{ v: 8 }]);
      await copied.close();
      await there.end();
    } finally {
      await copy.end().catch(() => {});
      pgOn(copyDir, copyPort, ["-m", "immediate", "stop"], true);
      rmSync(copyDir, { recursive: true, force: true });
      rmSync(`${copyDir}.log`, { force: true });
    }
    // The cluster itself still has its slot for the client that comes back.
    assert.equal((await admin.query<{ slot_name: string }>(`select slot_name from pg_replication_slots where database = '${name}'`))[0]?.slot_name, original);
    await sql.query("update t set v = 9 where id = 7");
    await until("the client came back to the original", 20_000, async () => live.data[0]?.v === 9);
    await live.close();
    await sql.end();
    await admin.query(`drop database ${name} with (force)`);
  });

  test("another timeline: a slot kept before an archive recovery is stale", { timeout: 60_000 }, async () => {
    const { name, sql } = await fresh();
    const live = await sql.watch<{ v: number }>("select v from t where id = 8", []);
    const original = (await admin.query<{ slot_name: string }>(`select slot_name from pg_replication_slots where database = '${name}'`))[0]!.slot_name;
    await admin.end().catch(() => {});
    pg(["-m", "fast", "stop"]);
    writeFileSync(join(dir, "recovery.signal"), "");
    appendFileSync(join(dir, "postgresql.conf"), "restore_command = '/usr/bin/false'\n");
    pg(["start"]);
    admin = client(at("postgres"), { max: 2 });
    await until("the stale slot went", 5000, async () => (await admin.query(`select 1 from pg_replication_slots where slot_name = '${original}'`)).length === 0);
    await sql.query("update t set v = 1 where id = 8");
    await until("the client read again on a slot of this timeline", 20_000, async () => live.data[0]?.v === 1);
    const [{ slot_name: now }] = (await admin.query<{ slot_name: string }>(`select slot_name from pg_replication_slots where database = '${name}'`)) as [{ slot_name: string }];
    assert.notEqual(now, original);
    await live.close();
    await sql.end();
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
});
