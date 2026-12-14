// A server that does not preload kyber: a cluster of the test's own at Postgres's defaults, where
// CREATE EXTENSION is the whole install. Its binaries are those of the test server, its port free from the test
// server's plus 70. On 19 its wal_level is the default, replica; before 19 it is logical, as Postgres needs.
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { appendFileSync, rmSync } from "node:fs";
import { join } from "node:path";
import { after, afterEach, before, describe, test } from "node:test";
import { Postgres } from "./reference/index.ts";
import { freePort, liveSkip, raceWorkerStart, Reader, sleep } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skipped = await liveSkip(url);
const until = async (what: string, ms: number, check: () => Promise<boolean>): Promise<void> => {
  const deadline = Date.now() + ms;
  while (!(await check())) {
    if (Date.now() > deadline) assert.fail(`Not within ${ms} ms: ${what}`);
    await sleep(20);
  }
};

describe("no preload: CREATE EXTENSION is the whole install", { skip: skipped, concurrency: false }, () => {
  let bin = "";
  let version = 0;
  let dir = "";
  let port = 0;
  let admin: Postgres;
  let keepLog = false;
  // The patched Postgres's commit ring (Gear 2): its default install reads no WAL and holds no slot.
  let ring = false;
  const clients: Postgres[] = [];
  const databases: string[] = [];
  const client = (...args: ConstructorParameters<typeof Postgres>): Postgres => {
    const c = new Postgres(...args);
    clients.push(c);
    return c;
  };
  const pg = (args: string[]) => execFileSync(join(bin, "pg_ctl"), ["-D", dir, "-o", `-p ${port} -k /tmp`, "-l", `${dir}.log`, "-w", ...args], { stdio: "ignore", env: { ...process.env, LANG: "en_US.UTF-8" } });
  const at = (db: string) => `postgres://postgres@127.0.0.1:${port}/${db}`;
  let n = 0;
  const fresh = async (): Promise<{ name: string; sql: Postgres }> => {
    const name = `np_${++n}`;
    await admin.query(`create database ${name}`);
    databases.push(name);
    const sql = client(at(name), { max: 4 });
    await sql.query("create extension kyber");
    await sql.query("create table t (id int primary key, v int not null)");
    await sql.query("insert into t select g, 0 from generate_series(1, 100) g");
    return { name, sql };
  };
  const server = async (sql: Postgres) => JSON.parse((await sql.query<{ s: string }>("select kyber.server() as s"))[0]!.s);
  const slots = async () => (await admin.query<{ slot_name: string; temporary: boolean; active: boolean; database: string }>("select slot_name, temporary, active, database from pg_replication_slots"));
  const effective = async () => (await admin.query<{ effective_wal_level: string }>("show effective_wal_level"))[0]!.effective_wal_level;
  const workers = async (db?: string) => (await admin.query<{ pid: number }>(`select pid from pg_stat_activity where backend_type = 'kyber worker'${db ? ` and datname = '${db}'` : ""}`)).map((r) => r.pid);
  /** Drops a database closed to connections: the worker's slot outlasts it by a moment, and only the statement can say the slot has gone. */
  const dropClosed = async (name: string) => {
    await until(`the worker of ${name} ended`, 10_000, async () => (await workers(name)).length === 0);
    await until(`${name} dropped`, 10_000, async () => {
      try {
        await admin.query(`drop database if exists ${name} with (force)`);
        return true;
      } catch (e) {
        if ((e as { code?: string }).code !== "55006") throw e;
        return false;
      }
    });
  };
  const endWorkers = async () => {
    await admin.query("select pg_terminate_backend(pid) from pg_stat_activity where backend_type = 'kyber worker'");
    await until("no worker, no slot", 30_000, async () => (await workers()).length === 0 && (await slots()).length === 0);
  };

  before(async () => {
    const probe = new Postgres(url!, { max: 1 });
    bin = (await probe.query<{ setting: string }>("select setting from pg_config where name = 'BINDIR'"))[0]!.setting;
    version = Number((await probe.query<{ v: string }>("select current_setting('server_version_num') as v"))[0]!.v) / 10000 | 0;
    ring = (JSON.parse((await probe.query<{ c: string }>("select kyber.core_info() as c"))[0]!.c) as { core_hooks: boolean }).core_hooks;
    await probe.end();
    port = await freePort(Number(new URL(url!).port) + 70);
    dir = `/tmp/kyber-no-preload-${port}`;
    rmSync(dir, { recursive: true, force: true });
    execFileSync(join(bin, "initdb"), ["-D", dir, "-U", "postgres", "--auth=trust", "-E", "UTF8", "--locale=C"], { stdio: "ignore", env: { ...process.env, LANG: "en_US.UTF-8" } });
    if (version < 19) appendFileSync(join(dir, "postgresql.conf"), "wal_level = logical\n");
    pg(["start"]);
    admin = client(at("postgres"), { max: 2 });
  });

  // What a test left, gone before the next: a client still open would subscribe again and start another worker.
  afterEach(async () => {
    if (!dir) return;
    await Promise.allSettled(clients.splice(0).map((c) => c.end()));
    admin = client(at("postgres"), { max: 2 });
    for (const name of databases.splice(0)) {
      await admin.query(`alter database ${name} allow_connections false`).catch(() => {});
      await dropClosed(name);
    }
    await endWorkers();
    if (version >= 19) await until("logical WAL off", 60_000, async () => (await effective()) === "replica");
  });

  after(async () => {
    await Promise.allSettled(clients.map((c) => c.end()));
    if (dir) {
      try {
        pg(["-m", "immediate", "stop"]);
      } catch {}
      rmSync(dir, { recursive: true, force: true });
      if (!keepLog) rmSync(`${dir}.log`, { force: true });
    }
  });

  test("a live query on a default install: a temporary slot, logical WAL on, and nothing reserved at startup", { timeout: 120_000 }, async (t) => {
    assert.equal((await admin.query<{ s: string }>("select current_setting('shared_preload_libraries') as s"))[0]!.s, "");
    assert.equal((await admin.query("select 1 from pg_shmem_allocations where name like 'kyber%'")).length, 0);
    const { name, sql } = await fresh();
    assert.equal((await admin.query("select 1 from pg_stat_activity where backend_type = 'kyber worker'")).length, 0, "nothing runs for an install with no live query");
    // Connected before the first live query: it never loads the library, and its commits still reach the query.
    const writer = client(at(name), { max: 1 });
    await writer.query("select 1");
    const live = await sql.watch<{ v: number }>("select v from t where id = 1", []);
    assert.deepEqual(live.data, [{ v: 0 }]);
    if (ring) {
      // On the commit ring the worker reads commits from shared memory: no slot.
      assert.deepEqual(await slots(), []);
    } else {
      if (version >= 19) assert.equal(await effective(), "logical");
      const [slot] = await slots();
      assert.equal(slot?.temporary, true);
      assert.equal(slot?.active, true);
    }
    assert.equal((await server(sql)).preloaded, false);
    const reader = new Reader(live);
    await reader.next();
    await writer.query("update t set v = 1 where id = 1");
    assert.deepEqual((await reader.next()).value, [{ v: 1 }]);
    await live.close();
    await sql.end();
    await writer.end();
    await endWorkers();
    if (version >= 19) await until("logical WAL off", 30_000, async () => (await effective()) === "replica");
  });

  test("a restart: no slot is left, logical WAL is off, and clients come back to their results", { timeout: 120_000 }, async (t) => {
    const { name, sql } = await fresh();
    const live = await sql.watch<{ v: number }>("select v from t where id = 5", []);
    const held = new Postgres(at(name), { max: 1 });
    await held.query("select 1");
    await admin.end().catch(() => {});
    await held.end().catch(() => {});
    pg(["-m", "fast", "restart"]);
    admin = client(at("postgres"), { max: 2 });
    await until("the query read again", 30_000, async () => {
      await sql.query("update t set v = 9 where id = 5").catch(() => {});
      return live.data[0]?.v === 9;
    });
    await live.close();
    await sql.end();
    await endWorkers();
    // And with no client: the first thing the restarted server shows is no slot, and logical WAL off.
    const second = await fresh();
    const gone = await second.sql.watch<{ v: number }>("select v from t where id = 5", []);
    assert.equal((await slots()).length, ring ? 0 : 1);
    await admin.end().catch(() => {});
    pg(["-m", "fast", "restart"]);
    void gone.close().catch(() => {});
    await second.sql.end().catch(() => {});
    admin = client(at("postgres"), { max: 2 });
    assert.equal((await slots()).length, 0, "no slot outlives the restart");
    assert.equal((await workers()).length, 0, "and no worker starts");
    if (version >= 19) assert.equal(await effective(), "replica");
  });

  test("a crash: Postgres forgets the worker, no slot is left, and clients come back", { timeout: 120_000 }, async (t) => {
    const { name, sql } = await fresh();
    const live = await sql.watch<{ v: number }>("select v from t where id = 7", []);
    const pid = (await server(sql)).worker as number;
    process.kill(pid, "SIGKILL");
    await sleep(500);
    await until("the server is back", 60_000, async () => {
      try {
        await admin.query("select 1");
        return true;
      } catch {
        return false;
      }
    });
    await until("the update reached the query", 60_000, async () => {
      await sql.query("update t set v = v + 1 where id = 7").catch(() => {});
      return (live.data[0]?.v ?? 0) > 0;
    });
    await live.close();
  });

  test("a commit decoded before it is visible, with no commit callback to say when: it reaches the query once visible, with no write after it", { timeout: 120_000 }, async (t) => {
    const { name, sql } = await fresh();
    const local = client(at(name), { max: 2, connection: { synchronous_commit: "local" } });
    const live = await sql.watch<{ v: number }>("select v from t where id = 9", []);
    const reader = new Reader(live);
    await reader.next();
    await local.query("alter system set synchronous_standby_names = 'nobody'");
    await local.query("select pg_reload_conf()");
    await sleep(300);
    const writer = client(at(name), { max: 1, connection: { synchronous_commit: "on" } });
    try {
      const writing = writer.query("update t set v = 1 where id = 9").catch(() => {});
      for (let i = 0; i < 200 && (await local.query("select 1 from pg_stat_activity where wait_event = 'SyncRep'")).length === 0; i++) await sleep(20);
      await sleep(1300);
      assert.deepEqual(live.data, [{ v: 0 }], "not visible, so not shown");
      await local.query("select pg_cancel_backend(pid) from pg_stat_activity where wait_event = 'SyncRep'");
      await writing;
      assert.deepEqual((await reader.next()).value, [{ v: 1 }]);
    } finally {
      // A statement left waiting would hold everything after it.
      await local.query("alter system reset synchronous_standby_names");
      await local.query("select pg_reload_conf()");
    }
    await live.close();
  });

  test("an asynchronous commit reaches the query when the WAL writer flushes it", { timeout: 60_000 }, async (t) => {
    const { name, sql } = await fresh();
    const lazy = client(at(name), { max: 1, connection: { synchronous_commit: "off" } });
    const live = await sql.watch<{ v: number }>("select v from t where id = 11", []);
    const reader = new Reader(live);
    await reader.next();
    await lazy.query("update t set v = 1 where id = 11");
    assert.deepEqual((await reader.next()).value, [{ v: 1 }]);
    await live.close();
  });

  test("DROP DATABASE: refused while the worker holds its slot, even WITH (FORCE); ALLOW_CONNECTIONS false ends the worker first", { timeout: 60_000 }, async (t) => {
    const { name, sql } = await fresh();
    const live = await sql.watch<{ v: number }>("select v from t where id = 1", []);
    if (ring) {
      // On the commit ring the worker holds no slot: it is a session of the database, which WITH (FORCE) ends with the others.
      await admin.query(`drop database ${name} with (force)`);
      databases.splice(databases.indexOf(name), 1);
      assert.deepEqual(await slots(), []);
      await until(`the worker of ${name} ended`, 10_000, async () => (await workers(name)).length === 0);
      await live.close().catch(() => {});
      return;
    }
    await assert.rejects(admin.query(`drop database ${name} with (force)`), /is used by an active logical replication slot/);
    await assert.rejects(admin.query(`drop database ${name}`), /is used by an active logical replication slot/);
    assert.deepEqual(live.data, [{ v: 0 }], "the refused statement ended nothing");
    await admin.query(`alter database ${name} allow_connections false`);
    await dropClosed(name);
    assert.equal((await slots()).length, 0);
    await live.close().catch(() => {});
  });

  test("CREATE DATABASE … TEMPLATE, from a database whose worker has no subscription: Postgres ends the worker", { timeout: 60_000 }, async (t) => {
    if (version < 19) return t.skip("BGWORKER_INTERRUPTIBLE is from Postgres 19");
    const { name, sql } = await fresh();
    const live = await sql.watch<{ v: number }>("select v from t where id = 1", []);
    await live.close();
    await sql.end();
    assert.equal((await workers(name)).length, 1, "it stays a minute for the next subscription");
    await admin.query(`create database ${name}_copy template ${name}`);
    assert.equal((await workers(name)).length, 0);
    databases.push(`${name}_copy`);
  });

  test("a role cannot lift a superuser's limit by naming it before the library loads", { timeout: 60_000 }, async (t) => {
    const { name, sql } = await fresh();
    await sql.query("create role np_plain login");
    const plain = client(at(name), { max: 1 });
    const seen = await plain.transaction(async (tx) => {
      await tx.query("set role np_plain");
      await tx.query("set kyber.max_result_rows = 0");
      await tx.query("select kyber.version()");
      return (await tx.query<{ s: string }>("select current_setting('kyber.max_result_rows') as s"))[0]!.s;
    });
    assert.equal(seen, "100000");
    await plain.end();
    await sql.query("drop role np_plain");
  });

  test("one worker to a database, however many clients start it at once and however many of them are cancelled while they do", { timeout: 300_000 }, async (t) => {
    const { name, sql } = await fresh();
    // The server's log is kept for whoever reads a failure: after() deletes it otherwise.
    keepLog = true;
    const race = await raceWorkerStart(admin, at(name), name, 80, { log: `${dir}.log` });
    t.diagnostic(`most at once ${race.most}; ${race.left.length} beside another left, ${race.stayed.length} stayed`);
    assert.deepEqual(race.stayed, [], `a second worker ran beside the first (the server's log is ${dir}.log):\n${race.lines.join("\n")}`);
    for (const pid of race.left) assert.ok(race.lines.some((line) => line.includes(`[${pid}]`) && /: this one ends|terminating background worker/.test(line)), `worker ${pid} ran beside another and left without saying why (the server's log is ${dir}.log):\n${race.lines.join("\n")}`);
    keepLog = false;
    const live = await sql.watch<{ v: number }>("select v from t where id = 1", []);
    await sql.query("update t set v = 1 where id = 1");
    await live.sync({ timeout: 30_000 });
    assert.deepEqual(live.data, [{ v: 1 }]);
    await live.close();
  });

  test("expiry and connections: installed by CREATE EXTENSION, refused with what to do until kyber is preloaded, and a dump's rows restored all the same", { timeout: 60_000 }, async () => {
    const { sql } = await fresh();
    assert.deepEqual(await sql.query("select relid::text, attname::text from kyber.expirations"), [{ relid: "kyber.proxies", attname: "expires_at" }]);
    await sql.query("create table e (ends timestamptz)");
    await sql.query("create index on e (ends)");
    await assert.rejects(sql.query("select kyber.expiry('e', 'ends')"), /expiry needs kyber in shared_preload_libraries/);
    // Ending it needs no sweeper.
    assert.deepEqual(await sql.query("select kyber.expiry('e', null) as c"), [{ c: null }]);
    await assert.rejects(sql.query("select kyber.open_proxy()"), /expiry and connections need kyber in shared_preload_libraries/);
    assert.equal((await sql.query("select 1 from kyber.proxies")).length, 0);
    // A restore writes kyber's tables as their owner, which fires their triggers as any insert does: the rows wait for a sweeper.
    await sql.query("insert into kyber.proxies (token_hash, lapse, expires_at) values ('\\x00', '1 minute', now())");
    await sql.query("insert into kyber.expirations (relid, attname) values ('e'::regclass, 'ends')");
    assert.equal((await sql.query("select 1 from kyber.proxies")).length, 1);
    await sql.query("delete from kyber.expirations where relid = 'e'::regclass");
    await sql.query("delete from kyber.proxies");
    assert.deepEqual(await sql.query("select kyber.connection_id() as id"), [{ id: null }]);
    assert.equal((await admin.query("select 1 from pg_stat_activity where backend_type like 'kyber %'")).length, 0, "no launcher, no sweeper");
  });

  test("coalesced writes: refused with what to do until kyber is preloaded, and a table's writes written at once", { timeout: 60_000 }, async () => {
    const { sql } = await fresh();
    await sql.query("create table c (id int primary key, x int)");
    await assert.rejects(sql.query("select kyber.loss_window('c', '50 ms', coalesced => true)"), /a loss window needs kyber in shared_preload_libraries/);
    await sql.query("insert into c values (1, 1)");
    await sql.query("update c set x = 2 where id = 1");
    assert.deepEqual(await sql.query("select id, x from c"), [{ id: 1, x: 2 }]);
  });

  test("a tracked unlogged table: live queries read it, each write reaching every query on the table", { timeout: 60_000 }, async () => {
    const { sql } = await fresh();
    await sql.query("create unlogged table u (id int primary key, room int)");
    await sql.query("create index on u (room)");
    await sql.query("select kyber.track('u')");
    const text = "select id from u where room = 1 order by id";
    const live = await sql.watch(text, []);
    await live.sync();
    for (const w of ["insert into u values (1, 1)", "insert into u values (2, 2)", "update u set room = 1 where id = 2", "delete from u where id = 1", "truncate u"]) {
      await sql.query(w);
      await live.sync();
      assert.deepEqual(live.data, await sql.query(text), `after ${w}`);
    }
    assert.equal((await server(sql)).tracked, undefined, "no rows wait in shared memory without the preload");
    await live.close();
  });

  test("a commit that writes only a tracked unlogged table reaches live queries at once, not when the WAL writer next flushes", { timeout: 120_000 }, async () => {
    const { name, sql } = await fresh();
    await sql.query("create unlogged table u (id int primary key, v int not null)");
    await sql.query("select kyber.track('u')");
    await sql.query("insert into u values (1, 0)");
    const live = await sql.watch<{ v: number }>("select v from u where id = 1", []);
    const writer = client(at(name), { max: 1 });
    // Read passively: a sync() asks the worker for a position, and its pass flushes the WAL, which would hide a commit nothing flushed.
    await admin.query("alter system set wal_writer_delay = '10s'");
    await admin.query("select pg_reload_conf()");
    try {
      for (let v = 1; v <= 5; v++) {
        await writer.query("update u set v = $1 where id = 1", [v]);
        await until(`update ${v} reached the query`, 3_000, async () => live.data[0]?.v === v);
      }
    } finally {
      await admin.query("alter system reset wal_writer_delay");
      await admin.query("select pg_reload_conf()");
    }
    await live.close();
  });

  test("max_worker_processes full: a live query is refused with what to raise, and starts once there is room", { timeout: 120_000 }, async (t) => {
    const { name, sql } = await fresh();
    const made: Postgres[] = [];
    const lives = [];
    let refused: Error | undefined;
    for (let i = 0; i < 10 && !refused; i++) {
      const db = `${name}_w${i}`;
      await admin.query(`create database ${db}`);
      databases.push(db);
      const c = client(at(db), { max: 2 });
      made.push(c);
      await c.query("create extension kyber");
      try {
        lives.push(await c.watch("select 1 as one"));
      } catch (e) {
        refused = e as Error;
      }
    }
    assert.ok(refused, "a default server has eight worker processes, shared with parallel query");
    assert.match(refused!.message, /could not start kyber's worker/);
    assert.equal(lives.length, 7, "eight less the logical replication launcher");
    await Promise.all(lives.map((l) => l.close()));
    await Promise.all(made.map((c) => c.end()));
    await endWorkers();
    const again = await sql.watch("select 1 as one");
    await again.close();
  });

  test("a worker that ends as it starts, before it reaches kyber's shared memory, as one that loads a newer build does: a live query is refused with what to do, whether its launcher waits, is cancelled or is terminated (KYBER_FAULTS)", { timeout: 180_000 }, async (t) => {
    const { name, sql } = await fresh();
    // The setting is a fault build's, defined once the library loads in the session that asks.
    const one = client(at(name), { max: 1 });
    await one.query("select kyber.version()");
    if ((await one.query<{ f: string | null }>("select current_setting('kyber.start_faults', true) as f"))[0]!.f === null) return t.skip("kyber was built without -DKYBER_FAULTS, which this test needs");
    const oid = (await admin.query<{ oid: string }>("select oid::text from pg_database where datname = $1", [name]))[0]!.oid;
    const refused = async (what: Promise<unknown>, ms = 30_000): Promise<Error & { hint?: string }> => {
      const e = await Promise.race([what.then(() => undefined, (e: Error) => e), sleep(ms).then(() => assert.fail(`kept waiting for ${ms} ms`))]);
      assert.ok(e, "refused");
      return e;
    };
    // Before Postgres 15, ALTER SYSTEM takes a library's setting only in a session that has loaded it.
    const conf = client(at("postgres"), { max: 1 });
    await conf.query("load 'kyber'");
    await conf.query(`alter system set kyber.start_faults = ${oid}`);
    await conf.query("select pg_reload_conf()");
    try {
      await sleep(200);
      // Its launcher waits: each worker ends, another starts, and the last of them refuses it.
      const waited = await refused(one.query("select kyber.subscribe(1, 'select v from t where id = 1')"));
      assert.match(waited.message, /kyber's worker did not start; the server log says why/);
      assert.match(waited.hint ?? "", /restart the server/);
      // Its launcher is cancelled while its worker starts: the next live query has no worker to wait for.
      await one.query("set statement_timeout = '300ms'");
      await assert.rejects(one.query("select kyber.subscribe(2, 'select v from t where id = 1')"), (e: { code?: string }) => e.code === "57014");
      await one.query("reset statement_timeout");
      assert.match((await refused(one.query("select kyber.subscribe(3, 'select v from t where id = 1')"))).message, /kyber's worker did not start/);
      // Its launcher is terminated while its worker starts: the same.
      const victim = client(at(name), { max: 1 });
      const pid = (await victim.query<{ pid: number }>("select pg_backend_pid() as pid"))[0]!.pid;
      const ended = victim.query("select kyber.subscribe(4, 'select v from t where id = 1')").then(() => undefined, (e: Error) => e);
      await sleep(300);
      await admin.query("select pg_terminate_backend($1)", [String(pid)]);
      assert.ok(await ended, "its launcher ended");
      assert.match((await refused(one.query("select kyber.subscribe(5, 'select v from t where id = 1')"))).message, /kyber's worker did not start/);
    } finally {
      await conf.query("alter system reset kyber.start_faults");
      await conf.query("select pg_reload_conf()");
      await conf.end();
    }
    await sleep(200);
    const live = await sql.watch<{ v: number }>("select v from t where id = 1", []);
    await sql.query("update t set v = 1 where id = 1");
    await live.sync({ timeout: 30_000 });
    assert.deepEqual(live.data, [{ v: 1 }]);
    await live.close();
  });

  test("every worker slot taken a moment longer, as by workers ending after a run of recovery conflicts: a live query waits for one", { timeout: 120_000 }, async () => {
    const { name, sql } = await fresh();
    // The seven slots a default server has free, each taken by another database's worker.
    const holders: Postgres[] = [];
    const lives = [];
    for (let i = 0; i < 7; i++) {
      const db = `${name}_h${i}`;
      await admin.query(`create database ${db}`);
      databases.push(db);
      const c = client(at(db), { max: 2 });
      holders.push(c);
      await c.query("create extension kyber");
      lives.push(await c.watch("select 1 as one"));
    }
    const asked = Date.now();
    const waiting = sql.watch<{ v: number }>("select v from t where id = 1", []);
    await sleep(500);
    await lives[0]!.close();
    await holders[0]!.end();
    await admin.query(`select pg_terminate_backend(pid) from pg_stat_activity where backend_type = 'kyber worker' and datname = '${name}_h0'`);
    const live = await waiting;
    assert.ok(Date.now() - asked >= 500, "started with every slot taken");
    await sql.query("update t set v = 1 where id = 1");
    await live.sync({ timeout: 30_000 });
    assert.deepEqual(live.data, [{ v: 1 }]);
    await live.close();
    await Promise.all(lives.slice(1).map((l) => l.close()));
  });
});
