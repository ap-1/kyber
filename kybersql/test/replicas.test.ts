// Read replicas with read-your-writes (`replicas`), on clusters this file makes and deletes: a primary and two streaming standbys. Runs with KYBER_TEST_BIN, a Postgres install's bin directory, and KYBER_TEST_PORT, the first of six free ports: the last three are another primary, its standby and a standby of that standby. From Postgres 19 a replica waits for a position with WAIT FOR LSN; before it, it polls for it.
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { once } from "node:events";
import { type AddressInfo, connect, createServer, type Socket } from "node:net";
import { appendFileSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { after, before, describe, test } from "node:test";
import { postgres, type StandardQueryV1 } from "../src/index.ts";
import { Postgres } from "./reference/index.ts";
import { formatLsn, lastRecordEnd, parseLsn, readOnly, replicaFault } from "../src/replicas.ts";
import { sleep } from "./helpers.ts";

const bin = process.env.KYBER_TEST_BIN;
const base = Number(process.env.KYBER_TEST_PORT ?? 0);
const skip = !bin || !base ? "KYBER_TEST_BIN and KYBER_TEST_PORT name no Postgres to make clusters with" : false;

const run = (tool: string, ...args: string[]) =>
  execFileSync(`${bin}/${tool}`, tool === "psql" ? ["-v", "ON_ERROR_STOP=1", ...args] : args, { env: { ...process.env, LANG: "en_US.UTF-8" }, stdio: ["ignore", "pipe", "pipe"] }).toString();
const urlOf = (port: number, user = "postgres") => `postgres://${user}@127.0.0.1:${port}/postgres`;
const start = (dir: string, port: number) => {
  try {
    return run("pg_ctl", "-D", dir, "-o", `-p ${port} -k /tmp`, "-l", `${dir}.log`, "-w", "start");
  } catch (e) {
    throw new Error(`${dir} did not start: ${readFileSync(`${dir}.log`, "utf8").split("\n").slice(-6).join("\n")}`, { cause: e });
  }
};
const stop = (dir: string, mode = "fast") => run("pg_ctl", "-D", dir, "-m", mode, "-w", "stop");
const conf = (dir: string, ...lines: string[]) => appendFileSync(join(dir, "postgresql.conf"), lines.join("\n") + "\n");
const until = async (what: string, ok: () => boolean | Promise<boolean>, ms = 30_000) => {
  const deadline = Date.now() + ms;
  while (!(await ok())) {
    if (Date.now() > deadline) throw new Error(`Not within ${ms} ms: ${what}`);
    await sleep(25);
  }
};

describe("what a statement's text sends to a replica", () => {
  test("a statement that only reads, and nothing that may write, lock or leave something on the session", () => {
    for (const text of ["select 1", "  -- a comment\n/* another */ SELECT * from t", "with x as (select 1) select * from x", "values (1)", "table t", "select 'nextval(1)', 'for update', 'pg_sleep(1)' from t", "select * from t where note = $1 -- for update", "select $$pg_notify$$, $tag$'$tag$ from t", "select E'\\'' as a, 1 as b -- '", "select last_value(v) over () from t", "select else'x' from t", "select * from t -- for update\r", "select 1;"])
      assert.equal(readOnly(text), true, text);
    for (const text of [
      "insert into t values (1)",
      "update t set a = 1",
      "with x as (delete from t returning *) select * from x",
      "select * from t for update",
      "select * from t for  no key update",
      "select * from t for share",
      "select * from t for key share",
      "select * from t FOR /* c */ UPDATE",
      "select pg_advisory_lock(1)",
      "select pg_try_advisory_lock(1)",
      "select set_config('a.b', 'c', false)",
      "select pg_notify('c', 'x')",
      "select nextval('s')",
      "select setval('s', 1)",
      "select currval('s')",
      "select lastval()",
      "select * into t2 from t",
      "explain select 1",
      "call p()",
      "do $$ begin end $$",
      "set role x",
      "copy t to stdout",
      "show port",
      "select pg_is_in_recovery()",
      "select pg_terminate_backend($1)",
      "select * from pg_stat_activity",
      "select last_value from s",
      "select setseed(0.5)",
      "select dblink_exec('x', 'delete from t')",
      "select $$'$$ as a, pg_try_advisory_lock(99) as got, $$'$$ as b",
      "select E'\\'' as a, pg_try_advisory_lock(98) as got -- '",
      'select "pg_try_advisory_lock"(97)',
      'select "set_config"(\'a.b\', \'c\', false)',
      // A carriage return ends a line comment, as a line feed does.
      "select 1 --c\r, set_config('statement_timeout', '1', false)",
      "-- c\rdelete from t",
      // Several statements, which the simple protocol runs.
      "select 1; set statement_timeout = 1",
      "select 1; select pg_sleep(0)",
      // What says which kind of server a session is on.
      "select current_setting('in_hot_standby')",
      "select current_setting('transaction_read_only') as ro",
    ])
      assert.equal(readOnly(text), false, text);
  });

  test("a position is read, written and moved back past a page's header", () => {
    assert.equal(parseLsn("0/16B3748"), 0x16b3748n);
    assert.equal(parseLsn("1A/0000FFFF"), (0x1an << 32n) | 0xffffn);
    assert.equal(parseLsn("0/16B3748'; drop table t; --"), undefined);
    assert.equal(parseLsn("123456789/0"), undefined);
    assert.equal(formatLsn(0x16b3748n), "0/016B3748");
    assert.equal(formatLsn((0x1an << 32n) | 0xffffn), "1A/0000FFFF");
    const segment = 16n * 1024n * 1024n;
    assert.equal(lastRecordEnd(3n * segment + 40n, segment, 8192n), 3n * segment);
    assert.equal(lastRecordEnd(3n * segment + 8192n + 24n, segment, 8192n), 3n * segment + 8192n);
    assert.equal(lastRecordEnd(3n * segment + 8192n + 32n, segment, 8192n), 3n * segment + 8192n + 32n);
    assert.equal(lastRecordEnd(3n * segment + 24n, segment, 8192n), 3n * segment + 24n);
  });

  test("a deadlock is the replica's only where recovery raised it", () => {
    assert.equal(replicaFault({ code: "40P01", routine: "CheckRecoveryConflictDeadlock" }), true);
    assert.equal(replicaFault({ code: "40P01", routine: "DeadLockReport" }), false);
    assert.equal(replicaFault({ code: "40P01" }), false);
    assert.equal(replicaFault({ code: "40001", routine: "ProcessRecoveryConflictInterrupt" }), true);
  });
});

describe("a primary and two read replicas", { skip }, () => {
  const root = skip ? "" : mkdtempSync(join(tmpdir(), "kyber-replicas-"));
  const primaryDir = join(root, "primary");
  const aDir = join(root, "a");
  const bDir = join(root, "b");
  const [primaryPort, aPort, bPort, otherPort, otherStandbyPort] = [base, base + 1, base + 2, base + 3, base + 4];
  const name = (port: number) => (port === primaryPort ? "primary" : port === aPort ? "a" : port === bPort ? "b" : `port ${port}`);
  const version = bin ? Number(run("pg_config", "--version").match(/PostgreSQL (\d+)/)![1]) : 0;
  const clients: Postgres[] = [];
  const client = (url: string, options: ConstructorParameters<typeof Postgres>[1]) => {
    const c = new Postgres(url, options);
    clients.push(c);
    return c;
  };
  let db: Postgres;
  let primary: Postgres;
  let a: Postgres;
  let b: Postgres;
  /** Where a statement that returns `inet_server_port() as port` ran. */
  const at = async (sql: { query: Postgres["query"] }, text: string, params: unknown[] = []) => name(((await sql.query<{ port: number }>(text, params)) as [{ port: number }])[0].port);
  /** Until both replicas have replayed everything the primary has written. */
  const replayed = async () => {
    const [{ lsn }] = (await primary.query<{ lsn: string }>("select pg_current_wal_insert_lsn()::text as lsn")) as [{ lsn: string }];
    for (const r of [a, b]) await until("the replica replays", async () => (await r.query("select 1 where pg_last_wal_replay_lsn() >= $1::pg_lsn", [lsn])).length > 0);
  };
  /**
   * A read whose place a test checks, sent once both replicas have replayed everything the primary has written. A record
   * no commit flushes (the hint bits a login or a catalog read sets, the standby snapshot the background writer logs every
   * 15 s) reaches the replicas only when the WAL writer flushes it, and a read meanwhile waits for it in vain and runs on
   * the primary. A client new to a test opens its connection to the primary first, so that its login's WAL is in the wait.
   */
  const caughtUp = async <T,>(read: () => PromiseLike<T>): Promise<T> => {
    await replayed();
    return await read();
  };

  before(async () => {
    run("initdb", "-D", primaryDir, "-U", "postgres", "--auth=trust", "-E", "UTF8", "--locale=C");
    // A record no commit flushes reaches the replicas within wal_writer_delay: 10 ms, well inside the 50 ms a read waits for a replica.
    conf(primaryDir, "wal_level = replica", "max_wal_senders = 10", "max_replication_slots = 10", "listen_addresses = '127.0.0.1'", "wal_receiver_status_interval = 1s", "wal_writer_delay = 10ms");
    start(primaryDir, primaryPort);
    primary = client(urlOf(primaryPort), { max: 4 });
    await primary.query("select pg_create_physical_replication_slot('a')");
    await primary.query("select pg_create_physical_replication_slot('b')");
    await primary.query("create table counter (id int primary key, v int not null)");
    await primary.query("insert into counter select g, 0 from generate_series(1, 10) g");
    await primary.query("create sequence s");
    await primary.query("create role app login");
    await primary.query("create role reader");
    await primary.query("grant select on counter to app, reader");
    await primary.query("grant reader to app");
    await primary.query("create function bump() returns int language plpgsql as $$ declare n int; begin update counter set v = v + 1 where id = 2 returning v into n; return n; end $$");
    // A slow read: a statement that names pg_sleep itself goes to the primary, as every pg_ function does.
    await primary.query("create function nap(seconds float8) returns int language sql as 'select 1 from (select pg_sleep(seconds)) s'");
    for (const [dir, slot, port] of [[aDir, "a", aPort], [bDir, "b", bPort]] as const) {
      run("pg_basebackup", "-h", "127.0.0.1", "-p", String(primaryPort), "-U", "postgres", "-D", dir, "-R", "-S", slot);
      conf(dir, "hot_standby = on");
      start(dir, port);
    }
    a = client(urlOf(aPort), { max: 2 });
    b = client(urlOf(bPort), { max: 2 });
    await replayed();
    db = client(urlOf(primaryPort), { max: 4, replicas: [urlOf(aPort), urlOf(bPort)] });
    // Its first connections to the primary, and a commit behind them, which flushes whatever WAL their logins wrote.
    await db.transaction(async (tx) => void (await tx.query("select 1")));
    await primary.query("update counter set v = v where id = 10");
    await replayed();
  });
  after(async () => {
    await Promise.all(clients.map((c) => c.end().catch(() => {})));
    for (const d of [bDir, aDir, primaryDir]) {
      try {
        stop(d, "immediate");
      } catch {}
    }
    if (!process.env.KYBER_TEST_KEEP) rmSync(root, { recursive: true, force: true });
  });

  test("reads go to the replicas in turn; writes, transactions and what reads alone cannot do go to the primary", async () => {
    const reads = new Set<string>();
    for (let i = 0; i < 6; i++) reads.add(await caughtUp(() => at(db, "select inet_server_port() as port")));
    assert.deepEqual([...reads].sort(), ["a", "b"]);
    const q = {
      "~standard": { version: 1, vendor: "test", query: { dialect: "postgres", text: "select inet_server_port()::text as port", encode: () => [], decode: (rows: readonly (readonly (string | null)[])[]) => rows } },
    } as unknown as StandardQueryV1<{}, (string | null)[][], "postgres">;
    assert.notEqual(name(Number((await caughtUp(() => db.query(q)))[0]![0])), "primary", "a Standard Query, by its text");
    assert.equal(name(Number(((await db.query<{ port: string }>("show port")) as [{ port: string }])[0].port)), "primary", "SHOW reads the server's settings");
    assert.deepEqual(await db.query("select pg_is_in_recovery() as standby"), [{ standby: false }], "a read that describes the server is the primary's");
    assert.notEqual(await caughtUp(() => at(db.as({ role: "reader" }), "select inet_server_port() as port from counter where id = 1")), "primary", "as an identity");

    assert.equal(await at(db, "update counter set v = v where id = 1 returning inet_server_port() as port"), "primary");
    assert.equal(await at(db, "with x as (update counter set v = v where id = 1 returning 1) select inet_server_port() as port from x"), "primary");
    assert.equal(await at(db, "select inet_server_port() as port, nextval('s')"), "primary");
    assert.equal(await at(db, "select inet_server_port() as port from counter where id = 1 for update"), "primary");
    assert.equal(await at(db, "select inet_server_port() as port, pg_advisory_xact_lock(7)"), "primary");
    await db.transaction(async (tx) => {
      assert.equal(await at(tx, "select inet_server_port() as port"), "primary");
    });
  });

  test("a read with a signal runs on a replica, and its abort stops it there", async () => {
    assert.notEqual(name(((await caughtUp(() => db.query<{ port: number }>("select inet_server_port() as port", [], { signal: AbortSignal.timeout(10_000) }))) as [{ port: number }])[0].port), "primary");
    const reason = new Error("stopped");
    const c = new AbortController();
    const t0 = performance.now();
    const slow = db.query("select nap(10), inet_server_port() as port", [], { signal: c.signal });
    await sleep(300);
    c.abort(reason);
    await assert.rejects(slow, (e) => e === reason);
    assert.ok(performance.now() - t0 < 3000, "stopped, not run to its end on the primary");
    // Both replicas answer afterwards.
    const reads = new Set<string>();
    for (let i = 0; i < 4; i++) reads.add(await caughtUp(() => at(db, "select inet_server_port() as port")));
    assert.deepEqual([...reads].sort(), ["a", "b"]);
  });

  test("an identity's session on a replica is put back after its read", async () => {
    const as = db.as({ role: "reader", settings: { "app.user": "7" } });
    for (let i = 0; i < 4; i++) {
      const [row] = (await caughtUp(() => as.query<{ who: string; setting: string; port: number }>("select current_user as who, current_setting('app.user') as setting, inet_server_port() as port"))) as [{ who: string; setting: string; port: number }];
      assert.deepEqual([row.who, row.setting], ["reader", "7"]);
      assert.notEqual(name(row.port), "primary");
    }
    for (let i = 0; i < 4; i++) {
      const [row] = (await db.query<{ who: string; setting: string | null; port: number }>("select current_user as who, current_setting('app.user', true) as setting, inet_server_port() as port")) as [{ who: string; setting: string | null; port: number }];
      assert.equal(row.who, "postgres");
      assert.ok(row.setting === null || row.setting === "", `the setting is gone: ${row.setting}`);
    }
  });

  test("a client whose role is an ordinary one reads on the replicas too", async () => {
    const app = client(urlOf(primaryPort, "app"), { max: 2, replicas: [urlOf(aPort, "app"), urlOf(bPort, "app")] });
    // A login sets hint bits in the catalogs, whose WAL (with data checksums, the default from Postgres 18) the primary flushes within wal_writer_delay: a read meanwhile waits for it in vain, and runs on the primary.
    const reads = new Set<string>();
    await until("both replicas answer", async () => {
      reads.add(await at(app, "select inet_server_port() as port from counter where id = 1"));
      return reads.has("a") && reads.has("b");
    }, 5000);
  });

  test("no read is stale after a write, from this client or another, one read at a time or many at once", { timeout: 120_000 }, async () => {
    const other = client(urlOf(primaryPort), { max: 4 });
    const served = { primary: 0, a: 0, b: 0 } as Record<string, number>;
    let stale = 0;
    const read = async (expected: number) => {
      const [row] = (await db.query<{ v: number; port: number }>("select v, inet_server_port() as port from counter where id = 1")) as [{ v: number; port: number }];
      served[name(row.port)]!++;
      if (row.v !== expected) stale++;
    };
    for (let i = 1; i <= 400; i++) {
      const writer = i % 2 ? db : other;
      if (i % 5 === 0)
        await writer.transaction(async (tx) => {
          // A commit not yet flushed is visible all the same: the position is past it.
          await tx.query("set local synchronous_commit = off");
          await tx.query("update counter set v = $1 where id = 1", [i]);
        });
      else await writer.query("update counter set v = $1 where id = 1", [i]);
      if (i % 20 === 0) await Promise.all(Array.from({ length: 20 }, () => read(i)));
      else await read(i);
    }
    const total = served.primary! + served.a! + served.b!;
    console.log(`Postgres ${version}: ${total} reads after a write, ${stale} stale; on the primary ${served.primary}, a ${served.a}, b ${served.b}`);
    assert.equal(stale, 0);
    if (version >= 19) assert.ok(served.a! + served.b! > total / 2, "most on a replica, which waits for the position");

    // A replica that has replayed the write answers the read, before 19 too.
    await db.query("update counter set v = -1 where id = 1");
    await replayed();
    for (let i = 0; i < 4; i++) {
      const [row] = (await caughtUp(() => db.query<{ v: number; port: number }>("select v, inet_server_port() as port from counter where id = 1"))) as [{ v: number; port: number }];
      assert.equal(row.v, -1);
      assert.notEqual(name(row.port), "primary");
    }
  });

  test("the postgres.js-compatible sql reads on the replicas, writes and transactions on the primary, never stale", { timeout: 120_000 }, async () => {
    const sql = postgres(urlOf(primaryPort), { max: 4, replicas: [urlOf(aPort), urlOf(bPort)], transform: postgres.camel, onnotice: () => {} });
    try {
      /** Where a query that returns `inet_server_port() as server_port` ran, its column named as postgres.camel names it. */
      const where = async (q: PromiseLike<readonly { serverPort?: number }[]>) => name((await q)[0]!.serverPort!);
      await sql`show port`;
      const reads = new Set<string>();
      for (let i = 0; i < 6; i++) reads.add(await caughtUp(() => where(sql`select inet_server_port() as server_port`)));
      assert.deepEqual([...reads].sort(), ["a", "b"]);
      assert.notEqual(await caughtUp(() => where(sql.unsafe("select inet_server_port() as server_port from counter where id = $1", [1]))), "primary", "unsafe");
      assert.notEqual(await caughtUp(() => where(sql.as({ role: "reader" })`select inet_server_port() as server_port from counter where id = 1`)), "primary", "as an identity");

      assert.equal(await where(sql`update counter set v = v where id = 1 returning inet_server_port() as server_port`), "primary");
      assert.equal(await where(sql`select inet_server_port() as server_port, nextval('s')`), "primary");
      assert.equal(await where(sql`select inet_server_port() as server_port from counter where id = 1 for update`), "primary");
      assert.equal(await sql.begin((tx) => where(tx`select inet_server_port() as server_port`)), "primary", "a transaction");
      const [batched] = await sql.batch([sql`select inet_server_port() as server_port`]);
      assert.equal(name(batched[0]!.serverPort), "primary", "a batch, where postgres.js sends it");
      for await (const [row] of sql`select inet_server_port() as server_port`.cursor()) assert.equal(name(row!.serverPort), "primary", "a cursor, where postgres.js sends it");

      const served = { primary: 0, a: 0, b: 0 } as Record<string, number>;
      let stale = 0;
      for (let i = 1; i <= 200; i++) {
        // Written by this sql, and by another client.
        if (i % 2) await sql`update counter set v = ${i} where id = 3`;
        else await primary.query("update counter set v = $1 where id = 3", [i]);
        const [row] = await sql`select v, inet_server_port() as server_port from counter where id = 3`;
        served[name(row!.serverPort)]!++;
        if (row!.v !== i) stale++;
      }
      assert.equal(stale, 0);
      if (version >= 19) assert.ok(served.a! + served.b! > 100, `most on a replica: ${JSON.stringify(served)}`);
    } finally {
      await sql.end();
    }
  });

  test("the postgres.js-compatible sql: an identity's session on a replica is put back, and an abort stops a read there", { timeout: 60_000 }, async () => {
    const sql = postgres(urlOf(primaryPort), { max: 4, replicas: [urlOf(aPort), urlOf(bPort)], onnotice: () => {} });
    try {
      await sql`show port`;
      const as = sql.as({ role: "reader", settings: { "app.user": "7" } });
      for (let i = 0; i < 4; i++) {
        const [row] = await caughtUp(() => as`select current_user as who, current_setting('app.user') as setting, inet_server_port() as port`);
        assert.deepEqual([row!.who, row!.setting], ["reader", "7"]);
        assert.notEqual(name(row!.port), "primary");
      }
      for (let i = 0; i < 4; i++) {
        const [row] = await caughtUp(() => sql`select current_user as who, current_setting('app.user', true) as setting, inet_server_port() as port`);
        assert.equal(row!.who, "postgres");
        assert.ok(row!.setting === null || row!.setting === "", `the setting is gone: ${row!.setting}`);
        assert.notEqual(name(row!.port), "primary");
      }
      const c = new AbortController();
      const t0 = performance.now();
      const slow = sql`select nap(10), inet_server_port() as port`.signal(c.signal);
      await sleep(300);
      c.abort();
      await assert.rejects(slow, { code: "57014" });
      assert.ok(performance.now() - t0 < 3000, "stopped, not run to its end on the primary");
      const reads = new Set<string>();
      for (let i = 0; i < 4; i++) reads.add(name((await caughtUp(() => sql`select inet_server_port() as port`))[0]!.port));
      assert.deepEqual([...reads].sort(), ["a", "b"]);
    } finally {
      await sql.end();
    }
  });

  test("the postgres.js-compatible sql: a lost replica connection leaves the read to the primary, and an abort during a replica's checks keeps it off the primary", { timeout: 60_000 }, async () => {
    // A proxy in front of replica a, whose connections are cut as a network would cut them: no error from the server, the socket gone.
    const sockets = new Set<Socket>();
    const proxy = createServer({ noDelay: true }, (s) => {
      const up = connect({ port: aPort, host: "127.0.0.1", noDelay: true });
      s.pipe(up).pipe(s);
      for (const x of [s, up]) {
        sockets.add(x);
        x.on("error", () => {});
        x.on("close", () => sockets.delete(x));
      }
    });
    proxy.listen(0, "127.0.0.1");
    await once(proxy, "listening");
    const proxied = `postgres://postgres@127.0.0.1:${(proxy.address() as AddressInfo).port}/postgres`;
    const sql = postgres(urlOf(primaryPort), { max: 2, replicas: [proxied], onnotice: () => {} });
    try {
      await sql`show port`;
      assert.equal(name((await caughtUp(() => sql`select inet_server_port() as port`))[0]!.port), "a");
      const slow = sql`select nap(1), inet_server_port() as port`;
      slow.execute();
      await sleep(300);
      for (const x of sockets) x.destroy();
      assert.equal(name((await slow)[0]!.port), "primary");
    } finally {
      await sql.end();
      proxy.close();
    }

    for (const r of [a, b]) {
      await r.query("alter system set recovery_min_apply_delay = '2s'");
      await r.query("select pg_reload_conf()");
    }
    const held = postgres(urlOf(primaryPort), { max: 2, replicas: [urlOf(aPort), urlOf(bPort)], onnotice: () => {} });
    try {
      await sleep(200);
      for (const at of [5, 15, 30, 45]) {
        await held`update counter set v = ${at} where id = 6`;
        const c = new AbortController();
        const t0 = performance.now();
        const read = held`select v, nap(1), inet_server_port() as port from counter where id = 6`.signal(c.signal);
        setTimeout(() => c.abort(), at);
        await assert.rejects(read, { code: "57014" });
        assert.ok(performance.now() - t0 < 900, `aborted at ${at} ms, settled in ${Math.round(performance.now() - t0)} ms: not run on the primary`);
      }
    } finally {
      await held.end();
      for (const r of [a, b]) {
        await r.query("alter system reset recovery_min_apply_delay");
        await r.query("select pg_reload_conf()");
      }
    }
    await replayed();
  });

  test("with replay held back, reads go to the primary and are never stale", { timeout: 60_000 }, async () => {
    for (const r of [a, b]) {
      await r.query("alter system set recovery_min_apply_delay = '2s'");
      await r.query("select pg_reload_conf()");
    }
    try {
      await sleep(200);
      for (let i = 1; i <= 20; i++) {
        await db.query("update counter set v = $1 where id = 3", [i]);
        const t0 = performance.now();
        const [row] = (await db.query<{ v: number; port: number }>("select v, inet_server_port() as port from counter where id = 3")) as [{ v: number; port: number }];
        assert.equal(row.v, i);
        assert.equal(name(row.port), "primary");
        assert.ok(performance.now() - t0 < 1000, `read in ${performance.now() - t0} ms`);
      }
    } finally {
      for (const r of [a, b]) {
        await r.query("alter system reset recovery_min_apply_delay");
        await r.query("select pg_reload_conf()");
      }
    }
    assert.notEqual(await caughtUp(() => at(db, "select inet_server_port() as port")), "primary");
  });

  test("a write through a function a read calls runs once, on the primary", async () => {
    const [{ v: before }] = (await primary.query<{ v: number }>("select v from counter where id = 2")) as [{ v: number }];
    const [row] = (await db.query<{ n: number; port: number }>("select bump() as n, inet_server_port() as port")) as [{ n: number; port: number }];
    assert.equal(name(row.port), "primary");
    assert.equal(row.n, before + 1);
    const [{ v }] = (await primary.query<{ v: number }>("select v from counter where id = 2")) as [{ v: number }];
    assert.equal(v, before + 1);
    // An error of the statement's own, on a replica that has the position, is the statement's.
    await assert.rejects(db.query("select * from no_such_table"), { code: "42P01" });
    await assert.rejects(db.query("select 1/0"), { code: "22012" });
    // A table a standby cannot read (unlogged), or does not have (a temporary one, on a primary's session), is read on the primary.
    await primary.query("create unlogged table if not exists scratch (n int)");
    await primary.query("insert into scratch values (1)");
    await replayed();
    assert.deepEqual(await db.query("select n, inet_server_port() = $1 as on_primary from scratch", [primaryPort]), [{ n: 1, on_primary: true }]);
    const one = client(urlOf(primaryPort), { max: 1, replicas: [urlOf(aPort), urlOf(bPort)] });
    await one.query("create temporary table mine as select 2 as n");
    assert.deepEqual(await one.query("select n from mine"), [{ n: 2 }]);
  });

  test("an advisory lock is taken on the primary", async () => {
    const one = client(urlOf(primaryPort), { max: 1, replicas: [urlOf(aPort), urlOf(bPort)] });
    const [row] = (await one.query<{ got: boolean; port: number }>("select pg_try_advisory_lock(4242) as got, inet_server_port() as port")) as [{ got: boolean; port: number }];
    assert.deepEqual([row.got, name(row.port)], [true, "primary"]);
    assert.equal((await primary.query("select 1 from pg_locks where locktype = 'advisory' and objid = 4242")).length, 1);
    assert.deepEqual(await one.query("select pg_advisory_unlock(4242) as released"), [{ released: true }]);
  });

  test("a paused replica and a stopped one leave reads on the others, or the primary, and never stale", { timeout: 90_000 }, async () => {
    await a.query("select pg_wal_replay_pause()");
    await b.query("select pg_wal_replay_pause()");
    try {
      for (let i = 1; i <= 10; i++) {
        await db.query("update counter set v = $1 where id = 4", [i]);
        const [row] = (await db.query<{ v: number; port: number }>("select v, inet_server_port() as port from counter where id = 4")) as [{ v: number; port: number }];
        assert.deepEqual([row.v, name(row.port)], [i, "primary"]);
      }
      // A slow read is not run on a replica that has not caught up, then again on the primary: it runs once.
      await db.query("update counter set v = 0 where id = 4");
      const t0 = performance.now();
      const [row] = (await db.query<{ v: number; port: number }>("select v, inet_server_port() as port, nap(1) from counter where id = 4")) as [{ v: number; port: number }];
      assert.deepEqual([row.v, name(row.port)], [0, "primary"]);
      assert.ok(performance.now() - t0 < 1800, `read in ${Math.round(performance.now() - t0)} ms`);
    } finally {
      await a.query("select pg_wal_replay_resume()");
      await b.query("select pg_wal_replay_resume()");
    }
    await replayed();

    stop(bDir);
    try {
      const served = new Set<string>();
      for (let i = 1; i <= 20; i++) {
        await db.query("update counter set v = $1 where id = 5", [i]);
        const [row] = (await db.query<{ v: number; port: number }>("select v, inet_server_port() as port from counter where id = 5")) as [{ v: number; port: number }];
        assert.equal(row.v, i);
        served.add(name(row.port));
      }
      assert.ok(!served.has("b"));
      assert.ok(served.has("a"), [...served].join(", "));
    } finally {
      start(bDir, bPort);
    }
    await replayed();
    // Passed over for a few seconds, then read on again.
    await until("the restarted replica answers reads again", async () => (await at(db, "select inet_server_port() as port")) === "b", 20_000);
  });

  test("a replica that stops answering leaves its reads to the primary within a second or so, and is passed over", { timeout: 60_000 }, async () => {
    const one = client(urlOf(primaryPort), { max: 2, replicas: [urlOf(bPort)] });
    await one.query("show port");
    assert.equal(await caughtUp(() => at(one, "select inet_server_port() as port")), "b");
    // Every process of b's stopped, its connections open: no error and no answer, as across a partition.
    const postmaster = readFileSync(join(bDir, "postmaster.pid"), "utf8").split("\n")[0]!;
    const pids = [postmaster, ...execFileSync("pgrep", ["-P", postmaster]).toString().trim().split("\n")];
    execFileSync("kill", ["-STOP", ...pids]);
    try {
      for (let i = 0; i < 3; i++) {
        const t0 = performance.now();
        assert.equal(await at(one, "select inet_server_port() as port"), "primary");
        assert.ok(performance.now() - t0 < (i === 0 ? 2500 : 300), `read ${i} in ${Math.round(performance.now() - t0)} ms`);
      }
    } finally {
      execFileSync("kill", ["-CONT", ...pids]);
    }
  });

  test("a standby of another primary is never read on, and is named in a warning", { timeout: 60_000 }, async () => {
    const otherDir = join(root, "other");
    const otherStandbyDir = join(root, "other-standby");
    run("initdb", "-D", otherDir, "-U", "postgres", "--auth=trust", "-E", "UTF8", "--locale=C");
    conf(otherDir, "wal_level = replica", "max_wal_senders = 4", "listen_addresses = '127.0.0.1'");
    start(otherDir, otherPort);
    try {
      // Further along in WAL than the primary, as a busier server is, so that the replay check alone would pass it.
      run("psql", "-h", "127.0.0.1", "-p", String(otherPort), "-U", "postgres", "-d", "postgres", "-c", "create role app login");
      for (let i = 0; i < 16; i++) run("psql", "-h", "127.0.0.1", "-p", String(otherPort), "-U", "postgres", "-d", "postgres", "-c", "select txid_current()", "-c", "select pg_switch_wal()");
      run("pg_basebackup", "-h", "127.0.0.1", "-p", String(otherPort), "-U", "postgres", "-D", otherStandbyDir, "-R");
      conf(otherStandbyDir, "hot_standby = on");
      start(otherStandbyDir, otherStandbyPort);
      try {
        const warned = once(process, "warning");
        const wrong = client(urlOf(primaryPort), { max: 2, replicas: [urlOf(otherStandbyPort)] });
        for (let i = 0; i < 4; i++) assert.equal(await at(wrong, "select inet_server_port() as port"), "primary");
        const [warning] = (await warned) as [Error];
        assert.match(warning.message, /^replicas\[0\] is not a standby of the primary/);

        // With the system identifiers unreadable to the role, it cannot be told apart from a standby of the primary, and is not read on either.
        const otherStandby = client(urlOf(otherStandbyPort), { max: 1 });
        const [{ lsn }] = (await primary.query<{ lsn: string }>("select pg_current_wal_insert_lsn()::text as lsn")) as [{ lsn: string }];
        assert.equal((await otherStandby.query("select 1 where pg_last_wal_replay_lsn() > $1::pg_lsn", [lsn])).length, 1, "further along than the primary");
        await primary.query("revoke execute on function pg_control_system() from public");
        run("psql", "-h", "127.0.0.1", "-p", String(otherPort), "-U", "postgres", "-d", "postgres", "-c", "revoke execute on function pg_control_system() from public");
        try {
          const replicas = [urlOf(otherStandbyPort, "app")];
          for (const make of [
            () => {
              const c = new Postgres(urlOf(primaryPort, "app"), { max: 2, replicas });
              return { port: async () => ((await c.query<{ port: number }>("select inet_server_port() as port")) as [{ port: number }])[0].port, end: () => c.end() };
            },
            () => {
              const c = postgres(urlOf(primaryPort, "app"), { max: 2, replicas, onnotice: () => {} });
              return { port: async () => Number((await c`select inet_server_port() as port`)[0]!.port), end: () => c.end() };
            },
          ]) {
            const unproven = once(process, "warning");
            const c = make();
            try {
              for (let i = 0; i < 4; i++) assert.equal(name(await c.port()), "primary");
              const [w] = (await unproven) as [Error];
              assert.match(w.message, /^replicas\[0\] cannot be proven a standby of the primary, since the primary's system identifier cannot be read\. The role needs EXECUTE on pg_control_system\(\)/);
            } finally {
              await c.end();
            }
          }
        } finally {
          await primary.query("grant execute on function pg_control_system() to public");
        }
      } finally {
        stop(otherStandbyDir, "immediate");
      }
    } finally {
      stop(otherDir, "immediate");
    }
  });

  test("a role refused a function the checks call reads on the primary, never stale, and is told so", { timeout: 120_000 }, async () => {
    const functions: [string, RegExp][] = [
      ["pg_control_system()", /^replicas\[0\] cannot be proven a standby of the primary, since the primary's system identifier cannot be read/],
      ["pg_current_wal_insert_lsn()", /^the primary refused its WAL position \(permission denied for function pg_current_wal_insert_lsn\): every read runs on the primary/],
      ["pg_walfile_name(pg_lsn)", /^the primary refused its WAL position \(permission denied for function pg_walfile_name\)/],
      ["pg_control_checkpoint()", /^replicas\[0\] refused its checks \(permission denied for function pg_control_checkpoint\): its reads run on the primary/],
    ];
    if (version < 19) functions.push(["pg_last_wal_replay_lsn()", /^replicas\[0\] refused its checks \(permission denied for function pg_last_wal_replay_lsn\)/]);
    for (const [fn, says] of functions) {
      await primary.query(`revoke execute on function ${fn} from public`);
      try {
        await replayed();
        const warnings: string[] = [];
        const heard = (w: Error) => warnings.push(w.message);
        process.on("warning", heard);
        try {
          const db = client(urlOf(primaryPort, "app"), { max: 2, replicas: [urlOf(aPort, "app")] });
          const sql = postgres(urlOf(primaryPort, "app"), { max: 2, replicas: [urlOf(aPort, "app")], onnotice: () => {} });
          try {
            for (let i = 1; i <= 10; i++) {
              await primary.query("update counter set v = $1 where id = 7", [i]);
              const [x] = (await db.query<{ v: number; port: number }>("select v, inet_server_port() as port from counter where id = 7")) as [{ v: number; port: number }];
              assert.deepEqual([x.v, name(x.port)], [i, "primary"], fn);
              const [y] = await sql`select v, inet_server_port() as port from counter where id = 7`;
              assert.deepEqual([y!.v, name(y!.port)], [i, "primary"], fn);
            }
          } finally {
            await Promise.all([db.end(), sql.end()]);
          }
          await sleep(10);
        } finally {
          process.off("warning", heard);
        }
        // Once for each client, not once for each read.
        assert.equal(warnings.filter((w) => says.test(w)).length, 2, `${fn}: ${JSON.stringify(warnings)}`);
      } finally {
        await primary.query(`grant execute on function ${fn} to public`);
      }
    }
    await replayed();
  });

  test("a read a replica cancels for a deadlock with recovery runs again on the primary", { timeout: 120_000 }, async () => {
    // b's replay waits for a buffer pin a read holds while the read waits for a lock replay holds: the read gets 40P01 at once.
    await primary.query("create table pinned (id int primary key, v int not null)");
    await primary.query("insert into pinned select g, 0 from generate_series(1, 200) g");
    await primary.query("create table locked (n int)");
    await primary.query("create function pin_then_lock(seconds float8) returns int language plpgsql as $$ declare n int; begin perform pg_sleep(seconds); execute 'select count(*) from locked' into n; return n; end $$");
    await b.query("alter system set max_standby_streaming_delay = '30s'");
    await b.query("alter system set deadlock_timeout = '5s'");
    await b.query("select pg_reload_conf()");
    const db = client(urlOf(primaryPort), { max: 2, replicas: [urlOf(bPort)] });
    const sql = postgres(urlOf(primaryPort), { max: 2, replicas: [urlOf(bPort)], onnotice: () => {} });
    try {
      const raised = () => readFileSync(`${bDir}.log`, "utf8").split("User transaction caused buffer deadlock with recovery").length - 1;
      for (const [read, port] of [
        [
          async () => ((await db.query<{ port: number; n: number }>("select inet_server_port() as port, pin_then_lock(1.5) as n from pinned where id = 1")) as [{ port: number; n: number }])[0],
          async () => ((await db.query<{ port: number }>("select inet_server_port() as port")) as [{ port: number }])[0].port,
        ],
        [
          async () => (await sql`select inet_server_port() as port, pin_then_lock(1.5) as n from pinned where id = 1`)[0] as { port: number; n: number },
          async () => Number((await sql`select inet_server_port() as port`)[0]!.port),
        ],
      ] as const) {
        // Fresh tuple versions on the page the read pins, for VACUUM (FREEZE) to log a record whose replay needs that page's cleanup lock.
        await primary.query("update pinned set v = v + 1");
        await replayed();
        // Its logins' WAL replayed too, so that the read is b's.
        await until("the client reads on b", async () => name(await port()) === "b", 10_000);
        const before = raised();
        const t0 = performance.now();
        const reading = read();
        reading.catch(() => {});
        await sleep(300);
        let release!: () => void;
        const held = new Promise<void>((r) => (release = r));
        const locking = primary.transaction(async (tx) => {
          await tx.query("lock table locked in access exclusive mode");
          await held;
        });
        await sleep(100);
        const vacuum = primary.query("vacuum (freeze) pinned");
        // Run again on the primary, the read meets the lock there too, until it is released.
        await sleep(2600);
        release();
        await Promise.all([locking, vacuum]);
        const row = await reading;
        assert.deepEqual([name(row.port), row.n], ["primary", 0]);
        assert.equal(raised(), before + 1, "b cancelled it for a deadlock with recovery");
        assert.ok(performance.now() - t0 > 1400);
      }
    } finally {
      await Promise.all([db.end(), sql.end()]);
      await b.query("alter system reset max_standby_streaming_delay");
      await b.query("alter system reset deadlock_timeout");
      await b.query("select pg_reload_conf()");
    }
    await replayed();
  });

  test("a replica following a standby promoted while the primary still runs is never read on", { timeout: 120_000 }, async () => {
    // The other primary, its standby, and a standby of that standby, which follows it onto its new timeline once it is promoted.
    const otherDir = join(root, "fork");
    const forkDir = join(root, "fork-promoted");
    const cascadeDir = join(root, "fork-cascade");
    const cascadePort = base + 5;
    run("initdb", "-D", otherDir, "-U", "postgres", "--auth=trust", "-E", "UTF8", "--locale=C");
    conf(otherDir, "wal_level = replica", "max_wal_senders = 4", "listen_addresses = '127.0.0.1'", "wal_receiver_status_interval = 1s");
    start(otherDir, otherPort);
    const started = [otherDir];
    try {
      const other = client(urlOf(otherPort), { max: 2 });
      await other.query("create table forked (id int primary key, v int not null)");
      await other.query("insert into forked values (1, 0)");
      run("pg_basebackup", "-h", "127.0.0.1", "-p", String(otherPort), "-U", "postgres", "-D", forkDir, "-R");
      conf(forkDir, "hot_standby = on");
      start(forkDir, otherStandbyPort);
      started.push(forkDir);
      run("pg_basebackup", "-h", "127.0.0.1", "-p", String(otherStandbyPort), "-U", "postgres", "-D", cascadeDir, "-R");
      conf(cascadeDir, "hot_standby = on");
      start(cascadeDir, cascadePort);
      started.push(cascadeDir);
      const cascade = client(urlOf(cascadePort), { max: 1 });
      const [{ lsn }] = (await other.query<{ lsn: string }>("select pg_current_wal_insert_lsn()::text as lsn")) as [{ lsn: string }];
      await until("the cascade replays", async () => (await cascade.query("select 1 where pg_last_wal_replay_lsn() >= $1::pg_lsn", [lsn])).length > 0);
      // The standby is promoted with its old primary still up, and writes far past that primary's position, which the cascade replays on the new timeline.
      run("pg_ctl", "-D", forkDir, "-w", "promote");
      const promoted = client(urlOf(otherStandbyPort), { max: 1 });
      for (let i = 0; i < 3; i++) {
        await promoted.query("select pg_switch_wal()");
        await promoted.query(`create table forked_${i} as select generate_series(1, 1000) g`);
      }
      const [{ ahead }] = (await promoted.query<{ ahead: string }>("select pg_current_wal_insert_lsn()::text as ahead")) as [{ ahead: string }];
      await until("the cascade follows the new timeline past the old primary", async () => (await cascade.query("select 1 from pg_stat_wal_receiver where received_tli = 2 and pg_last_wal_replay_lsn() >= $1::pg_lsn", [ahead])).length > 0, 60_000);
      const forked = client(urlOf(otherPort), { max: 2, replicas: [urlOf(cascadePort)] });
      for (let i = 1; i <= 8; i++) {
        await forked.query("update forked set v = $1 where id = 1", [i]);
        const [row] = (await forked.query<{ port: number; v: number }>("select inet_server_port() as port, v from forked where id = 1")) as [{ port: number; v: number }];
        assert.deepEqual(row, { port: otherPort, v: i });
      }
    } finally {
      for (const d of started.reverse()) {
        try {
          stop(d, "immediate");
        } catch {}
      }
    }
  });

  test("a client without replicas runs everything on its own server, as before", async () => {
    const plain = client(urlOf(primaryPort), { max: 2 });
    for (let i = 0; i < 4; i++) assert.equal(await at(plain, "select inet_server_port() as port"), "primary");
    assert.equal(await at(client(urlOf(primaryPort), { max: 2, replicas: [] }), "select inet_server_port() as port"), "primary");
    assert.throws(() => new Postgres(urlOf(primaryPort), { replicas: urlOf(aPort) as unknown as string[] }), TypeError);
    assert.throws(() => new Postgres(urlOf(primaryPort), { replicas: [""] }), TypeError);
  });
});
