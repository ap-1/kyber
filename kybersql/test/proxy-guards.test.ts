// kyber.watch_exec, which kyber-proxy runs each live query through, held to the worker's rules: the
// position a run reports covers only commits its rows show; a run writes nothing and leaves nothing
// on the session it ran in; it runs as its role's own session; a transaction that wrote before the
// run's watch locks were in place still reaches the query when it commits; and the proxy runs
// nothing for a client Postgres has not authenticated.
//
// KYBER_CORE_PG (a patched Postgres, the commit ring) or KYBER_TEST_PG names the server, on which
// the database kyber_test_guards is made and dropped. The cases that need the commit ring skip
// without it, and those that need kyber-proxy skip until `cargo build --release` in proxy/.
import assert from "node:assert/strict";
import { execFile, spawn, type ChildProcess } from "node:child_process";
import fs from "node:fs";
import net from "node:net";
import path from "node:path";
import { promisify } from "node:util";
import { after, before, describe, test } from "node:test";
import { Postgres } from "../src/index.ts";
import { KyberProxyClient } from "../src/proxy.ts";
import { dropWithWorker, liveSkip } from "./helpers.ts";

const serverUrl = process.env.KYBER_CORE_PG ?? process.env.KYBER_TEST_PG;
const skip = await liveSkip(serverUrl);
const proxyBin = process.env.KYBER_PROXY_BIN ?? path.resolve(import.meta.dirname, "../../proxy/target/release/kyber-proxy");
const skipProxy = skip || (fs.existsSync(proxyBin) ? false : "kyber-proxy binary is not built");
// What a case that needs the commit ring says on a server without it: CI allows the first, and the second is a server set up wrong.
const noRing = process.env.KYBER_CORE_PG ? "the server KYBER_CORE_PG names has no commit ring" : "KYBER_CORE_PG is not set";
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const run = promisify(execFile);

/** A port nothing listens on. */
async function freePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const s = net.createServer();
    s.once("error", reject);
    s.listen(0, "127.0.0.1", () => {
      const port = (s.address() as net.AddressInfo).port;
      s.close(() => resolve(port));
    });
  });
}

async function waitForPort(port: number, timeoutMs = 10000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const up = await new Promise<boolean>((resolve) => {
      const s = net.createConnection({ host: "127.0.0.1", port }, () => {
        s.destroy();
        resolve(true);
      });
      s.once("error", () => resolve(false));
    });
    if (up) return;
    await sleep(50);
  }
  throw new Error(`nothing listened on port ${port}`);
}

describe("kyber.watch_exec and kyber-proxy hold to the worker's rules", { skip }, () => {
  const name = "kyber_test_guards";
  const dbUrl = serverUrl ? Object.assign(new URL(serverUrl), { pathname: `/${name}` }).href : "";
  const admin = new Postgres(serverUrl!, { max: 1 });
  let db: Postgres;
  let ring = false;
  const proxies: ChildProcess[] = [];
  const clients: KyberProxyClient[] = [];

  async function watchExec(conn: Postgres, sql: string, role: string | null = null): Promise<any> {
    const roleSql = role === null ? "null" : `'${role}'::regrole`;
    const [{ j }] = (await conn.query<{ j: string }>(
      `select kyber.watch_exec(${Math.floor(Math.random() * 1e9) + 1}, $$${sql}$$, null, null, ${roleSql})::text as j`,
    )) as [{ j: string }];
    return JSON.parse(j);
  }

  async function startProxy(...flags: string[]): Promise<number> {
    const port = await freePort();
    const p = spawn(proxyBin, ["--pg", dbUrl, "--listen", `127.0.0.1:${port}`, "--executors", "2", ...flags], { stdio: ["ignore", "ignore", "pipe"] });
    p.stderr!.on("data", () => {});
    proxies.push(p);
    await waitForPort(port);
    return port;
  }

  before(async () => {
    await dropWithWorker(admin, name);
    await admin.query(`create database ${name} template template0`);
    db = new Postgres(dbUrl, { max: 4 });
    await db.query("create extension kyber");
    const [{ info }] = (await db.query<{ info: string }>("select kyber.core_info()::text as info")) as [{ info: string }];
    ring = JSON.parse(info).core_hooks === true;
    if (ring) await db.query("select kyber.core_enable(true)");
  });

  after(async () => {
    for (const c of clients) c.close();
    await Promise.all(proxies.map((p) => (p.exitCode !== null || p.signalCode !== null ? null : new Promise((r) => (p.once("exit", r), p.kill("SIGTERM"))))));
    await db?.end();
    // Without the ring, a proxy's feed holds a temporary slot in the database, which keeps DROP DATABASE out until its session has ended.
    for (let t = 0; t < 200; t++) {
      const held = await admin.query(
        `select 1 from pg_replication_slots s join pg_stat_activity a on a.pid = s.active_pid where s.database = '${name}' and a.backend_type = 'client backend'`,
      );
      if (held.length === 0) break;
      await sleep(50);
    }
    await dropWithWorker(admin, name);
    await admin.end();
  });

  test("the position a run reports covers only commits its rows show", async (t) => {
    if (!ring) return t.skip(noRing);
    await db.query("create table guard_pos (id int primary key)");
    await db.query("grant select on guard_pos to public");
    const watcher = new Postgres(dbUrl, { max: 1 });
    const writer = new Postgres(dbUrl, { max: 1 });
    try {
      // The calling statement's snapshot is taken before the sleep; the insert commits during it.
      const pending = watcher.query<{ j: string }>(
        "with s as materialized (select pg_sleep(0.4)) select kyber.watch_exec(7, 'select id from guard_pos order by id', null, null, null)::text as j from s",
      );
      await sleep(150);
      await writer.query("insert into guard_pos values (1)");
      const [{ info }] = (await writer.query<{ info: string }>("select kyber.core_info()::text as info")) as [{ info: string }];
      const committed = BigInt(JSON.parse(info).latest_csn);
      const [{ j }] = (await pending) as [{ j: string }];
      const r = JSON.parse(j);
      if (BigInt(r.csn) >= committed) assert.deepEqual(r.rows, [["1"]], `the run reports position ${r.csn}, past the insert's ${committed}, so its rows must show it`);
      await watcher.query("select kyber.watch_unregister(7)").catch(() => {});
    } finally {
      await watcher.end();
      await writer.end();
    }
  });

  test("a run writes nothing, through any function it calls", async () => {
    await db.query("create table guard_log (n int)");
    await db.query("create function guard_write() returns int language plpgsql as $$ begin insert into guard_log values (1); return 1; end $$");
    await assert.rejects(watchExec(db, "select guard_write()"), /cannot write|read-only/);
    const [{ n }] = (await db.query<{ n: number }>("select count(*)::int as n from guard_log")) as [{ n: number }];
    assert.equal(n, 0);
  });

  test("a run leaves nothing on the session that ran it, for the next subscriber's run there", async () => {
    // kyber-proxy runs every subscriber's live queries on a few connections, as the worker does in its one session.
    await db.query("create function guard_prepare() returns int language plpgsql as $$ begin execute 'prepare guard_p as select 1'; return 1; end $$");
    await db.query("create function guard_cursor() returns int language plpgsql as $$ begin execute 'declare guard_c cursor with hold for select 1'; return 1; end $$");
    await db.query("create function guard_temp() returns int language plpgsql as $$ begin create temp table guard_tmp (x int); return 1; end $$");
    await db.query("create function guard_lock() returns int language plpgsql as $$ begin perform pg_advisory_lock(4242); return 1; end $$");
    const one = new Postgres(dbUrl, { max: 1 });
    const count = async (sql: string) => ((await one.query<{ n: number }>(`select count(*)::int as n from ${sql}`)) as [{ n: number }])[0].n;
    try {
      for (const f of ["guard_prepare", "guard_cursor", "guard_temp", "guard_lock"]) await watchExec(one, `select ${f}()`).catch(() => {});
      assert.equal(await count("pg_prepared_statements where name = 'guard_p'"), 0, "a statement a run prepared");
      assert.equal(await count("pg_cursors where name = 'guard_c'"), 0, "a cursor a run held, whose rows another subscriber's run could fetch");
      assert.equal(await count("pg_class where relname = 'guard_tmp'"), 0, "a temporary table a run made");
      assert.equal(await count("pg_locks where locktype = 'advisory' and pid = pg_backend_pid()"), 0, "an advisory lock a run took, even one whose call the run was then refused");
    } finally {
      await one.end();
    }
  });

  test("a transaction that wrote before a run's watch locks reaches the query when it commits", { skip: skipProxy }, async (t) => {
    if (!ring) return t.skip(noRing);
    await db.query("create table guard_settle (id int primary key)");
    const port = await startProxy();
    const client = await KyberProxyClient.connect("127.0.0.1", port, { user: "postgres", password: "" });
    clients.push(client);
    const writer = new Postgres(dbUrl, { max: 1 });
    try {
      let release!: () => void;
      const released = new Promise<void>((r) => (release = r));
      let inserted!: () => void;
      const didInsert = new Promise<void>((r) => (inserted = r));
      const tx = writer.transaction(async (q) => {
        await q.query("insert into guard_settle values (1)");
        inserted();
        await released;
      });
      await didInsert;
      const deltas: unknown[] = [];
      const h = await client.watch("select id from guard_settle order by id", [], { onDelta: (d) => deltas.push(d) });
      assert.deepEqual(h.rows, []);
      release();
      await tx;
      const deadline = Date.now() + 3000;
      while (Date.now() < deadline && h.rows.length === 0) await sleep(25);
      assert.deepEqual(h.rows, [["1"]], "the commit reached the live query");
      await h.close();
    } finally {
      await writer.end();
    }
  });

  test("the proxy runs nothing for a client Postgres has not authenticated", { skip: skipProxy }, async () => {
    const port = await startProxy();
    const psql = path.join(execPath(), "psql");
    const as = (user: string, password: string, sql: string) =>
      run(psql, ["-h", "127.0.0.1", "-p", String(port), "-U", user, "-d", name, "-XAtc", sql], { env: { ...process.env, PGPASSWORD: password, PGCONNECT_TIMEOUT: "5" } });
    await assert.rejects(as("kyber_scram", "wrong", "select current_user"), "a wrong password is refused");
    const { stdout } = await as("kyber_scram", "secret", "select current_user");
    assert.equal(stdout.trim(), "kyber_scram", "a statement runs as the client, not as the proxy's own user");

    // The binary protocol: nothing before a sign-in, and a sign-in Postgres refuses ends the connection.
    assert.match(await unsignedReply(port), /HELLO/, "a frame before the HELLO is answered with an error alone");
    await assert.rejects(KyberProxyClient.connect("127.0.0.1", port, { user: "kyber_scram", password: "wrong" }), /password/);
    const scram = await KyberProxyClient.connect("127.0.0.1", port, { user: "kyber_scram", password: "secret" });
    clients.push(scram);
    const h = await scram.watch("select current_user::text");
    assert.deepEqual(h.rows, [["kyber_scram"]], "a watch runs as the client");
    await h.close();
    await assert.rejects(scram.watch("select 1", [], { asRole: "postgres" }), /permission|role/i, "a client may watch only as a role it could SET ROLE to");

    // A role's name is its exact name: "GuardCase" is not the role guardcase.
    await admin.query(`drop role if exists "GuardCase"`);
    await admin.query(`drop role if exists guardcase`);
    await admin.query(`create role "GuardCase" login`);
    await admin.query(`create role guardcase login`);
    try {
      const mixed = await KyberProxyClient.connect("127.0.0.1", port, { user: "GuardCase" });
      clients.push(mixed);
      const m = await mixed.watch("select current_user::text");
      assert.deepEqual(m.rows, [["GuardCase"]]);
      await m.close();
      mixed.close();
    } finally {
      await sleep(100);
      await admin.query(`drop role if exists "GuardCase"`).catch(() => {});
      await admin.query(`drop role if exists guardcase`).catch(() => {});
    }
  });

  /** The view's JSON from kyber.ivm_agg_register or kyber.ivm_agg_sync, and its one group's value. */
  async function ivm(conn: Postgres, sql: string): Promise<{ overrun?: boolean; settle?: { xip: number[] }; value: number }> {
    const [{ j }] = (await conn.query<{ j: string }>(`select ${sql}::text as j`)) as [{ j: string }];
    const reply = JSON.parse(j);
    return { ...reply, value: Object.values(reply.groups as Record<string, number>)[0]! };
  }

  test("an aggregate kept by Z-Set IVM takes a commit made while it registers", async (t) => {
    if (!ring) return t.skip(noRing);
    await db.query("create table guard_ivm (id int primary key, amount int not null)");
    await db.query("insert into guard_ivm values (1, 10)");
    // The views live in the session that registers them.
    const session = new Postgres(dbUrl, { max: 1 });
    const writer = new Postgres(dbUrl, { max: 1 });
    try {
      const pending = ivm(session, "(with s as materialized (select pg_sleep(0.4)) select kyber.ivm_agg_register(99, 'guard_ivm'::regclass, 'sum', 'amount', null, null) from s)");
      await sleep(150);
      await writer.query("insert into guard_ivm values (2, 5)");
      await pending;
      assert.equal((await ivm(session, "kyber.ivm_agg_sync(99)")).value, 15, "the sum takes the insert made while the view registered");
    } finally {
      await session.query("select kyber.ivm_agg_unregister(99)").catch(() => {});
      await session.end();
      await writer.end();
    }
  });

  test("an aggregate kept by Z-Set IVM is stale once a transaction that wrote before its watch commits", async (t) => {
    if (!ring) return t.skip(noRing);
    await db.query("create table guard_ivm_open (id int primary key, amount int not null)");
    await db.query("insert into guard_ivm_open values (1, 10)");
    const session = new Postgres(dbUrl, { max: 1 });
    const writer = new Postgres(dbUrl, { max: 1 });
    try {
      // Its first insert is before the table is watched, so the ring has only the second; its commit is after the scan.
      let registered: Awaited<ReturnType<typeof ivm>> | undefined;
      await writer.transaction(async (q) => {
        await q.query("insert into guard_ivm_open values (2, 5)");
        registered = await ivm(session, "kyber.ivm_agg_register(98, 'guard_ivm_open'::regclass, 'sum', 'amount', null, null)");
        await q.query("insert into guard_ivm_open values (3, 7)");
      });
      assert.equal(registered!.value, 10);
      assert.equal(registered!.settle?.xip.length, 1, "the open transaction is named, for its commit to reach the query");
      assert.equal((await ivm(session, "kyber.ivm_agg_sync(98)")).overrun, true, "its commit leaves the view stale, not short by 5");
    } finally {
      await session.query("select kyber.ivm_agg_unregister(98)").catch(() => {});
      await session.end();
      await writer.end();
    }
  });

  test("aggregates kept by Z-Set IVM, registered while commits land, count each commit once", async (t) => {
    if (!ring) return t.skip(noRing);
    await db.query("create table guard_ivm_busy (id serial primary key, amount int not null)");
    const session = new Postgres(dbUrl, { max: 1 });
    const writers = Array.from({ length: 3 }, () => new Postgres(dbUrl, { max: 1 }));
    const views: number[] = [];
    let writing = true;
    try {
      let started = 0;
      const load = Promise.all(
        writers.map(async (w) => {
          await w.query("insert into guard_ivm_busy (amount) values (1)");
          started++;
          while (writing) await w.query("insert into guard_ivm_busy (amount) values (1)");
        }),
      );
      while (started < writers.length) await sleep(5);
      // Each registered at a different moment of the load, for at least half a second.
      const until = Date.now() + 500;
      while (views.length < 20 || Date.now() < until) {
        const id = 200 + views.length;
        views.push(id);
        await ivm(session, `kyber.ivm_agg_register(${id}, 'guard_ivm_busy'::regclass, 'sum', 'amount', null, null)`);
        await ivm(session, `kyber.ivm_agg_sync(${id})`);
      }
      writing = false;
      await load;
      const [{ n }] = (await db.query<{ n: number }>("select count(*)::int as n from guard_ivm_busy")) as [{ n: number }];
      let exact = 0;
      for (const id of views) {
        const synced = await ivm(session, `kyber.ivm_agg_sync(${id})`);
        // A view a transaction of the load left stale says so, and the proxy runs its query instead.
        if (synced.overrun) continue;
        assert.equal(synced.value, n, `view ${id} counts every insert once`);
        exact++;
      }
      assert.ok(exact >= views.length / 2, `${exact} of ${views.length} views kept up`);
    } finally {
      writing = false;
      for (const id of views) await session.query(`select kyber.ivm_agg_unregister(${id})`).catch(() => {});
      await session.end();
      for (const w of writers) await w.end();
    }
  });

  test("through kyber-proxy --ivm, an aggregate ends at the table's sum after a transaction that wrote before its watch", { skip: skipProxy }, async (t) => {
    if (!ring) return t.skip(noRing);
    await db.query("create table guard_ivm_proxy (id int primary key, amount int not null)");
    await db.query("insert into guard_ivm_proxy values (1, 10)");
    const port = await startProxy("--ivm");
    const client = await KyberProxyClient.connect("127.0.0.1", port, { user: "postgres", password: "" });
    clients.push(client);
    const writer = new Postgres(dbUrl, { max: 1 });
    try {
      let h: Awaited<ReturnType<typeof client.watch>> | undefined;
      await writer.transaction(async (q) => {
        await q.query("insert into guard_ivm_proxy values (2, 5)");
        h = await client.watch("select sum(amount) from guard_ivm_proxy", []);
        await q.query("insert into guard_ivm_proxy values (3, 7)");
      });
      const deadline = Date.now() + 5000;
      while (Date.now() < deadline && h!.rows[0]?.[0] !== "22") await sleep(25);
      assert.equal(h!.rows[0]?.[0], "22", "the sum takes both of the transaction's inserts");
      await h!.close();
    } finally {
      await writer.end();
    }
  });

  test("states through the proxy are each a state Postgres could return, and end at a fresh run's", { skip: skipProxy }, async () => {
    await db.query("create table guard_acct (id int primary key, balance int not null)");
    await db.query("insert into guard_acct select g, 100 from generate_series(1, 20) g");
    const total = 2000;
    const port = await startProxy();
    const client = await KyberProxyClient.connect("127.0.0.1", port, { user: "postgres", password: "" });
    clients.push(client);
    const sums: number[] = [];
    const sumOf = (rows: (string | null)[][]) => rows.reduce((s, r) => s + Number(r[1]), 0);
    const h = await client.watch("select id, balance from guard_acct order by id", [], {
      onDelta: () => sums.push(sumOf(h.rows)),
    });
    sums.push(sumOf(h.rows));
    const writers = Array.from({ length: 4 }, () => new Postgres(dbUrl, { max: 1 }));
    try {
      await Promise.all(
        writers.map(async (w, i) => {
          for (let n = 0; n < 150; n++) {
            const a = 1 + ((n * 7 + i) % 20);
            const b = 1 + ((n * 11 + i * 3 + 5) % 20);
            if (a === b) continue;
            // Rows in id order, so that no two writers wait on each other.
            const [lo, hi, dlo] = a < b ? [a, b, -1] : [b, a, 1];
            await w.transaction(async (q) => {
              await q.query(`update guard_acct set balance = balance + ${dlo} where id = ${lo}`);
              await q.query(`update guard_acct set balance = balance - ${dlo} where id = ${hi}`);
            });
          }
        }),
      );
      const fresh = (await db.query<{ id: number; balance: number }>("select id::text, balance::text from guard_acct order by guard_acct.id")).map((r: any) => [r.id, r.balance]);
      const deadline = Date.now() + 5000;
      while (Date.now() < deadline && JSON.stringify(h.rows) !== JSON.stringify(fresh)) await sleep(25);
      assert.deepEqual(h.rows, fresh, "the last state is a fresh run's");
      assert.deepEqual(sums.filter((s) => s !== total), [], "every state delivered sums as every state Postgres can return does");
    } finally {
      await h.close();
      for (const w of writers) await w.end();
    }
  });

  test("exit_on_error is blocked in kyber.watch_exec and cannot kill executor backends", async () => {
    const one = new Postgres(dbUrl, { max: 1 });
    try {
      const [{ pid: pid0 }] = (await one.query<{ pid: number }>("select pg_backend_pid() as pid")) as [{ pid: number }];
      const [{ j }] = (await one.query<{ j: string }>(
        "select kyber.watch_exec(8801, $$select current_setting('exit_on_error')$$, null, array['exit_on_error', 'on'], null)::text as j",
      )) as [{ j: string }];
      assert.deepEqual(JSON.parse(j).rows, [["off"]], "exit_on_error must remain off in watch_exec");

      await assert.rejects(
        one.query("select kyber.watch_exec(8802, 'select 1/0', null, array['exit_on_error', 'on'], null)"),
        /division by zero/,
      );
      const [{ pid: pid1 }] = (await one.query<{ pid: number }>("select pg_backend_pid() as pid")) as [{ pid: number }];
      assert.equal(pid1, pid0, "watch_exec with exit_on_error=on must NOT kill the Postgres backend");
    } finally {
      await one.end();
    }
  });

  test("SAVEPOINT subxid settle race delivers commits across worker, kyber-proxy, and kyber-proxy --ivm", { skip: skipProxy }, async (t) => {
    if (!ring) return t.skip(noRing);
    await db.query("create table guard_subxid (id int primary key, val int not null)");
    await db.query("create table guard_subxid_other (id int primary key)");
    await db.query("insert into guard_subxid values (1, 10)");

    const portNoIvm = await startProxy();
    const portIvm = await startProxy("--ivm");
    const cPlain = await KyberProxyClient.connect("127.0.0.1", portNoIvm, { user: "postgres", password: "" });
    const cIvm = await KyberProxyClient.connect("127.0.0.1", portIvm, { user: "postgres", password: "" });
    clients.push(cPlain, cIvm);

    const writer = new Postgres(dbUrl, { max: 1 });
    const workerLive = await db.watch<{ id: number; val: number }>(
      "select id, val from guard_subxid order by id",
      [],
      { key: (r) => r.id },
    );
    await workerLive.close();

    try {
      let updated!: () => void;
      const didUpdate = new Promise<void>((r) => (updated = r));
      let release!: () => void;
      const released = new Promise<void>((r) => (release = r));

      const tx = writer.transaction(async (q) => {
        await q.query("update guard_subxid set val = 99 where id = 1");
        updated();
        await released;
        await q.query("savepoint sp1");
        await q.query("insert into guard_subxid_other values (1)");
        await q.query("release savepoint sp1");
      });
      await didUpdate;

      const live = await db.watch<{ id: number; val: number }>(
        "select id, val from guard_subxid order by id",
        [],
        { key: (r) => r.id },
      );
      assert.deepEqual(live.data, [{ id: 1, val: 10 }]);

      const hPlain = await cPlain.watch("select id, val from guard_subxid order by id", []);
      const hIvm = await cIvm.watch("select sum(val) from guard_subxid", []);
      assert.deepEqual(hPlain.rows, [["1", "10"]]);
      assert.deepEqual(hIvm.rows, [["10"]]);

      release();
      await tx;

      await live.sync();
      await cPlain.sync();
      await cIvm.sync();

      assert.deepEqual(live.data, [{ id: 1, val: 99 }], "Gear 2 worker must catch SAVEPOINT commit");
      assert.deepEqual(hPlain.rows, [["1", "99"]], "kyber-proxy must catch SAVEPOINT commit");
      assert.deepEqual(hIvm.rows, [["99"]], "kyber-proxy --ivm must catch SAVEPOINT commit");

      await live.close();
      await hPlain.close();
      await hIvm.close();
    } finally {
      await writer.end();
    }
  });

  test("PG wire v3 honors StartupMessage options, session SET ROLE/search_path/app.*/TimeZone on WATCH, and real ReadyForQuery status", { skip: skipProxy }, async () => {
    const port = await startProxy();
    await admin.query("drop role if exists pgw_app");
    await admin.query("drop role if exists pgw_role_a");
    await admin.query("drop role if exists pgw_role_b");
    await admin.query("create role pgw_role_a nologin");
    await admin.query("create role pgw_role_b nologin");
    await admin.query("create role pgw_app login in role pgw_role_a, pgw_role_b");

    await db.query("create schema pgw_ta");
    await db.query("create schema pgw_tb");
    await db.query("create table public.pgw_sch (id int primary key, src text)");
    await db.query("insert into public.pgw_sch values (1, 'public')");
    await db.query("create table pgw_ta.pgw_sch (id int primary key, src text)");
    await db.query("insert into pgw_ta.pgw_sch values (1, 'tenant_a')");
    await db.query("create table pgw_tb.pgw_sch (id int primary key, src text)");
    await db.query("insert into pgw_tb.pgw_sch values (1, 'tenant_b')");
    await db.query("grant usage on schema pgw_ta, pgw_tb to pgw_app, pgw_role_a, pgw_role_b");
    await db.query("grant select on public.pgw_sch, pgw_ta.pgw_sch, pgw_tb.pgw_sch to pgw_app, pgw_role_a, pgw_role_b");
    await db.query("create table public.pgw_app_only (id int primary key)");
    await db.query("insert into public.pgw_app_only values (1)");
    await db.query("grant select on public.pgw_app_only to pgw_app");

    await db.query("create table public.pgw_rls (id int primary key, tenant text not null, owner_role text not null, body text not null)");
    await db.query("insert into public.pgw_rls values (1, 'a', 'pgw_role_a', 'secret-a'), (2, 'b', 'pgw_role_b', 'secret-b')");
    await db.query("grant select on public.pgw_rls to pgw_app, pgw_role_a, pgw_role_b");
    await db.query("alter table public.pgw_rls enable row level security");
    await db.query("create policy p_rls on public.pgw_rls for select to pgw_app, pgw_role_a, pgw_role_b using (tenant = current_setting('app.tenant', true) and (current_user = owner_role or current_user = 'pgw_app'))");

    const connA = await pgWireConnect(port, {
      user: "pgw_app",
      database: name,
      options: "-c TimeZone=Asia/Tokyo",
    });
    const connB = await pgWireConnect(port, {
      user: "pgw_app",
      database: name,
    });
    try {
      // 1. StartupMessage options (-c TimeZone=Asia/Tokyo) apply to BOTH passthrough and WATCH!
      const tzShow = await connA.query("SHOW TimeZone");
      assert.equal(tzShow.rows[0]?.[0], "Asia/Tokyo");
      assert.equal(tzShow.readyStatus, "I");
      const tzWatch = await connA.query("WATCH SELECT current_setting('TimeZone')");
      assert.equal(tzWatch.rows[0]?.[0], "Asia/Tokyo");

      // 2. ReadyForQuery reflects real PG transaction state: 'T' in BEGIN, 'E' on error, 'I' after ROLLBACK
      const qBegin = await connA.query("BEGIN");
      assert.equal(qBegin.readyStatus, "T", "BEGIN must emit ReadyForQuery 'T'");
      const qErr = await connA.query("SELECT 1/0");
      assert.ok(qErr.error?.includes("division by zero"));
      assert.equal(qErr.readyStatus, "E", "failed statement in tx must emit ReadyForQuery 'E'");
      const qRb = await connA.query("ROLLBACK");
      assert.equal(qRb.readyStatus, "I", "ROLLBACK must emit ReadyForQuery 'I'");

      // 3. SET ROLE, SET app.tenant, SET search_path isolate WATCH and never share deduplicated results
      await connA.query("SET ROLE pgw_role_a");
      await connA.query("SET app.tenant = 'a'");
      await connA.query("SET search_path = pgw_ta, public");

      await connB.query("SET ROLE pgw_role_b");
      await connB.query("SET app.tenant = 'b'");
      await connB.query("SET search_path = pgw_tb, public");

      const roleA = await connA.query("WATCH SELECT current_user::text");
      const roleB = await connB.query("WATCH SELECT current_user::text");
      assert.deepEqual(roleA.rows, [["pgw_role_a"]], "WATCH must run as SET ROLE pgw_role_a, not login user pgw_app");
      assert.deepEqual(roleB.rows, [["pgw_role_b"]], "WATCH must run as SET ROLE pgw_role_b");

      const rlsA = await connA.query("WATCH SELECT id, body FROM public.pgw_rls ORDER BY id");
      const rlsB = await connB.query("WATCH SELECT id, body FROM public.pgw_rls ORDER BY id");
      assert.deepEqual(rlsA.rows, [["1", "secret-a"]]);
      assert.deepEqual(rlsB.rows, [["2", "secret-b"]]);

      const schA = await connA.query("WATCH SELECT src FROM pgw_sch ORDER BY id");
      const schB = await connB.query("WATCH SELECT src FROM pgw_sch ORDER BY id");
      assert.equal(schA.error, undefined);
      assert.equal(schB.error, undefined);
      assert.deepEqual(schA.rows, [["tenant_a"]]);
      assert.deepEqual(schB.rows, [["tenant_b"]]);

      // Privilege drop check: pgw_app has SELECT on pgw_app_only, but after SET ROLE pgw_role_a, WATCH must be denied!
      const denied = await connA.query("WATCH SELECT id FROM public.pgw_app_only");
      assert.ok(denied.error && /permission denied/i.test(denied.error), `expected permission denied after SET ROLE, got: ${JSON.stringify(denied)}`);
    } finally {
      connA.close();
      connB.close();
      await db.query("drop table if exists public.pgw_app_only, public.pgw_rls, public.pgw_sch, pgw_ta.pgw_sch, pgw_tb.pgw_sch").catch(() => {});
      await db.query("drop schema if exists pgw_ta, pgw_tb").catch(() => {});
      await admin.query("drop role if exists pgw_app, pgw_role_a, pgw_role_b").catch(() => {});
    }
  });
});

/** Minimal raw PG wire v3 SimpleQuery client to inspect StartupMessage, WATCH, and exact ReadyForQuery bytes. */
async function pgWireConnect(
  port: number,
  params: Record<string, string>,
): Promise<{
  query(sql: string): Promise<{ rows: (string | null)[][]; readyStatus: string; error?: string | undefined }>;
  close(): void;
}> {
  const sock = net.createConnection({ host: "127.0.0.1", port });
  await new Promise<void>((resolve, reject) => {
    sock.once("connect", resolve);
    sock.once("error", reject);
  });

  let buf = Buffer.alloc(0);
  let waiter: (() => void) | null = null;
  let closed = false;
  sock.on("data", (chunk: Buffer) => {
    buf = Buffer.concat([buf, chunk]);
    if (waiter) {
      const w = waiter;
      waiter = null;
      w();
    }
  });
  sock.on("close", () => {
    closed = true;
    if (waiter) {
      const w = waiter;
      waiter = null;
      w();
    }
  });

  async function readMsg(): Promise<{ type: string; body: Buffer }> {
    while (true) {
      if (buf.length >= 5) {
        const len = buf.readUInt32BE(1);
        if (buf.length >= 1 + len) {
          const type = String.fromCharCode(buf[0]!);
          const body = buf.subarray(5, 1 + len);
          buf = buf.subarray(1 + len);
          return { type, body };
        }
      }
      if (closed) throw new Error("pg wire socket closed");
      await new Promise<void>((r) => (waiter = r));
    }
  }

  // Build StartupMessage
  const parts: Buffer[] = [];
  for (const [k, v] of Object.entries(params)) {
    parts.push(Buffer.from(`${k}\0${v}\0`, "utf8"));
  }
  parts.push(Buffer.from([0]));
  const body = Buffer.concat(parts);
  const hdr = Buffer.alloc(8);
  hdr.writeUInt32BE(8 + body.length, 0);
  hdr.writeUInt32BE(196608, 4);
  sock.write(Buffer.concat([hdr, body]));

  while (true) {
    const m = await readMsg();
    if (m.type === "E") throw new Error(`PG startup error: ${m.body.toString("utf8")}`);
    if (m.type === "Z") break;
  }

  return {
    async query(sql: string) {
      const payload = Buffer.from(`${sql}\0`, "utf8");
      const msg = Buffer.alloc(5 + payload.length);
      msg[0] = 0x51; // 'Q'
      msg.writeUInt32BE(4 + payload.length, 1);
      payload.copy(msg, 5);
      sock.write(msg);

      const rows: (string | null)[][] = [];
      let error: string | undefined;
      while (true) {
        const m = await readMsg();
        if (m.type === "D") {
          const ncols = m.body.readInt16BE(0);
          let off = 2;
          const row: (string | null)[] = [];
          for (let i = 0; i < ncols; i++) {
            const flen = m.body.readInt32BE(off);
            off += 4;
            if (flen < 0) {
              row.push(null);
            } else {
              row.push(m.body.subarray(off, off + flen).toString("utf8"));
              off += flen;
            }
          }
          rows.push(row);
        } else if (m.type === "E") {
          error = m.body.toString("utf8");
        } else if (m.type === "Z") {
          return { rows, readyStatus: String.fromCharCode(m.body[0]!), error };
        }
      }
    },
    close() {
      sock.destroy();
    },
  };
}

/** What kyber-proxy answers a binary frame sent before any HELLO: its error's message, once the connection closes. */
async function unsignedReply(port: number): Promise<string> {
  return new Promise((resolve, reject) => {
    const sock = net.createConnection({ host: "127.0.0.1", port }, () => {
      // STATS: length 1, opcode 0x04.
      sock.write(Buffer.from([0, 0, 0, 1, 0x04]));
    });
    let buf = Buffer.alloc(0);
    sock.on("data", (chunk: Buffer) => (buf = Buffer.concat([buf, chunk])));
    sock.once("error", reject);
    sock.once("close", () => {
      if (buf.length < 5 || buf[4] !== 0x85) return reject(new Error(`expected one ERROR frame, got ${buf.toString("hex")}`));
      resolve(JSON.parse(buf.subarray(5, 4 + buf.readUInt32BE(0)).toString("utf8")).message);
    });
  });
}

/** The bin directory of the server under test, for psql. */
function execPath(): string {
  return process.env.KYBER_TEST_BIN ?? process.env.KYBER_CORE_BIN ?? "/opt/homebrew/opt/postgresql@18/bin";
}
