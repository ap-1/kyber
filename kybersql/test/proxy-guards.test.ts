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
});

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
