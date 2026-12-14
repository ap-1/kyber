// One server shared by tenants: a role, in any database, affects itself, and at worst slows others, with reasons where anything is refused. On a server of its own, since these fill what the whole server shares.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { after, before, describe, test } from "node:test";
import { Postgres } from "./reference/index.ts";
import { type OwnServer, ownServer, ownServerSkip, sleep } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await ownServerSkip(url);

type Body = { seq: string; sub: string; body: string };
type State = { worker: number; epoch: number; queries: number; subscriptions: number; reruns: number; undelivered_bytes: number; request_bytes: number; evictions: number; processed: string };
const lsn = (text: string) => {
  const [hi, lo] = text.split("/");
  return (BigInt(`0x${hi}`) << 32n) | BigInt(`0x${lo}`);
};

describe("tenants of one server", { skip, concurrency: false }, () => {
  let server: OwnServer;
  const clients: Postgres[] = [];
  const open = (user: string, database: string, connection?: Record<string, string>) => {
    const c = Object.assign(new URL(server.url), { username: user, pathname: `/${database}` });
    const sql = new Postgres(c.href, { max: 4, ...(connection ? { connection } : {}) });
    clients.push(sql);
    return sql;
  };
  const state = async (sql: Postgres) => JSON.parse((await sql.query<{ s: string }>("select kyber.server() as s"))[0]!.s) as State;
  const subscribe = async (sql: Postgres, channel: number | string, query: string) => {
    const [row] = (await sql.query<{ id: string; epoch: string }>("select id::text, epoch::text from kyber.subscribe($1, $2)", [String(channel), query])) as [{ id: string; epoch: string }];
    return row;
  };
  const next = (sql: Postgres, channel: number | string, after: string, wait: number, epoch: string) => sql.query<Body>("select seq::text, sub::text, body from kyber.next($1, $2, $3, $4)", [String(channel), after, String(wait), epoch]);
  const first = async (sql: Postgres, channel: number | string, epoch: string, ms = 15_000, after = "0") => {
    const deadline = Date.now() + ms;
    for (;;) {
      const rows = await next(sql, channel, after, 100, epoch);
      // A worker still making its slot says so in a row of its own, which is no body: the subscription's comes later.
      if (rows.some((r) => r.sub !== "0" || JSON.parse(r.body).waiting === undefined)) return rows;
      if (Date.now() > deadline) throw new Error(`no body within ${ms} ms`);
    }
  };
  const until = async (what: string, ok: () => boolean | Promise<boolean>, ms = 30_000) => {
    const deadline = Date.now() + ms;
    while (!(await ok())) {
      if (Date.now() > deadline) throw new Error(`Not within ${ms} ms: ${what}`);
      await sleep(50);
    }
  };
  const expired = (rows: Body[]) => rows.some((r) => r.sub === "0" && JSON.parse(r.body).expired === true);
  /** Ends every worker, so that a test starts with nothing queued. */
  const fresh = async (settings: Record<string, string> = {}) => {
    await Promise.all(clients.splice(0).map((c) => c.end().catch(() => {})));
    // Large results take long on a machine under load, and no test here is about how long a rerun takes.
    server.restart({ "kyber.rerun_timeout": "0", ...settings });
  };

  before(async () => {
    server = await ownServer(url!);
    const admin = new Postgres(server.url, { max: 1 });
    await admin.query("create role vic login");
    await admin.query("create role bad login");
    for (const d of ["victim", "hostile"]) {
      await admin.query(`create database ${d}`);
      const there = new Postgres(Object.assign(new URL(server.url), { pathname: `/${d}` }).href, { max: 1 });
      await there.query("create extension kyber");
      await there.query("create table t (id int primary key, v text not null)");
      await there.query("insert into t select g, 'row' from generate_series(1, 20) g");
      await there.query("grant select, update on t to public");
      await there.end();
    }
    await admin.end();
  });
  after(async () => {
    await Promise.all(clients.map((c) => c.end().catch(() => {})));
    server?.stop();
  });

  for (const [where, database] of [["another database", "hostile"], ["the same database", "victim"]] as const)
    test(`a role making channels by the thousand from ${where} takes them from itself, and a newcomer takes them from it`, { timeout: 240_000 }, async () => {
      await fresh();
      const victim = open("vic", "victim");
      const bad = open("bad", database);
      const made = await subscribe(victim, 42, "select id, v from t where id = 1");
      const [body] = (await first(victim, 42, made.epoch)) as [Body];
      const before = await state(victim);
      const rollback = new Error("rolled back");
      for (let round = 0; round < 2; round++)
        await assert.rejects(
          bad.transaction(async (tx) => {
            await tx.query("select count(*) from generate_series(1, 4100) g, lateral kyber.subscribe(g + $1::bigint, 'select 1') s", [String(round * 10_000)]);
            throw rollback;
          }),
          (e) => e === rollback,
        );
      assert.deepEqual(await next(victim, 42, body.seq, 100, made.epoch), [], "the victim's channel is as it was");
      assert.ok((await state(victim)).evictions > before.evictions, "what it lost is counted");
      assert.equal((await state(victim)).subscriptions, 1);
      await victim.query("update t set v = $1 where id = 1", [`changed from ${database}`]);
      const rows = await first(victim, 42, made.epoch, 15_000, body.seq);
      assert.ok(!expired(rows));
      assert.match(rows[0]!.body, new RegExp(`changed from ${database}`));

      // A newcomer on the full table takes the role holding the most's longest silent channel, not a smaller one's.
      const another = await subscribe(victim, 43, "select 2 as two");
      assert.equal((await first(victim, 43, another.epoch))[0]!.sub, another.id);
      assert.ok(!expired(await next(victim, 42, rows.at(-1)!.seq, 0, made.epoch)));
    });

  test("a backend evicts nobody: a request past its size, or a commit past what a database may have waiting, fails for its own role, with the reason", { timeout: 120_000 }, async () => {
    await fresh();
    const victim = open("vic", "victim");
    const bad = open("bad", "hostile");
    const a = await subscribe(victim, 301, "select id, v from t order by id");
    const b = await subscribe(victim, 302, "select id from t where id = 2");
    await first(victim, 301, a.epoch);
    await first(victim, 302, b.epoch);
    const before = await state(victim);
    await assert.rejects(async () => await bad.query(`select * from kyber.subscribe(9001, '/*' || repeat('x', 60000000) || '*/ select 1')`), /request .*kyber\.delivery_memory/);
    await assert.rejects(
      bad.transaction(async (tx) => {
        for (const ch of [9001, 9002, 9003]) await tx.query(`select * from kyber.subscribe(${ch}, '/*' || repeat('x', 3900000) || '*/ select 1')`);
      }),
      /no room for .*kyber\.delivery_memory/,
    );
    const after = await state(victim);
    assert.equal(after.evictions, before.evictions);
    assert.equal(after.request_bytes, 0, "what it had taken is back");
    assert.ok(!expired(await next(victim, 301, "0", 0, a.epoch)));
    assert.ok(!expired(await next(victim, 302, "0", 0, b.epoch)));
    // Honest requests go on, even large ones.
    const large = await subscribe(bad, 9004, `/*${"x".repeat(1_000_000)}*/ select 3 as three`);
    assert.equal((await first(bad, 9004, large.epoch))[0]!.sub, large.id);
  });

  test("memory another role holds does not keep a first result waiting: the role holding the most loses a channel, and is told", { timeout: 120_000 }, async () => {
    await fresh({ "kyber.delivery_memory": "8" });
    const victim = open("vic", "victim");
    const bad = open("bad", "hostile");
    let epoch = "";
    for (let ch = 1; ch <= 5; ch++) epoch = (await subscribe(bad, ch, `select repeat('x', 1900000), ${ch}`)).epoch;
    await until("the role holds nearly all of it", async () => (await state(bad)).undelivered_bytes > 7_500_000);
    const before = await state(victim);
    const made = await subscribe(victim, 78, "select repeat('y', 900000) as body");
    const t0 = Date.now();
    const rows = await first(victim, 78, made.epoch, 10_000);
    assert.equal(rows[0]!.sub, made.id);
    assert.ok(Date.now() - t0 < 10_000);
    assert.ok((await state(victim)).evictions > before.evictions, "the channel it took is counted");
    const told = (await Promise.all([1, 2, 3, 4, 5].map((ch) => next(bad, ch, "0", 0, epoch)))).filter(expired);
    assert.ok(told.length >= 1, "and its client is told");
  });

  test("the role holding the most waits for itself: its own first results take nothing from a smaller role", { timeout: 120_000 }, async () => {
    await fresh({ "kyber.delivery_memory": "8" });
    const victim = open("vic", "victim");
    const bad = open("bad", "hostile");
    const small = await subscribe(victim, 79, "select repeat('y', 300000) as body");
    const rows = await first(victim, 79, small.epoch);
    let epoch = "";
    for (let ch = 1; ch <= 6; ch++) epoch = (await subscribe(bad, ch, `select repeat('x', 1900000), ${ch}`)).epoch;
    await until("the role holds what it can", async () => (await state(bad)).undelivered_bytes > 7_000_000);
    await sleep(500);
    assert.ok((await state(bad)).undelivered_bytes <= 8 * 1024 * 1024);
    assert.ok(!expired(await next(victim, 79, "0", 0, small.epoch)), "the smaller role keeps what it has");
    assert.equal((await next(victim, 79, "0", 0, small.epoch))[0]!.seq, rows[0]!.seq);
    void epoch;
  });

  test("a lease renews on progress: reading without acknowledging, or subscribing, does not keep what a client holds", { timeout: 150_000 }, async () => {
    await fresh();
    const honest = open("vic", "victim");
    const bad = open("bad", "hostile");
    const held = await subscribe(bad, 500, "select repeat('x', 100000) as body");
    await first(bad, 500, held.epoch);
    const reader = await subscribe(honest, 600, "select id from t where id = 3");
    let after = (await first(honest, 600, reader.epoch)).at(-1)!.seq;
    const deadline = Date.now() + 80_000;
    let told = false;
    let i = 0;
    while (!told && Date.now() < deadline) {
      told = expired(await next(bad, 500, "0", 0, held.epoch));
      if (!told && i++ % 2 === 0) await subscribe(bad, 500, `select ${i} as also`);
      // A client with nothing unread stays, however long it has nothing to read.
      const rows = await next(honest, 600, after, 0, reader.epoch);
      assert.ok(!expired(rows), "a client with nothing unread keeps its lease");
      if (rows.length > 0) after = rows.at(-1)!.seq;
      await sleep(5000);
    }
    assert.ok(told, "it lost its lease");
  });

  test("a sync does not pass a commit whose rerun waits behind another client's room", { timeout: 120_000 }, async () => {
    await fresh({ "kyber.delivery_memory": "8" });
    const local = { synchronous_commit: "local" };
    const admin = open("postgres", "victim", local);
    const db = open("postgres", "victim", local);
    await admin.query("drop table if exists t2");
    await admin.query("create table t2 (id int primary key, v text)");
    await admin.query("insert into t2 values (1, 'before'), (2, 'x')");
    const q = "select t2.id, t2.v, repeat('z', 150000) pad from t2 order by id";
    const a = await subscribe(db, 801, q);
    const last = (await first(db, 801, a.epoch)).at(-1)!.seq;
    await subscribe(db, 802, "select repeat('x', 1900000), 1");
    await until("the other channel is full", async () => (await state(db)).undelivered_bytes > 1_900_000);
    await admin.query("alter system set synchronous_standby_names = 'nobody'");
    await admin.query("select pg_reload_conf()");
    await sleep(300);
    const writer = open("postgres", "victim", { synchronous_commit: "on" });
    const writing = writer.query("update t2 set v = 'after' where id = 1").catch(() => {});
    try {
      await until("the commit waits", async () => (await admin.query("select 1 from pg_stat_activity where wait_event = 'SyncRep'")).length > 0);
      await sleep(300);
      const [{ position }] = (await db.query<{ position: string }>("select kyber.position()::text as position")) as [{ position: string }];
      // The same statement, on the channel with no room: held, and the commit reported to it again.
      await subscribe(db, 802, q);
      await sleep(1500);
      assert.ok(lsn((await state(db)).processed) < lsn(position), "the worker says it has got past a commit whose rerun has not run");
    } finally {
      await admin.query("alter system reset synchronous_standby_names");
      await admin.query("select pg_reload_conf()");
      await admin.query("select pg_cancel_backend(pid) from pg_stat_activity where wait_event = 'SyncRep'");
    }
    await writing;
    await until("the commit is visible", async () => (await admin.query<{ v: string }>("select v from t2 where id = 1"))[0]!.v === "after");
    let edited = false;
    let after = last;
    const deadline = Date.now() + 20_000;
    for (;;) {
      const [{ position }] = (await db.query<{ position: string }>("select kyber.position()::text as position")) as [{ position: string }];
      const rows = await db.query<Body>("select seq::text, sub::text, body from kyber.next($1, $2, 5, $3, $4::pg_lsn)", ["801", after, a.epoch, position]);
      for (const r of rows) {
        if (r.sub === a.id && /after/.test(r.body)) edited = true;
        if (r.sub === a.id) after = r.seq;
        if (r.sub === "-1" && lsn(JSON.parse(r.body).processed) >= lsn(position)) assert.ok(edited, "the worker said it had got past a commit whose rerun had not run");
      }
      if (edited) break;
      assert.ok(Date.now() < deadline, "the rerun never came");
    }
  });

  test("a query held for a new client's room, which no client has a result of, holds nobody's sync back", { timeout: 120_000 }, async () => {
    await fresh({ "kyber.delivery_memory": "8" });
    const db = open("postgres", "victim");
    await db.query("drop table if exists t3");
    await db.query("create table t3 (id int primary key, v text)");
    await db.query("insert into t3 values (1, 'a')");
    const other = await db.watch<{ id: number }>("select id from t where id = 4");
    await subscribe(db, 811, "select repeat('x', 1900000), 1");
    await until("the channel is full", async () => (await state(db)).undelivered_bytes > 1_900_000);
    // Runs, finds no room, and is held with what it read registered: this write then reaches it.
    await subscribe(db, 811, "select t3.id, t3.v, repeat('z', 300000) pad from t3");
    await sleep(500);
    await db.query("update t3 set v = 'b' where id = 1");
    await other.sync({ timeout: 5000 });
    await other.close();
  });

  test("a worker's late cleanup leaves the next worker's first result alone", { timeout: 60_000 }, async (t) => {
    await fresh();
    const db = open("postgres", "victim");
    if ((await db.query<{ d: string | null }>("select current_setting('kyber.exit_delay', true) as d"))[0]!.d === null) return t.skip("kyber was built without -DKYBER_FAULTS, which this test needs");
    await db.query("alter system set kyber.exit_delay = 1500");
    await db.query("select pg_reload_conf()");
    try {
      await sleep(200);
      const made = await subscribe(db, 901, "select id from t where id = 5");
      await first(db, 901, made.epoch);
      const { worker } = await state(db);
      await db.query("select pg_terminate_backend($1)", [String(worker)]);
      // As soon as a new worker can start: the old one is asleep in its exit, its pid given up.
      let again: { id: string; epoch: string } | undefined;
      for (let i = 0; i < 100 && (again === undefined || again.epoch === made.epoch); i++) {
        again = await subscribe(db, 901, "select id from t where id = 5").catch(() => undefined);
        if (again?.epoch === made.epoch) await sleep(10);
      }
      await sleep(2500);
      const rows = await first(db, 901, again!.epoch, 3000);
      assert.ok(rows.some((r) => r.sub === again!.id), "its first result is still there");
    } finally {
      await db.query("alter system reset kyber.exit_delay");
      await db.query("select pg_reload_conf()");
    }
  });

  // A probation failure is a bug's evidence, and a server log travels further than the rows it is about: at WARNING it says how the two results differ by counts and short hashes of the keys, and gives the keys' values and the columns that differ only at DEBUG1.
  test("a result built wrong on probation is logged by counts and key hashes, its values only at DEBUG1, which a build with -DKYBER_FAULTS plants", { timeout: 60_000 }, async (t) => {
    const settings = { "kyber.delta_faults": "1", "kyber.delta_probation": "3", "kyber.delta_check_seconds": "0", "kyber.delta_scrub_share": "0" };
    // Asked before the setting is given: a server started with it holds it as a placeholder, which a build without the fault has too.
    await fresh();
    if ((await open("postgres", "victim").query<{ d: string | null }>("select current_setting('kyber.delta_faults', true) as d"))[0]!.d === null) return t.skip("kyber was built without -DKYBER_FAULTS, which this test needs");
    for (const [level, values] of [["warning", false], ["debug1", true]] as const) {
      await fresh({ ...settings, log_min_messages: level });
      const db = open("postgres", "victim");
      const text = `select id, v from t where id <= 10 order by id`;
      const live = await db.watch<{ id: number; v: string }>(text, [], { key: (r) => r.id });
      await live.sync();
      const from = readFileSync(server.log).length;
      await db.query(`update t set v = '${level}-changed' where id = 5`);
      await until("the probation failure is logged", () => readFileSync(server.log).subarray(from).toString().includes("on probation is not what a run of it returns"));
      await live.sync();
      assert.deepEqual(live.data, await db.query(text), `${level}: the run's result was delivered`);
      const log = readFileSync(server.log).subarray(from).toString();
      assert.match(log, /The delta path built 10 rows and the run returned 10: 0 keys only in what it built, 0 only in the run, 1 whose rows differ \(~[0-9a-f]{8}\)\. The batch's snapshot: xmin \d+, xmax \d+, \d+ in progress\./, `${level}: the warning counts the difference`);
      assert.equal(log.includes(`${level}-changed`), values, `${level}: the rows' values are in the log only at DEBUG1`);
      if (values) assert.match(log, new RegExp(`kyber: probation, key [0-9a-f]{8} \\(.*5.*\\): differs in v, built "${level}-changed~", run "${level}-changed"`), "and which column differs, with both values");
      await live.close();
      await db.query("update t set v = 'row' where id = 5");
    }
  });

  test("a client waiting in kyber.next holds vacuum back only where its statement could read with its snapshot", { timeout: 60_000 }, async () => {
    await fresh();
    const db = open("postgres", "victim");
    const watcher = open("postgres", "victim", { application_name: "kyber_waiter" });
    const made = await subscribe(db, 950, "select id from t where id = 6");
    await first(db, 950, made.epoch);
    const xminOf = async (statement: Promise<unknown>) => {
      let xmin: string | null | undefined;
      let waiting = false;
      await until("it waits", async () => {
        const rows = await db.query<{ xmin: string | null }>("select backend_xmin::text as xmin from pg_stat_activity where application_name = 'kyber_waiter' and wait_event_type = 'Extension' and state = 'active'");
        if (rows.length === 0) return (waiting = false);
        // A second look: one row's xmin and wait event are not read at one moment, so the first can pair the xmin from before its wait with the wait.
        if (!waiting) return !(waiting = true);
        xmin = rows[0]!.xmin;
        return true;
      });
      await statement;
      return xmin;
    };
    const epoch = made.epoch;
    const drain = (await next(db, 950, "0", 0, epoch)).at(-1)!.seq;
    // As the driver asks.
    assert.equal(await xminOf(watcher.query("select seq::text, sub::text, body from kyber.next($1, $2, $3, $4)", ["950", drain, "1500", epoch])), null);
    assert.equal(await xminOf(watcher.query("select seq::text, sub::text, body from kyber.next($1, $2, $3, $4, $5::pg_lsn)", ["950", drain, "1500", epoch, "FFFFFFFF/0"])), null);
    // Its snapshot reads on after the wait, so it keeps it.
    assert.notEqual(await xminOf(watcher.query("select n.seq::text, (select count(*) from t) from kyber.next($1, $2, $3, $4) n", ["950", drain, "1500", epoch])), null);
    assert.notEqual(await xminOf(watcher.query("select n.seq::text, c.relname from kyber.next($1, $2, $3, $4) n, pg_class c", ["950", drain, "1500", epoch])), null);
    assert.notEqual(
      await xminOf(
        watcher.transaction(async (tx) => {
          await tx.query("select count(*) from t");
          await tx.query("select seq::text from kyber.next($1, $2, $3, $4)", ["950", drain, "1500", epoch]);
        }),
      ),
      null,
    );
  });

  test("past 32 databases: as many as kyber.max_databases says run at once, and past it, or past max_worker_processes, a subscriber is told which", { timeout: 600_000 }, async () => {
    await fresh({ "kyber.max_databases": "36", max_worker_processes: "48" });
    const admin = open("postgres", "postgres");
    const names = Array.from({ length: 37 }, (_, i) => `many_${i}`);
    for (const name of names) {
      await admin.query(`create database ${name}`);
      await open("postgres", name).query("create extension kyber");
    }
    const lives = [];
    for (const name of names.slice(0, 36)) lives.push(await open("postgres", name).watch<{ n: number }>("select 1 as n"));
    assert.equal((await admin.query<{ n: number }>("select count(*)::int as n from pg_stat_activity where backend_type = 'kyber worker'"))[0]!.n, 36);
    await assert.rejects(async () => await open("postgres", names[36]!).query("select * from kyber.subscribe(1, 'select 1')"), /kyber\.max_databases/);
    await Promise.all(lives.map((l) => l.close()));

    await fresh({ "kyber.max_databases": "36", max_worker_processes: "3" });
    let refusal: Error | undefined;
    for (const name of names) {
      try {
        await open("postgres", name).query("select * from kyber.subscribe(1, 'select 1')");
      } catch (e) {
        refusal = e as Error;
        break;
      }
    }
    assert.ok(refusal, "workers ran out");
    assert.match(refusal.message, /max_worker_processes/);
  });

  test("kyber.log_standby_snapshot writes nothing with no standby to hear it", async () => {
    // The WAL measured is the server's. Autovacuum would write in it, working through the databases the last test made, and so do the restart's first reads of each database's catalogs: kyber's launcher asks every database, and a page first changed since the shutdown checkpoint is logged whole.
    await fresh({ autovacuum: "off" });
    const bad = open("bad", "victim");
    const insert = async () => lsn((await bad.query<{ lsn: string }>("select pg_current_wal_insert_lsn()::text as lsn"))[0]!.lsn);
    // Measured once the server has written nothing for a second.
    for (let last = await insert(), quiet = 0, deadline = Date.now() + 30_000; quiet < 4; ) {
      assert.ok(Date.now() < deadline, "the server's WAL kept moving for 30 s");
      await sleep(250);
      const now = await insert();
      quiet = now === last ? quiet + 1 : 0;
      last = now;
    }
    const before = (await bad.query<{ lsn: string }>("select pg_current_wal_insert_lsn()::text as lsn"))[0]!.lsn;
    await bad.query("select count(kyber.log_standby_snapshot()) from generate_series(1, 2000)");
    const after = (await bad.query<{ lsn: string }>("select pg_current_wal_insert_lsn()::text as lsn"))[0]!.lsn;
    // A record of running transactions is about 50 bytes: 2,000 of them would be 100 KB.
    assert.ok(lsn(after) - lsn(before) < 30_000n, `${lsn(after) - lsn(before)} bytes of WAL`);
  });
});
