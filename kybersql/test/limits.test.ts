// What one live query can do to the others inside the server: a rerun's limits, and what it leaves behind in the worker, the one session every subscriber shares.
import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";
import { LiveError } from "../src/index.ts";
import { Postgres } from "./reference/index.ts";
import { dropWithWorker, faultsTest, later, liveSkip, sleep } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const server = await liveSkip(url);

describe("a rerun's limits", { skip: server }, () => {
  // A database of its own: its settings are the worker's, and only these queries count on its worker.
  const name = "kyber_test_limits";
  const db = url ? Object.assign(new URL(url), { pathname: `/${name}` }).href : "";
  const admin = new Postgres(url!, { max: 1 });
  const sql = new Postgres(db, { max: 8, onnotice: () => {} });
  let nextChannel = 1;

  type Body = { error?: string; code?: string; rows?: string[][]; edits?: unknown[]; cols?: unknown[]; n?: number };
  type Warning = { kind: "slow" | "delayed"; ms: number; message: string };
  const state = async () => JSON.parse(((await sql.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s) as { preloaded: boolean; worker: number; epoch: number; reruns: number; deltas: number; queries: number; batches: number; run_ms: number; probe_ms: number; run_wait_ms: number; probe_wait_ms: number };

  // One subscription, read through kyber.next.
  class Live {
    channel = nextChannel++;
    after = 0;
    id = 0;
    epoch = 0;
    readonly bodies: Body[] = [];
    /** The warnings, which are no result and take no delivery number. */
    readonly warnings: (Warning & { raw: Record<string, unknown> })[] = [];
    async subscribe(query: string, options: { role?: string; settings?: string[]; params?: string[] } = {}): Promise<this> {
      const [r] = (await sql.query("select id::text, epoch::text from kyber.subscribe($1::bigint, $2, $3::text[], $4::text[], $5::regrole)", [this.channel, query, options.params ?? null, options.settings ?? null, options.role ?? null])) as unknown as [{ id: string; epoch: string }];
      this.id = Number(r.id);
      this.epoch = Number(r.epoch);
      return this;
    }
    /** The next body, or null when none comes within `ms`. */
    async next(ms = 5000): Promise<Body | null> {
      const deadline = Date.now() + ms;
      for (;;) {
        const left = deadline - Date.now();
        if (left <= 0) return null;
        const rows = (await sql.query("select seq::text, sub::text, body from kyber.next($1::bigint, $2::bigint, $3::int4, $4::bigint)", [this.channel, this.after, Math.min(left, 500), this.epoch])) as unknown as { seq: string; sub: string; body: string }[];
        for (const r of rows) {
          this.after = Number(r.seq);
          if (Number(r.sub) <= 0) continue;
          const body = JSON.parse(r.body) as Record<string, unknown>;
          if (body.warning) this.warnings.push({ ...(body.warning as Warning), raw: body });
          else this.bodies.push(body as Body);
        }
        const body = this.bodies.shift();
        if (body) return body;
      }
    }
    async close() {
      await sql.query("select kyber.unsubscribe($1::bigint)", [this.id]);
    }
  }
  const first = async (query: string, options: Parameters<Live["subscribe"]>[1] = {}) => {
    const live = await new Live().subscribe(query, options);
    const body = await live.next(10_000);
    await live.close();
    assert.ok(body, `no result of ${query}`);
    return body;
  };
  // The worker takes its limits when it starts: a setting of the database's, then a new worker.
  const limits = async (settings: Record<string, string>) => {
    for (const [k, v] of Object.entries(settings)) await admin.query(`alter database ${name} set ${k} = '${v}'`);
    await restart();
  };
  const restart = async () => {
    await admin.query(`select pg_terminate_backend(pid) from pg_stat_activity where datname = '${name}' and backend_type = 'kyber worker'`);
    // The worker too: its slot goes first, and a subscription made as it ends goes with it, which a client that reads hears, and these may not read.
    for (let i = 0; i < 400 && (await admin.query(`select 1 from pg_replication_slots where database = '${name}' union all select 1 from pg_stat_activity where datname = '${name}' and backend_type = 'kyber worker'`)).length > 0; i++) await sleep(50);
  };
  const drop = async () => {
    await restart();
    await dropWithWorker(admin, name);
  };

  before(async () => {
    await drop();
    await admin.query(`create database ${name} template template0`);
    await sql.query("create extension kyber");
    for (const statement of [
      "create table a (id int primary key, v int not null)",
      "create table b (id int primary key, v int not null)",
      "insert into a select g, 0 from generate_series(1, 10) g",
      "insert into b select g, 0 from generate_series(1, 10) g",
      "create function nap(seconds float8) returns int language plpgsql as $$ begin perform pg_sleep(seconds); return 1; end $$",
      // A query that takes its time and still gives a result: the observer refuses pg_sleep where the executor plans it, and a PL/pgSQL expression is not.
      "create function busy(seconds float8) returns int language plpgsql as $$ declare slept text; begin slept := pg_sleep(seconds)::text; return 1; end $$",
      "grant select on a, b to public",
    ])
      await sql.query(statement);
    await sql.query("do $$ begin if not exists (select from pg_roles where rolname = 'kyber_limits_a') then create role kyber_limits_a; end if; if not exists (select from pg_roles where rolname = 'kyber_limits_b') then create role kyber_limits_b; end if; if not exists (select from pg_roles where rolname = 'kyber_limits_repl') then create role kyber_limits_repl replication; end if; end $$");
  });
  after(async () => {
    await sql.end();
    await drop();
    await admin.end();
  });

  test("pg_cancel_backend on an idle worker does nothing, and on a rerun ends that live query alone", async () => {
    const fast = await new Live().subscribe("select id, v from a where id = 1");
    assert.deepEqual((await fast.next())?.rows, [["1", "0"]]);
    const { worker } = await state();
    await admin.query("select pg_cancel_backend($1)", [worker]);
    await sleep(200);
    await sql.query("update a set v = v + 1 where id = 1");
    assert.ok((await fast.next())?.edits, "the live query carried on");
    assert.equal((await state()).worker, worker);

    const slow = await new Live().subscribe("select nap(30), id from b where id = 1");
    await sleep(300);
    await admin.query("select pg_cancel_backend($1)", [worker]);
    const canceled = await slow.next();
    assert.equal(canceled?.code, "57014");
    assert.match(canceled?.error ?? "", /cancel/);
    await sql.query("update a set v = v + 1 where id = 1");
    assert.ok((await fast.next())?.edits, "the other live query carried on");
    assert.equal((await state()).worker, worker);
    await fast.close();
  });

  test("pg_cancel_backend on an idle worker does nothing after it read a SQL function's body that no longer parses", async () => {
    // A body is not tied to the tables it names, so this one names a table that is gone. The planner folds the condition away before it would call the function, so the run succeeds, and the worker reads the body to learn whether it folds: an error, which it carries on from.
    await sql.query("create table gone (n int)");
    await sql.query("create function unparsed() returns int language sql as 'select n from gone'");
    await sql.query("drop table gone");
    const fast = await new Live().subscribe("select id, v from a where id = 1");
    assert.ok((await fast.next())?.rows);
    // The worker's last run before the cancel: each run's end holds cancels off again.
    const folded = await new Live().subscribe("select 1 as one where false and unparsed() = 1");
    assert.deepEqual((await folded.next())?.rows, []);
    const { worker } = await state();
    await admin.query("select pg_cancel_backend($1)", [worker]);
    await sleep(500);
    await sql.query("update a set v = v + 1 where id = 1");
    assert.ok((await fast.next())?.edits, "the live query carried on");
    assert.equal((await state()).worker, worker);
    await folded.close();
    await fast.close();
    await sql.query("drop function unparsed()");
  });

  test("with no setting, a rerun takes as long as it takes", async () => {
    await admin.query(`alter database ${name} reset kyber.rerun_timeout`);
    await restart();
    const slow = await first("select busy(1.5), id from b where id = 9");
    assert.equal(slow.error, undefined, JSON.stringify(slow));
    assert.deepEqual(slow.rows, [["1", "9"]]);
  });

  test("a slow rerun warns its subscribers once a minute, outside the numbering, and the result still comes", async () => {
    await limits({ "kyber.rerun_warn_after": "300" });
    const statement = "select busy(0.4), v from a where id = 7";
    const one = await new Live().subscribe(statement);
    const two = await new Live().subscribe(statement);
    const quick = await new Live().subscribe("select id, v from b where id = 7");
    const firstOne = await one.next();
    assert.deepEqual(firstOne?.rows, [["1", "0"]]);
    assert.equal(firstOne?.n, 1);
    assert.deepEqual((await two.next())?.rows, [["1", "0"]]);
    assert.ok((await quick.next())?.rows);
    for (let i = 0; i < 20 && one.warnings.length === 0; i++) await one.next(100);
    assert.equal(one.warnings.length, 1, "the first slow rerun warns");
    const [w] = one.warnings;
    assert.equal(w!.kind, "slow");
    assert.ok(w!.ms >= 300 && w!.ms < 30_000, String(w!.ms));
    assert.match(w!.message, /kyber\.rerun_warn_after is 300 ms/);
    assert.deepEqual(Object.keys(w!.raw), ["warning"], "a warning holds no delivery number, digest or rows");
    for (let i = 0; i < 20 && two.warnings.length === 0; i++) await two.next(100);
    assert.equal(two.warnings[0]?.kind, "slow", "every subscription of the query is told");
    await sql.query("update a set v = 1 where id = 7");
    const second = await one.next();
    assert.equal(second?.n, 2, "the numbering goes on as if no warning had come");
    await one.next(500);
    assert.equal(one.warnings.length, 1, "at most once a minute");
    await sql.query("update b set v = 1 where id = 7");
    assert.ok((await quick.next())?.edits);
    assert.equal(quick.warnings.length, 0, "a fast query is not warned");
    await Promise.all([one.close(), two.close(), quick.close()]);
    await limits({ "kyber.rerun_warn_after": "0" });
    const off = await new Live().subscribe("select busy(0.4), v from a where id = 8");
    assert.ok((await off.next())?.rows);
    await off.next(500);
    assert.equal(off.warnings.length, 0, "0 turns it off");
    await off.close();
    await admin.query(`alter database ${name} reset kyber.rerun_warn_after`);
    await restart();
  });

  test("a query its share holds back warns its subscribers while it waits, and its result still comes", async () => {
    await limits({ "kyber.rerun_max_share": "10", "kyber.rerun_delay_warn_after": "1000", "kyber.rerun_warn_after": "0" });
    try {
      const live = await new Live().subscribe("select busy(0.3), v from a where id = 9");
      assert.deepEqual((await live.next())?.rows, [["1", "0"]]);
      // A first run is charged little, as one stall would be: the second is charged in full, and puts off the third for 2.7 s.
      await sql.query("update a set v = 1 where id = 9");
      assert.ok((await live.next())?.edits);
      await sql.query("update a set v = 2 where id = 9");
      let body: Body | null = null;
      for (let i = 0; i < 100 && live.warnings.length === 0 && !body; i++) body = await live.next(100);
      assert.equal(body, null, "the warning comes while the query waits, before its result");
      const [w] = live.warnings;
      assert.equal(w?.kind, "delayed");
      assert.ok(w!.ms >= 1000, String(w!.ms));
      assert.match(w!.message, /kyber\.rerun_max_share \(10%\)/);
      const late = await live.next(10_000);
      assert.equal(late?.n, 3, "the numbering goes on as if no warning had come");
      assert.match(JSON.stringify(late), /"2"\]/);
      assert.equal(live.warnings.length, 1, "at most once a minute");
      await live.close();
    } finally {
      await admin.query(`alter database ${name} reset kyber.rerun_delay_warn_after`);
      await admin.query(`alter database ${name} reset kyber.rerun_warn_after`);
      await restart();
    }
  });

  test("a query a lock holds back warns its subscribers, naming the lock", async () => {
    await limits({ "kyber.rerun_delay_warn_after": "1000" });
    // OFFSET keeps it off the delta path, which applies a change with no lock on the table.
    const live = await new Live().subscribe("select id, v from a where id = 10 offset 0");
    assert.ok((await live.next())?.rows);
    const open = (statement: string) => {
      let commit!: () => void;
      const held = new Promise<void>((r) => (commit = r));
      let ready!: () => void;
      const started = new Promise<void>((r) => (ready = r));
      const done = sql.transaction(async (tx) => {
        await tx.query(statement);
        ready();
        await held;
      });
      return { started, commit: async () => (commit(), await done) };
    };
    const holder = open("select 1 from a limit 1");
    const writer = open("update a set v = 5 where id = 10");
    let migrating: Promise<unknown> | undefined;
    try {
      await holder.started;
      await writer.started;
      migrating = (async () => await sql.query("alter table a add column waits int"))();
      for (let i = 0; i < 500 && (await sql.query("select 1 from pg_locks where relation = 'a'::regclass and not granted")).length === 0; i++) await sleep(10);
      await writer.commit();
      for (let i = 0; i < 50 && live.warnings.length === 0; i++) assert.equal(await live.next(100), null);
      assert.equal(live.warnings[0]?.kind, "delayed");
      assert.match(live.warnings[0]!.message, /lock/);
      await holder.commit();
      await migrating;
      assert.match(JSON.stringify(await live.next(10_000)), /"5"/, "it shows the commit once the lock is gone");
    } finally {
      await holder.commit();
      await writer.commit();
      await migrating;
      await live.close();
      await sql.query("alter table a drop column if exists waits");
      await admin.query(`alter database ${name} reset kyber.rerun_delay_warn_after`);
      await restart();
    }
  });

  test("sync() on one client does not wait for a query another client holds that its share put off, and on that query waits for its rerun", { timeout: 60_000 }, async () => {
    await limits({ "kyber.rerun_max_share": "10", "kyber.rerun_delay_warn_after": "0", "kyber.rerun_warn_after": "0" });
    const other = new Postgres(db, { max: 4, onnotice: () => {} });
    try {
      const slow = await other.watch<{ b: number; v: number }>("select busy(0.4) as b, v from a where id = 6 offset 0");
      // Charged in full from its second run: its third is put off for 3.6 s.
      await sql.query("update a set v = 1 where id = 6");
      await slow.sync({ timeout: 10_000 });
      const cheap = await sql.watch<{ v: number }>("select v from b where id = 6");
      await sql.query("update a set v = 2 where id = 6");
      await sql.query("update b set v = 2 where id = 6");
      const started = Date.now();
      await cheap.sync({ timeout: 10_000 });
      const waited = Date.now() - started;
      assert.deepEqual(cheap.data, [{ v: 2 }]);
      assert.ok(waited < 1500, `the cheap query's sync() waited ${waited} ms, behind another client's query put off for 3.6 s`);
      await slow.sync({ timeout: 10_000 });
      assert.equal(slow.data[0]?.v, 2, "the query put off still shows the commit once its own sync() returns");
      await cheap.close();
      await slow.close();
    } finally {
      await other.end();
      for (const k of ["kyber.rerun_delay_warn_after", "kyber.rerun_warn_after"]) await admin.query(`alter database ${name} reset ${k}`);
      await restart();
    }
  });

  test("a change that takes past kyber.rerun_timeout to apply ends its query, and the worker goes on", async () => {
    await limits({ "kyber.rerun_timeout": "300" });
    try {
      await sql.query("drop table if exists heavy");
      await sql.query("create table heavy (id int primary key, s text)");
      await sql.query("insert into heavy select g, 'x' from generate_series(1, 3) g");
      const fast = await new Live().subscribe("select id, v from a where id = 1");
      assert.ok((await fast.next())?.rows);
      // Quick on what the table holds now, and many seconds on the row to come: on the delta path, no run would have noticed.
      const heavy = await new Live().subscribe(`select id, ${Array(40).fill("md5(repeat(s, 2000))").join(" || ")} as h from heavy order by id`);
      assert.ok((await heavy.next())?.rows);
      const { worker } = await state();
      const started = Date.now();
      await sql.query("update heavy set s = repeat('y', 30000) where id = 1");
      const failed = await heavy.next();
      assert.equal(failed?.code, "57014");
      assert.match(failed?.error ?? "", /kyber\.rerun_timeout/);
      assert.ok(Date.now() - started < 4000, `it took ${Date.now() - started} ms`);
      await sql.query("update a set v = v + 1 where id = 1");
      assert.ok((await fast.next())?.edits, "the other live query carried on");
      assert.equal((await state()).worker, worker);
      await fast.close();
    } finally {
      // The tests after this one run with no timeout, as a database with no setting does.
      await limits({ "kyber.rerun_timeout": "0" });
    }
  });

  test("sync() on one client does not wait for a query of its own that its share put off, and on that query waits for its rerun", { timeout: 60_000 }, async () => {
    await limits({ "kyber.rerun_max_share": "10", "kyber.rerun_delay_warn_after": "0", "kyber.rerun_warn_after": "0" });
    const one = new Postgres(db, { max: 4, onnotice: () => {} });
    try {
      const slow = await one.watch<{ b: number; v: number }>("select busy(0.4) as b, v from a where id = 5 offset 0");
      // Charged in full from its second run: its third is put off for 3.6 s.
      await sql.query("update a set v = 1 where id = 5");
      await slow.sync({ timeout: 10_000 });
      const cheap = await one.watch<{ v: number }>("select v from b where id = 5");
      const [write] = await sql.query<{ x: string }>("update a set v = 2 where id = 5 returning pg_current_xact_id()::text as x");
      await sql.query("update b set v = 2 where id = 5");
      const started = Date.now();
      await cheap.sync({ timeout: 10_000 });
      const waited = Date.now() - started;
      assert.deepEqual(cheap.data, [{ v: 2 }]);
      assert.ok(waited < 1500, `the cheap query's sync() waited ${waited} ms, behind its own client's query put off for 3.6 s`);
      await slow.awaitTxId(write!.x, { timeout: 10_000 });
      assert.equal(slow.data[0]?.v, 2, "progress excluded the query put off");
      await slow.sync({ timeout: 10_000 });
      assert.equal(slow.data[0]?.v, 2, "the query put off still shows the commit once its own sync() returns");
      await cheap.close();
      await slow.close();
    } finally {
      await one.end();
      for (const k of ["kyber.rerun_delay_warn_after", "kyber.rerun_warn_after"]) await admin.query(`alter database ${name} reset ${k}`);
      await restart();
    }
  });

  test("after a catalog change that reaches every query, sync() waits for its own query's rerun, not for one its share put off", { timeout: 60_000 }, async () => {
    await limits({ "kyber.rerun_max_share": "10", "kyber.rerun_delay_warn_after": "0", "kyber.rerun_warn_after": "0" });
    await sql.query("create or replace function label() returns int language sql stable as $$ select 1 $$");
    await sql.query("create or replace function tag() returns int language plpgsql stable as $$ begin return 1; end $$");
    await sql.query("create table if not exists noise (id int primary key, v int)");
    await sql.query("insert into noise values (1, 0) on conflict do nothing");
    const one = new Postgres(db, { max: 4, onnotice: () => {} });
    // Commits nothing reads, all the while: the worker decodes past the position a client asks for before it takes in the catalog's messages.
    let noisy = true;
    const noise = (async () => {
      while (noisy) await sql.query("update noise set v = v + 1 where id = 1");
    })();
    try {
      const slow = await one.watch<{ b: number; v: number; l: number }>("select busy(0.4) as b, v, label() as l from a where id = 4 offset 0");
      await sql.query("update a set v = 1 where id = 4");
      await slow.sync({ timeout: 10_000 });
      // Put off now with no commit of its own pending: the sweep alone makes it dirty, after the position the clients ask for.
      const cheap = await one.watch<{ t: number }>("select tag() as t, v from b where id = 4");
      // A rerun of a second that the worker is in when the catalog changes: it takes in the messages after it has decoded past the position the clients ask for.
      const holding = sql.watch<{ b: number }>("select busy(1.0) as b from noise where id = 1 offset 0");
      await sleep(300);
      // A function's body: no read set says which query calls it, so every query runs again.
      await sql.query("create or replace function tag() returns int language plpgsql stable as $$ begin return 2; end $$");
      await sql.query("create or replace function label() returns int language sql stable as $$ select 2 $$");
      const slowSynced = later(slow.sync({ timeout: 10_000 }));
      const started = Date.now();
      await cheap.sync({ timeout: 10_000 });
      const waited = Date.now() - started;
      assert.equal(cheap.data[0]?.t, 2, "the cheap query ran again on the new function");
      assert.ok(waited < 2500, `the cheap query's sync() waited ${waited} ms, behind a query put off for 3.6 s and the second of the one running`);
      await slowSynced;
      assert.equal(slow.data[0]?.l, 2, "the query put off shows the new function once its own sync() returns");
      await (await holding).close();
      await cheap.close();
      await slow.close();
    } finally {
      noisy = false;
      await noise;
      await one.end();
      for (const k of ["kyber.rerun_delay_warn_after", "kyber.rerun_warn_after"]) await admin.query(`alter database ${name} reset ${k}`);
      await restart();
    }
  });

  test("kyber.rerun_timeout ends the live query that passes it, naming it, and no subscriber's setting lifts it", async () => {
    await limits({ "kyber.rerun_timeout": "300" });
    const fast = await new Live().subscribe("select id, v from a where id = 1");
    assert.ok((await fast.next())?.rows);
    const { worker } = await state();
    const started = Date.now();
    const slow = await new Live().subscribe("select nap(30), id from b where id = 1");
    await sql.query("update a set v = v + 1 where id = 1");
    const failed = await slow.next();
    assert.equal(failed?.code, "57014");
    assert.match(failed?.error ?? "", /kyber\.rerun_timeout \(300 ms\)/);
    assert.ok(Date.now() - started < 3000);
    assert.ok((await fast.next())?.edits, "the other live query carried on");
    assert.equal((await state()).worker, worker);

    const lifted = await first("select nap(30), id from b where id = 2", { settings: ["statement_timeout", "0"] });
    assert.match(lifted.error ?? "", /kyber\.rerun_timeout/);
    const denied = await first("select nap(30), id from b where id = 3", { role: "kyber_limits_a", settings: ["kyber.rerun_timeout", "0"] });
    assert.equal(denied.code, "42501");
    const lower = await first("select nap(30), id from b where id = 4", { settings: ["statement_timeout", "50"] });
    assert.match(lower.error ?? "", /statement_timeout \(50 ms\)/);
    await fast.close();
    await limits({ "kyber.rerun_timeout": "0" });
  });

  test("a large constant in a plan costs the observer nothing: its result is refused for its size, and the worker goes on", async () => {
    // Long enough for planning to make the value on a busy machine, so that the time goes where this is about.
    await limits({ "kyber.rerun_timeout": "5000" });
    const other = await new Live().subscribe("select id, v from a where id = 1");
    assert.ok((await other.next())?.rows);
    const { worker } = await state();
    // Planning folds it: 480 MB in one value, which as the plan's text would be 960 MB, the longest that text can be. Written out and searched, as the observer once did, it outlasted the limit and its grace; the observer walks the plan now, and what ends the query is its result's size.
    const large = await new Live().subscribe("select repeat(repeat(chr(1), 1000000), 480) as a");
    const body = await large.next(300_000);
    // Making the value can outlast the timeout on a loaded machine: either limit ends it with its reason.
    assert.match(body?.error ?? "", /kyber\.max_result_bytes|kyber\.rerun_timeout \(5000 ms\)/);
    assert.equal((await state()).worker, worker, "the worker lived through it");
    await large.close();
    await other.close();
    await limits({ "kyber.rerun_timeout": "0" });
  });

  test("a rerun never queues behind a migration: its query stays dirty and catches up, and no subscriber's setting lifts the timeout", async () => {
    // OFFSET keeps it off the delta path, whose probe meets a lock the same way (delta.test.ts): this is about a run.
    const onA = await new Live().subscribe("select id, v from a where id = 3 offset 0", { settings: ["lock_timeout", "0"] });
    const onB = await new Live().subscribe("select id, v from b where id = 3");
    assert.ok((await onA.next())?.rows);
    assert.ok((await onB.next())?.rows);
    const { worker } = await state();
    // Held by a transaction that wrote, so that its commit dirties the query with the migration already waiting.
    const open = (statement: string) => {
      let commit!: () => void;
      const held = new Promise<void>((r) => (commit = r));
      let ready!: () => void;
      const started = new Promise<void>((r) => (ready = r));
      const done = sql.transaction(async (tx) => {
        await tx.query(statement);
        ready();
        await held;
      });
      return { started, commit: async () => (commit(), await done) };
    };
    const holder = open("select 1 from a limit 1");
    const writer = open("update a set v = 100 where id = 3");
    let migrating: Promise<unknown> | undefined;
    try {
      await holder.started;
      await writer.started;
      migrating = (async () => await sql.query("alter table a add column added int"))();
      for (let i = 0; i < 500 && (await sql.query("select 1 from pg_locks where relation = 'a'::regclass and not granted")).length === 0; i++) await sleep(10);
      await writer.commit();
      await sleep(100);
      await sql.query("update b set v = 100 where id = 3");
      assert.ok((await onB.next(1000))?.edits, "the other table's live query carried on");
      assert.equal(onA.bodies.length, 0);
      assert.equal(await onA.next(100), null, "the blocked query shows nothing odd");
      await holder.commit();
      await migrating;
      const caught = await onA.next();
      assert.equal(caught?.error, undefined);
      assert.equal(caught?.code, undefined);
      assert.match(JSON.stringify(caught), /"100"/, "it shows the commit");
      assert.equal((await state()).worker, worker);
    } finally {
      await holder.commit();
      await writer.commit();
      await migrating;
      await onA.close();
      await onB.close();
      await sql.query("alter table a drop column if exists added");
    }
  });

  test("pg_stat_activity shows the query the worker is running, to those who may read it, and idle after", async () => {
    await limits({ "kyber.rerun_timeout": "2000" });
    const statement = "select nap(1.5), id from b where id = 5";
    await new Live().subscribe(statement);
    const activity = () => admin.query<{ query: string; state: string; wait_event_type: string | null }>(`select query, state, wait_event_type from pg_stat_activity where datname = '${name}' and backend_type = 'kyber worker'`);
    let seen: { query: string; state: string } | undefined;
    // After the worker has started and made its slot, which at load takes as long as it takes.
    for (const deadline = Date.now() + 60_000; seen?.query !== statement && Date.now() < deadline; await sleep(10)) seen = (await activity())[0];
    assert.equal(seen?.query, statement);
    assert.equal(seen?.state, "active");
    const [other] = (await sql.transaction(async (tx) => {
      await tx.query("set local role kyber_limits_a");
      return await tx.query("select query from pg_stat_activity where backend_type = 'kyber worker'");
    })) as unknown as { query: string | null }[];
    assert.notEqual(other?.query, statement, "another role does not read the statement");
    let state = "";
    for (let i = 0; i < 500 && state !== "idle"; i++) {
      state = (await activity())[0]?.state ?? "";
      await sleep(10);
    }
    assert.equal(state, "idle");
    await limits({ "kyber.rerun_timeout": "0" });
  });

  test("a session advisory lock does not outlive its rerun", async () => {
    // Called in the statement it is refused, as a function in C that reads what the executor does not; a PL/pgSQL simple expression, which the observer does not see, takes it.
    assert.match((await first("select pg_advisory_lock(4242) is not null, id from a where id = 1", { role: "kyber_limits_a" })).error ?? "", /pg_advisory_lock\(\), which reads what the executor does not/);
    await sql.query("create or replace function take_lock() returns boolean language plpgsql as $$ begin return pg_advisory_lock(4242) is not null; end $$");
    const taken = await first("select take_lock(), id from a where id = 1", { role: "kyber_limits_a" });
    assert.deepEqual(taken.rows, [["t", "1"]], taken.error ?? "");
    await sleep(50);
    assert.deepEqual(await sql.query("select objid from pg_locks where locktype = 'advisory' and objid = 4242"), []);
  });

  test("a statement one subscriber prepares is gone for the next", async () => {
    await sql.query("create or replace function run(statement text) returns int language plpgsql as $$ begin execute statement; return 1; end $$");
    assert.ok((await first("select run('prepare left_behind as select 1'), id from a where id = 1", { role: "kyber_limits_a" })).rows);
    assert.match((await first("select name, a.id from pg_prepared_statements, a where a.id = 1", { role: "kyber_limits_b" })).error ?? "", /pg_prepared_statement\(\)/);
    assert.match((await first("select run('execute left_behind'), id from a where id = 1", { role: "kyber_limits_b" })).error ?? "", /does not exist/);
  });

  test("the seed: no subscriber can set it or read a random value, a PL/pgSQL expression included", async () => {
    await sql.query("create or replace function read_random() returns float8 language plpgsql as $$ begin return random(); end $$");
    await sql.query("create or replace function set_seed() returns text language plpgsql as $$ begin return setseed(0.25)::text; end $$");
    assert.match((await first("select setseed(0.25), id from a where id = 1", { role: "kyber_limits_a" })).error ?? "", /setseed/);
    assert.match((await first("select set_seed(), id from a where id = 1", { role: "kyber_limits_a" })).error ?? "", /setseed/);
    assert.match((await first("select read_random(), id from a where id = 2", { role: "kyber_limits_b" })).error ?? "", /random/);
  });

  test("is_superuser reads the subscriber, not the worker's superuser, and session_user is refused", async () => {
    assert.deepEqual((await first("select current_user::text, current_setting('is_superuser'), id from a where id = 1", { role: "kyber_limits_a" })).rows, [["kyber_limits_a", "off", "1"]]);
    assert.deepEqual((await first("select current_setting('is_superuser'), current_user::text, id from a where id = 2")).rows, [["on", "postgres", "2"]]);
    // A client that set its role has its login as session_user, where the worker's session user is the role.
    assert.match((await first("select session_user::text, id from a where id = 1", { role: "kyber_limits_a" })).error ?? "", /session_user\(\)/);
    assert.match((await first("select set_config('role', 'kyber_limits_b', false), id from a where id = 3", { role: "kyber_limits_a" })).error ?? "", /role/);
    assert.match((await first("select set_config('session_authorization', 'postgres', false), id from a where id = 3", { role: "kyber_limits_a" })).error ?? "", /session_authorization/);
  });

  test("dblink is refused where it is called, so that no connection reaches another subscriber", async () => {
    if ((await sql.query("select 1 from pg_available_extensions where name = 'dblink'")).length === 0) return;
    await sql.query("create extension if not exists dblink");
    await sql.query("create or replace function hidden_dblink() returns text language plpgsql as $$ begin return dblink_connect('left_behind', 'dbname=none'); end $$");
    assert.match((await first("select dblink_connect('left_behind', 'dbname=none'), id from a where id = 1", { role: "kyber_limits_a" })).error ?? "", /another server/);
    assert.match((await first("select hidden_dblink(), id from a where id = 1", { role: "kyber_limits_a" })).error ?? "", /another server/);
  });

  /** The worker's slot, which a call that slipped past the refusal would reach. On the commit ring the worker has none, and a call is refused where it is planned, whatever slot it names. */
  const workerSlot = async () => ((await sql.query<{ slot: string }>("select slot_name as slot from pg_replication_slots where database = current_database() and active")) as { slot: string }[])[0]?.slot ?? "kyber_limits_no_slot";

  test("a query that works on replication slots is refused where it calls one, whoever asks, and the worker goes on", async () => {
    const other = await new Live().subscribe("select id from a where id = 4");
    assert.ok((await other.next())?.rows);
    const { worker } = await state();
    const slot = await workerSlot();
    await admin.query("alter system set output_plugin_libraries = 'pgoutput', 'test_decoding', 'kyber'").catch(() => {});
    await admin.query("select pg_reload_conf()");
    await sleep(300);
    for (const call of [`pg_logical_slot_peek_changes('${slot}', null, null)`, `pg_logical_slot_get_changes('${slot}', null, null)`, `pg_logical_slot_peek_binary_changes('${slot}', null, null)`, `pg_replication_slot_advance('${slot}', pg_current_wal_lsn())`, `pg_create_logical_replication_slot('kyber_limits_made', 'test_decoding')`, `pg_drop_replication_slot('${slot}')`, `pg_copy_logical_replication_slot('${slot}', 'kyber_limits_copied')`])
      for (const role of ["kyber_limits_repl", "kyber_limits_a"]) {
        const failed = await first(`select count(*), id from ${call}, a where id = 1 group by id`, { role });
        assert.match(failed.error ?? "", /works on replication slots/, `${call} as ${role}: ${JSON.stringify(failed)}`);
      }
    // Through a function too, its plan made as it first runs: PL/pgSQL's simple expression, and SQL's, inlined or not.
    await sql.query(`create or replace function takes_plpgsql() returns bigint language plpgsql as $$ begin perform pg_replication_slot_advance('${slot}', pg_current_wal_lsn()); return 1; end $$`);
    await sql.query(`create or replace function takes_sql() returns setof record language sql as $$ select * from pg_logical_slot_peek_changes('${slot}', null, null) $$`);
    assert.match((await first("select takes_plpgsql(), id from a where id = 1", { role: "kyber_limits_repl" })).error ?? "", /works on replication slots/);
    assert.match((await first("select * from takes_sql() as t(l pg_lsn, x xid, d text)", { role: "kyber_limits_repl" })).error ?? "", /works on replication slots/);
    assert.equal((await state()).worker, worker);
    await sql.query("update a set v = v + 1 where id = 4");
    assert.ok((await first("select id from a where id = 5")).rows, "every other query carries on");
    await admin.query("alter system reset output_plugin_libraries").catch(() => {});
    await admin.query("select pg_reload_conf()");
    await other.close();
  });

  test("a slot function reached only through an aggregate's final function is refused where it is planned, and the worker goes on", async () => {
    const other = await new Live().subscribe("select id from a where id = 4");
    assert.ok((await other.next())?.rows);
    const { worker } = await state();
    const slot = await workerSlot();
    await sql.query("create or replace function keep_name(name, int) returns name language sql as 'select $1'");
    // An aggregate's final function is in no expression of the plan: the aggregate's catalog row names it.
    await sql.query("drop aggregate if exists take_slot(int)");
    await sql.query(`create aggregate take_slot(int) (sfunc = keep_name, stype = name, finalfunc = pg_drop_replication_slot, initcond = '${slot}')`);
    for (const role of ["kyber_limits_repl", "kyber_limits_a"]) {
      assert.match((await first("select take_slot(id)::text, count(*) from a where id = 1", { role })).error ?? "", /pg_drop_replication_slot\(\), which works on replication slots/, role);
      assert.match((await first("select take_slot(id) over ()::text, id from a where id = 1", { role })).error ?? "", /works on replication slots/, `${role}, as a window function`);
    }
    assert.equal((await state()).worker, worker);
    assert.ok((await first("select id from a where id = 5")).rows, "every other query carries on");
    await sql.query("drop aggregate take_slot(int)");
    await other.close();
  });

  test("commits that reach a query during its rerun cost one more rerun, not one each", async () => {
    await limits({ "kyber.rerun_max_share": "100" });
    const live = await new Live().subscribe("select busy(0.4), v from a where id = 6");
    assert.ok((await live.next())?.rows);
    const before = (await state()).reruns;
    await sql.query("update a set v = v + 1 where id = 6");
    await sleep(100);
    for (let i = 0; i < 10; i++) await sql.query("update a set v = v + 1 where id = 6");
    for (let i = 0; i < 300 && (await state()).reruns < before + 2; i++) await sleep(10);
    await sleep(600);
    // Two in the usual case. One when the first run began only after all of them, and three when the ten took longer than a run, as on a loaded machine: a run shows every commit before it.
    const reruns = (await state()).reruns - before;
    assert.ok(reruns >= 1 && reruns <= 3, `${reruns} reruns for 11 commits`);
    await live.close();
  });

  test("kyber.rerun_max_share: a query that takes more than its share of the worker runs less often, and still shows the last commit", async () => {
    const statement = (id: number) => `select busy(0.1), v from a where id = ${id}`;
    const count = async (id: number) => {
      const live = await new Live().subscribe(statement(id));
      assert.ok((await live.next())?.rows);
      const before = (await state()).reruns;
      for (let i = 0; i < 30; i++) {
        await sql.query(`update a set v = ${i} where id = ${id}`);
        await sleep(50);
      }
      const reruns = (await state()).reruns - before;
      await sql.query(`update a set v = 1000 where id = ${id}`);
      let last = "";
      // A rerun that changes nothing, as an autovacuum's ANALYZE of the table causes, comes as an empty edit after it: the last body with something in it is the one that shows the commit.
      for (let body = await live.next(5000); body; body = await live.next(1500)) if (!(body.edits && body.edits.length === 0)) last = JSON.stringify(body);
      assert.match(last, /"1000"/, "the last commit reaches it");
      await live.close();
      return reruns;
    };
    await limits({ "kyber.rerun_max_share": "100" });
    const unlimited = await count(7);
    await limits({ "kyber.rerun_max_share": "10" });
    const limited = await count(8);
    assert.ok(unlimited >= 8, `${unlimited} reruns with no limit`);
    assert.ok(limited <= 3, `${limited} reruns at a 10% share`);
  });

  test("kyber.rerun_max_share holds a query whose runs take under 1 ms back only while another query waits: alone, it reflects commits a millisecond apart one by one", { timeout: 180_000 }, async (t) => {
    // Without the preload no backend's commit wakes the worker: from Postgres 16 the WAL's flush does, and before that it looks every 10 ms, past any commit a millisecond later.
    const [{ v }] = (await sql.query<{ v: number }>("select current_setting('server_version_num')::int4 as v")) as [{ v: number }];
    if (!(await state()).preloaded && v < 160000) return t.skip("without the preload, a commit wakes the worker from Postgres 16");
    // A run of about a tenth of a millisecond, which the role's 1 percent puts off for about ten: a share that held it back alone would fold several of these commits into each result. A build with sanitizers still runs it in well under 1 ms.
    await limits({ "kyber.rerun_max_share": "100" });
    await admin.query(`alter role kyber_limits_a in database ${name} set kyber.rerun_max_share = 1`);
    try {
      const live = await new Live().subscribe("select id, v, (select count(*) from generate_series(1, 200)) as n from a where id = 4", { role: "kyber_limits_a" });
      assert.ok((await live.next())?.rows);
      const commits = 500;
      const final = `"${10000 + commits}"`;
      // Until the last commit's result, or 10 s with neither a commit nor a result: a build with sanitizers has delivered them for
      // tens of seconds after the last commit.
      let written = Infinity;
      const reader = (async () => {
        let results = 0;
        let last = "";
        let heard = Date.now();
        while (!last.includes(final) && Date.now() < Math.max(written, heard) + 10_000) {
          const body = await live.next(1000);
          if (body?.edits?.length) {
            results++;
            last = JSON.stringify(body);
            heard = Date.now();
          }
        }
        return { results, last, heard };
      })();
      // Each a millisecond after the last began, never sooner: a writer late on a busy machine that caught up at once would send them faster than any worker reflects them one by one.
      let before: Awaited<ReturnType<typeof state>>;
      const began = Date.now();
      try {
        before = await state();
        let due = performance.now();
        for (let i = 1; i <= commits; i++) {
          while (performance.now() < due) await new Promise((r) => setImmediate(r));
          due = performance.now() + 1;
          await sql.query("update a set v = $1 where id = 4", [10000 + i]);
        }
      } finally {
        written = Date.now();
      }
      const { results, last, heard } = await reader;
      const after = await state();
      const turns = after.reruns + after.deltas - before.reruns - before.deltas;
      const each = (after.run_ms + after.probe_ms - before.run_ms - before.probe_ms) / Math.max(turns, 1);
      const what = `${results} results for ${commits} commits a millisecond or more apart, written in ${written - began} ms, the last result ${heard - written} ms after the last commit; ${turns} runs or probes of ${each.toFixed(3)} ms each`;
      t.diagnostic(what);
      assert.ok(last.includes(final), `the last commit reaches it: ${what}`);
      assert.ok(results >= commits / 2, what);
      await live.close();
    } finally {
      await admin.query(`alter role kyber_limits_a in database ${name} reset kyber.rerun_max_share`);
    }
  });

  test("kyber.rerun_max_share still holds back a query whose runs take under 1 ms while another query waits for the worker", { timeout: 60_000 }, async (t) => {
    // The worker must read the second commit while the cheap query is still put off: before Postgres 16, without the preload, it may look 10 ms late, past the wait.
    const [{ v }] = (await sql.query<{ v: number }>("select current_setting('server_version_num')::int4 as v")) as [{ v: number }];
    if (!(await state()).preloaded && v < 160000) return t.skip("without the preload, a commit wakes the worker from Postgres 16");
    await limits({ "kyber.rerun_max_share": "100" });
    await admin.query(`alter role kyber_limits_a in database ${name} set kyber.rerun_max_share = 1`);
    try {
      // Fast while v is 0 or more, and slow, some 200,000 rows, while it is less. OFFSET keeps it off the delta path: each change is a run.
      const cheap = await new Live().subscribe("select id, v, (select count(*) from generate_series(1, case when v < 0 then 200000 else 1 end)) as n from a where id = 5 offset 0", { role: "kyber_limits_a" });
      // Under the database's share, which puts it off for nothing: whenever a commit reaches it, it waits for the worker.
      const other = await new Live().subscribe("select id, v from b where id = 5");
      assert.ok((await cheap.next())?.rows);
      assert.ok((await other.next())?.rows);
      // Fast runs until one took under a millisecond: the first few make the statement's plan, which in a build with sanitizers can take longer, and the share forgives a wait only where one of the last two runs took less.
      const warm = async () => {
        let ran = Infinity;
        for (let tries = 0; ran >= 0.8; tries++) {
          assert.ok(tries < 50, `a run that should take under 1 ms took ${ran} ms`);
          const before = await state();
          await sql.query("update a set v = abs(v) + 1 where id = 5");
          assert.ok((await cheap.next())?.edits);
          // The worker counts a run once its batch is over, after its result has gone out.
          let after = await state();
          for (const until = Date.now() + 5000; after.reruns === before.reruns && Date.now() < until; after = await state()) await sleep(2);
          assert.equal(after.worker, before.worker, "the worker that counted the run is the one that ran before it");
          assert.ok(after.reruns > before.reruns, "the worker never counted the run");
          ran = after.run_ms - before.run_ms;
        }
      };
      for (let i = 0; i < 3; i++) {
        await warm();
        await sleep(200);
        // A slow run after a fast one: charged at most twice the last run's time and 10 ms, which the role's 1 percent makes a wait
        // of up to a second, longer than any client takes to commit again; and the fast run before it still counts it as a query
        // whose runs take under 1 ms.
        await sql.query("update a set v = -abs(v) - 1 where id = 5");
        assert.ok((await cheap.next())?.edits);
        const before = await state();
        // One commit reaches both while the cheap query is put off: the other is due as the worker reads it, so the cheap one does not run in its batch, and runs in the next, which nothing else waits for.
        await sql.query("with w as (update a set v = abs(v) + 1 where id = 5 returning 1) update b set v = v + 1 where id = 5");
        assert.ok((await other.next())?.edits);
        assert.ok((await cheap.next())?.edits);
        const after = await state();
        const wait = after.run_wait_ms + after.probe_wait_ms - before.run_wait_ms - before.probe_wait_ms;
        assert.ok(after.batches - before.batches >= 2, `the two ran in ${after.batches - before.batches} batch, the cheap one put off ${wait} ms`);
        // And in the pass right after the other's: what was left of its wait came back out of the count.
        assert.ok(wait < 0, `the cheap one waited out its time: ${wait} ms more put off`);
      }
      await Promise.all([cheap.close(), other.close()]);
    } finally {
      await admin.query(`alter role kyber_limits_a in database ${name} reset kyber.rerun_max_share`);
    }
  });

  faultsTest("kyber.rerun_max_share charges a run nothing for the time the machine kept the worker from the CPU, which kyber.preempt_pause stands for", { timeout: 60_000 }, async () => {
    await limits({ "kyber.rerun_max_share": "10", "kyber.preempt_pause": "10" });
    try {
      // OFFSET keeps it off the delta path: each change is a run alone, which the pause ends.
      const live = await new Live().subscribe("select id, v from a where id = 3 offset 0");
      assert.ok((await live.next())?.rows);
      for (let i = 1; i <= 3; i++) {
        // Past the last run's wait: a commit within it would waive what is left and take that back out of the count.
        await sleep(200);
        const before = await state();
        await sql.query(`update a set v = ${i} where id = 3`);
        assert.ok((await live.next())?.edits);
        const after = await state();
        const took = after.run_ms - before.run_ms;
        const wait = after.run_wait_ms - before.run_wait_ms;
        assert.ok(took >= 10, `the run took ${took} ms, its pause among them`);
        // Nine times what it took less the pause, where nine times the whole would be 90 ms and more. The margin is the rounding of the three-decimal figures these are read from.
        assert.ok(wait <= 9 * (took - 10) + 0.05, `a run of ${took} ms, 10 ms of it paused, put its query off for ${wait} ms`);
      }
      await live.close();
    } finally {
      await admin.query(`alter database ${name} reset kyber.preempt_pause`);
      await restart();
    }
  });

  test("CTEs the planner would spend minutes inlining, with no interrupt to stop it, are planned materialized", { timeout: 60_000 }, async () => {
    const chain = "with c0 as (select id from a where id = 1), " + Array.from({ length: 999 }, (_, i) => `c${i + 1} as (select * from c${i})`).join(", ") + " select * from c999";
    const doubling = "with c0 as (select id from a where id = 1), " + Array.from({ length: 39 }, (_, i) => `c${i + 1} as not materialized (select x.id from c${i} x, c${i} y)`).join(", ") + " select * from c39";
    const other = await new Live().subscribe("select id, v from a where id = 9");
    assert.ok((await other.next())?.rows);
    for (const statement of [chain, doubling]) {
      const live = await new Live().subscribe(statement);
      assert.deepEqual((await live.next(30_000))?.rows, [["1"]]);
      await sql.query("update a set v = v + 1 where id = 9");
      assert.ok((await other.next(5000))?.edits);
      await live.close();
    }
    await other.close();
  });

  test("a constant of 128 MB costs a rerun what reading it does, and kyber.rerun_timeout still ends a run on time", { timeout: 120_000 }, async () => {
    // A literal the planner folds into the plan, as it folds a parameter into a custom plan: only the plan holds it.
    const big = "repeat('x', 134217728)";
    await admin.query(`alter database ${name} set kyber.max_worker_memory = 0`);
    await admin.query(`alter database ${name} set kyber.max_result_bytes = 0`);
    try {
      await limits({ "kyber.rerun_timeout": "5000" });
      const cheap = await first(`select id, length(${big} || v::text) as n from a where id = 1`);
      assert.deepEqual(cheap.rows, [["1", "134217729"]], JSON.stringify(cheap).slice(0, 200));
      await limits({ "kyber.rerun_timeout": "1000" });
      assert.ok((await first("select id from a where id = 2")).rows);
      const { worker } = await state();
      const started = Date.now();
      // Each row's work reads the constant again, past the limit, where the executor checks for interrupts.
      const long = await first(`select count(*) from generate_series(1, 100000) g where length(${big} || g::text) > 0`);
      assert.match(long.error ?? "", /kyber\.rerun_timeout/, JSON.stringify(long).slice(0, 200));
      assert.ok(Date.now() - started < 10_000, `the timeout of 1 s ended it after ${Date.now() - started} ms`);
      assert.equal((await state()).worker, worker, "the worker goes on");
    } finally {
      await admin.query(`alter database ${name} reset kyber.max_worker_memory`);
      await admin.query(`alter database ${name} reset kyber.max_result_bytes`);
      await limits({ "kyber.rerun_timeout": "0" });
    }
  });

  test("a cheap query does not wait behind every dirty expensive one, and they still run", async () => {
    await limits({ "kyber.rerun_max_share": "100" });
    const cheap = await new Live().subscribe("select id, v from a where id = 10");
    assert.ok((await cheap.next())?.rows);
    const hogs = new Live();
    const statements = 12;
    for (let i = 0; i < statements; i++) await hogs.subscribe(`select busy(0.3), count(*) + ${i} as n from b`);
    const before = (await state()).reruns;
    let stop = false;
    const writer = (async () => {
      while (!stop) {
        await sql.query("update b set v = v + 1 where id = 10");
        await sleep(20);
      }
    })();
    try {
      await sleep(4000);
      const waits: number[] = [];
      for (let i = 0; i < 7; i++) {
        const started = Date.now();
        await sql.query("update a set v = v + 1 where id = 10");
        assert.ok((await cheap.next(15_000))?.edits);
        waits.push(Date.now() - started);
      }
      waits.sort((x, y) => x - y);
      // Behind every one of them it would wait 3.6 s.
      assert.ok(waits[3]! < 2000, `the cheap query's middle wait was ${waits[3]} ms, with twelve expensive queries of 300 ms dirty`);
      // Each takes 300 ms of the clock: how soon says nothing at load, only that they do.
      for (const deadline = Date.now() + 60_000; (await state()).reruns - before < statements * 2 && Date.now() < deadline; await sleep(50));
      assert.ok((await state()).reruns - before >= statements * 2, "the expensive queries still run");
    } finally {
      stop = true;
      await writer;
    }
    await limits({ "kyber.rerun_max_share": "10" });
  });

  test("a new query's first result does not wait for commits to other queries' tables to stop", { timeout: 60_000 }, async () => {
    await limits({ "kyber.rerun_max_share": "100" });
    // Eight cheap queries of 4 ms that every commit to b makes dirty: a batch of them takes longer than commits are apart, so while the commits go on they are dirty in every batch, and the new query, of no known cost, comes after them.
    const busy: Awaited<ReturnType<typeof sql.watch>>[] = [];
    for (let i = 0; i < 8; i++) busy.push(await sql.watch(`select busy(0.004), count(*) + ${i} as n, sum(v) as s from b`, []));
    // Six writers, so that no batch's time passes without a commit: two left gaps a batch with none dirty could fall in.
    const writers = new Postgres(db, { max: 6 });
    let stop = false;
    const writing = Promise.all(
      Array.from({ length: 6 }, async (_, w) => {
        while (!stop) await writers.query("update b set v = v + 1 where id = $1", [1 + w]);
      }),
    );
    try {
      await sleep(1000);
      const started = Date.now();
      // A statement no query has run yet: one that ran before has a cost known, and is cheap.
      const live = await new Live().subscribe(`select id, ${started} as at from a where id = 3`);
      const body = await live.next(10_000);
      const waited = Date.now() - started;
      await live.close();
      assert.deepEqual(body?.rows, [["3", String(started)]], `no first result in ${waited} ms while b's commits went on`);
      assert.ok(waited < 5000, `the first result took ${waited} ms`);
    } finally {
      stop = true;
      await writing;
      await writers.end();
      await Promise.all(busy.map((l) => l.close()));
    }
    await limits({ "kyber.rerun_max_share": "10" });
  });

  test("a query that catches its timeout's error ends the worker, and the next worker refuses it", { timeout: 60_000 }, async () => {
    await sql.query("create function stubborn() returns int language plpgsql as $$ begin loop begin perform pg_sleep(1); exception when query_canceled then null; end; end loop; end $$");
    await limits({ "kyber.rerun_timeout": "100" });
    const statement = "select stubborn(), id from b where id = 1";
    const before = await new Live().subscribe("select id from a where id = 1");
    assert.ok((await before.next())?.rows);
    const { worker } = await state();
    await new Live().subscribe(statement);
    for (let i = 0; i < 300 && (await state()).worker === worker; i++) await sleep(100);
    assert.notEqual((await state()).worker, worker);
    const refused = await first(statement);
    assert.equal(refused.code, "57014");
    assert.match(refused.error ?? "", /refuses/);
    assert.ok((await first("select id from a where id = 2")).rows, "every other query carries on");
    await limits({ "kyber.rerun_timeout": "0" });
  });

  test("a subscriber's settings tighten what a run may use, and cannot end the worker", { timeout: 60_000 }, async () => {
    const [worker] = (await sql.query<{ w: string; h: string }>("select current_setting('work_mem') as w, current_setting('hash_mem_multiplier') as h")) as [{ w: string; h: string }];
    const read = async (settings: Record<string, string>) => {
      const live = await sql.as({ settings }).watch<{ w: string; h: string }>("select current_setting('work_mem') as w, current_setting('hash_mem_multiplier') as h", []);
      const row = live.data[0]!;
      await live.close();
      return row;
    };
    assert.deepEqual(await read({ work_mem: "1GB", hash_mem_multiplier: "1000" }), worker, "raised: the worker's own");
    assert.deepEqual(await read({ work_mem: "64kB", hash_mem_multiplier: "1" }), { w: "64kB", h: "1" }, "lowered: as asked");
    const before = (await state()).worker;
    const settings = { exit_on_error: "on", ...(Number((await sql.query<{ v: string }>("show server_version_num"))[0]!.v) >= 170000 ? { transaction_timeout: "1" } : {}) };
    await assert.rejects(sql.as({ settings }).watch("select 1 / (id - id) as x from generate_series(1, 200000) id", []), (e) => e instanceof LiveError && /division by zero/.test(e.message));
    assert.equal((await state()).worker, before);
  });

  test("a function that sets what ends a session ends the worker once, and the next refuses its query", { timeout: 60_000 }, async () => {
    await sql.query(`create or replace function ends_a_session() returns int language plpgsql set exit_on_error = on as $$ begin raise exception 'gone'; end $$`);
    const statement = "select ends_a_session(), id from b where id = 3";
    const before = await new Live().subscribe("select id from a where id = 3");
    assert.ok((await before.next())?.rows);
    const { worker } = await state();
    await new Live().subscribe(statement);
    for (let i = 0; i < 300 && (await state()).worker === worker; i++) await sleep(100);
    assert.notEqual((await state()).worker, worker);
    assert.match((await first(statement)).error ?? "", /refuses/);
    assert.ok((await first("select id from a where id = 4")).rows, "every other query carries on");
    await sql.query("drop function ends_a_session() cascade");
  });

  test("a worker takes neither setting from its database: a rerun's error stays its query's", { timeout: 120_000 }, async () => {
    await admin.query(`alter database ${name} set exit_on_error = on`);
    try {
      await admin.query(`select pg_terminate_backend(pid) from pg_stat_activity where datname = '${name}' and backend_type = 'kyber worker'`);
      for (let i = 0; i < 100 && (await admin.query(`select 1 from pg_replication_slots where database = '${name}' and active`)).length > 0; i++) await sleep(50);
      const live = await sql.watch<{ x: number }>("select 1 as x");
      const before = (await state()).worker;
      await assert.rejects(sql.watch("select 1 / (x - x) as y from (values (1)) v (x)"), (e) => e instanceof LiveError && /division by zero/.test(e.message));
      assert.equal((await state()).worker, before);
      await live.close();
    } finally {
      await admin.query(`alter database ${name} reset exit_on_error`);
    }
  });

  test("the query that ended the last worker is refused by the next that runs, past one whose connection was refused", { timeout: 60_000 }, async () => {
    await sql.query("create or replace function stubborn_again() returns int language plpgsql as $$ begin loop begin perform pg_sleep(1); exception when query_canceled then null; end; end loop; end $$");
    await limits({ "kyber.rerun_timeout": "100" });
    const statement = "select stubborn_again(), id from b where id = 2";
    const held = new Postgres(db, { max: 1 });
    try {
      await held.query("select 1"); // a session already in when connections stop
      const before = await new Live().subscribe("select id from a where id = 3");
      assert.ok((await before.next())?.rows);
      const { worker } = await state();
      await new Live().subscribe(statement);
      for (let i = 0; i < 300 && (await state()).worker === worker; i++) await sleep(100);
      assert.notEqual((await state()).worker, worker);
      // A worker started now cannot connect.
      await admin.query(`alter database ${name} allow_connections false`);
      try {
        await assert.rejects(held.query("select * from kyber.subscribe(7700000101, 'select 1')"), /did not start/);
      } finally {
        await admin.query(`alter database ${name} allow_connections true`);
      }
      const refused = await first(statement);
      assert.equal(refused.code, "57014");
      assert.match(refused.error ?? "", /refuses/);
    } finally {
      await held.end();
      await limits({ "kyber.rerun_timeout": "0" });
    }
  });
});
