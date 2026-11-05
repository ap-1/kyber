// What one live query can do to the others inside the server: a rerun's limits, and what it leaves behind in the worker, the one session every subscriber shares.
import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";
import { Postgres } from "../src/index.ts";
import { liveModes, sleep } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const { modes, skip } = await liveModes(url);
const server = skip || !modes.includes("server") ? skip || "kyber is not preloaded on the test server" : false;

describe("a rerun's limits", { skip: server }, () => {
  // A database of its own: its settings are the worker's, and only these queries count on its worker.
  const name = "kyber_test_limits";
  const db = url ? Object.assign(new URL(url), { pathname: `/${name}` }).href : "";
  const admin = new Postgres(url!, { max: 1 });
  const sql = new Postgres(db, { max: 8, onnotice: () => {} });
  let nextChannel = 1;

  type Body = { error?: string; code?: string; rows?: string[][]; edits?: unknown[]; cols?: unknown[]; n?: number };
  const state = async () => JSON.parse(((await sql.unsafe<{ s: string }[]>("select kyber.server() as s")) as [{ s: string }])[0].s) as { worker: number; epoch: number; reruns: number; queries: number };

  // One subscription, read through kyber.next.
  class Live {
    channel = nextChannel++;
    after = 0;
    id = 0;
    epoch = 0;
    readonly bodies: Body[] = [];
    async subscribe(query: string, options: { role?: string; settings?: string[]; params?: string[] } = {}): Promise<this> {
      const [r] = (await sql.unsafe("select id::text, epoch::text from kyber.subscribe($1::bigint, $2, $3::text[], $4::text[], $5::regrole)", [this.channel, query, options.params ?? null, options.settings ?? null, options.role ?? null])) as unknown as [{ id: string; epoch: string }];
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
        const rows = (await sql.unsafe("select seq::text, sub::text, body from kyber.next($1::bigint, $2::bigint, $3::int4, $4::bigint)", [this.channel, this.after, Math.min(left, 500), this.epoch])) as unknown as { seq: string; sub: string; body: string }[];
        for (const r of rows) {
          this.after = Number(r.seq);
          if (Number(r.sub) > 0) this.bodies.push(JSON.parse(r.body));
        }
        const body = this.bodies.shift();
        if (body) return body;
      }
    }
    async close() {
      await sql.unsafe("select kyber.unsubscribe($1::bigint)", [this.id]);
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
    for (const [k, v] of Object.entries(settings)) await admin.unsafe(`alter database ${name} set ${k} = '${v}'`);
    await restart();
  };
  const restart = async () => {
    await admin.unsafe(`select pg_terminate_backend(pid) from pg_stat_activity where datname = '${name}' and backend_type = 'kyber worker'`);
    for (let i = 0; i < 100 && (await admin.unsafe(`select 1 from pg_replication_slots where database = '${name}'`)).length > 0; i++) await sleep(50);
  };
  const drop = async () => {
    await restart();
    await admin.unsafe(`drop database if exists ${name} with (force)`);
  };

  before(async () => {
    await drop();
    await admin.unsafe(`create database ${name}`);
    await sql.unsafe("create extension kyber");
    for (const statement of [
      "create table a (id int primary key, v int not null)",
      "create table b (id int primary key, v int not null)",
      "insert into a select g, 0 from generate_series(1, 10) g",
      "insert into b select g, 0 from generate_series(1, 10) g",
      "create function nap(seconds float8) returns int language plpgsql as $$ begin perform pg_sleep(seconds); return 1; end $$",
      "grant select on a, b to public",
    ])
      await sql.unsafe(statement);
    await sql.unsafe("do $$ begin if not exists (select from pg_roles where rolname = 'kyber_limits_a') then create role kyber_limits_a; end if; if not exists (select from pg_roles where rolname = 'kyber_limits_b') then create role kyber_limits_b; end if; if not exists (select from pg_roles where rolname = 'kyber_limits_repl') then create role kyber_limits_repl replication; end if; end $$");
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
    await admin.unsafe("select pg_cancel_backend($1)", [worker]);
    await sleep(200);
    await sql.unsafe("update a set v = v + 1 where id = 1");
    assert.ok((await fast.next())?.edits, "the live query carried on");
    assert.equal((await state()).worker, worker);

    const slow = await new Live().subscribe("select nap(30), id from b where id = 1");
    await sleep(300);
    await admin.unsafe("select pg_cancel_backend($1)", [worker]);
    const canceled = await slow.next();
    assert.equal(canceled?.code, "57014");
    assert.match(canceled?.error ?? "", /cancel/);
    await sql.unsafe("update a set v = v + 1 where id = 1");
    assert.ok((await fast.next())?.edits, "the other live query carried on");
    assert.equal((await state()).worker, worker);
    await fast.close();
  });

  test("kyber.rerun_timeout ends the live query that passes it, naming it, and no subscriber's setting lifts it", async () => {
    await limits({ "kyber.rerun_timeout": "300" });
    const fast = await new Live().subscribe("select id, v from a where id = 1");
    assert.ok((await fast.next())?.rows);
    const { worker } = await state();
    const started = Date.now();
    const slow = await new Live().subscribe("select nap(30), id from b where id = 1");
    await sql.unsafe("update a set v = v + 1 where id = 1");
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
    await limits({ "kyber.rerun_timeout": "1000" });
  });

  test("a query that catches its timeout's error ends the worker, and the next worker refuses it", { timeout: 60_000 }, async () => {
    await sql.unsafe("create function stubborn() returns int language plpgsql as $$ begin loop begin perform pg_sleep(1); exception when query_canceled then null; end; end loop; end $$");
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
    await limits({ "kyber.rerun_timeout": "1000" });
  });
});
