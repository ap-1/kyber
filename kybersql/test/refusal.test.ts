// A statement the delta path refuses is classified once, not at every run: its kept plan remembers the refusal until a
// message comes that can change it (refusal_holds in extension/src/worker.c). A database of its own, so that the
// worker's counters count these tests alone.
import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";
import { type LiveQuery } from "../src/index.ts";
import { Postgres } from "./reference/index.ts";
import { dropWithWorker, liveSkip, sleep } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await liveSkip(url);

type Server = { queries: number; reruns: number; families: number; family_queries: number; deltas: number; delta_queries: number; delta_breaks: number; delta_revalidations: number; classifications: number };

describe("a statement the delta path refused", { skip }, () => {
  const name = "kyber_test_refusal";
  const db = url ? Object.assign(new URL(url), { pathname: `/${name}` }).href : "";
  const admin = new Postgres(url!, { max: 1 });
  const sql = new Postgres(db, { max: 4 });
  const reader = sql.as({ role: "kyber_refusal_reader" });
  const server = async () => JSON.parse(((await sql.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s) as Server;
  const drop = async () => {
    await admin.query(`select pg_terminate_backend(pid) from pg_stat_activity where datname = '${name}' and backend_type = 'kyber worker'`);
    for (let i = 0; i < 100 && (await admin.query(`select 1 from pg_replication_slots where database = '${name}' and active`)).length > 0; i++) await sleep(50);
    await dropWithWorker(admin, name);
  };
  /** Its subscription is dropped by the worker's next pass: what is counted next is another query's. */
  const close = async (live: LiveQuery<unknown[]>) => {
    await live.close();
    for (let i = 0; i < 200 && (await server()).queries > 0; i++) await sleep(10);
  };
  before(async () => {
    await drop();
    await admin.query(`create database ${name} template template0`);
    await sql.query("create extension kyber");
    // No run is put off, so that a thousand writes take seconds; and no check or scrub runs a query on the path, so that every run counted is a write's.
    await sql.query(`alter database ${name} set kyber.rerun_max_share = 100`);
    await sql.query(`alter database ${name} set kyber.delta_check_seconds = 0`);
    await sql.query(`alter database ${name} set kyber.delta_scrub_share = 0`);
    // Off probation, which a build with assertions or faults may set (the crash hunt's servers do): a change on probation is
    // delivered from a run, so the counts would not say which way a write went.
    await sql.query(`alter database ${name} set kyber.delta_probation = 0`);
    await sql.query("do $$ begin if not exists (select from pg_roles where rolname = 'kyber_refusal_reader') then create role kyber_refusal_reader; end if; end $$");
    await sql.query("grant usage on schema public to kyber_refusal_reader");
    // Volatile functions, which the path refuses: one for a target, one for a policy.
    await sql.query("create function refusal_vol(int) returns int language sql volatile as 'select $1'");
    await sql.query("create function refusal_vol_true() returns boolean language sql volatile as 'select true'");
    await sql.query("grant execute on function refusal_vol_true() to kyber_refusal_reader");
  });
  after(async () => {
    try {
      await sql.end();
      await drop();
    } finally {
      await admin.end();
    }
  });

  test("is classified a few times under a thousand writes, not at every run", { timeout: 600_000 }, async () => {
    await sql.query("create table refusal_runs (id text primary key, owner int not null, v int not null) with (autovacuum_enabled = false)");
    await sql.query("create index on refusal_runs (owner)");
    await sql.query("insert into refusal_runs select 'k' || g, g % 40, g from generate_series(1, 2000) g");
    await sql.query("analyze refusal_runs");
    const statements: [string, string, unknown[]][] = [
      ["a unique key's lookup", "select v from refusal_runs where id = $1", ["k7"]],
      ["a volatile function", "select id, refusal_vol(v) as v from refusal_runs where owner = $1 order by id", [7]],
    ];
    const write = "update refusal_runs set v = v + 1 where id = 'k7'";
    for (const [what, text, params] of statements) {
      const live = await sql.watch<{ v: number }>(text, params as never);
      // The first runs are a fresh parse's and then the kept plan's: each made after the setup's messages classifies.
      for (let i = 0; i < 5; i++) {
        await sql.query(write);
        await live.sync();
      }
      const a = await server();
      for (let i = 0; i < 1000; i++) {
        await sql.query(write);
        await live.sync();
      }
      const b = await server();
      const [runs, classified] = [b.reruns - a.reruns, b.classifications - a.classifications];
      assert.equal(b.deltas - a.deltas, 0, `${what}: it stays on runs`);
      assert.ok(runs >= 1000, `${what}: a run a write, ${runs} in all`);
      // A message from elsewhere (autovacuum of a catalog, say) forgets a refusal, which then costs a run its two classifications again.
      assert.ok(classified <= 8, `${what}: it was classified ${classified} times in ${runs} runs`);
      assert.deepEqual(live.data, await sql.query(text, params as never), `${what}: the result is a fresh run's`);
      await close(live);
    }
  });

  test("is classified once for a family that runs it, not at each member's run", { timeout: 600_000 }, async () => {
    await sql.query("create table refusal_family (id text primary key, v int not null) with (autovacuum_enabled = false)");
    await sql.query("insert into refusal_family select 'k' || g, g from generate_series(1, 2000) g");
    await sql.query("analyze refusal_family");
    const text = "select v from refusal_family where id = $1";
    const ids = Array.from({ length: 20 }, (_, i) => `k${i + 1}`);
    const write = `update refusal_family set v = v + 1 where id in (${ids.map((id) => `'${id}'`).join(", ")})`;
    const lives = await Promise.all(ids.map((id) => sql.watch<{ v: number }>(text, [id])));
    const sync = () => Promise.all(lives.map((l) => l.sync()));
    // Until the plan cache has chosen its generic plan, each query runs alone (kept_plan_settled).
    for (let i = 0; i < 10; i++) {
      await sql.query(write);
      await sync();
    }
    const a = await server();
    for (let i = 0; i < 200; i++) {
      await sql.query(write);
      await sync();
    }
    const b = await server();
    const [members, classified] = [b.family_queries - a.family_queries, b.classifications - a.classifications];
    assert.ok(members >= 200 * ids.length * 0.9, `most runs are a family's: ${members} of ${b.reruns - a.reruns}`);
    assert.ok(classified <= 8, `it was classified ${classified} times for ${members} members' runs`);
    for (const [i, live] of lives.entries()) assert.deepEqual(live.data, await sql.query(text, [ids[i]]), `${ids[i]}: the result is a fresh run's`);
    await Promise.all(lives.map((l) => l.close()));
    for (let i = 0; i < 200 && (await server()).queries > 0; i++) await sleep(10);
  });

  /**
   * Where a live query goes once a change to what its classification reads has reached it: how many queries are on the path,
   * and whether a write to a row it holds is a delta, or a run the path chose for costing less (delta_breaks). A write whose run
   * a cache invalidation cost (a catalog change still on its way through decoding, counted in delta_revalidations) found
   * nothing out, and is made again.
   */
  const where = async (live: LiveQuery<unknown[]>, write: string): Promise<{ delta: boolean; broke: boolean; on: number }> => {
    for (let i = 0; ; i++) {
      // The first write's run classifies, where the change's own did not reach the query; the second says where it went.
      await sql.query(write);
      await live.sync();
      const a = await server();
      await sql.query(write);
      await live.sync();
      const b = await server();
      if (b.delta_revalidations === a.delta_revalidations || i === 8) return { delta: b.deltas > a.deltas, broke: b.delta_breaks > a.delta_breaks, on: b.delta_queries };
    }
  };

  type Step = { change: string; path: boolean };
  type Scenario = { what: string; setup: string[]; text: string; params: unknown[]; write: string; asReader?: boolean; steps: Step[] };

  /**
   * A refused statement's table and catalog changed one way and back. At each step its live query is classified again, and goes
   * where a statement of the same text, new to the worker, goes, and its result is a fresh run's.
   */
  const play = async (s: Scenario): Promise<void> => {
    for (const statement of s.setup) await sql.query(statement);
    const { text, write } = s;
    const as = s.asReader ? reader : sql;
    const live = (await as.watch(text, s.params as never)) as LiveQuery<unknown[]>;
    try {
      const start = await where(live, write);
      assert.deepEqual([start.on, start.delta], [0, false], `${s.what}: refused at first`);
      for (const [i, step] of s.steps.entries()) {
        const a = await server();
        await sql.query(step.change);
        const here = await where(live, write);
        const b = await server();
        assert.ok(b.classifications > a.classifications, `${s.what}: classified again after ${step.change}`);
        assert.equal(here.on, step.path ? 1 : 0, `${s.what}: after ${step.change}, ${step.path ? "on the path" : "on runs"}`);
        // On the path, the write is a delta, or a run the path chose (a unique lookup costs a probe's); refused, a run.
        assert.equal(here.delta || here.broke, step.path, `${s.what}: after ${step.change}, the write ${step.path ? "taken by the path" : "run"}`);
        assert.deepEqual(live.data, await as.query(text, s.params as never), `${s.what}: after ${step.change}, the result is a fresh run's`);
        // A statement new to the worker is classified afresh, as the plan cache analyzes it now.
        const fresh = (await as.watch(`/* fresh ${i} */ ${text}`, s.params as never)) as LiveQuery<unknown[]>;
        const both = await where(fresh, write);
        assert.equal(both.on - here.on, step.path ? 1 : 0, `${s.what}: after ${step.change}, a new statement ${step.path ? "takes" : "refuses"} the path`);
        await fresh.close();
        for (let j = 0; j < 200 && (await server()).queries > 1; j++) await sleep(10);
      }
      // Where it ends up refused, it stays so with no classification at each run, as it did before the changes.
      const last = s.steps.at(-1)!;
      if (!last.path) {
        await where(live, write);
        const a = await server();
        for (let i = 0; i < 50; i++) {
          await sql.query(write);
          await live.sync();
        }
        const b = await server();
        assert.ok(b.classifications - a.classifications <= 4, `${s.what}: refused again, it was classified ${b.classifications - a.classifications} times in ${b.reruns - a.reruns} runs`);
        assert.deepEqual(live.data, await as.query(text, s.params as never), `${s.what}: the result is a fresh run's`);
      }
    } finally {
      await close(live);
    }
  };

  const scenarios: Scenario[] = [
    {
      what: "a unique key's lookup, its key dropped and added back",
      setup: [
        "create table refusal_t_key (id text primary key, owner int not null, v int not null) with (autovacuum_enabled = false)",
        "create index on refusal_t_key (id)",
        "insert into refusal_t_key select 'k' || g, g % 40, g from generate_series(1, 400) g",
        // With no key, a table logged whole is keyed by every column (classify_driving's keyless).
        "alter table refusal_t_key replica identity full",
        "analyze refusal_t_key",
      ],
      text: "select v from refusal_t_key where id = $1",
      params: ["k7"],
      write: "update refusal_t_key set v = v + 1 where id = 'k7'",
      steps: [
        { change: "alter table refusal_t_key drop constraint refusal_t_key_pkey", path: true },
        { change: "alter table refusal_t_key add primary key (id)", path: false },
      ],
    },
    {
      what: "a lookup by a unique index, the index dropped, then made again as the replica identity",
      setup: [
        "create table refusal_t_uq (k int primary key, id text not null, v int not null) with (autovacuum_enabled = false)",
        "create unique index refusal_t_uq_id on refusal_t_uq (id)",
        "insert into refusal_t_uq select g, 'k' || g, g from generate_series(1, 400) g",
        "analyze refusal_t_uq",
      ],
      text: "select k, v from refusal_t_uq where id = $1",
      params: ["k7"],
      write: "update refusal_t_uq set v = v + 1 where id = 'k7'",
      steps: [
        { change: "drop index refusal_t_uq_id", path: true },
        // The identity the classification on the path was made by changes, so it is made again: one row. (An index made alone leaves that classification as it was, since one row decides only which way a query goes.)
        { change: "do $$ begin create unique index refusal_t_uq_id on refusal_t_uq (id); alter table refusal_t_uq replica identity using index refusal_t_uq_id; end $$", path: false },
      ],
    },
    {
      what: "a table's replica identity, none, then FULL, then none, then an index",
      setup: [
        "create table refusal_t_ri (k int not null, owner int not null, v int not null) with (autovacuum_enabled = false)",
        "create index on refusal_t_ri (owner)",
        "insert into refusal_t_ri select g, g % 40, g from generate_series(1, 2000) g",
        "analyze refusal_t_ri",
      ],
      text: "select k, v from refusal_t_ri where owner = $1 order by k",
      params: [7],
      write: "update refusal_t_ri set v = v + 1 where k = 7",
      steps: [
        { change: "alter table refusal_t_ri replica identity full", path: true },
        { change: "alter table refusal_t_ri replica identity default", path: false },
        { change: "create unique index refusal_t_ri_k on refusal_t_ri (k)", path: false },
        { change: "alter table refusal_t_ri replica identity using index refusal_t_ri_k", path: true },
      ],
    },
    {
      what: "a policy that calls a volatile function, replaced and put back",
      setup: [
        "create table refusal_t_rls (k int primary key, owner int not null, v int not null) with (autovacuum_enabled = false)",
        "create index on refusal_t_rls (owner)",
        "insert into refusal_t_rls select g, g % 40, g from generate_series(1, 2000) g",
        "analyze refusal_t_rls",
        "grant select on refusal_t_rls to kyber_refusal_reader",
        "alter table refusal_t_rls enable row level security",
        "create policy p on refusal_t_rls using (refusal_vol_true())",
      ],
      text: "select k, v from refusal_t_rls where owner = $1 order by k",
      params: [7],
      write: "update refusal_t_rls set v = v + 1 where k = 7",
      asReader: true,
      steps: [
        { change: "alter policy p on refusal_t_rls using (true)", path: true },
        { change: "alter policy p on refusal_t_rls using (refusal_vol_true())", path: false },
      ],
    },
    {
      what: "a column's type, which a table keyed by every column cannot key by, changed and changed back",
      setup: [
        "create table refusal_t_ty (id text not null, owner int not null, v numeric not null) with (autovacuum_enabled = false)",
        "create index on refusal_t_ty (owner)",
        "insert into refusal_t_ty select 'k' || g, g % 40, g from generate_series(1, 2000) g",
        "alter table refusal_t_ty replica identity full",
        "analyze refusal_t_ty",
      ],
      text: "select id from refusal_t_ty where owner = $1 order by id",
      params: [7],
      write: "update refusal_t_ty set id = id || '' where id = 'k7'",
      steps: [
        // numeric's equal values are not its bytes (1.0 and 1.00): no key of its column.
        { change: "alter table refusal_t_ty alter column v type int", path: true },
        { change: "alter table refusal_t_ty alter column v type numeric", path: false },
      ],
    },
    {
      what: "a function's volatility",
      setup: [
        "create table refusal_t_fn (k int primary key, owner int not null, v int not null) with (autovacuum_enabled = false)",
        "create index on refusal_t_fn (owner)",
        "insert into refusal_t_fn select g, g % 40, g from generate_series(1, 2000) g",
        "analyze refusal_t_fn",
        "create function refusal_t_fn_f(int) returns int language sql volatile as 'select $1'",
      ],
      text: "select k, refusal_t_fn_f(v) as v from refusal_t_fn where owner = $1 order by k",
      params: [7],
      write: "update refusal_t_fn set v = v + 1 where k = 7",
      steps: [
        { change: "alter function refusal_t_fn_f(int) immutable", path: true },
        // A function's message sweeps the kept plans that can call it, their classifications with them (sweep_catalog_changes).
        { change: "alter function refusal_t_fn_f(int) volatile", path: false },
      ],
    },
  ];

  for (const s of scenarios) {
    test(`classified again when what it read changes: ${s.what}`, { timeout: 300_000 }, () => play(s));
  }
});
