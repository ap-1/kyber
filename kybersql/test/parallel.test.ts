// Runs in parallel: a run alone plans as a client's query would, once a run of it read every table whole, and what a parallel worker reads is read whole.
import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";
import { LiveError } from "../src/index.ts";
import { Postgres } from "./reference/index.ts";
import { dropWithWorker, liveSkip, sameAsRun, sleep } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const server = await liveSkip(url);

describe("runs in parallel", { skip: server }, () => {
  // A database of its own, whose settings its worker starts with: parallel plans cost nothing, so the planner makes them of small tables, and the leader runs no part of one, so every row a scan below a Gather returns comes from a parallel worker. No delta path, so every write runs its queries.
  const name = "kyber_test_parallel";
  const db = url ? Object.assign(new URL(url), { pathname: `/${name}` }).href : "";
  const admin = new Postgres(url!, { max: 1 });
  const sql = new Postgres(db, { max: 4, onnotice: () => {} });
  type Counts = { reruns: number; parallel_runs: number };
  const counts = async () => JSON.parse(((await sql.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s) as Counts;
  const until = async (what: string, ok: () => Promise<boolean>, ms = 20_000) => {
    const deadline = Date.now() + ms;
    while (!(await ok())) {
      if (Date.now() > deadline) throw new Error(`Not within ${ms} ms: ${what}`);
      await sleep(25);
    }
  };
  const drop = () => dropWithWorker(admin, name);
  // A patched Postgres's commit ring wakes a query by what its run locked, which the leader takes and a parallel worker's reads would not add to: there every run stays serial (worker.c).
  const here = { ring: false };
  // The worker publishes its counts at the end of each pass, after the result a sync waits for: a reading waits for what the test made.
  const reach = async (from: Counts, runs: number, parallel?: number) => {
    await until(`${runs} runs and ${parallel ?? "any"} in parallel`, async () => {
      const c = await counts();
      return c.reruns - from.reruns >= runs && (parallel === undefined || c.parallel_runs - from.parallel_runs >= parallel);
    });
    await sleep(100);
    return counts();
  };

  before(async () => {
    await drop();
    await admin.query(`create database ${name} template template0`);
    for (const setting of ["parallel_setup_cost = 0", "parallel_tuple_cost = 0", "min_parallel_table_scan_size = 0", "parallel_leader_participation = off", "max_parallel_workers_per_gather = 2", "kyber.delta_path = off"])
      await admin.query(`alter database ${name} set ${setting}`);
    for (const statement of [
      "create extension kyber",
      // More rows than a run keeps the keys of from one table (MAX_KEYS_PER_REL), so a scan of all of them reads it whole.
      "create table t (id int primary key, k int not null, f float8 not null)",
      "insert into t select g, 1, g / 7.0 from generate_series(1, 30000) g",
      "create table weights (id int primary key, w float8 not null)",
      "insert into weights values (1, 1)",
      // Parallel safe, as its author says, and it reads a table, whole: a parallel worker that called it would read weights where nothing observes it.
      "create function weight() returns float8 language plpgsql stable parallel safe as $$ begin return (select max(w) from weights); end $$",
      "create table small (id int primary key)",
      "insert into small select generate_series(1, 1500)",
      "analyze t, weights, small",
    ])
      await sql.query(statement);
    const [{ core, mode }] = (await sql.query<{ core: string; mode: string | null }>("select kyber.core_info() as core, current_setting('kyber.core_mode', true) as mode")) as [{ core: string; mode: string | null }];
    here.ring = JSON.parse(core).core_hooks === true && mode !== "logical";
  });
  after(async () => {
    try {
      await sql.end();
      await drop();
    } finally {
      await admin.end();
    }
  });

  test("a query whose run read its table whole runs in parallel from its next run, and returns what a client's run of it does", async () => {
    const text = "select k, sum(f) as s, count(*)::int as n from t group by k order by k";
    const start = await counts();
    const live = await sql.watch<{ k: number; s: number; n: number }>(text, []);
    try {
      const before = await reach(start, 1);
      for (let i = 0; i < 5; i++) {
        await sql.query(`update t set f = f + 1, k = ${i % 3} where id = ${100 + i}`);
        await live.sync();
        assert.deepEqual(live.data.map((r) => [r.k, r.n]), ((await sql.query(text)) as { k: number; n: number }[]).map((r) => [r.k, r.n]));
        // A float's sum is the order of its rows', which parallel workers finish in any order.
        for (const [j, r] of ((await sql.query(text)) as { s: number }[]).entries()) assert.ok(Math.abs(live.data[j]!.s - r.s) <= 1e-9 * Math.abs(r.s));
      }
      const now = await reach(before, 5);
      assert.equal(now.reruns - before.reruns, 5);
      assert.equal(now.parallel_runs - before.parallel_runs, here.ring ? 0 : 5, here.ring ? "every run serial on the commit ring" : "every run in parallel");
    } finally {
      await live.close();
    }
  });

  test("a subscriber's max_parallel_workers_per_gather of 0, or its database's, keeps its runs serial, as it keeps a client's", async () => {
    const runSerially = async (client: Pick<Postgres, "watch" | "query">, text: string) => {
      const start = await counts();
      const live = await client.watch<{ k: number; s: number }>(text, []);
      try {
        const before = await reach(start, 1);
        for (let i = 0; i < 3; i++) {
          await sql.query(`update t set f = f + 1 where id = ${200 + i}`);
          await live.sync();
          // Serial on both sides, so the float sums add in the same order.
          await sameAsRun(live.data, client, text);
        }
        const now = await reach(before, 3);
        assert.equal(now.parallel_runs, before.parallel_runs, `no run in parallel: ${text}`);
      } finally {
        await live.close();
      }
    };
    await runSerially(sql.as({ settings: { max_parallel_workers_per_gather: "0" } }), "select k, sum(f) as s from t group by k order by k");
    await admin.query(`alter database ${name} set max_parallel_workers_per_gather = 0`);
    try {
      // A client's session takes it at login: a new one.
      const fresh = new Postgres(db, { max: 1, onnotice: () => {} });
      try {
        await runSerially(fresh, "select k, sum(f) as s, min(id) as m from t group by k order by k");
      } finally {
        await fresh.end();
      }
    } finally {
      await admin.query(`alter database ${name} set max_parallel_workers_per_gather = 2`);
    }
  });

  test("a query with parameters runs serial until the plan cache has settled its kept plan, which a family of it reads, and then in parallel", async () => {
    const text = "select k, sum(f) as s, count(*)::int as n from t where f > $1 group by k order by k";
    const write = (i: number) => sql.query(`update t set f = f + 1 where id = ${200 + i}`);
    const start = await counts();
    const live = await sql.watch<{ k: number; s: number; n: number }>(text, [0]);
    try {
      await reach(start, 1);
      // The plan cache chooses between a generic plan and custom ones on the run after five custom plans, and only a run of the kept plan counts toward it.
      for (let i = 0; i < 4; i++) {
        await write(i);
        await live.sync();
      }
      let now = await reach(start, 5);
      assert.equal(now.parallel_runs, start.parallel_runs, "serial while the plan cache counts");
      for (let i = 4; i < 9 && now.parallel_runs === start.parallel_runs; i++) {
        await write(i);
        await live.sync();
        now = await reach(now, 1);
      }
      assert.equal(now.parallel_runs > start.parallel_runs, !here.ring, here.ring ? "serial on the commit ring" : "in parallel once it settled");
      const fresh = (await sql.query(text, [0])) as { k: number; s: number; n: number }[];
      assert.deepEqual(live.data.map((r) => [r.k, r.n]), fresh.map((r) => [r.k, r.n]));
    } finally {
      await live.close();
    }
  });

  test("a filtered query whose run kept its rows' keys stays serial, and a write those keys and terms miss runs nothing", async () => {
    await sql.query("update t set k = 2 where id <= 300");
    const start = await counts();
    const live = await sql.watch<{ id: number }>("select id from t where k = 2 order by id", []);
    try {
      const before = await reach(start, 1);
      await sql.query("update t set f = f + 1 where id = 1");
      await live.sync();
      const ran = await reach(before, 1);
      // A write to a row it never returned, of a value its terms do not match, reaches it only if it read the table whole.
      await sql.query("update t set f = f + 1 where id = 5000");
      await live.sync();
      await sleep(300);
      const now = await counts();
      assert.equal(now.reruns, ran.reruns, "the write it misses runs nothing");
      assert.equal(now.parallel_runs, before.parallel_runs, "serial throughout");
    } finally {
      await live.close();
      await sql.query("update t set k = 1 where k = 2");
    }
  });

  test("a parallel run whose scan returned few enough rows to keep the keys of runs serial again, and keeps them", async () => {
    const start = await counts();
    const live = await sql.watch<{ s: number; n: number }>("select sum(f) as s, count(*)::int as n from t where k = 1", []);
    try {
      await reach(start, 1);
      await sql.query("update t set f = f + 1 where id = 2");
      await live.sync();
      const before = await reach(start, 2, here.ring ? undefined : 1);
      // All but ten rows leave k = 1: the next run is in parallel, and its scan returns ten.
      await sql.query("update t set k = 3 where id > 10");
      await live.sync();
      assert.equal(live.data[0]!.n, 10);
      if (here.ring) {
        assert.equal((await reach(before, 1)).parallel_runs, start.parallel_runs, "serial on the commit ring");
        return;
      }
      await reach(before, 1, 1);
      // A write the parallel run's read set reaches, being the whole table: its run is serial.
      await sql.query("update t set f = f + 1 where id = 20000");
      await live.sync();
      const serial = await reach(before, 2);
      assert.equal(serial.parallel_runs - before.parallel_runs, 1);
      // That serial run kept its ten keys and its term: a write to another row runs nothing.
      await sql.query("update t set f = f + 1 where id = 20001");
      await live.sync();
      await sleep(300);
      assert.equal((await counts()).reruns, serial.reruns);
    } finally {
      await live.close();
      await sql.query("update t set k = 1");
    }
  });

  test("a plan in parallel that calls a function of the database's own is made serial, so what the function reads reaches the live query", async () => {
    // The scan reads t whole and calls weight() on a thousand of its rows, in the aggregate's input, where a parallel worker would call it: a call a row costs a query, and 30,000 of them took a sanitized build past a run's wait.
    const text = "select sum(f * weight()) filter (where id <= 1000) as s from t";
    const start = await counts();
    const live = await sql.watch<{ s: number }>(text, []);
    try {
      // Its run read t and weights whole: its next runs plan as a client's would, and the plan that calls weight() is made serial.
      const before = await reach(start, 1);
      for (const w of [2, 3]) {
        await sql.query(`update weights set w = ${w} where id = 1`);
        await live.sync();
        const [fresh] = (await sql.query(text)) as [{ s: number }];
        assert.ok(Math.abs(live.data[0]!.s - fresh.s) <= 1e-9 * Math.abs(fresh.s), `weight ${w}: ${live.data[0]!.s} against ${fresh.s}`);
      }
      const now = await reach(before, 2);
      assert.equal(now.parallel_runs, before.parallel_runs);
    } finally {
      await live.close();
    }
  });

  test("a function a run in parallel calls plans its own queries serially, as in any run", async () => {
    // total(k) is parallel unsafe, so its caller plans serially, and its query has a parameter, so PL/pgSQL plans it again at each of its first calls: under the run's setting, which in a run widened for its statement would let it launch workers of its own.
    await sql.query("create or replace function total(lo int) returns float8 language plpgsql stable as $$ begin return (select sum(f) from t where k >= lo); end $$");
    const text = "select count(*) + total(1) as s from t";
    const start = await counts();
    const live = await sql.watch<{ s: number }>(text, []);
    try {
      const before = await reach(start, 1);
      for (const k of [2, 3]) {
        await sql.query(`update t set k = ${k} where id = 1`);
        await live.sync();
        const [fresh] = (await sql.query(text)) as [{ s: number }];
        assert.ok(Math.abs(live.data[0]!.s - fresh.s) <= 1e-9 * Math.abs(fresh.s), `k ${k}: ${live.data[0]!.s} against ${fresh.s}`);
      }
      const now = await reach(before, 2);
      assert.equal(now.parallel_runs, before.parallel_runs, "no run launched a worker");
    } finally {
      await live.close();
      await sql.query("update t set k = 1");
    }
  });

  test("kyber.max_result_rows holds in a parallel run, where the receiver counts the rows rather than the executor", async () => {
    const limited = new Postgres(db, { max: 2, connection: { "kyber.max_result_rows": "2000" } });
    const errors: unknown[] = [];
    const start = await counts();
    const live = await limited.watch<{ id: number }>("select id from small", [], { onError: (e) => errors.push(e) });
    try {
      const before = await reach(start, 1);
      await sql.query("insert into small select generate_series(1501, 1600)");
      await live.sync();
      assert.equal(live.data.length, 1600);
      await reach(before, 1, here.ring ? undefined : 1);
      await sql.query("insert into small select generate_series(1601, 2500)");
      await until("the limit ends it", async () => errors.length > 0);
      assert.ok(errors[0] instanceof LiveError);
      assert.match(String(errors[0]), /more than 2000 rows/);
    } finally {
      await live.close().catch(() => {});
      await limited.end();
    }
  });
});
