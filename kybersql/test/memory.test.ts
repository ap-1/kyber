// What the worker holds between runs: a hash per row, never a row's text. Everything that needs rows gets them from a run, so these check that each reader of a result still sees whole, current states.
import assert from "node:assert/strict";
import { totalmem } from "node:os";
import { after, afterEach, before, describe, test } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import { setFlagsFromString } from "node:v8";
import { runInNewContext } from "node:vm";
import postgres, { LiveError, Postgres } from "../src/index.ts";
import { faults } from "../src/live.ts";
import { dropWithWorker, liveSkip, Reader } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await liveSkip(url);

describe("the worker keeps a hash per row", { skip }, () => {
  const sql = new Postgres(url!, { max: 6 });
  type Row = { id: number; n: number };
  const ledger = "select id, n from mem_ledger order by id";
  /** Every transfer keeps the total, so a state that mixes two transactions, or one rebuilt wrongly, shows in its sum. */
  const whole = (rows: readonly Row[]) => rows.length === 50 && rows.reduce((sum, r) => sum + r.n, 0) === 5000;

  before(async () => {
    await sql.query("drop table if exists mem_ledger, mem_shape");
    await sql.query("create table mem_ledger (id int primary key, n int not null)");
    await sql.query("insert into mem_ledger select g, 100 from generate_series(1, 50) g");
    await sql.query("create table mem_shape (id int primary key, a text)");
    await sql.query("insert into mem_shape values (1, 'x'), (2, 'y')");
  });
  afterEach(() => {
    faults.body = undefined;
  });
  after(async () => {
    await sql.query("drop table if exists mem_ledger, mem_shape");
    await sql.end();
  });

  const transfer = async () => {
    const from = 1 + Math.floor(Math.random() * 50);
    const to = 1 + Math.floor(Math.random() * 50);
    // Rows in one order, so that writers side by side cannot deadlock.
    const moves = from < to ? [[from, -1], [to, 1]] : [[to, 1], [from, -1]];
    await sql.transaction(async (tx) => {
      for (const [id, by] of moves) await tx.query("update mem_ledger set n = n + $2::int4 where id = $1::int4", [id, by]);
    });
  };

  test("subscriptions that join a shared query under writes each get a whole state, in step with those there already", async () => {
    const first = await sql.watch<Row>(ledger, [], { key: (r) => r.id });
    const firstReader = new Reader(first);
    let stop = false;
    const writers = Promise.all(
      Array.from({ length: 3 }, async () => {
        while (!stop) await transfer();
      }),
    );
    const joiners: (typeof first)[] = [];
    const readers: Reader<Row[]>[] = [];
    try {
      for (let i = 0; i < 12; i++) {
        const joiner = await sql.watch<Row>(ledger, [], { key: (r) => r.id });
        assert.ok(whole(joiner.initialData), "a joiner's first result is a state the query returned");
        assert.ok(Object.isFrozen(joiner.initialData));
        joiners.push(joiner);
        readers.push(new Reader(joiner));
        // Some leave as others join: the query lives on, its hashes with it.
        if (i % 3 === 2) await joiners.shift()!.close();
        await sleep(20);
      }
    } finally {
      stop = true;
      await writers;
    }
    const final = await sql.query<Row>(ledger);
    for (const live of [first, ...joiners]) {
      await live.sync();
      assert.deepEqual(live.data, [...final]);
      assert.equal(live.repairCount, 0);
    }
    for (const b of firstReader.batches) assert.ok(whole(b.value));
    for (const r of readers) for (const b of r.batches) assert.ok(whole(b.value));
    await Promise.all([first, ...joiners].map((l) => l.close()));
  });

  test("a client's repair gets the whole current result, and the query's other subscribers see nothing of it", async () => {
    await sql.query("update mem_ledger set n = 100");
    // Two subscriptions, which the worker shares, so that the fault reaches one of them.
    const fine = await sql.watch<Row>(ledger, [], { key: (r) => r.id, share: false });
    const hurt = await sql.watch<Row>(ledger, [], { key: (r) => r.id, share: false });
    await Promise.all([fine.sync(), hurt.sync()]);
    // One of the two loses one body of edits, so its next one finds the gap.
    let lost = false;
    faults.body = (_, body) => {
      if (lost || !Array.isArray(body.edits) || (body.edits as unknown[]).length === 0) return body;
      lost = true;
      return null;
    };
    await sql.query("update mem_ledger set n = n + 1 where id = 1");
    for (let i = 0; i < 400 && !lost; i++) await sleep(25);
    faults.body = undefined;
    await sql.query("update mem_ledger set n = n - 1 where id = 1");
    await Promise.all([fine.sync(), hurt.sync()]);
    const final = await sql.query<Row>(ledger);
    assert.deepEqual(fine.data, [...final]);
    assert.deepEqual(hurt.data, [...final]);
    assert.equal(fine.repairCount + hurt.repairCount, 1);
    await Promise.all([fine.close(), hurt.close()]);
  });

  test("a result whose columns change is sent whole to every subscriber, and the next run's diff starts from it", async () => {
    const lives = await Promise.all([1, 2].map(() => sql.watch<Record<string, unknown>>("select * from mem_shape order by id", [], { share: false })));
    await sql.query("alter table mem_shape add column b text default 'new'");
    await Promise.all(lives.map((l) => l.sync()));
    for (const l of lives) assert.deepEqual(l.data, [{ id: 1, a: "x", b: "new" }, { id: 2, a: "y", b: "new" }]);
    await sql.query("alter table mem_shape drop column a");
    await Promise.all(lives.map((l) => l.sync()));
    for (const l of lives) assert.deepEqual(l.data, [{ id: 1, b: "new" }, { id: 2, b: "new" }]);
    await sql.query("update mem_shape set b = 'changed' where id = 2");
    await Promise.all(lives.map((l) => l.sync()));
    for (const l of lives) {
      assert.deepEqual(l.data, [{ id: 1, b: "new" }, { id: 2, b: "changed" }]);
      assert.equal(l.repairCount, 0);
    }
    await Promise.all(lives.map((l) => l.close()));
  });

  test("a result that shrinks to nothing and grows again is diffed from what was kept", async () => {
    await sql.query("truncate mem_shape");
    const live = await sql.watch<{ id: number }>("select id from mem_shape order by id", [], { key: (r) => r.id });
    assert.deepEqual(live.initialData, []);
    await sql.query("insert into mem_shape (id) select generate_series(1, 40)");
    await live.sync();
    assert.equal(live.data.length, 40);
    await sql.query("delete from mem_shape");
    await live.sync();
    assert.deepEqual(live.data, []);
    await sql.query("insert into mem_shape (id) values (7)");
    await live.sync();
    assert.deepEqual(live.data, [{ id: 7 }]);
    assert.equal(live.repairCount, 0);
    await live.close();
  });

  test("a result past kyber.max_result_bytes ends its live query with the reason, whether at its first run or as it grows, and only that one", async () => {
    await sql.query("drop table if exists mem_grow");
    await sql.query("create table mem_grow (id int primary key, v text not null)");
    await sql.query("insert into mem_grow values (1, 'a')");
    const capped = new Postgres(url!, { max: 2, connection: { "kyber.max_result_bytes": "1kB" } });
    const named = (e: unknown) => e instanceof LiveError && /max_result_bytes/.test(e.message);
    try {
      await assert.rejects(capped.watch("select id, repeat('x', 100) as pad from mem_ledger order by id", []), named);
      const growing = await capped.watch<{ v: string }>("select v from mem_grow order by id", []);
      const other = await capped.watch<{ id: number }>("select id from mem_ledger where id <= 3 order by id", []);
      await sql.query("insert into mem_grow select g, repeat('y', 100) from generate_series(2, 20) g");
      await assert.rejects(growing.sync(), named);
      await sql.query("update mem_ledger set n = n where id = 1");
      await other.sync();
      assert.equal(other.data.length, 3);
      await other.close();
      // Refused from its size in storage, before it is read back from TOAST to be printed.
      await sql.query("insert into mem_grow values (100, repeat(md5(random()::text), 1000))");
      await assert.rejects(capped.watch("select v from mem_grow where id = 100", []), named);
    } finally {
      await capped.end();
      await sql.query("drop table mem_grow");
    }
  });

  test("a subscriber under another kyber.max_result_bytes has a query of its own", async () => {
    const capped = new Postgres(url!, { max: 2, connection: { "kyber.max_result_bytes": "1kB" } });
    try {
      const text = "select id, repeat('x', 100) as pad from mem_ledger order by id";
      const free = await sql.watch<{ id: number }>(text, []);
      await assert.rejects(capped.watch(text, []), (e) => e instanceof LiveError && /max_result_bytes/.test(e.message));
      assert.equal(free.data.length, 50);
      await free.close();
    } finally {
      await capped.end();
    }
  });
});

describe("what a client lets go of", { skip }, () => {
  const sql = new Postgres(url!, { max: 4 });
  const collect = (() => {
    setFlagsFromString("--expose-gc");
    return runInNewContext("gc") as () => void;
  })();
  /** Whether nothing holds what these refer to any more. */
  const collected = async (refs: WeakRef<object>[]) => {
    // A WeakRef read keeps its target until the job ends, so a collection comes in a job after any read.
    for (let i = 0; i < 20; i++) {
      await sleep(10);
      collect();
    }
    await sleep(10);
    return refs.filter((r) => r.deref() !== undefined).length;
  };
  const listeners = async () => (await sql.query<{ n: number }>("select count(*)::int as n from pg_stat_activity where application_name = 'kybersql live' and datname = current_database()"))[0]!.n;

  before(async () => {
    await sql.query("drop table if exists mem_gone");
    await sql.query("create table mem_gone (id int primary key, x int not null, pad text not null)");
    await sql.query("insert into mem_gone select g, 1, repeat('p', 100) from generate_series(1, 20) g");
  });
  afterEach(() => {
    faults.readerMaxBytes = undefined;
  });
  after(async () => {
    await sql.query("drop table if exists mem_gone");
    await sql.end();
  });

  test("a live query that failed after its first result leaves neither its handle nor its rows behind", async () => {
    // In a function of its own, so that nothing of it stays on this one's frame.
    const fail = async () => {
      const lives = await Promise.all([0, 1, 2].map((i) => sql.watch<{ id: number }>("select id, pad, 1 / x as v from mem_gone where id > $1 order by id", [i])));
      await sql.query("update mem_gone set x = 0 where id = 20");
      for (const l of lives) await assert.rejects(l.sync({ timeout: 60_000 }), /division by zero/);
      await Promise.all(lives.map((l) => l.close()));
      return lives.flatMap((l) => [new WeakRef(l), new WeakRef(l.data)]);
    };
    const refs = await fail();
    await sql.query("update mem_gone set x = 1 where id = 20");
    assert.equal(await collected(refs), 0, "what a failed live query held is still held");
  });

  test("a client whose last live query failed lets go of the listener's connection, with no close", async () => {
    const before = await listeners();
    const live = await sql.watch("select 1 / x as v from mem_gone where id = 1", []);
    assert.equal(await listeners(), before + 1);
    await sql.query("update mem_gone set x = 0 where id = 1");
    await assert.rejects(live.sync({ timeout: 60_000 }), /division by zero/);
    await sql.query("update mem_gone set x = 1 where id = 1");
    for (let i = 0; i < 200 && (await listeners()) > before; i++) await sleep(25);
    assert.equal(await listeners(), before);
    // And a live query after it starts the listener again.
    const next = await sql.watch<{ x: number }>("select x from mem_gone where id = 1", []);
    await sql.query("update mem_gone set x = 2 where id = 1");
    await next.sync({ timeout: 60_000 });
    assert.deepEqual(next.data, [{ x: 2 }]);
    await sql.query("update mem_gone set x = 1 where id = 1");
    await next.close();
  });

  test("a reader that stops reading ends past its limit, and the live query goes on; one that keeps up never does", async () => {
    const live = await sql.watch<{ id: number; x: number }>("select id, x from mem_gone where id <= 5 order by id", [], { key: (r) => r.id });
    faults.readerMaxBytes = 64 * 1024;
    const events = live[Symbol.asyncIterator]();
    const batches = live.batches()[Symbol.asyncIterator]();
    let read = 0;
    const steady = (async () => {
      for await (const _ of live) read++;
    })();
    // A delivery each, so that each is a batch; past the limit for both by the end.
    const writes = 90;
    for (let i = 1; i <= writes; i++) {
      await sql.query("update mem_gone set x = $1 where id = 2", [i + 1]);
      await live.sync({ timeout: 60_000 });
    }
    assert.equal(live.status, "live");
    assert.deepEqual(live.data[1], { id: 2, x: writes + 1 });
    assert.equal(read, writes, "the reader that kept up saw every change");
    await assert.rejects(events.next(), /fell behind/);
    assert.deepEqual(await events.next(), { done: true, value: undefined });
    await assert.rejects(batches.next(), /fell behind/);
    // A new reader takes it from there.
    const again = live[Symbol.asyncIterator]();
    await sql.query("update mem_gone set x = 1 where id = 2");
    assert.equal(((await again.next()).value as { row: { x: number } }).row.x, 1);
    await again.return!();
    await live.close();
    await steady;
  });
});

describe("kyber.max_worker_memory", { skip }, () => {
  // A database of its own, whose worker takes the setting from ALTER DATABASE and holds only these queries.
  const db = url ? Object.assign(new URL(url), { pathname: "/kyber_test_budget" }).href : "";
  const admin = new Postgres(url!, { max: 1 });
  const sql = new Postgres(db, { max: 6 });
  const limit = 6 * 1024 * 1024;
  /** What a worker with nothing to speak of holds, on any build, a sanitized one with assertions among them. */
  const atRest = (limit * 3) / 5;
  type State = { worker: number; queries: number; subscriptions: number; memory: number; max_memory: number; decoding: number };
  const server = async () => JSON.parse(((await sql.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s) as State;
  const named = (e: unknown) => e instanceof LiveError && /kyber\.max_worker_memory/.test(e.message);
  const drop = async () => {
    await admin.query("select pg_terminate_backend(pid) from pg_stat_activity where datname = 'kyber_test_budget' and backend_type = 'kyber worker'");
    for (let i = 0; i < 100 && (await admin.query("select 1 from pg_replication_slots where database = 'kyber_test_budget' and active")).length > 0; i++) await sleep(50);
    await dropWithWorker(admin, "kyber_test_budget");
  };
  /** Until the worker holds at most `bytes` by its next walk, once a second. */
  const heldBelow = async (bytes: number) => {
    const deadline = Date.now() + 10_000;
    let state = await server();
    while (state.memory > bytes && Date.now() < deadline) {
      await sleep(100);
      state = await server();
    }
    assert.ok(state.memory <= bytes, `the worker holds ${state.memory} bytes, past ${bytes}`);
    return state;
  };
  before(async () => {
    await drop();
    await admin.query("create database kyber_test_budget template template0");
    await admin.query(`alter database kyber_test_budget set kyber.max_worker_memory = '${limit / 1024}kB'`);
    await sql.query("create extension kyber");
    await sql.query("create table big (id int primary key, pad text)");
    await sql.query("insert into big select g, repeat('x', 100) from generate_series(1, 4000) g");
    await sql.query("create table wide (id int primary key, pad text)");
    await sql.query("insert into wide select g, repeat(md5(g::text), 64) from generate_series(1, 2000) g");
    await sql.query("create table grow (id int primary key)");
    await sql.query("insert into grow values (1)");
    await sql.query("analyze");
  });
  after(async () => {
    try {
      await sql.end();
      await drop();
    } finally {
      await admin.end();
    }
  });

  test("a worker already past the limit refuses a new subscription without running it", async () => {
    const full = Object.assign(new URL(url!), { pathname: "/kyber_test_budget_full" }).href;
    const end = async () => {
      await admin.query("select pg_terminate_backend(pid) from pg_stat_activity where datname = 'kyber_test_budget_full' and backend_type = 'kyber worker'");
      for (let i = 0; i < 100 && (await admin.query("select 1 from pg_replication_slots where database = 'kyber_test_budget_full' and active")).length > 0; i++) await sleep(50);
      await dropWithWorker(admin, "kyber_test_budget_full");
    };
    await end();
    await admin.query("create database kyber_test_budget_full template template0");
    // Less than a worker holds with no query at all.
    await admin.query("alter database kyber_test_budget_full set kyber.max_worker_memory = '100kB'");
    const there = new Postgres(full, { max: 2 });
    try {
      await there.query("create extension kyber");
      await assert.rejects(there.watch("select 1 as x", []), (e) => e instanceof LiveError && /takes no new live query/.test(e.message) && named(e));
      const state = JSON.parse(((await there.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s) as State & { reruns: number };
      assert.equal(state.reruns, 0);
      assert.equal(state.queries, 0);
    } finally {
      await there.end();
      await end();
    }
  });

  test("a live feed whose loaded rows take the worker past the limit is told, and ends", async () => {
    // In a statement's order the worker keeps a hash of each loaded key, 16 bytes a row before its table's slack: 300,000 of them pass what this worker has left.
    await sql.query("create table feed_many (id int primary key, v int not null)");
    await sql.query("insert into feed_many select g, g % 997 from generate_series(1, 300000) g");
    const there = postgres(db, { max: 2 });
    try {
      const feed = await there`select id, v from feed_many order by v, id`.feed({ pageSize: 20000 });
      await assert.rejects(feed.loadAll(), (e) => named(e) && /live feed/.test((e as Error).message));
      assert.equal(feed.status, "error");
      await heldBelow(atRest);
      // A feed that loads less runs on.
      await using small = await there`select id, v from feed_many order by v, id`.feed({ pageSize: 100 });
      assert.equal(small.data.length, 100);
    } finally {
      await there.end();
      await sql.query("drop table feed_many");
    }
  });

  test("the worker's use and its limit are in kyber.server()", async () => {
    const live = await sql.watch("select id from grow", []);
    await live.sync();
    const state = await server();
    assert.equal(state.max_memory, limit);
    assert.ok(state.memory > 0 && state.memory < limit, `${state.memory}`);
    assert.ok(state.decoding >= 0);
    await live.close();
  });

  test("by default the limit is a sixteenth of the server's memory, at least 16 MB", async () => {
    const name = "kyber_test_budget_auto";
    const there = new Postgres(Object.assign(new URL(url!), { pathname: `/${name}` }).href, { max: 2 });
    const end = async () => {
      await admin.query(`select pg_terminate_backend(pid) from pg_stat_activity where datname = '${name}' and backend_type = 'kyber worker'`);
      for (let i = 0; i < 100 && (await admin.query(`select 1 from pg_replication_slots where database = '${name}' and active`)).length > 0; i++) await sleep(50);
      await dropWithWorker(admin, name);
    };
    await end();
    try {
      const [{ boot_val }] = (await admin.query<{ boot_val: string }>("select boot_val from pg_settings where name = 'kyber.max_worker_memory'")) as [{ boot_val: string }];
      assert.equal(boot_val, "-1");
      await admin.query(`create database ${name} template template0`);
      // Whatever the server's configuration says.
      await admin.query(`alter database ${name} set kyber.max_worker_memory = -1`);
      await there.query("create extension kyber");
      const live = await there.watch("select 1 as x", []);
      await live.sync();
      const state = JSON.parse(((await there.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s) as State;
      await live.close();
      const floor = 16 * 1024 * 1024;
      if (["127.0.0.1", "localhost", "[::1]"].includes(new URL(url!).hostname)) {
        // The server's memory as this process reads it, on the same machine: the machine's, or its cgroup's limit below it.
        const constrained = Number(process.constrainedMemory?.() ?? 0);
        const memory = constrained > 0 && constrained < totalmem() ? constrained : totalmem();
        assert.equal(state.max_memory, Math.max(Math.floor(memory / 16), floor));
      } else assert.ok(state.max_memory >= floor, `${state.max_memory}`);
    } finally {
      await there.end();
      await end();
    }
  });

  test("past the limit a new subscription is refused with the reason, and the queries held go on", async () => {
    const worker = (await server()).worker;
    const lives: Awaited<ReturnType<typeof open>>[] = [];
    const open = (i: number) => sql.watch<{ id: number; pad: string }>("select id, pad from big where id > $1 order by id", [-1 - i], { key: (r) => r.id });
    let refused: unknown;
    for (let i = 0; i < 200 && !refused; i++) {
      try {
        lives.push(await open(i));
      } catch (e) {
        refused = e;
      }
    }
    assert.ok(named(refused), `refused with: ${refused}`);
    assert.ok(lives.length >= 3, `${lives.length} live queries fit`);
    // Refused, and refused again while the worker stays full: never an error of its own, never a silent drop.
    await assert.rejects(open(1000), named);
    await sql.query("update big set pad = 'changed' where id = 7");
    const row = (await sql.query<{ id: number; pad: string }>("select id, pad from big where id = 7"))[0]!;
    for (const live of lives) {
      await live.sync();
      assert.deepEqual(live.data.find((r) => r.id === 7), row);
      assert.equal(live.repairCount, 0);
    }
    assert.equal((await server()).worker, worker, "the worker lived through it");
    // What the closed ones held is free again.
    await Promise.all(lives.splice(0).map((l) => l.close()));
    await heldBelow(atRest);
    const again = await open(0);
    assert.equal(again.data.length, 4000);
    await again.close();
    await heldBelow(atRest);
    await sql.query("update big set pad = repeat('x', 100) where id = 7");
  });

  test("a query that grows past the limit is told, and the others are unaffected", async () => {
    // Its rows' limits lifted, so that the worker's is the one it meets.
    const free = new Postgres(db, { max: 2, connection: { "kyber.max_result_rows": "0", "kyber.max_result_bytes": "0" } });
    try {
      const growing = await free.watch<{ id: number }>("select id from grow order by id", []);
      const other = await sql.watch<{ id: number; pad: string }>("select id, pad from big where id <= 3 order by id", [], { key: (r) => r.id });
      await sql.query("insert into grow select generate_series(2, 300000)");
      await assert.rejects(growing.sync({ timeout: 30_000 }), named);
      await sql.query("update big set pad = 'still here' where id = 1");
      await other.sync();
      assert.equal(other.data[0]!.pad, "still here");
      assert.equal(other.repairCount, 0);
      await heldBelow(limit);
      await other.close();
    } finally {
      await free.end();
      await sql.query("delete from grow where id > 1");
    }
  });

  test("a query on the delta path whose rows' keys and sort values would take the worker past the limit lets them go, and runs on", { timeout: 300_000 }, async () => {
    type Counts = State & { delta_queries: number; reruns: number; deltas: number };
    const counts = async () => (await server()) as Counts;
    // A sort value of 8 kB a row, compressed on disk, which the delta path holds whole and a run does not: a run holds a hash a row.
    const add = (from: number, to: number) => sql.query(`insert into sorted select g, repeat(md5(g::text), 256) from generate_series(${from}, ${to}) g`);
    const all = () => sql.query<{ id: number; pad: string }>("select id, pad from sorted order by pad, id");
    await sql.query("create table sorted (id int primary key, pad text)");
    try {
      await heldBelow(atRest);
      let rows = 100;
      await add(1, rows);
      const live = await sql.watch<{ id: number; pad: string }>("select id, pad from sorted order by pad, id", [], { key: (r) => r.id });
      const { worker, delta_queries } = await counts();
      assert.equal(delta_queries, 1);
      // Four rows a commit, which probes answer sooner than a run, until their sort values fill what is left.
      while ((await counts()).delta_queries === 1) {
        assert.ok(rows < limit / 8192, `${rows} rows of 8 kB, still on the delta path`);
        await add(rows + 1, rows + 4);
        rows += 4;
        await live.sync();
      }
      const left = await counts();
      assert.equal(left.worker, worker, "the worker lived through it");
      assert.deepEqual(live.data, await all());
      assert.equal(live.repairCount, 0);
      // A run answers the next commit, off the delta path for good.
      await sql.query("update sorted set pad = '0' where id = 2");
      await live.sync();
      assert.deepEqual(live.data, await all());
      assert.deepEqual(live.data[0], { id: 2, pad: "0" });
      const after = await counts();
      assert.ok(after.reruns > left.reruns, `${after.reruns} reruns`);
      assert.equal(after.delta_queries, 0);
      await heldBelow(limit);
      await live.close();
    } finally {
      await sql.query("drop table sorted");
    }
  });

  test("a statement's text is held once, however many queries run it", async () => {
    const pad = "x".repeat(40_000);
    const text = `select id from grow where id = $1 /*${pad}*/`;
    // Each query's own copies would come to more than the limit.
    const watch = (from: number) => Promise.all(Array.from({ length: 100 }, (_, i) => sql.watch(text, [from + i])));
    const first = await watch(0);
    await sleep(1100);
    const before = (await server()).memory;
    const second = await watch(100);
    await sleep(1100);
    const added = ((await server()).memory - before) / second.length;
    assert.ok(added < text.length / 2, `each query adds ${Math.round(added)} bytes on a statement of ${text.length}`);
    await Promise.all([...first, ...second].map((l) => l.close()));
  });

  test("the limit counts what is held, which is not the rows' text", async () => {
    // Room for what this holds, under 2 MB, with the worker's own caches and what the last test left in its contexts.
    await heldBelow(limit - 2.5 * 1024 * 1024);
    const before = (await server()).memory;
    // Ten results of 4 MB of text, 40 MB in all, on a worker with a limit of 6 MB.
    // OFFSET keeps them off the delta path, whose results hold each row's key and sort values too: these hold a hash a row and nothing else.
    const lives = await Promise.all(Array.from({ length: 10 }, (_, i) => sql.watch<{ id: number }>("select id, pad from wide where id > $1 order by id offset 0", [-1 - i])));
    for (const live of lives) assert.equal(live.data.length, 2000);
    const held = (await server()).memory - before;
    assert.ok(held < 2 * 1024 * 1024, `ten results hold ${held} bytes`);
    await Promise.all(lives.map((l) => l.close()));
  });

  test("a limit lowered by a reload below what a worker holds refuses what is new, tells what grows, and leaves the rest running", async () => {
    // Another database, whose worker takes the setting from the server's configuration. The other tests' workers hold far less than the 20 MB this sets for all of them.
    const reloaded = Object.assign(new URL(url!), { pathname: "/kyber_test_budget_reload" }).href;
    const end = async () => {
      await admin.query("alter system reset kyber.max_worker_memory");
      await admin.query("select pg_reload_conf()");
      await admin.query("select pg_terminate_backend(pid) from pg_stat_activity where datname = 'kyber_test_budget_reload' and backend_type = 'kyber worker'");
      for (let i = 0; i < 100 && (await admin.query("select 1 from pg_replication_slots where database = 'kyber_test_budget_reload' and active")).length > 0; i++) await sleep(50);
      await dropWithWorker(admin, "kyber_test_budget_reload");
    };
    await end();
    await admin.query("create database kyber_test_budget_reload template template0");
    // Room for all of them first, on any build: a build with assertions holds more than the 64 MB default.
    await admin.query("alter system set kyber.max_worker_memory = '1GB'");
    await admin.query("select pg_reload_conf()");
    const there = new Postgres(reloaded, { max: 6 });
    const state = async () => JSON.parse(((await there.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s) as State;
    try {
      await there.query("create extension kyber");
      await there.query("create table t (id int primary key, n int not null default 0)");
      await there.query("insert into t select generate_series(1, 9000)");
      await there.query("create table small (id int primary key)");
      await there.query("insert into small values (1)");
      const lives = await Promise.all(Array.from({ length: 60 }, (_, i) => there.watch<{ id: number; n: number }>("select id, n from t where id > $1 order by id", [-1 - i], { key: (r) => r.id })));
      const growing = await there.watch<{ id: number }>("select id from small order by id", [], { key: (r) => r.id });
      await sleep(1100);
      const full = await state();
      assert.ok(full.memory > 24 * 1024 * 1024, `the worker holds ${full.memory} bytes`);
      await admin.query("alter system set kyber.max_worker_memory = '20MB'");
      await admin.query("select pg_reload_conf()");
      const deadline = Date.now() + 10_000;
      while ((await state()).max_memory !== 20 * 1024 * 1024 && Date.now() < deadline) await sleep(50);
      assert.equal((await state()).max_memory, 20 * 1024 * 1024);
      assert.equal((await state()).worker, full.worker, "the same worker, with no restart");
      await assert.rejects(there.watch("select 1 as x", []), (e) => e instanceof LiveError && /takes no new live query/.test(e.message) && named(e));
      await there.query("insert into small select generate_series(2, 50)");
      await assert.rejects(growing.sync({ timeout: 30_000 }), named);
      await there.query("update t set n = 1 where id = 5");
      for (const live of lives) {
        await live.sync({ timeout: 30_000 });
        assert.equal(live.data.find((r) => r.id === 5)!.n, 1);
        assert.equal(live.repairCount, 0);
      }
      assert.equal((await state()).queries, 60, "every query that did not grow runs on");
      // Closing brings it under the limit, and what is new is taken again.
      await Promise.all(lives.map((l) => l.close()));
      const freed = Date.now() + 10_000;
      while ((await state()).memory >= 20 * 1024 * 1024 && Date.now() < freed) await sleep(100);
      const again = await there.watch<{ x: number }>("select 1 as x", []);
      assert.deepEqual(again.data, [{ x: 1 }]);
      await again.close();
    } finally {
      await there.end();
      await end();
    }
  });

  test("a burst of subscriptions stays within a few percent of the limit, the indexes of their read sets counted", async () => {
    await heldBelow(atRest);
    await sql.query("create table rooms (id int primary key, room int not null)");
    await sql.query("create index on rooms (room)");
    await sql.query("insert into rooms select g, g % 3000 from generate_series(1, 60000) g");
    await sql.query("analyze rooms");
    // Without the preload a worker with no subscription ends after five seconds, and the test before this one spends about that long in another database. Its successor's new epoch would leave every subscription below unanswered, as this loop never subscribes again: a live query held across the burst keeps the worker, and its epoch.
    await using held = await sql.watch("select 1 as x", []);
    assert.equal(held.status, "live");
    const channel = String(5_000_000 + Math.floor(Math.random() * 1_000_000));
    const [{ id, epoch }] = (await sql.query<{ id: string; epoch: string }>("select id::text, epoch::text from kyber.subscribe($1, 'select 1 as x')", [channel])) as [{ id: string; epoch: string }];
    const ids = await sql.query<{ id: string }>("select (kyber.subscribe($1, 'select id from rooms where room = $1::int order by id', array[r::text])).id::text from generate_series(0, 2999) r", [channel]);
    let after = "0";
    let bodies = 0;
    let refused = 0;
    const deadline = Date.now() + 60_000;
    while (bodies < 3001 && Date.now() < deadline) {
      const rows = await sql.query<{ seq: string; sub: string; body: string }>("select seq::text, sub::text, left(body, 200) as body from kyber.next($1, $2, 500, $3)", [channel, after, epoch]);
      for (const r of rows) {
        after = r.seq;
        if (r.sub === "0" || r.sub === "-1") continue;
        bodies++;
        if (/max_worker_memory/.test(r.body)) refused++;
      }
    }
    assert.equal(bodies, 3001, "every subscription heard back");
    assert.ok(refused > 0, "the burst is larger than the limit");
    await sleep(1100);
    const { memory } = await server();
    assert.ok(memory <= limit * 1.1, `the worker holds ${memory} bytes after a burst, against a limit of ${limit}`);
    await sql.query("select kyber.unsubscribe(x::bigint) from unnest($1::text[]) x", [[id, ...ids.map((r) => r.id)]]);
    await sql.query("drop table rooms");
  });
});

describe("what Postgres keeps in the worker for good", { skip }, () => {
  // A database of its own, with a budget small enough to fill with time zones.
  const db = url ? Object.assign(new URL(url), { pathname: "/kyber_test_recycle" }).href : "";
  const admin = new Postgres(url!, { max: 1 });
  const sql = new Postgres(db, { max: 4 });
  const limit = 8 * 1024 * 1024;
  type State = { worker: number; memory: number; recycles: number; last_recycle: string | null };
  const server = async () => JSON.parse(((await sql.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s) as State;
  before(async () => {
    await dropWithWorker(admin, "kyber_test_recycle");
    await admin.query("create database kyber_test_recycle");
    await admin.query(`alter database kyber_test_recycle set kyber.max_worker_memory = '${limit / 1024}kB'`);
    await sql.query("create extension kyber");
    await sql.query("create table zoned (id int primary key, at timestamptz not null)");
    await sql.query("insert into zoned values (1, '2026-01-01 12:00:00+00')");
  });
  after(async () => {
    try {
      await sql.end();
      await dropWithWorker(admin, "kyber_test_recycle");
    } finally {
      await admin.end();
    }
  });

  test("a subscriber's TimeZone is a zone's name or a quarter-hour offset, of which there are a few hundred: any other is refused", async () => {
    const at = (zone: string) => sql.as({ settings: { TimeZone: zone } }).watch<{ at: string }>("select at::text as at from zoned where id = 1", []);
    for (const zone of ["ABCDEF+3", "<+05:31>-05:31", "<+05:30>-05:00", "localtime-ish"]) await assert.rejects(at(zone), (e) => e instanceof LiveError && /TimeZone/.test(e.message), zone);
    for (const [zone, text] of [
      ["asia/kathmandu", "2026-01-01 17:45:00+05:45"],
      ["<+05:30>-05:30", "2026-01-01 17:30:00+05:30"],
      ["UTC", "2026-01-01 12:00:00+00"],
    ] as const) {
      const live = await at(zone);
      assert.deepEqual(live.data, [{ at: text }], zone);
      await live.close();
    }
  });

  test("a worker whose budget fills with what no live query holds ends, and its successor takes new live queries", { timeout: 300_000 }, async () => {
    const kept = await sql.watch<{ at: string }>("select at::text as at from zoned where id = 1", []);
    const before = await server();
    assert.equal(before.recycles, 0);
    // Each a zone Postgres loads and keeps for the worker's life, about 24 kB: past the budget well before the time zone database runs out.
    const zones = (await sql.query<{ name: string }>("select name from pg_timezone_names order by name")).map((r) => r.name);
    let used = 0;
    for (const zone of zones) {
      const live = await sql.as({ settings: { TimeZone: zone } }).watch("select at::text as at from zoned where id = 1", []);
      await live.close();
      used++;
      if (used % 20 === 0 && (await server()).recycles > 0) break;
    }
    // The count moves when the old worker decides to end, before it drains what it queued and exits: done once its successor runs and has taken back the live query held across it.
    type Recycled = State & { queries: number };
    const recycled = (s: Recycled) => s.recycles > 0 && s.worker !== 0 && s.worker !== before.worker && s.queries > 0;
    let after = (await server()) as Recycled;
    for (const deadline = Date.now() + 60_000; !recycled(after) && Date.now() < deadline; after = (await server()) as Recycled) await sleep(50);
    assert.ok(recycled(after), `${used} zones: ${JSON.stringify({ before: before.worker, worker: after.worker, recycles: after.recycles, queries: after.queries, memory: after.memory })}`);
    assert.equal(after.recycles, 1);
    assert.notEqual(after.last_recycle, null);
    assert.ok(after.memory < limit / 2, `the new worker holds ${after.memory} bytes`);
    // A new live query is taken, and one held across it was made again, whole, and goes on.
    const fresh = await sql.watch<{ id: number }>("select id from zoned where id = 1", []);
    await sql.query("update zoned set at = at + interval '1 hour' where id = 1");
    await kept.sync({ timeout: 60_000 });
    assert.equal((await sql.query<{ at: string }>("select at::text as at from zoned where id = 1"))[0]!.at, kept.data[0]!.at);
    assert.equal(kept.repairCount, 0);
    await Promise.all([fresh.close(), kept.close()]);
  });
});

describe("a run that would pass a budget full of what Postgres keeps", { skip }, () => {
  // A database of its own: a worker ends this way once in ten minutes for a database.
  const db = url ? Object.assign(new URL(url), { pathname: "/kyber_test_recycle_run" }).href : "";
  const admin = new Postgres(url!, { max: 1 });
  const sql = new Postgres(db, { max: 4 });
  const limit = 8 * 1024 * 1024;
  const rows = 160_000;
  type State = { worker: number; memory: number; recycles: number };
  const server = async () => JSON.parse(((await sql.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s) as State;
  before(async () => {
    await dropWithWorker(admin, "kyber_test_recycle_run");
    await admin.query("create database kyber_test_recycle_run");
    await admin.query(`alter database kyber_test_recycle_run set kyber.max_worker_memory = '${limit / 1024}kB'`);
    await admin.query(`alter database kyber_test_recycle_run set kyber.max_result_rows = ${rows}`);
    await sql.query("create extension kyber");
    await sql.query("create table zoned (id int primary key, at timestamptz not null)");
    await sql.query("insert into zoned values (1, '2026-01-01 12:00:00+00')");
    await sql.query("create table big (id int primary key)");
    await sql.query(`insert into big select generate_series(1, ${rows})`);
  });
  after(async () => {
    try {
      await sql.end();
      await dropWithWorker(admin, "kyber_test_recycle_run");
    } finally {
      await admin.end();
    }
  });

  test("ends the worker, and its successor takes the live query", { timeout: 300_000 }, async () => {
    const kept = await sql.watch<{ at: string }>("select at::text as at from zoned where id = 1", []);
    const zones = (await sql.query<{ name: string }>("select name from pg_timezone_names order by name")).map((r) => r.name);
    let next = 0;
    // The budget's count of what Postgres keeps is as of the worker's last walk of its memory, once a second.
    const walked = async () => {
      await sleep(1500);
      return (await server()).memory;
    };
    // Zones, about 24 kB each, to within 2 MB of the budget and no closer than 400 kB, each step half the way to 1.6 MB short: a full budget would end the worker between batches, before any run. Postgres keeps them in blocks, and the count can move by a megabyte at one zone.
    for (let memory = await walked(); memory < limit - 2 * 1024 * 1024; memory = await walked()) {
      const step = Math.max(1, Math.floor((limit - 1600 * 1024 - memory) / (48 * 1024)));
      assert.ok(next + step <= zones.length, `${memory} bytes held after ${next} zones`);
      for (const zone of zones.slice(next, next + step)) {
        const live = await sql.as({ settings: { TimeZone: zone } }).watch("select at::text as at from zoned where id = 1", []);
        await live.close();
      }
      next += step;
    }
    const before = await server();
    assert.equal(before.recycles, 0);
    assert.ok(before.memory < limit - 400 * 1024, `${before.memory} bytes held after ${next} zones`);
    // Its hashes alone, 16 bytes a row, take it past the budget, which a successor holding none of those zones has room for.
    const big = await sql.watch<{ id: number }>("select id from big", []);
    assert.equal(big.data.length, rows);
    const after = await server();
    assert.equal(after.recycles, 1);
    assert.notEqual(after.worker, before.worker);
    await sql.query("update zoned set at = at + interval '1 hour' where id = 1");
    await kept.sync({ timeout: 60_000 });
    assert.equal(kept.data[0]!.at, (await sql.query<{ at: string }>("select at::text as at from zoned where id = 1"))[0]!.at);
    await Promise.all([big.close(), kept.close()]);
  });
});

describe("what a relation leaves behind in the worker", { skip }, () => {
  // A database of its own: the entries are reused, so another test's relations would hide the growth.
  const db = url ? Object.assign(new URL(url), { pathname: "/kyber_test_relations" }).href : "";
  const admin = new Postgres(url!, { max: 1 });
  const sql = new Postgres(db, { max: 8 });
  const memory = async () => (JSON.parse(((await sql.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s) as { memory: number }).memory;
  const drop = async () => {
    await admin.query("select pg_terminate_backend(pid) from pg_stat_activity where datname = 'kyber_test_relations' and backend_type = 'kyber worker'");
    for (let i = 0; i < 100 && (await admin.query("select 1 from pg_replication_slots where database = 'kyber_test_relations' and active")).length > 0; i++) await sleep(50);
    await dropWithWorker(admin, "kyber_test_relations");
  };
  before(async () => {
    await drop();
    await admin.query("create database kyber_test_relations");
    await sql.query("create extension kyber");
    await sql.query("create table anchor (id int primary key, n int)");
    await sql.query("insert into anchor values (1, 0)");
  });
  after(async () => {
    try {
      await sql.end();
      await drop();
    } finally {
      await admin.end();
    }
  });

  test("relations read once and dropped cost the worker nothing that lasts, and the one read again is heard", async () => {
    const anchor = await sql.watch<{ id: number; n: number }>("select id, n from anchor where id = 1", []);
    const perRound = 400;
    let made = 0;
    /** A batch of tables that a live query each reads and leaves, then all dropped. */
    const round = async () => {
      const names = Array.from({ length: perRound }, () => `rel_${++made}`);
      await sql.query(`do $$ begin ${names.map((n) => `create table ${n} (id int primary key, n int); insert into ${n} values (1, 0);`).join(" ")} end $$`);
      for (let at = 0; at < names.length; at += 8) {
        await Promise.all(
          names.slice(at, at + 8).map(async (n) => {
            const live = await sql.watch(`select id, n from ${n} where id = 1`, []);
            await live.close();
          }),
        );
      }
      await sql.query(`drop table ${names.join(", ")}`);
    };
    /** What the worker holds at its next walk, once a second, the rounds' DDL taken in. */
    const settled = async () => {
      await sql.query("update anchor set n = n + 1");
      await anchor.sync({ timeout: 120_000 });
      await sleep(1200);
      return memory();
    };
    // Postgres's statistics hold a hash of what they saw, which takes a few rounds of this to reach its size.
    for (let i = 0; i < 4; i++) await round();
    const first = await settled();
    for (let i = 0; i < 3; i++) await round();
    const last = await settled();
    // Their entries, 400 bytes each and never freed, came to about 770 kB here; the rest of the worker keeps to within a few blocks.
    assert.ok(last - first < 256 * 1024, `${3 * perRound} relations gone added ${last - first} bytes to the worker`);

    await sql.query("create table again (id int primary key, n int)");
    await sql.query("insert into again values (1, 0)");
    for (let i = 1; i <= 3; i++) {
      const live = await sql.watch<{ n: number }>("select n from again where id = 1", []);
      await sql.query("update again set n = n + 1");
      await live.sync({ timeout: 60_000 });
      assert.deepEqual(live.data, [{ n: i }], "a relation whose entry went is heard again");
      await live.close();
    }
    await anchor.close();
  });
});

// A worker runs for months, and memory a library's malloc keeps outside every context no walk of them sees.
describe("a worker that holds memory outside any context", { skip }, () => {
  type State = { worker: number; epoch: string; memory: number; recycles: number };
  const databases: [Postgres, string][] = [];
  const admin = new Postgres(url!, { max: 1 });
  const stateOf = async (sql: Postgres) => JSON.parse(((await sql.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s) as State;
  const until = async (what: string, ok: () => boolean | Promise<boolean>, ms: number) => {
    const deadline = Date.now() + ms;
    while (!(await ok())) {
      if (Date.now() > deadline) throw new Error(`Not within ${ms} ms: ${what}`);
      await sleep(100);
    }
  };
  const database = async (name: string, settings: string[] = []) => {
    await dropWithWorker(admin, name);
    await admin.query(`create database ${name} template template0`);
    for (const setting of settings) await admin.query(`alter database ${name} set ${setting}`);
    const sql = new Postgres(Object.assign(new URL(url!), { pathname: `/${name}` }).href, { max: 6 });
    databases.push([sql, name]);
    await sql.query("create extension kyber");
    await sql.query("create table recycled (id int primary key, n int not null)");
    await sql.query("insert into recycled values (1, 1)");
    return sql;
  };
  after(async () => {
    for (const [sql, name] of databases) {
      await sql.end();
      await dropWithWorker(admin, name);
    }
    await admin.end();
  });

  // No SQL leaks outside a memory context on purpose, so a build for tests (-DKYBER_FAULTS) does. The kernel reports it only on Linux.
  test("memory outside any context counts too, where the kernel reports it (KYBER_FAULTS)", { timeout: 300_000 }, async (t) => {
    // A session knows kyber's settings once the library is loaded, which without the preload is only when it asks.
    await admin.query("load 'kyber'");
    const [{ faults }] = (await admin.query<{ faults: string | null }>("select current_setting('kyber.memory_faults', true) as faults")) as [{ faults: string | null }];
    if (faults === null) return t.skip("kyber was built without -DKYBER_FAULTS, which plants the leak this needs");
    if (process.platform !== "linux") return t.skip("reads /proc");
    const sql = await database("kyber_test_recycle_anon", ["kyber.memory_faults = 32"]);
    const live = await sql.watch<{ n: number }>("select n from recycled where id = 1", []);
    await live.sync();
    await until("the worker ends", async () => (await stateOf(sql)).recycles === 1, 120_000);
    await sql.query("update recycled set n = 2 where id = 1");
    await until("the live query subscribes again and sees the commit", () => live.data[0]!.n === 2, 30_000);
    await live.close();
  });
});
