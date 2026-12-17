// The delta path: a change applied to the result the worker holds, with no rerun. Which queries take
// it, and that each hazard of doing so gives exactly what a rerun would. A database of its own, so
// that the worker's counters count these tests alone.
import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";
import { Digest } from "../src/digest.ts";
import postgres, { LiveError, type LiveQuery } from "../src/index.ts";
import { Postgres } from "./reference/index.ts";
import { dropWithWorker, faultsTest, liveSkip, onRing, probationBuilt, randomFrom, Reader, restartWorker, runDelayMs, sameAsRun, sameRows, sleep } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await liveSkip(url);

type Server = { worker: number; memory: number; queries: number; subscriptions: number; reruns: number; deltas: number; delta_queries: number; delta_breaks: number; delta_rests: number; delta_rest_holds: number; delta_returns: number; delta_checks: number; delta_mismatches: number; delta_revalidations: number; probes: number; probe_ms: number; probe_wait_ms: number; run_ms: number; run_wait_ms: number; probation_passes: number; probation_failures: number; off_path: number; off_path_statements: { statement: string; why: string }[]; scrubs: number; families: number; family_probes: number; family_probe_queries: number; member_seeds: number };

describe("the delta path", { skip }, () => {
  const share = 25;
  const db = url ? Object.assign(new URL(url), { pathname: "/kyber_test_delta" }).href : "";
  const admin = new Postgres(url!, { max: 1 });
  const sql = new Postgres(db, { max: 4 });
  const server = async () => JSON.parse(((await sql.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s) as Server;
  const drop = async () => {
    await admin.query("select pg_terminate_backend(pid) from pg_stat_activity where datname = 'kyber_test_delta' and backend_type = 'kyber worker'");
    for (let i = 0; i < 100 && (await admin.query("select 1 from pg_replication_slots where database = 'kyber_test_delta' and active")).length > 0; i++) await sleep(50);
    await dropWithWorker(admin, "kyber_test_delta");
  };
  before(async () => {
    await drop();
    await admin.query("create database kyber_test_delta template template0");
    await sql.query("create extension kyber");
    ring = await onRing(sql);
    // The worker this database starts holds its results against runs each second.
    await sql.query("alter database kyber_test_delta set kyber.delta_check_seconds = 1");
    // What these tests count is the path's own: no change is run on probation but where a test asks for it.
    if (await probationBuilt(admin)) await sql.query("alter database kyber_test_delta set kyber.delta_probation = 0");
    // Nor checked in spare time, but where a test asks: a check that meets an invalidation sends its query to a run, which a test counting costs would count.
    await sql.query("alter database kyber_test_delta set kyber.delta_scrub_share = 0");
    // A query waits three times what a turn took, not nine: what a turn takes is wall-clock time, which a loaded machine multiplies, and these tests wait out each charge.
    await sql.query(`alter database kyber_test_delta set kyber.rerun_max_share = ${share}`);
    await sql.query(`do $$ begin
      if not exists (select from pg_roles where rolname = 'kyber_delta_reader') then create role kyber_delta_reader; end if;
      if not exists (select from pg_roles where rolname = 'kyber_delta_member') then create role kyber_delta_member; end if;
    end $$`);
  });
  after(async () => {
    try {
      await sql.end();
      await drop();
    } finally {
      await admin.end();
    }
  });

  test("only fault and assertion builds expose the probation setting and counters", async () => {
    const expected = await probationBuilt(admin);
    const settings = await admin.query("select 1 from pg_settings where name = 'kyber.delta_probation'");
    assert.equal(settings.length, expected ? 1 : 0);
    const state = await server();
    assert.equal("probation_passes" in state, expected);
    assert.equal("probation_failures" in state, expected);
  });

  /**
   * Whether the worker reads commits from a patched Postgres's commit ring: each change comes with its old row whole,
   * whatever the replica identity, and a query is woken by the rows, pages and tables its runs and its probes since locked
   * (ring_probe_watches) and every key its probes read (ring_delta_note_key), not by the values its read set holds.
   */
  let ring = false;
  const nothing = { reruns: 0, deltas: 0 };
  let tables = 0;
  /** A new worker, which takes the database's settings as they are now. */
  const restart = () => restartWorker(admin, "kyber_test_delta");
  /** A table of its own for a test: `id`, `owner` (indexed), `title`, `n`, filled for a few owners so that the index is used. */
  const table = async (extra = "") => {
    const t = `delta_${++tables}`;
    // No autovacuum: its message makes a classification stale, which costs one run.
    await sql.query(`create table ${t} (id int primary key, owner int not null, title text, n int not null default 0 ${extra}) with (autovacuum_enabled = false)`);
    await sql.query(`create index on ${t} (owner)`);
    await sql.query(`insert into ${t} (id, owner, title) select g, g % 40, 't' || g from generate_series(1, 2000) g`);
    await sql.query(`analyze ${t}`);
    return t;
  };
  /**
   * What a write cost, once every result reflects it. A cache invalidation the worker took in from anywhere (autovacuum, or replaying earlier DDL) costs each statement it reaches one run before it applies changes again, and the worker counts each: a run may stand for a delta then and only then, one for each it counted. One catalog change on its way through decoding sends every query a batch was to probe to a run, two statements' as one; and a check of a result an invalidation met adds a run of its own, counted too, with no delta lost.
   */
  const costs = async (live: { sync(): Promise<unknown> }, write: () => PromiseLike<unknown>, cost: { reruns: number; deltas: number }, what: string) => {
    await live.sync();
    const a = await server();
    await write();
    await live.sync();
    const b = await server();
    const got = { reruns: b.reruns - a.reruns, deltas: b.deltas - a.deltas };
    const [extra, lost] = [got.reruns - cost.reruns, cost.deltas - got.deltas];
    if (extra > 0 && extra <= b.delta_revalidations - a.delta_revalidations && lost >= 0 && lost <= extra) return;
    assert.deepEqual(got, cost, what);
  };
  /**
   * Makes a write until the path takes its change for each of `n` queries, for a test whose subject comes after: a query enters the scrub's rounds by a change it takes on the path, and a run an invalidation cost, which the worker counts and costs() lets stand for a change, takes none. A write the path did not take for every query ran the rest, each run counted as an invalidation's; `settle` waits out what follows for the queries that took it (their checks), so that the next write's count starts after. A run besides, counted as an invalidation's (a check one met), takes nothing from the write. Returns the worker's figures from before the write the path took.
   */
  const byPath = async (write: (attempt: number) => PromiseLike<unknown>, sync: () => Promise<unknown>, n: number, what: string, settle?: (took: number, after: Server) => Promise<void>): Promise<Server> => {
    for (let i = 0; ; i++) {
      await sync();
      const a = await server();
      await write(i);
      await sync();
      const b = await server();
      const [took, ran, counted] = [b.deltas - a.deltas, b.reruns - a.reruns, b.delta_revalidations - a.delta_revalidations];
      if (took === n && ran <= counted) return a;
      assert.ok(i < 4 && took + ran >= n && ran > 0 && ran <= counted && (took === 0 || settle !== undefined), `${what}: ${took} of ${n} changes taken on the path, ${ran} runs, ${counted} counted as an invalidation's`);
      if (took > 0) await settle!(took, b);
    }
  };
  /** The same for a write through writer(), one query's probe turn: what follows reads that turn's own figures, which a run between turns leaves as they were. `seen` is the worker's figures before the write. */
  const asProbe = async (write: () => Promise<Server>, seen: Server, what: string): Promise<Server> => {
    for (let i = 0; ; i++) {
      const now = await write();
      const [took, ran, counted] = [now.deltas - seen.deltas, now.reruns - seen.reruns, now.delta_revalidations - seen.delta_revalidations];
      if (took === 1 && ran <= counted) return now;
      assert.ok(i < 4 && took === 0 && ran >= 1 && ran <= counted, `${what}: ${took} probe turns and ${ran} runs, ${counted} counted as an invalidation's`);
      seen = now;
    }
  };
  /** Writes one after another, each reflected before the next, returning the worker's figures then. Each sync allows for what the turn before it was charged, which it waits out, on top of its own time: load can stretch that wait past a sync's usual allowance. */
  const writer = async (live: { sync(options?: { timeout?: number }): Promise<void> }) => {
    let seen = await server();
    let held = 0;
    return async (statement: string) => {
      await sql.query(statement);
      await live.sync({ timeout: 10_000 + held });
      const now = await server();
      held = now.probe_wait_ms + now.run_wait_ms - seen.probe_wait_ms - seen.run_wait_ms;
      seen = now;
      return now;
    };
  };
  /** Runs a write, then says the result is a fresh run's and how the worker got there. */
  const same = async <R,>(live: { sync(): Promise<unknown>; data: unknown; repairCount: number }, text: string, params: unknown[], write: () => PromiseLike<unknown>, cost: { reruns: number; deltas: number }, what: string) => {
    await costs(live, write, cost, `${what}: what it cost`);
    await sameAsRun(live.data, sql, text, params as never, `${what}: the result is a fresh run's`);
    assert.equal(live.repairCount, 0, `${what}: no repair`);
  };
  const delta = { reruns: 0, deltas: 1 };
  const rerun = { reruns: 1, deltas: 0 };

  /** Window statements over a table: every window partitions by `owner`. Each is a partition's probe: the statement with `owner = $1`. Those with a WHERE read 12 partitions of 50 rows, so that the cost rule finds a probe of two or three of them cheaper than a run, as it must for a step to be a delta. */
  const windows = (t: string) => [
    `select id, owner, n, row_number() over (partition by owner order by n desc, id) as rn from ${t} where owner < 12 order by owner, rn`,
    `select id, sum(n) over (partition by owner) as total from ${t} where owner < 12 order by total desc, id`,
    `select id, owner, rn from (select id, owner, row_number() over (partition by owner order by n desc, id) as rn from ${t}) s where rn <= 3 order by owner, rn`,
    `with r as (select id, owner, rank() over (partition by owner order by n desc) as r from ${t}) select id, r from r where r <= 2 order by r, id`,
    `select id, title, rank() over w as r, count(*) over (w range between 1 preceding and 1 following) as near from ${t} where owner < 12 window w as (partition by owner order by n) order by id limit 40`,
  ];

  test("every byte a JSON string escapes reaches the client as it is stored, from a run and from a probe", async () => {
    const t = await table();
    const text = `select id, title from ${t} where owner = 7 order by id`;
    // Each byte a JSON string escapes, and a few it does not, at every place in an eight-byte word and past it; then every byte from 1 to 127; then UTF-8.
    const words = `select repeat('a', k) || chr(c) || repeat('b', 17 - k) as w from unnest(array[1, 8, 9, 10, 12, 13, 31, 32, 34, 47, 92, 127]) c, generate_series(0, 17) k`;
    await sql.query(`insert into ${t} (id, owner, title) select 5000 + row_number() over (), 7, w from (${words}) v`);
    await sql.query(`insert into ${t} (id, owner, title) select 6000, 7, string_agg(chr(c), '' order by c) from generate_series(1, 127) c`);
    await sql.query(`insert into ${t} (id, owner, title) values (6001, 7, 'é漢字🙂"\\' || chr(10) || 'ü' || chr(1))`);
    const live = await sql.watch(text, []);
    try {
      await live.sync();
      await sameAsRun(live.data, sql, text, "a run's rows");
      await same(live, text, [], () => sql.query(`update ${t} set title = reverse(title) where id = 6000`), delta, "a probe's row of every byte");
      await same(live, text, [], () => sql.query(`insert into ${t} (id, owner, title) select 6002, 7, string_agg(w, chr(9) order by w) from (${words}) v`), delta, "a probe's row of every special byte at every place");
      await sql.query(`update ${t} set title = title || chr(13) || '"' where id between 5001 and 5216`);
      await live.sync();
      await sameAsRun(live.data, sql, text, "the rows of one commit that changed most of them");
    } finally {
      await live.close();
    }
  });

  test("a window changes the whole partition, including the one a row left", async () => {
    const t = await table();
    await sql.query(`alter table ${t} replica identity full`);
    for (const text of windows(t)) {
      const live = await sql.watch(text, []);
      try {
        await same(live, text, [], () => sql.query(`insert into ${t} (id, owner, n) values (3001, 1, 10)`), delta, `insert: ${text}`);
        await same(live, text, [], () => sql.query(`update ${t} set owner = 2, n = 20 where id = 3001`), delta, `move: ${text}`);
        await same(live, text, [], () => sql.query(`update ${t} set n = 30 where id = 3001`), delta, `in place: ${text}`);
        await same(live, text, [], () => sql.query(`delete from ${t} where id = 3001`), delta, `delete: ${text}`);
        await same(live, text, [], () => sql.transaction(async (tx) => {
          await tx.query(`update ${t} set n = n + 5 where id in (1, 41)`);
          await tx.query(`update ${t} set owner = 2 where id = 81`);
          await tx.query(`insert into ${t} (id, owner, n) values (3002, 2, 7), (3003, 2, 7)`);
          await tx.query(`delete from ${t} where id = 3002`);
        }), delta, `two partitions in one commit, a row moving between them: ${text}`);
        await same(live, text, [], () => sql.query(`update ${t} set n = 0 where (owner in (20, 21) and id < 200) or id = 3003`), delta, `beyond its WHERE or its LIMIT: ${text}`);
        await same(live, text, [], () => sql.query(`delete from ${t} where id = 3003`), delta, `the last row's delete: ${text}`);
      } finally {
        await live.close();
      }
    }
  });

  test("a window's old partition, where the log does not say it, comes from the rows the worker remembers", async () => {
    const t = await table();
    for (const text of windows(t)) {
      const live = await sql.watch(text, []);
      try {
        // An insert names no old row: its partition is its own.
        await same(live, text, [], () => sql.query(`insert into ${t} (id, owner, n) values (3001, 1, 10)`), delta, `insert: ${text}`);
        // An update the log gives only the new row of: which partition the row was in, the worker remembers from right after the first run, a map this table's few rows make cheaply.
        await same(live, text, [], () => sql.query(`update ${t} set owner = 2, n = 20 where id = 3001`), delta, `the first move: ${text}`);
        await same(live, text, [], () => sql.query(`update ${t} set owner = 3 where id = 3001`), delta, `move: ${text}`);
        await same(live, text, [], () => sql.query(`update ${t} set n = n + 1 where id in (1, 3001)`), delta, `in place: ${text}`);
        await same(live, text, [], () => sql.query(`update ${t} set owner = 1 where id = 3001`), delta, `back: ${text}`);
        await same(live, text, [], () => sql.query(`delete from ${t} where id = 3001`), delta, `delete: ${text}`);
        await same(live, text, [], () => sql.transaction(async (tx) => {
          await tx.query(`insert into ${t} (id, owner, n) values (3002, 4, 1)`);
          await tx.query(`update ${t} set owner = 2 where id = 3002`);
          await tx.query(`update ${t} set owner = 5 where id = 3002`);
        }), delta, `a row inserted and moved twice in one commit: ${text}`);
        await same(live, text, [], () => sql.query(`delete from ${t} where id = 3002`), delta, `that row's delete: ${text}`);
      } finally {
        await live.close();
      }
    }
  });

  test("which statements take the path comes from their plan", async () => {
    const t = await table();
    await sql.query(`create table ${t}_kid () inherits (${t})`);
    const p = await table(", email text unique, due timestamptz");
    const k = await table();
    await sql.query(`alter table ${k} replica identity full`);
    await sql.query(`create table ${k}_nopk (id int, owner int not null)`);
    await sql.query(`insert into ${k}_nopk select g, g % 40 from generate_series(1, 2000) g`);
    await sql.query(`create index on ${k}_nopk (owner)`);
    await sql.query(`create table ${k}_ri (id int primary key, owner int not null)`);
    await sql.query(`alter table ${k}_ri enable row level security`);
    await sql.query(`create policy everyone on ${k}_ri using (true)`);
    await sql.query(`create table ${k}_part (id int primary key, owner int not null) partition by range (id)`);
    await sql.query(`create table ${k}_part_1 partition of ${k}_part for values from (0) to (1000)`);
    await sql.query(`create table ${k}_part_2 partition of ${k}_part for values from (1000) to (100000)`);
    await sql.query(`insert into ${k}_part select g, g % 40 from generate_series(1, 2000) g`);
    await sql.query(`create index on ${k}_part (owner)`);
    await sql.query(`create table ${k}_pmix (id int primary key, owner int not null) partition by range (id)`);
    await sql.query(`create table ${k}_pmix_1 (owner int not null, id int primary key)`);
    await sql.query(`alter table ${k}_pmix attach partition ${k}_pmix_1 for values from (0) to (100000)`);
    await sql.query(`create view ${k}_v as select id, owner from ${p} where owner = 1`);
    await sql.query(`create view ${k}_sb with (security_barrier) as select id, owner, title from ${p} where owner = 3`);
    await sql.query(`create view ${k}_vj as select a.id, a.title, b.n from ${p} a join ${k} b on b.id = a.id where a.owner = 1`);
    await sql.query(`create view ${k}_vc as select id + 0 as id, owner from ${p}`);
    await sql.query(`create view ${k}_v7 as select id, owner from ${p} where id = 7`);
    await sql.query(`create function ${k}_f(int) returns int language plpgsql immutable as 'begin return $1; end'`);
    await sql.query(`create type ${k}_span as range (subtype = int4)`);
    await sql.query(`create table ${k}_custom (id ${k}_span primary key, owner int not null)`);
    await sql.query(`create type ${k}_state as enum ('a', 'b')`);
    await sql.query(`create table ${k}_enum (id ${k}_state primary key, owner int not null)`);
    await sql.query(`create function ${k}_vol(int) returns int language sql volatile as 'select $1'`);
    await sql.query(`create function ${k}_ok(text) returns boolean language plpgsql immutable as 'begin return true; end'`);
    await sql.query(`create domain ${k}_dom as text check (${k}_ok(value))`);
    // SQL functions in FROM: those Postgres inlines are their bodies, and the rest are calls.
    await sql.query(`create function ${k}_srf(o int) returns setof ${p} language sql stable as $$ select * from ${p} where owner = o $$`);
    await sql.query(`create function ${k}_atomic(o int) returns setof ${p} language sql stable begin atomic select * from ${p} where owner = o; end`);
    await sql.query(`create function ${k}_tab(o int) returns table (id int, title text) language sql stable as $$ select id, title from ${p} where owner = o $$`);
    await sql.query(`create function ${k}_rif(o int) returns setof ${k}_ri language sql stable as $$ select * from ${k}_ri where owner = o $$`);
    await sql.query(`create function ${k}_strict(o int) returns setof ${p} language sql stable strict as $$ select * from ${p} where owner = o $$`);
    await sql.query(`create function ${k}_definer(o int) returns setof ${p} language sql stable security definer as $$ select * from ${p} where owner = o $$`);
    await sql.query(`create function ${k}_plpgsql(o int) returns setof ${p} language plpgsql stable as $$ begin return query select * from ${p} where owner = o; end $$`);
    await sql.query(`create function ${k}_limited(o int) returns setof ${p} language sql stable as $$ select * from ${p} where owner = o order by id limit 3 $$`);
    await sql.query(`create function ${k}_dflt(o int, below int default 100000) returns setof ${p} language sql stable as $$ select * from ${p} where owner = o and id < below $$`);
    await sql.query(`create function ${k}_twice(o int) returns setof ${p} language sql stable as $$ select a.* from ${p} a join ${p} b on b.id = a.id + 1 where a.owner = o $$`);
    // A call alone takes its order from its body's ORDER BY, as a function server sends one.
    await sql.query(`create function ${k}_ordered(o int) returns setof ${p} language sql stable as $$ select * from ${p} where owner = o order by title, id $$`);
    await sql.query(`create function ${k}_collated(o int) returns table (id int, title text) language sql stable as $$ select id, title collate "C" from ${p} where owner = o order by 2, 1 $$`);
    await sql.query(`create function ${k}_byhidden(o int) returns table (title text) language sql stable as $$ select title from ${p} where owner = o order by id $$`);
    const on: [string, unknown[]][] = [
      [`select distinct id from ${p} where owner = 1 order by id`, []], // DISTINCT, the grouping it is
      [`select id, owner from ${k}_enum where owner = 1 order by id`, []],
      [`select id, title, n from ${p} where owner = $1 order by id`, [1]],
      [`select id, title from ${p} where owner = $1 order by id desc`, [1]],
      [`select id, title from ${p} where owner = any($1::int[]) order by title, id`, [[1, 2]]],
      [`select id, due from ${p} where owner = 2 and due is null order by due desc nulls last, id`, []],
      [`select id, n + 1 as m, upper(title) as t from ${p} where owner = 3 order by id`, []],
      [`select id, title from ${k} where owner = 4 order by id`, []],
      [`select id, title from ${p} where owner = 1 order by id limit 2`, []],
      [`select id, n from ${p} order by n desc, id limit $1`, [3]],
      [`select id, title from ${p} where owner = 1 order by title`, []], // total by the rows it returns
      [`select id from ${k}_ri where owner = 1 order by id`, []], // row-level security
      [`select a.id, b.title from ${p} a join ${k} b using (id) where a.owner = 1 order by a.id`, []], // a join
      [`select id from ${p} where owner = 1 and id in (select id from ${k}) order by id`, []], // a sublink
      [`select id, n / 1 as m from ${p} where owner = 1 order by id limit 2`, []], // a target that may fail, under a LIMIT
      [`select id from ${p} where owner = 1 and lower(title) = 't1' order by id`, []],
      [`select id from ${p} where owner = 1 and title like 't%' order by id`, []],
      [`select id, due::text from ${p} where owner = 1 order by id`, []], // not immutable: it follows TimeZone
      [`select id, owner from ${k}_v order by id`, []], // a view
      [`select id from ${k}_part where owner = 1 order by id`, []], // partitioned
      [`select id, title from ${k}_sb order by id`, []], // a security barrier view
      [`select id, title, n from ${k}_vj order by id`, []], // a view of a join
      [`select s.id, s.title from (select id, title from ${p} where owner = 2) s order by s.id`, []], // a subquery in FROM
      [`select v.id, b.title from ${k}_v v join ${k} b on b.id = v.id order by v.id limit 3`, []], // a view joined
      [`select id, title from ${k}_srf($1) order by id`, [1]], // a SQL function Postgres inlines: its body drives
      [`select * from ${k}_ordered($1)`, [1]], // a call alone, ordered by its body
      [`select id, title from ${k}_ordered($1)`, [1]], // which shows the body's sort columns
      [`select id, title from ${k}_atomic(2) order by id`, []], // and one whose body is SQL-standard
      [`select id, title from ${k}_tab(1) order by title, id`, []], // returning a table
      [`select id from ${k}_rif(1) order by id`, []], // over a table under row-level security
      [`select f.id, b.title from ${k}_srf(1) f join ${k} b using (id) order by f.id`, []], // joined
      [`select id, title from ${k}_srf(o => $1) order by id`, [1]], // named notation
      [`select id, title from ${k}_dflt(o => $1) order by id`, [1]], // and a default
      [`select id, ${k}_f(n) from ${p} where owner = 1 order by id`, []], // a function of the database's own: each query probes alone
      [`select id, title::${k}_dom as title from ${p} where owner = 1 order by id`, []], // and a domain's check, which can call one
      [`select id, title from ${p} where owner = 1 and title <> $1::${k}_dom order by id`, ["x"]], // a parameter's among them
      [`select title from ${p} where owner = 1 order by id`, []], // key not shown (hidden extra target)
      [`select id from ${p} where owner = 1 order by title, id`, []], // sort column not shown (resjunk extra target)
      [`with c as (select id, title from ${p} where owner = 1) select title from c order by id`, []], // simple non-recursive CTE
      [`select owner, count(*)::int from ${p} where owner = 1 group by owner order by owner`, []], // an aggregate, by its group (test/aggregates.test.ts)
      // No ORDER BY: Postgres promises no order, so the result is a multiset.
      [`select id, title from ${p} where owner = 1`, []],
      [`select title from ${p} where owner = 1`, []], // its key not shown
      [`select a.id, b.title from ${p} a join ${k} b using (id) where a.owner = 1`, []], // a join
      [`select id, owner from ${k}_v`, []], // a view
      [`select id from ${k}_part where owner = 1`, []], // partitioned
      [`select id from ${k}_ri where owner = 1`, []], // row-level security
      [`with c as (select id, title from ${p} where owner = 1) select title from c`, []], // a WITH query
      [`select * from ${k}_srf(1)`, []], // a call alone whose body has no order
      // Windows, by the columns each partitions by: a partition's probe is the statement for its key.
      [`select id, owner, row_number() over (partition by owner order by n, id) as rn from ${k} where owner <= 4 order by owner, rn`, []], // no peers: the order holds the key
      [`select id, sum(n) over (partition by owner) as total from ${p} where owner <= 4 order by total, id`, []], // peers, a sum that is the same in any order
      [`select id, rank() over (partition by owner order by n) as r from ${k} where owner <= 4 order by r, id`, []], // the partition column not shown
      [`select id, rn from (select id, owner, row_number() over (partition by owner order by id desc) as rn from ${k}) s where rn <= 2 order by id`, []], // the first rows of each, a subquery's
      [`with r as (select id, owner, rank() over (partition by owner order by n) as r from ${k}) select id, owner, r from r where r <= 3 order by owner, r, id`, []], // a CTE's
      [`select id, count(*) over (partition by owner, n) as c, dense_rank() over (partition by owner order by n) as r from ${k} where owner <= 4 order by id`, []], // what both windows partition by
      [`select id, count(*) over (partition by owner order by id groups between 1 preceding and current row exclude ties) as c from ${k} where owner <= 4 order by id`, []], // frames
      [`select id, lag(title) over (partition by owner order by title, id) as prev from ${p} where owner <= 4 order by id`, []], // a nullable sort column before the key
      [`select id, count(*) over (partition by owner) as c from ${k}_ri where owner <= 4 order by id`, []], // row-level security
      [`select id, count(*) over (partition by owner) as c from ${k}_part where owner = 1 order by id`, []], // partitioned
      [`select id, max(title) over (partition by owner) as last from ${k} where owner <= 4 order by id`, []], // a max of text, whose equal values are its bytes
      [`select id, owner, n, row_number() over (partition by owner order by n desc, id) as rn from ${k} where owner <= 4`, []], // a window with no ORDER BY, as Neon writes it
      [`select id, owner, sum(n) over (partition by owner) as s from ${k} where owner <= 4`, []], // a partition's sum with no ORDER BY
    ];
    // Each statement takes a write that reaches it, so that a classification a probe's plan cannot serve is found out.
    const touch = [`update ${p} set n = n where owner <= 4 or id in (3, 5, 6)`, `update ${k} set n = n where owner <= 4 or id <= 6`, `update ${k}_ri set owner = owner where owner <= 4`, `update ${k}_enum set owner = owner`, `update ${t} set n = n where owner = 1`, `update ${k}_nopk set owner = owner where owner = 1`, `update ${k}_custom set owner = owner`, `update ${k}_part set owner = owner where owner = 1 and id in (1, 1001)`];
    const onPath = async (text: string, params: unknown[] = []) => {
      const live = await sql.watch(text, params as never);
      // Only a probe finds a classification out. A write that an invalidation sent to a run instead (autovacuum's, of any table, taken in while the write waited) found nothing out, and the worker counts each such run, as `costs` says: the writes are then made again.
      let before: Server;
      let state: Server;
      let again = 0;
      do {
        await live.sync();
        before = await server();
        for (const write of touch) await sql.query(write);
        await live.sync();
        state = await server();
      } while (state.delta_revalidations !== before.delta_revalidations && ++again < 10);
      const { delta_queries } = state;
      await live.close();
      // Its subscription is dropped by the worker's next pass: the next statement's count starts from none.
      for (let i = 0; i < 200 && (await server()).queries > 0; i++) await sleep(10);
      return delta_queries;
    };
    for (const [text, params] of on) assert.equal(await onPath(text, params), 1, `on the path: ${text}`);
    const off: [string, unknown[]][] = [
      [`select id, owner from ${k}_custom where owner = 1 order by id`, []], // a key of a type of the database's own
      [`select id, title from ${p} where owner = 1 order by n`, []], // no total order: rows that tie
      [`select id, title from ${t} where owner = 1 order by id`, []], // inheritance children
      [`select id from ${k}_nopk where owner = 1 order by id`, []], // no replica identity
      [`select id from ${k}_pmix where owner = 1 order by id`, []], // a partition of another shape than its table
      [`select id from ${k}_vc where owner = 1 order by id`, []], // a view whose key is not the column
      [`select id from (select id from ${p} where owner = 1 order by id limit 3) s order by id`, []], // a subquery with a LIMIT
      [`select id, owner from ${k}_v where id = $1 order by id`, [5]], // at most one row, by its key through a view
      [`select id, owner from ${k}_v7 order by id`, []], // and by the view's own
      [`select a.id from ${p} a join ${p} b on b.id = a.id + 1 where a.owner = 1 order by a.id`, []], // the table read twice
      [`select distinct owner % 2 from ${p} order by 1`, []], // DISTINCT of what is no column
      [`select owner, sum(n::float8) from ${p} where owner = 1 group by owner order by owner`, []], // an aggregate that follows the order of its rows
      [`select id, row_number() over (order by id) from ${p} where owner = 1 order by id`, []], // a window over every row
      [`select id, row_number() over (partition by owner order by n) from ${k} where owner <= 4 order by id`, []], // a row number among peers
      [`select id, sum(n::float8) over (partition by owner) from ${k} where owner <= 4 order by id`, []], // a sum of floats, which rounds in its order
      [`select id, string_agg(title, ',') over (partition by owner) from ${k} where owner <= 4 order by id`, []], // and a string_agg, which is its order
      [`select id, sum(n) over (partition by owner order by n rows between 1 preceding and current row) from ${k} where owner <= 4 order by id`, []], // ROWS among peers
      [`select id, count(*) over (partition by owner % 2) from ${k} order by id`, []], // partitioned by an expression
      [`select id, count(*) over (partition by owner), count(*) over (partition by n) from ${k} where owner <= 4 order by id`, []], // no column every window partitions by
      [`select owner, count(*) as n, rank() over (order by count(*)) from ${k} group by owner order by owner`, []], // a window over aggregates
      [`select a.id, b.n, row_number() over (partition by a.owner order by a.id, b.n) from ${p} a join ${k} b on b.owner = a.owner where a.owner = 1 and b.id < 100 order by a.id, b.n`, []], // a row number over joined rows
      [`select id, rank() over (partition by owner order by n) from ${p} where owner = 1 and id in (select id from ${p} where n > 0) order by id`, []], // the table read twice
      [`select id from ${p} where owner = 1 limit 2`, []], // LIMIT with no order
      [`select id from ${p} where owner = 1 order by id fetch first 2 rows with ties`, []], // WITH TIES
      [`select id from ${p} where owner = 1 order by id offset 1`, []], // OFFSET
      [`select id, ${k}_vol(n) from ${p} where owner = 1 order by id`, []], // a volatile function
      [`select * from ${p} where id = $1`, [5]], // at most one row, by its key: the run is the probe
      [`select id, title from ${p} where email = $1`, ["x"]], // and by a unique column
      [`select title, n from ${p} where id = $1`, [6]],
      [`select id, title from ${p} where id = 3 limit 1`, []],
      [`select id, title from ${k}_strict(1) order by id`, []], // STRICT: Postgres calls it rather than inline it
      [`select id, title from ${k}_definer(1) order by id`, []], // and SECURITY DEFINER
      [`select id, title from ${k}_plpgsql(1) order by id`, []], // and PL/pgSQL
      [`select id, title from ${k}_srf(1) with ordinality order by id`, []], // and WITH ORDINALITY
      [`select id, title from ${k}_limited(1) order by id`, []], // a body with a LIMIT
      [`select id, title from ${k}_twice(1) order by id`, []], // a body that reads its table twice
      [`select id from ${k}_ordered(1)`, []], // a call alone, a body's sort column not shown
      [`select * from ${k}_byhidden(1)`, []], // a body whose sort column is not among its own
      [`select * from ${k}_ordered(1) where id > 5`, []], // a call with a WHERE of the statement's own
      [`select * from ${k}_ordered(1) limit 3`, []], // and a LIMIT
      [`select * from ${k}_collated(1)`, []], // a body that sorts by a collation its call's column does not have
      // No ORDER BY of its own, and something in FROM that orders its rows, which a run shows.
      [`select s.id, s.title from (select id, title from ${p} where owner = 2 order by title) s`, []], // a subquery with an ORDER BY
      [`with c as (select id, title from ${p} where owner = 1 order by title) select id, title from c`, []], // a WITH query with one
      [`select id, title from ${k}_plpgsql(1)`, []], // a call
      [`select a.id, g from ${p} a, generate_series(1, 2) g where a.owner = 1`, []], // a set-returning function joined
    ];
    for (const [text, params] of off) assert.equal(await onPath(text, params), 0, `stays on reruns: ${text}`);
  });

  test("at most one row, by its key or a unique column: the run is the probe, and it runs", async () => {
    const t = await table(", email text unique");
    await sql.query(`update ${t} set email = 'a@x' where id = 5`);
    for (const [text, params] of [[`select * from ${t} where id = $1`, [5]], [`select id, title, email from ${t} where email = $1`, ["a@x"]]] as const) {
      const live = await sql.watch<Record<string, unknown>>(text, params as never);
      assert.equal(live.data.length, 1);
      await same(live, text, [...params], () => sql.query(`update ${t} set title = 'changed ' || n, n = n + 1 where id = 5`), rerun, "changed");
      await same(live, text, [...params], () => sql.query(`update ${t} set title = title where id = 6`), { reruns: 0, deltas: 0 }, "another row");
      await same(live, text, [...params], () => sql.query(`delete from ${t} where id = 5`), rerun, "deleted");
      assert.equal(live.data.length, 0);
      await same(live, text, [...params], () => sql.query(`insert into ${t} (id, owner, title, email) values (5, 1, 'back', 'a@x')`), rerun, "back");
      assert.equal(live.data.length, 1);
      await live.close();
    }
  });

  test("one row whose key the result does not show runs, as any one row does", async () => {
    const t = await table(", email text unique");
    await sql.query(`update ${t} set email = 'b@x' where id = 34`);
    for (const [text, params] of [[`select title, n from ${t} where id = $1`, [34]], [`select title, n, email from ${t} where email = $1`, ["b@x"]]] as const) {
      const live = await sql.watch<Record<string, unknown>>(text, params as never);
      assert.equal(live.data.length, 1);
      await same(live, text, [...params], () => sql.query(`update ${t} set title = 'changed' || n, n = n + 1 where id = 34`), rerun, "changed");
      await same(live, text, [...params], () => sql.query(`update ${t} set title = 'nearby' where id = 35`), { reruns: 0, deltas: 0 }, "another row");
      await same(live, text, [...params], () => sql.query(`delete from ${t} where id = 34`), rerun, "gone");
      assert.equal(live.data.length, 0);
      await same(live, text, [...params], () => sql.query(`insert into ${t} (id, owner, title, email) values (34, 34, 'back', 'b@x')`), rerun, "back");
      assert.equal(live.data.length, 1);
      await live.close();
    }
  });

  test("a key of several columns, its index's order not theirs: one row by it or by another index runs, and a list of them probes", async () => {
    await sql.query("create table delta_rev (a int, b int, email text unique, owner int, v text, primary key (b, a)) with (autovacuum_enabled = false)");
    await sql.query("create index on delta_rev (owner)");
    await sql.query("insert into delta_rev select g, g + 1000, 'e' || g, g % 40, 'v' || g from generate_series(1, 5000) g");
    await sql.query("analyze delta_rev");
    const hidden = "select v from delta_rev where b = 1007 and a = 7";
    const live = await sql.watch<{ v: string }>(hidden);
    await same(live, hidden, [], () => sql.query("update delta_rev set v = 'changed' where a = 7"), rerun, "changed");
    await same(live, hidden, [], () => sql.query("delete from delta_rev where a = 7"), rerun, "gone");
    assert.equal(live.data.length, 0);
    await same(live, hidden, [], () => sql.query("insert into delta_rev (a, b, email, owner, v) values (7, 1007, 'e7', 7, 'back')"), rerun, "back");
    await same(live, hidden, [], () => sql.query("update delta_rev set a = 8000 where a = 7"), rerun, "a new key");
    assert.equal(live.data.length, 0);
    await live.close();
    const named = "select v from delta_rev where email = 'e8'";
    const other = await sql.watch<{ v: string }>(named);
    await same(other, named, [], () => sql.query("delete from delta_rev where a = 8"), rerun, "gone");
    assert.equal(other.data.length, 0);
    await other.close();
    const shown = "select a, b, v from delta_rev where owner = 11 order by b, a";
    const list = await sql.watch<{ a: number }>(shown, [], { key: (r) => r.a });
    await same(list, shown, [], () => sql.query("update delta_rev set owner = 12 where a = 11"), delta, "out of the range");
    await same(list, shown, [], () => sql.query("update delta_rev set v = 'still out' where a = 11"), { reruns: 0, deltas: 0 }, "its key left the read set");
    await list.close();
  });

  test("columns a change's tuple holds, and one it does not: stored generated, added with a default, after a dropped one; virtual", async () => {
    await sql.query("create table delta_gen (id int primary key, gone text, owner int not null, a int, s int generated always as (a * 2) stored) with (autovacuum_enabled = false)");
    await sql.query("create index on delta_gen (owner)");
    await sql.query("insert into delta_gen (id, gone, owner, a) select g, 'g', g % 40, g from generate_series(1, 2000) g");
    await sql.query("alter table delta_gen add column added text default 'was missing'");
    await sql.query("alter table delta_gen drop column gone");
    await sql.query("analyze delta_gen");
    const text = "select id, a, s, added from delta_gen where owner = 1 order by s, id";
    const live = await sql.watch<{ id: number; s: number; added: string }>(text, [], { key: (r) => r.id });
    await live.sync();
    assert.equal(live.data[0]!.added, "was missing");
    await same(live, text, [], () => sql.query("update delta_gen set a = 100000 where id = 1"), delta, "a row of before the column: the stored value, and the default");
    assert.deepEqual([live.data.at(-1)!.s, live.data.at(-1)!.added], [200000, "was missing"]);
    await same(live, text, [], () => sql.query("insert into delta_gen (id, owner, a, added) values (5001, 1, 0, 'mine')"), delta, "a new row");
    assert.equal(live.data[0]!.s, 0);
    await same(live, text, [], () => sql.query("delete from delta_gen where id = 41"), delta, "a row of before the column leaves by its key");
    await live.close();
    const [{ version }] = (await sql.query<{ version: number }>("select current_setting('server_version_num')::int4 as version")) as [{ version: number }];
    if (version < 180000) return;
    await sql.query("create table delta_virt (id int primary key, owner int not null, a int, v int generated always as (a * 2) virtual) with (autovacuum_enabled = false)");
    await sql.query("create index on delta_virt (owner)");
    await sql.query("insert into delta_virt select g, g % 40, g from generate_series(1, 2000) g");
    await sql.query("analyze delta_virt");
    // The executor computes a virtual column where the probe reads it, as a run does.
    for (const virt of ["select id, a, v from delta_virt where owner = 1 order by id", "select id, a from delta_virt where owner = 2 and v > 0 order by id", "select id, v + 1 as w from delta_virt where owner = 3 order by id", "select id, v from delta_virt where owner = 4 order by v, id"]) {
      const on = await sql.watch<Record<string, unknown>>(virt);
      await same(on, virt, [], () => sql.query("update delta_virt set a = a + 1 where owner in (1, 2, 3, 4) and id < 200"), delta, `it probes: ${virt}`);
      await on.close();
    }
    const unread = "select id, a from delta_virt where owner = 6 order by id";
    const fine = await sql.watch<Record<string, unknown>>(unread);
    await same(fine, unread, [], () => sql.query("update delta_virt set a = a + 1 where id = 6"), delta, "a virtual column it does not read is no matter");
    await fine.close();
  });

  test("a view: a row enters its filter, moves in it and leaves it, under a window and a security barrier", async () => {
    const t = await table();
    await sql.query(`update ${t} set n = id where owner = 29`);
    await sql.query(`create view ${t}_v with (security_barrier) as select id, title, n, owner from ${t} where n > 100`);
    const text = `select id, title, n from ${t}_v where owner = 29 order by n desc, id limit 4`;
    const live = await sql.watch<{ id: number }>(text, [], { key: (r) => r.id });
    await live.sync();
    await same(live, text, [], () => sql.query(`update ${t} set n = 5000 where id = 69`), delta, "a row enters the view and the window");
    await same(live, text, [], () => sql.query(`update ${t} set title = 'x' where id = 69`), delta, "a row changes in place");
    await same(live, text, [], () => sql.query(`update ${t} set n = 2 where id = 69`), rerun, "it leaves the view, and the full window has room only a run can fill");
    await same(live, text, [], () => sql.query(`insert into ${t} (id, owner, title, n) values (3001, 29, 'y', 6000)`), delta, "a new row");
    await same(live, text, [], () => sql.query(`delete from ${t} where id = 3001`), rerun, "it goes, and the window has room again");
    // No scan returned the row as it was, and as it is the view's WHERE refuses it.
    await same(live, text, [], () => sql.query(`update ${t} set n = 50 where id = 29`), nothing, "a row outside the window stays out");
    await live.close();
    const one = `select id, title from ${t}_v where id = $1`;
    const single = await sql.watch(one, [1989]);
    await same(single, one, [1989], () => sql.query(`update ${t} set title = 'z' where id = 1989`), rerun, "one row through the view by its key runs");
    await single.close();
  });

  test("a SQL function in FROM that Postgres inlines: its body drives, a new body is classified anew, and one no longer inlined runs", async () => {
    const t = await table();
    const u = await table();
    const f = `${t}_list`;
    await sql.query(`create function ${f}(o int) returns table (id int, title text, n int) language sql stable as $$ select id, title, n from ${t} where owner = o $$`);
    const text = `select id, title, n from ${f}($1) order by n desc, id`;
    const live = await sql.watch<{ id: number }>(text, [7], { key: (r) => r.id });
    const ids = () => live.data.map((r) => r.id);
    await same(live, text, [7], () => sql.query(`update ${t} set n = 9 where id = 47`), delta, "a row moves in the body's order");
    assert.equal(ids()[0], 47);
    await same(live, text, [7], () => sql.query(`update ${t} set owner = 7 where id = 8`), delta, "a row enters the body's filter");
    await same(live, text, [7], () => sql.query(`update ${t} set owner = 8 where id = 87`), delta, "and one leaves it");
    assert.ok(ids().includes(8) && !ids().includes(87));
    // A new body that reads another table: the run its change causes classifies the statement anew, and that table drives.
    await sql.query(`create or replace function ${f}(o int) returns table (id int, title text, n int) language sql stable as $$ select id, title, n + 1 from ${u} where owner = o $$`);
    await live.sync();
    await sameAsRun(live.data, sql, text, [7], "the new body's rows");
    await same(live, text, [7], () => sql.query(`update ${u} set n = 9 where id = 47`), delta, "the new body's table drives");
    await same(live, text, [7], () => sql.query(`update ${t} set n = 10 where id = 127`), { reruns: 0, deltas: 0 }, "the old body's reaches nothing");
    // Postgres does not inline a STRICT function: the statement calls it, and runs.
    await sql.query(`alter function ${f}(int) strict`);
    await live.sync();
    await same(live, text, [7], () => sql.query(`update ${u} set n = 11 where id = 47`), rerun, "a call runs");
    await live.close();
  });

  test("a SQL function called with its arguments named, out of order and with a default: each probe's rows are a fresh run's", async () => {
    const t = await table();
    const f = `${t}_named`;
    // The planner makes a call positional, its defaults added, before it inlines one; so the classification does too.
    await sql.query(`create function ${f}(lo int, o int, hi int default 1000) returns setof ${t} language sql stable as $$ select * from ${t} where owner = o and n between lo and hi $$`);
    const text = `select id, title, n from ${f}(o => $1, lo => $2) order by id`;
    const live = await sql.watch<{ id: number }>(text, [11, 0], { key: (r) => r.id });
    await same(live, text, [11, 0], () => sql.query(`update ${t} set n = 5, title = 'named' where id = 51`), delta, "a row changes");
    await same(live, text, [11, 0], () => sql.query(`update ${t} set n = 2000 where id = 91`), delta, "and leaves by the default bound");
    await same(live, text, [11, 0], () => sql.query(`update ${t} set owner = 11 where id = 12`), delta, "and one enters");
    await live.close();
  });

  test("a call alone takes its order from its body's ORDER BY: rows move, enter and leave as probes, and a body that orders otherwise is classified anew", async () => {
    const t = await table();
    const f = `${t}_calls`;
    await sql.query(`create function ${f}(o int) returns table (id int, title text, n int) language sql stable as $$ select id, title, n from ${t} where owner = o order by n desc, id $$`);
    const text = `select * from ${f}($1)`;
    const live = await sql.watch<{ id: number }>(text, [9], { key: (r) => r.id });
    const ids = () => live.data.map((r) => r.id);
    await same(live, text, [9], () => sql.query(`update ${t} set n = 9 where id = 49`), delta, "a row moves in the body's order");
    assert.equal(ids()[0], 49);
    await same(live, text, [9], () => sql.query(`update ${t} set owner = 9 where id = 10`), delta, "a row enters");
    await same(live, text, [9], () => sql.query(`update ${t} set owner = 10 where id = 89`), delta, "and one leaves");
    assert.ok(ids().includes(10) && !ids().includes(89));
    await sql.query(`create or replace function ${f}(o int) returns table (id int, title text, n int) language sql stable as $$ select id, title, n from ${t} where owner = o order by id desc $$`);
    await live.sync();
    await sameAsRun(live.data, sql, text, [9], "the new order");
    await same(live, text, [9], () => sql.query(`update ${t} set n = 10 where id = 129`), delta, "the new order's probe");
    await live.close();
  });

  test("a SQL function Postgres inlines, with EXECUTE revoked from the query's role: the run says so, and no probe serves a row after", async () => {
    const t = await table();
    const f = `${t}_mine`;
    await sql.query(`create function ${f}(o int) returns setof ${t} language sql stable as $$ select * from ${t} where owner = o $$`);
    await sql.query(`revoke execute on function ${f}(int) from public`);
    await sql.query(`grant usage on schema public to kyber_delta_reader`);
    await sql.query(`grant select on ${t} to kyber_delta_reader`);
    await sql.query(`grant execute on function ${f}(int) to kyber_delta_reader`);
    const text = `select id, title from ${f}(15) order by id`;
    const live = await sql.as({ role: "kyber_delta_reader" }).watch<{ id: number }>(text, [], { key: (r) => r.id });
    const reader = new Reader(live);
    await reader.next();
    await costs(live, () => sql.query(`update ${t} set title = 'seen' where id = 15`), delta, "while granted");
    await sql.query(`revoke execute on function ${f}(int) from kyber_delta_reader`);
    await sql.query(`update ${t} set title = 'not to be seen' where id = 15`);
    await assert.rejects(async () => {
      for (;;) {
        const b = await reader.next(3000);
        assert.ok(!JSON.stringify(b.value).includes("not to be seen"), "a probe served a row after EXECUTE went");
      }
    }, (e) => e instanceof LiveError && /permission denied/.test(e.message));
  });

  test("a partitioned table: a row changes in its partition, moves to another, comes and goes, and a partition is attached", async () => {
    await sql.query("create table delta_pt (tenant int not null, id int not null, title text, primary key (tenant, id)) partition by list (tenant)");
    for (const n of [1, 2, 3]) await sql.query(`create table delta_pt_${n} partition of delta_pt for values in (${n}) with (autovacuum_enabled = false)`);
    await sql.query("insert into delta_pt select g % 3 + 1, g, 't' || g from generate_series(1, 600) g");
    await sql.query("create index on delta_pt (title)");
    await sql.query("analyze delta_pt");
    const text = "select tenant, id, title from delta_pt where title like 'x%' order by id, tenant";
    const one = "select tenant, id, title from delta_pt where tenant = 2 and title like 'x%' order by id";
    const live = await sql.watch(text, []);
    const pruned = await sql.watch(one, []);
    await Promise.all([live.sync(), pruned.sync()]);
    const both = { reruns: 0, deltas: 2 };
    await same(live, text, [], () => sql.query("update delta_pt set title = 'x1' where id = 3"), delta, "a row enters, in its partition");
    await same(live, text, [], () => sql.query("update delta_pt set tenant = 2 where id = 3"), both, "it moves to another partition, which the pruned query reads");
    await sameAsRun(pruned.data, sql, one, "the pruned query took it");
    await same(live, text, [], () => sql.query("insert into delta_pt values (3, 601, 'x2')"), delta, "a new row in a third");
    await same(live, text, [], () => sql.query("delete from delta_pt where id = 601"), delta, "it goes");
    await same(live, text, [], () => sql.query("create table delta_pt_4 partition of delta_pt for values in (4)"), { reruns: 2, deltas: 0 }, "a partition attached runs both");
    await same(live, text, [], () => sql.query("insert into delta_pt values (4, 602, 'x3')"), delta, "and its rows are probed after");
    await same(live, text, [], () => sql.query("update delta_pt set title = 'x4' where id = 602"), delta, "and changed");
    await live.close();
    await pruned.close();
  });

  test("a row moves out of the filter, into it, and to another place in the order", async () => {
    const t = await table();
    const text = `select id, title, n from ${t} where owner = $1 and n >= 0 order by n desc, id`;
    const live = await sql.watch<{ id: number; n: number }>(text, [7], { key: (r) => r.id });
    const reader = new Reader(live);
    await reader.next();
    const ids = () => live.data.map((r) => r.id);
    const before = ids();
    assert.ok(before.length > 3);
    const [a, b] = before as [number, number];
    // Out of the index's range, into it, by a row it never read.
    await same(live, text, [7], () => sql.query(`update ${t} set owner = 8 where id = ${a}`), delta, "out of the range");
    assert.ok(!ids().includes(a));
    await same(live, text, [7], () => sql.query(`update ${t} set owner = 7 where id = 8`), delta, "into the range");
    assert.ok(ids().includes(8));
    // The WHERE's other term, on a row that stays in the index's range: the old tuple holds only the key.
    await same(live, text, [7], () => sql.query(`update ${t} set n = -1 where id = ${b}`), delta, "out of the filter");
    assert.ok(!ids().includes(b));
    // The row is no key of the result's now, and the WHERE refuses it as it is.
    await same(live, text, [7], () => sql.query(`update ${t} set title = 'still out' where id = ${b}`), nothing, "changed, still out");
    await same(live, text, [7], () => sql.query(`update ${t} set n = 5 where id = ${b}`), delta, "into the filter, at the front");
    assert.equal(ids()[0], b);
    await same(live, text, [7], () => sql.query(`update ${t} set n = 1 where id = ${ids().at(-1)}`), delta, "from the end to second place");
    assert.equal(ids()[1], before.at(-1) === 8 ? 8 : ids()[1]);
    // The key itself: the old tuple says which row it was, the new one what it is now.
    await same(live, text, [7], () => sql.query(`update ${t} set id = 100000 where id = ${b}`), delta, "a new key");
    assert.equal(ids()[0], 100000);
    // A row that came in by a delta leaves by its key, with no rerun in between.
    await sql.query(`insert into ${t} (id, owner) values (100001, 7)`);
    await same(live, text, [7], () => sql.query(`update ${t} set owner = 9 where id = 100001`), delta, "a row a delta added, moved out of the range");
    assert.ok(!ids().includes(100001));
    const events = reader.drain().flatMap((x) => x.events.map((e) => e.kind));
    assert.ok(events.includes("added") && events.includes("removed") && events.includes("changed"), "the events follow the edits");
    await live.close();
  });

  test("a statement with no ORDER BY is a multiset: a changed row keeps its place, a new one goes last, and a check compares rows, not their order", async () => {
    const t = await table();
    // An index on what changes, so that a changed row is a new tuple at the heap's end, where a run then finds it.
    await sql.query(`create index on ${t} (title)`);
    const text = `select id, title, n from ${t} where owner = 7`;
    const live = await sql.watch<{ id: number; title: string; n: number }>(text, [], { key: (r) => r.id });
    const reader = new Reader(live);
    await reader.next();
    const ids = () => live.data.map((r) => r.id);
    const bag = async (write: () => PromiseLike<unknown>, cost: { reruns: number; deltas: number }, what: string) => {
      await costs(live, write, cost, `${what}: what it cost`);
      await sameAsRun(live.data, sql, text, `${what}: the rows are a fresh run's`);
      assert.equal(live.repairCount, 0, `${what}: no repair`);
    };
    const before = ids();
    const [a, b, c] = before as [number, number, number];
    await bag(() => sql.query(`update ${t} set title = 'changed' where id = ${b}`), delta, "a row changed");
    assert.deepEqual(ids(), before, "a changed row keeps its place");
    assert.equal(live.data[1]!.title, "changed");
    await bag(() => sql.query(`insert into ${t} (id, owner, title) values (5000, 7, 'new')`), delta, "a new row");
    assert.deepEqual(ids(), [...before, 5000], "a new row goes last");
    await bag(() => sql.query(`delete from ${t} where id = ${a}`), delta, "a row deleted");
    assert.deepEqual(ids(), [...before.slice(1), 5000], "the others keep their order");
    await bag(() => sql.query(`update ${t} set owner = 8 where id = ${c}`), delta, "a row out of the filter");
    await bag(() => sql.query(`update ${t} set owner = 7 where id = ${c}`), delta, "and back in");
    assert.equal(ids().at(-1), c, "back in, it is new, and last");
    await bag(() => sql.query(`update ${t} set id = 5001 where id = ${b}`), delta, "a row's key changed");
    assert.equal(ids().at(-1), 5001, "a new key is a new row");
    await bag(() => sql.transaction(async (tx) => {
      await tx.query(`update ${t} set n = 1 where id = 5000`);
      await tx.query(`insert into ${t} (id, owner, title) values (5002, 7, 'two')`);
      await tx.query(`update ${t} set n = 2 where id = 5002`);
    }), delta, "several changes in one transaction");
    assert.deepEqual(ids().slice(-4), [5000, c, 5001, 5002], "a row changed in it keeps its place, and the new one goes last");
    // A row too wide for what its page has free is a new tuple on the heap's last page, so a run returns it last, by any plan, while the path keeps it first: the check compares them as a multiset.
    const d = ids()[0]!;
    await bag(() => sql.query(`update ${t} set title = repeat('m', 1000) where id = ${d}`), delta, "a row too wide for its page");
    assert.equal(ids()[0], d, "it keeps its place");
    const run = (await sql.query<{ id: number }>(text)).map((r) => r.id);
    assert.equal(run.at(-1), d, "a run returns it last");
    const events = reader.drain().flatMap((x) => x.events.map((e) => e.kind));
    assert.ok(events.includes("added") && events.includes("removed") && events.includes("changed"), "the events follow the edits");
    const s = await server();
    let now = s;
    for (const deadline = Date.now() + 10_000; now.delta_checks === s.delta_checks && Date.now() < deadline; await sleep(100)) now = await server();
    assert.ok(now.delta_checks > s.delta_checks, "it was checked");
    assert.equal(now.delta_mismatches, s.delta_mismatches, "and found right");
    await reader.none(100);
    assert.equal(live.repairCount, 0);
    await live.close();
  });

  test("a run of a statement with no ORDER BY keeps the last state's order: a row that stayed keeps its place, a changed one takes its old row's", async () => {
    const t = "delta_keep";
    await sql.query(`drop table if exists ${t}`);
    await sql.query(`create table ${t} (id int primary key, v text not null)`);
    await sql.query(`insert into ${t} select g, 'v' || g from generate_series(1, 6) g`);
    const text = `select id, v from ${t}`;
    const live = await sql.watch<{ id: number; v: string }>(text, []);
    const order = () => live.data.map((r) => `${r.id}:${r.v}`).join(" ");
    // The changed row keeps its place on the path; a scan now returns it last.
    await costs(live, () => sql.query(`update ${t} set v = 'changed' where id = 2`), delta, "a row changes on the path");
    assert.equal(order(), "1:v1 2:changed 3:v3 4:v4 5:v5 6:v6");
    // A grant on the relation: its invalidation runs it, and every row keeps its place.
    const runs = async (write: () => PromiseLike<unknown>) => {
      await live.sync();
      const a = await server();
      await write();
      await live.sync();
      assert.ok((await server()).reruns > a.reruns, "it ran");
    };
    await runs(() => sql.query(`grant select on ${t} to public`));
    assert.equal(order(), "1:v1 2:changed 3:v3 4:v4 5:v5 6:v6");
    // A row changed in the run's own commit takes the place of its key's old row; a new row goes last.
    await runs(() => sql.transaction(async (tx) => {
      await tx.query(`update ${t} set v = 'again' where id = 4`);
      await tx.query(`insert into ${t} values (0, 'new')`);
      await tx.query(`revoke select on ${t} from public`);
    }));
    assert.equal(order(), "1:v1 2:changed 3:v3 4:again 5:v5 6:v6 0:new");
    const fresh = await sql.query<{ id: number; v: string }>(text);
    assert.deepEqual([...live.data].sort((a, b) => a.id - b.id), [...fresh].sort((a, b) => a.id - b.id));
    assert.equal(live.repairCount, 0);
    await live.close();
    await sql.query(`drop table ${t}`);
  });

  test("a join with no ORDER BY: a joined row's change replaces its own rows in their places, and identical rows stay", async () => {
    const t = await table();
    const kids = `${t}_kids`;
    await sql.query(`create table ${kids} (id int primary key, pid int not null, x int not null) with (autovacuum_enabled = false)`);
    await sql.query(`create index on ${kids} (pid)`);
    await sql.query(`insert into ${kids} select g, 7 + 40 * (g % 3), g % 2 from generate_series(1, 9) g`);
    await sql.query(`analyze ${kids}`);
    const text = `select p.id, p.title, k.x from ${t} p join ${kids} k on k.pid = p.id where p.owner = 7`;
    const live = await sql.watch<{ id: number; title: string; x: number }>(text, []);
    const reader = new Reader(live);
    await reader.next();
    const bag = async (write: () => PromiseLike<unknown>, what: string) => {
      await costs(live, write, delta, `${what}: what it cost`);
      await sameAsRun(live.data, sql, text, `${what}: the rows are a fresh run's`);
      assert.equal(live.repairCount, 0, `${what}: no repair`);
    };
    // Three rows of parent 7, two of them alike (kids 3 and 9): a kid's change replaces that kid's row where it was.
    const shape = () => live.data.map((r) => r.id);
    const before = shape();
    const xs = live.data.map((r) => r.x);
    await bag(() => sql.query(`update ${kids} set x = 50 where id = 3`), "a kid changed");
    assert.deepEqual(shape(), before, "every row keeps its place");
    const changed = live.data.flatMap((r, i) => (r.x === xs[i] ? [] : [[xs[i], r.x]]));
    assert.deepEqual(changed, [[1, 50]], "one row changed, in the place of one alike it");
    reader.drain();
    await bag(() => sql.query(`update ${kids} set x = x where pid = 7`), "the kids rewritten as they were");
    await reader.none(200);
    await bag(() => sql.query(`update ${t} set title = 'parent' where id = 7`), "the parent changed, under every row of it");
    assert.deepEqual(shape(), before, "its rows keep their places");
    assert.ok(live.data.filter((r) => r.id === 7).every((r) => r.title === "parent"));
    await bag(() => sql.query(`insert into ${kids} values (100, 7, 1)`), "a new kid: a row alike others of its parent");
    assert.deepEqual(shape(), [...before, 7], "goes last");
    await bag(() => sql.query(`delete from ${kids} where id = 100`), "and gone again");
    assert.deepEqual(shape(), before);
    await live.close();
    // A query of its own, whose run registers its read set anew: each probe that reads a joined row its read set has not takes one of a few additions to it (The delta path, in docs/design.md).
    const again = await sql.watch<{ id: number; title: string; x: number }>(text, []);
    const moved = async (write: () => PromiseLike<unknown>, what: string) => {
      await costs(again, write, delta, `${what}: what it cost`);
      await sameAsRun(again.data, sql, text, `${what}: the rows are a fresh run's`);
    };
    await moved(() => sql.query(`update ${kids} set pid = 47 where id = 3`), "a kid moved to another parent");
    await moved(() => sql.query(`delete from ${t} where id = 47`), "a parent deleted, with its kids' rows");
    assert.ok(!again.data.some((r) => r.id === 47));
    await again.close();
  });

  test("under an ORDER BY, the rows of a probed key that came back as they were stay, and write nothing", async () => {
    const t = await table();
    const kids = `${t}_kids`;
    await sql.query(`create table ${kids} (id int primary key, pid int not null, x int not null) with (autovacuum_enabled = false)`);
    await sql.query(`create index on ${kids} (pid)`);
    await sql.query(`insert into ${kids} select g, 7 + 40 * (g % 3), g % 2 from generate_series(1, 9) g`);
    await sql.query(`analyze ${kids}`);
    const text = `select p.id, k.id as kid, k.x from ${t} p join ${kids} k on k.pid = p.id where p.owner = 7 order by p.id, k.id`;
    const live = await sql.watch<{ id: number; kid: number; x: number }>(text, [], { key: (r) => `${r.id}.${r.kid}` });
    const reader = new Reader(live);
    await reader.next();
    await same(live, text, [], () => sql.query(`update ${kids} set x = x where pid = 7`), delta, "three rows of one key, as they were");
    await reader.none(200);
    await same(live, text, [], () => sql.query(`update ${kids} set x = 9 where id = 3`), delta, "one of them changed");
    assert.deepEqual((await reader.next()).events.map((e) => e.kind), ["changed"]);
    await same(live, text, [], () => sql.query(`update ${t} set n = n + 1 where id = 7`), delta, "the driving row changed where no row shows it");
    await reader.none(200);
    await live.close();
  });

  test("a row with a NULL sort value keeps its place, and a descending order holds", async () => {
    const t = await table(", rank int");
    await sql.query(`update ${t} set rank = id where owner = 3 and id % 2 = 0`);
    for (const order of ["rank, id", "rank desc, id desc", "rank nulls first, id", "rank desc nulls last, id"]) {
      const text = `select id, rank from ${t} where owner = 3 order by ${order}`;
      const live = await sql.watch<{ id: number }>(text, [], { key: (r) => r.id });
      await same(live, text, [], () => sql.query(`update ${t} set rank = null where id = 83`), { reruns: 0, deltas: 1 }, `${order}: already null`);
      await same(live, text, [], () => sql.query(`update ${t} set rank = 90 where id = 83`), delta, `${order}: a value`);
      await same(live, text, [], () => sql.query(`update ${t} set rank = null where id = 83`), delta, `${order}: null again`);
      await live.close();
    }
  });

  test("an empty result of several sort columns takes its first rows", async () => {
    const t = await table(", a int, b int, c int");
    const text = `select id, a, b, c from ${t} where owner = 1000 order by a, b, c, id`;
    const live = await sql.watch<{ id: number }>(text, [], { key: (r) => r.id });
    assert.equal(live.data.length, 0);
    await same(live, text, [], () => sql.query(`insert into ${t} (id, owner, a, b, c) values (700000, 1000, 1, 2, 3)`), delta, "the first");
    await same(live, text, [], () => sql.query(`insert into ${t} (id, owner, a, b, c) values (700001, 1000, 1, 2, 2)`), delta, "the second");
    await same(live, text, [], () => sql.query(`insert into ${t} (id, owner, a, b, c) values (700002, 1000, 0, 0, 0)`), delta, "the third");
    assert.deepEqual(live.data.map((r) => r.id), [700002, 700001, 700000]);
    await live.close();
  });

  test("an order of more columns than an index may have: a row moves by the last, one comes and one goes", async () => {
    const cols = Array.from({ length: 40 }, (_, i) => `c${i}`);
    const t = await table(cols.map((c) => `, ${c} int not null default 0`).join(""));
    const text = `select id, ${cols.join(", ")} from ${t} where owner = 5 order by ${cols.map((c) => `${c} desc`).join(", ")}, id`;
    const live = await sql.watch<{ id: number }>(text, [], { key: (r) => r.id });
    await same(live, text, [], () => sql.query(`update ${t} set c39 = 1 where id = 85`), delta, "a row moves by the last column");
    assert.equal(live.data[0]!.id, 85);
    await same(live, text, [], () => sql.query(`insert into ${t} (id, owner, c38) values (700000, 5, 1)`), delta, "a row comes first");
    assert.equal(live.data[0]!.id, 700000);
    await same(live, text, [], () => sql.query(`delete from ${t} where id = 85`), delta, "a row goes");
    await live.close();
  });

  test("text sorts by the column's collation, not its bytes", async () => {
    const t = await table(`, tag text collate "C", label text`);
    const text = `select id, tag from ${t} where owner = 5 order by tag desc, id`;
    await sql.query(`update ${t} set tag = 'b' || id where owner = 5`);
    const live = await sql.watch<{ id: number }>(text, [], { key: (r) => r.id });
    await same(live, text, [], () => sql.query(`update ${t} set tag = 'Z' where id = 5`), delta, "upper case sorts before lower in C");
    assert.equal(live.data.at(-1)!.id, 5);
    await same(live, text, [], () => sql.query(`update ${t} set tag = 'é' where id = 5`), delta, "bytes above ASCII");
    assert.equal(live.data[0]!.id, 5);
    await live.close();
  });

  test("a commit of hundreds of rows takes the path, its keys probed as one set, and every row comes back a fresh run's", async () => {
    const t = "delta_bulk";
    const k2 = "delta_bulk_two";
    await sql.query(`drop table if exists ${t}, ${k2}`);
    await sql.query(`create table ${t} (id int primary key, a int not null, b int not null)`);
    await sql.query(`insert into ${t} select g, g % 2, 0 from generate_series(1, 16000) g`);
    await sql.query(`create table ${k2} (a int, b int, v int not null, primary key (a, b))`);
    await sql.query(`insert into ${k2} select g % 7, g, 0 from generate_series(1, 20000) g`);
    await sql.query(`analyze ${t}, ${k2}`);
    const text = `select id, b from ${t} where a = 1 order by id`;
    const live = await sql.watch<{ id: number; b: number }>(text, [], { key: (r) => r.id });
    const unordered = `select id, b from ${t} where a = 1`;
    const bag = await sql.watch<{ id: number; b: number }>(unordered, []);
    const both = { reruns: 0, deltas: 2 };
    const sync = () => Promise.all([live.sync(), bag.sync()]);
    // 8,000 rows held each: an eighth of them, 1,000 keys, before a probe's cost is measured.
    for (const [write, what] of [
      [`update ${t} set b = b + 1 where id <= 1800 and a = 1`, "nine hundred rows change"],
      [`delete from ${t} where id between 3001 and 3800 and a = 1`, "four hundred go"],
      [`insert into ${t} select g, 1, 7 from generate_series(30001, 30500) g`, "five hundred come"],
    ] as const) {
      await costs({ sync }, () => sql.query(write), both, what);
      const fresh = await sql.query<{ id: number; b: number }>(text);
      sameRows(live.data, fresh, text, `${what}: the result is a fresh run's`);
      sameRows(bag.data, fresh, unordered, `${what}: the multiset is a fresh run's`);
    }
    // Every row: the cost rule sends it to a run or probes it, and either way the rows are a run's.
    await sql.query(`update ${t} set b = b + 1 where a = 1`);
    await sync();
    const fresh = await sql.query<{ id: number; b: number }>(text);
    sameRows(live.data, fresh, text, "every row changed: the result is a fresh run's");
    sameRows(bag.data, fresh, unordered, "every row changed: the multiset is a fresh run's");
    assert.equal(live.repairCount + bag.repairCount, 0);
    // A key of two columns has no array to probe a set by: its keys go one at a time, past 64 all the same.
    const text2 = `select a, b, v from ${k2} where a = 3 order by b`;
    const two = await sql.watch<{ a: number; b: number; v: number }>(text2, [], { key: (r) => `${r.a}/${r.b}` });
    await same(two, text2, [], () => sql.query(`update ${k2} set v = v + 1 where a = 3 and b <= 2000`), delta, "two hundred and eighty-six rows of a key of two columns");
    await Promise.all([live.close(), bag.close(), two.close()]);
    await sql.query(`drop table ${t}, ${k2}`);
  });

  test("thousands of rows held: rows crowd one place, a stretch empties, rows cross a window's end, and a joined row finds its rows by its key, each step a fresh run's and every check alike", async () => {
    const t = "delta_held";
    const o = "delta_held_owner";
    await sql.query(`drop table if exists ${t}, ${o}`);
    await sql.query(`create table ${o} (id int primary key, name text not null)`);
    await sql.query(`insert into ${o} select g, 'o' || g from generate_series(0, 49) g`);
    await sql.query(`create table ${t} (id int primary key, owner int not null, k int not null, n int not null default 0)`);
    await sql.query(`create index on ${t} (owner)`);
    await sql.query(`insert into ${t} select g, g % 50, g * 10 from generate_series(1, 3000) g`);
    await sql.query(`analyze ${t}, ${o}`);
    const joined = `select t.id, t.k, t.n, o.name from ${t} t join ${o} o on o.id = t.owner order by t.k, t.id`;
    const page = `select id, k from ${t} order by k, id limit 1000`;
    const live = await sql.watch<{ id: number }>(joined, [], { key: (r) => r.id });
    const window = await sql.watch<{ id: number }>(page, [], { key: (r) => r.id });
    const fresh = async (what: string) => {
      await Promise.all([live.sync(), window.sync()]);
      await sameAsRun(live.data, sql, joined, `${what}: the join is a fresh run's`);
      await sameAsRun(window.data, sql, page, `${what}: the window is a fresh run's`);
    };
    // One commit at a time, each its own turn: a turn of more than 64 changes runs, and a worker can take many commits in one pass.
    const write = async (statement: string) => {
      await sql.query(statement);
      await Promise.all([live.sync(), window.sync()]);
    };
    const start = await server();
    // Rows one at a time into one place, among 3,000: whatever holds that place fills and splits, again and again.
    for (let i = 0; i < 300; i++) await write(`insert into ${t} values (${10000 + i}, ${i % 50}, 15005)`);
    await fresh("three hundred rows into one place");
    // A stretch of 1,500 rows goes, a hundred at a time.
    for (let i = 0; i < 15; i++) await sql.query(`delete from ${t} where id > ${1000 + i * 100} and id <= ${1100 + i * 100}`);
    await fresh("a stretch of rows gone");
    // Rows from past the window's end come to its front, each pushing its last row out.
    for (let i = 0; i < 50; i++) await write(`update ${t} set k = ${-i} where id = ${2900 - i}`);
    await fresh("rows cross the window's end");
    // A joined row's change reaches every row of its key.
    await sql.query(`update ${o} set name = name || '!' where id = 7`);
    await fresh("a joined row changed");
    // Checks hold the rows, as changes left them, against runs: the next change waits for one, however slow the build.
    const unchecked = await server();
    for (let now = unchecked, deadline = Date.now() + 30_000; now.delta_checks === unchecked.delta_checks && Date.now() < deadline; await sleep(100)) now = await server();
    await sql.query(`update ${t} set n = n + 1 where id = 2000`);
    await fresh("after the checks");
    const end = await server();
    assert.ok(end.deltas - start.deltas >= 300, `the changes took the path: ${end.deltas - start.deltas} deltas`);
    assert.ok(end.delta_checks > start.delta_checks, "checks ran");
    assert.equal(end.delta_mismatches, start.delta_mismatches, "no check found a difference");
    assert.equal(live.repairCount + window.repairCount, 0);
    await Promise.all([live.close(), window.close()]);
    await sql.query(`drop table ${t}, ${o}`);
  });

  test("rows keyed by text: keys of one length until a longer one comes, hundreds let go and as many new, each a change on the path and a fresh run's, and a key too long to hold whole", async () => {
    const t = "delta_text_keys";
    await sql.query(`drop table if exists ${t}`);
    await sql.query(`create table ${t} (id text primary key, owner int not null, k int not null) with (autovacuum_enabled = false)`);
    await sql.query(`create index on ${t} (owner)`);
    await sql.query(`insert into ${t} select 'a' || lpad(g::text, 3, '0'), g % 5, g from generate_series(1, 500) g`);
    await sql.query(`analyze ${t}`);
    const text = `select id, k from ${t} where owner < 3 order by k, id`;
    const live = await sql.watch<{ id: string }>(text, [], { key: (r) => r.id });
    const step = (statement: string, what: string) => same(live, text, [], () => sql.query(statement), delta, what);
    await step(`update ${t} set k = -1 where id = 'a250'`, "a row moves among keys of one length");
    await step(`insert into ${t} values ('b12345', 1, 7)`, "a key of another length");
    for (let g = 1; g <= 333; g++) if (g % 5 < 3) await step(`delete from ${t} where id = 'a${String(g).padStart(3, "0")}'`, `a${g} goes`);
    for (let g = 1; g <= 240; g++) await step(`insert into ${t} values ('c${String(g).padStart(3, "0")}', ${g % 3}, ${g})`, `c${g} comes`);
    // The worker holds the rows, as the changes left them, against runs: the next change waits for a check, however slow the build.
    const before = await server();
    for (let now = before, deadline = Date.now() + 30_000; now.delta_checks === before.delta_checks && Date.now() < deadline; await sleep(100)) now = await server();
    await step(`update ${t} set k = k + 1 where id = 'c007'`, "after the checks");
    const end = await server();
    assert.ok(end.delta_checks > before.delta_checks, "checks ran");
    assert.equal(end.delta_mismatches, before.delta_mismatches, "no check found a difference");
    // A key past what a read set holds whole (157 bytes of one column) is held as its digest, and its row takes its changes on the path as any other.
    await step(`insert into ${t} values (repeat('z', 300), 2, 8)`, "a key too long to hold whole");
    await step(`update ${t} set k = 1000 where id in (repeat('z', 300), 'b12345')`, "its row and one of a packed key move");
    await step(`delete from ${t} where id = repeat('z', 300)`, "it goes");
    await live.close();
    await sql.query(`drop table ${t}`);
  });

  /** A URL for `n`, an SQL expression, of about 410 bytes: well past the 157 bytes of one column a read set holds whole. `wide` makes it about 1,000. */
  const href = (n: string | number, wide = false) => `('https://example.com/' || repeat(md5((${n})::text), ${wide ? 30 : 12}) || '/' || (${n}))`;

  test("rows keyed by URLs, too long to hold whole: they move, come, go and change key on the path, a write to a row the query never read reaches nothing, and one to a row it let go probes and finds nothing", async () => {
    const t = "delta_long_keys";
    await sql.query(`create table ${t} (id text primary key, owner int not null, k int not null) with (autovacuum_enabled = false)`);
    await sql.query(`create index on ${t} (owner)`);
    await sql.query(`insert into ${t} select ${href("g")}, g % 40, g from generate_series(1, 2000) g`);
    await sql.query(`analyze ${t}`);
    const text = `select id, k from ${t} where owner < 3 order by k, id`;
    const live = await sql.watch<{ id: string }>(text, [], { key: (r) => r.id });
    assert.equal(live.data.length, 150);
    assert.ok(live.data.every((r) => r.id.length > 400), "every key is past what a read set holds whole");
    const step = (statement: string, what: string, cost = delta) => same(live, text, [], () => sql.query(statement), cost, what);
    await step(`update ${t} set k = -1 where id = ${href(41)}`, "a row moves");
    await step(`insert into ${t} values (${href(2001)}, 1, 5)`, "a row comes");
    await step(`insert into ${t} values (${href(2002, true)}, 2, 6)`, "a row of a key of about 1,000 bytes comes");
    await step(`update ${t} set id = ${href(3001)} where id = ${href(82)}`, "a row's key changes");
    await step(`update ${t} set k = k + 1 where id = ${href(1999)}`, "a row the query never read", { reruns: 0, deltas: 0 });
    await step(`update ${t} set owner = 30 where id = ${href(81)}`, "a row leaves the filter");
    // A read set holds such a key as its digest, which another key the result still holds could share: the digest stays, so a change to the row the result let go still reaches the query, whose probe finds nothing.
    // On the commit ring its key, which the last change named, still reaches the query until a run, but the WHERE passes neither whole version: nothing is probed.
    await step(`update ${t} set k = k + 1 where id = ${href(81)}`, "the row it let go changes", ring ? nothing : delta);
    await step(`delete from ${t} where id in (${href(2001)}, ${href(2002, true)})`, "two rows go");
    await step(`delete from ${t} where owner = 1 and k between 100 and 1000`, "rows go at once");
    await step(`insert into ${t} select ${href("g")}, 1, g from generate_series(100, 1000) g where g % 40 = 1`, "and come back under the same keys");
    // The worker holds the rows, as the changes left them, against runs: the next change waits for a check, however slow the build.
    const before = await server();
    for (let now = before, deadline = Date.now() + 30_000; now.delta_checks === before.delta_checks && Date.now() < deadline; await sleep(100)) now = await server();
    await step(`update ${t} set k = k + 1 where id = ${href(1)}`, "after the checks");
    const end = await server();
    assert.ok(end.delta_checks > before.delta_checks, "checks ran");
    assert.equal(end.delta_mismatches, before.delta_mismatches, "no check found a difference");
    await live.close();
    // Keys all of one length are held as their bytes alone, until one too long to hold whole comes.
    const m = "delta_long_mixed";
    await sql.query(`create table ${m} (id text primary key, k int not null) with (autovacuum_enabled = false)`);
    await sql.query(`insert into ${m} select lpad(g::text, 4, '0'), g from generate_series(1, 2000) g`);
    await sql.query(`create index on ${m} (k)`);
    await sql.query(`analyze ${m}`);
    const mixed = `select id, k from ${m} where k < 100 order by k desc, id`;
    const held = await sql.watch<{ id: string }>(mixed, [], { key: (r) => r.id });
    const put = (statement: string, what: string) => same(held, mixed, [], () => sql.query(statement), delta, what);
    await put(`update ${m} set k = k + 1 where id = '0007'`, "a key of one length");
    await put(`insert into ${m} values (${href(1)}, 50)`, "a key too long to hold whole among them");
    await put(`update ${m} set k = 98 where id = ${href(1)}`, "its row moves");
    await put(`update ${m} set k = 3 where id = '0090'`, "and one of the others");
    await put(`delete from ${m} where id = ${href(1)}`, "it goes");
    await held.close();
  });

  test("a window partitioned by a URL, and a partitioned table keyed by one: a row changes, moves between partitions, comes and goes on the path", async () => {
    const w = "delta_long_window";
    await sql.query(`create table ${w} (id int primary key, owner int not null, site text not null, n int not null default 0) with (autovacuum_enabled = false)`);
    await sql.query(`create index on ${w} (owner)`);
    await sql.query(`create index on ${w} (site)`);
    await sql.query(`insert into ${w} select g, g % 40, ${href("g % 40")}, g % 13 from generate_series(1, 2000) g`);
    await sql.query(`analyze ${w}`);
    // Each partition's probe is the statement with `site = $1`; the WHERE reads 12 partitions of 50 rows.
    for (const text of [
      `select id, site, n, row_number() over (partition by site order by n desc, id) as rn from ${w} where owner < 12 order by site, rn`,
      `select id, sum(n) over (partition by site) as total from ${w} where owner < 12 order by total desc, id`,
    ]) {
      const live = await sql.watch(text, []);
      try {
        const step = (statement: string, what: string, cost = delta) => same(live, text, [], () => sql.query(statement), cost, `${what}: ${text}`);
        await step(`insert into ${w} values (3001, 1, ${href(1)}, 10)`, "a row comes into a partition");
        // The log gives an update's new row alone: which partition the row was in, the worker remembers from right after the first run, a map this table's 2,000 rows make cheaply.
        await step(`update ${w} set owner = 2, site = ${href(2)}, n = 20 where id = 3001`, "the first move");
        await step(`update ${w} set owner = 3, site = ${href(3)} where id = 3001`, "a move");
        await step(`update ${w} set n = n + 1 where id in (1, 3001)`, "in place, in two partitions");
        await step(`update ${w} set n = n + 1 where id = 20`, "a row beyond its WHERE", { reruns: 0, deltas: 0 });
        await step(`delete from ${w} where id = 3001`, "a row goes");
      } finally {
        await live.close();
      }
    }
    await sql.query("create table delta_long_pt (tenant int not null, url text not null, title text, primary key (tenant, url)) partition by list (tenant)");
    for (const n of [1, 2, 3]) await sql.query(`create table delta_long_pt_${n} partition of delta_long_pt for values in (${n}) with (autovacuum_enabled = false)`);
    await sql.query(`insert into delta_long_pt select g % 3 + 1, ${href("g")}, 't' || g from generate_series(1, 600) g`);
    await sql.query("create index on delta_long_pt (title)");
    await sql.query("analyze delta_long_pt");
    const text = "select tenant, url, title from delta_long_pt where title like 'x%' order by url, tenant";
    const live = await sql.watch(text, []);
    const step = (statement: string, what: string) => same(live, text, [], () => sql.query(statement), delta, what);
    await step(`update delta_long_pt set title = 'x1' where url = ${href(3)}`, "a row enters, in its partition");
    await step(`update delta_long_pt set tenant = 2 where url = ${href(3)}`, "it moves to another partition");
    await step(`insert into delta_long_pt values (3, ${href(601)}, 'x2')`, "a new row in a third");
    await step(`update delta_long_pt set title = 'x3' where url = ${href(601)}`, "it changes");
    await step(`delete from delta_long_pt where url = ${href(601)}`, "it goes");
    await live.close();
  });

  test("URLs too long to hold whole as a join's partner, a sublink's equality and a UNION's values: each change probes them, and a write nobody read reaches nothing", async () => {
    // A nested loop: the sites a run reads are the ones its pages probed, by key.
    await sql.query("create table delta_long_site (url text primary key, name text) with (autovacuum_enabled = false)");
    await sql.query("create table delta_long_page (id int primary key, owner int not null, site text) with (autovacuum_enabled = false)");
    await sql.query("create index on delta_long_page (owner)");
    await sql.query(`insert into delta_long_site select ${href("g")}, 'site' || g from generate_series(1, 2000) g`);
    await sql.query(`insert into delta_long_page select g, g % 3, ${href(1)} from generate_series(1, 300) g`);
    await sql.query("analyze delta_long_site, delta_long_page");
    const join = "select p.id, s.name from delta_long_page p join delta_long_site s on s.url = p.site where p.owner = 1 order by p.id";
    const joined = await sql.as({ settings: { enable_hashjoin: "off", enable_mergejoin: "off", enable_seqscan: "off" } }).watch<{ id: number }>(join, [], { key: (r) => r.id });
    const step = (statement: string, what: string, cost = delta) => same(joined, join, [], () => sql.query(statement), cost, what);
    await step(`update delta_long_page set site = ${href(2)} where id = 1`, "a page, to another site");
    await step(`update delta_long_page set site = ${href(3)} where id = 4`, "to a site no run read");
    await step(`update delta_long_site set name = 'drei' where url = ${href(3)}`, "that site changed (secondary probe)");
    await step(`update delta_long_site set name = 'zwei' where url = ${href(2)}`, "a site its run read, changed (secondary probe)");
    await step(`update delta_long_site set name = 'far' where url = ${href(1500)}`, "a site nobody read", nothing);
    await step(`delete from delta_long_site where url = ${href(3)}`, "a site gone (secondary probe)");
    await step(`update delta_long_page set site = ${href(9999)} where id = 7`, "to no site");
    await joined.close();

    // A sublink read whole, by a hash: the worker maps each of its rows to the value its equality reads. Each probe reads the sublink's table again and its value's range, which a URL makes long, and what probes add to a read set between runs is at most what the last run read: 1,500 rows of one owner hold room for these.
    await sql.query("create table delta_long_items (id int primary key, owner int not null, site text) with (autovacuum_enabled = false)");
    await sql.query("create index on delta_long_items (owner)");
    await sql.query("create index on delta_long_items (site)");
    await sql.query("create table delta_long_notes (id int primary key, site text, v int not null) with (autovacuum_enabled = false)");
    await sql.query("create index on delta_long_notes (site)");
    await sql.query(`insert into delta_long_items select x, x % 4, ${href("x % 300")} from generate_series(1, 6000) x`);
    await sql.query(`insert into delta_long_notes select x, ${href("x % 10")}, x from generate_series(1, 40) x`);
    await sql.query("analyze delta_long_items, delta_long_notes");
    const exists = "select id, site from delta_long_items i where owner = 1 and exists (select 1 from delta_long_notes n where n.site = i.site and n.v > 30) order by id";
    const sub = await sql.as({ settings: { enable_nestloop: "off", enable_mergejoin: "off" } }).watch<Record<string, unknown>>(exists, []);
    const note = (statement: string, what: string, cost = delta) => same(sub, exists, [], () => sql.query(statement), cost, what);
    await note("update delta_long_notes set v = 60 where id = 5", "the first update: the map, made right after the first run, says its old values");
    await note("update delta_long_notes set v = 1 where id = 35", "an update out of the sublink's WHERE");
    await note(`update delta_long_notes set site = ${href(3)} where id = 31`, "a row moved to another value");
    await note("delete from delta_long_notes where id = 33", "a deletion");
    await note(`insert into delta_long_notes values (1001, ${href(7)}, 99)`, "an insertion, which the map takes in");
    await note(`update delta_long_notes set site = ${href(1)} where id = 1001`, "the inserted row moved");
    await note("update delta_long_notes set site = null where id = 39", "a value to null");
    await sub.close();

    // A UNION's rows are keyed by their values.
    await sql.query("create table delta_long_un_a (id int primary key, url text not null, v int not null) with (autovacuum_enabled = false)");
    await sql.query("create table delta_long_un_b (url text primary key, active bool not null) with (autovacuum_enabled = false)");
    // Keyed by id, its targets url and h: the log of an update or a deletion says neither.
    await sql.query("create table delta_long_un_c (id int primary key, url text, h int not null) with (autovacuum_enabled = false)");
    await sql.query(`insert into delta_long_un_a select x, ${href("x % 4")}, x from generate_series(1, 4000) x`);
    await sql.query("create index on delta_long_un_a (url, v)");
    await sql.query(`insert into delta_long_un_b select ${href("x")}, x % 2 = 0 from generate_series(0, 9) x`);
    await sql.query(`insert into delta_long_un_c select x, ${href("x % 5")}, x from generate_series(1, 30) x`);
    await sql.query("analyze delta_long_un_a, delta_long_un_b, delta_long_un_c");
    const watching = async (text: string, steps: (step: (write: () => PromiseLike<unknown>, cost: { reruns: number; deltas: number }, what: string) => Promise<void>) => Promise<void>) => {
      const live = await sql.watch<Record<string, unknown>>(text, []);
      await sameAsRun(live.data, sql, text);
      await steps(async (write, cost, what) => {
        await costs(live, write, cost, `${what}: what it cost`);
        await sameAsRun(live.data, sql, text, `${what}: the result is a fresh run's set`);
        assert.equal(live.repairCount, 0, `${what}: no repair`);
      });
      await live.close();
    };
    // The first arm's values are the URLs of 0 to 3 where v > 30; the second's those of the even numbers 0 to 8.
    await watching("select url from delta_long_un_a where v > 30 union select url from delta_long_un_b where active", async (step) => {
      await step(() => sql.query(`insert into delta_long_un_a values (10001, ${href(7)}, 50)`), delta, "a row only the first arm has");
      await step(() => sql.query("update delta_long_un_a set v = 0 where id = 10001"), delta, "the first arm's update logs no old value, which its rows' values remembered from the first run say");
      await step(() => sql.query("update delta_long_un_a set v = 60 where id = 10001"), delta, "and the same row back, by what is remembered");
      await step(() => sql.query(`update delta_long_un_b set active = false where url = ${href(2)}`), delta, "a value the first arm still has stays");
      await step(() => sql.query(`update delta_long_un_b set active = false where url = ${href(8)}`), delta, "a value only the second arm had goes");
      await step(() => sql.query(`delete from delta_long_un_b where url = ${href(4)}`), delta, "a deletion from the second arm");
      await step(() => sql.query(`update delta_long_un_b set url = ${href(12)} where url = ${href(6)}`), delta, "a second arm's value changed, its key with it");
      await step(() => sql.query("delete from delta_long_un_a where id = 34"), delta, "a first arm's row deleted, its value still another row's");
      await step(() => sql.query("delete from delta_long_un_a where id = 10001"), delta, "the only row of its value deleted");
    });
    // Two columns, the second arm's neither its key: the worker maps each of its rows to its values.
    await watching("select url, v from delta_long_un_a where v > 3990 union select url, h from delta_long_un_c where h < 20", async (step) => {
      await step(() => sql.query(`insert into delta_long_un_c values (101, ${href(3)}, 3995)`), nothing, "a row the second arm's WHERE leaves out reaches nothing");
      await step(() => sql.query(`insert into delta_long_un_c values (102, ${href(3)}, 5)`), delta, "a row of its own");
      await step(() => sql.query("update delta_long_un_c set h = 18 where id = 1"), delta, "an update that logs neither value, which the map read at the first run says");
      await step(() => sql.query("update delta_long_un_c set h = 19 where id = 1"), delta, "the same row again");
      await step(() => sql.query(`update delta_long_un_c set url = ${href(4)}, h = 2 where id = 2`), delta, "a row moved to another value");
      await step(() => sql.query("delete from delta_long_un_c where id = 3"), delta, "a deletion, by the map");
    });
  });

  test("queries joined to one shared table, each probing a partner no run read: a write to a partner reaches only the queries that read it", async () => {
    // Room on every page, so that a rename stays on its page and adds no index entry: only what a query read of that row hears it.
    await sql.query("create table delta_fan_author (id int primary key, name text not null) with (fillfactor = 50, autovacuum_enabled = false)");
    await sql.query("create table delta_fan_message (id int primary key, room int not null, author int not null) with (autovacuum_enabled = false)");
    await sql.query("create index on delta_fan_message (room)");
    await sql.query("insert into delta_fan_author select g, 'a' || g from generate_series(1, 4000) g");
    await sql.query("insert into delta_fan_message select g, g % 6, g from generate_series(1, 60) g");
    await sql.query("analyze delta_fan_author, delta_fan_message");
    // A nested loop: each room's run reads its own messages' authors by key.
    const scan = sql.as({ settings: { enable_hashjoin: "off", enable_mergejoin: "off" } });
    const text = "select m.id, a.name from delta_fan_message m join delta_fan_author a on a.id = m.author where m.room = $1 order by m.id";
    const lives = await Promise.all([0, 1, 2, 3, 4, 5].map((room) => scan.watch<{ id: number; name: string }>(text, [room], { key: (r) => r.id })));
    const all = { sync: () => Promise.all(lives.map((l) => l.sync())) };
    const step = async (statement: string, cost: { reruns: number; deltas: number }, what: string) => {
      await costs(all, () => sql.query(statement), cost, `${what}: what it cost`);
      for (const [room, live] of lives.entries()) await sameAsRun(live.data, scan, text, [room], `${what}: room ${room}'s result is a fresh run's`);
    };
    // Messages 1 to 6, one in each room, move to authors 3001 to 3006, which no run read: each room's probe reads its own.
    await step("update delta_fan_message set author = 3000 + id where id <= 6", { reruns: 0, deltas: 6 }, "a message in each room, to an author no run read");
    await step("update delta_fan_author set name = 'renamed' where id = 3001", delta, "the author room 1's probe read, renamed");
    await step("update delta_fan_author set name = 'renamed' where id = 9", delta, "an author room 3's run read, renamed");
    await step("update delta_fan_author set name = 'far' where id = 3500", nothing, "an author nobody read");
    await Promise.all(lives.map((l) => l.close()));
  });

  test("a table with no key whose rows hold URLs: each row, too long to hold whole, is its own key, its copies come and go on the path, and a write to a row the query never read reaches nothing", async () => {
    await sql.query("create table delta_long_nk (g int not null, v int, note text) with (autovacuum_enabled = false)");
    await sql.query("alter table delta_long_nk replica identity full");
    await sql.query(`insert into delta_long_nk select x % 400, x % 7, ${href("x % 3")} from generate_series(1, 4000) x`);
    await sql.query(`insert into delta_long_nk select 5, 1, ${href("'copy'")} from generate_series(1, 3)`);
    await sql.query("create index on delta_long_nk (g)");
    await sql.query("analyze delta_long_nk");
    const text = "select g, v, note from delta_long_nk where g < 40";
    const live = await sql.watch<Record<string, unknown>>(text, []);
    const step = async (write: string, cost: { reruns: number; deltas: number }, what: string) => {
      await costs(live, () => sql.query(write), cost, `${what}: what it cost`);
      await sameAsRun(live.data, sql, text, `${what}: the rows are a fresh run's, as many times each`);
      assert.equal(live.repairCount, 0, `${what}: no repair`);
    };
    const one = (where: string) => `ctid = (select min(ctid) from delta_long_nk where ${where})`;
    await step(`insert into delta_long_nk values (5, 1, ${href("'copy'")})`, delta, "one more copy");
    await step(`update delta_long_nk set note = ${href("'changed'")} where ${one(`note = ${href("'copy'")}`)}`, delta, "one of the copies changed");
    await step(`delete from delta_long_nk where ${one(`note = ${href("'copy'")}`)}`, delta, "one of the copies deleted");
    await step(`delete from delta_long_nk where note in (${href("'copy'")}, ${href("'changed'")})`, delta, "every copy deleted");
    await step(`update delta_long_nk set g = 7 where ${one("g = 3")}`, delta, "another row moves");
    await step(`update delta_long_nk set v = v + 1 where ${one("g = 300")}`, { reruns: 0, deltas: 0 }, "a row the query never read");
    await live.close();
  });

  test("a transaction's changes to a query's rows are one state, in commit order", async () => {
    const t = await table();
    const text = `select id, title, n from ${t} where owner = 11 order by id`;
    const live = await sql.watch<{ id: number; title: string }>(text, [], { key: (r) => r.id });
    const reader = new Reader(live);
    await reader.next();
    await live.sync();
    const a = await server();
    let txid = "";
    await sql.transaction(async (tx) => {
      [{ txid }] = (await tx.query<{ txid: string }>("select pg_current_xact_id()::text as txid")) as [{ txid: string }];
      await tx.query(`insert into ${t} (id, owner, title) values (300000, 11, 'one')`);
      await tx.query(`update ${t} set title = 'two' where id = 300000`);
      await tx.query("savepoint s");
      await tx.query(`update ${t} set title = 'rolled back' where id = 300000`);
      await tx.query(`delete from ${t} where id = 11`);
      await tx.query("rollback to savepoint s");
      await tx.query(`update ${t} set title = 'three' where id = 300000`);
      await tx.query(`delete from ${t} where id = 51`);
    });
    await live.awaitTxId(txid);
    await live.sync();
    const batches = reader.drain();
    assert.equal(batches.length, 1, "one delivery for one transaction");
    assert.deepEqual(batches[0]!.txids, [txid]);
    assert.equal(live.data.at(-1)!.title, "three");
    await sameAsRun(live.data, sql, text);
    const b = await server();
    // The breaker weighs CPU time, so a loaded machine can send a change of several rows to a run.
    if (b.delta_revalidations === a.delta_revalidations && b.delta_breaks === a.delta_breaks) assert.deepEqual([b.reruns - a.reruns, b.deltas - a.deltas], [0, 1]);
    // A rolled-back transaction reaches nothing at all.
    await costs(live, () => sql.transaction(async (tx) => {
      await tx.query(`update ${t} set title = 'no' where id = 91`);
      throw new Error("rolled back");
    }).catch(() => {}), { reruns: 0, deltas: 0 }, "a rollback");
    await live.close();
  });

  test("a deferrable key can repeat within a transaction, and a probe reads it where it names one row", async () => {
    for (const [name, order, immediate] of [["delta_defer", "x, id", false], ["delta_defer2", "id desc", false], ["delta_immediate", "x, id", true]] as const) {
      // Before Postgres 18 the relation cache names no deferrable primary key, so REPLICA IDENTITY FULL keys such a table's rows as a table with no key's: by every column.
      const way = delta;
      await sql.query(`create table ${name} (id int primary key ${immediate ? "" : "deferrable initially immediate"}, x int, owner int) with (autovacuum_enabled = false)`);
      await sql.query(`alter table ${name} replica identity full`);
      await sql.query(`create index on ${name} (owner)`);
      await sql.query(`insert into ${name} select g, g, g % 40 from generate_series(1, 2000) g`);
      await sql.query(`analyze ${name}`);
      const text = `select id, x from ${name} where owner = 1 order by ${order}`;
      const live = await sql.watch<{ id: number }>(text, [], { key: (r) => r.id });
      await same(live, text, [], () => sql.query(`update ${name} set x = x where id = 1`), way, "a change");
      if (immediate) await live.close();
      if (immediate) continue;
      // A probe reads each key at a snapshot, where a key names one row whatever happened within the statement.
      await same(live, text, [], () => sql.query(`update ${name} set id = case id when 1 then 41 when 41 then 1 end where id in (1, 41)`), way, "two rows swap their keys in one statement");
      await same(live, text, [], () => sql.transaction(async (tx) => {
        await tx.query("set constraints all deferred");
        await tx.query(`update ${name} set id = 41 where x = 1`);
        await tx.query(`update ${name} set id = 1 where x = 41`);
      }), way, "and across a transaction");
      await live.close();
    }
  });

  test("a transaction too big to apply reruns the query, and the result is still one state", async () => {
    const t = await table();
    const text = `select id, title, n from ${t} where owner = 12 order by id`;
    const live = await sql.watch<{ id: number }>(text, [], { key: (r) => r.id });
    await sql.query(`insert into ${t} (id, owner) select g, 12 from generate_series(400000, 400100) g`);
    await live.sync();
    await sameAsRun(live.data, sql, text);
    await same(live, text, [], () => sql.query(`update ${t} set n = n + 1 where owner = 12`), rerun, "every row of the query");
    await same(live, text, [], () => sql.query(`update ${t} set n = n + 1 where id = 12`), delta, "back on the path");
    await live.close();
  });

  test("a value TOAST keeps out of the change is read by the probe", async () => {
    const t = await table(", body text");
    await sql.query(`alter table ${t} alter body set storage external`);
    const big = `repeat('x', 20000)`;
    await sql.query(`update ${t} set body = ${big} where owner = 13`);
    const reads = `select id, body, n from ${t} where owner = 13 order by id`;
    const skips = `select id, n from ${t} where owner = 13 order by id`;
    const reading = await sql.watch<{ id: number; body: string }>(reads, [], { key: (r) => r.id });
    const skipping = await sql.watch<{ id: number }>(skips, [], { key: (r) => r.id });
    assert.ok(reading.data[0]!.body.length === 20000);
    const id = reading.data[0]!.id;
    const check = async (write: string, what: string, cost: { reruns: number; deltas: number }) => {
      await costs({ sync: async () => { await reading.sync(); await skipping.sync(); } }, () => sql.query(write), cost, what);
      await sameAsRun(reading.data, sql, reads, what);
      await sameAsRun(skipping.data, sql, skips, what);
      assert.equal(reading.repairCount + skipping.repairCount, 0);
    };
    await check(`update ${t} set n = n + 1 where id = ${id}`, "the TOASTed value not in the change", { reruns: 0, deltas: 2 });
    await check(`update ${t} set body = repeat('y', 30000) where id = ${id}`, "a new TOASTed value, whole in the change", { reruns: 0, deltas: 2 });
    assert.equal(reading.data[0]!.body[0], "y");
    await check(`insert into ${t} (id, owner, body) values (500000, 13, repeat('z', 30000))`, "a new row's TOASTed value", { reruns: 0, deltas: 2 });
    assert.equal(reading.data.at(-1)!.body.length, 30000);
    await reading.close();
    await skipping.close();
  });

  test("a value decoding put together from its TOAST chunks leaves nothing behind in the worker", async () => {
    const t = "delta_flat";
    await sql.query(`create table ${t} (id int primary key, big text)`);
    await sql.query(`alter table ${t} alter big set storage external`);
    await sql.query(`insert into ${t} select g, repeat('a', 8000) from generate_series(1, 50) g`);
    const live = await sql.watch<{ id: number }>(`select id from ${t} where id > 0 order by id`, [], { key: (r) => r.id });
    await sleep(1100); // the worker's next count of its memory
    const before = await server();
    // One row a commit, each applied before the next: the path takes a turn's changes only up to a bound, and commits that pile up while a loaded worker is behind go to a run, which holds no change at all.
    const writes = 600;
    for (let i = 0; i < writes; i++) {
      await sql.query(`update ${t} set big = repeat('b', 8000 + $1::int4) where id = $2::int4`, [i, 1 + (i % 50)]);
      await live.sync();
    }
    await sleep(1100);
    const after = await server();
    // A run in a turn's place leaves its changes too; most must have been applied for the memory to say anything.
    assert.ok(after.deltas - before.deltas >= writes / 2, `${after.deltas - before.deltas} of ${writes} writes were applied as changes, ${after.reruns - before.reruns} ran`);
    // 600 values of 8 kB: 4.8 MB, were each left behind.
    assert.ok(after.memory - before.memory < 2 * 1024 * 1024, `the worker grew by ${after.memory - before.memory} bytes`);
    await live.close();
  });

  test("text comes through the type's output function, under the query's own settings", async () => {
    const t = await table(", at timestamptz, d date, v interval, r regclass");
    await sql.query(`update ${t} set at = '2026-01-02 03:04:05+00', d = '2026-01-02', v = '1 day', r = '${t}'::regclass where owner = 14`);
    await sql.query(`create schema if not exists delta_other`);
    const channel = String(2_000_000 + Math.floor(Math.random() * 1_000_000));
    const text = `select id, at, d, v, r from public.${t} where owner = 14 order by id`;
    const settings = ["TimeZone", "Asia/Tokyo", "DateStyle", "German", "IntervalStyle", "sql_standard", "search_path", "delta_other"];
    const [{ id, epoch }] = (await sql.query<{ id: string; epoch: string }>("select id::text, epoch::text from kyber.subscribe($1, $2, null, $3)", [channel, text, settings])) as [{ id: string; epoch: string }];
    let after = "0";
    const next = async () => {
      for (let i = 0; i < 50; i++) {
        const rows = await sql.query<{ seq: string; sub: string; body: string }>("select seq::text, sub::text, body from kyber.next($1, $2, 200, $3)", [channel, after, epoch]);
        if (rows.length) after = rows.at(-1)!.seq;
        const mine = rows.find((r) => r.sub === id);
        if (mine) return JSON.parse(mine.body) as { rows?: (string | null)[][]; edits?: unknown[]; digest: string; n: number };
      }
      throw new Error("no body arrived");
    };
    try {
      const first = await next();
      assert.equal(first.n, 1);
      const a = await server();
      assert.deepEqual(first.rows![0]!.slice(1), ["02.01.2026 12:04:05 JST", "02.01.2026", "1 0:00:00", `public.${t}`]);
      await sql.query(`update ${t} set at = '2026-06-07 08:09:10+00', d = '2026-06-07', v = '2 days' where id = ${first.rows![0]![0]}`);
      const second = await next();
      const b = await server();
      // A run stands for a delta only after an invalidation, and the body it writes says "r" and "a" alike only by chance: taken up below by content.
      if (b.delta_revalidations === a.delta_revalidations) assert.deepEqual([b.reruns - a.reruns, b.deltas - a.deltas], [0, 1], "by a delta, not a rerun");
      assert.equal(second.n, 2);
      const added = (second.edits as [string, number, (string | null)[]][]).find((e) => e[0] === "a")!;
      assert.deepEqual(added.slice(1), [0, [first.rows![0]![0], "07.06.2026 17:09:10 JST", "07.06.2026", "2 0:00:00", `public.${t}`]]);
      // The digest is the client's, row for row: the worker's XOR, first and last all move with the edit.
      const rows = [...first.rows!];
      rows[0] = added[2];
      assert.equal(second.digest, Digest.of(rows).of(rows));
    } finally {
      await sql.query("select kyber.unsubscribe($1)", [id]);
    }
  });

  test("permissions: a table's revoked, and a role's membership revoked", async () => {
    const t = await table();
    await sql.query(`grant usage on schema public to kyber_delta_reader`);
    await sql.query(`grant select on ${t} to kyber_delta_reader`);
    const text = `select id, title from ${t} where owner = 15 order by id`;
    const live = await sql.as({ role: "kyber_delta_reader" }).watch<{ id: number }>(text, [], { key: (r) => r.id });
    const reader = new Reader(live);
    await reader.next();
    await same(live, text, [], () => sql.query(`update ${t} set title = 'seen' where id = 15`), delta, "while granted");
    await sql.query(`revoke select on ${t} from kyber_delta_reader`);
    await assert.rejects(async () => {
      await reader.next(3000);
      await reader.next(3000);
    }, (e) => e instanceof LiveError && /permission denied/.test(e.message));

    // Through a role: no relation's cache is invalidated, so the next change finds out.
    await sql.query(`grant select on ${t} to kyber_delta_member`);
    await sql.query(`grant kyber_delta_member to kyber_delta_reader`);
    const viaRole = await sql.as({ role: "kyber_delta_reader" }).watch<{ id: number }>(text, [], { key: (r) => r.id });
    const readerB = new Reader(viaRole);
    await readerB.next();
    await costs(viaRole, () => sql.query(`update ${t} set title = 'seen again' where id = 15`), delta, "while a member");
    await sql.query(`revoke kyber_delta_member from kyber_delta_reader`);
    await sql.query(`update ${t} set title = 'not to be seen' where id = 15`);
    await assert.rejects(async () => {
      for (;;) {
        const b = await readerB.next(3000);
        assert.ok(!JSON.stringify(b.value).includes("not to be seen"), "a delta served a row after the grant went");
      }
    }, (e) => e instanceof LiveError && /permission denied/.test(e.message));
  });

  test("row-level security enabled on a watched table: the probe runs under the policy", async () => {
    const t = await table();
    await sql.query(`grant usage on schema public to kyber_delta_reader`);
    await sql.query(`grant select on ${t} to kyber_delta_reader`);
    const text = `select id, title from ${t} where owner = 16 order by id`;
    const live = await sql.as({ role: "kyber_delta_reader" }).watch<{ id: number }>(text, [], { key: (r) => r.id });
    await costs(live, () => sql.query(`update ${t} set title = 'a' where id = 16`), delta, "before the policy");
    const ids = live.data.map((r) => r.id);
    await sql.query(`create policy only_16 on ${t} using (id = 16)`);
    await sql.query(`alter table ${t} enable row level security`);
    await live.sync();
    assert.deepEqual(live.data.map((r) => r.id), [16], "the policy filters it");
    assert.ok(ids.length > 1);
    await costs(live, () => sql.query(`update ${t} set title = 'b' where id = 16`), delta, "after the policy");
    assert.deepEqual(live.data.map((r) => r.id), [16]);
    await costs(live, () => sql.query(`update ${t} set title = 'c' where id = 56`), { reruns: 0, deltas: 0 }, "a row the policy keeps out reaches nothing");
    assert.deepEqual(live.data.map((r) => r.id), [16]);
    await live.close();
  });

  test("DDL: a column dropped, added, retyped or renamed, and the replica identity changed", async () => {
    const t = await table(", extra text");
    const text = `select * from ${t} where owner = 17 order by id`;
    const live = await sql.watch<Record<string, unknown>>(text, [], { key: (r) => r.id });
    // After every row changes: the driver keeps what it decoded of a row whose text did not change, under a column retyped or renamed.
    const after = async (what: string, ddl: string) => {
      await sql.query(ddl);
      await live.sync();
      await sql.query(`update ${t} set n = n + 1 where owner = 17`);
      await live.sync();
      await sameAsRun(live.data, sql, text, `${what}, then a write`);
      await costs(live, () => sql.query(`update ${t} set n = n + 1 where id = 17`), delta, `${what}: on the path again`);
      await sameAsRun(live.data, sql, text, `${what}, and another`);
    };
    await after("a column added", `alter table ${t} add column added int default 7`);
    assert.equal(live.data[0]!.added, 7);
    await after("a column dropped", `alter table ${t} drop column extra`);
    assert.ok(!("extra" in live.data[0]!));
    await after("a column retyped", `alter table ${t} alter column n type bigint`);
    await after("a column renamed", `alter table ${t} rename column title to named`);
    assert.ok("named" in live.data[0]!);
    assert.equal(live.repairCount, 0);
    // No key left: the query reruns from then on, a change's old tuple saying nothing.
    await sql.query(`alter table ${t} replica identity nothing`);
    await live.sync();
    await costs(live, () => sql.query(`update ${t} set n = n + 1 where id = 17`), rerun, "no key left");
    await sameAsRun(live.data, sql, text);
    await live.close();
  });

  test("a commit that alters the table right after a write: the write is applied as of its own columns", async () => {
    const t = await table();
    const text = `select id, title, n from ${t} where owner = 18 order by id`;
    const live = await sql.watch<{ id: number; n: number | string }>(text, [], { key: (r) => r.id });
    // Both are in the WAL before the worker can read either: the tuple is of the old shape, the catalog of the new.
    await Promise.all([sql.query(`update ${t} set n = 41 where id = 18`), sql.query(`alter table ${t} alter column title type varchar(100)`)]);
    await sql.query(`update ${t} set n = 42 where id = 18`);
    await live.sync();
    await sameAsRun(live.data, sql, text);
    await live.close();
  });

  test("another table's cache invalidation costs these statements nothing: the plan cache holds their plan, and its analysis, as it was", async () => {
    const t = await table();
    const text = `select id, title, n from ${t} where owner = $1 order by id`;
    const lives = await Promise.all([28, 29, 30, 31].map((o) => sql.watch<{ id: number }>(text, [o], { key: (r) => r.id })));
    await Promise.all(lives.map((l) => l.sync()));
    // Another table's DDL reaches none of them, and moves the worker's count of invalidations.
    await sql.query(`create table ${t}_other (a int)`);
    await sql.query(`alter table ${t}_other add column b int`);
    // Decoded before the update is written, as by a worker that keeps up: a change decoded in the same pass as a catalog change runs, since decoding and running must not share caches then, and a loaded worker can decode the two together. The caches it empties after the DDL still have the plan cache analyze these statements again at the update.
    await Promise.all(lives.map((l) => l.sync()));
    const a = await server();
    await sql.query(`update ${t} set n = n + 1 where owner in (28, 29, 30, 31) and id < 100`);
    await Promise.all(lives.map((l) => l.sync()));
    const b = await server();
    assert.deepEqual([b.reruns - a.reruns, b.deltas - a.deltas], [0, 4]);
    for (const [i, o] of [28, 29, 30, 31].entries()) await sameAsRun(lives[i]!.data, sql, text, [o]);
    await Promise.all(lives.map((l) => l.close()));
  });

  test("a setting a reload changes, which the classification had folded, classifies it anew", async () => {
    const t = await table();
    await sql.query(`update ${t} set title = 'x' where owner = 35`);
    const text = `select id, title from ${t} where owner = 35 and title = any('{a,NULL}'::text[]) order by id`;
    const live = await sql.watch<{ id: number; title: string }>(text, [], { key: (r) => r.id });
    await same(live, text, [], () => sql.query(`update ${t} set title = 'a' where id = 35`), delta, "before");
    const fresh = new Postgres(db, { max: 1 });
    try {
      await admin.query("alter system set array_nulls = off");
      await admin.query("select pg_reload_conf()");
      // The sweep a reload causes is a run: it has happened once the worker has gotten past a position after it.
      const a = await server();
      const deadline = Date.now() + 5000;
      while ((await server()).reruns === a.reruns && Date.now() < deadline) await sleep(20);
      await live.sync();
      await costs(live, () => sql.query(`update ${t} set title = 'NULL' where id = 75`), delta, "after, by the new classification");
      // A connection of after the reload parses the literal as the worker now does.
      assert.deepEqual(live.data.map((r) => r.id), [35, 75], "'NULL' is an element now");
      await sameAsRun(live.data, fresh, text);
    } finally {
      await admin.query("alter system reset array_nulls");
      await admin.query("select pg_reload_conf()");
      await fresh.end();
    }
    await live.close();
  });

  test("TRUNCATE, and kyber.max_result_rows, go through a rerun", async () => {
    const t = await table();
    const text = `select id from ${t} where owner = 19 order by id`;
    const live = await sql.watch<{ id: number }>(text, [], { key: (r) => r.id });
    await costs(live, () => sql.query(`truncate ${t}`), rerun, "TRUNCATE");
    assert.deepEqual(live.data, []);
    await live.close();

    const capped = new Postgres(db, { max: 2, connection: { "kyber.max_result_rows": "3" } as never });
    try {
      await sql.query(`insert into ${t} (id, owner) values (1, 20), (2, 20), (3, 20)`);
      const small = await capped.watch<{ id: number }>(`select id from ${t} where owner = 20 order by id`, [], { key: (r) => r.id });
      const reader = new Reader(small);
      await reader.next();
      await small.sync();
      assert.equal(small.data.length, 3);
      await sql.query(`insert into ${t} (id, owner) values (4, 20)`);
      await assert.rejects(reader.next(3000), (e) => e instanceof LiveError && /max_result_rows/.test(e.message));
    } finally {
      await capped.end();
    }
  });

  test("sync, awaitTxId and a subscription that joins, among deltas", async () => {
    const t = await table();
    const text = `select id, title, n from ${t} where owner = 21 order by id`;
    const live = await sql.watch<{ id: number; n: number }>(text, [], { key: (r) => r.id });
    const [{ x }] = (await sql.query<{ x: string }>(`update ${t} set n = 1 where id = 21 returning pg_current_xact_id()::text as x`)) as [{ x: string }];
    await live.awaitTxId(x);
    assert.equal(live.data.find((r) => r.id === 21)!.n, 1, "awaitTxId resolves with the commit in the result");
    // A write that changes nothing reaches the query, and still names its commit.
    const [{ y }] = (await sql.query<{ y: string }>(`update ${t} set n = n where id = 21 returning pg_current_xact_id()::text as y`)) as [{ y: string }];
    await live.awaitTxId(y);
    // Writes while another subscription joins: the join runs the query, and neither loses a commit.
    let stop = false;
    let n = 1;
    const writing = (async () => {
      while (!stop) {
        await sql.query(`update ${t} set n = $1 where id = 21`, [++n]);
        await sql.query(`insert into ${t} (id, owner) values ($1, 21) on conflict do nothing`, [600000 + n]);
      }
    })();
    const joiners = [];
    for (let i = 0; i < 20; i++) {
      const joined = await sql.watch<{ id: number; n: number }>(text, [], { key: (r) => r.id });
      joiners.push(joined);
      await sleep(5);
    }
    stop = true;
    await writing;
    const fresh = await sql.query(text);
    await Promise.all(joiners.map((j) => j.sync()));
    await live.sync();
    for (const l of [live, ...joiners]) {
      sameRows(l.data, fresh, text);
      assert.equal(l.repairCount, 0);
    }
    await Promise.all([live, ...joiners].map((l) => l.close()));
  });

  test("a query whose table was only ever read by sequential scan applies changes too, and a change outside its filter costs no state", async () => {
    await sql.query("create table delta_small (id int primary key, owner int not null, title text)");
    await sql.query("insert into delta_small values (1, 1, 'a'), (2, 2, 'b')");
    const text = "select id, title from delta_small where owner = 1 order by id";
    const live = await sql.watch<{ id: number }>(text, [], { key: (r) => r.id });
    const reader = new Reader(live);
    await reader.next();
    await same(live, text, [], () => sql.query("update delta_small set title = 'c' where id = 2"), { reruns: 0, deltas: 0 }, "a row outside the filter is skipped by qpqual");
    await same(live, text, [], () => sql.query("update delta_small set title = 'd' where id = 1"), delta, "a row inside it");
    assert.deepEqual(reader.drain().map((b) => b.events.length), [1], "only the row inside it is an event");
    await live.close();
  });

  test("a storm on one query's rows costs more to apply than to run, and it runs", async () => {
    const t = await table();
    // A costly target, evaluated by a probe for each row a change names, and by a run for the three rows an ordered index gives it.
    await sql.query(`create index on ${t} (owner, id)`);
    await sql.query(`analyze ${t}`);
    const text = `select id, md5(repeat(title, 300000)) as sum, n from ${t} where owner = 25 order by id limit 3`;
    const live = await sql.watch<{ n: number }>(text, [], { key: (r: any) => r.id });
    // The first probe plans the probe, which a statement does once; the rule weighs probes once three more are measured.
    await same(live, text, [], () => sql.query(`update ${t} set n = n + 1 where id = 25`), delta, "the first change is probed");
    for (let i = 0; i < 3; i++) await same(live, text, [], () => sql.query(`update ${t} set n = n + 1 where id = 25`), delta, `one change costs less than a run, measured ${i + 1}`);
    // The window is owner 25's first three rows: a write past them cannot reach it, so the storm is fifty rows arriving in it.
    const a = await server();
    await sql.query(`insert into ${t} (id, owner, title) select g, 25, 't' || g from generate_series(-50, -1) g`);
    await live.sync();
    const b = await server();
    assert.deepEqual([b.reruns - a.reruns, b.deltas - a.deltas], [1, 0], "every row arriving in its window costs more");
    if (b.delta_revalidations === a.delta_revalidations) assert.equal(b.delta_breaks - a.delta_breaks, 1, "the breaker says so");
    await sameAsRun(live.data, sql, text);
    await same(live, text, [], () => sql.query(`update ${t} set n = n + 1 where id = -50`), delta, "back to one change");
    await live.close();
  });

  test("a statement whose run costs less than one probe stays on runs, and its probe is measured again every sixteenth change", async () => {
    // A window of three rows whose driving row has 5000 partners: a run reads three of them, a probe for that row all 5000. Its changes leave the rows as they were: a statement whose every change replaces its whole result rests off the path (the next test).
    await sql.query("create table delta_items (id int primary key, title text not null) with (autovacuum_enabled = false)");
    await sql.query("create table delta_tags (item int not null, name text not null) with (autovacuum_enabled = false)");
    await sql.query("create index on delta_tags (item, name)");
    await sql.query("insert into delta_items select g, 'i' || g from generate_series(1, 100) g");
    await sql.query("insert into delta_tags select 1, 'n' || lpad(g::text, 5, '0') from generate_series(1, 5000) g");
    await sql.query("insert into delta_tags select g, 'n' from generate_series(2, 100) g");
    await sql.query("analyze delta_items, delta_tags");
    const text = "select i.id, t.name from delta_items i join delta_tags t on t.item = i.id order by i.id, t.name limit 3";
    const live = await sql.watch(text, []);
    // A change to the other table runs, so that the last run's cost is a kept plan's.
    // On the commit ring the change reaches nothing: item 2's tag is past the window, on no page the run read, and its old row is whole. The first change to the driving row is probed, and the rule weighs that probe against the subscription's own run.
    await same(live, text, [], () => sql.query("update delta_tags set name = name where item = 2"), ring ? nothing : rerun, "the other table's change");
    // Each change to the driving row takes one turn, which the worker's counters name: a probe (P), a run the cost rule chose, which it counts as a break (B), or a run for another reason (R): an invalidation that made the classification stale, a probe that gave way, or the run after one that met an invalidation and left the path, from which the query measures its probes again. What the rule did is read off the turns between two R, never off how long anything took.
    let turns = "";
    let seen = await server();
    for (let i = 1; i <= 80 && !/PB{15}PB/.test(turns); i++) {
      await sql.query("update delta_items set title = title || 'x' where id = 1");
      await live.sync();
      const now = await server();
      const [deltas, reruns, breaks] = [now.deltas - seen.deltas, now.reruns - seen.reruns, now.delta_breaks - seen.delta_breaks];
      assert.ok(deltas + reruns === 1 && breaks <= reruns, `change ${i} took one turn: ${deltas} deltas, ${reruns} runs, ${breaks} breaks`);
      turns += deltas ? "P" : breaks ? "B" : "R";
      seen = now;
      await sameAsRun(live.data, sql, text, `change ${i}: the result is a fresh run's`);
    }
    for (const stretch of turns.split("R")) {
      // The rule's sixteenth turn in a row probes, so that what a probe costs is measured again.
      assert.doesNotMatch(stretch, /B{16}/, `sixteen changes in a row ran: ${turns}`);
      // And only the sixteenth: here a probe costs a hundred times what a run does.
      for (const m of stretch.matchAll(/P(B+)(?=P)/g)) assert.equal(m[1]!.length, 15, `a probe came after ${m[1]!.length} changes that ran, not 15: ${turns}`);
    }
    // The first probe plans, and the rule weighs probes once three more are measured.
    assert.doesNotMatch(turns, /^P{0,3}B/, `the rule weighed fewer than three measured probes: ${turns}`);
    // Then fifteen changes run, the sixteenth is probed, and the next runs, the probe still costing more.
    assert.match(turns, /PB{15}PB/, `the turns: ${turns}`);
    await live.close();
  });

  test("the cost rule measures a statement whose function plans its own query at every call: what a function plans as a run or a probe calls it is part of what each costs", { timeout: 120_000 }, async () => {
    await sql.query("create table delta_cp_a (id int primary key, n int not null) with (autovacuum_enabled = false)");
    await sql.query("insert into delta_cp_a select g, 0 from generate_series(1, 2000) g");
    await sql.query("create table delta_cp_b (id int primary key, a_id int not null) with (autovacuum_enabled = false)");
    await sql.query("insert into delta_cp_b select g, g from generate_series(1, 2000) g");
    await sql.query("create index on delta_cp_b (a_id)");
    await sql.query("analyze delta_cp_a, delta_cp_b");
    // A custom plan of the function's query at every call, as a plan cache keeps them where the generic plan is estimated dearer, over skewed values.
    await sql.query("create function delta_cp_count(int) returns bigint language plpgsql stable set plan_cache_mode = force_custom_plan as $$ begin return (select count(*) from delta_cp_b where a_id = $1); end $$");
    const text = "select id, n, delta_cp_count(id) as c from delta_cp_a order by id";
    const live = await sql.watch<{ id: number }>(text, []);
    await live.sync();
    let next = 0;
    const rows = (k: number) => {
      const from = next;
      next = (next + k) % 2000;
      return `update delta_cp_a set n = n + 1 where (id - 1 - ${from} + 2000) % 2000 < ${k}`;
    };
    // Before a probe is measured, a commit of more than an eighth of the rows runs: three, so that what a run costs is measured past the plans its first runs make.
    for (let i = 1; i <= 3; i++) await same(live, text, [], () => sql.query(rows(400)), rerun, `400 rows before a probe is measured, ${i}`);
    // The first probe finds the function's own executor, which only a capture sees: that commit runs, and the statement's probes are captured from then on.
    await same(live, text, [], () => sql.query(rows(40)), rerun, "40 rows, the first probe");
    // Commits of 40 rows are probed, and measure what a key costs.
    for (let i = 1; i <= 5; i++) await same(live, text, [], () => sql.query(rows(40)), delta, `40 rows, ${i}`);
    // Probing 400 keys costs a fraction of a run of 2,000 rows: probed.
    for (let i = 1; i <= 3; i++) await same(live, text, [], () => sql.query(rows(400)), delta, `400 rows, measured, ${i}`);
    await live.close();
  });

  test("a statement whose commits keep changing every row of its results rests off the path, and comes back once they change part of one", { timeout: 120_000 }, async (context) => {
    const t = await table();
    const text = `select id, title, n from ${t} where owner = $1 order by id`;
    // The worker reads the settings when it starts: where a build has probation, a classification's first four changes on it, and four again when its queries come back.
    const probation = await probationBuilt(admin);
    if (probation) await admin.query("alter database kyber_test_delta set kyber.delta_probation = 4");
    await restart();
    try {
      const lives = await Promise.all([25, 26].map((owner) => sql.watch<{ id: number }>(text, [owner], { key: (r) => r.id })));
      const sync = () => Promise.all(lives.map((l) => l.sync({ timeout: 10_000 })));
      const fresh = async (what: string) => {
        for (const [i, owner] of [25, 26].entries()) await sameAsRun(lives[i]!.data, sql, text, [owner], `${what}: owner ${owner}'s result is a fresh run's`);
      };
      const write = async (statement: string, what: string) => {
        const a = await server();
        await sql.query(statement);
        await sync();
        const b = await server();
        await fresh(what);
        return { a, b };
      };
      await sync();
      const on = (await server()).delta_queries;
      // Each write changes all 50 rows of both results, on the path (after four turns on probation, where a build has it) until sixteen turns in a row have changed whole results. A turn whose run cost more than four times what probing its rows did counts toward no rest (`delta_rest_holds`), so 40 writes in a row with no such turn bring one. A build whose runs are that cheap beside its probes, as a sanitizer's can be, keeps the statement on the path, and what follows a rest is not that build's to check.
      const first = await server();
      let i = 0;
      for (let rested = false, unheld = 0; !rested; ) {
        const { a, b } = await write(`update ${t} set n = n + 1 where owner in (25, 26)`, `whole write ${++i}`);
        rested = b.delta_rests > a.delta_rests;
        unheld = b.delta_rest_holds > a.delta_rest_holds ? 0 : unheld + 1;
        const counts = `${b.deltas - first.deltas} deltas, ${b.reruns - first.reruns} runs, ${b.delta_breaks - first.delta_breaks} breaks, ${b.delta_rest_holds - first.delta_rest_holds} turns held by the cost of a run, ${probation ? b.probation_passes - first.probation_passes : 0} probation passes`;
        assert.ok(rested || unheld < 40, `rested within 40 writes with no turn held: ${counts}`);
        if (rested) assert.equal(b.delta_rests - a.delta_rests, 1, "one statement rested");
        else if (i >= 80) {
          context.diagnostic(`the cost of a run kept the statement on the path for ${i} writes: ${counts}`);
          await Promise.all(lives.map((l) => l.close()));
          return;
        }
      }
      // Each query's next turn is a run that seeds nothing, which takes it off the path, and from then on its changes are run.
      for (let j = 0; j < 3; j++) {
        const { a, b } = await write(`update ${t} set n = n + 1 where owner in (25, 26)`, `whole write while resting ${j + 1}`);
        assert.deepEqual([b.reruns - a.reruns, b.deltas - a.deltas], [2, 0], "both queries ran");
        assert.equal(b.delta_queries, on - 2, "and left the path");
      }
      // Changes to one row of one result: sixteen runs in a row bring the statement back.
      const before = await server();
      let back = false;
      for (let j = 0; !back; j++) {
        const owner = [25, 26][j % 2]!;
        const { a, b } = await write(`update ${t} set title = 'p${j}' where id = ${owner + 40 * (j % 50)}`, `partial write ${j + 1}`);
        back = b.delta_returns > a.delta_returns;
        assert.ok(back || j < 24, `came back within 24 writes: ${b.delta_returns - before.delta_returns} returns`);
      }
      // Each query joins the path at its next run, and its next changes are worked out (on probation first, where a build has it).
      const rejoined = await server();
      let probed = 0;
      for (let j = 0; probed < 2; j++) {
        const owner = [25, 26][j % 2]!;
        const { a, b } = await write(`update ${t} set title = 'q${j}' where id = ${owner + 40 * (j % 50)}`, `partial write back ${j + 1}`);
        if (b.deltas > a.deltas) probed++;
        assert.ok(j < 16, `on the path again within 16 writes: ${probation ? b.probation_passes - rejoined.probation_passes : 0} probation passes`);
      }
      const last = await server();
      assert.equal(last.delta_queries, on, "both queries are on the path");
      if (probation) assert.deepEqual([last.probation_passes - rejoined.probation_passes, last.probation_failures - rejoined.probation_failures], [4, 0], "four changes on probation, each agreed with its run");
      for (const l of lives) assert.equal(l.repairCount, 0, "no repair");
      await Promise.all(lives.map((l) => l.close()));
    } finally {
      if (probation) await admin.query("alter database kyber_test_delta set kyber.delta_probation = 0");
      await restart();
    }
  });

  faultsTest("a statement whose commits keep changing every row of its results rests off the path though its last run before the path was slow, as a busy machine makes one", { timeout: 120_000 }, async (context) => {
    const t = await table();
    const text = `select id, title, n from ${t} where owner = $1 order by id`;
    // Each query's first run, then four writes' changes on probation, eight runs: the tenth measured is the last on probation, one query's. Slowed, it reads dearer than probing, so the cost rule never runs that query again to measure it anew, and the old rule weighed that one measure at every turn: never 16 whole turns in a row.
    await admin.query("alter database kyber_test_delta set kyber.delta_probation = 8");
    await admin.query("alter database kyber_test_delta set kyber.run_cost_faults = 10");
    await restart();
    try {
      const lives = await Promise.all([25, 26].map((owner) => sql.watch<{ id: number }>(text, [owner], { key: (r) => r.id })));
      await Promise.all(lives.map((l) => l.sync()));
      for (let i = 1, rested = false; !rested; i++) {
        const a = await server();
        await sql.query(`update ${t} set n = n + 1 where owner in (25, 26)`);
        await Promise.all(lives.map((l) => l.sync({ timeout: 10_000 })));
        const b = await server();
        for (const [j, owner] of [25, 26].entries()) await sameAsRun(lives[j]!.data, sql, text, [owner], `write ${i}: owner ${owner}'s result is a fresh run's`);
        rested = b.delta_rests > a.delta_rests;
        assert.ok(rested || i < 40, `rested within 40 writes: ${b.deltas} deltas, ${b.reruns} runs, ${b.probation_passes} probation passes`);
        if (rested) assert.equal(b.probation_passes, 8, "every change of the first four writes on probation, so the slowed run was its last");
      }
      await Promise.all(lives.map((l) => l.close()));
    } finally {
      await admin.query("alter database kyber_test_delta set kyber.delta_probation = 0");
      await admin.query("alter database kyber_test_delta reset kyber.run_cost_faults");
      await restart();
    }
  });

  faultsTest("a statement whose commits keep changing every row of its results rests off the path though its first run, which planned, was slow, as a busy machine makes one", { timeout: 120_000 }, async () => {
    const t = await table();
    const text = `select id, title, n from ${t} where owner = $1 order by id`;
    // The first run measured is the query's first, which planned: slowed, it reads dearer than probing, and its probes would never let it run again to be measured anew.
    await admin.query("alter database kyber_test_delta set kyber.run_cost_faults = 1");
    await restart();
    try {
      const live = await sql.watch<{ id: number }>(text, [25], { key: (r) => r.id });
      await live.sync();
      const first = await server();
      for (let i = 1, rested = false; !rested; i++) {
        const a = await server();
        await sql.query(`update ${t} set n = n + 1 where owner = 25`);
        await live.sync({ timeout: 10_000 });
        const b = await server();
        await sameAsRun(live.data, sql, text, [25], `write ${i}: the result is a fresh run's`);
        rested = b.delta_rests > a.delta_rests;
        assert.ok(rested || i < 40, `rested within 40 writes: ${b.deltas - first.deltas} deltas, ${b.reruns - first.reruns} runs`);
        if (rested) assert.ok(b.deltas > first.deltas && b.reruns > first.reruns, `on the path, with runs to measure: ${b.deltas - first.deltas} deltas, ${b.reruns - first.reruns} runs`);
      }
      await live.close();
    } finally {
      await admin.query("alter database kyber_test_delta reset kyber.run_cost_faults");
      await restart();
    }
  });

  faultsTest("a run on probation puts its query off for nothing under kyber.rerun_max_share, and any other run as ever", { timeout: 60_000 }, async () => {
    const t = await table();
    const text = `select id, title, n from ${t} where owner = $1 order by id`;
    await admin.query("alter database kyber_test_delta set kyber.delta_probation = 4");
    await restart();
    try {
      const live = await sql.watch<{ id: number }>(text, [27], { key: (r) => r.id });
      await live.sync();
      // Past what its first run put it off for, at most three times 10 ms here: a change within that wait would end it early and take what was left back out of the count.
      await sleep(50);
      const a = await server();
      for (let i = 0; i < 4; i++) {
        await sql.query(`update ${t} set title = 'probation ${i}' where id = ${27 + 40 * i}`);
        await live.sync();
      }
      const b = await server();
      assert.deepEqual([b.probation_passes - a.probation_passes, b.probation_failures - a.probation_failures], [4, 0], "four changes on probation, each run");
      assert.equal(b.run_wait_ms - a.run_wait_ms, 0, "and none of their runs put the query off");
      await sameAsRun(live.data, sql, text, [27]);
      // A first run is a run like any other.
      const other = await sql.watch(text, [28]);
      await other.sync();
      const c = await server();
      assert.equal(c.reruns - b.reruns, 1);
      assert.ok(c.run_wait_ms > b.run_wait_ms, "a run off probation is charged");
      await Promise.all([live.close(), other.close()]);
    } finally {
      await admin.query("alter database kyber_test_delta set kyber.delta_probation = 0");
      await restart();
    }
  });

  faultsTest("a rest ends by its age, which a build with -DKYBER_FAULTS shortens, and the statement is weighed again", { timeout: 120_000 }, async (t) => {
    const t2 = await table();
    const text = `select id, title, n from ${t2} where owner = $1 order by id`;
    await admin.query("alter database kyber_test_delta set kyber.rest_ms = 1000");
    await restart();
    try {
      const lives = await Promise.all([25, 26].map((owner) => sql.watch<{ id: number }>(text, [owner], { key: (r) => r.id })));
      await Promise.all(lives.map((l) => l.sync()));
      const whole = async (what: string) => {
        const a = await server();
        await sql.query(`update ${t2} set n = n + 1 where owner in (25, 26)`);
        await Promise.all(lives.map((l) => l.sync({ timeout: 10_000 })));
        for (const [i, owner] of [25, 26].entries()) await sameAsRun(lives[i]!.data, sql, text, [owner], `${what}: owner ${owner}'s result is a fresh run's`);
        return { a, b: await server() };
      };
      const until = async (field: "delta_rests" | "delta_returns", what: string) => {
        for (let i = 1; ; i++) {
          const { a, b } = await whole(`${what}, write ${i}`);
          if (b[field] > a[field]) return b;
          assert.ok(i < 40, `${what} within 40 writes`);
        }
      };
      const rested = await until("delta_rests", "rested");
      await sleep(1100);
      // The first run after its time brings the statement back, though its commits still change whole results.
      const { a, b } = await whole("the rest's time has passed");
      assert.deepEqual([b.delta_returns - a.delta_returns, b.delta_rests - rested.delta_rests], [1, 0], "back to be weighed again");
      // Weighed again, it rests again.
      const again = await until("delta_rests", "rested again");
      assert.equal(again.delta_rests - rested.delta_rests, 1);
      for (const l of lives) assert.equal(l.repairCount, 0, "no repair");
      await Promise.all(lives.map((l) => l.close()));
    } finally {
      await admin.query("alter database kyber_test_delta reset kyber.rest_ms");
      await restart();
    }
  });

  test("a probe's time counts toward kyber.rerun_max_share: a slow probe's query waits its turn, as a slow run's does", async () => {
    await sql.query("create table delta_slow (id int primary key, owner int not null, s text) with (autovacuum_enabled = false)");
    await sql.query("create index on delta_slow (owner)");
    await sql.query("insert into delta_slow select g, case when g <= 10 then 1 else 2 + g % 50 end, repeat('a', 81) || 'b' from generate_series(1, 2000) g");
    await sql.query("analyze delta_slow");
    // A target that backtracks for tens of milliseconds a row: a probe costs one row's, a run ten, so the cost rule keeps it on probes.
    const text = "select id, length(regexp_replace(s, '^(a+)\\1(a+)\\2(a+)\\3(a+)\\4b$', 'z')) as l from delta_slow where owner = 1 order by id";
    const live = await sql.watch(text, []);
    await live.sync();
    const next = await writer(live);
    const write = (id: number) => next(`update delta_slow set s = s where id = ${id}`);
    // The first probe plans, and its time is the next one's cap. Each is a probe turn: a run an invalidation cost answers a write again.
    const first = await asProbe(() => write(1), await server(), "the first change");
    const second = await asProbe(() => write(2), first, "the second change");
    // What a probe turn took and what it was charged are the worker's own numbers: whatever else takes the machine's time (a check of this query, each second here, or a stall) is in anything the client times, and not in these.
    const delayed = await runDelayMs(sql, second.worker);
    const started = Date.now();
    const third = await asProbe(() => write(3), second, "the third change");
    const delay = (await runDelayMs(sql, third.worker)) - delayed;
    assert.equal(third.deltas - second.deltas, 1, "it was probed");
    const last = second.probe_ms - first.probe_ms;
    const took = third.probe_ms - second.probe_ms;
    const wait = third.probe_wait_ms - second.probe_wait_ms;
    assert.ok(took > 0, "a probe turn takes time");
    // At this database's share of 25 percent: three times what it took, capped at twice the last plus 10 ms. On Linux, what it took is charged less the time the kernel kept the worker from the CPU meanwhile, some part of `delay`. The margin is the rounding of the three-decimal figures these are read from.
    const cap = 2 * last + 10;
    assert.ok(wait <= 3 * Math.min(took, cap) + 0.1 && wait >= 3 * Math.min(took - delay, cap) - 0.1, `a probe turn of ${took} ms, after one of ${last} ms, ${delay} ms of the worker's kept from the CPU, put the query off for ${wait} ms`);
    // The next commit cannot be reflected before then, however fast the machine is. The turn was charged after `started`, so the bound holds under any load, and a stall only adds to the left side. It holds whether the next turn is a probe or, should an invalidation send it there, a run.
    await write(4);
    const elapsed = Date.now() - started;
    assert.ok(elapsed >= wait - 1, `a change after a probe charged ${wait} ms was reflected ${elapsed} ms after that probe's commit began`);
    await sameAsRun(live.data, sql, text);
    await live.close();
  });

  test("queries whose runs are slow and whose probes are not share one batch: a commit probes once for each", { timeout: 60_000 }, async () => {
    await sql.query("create table delta_turns (id int primary key, owner int not null, s text) with (autovacuum_enabled = false)");
    await sql.query("create index on delta_turns (owner)");
    await sql.query("insert into delta_turns select g, case when g <= 20 then 1 else 2 + g % 50 end, repeat('a', 49) || 'b' from generate_series(1, 2000) g");
    await sql.query("analyze delta_turns");
    // Twenty rows of a target that backtracks for a couple of milliseconds each, as in the test below: a run takes tens of milliseconds, and a probe of one row a twentieth of it.
    const text = "select id, length(regexp_replace(s, '^(a+)\\1(a+)\\2(a+)\\3(a+)\\4b$', 'z')) as l from delta_turns where owner = 1 and id > $1::int order by id";
    const n = 12;
    const lives = await Promise.all(Array.from({ length: n }, (_, i) => sql.watch(text, [-i])));
    const sync = () => Promise.all(lives.map((live) => live.sync({ timeout: 30_000 })));
    await sync();
    // A second run for each: after two slow ones in a row a query counts as expensive.
    const first = await server();
    await sql.query("alter table delta_turns alter column s set statistics 50");
    for (const deadline = Date.now() + 30_000; (await server()).reruns < first.reruns + n; await sleep(20)) assert.ok(Date.now() < deadline, "the catalog change ran every query again");
    await byPath((i) => sql.query("update delta_turns set s = s where id = $1", [i + 1]), sync, n, "a first change");
    const before = await byPath((i) => sql.query("update delta_turns set s = s || 'c' where id = $1", [i + 6]), sync, n, "a change every query holds the row of");
    const after = await server();
    // Judged by their runs, each ended its batch, and the next batch probed for every query after it: up to 78 probes for 12 queries. A batch a stall cuts short leaves some to be probed for again.
    assert.ok(after.probes - before.probes <= 2 * n, `${after.probes - before.probes} probes for ${n} queries`);
    for (const [i, live] of lives.entries()) await sameAsRun(live.data, sql, text, [-i]);
    await Promise.all(lives.map((live) => live.close()));
  });

  test("a cheap probe turn between slow runs leaves the runs held to kyber.rerun_max_share", async () => {
    await sql.query("create table delta_share (id int primary key, owner int not null, s text) with (autovacuum_enabled = false)");
    await sql.query("create index on delta_share (owner)");
    await sql.query("insert into delta_share select g, case when g <= 20 then 1 else 2 + g % 50 end, repeat('a', 49) || 'b' from generate_series(1, 2000) g");
    await sql.query("create table delta_share_u (id int primary key, v int not null default 0)");
    await sql.query("insert into delta_share_u select g, 0 from generate_series(1, 10) g");
    await sql.query("analyze delta_share, delta_share_u");
    // Twenty rows of a target that backtracks for a couple of milliseconds each: a run takes twenty times a probe, more than the 10 ms a charge's cap allows beyond its last. A write to the other table it reads runs it.
    const text = "select t.id, length(regexp_replace(t.s, '^(a+)\\1(a+)\\2(a+)\\3(a+)\\4b$', 'z')) as l from delta_share t where t.owner = 1 and exists (select 1 from delta_share_u u where u.id = 1 and u.v >= 0) order by t.id";
    const live = await sql.watch(text, []);
    await live.sync();
    for (let i = 1; i <= 4; i++) {
      await sql.query(`update delta_share set s = s where id = ${i}`);
      await live.sync();
    }
    const write = await writer(live);
    const runIt = () => write("update delta_share_u set v = v + 1 where id = 1");
    // A run, a probe turn, then a run: the worker's own figures, as in the test above, so that nothing else the machine does counts. The second run is charged by its own time, capped by the first run's: a cheap probe's in between says nothing of a run.
    let before = await server();
    let first = await runIt();
    let probed = await write("update delta_share set s = s where id = 5");
    // A run an invalidation cost may answer it instead, or come beside it (a check one met), which the worker counts: that run is then the one before the probe turn, and the write is made again.
    for (let i = 0; probed.deltas - first.deltas !== 1 || probed.reruns !== first.reruns; i++) {
      assert.ok(i < 4 && probed.reruns - first.reruns >= 1 && probed.reruns - first.reruns <= probed.delta_revalidations - first.delta_revalidations, "the turn between them ran, and no invalidation was counted for it");
      [before, first] = [first, probed];
      probed = await write(`update delta_share set s = s where id = ${6 + i}`);
    }
    assert.equal(probed.deltas - first.deltas, 1, "the turn between them took the path");
    assert.equal(probed.reruns - first.reruns, 0, "and did not run");
    const delayed = await runDelayMs(sql, probed.worker);
    const started = Date.now();
    const second = await runIt();
    const delay = (await runDelayMs(sql, second.worker)) - delayed;
    assert.equal(second.reruns - probed.reruns, 1, "the write to the other table ran it");
    const last = first.run_ms - before.run_ms;
    const took = second.run_ms - probed.run_ms;
    const wait = second.run_wait_ms - probed.run_wait_ms;
    const cap = 2 * last + 10;
    assert.ok(wait <= 3 * Math.min(took, cap) + 0.1 && wait >= 3 * Math.min(took - delay, cap) - 0.1, `a run of ${took} ms, after one of ${last} ms and a probe turn of ${probed.probe_ms - first.probe_ms} ms, ${delay} ms of the worker's kept from the CPU, put the query off for ${wait} ms`);
    // The next run comes no sooner than that, as the test above's next probe does.
    await runIt();
    const elapsed = Date.now() - started;
    assert.ok(elapsed >= wait - 1, `a run charged ${wait} ms was followed by another ${elapsed} ms after its write`);
    await sameAsRun(live.data, sql, text);
    await live.close();
  });

  test("a LIMIT is a window: a row enters it, moves in it, leaves it, or cannot reach it", async () => {
    const t = await table(", rank int not null default 0");
    await sql.query(`update ${t} set rank = id where owner = 32`);
    const text = `select id, rank, title from ${t} where owner = 32 order by rank desc, id limit 3`;
    const live = await sql.watch<{ id: number; rank: number }>(text, [], { key: (r) => r.id });
    const reader = new Reader(live);
    await reader.next();
    const ids = () => live.data.map((r) => r.id);
    assert.equal(live.data.length, 3);
    const [a, b, c] = ids() as [number, number, number];
    const below = 32; // the lowest rank of the owner's rows
    reader.drain();
    await same(live, text, [], () => sql.query(`update ${t} set title = 'changed' where id = ${b}`), delta, "a row in the window changes");
    assert.equal(reader.drain().length, 1);
    await same(live, text, [], () => sql.query(`update ${t} set rank = rank + 1 where id = ${below}`), delta, "a row below it changes, still below");
    await same(live, text, [], () => sql.query(`insert into ${t} (id, owner, rank) values (800000, 32, 1)`), delta, "a row arrives below it");
    assert.equal(reader.drain().length, 0, "and no client hears of either");
    await same(live, text, [], () => sql.query(`insert into ${t} (id, owner, rank) values (800001, 32, 100000)`), delta, "a row arrives at the top");
    assert.deepEqual(ids(), [800001, a, b], "pushing the last out");
    await same(live, text, [], () => sql.query(`update ${t} set rank = ${c} where id = ${a}`), rerun, "a row in it falls below where the last stood");
    await same(live, text, [], () => sql.query(`update ${t} set rank = rank + 100000 where id = ${ids()[2]}`), delta, "the last moves to the top");
    await same(live, text, [], () => sql.query(`delete from ${t} where id = ${ids()[0]}`), rerun, "a row leaves a full window");
    await same(live, text, [], () => sql.query(`update ${t} set owner = 33 where id = ${ids()[1]}`), rerun, "a row moves out of a full window");
    assert.equal(live.data.length, 3);
    assert.equal(live.repairCount, 0);
    await live.close();
  });

  test("a LIMIT whose ORDER BY can tie: while the last row ties with one the window left out, its changes run, and a run that finds the edge clear puts it back on the path", async () => {
    const t = await table(", score int not null default 0");
    const mismatches = (await server()).delta_mismatches;
    await sql.query(`update ${t} set score = case id when 34 then 10 when 74 then 9 when 114 then 8 when 154 then 8 else 0 end where owner = 34`);
    const text = `select id, score from ${t} where owner = 34 order by score desc limit 3`;
    const live = await sql.watch<{ id: number; score: number }>(text, [], { key: (r) => r.id });
    // Which of the two rows at 8 a run shows is the run's to say: only the scores are a fresh run's.
    const scores = async (what: string) => {
      const fresh = await sql.query<{ score: number }>(text);
      assert.deepEqual(live.data.map((r) => r.score), fresh.map((r) => r.score), what);
      assert.equal(live.repairCount, 0, `${what}: no repair`);
    };
    await live.sync();
    await scores("first");
    await costs(live, () => sql.query(`update ${t} set title = 'changed' where id = 34`), rerun, "a row in the window changes while its last ties with a row left out");
    await scores("and runs");
    await costs(live, () => sql.query(`update ${t} set score = 7 where id = 154`), rerun, "a tied row falls below");
    assert.deepEqual(live.data.map((r) => r.id), [34, 74, 114]);
    await same(live, text, [], () => sql.query(`update ${t} set title = 'again' where id = 34`), delta, "with the edge clear, the path takes a change");
    await same(live, text, [], () => sql.query(`update ${t} set score = 8 where id = 154`), rerun, "a row comes to tie with the last");
    await costs(live, () => sql.query(`update ${t} set title = 'third' where id = 74`), rerun, "and its changes run again");
    await scores("tied again");
    await live.close();
    // A grouped statement's window, by its aggregates alone: every group of these four has 50 rows.
    const grouped = `select owner, count(*) as c from ${t} where owner between 35 and 38 group by owner order by c desc limit 2`;
    const groups = await sql.watch<{ owner: number; c: string }>(grouped, [], { key: (r) => r.owner });
    const counts = async (what: string) => {
      const fresh = await sql.query<{ c: string }>(grouped);
      assert.deepEqual(groups.data.map((r) => r.c), fresh.map((r) => r.c), what);
    };
    await groups.sync();
    await costs(groups, () => sql.query(`insert into ${t} (id, owner) values (900000, 35)`), rerun, "a group's row while the window's last ties");
    await counts("a group ahead, the last still tied");
    await costs(groups, () => sql.query(`insert into ${t} (id, owner) values (900001, 36), (900002, 36)`), rerun, "and while it still ties");
    assert.deepEqual(groups.data.map((r) => [r.owner, Number(r.c)]), [[36, 52], [35, 51]]);
    await same(groups, grouped, [], () => sql.query(`insert into ${t} (id, owner) values (900003, 36)`), delta, "with the edge clear, a group in the window changes on the path");
    await groups.close();
    // Every grouping column in the ORDER BY: no two groups tie, so no run reads past the window to find out.
    const total = `select owner, count(*) as c from ${t} where owner between 35 and 38 group by owner order by c desc, owner limit 2`;
    const told = await sql.watch<{ owner: number; c: string }>(total, [], { key: (r) => r.owner });
    await same(told, total, [], () => sql.query(`insert into ${t} (id, owner) values (900004, 37)`), delta, "a group left out changes on the path");
    await same(told, total, [], () => sql.query(`insert into ${t} (id, owner) values (900005, 35), (900006, 35)`), delta, "and one comes into the window");
    await told.close();
    // No check found a state the path built wrong, nor told two runs' ties apart.
    assert.equal((await server()).delta_mismatches, mismatches);
  });

  test("the read past a LIMIT's window computes only what its order needs, and one that fails there leaves the statement to runs", async () => {
    const t = await table(", score int not null default 0, d int not null default 1");
    await sql.query(`create index on ${t} (owner, score)`);
    // The row just past the window, 154, holds a zero no row the statement shows holds.
    await sql.query(`update ${t} set score = case id when 34 then 10 when 74 then 9 when 114 then 8 when 154 then 5 else 0 end, d = case id when 154 then 0 else 1 end where owner = 34`);
    await sql.query(`analyze ${t}`);
    const shown = `select id, 100 / d as q from ${t} where owner = 34 order by score desc limit 3`;
    const filtered = `select id from ${t} where owner = 34 and 100 / d > 0 order by score desc limit 3`;
    // Postgres reads three rows by the index, so it divides by no zero.
    assert.deepEqual((await sql.query<{ id: number }>(shown)).map((r) => r.id), [34, 74, 114]);
    assert.deepEqual((await sql.query<{ id: number }>(filtered)).map((r) => r.id), [34, 74, 114]);
    const divides = await sql.watch<{ id: number; q: number }>(shown, [], { key: (r) => r.id });
    await divides.sync();
    await same(divides, shown, [], () => sql.query(`update ${t} set title = 'changed' where id = 74`), delta, "a column the statement shows is not computed past the window, which is clear");
    await divides.close();
    // A filter is: the read past fails, and gives way, and the statement runs.
    const filters = await sql.watch<{ id: number }>(filtered, [], { key: (r) => r.id });
    await filters.sync();
    await same(filters, filtered, [], () => sql.query(`update ${t} set title = 'again' where id = 74`), rerun, "a filter that fails past the window");
    await filters.close();
  });

  test("a window not full holds every row, and takes them as they come", async () => {
    const t = await table(", rank int");
    await sql.query(`insert into ${t} (id, owner, rank) values (810000, 1001, 5), (810001, 1001, 7)`);
    const text = `select id, rank from ${t} where owner = 1001 order by rank, id limit $1`;
    const live = await sql.watch<{ id: number }>(text, [4], { key: (r) => r.id });
    await same(live, text, [4], () => sql.query(`delete from ${t} where id = 810000`), delta, "a row leaves");
    assert.equal(live.data.length, 1);
    for (const [id, rank] of [[810002, 1], [810003, 9], [810004, 4]] as const) await same(live, text, [4], () => sql.query(`insert into ${t} (id, owner, rank) values (${id}, 1001, ${rank})`), delta, "a row arrives");
    assert.equal(live.data.length, 4);
    await same(live, text, [4], () => sql.query(`insert into ${t} (id, owner, rank) values (810005, 1001, 2)`), delta, "the window fills, and pushes one out");
    assert.deepEqual(live.data.map((r) => r.id), [810002, 810005, 810004, 810001]);
    await live.close();
    // A NULL limit is none at all. A window of none reads nothing, so nothing reaches it.
    const unbounded = `select id, rank from ${t} where owner = 1001 order by rank, id limit $1::bigint`;
    for (const [limit, id, cost] of [[null, 810006, delta], [0, 810007, { reruns: 0, deltas: 0 }]] as const) {
      const other = await sql.watch<{ id: number }>(unbounded, [limit], { key: (r) => r.id });
      await same(other, unbounded, [limit], () => sql.query(`insert into ${t} (id, owner, rank) values (${id}, 1001, 0)`), cost, `limit ${limit}`);
      await other.close();
    }
  });

  test("a window with no WHERE, read through an ordered index: writes below the watermark are skipped, and one that enters updates it", async () => {
    await sql.query("create table delta_feed (id int primary key, at int not null, body text) with (autovacuum_enabled = false)");
    await sql.query("create index on delta_feed (at desc, id desc)");
    await sql.query("insert into delta_feed select g, g, 'b' from generate_series(1, 2000) g");
    await sql.query("analyze delta_feed");
    const text = "select id, at, body from delta_feed order by at desc, id desc limit 2";
    const live = await sql.watch<{ id: number }>(text, [], { key: (r) => r.id });
    const reader = new Reader(live);
    await reader.next();
    await same(live, text, [], () => sql.query("update delta_feed set body = 'x' where id = 10"), { reruns: 0, deltas: 0 }, "far below watermark");
    assert.equal(reader.drain().length, 0);
    await same(live, text, [], () => sql.query("insert into delta_feed values (3000, 3000, 'new')"), delta, "at the top");
    assert.deepEqual(reader.drain().flatMap((b) => b.events.map((e) => e.kind)).sort(), ["added", "removed"]);
    await live.close();
  });

  test("a cursor's page read through an ordered index is a window: writes past its last row are skipped, and every write in it is heard", async () => {
    const skipped = { reruns: 0, deltas: 0 };
    const heard = async (live: { sync(): Promise<unknown>; data: unknown }, text: string, params: unknown[], write: string, what: string) => {
      await sql.query(write);
      await live.sync();
      await sameAsRun(live.data, sql, text, params as never, what);
    };
    await sql.query("create table cursor_page (id int primary key, body text) with (autovacuum_enabled = false)");
    await sql.query("insert into cursor_page select g, 'b' from generate_series(1, 2000) g");
    await sql.query("analyze cursor_page");
    const up = "select id, body from cursor_page where id > $1 order by id limit 5";
    const down = "select id, body from cursor_page where id < $1 order by id desc limit 5";
    const page = await sql.watch<{ id: number }>(up, [100], { key: (r) => r.id });
    const back = await sql.watch<{ id: number }>(down, [900], { key: (r) => r.id });
    await same(page, up, [100], () => sql.query("update cursor_page set body = 'x' where id = 500"), skipped, "a row past the page changes");
    await same(page, up, [100], () => sql.query("insert into cursor_page values (3000, 'new')"), skipped, "a row arrives at the end");
    // The row's heap page has no room for its new version, which takes a new index entry on a leaf page the ascending page's scan read. On the commit ring that page's filter weighs it by the window's last row, its LIMIT watermark, as logical decoding's read set does: it reaches neither page.
    await same(back, down, [900], () => sql.query("update cursor_page set body = 'y' where id = 300"), skipped, "a row below a descending page changes");
    await heard(page, up, [100], "update cursor_page set body = 'z' where id = 103", "a row in the page changes");
    await heard(page, up, [100], "delete from cursor_page where id = 102", "a row leaves the page, and the next comes in");
    await heard(page, up, [100], "update cursor_page set id = 4000 where id = 104", "a row in the page moves past it");
    await heard(page, up, [100], "insert into cursor_page values (102, 'back')", "a row arrives inside the page");
    await heard(page, up, [100], "delete from cursor_page where id = 101", "a row leaves the page an arrival pushed a row out of, and that row comes back");
    await heard(back, down, [900], "delete from cursor_page where id = 897", "a row leaves the descending page");
    await heard(back, down, [900], "update cursor_page set id = 897 where id = 600", "a row moves into the descending page");
    assert.deepEqual((page.data as { id: number }[]).map((r) => r.id), [102, 103, 105, 106, 107]);
    assert.deepEqual((back.data as { id: number }[]).map((r) => r.id), [899, 898, 897, 896, 895]);
    await page.close();
    await back.close();
  });

  test("a page under an equality on an index's first column is a window on the next, its last value's ties included", async () => {
    const skipped = { reruns: 0, deltas: 0 };
    await sql.query("create table tenant_page (id int primary key, tenant int not null, at int not null) with (autovacuum_enabled = false)");
    await sql.query("create index on tenant_page (tenant, at, id)");
    await sql.query("insert into tenant_page select g, g % 4, g / 4 from generate_series(1, 4000) g");
    await sql.query("analyze tenant_page");
    const text = "select id, at from tenant_page where tenant = $1 and at > $2 order by at, id limit 3";
    const live = await sql.watch<{ id: number; at: number }>(text, [1, 100], { key: (r) => r.id });
    const check = async (write: string, what: string, cost?: { reruns: number; deltas: number }) => {
      if (cost) return same(live, text, [1, 100], () => sql.query(write), cost, what);
      await sql.query(write);
      await live.sync();
      await sameAsRun(live.data, sql, text, [1, 100], what);
    };
    const last = () => (live.data as { at: number }[]).at(-1)!.at;
    await check("insert into tenant_page values (10001, 1, 900)", "a row of the tenant arrives past the page", skipped);
    await check("insert into tenant_page values (10002, 2, 101)", "another tenant's row arrives where the page is", skipped);
    await check(`insert into tenant_page values (0, 1, ${last()})`, "a row arrives tied with the last, sorting before it");
    await check(`update tenant_page set at = ${last()} where id = 10001`, "a row moves from past the page to a tie with its last");
    await check("update tenant_page set at = 102 where id = (select max(id) from tenant_page where tenant = 1 and at = 300)", "a row moves into the page");
    await check(`update tenant_page set at = 950 where id = ${(live.data as { id: number }[])[0]!.id}`, "a row in the page moves past it");
    await check(`update tenant_page set tenant = 3 where id = ${(live.data as { id: number }[])[0]!.id}`, "a row in the page moves to another tenant");
    await live.close();
  });

  test("a result that grows past kyber.max_result_bytes through changes ends as a run's does, with the reason", async () => {
    const t = await table();
    const capped = new Postgres(db, { max: 2, connection: { "kyber.max_result_bytes": "1kB" } });
    try {
      const text = `select id, title from ${t} where owner = 1000 order by id`;
      const live = await capped.watch<{ id: number; title: string }>(text, [], { key: (r) => r.id });
      const insert = (id: number) => () => sql.query(`insert into ${t} (id, owner, title) values (${id}, 1000, repeat('x', 400))`);
      await same(live, text, [], insert(900001), delta, "the first row fits");
      await same(live, text, [], insert(900002), delta, "the second row fits");
      // What a change takes away is not counted, so a run says what the result holds, and it is within the limit.
      await sql.query(`delete from ${t} where id = 900002`);
      await live.sync();
      await same(live, text, [], insert(900003), rerun, "a row that may not fit runs, and does");
      assert.equal(live.data.length, 2);
      await insert(900004)();
      await assert.rejects(live.sync(), (e) => e instanceof LiveError && /max_result_bytes/.test(e.message));
    } finally {
      await capped.end();
    }
  });

  test("a slow target on the path is held to the limits of a run, and holds no other query up", async () => {
    const t = await table();
    await sql.query(`create table ${t}_other (id int primary key, n int not null)`);
    await sql.query(`insert into ${t}_other values (1, 0)`);
    const expr = `length(regexp_replace(title, '^(a+)\\1(a+)\\2(a+)\\3(a+)\\4b$', 'z'))`;
    const text = `select id, ${expr} as n from ${t} where owner = 36 order by id`;
    const slow = await sql.as({ settings: { statement_timeout: "200" } }).watch<{ id: number; n: number }>(text, [], { key: (r) => r.id });
    const reader = new Reader(slow);
    await reader.next();
    await same(slow, text, [], () => sql.query(`update ${t} set n = 1 where id = 36`), delta, "while it is cheap");
    const other = await sql.watch<{ id: number; n: number }>(`select id, n from ${t}_other where id = 1`);
    const started = Date.now();
    await sql.query(`update ${t} set title = repeat('a', 341) || 'b' where id = 36`);
    await sleep(50);
    await sql.query(`update ${t}_other set n = 1`);
    await other.sync({ timeout: 30_000 });
    assert.equal(other.data[0]!.n, 1);
    // Twice the limit at most: the delta's turn, and the run that follows it, a grace on a machine this may share.
    assert.ok(Date.now() - started < 5000, `another query waited ${Date.now() - started} ms`);
    await assert.rejects(async () => {
      for (;;) await reader.next(10_000);
    }, (e) => e instanceof LiveError && /ran past statement_timeout/.test(e.message));
    await other.close();
  });

  test("a target that fails on one query's row ends that query, and the others on its statement apply their changes, each probed once", async () => {
    const t = await table();
    const text = `select id, 100 / (n - 7) as x from ${t} where owner = $1 order by id`;
    const lives = await Promise.all([37, 38, 39].map((o) => sql.watch<{ id: number; x: number }>(text, [o], { key: (r) => r.id })));
    const readers = lives.map((l) => new Reader(l));
    for (const r of readers) await r.next();
    await Promise.all(lives.map((l) => l.sync()));
    // Warm, so that each of them has taken a change since the setup's invalidations.
    await sql.query(`update ${t} set n = 1 where id in (37, 38, 39)`);
    await Promise.all(lives.map((l) => l.sync()));
    // A statement that holds the worker while two commits arrive, so that one batch takes both, the first commit's queries before the second's: with no ORDER BY, it takes its row on the path, and the probe works out its 100 MB value as a run would.
    await sql.query(`create table ${t}_slow (id int primary key)`);
    const slow = await sql.watch(`select id, length(md5(repeat('x', 100000000 + id))) as s from ${t}_slow`, []);
    await slow.sync();
    const a = await server();
    await sql.query(`insert into ${t}_slow values (1)`);
    await sleep(50);
    await sql.transaction(async (tx) => {
      await tx.query(`update ${t} set n = 2 where id = 37`);
      await tx.query(`update ${t} set n = 3 where id = 39`);
    });
    await sql.query(`update ${t} set n = 7 where id = 38`);
    await assert.rejects(async () => {
      for (;;) await readers[1]!.next(10_000);
    }, (e) => e instanceof LiveError && /division by zero/.test(e.message));
    await lives[0]!.sync();
    await lives[2]!.sync();
    await slow.sync();
    const b = await server();
    if (b.delta_revalidations === a.delta_revalidations) {
      assert.deepEqual([b.reruns - a.reruns, b.deltas - a.deltas], [1, 3], "the one that failed ran, alone, and the slow one took its change");
      // The queries probed before the one that failed keep what their probes found: each row is probed once, the slow one's among them.
      assert.equal(b.probes - a.probes, 3, "no probe again");
    }
    await sameAsRun(lives[0]!.data, sql, text, [37]);
    await sameAsRun(lives[2]!.data, sql, text, [39]);
    await Promise.all([lives[0]!.close(), lives[2]!.close(), slow.close()]);
  });

  // A function can change the session without being volatile: a STABLE function can call a volatile PL/pgSQL one, which can run SET or PREPARE. Kyber refuses the volatile built-ins that would (set_config, the advisory locks, pg_notify), but not those commands, and only a rollback, or what reset_session_state undoes, takes them back. So a statement that calls a function of the database's own probes one query's keys at a time, each query in a subtransaction of its own: queries of the statement under other placeholder settings, which share its plan and take a commit's changes in one batch, never meet what another's probe left.
  test("a function of the database's own: each query on its statement probes alone, and what one identity's probe left in the session reaches no other's", async () => {
    const t = await table();
    // Each looks for what another identity left on entry, then leaves its own.
    const setting = `
      if coalesce(current_setting('app.marker', true), '') not in ('', who) then return 'saw ' || current_setting('app.marker'); end if;
      if current_setting('search_path') like '%kyber_leak_%' and current_setting('search_path') <> 'public, kyber_leak_' || who then return 'saw ' || current_setting('search_path'); end if;`;
    const ways = {
      SET: `${setting} execute format('set app.marker = %L', who); execute format('set search_path = public, %I', 'kyber_leak_' || who);`,
      "SET LOCAL": `${setting} execute format('set local app.marker = %L', who); execute format('set local search_path = public, %I', 'kyber_leak_' || who);`,
      PREPARE: `
        foreach other in array array['a', 'b', 'c'] loop
          continue when other = who;
          begin
            execute format('deallocate %I', 'kyber_leak_' || other);
            return 'saw ' || other;
          exception when invalid_sql_statement_name then
          end;
        end loop;
        begin
          execute format('prepare %I as select 1', 'kyber_leak_' || who);
        exception when duplicate_prepared_statement then
        end;`,
    };
    const as = ["a", "b", "c"].map((who) => sql.as({ settings: { "app.who": who } }));
    for (const [i, [way, leave]] of Object.entries(ways).entries()) {
      const f = `${t}_peek${i}`;
      await sql.query(`create function ${f}_leave(who text) returns text language plpgsql volatile as $$ declare other text; begin ${leave} return null; end $$`);
      await sql.query(`create function ${f}(id int) returns text language plpgsql stable as $$ begin return coalesce(${f}_leave(current_setting('app.who')), 'ok'); end $$`);
      const text = `select id, title, ${f}(id) as seen from ${t} where owner = ${i + 1} order by id`;
      const lives = await Promise.all(as.map((s) => s.watch<{ id: number; seen: string }>(text, [], { key: (r) => r.id })));
      const all = { sync: () => Promise.all(lives.map((l) => l.sync())) };
      // The first probe finds the function starting an executor of its own, which only a capture reads, and runs; from then a commit all three read is probed for each in one batch.
      await all.sync();
      await sql.query(`update ${t} set title = title || '!' where id = ${i + 1}`);
      for (const id of [i + 41, i + 81]) await costs(all, () => sql.query(`update ${t} set title = title || '!' where id = ${id}`), { reruns: 0, deltas: 3 }, `${way}: row ${id}`);
      for (const [j, live] of lives.entries()) {
        await sameAsRun(live.data, as[j]!, text, `${way}: a fresh run's, as ${"abc"[j]}`);
        assert.deepEqual(live.data.filter((r) => r.seen !== "ok"), [], `${way}: nothing another identity left`);
      }
      await Promise.all(lives.map((l) => l.close()));
    }
  });

  test("a function of the database's own that notifies, writes, or makes a temporary table: no notification outlasts a probe, and a write ends its queries with the run's error", async () => {
    const t = await table();
    const listener = postgres(db, { max: 1 });
    const heard: string[] = [];
    await listener.listen(t, (payload) => void heard.push(payload));
    try {
      // The built-ins that would lock or notify are refused wherever a live query reaches them, a body's statements included.
      await sql.query(`create function ${t}_lock(id int) returns int language plpgsql stable as $$ begin perform pg_advisory_lock(4242, id); return id; end $$`);
      await assert.rejects(sql.watch(`select id, ${t}_lock(id) from ${t} where owner = 3 order by id`, []), (e) => e instanceof LiveError && /pg_advisory_lock\(\)/.test(e.message));
      await sql.query(`create function ${t}_write(id int, n int) returns void language plpgsql volatile as $$
        begin
          execute format('notify %I, %L', '${t}', current_setting('app.who') || ' ' || id);
          if n = 99 then insert into ${t} (id, owner) values (-1, 0); end if;
          if n = 98 then create temp table kyber_leak_temp (x int); end if;
        end $$`);
      await sql.query(`create function ${t}_side(id int, n int) returns text language plpgsql stable as $$ begin perform ${t}_write(id, n); return 'ok'; end $$`);
      const as = ["a", "b"].map((who) => sql.as({ settings: { "app.who": who } }));
      for (const [owner, n, what] of [[3, 98, "a temporary table"], [4, 99, "a row"]] as const) {
        const text = `select id, title, ${t}_side(id, n) as side from ${t} where owner = ${owner} order by id`;
        const lives = await Promise.all(as.map((s) => s.watch<{ id: number }>(text, [], { key: (r) => r.id })));
        const readers = lives.map((l) => new Reader(l));
        const all = { sync: () => Promise.all(lives.map((l) => l.sync())) };
        await all.sync();
        await sql.query(`update ${t} set title = 'warm' where id = ${owner}`);
        for (const id of [owner + 40, owner + 80]) await costs(all, () => sql.query(`update ${t} set title = 'side' where id = ${id}`), { reruns: 0, deltas: 2 }, `${what}: row ${id}`);
        await sleep(200);
        assert.deepEqual(heard, [], `${what}: no notification outlasts a probe or a run`);
        // A run here, on a connection of its own, commits its notifications.
        for (const [j, live] of lives.entries()) await sameAsRun(live.data, as[j]!, text, `${what}: a fresh run's`);
        await sleep(200);
        heard.length = 0;
        // The probe meets the read-only transaction, and so does the run that follows, whose error ends each query.
        await sql.query(`update ${t} set n = ${n} where id = ${owner}`);
        for (const reader of readers)
          await assert.rejects(async () => {
            for (;;) await reader.next(10_000);
          }, (e) => e instanceof LiveError && /read-only transaction|cannot write/.test(e.message), `${what}: the write is refused`);
      }
      assert.deepEqual(await sql.query("select to_regclass('kyber_leak_temp') as made"), [{ made: null }]);
    } finally {
      await listener.end();
    }
  });

  test("a function of the database's own that raises for an identity: its queries probe, a write to the table it reads runs them, and the run's error ends the one it now refuses", async () => {
    const t = await table();
    await sql.query(`create table ${t}_members (who text primary key) with (autovacuum_enabled = false)`);
    await sql.query(`insert into ${t}_members values ('a'), ('b')`);
    await sql.query(`create function ${t}_member() returns boolean language plpgsql stable as $$
      begin
        if not exists (select from ${t}_members where who = current_setting('app.who')) then
          raise exception 'Not a member' using errcode = 'PT403';
        end if;
        return true;
      end $$`);
    const text = `select id, title from ${t} where owner = 5 and ${t}_member() order by id`;
    const [a, b] = ["a", "b"].map((who) => sql.as({ settings: { "app.who": who } })) as [typeof sql, typeof sql];
    const la = await a.watch<{ id: number }>(text, [], { key: (r) => r.id });
    const lb = await b.watch<{ id: number }>(text, [], { key: (r) => r.id });
    const rb = new Reader(lb);
    const all = { sync: () => Promise.all([la.sync(), lb.sync()]) };
    // The first probe finds the function starting an executor of its own, which only a capture reads, and runs; from then each probes, capturing what the function reads.
    await all.sync();
    await sql.query(`update ${t} set title = 'warm' where id = 5`);
    await costs(all, () => sql.query(`update ${t} set title = 'one' where id = 45`), { reruns: 0, deltas: 2 }, "both probe");
    await sameAsRun(la.data, a, text);
    await sameAsRun(lb.data, b, text);
    await sql.query(`delete from ${t}_members where who = 'b'`);
    await assert.rejects(async () => {
      for (;;) await rb.next(10_000);
    }, (e) => e instanceof LiveError && /Not a member/.test(e.message));
    await costs(la, () => sql.query(`update ${t} set title = 'two' where id = 85`), delta, "the member left probes on");
    await sameAsRun(la.data, a, text);
    await la.close();
  });

  // A run that meets a lock is put off with the commits it was to answer, and a run is what they still need: one that reached a table the query reads beside its driving table holds no change a probe could apply. A change to the driving table that comes meanwhile must not make the query's turn a probe over a result that lacks them.
  test("a run put off by a lock still runs in its turn, though a change to its driving table came meanwhile", async () => {
    await sql.query("create table delta_lk_a (id int primary key, g int not null) with (autovacuum_enabled = false)");
    await sql.query("create table delta_lk_c (x int, y int) with (autovacuum_enabled = false)");
    await sql.query("insert into delta_lk_a select i, i % 10 from generate_series(1, 40) i");
    await sql.query("insert into delta_lk_c select x, 0 from generate_series(0, 9) x");
    await sql.query("analyze delta_lk_a, delta_lk_c");
    const settings = { plan_cache_mode: "force_generic_plan", enable_hashjoin: "off", enable_mergejoin: "off", enable_memoize: "off", enable_indexscan: "off", enable_bitmapscan: "off" };
    const text = "select a.id, c.y from delta_lk_a a join delta_lk_c c on c.x = a.g order by 1, 2";
    const live = await sql.as({ settings }).watch<{ id: number; y: number }>(text, []);
    await live.sync();
    await same(live, text, [], () => sql.query("update delta_lk_a set g = g where id = 5"), delta, "a change to the driving table is probed");
    const holder = new Postgres(db, { max: 1 });
    try {
      await holder.transaction(async (tx) => {
        // The driving table locked first, so that the run the next commit needs meets the lock and is put off.
        await tx.query("lock table delta_lk_a in access exclusive mode");
        await sql.query("update delta_lk_c set y = 1 where x = 3");
        // Past kyber.rerun_lock_timeout (50 ms): the run waits that long for the lock, then is put off.
        await sleep(400);
        // A change to the driving table, which commits with the lock's release.
        await tx.query("update delta_lk_a set g = g where id = 7");
      });
      await live.sync();
      await sameAsRun(live.data, sql, text, "the result is a fresh run's: the joined table's change is in it");
    } finally {
      await holder.end();
      await live.close();
    }
  });

  test("a probe that meets a lock a migration waits for puts its query off, its changes kept, and probes once the lock is gone", async () => {
    const t = await table();
    const text = `select id, title from ${t} where owner = 33 order by id`;
    const live = await sql.watch<{ id: number }>(text, [], { key: (r) => r.id });
    const reader = new Reader(live);
    await reader.next();
    const s = await server();
    await same(live, text, [], () => sql.query(`update ${t} set title = 'a' where id = 33`), delta, "warm");
    // Its check first, a second on: one that comes while the lock waits runs the query whole once the lock is gone, the blocked change with it.
    let checked = s;
    for (const deadline = Date.now() + 10_000; checked.delta_checks === s.delta_checks && Date.now() < deadline; await sleep(100)) checked = await server();
    assert.ok(checked.delta_checks > s.delta_checks, "the warm change was checked");
    reader.drain();
    const other = await table();
    const otherText = `select id, title from ${other} where owner = 33 order by id`;
    const onOther = await sql.watch(otherText, []);
    const otherReader = new Reader(onOther);
    await otherReader.next();
    await onOther.sync();
    const side = new Postgres(db, { max: 4 });
    // Held by a transaction, so that its commit dirties the query with the lock already waiting.
    const open = (statement: string) => {
      let commit!: () => void;
      const held = new Promise<void>((r) => (commit = r));
      let ready!: () => void;
      const started = new Promise<void>((r) => (ready = r));
      const done = side.transaction(async (tx) => {
        await tx.query(statement);
        ready();
        await held;
      });
      return { started, commit: async () => (commit(), await done) };
    };
    const holder = open(`select 1 from ${t} limit 1`);
    const writer = open(`update ${t} set title = 'b' where id = 73`);
    let locking: Promise<unknown> | undefined;
    try {
      await holder.started;
      await writer.started;
      const a = await server();
      locking = side.transaction(async (tx) => await tx.query(`lock table ${t} in access exclusive mode`));
      for (let i = 0; i < 500 && (await sql.query(`select 1 from pg_locks where relation = '${t}'::regclass and not granted`)).length === 0; i++) await sleep(10);
      await writer.commit();
      await sleep(200);
      await sql.query(`update ${other} set title = 'c' where id = 33`);
      // Its sync would wait for the blocked one's commit, which comes first.
      await otherReader.next(5000);
      await sameAsRun(onOther.data, sql, otherText, "the other table's live query carried on");
      assert.equal(reader.drain().length, 0, "the blocked query shows nothing");
      await holder.commit();
      await locking;
      await live.sync();
      const b = await server();
      // The other table's query probed its change too.
      // A run in its place says which way it came: a check that met the lock, a probe that gave way, the breaker, or a client that subscribed again.
      if (b.delta_revalidations === a.delta_revalidations)
        assert.deepEqual([b.reruns - a.reruns, b.deltas - a.deltas], [0, 2], `the change was probed once the lock was gone, not run (${b.delta_checks - a.delta_checks} checks, ${b.probes - a.probes} probes, ${b.delta_breaks - a.delta_breaks} breaks, ${live.repairCount + onOther.repairCount} repairs)`);
      await sameAsRun(live.data, sql, text);
      assert.equal(live.repairCount, 0);
    } finally {
      await holder.commit();
      await writer.commit();
      await locking;
      await side.end();
      await live.close();
      await onOther.close();
    }
  });

  test("a query that took changes is held against a run, which finds nothing, and no client hears of it", async () => {
    const t = await table();
    const text = `select id, title, n from ${t} where owner = 26 order by id`;
    const live = await sql.watch<{ id: number }>(text, [], { key: (r) => r.id });
    const reader = new Reader(live);
    await reader.next();
    await live.sync();
    const a = await server();
    // A delta queues the check: a write an invalidation from elsewhere sent to a run does not, so it writes until one took.
    for (let i = 0; i < 5 && (await server()).deltas === a.deltas; i++) {
      await sql.query(`update ${t} set n = n + 1 where id = 26`);
      await live.sync();
    }
    assert.ok(reader.drain().length >= 1);
    const deadline = Date.now() + 10_000;
    let b = await server();
    while (b.delta_checks === a.delta_checks && Date.now() < deadline) {
      await sleep(100);
      b = await server();
    }
    assert.ok(b.delta_checks > a.delta_checks, "it was checked");
    const ran = await server();
    await sleep(300);
    assert.equal((await server()).reruns, ran.reruns, "a check is no rerun");
    assert.equal(b.delta_mismatches, a.delta_mismatches);
    await reader.none(100);
    assert.equal(live.repairCount, 0);
    // A query that took no change since is not checked again.
    await sleep(1500);
    const c = await server();
    await sleep(1500);
    assert.equal((await server()).delta_checks, c.delta_checks);
    await live.close();
  });

  test("a WHERE's text constant holds once the run it was classified from has freed its plan", async () => {
    const t = await table();
    const text = `select id, title from ${t} where title = 'é et plus' order by id`;
    const live = await sql.watch<{ id: number; title: string }>(text, [], { key: (r) => r.id });
    await live.sync();
    assert.deepEqual(live.data, []);
    await same(live, text, [], () => sql.query(`insert into ${t} (id, owner, title) values (5001, 1, 'é et plus')`), delta, "a row into the empty result");
    await live.close();
  });

  // A wrong built result is a bug of the delta path's: no change a commit or a catalog sweep misses can make one here. So a build for tests (-DKYBER_FAULTS) plants one, a text value built with a character too and a digest that agrees with it, which only the check can find.
  faultsTest("a result built wrong is found by the check, counted and repaired, and its statement stays on runs while the server is up", { timeout: 60_000 }, async (t) => {
    const tab = await table();
    const text = `select id, title from ${tab} where owner = 27 order by id`;
    // The worker reads the setting when it starts: one value wrong, then none.
    await admin.query("alter database kyber_test_delta set kyber.delta_faults = 1");
    await restart();
    try {
      const live = await sql.watch<{ id: number; title: string }>(text, [], { key: (r) => r.id });
      const reader = new Reader(live);
      await live.sync();
      await costs(live, () => sql.query(`update ${tab} set title = 'changed' where id = 27`), delta, "the change that is built wrong");
      const a = await server();
      const built = reader.drain().at(-1)!.value;
      assert.equal(built.find((r) => r.id === 27)?.title, "changed~", "the planted fault: the state delivered is not the result");
      assert.equal(live.repairCount, 0, "the digest agrees with it, so the client sees nothing wrong");
      const deadline = Date.now() + 20_000;
      let b = await server();
      while (b.delta_mismatches === a.delta_mismatches && Date.now() < deadline) {
        await sleep(100);
        b = await server();
      }
      assert.equal(b.delta_mismatches - a.delta_mismatches, 1, "the check found it, and counted it");
      assert.equal(b.off_path - a.off_path, 1, "and took the statement off the path");
      assert.deepEqual(b.off_path_statements[0], { statement: text, why: "check" }, "which kyber.server() names, with what found it");
      await live.sync();
      await sameAsRun(live.data, sql, text, "the run that followed repaired it");
      assert.equal(live.repairCount, 0, "the worker repaired it, not the client");
      await same(live, text, [], () => sql.query(`update ${tab} set title = 'again' where id = 67`), rerun, "off the path, its next change runs");
      await live.close();
    } finally {
      await admin.query("alter database kyber_test_delta reset kyber.delta_faults");
      await restart();
    }
  });

  faultsTest("a result built wrong on probation is never delivered: the run's is, and its statement stays on runs while the server is up", { timeout: 60_000 }, async (t) => {
    const tab = await table();
    const text = `select id, title from ${tab} where owner = 26 order by id`;
    // The worker reads the settings when it starts: one value built wrong, and each statement's first three changes on probation.
    await admin.query("alter database kyber_test_delta set kyber.delta_faults = 1");
    await admin.query("alter database kyber_test_delta set kyber.delta_probation = 3");
    await restart();
    try {
      const live = await sql.watch<{ id: number; title: string }>(text, [], { key: (r) => r.id });
      const reader = new Reader(live);
      await live.sync();
      reader.drain();
      const a = await server();
      await same(live, text, [], () => sql.query(`update ${tab} set title = 'changed' where id = 26`), rerun, "the change built wrong is run");
      const b = await server();
      assert.equal(reader.drain().at(-1)!.value.find((r) => r.id === 26)?.title, "changed", "the state delivered is the run's");
      assert.deepEqual([b.probation_failures - a.probation_failures, b.off_path - a.off_path], [1, 1], "counted, and the statement is off the path");
      assert.deepEqual(b.off_path_statements[0], { statement: text, why: "probation" }, "which kyber.server() names, with what found it");
      await same(live, text, [], () => sql.query(`update ${tab} set title = 'again' where id = 66`), rerun, "off the path, it runs");
      // A new worker, with no fault planted: the statement stays off, and another goes through its probation and onto the path.
      await admin.query("alter database kyber_test_delta reset kyber.delta_faults");
      await restart();
      await live.sync();
      await same(live, text, [], () => sql.query(`update ${tab} set title = 'still' where id = 106`), rerun, "a new worker keeps it off");
      const other = `select id, title from ${tab} where owner = 25 order by id`;
      const second = await sql.watch(other, []);
      await second.sync();
      const c = await server();
      for (const id of [25, 65, 105]) await same(second, other, [], () => sql.query(`update ${tab} set title = 'p${id}' where id = ${id}`), rerun, `change ${id} on probation`);
      const d = await server();
      assert.deepEqual([d.probation_passes - c.probation_passes, d.probation_failures - c.probation_failures], [3, 0], "each agreed with its run");
      await same(second, other, [], () => sql.query(`update ${tab} set title = 'on' where id = 145`), delta, "after its probation, it is on the path");
      await second.close();
      await live.close();
    } finally {
      await admin.query("alter database kyber_test_delta reset kyber.delta_faults");
      await admin.query("alter database kyber_test_delta set kyber.delta_probation = 0");
      await restart();
    }
  });

  test("a worker with nothing else to do checks what took changes before its time, a statement's queries as one family", { timeout: 60_000 }, async () => {
    const tab = await table();
    const text = `select id, title from ${tab} where owner = $1 order by id`;
    // A check period no test waits out: what checks these results is the scrub.
    await admin.query("alter database kyber_test_delta set kyber.delta_check_seconds = 600");
    await admin.query("alter database kyber_test_delta set kyber.delta_scrub_share = 5");
    // A family runs the generic plan, which the plan cache would choose only after five runs.
    await admin.query("alter database kyber_test_delta set plan_cache_mode = force_generic_plan");
    await restart();
    try {
      // A scrub turn takes a statement's queries until their last runs add up to a millisecond (KYBER_SCRUB_SLICE_MS): where the first ran in less, a
      // second joins it and they run as a family; where each took that or more, as on a sanitized build, each is checked alone, as a check that can
      // give way to a commit. Each query's last run is its first, timed here one at a time: the change below reaches each on the path.
      const lives: Awaited<ReturnType<typeof sql.watch>>[] = [];
      const ms: number[] = [];
      for (const o of [21, 22, 23]) {
        const before = await server();
        const live = await sql.watch(text, [o]);
        await live.sync();
        ms.push((await server()).run_ms - before.run_ms);
        lives.push(live);
      }
      const together = Math.max(...ms) < 0.8;
      const alone = Math.min(...ms) >= 1.25;
      // Those that took a write's change while another ran are checked for it before the write comes again, which they take again and are checked for again.
      const checked = async (took: number, after: Server) => {
        for (const deadline = Date.now() + 10_000; (await server()).delta_checks - after.delta_checks < took && Date.now() < deadline; ) await sleep(20);
      };
      const a = await byPath(() => sql.query(`update ${tab} set title = title || '.' where id in (21, 22, 23)`), () => Promise.all(lives.map((l) => l.sync())), 3, "the change the scrub is to check", checked);
      // The scrub can come before the sync returns: everything is counted from before the change.
      let c = await server();
      assert.equal(c.deltas - a.deltas, 3, "each took its change on the path");
      for (const deadline = Date.now() + 10_000; c.delta_checks - a.delta_checks < 3 && Date.now() < deadline; await sleep(20)) c = await server();
      assert.equal(c.delta_checks - a.delta_checks, 3, "each was checked, long before its period");
      assert.ok(c.scrubs - a.scrubs >= 3, "by the scrub");
      if (together) assert.ok(c.families - a.families >= 1, `those due together in one family, their runs ${ms.map((m) => m.toFixed(2))} ms`);
      if (alone) assert.equal(c.families - a.families, 0, `each alone, its run the scrub's slice or more: ${ms.map((m) => m.toFixed(2))} ms`);
      assert.equal(c.delta_mismatches, a.delta_mismatches);
      await Promise.all(lives.map((l) => l.close()));
    } finally {
      await admin.query("alter database kyber_test_delta set kyber.delta_check_seconds = 1");
      await admin.query("alter database kyber_test_delta set kyber.delta_scrub_share = 0");
      await admin.query("alter database kyber_test_delta reset plan_cache_mode");
      await restart();
    }
  });

  faultsTest("a result built wrong on probation for one role takes the statement off the path for every role at once", { timeout: 60_000 }, async (t) => {
    const tab = await table();
    // The reader sees only rows with no title, so no probe of its finds a text value to build wrong; the member sees them all.
    await sql.query(`update ${tab} set title = null where owner = 21 and id % 80 = 21`);
    await sql.query(`alter table ${tab} enable row level security`);
    await sql.query(`create policy titles on ${tab} using (title is null or current_user <> 'kyber_delta_reader')`);
    await sql.query("grant usage on schema public to kyber_delta_reader, kyber_delta_member");
    await sql.query(`grant select on ${tab} to kyber_delta_reader, kyber_delta_member`);
    const text = `select id, title from ${tab} where owner = 21 order by id`;
    const asReader = sql.as({ role: "kyber_delta_reader" });
    const asMember = sql.as({ role: "kyber_delta_member" });
    await admin.query("alter database kyber_test_delta set kyber.delta_faults = 1");
    await admin.query("alter database kyber_test_delta set kyber.delta_probation = 2");
    await restart();
    try {
      const b = await asReader.watch<{ id: number; title: string | null }>(text, []);
      await b.sync();
      // Two changes the reader sees, on rows with no title: its probation passes, and no fault is spent.
      for (const id of [21, 101]) await costs(b, () => sql.query(`update ${tab} set title = null where id = ${id}`), rerun, `the reader's probation, ${id}`);
      await sameAsRun(b.data, asReader, text);
      const a = await asMember.watch<{ id: number; title: string | null }>(text, []);
      await a.sync();
      const before = await server();
      // A change the member sees with its title: the member's probation finds the planted fault.
      await sql.query(`update ${tab} set title = 'changed' where id = 61`);
      await a.sync();
      await b.sync();
      let after = await server();
      for (const deadline = Date.now() + 5000; after.delta_queries > 0 && Date.now() < deadline; await sleep(20)) after = await server();
      assert.equal(after.probation_failures - before.probation_failures, 1, "the member's probation caught it");
      assert.equal(after.delta_queries, 0, "and neither query is on the path, the reader's no more than the member's");
      await costs(b, () => sql.query(`update ${tab} set title = null where id = 181`), { reruns: 2, deltas: 0 }, "a change both read runs for both");
      await a.sync();
      await sameAsRun(b.data, asReader, text);
      await sameAsRun(a.data, asMember, text);
      await Promise.all([a.close(), b.close()]);
    } finally {
      await admin.query("alter database kyber_test_delta reset kyber.delta_faults");
      await admin.query("alter database kyber_test_delta set kyber.delta_probation = 0");
      await restart();
    }
  });

  // A check whose run an invalidation of what it read met proves nothing either way, and its query runs instead: a run the invalidation cost, which the worker counts so, as it does a probe's or another run's. One of a table it never read leaves the check standing, and so does another database's row, which every CREATE, DROP and ALTER DATABASE on the server writes, and every VACUUM that moves a database's frozen xid.
  faultsTest("a check an invalidation of its own table meets sends its query to a run, counted as one an invalidation cost, and one of another table or another database's row costs nothing, which a build with -DKYBER_FAULTS pauses a check to show", { timeout: 60_000 }, async (t) => {
    const tab = await table();
    const other = await table();
    const elsewhere = "kyber_test_delta_other";
    const text = `select id, title from ${tab} where owner = 19 order by id`;
    // A row each ANALYZE below will count, written before the query starts: an ANALYZE that finds the statistics as they were sends no invalidation.
    for (const each of [tab, other]) await sql.query(`insert into ${each} (id, owner) values (900001, 0)`);
    await admin.query(`drop database if exists ${elsewhere}`);
    await admin.query(`create database ${elsewhere} template template0`);
    await admin.query("alter database kyber_test_delta set kyber.check_pause = 2000");
    await restart();
    try {
      const live = await sql.watch(text, []);
      await live.sync();
      const pausing = async () => (await admin.query("select 1 from pg_stat_activity where datname = 'kyber_test_delta' and backend_type = 'kyber worker' and query = 'kyber.check_pause' and wait_event = 'PgSleep'")).length > 0;
      /** A change by the path, whose check comes a second later and counts the invalidations taken in, then `write` once the check is seen in its pause: the check's run takes its invalidation in. A check that ended unseen, the test held up longer than the pause, is followed by another change's. */
      const checked = async (title: string, write: () => PromiseLike<unknown>) => {
        let a: Server | undefined;
        for (let i = 0; a === undefined; i++) {
          const seen = await byPath((n) => sql.query(`update ${tab} set title = '${title} ${i}.${n}' where id = 19`), () => live.sync(), 1, "a change by the path, whose check comes a second later");
          let paused = false;
          for (const deadline = Date.now() + 15_000; !(paused = await pausing()) && (await server()).delta_checks === seen.delta_checks && Date.now() < deadline; ) await sleep(10);
          const now = await server();
          if (paused && now.delta_checks === seen.delta_checks) a = now;
          else assert.ok(i < 3, `${title}: its check seen in its pause, not ${now.delta_checks - seen.delta_checks} ended unseen`);
        }
        await write();
        let b = await server();
        for (const deadline = Date.now() + 10_000; b.delta_checks === a.delta_checks && Date.now() < deadline; await sleep(50)) b = await server();
        await live.sync();
        b = await server();
        assert.equal(b.delta_checks - a.delta_checks, 1, "the check came");
        assert.equal(b.deltas, a.deltas);
        assert.equal(b.delta_mismatches, a.delta_mismatches);
        await sameAsRun(live.data, sql, text);
        return { reruns: b.reruns - a.reruns, revalidations: b.delta_revalidations - a.delta_revalidations };
      };
      assert.deepEqual(await checked("checked", () => sql.query(`analyze ${other}`)), { reruns: 0, revalidations: 0 }, "another table's statistics moving left the check standing");
      // From a session of another database, so that the check has no commit here to give way to.
      assert.deepEqual(await checked("checked beside another database", () => admin.query(`alter database ${elsewhere} connection limit 5`)), { reruns: 0, revalidations: 0 }, "another database's row moving left it standing too");
      assert.deepEqual(await checked("checked again", () => sql.query(`analyze ${tab}`)), { reruns: 1, revalidations: 1 }, "its own table's sent the query to a run, which the worker counted as one an invalidation cost");
      await live.close();
    } finally {
      await admin.query("alter database kyber_test_delta reset kyber.check_pause");
      await restart();
      await admin.query(`drop database if exists ${elsewhere}`);
    }
  });

  // A check changes nothing and sends nothing, so a commit that lands while it reads a large result goes first: the check stops, and runs whole once the worker is free.
  faultsTest("a check gives way to a commit that lands while it runs, and runs whole after it, the scrub's too", { timeout: 90_000 }, async (t) => {
    const [{ preloaded, version }] = (await sql.query<{ preloaded: boolean; version: number }>(
      "select (kyber.server()::json->>'preloaded')::boolean as preloaded, current_setting('server_version_num')::int as version",
    )) as [{ preloaded: boolean; version: number }];
    // A check in its time, a second after a change; then the scrub's, as soon as the worker is free, with the check in its time a minute off.
    // Each reads every row, more than a check reads before it looks for a commit. The third returns 100 rows, fewer than that, each after
    // a fifth of a millisecond of md5: only the timeout that looks every millisecond can stop it, preloaded on a primary from Postgres 15.
    for (const { what, settings, rows } of [
      { what: "a check in its time", settings: [], rows: "" },
      { what: "the scrub's", settings: ["kyber.delta_check_seconds = 60", "kyber.delta_scrub_share = 50"], rows: "" },
      { what: "a check whose rows come slowly", settings: [], rows: "where owner in (19, 20) and length(md5(repeat(title, 20000))) > 0" },
    ]) {
      if (rows && (!preloaded || version < 150000)) {
        t.diagnostic(`${what}: skipped, since only a preloaded primary from Postgres 15 looks for a commit every millisecond`);
        continue;
      }
      const tab = await table();
      const text = `select id, title from ${tab} ${rows} order by id`;
      await admin.query("alter database kyber_test_delta set kyber.check_pause = 2000");
      for (const each of settings) await admin.query(`alter database kyber_test_delta set ${each}`);
      await restart();
      try {
        const live = await sql.watch(text, []);
        await live.sync();
        // A change the path takes, then the commit once its check is seen in kyber.check_pause. A check that ended unseen, the test held up longer than the pause, is followed by another change's.
        const pausing = async () => (await admin.query("select 1 from pg_stat_activity where datname = 'kyber_test_delta' and backend_type = 'kyber worker' and query = 'kyber.check_pause' and wait_event = 'PgSleep'")).length > 0;
        let a: Server | undefined;
        for (let i = 0; a === undefined; i++) {
          const seen = await byPath((n) => sql.query(`update ${tab} set title = 'checked ${i}.${n}' where id = 19`), () => live.sync(), 1, `${what}: a change by the path, whose check comes after`);
          let paused = false;
          for (const deadline = Date.now() + 15_000; !(paused = await pausing()) && (await server()).delta_checks === seen.delta_checks && Date.now() < deadline; ) await sleep(10);
          const now = await server();
          if (paused && now.delta_checks === seen.delta_checks) a = now;
          else assert.ok(i < 3, `${what}: its check seen in its pause, not ${now.delta_checks - seen.delta_checks} ended unseen`);
        }
        await sql.query(`update ${tab} set title = 'while it is checked' where id = 20`);
        await live.sync({ timeout: 10_000 });
        const b = await server();
        assert.equal(b.delta_checks, a.delta_checks, `${what}: the commit was delivered before the check ended`);
        assert.equal(b.deltas - a.deltas, 1, `${what}: by the path, not ${b.reruns - a.reruns} runs (${b.delta_revalidations - a.delta_revalidations} an invalidation's)`);
        let c = b;
        for (const deadline = Date.now() + 15_000; c.delta_checks === a.delta_checks && Date.now() < deadline; await sleep(50)) c = await server();
        assert.equal(c.delta_checks - a.delta_checks, 1, `${what}: the check ran whole once the worker was free`);
        assert.equal(c.delta_mismatches, a.delta_mismatches);
        assert.equal(c.reruns, a.reruns, `${what}: and sent nothing to a run`);
        await sameAsRun(live.data, sql, text);
        await live.close();
      } finally {
        await admin.query("alter database kyber_test_delta reset kyber.check_pause");
        await admin.query("alter database kyber_test_delta set kyber.delta_check_seconds = 1");
        await admin.query("alter database kyber_test_delta set kyber.delta_scrub_share = 0");
        await restart();
      }
    }
  });

  test("the scrub goes round again: a query checked once is checked again each period, with no change since", { timeout: 60_000 }, async () => {
    const tab = await table();
    const text = `select id, title from ${tab} where owner = 23 order by id`;
    // A missed change leaves no change to queue a check by: only going round finds what it left.
    await admin.query("alter database kyber_test_delta set kyber.delta_scrub_share = 5");
    await restart();
    try {
      const live = await sql.watch(text, []);
      const a = await byPath((i) => sql.query(`update ${tab} set title = 'once ${i}' where id = 23`), () => live.sync(), 1, "the change that puts it in the scrub's rounds");
      let b = await server();
      for (const deadline = Date.now() + 10_000; b.delta_checks - a.delta_checks < 1 && Date.now() < deadline; await sleep(20)) b = await server();
      assert.equal(b.deltas - a.deltas, 1);
      await sleep(3500);
      const c = await server();
      assert.ok(c.delta_checks - b.delta_checks >= 2, `checked ${c.delta_checks - b.delta_checks} times more in 3.5 s of a 1 s period, with no change`);
      assert.equal(c.delta_mismatches, a.delta_mismatches);
      await live.close();
    } finally {
      await admin.query("alter database kyber_test_delta set kyber.delta_scrub_share = 0");
      await restart();
    }
  });

  faultsTest("the scrub's rounds go past queries they cannot take, which a build with -DKYBER_FAULTS looks at four of", { timeout: 60_000 }, async (t) => {
    const tab = await table();
    // Five queries whose runs take a batch's time or more, which the scrub never takes, ahead of a cheap one in the rounds.
    const slow = `select id, length(md5(repeat(title, 200000))) as l from ${tab} where owner = $1 order by id`;
    const cheap = `select id, title from ${tab} where owner = 30 order by id`;
    await admin.query("alter database kyber_test_delta set kyber.delta_scrub_share = 5");
    await restart();
    try {
      const slows = await Promise.all([31, 32, 33, 34, 35].map((o) => sql.watch(slow, [o])));
      await Promise.all(slows.map((l) => l.sync()));
      for (const o of [31, 32, 33, 34, 35]) await sql.query(`update ${tab} set n = n + 1 where id = ${o}`);
      await Promise.all(slows.map((l) => l.sync()));
      // Their checks come in their period, after which they stand at the head of the rounds, due again in a second.
      await sleep(1500);
      const live = await sql.watch(cheap, []);
      await live.sync();
      await sql.query(`update ${tab} set n = n + 1 where id = 30`);
      await live.sync();
      await sleep(1000);
      const a = await server();
      await sleep(3000);
      const b = await server();
      assert.ok(b.delta_checks - a.delta_checks >= 2, `the cheap query was checked ${b.delta_checks - a.delta_checks} times in 3 s of a 1 s period, behind five the scrub cannot take`);
      await Promise.all([live.close(), ...slows.map((l) => l.close())]);
    } finally {
      await admin.query("alter database kyber_test_delta set kyber.delta_scrub_share = 0");
      await restart();
    }
  });

  faultsTest("a result built wrong is repaired by the scrub within moments, not a check period, and its statement stays on runs", { timeout: 60_000 }, async (t) => {
    const tab = await table();
    const text = `select id, title from ${tab} where owner = 24 order by id`;
    await admin.query("alter database kyber_test_delta set kyber.delta_faults = 1");
    await admin.query("alter database kyber_test_delta set kyber.delta_check_seconds = 600");
    await admin.query("alter database kyber_test_delta set kyber.delta_scrub_share = 5");
    await restart();
    try {
      const live = await sql.watch<{ id: number; title: string }>(text, [], { key: (r) => r.id });
      await live.sync();
      const a = await server();
      const started = Date.now();
      await sql.query(`update ${tab} set title = 'changed' where id = 24`);
      let b = a;
      for (const deadline = Date.now() + 20_000; b.delta_mismatches === a.delta_mismatches && Date.now() < deadline; await sleep(20)) b = await server();
      assert.equal(b.delta_mismatches - a.delta_mismatches, 1, "a scrub found it");
      assert.ok(Date.now() - started < 10_000, `within moments: ${Date.now() - started} ms`);
      assert.equal(b.off_path - a.off_path, 1, "and took the statement off the path");
      assert.deepEqual(b.off_path_statements[0], { statement: text, why: "scrub" }, "which kyber.server() names, with what found it");
      await live.sync();
      await sameAsRun(live.data, sql, text, "and the run that followed repaired it");
      await same(live, text, [], () => sql.query(`update ${tab} set title = 'again' where id = 64`), rerun, "off the path, its next change runs");
      await live.close();
    } finally {
      await admin.query("alter database kyber_test_delta reset kyber.delta_faults");
      await admin.query("alter database kyber_test_delta set kyber.delta_check_seconds = 1");
      await admin.query("alter database kyber_test_delta set kyber.delta_scrub_share = 0");
      await restart();
    }
  });

  // TRUNCATE and the table-rewriting forms of ALTER TABLE are not MVCC-safe: once one commits, a scan under an older snapshot reads the table's new storage. A probe whose snapshot does not show it would work a change out against rows that were never so. So a probe gives way to a run when a message since its batch's snapshot names a relation it reads, or names none; one of a table it does not read costs it nothing.
  faultsTest("a probe reads nothing a TRUNCATE or a table rewrite left after its batch's snapshot, in a joined table or a partition, and goes on past a table it does not read, which a build with -DKYBER_FAULTS pauses a probe to show", { timeout: 120_000 }, async (t) => {
    await sql.query("create table delta_tr_a (id int primary key, g int not null) with (autovacuum_enabled = false)");
    await sql.query("create table delta_tr_c (x int, y int) with (autovacuum_enabled = false)");
    await sql.query("create table delta_tr_p (x int, y int) partition by range (x)");
    await sql.query("create table delta_tr_p_lo partition of delta_tr_p for values from (0) to (5) with (autovacuum_enabled = false)");
    await sql.query("create table delta_tr_p_hi partition of delta_tr_p for values from (5) to (10) with (autovacuum_enabled = false)");
    await sql.query("create table delta_tr_other (x int) with (autovacuum_enabled = false)");
    await sql.query("insert into delta_tr_a select i, i % 10 from generate_series(1, 40) i");
    await sql.query("analyze delta_tr_a");
    // A nested loop over both, on its generic plan: the probe's shape.
    const settings = { plan_cache_mode: "force_generic_plan", enable_hashjoin: "off", enable_mergejoin: "off", enable_memoize: "off", enable_indexscan: "off", enable_bitmapscan: "off" };
    // What commits while the probe is paused, in the table it joins, and the rows the join has after it: a run, or a probe that goes on.
    const cases = [
      { joined: "delta_tr_c", ddl: ["truncate delta_tr_c"], after: 0, probed: false },
      { joined: "delta_tr_c", ddl: ["alter table delta_tr_c alter column y type int using y"], after: 40, probed: false },
      { joined: "delta_tr_p", ddl: ["truncate delta_tr_p_lo"], after: 20, probed: false },
      { joined: "delta_tr_p", ddl: ["truncate delta_tr_p"], after: 0, probed: false },
      { joined: "delta_tr_p", ddl: ["alter table delta_tr_p alter column y type int using y"], after: 40, probed: false },
      // A function names no relation: what it changes, the probe may read.
      { joined: "delta_tr_c", ddl: ["create function delta_tr_f() returns int language sql immutable as 'select 1'"], after: 40, probed: false },
      // An ANALYZE that moves a table's statistics, as autovacuum's does: a table the probe does not read.
      { joined: "delta_tr_c", ddl: ["insert into delta_tr_other values (1)", "analyze delta_tr_other"], after: 40, probed: true },
    ];
    await admin.query("alter database kyber_test_delta set kyber.probe_pause = 1000");
    await restart();
    try {
      for (const { joined, ddl, after, probed } of cases) {
        const what = ddl.join("; ");
        for (let attempt = 0; ; attempt++) {
          await sql.query(`delete from ${joined}`);
          await sql.query(`insert into ${joined} select x, 0 from generate_series(0, 9) x`);
          const text = `select a.id, c.y from delta_tr_a a join ${joined} c on c.x = a.g order by 1, 2`;
          const live = await sql.as({ settings }).watch<{ id: number; y: number }>(text, []);
          const reader = new Reader(live);
          await live.sync();
          assert.equal(live.data.length, 40);
          await same(live, text, [], () => sql.query("update delta_tr_a set g = g where id = 5"), delta, `${what}: a change by the path, its probe paused`);
          reader.drain();
          const a = await server();
          // The change commits, the worker takes its batch's snapshot and pauses before its probe; the rest commits meanwhile.
          await sql.query("update delta_tr_a set g = g where id = 7");
          await sleep(300);
          for (const statement of ddl) await sql.query(statement);
          await live.sync();
          const states = reader.drain().map((b) => b.value.length);
          const b = await server();
          assert.equal(live.data.length, after, `${what}: reflected`);
          assert.ok(states.every((n) => n === 40 || n === after), `${what}: every state delivered is one Postgres returned, all 40 rows or ${after}: ${JSON.stringify(states)}`);
          // A message nothing here sent, which names no relation (one that empties the caches, as a queue that filled while the probe was paused does), sends the probe to a run counted as an invalidation's: the case is made again.
          if (probed && b.deltas === a.deltas && b.delta_revalidations > a.delta_revalidations && attempt < 3) {
            await live.close();
            continue;
          }
          assert.equal(b.deltas - a.deltas, probed ? 1 : 0, probed ? `${what}: the probe went on` : `${what}: the change after the snapshot went to a run`);
          // A run an invalidation cost is counted as one, which a test that counts what a change cost allows for.
          if (!probed) assert.ok(b.delta_revalidations > a.delta_revalidations, `${what}: the run it gave way to is counted as an invalidation's`);
          await live.close();
          break;
        }
      }
    } finally {
      await admin.query("alter database kyber_test_delta reset kyber.probe_pause");
      await sql.query("drop function if exists delta_tr_f()");
      await restart();
    }
  });

  // ALTER TYPE writes a composite type's attributes in the type's own relation, which no probe reads. A probe after it returns its row in the type's new shape, and that row would stand beside rows kept in the old one: a result Postgres never returned. So a probe gives way to a message that names the relation of a composite type in its values, too.
  faultsTest("a probe puts no row in a composite type's new shape beside rows kept in the old one, which a build with -DKYBER_FAULTS pauses a probe to show", { timeout: 60_000 }, async (t) => {
    await sql.query("create type delta_ty_t as (a int, b int)");
    await sql.query("create type delta_ty_other as (a int, b int)");
    await sql.query("create table delta_ty (id int primary key, g int not null, v delta_ty_t not null) with (autovacuum_enabled = false)");
    await sql.query("insert into delta_ty select i, i % 4, row(i, 0)::delta_ty_t from generate_series(1, 40) i");
    await sql.query("create index on delta_ty (g)");
    await sql.query("analyze delta_ty");
    const text = "select id, v from delta_ty where g = $1 order by id";
    // What commits while the probe is paused: the type in the query's values, or one it has nothing of.
    const cases = [
      { ddl: "alter type delta_ty_other add attribute z int", probed: true },
      { ddl: "alter type delta_ty_t add attribute z int", probed: false },
    ];
    await admin.query("alter database kyber_test_delta set kyber.probe_pause = 1000");
    await restart();
    try {
      for (const { ddl, probed } of cases) {
        const live = await sql.watch<{ id: number; v: string }>(text, [1]);
        const reader = new Reader(live);
        await live.sync();
        assert.equal(live.data.length, 10);
        await same(live, text, [1], () => sql.query("update delta_ty set v = v where id = 5"), delta, `${ddl}: a change by the path, its probe paused`);
        reader.drain();
        const a = await server();
        // The change commits, the worker takes its batch's snapshot and pauses before its probe; the type changes meanwhile.
        await sql.query("update delta_ty set v = v where id = 9");
        await sleep(300);
        await sql.query(ddl);
        await live.sync();
        const shapes = reader.drain().map((b) => [...new Set(b.value.map((r) => r.v.split(",").length))]);
        const b = await server();
        await sameAsRun(live.data, sql, text, [1], `${ddl}: the result is a fresh run's`);
        assert.ok(shapes.every((s) => s.length === 1), `${ddl}: every state delivered has all its rows in one shape of the type: ${JSON.stringify(shapes)}`);
        assert.equal(b.deltas - a.deltas, probed ? 1 : 0, probed ? `${ddl}: the probe went on` : `${ddl}: the change after the snapshot went to a run`);
        if (!probed) assert.ok(b.delta_revalidations > a.delta_revalidations, `${ddl}: the run it gave way to is counted as an invalidation's`);
        await live.close();
      }
    } finally {
      await admin.query("alter database kyber_test_delta reset kyber.probe_pause");
      await restart();
    }
  });

  // A query can leave the path in the middle of a batch, while still among those a later probe of its kept plan is to work out: a run of it that keeps no seed (one an invalidation met) leaves it. When that probe gives way, the queries it was to work out go to runs, the one off the path among them.
  faultsTest("a probe that gives way with a query of its batch off the path sends them all to runs, which a build with -DKYBER_FAULTS plants", { timeout: 60_000 }, async (t) => {
    const tab = await table();
    const text = `select id, title, n from ${tab} where owner = $1 order by id`;
    await admin.query("alter database kyber_test_delta set kyber.probe_faults = 1");
    // No query is held back after its run: one held back takes its change in a later batch, by a probe of its own, and the fault is planted only in a probe of two.
    await admin.query("alter database kyber_test_delta set kyber.rerun_max_share = 100");
    await restart();
    try {
      // Two queries of one statement, whose changes one commit makes: one probe works out both.
      const lives = await Promise.all([32, 33].map((o) => sql.watch<{ id: number }>(text, [o], { key: (r) => r.id })));
      await Promise.all(lives.map((l) => l.sync()));
      const write = async (what: string) => {
        const a = await server();
        await sql.query(`update ${tab} set n = n + 1 where owner in (32, 33) and id < 100`);
        await Promise.all(lives.map((l) => l.sync()));
        const b = await server();
        assert.equal(b.worker, a.worker, `${what}: the worker lived through it`);
        for (const [i, o] of [32, 33].entries()) await sameAsRun(lives[i]!.data, sql, text, [o], `${what}: owner ${o}'s result is a fresh run's`);
        return { deltas: b.deltas - a.deltas, revalidated: b.delta_revalidations !== a.delta_revalidations };
      };
      const first = await write("the probe that gives way");
      assert.equal(first.deltas, 0, "the probe gave way: both ran");
      // The fault is spent on the probe that gave way, so one probe works out the next change for both. A run an invalidation caused instead, which the worker counts, leaves it planted.
      if (!first.revalidated) assert.equal((await write("the next change")).deltas, 2, "the fault was planted in the first change's probe: the path works out the next");
      await Promise.all(lives.map((l) => l.close()));
    } finally {
      await admin.query("alter database kyber_test_delta reset kyber.probe_faults");
      await admin.query(`alter database kyber_test_delta set kyber.rerun_max_share = ${share}`);
      await restart();
    }
  });

  test("a virtual generated column is worked out by a run: a change holds NULL for it", async () => {
    const [{ v }] = (await sql.query<{ v: number }>("select current_setting('server_version_num')::int as v")) as [{ v: number }];
    if (v < 180000) return;
    await sql.query("create table delta_virtual (id int primary key, a int, g int generated always as (a * 2) virtual, s int generated always as (a * 3) stored)");
    await sql.query("insert into delta_virtual (id, a) values (1, 1)");
    for (const text of ["select id, g from delta_virtual order by id", "select id, s from delta_virtual where g > 0 order by id", "select id, g, s from delta_virtual order by g, id"]) {
      const live = await sql.watch<Record<string, number>>(text, []);
      await sql.query("insert into delta_virtual (id, a) values (2, 2)");
      await live.sync();
      await sameAsRun(live.data, sql, text, text);
      await sql.query("delete from delta_virtual where id = 2");
      await live.sync();
      await live.close();
    }
    // A stored one needs no run.
    const live = await sql.watch<Record<string, number>>("select id, s from delta_virtual order by id", []);
    await sql.query("insert into delta_virtual (id, a) values (2, 2)");
    await live.sync();
    await sameAsRun(live.data, sql, "select id, s from delta_virtual order by id");
    await live.close();
  });

  test("a join: the probe reads a new partner, and its read set hears of that partner's changes", async () => {
    await sql.query("create table delta_org (id int primary key, name text) with (autovacuum_enabled = false)");
    await sql.query("create table delta_item (id int primary key, owner int not null, org int) with (autovacuum_enabled = false)");
    await sql.query("create index on delta_item (owner)");
    await sql.query("insert into delta_org select g, 'org' || g from generate_series(1, 2000) g");
    await sql.query("insert into delta_item select g, g % 3, 1 from generate_series(1, 300) g");
    await sql.query("analyze delta_org, delta_item");
    const text = "select i.id, o.name from delta_item i join delta_org o on o.id = i.org where i.owner = 1 order by i.id";
    // A nested loop: the partners a run reads are the ones its rows probed, by key.
    const live = await sql.as({ settings: { enable_hashjoin: "off", enable_mergejoin: "off", enable_seqscan: "off" } }).watch<{ id: number }>(text, [], { key: (r) => r.id });
    await same(live, text, [], () => sql.query("update delta_item set org = 2 where id = 1"), delta, "a row of the driving table, to a partner its run read");
    await same(live, text, [], () => sql.query("update delta_item set org = 3 where id = 4"), delta, "to a partner no run read");
    await same(live, text, [], () => sql.query("update delta_org set name = 'drei' where id = 3"), delta, "that partner changed (secondary probe)");
    await same(live, text, [], () => sql.query("update delta_org set name = 'zwei' where id = 2"), delta, "a partner its run read, changed (secondary probe)");
    await same(live, text, [], () => sql.query("update delta_org set name = 'far' where id = 1500"), nothing, "a partner nobody read");
    await same(live, text, [], () => sql.query("delete from delta_org where id = 3"), delta, "a partner gone (secondary probe)");
    await same(live, text, [], () => sql.query("update delta_item set org = 9 where id = 7"), delta, "to no partner");
    await live.close();
  });

  // What a probe read beside the driving table joins its query's read set, and the probe carries on from an error there. The error may cost that query a run, and nothing else: no result delivered before its reads are watched, no later change to them missed, and nothing left in the indexes of memory the read set's end frees. The build fails each allocating call of an addition in turn, until one goes through.
  faultsTest("an error at any step of adding a probe's reads to a read set sends its query to a run, which a build with -DKYBER_FAULTS plants", { timeout: 120_000 }, async () => {
    // The commit ring wakes a query by the locks its probes took, and adds nothing to a read set.
    if (ring) return;
    await sql.query("create table delta_maker (id int primary key, name text) with (autovacuum_enabled = false)");
    await sql.query("create table delta_made (id int primary key, owner int not null, maker int) with (autovacuum_enabled = false)");
    await sql.query("create index on delta_made (owner)");
    await sql.query("insert into delta_maker select g, 'maker' || g from generate_series(1, 2000) g");
    await sql.query("insert into delta_made select g, g % 3, g from generate_series(1, 300) g");
    await sql.query("analyze delta_maker, delta_made");
    await admin.query("alter database kyber_test_delta set kyber.rerun_max_share = 100");
    await admin.query("alter database kyber_test_delta set kyber.rerun_lock_timeout = 10");
    try {
      const text = "select i.id, o.name from delta_made i join delta_maker o on o.id = i.maker where i.owner = $1 order by i.id";
      const nested = sql.as({ settings: { enable_hashjoin: "off", enable_mergejoin: "off", enable_seqscan: "off" } });
      // The worker has a query that met a lock's timeout try again, where any other error sends it to a run.
      for (const [mode, error, from] of [[1, "out of memory", 1000], [2, "a lock's timeout", 1500]] as const) {
        await admin.query(`alter database kyber_test_delta set kyber.extend_faults = ${mode}`);
        await restart();
        // The second is in the same lists of the indexes, so whatever the first leaves there, its changes walk past.
        const [live, beside] = await Promise.all([1, 2].map((o) => nested.watch<{ id: number }>(text, [o], { key: (r) => r.id })));
        const check = async (what: string) => {
          await Promise.all([live!.sync(), beside!.sync()]);
          await sameAsRun(live!.data, sql, text, [1], `${error}, ${what}`);
          await sameAsRun(beside!.data, sql, text, [2], `${error}, ${what}, the query beside it`);
        };
        await check("at first");
        const first = await server();
        let last = first;
        for (let maker = from; ; maker++) {
          const a = last;
          await sql.query("update delta_made set maker = $1 where id = 1", [maker]);
          await check(`maker ${maker}, which no run read`);
          const b = await server();
          await sql.query("update delta_maker set name = name || '!' where id = any($1)", [[maker, 2]]);
          await check(`maker ${maker}, changed`);
          last = await server();
          assert.equal(last.worker, first.worker, `${error}, maker ${maker}: the worker lived through it`);
          if (b.deltas > a.deltas) break;
          assert.ok(b.reruns > a.reruns, `${error}, maker ${maker}: it cost a run`);
        }
        // An addition here makes 18 allocating calls, each of which failed once and cost a run.
        assert.ok(last.reruns - first.reruns >= 15, `${error}, every step failed once: ${last.reruns - first.reruns} runs`);
        await Promise.all([live!.close(), beside!.close()]);
      }
    } finally {
      await admin.query("alter database kyber_test_delta reset kyber.extend_faults");
      await admin.query("alter database kyber_test_delta reset kyber.rerun_lock_timeout");
      await admin.query(`alter database kyber_test_delta set kyber.rerun_max_share = ${share}`);
      await restart();
    }
  });

  test("a policy's subquery under a family of identities: each probe is its own identity's", async () => {
    await sql.query("create table delta_member (room int, u int, primary key (room, u)) with (autovacuum_enabled = false)");
    await sql.query("create table delta_msg (id int primary key, room int not null, body text) with (autovacuum_enabled = false)");
    await sql.query("create index on delta_msg (room, id)");
    await sql.query("alter table delta_msg enable row level security");
    await sql.query("create policy member on delta_msg using (exists (select 1 from delta_member m where m.room = delta_msg.room and m.u = current_setting('app.user')::int))");
    await sql.query("insert into delta_member select 1, g from generate_series(1, 40) g where g % 2 = 1");
    await sql.query("insert into delta_msg select g, 1, 'm' || g from generate_series(1, 50) g");
    await sql.query("grant usage on schema public to kyber_delta_reader");
    await sql.query("grant select on delta_member, delta_msg to kyber_delta_reader");
    await sql.query("analyze delta_member, delta_msg");
    const text = "select id, body from delta_msg where room = 1 order by id desc limit 5";
    const lives = await Promise.all(Array.from({ length: 20 }, (_, i) => sql.as({ role: "kyber_delta_reader", settings: { "app.user": String(i + 1) } }).watch<{ id: number }>(text, [], { key: (r) => r.id })));
    await Promise.all(lives.map((l) => l.sync()));
    const check = async (what: string) => {
      await Promise.all(lives.map((l) => l.sync()));
      const all = await sql.query<{ id: number }>("select id, body from delta_msg where room = 1 order by id desc limit 5");
      const members = new Set((await sql.query<{ u: number }>("select u from delta_member where room = 1")).map((r) => r.u));
      for (const [i, l] of lives.entries()) assert.deepEqual(l.data, members.has(i + 1) ? all : [], `${what}: identity ${i + 1}`);
    };
    // The first change ties the classification to the plan; from the second the probes serve.
    // On a non-preloaded server all three inserts can land in one batch, so an invalidation
    // (such as autovacuum) meeting insert 51 or that batch re-runs all members instead of
    // probing (counted in delta_revalidations); wait it out as byPath() does.
    await sql.query("insert into delta_msg values (51, 1, 'new')");
    await check("a message");
    let nextId = 52;
    for (let tries = 0; ; tries++) {
      const a = await server();
      for (let k = 0; k < 3; k++) await sql.query("insert into delta_msg values ($1, 1, 'new')", [nextId++]);
      await check("three more");
      const b = await server();
      const ran = b.reruns - a.reruns;
      const counted = b.delta_revalidations - a.delta_revalidations;
      const took = b.deltas - a.deltas;
      assert.ok(ran <= counted, `no identity ran but for an invalidation counted: ${ran} runs (${counted} counted)`);
      if (took >= 10) break;
      assert.ok(tries < 4 && ran > 0 && ran <= counted, `the members' windows took the messages: ${took} deltas (${ran} runs, ${counted} counted)`);
    }
    await sql.query("delete from delta_member where u = 1");
    await check("a member gone");
    await sql.query("insert into delta_member values (1, 2)");
    await sql.query("insert into delta_msg values (100, 1, 'after')");
    await check("a member come");
    await Promise.all(lives.map((l) => l.close()));
  });

  test("a correlated subquery: a change to the table it reads probes the driving rows it names, as it was and as it is", async () => {
    await sql.query("create table delta_tag (item int, w int, primary key (item, w)) with (autovacuum_enabled = false)");
    const t = await table();
    const text = `select i.id, i.n from ${t} i where i.owner = 1 and exists (select 1 from delta_tag g where g.item = i.id and g.w > 0) order by i.id`;
    const live = await sql.watch<{ id: number }>(text, [], { key: (r) => r.id });
    // The correlated column is in the tag table's key, so a deleted tag's old row names its item too.
    await same(live, text, [], () => sql.query("insert into delta_tag values (1, 1)"), delta, "a row tagged");
    await same(live, text, [], () => sql.query(`update ${t} set n = 1 where id = 1`), delta, "a tagged row changed");
    await same(live, text, [], () => sql.query(`update ${t} set owner = 1 where id = 2`), delta, "a row into the range, untagged");
    await same(live, text, [], () => sql.query("insert into delta_tag values (2, 5)"), delta, "that row tagged");
    await same(live, text, [], () => sql.query("delete from delta_tag where item = 1"), delta, "an untag");
    await live.close();
  });

  test("the driving table read twice, by a self join or a function's body, runs", async () => {
    const t = await table(", parent int");
    await sql.query(`create function ${t}_sum(o int) returns bigint language plpgsql stable as 'begin return (select sum(n) from ${t} where owner = o); end'`);
    for (const text of [`select a.id, b.title from ${t} a left join ${t} b on b.id = a.parent where a.owner = 2 order by a.id`, `select id, ${t}_sum(owner) as s from ${t} where owner = 2 order by id`]) {
      const live = await sql.watch<{ id: number }>(text, [], { key: (r) => r.id });
      await same(live, text, [], () => sql.query(`update ${t} set n = n + 1, parent = 42 where id = 2`), rerun, text);
      await same(live, text, [], () => sql.query(`update ${t} set n = n + 1 where id = 42`), rerun, `${text}: again`);
      await live.close();
    }
  });

  test("widened delta path: hidden PK, hidden ORDER BY, simple CTEs, and secondary join probes (INNER & LEFT)", async () => {
    await sql.query("create table delta_w_users (id int primary key, name text not null) with (autovacuum_enabled = false)");
    await sql.query("create table delta_w_posts (id int primary key, user_id int not null, score int not null, title text not null) with (autovacuum_enabled = false)");
    await sql.query("create index on delta_w_posts (user_id)");
    await sql.query("insert into delta_w_users select g, 'u' || g from generate_series(1, 30) g");
    await sql.query("insert into delta_w_posts select g, (g % 30) + 1, g * 10, 'p' || g from generate_series(1, 120) g");
    await sql.query("analyze delta_w_users, delta_w_posts");

    // 1. Hidden PK + hidden ORDER BY column (not in SELECT list)
    const hiddenSql = "select title from delta_w_posts where user_id = 3 order by score desc, id";
    const liveHidden = await sql.watch<{ title: string }>(hiddenSql, []);
    await sameAsRun(liveHidden.data, sql, hiddenSql);
    await same(liveHidden, hiddenSql, [], () => sql.query("update delta_w_posts set score = 999999, title = 'top' where id = 2"), delta, "hidden PK + sort move");
    await same(liveHidden, hiddenSql, [], () => sql.query("insert into delta_w_posts values (500, 3, 500000, 'mid')"), delta, "hidden PK + sort insert");
    await same(liveHidden, hiddenSql, [], () => sql.query("delete from delta_w_posts where id = 500"), delta, "hidden PK + sort delete");
    await liveHidden.close();

    // 2. Simple non-recursive CTE with hidden PK & hidden ORDER BY
    const cteSql = "with active as (select id, score, title from delta_w_posts where user_id = 4) select title from active order by score, id";
    const liveCte = await sql.watch<{ title: string }>(cteSql, []);
    await sameAsRun(liveCte.data, sql, cteSql);
    await same(liveCte, cteSql, [], () => sql.query("update delta_w_posts set title = 'cte-edit', score = 1 where id = 3"), delta, "CTE update");
    await same(liveCte, cteSql, [], () => sql.query("insert into delta_w_posts values (501, 4, 2, 'cte-new')"), delta, "CTE insert");
    await liveCte.close();

    // 3. LEFT JOIN secondary table UPDATE, DELETE (nulling), INSERT (re-matching), and PK change
    const leftSql = "select p.id, p.title, u.name from delta_w_posts p left join delta_w_users u on u.id = p.user_id where p.id <= 15 order by p.id";
    const liveLeft = await sql.watch<{ id: number; title: string; name: string | null }>(leftSql, []);
    await sameAsRun(liveLeft.data, sql, leftSql);
    await same(liveLeft, leftSql, [], () => sql.query("update delta_w_users set name = 'renamed' where id = 5"), delta, "LEFT JOIN secondary UPDATE");
    await same(liveLeft, leftSql, [], () => sql.query("delete from delta_w_users where id = 6"), delta, "LEFT JOIN secondary DELETE nulls joined col");
    assert.equal(liveLeft.data.find((r) => r.id === 5)?.name, null);
    await same(liveLeft, leftSql, [], () => sql.query("insert into delta_w_users values (6, 'restored')"), delta, "LEFT JOIN secondary INSERT re-joins");
    assert.equal(liveLeft.data.find((r) => r.id === 5)?.name, "restored");
    await same(liveLeft, leftSql, [], () => sql.query("update delta_w_users set id = 999 where id = 7"), delta, "LEFT JOIN secondary PK update");
    await liveLeft.close();

    // 4. Anti-join (LEFT JOIN ... WHERE u.id IS NULL): secondary INSERT hides rows, so secondary table stays safely on reruns
    const antiSql = "select p.id, p.title from delta_w_posts p left join delta_w_users u on u.id = p.user_id where p.id <= 15 and u.id is null order by p.id";
    const liveAnti = await sql.watch<{ id: number; title: string }>(antiSql, []);
    await sameAsRun(liveAnti.data, sql, antiSql);
    await same(liveAnti, antiSql, [], () => sql.query("insert into delta_w_users values (7, 're-added')"), rerun, "anti-join secondary insert stays on reruns");
    await liveAnti.close();

    // 5. Hidden uuid PK + resjunk int4 ORDER BY (verifies seed_stmt strips resjunk so uuid_send never receives int4!)
    await sql.query("create table delta_w_uuid (id uuid primary key, score int not null, label text not null) with (autovacuum_enabled = false)");
    await sql.query("insert into delta_w_uuid values ('00000000-0000-0000-0000-000000000001', 10, 'a'), ('00000000-0000-0000-0000-000000000002', 20, 'b')");
    const uuidSql = "select label from delta_w_uuid order by score desc, id";
    const liveUuid = await sql.watch<{ label: string }>(uuidSql, []);
    await sameAsRun(liveUuid.data, sql, uuidSql);
    await same(liveUuid, uuidSql, [], () => sql.query("update delta_w_uuid set score = 50, label = 'a2' where id = '00000000-0000-0000-0000-000000000001'"), delta, "uuid hidden PK + resjunk ORDER BY");
    await liveUuid.close();

    // 6. LEFT JOIN with >100 driving rows & hidden secondary PK (verifies outer-to-inner reduction avoids >64 row overflow!)
    const bigLeftSql = "select p.id, u.name from delta_w_posts p left join delta_w_users u on u.id = p.user_id order by p.id";
    const liveBigLeft = await sql.watch<{ id: number; name: string | null }>(bigLeftSql, []);
    assert.ok(liveBigLeft.data.length >= 120);
    await same(liveBigLeft, bigLeftSql, [], () => sql.query("update delta_w_users set name = 'big-renamed' where id = 10"), delta, "LEFT JOIN >64 driving rows secondary probe");
    await liveBigLeft.close();

    // 7. 0-column SELECT FROM t ORDER BY id must not leak hidden PK column!
    const zeroColSql = "select from delta_w_uuid order by id";
    const liveZero = await sql.watch<Record<string, unknown>>(zeroColSql, []);
    assert.equal(liveZero.data.length, 2);
    assert.deepEqual(Object.keys(liveZero.data[0]!), [], "0-column SELECT must not leak hidden PK");
    await liveZero.close();
  });

  test("secondary join probes extend the driving table's read set: driving DELETE after toggle and INSERT for a new join partner", async () => {
    await sql.query("create table delta_sec_orgs (id int primary key, name text not null, active bool not null default true) with (autovacuum_enabled = false)");
    await sql.query("create table delta_sec_items (id int primary key, org int not null, n int not null) with (autovacuum_enabled = false)");
    await sql.query("create index on delta_sec_items (org)");
    await sql.query("insert into delta_sec_orgs select g, 'org' || g, g <= 2 from generate_series(1, 8) g");
    await sql.query("insert into delta_sec_items select g, 1 + (g % 8), g % 5 from generate_series(1, 200) g");
    await sql.query("analyze delta_sec_orgs, delta_sec_items");

    // Force a Nested Loop (Seq Scan on orgs -> Index Scan on delta_sec_items(org)) so delta_sec_items uses a keyed read set (mode = 'K') on every Postgres version.
    const text = "select i.id, o.name, i.n from delta_sec_items i join delta_sec_orgs o on o.id = i.org where o.active and i.n >= 0 order by o.name, i.id";
    const live = await sql.as({ settings: { enable_hashjoin: "off", enable_mergejoin: "off" } }).watch<{ id: number; name: string; n: number }>(text, []);
    await sameAsRun(live.data, sql, text);

    // Toggle org 1 off (drops its driving keys from the decoder), back on (re-adds via secondary probe), then delete a driving row (id=8 has org=1).
    await same(live, text, [], () => sql.query("update delta_sec_orgs set active = false where id = 1"), delta, "org 1 deactivated");
    await same(live, text, [], () => sql.query("update delta_sec_orgs set active = true where id = 1"), delta, "org 1 reactivated");
    await same(live, text, [], () => sql.query("delete from delta_sec_items where id = 8"), delta, "driving DELETE after secondary toggle removes row");

    // Repeat toggle off -> on (verifies drop_gen invalidates the others dedup cache), then delete another driving row (id=16 has org=1).
    await same(live, text, [], () => sql.query("update delta_sec_orgs set active = false where id = 1"), delta, "org 1 deactivated again");
    await same(live, text, [], () => sql.query("update delta_sec_orgs set active = true where id = 1"), delta, "org 1 reactivated again");
    await same(live, text, [], () => sql.query("delete from delta_sec_items where id = 16"), delta, "driving DELETE after repeated secondary toggle removes row");

    // Insert a brand-new active org with no matching items yet, then insert a driving row joining it, then delete that driving row.
    await same(live, text, [], () => sql.query("insert into delta_sec_orgs values (9, 'org9', true)"), delta, "new empty org");
    await same(live, text, [], () => sql.query("insert into delta_sec_items values (9001, 9, 3)"), delta, "driving INSERT into newly added org range reaches live query");
    await same(live, text, [], () => sql.query("delete from delta_sec_items where id = 9001"), delta, "driving DELETE of newly inserted row removes row");

    await live.close();
  });

  test("a table a sublink reads: a change to one of its rows probes the driving rows its values equal, as it was and as it is", async () => {
    await sql.query("create table delta_sl_items (id int primary key, owner int not null, g int, title text) with (autovacuum_enabled = false)");
    await sql.query("create index on delta_sl_items (owner)");
    await sql.query("create index on delta_sl_items (g)");
    // Keyed by the column the sublink equates: an old row always holds it.
    await sql.query("create table delta_sl_tags (g int primary key, active bool not null) with (autovacuum_enabled = false)");
    // Not keyed by it: a deletion or an update logs the key alone, unless the identity is FULL.
    await sql.query("create table delta_sl_notes (id int primary key, g int, v int not null) with (autovacuum_enabled = false)");
    await sql.query("create index on delta_sl_notes (g)");
    await sql.query("create table delta_sl_full (id int primary key, g int, v int not null) with (autovacuum_enabled = false)");
    await sql.query("create index on delta_sl_full (g)");
    await sql.query("alter table delta_sl_full replica identity full");
    await sql.query("insert into delta_sl_items select x, x % 4, x % 10, 't' || x from generate_series(1, 200) x");
    await sql.query("insert into delta_sl_tags select x, x % 2 = 0 from generate_series(0, 9) x");
    await sql.query("insert into delta_sl_notes select x, x % 10, x from generate_series(1, 40) x");
    await sql.query("insert into delta_sl_full select x, x % 10, x from generate_series(1, 40) x");
    await sql.query("analyze delta_sl_items, delta_sl_tags, delta_sl_notes, delta_sl_full");
    const watching = async (text: string, steps: (live: LiveQuery<Record<string, unknown>[]>) => Promise<void>) => {
      const live = await sql.watch<Record<string, unknown>>(text, []);
      await sameAsRun(live.data, sql, text);
      await steps(live);
      await live.close();
    };

    // An IN over the table's key: every change says which driving rows it reaches.
    const inTags = "select id, title from delta_sl_items where owner = 1 and g in (select g from delta_sl_tags where active) order by id";
    await watching(inTags, async (live) => {
      await same(live, inTags, [], () => sql.query("update delta_sl_tags set active = not active where g = 1"), delta, "a tag turned on");
      await same(live, inTags, [], () => sql.query("delete from delta_sl_tags where g = 1"), delta, "a tag deleted");
      await same(live, inTags, [], () => sql.query("insert into delta_sl_tags values (1, true)"), delta, "a tag back");
      await same(live, inTags, [], () => sql.query("update delta_sl_tags set g = 12 where g = 2"), delta, "a tag's key changed");
      // The commit ring weighs no boolean column by itself.
      await same(live, inTags, [], () => sql.query("update delta_sl_tags set g = 13 where g = 3"), ring ? delta : nothing, "the key of a tag turned off changed");
      await same(live, inTags, [], () => sql.query("update delta_sl_tags set active = true where g = 5"), delta, "another tag turned on");
    });

    // An EXISTS on a column outside the key: an insertion says it, and an update or a deletion does not, which the worker's map of the rows the query read does.
    const exists = "select id, title from delta_sl_items i where owner = 1 and exists (select 1 from delta_sl_notes n where n.g = i.g and n.v > 30) order by id";
    await watching(exists, async (live) => {
      await same(live, exists, [], () => sql.query("insert into delta_sl_notes values (101, 1, 50)"), delta, "a note inserted");
      // The read set holds the sublink's own filter, and on the commit ring a filter of the sublink's scan does, so a note it leaves out reaches nothing.
      await same(live, exists, [], () => sql.query("insert into delta_sl_notes values (102, 3, 5)"), nothing, "a note inserted that the sublink's WHERE leaves out");
      await same(live, exists, [], () => sql.query("update delta_sl_notes set v = 60 where id = 102"), delta, "an update that logs no old row, of a row the query has not read: no row it holds came of it");
      await same(live, exists, [], () => sql.query("delete from delta_sl_notes where id = 101"), delta, "a deletion logs the key alone, which the map says the values of");
    });

    // A partitioned table whose own identity is FULL and its partitions' not: each partition logs by its own, so a deletion holds the key alone.
    await sql.query("create table delta_sl_parts (id int primary key, g int, v int not null) partition by hash (id)");
    await sql.query("create table delta_sl_parts0 partition of delta_sl_parts for values with (modulus 2, remainder 0)");
    await sql.query("create table delta_sl_parts1 partition of delta_sl_parts for values with (modulus 2, remainder 1)");
    await sql.query("alter table delta_sl_parts replica identity full");
    await sql.query("insert into delta_sl_parts select x, x % 10, x from generate_series(1, 40) x");
    await sql.query("analyze delta_sl_parts");
    const parted = "select id, title from delta_sl_items i where owner = 1 and exists (select 1 from delta_sl_parts n where n.g = i.g and n.v > 30) order by id";
    await watching(parted, async (live) => {
      await same(live, parted, [], () => sql.query("delete from delta_sl_parts where id = 31"), delta, "the only row of its g deleted from a partition that logs its key alone, by the map");
      await same(live, parted, [], () => sql.query("delete from delta_sl_parts where id = 33"), delta, "another");
    });

    // A scalar sublink on a FULL identity: every change holds the row as it was.
    const scalar = "select id, (select count(*)::int from delta_sl_full f where f.g = i.g and f.v > 20) as n from delta_sl_items i where owner = 1 order by id";
    await watching(scalar, async (live) => {
      await same(live, scalar, [], () => sql.query("insert into delta_sl_full values (101, 1, 25)"), delta, "a row inserted");
      await same(live, scalar, [], () => sql.query("update delta_sl_full set v = 5 where id = 21"), delta, "a row's value changed");
      await same(live, scalar, [], () => sql.query("update delta_sl_full set g = 3 where id = 101"), delta, "a row moved to another driving value");
      await same(live, scalar, [], () => sql.query("update delta_sl_full set g = null where id = 31"), delta, "a row's value to null");
      await same(live, scalar, [], () => sql.query("delete from delta_sl_full where id = 101"), delta, "a row deleted");
    });

    // NOT IN: a null among the sublink's values reaches every row.
    const notIn = "select id from delta_sl_items where owner = 1 and g not in (select g from delta_sl_full where v > 35) order by id";
    await watching(notIn, async (live) => {
      await same(live, notIn, [], () => sql.query("insert into delta_sl_full values (102, 7, 40)"), delta, "a value inserted");
      await same(live, notIn, [], () => sql.query("insert into delta_sl_full values (103, null, 40)"), rerun, "a null inserted");
      await same(live, notIn, [], () => sql.query("delete from delta_sl_full where id = 103"), rerun, "the null deleted");
      await same(live, notIn, [], () => sql.query("delete from delta_sl_full where id = 102"), delta, "the value deleted");
    });

    // While NOT IN's values are empty, a driving row whose side is null is in the result, and once they are not it is out: the first value in and the last out probe it beside the equal rows.
    await sql.query("insert into delta_sl_items values (201, 1, null, 't201')");
    const emptied = "select id from delta_sl_items where owner = 1 and g not in (select g from delta_sl_full where v > 200) order by id";
    await watching(emptied, async (live) => {
      await same(live, emptied, [], () => sql.query("insert into delta_sl_full values (201, 3, 250)"), delta, "NOT IN: the first value in");
      await same(live, emptied, [], () => sql.query("delete from delta_sl_full where id = 201"), delta, "NOT IN: the last value out");
    });
    // In a target, an IN is false for a null while its values are empty, and null once they are not.
    const hit = "select id, g in (select g from delta_sl_full where v > 200) as hit from delta_sl_items where owner = 1 order by id";
    await watching(hit, async (live) => {
      await same(live, hit, [], () => sql.query("insert into delta_sl_full values (201, 3, 250)"), delta, "a target's IN: the first value in");
      await same(live, hit, [], () => sql.query("delete from delta_sl_full where id = 201"), delta, "a target's IN: the last value out");
    });
    // In the WHERE alone, an IN keeps the same rows whether a null or no equal is among its values, so a null there reaches no row, and runs nothing.
    const inWhere = "select id from delta_sl_items where owner = 1 and g in (select g from delta_sl_full where v > 35) order by id";
    await watching(inWhere, async (live) => {
      await same(live, inWhere, [], () => sql.query("insert into delta_sl_full values (202, null, 40)"), delta, "the WHERE's IN: a null among its values");
      await same(live, inWhere, [], () => sql.query("delete from delta_sl_full where id = 202"), delta, "the WHERE's IN: the null deleted");
    });

    // A policy's sublink, as a membership table keyed by room reads it.
    await sql.query("create table delta_sl_msgs (id int primary key, room int not null, body text) with (autovacuum_enabled = false)");
    await sql.query("create index on delta_sl_msgs (room)");
    await sql.query("create table delta_sl_members (room int, user_id int, primary key (room, user_id)) with (autovacuum_enabled = false)");
    await sql.query("insert into delta_sl_msgs select x, x % 6, 'm' || x from generate_series(1, 60) x");
    await sql.query("insert into delta_sl_members values (1, 1), (2, 1), (2, 2), (3, 2)");
    await sql.query("alter table delta_sl_msgs enable row level security");
    await sql.query("create policy delta_sl_member on delta_sl_msgs using (exists (select 1 from delta_sl_members m where m.room = delta_sl_msgs.room and m.user_id = current_setting('app.user')::int))");
    await sql.query("grant select on delta_sl_msgs, delta_sl_members to kyber_delta_reader");
    await sql.query("analyze delta_sl_msgs, delta_sl_members");
    const asUser = sql.as({ role: "kyber_delta_reader", settings: { "app.user": "1" } });
    const rooms = "select id, room, body from delta_sl_msgs order by id";
    const live = await asUser.watch<Record<string, unknown>>(rooms, []);
    const step = async (write: () => PromiseLike<unknown>, cost: { reruns: number; deltas: number }, what: string) => {
      await costs(live, write, cost, `${what}: what it cost`);
      await sameAsRun(live.data, asUser, rooms, `${what}: the result is a fresh run's`);
      assert.equal(live.repairCount, 0, `${what}: no repair`);
    };
    await sameAsRun(live.data, asUser, rooms);
    await step(() => sql.query("insert into delta_sl_members values (3, 1)"), delta, "joined a room");
    await step(() => sql.query("delete from delta_sl_members where room = 1 and user_id = 1"), delta, "left a room");
    await step(() => sql.query("insert into delta_sl_msgs values (61, 3, 'new')"), delta, "a message in a room joined");
    await live.close();
  });

  test("a sublink's table: the worker maps each of its rows to the values its equalities read, so an update or a deletion the log names by key alone probes", async () => {
    await sql.query("create table delta_cm_items (id int primary key, owner int not null, g int) with (autovacuum_enabled = false)");
    await sql.query("create index on delta_cm_items (owner)");
    await sql.query("create index on delta_cm_items (g)");
    // Keyed by id, its equality on g: the log of an update or a deletion holds no g.
    await sql.query("create table delta_cm_notes (id int primary key, g int, v int not null) with (autovacuum_enabled = false)");
    await sql.query("create index on delta_cm_notes (g)");
    await sql.query("insert into delta_cm_items select x, x % 4, x % 10 from generate_series(1, 200) x");
    await sql.query("insert into delta_cm_notes select x, x % 10, x from generate_series(1, 40) x");
    await sql.query("analyze delta_cm_items, delta_cm_notes");
    // Read whole, by a hash: the read set holds the rows its filter returned, and the map follows every change that reaches the query.
    const whole = sql.as({ settings: { enable_nestloop: "off", enable_mergejoin: "off" } });
    const watching = async (as: ReturnType<typeof sql.as>, text: string, steps: (live: LiveQuery<Record<string, unknown>[]>) => Promise<void>) => {
      const live = await as.watch<Record<string, unknown>>(text, []);
      await sameAsRun(live.data, sql, text);
      await steps(live);
      await live.close();
    };
    const exists = "select id, g from delta_cm_items i where owner = 1 and exists (select 1 from delta_cm_notes n where n.g = i.g and n.v > 30) order by id";
    await watching(whole, exists, async (live) => {
      await same(live, exists, [], () => sql.query("update delta_cm_notes set v = 60 where id = 5"), delta, "the first update: the map, made right after the first run, says its old values");
      await same(live, exists, [], () => sql.query("update delta_cm_notes set v = 1 where id = 35"), delta, "an update out of the sublink's WHERE");
      await same(live, exists, [], () => sql.query("update delta_cm_notes set g = 3 where id = 31"), delta, "a row moved to another value");
      await same(live, exists, [], () => sql.query("delete from delta_cm_notes where id = 33"), delta, "a deletion");
      await same(live, exists, [], () => sql.query("insert into delta_cm_notes values (101, 7, 99)"), delta, "an insertion, which the map takes in");
      await same(live, exists, [], () => sql.query("update delta_cm_notes set g = 1 where id = 101"), delta, "the inserted row moved");
      await same(live, exists, [], () => sql.query("update delta_cm_notes set g = null where id = 39"), delta, "a value to null");
      await same(live, exists, [], () => sql.transaction(async (tx) => {
        await tx.query("insert into delta_cm_notes values (102, 5, 50)");
        await tx.query("update delta_cm_notes set g = 9 where id = 102");
        await tx.query("update delta_cm_notes set id = 103 where id = 102");
        await tx.query("delete from delta_cm_notes where id = 103");
        await tx.query("update delta_cm_notes set g = 5 where id = 37");
      }), delta, "one row inserted, moved, rekeyed and deleted in one transaction, beside another's update");
    });
    // A scalar sublink: its own map, made after its own first run.
    const scalar = "select id, (select count(*)::int from delta_cm_notes n where n.g = i.g) as n from delta_cm_items i where owner = 2 order by id";
    await watching(whole, scalar, async (live) => {
      await same(live, scalar, [], () => sql.query("update delta_cm_notes set g = 2 where id = 1"), delta, "the first update");
      await same(live, scalar, [], () => sql.query("update delta_cm_notes set g = 4 where id = 1"), delta, "the same row again");
      await same(live, scalar, [], () => sql.query("delete from delta_cm_notes where id = 2"), delta, "a deletion");
    });
    // Read by its index, a value at a time: the map holds the rows the scans returned, and any other's old values reach no row of the result.
    const byIndex = sql.as({ settings: { enable_hashjoin: "off", enable_mergejoin: "off", enable_seqscan: "off" } });
    await watching(byIndex, exists, async (live) => {
      await same(live, exists, [], () => sql.query("update delta_cm_notes set v = 70 where id = 21"), delta, "an update, read by the index");
      await same(live, exists, [], () => sql.query("update delta_cm_notes set v = 72 where id = 21"), delta, "and again");
      // 38 has a g no item of owner 1 has, 8, so no scan read it: these reach nothing.
      await sql.query("update delta_cm_notes set g = 4 where id = 38");
      await sql.query("update delta_cm_notes set g = 6 where id = 38");
      await live.sync();
      await same(live, exists, [], () => sql.query("update delta_cm_notes set g = 1 where id = 38"), delta, "a row the result never read, moved twice where no scan looked, then into a value it reads");
      await same(live, exists, [], () => sql.query("delete from delta_cm_notes where id = 38"), delta, "and deleted");
    });
    // A large table the query reads a few rows of: its map holds those.
    await sql.query("create table delta_cm_big (id int primary key, g int, v int not null) with (autovacuum_enabled = false)");
    await sql.query("insert into delta_cm_big select x, x % 10, x from generate_series(1, 60000) x");
    await sql.query("create index on delta_cm_big (g, v)");
    await sql.query("analyze delta_cm_big");
    const big = "select id, g from delta_cm_items i where owner = 3 and exists (select 1 from delta_cm_big b where b.g = i.g and b.v > 59990) order by id";
    await watching(byIndex, big, async (live) => {
      await same(live, big, [], () => sql.query("update delta_cm_big set v = 1 where id = 59995"), delta, "the first update");
      await same(live, big, [], () => sql.query("update delta_cm_big set v = 59999 where id = 59995"), delta, "and again");
    });
    // One a query reads whole, faster than its rows can be mapped: no map until an update needs one, which runs, and the run makes it. Under sanitizers or heavy load the scan itself can pass a microsecond a row, so the first run keeps the map instead. On the commit ring the old row comes whole, and says its old values.
    const all = "select g, count(*)::int as n, sum(v)::int as v from delta_cm_big group by g order by g";
    const beforeAll = (await server()).member_seeds;
    await watching(sql.as({ settings: { max_parallel_workers_per_gather: "0" } }), all, async (live) => {
      await live.sync();
      const seeded = (await server()).member_seeds > beforeAll;
      await same(live, all, [], () => sql.query("update delta_cm_big set g = 3 where id = 4"), ring || seeded ? delta : rerun, "the first update of a row in a group of many");
      if (!ring) assert.ok((await server()).member_seeds > beforeAll, "the map is held after the first update");
      await same(live, all, [], () => sql.query("update delta_cm_big set g = 5 where id = 4"), delta, "and again, by the map");
      await same(live, all, [], () => sql.query("delete from delta_cm_big where id = 4"), delta, "and its deletion");
    });
    // A table that logs its rows whole needs no map: every update and deletion of it holds the old values.
    await sql.query("alter table delta_cm_notes replica identity full");
    const seeds = (await server()).member_seeds;
    await watching(whole, exists, async (live) => {
      await same(live, exists, [], () => sql.query("update delta_cm_notes set v = 61 where id = 6"), delta, "an update logged whole");
      await same(live, exists, [], () => sql.query("delete from delta_cm_notes where id = 36"), delta, "a deletion logged whole");
    });
    assert.equal((await server()).member_seeds, seeds, "no map made of a table that logs its rows whole");
  });

  test("a row moved while no query read it, brought into a result by another table's change: its next change finds where it is now", async () => {
    await sql.query("create table delta_mv_lists (id int primary key, owner int not null) with (autovacuum_enabled = false)");
    await sql.query("create index on delta_mv_lists (owner)");
    await sql.query("create table delta_mv_items (id int primary key, list int not null, n int not null default 1) with (autovacuum_enabled = false)");
    await sql.query("create index on delta_mv_items (list)");
    await sql.query("insert into delta_mv_lists select x, x % 100 from generate_series(0, 999) x");
    await sql.query("insert into delta_mv_items select x, x % 1000 from generate_series(0, 9999) x");
    await sql.query("analyze delta_mv_lists, delta_mv_items");
    const byIndex = sql.as({ settings: { enable_seqscan: "off", enable_hashjoin: "off", enable_mergejoin: "off" } });
    // Each reads the items of a list by their index, and the log of an item's update or deletion does not say its list.
    const statements: [string, string][] = [
      ["a sub-select", "select id, (select sum(n)::int from delta_mv_items i where i.list = l.id) as n from delta_mv_lists l where owner = $1 order by id"],
      ["an exists", "select id from delta_mv_lists l where owner = $1 and exists (select 1 from delta_mv_items i where i.list = l.id and i.n > 100) order by id"],
      ["a group", "select i.list, count(*)::int as c, sum(i.n)::int as n from delta_mv_lists l join delta_mv_items i on i.list = l.id where l.owner = $1 group by i.list order by i.list"],
    ];
    for (const [k, [what, text]] of statements.entries()) {
      const owner = 10 + k;
      const [own, other, item] = [owner, 500 + k, 5 + k];
      await sql.query("update delta_mv_items set n = 200 where id = $1", [item]);
      const live = await byIndex.watch<Record<string, unknown>>(text, [owner]);
      const step = async (write: string, params: unknown[], said: string) => {
        await sql.query(write, params as never);
        await live.sync();
        await sameAsRun(live.data, sql, text, [owner], `${what}: ${said}`);
      };
      await step("update delta_mv_items set n = n + 1 where id = (select min(id) from delta_mv_items where list = $1)", [own], "a change to an item it shows");
      await step("update delta_mv_items set list = $1 where id = $2", [other, item], "an item moved between lists it does not show");
      await step("update delta_mv_lists set owner = $1 where id = $2", [owner, other], "the list it went to comes into the result");
      await step("update delta_mv_items set list = $1 where id = $2", [own, item], "the item moves to another list of the result");
      await step("update delta_mv_items set list = $1 where id = $2", [other, item], "and back");
      await step("delete from delta_mv_items where id = $1", [item], "and goes");
      await step("update delta_mv_lists set owner = $1 where id = $2", [0, other], "the list leaves");
      await live.close();
    }
    assert.equal((await server()).delta_mismatches, 0, "no check found a difference");
  });

  test("a sub-select that stops at its first row reads on once that row goes: the rows it comes to are remembered as its run's are", async () => {
    await sql.query("create table delta_es_items (id int primary key, owner int not null, g int not null) with (autovacuum_enabled = false)");
    await sql.query("create table delta_es_notes (id int primary key, g int not null, v int not null) with (autovacuum_enabled = false)");
    await sql.query("create index on delta_es_notes (g, v)");
    await sql.query("insert into delta_es_items select x, x % 3, x % 6 from generate_series(1, 18) x");
    // Four notes behind each value: a sub-select that needs one of them leaves the others unread, and the log of a note's update or deletion does not say its value.
    await sql.query("insert into delta_es_notes select x, x % 6, 30 + x from generate_series(1, 24) x");
    await sql.query("analyze delta_es_items, delta_es_notes");
    const byIndex = sql.as({ settings: { enable_seqscan: "off", enable_bitmapscan: "off", enable_hashjoin: "off", enable_mergejoin: "off", enable_hashagg: "off" } });
    const statements: [string, string][] = [
      ["an exists", "select id from delta_es_items i where owner = $1 and exists (select 1 from delta_es_notes n where n.g = i.g and n.v > 30) order by id"],
      ["a not exists", "select id from delta_es_items i where owner = $1 and not exists (select 1 from delta_es_notes n where n.g = i.g and n.v > 30) order by id"],
      ["an in", "select id from delta_es_items i where owner = $1 and g in (select g from delta_es_notes n where n.v > 30) order by id"],
      ["a max", "select id, (select max(v) from delta_es_notes n where n.g = i.g) as top from delta_es_items i where owner = $1 order by id"],
      ["a min", "select id, (select min(v) from delta_es_notes n where n.g = i.g) as least from delta_es_items i where owner = $1 order by id"],
      ["a limit", "select id, (select v from delta_es_notes n where n.g = i.g order by v desc limit 1) as top from delta_es_items i where owner = $1 order by id"],
    ];
    const lives: LiveQuery<Record<string, unknown>[]>[] = [];
    for (const [, text] of statements) lives.push(await byIndex.watch<Record<string, unknown>>(text, [1]));
    const step = async (write: string, said: string) => {
      await sql.query(write);
      for (const [k, [what, text]] of statements.entries()) {
        await lives[k]!.sync();
        await sameAsRun(lives[k]!.data, sql, text, [1], `${what}: ${said}`);
      }
    };
    // Each query's first changes, which put it on the path with what its run read.
    await step("update delta_es_items set g = g where id = 1", "an item it shows");
    await step("update delta_es_notes set v = v + 1 where id = 6", "a note");
    const start = await server();
    // A value's notes go one at a time, from the end an index scan starts at: each deletion leaves the sub-select the next note, which no run has read.
    for (const id of [1, 7, 13, 19]) await step(`delete from delta_es_notes where id = ${id}`, `value 1 loses note ${id}, the least of its notes`);
    for (const id of [22, 16, 10, 4]) await step(`delete from delta_es_notes where id = ${id}`, `value 4 loses note ${id}, the greatest of its notes`);
    // And the same by updates, which move a note to another value or under the sub-select's filter.
    for (const id of [2, 8, 14, 20]) await step(`update delta_es_notes set g = 5 where id = ${id}`, `note ${id} moves from value 2 to value 5`);
    for (const id of [3, 9, 15, 21]) await step(`update delta_es_notes set v = 0 where id = ${id}`, `note ${id} of value 3 falls under the filter`);
    // Then writes of no order, to notes and items alike.
    const rand = randomFrom(71);
    let next = 100;
    for (let round = 0; round < 150; round++) {
      const kind = rand(10);
      const [{ id }] = (await sql.query<{ id: number | null }>(`select (select id from delta_es_notes order by id offset ${rand(8)} limit 1) as id`)) as [{ id: number | null }];
      if (kind < 3 || id === null) await step(`insert into delta_es_notes values (${next++}, ${rand(6)}, ${20 + rand(40)})`, `round ${round}, a note comes`);
      else if (kind < 6) await step(`delete from delta_es_notes where id = ${id}`, `round ${round}, note ${id} goes`);
      else if (kind < 8) await step(`update delta_es_notes set v = ${20 + rand(40)} where id = ${id}`, `round ${round}, note ${id} changes`);
      else if (kind < 9) await step(`update delta_es_notes set g = ${rand(6)} where id = ${id}`, `round ${round}, note ${id} moves`);
      else await step(`update delta_es_items set g = ${rand(6)}, owner = ${rand(2)} where id = ${1 + rand(18)}`, `round ${round}, an item moves`);
    }
    const end = await server();
    assert.ok(end.deltas > start.deltas, "the path answered them");
    assert.equal(end.delta_mismatches, start.delta_mismatches, "no check found a difference");
    await Promise.all(lives.map((live) => live.close()));
  });

  test("a table the path probes by its key that a function in the statement also reads by another column: a change to it runs, from the first run on and after each event that classifies the statement again", async () => {
    await sql.query("create table delta_uf_a (id int primary key, g int not null) with (autovacuum_enabled = false)");
    await sql.query("create table delta_uf_b (id int primary key, a_id int, w int) with (autovacuum_enabled = false)");
    await sql.query("create index on delta_uf_b (a_id)");
    await sql.query("alter table delta_uf_b replica identity full");
    await sql.query("insert into delta_uf_a select x, x % 4 from generate_series(1, 40) x");
    // Three rows for each a_id; the rows with w = 8 are the UNION's second arm, and none of them has a_id 6.
    await sql.query("insert into delta_uf_b select x, x % 40, x % 11 from generate_series(1, 120) x");
    await sql.query("analyze delta_uf_a, delta_uf_b");
    const fn = (k: number) => `create or replace function delta_uf_count(int) returns bigint language plpgsql stable as $$ begin return (select count(*) + ${k} from delta_uf_b where a_id = $1); end $$`;
    // The path probes delta_uf_b by its id: a UNION arm's key, and a joined row's. The function counts its rows by a_id, which neither names.
    const statements = [
      "select id from delta_uf_a a where delta_uf_count(a.id) > 4 union all select a_id from delta_uf_b where w = 8 order by 1",
      "select id from delta_uf_a a where delta_uf_count(a.id) > 4 union select id from delta_uf_b where w = 8 order by 1",
      "select a.id, b.w from delta_uf_a a left join delta_uf_b b on b.id = a.id + 1000 where delta_uf_count(a.id) > 4 order by 1",
    ];
    let made = 0;
    let granted = false;
    let held = false;
    // What a run found of the table is the classification's. The function made again and a reload drop the statement's plan and classification, and the run each causes classifies it as the first did; a grant, which reruns it, and an ANALYZE make the plan cache analyze it again, and the classification, found the same, goes on.
    const events: [string, () => Promise<void>][] = [
      ["the function is made again", async () => void (await sql.query(fn(++made)))],
      ["a grant on the table", async () => {
        await sql.query(granted ? "revoke select on delta_uf_b from public" : "grant select on delta_uf_b to public");
        granted = !granted;
      }],
      ["an ANALYZE of the table", async () => void (await sql.query("analyze delta_uf_b"))],
      ["a reload", async () => {
        const a = await server();
        await admin.query("select pg_reload_conf()");
        // Its sweep is a run of every query: it has happened once the worker has gotten past a position after it.
        const deadline = Date.now() + 5000;
        while ((await server()).reruns === a.reruns && Date.now() < deadline) await sleep(20);
      }],
    ];
    for (const text of statements) {
      await sql.query(fn(made));
      const live = await sql.watch<Record<string, unknown>>(text, []);
      // Rows only the function reads, under keys no row of the result has: 6 comes into the result, and goes out again.
      const flip = (what: string) =>
        same(live, text, [], async () => {
          await sql.query(held ? "delete from delta_uf_b where id in (2001, 2002)" : "insert into delta_uf_b values (2001, 6, 1), (2002, 6, 1)");
          held = !held;
        }, rerun, `${text}: ${what}`);
      await flip("rows only the function reads, after the first run");
      for (const [what, event] of events) {
        await event();
        await live.sync();
        await flip(`after ${what}`);
        await flip(`and again after ${what}`);
      }
      await live.close();
    }
  });

  test("a table the path probes by its key that a function in the statement also reads by another column: a change to it still runs once the statement has rested off the path and come back", { timeout: 120_000 }, async () => {
    await sql.query("create table delta_ur_a (id int primary key, n int not null) with (autovacuum_enabled = false)");
    await sql.query("create table delta_ur_b (id int primary key, a_id int, w int, n int not null default 0) with (autovacuum_enabled = false)");
    await sql.query("create index on delta_ur_b (a_id)");
    await sql.query("alter table delta_ur_b replica identity full");
    await sql.query("insert into delta_ur_a select x, 0 from generate_series(1, 50) x");
    // Two rows for each a_id but 6, and none with w = 8 in the second arm: a write to every row of delta_ur_a changes every row of the result.
    await sql.query("insert into delta_ur_b select x, x % 50, 1 from generate_series(1, 100) x where x % 50 <> 6");
    await sql.query("analyze delta_ur_a, delta_ur_b");
    await sql.query("create function delta_ur_count(int) returns bigint language plpgsql stable as $$ begin return (select count(*) from delta_ur_b where a_id = $1); end $$");
    const text = "select id, n, delta_ur_count(id) as c from delta_ur_a union all select id, n, 0::bigint from delta_ur_b where w = 8 order by 1";
    const live = await sql.watch<{ id: number }>(text, []);
    await live.sync();
    const write = async (statement: string, what: string) => {
      const a = await server();
      await sql.query(statement);
      await live.sync({ timeout: 10_000 });
      const b = await server();
      await sameAsRun(live.data, sql, text, `${what}: the result is a fresh run's`);
      return { a, b };
    };
    // Rows only the function reads, under keys no row of the result has: 6's count goes from 0 to 2, and back, each a run. Their runs, planned already, are what the path weighs its probes against.
    const flip = async (what: string) => {
      await same(live, text, [], () => sql.query("insert into delta_ur_b values (3001, 6, 1), (3002, 6, 1)"), rerun, `rows only the function reads, ${what}`);
      await same(live, text, [], () => sql.query("delete from delta_ur_b where id in (3001, 3002)"), rerun, `and gone again, ${what}`);
    };
    await flip("before the rest");
    await flip("before the rest, its plans made");
    // Sixteen turns in a row that change every row it holds rest the statement.
    for (let i = 1; ; i++) {
      const { a, b } = await write("update delta_ur_a set n = n + 1", `whole write ${i}`);
      if (b.delta_rests > a.delta_rests) break;
      assert.ok(i < 40, `rested within 40 writes: ${b.deltas - a.deltas} deltas`);
    }
    // Sixteen runs in a row that change part of it bring it back, and its next run seeds it on the path again.
    for (let j = 0, back = false; !back; j++) {
      const { a, b } = await write(`update delta_ur_a set n = n + 1 where id = ${1 + (j % 50)}`, `partial write ${j + 1}`);
      back = b.delta_returns > a.delta_returns;
      assert.ok(back || j < 24, "came back within 24 writes");
    }
    for (let j = 0, probed = false; !probed; j++) {
      const { a, b } = await write(`update delta_ur_a set n = n + 1 where id = ${1 + (j % 50)}`, `partial write back ${j + 1}`);
      probed = b.deltas > a.deltas;
      assert.ok(probed || j < 16, "on the path again within 16 writes");
    }
    await flip("after the rest");
    await live.close();
  });

  test("a UNION ALL: a change to any arm's table probes its key in every arm, and the rows of other arms under that key come back as they were", async () => {
    await sql.query("create table delta_ua_a (id int primary key, g int not null, v int not null) with (autovacuum_enabled = false)");
    await sql.query("create table delta_ua_b (id int primary key, g int not null, active bool not null) with (autovacuum_enabled = false)");
    await sql.query("create table delta_ua_c (id int primary key, g int not null) with (autovacuum_enabled = false)");
    await sql.query("create table delta_ua_big (id bigint primary key, g int not null) with (autovacuum_enabled = false)");
    // Keys that collide across tables: a probe for 5 reads delta_ua_a's 5 and delta_ua_b's 5.
    await sql.query("insert into delta_ua_a select x, x % 4, x from generate_series(1, 40) x");
    await sql.query("insert into delta_ua_b select x, x % 4, x % 2 = 0 from generate_series(1, 20) x");
    await sql.query("insert into delta_ua_c select x, x % 3 from generate_series(1, 10) x");
    await sql.query("insert into delta_ua_big select x, x % 4 from generate_series(1, 10) x");
    await sql.query("create table delta_ua_p (id int primary key, g int not null) partition by range (id)");
    await sql.query("create table delta_ua_p1 partition of delta_ua_p for values from (0) to (100)");
    await sql.query("create table delta_ua_p2 partition of delta_ua_p for values from (100) to (1000)");
    await sql.query("insert into delta_ua_p select x, x % 4 from generate_series(1, 200, 7) x");
    await sql.query("analyze delta_ua_a, delta_ua_b, delta_ua_c, delta_ua_big, delta_ua_p");
    const watching = async (text: string, steps: (live: LiveQuery<Record<string, unknown>[]>) => Promise<void>) => {
      const live = await sql.watch<Record<string, unknown>>(text, []);
      await sameAsRun(live.data, sql, text);
      await steps(live);
      await live.close();
    };
    // Neither arm shows its key, and the arms' rows can be equal: a multiset.
    const bag = "select g, 'a' as src from delta_ua_a where v > 30 union all select g, 'b' from delta_ua_b where active";
    await watching(bag, async (live) => {
      const multiset = async (what: string) => await sameAsRun(live.data, sql, bag, `${what}: the result is a fresh run's multiset`);
      const step = async (write: () => PromiseLike<unknown>, cost: { reruns: number; deltas: number }, what: string) => {
        await costs(live, write, cost, `${what}: what it cost`);
        await multiset(what);
        assert.equal(live.repairCount, 0, `${what}: no repair`);
      };
      await step(() => sql.query("insert into delta_ua_a values (100, 1, 50)"), delta, "a row into the first arm");
      await step(() => sql.query("update delta_ua_a set v = 0 where id = 40"), delta, "a row out of the first arm's filter");
      await step(() => sql.query("update delta_ua_b set active = not active where id in (3, 4)"), delta, "rows into and out of the second arm");
      await step(() => sql.query("insert into delta_ua_b values (31, 1, true)"), delta, "a row into the second arm under a key the first arm holds");
      await step(() => sql.query("update delta_ua_b set id = 32 where id = 31"), delta, "a second arm's key changed");
      await step(() => sql.query("delete from delta_ua_b where id = 6"), delta, "a row of the second arm deleted, the first arm's 6 left out by its filter");
      await step(() => sql.query("update delta_ua_a set g = 3 where id = 35"), delta, "a first arm's row changed under a key both arms hold");
      await step(() => sql.query("delete from delta_ua_a where id = 100"), delta, "a row of the first arm deleted");
    });
    // A partitioned arm: one probe executor reads keys in both partitions.
    const parted = "select id, g, 'a' as src from delta_ua_a where v > 30 union all select id, g, 'p' from delta_ua_p order by src, id";
    await watching(parted, async (live) => {
      await same(live, parted, [], () => sql.query("update delta_ua_p set g = g + 1 where id in (8, 106)"), delta, "rows of two partitions");
      await same(live, parted, [], () => sql.query("insert into delta_ua_p values (2, 1), (500, 2)"), delta, "rows into two partitions");
    });
    // An ORDER BY that tells every row apart, a LIMIT, and a third arm.
    const ordered = "select id, g, 'a' as src from delta_ua_a where v > 30 union all select id, g, 'b' from delta_ua_b where active union all select id, g, 'c' from delta_ua_c where g > 0 order by src desc, id";
    await watching(ordered, async (live) => {
      await same(live, ordered, [], () => sql.query("insert into delta_ua_c values (11, 2)"), delta, "a row into the third arm");
      await same(live, ordered, [], () => sql.query("update delta_ua_a set v = 31 where id = 30"), delta, "a row into the first arm");
      await same(live, ordered, [], () => sql.query("update delta_ua_c set g = 0 where id = 1"), delta, "a row out of the third arm");
    });
    const top = "select id, g, 'a' as src from delta_ua_a where v > 30 union all select id, g, 'b' from delta_ua_b where active order by g, src, id limit 5";
    await watching(top, async (live) => {
      await same(live, top, [], () => sql.query("update delta_ua_b set g = 0 where id = 2"), delta, "a row into the window from the second arm");
      await same(live, top, [], () => sql.query("delete from delta_ua_a where id = 32"), rerun, "a row out of a full window: room only a run can fill");
    });
    // Each runs: keys of two types, the same table in both arms, an arm with a join, an arm with an ORDER BY.
    const runs = [
      "select g from delta_ua_a where v > 30 union all select g from delta_ua_big",
      "select g from delta_ua_a where v > 30 union all select g from delta_ua_a where v < 3",
      "select a.g from delta_ua_a a join delta_ua_c c on c.id = a.id union all select g from delta_ua_b",
      "select g from delta_ua_a union all (select g from delta_ua_b order by id limit 3)",
    ];
    for (const text of runs)
      await watching(text, async (live) => {
        await costs(live, () => sql.query("update delta_ua_a set v = v + 1 where id = 33"), rerun, `a run: ${text}`);
        await sameAsRun(live.data, sql, text, `a fresh run's multiset: ${text}`);
      });
  });

  test("a UNION: a change to any arm's row probes the result rows it was and is, by their values, in every arm, and a row stays while any arm has it", async () => {
    await sql.query("create table delta_un_a (id int primary key, g int not null, v int not null) with (autovacuum_enabled = false)");
    await sql.query("create table delta_un_b (g int primary key, active bool not null) with (autovacuum_enabled = false)");
    // Keyed by id, its targets g and h: the log of an update or a deletion says neither.
    await sql.query("create table delta_un_c (id int primary key, g int, h int not null) with (autovacuum_enabled = false)");
    await sql.query("create table delta_un_big (id int primary key, g bigint not null) with (autovacuum_enabled = false)");
    // Enough rows that a run costs more than a probe of a value or two, by the index.
    await sql.query("insert into delta_un_a select x, x % 4, x from generate_series(1, 4000) x");
    await sql.query("create index on delta_un_a (g, v)");
    await sql.query("insert into delta_un_b select x, x % 2 = 0 from generate_series(0, 9) x");
    await sql.query("insert into delta_un_c select x, x % 5, x from generate_series(1, 30) x");
    await sql.query("insert into delta_un_big select x, x from generate_series(1, 5) x");
    await sql.query("analyze delta_un_a, delta_un_b, delta_un_c, delta_un_big");
    const watching = async (text: string, steps: (live: LiveQuery<Record<string, unknown>[]>) => Promise<void>) => {
      const live = await sql.watch<Record<string, unknown>>(text, []);
      await sameAsRun(live.data, sql, text);
      await steps(live);
      await live.close();
    };
    const setOf = (live: LiveQuery<Record<string, unknown>[]>, text: string) => async (write: () => PromiseLike<unknown>, cost: { reruns: number; deltas: number }, what: string) => {
      await costs(live, write, cost, `${what}: what it cost`);
      await sameAsRun(live.data, sql, text, `${what}: the result is a fresh run's set`);
      assert.equal(live.repairCount, 0, `${what}: no repair`);
    };
    // The first arm's g is 0 to 3 where v > 30; the second's the even values 0 to 8.
    const text = "select g from delta_un_a where v > 30 union select g from delta_un_b where active";
    await watching(text, async (live) => {
      const step = setOf(live, text);
      await step(() => sql.query("insert into delta_un_a values (10001, 7, 50)"), delta, "a row only the first arm has");
      await step(() => sql.query("update delta_un_a set v = 0 where id = 10001"), delta, "the first arm's update logs no old g, which its rows' groups remembered from the first run say");
      await step(() => sql.query("update delta_un_a set v = 60 where id = 10001"), delta, "and the same row back, by what is remembered");
      await step(() => sql.query("update delta_un_b set active = false where g = 2"), delta, "a value the first arm still has stays");
      await step(() => sql.query("update delta_un_b set active = false where g = 8"), delta, "a value only the second arm had goes");
      await step(() => sql.query("delete from delta_un_b where g = 4"), delta, "a deletion from the second arm");
      await step(() => sql.query("update delta_un_b set g = 12 where g = 6"), delta, "a second arm's value changed, its key with it");
      await step(() => sql.query("delete from delta_un_a where id = 34"), delta, "a first arm's row deleted, its value still another row's");
      await step(() => sql.query("delete from delta_un_a where id = 10001"), delta, "the only row of its value deleted");
    });
    // Two columns, the second arm's neither its key: the worker maps each of its rows to its values.
    const two = "select g, v from delta_un_a where v > 3990 union select g, h from delta_un_c where h < 20";
    await watching(two, async (live) => {
      const step = setOf(live, two);
      await step(() => sql.query("insert into delta_un_c values (101, 3, 3995)"), nothing, "a row the second arm's WHERE leaves out reaches nothing");
      await step(() => sql.query("insert into delta_un_c values (102, 3, 5)"), delta, "a row of its own");
      await step(() => sql.query("update delta_un_c set h = 18 where id = 1"), delta, "an update that logs neither value, which the map read at the first run says");
      await step(() => sql.query("update delta_un_c set h = 19 where id = 1"), delta, "the same row again");
      await step(() => sql.query("update delta_un_c set g = 4, h = 2 where id = 2"), delta, "a row moved to another value");
      await step(() => sql.query("delete from delta_un_c where id = 3"), delta, "a deletion, by the map");
      await step(() => sql.query("update delta_un_c set g = null where id = 4"), rerun, "a row with a NULL, which no equality finds: a run");
    });
    // An order that tells every row apart.
    const ordered = "select g from delta_un_a where v > 30 union select g from delta_un_b where active order by g desc";
    await watching(ordered, async (live) => {
      await same(live, ordered, [], () => sql.query("insert into delta_un_b values (20, true)"), delta, "a value at the top");
      await same(live, ordered, [], () => sql.query("update delta_un_b set active = false where g = 0"), delta, "a value the first arm still has");
    });
    // Each runs: UNION and UNION ALL mixed, columns of two types, a target that is not a column, the same table in both arms, a column twice in an arm.
    const runs = [
      "select g from delta_un_a where v > 30 union select g from delta_un_b union all select g from delta_un_c",
      "select g from delta_un_a where v > 30 union select g from delta_un_big",
      "select g + 1 from delta_un_a where v > 30 union select g from delta_un_b",
      "select g from delta_un_a where v > 30 union select g from delta_un_a where v < 3",
      "select g, g from delta_un_a where v > 30 union select g, h from delta_un_c",
    ];
    for (const runText of runs)
      await watching(runText, async (live) => {
        await costs(live, () => sql.query("update delta_un_a set v = v + 1 where id = 33"), rerun, `a run: ${runText}`);
        await sameAsRun(live.data, sql, runText, `a fresh run's set: ${runText}`);
      });
  });

  test("a table with no key whose changes are logged whole: each row is its own key, the rows under one are its copies, and a probe returns each", async () => {
    await sql.query("create table delta_nk (g int not null, v int, note text) with (autovacuum_enabled = false)");
    await sql.query("alter table delta_nk replica identity full");
    // Ten rows a value of g, read through its index: a probe of a row or two costs less than a run of 40 values.
    await sql.query("insert into delta_nk select x % 400, x % 7, 'n' || (x % 3) from generate_series(1, 4000) x");
    await sql.query("insert into delta_nk select 5, 1, 'copy' from generate_series(1, 3)");
    await sql.query("create index on delta_nk (g)");
    await sql.query("analyze delta_nk");
    const text = "select g, v, note from delta_nk where g < 40";
    const live = await sql.watch<Record<string, unknown>>(text, []);
    const step = async (write: () => PromiseLike<unknown>, cost: { reruns: number; deltas: number }, what: string) => {
      await costs(live, write, cost, `${what}: what it cost`);
      await sameAsRun(live.data, sql, text, `${what}: the rows are a fresh run's, as many times each`);
      assert.equal(live.repairCount, 0, `${what}: no repair`);
    };
    const one = (where: string) => `ctid = (select min(ctid) from delta_nk where ${where})`;
    await step(() => sql.query("insert into delta_nk values (5, 1, 'copy')"), delta, "one more copy");
    await step(() => sql.query(`update delta_nk set note = 'changed' where ${one("note = 'copy'")}`), delta, "one of the copies changed");
    await step(() => sql.query(`delete from delta_nk where ${one("note = 'copy'")}`), delta, "one of the copies deleted");
    await step(() => sql.query("delete from delta_nk where note in ('copy', 'changed')"), delta, "every copy deleted");
    await step(() => sql.query("insert into delta_nk values (6, null, 'none')"), rerun, "a row with no value in a column: its key names it by no equality");
    await step(() => sql.query(`update delta_nk set g = 7 where ${one("g = 3")}`), delta, "another row, beside it");
    await step(() => sql.query("update delta_nk set v = 2 where note = 'none'"), rerun, "the row with no value, changed to have one");
    await step(() => sql.query("update delta_nk set v = 3 where note = 'none'"), delta, "and changed again");
    await live.close();
    // Under an ORDER BY copies tie, and a tie goes to a run: a copy that comes runs, and so does every change while the result holds it.
    const ordered = "select g, v, note from delta_nk where g < 40 order by g, v, note";
    const live2 = await sql.watch<Record<string, unknown>>(ordered, []);
    await same(live2, ordered, [], () => sql.query("insert into delta_nk values (8, 6, 'alone')"), delta, "a row with no copy, ordered");
    await same(live2, ordered, [], () => sql.query("insert into delta_nk values (8, 6, 'alone')"), rerun, "its copy, a tie");
    // No row of the table has a v of 7 or more, so these make no copies.
    await same(live2, ordered, [], () => sql.query("insert into delta_nk values (2, 8, 'other')"), rerun, "another row, with the copies held");
    await same(live2, ordered, [], () => sql.query(`delete from delta_nk where ${one("note = 'alone'")}`), rerun, "one copy gone");
    await same(live2, ordered, [], () => sql.query("insert into delta_nk values (2, 9, 'other')"), delta, "and with none held, a row probes again");
    await live2.close();
    // The key is the whole row only while every change logs it whole.
    const live3 = await sql.watch<Record<string, unknown>>(text, []);
    const step3 = async (write: () => PromiseLike<unknown>, cost: { reruns: number; deltas: number }, what: string) => {
      await costs(live3, write, cost, `${what}: what it cost`);
      await sameAsRun(live3.data, sql, text, `${what}: the rows are a fresh run's`);
    };
    await sql.query("alter table delta_nk replica identity default");
    await live3.sync();
    await step3(() => sql.query(`update delta_nk set note = 'x' where ${one("g = 9")}`), rerun, "no key, and nothing of the old row logged");
    await sql.query("alter table delta_nk replica identity nothing");
    await live3.sync();
    await step3(() => sql.query(`update delta_nk set note = 'y' where ${one("g = 9")}`), rerun, "replica identity nothing");
    await sql.query("alter table delta_nk replica identity full");
    await live3.sync();
    // The last run's rows are its keys again: each change since ran.
    await step3(() => sql.query(`update delta_nk set note = 'z' where ${one("g = 9")}`), delta, "whole again, probed");
    await live3.close();
    // A numeric's equal values can differ in their bytes (1.0 and 1.00), so no key is made of one.
    await sql.query("create table delta_nk_num (x numeric, n int) with (autovacuum_enabled = false)");
    await sql.query("alter table delta_nk_num replica identity full");
    await sql.query("insert into delta_nk_num select x, x from generate_series(1, 4000) x");
    const num = "select x, n from delta_nk_num where n < 100";
    const live4 = await sql.watch<Record<string, unknown>>(num, []);
    await costs(live4, () => sql.query("update delta_nk_num set x = 1.00 where n = 1"), rerun, "a numeric column");
    await sameAsRun(live4.data, sql, num);
    await live4.close();
    // A partitioned table with no key, each partition's changes logged whole; one partition that logs less sends it to runs.
    await sql.query("create table delta_nkp (g int not null, v int not null) partition by range (g)");
    await sql.query("create table delta_nkp_1 partition of delta_nkp for values from (0) to (200) with (autovacuum_enabled = false)");
    await sql.query("create table delta_nkp_2 partition of delta_nkp for values from (200) to (400) with (autovacuum_enabled = false)");
    await sql.query("alter table delta_nkp_1 replica identity full");
    await sql.query("alter table delta_nkp_2 replica identity full");
    await sql.query("insert into delta_nkp select x % 400, x % 7 from generate_series(1, 4000) x");
    await sql.query("create index on delta_nkp (g)");
    await sql.query("analyze delta_nkp");
    const parts = "select g, v from delta_nkp where g between 190 and 220";
    const live5 = await sql.watch<Record<string, unknown>>(parts, []);
    const step5 = async (write: () => PromiseLike<unknown>, cost: { reruns: number; deltas: number }, what: string) => {
      await costs(live5, write, cost, `${what}: what it cost`);
      await sameAsRun(live5.data, sql, parts, `${what}: the rows are a fresh run's`);
      assert.equal(live5.repairCount, 0, `${what}: no repair`);
    };
    await step5(() => sql.query("insert into delta_nkp values (195, 1)"), delta, "a copy in a partition");
    await step5(() => sql.query("update delta_nkp set g = 205 where ctid = (select min(ctid) from delta_nkp_1 where g = 195 and v = 1) and tableoid = 'delta_nkp_1'::regclass"), delta, "a copy moved to the other partition");
    await step5(() => sql.query("delete from delta_nkp where g = 205 and v = 1"), delta, "deleted there");
    await sql.query("alter table delta_nkp_2 replica identity default");
    await live5.sync();
    await step5(() => sql.query("insert into delta_nkp values (196, 2)"), rerun, "a partition that logs no old row");
    await step5(() => sql.query("insert into delta_nkp values (196, 2)"), rerun, "and still");
    await live5.close();
  });

  faultsTest("an error inside a secondary probe while its nested capture frame is pushed, or on the commit ring while the primary probe's capture is paused, unwinds cleanly and later turns keep probing", { timeout: 60_000 }, async (t) => {
    await sql.query("create table delta_sf_orgs (id int primary key, name text not null, active bool not null default true) with (autovacuum_enabled = false)");
    await sql.query("create table delta_sf_items (id int primary key, org int not null, n int not null) with (autovacuum_enabled = false)");
    await sql.query("create index on delta_sf_items (org)");
    await sql.query("insert into delta_sf_orgs select g, 'org' || g, g <= 2 from generate_series(1, 6) g");
    await sql.query("insert into delta_sf_items select g, 1 + (g % 6), g % 5 from generate_series(1, 60) g");
    await sql.query("analyze delta_sf_orgs, delta_sf_items");

    const text = "select i.id, o.name, i.n from delta_sf_items i join delta_sf_orgs o on o.id = i.org where o.active and i.n >= 0 order by o.name, i.id";
    await admin.query("alter database kyber_test_delta set kyber.sec_probe_faults = 1");
    await restart();
    try {
      const live = await sql.as({ settings: { enable_hashjoin: "off", enable_mergejoin: "off" } }).watch<{ id: number; name: string; n: number }>(text, []);
      await sameAsRun(live.data, sql, text);
      // The first secondary write triggers the planted error inside the nested capture frame (on the commit ring, with the primary probe's capture paused); the worker unwinds the capture and falls back to a rerun.
      await same(live, text, [], () => sql.query("update delta_sf_orgs set active = false where id = 1"), rerun, "faulted secondary probe falls back to rerun");
      // Later turns must still probe cleanly on the delta path with no stale capture state or leaked context.
      await same(live, text, [], () => sql.query("update delta_sf_orgs set active = true where id = 1"), delta, "next secondary write probes cleanly after unwind");
      await same(live, text, [], () => sql.query("delete from delta_sf_items where id = 6"), delta, "driving DELETE works cleanly after secondary-probe unwind");
      await live.close();
    } finally {
      await admin.query("alter database kyber_test_delta reset kyber.sec_probe_faults");
      await restart();
    }
  });

  test("a write that reaches many queries of one statement probes them in one pass, and each gets what its own run returns", { timeout: 60_000 }, async () => {
    const tab = await table();
    // Twenty ranges over owner: a row of owner 39 is in every one, a row of owner 25 in the first six. A write tried again (byPath) takes another row of owner 39.
    const text = `select id, owner, title, n from ${tab} where owner >= $1 order by id`;
    const lives = await Promise.all(Array.from({ length: 20 }, (_, i) => sql.watch<{ id: number; owner: number; title: string; n: number }>(text, [20 + i])));
    const sync = () => Promise.all(lives.map((l) => l.sync()));
    const fresh = async (what: string) => {
      for (const [i, l] of lives.entries()) await sameAsRun(l.data, sql, text, [20 + i], `${what}: query ${20 + i} is a fresh run's`);
      assert.equal(lives.reduce((n, l) => n + l.repairCount, 0), 0, `${what}: no repair`);
    };
    for (const [write, n, what] of [
      [(i: number) => sql.query(`update ${tab} set title = 'one' where id = ${39 + 400 * i}`), 20, "a row in every range changes"],
      [(i: number) => sql.query(`update ${tab} set owner = 25 where id = ${79 + 400 * i}`), 20, "a row moves out of fourteen of them"],
      [(i: number) => sql.query(`insert into ${tab} (id, owner, title) values (${5000 + i}, 30, 'new')`), 11, "a row comes into eleven"],
      [(i: number) => sql.query(`delete from ${tab} where id = ${119 + 400 * i}`), 20, "a row leaves every one"],
    ] as const) {
      const a = await byPath(write, sync, n, what);
      const b = await server();
      assert.ok(b.family_probes - a.family_probes >= 1, `${what}: in one family probe`);
      assert.equal(b.family_probe_queries - a.family_probe_queries, n, `${what}: which answered each query it reached`);
      await fresh(what);
    }
    await Promise.all(lives.map((l) => l.close()));
    // Parameters of several types, a NULL among them, one read twice and one in a column: each query's own.
    const typed = `select id, title || $1::text as t, n * $2::numeric as v, $3::int as p from ${tab} where owner = 38 and n >= coalesce($3::int, 0) order by id`;
    const params: [string, number, number | null][] = [["a", 1.5, null], ["b", 2, 0], ["c", -1, 1], ["d", 0.25, null], ["e", 3, 2], ["f", 0, 4]];
    const typedLives = await Promise.all(params.map((p) => sql.watch(typed, p)));
    const typedSync = () => Promise.all(typedLives.map((l) => l.sync()));
    // A query that held the row takes its change, and one whose WHERE the row passes now: a query whose $3 neither version passes takes nothing, so 4, 5 and 5 of the six take these.
    for (const [n, what, takes] of [[1, "a row of three enters a fourth", 4], [3, "and a fifth", 5], [0, "and leaves two", 5]] as const) {
      const a = await byPath(() => sql.query(`update ${tab} set n = ${n} where id = 38`), typedSync, takes, what);
      const b = await server();
      assert.ok(b.family_probes - a.family_probes >= 1, `${what}: in one family probe`);
      for (const [i, l] of typedLives.entries()) await sameAsRun(l.data, sql, typed, params[i] as never, `${what}: ${JSON.stringify(params[i])} is a fresh run's`);
    }
    await Promise.all(typedLives.map((l) => l.close()));
    // An array as the parameter, each query's list of owners its own: an array type has no array type of its own, so the family carries each as its text.
    const listed = `select id, owner, title from ${tab} where owner = any($1::int[]) order by id`;
    const lists = [[37, 1], [37, 2, 3], [37], [5, 37, 6], [37, 7], [8]];
    const listLives = await Promise.all(lists.map((l) => sql.watch(listed, [l])));
    const listSync = () => Promise.all(listLives.map((l) => l.sync()));
    const a = await byPath((i) => sql.query(`update ${tab} set title = 'listed${i}' where id = 37`), listSync, 5, "a row of the owner five lists name");
    const b = await server();
    assert.ok(b.family_probes - a.family_probes >= 1, "lists: in one family probe");
    assert.equal(b.family_probe_queries - a.family_probe_queries, 5, "lists: which answered the five");
    for (const [i, l] of listLives.entries()) await sameAsRun(l.data, sql, listed, [lists[i]] as never, `${JSON.stringify(lists[i])} is a fresh run's`);
    await Promise.all(listLives.map((l) => l.close()));
  });

  test("a write that reaches more queries of one statement on one client than a batch weighs: the rest probe in the batches after, none run", { timeout: 120_000 }, async () => {
    const tab = await table();
    // 1,100 queries on one client, every one holding owner 39's rows: a batch weighs the first 1,000 of its list, and the other 100 would run where their turns were probes.
    const text = `select id, title from ${tab} where owner = 39 and n >= $1 order by id`;
    const lives = await Promise.all(Array.from({ length: 1100 }, (_, i) => sql.watch<{ id: number; title: string }>(text, [-i])));
    const sync = () => Promise.all(lives.map((l) => l.sync({ timeout: 30_000 })));
    await byPath((i) => sql.query(`update ${tab} set title = 'every one ${i}' where id = 39`), sync, lives.length, "a row every query holds");
    const want = await sql.query(text, [0]);
    for (const l of lives) sameRows(l.data, want, text);
    assert.equal(lives.reduce((n, l) => n + l.repairCount, 0), 0, "no repair");
    await Promise.all(lives.map((l) => l.close()));
  });

  test("a family probe that fails for one query's parameters: that query gets its own error, the rest their rows, and the statement's queries probe one at a time after", { timeout: 60_000 }, async () => {
    const tab = await table();
    // n is 0 throughout: n - $1 is zero only once a write sets a row's n to 3.
    const text = `select id, 100 / (n - $1) as q from ${tab} where owner = 37 order by id`;
    const lives = await Promise.all([1, 2, 3, 4, 5].map((p) => sql.watch<{ id: number; q: number }>(text, [p])));
    const readers = lives.map((l) => new Reader(l));
    const sync = () => Promise.all(lives.map((l) => l.sync()));
    const a = await byPath((i) => sql.query(`update ${tab} set n = 0, title = 'pre${i}' where id = 37`), sync, 5, "a change all five take");
    const b = await server();
    assert.ok(b.family_probes - a.family_probes >= 1, "in one family probe");
    await sql.query(`update ${tab} set n = 3 where id = 77`);
    await Promise.allSettled(lives.map((l) => l.sync({ timeout: 10_000 })));
    await readers[2]!.done;
    assert.match(String((readers[2]!.error as Error | undefined)?.message), /division by zero/, "the query whose parameter divides by zero ends with Postgres's error");
    for (const p of [1, 2, 4, 5]) await sameAsRun(lives[p - 1]!.data, sql, text, [p], `query ${p} has its rows`);
    const c = await server();
    await sql.query(`update ${tab} set title = 'after' where id = 117`);
    await Promise.all([0, 1, 3, 4].map((i) => lives[i]!.sync()));
    const d = await server();
    assert.equal(d.family_probes, c.family_probes, "no family probe after its own failed");
    for (const p of [1, 2, 4, 5]) await sameAsRun(lives[p - 1]!.data, sql, text, [p], `query ${p}, probed alone, is a fresh run's`);
    await Promise.all(lives.map((l) => l.close().catch(() => {})));
  });

  faultsTest("a family probe's first outcomes are on probation of their own: a value one builds wrong is caught, the run's result delivered, and the statement taken off the path", { timeout: 60_000 }, async (t) => {
    const tab = await table();
    // Rows with no title carry no text value to build wrong: the statement's own probation spends no fault.
    await sql.query(`update ${tab} set title = null where owner = 36 and id <= 1000`);
    const text = `select id, title, n from ${tab} where owner = 36 and n >= $1 order by id`;
    await admin.query("alter database kyber_test_delta set kyber.delta_faults = 1");
    await admin.query("alter database kyber_test_delta set kyber.delta_probation = 8");
    await restart();
    try {
      const first = await sql.watch<{ id: number; title: string | null; n: number }>(text, [0]);
      await first.sync();
      const a = await server();
      for (let i = 0; i < 8; i++) await costs(first, () => sql.query(`update ${tab} set n = n + 1 where id = 36`), rerun, `the statement's probation, change ${i + 1}, probed alone`);
      const b = await server();
      assert.deepEqual([b.probation_passes - a.probation_passes, b.probation_failures - a.probation_failures, b.family_probes - a.family_probes], [8, 0, 0], "eight changes on probation, none a family's");
      // Five queries more: a change with a title reaches all six, in one family probe, the first of the family's own probation.
      const lives = [first, ...(await Promise.all([-1, -2, -3, -4, -5].map((p) => sql.watch<{ id: number; title: string | null; n: number }>(text, [p]))))];
      await Promise.all(lives.map((l) => l.sync()));
      const c = await server();
      await sql.query(`update ${tab} set title = 'changed' where id = 1036`);
      await Promise.all(lives.map((l) => l.sync()));
      const d = await server();
      assert.ok(d.family_probes - c.family_probes >= 1, "a family probe worked them out");
      assert.deepEqual([d.probation_failures - c.probation_failures, d.off_path - c.off_path], [1, 1], "its probation caught the value built wrong, and the statement is off the path");
      for (const [i, l] of lives.entries()) await sameAsRun(l.data, sql, text, [i === 0 ? 0 : -i], `query ${i}: what it holds is a fresh run's`);
      assert.equal(lives.reduce((n, l) => n + l.repairCount, 0), 0, "no state built wrong reached a client");
      await Promise.all(lives.map((l) => l.close()));
    } finally {
      await admin.query("alter database kyber_test_delta reset kyber.delta_faults");
      await admin.query("alter database kyber_test_delta set kyber.delta_probation = 0");
      await restart();
    }
  });

  faultsTest("a family probe's pass that takes longer than the probes' time in a turn still gives each query it answered that answer, once", { timeout: 60_000 }, async (t) => {
    const tab = await table();
    // Eight ranges over owner, each holding owner 39's rows. The pass waits 20 ms, past the 5 ms the probes of a turn may take (KYBER_FAMILY_MAX_MS), as a slow server's pass does.
    const text = `select id, owner, title from ${tab} where owner >= $1 order by id`;
    await admin.query("alter database kyber_test_delta set kyber.family_pause = 20");
    await restart();
    try {
      const lives = await Promise.all(Array.from({ length: 8 }, (_, i) => sql.watch<{ id: number; owner: number; title: string }>(text, [30 + i])));
      const a = await byPath((i) => sql.query(`update ${tab} set title = 'paused${i}' where id = ${39 + 400 * i}`), () => Promise.all(lives.map((l) => l.sync())), 8, "a row in every range changes");
      const b = await server();
      assert.deepEqual([b.family_probes - a.family_probes, b.family_probe_queries - a.family_probe_queries], [1, 8], "one pass, and each query took its answer once");
      for (const [i, l] of lives.entries()) await sameAsRun(l.data, sql, text, [30 + i], `query ${30 + i} is a fresh run's`);
      await Promise.all(lives.map((l) => l.close()));
    } finally {
      await admin.query("alter database kyber_test_delta reset kyber.family_pause");
      await restart();
    }
  });

  test("kyber.max_result_bytes holds as changes add to a result: the run they send it to ends it", async () => {
    await sql.query("create table delta_bytes (id int primary key, t text)");
    await sql.query("insert into delta_bytes values (1, 'x')");
    const limited = new Postgres(db, { max: 2, connection: { "kyber.max_result_bytes": "1MB" } });
    try {
      const live = await limited.watch<{ id: number; t: string }>("select id, t from delta_bytes order by id", []);
      const reader = new Reader(live);
      for (let i = 2; i < 6; i++) await sql.query("insert into delta_bytes values ($1, repeat('y', 400000))", [i]);
      await assert.rejects(async () => await live.sync({ timeout: 20_000 }), /max_result_bytes/);
      assert.match(String((reader.error as Error | undefined)?.message), /max_result_bytes/);
    } finally {
      await limited.end();
    }
  });
});
