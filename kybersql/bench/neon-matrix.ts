// The SQL matrix Neon Realtime was measured on (SDK 0.2.2, 2026-12-13), on Kyber. For each statement and write it logs the path the worker took (probes, a family or a run), the bytes the subscriber read, and holds the result to a fresh run; bench_* logs commit-to-event p50 and p95 over 50 single-row updates, and s12 checks an invariant on every state 8 writers' transfers deliver.
//
//   KYBER_BENCH_PG=postgres://… [KYBER_MATRIX_STEADY=1] env -u NODE_COMPAT node bench/neon-matrix.ts [s01 s05 extra bench …]
//
// KYBER_BENCH_PG names a server with kyber preloaded; it makes and drops a database of its own, and a role for s10. KYBER_MATRIX_STEADY=1 turns probation off, for the path's steady state. One subscription runs at a time, so the server's counts are its own, except in s12. NDJSON on stdout.
import assert from "node:assert/strict";
import net from "node:net";
import { once } from "node:events";
import { setTimeout as sleep } from "node:timers/promises";
import postgres from "postgres";
import { type LiveQuery } from "../src/index.ts";
import { Postgres, type PostgresRow } from "../test/reference/index.ts";

type Shape = { name: string; sql: string; params?: unknown[]; order?: boolean };
type Scenario = { setup: string; subs: Shape[]; steps: [string, string | string[]][] };
const S: Record<string, Scenario> = {};

S.s01_equality = {
  setup: `drop table if exists t1 cascade; create table t1(id int primary key, a int, b text, c int);
          insert into t1 select g, g % 3, 'b' || g, 0 from generate_series(1, 9) g;`,
  subs: [{ name: "eq", sql: "select id, a, b from t1 where a = $1", params: [1] }],
  steps: [
    ["a insert matching", "insert into t1 values (100, 1, 'new', 0)"],
    ["b update matching row's b", "update t1 set b = 'b-upd' where id = 1"],
    ["c update matching row's a out of predicate", "update t1 set a = 2 where id = 4"],
    ["c2 update non-matching row's a into predicate", "update t1 set a = 1 where id = 2"],
    ["d update non-matching row", "update t1 set b = 'zzz' where id = 3"],
    ["e update unprojected c on matching row", "update t1 set c = c + 1 where id = 1"],
    ["e2 no-op update (same values) on matching row", "update t1 set b = b where id = 1"],
    ["f delete matching row", "delete from t1 where id = 100"],
    ["g insert non-matching", "insert into t1 values (101, 2, 'nm', 0)"],
    ["h update primary key of matching row", "update t1 set id = 200 where id = 7"],
    ["i truncate", "truncate t1"],
    ["j insert after truncate", "insert into t1 values (1, 1, 'again', 0)"],
  ],
};

S.s02_range = {
  setup: `drop table if exists t2 cascade; create table t2(id int primary key, score int, other int);
          insert into t2 select g, g * 10, 0 from generate_series(1, 10) g;`,
  subs: [{ name: "range", sql: "select id, score from t2 where score > $1", params: [50] }],
  steps: [
    ["insert above", "insert into t2 values (11, 75, 0)"],
    ["insert below", "insert into t2 values (12, 5, 0)"],
    ["update crossing in", "update t2 set score = 55 where id = 2"],
    ["update crossing out", "update t2 set score = 1 where id = 9"],
    ["update within (stays above)", "update t2 set score = 99 where id = 10"],
    ["update unprojected other on matching", "update t2 set other = 1 where id = 10"],
    ["update below stays below", "update t2 set score = 2 where id = 1"],
  ],
};

S.s03_order = {
  setup: `drop table if exists t3 cascade; create table t3(id int primary key, score int, label text);
          insert into t3 select g, g * 10, 'l' || g from generate_series(1, 8) g;`,
  subs: [
    { name: "order_total", sql: "select id, score, label from t3 order by score desc, id asc", order: true },
    { name: "order_ties", sql: "select id, score, label from t3 order by score desc", order: false },
  ],
  steps: [
    ["update non-sort label", "update t3 set label = 'L' where id = 3"],
    ["update score: middle -> top", "update t3 set score = 1000 where id = 4"],
    ["update score: top -> bottom", "update t3 set score = 0 where id = 4"],
    ["update score: create tie", "update t3 set score = 50 where id = 6"],
    ["insert new top", "insert into t3 values (9, 5000, 'top')"],
    ["insert in middle", "insert into t3 values (10, 35, 'mid')"],
    ["delete middle", "delete from t3 where id = 5"],
    ["two rows swap in one tx", ["update t3 set score = 70 where id = 8", "update t3 set score = 80 where id = 7"]],
  ],
};

S.s04_topk = {
  setup: `drop table if exists t4 cascade; create table t4(id int primary key, score int, label text);
          insert into t4 select g, g * 10, 'l' || g from generate_series(1, 10) g;`,
  subs: [{ name: "topk", sql: "select id, score, label from t4 order by score desc, id limit 5", order: true }],
  steps: [
    ["a update non-sort col inside window", "update t4 set label = 'in' where id = 9"],
    ["b insert new #1 pushing out #5", "insert into t4 values (11, 1000, 'new1')"],
    ["c delete #2 (#6 must enter)", "delete from t4 where id = 10"],
    ["d update outside top5, stays outside", "update t4 set score = 15 where id = 1"],
    ["e update outside row's non-sort col", "update t4 set label = 'out' where id = 2"],
    ["f reorder within window", "update t4 set score = 85 where id = 7"],
    ["g #1 drops below window", "update t4 set score = 1 where id = 11"],
    ["h outside row rises into window", "update t4 set score = 2000 where id = 3"],
  ],
};

S.s05_joins = {
  setup: `drop table if exists ch cascade; drop table if exists p cascade;
          create table p(id int primary key, name text);
          create table ch(id int primary key, parent_id int, val int);
          insert into p select g, 'p' || g from generate_series(1, 4) g;
          insert into ch select g, 1 + (g % 3), g from generate_series(1, 12) g;`,
  subs: [
    { name: "inner", sql: "select ch.id, ch.val, p.name from ch join p on p.id = ch.parent_id" },
    { name: "left", sql: "select p.id, p.name, ch.id as cid, ch.val from p left join ch on ch.parent_id = p.id" },
    { name: "inner_filtered", sql: "select ch.id, ch.val, p.name from ch join p on p.id = ch.parent_id where p.id = $1", params: [2] },
  ],
  steps: [
    ["insert child", "insert into ch values (100, 2, 7)"],
    ["update child val", "update ch set val = 999 where id = 1"],
    ["update parent name (1 parent -> many children)", "update p set name = 'P2' where id = 2"],
    ["update parent unrelated column... (name of parent with no children)", "update p set name = 'P4' where id = 4"],
    ["move child to other parent", "update ch set parent_id = 3 where id = 100"],
    ["insert childless parent", "insert into p values (5, 'p5')"],
    ["delete parent with children", "delete from p where id = 1"],
    ["delete child", "delete from ch where id = 2"],
  ],
};

for (const ri of ["default", "full"]) {
  S[`s06_agg_${ri}`] = {
    setup: `drop table if exists t6_${ri} cascade; create table t6_${ri}(id int primary key, g int, val int, label text);
            alter table t6_${ri} replica identity ${ri};
            insert into t6_${ri} select x, x % 3, x, 'v' || x from generate_series(1, 9) x;`,
    subs: [
      { name: `agg_count_${ri}`, sql: `select g, count(*), sum(val) from t6_${ri} group by g` },
      { name: `agg_minmax_${ri}`, sql: `select g, min(val), max(val), string_agg(label, ',' order by id) from t6_${ri} group by g` },
      { name: `agg_global_${ri}`, sql: `select count(*), sum(val) from t6_${ri}` },
    ],
    steps: [
      ["update val", `update t6_${ri} set val = 100 where id = 1`],
      ["change g (row moves group)", `update t6_${ri} set g = 2 where id = 1`],
      ["insert into new group", `insert into t6_${ri} values (50, 7, 5, 'new')`],
      ["update unaggregated? (label, used by string_agg)", `update t6_${ri} set label = 'L' where id = 3`],
      ["delete row", `delete from t6_${ri} where id = 2`],
      ["delete last row of group 7", `delete from t6_${ri} where id = 50`],
    ],
  };
}

S.s07_window = {
  setup: `drop table if exists t7 cascade; create table t7(id int primary key, grp int, val int);
          insert into t7 select g, g % 3, g * 7 % 20 from generate_series(1, 12) g;`,
  subs: [
    { name: "win_rownum", sql: "select id, grp, val, row_number() over (partition by grp order by val desc, id) rn from t7" },
    { name: "win_sum", sql: "select id, grp, val, sum(val) over (partition by grp) s from t7" },
  ],
  steps: [
    ["update val in partition 1", "update t7 set val = 100 where id = 1"],
    ["insert into partition 2", "insert into t7 values (50, 2, 3)"],
    ["move row partition 0 -> 1", "update t7 set grp = 1 where id = 3"],
    ["delete from partition 2", "delete from t7 where id = 50"],
  ],
};

S.s08_setops = {
  setup: `drop table if exists t8 cascade; drop table if exists t8b cascade;
          create table t8(id int primary key, g int, v int, label text);
          create table t8b(g int primary key, active bool, parent int);
          insert into t8 select x, x % 4, x, 'l' || x from generate_series(1, 12) x;
          insert into t8b select x, x % 2 = 0, nullif(x - 1, -1) from generate_series(0, 5) x;`,
  subs: [
    { name: "distinct", sql: "select distinct g from t8" },
    { name: "distinct_on", sql: "select distinct on (g) g, id, v from t8 order by g, v desc", order: true },
    { name: "union", sql: "select g from t8 where v > 6 union select g from t8b where active" },
    { name: "union_all", sql: "select g, 'a' src from t8 where v > 9 union all select g, 'b' from t8b where active" },
    { name: "cte", sql: "with x as (select g, v from t8 where v > 3) select g, count(*) from x group by g" },
    { name: "recursive", sql: "with recursive r(g, depth) as (select g, 0 from t8b where g = 0 union all select t8b.g, r.depth + 1 from t8b join r on t8b.parent = r.g) select g, depth from r" },
    { name: "in_subquery", sql: "select id, g from t8 where g in (select g from t8b where active)" },
    { name: "correlated_scalar", sql: "select b.g, (select count(*) from t8 where t8.g = b.g) n from t8b b" },
    { name: "exists", sql: "select b.g from t8b b where exists (select 1 from t8 where t8.g = b.g and t8.v > 10)" },
  ],
  steps: [
    ["insert t8 row new g", "insert into t8 values (100, 5, 50, 'n')"],
    ["update t8 v", "update t8 set v = 0 where id = 12"],
    ["update t8 g", "update t8 set g = 1 where id = 2"],
    ["toggle t8b active", "update t8b set active = not active where g = 1"],
    ["re-parent t8b (recursive)", "update t8b set parent = null where g = 3"],
    ["delete t8 row", "delete from t8 where id = 100"],
  ],
};

S.s09_functions = {
  setup: `drop table if exists t9 cascade; create table t9(id int primary key, v int, ts timestamptz default now());
          insert into t9 select g, g from generate_series(1, 5) g;
          create or replace function f_imm(int) returns int language sql immutable as 'select $1 * 2';
          create or replace function f_stable_sql(int) returns int language sql stable as 'select $1 + (select count(*)::int from t9)';
          create or replace function f_stable_plpgsql(x int) returns int language plpgsql stable as $$ begin return x + 1; end $$;
          create or replace function f_stable_clock(x int) returns text language plpgsql stable as $$ begin return x::text || clock_timestamp()::text; end $$;
          create or replace function f_volatile(x int) returns int language plpgsql volatile as $$ begin return x; end $$;`,
  subs: [
    { name: "fn_immutable", sql: "select id, f_imm(v) from t9" },
    { name: "fn_stable_sql", sql: "select id, f_stable_sql(v) from t9" },
    { name: "fn_stable_plpgsql", sql: "select id, f_stable_plpgsql(v) from t9" },
    { name: "fn_stable_clock", sql: "select id, f_stable_clock(v) from t9" },
    { name: "fn_volatile", sql: "select id, f_volatile(v) from t9" },
    { name: "fn_now", sql: "select id, v from t9 where ts <= now()" },
    { name: "fn_now_projected", sql: "select id, now() from t9" },
    { name: "fn_random_uuid", sql: "select id, gen_random_uuid() from t9" },
    { name: "fn_random", sql: "select id from t9 where random() < 2" },
    { name: "fn_clock_direct", sql: "select id, clock_timestamp() from t9" },
    { name: "fn_current_user", sql: "select id, current_user from t9" },
    { name: "fn_nextval", sql: "select id, txid_current() from t9" },
  ],
  steps: [
    ["update v", "update t9 set v = v + 10 where id = 1"],
    ["insert", "insert into t9 (id, v) values (6, 6)"],
  ],
};

S.s10_schema = {
  setup: `drop table if exists np_default, np_full, np_nothing, part, part_1, part_2, rls_t, rls_force cascade; drop view if exists v_t1;
          create table np_default(a int, b text); insert into np_default values (1,'x'),(1,'x'),(2,'y');
          create table np_full(a int, b text); alter table np_full replica identity full; insert into np_full values (1,'x'),(1,'x'),(2,'y');
          create table np_nothing(a int, b text); alter table np_nothing replica identity nothing; insert into np_nothing values (1,'x'),(2,'y');
          create table part(id int, k int, v text, primary key (id, k)) partition by range (k);
          create table part_1 partition of part for values from (0) to (10);
          create table part_2 partition of part for values from (10) to (20);
          insert into part values (1, 1, 'a'), (2, 15, 'b');
          create or replace view v_t1 as select id, a, b from t1 where a = 1;
          create table rls_t(id int primary key, owner text, v int); alter table rls_t enable row level security;
          create policy p_own on rls_t using (owner = current_user);
          insert into rls_t values (1, 'neondb_owner', 1), (2, 'other', 2);
          create table rls_force(id int primary key, owner text, v int); alter table rls_force enable row level security; alter table rls_force force row level security;
          create policy p_own2 on rls_force using (owner = current_user);
          insert into rls_force values (1, 'neondb_owner', 1), (2, 'other', 2);
          insert into t1 values (300, 1, 'view-row', 0) on conflict do nothing;`,
  subs: [
    { name: "nopk_default", sql: "select a, b from np_default" },
    { name: "nopk_full", sql: "select a, b from np_full" },
    { name: "nopk_nothing", sql: "select a, b from np_nothing" },
    { name: "partitioned", sql: "select id, k, v from part" },
    { name: "view", sql: "select id, a, b from v_t1" },
    { name: "rls_enabled", sql: "select id, owner, v from rls_t" },
    { name: "rls_forced", sql: "select id, owner, v from rls_force" },
  ],
  steps: [
    ["np_default insert dup", "insert into np_default values (1, 'x')"],
    ["np_default update", "update np_default set b = 'z' where a = 2"],
    ["np_full update one of dups", "update np_full set b = 'q' where ctid = (select min(ctid) from np_full where a = 1)"],
    ["np_full delete", "delete from np_full where a = 2"],
    ["np_nothing insert", "insert into np_nothing values (3, 'w')"],
    ["partition insert p2", "insert into part values (3, 12, 'c')"],
    ["partition update crossing partitions", "update part set k = 5 where id = 2"],
    ["view base update", "update t1 set b = 'view-upd' where id = 300"],
    ["rls insert visible + invisible", ["insert into rls_force values (3, 'neondb_owner', 3)", "insert into rls_force values (4, 'other', 4)"]],
  ],
};


const errors: Record<string, [string, unknown[]]> = {
  missing_table: ["select id from does_not_exist", []],
  syntax: ["selec id from e1", []],
  div_zero_baseline: ["select id, 10 / (d - 1) from e1", []],
  div_zero_later: ["select id, 10 / d from e1", []],
  bad_param_type: ["select id from e1 where id = $1", ["not-an-int"]],
  ddl: ["create table nope(x int)", []],
  dml: ["update e1 set d = 1", []],
  multi_stmt: ["select 1; select 2", []],
  no_table: ["select 1 as x", []],
  for_update: ["select id from e1 for update", []],
  system_catalog: ["select relname from pg_class where relname = 'e1'", []],
  jsonb_ops: ["select id, jsonb_build_object('d', d) from e1", []],
  lateral: ["select e1.id, x.v from e1, lateral (select e1.d * 2 as v) x", []],
  tablesample: ["select id from e1 tablesample system (50)", []],
};

S.extra_errors = {
  setup: `drop table if exists e1; create table e1(id int primary key, d int); insert into e1 values (1, 1), (2, 2);
  drop table if exists e_priv; create table e_priv(id int primary key);`,
  subs: Object.entries(errors).map(([name, [sql, params]]) => ({ name, sql, params })),
  steps: [],
};

S.extra_bulk = {
  setup: `drop table if exists bulk; create table bulk(id int primary key, a int, b int, g int);
  insert into bulk select x, x % 2, 0, x % 50 from generate_series(1, 20000) x;`,
  subs: [
    { name: "filter", sql: "select id, b from bulk where a = 1" },
    { name: "group", sql: "select g, sum(b) from bulk group by g" },
  ],
  steps: [
  ["update 10 matching rows", "update bulk set b = b + 1 where id <= 20"],
  ["update 1000 matching rows", "update bulk set b = b + 1 where id <= 2000"],
  ["update 10000 matching rows", "update bulk set b = b + 1 where a = 1"],
  ["insert 5000 rows", "insert into bulk select x, x % 2, 0, x % 50 from generate_series(20001, 25000) x"],
  ["delete 5000 rows", "delete from bulk where id > 20000"],
],
};

for (const ri of ["default", "full"]) {
  const t = `lat_${ri}`;
  const shapes = {
    filter: `select id, a, b from ${t} where a = 1`,
    join: `select x.id, x.b, p.name from ${t} x join lat_p p on p.id = x.a where x.a <= 2`,
    groupby: `select g, count(*), sum(b) from ${t} group by g`,
  };
  S[`bench_${ri}`] = {
    setup: `drop table if exists lat_p cascade; create table lat_p(id int primary key, name text);
  insert into lat_p select g, 'p' || g from generate_series(1, 20) g;
      drop table if exists ${t} cascade; create table ${t}(id int primary key, a int, b int, g int);
    alter table ${t} replica identity ${ri};
    insert into ${t} select x, x % 20 + 1, 0, x % 10 from generate_series(1, 2000) x;`,
    subs: Object.entries(shapes).map(([name, sql]) => ({ name, sql })),
    steps: Array.from({ length: 50 }, (_, i) => [String(i), `update ${t} set b = b + 1 where id = ${20 * (i + 1)}`]),
  };
}

const base = process.env.KYBER_BENCH_PG;
if (!base) throw new Error("Set KYBER_BENCH_PG to a throwaway preloaded cluster");
const admin = new Postgres(base);
const name = `kyber_matrix_${process.pid}`;
const url = Object.assign(new URL(base), { pathname: "/" + name }).href;
const setup = postgres(url, { max: 1, onnotice: false });
const db = new Postgres(url, { max: 10 });
const target = new URL(url);
let bytes = 0;
// Nagle off on both sockets: a reply Postgres writes in pieces would otherwise wait out the client's delayed ACK between them, 40 ms on Linux.
const relay = net.createServer({ noDelay: true }, client => {
  const server = net.connect({ port: Number(target.port), host: target.hostname, noDelay: true });
  server.on("data", chunk => { bytes += chunk.length; });
  server.on("error", () => client.destroy());
  client.on("error", () => server.destroy());
  client.on("close", () => server.destroy());
  client.pipe(server).pipe(client);
});
const port = Number(process.env.KYBER_MATRIX_PORT ?? 56699);
relay.listen(port, "127.0.0.1");
await once(relay, "listening");
const subscriber = new Postgres(Object.assign(new URL(url), { hostname: "127.0.0.1", port: String(port) }).href);
const log = (data: unknown) => console.log(JSON.stringify(data));
const server = async () => JSON.parse((await db.query<{ s: string }>("select kyber.server() as s"))[0]!.s);
const metrics = ["reruns", "families", "deltas", "probes", "probation_passes", "delta_breaks", "run_ms", "probe_ms"];
const diff = (a: Record<string, number>, b: Record<string, number>) =>
  Object.fromEntries(metrics.filter(k => k !== "probation_passes" || k in b).map(k => [k, +(b[k]! - a[k]!).toFixed(3)]));
const pct = (xs: number[], p: number) => +xs.slice().sort((a, b) => a - b)[Math.floor(xs.length * p)]!.toFixed(3);

// Only the subscriber goes through the relay. Bytes include protocol overhead and sync replies.
async function watch(shape: Shape, onValue: (rows: PostgresRow[]) => void) {
  const reader = shape.name.startsWith("rls_") ? subscriber.as({ role: "neondb_owner" }) : subscriber;
  return reader.watch(shape.sql, shape.params ?? [], { onValue });
}

async function check(shape: Shape, live: LiveQuery<PostgresRow[]>) {
  const reader = shape.name.startsWith("rls_") ? db.as({ role: "neondb_owner" }) : db;
  const rows = await reader.query(shape.sql, shape.params);
  const normalize = (rs: readonly PostgresRow[]) => {
    const strings = rs.map(r => JSON.stringify(r, (_, v) => typeof v === "bigint" ? String(v) : v));
    return shape.order ? strings : strings.sort();
  };
  assert.deepEqual(normalize(live.data), normalize(rows), shape.sql);
}

async function scenario(key: string, sc: Scenario, shape: Shape) {
  const id = key + "." + shape.name;
  const timed = key.startsWith("bench");
  if (key.startsWith("s10")) await setup.unsafe(S.s01_equality!.setup).simple();
  await setup.unsafe(sc.setup).simple();
  if (key.startsWith("s10")) await db.query("grant select on rls_t, rls_force to neondb_owner");
  let at: number | undefined;
  let live;
  try {
    live = await watch(shape, () => { at ??= performance.now(); });
  } catch (e) {
    if (!key.startsWith("s09") && key !== "extra_errors") throw e;
    log({ id, rejected: (e as Error).message });
    return;
  }
  try {
    if (shape.name === "div_zero_later") {
      await db.query("update e1 set d = 0 where id = 1");
      await assert.rejects(live.sync(), (e: Error) => {
        log({ id, error: e.message });
        return /division by zero/.test(e.message);
      });
      return;
    }
    const volatile = ["fn_stable_clock", "fn_now_projected", "fn_clock_direct", "fn_random_uuid", "fn_nextval", "tablesample"].includes(shape.name);
    if (!volatile) await check(shape, live);
    const start = await server();
    log({ id, sql: shape.sql, rows: live.data.length, eligible: start.delta_queries, volatile });
    const latency: number[] = [];
    let total = 0;
    for (const [step, writes] of sc.steps) {
      const before = await server();
      at = undefined;
      const mark = bytes;
      await db.transaction(async tx => {
        for (const sql of typeof writes === "string" ? [writes] : writes) await tx.query(sql);
      });
      const ack = performance.now();
      await live.sync({ timeout: 30000 });
      const received = bytes - mark;
      total += received;
      const after = await server();
      if (!volatile) await check(shape, live);
      const ms = at === undefined ? null : +(at - ack).toFixed(3);
      log({ id, step, ms, bytes: received, ...diff(before, after) });
      if (timed) {
        assert.notEqual(ms, null, id);
        latency.push(ms!);
        await sleep(150);
      }
    }
    if (timed) {
      assert.ok(total > 0);
      log({ id, n: latency.length, p50: pct(latency, .5), p95: pct(latency, .95), bytes: total, ...diff(start, await server()) });
    }
  } finally {
    await live.close();
  }
}

async function invariant() {
  await setup.unsafe(`create table acct(id int primary key, owner int, bal int);
    insert into acct select g, g % 4, 100 from generate_series(1, 10) g`).simple();
  const shapes: Shape[] = [
    { name: "rows", sql: "select id, owner, bal from acct" },
    { name: "global_sum", sql: "select sum(bal)::int s, count(*)::int n from acct" },
    { name: "group_sum", sql: "select owner, sum(bal)::int s from acct group by owner" },
    { name: "topk", sql: "select id, bal from acct order by bal desc, id limit 3", order: true },
  ];
  const lives = [];
  for (const shape of shapes) {
    let states = 0;
    const live = await watch(shape, rows => {
      states++;
      if (shape.name === "topk") assert.equal(rows.length, 3);
      else {
        if (shape.name === "rows") assert.equal(rows.length, 10);
        if (shape.name === "global_sum") assert.equal(rows[0]!.n, 10);
        assert.equal(rows.reduce((n, r) => n + Number(r.bal ?? r.s), 0), 1000);
      }
    });
    lives.push({ shape, live, states: () => states });
  }
  const mark = bytes;
  let seed = 42;
  const rnd = (n: number) => Math.floor(((seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0) / 2 ** 32) * n);
  await Promise.all(Array.from({ length: 8 }, async () => {
    for (let i = 0; i < 25; i++) {
      const a = 1 + rnd(10);
      const b = (a + rnd(9)) % 10 + 1;
      const amount = 1 + rnd(20);
      const move = rnd(10) < 3;
      await db.transaction(async tx => {
        await tx.query(`select id from acct where id in (${a}, ${b}) order by id for update`);
        await tx.query(`update acct set bal = bal - ${amount} where id = ${a}`);
        await tx.query(`update acct set bal = bal + ${amount} where id = ${b}`);
        if (move) await tx.query(`update acct set owner = (owner + 1) % 4 where id = ${a}`);
      });
    }
  }));
  for (const { live, shape, states } of lives) {
    await live.sync();
    await check(shape, live);
    log({ id: "s12." + shape.name, states: states() });
    await live.close();
  }
  log({ id: "s12", bytes: bytes - mark });
}

const args = process.argv.slice(2);
const want = (key: string) => !args.length || args.some(a => key.startsWith(a));
let role = false;
await admin.query(`create database ${name}`);
try {
  await admin.query(`alter database ${name} set kyber.max_result_rows = 20000`);
  if (process.env.KYBER_MATRIX_STEADY === "1") await admin.query(`alter database ${name} set kyber.delta_probation = 0`);
  if (want("s10_schema")) {
    await admin.query("create role neondb_owner");
    role = true;
  }
  await db.query("create extension kyber");
  const initial = await server();
  assert.ok(initial.preloaded);
  for (const [key, sc] of Object.entries(S)) {
    if (want(key)) for (const shape of sc.subs) await scenario(key, sc, shape);
  }
  if (want("s12_invariant")) await invariant();
  const end = await server();
  if ("probation_failures" in end) assert.equal(end.probation_failures, 0);
  assert.equal(end.delta_mismatches, 0);
} finally {
  await Promise.all([setup.end(), db.end(), subscriber.end()]);
  relay.close();
  await admin.query(`drop database ${name} with (force)`);
  if (role) await admin.query("drop role neondb_owner");
  await admin.end();
}
