// What each kind of write costs a live aggregate, shape by shape: a GROUP BY with no filter, one filtered by a
// parameter (a live query a tenant) and by a literal, and an ungrouped aggregate with a filter. For each write:
// how long from its commit's acknowledgement until the live result reflects it, how the worker got there (runs,
// changes applied, group rows from kept states, groups read again), and that the result is a fresh SELECT's.
//
//   node bench/aggregate-shapes.ts --url postgres://postgres@127.0.0.1:<port>/postgres [--identity default|full] [--tenants 100] [--rows 20000] [--out file.json]
//
// It makes and drops the database kyber_bench_shapes on that server, which must have kyber created in `postgres`.
import assert from "node:assert/strict";
import { writeFileSync } from "node:fs";
import { parseArgs } from "node:util";
import { Postgres } from "../test/reference/index.ts";

const { values: args } = parseArgs({ options: { url: { type: "string" }, identity: { type: "string", default: "default" }, tenants: { type: "string", default: "100" }, rows: { type: "string", default: "20000" }, out: { type: "string" } } });
if (!args.url) throw new Error("--url names no server");
const tenants = Number(args.tenants);
const rows = Number(args.rows);
const name = "kyber_bench_shapes";
const admin = new Postgres(args.url, { max: 1 });
const sql = new Postgres(Object.assign(new URL(args.url), { pathname: `/${name}` }).href, { max: 4 });
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

type Server = { queries: number; reruns: number; deltas: number; probes: number; maintained: number; folds: number; member_seeds: number; delta_mismatches: number; probation_failures: number };
const server = async () => JSON.parse(((await sql.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s) as Server;
const drop = async () => {
  await admin.query(`select pg_terminate_backend(pid) from pg_stat_activity where datname = '${name}'`);
  for (let i = 0; i < 100; i++) {
    try {
      await admin.query(`drop database if exists ${name} with (force)`);
      return;
    } catch (e) {
      if ((e as { code?: string }).code !== "55006") throw e;
      await sleep(50);
    }
  }
};
const quantile = (xs: number[], q: number) => [...xs].sort((a, b) => a - b)[Math.min(xs.length - 1, Math.floor(xs.length * q))]!;

await drop();
await admin.query(`create database ${name} template template0`);
await sql.query("create extension kyber");
await sql.query(`create table items (id int primary key, tenant_id int not null, user_id int not null, grp text not null, val int not null, label text not null default 'x', price numeric(12,2) not null default 0) with (autovacuum_enabled = false)`);
if (args.identity === "full") await sql.query("alter table items replica identity full");
await sql.query("create index on items (tenant_id)");
await sql.query("create index on items (user_id)");
await sql.query(`insert into items select g, g % ${tenants}, g % 500, 'g' || (g % 7), g % 100, 'l' || (g % 50), (g % 400) / 4.0 from generate_series(1, ${rows}) g`);
await sql.query("analyze items");

type Live = { data: unknown; sync(options?: { timeout?: number }): Promise<void>; close(): Promise<void> };
type Shape = { name: string; text: string; params: (tenant: number) => unknown[]; many: boolean };
const shapes: Shape[] = [
  { name: "group by grp, no filter", text: "select grp, count(*) as c, sum(val) as s from items group by grp order by grp", params: () => [], many: false },
  { name: "where tenant_id = $1 group by grp, a query a tenant", text: "select grp, count(*) as c, sum(val) as s from items where tenant_id = $1 group by grp order by grp", params: (t) => [t], many: true },
  { name: "where tenant_id = 3 group by grp, a literal", text: "select grp, count(*) as c, sum(val) as s from items where tenant_id = 3 group by grp order by grp", params: () => [], many: false },
  { name: "count and sum where user_id = $1, no GROUP BY", text: "select count(*) as c, sum(val) as s from items where user_id = $1", params: (t) => [t], many: true },
  // Aggregates no state is kept for: the group is read again, through the statement.
  { name: "string_agg ordered by the key, where tenant_id = 3 group by grp", text: "select grp, string_agg(label, ',' order by id) as l from items where tenant_id = 3 group by grp order by grp", params: () => [], many: false },
  { name: "array_agg and json_agg ordered by the key, where tenant_id = 3 group by grp", text: "select grp, array_agg(val order by id) as vs, json_agg(label order by id) as ls from items where tenant_id = 3 group by grp order by grp", params: () => [], many: false },
  { name: "min and max of a numeric(12,2), where tenant_id = 3 group by grp", text: "select grp, min(price) as lo, max(price) as hi from items where tenant_id = 3 group by grp order by grp", params: () => [], many: false },
  { name: "count and sum DISTINCT of a numeric(12,2), where tenant_id = 3 group by grp", text: "select grp, count(distinct price) as c, sum(distinct price) as s from items where tenant_id = 3 group by grp order by grp", params: () => [], many: false },
];
// Each write touches tenant 3 (and user 3), so that it reaches every shape's query for 3. Row 3 is one such row, and row 3 + other the next.
const gcd = (a: number, b: number): number => (b === 0 ? a : gcd(b, a % b));
const other = (tenants * 500) / gcd(tenants, 500);
if (rows < other + 3) throw new Error(`--rows must be at least ${other + 3} for ${tenants} tenants`);
let next = rows + 1;
const writes: { name: string; n: number; run: (i: number) => Promise<unknown> }[] = [
  { name: "update val, one row", n: 15, run: (i) => sql.query(`update items set val = val + 1, price = price + 0.25 where id = ${3 + other * (i % 2)}`) },
  { name: "update val, 50 tenants in one transaction", n: 8, run: () => sql.query(`update items set val = val + 1 where id <= 50`) },
  { name: "insert a row", n: 15, run: () => sql.query(`insert into items values (${next++}, 3, 3, 'g1', 5)`) },
  { name: "delete a row", n: 15, run: () => sql.query(`delete from items where id = ${--next}`) },
  { name: "move a row between groups", n: 15, run: (i) => sql.query(`update items set grp = 'g${i % 2 ? 3 : 4}' where id = 3`) },
];

const report: unknown[] = [];
for (const shape of shapes) {
  const lives: Live[] = [];
  for (let t = 0; t < (shape.many ? tenants : 1); t++) lives.push((await sql.watch(shape.text, shape.params(shape.many ? t : 3) as never)) as Live);
  const watched = shape.many ? lives[3]! : lives[0]!;
  const fresh = () => sql.query(shape.text, shape.params(3) as never);
  // The statement's first changes run as well as apply (kyber.delta_probation), and under a replica identity that logs no old row the first update runs once and fills the map of rows to groups: neither is the steady state.
  for (let i = 0; i < 150; i++) {
    await sql.query(`update items set val = val + 1, price = price + 0.25 where id = ${i % 2 ? 3 : 3 + other}`);
    for (const live of lives) await live.sync({ timeout: 30_000 });
  }
  console.log(`\n${shape.name} (${lives.length} live ${lives.length === 1 ? "query" : "queries"}, replica identity ${args.identity})`);
  for (const write of writes) {
    const ms: number[] = [];
    const a = await server();
    let same = 0;
    for (let i = 0; i < write.n; i++) {
      await write.run(i);
      const t0 = performance.now();
      await watched.sync({ timeout: 30_000 });
      ms.push(performance.now() - t0);
      for (const live of lives) await live.sync({ timeout: 30_000 });
      try {
        assert.deepEqual(watched.data, await fresh());
        same++;
      } catch {}
    }
    const b = await server();
    const line = { shape: shape.name, identity: args.identity, write: write.name, n: write.n, p50_ms: Number(quantile(ms, 0.5).toFixed(2)), p95_ms: Number(quantile(ms, 0.95).toFixed(2)), reruns: b.reruns - a.reruns, applied: b.deltas - a.deltas, kept: b.maintained - a.maintained, folds: b.folds - a.folds, probes: b.probes - a.probes, equal_fresh: `${same}/${write.n}` };
    report.push(line);
    console.log(`  ${write.name.padEnd(44)} p50 ${String(line.p50_ms).padStart(6)} ms  p95 ${String(line.p95_ms).padStart(6)} ms  runs ${String(line.reruns).padStart(3)}  applied ${String(line.applied).padStart(4)}  kept ${String(line.kept).padStart(4)}  read again ${String(line.folds).padStart(3)}  probes ${String(line.probes).padStart(3)}  equal to a fresh SELECT ${line.equal_fresh}`);
  }
  for (const live of lives) await live.close();
  for (let i = 0; i < 500 && (await server()).queries > 0; i++) await sleep(10);
}
const end = await server();
console.log(`\ndelta_mismatches ${end.delta_mismatches}, probation_failures ${end.probation_failures}`);
if (args.out) writeFileSync(args.out, JSON.stringify(report, null, 2));
await sql.end();
await drop();
await admin.end();
