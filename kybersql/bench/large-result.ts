// What a live result costs the client as it grows: one live query over a table of N rows, then
// commits that each change one row, add one and remove one, or change 100, each timed from the
// commit's sending to the event that shows it, with the client's CPU a commit and how the worker
// answered. After each size the live result must equal a fresh run.
//
//   KYBER_BENCH_PG=postgres://… node bench/large-result.ts
//
// KYBER_BENCH_PG names a database on a server with kyber created and preloaded, and no other live
// queries; its `large_result` table is its own. A statement's first kyber.delta_probation changes
// (64) are both probed and run, so the bench writes past them before it measures. LARGE_SIZES the sizes (1000,10000,100000),
// LARGE_WRITES the commits of each kind (100), LARGE_CLIENT `class` (the default) or `compat`, and
// LARGE_KEY `option` (the default, a `key` function), `none` (each row's content).
import assert from "node:assert/strict";
import postgres from "../src/index.ts";
import { Postgres } from "../test/reference/index.ts";

const url = process.env.KYBER_BENCH_PG;
if (!url) throw new Error("KYBER_BENCH_PG names no database");
const sizes = (process.env.LARGE_SIZES ?? "1000,10000,100000").split(",").map(Number);
const writes = Number(process.env.LARGE_WRITES ?? 100);
const client = process.env.LARGE_CLIENT ?? "class";
const keyed = (process.env.LARGE_KEY ?? "option") === "option";

type Row = { id: number; grp: number; val: number; note: string };
const admin = new Postgres(url, { max: 2 });
const text = "select id, grp, val, note from large_result order by id";

const server = async () => JSON.parse(((await admin.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s) as { deltas: number; reruns: number };
const quantile = (xs: number[], q: number) => [...xs].sort((a, b) => a - b)[Math.min(xs.length - 1, Math.floor(q * xs.length))]!;

for (const n of sizes) {
  await admin.query("drop table if exists large_result");
  await admin.query("create table large_result (id int primary key, grp int not null, val int not null, note text not null)");
  await admin.query(`insert into large_result select g, g % 100, g % 997, 'row ' || g from generate_series(1, ${n}) g`);
  await admin.query("analyze large_result");

  // The event a commit is waited for, by the row it names: the last of the commit's.
  let waiting: { id: number; at?: number; resolve: () => void } | undefined;
  const seen = (e: { row?: unknown }) => {
    const id = (e.row as Row | undefined)?.id;
    if (waiting && waiting.at === undefined && id === waiting.id) {
      waiting.at = performance.now();
      waiting.resolve();
    }
  };
  const handlers = { onAdded: seen, onChanged: seen, onRemoved: seen };
  const options = keyed ? { key: (r: Row) => r.id, ...handlers } : handlers;
  // A result past kyber.max_result_rows (100,000) ends its live query, unless its session raises the limit.
  const connection = { "kyber.max_result_rows": String(Math.max(100000, 2 * n)) };
  const sql = client === "compat" ? postgres(url, { max: 2, connection }) : new Postgres(url, { max: 2, connection });
  const live = client === "compat" ? await (sql as ReturnType<typeof postgres>).watch(text, options as never) : await (sql as Postgres).watch<Row>(text, [], options as never);
  await (live as { sync(o?: { timeout: number }): Promise<void> }).sync({ timeout: 600_000 });
  const [{ probation }] = (await admin.query<{ probation: number }>("select current_setting('kyber.delta_probation')::int as probation")) as [{ probation: number }];
  for (let i = 0; i <= probation; i++) {
    await admin.query(`update large_result set val = val + 1 where id = ${1 + ((i * 31) % n)}`);
    await (live as { sync(): Promise<void> }).sync();
  }

  // Each commit's statement and the row whose event shows it, both known before it is sent.
  const run = async (label: string, commit: (i: number) => Promise<[string, number]>) => {
    const ms: number[] = [];
    const before = await server();
    const cpu0 = process.cpuUsage();
    for (let i = 0; i < writes; i++) {
      const [statement, id] = await commit(i);
      const done = new Promise<void>((resolve) => (waiting = { id, resolve }));
      const sent = performance.now();
      await admin.query(statement);
      await done;
      ms.push(waiting!.at! - sent);
    }
    const cpu = process.cpuUsage(cpu0);
    const after = await server();
    console.log(JSON.stringify({ rows: n, client, key: keyed ? "option" : "none", commit: label, p50: +quantile(ms, 0.5).toFixed(3), p95: +quantile(ms, 0.95).toFixed(3), cpuMs: +((cpu.user + cpu.system) / 1000 / writes).toFixed(3), deltas: after.deltas - before.deltas, reruns: after.reruns - before.reruns }));
  };

  // A row whose event is seen only once its commit's events have all been: the last the commit names.
  await run("update one row", async (i) => {
    const id = 1 + ((i * 7919) % n);
    return [`update large_result set val = val + 1 where id = ${id}`, id];
  });
  await run("insert one and delete one", async (i) => {
    const id = n + 1 + i;
    return [`with gone as (delete from large_result where id = ${1 + ((i * 104729) % n)}) insert into large_result values (${id}, 1, 1, 'new ${id}')`, id];
  });
  await run("update 100 rows", async (i) => {
    const from = 1 + ((i * 1009) % Math.max(1, n - 100));
    // The last of them: one commit's events come in one delivery, in the result's order.
    const [{ id }] = (await admin.query<{ id: number }>(`select max(id) as id from large_result where id between ${from} and ${from + 99}`)) as [{ id: number }];
    return [`update large_result set val = val + 1 where id between ${from} and ${from + 99}`, id];
  });

  await (live as { sync(): Promise<void> }).sync();
  const data = (live as { data: Row[] }).data;
  const fresh = (await admin.query<Row>(text)) as Row[];
  assert.deepEqual(data.map((r) => [r.id, r.grp, r.val, r.note]), fresh.map((r) => [r.id, r.grp, r.val, r.note]), `${n} rows: the live result is a fresh run's`);
  await (live as { close(): Promise<void> }).close();
  await (sql as { end(): Promise<void> }).end();
}
await admin.query("drop table if exists large_result");
await admin.end();
