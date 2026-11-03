// How live queries inside the server scale with their number: N live queries, each on the rows of
// one owner, then single-row updates, each timed from its commit until the query it changed reflects
// it (awaitTxId). KYBER_BENCH_PG names a database with kyber created and preloaded;
// KYBER_BENCH_N the number of live queries (1000), KYBER_BENCH_WRITES the updates (200).
import { execFileSync } from "node:child_process";
import { Postgres } from "../src/index.ts";

const url = process.env.KYBER_BENCH_PG ?? "postgres://postgres@127.0.0.1:56410/postgres";
const n = Number(process.env.KYBER_BENCH_N ?? 1000);
const writes = Number(process.env.KYBER_BENCH_WRITES ?? 200);
const sql = new Postgres(url, { max: 4, live: { mode: "server" } });
const server = async () => JSON.parse(((await sql.unsafe<{ s: string }[]>("select kyber.server() as s")) as [{ s: string }])[0].s);
/** CPU seconds a process has used, from ps. */
const cpu = (pid: number) => {
  const [m, s] = execFileSync("ps", ["-o", "time=", "-p", String(pid)]).toString().trim().split(":");
  return Number(m) * 60 + Number(s);
};

await sql.unsafe("drop table if exists scale_items");
await sql.unsafe("create table scale_items (id int primary key, owner int not null, title text not null)");
await sql.unsafe("create index on scale_items (owner)");
await sql.unsafe(`insert into scale_items select g, g % ${n}, 'item ' || g from generate_series(1, ${n * 10}) g`);
await sql.unsafe("analyze scale_items");

let started = performance.now();
const lives = await Promise.all(Array.from({ length: n }, (_, owner) => sql.unsafe<{ id: number; title: string }[]>("select id, title from scale_items where owner = $1 order by id", [owner]).watch({ key: (r) => r.id })));
await Promise.all(lives.map((l) => l.sync({ timeout: 600_000 })));
const subscribeMs = performance.now() - started;
const worker = (await server()).worker as number;
const cpu0 = cpu(worker);
const reruns0 = (await server()).reruns as number;

const latencies: number[] = [];
started = performance.now();
for (let i = 0; i < writes; i++) {
  const id = 1 + Math.floor(Math.random() * n * 10);
  const t0 = performance.now();
  const [{ txid }] = (await sql.unsafe<{ txid: string }[]>("update scale_items set title = title || '.' where id = $1 returning pg_current_xact_id()::text as txid", [id])) as [{ txid: string }];
  await lives[id % n]!.awaitTxId(txid, { timeout: 60_000 });
  latencies.push(performance.now() - t0);
}
const writeMs = performance.now() - started;
const state = await server();
latencies.sort((a, b) => a - b);
const pct = (p: number) => Math.round(latencies[Math.min(latencies.length - 1, Math.floor(latencies.length * p))]! * 10) / 10;
console.log(
  JSON.stringify({
    queries: n,
    subscribeSeconds: Math.round(subscribeMs / 100) / 10,
    writes,
    latencyMs: { p50: pct(0.5), p90: pct(0.9), p99: pct(0.99), max: pct(1) },
    workerCpuSecondsPerWrite: Math.round(((cpu(worker) - cpu0) / writes) * 10000) / 10000,
    rerunsPerWrite: Math.round(((state.reruns - reruns0) / writes) * 100) / 100,
    wallSeconds: Math.round(writeMs / 100) / 10,
    repairs: lives.reduce((sum, l) => sum + ((l as { repairs?: number }).repairs ?? 0), 0),
  }),
);
await Promise.all(lives.map((l) => l.close()));
await sql.unsafe("drop table scale_items");
await sql.end();
