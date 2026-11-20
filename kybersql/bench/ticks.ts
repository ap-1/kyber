// A game loop writing positions through a table: players in zones, each tick one transaction moving
// every player (x = the tick's number), and one live query per zone, `where zone = $1 order by id`.
// KYBER_BENCH_PG names a database with kyber created and preloaded; KYBER_BENCH_PLAYERS (1,000),
// KYBER_BENCH_ZONES (50), KYBER_BENCH_HZ the ticks a second it aims at (20), KYBER_BENCH_SECONDS
// (10). Prints the rate it reached, commit to event per zone and tick, how many ticks each zone saw
// (the worker takes together the commits it falls behind on), the worker's CPU and the WAL rate.
import { execFileSync } from "node:child_process";
import { Postgres } from "../src/index.ts";

const url = process.env.KYBER_BENCH_PG ?? "postgres://postgres@127.0.0.1:56410/postgres";
const players = Number(process.env.KYBER_BENCH_PLAYERS ?? 1000);
const zones = Number(process.env.KYBER_BENCH_ZONES ?? 50);
const rate = Number(process.env.KYBER_BENCH_HZ ?? 20);
const seconds = Number(process.env.KYBER_BENCH_SECONDS ?? 10);

const sql = new Postgres(url, { max: 4 });
const one = async <T>(q: string, p: unknown[] = []) => ((await sql.query<T>(q, p)) as T[])[0]!;
const server = async () => JSON.parse((await one<{ s: string }>("select kyber.server() as s")).s);
/** CPU seconds a process has used, from ps. */
const cpu = (pid: number) => {
  const [m, s] = execFileSync("ps", ["-o", "time=", "-p", String(pid)]).toString().trim().split(":");
  return Number(m) * 60 + Number(s);
};

await sql.query("drop table if exists ticks_pos");
await sql.query("create table ticks_pos (id int primary key, zone int not null, x real not null, y real not null)");
await sql.query("create index on ticks_pos (zone, id)");
await sql.query(`insert into ticks_pos select g, g % ${zones}, 0, 0 from generate_series(1, ${players}) g`);
await sql.query("analyze ticks_pos");

const ack = new Map<number, number>();
const seen: Map<number, number>[] = Array.from({ length: zones }, () => new Map());
const lives = await Promise.all(
  Array.from({ length: zones }, (_, z) =>
    sql.watch<{ id: number; x: number; y: number }>("select id, x, y from ticks_pos where zone = $1 order by id", [z], {
      key: (r) => r.id,
      onChanged: (e) => {
        const t = e.row.x;
        if (!seen[z]!.has(t)) seen[z]!.set(t, performance.now());
      },
    }),
  ),
);

const worker = (await server()).worker as number;
const w0 = cpu(worker);
const s0 = await server();
const lsn0 = (await one<{ l: string }>("select pg_current_wal_lsn()::text as l")).l;
const ids = Array.from({ length: players }, (_, i) => i + 1);
const started = performance.now();
let tick = 0;
let commitMs = 0;
while (performance.now() - started < seconds * 1000) {
  const due = started + (tick * 1000) / rate;
  const wait = due - performance.now();
  if (wait > 0) await new Promise((r) => setTimeout(r, wait));
  tick++;
  const t0 = performance.now();
  await sql.query("update ticks_pos p set x = $1, y = u.y from unnest($2::int[], $3::real[]) u(id, y) where p.id = u.id", [tick, ids, ids.map(() => Math.random() * 100)]);
  ack.set(tick, performance.now());
  commitMs += performance.now() - t0;
}
const wall = (performance.now() - started) / 1000;
await new Promise((r) => setTimeout(r, 3000));
const lsn1 = (await one<{ l: string }>("select pg_current_wal_lsn()::text as l")).l;
const walBytes = Number((await one<{ b: string }>("select pg_wal_lsn_diff($1, $2)::text as b", [lsn1, lsn0])).b);
const s1 = await server();
const workerCpu = cpu(worker) - w0;

const lat: number[] = [];
let delivered = 0;
for (const z of seen)
  for (const [t, at] of z) {
    const a = ack.get(t);
    if (a === undefined) continue;
    delivered++;
    lat.push(at - a);
  }
lat.sort((a, b) => a - b);
const pct = (p: number) => Math.round(lat[Math.min(lat.length - 1, Math.floor(lat.length * p))]! * 10) / 10;
console.log(
  JSON.stringify({
    players,
    zones,
    targetHz: rate,
    achievedHz: Math.round((tick / wall) * 10) / 10,
    rowChangesPerSecond: Math.round((tick * players) / wall),
    commitMsPerTick: Math.round((commitMs / tick) * 10) / 10,
    ticksSeenShare: Math.round((delivered / (tick * zones)) * 1000) / 1000,
    commitToEventMs: { p50: pct(0.5), p90: pct(0.9), p99: pct(0.99), max: pct(1) },
    workerCoreShare: Math.round((workerCpu / (wall + 3)) * 1000) / 1000,
    walMBPerSecond: Math.round((walBytes / wall / 1e6) * 10) / 10,
    reruns: s1.reruns - s0.reruns,
    deltas: (s1.deltas ?? 0) - (s0.deltas ?? 0),
    probes: (s1.probes ?? 0) - (s0.probes ?? 0),
  }),
);
await Promise.all(lives.map((l) => l.close()));
await sql.query("drop table ticks_pos");
await sql.end();
