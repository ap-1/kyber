// The pass gap against the write rate: N live 10-row lists on the delta path, each on one owner's rows, and pgbench
// updating one random row at a fixed rate, each update writing its clock_timestamp() into the row, so the event that
// carries it says how long its commit took to be reflected. For each rate in KYBER_BENCH_RATES (1000,2000,3000,5000) and
// each kyber.pass_gap_ms in KYBER_BENCH_GAPS (0,5,-1, -1 the worker's own choice): the worker's CPU per write, and
// commit to reflected, p50 and p99. KYBER_BENCH_PG names a database with kyber created and preloaded on this machine,
// whose server's `alter system` it changes and resets; KYBER_BENCH_BIN the directory with pgbench (pg_config's);
// KYBER_BENCH_N the live queries (10,000), KYBER_BENCH_SECONDS each window (30), after 5 seconds of warming up.
import { execFileSync, spawn } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import postgres from "../src/index.ts";

const url = process.env.KYBER_BENCH_PG ?? "postgres://postgres@127.0.0.1:56410/postgres";
const bin = process.env.KYBER_BENCH_BIN ?? execFileSync("pg_config", ["--bindir"]).toString().trim();
const n = Number(process.env.KYBER_BENCH_N ?? 10_000);
const rates = (process.env.KYBER_BENCH_RATES ?? "1000,2000,3000,5000").split(",").map(Number);
const gaps = (process.env.KYBER_BENCH_GAPS ?? "0,5,-1").split(",").map(Number);
const seconds = Number(process.env.KYBER_BENCH_SECONDS ?? 30);
const warm = 5;
const rows = n * 10;

const sql = postgres(url, { max: 4, onnotice: () => {} });
const server = async () => JSON.parse((await sql<{ s: string }[]>`select kyber.server() as s`)[0]!.s);
/** CPU seconds a process has used, from ps. */
const cpu = (pid: number) => execFileSync("ps", ["-o", "time=", "-p", String(pid)]).toString().trim().split(":").reduce((acc, p) => acc * 60 + Number(p), 0);
/** Every server process's CPU seconds, by pid: the postmaster's children. */
const postmaster = Number(execFileSync("ps", ["-o", "ppid=", "-p", String((await sql<{ p: number }[]>`select pg_backend_pid() as p`)[0]!.p)]).toString().trim());
const processes = () => {
  const out = new Map<number, number>();
  for (const line of execFileSync("ps", ["-A", "-o", "pid=,ppid=,time="]).toString().split("\n")) {
    const [pid, ppid, time] = line.trim().split(/\s+/);
    if (Number(ppid) === postmaster) out.set(Number(pid), time!.split(":").reduce((acc, p) => acc * 60 + Number(p), 0));
  }
  return out;
};
/** Microseconds since the epoch, on this process's monotonic clock, and how far clock_timestamp() is ahead of it. */
const local = () => (performance.timeOrigin + performance.now()) * 1000;
let offset = 0;
const now = () => local() + offset;
/** The two clocks drift apart by milliseconds over minutes, so this is measured again before each window, from the quickest of a few queries. */
const calibrate = async () => {
  let best = Infinity;
  for (let i = 0; i < 20; i++) {
    const t0 = local();
    const [{ t }] = await sql<{ t: string }[]>`select (extract(epoch from clock_timestamp()) * 1000000)::bigint::text as t`;
    const t1 = local();
    if (t1 - t0 < best) [best, offset] = [t1 - t0, Number(t) - (t0 + t1) / 2];
  }
};

await sql`drop table if exists gap_items`;
await sql`create table gap_items (id int primary key, owner int not null, title text not null)`;
await sql`create index on gap_items (owner, id)`;
await sql`insert into gap_items select g, g % ${n}, 'item ' || g from generate_series(1, ${rows}) g`;
await sql`analyze gap_items`;

let window: { from: number; to: number } | null = null;
let lat: number[] = [];
const lives = await Promise.all(
  Array.from({ length: n }, (_, owner) =>
    sql<{ id: number; title: string }[]>`select id, title from gap_items where owner = ${owner} order by id`.watch({
      key: (r) => r.id,
      onChanged: (e) => {
        const at = now();
        if (window && at >= window.from && at < window.to) lat.push((at - Number(e.row.title)) / 1000);
      },
    }),
  ),
);

const dir = mkdtempSync(join(tmpdir(), "kyber-pass-gap-"));
const script = join(dir, "update.sql");
writeFileSync(script, `\\set id random(1, ${rows})\nupdate gap_items set title = (extract(epoch from clock_timestamp()) * 1000000)::bigint::text where id = :id;\n`);
const target = new URL(url);
const pgbench = (rate: number) =>
  new Promise<void>((resolve, reject) => {
    const p = spawn(join(bin, "pgbench"), ["-n", "-f", script, "-R", String(rate), "-T", String(warm + seconds), "-c", "8", "-j", "4", "-h", target.hostname, "-p", target.port, "-U", target.username || "postgres", target.pathname.slice(1)], { stdio: ["ignore", "ignore", "pipe"] });
    let err = "";
    p.stderr.on("data", (d) => (err += d));
    p.on("exit", (code) => (code === 0 ? resolve() : reject(new Error(`pgbench exited ${code}: ${err}`))));
  });
const pct = (p: number) => Math.round(lat[Math.min(lat.length - 1, Math.floor(lat.length * p))]! * 10) / 10;

try {
  for (const rate of rates)
    for (const gap of gaps) {
      await sql.unsafe(`alter system set kyber.pass_gap_ms = ${gap}`);
      await sql`select pg_reload_conf()`;
      // The reload runs every query again: let that pass before the window.
      await new Promise((r) => setTimeout(r, 3000));
      lat = [];
      await calibrate();
      const load = pgbench(rate);
      const from = now() + warm * 1e6;
      window = { from, to: from + seconds * 1e6 };
      await new Promise((r) => setTimeout(r, warm * 1000));
      const worker = (await server()).worker as number;
      const [c0, s0, u0, e0, p0] = [cpu(worker), await server(), process.cpuUsage(), performance.eventLoopUtilization(), processes()];
      await new Promise((r) => setTimeout(r, seconds * 1000));
      const [c1, s1, u1, e1, p1] = [cpu(worker), await server(), process.cpuUsage(u0), performance.eventLoopUtilization(e0), processes()];
      // The busiest server process beside the worker: the backend that carries this process's events, at these rates.
      const others = [...p1].filter(([pid]) => pid !== worker && p0.has(pid)).map(([pid, t]) => (t - p0.get(pid)!) / seconds);
      await load;
      window = null;
      lat.sort((a, b) => a - b);
      const writes = lat.length;
      console.log(
        JSON.stringify({
          rate,
          gap,
          writes,
          workerUsPerWrite: Math.round(((c1 - c0) / writes) * 1e7) / 10,
          workerCoreShare: Math.round(((c1 - c0) / seconds) * 1000) / 1000,
          commitToReflectedMs: { p50: pct(0.5), p99: pct(0.99) },
          batches: s1.batches - s0.batches,
          gapInForce: s1.pass_gap_ms,
          // This process's own share of a core and of its event loop: near 1, the client is what delays events.
          clientCoreShare: Math.round(((u1.user + u1.system) / 1e6 / seconds) * 1000) / 1000,
          clientLoop: Math.round(e1.utilization * 1000) / 1000,
          busiestBackendCoreShare: Math.round(Math.max(0, ...others) * 1000) / 1000,
          deltas: (s1.deltas ?? 0) - (s0.deltas ?? 0),
          reruns: s1.reruns - s0.reruns,
          load: execFileSync("uptime").toString().trim().replace(/^.*load averages?: /, ""),
        }),
      );
    }
} finally {
  await sql`alter system reset kyber.pass_gap_ms`;
  await sql`select pg_reload_conf()`;
  await Promise.all(lives.map((l) => l.close()));
  await sql`drop table gap_items`;
  await sql.end();
  rmSync(dir, { recursive: true, force: true });
}
