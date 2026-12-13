// What the worker spends per write on a game's view: live queries of one chunk of a positions table
// each (`select id, x, y, name from positions where chunk = $1 order by id`), several subscribers to
// each, under single-row commits at a fixed rate or one commit per tick updating a block of rows.
// pgbench writes, at a rate it holds; subscriber processes read every delivery; a probe client of
// its own measures commit to event on rows nobody else writes.
//
//   node kybersql/bench/fast-path.ts --url <url> --pgbench <path> --mode rows --rate 1000 --seconds 20
//   node kybersql/bench/fast-path.ts --url <url> --pgbench <path> --mode ticks --rows 1000 --hz 20
//
// The database has kyber created, on a server that preloads it. A build with -DKYBER_PROFILE shows the
// worker's CPU by phase (kyber.server()'s `profile`); any build gives its total, from ps. Prints one
// JSON line. --chunks (1000), --per-chunk rows (10), --subs per chunk (10), --procs subscriber processes (4),
// --gap kyber.pass_gap_ms (0), --delta kyber.delta_path (on), --scrub kyber.delta_scrub_share (the server's),
// --probe-ms between probe writes (20), --warmup seconds (8), --table logged (the default) or tracked, an unlogged
// table that kyber.track tracks, --order by (`id`; `none` for no ORDER BY, whose result is a multiset).
import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import { createInterface } from "node:readline";
import { parseArgs } from "node:util";
import { Postgres } from "../src/index.ts";

const { values: a } = parseArgs({
  options: {
    url: { type: "string" },
    pgbench: { type: "string", default: "pgbench" },
    mode: { type: "string", default: "rows" },
    rate: { type: "string", default: "1000" },
    rows: { type: "string", default: "1000" },
    hz: { type: "string", default: "20" },
    seconds: { type: "string", default: "20" },
    warmup: { type: "string", default: "8" },
    chunks: { type: "string", default: "1000" },
    "per-chunk": { type: "string", default: "10" },
    subs: { type: "string", default: "10" },
    procs: { type: "string", default: "4" },
    gap: { type: "string", default: "0" },
    "probe-ms": { type: "string", default: "20" },
    delta: { type: "string", default: "on" },
    table: { type: "string", default: "logged" },
    scrub: { type: "string" },
    clients: { type: "string", default: "16" },
    order: { type: "string", default: "id" },
    child: { type: "string" },
  },
});
const url = a.url ?? process.env.KYBER_BENCH_PG;
if (!url) throw new Error("--url names a database with kyber created, on a server that preloads it");
const chunks = Number(a.chunks);
const perChunk = Number(a["per-chunk"]);
const subsPerChunk = Number(a.subs);
const text = `select id, x, y, name from positions where chunk = $1${a.order === "none" ? "" : ` order by ${a.order}`}`;
// The probe's rows: chunks past the world's, ids past its rows, written by nobody else.
const probeChunks = 8;
const probeBase = chunks * perChunk + 1;

/** A subscriber process: watches chunks [from, to) `subs` times each, counts what it is told, and reports on stdin's close. */
async function child(spec: string) {
  const [from, to] = spec.split(":").map(Number) as [number, number];
  const db = new Postgres(url!, { max: 2 });
  let events = 0;
  const lives = [];
  for (let c = from; c < to; c++)
    for (let s = 0; s < subsPerChunk; s++)
      lives.push(db.watch<{ id: number }>(text, [c], { key: (r) => r.id, onChanged: () => void events++, onAdded: () => void events++, onRemoved: () => void events++ }));
  const all = await Promise.all(lives);
  await Promise.all(all.map((l) => l.sync({ timeout: 600_000 })));
  process.stdout.write("ready\n");
  setInterval(() => process.stdout.write(`events ${events} repairs ${all.reduce((n, l) => n + ((l as { repairCount?: number }).repairCount ?? 0), 0)}\n`), 1000);
  process.stdin.resume();
  process.stdin.on("end", async () => {
    process.stdout.write(`events ${events} repairs ${all.reduce((n, l) => n + ((l as { repairCount?: number }).repairCount ?? 0), 0)}\n`);
    process.exit(0);
  });
}

if (a.child) await child(a.child);
else await main();

async function main() {
  const sql = new Postgres(url!, { max: 4 });
  const server = async () => JSON.parse(((await sql.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s);
  const cpu = (pid: number) => {
    const t = execFileSync("ps", ["-o", "time=", "-p", String(pid)]).toString().trim();
    const parts = t.split(":").map(Number);
    return parts.reduce((s, p) => s * 60 + p, 0);
  };
  const load = () => Number(execFileSync("sysctl", ["-n", "vm.loadavg"]).toString().trim().replace(/[{}]/g, "").trim().split(/\s+/)[0]);

  await sql.query("drop table if exists positions");
  if (a.table !== "logged" && a.table !== "tracked") throw new Error("--table is logged or tracked");
  await sql.query(`create ${a.table === "tracked" ? "unlogged " : ""}table positions (id int primary key, chunk int not null, x float4 not null, y float4 not null, name text not null)`);
  if (a.table === "tracked") await sql.query("select kyber.track('positions')");
  await sql.query(`insert into positions select g, (g - 1) / ${perChunk}, random() * 100, random() * 100, 'player ' || g from generate_series(1, ${chunks * perChunk}) g`);
  await sql.query(`insert into positions select ${probeBase} + g, ${chunks} + g % ${probeChunks}, 0, 0, 'probe ' || g from generate_series(0, ${probeChunks * 4 - 1}) g`);
  await sql.query("create index on positions (chunk)");
  await sql.query("vacuum analyze positions");
  await sql.query(`alter system set kyber.pass_gap_ms = ${Number(a.gap)}`);
  await sql.query(`alter system set kyber.delta_path = ${a.delta === "off" ? "off" : "on"}`);
  if (a.scrub !== undefined) await sql.query(`alter system set kyber.delta_scrub_share = ${Number(a.scrub)}`);
  await sql.query("select pg_reload_conf()");
  const evictionsBefore = (await server()).evictions as number;

  // Subscribers, in processes of their own, each its own channel.
  const procs = Number(a.procs);
  const children: ChildProcess[] = [];
  const counts: { events: number; repairs: number }[] = [];
  const ready: Promise<void>[] = [];
  const started = performance.now();
  for (let p = 0; p < procs; p++) {
    const from = Math.floor((chunks * p) / procs);
    const to = Math.floor((chunks * (p + 1)) / procs);
    const c = spawn(process.execPath, [process.argv[1]!, "--url", url!, "--child", `${from}:${to}`, "--subs", String(subsPerChunk), "--per-chunk", String(perChunk), "--chunks", String(chunks), "--order", a.order!], { stdio: ["pipe", "pipe", "inherit"] });
    children.push(c);
    counts.push({ events: 0, repairs: 0 });
    ready.push(
      new Promise((resolve) => {
        createInterface({ input: c.stdout! }).on("line", (line) => {
          if (line === "ready") resolve();
          const m = /^events (\d+) repairs (\d+)/.exec(line);
          if (m) counts[p] = { events: Number(m[1]), repairs: Number(m[2]) };
        });
      }),
    );
  }
  await Promise.all(ready);
  const subscribeSeconds = (performance.now() - started) / 1000;

  // The probe: one subscription to each of its chunks, and a write to one of its rows every 20 ms.
  const probeDb = new Postgres(url!, { max: 2 });
  const waiting = new Map<number, (t: number) => void>();
  const probeLives = await Promise.all(
    Array.from({ length: probeChunks }, (_, i) =>
      probeDb.watch<{ id: number; x: number }>(text, [chunks + i], {
        key: (r) => r.id,
        onChanged: (e) => {
          const done = waiting.get(e.row.x);
          if (done) {
            waiting.delete(e.row.x);
            done(performance.now());
          }
        },
      }),
    ),
  );
  await Promise.all(probeLives.map((l) => l.sync()));
  let probeValue = 1;
  let probing = true;
  let collecting = false;
  const latencies: number[] = [];
  const probe = (async () => {
    const writer = new Postgres(url!, { max: 1 });
    while (probing) {
      const value = probeValue++;
      const id = probeBase + (value % (probeChunks * 4));
      const seen = new Promise<number>((resolve) => waiting.set(value, resolve));
      await writer.query("update positions set x = $1 where id = $2", [value, id]);
      const acked = performance.now();
      const at = await Promise.race([seen, new Promise<number>((r) => setTimeout(() => r(-1), 10_000))]);
      if (at >= 0 && collecting) latencies.push(at - acked);
      await new Promise((r) => setTimeout(r, Number(a["probe-ms"])));
    }
    await writer.end();
  })();

  const script =
    a.mode === "rows"
      ? `\\set id random(1, ${chunks * perChunk})\nupdate positions set x = x + 1 where id = :id;\n`
      : `\\set lo random(0, ${Math.floor((chunks * perChunk) / Number(a.rows)) - 1}) * ${Number(a.rows)} + 1\nupdate positions set x = x + 1, y = y + 1 where id >= :lo and id < :lo + ${Number(a.rows)};\n`;
  const { writeFileSync, mkdtempSync } = await import("node:fs");
  const { tmpdir } = await import("node:os");
  const dir = mkdtempSync(`${tmpdir()}/fast-path-`);
  writeFileSync(`${dir}/w.sql`, script);
  const u = new URL(url!);
  const pgbench = (seconds: number) =>
    new Promise<string>((resolve, reject) => {
      const args = ["-n", "-h", u.hostname, "-p", u.port, "-U", u.username || "postgres", "-f", `${dir}/w.sql`, "-T", String(seconds)];
      if (a.mode === "rows") args.push("-c", a.clients!, "-j", "4", "-R", a.rate!);
      else args.push("-c", Number(a.hz) >= 100 ? "4" : "1", "-j", Number(a.hz) >= 100 ? "2" : "1", "-R", a.hz!);
      args.push(u.pathname.slice(1) || "postgres");
      const p = spawn(a.pgbench!, args, { stdio: ["ignore", "pipe", "pipe"] });
      let out = "";
      p.stdout!.on("data", (d) => (out += d));
      p.stderr!.on("data", (d) => (out += d));
      p.on("exit", (code) => (code === 0 ? resolve(out) : reject(new Error(out))));
    });

  // Warm-up: probation, plans, caches.
  await pgbench(Number(a.warmup));
  const s0 = await server();
  const cpu0 = cpu(s0.worker);
  const events0 = counts.reduce((n, c) => n + c.events, 0);
  const load0 = load();
  collecting = true;
  const out = await pgbench(Number(a.seconds));
  collecting = false;
  probing = false;
  await probe;
  // Let the worker finish what the run queued: its position still for half a second.
  for (let i = 0, still = 0, last = ""; i < 600 && still < 5; i++) {
    const p = (await server()).processed as string;
    still = p === last ? still + 1 : 0;
    last = p;
    await new Promise((r) => setTimeout(r, 100));
  }
  const s1 = await server();
  const cpu1 = cpu(s1.worker);
  const load1 = load();
  const events1 = counts.reduce((n, c) => n + c.events, 0);

  const txns = Number(/number of transactions actually processed: (\d+)/.exec(out)?.[1] ?? NaN);
  const benchLatency = Number(/latency average = ([\d.]+) ms/.exec(out)?.[1] ?? NaN);
  const rowsPerTxn = a.mode === "rows" ? 1 : Number(a.rows);
  const probeWrites = latencies.length;
  const commits = s1.profile ? s1.profile.commits - s0.profile.commits : txns + probeWrites;
  const rows = txns * rowsPerTxn + probeWrites;
  latencies.sort((x, y) => x - y);
  const pct = (p: number) => Math.round((latencies[Math.min(latencies.length - 1, Math.floor(latencies.length * p))] ?? NaN) * 100) / 100;
  const result: Record<string, unknown> = {
    mode: a.mode,
    rate: a.mode === "rows" ? Number(a.rate) : Number(a.hz),
    rowsPerCommit: rowsPerTxn,
    chunks,
    perChunk,
    subsPerChunk,
    gap: Number(a.gap),
    delta: a.delta,
    table: a.table,
    scrub: a.scrub ?? null,
    seconds: Number(a.seconds),
    load: [load0, load1],
    subscribeSeconds: Math.round(subscribeSeconds * 10) / 10,
    commits,
    rows,
    pgbenchTxns: txns,
    pgbenchLatencyMs: benchLatency,
    workerCpuS: Math.round((cpu1 - cpu0) * 100) / 100,
    cpuUsPerCommit: Math.round(((cpu1 - cpu0) * 1e6) / commits * 10) / 10,
    cpuUsPerRow: Math.round(((cpu1 - cpu0) * 1e6) / rows * 100) / 100,
    reruns: s1.reruns - s0.reruns,
    deltas: s1.deltas - s0.deltas,
    probes: s1.probes - s0.probes,
    families: s1.families - s0.families,
    batches: s1.batches - s0.batches,
    deltaBreaks: s1.delta_breaks - s0.delta_breaks,
    // What the worker has done since it started: a statement rests off the path in the warmup.
    deltaQueries: s1.delta_queries,
    deltaRests: s1.delta_rests,
    deltaReturns: s1.delta_returns,
    checks: s1.delta_checks - s0.delta_checks,
    scrubs: s1.scrubs - s0.scrubs,
    eventsDelivered: events1 - events0,
    repairs: counts.reduce((n, c) => n + c.repairs, 0),
    evictions: s1.evictions - evictionsBefore,
    latencyMs: { n: latencies.length, p50: pct(0.5), p90: pct(0.9), p99: pct(0.99), max: pct(1) },
  };
  if (s1.profile) {
    const prof: Record<string, [number, number]> = {};
    for (const [k, v] of Object.entries(s1.profile as Record<string, unknown>)) {
      if (!Array.isArray(v)) continue;
      const before = s0.profile[k] as [number, number];
      prof[k] = [Math.round(((v[0] - before[0]) / commits) * 100) / 100, Math.round(((v[1] - before[1]) / commits) * 1000) / 1000];
    }
    result.profileCpuUsPerCommit = Math.round(((s1.profile.cpu_us - s0.profile.cpu_us) / commits) * 100) / 100;
    result.profile = prof;
  }
  console.log(JSON.stringify(result));
  for (const c of children) c.stdin!.end();
  await Promise.all(children.map((c) => new Promise((r) => c.on("exit", r))));
  await Promise.all(probeLives.map((l) => l.close()));
  await probeDb.end();
  await sql.query("alter system reset kyber.pass_gap_ms");
  await sql.query("alter system reset kyber.delta_path");
  await sql.query("alter system reset kyber.delta_scrub_share");
  await sql.query("select pg_reload_conf()");
  await sql.end();
}
