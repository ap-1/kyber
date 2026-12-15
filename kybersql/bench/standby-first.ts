// A live query's first result on a standby, which waits for replay to reach where the primary was when
// it was asked for (kyber.subscribe_after): how long it takes, and whether it shows what it should.
//
//   env -u NODE_COMPAT nub kybersql/bench/standby-first.ts --bin <bin directory> --port <first of two free ports>
//     [--n 200] [--delays 0,5] [--out <file.json>] [--keep]
//
// It makes a primary and a streaming standby of that install, kyber preloaded on the standby, and
// deletes them at the end. --delays sets the standby's recovery_min_apply_delay, in ms, for each
// round: replication lag as a standby on another machine has it. It times watch() from the call to
// its first result, and checks that result:
// - cold: a live query no write came before;
// - own write: one this client's own INSERT came just before;
// - other write: one another client's INSERT came just before;
// - ddl: one on a table this client made just before;
// - paused: one asked for while the standby's replay is paused, after a write.
import { execFileSync } from "node:child_process";
import { appendFileSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { parseArgs } from "node:util";
import postgres from "../src/index.ts";

const { values: args } = parseArgs({
  options: {
    bin: { type: "string" },
    port: { type: "string" },
    n: { type: "string", default: "200" },
    delays: { type: "string", default: "0,5" },
    out: { type: "string" },
    keep: { type: "boolean", default: false },
  },
});
if (!args.bin || !args.port) throw new Error("--bin and --port are required");
const bin = args.bin;
const primaryPort = Number(args.port);
const standbyPort = primaryPort + 1;
const n = Number(args.n);
const delays = args.delays!.split(",").map(Number);

const run = (tool: string, ...a: string[]) => execFileSync(`${bin}/${tool}`, tool === "psql" ? ["-v", "ON_ERROR_STOP=1", ...a] : a, { stdio: ["ignore", "pipe", "pipe"] }).toString();
const conf = (dir: string, ...lines: string[]) => appendFileSync(join(dir, "postgresql.conf"), lines.join("\n") + "\n");
const urlOf = (port: number) => `postgres://postgres@127.0.0.1:${port}/postgres`;
const psql = (port: number, ...commands: string[]) => run("psql", "-h", "127.0.0.1", "-p", String(port), "-U", "postgres", "-d", "postgres", "-Atq", ...commands.flatMap((c) => ["-c", c]));
const version = Number(run("pg_config", "--version").match(/PostgreSQL (\d+)/)![1]);

const root = mkdtempSync(join(tmpdir(), "kyber-standby-first-"));
const primaryDir = join(root, "primary");
const standbyDir = join(root, "standby");
const stop = (dir: string) => {
  try {
    run("pg_ctl", "-D", dir, "-m", "immediate", "-w", "stop");
  } catch {}
};
const start = (dir: string, port: number) => run("pg_ctl", "-D", dir, "-o", `-p ${port} -k /tmp`, "-l", `${dir}.log`, "-w", "start");

run("initdb", "-D", primaryDir, "-U", "postgres", "--auth=trust", "-E", "UTF8", "--locale=C");
conf(primaryDir, "wal_level = logical", "max_wal_senders = 10", "max_replication_slots = 10", "listen_addresses = '127.0.0.1'", "kyber.worker = off");
start(primaryDir, primaryPort);
psql(primaryPort, "select pg_create_physical_replication_slot('standby')", "create extension kyber",
  "create table items (id int primary key, v int not null)", "insert into items select g, g from generate_series(1, 100000) g",
  "create table written (id int primary key, v int not null)");
run("pg_basebackup", "-h", "127.0.0.1", "-p", String(primaryPort), "-U", "postgres", "-D", standbyDir, "-R", "-S", "standby");
conf(standbyDir, "hot_standby = on", "shared_preload_libraries = 'kyber'", "hot_standby_feedback = on", "kyber.worker = on");
start(standbyDir, standbyPort);
const primaryUrl = urlOf(primaryPort);
const standbyUrl = urlOf(standbyPort);

const quantile = (xs: number[], q: number) => {
  const s = [...xs].sort((a, b) => a - b);
  return s.length ? s[Math.min(s.length - 1, Math.floor(q * s.length))]! : NaN;
};
const summary = (xs: number[]) => ({ p50: quantile(xs, 0.5), p95: quantile(xs, 0.95), p99: quantile(xs, 0.99), max: Math.max(...xs) });
type Row = { pg: number; delay: number; scenario: string; n: number; right: number; wrong: number; errors: number; ms: ReturnType<typeof summary>; note?: string };
const rows: Row[] = [];
let next = 1;

async function timed<T>(f: () => Promise<T>): Promise<[T, number]> {
  const t0 = performance.now();
  const r = await f();
  return [r, performance.now() - t0];
}

for (const delay of delays) {
  psql(standbyPort, `alter system set recovery_min_apply_delay = '${delay}ms'`, "select pg_reload_conf()");
  const sql = postgres(primaryUrl, { watchUrl: standbyUrl, max: 8, onnotice: () => {} });
  const other = postgres(primaryUrl, { max: 2, onnotice: () => {} });
  // The first live query starts the standby's worker, which makes its slot: not what is timed.
  (await sql`select id, v from items where id = ${0}`.watch()).close();
  const scenario = async (name: string, count: number, before: (k: number) => Promise<void>, text: (k: number) => string, expect: number) => {
    const ms: number[] = [];
    let right = 0;
    let wrong = 0;
    let errors = 0;
    let note: string | undefined;
    for (let i = 0; i < count; i++) {
      const k = next++;
      await before(k);
      try {
        const [live, t] = await timed(() => sql.unsafe(text(k)).watch());
        ms.push(t);
        if ((live.initialData as unknown[]).length === expect) right++;
        else wrong++;
        await live.close();
      } catch (e) {
        errors++;
        note ??= (e as Error).message;
      }
    }
    rows.push({ pg: version, delay, scenario: name, n: count, right, wrong, errors, ms: summary(ms), ...(note && { note }) });
    const r = rows.at(-1)!;
    console.log(`pg${version} delay=${delay} ${name.padEnd(12)} right=${r.right}/${count} wrong=${r.wrong} errors=${r.errors} p50=${r.ms.p50.toFixed(2)} p95=${r.ms.p95.toFixed(2)} p99=${r.ms.p99.toFixed(2)} max=${r.ms.max.toFixed(2)}${note ? ` note=${note.slice(0, 140)}` : ""}`);
  };
  await scenario("cold", n, async () => {}, (k) => `select id, v from items where id = ${k}`, 1);
  await scenario("own write", n, async (k) => void (await sql`insert into written values (${k}, 1)`), (k) => `select id from written where id = ${k}`, 1);
  await scenario("other write", n, async (k) => void (await other`insert into written values (${k}, 1)`), (k) => `select id from written where id = ${k}`, 1);
  await scenario("ddl", Math.max(5, Math.floor(n / 5)), async (k) => {
    await sql.unsafe(`create table made_${k} (id int primary key)`);
    await sql.unsafe(`insert into made_${k} values (1)`);
  }, (k) => `select id from made_${k}`, 1);
  // Replay paused: a first result either waits and is refused, or comes without the write.
  {
    const k = next++;
    psql(standbyPort, "select pg_wal_replay_pause()");
    await sql`insert into written values (${k}, 1)`;
    const t0 = performance.now();
    let outcome: string;
    try {
      const live = await Promise.race([
        sql.unsafe(`select id from written where id = ${k}`).watch(),
        new Promise<never>((_, reject) => setTimeout(() => reject(new Error("no first result within 20 s")), 20_000).unref()),
      ]);
      outcome = (live.initialData as unknown[]).length === 1 ? "with the write" : "without the write";
      void live.close();
    } catch (e) {
      outcome = `refused: ${(e as Error).message}`;
    }
    const t = performance.now() - t0;
    psql(standbyPort, "select pg_wal_replay_resume()");
    rows.push({ pg: version, delay, scenario: "paused", n: 1, right: outcome === "with the write" ? 1 : 0, wrong: outcome === "without the write" ? 1 : 0, errors: outcome.startsWith("refused") ? 1 : 0, ms: summary([t]), note: outcome });
    console.log(`pg${version} delay=${delay} paused       ${outcome.slice(0, 160)} after ${t.toFixed(0)} ms`);
  }
  await sql.end({ timeout: 5 });
  await other.end({ timeout: 5 });
}
if (args.out) writeFileSync(args.out, JSON.stringify(rows, null, 2));
stop(standbyDir);
stop(primaryDir);
if (!args.keep) rmSync(root, { recursive: true, force: true });
else console.log(`kept ${root}`);
process.exit(0);
