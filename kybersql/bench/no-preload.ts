// What a server without the preload gives up, against one with it, on clusters of this script's own at
// Postgres's defaults, built from the extension installed in KYBER_BENCH_BIN's Postgres. Rounds alternate
// between the configurations, since this machine's load moves under them: read ratios, not absolutes.
//
//   KYBER_BENCH_BIN=<bin> KYBER_BENCH_PORT=<first of 6 free ports> nub bench/no-preload.ts <latency|cpu|connect|switch|off|wal|restart> [rounds]
import { execFileSync, spawn } from "node:child_process";
import { appendFileSync, rmSync } from "node:fs";
import { Postgres } from "../test/reference/index.ts";

const bin = process.env.KYBER_BENCH_BIN!;
const base = Number(process.env.KYBER_BENCH_PORT!);
const what = process.argv[2]!;
const rounds = Number(process.argv[3] ?? 4);
const env = { ...process.env, LANG: "en_US.UTF-8" };
const run = (tool: string, ...args: string[]) => execFileSync(`${bin}/${tool}`, args, { env, stdio: ["ignore", "pipe", "pipe"] }).toString();
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const median = (xs: number[]) => pct(xs, 0.5);
function pct(xs: number[], p: number): number {
  const s = [...xs].sort((a, b) => a - b);
  return s[Math.min(s.length - 1, Math.floor(s.length * p))] ?? NaN;
}
const round = (n: number, by = 100) => Math.round(n * by) / by;
const cpu = (pid: number) => {
  const parts = execFileSync("ps", ["-o", "time=", "-p", String(pid)]).toString().trim().split(":");
  return parts.reduce((sum, part) => sum * 60 + Number(part), 0);
};

type Config = { name: string; conf: string[] };
const configs: Record<string, Config> = {
  preload: { name: "preload", conf: ["shared_preload_libraries = 'kyber'"] },
  flush: { name: "no preload, wake on WAL flush", conf: [] },
  // With no WAL senders no flush broadcasts, which leaves the poll.
  poll: { name: "no preload, nothing to sleep on", conf: ["max_wal_senders = 0"] },
  session: { name: "session_preload_libraries", conf: ["session_preload_libraries = 'kyber'"] },
};

class Cluster {
  dir: string;
  constructor(
    public port: number,
    public conf: string[],
  ) {
    this.dir = `/tmp/knp-${port}`;
  }
  url(db = "postgres") {
    return `postgres://postgres@127.0.0.1:${this.port}/${db}`;
  }
  create() {
    this.destroy();
    run("initdb", "-D", this.dir, "-U", "postgres", "--auth=trust", "-E", "UTF8", "--locale=C");
    // KYBER_BENCH_DELTA=off: every change reruns its query, so a commit must be visible before its result shows it.
    const delta = process.env.KYBER_BENCH_DELTA === "off" ? ["kyber.delta_path = off"] : [];
    appendFileSync(`${this.dir}/postgresql.conf`, [...this.conf, ...delta].map((l) => `${l}\n`).join(""));
    this.start();
    this.psql("create extension kyber");
    this.psql("create table t (id int primary key, owner int not null, v int not null default 0)");
    this.psql("create index on t (owner)");
    this.psql("insert into t (id, owner) select g, g % 100 from generate_series(1, 10000) g");
    this.psql("create database other");
  }
  start() {
    run("pg_ctl", "-D", this.dir, "-o", `-p ${this.port} -k /tmp`, "-l", `${this.dir}.log`, "-w", "start");
  }
  stop(mode = "fast") {
    run("pg_ctl", "-D", this.dir, "-m", mode, "-w", "stop");
  }
  destroy() {
    try {
      run("pg_ctl", "-D", this.dir, "-m", "immediate", "-w", "stop");
    } catch {}
    rmSync(this.dir, { recursive: true, force: true });
    rmSync(`${this.dir}.log`, { force: true });
  }
  psql(sql: string, db = "postgres"): string {
    return run("psql", "-h", "127.0.0.1", "-p", String(this.port), "-U", "postgres", "-d", db, "-Atc", sql).trim();
  }
  effective() {
    return this.psql("show effective_wal_level");
  }
}

const writeLoop = async (c: Cluster, n: number, gapMs: number, options: { async?: boolean } = {}) => {
  const sql = new Postgres(c.url(), { max: 2 });
  const writer = new Postgres(c.url(), { max: 1 });
  if (options.async) await writer.query("set synchronous_commit = off");
  const live = await sql.watch<{ id: number; v: number }>("select id, v from t where owner = 7 order by id", [], { key: (r: { id: number }) => r.id });
  const arrivals: number[] = [];
  let wake: (() => void) | undefined;
  const reading = (async () => {
    for await (const _ of live.batches()) {
      arrivals.push(performance.now());
      wake?.();
    }
  })();
  const server = async () => JSON.parse(((await sql.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s);
  const before = await server();
  const cpu0 = cpu(before.worker);
  const fromSend: number[] = [];
  const fromAck: number[] = [];
  const started = performance.now();
  for (let i = 0; i < n; i++) {
    const seen = arrivals.length;
    const arrived = new Promise<void>((r) => (wake = r));
    const t0 = performance.now();
    await writer.query("update t set v = v + 1 where id = 107");
    const ack = performance.now();
    await Promise.race([arrived, sleep(2000)]);
    if (arrivals.length > seen) {
      const at = arrivals[seen]!;
      fromSend.push(at - t0);
      fromAck.push(at - ack);
    }
    if (gapMs) await sleep(gapMs);
  }
  const wall = performance.now() - started;
  const after = await server();
  await live.close();
  await reading.catch(() => {});
  await sql.end();
  await writer.end();
  return { fromSend, fromAck, wall, cpu: cpu(before.worker) - cpu0 };
};

const main: Record<string, () => Promise<void>> = {
  /** Commit to event, by way of waking the worker: idle between writes, back to back, and with synchronous_commit off. */
  async latency() {
    const names = ["preload", "flush", "poll"];
    const clusters = names.map((n, i) => new Cluster(base + i, configs[n]!.conf));
    for (const c of clusters) c.create();
    const results: Record<string, Record<string, number[]>> = {};
    const note = (name: string, kind: string, xs: number[]) => ((results[name] ??= {})[kind] ??= []).push(...xs);
    for (let r = 0; r < rounds; r++) {
      console.error(`round ${r + 1} of ${rounds}`);
      for (let i = 0; i < names.length; i++) {
        const name = names[(i + r) % names.length]!;
        const c = clusters[names.indexOf(name)]!;
        const idle = await writeLoop(c, 40, 30);
        note(name, "idle", idle.fromAck);
        note(name, "idleSend", idle.fromSend);
        const busy = await writeLoop(c, name === "poll" ? 40 : 200, 0);
        note(name, "busy", busy.fromAck);
        note(name, "busyRate", [(busy.fromAck.length / busy.wall) * 1000]);
        const lazy = await writeLoop(c, 10, 100, { async: true });
        note(name, "async", lazy.fromAck);
      }
    }
    for (const name of names) {
      const x = results[name]!;
      console.log(
        JSON.stringify({
          config: configs[name]!.name,
          idleWritesMs: { p50: round(median(x.idle!)), p90: round(pct(x.idle!, 0.9)), p99: round(pct(x.idle!, 0.99)), n: x.idle!.length },
          idleFromSendMsP50: round(median(x.idleSend!)),
          backToBackMs: { p50: round(median(x.busy!)), p99: round(pct(x.busy!, 0.99)) },
          backToBackPerSecond: round(median(x.busyRate!)),
          asyncCommitMs: { p50: round(median(x.async!)), p90: round(pct(x.async!, 0.9)) },
        }),
      );
    }
    for (const c of clusters) c.destroy();
  },

  /** What the wake costs: the worker's CPU per commit it was woken for, and a backend's CPU per commit. */
  async cpu() {
    const names = ["preload", "flush"];
    const clusters = names.map((n, i) => new Cluster(base + i, configs[n]!.conf));
    const bare = new Cluster(base + 2, []);
    const logical = new Cluster(base + 3, ["wal_level = logical"]);
    for (const c of [...clusters, bare, logical]) {
      c.create();
      run("pgbench", "-i", "-q", "-h", "127.0.0.1", "-p", String(c.port), "-U", "postgres", "other");
    }
    const worker: Record<string, number[]> = {};
    const backend: Record<string, number[]> = {};
    const commits = 20000;
    const backendCost = async (c: Cluster): Promise<number> => {
      const sql = new Postgres(c.url(), { max: 1 });
      const pid = ((await sql.query<{ p: number }>("select pg_backend_pid() as p")) as [{ p: number }])[0].p;
      const c0 = cpu(pid);
      await sql.query(`do $$ begin for i in 1..${commits} loop update t set v = v + 1 where id = (i % 10000) + 1; commit; end loop; end $$`);
      const used = cpu(pid) - c0;
      await sql.end();
      return (used / commits) * 1e6;
    };
    for (let r = 0; r < rounds; r++) {
      console.error(`round ${r + 1} of ${rounds}`);
      for (let i = 0; i < names.length; i++) {
        const name = names[(i + r) % names.length]!;
        const c = clusters[names.indexOf(name)]!;
        (backend[`${name}, no live query`] ??= []).push(await backendCost(c));
        const sql = new Postgres(c.url(), { max: 2 });
        const live = await sql.watch("select id, v from t where owner = 7 and id = 107 order by id", []);
        const state = JSON.parse(((await sql.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s);
        (backend[`${name}, a worker running`] ??= []).push(await backendCost(c));
        const c0 = cpu(state.worker);
        const out = execFileSync(`${bin}/pgbench`, ["-h", "127.0.0.1", "-p", String(c.port), "-U", "postgres", "-c", "4", "-T", "10", "-R", "1000", "-N", "other"], { env, stdio: ["ignore", "pipe", "pipe"] }).toString();
        const done = Number(out.match(/number of transactions actually processed: (\d+)/)![1]);
        (worker[`${name}: commits in another database`] ??= []).push(((cpu(state.worker) - c0) / done) * 1e6);
        const c1 = cpu(state.worker);
        const here = new Postgres(c.url(), { max: 1 });
        for (let w = 0; w < 2000; w++) await here.query("update t set v = v + 1 where id = 1");
        await here.end();
        (worker[`${name}: commits here that reach no query`] ??= []).push(((cpu(state.worker) - c1) / 2000) * 1e6);
        await live.close();
        await sql.end();
        await sleep(200);
      }
      (backend["no kyber loaded, replica"] ??= []).push(await backendCost(bare));
      (backend["no kyber loaded, logical"] ??= []).push(await backendCost(logical));
    }
    console.log(JSON.stringify({ commitsPerRun: commits, backendMicrosecondsPerCommit: Object.fromEntries(Object.entries(backend).map(([k, v]) => [k, v.map((x) => round(x))])), workerMicrosecondsPerCommit: Object.fromEntries(Object.entries(worker).map(([k, v]) => [k, v.map((x) => round(x))])) }, null, 1));
    for (const c of [...clusters, bare, logical]) c.destroy();
  },

  /** What a new connection pays for the library: nothing loaded, session_preload_libraries, and a login event trigger that loads it. */
  async connect() {
    const plain = new Cluster(base, []);
    const session = new Cluster(base + 1, configs.session!.conf);
    const trigger = new Cluster(base + 2, []);
    for (const c of [plain, session, trigger]) c.create();
    trigger.psql("create function kyber_on_login() returns event_trigger language plpgsql as $$ begin perform kyber.version(); end $$");
    trigger.psql("create event trigger kyber_login on login execute function kyber_on_login()");
    const each: Record<string, number[]> = {};
    const measure = (c: Cluster) => {
      const out = execFileSync(`${bin}/pgbench`, ["-h", "127.0.0.1", "-p", String(c.port), "-U", "postgres", "-C", "-c", "1", "-t", "300", "-n", "-f", "/dev/stdin", "postgres"], { env, input: "select 1;\n", stdio: ["pipe", "pipe", "pipe"] }).toString();
      return 1000 / Number(out.match(/tps = ([\d.]+)/)![1]);
    };
    const names: [string, Cluster][] = [["no library", plain], ["session_preload_libraries", session], ["login event trigger", trigger]];
    for (let r = 0; r < rounds; r++) for (let i = 0; i < 3; i++) {
      const [name, c] = names[(i + r) % 3]!;
      (each[name] ??= []).push(measure(c));
    }
    const load: number[] = [];
    const first: number[] = [];
    const second: number[] = [];
    for (let r = 0; r < 30; r++) {
      const out = run("psql", "-h", "127.0.0.1", "-p", String(plain.port), "-U", "postgres", "-d", "postgres", "-c", "\\timing on", "-c", "load 'kyber'", "-c", "select kyber.server() is null", "-c", "select kyber.server() is null");
      const times = [...out.matchAll(/Time: ([\d.]+) ms/g)].map((m) => Number(m[1]));
      load.push(times[0]!);
      first.push(times[1]!);
      second.push(times[2]!);
    }
    console.log(JSON.stringify({ millisecondsPerConnection: Object.fromEntries(Object.entries(each).map(([k, v]) => [k, { median: round(median(v)), all: v.map((x) => round(x)) }])), loadKyberMs: round(median(load)), firstAttachMs: round(median(first)), secondCallMs: round(median(second)) }, null, 1));
    for (const c of [plain, session, trigger]) c.destroy();
  },

  /** How long a first subscription waits on a cold server, by phase, with what is running. */
  async switch() {
    const firstSubscribe = async (c: Cluster, name: string, during?: () => Promise<void>) => {
      const sql = new Postgres(c.url(), { max: 2 });
      const waits: string[] = [];
      const t0 = performance.now();
      const pending = sql.watch("select id, v from t where id = 1", [], { onWaiting: (w) => waits.push(JSON.stringify(w)) });
      if (during) await during();
      const live = await pending;
      const first = performance.now() - t0;
      await live.close();
      await sql.end();
      return { name, firstResultMs: round(first), waits: waits.length };
    };
    /** Back to cold: the worker gone, its slot with it, and logical WAL off. */
    const cold = async (c: Cluster) => {
      c.psql("select pg_terminate_backend(pid) from pg_stat_activity where backend_type = 'kyber worker'");
      while (c.psql("select count(*) from pg_replication_slots") !== "0") await sleep(20);
      if (c.conf.includes("wal_level = logical")) return;
      while (c.effective() !== "replica") await sleep(20);
    };
    const results: object[] = [];
    const replica = new Cluster(base, ["max_connections = 1100"]);
    const logical = new Cluster(base + 1, ["wal_level = logical"]);
    replica.create();
    logical.create();
    run("pgbench", "-i", "-q", "-h", "127.0.0.1", "-p", String(replica.port), "-U", "postgres", "other");
    const repeat = async (c: Cluster, name: string, n: number, during?: () => Promise<void>) => {
      const rows = [];
      for (let i = 0; i < n; i++) {
        await cold(c);
        rows.push(await firstSubscribe(c, name, during));
      }
      results.push({ name, firstResultMs: { median: median(rows.map((r) => r.firstResultMs)), max: Math.max(...rows.map((r) => r.firstResultMs)) }, n });
      console.error(JSON.stringify(results.at(-1)));
    };
    await repeat(logical, "wal_level = logical, idle", rounds);
    await repeat(replica, "replica, idle, no other connection", rounds);
    for (const count of [90, 500]) {
      // One process holding them all: this machine's process limit is shared.
      const pool = new Postgres(replica.url(), { max: count });
      await Promise.all(Array.from({ length: count }, () => pool.query("select pg_sleep(0.5)")));
      console.error(`${replica.psql("select count(*) from pg_stat_activity where backend_type = 'client backend'")} client backends`);
      await repeat(replica, `replica, ${count} idle connections`, rounds);
      await pool.end();
    }
    const load = spawn(`${bin}/pgbench`, ["-h", "127.0.0.1", "-p", String(replica.port), "-U", "postgres", "-c", "8", "-T", "100000", "-n", "other"], { env, stdio: "ignore" });
    await sleep(2000);
    await repeat(replica, "replica, pgbench with 8 clients writing", rounds);
    load.kill();
    await sleep(500);
    // One transaction with an xid left open for 3 s after the subscribe, in another database.
    const hold = new Postgres(replica.url("other"), { max: 1 });
    for (let i = 0; i < 3; i++) {
      await cold(replica);
      const opened = hold.transaction(async (tx) => {
        await tx.query("select pg_current_xact_id()");
        await sleep(3000);
      });
      await sleep(100);
      const row = await firstSubscribe(replica, "open");
      await opened;
      results.push({ name: "replica, one xid open for 3 s", ...row });
      console.error(JSON.stringify(results.at(-1)));
    }
    await hold.end();
    console.log(JSON.stringify(results, null, 1));
    replica.destroy();
    logical.destroy();
  },

  /** How long logical WAL stays on after the last slot goes, while the checkpointer is free and while it runs a spread checkpoint. */
  async off() {
    const c = new Cluster(base, ["shared_buffers = 512MB", "checkpoint_timeout = 5min", "max_wal_size = 8GB"]);
    c.create();
    c.psql("create table bulk as select g as id, repeat('x', 200) as pad from generate_series(1, 2000000) g");
    const untilOff = async () => {
      const t0 = performance.now();
      while (c.effective() !== "replica") await sleep(20);
      return round(performance.now() - t0);
    };
    const out: object[] = [];
    for (let i = 0; i < rounds; i++) {
      const sql = new Postgres(c.url(), { max: 2 });
      const live = await sql.watch("select id, v from t where id = 1", []);
      const on = c.effective();
      const closed = performance.now();
      await live.close();
      await sql.end();
      while (c.psql("select count(*) from pg_replication_slots") !== "0") await sleep(100);
      const gone = performance.now();
      const off = await untilOff();
      out.push({ phase: "checkpointer free", on, lastSubscriptionToSlotGoneSeconds: round((gone - closed) / 1000), slotGoneToOffMs: off });
      console.error(JSON.stringify(out.at(-1)));
    }
    {
      c.psql("update bulk set pad = repeat('y', 200)");
      const sql = new Postgres(c.url(), { max: 2 });
      const live = await sql.watch("select id, v from t where id = 1", []);
      const state = JSON.parse(((await sql.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s);
      const checkpoint = spawn(`${bin}/psql`, ["-h", "127.0.0.1", "-p", String(c.port), "-U", "postgres", "-d", "postgres", "-Atc", "checkpoint (mode spread)"], { env, stdio: "ignore" });
      const ckpt0 = performance.now();
      let ckptDone = 0;
      checkpoint.on("exit", () => (ckptDone = performance.now()));
      await sleep(3000);
      await live.close();
      await sql.end();
      c.psql(`select pg_terminate_backend(${state.worker})`);
      while (c.psql("select count(*) from pg_replication_slots") !== "0") await sleep(100);
      const off = await untilOff();
      out.push({ phase: "during a spread checkpoint", slotGoneToOffMs: off, checkpointSeconds: ckptDone ? round((ckptDone - ckpt0) / 1000) : "still running" });
      console.error(JSON.stringify(out.at(-1)));
    }
    console.log(JSON.stringify(out, null, 1));
    c.destroy();
  },

  /** WAL per transaction with logical WAL off and on, which is exact, not noisy. */
  async wal() {
    const c = new Cluster(base, []);
    c.create();
    run("pgbench", "-i", "-q", "-h", "127.0.0.1", "-p", String(c.port), "-U", "postgres", "other");
    c.psql("create table wide (id int primary key, a text, b text, c int)", "other");
    c.psql("insert into wide select g, repeat('a', 100), repeat('b', 100), 0 from generate_series(1, 10000) g", "other");
    for (const width of [10, 100, 1000]) {
      c.psql(`create table w${width} (id int primary key, a text, c int) with (fillfactor = 50)`, "other");
      c.psql(`insert into w${width} select g, repeat('a', ${width}), 0 from generate_series(1, 1000) g`, "other");
      c.psql(`alter table w${width} alter column a set storage plain`, "other");
    }
    /** Bytes per commit: a first pass writes each page's full image, as the first write after a checkpoint does, and a second writes none. */
    const measure = (body: string, n: number): { first: number; later: number } => {
      const pass = () => {
        const before = c.psql("select pg_current_wal_insert_lsn()");
        c.psql(`do $$ begin for i in 1..${n} loop ${body}; commit; end loop; end $$`, "other");
        return Number(c.psql(`select pg_current_wal_insert_lsn() - '${before}'::pg_lsn`, "other")) / n;
      };
      c.psql("checkpoint");
      const first = pass();
      return { first, later: pass() };
    };
    const shapes: [string, string, number][] = [
      ["update an int, 10-byte text beside it", "update w10 set c = c + 1 where id = (i % 1000) + 1", 1000],
      ["update an int, 100-byte text beside it", "update w100 set c = c + 1 where id = (i % 1000) + 1", 1000],
      ["update an int, 1,000-byte text beside it", "update w1000 set c = c + 1 where id = (i % 1000) + 1", 1000],
      ["insert one row", "insert into pgbench_history values (1, 1, 1, 1, now(), 'x')", 2000],
      ["pgbench's accounts update", "update pgbench_accounts set abalance = abalance + 1 where aid = (i % 1000) + 1", 1000],
    ];
    const rows: object[] = [];
    for (const [name, body, n] of shapes) {
      const off = measure(body, n);
      const sql = new Postgres(c.url(), { max: 2 });
      const live = await sql.watch("select id, v from t where id = 1", []);
      const on = measure(body, n);
      await live.close();
      await sql.end();
      c.psql("select pg_terminate_backend(pid) from pg_stat_activity where backend_type = 'kyber worker'");
      while (c.psql("select count(*) from pg_replication_slots") !== "0") await sleep(50);
      while (c.effective() !== "replica") await sleep(50);
      const percent = (a: number, b: number) => round(((b - a) / a) * 100, 10);
      rows.push({ name, afterACheckpoint: { off: round(off.first, 1), on: round(on.first, 1), extraPercent: percent(off.first, on.first) }, noFullPages: { off: round(off.later, 1), on: round(on.later, 1), extraPercent: percent(off.later, on.later) } });
    }
    console.log(JSON.stringify(rows, null, 1));
    c.destroy();
  },

  /** A restart and a crash, with clients gone: what is left holding WAL, with the preload and without. */
  async restart() {
    const out: object[] = [];
    for (const name of ["preload", "flush"]) {
      const c = new Cluster(base, configs[name]!.conf);
      c.create();
      const hold = async () => {
        const sql = new Postgres(c.url(), { max: 2 });
        const live = await sql.watch("select id, v from t where id = 1", []);
        return { sql, live };
      };
      const state = () => ({ slots: c.psql("select count(*) from pg_replication_slots"), effective: c.effective(), worker: c.psql("select count(*) from pg_stat_activity where backend_type = 'kyber worker'") });
      for (const how of ["restart", "crash"]) {
        const { sql, live } = await hold();
        const server = JSON.parse(((await sql.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s);
        if (how === "restart") {
          c.stop("fast");
          c.start();
        } else {
          process.kill(server.worker, "SIGKILL");
          for (;;) {
            await sleep(100);
            try {
              if (c.psql("select 1") === "1") break;
            } catch {}
          }
        }
        void live.close().catch(() => {});
        void sql.end().catch(() => {});
        await sleep(100);
        const right = state();
        // Writes with no client of Kyber's: a minute on, the preload's sweep drops a kept slot at a transaction's end.
        const t0 = performance.now();
        let dropped = -1;
        for (let i = 0; i < 90 && dropped < 0; i++) {
          c.psql("update t set v = v + 1 where id = 2");
          if (c.psql("select count(*) from pg_replication_slots") === "0") dropped = round((performance.now() - t0) / 1000);
          await sleep(1000);
        }
        out.push({ config: configs[name]!.name, how, rightAfter: right, slotGoneAfterSeconds: dropped, effectiveAfter: c.effective() });
        console.error(JSON.stringify(out.at(-1)));
        // Back to the start for the next way of ending.
        c.psql("select pg_terminate_backend(pid) from pg_stat_activity where backend_type = 'kyber worker'");
        await sleep(300);
      }
      c.destroy();
    }
    console.log(JSON.stringify(out, null, 1));
  },
};

await main[what]!();
process.exit(0);
