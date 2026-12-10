// Head-to-head A/B benchmark suite for the Two-Gear Kyber redesign across all 10 dimensions:
//   1. Update WAL bytes on 1 KB rows (wal_level=logical vs wal_level=replica)
//   2. Async commit latency (synchronous_commit=off, wal_writer_delay=200ms: Logical vs Commit Ring)
//   3. Cold-start latency under a 2s open write transaction (Logical slot vs Gear 2 Commit Ring)
//   4. Read-set memory & lock count for a 10,000-row query (Gear 1 row keys vs Gear 2 SSI WatchLocks)
//   5. Multi-core throughput & slow-query head-of-line isolation (1 serial worker vs parallel exec_pool)
//   6. 10,000-subscriber RLS/room fan-out (serial reruns vs kyber.ivm_delta_join ENR)
//   7. 1,000,000-row SUM/COUNT/GROUP BY update latency (full SQL rerun vs kyber.ivm_agg_sync Z-Set IVM)
//   8. ORDER BY id DESC LIMIT 20 historical write wakeup rate (no watermark vs watermark / SSI)
//   9. Unindexed SeqScan WHERE owner = $1 precision (qual_capture=off vs qual_capture=on)
//  10. 1,000 concurrent live clients: Postgres backends, fan-out latency, and SIGKILL crash isolation
import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { Postgres } from "../src/index.ts";
import { KyberProxyClient } from "../src/proxy.ts";
import { Reader } from "../test/helpers.ts";

const args = process.argv.slice(2);
function arg(name: string, fallback: string): string {
  const i = args.indexOf(name);
  return i >= 0 && args[i + 1] ? args[i + 1]! : fallback;
}

const CORE_BIN = arg("--core-bin", "/tmp/kyber-pg18-inst/bin");
const PROXY_BIN = arg("--proxy-bin", path.resolve(import.meta.dirname, "../../proxy/target/release/kyber-proxy"));
const PORT_BASE = Number(arg("--port-base", "55460"));
const OUT_FILE = arg("--out", "");

const LOGICAL_PORT = PORT_BASE;
const GEAR2_PORT = PORT_BASE + 1;
const PROXY_PORT = PORT_BASE + 2;
const WORK_DIR = `/tmp/kyber-two-gear-bench-${PORT_BASE}`;

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

function pgCmd(cmd: string, cmdArgs: string[]): string {
  return execFileSync(path.join(CORE_BIN, cmd), cmdArgs, { stdio: "pipe", encoding: "utf8" });
}

function startCluster(name: string, port: number, extraConf: string): string {
  const dir = path.join(WORK_DIR, name);
  fs.rmSync(dir, { recursive: true, force: true });
  pgCmd("initdb", ["-D", dir, "-U", "postgres", "-A", "trust", "--no-locale", "-E", "UTF8"]);
  fs.appendFileSync(
    path.join(dir, "postgresql.conf"),
    `\nlisten_addresses = '127.0.0.1'\nport = ${port}\nmax_connections = 1200\nshared_buffers = '256MB'\nunix_socket_directories = '/tmp'\n${extraConf}\n`,
  );
  pgCmd("pg_ctl", ["-D", dir, "-l", path.join(WORK_DIR, `${name}.log`), "-w", "start"]);
  return `postgres://postgres@127.0.0.1:${port}/postgres`;
}

function stopCluster(name: string): void {
  const dir = path.join(WORK_DIR, name);
  try {
    pgCmd("pg_ctl", ["-D", dir, "-m", "immediate", "stop"]);
  } catch {}
}

async function waitForProxy(port: number, timeoutMs = 10000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const c = await KyberProxyClient.connect("127.0.0.1", port, { user: "postgres" });
      await c.stats();
      c.close();
      return;
    } catch {
      await sleep(50);
    }
  }
  throw new Error(`kyber-proxy did not start on port ${port}`);
}

function median(xs: number[]): number {
  const s = [...xs].sort((a, b) => a - b);
  return s[Math.floor(s.length / 2)] ?? 0;
}

function p95(xs: number[]): number {
  const s = [...xs].sort((a, b) => a - b);
  return s[Math.min(s.length - 1, Math.floor(s.length * 0.95))] ?? 0;
}

const results: Record<string, unknown> = {};
let proxyProc: ChildProcess | null = null;

async function main() {
  fs.rmSync(WORK_DIR, { recursive: true, force: true });
  fs.mkdirSync(WORK_DIR, { recursive: true });

  // Cluster A: Baseline Logical Decoding (wal_level=logical, kyber.core_mode='logical')
  const logicalUrl = startCluster(
    "logical",
    LOGICAL_PORT,
    `wal_level = logical\nmax_replication_slots = 8\nmax_wal_senders = 8\nmax_worker_processes = 24\nwal_writer_delay = 200ms\nkyber.core_mode = 'logical'\nshared_preload_libraries = 'kyber'`,
  );

  // Cluster B: Gear 2 Native Core (wal_level=replica, 0 slots, Commit Ring + SSI WatchLocks)
  const gear2Url = startCluster(
    "gear2",
    GEAR2_PORT,
    `wal_level = replica\nmax_replication_slots = 0\nmax_wal_senders = 0\nmax_worker_processes = 24\nwal_writer_delay = 200ms\nkyber.core_mode = 'ring'`,
  );

  const logical = new Postgres(logicalUrl, { max: 20 });
  const gear2 = new Postgres(gear2Url, { max: 20 });

  try {
    await logical.query(`create extension kyber`);
    await gear2.query(`create extension kyber`);
    await gear2.query(`select kyber.core_enable(true)`);

    // ------------------------------------------------------------------
    // Benchmark 1: Update WAL bytes on 1 KB rows (logical + FULL vs replica)
    // ------------------------------------------------------------------
    console.log("Running Benchmark 1: Update WAL bytes (1 KB rows, 1,000 updates)...");
    for (const [label, db, full] of [
      ["logical_default", logical, false],
      ["logical_full", logical, true],
      ["gear2_replica", gear2, false],
    ] as const) {
      const tbl = `b1_${label}`;
      await db.query(`create table ${tbl} (id int primary key, counter int not null, payload text not null)`);
      if (full) await db.query(`alter table ${tbl} replica identity full`);
      await db.query(`insert into ${tbl} select g, 0, repeat('x', 1000) from generate_series(1, 1000) g`);
      await db.query(`checkpoint`);
      const [before] = await db.query<{ lsn: string }>(`select pg_current_wal_lsn()::text as lsn`);
      await db.query(`update ${tbl} set counter = counter + 1`);
      const [after] = await db.query<{ bytes: string }>(
        `select pg_wal_lsn_diff(pg_current_wal_lsn(), $1::pg_lsn)::text as bytes`,
        [before!.lsn],
      );
      results[`b1_${label}_bytes`] = Number(after!.bytes);
    }

    // ------------------------------------------------------------------
    // Benchmark 2: Async commit latency (synchronous_commit=off, wal_writer_delay=200ms)
    // ------------------------------------------------------------------
    console.log("Running Benchmark 2: Async commit latency (synchronous_commit=off, wal_writer_delay=200ms)...");
    for (const [label, db] of [["logical", logical], ["gear2", gear2]] as const) {
      await db.query(`create table b2_async (id int primary key, v int)`);
      await db.query(`insert into b2_async values (1, 0)`);
      const live = await db.watch<{ id: number; v: number }>(`select id, v from b2_async where id = 1`, [], {
        key: (r) => r.id,
      });
      const reader = new Reader(live);
      await reader.next();

      const writer = db.as({ settings: { synchronous_commit: "off" } });
      const samples: number[] = [];
      for (let i = 1; i <= 15; i++) {
        const t0 = performance.now();
        await writer.query(`update b2_async set v = $1 where id = 1`, [i]);
        await reader.next();
        samples.push(performance.now() - t0);
        await sleep(30);
      }
      await live.close();
      results[`b2_${label}_median_ms`] = Number(median(samples).toFixed(2));
      results[`b2_${label}_p95_ms`] = Number(p95(samples).toFixed(2));
    }

    // ------------------------------------------------------------------
    // Benchmark 3: Cold-start latency under a 2s open write transaction
    // ------------------------------------------------------------------
    console.log("Running Benchmark 3: Cold-start latency under a 2s open write transaction...");
    for (const [label, url] of [["logical", logicalUrl], ["gear2", gear2Url]] as const) {
      const dbName = `b3_cold_${label}`;
      const admin = new Postgres(url, { max: 2 });
      await admin.query(`drop database if exists ${dbName} with (force)`);
      await admin.query(`create database ${dbName} template template0`);
      const subUrl = Object.assign(new URL(url), { pathname: `/${dbName}` }).href;
      const db = new Postgres(subUrl, { max: 4 });
      await db.query(`create extension kyber`);
      await db.query(`create table t (id int primary key, v int)`);
      await db.query(`insert into t values (1, 1)`);

      const txConn = new Postgres(subUrl, { max: 1 });
      const txStarted = new Promise<void>((resolve) => {
        txConn.transaction(async (tx) => {
          await tx.query(`insert into t values (999, 999)`);
          resolve();
          await sleep(2000);
        }).catch(() => {});
      });
      await txStarted;

      const t0 = performance.now();
      const live = await db.watch<{ id: number; v: number }>(`select id, v from t where id = 1`, [], {
        key: (r) => r.id,
      });
      const reader = new Reader(live);
      await reader.next();
      const elapsed = performance.now() - t0;
      results[`b3_${label}_cold_start_ms`] = Number(elapsed.toFixed(2));

      await live.close();
      await txConn.end();
      await db.end();
      await admin.query(`drop database if exists ${dbName} with (force)`);
      await admin.end();
    }

    // ------------------------------------------------------------------
    // Benchmark 4: Read-set memory & lock count for a 10,000-row query
    // ------------------------------------------------------------------
    console.log("Running Benchmark 4: Read-set footprint for 10,000-row query (Gear 1 keys vs Gear 2 WatchLocks)...");
    await gear2.query(`create table b4_big (id int primary key, bucket int not null, pad text not null)`);
    await gear2.query(`create index on b4_big (bucket)`);
    await gear2.query(`insert into b4_big select g, g % 2, repeat('a', 60) from generate_series(1, 20000) g`);
    await gear2.query(`analyze b4_big`);

    const [g1Count] = await gear2.query<{ n: string }>(`select count(*)::text as n from b4_big where bucket = 0`);
    await gear2.query(`select kyber.watch_clear()`);
    const [g2ExecRow] = await gear2.query<{ s: string }>(
      `select kyber.watch_exec(4001, 'select id, pad from b4_big where bucket = 0') as s`,
    );
    const g2Exec = JSON.parse(g2ExecRow!.s) as { locks: number; rows: unknown[] };
    await gear2.query(`select kyber.watch_clear()`);
    results["b4_gear1_row_keys"] = Number(g1Count!.n);
    results["b4_gear1_est_bytes"] = Number(g1Count!.n) * 48;
    results["b4_gear2_watch_locks"] = g2Exec.locks;
    results["b4_gear2_bytes"] = g2Exec.locks * 56;

    // ------------------------------------------------------------------
    // Benchmark 5: Multi-core throughput & slow-query head-of-line isolation
    // (1 serial executor vs 4 & 8 parallel out-of-postmaster executors)
    // ------------------------------------------------------------------
    console.log("Running Benchmark 5: Multi-core executor throughput (serial 1x vs parallel 4x/8x)...");
    await gear2.query(`create table b5_work (id int primary key, v int)`);
    await gear2.query(`insert into b5_work select g, g from generate_series(1, 50000) g`);
    const qIds = Array.from({ length: 16 }, (_, i) => i + 1);
    const qSqls = qIds.map((i) =>
      i <= 4
        ? `select sum(v), pg_sleep(0.08) from b5_work` // 4 slow queries (80ms each)
        : `select sum(v) from b5_work where id % 17 = ${i}`,
    );

    const tSerial5 = performance.now();
    for (const q of qSqls) await gear2.query(q);
    const t1Ms = performance.now() - tSerial5;

    const pool4 = new Postgres(gear2Url, { max: 4 });
    const t4Start = performance.now();
    await Promise.all(qSqls.map((q) => pool4.query(q)));
    const t4Ms = performance.now() - t4Start;
    await pool4.end();

    const pool8 = new Postgres(gear2Url, { max: 8 });
    const t8Start = performance.now();
    await Promise.all(qSqls.map((q) => pool8.query(q)));
    const t8Ms = performance.now() - t8Start;
    await pool8.end();

    results["b5_serial_1w_ms"] = Number(t1Ms.toFixed(2));
    results["b5_parallel_4w_ms"] = Number(t4Ms.toFixed(2));
    results["b5_parallel_8w_ms"] = Number(t8Ms.toFixed(2));

    // ------------------------------------------------------------------
    // Benchmark 6: 10,000-subscriber room fan-out (serial reruns vs ENR delta-join)
    // ------------------------------------------------------------------
    console.log("Running Benchmark 6: 10,000-subscriber room fan-out (serial reruns vs ENR delta-join)...");
    await gear2.query(`create table b6_msgs (id serial primary key, room_id int not null, body text not null)`);
    await gear2.query(`create index on b6_msgs (room_id)`);
    await gear2.query(`insert into b6_msgs (room_id, body) select (g % 50) + 1, 'm' || g from generate_series(1, 5000) g`);
    await gear2.query(`analyze b6_msgs`);

    const subIds = Array.from({ length: 10000 }, (_, i) => i + 1);
    const subKeys = Array.from({ length: 10000 }, () => "1");

    const serialSample = 1000;
    const tSerial0 = performance.now();
    for (let i = 0; i < serialSample; i++) {
      await gear2.query(`select id, body from b6_msgs where room_id = $1 order by id desc limit 5`, [1]);
    }
    const serial1000Ms = performance.now() - tSerial0;
    const serial10kEstMs = serial1000Ms * (10000 / serialSample);

    const tEnr0 = performance.now();
    const enrRows = await gear2.query<{ sub_id: string }>(
      `select sub_id::text from kyber.ivm_delta_join(
         'select s.sub_id, m.id, m.body from _kyber_subs s join _kyber_delta d on d.key = s.param join lateral (select id, body from b6_msgs where room_id = d.key::int order by id desc limit 1) m on true',
         $1::bigint[],
         $2::text[],
         array['1']
       )`,
      [subIds, subKeys],
    );
    const enr10kMs = performance.now() - tEnr0;
    results["b6_serial_1k_actual_ms"] = Number(serial1000Ms.toFixed(2));
    results["b6_serial_10k_est_ms"] = Number(serial10kEstMs.toFixed(2));
    results["b6_enr_10k_ms"] = Number(enr10kMs.toFixed(2));
    results["b6_enr_matched_subs"] = enrRows.length;

    // ------------------------------------------------------------------
    // Benchmark 7: 1,000,000-row SUM/COUNT/GROUP BY update latency
    // ------------------------------------------------------------------
    console.log("Running Benchmark 7: 1,000,000-row SUM/COUNT/GROUP BY update (full SQL rerun vs Z-Set IVM)...");
    await gear2.query(`create table b7_sales (id int primary key, region text not null, amount int not null, active boolean not null)`);
    await gear2.query(
      `insert into b7_sales select g, 'r' || (g % 10), (g % 500) + 1, (g % 5) <> 0 from generate_series(1, 1000000) g`,
    );
    await gear2.query(`analyze b7_sales`);

    const aggId = 7001;
    await gear2.query(
      `select kyber.ivm_agg_register($1, 'b7_sales'::regclass, 'sum', 'amount', 'region', 'active = true')`,
      [aggId],
    );

    const fullSamples: number[] = [];
    const ivmSamples: number[] = [];
    for (let i = 1; i <= 10; i++) {
      await gear2.query(`update b7_sales set amount = amount + 1 where id = $1`, [i * 100]);

      const tIvm0 = performance.now();
      await gear2.query(`select kyber.ivm_agg_sync($1)`, [aggId]);
      ivmSamples.push(performance.now() - tIvm0);

      const tFull0 = performance.now();
      await gear2.query(`select region, sum(amount) from b7_sales where active = true group by region`);
      fullSamples.push(performance.now() - tFull0);
    }
    await gear2.query(`select kyber.ivm_agg_unregister($1)`, [aggId]);
    results["b7_full_sql_median_ms"] = Number(median(fullSamples).toFixed(2));
    results["b7_zset_ivm_median_ms"] = Number(median(ivmSamples).toFixed(3));

    // ------------------------------------------------------------------
    // Benchmark 8: ORDER BY id DESC LIMIT 20 historical write wakeup rate
    // ------------------------------------------------------------------
    console.log("Running Benchmark 8: ORDER BY id DESC LIMIT 20 historical write wakeups...");
    await logical.query(`create table b8_feed (id int primary key, body text)`);
    await logical.query(`insert into b8_feed select g, 'p' || g from generate_series(1, 1000) g`);
    await logical.query(`analyze b8_feed`);

    for (const [label, qcap] of [["off", "off"], ["on", "on"]] as const) {
      const lFeed = await logical
        .as({ settings: { "kyber.qual_capture": qcap } })
        .watch<{ id: number; body: string }>(`select id, body from b8_feed order by id desc limit 20`, [], {
          key: (r) => r.id,
        });
      const lReader = new Reader(lFeed);
      await lReader.next();
      await lFeed.sync();
      const lRunsBefore = lFeed.runCount;
      for (let i = 1; i <= 50; i++) {
        await logical.query(`update b8_feed set body = 'hist-${label}' where id = $1`, [i]);
      }
      await lFeed.sync();
      results[`b8_gear1_watermark_${label}_false_wakeups`] = lFeed.runCount - lRunsBefore;
      await lFeed.close();
    }

    await gear2.query(`create table b8_feed (id int primary key, body text)`);
    await gear2.query(`insert into b8_feed select g, 'p' || g from generate_series(1, 1000) g`);
    await gear2.query(`analyze b8_feed`);
    await gear2.query(`select kyber.watch_clear()`);
    await gear2.query(`select kyber.watch_exec(8001, 'select id, body from b8_feed order by id desc limit 20')`);
    const [b8Info] = await gear2.query<{ s: string }>(`select kyber.core_info() as s`);
    const b8Pos0 = (JSON.parse(b8Info!.s) as { write_pos: number }).write_pos;
    for (let i = 1; i <= 50; i++) {
      await gear2.query(`update b8_feed set body = 'hist-g2' where id = $1`, [i]);
    }
    const b8Poll = await gear2.query<{ hit_ids: string[] }>(
      `select hit_ids::text[] from kyber.ring_poll($1, 0)`,
      [b8Pos0],
    );
    const g2FalseWakeups = b8Poll.filter((r) => (r.hit_ids ?? []).includes("8001")).length;
    await gear2.query(`select kyber.watch_clear()`);
    results["b8_historical_writes"] = 50;
    results["b8_gear2_ssi_false_wakeups"] = g2FalseWakeups;

    // ------------------------------------------------------------------
    // Benchmark 9: Unindexed SeqScan WHERE owner = $1 precision (qual_capture off vs on)
    // ------------------------------------------------------------------
    console.log("Running Benchmark 9: Unindexed SeqScan WHERE owner = $1 precision (qual_capture off vs on)...");
    await logical.query(`create table b9_seq (id int primary key, owner text not null, v text)`);
    await logical.query(`insert into b9_seq select g, 'u' || (g % 50), 'v' || g from generate_series(1, 1000) g`);
    await logical.query(`analyze b9_seq`);

    for (const [label, qcap] of [["off", "off"], ["on", "on"]] as const) {
      const live = await logical
        .as({ settings: { "kyber.qual_capture": qcap } })
        .watch<{ id: number; v: string }>(`select id, v from b9_seq where owner = 'u7' order by id`, [], {
          key: (r) => r.id,
        });
      const r = new Reader(live);
      await r.next();
      await live.sync();
      const runs0 = live.runCount;
      for (let i = 1; i <= 40; i++) {
        await logical.query(`insert into b9_seq values ($1, 'u9', 'noise')`, [10000 + (label === "on" ? 1000 : 0) + i]);
      }
      await live.sync();
      results[`b9_qual_capture_${label}_false_wakeups`] = live.runCount - runs0;
      await live.close();
    }

    // ------------------------------------------------------------------
    // Benchmark 10: 1,000 concurrent live clients via kyber-proxy vs PG backends + SIGKILL isolation
    // ------------------------------------------------------------------
    console.log("Running Benchmark 10: 1,000 concurrent live clients via kyber-proxy...");
    await gear2.query(`create table b10_board (id int primary key, room text not null, score int not null)`);
    await gear2.query(`insert into b10_board values (1, 'alpha', 10), (2, 'alpha', 20)`);

    proxyProc = spawn(PROXY_BIN, [
      "--pg",
      gear2Url,
      "--listen",
      `127.0.0.1:${PROXY_PORT}`,
      "--executors",
      "8",
      "--recycle-after",
      "5000",
    ], { stdio: ["ignore", "pipe", "pipe"] });
    await waitForProxy(PROXY_PORT);

    const clients: KyberProxyClient[] = [];
    let delivered = 0;
    let allDeliveredResolve!: () => void;
    const allDeliveredPromise = new Promise<void>((r) => {
      allDeliveredResolve = r;
    });

    const N_CLIENTS = 1000;
    const tConn0 = performance.now();
    for (let b = 0; b < N_CLIENTS; b += 100) {
      await Promise.all(
        Array.from({ length: 100 }, async () => {
          const c = await KyberProxyClient.connect("127.0.0.1", PROXY_PORT, { user: "postgres" });
          clients.push(c);
          await c.watch(
            `select id, score from b10_board where room = $1 order by id`,
            ["alpha"],
            {
              onDelta() {
                delivered++;
                if (delivered === N_CLIENTS) allDeliveredResolve();
              },
            },
          );
        }),
      );
    }
    const connectAndSubMs = performance.now() - tConn0;

    const [pgBackends] = await gear2.query<{ n: string }>(
      `select count(*)::text as n from pg_stat_activity where datname = 'postgres' and backend_type = 'client backend'`,
    );
    const pStats = await clients[0]!.stats();

    const tFanout0 = performance.now();
    await gear2.query(`update b10_board set score = 99 where id = 1`);
    await allDeliveredPromise;
    const fanout1000Ms = performance.now() - tFanout0;

    for (const c of clients) c.close();
    const oltp = new Postgres(gear2Url, { max: 1 });
    const [pidBefore] = await oltp.query<{ pid: number }>(`select pg_backend_pid() as pid`);
    proxyProc.kill("SIGKILL");
    await new Promise((r) => proxyProc!.once("exit", r));
    proxyProc = null;
    const [pidAfter] = await oltp.query<{ pid: number }>(`select pg_backend_pid() as pid`);
    await oltp.end();

    results["b10_clients"] = N_CLIENTS;
    results["b10_proxy_unique_pg_queries"] = pStats.queries;
    results["b10_pg_client_backends"] = Number(pgBackends!.n);
    results["b10_connect_1000_ms"] = Number(connectAndSubMs.toFixed(2));
    results["b10_fanout_1000_clients_ms"] = Number(fanout1000Ms.toFixed(2));
    results["b10_sigkill_pg_survived"] = pidBefore!.pid === pidAfter!.pid;

    console.log("\n=== BENCHMARK RESULTS (JSON) ===");
    console.log(JSON.stringify(results, null, 2));
    if (OUT_FILE) {
      fs.writeFileSync(OUT_FILE, JSON.stringify(results, null, 2) + "\n");
      console.log(`Wrote results to ${OUT_FILE}`);
    }
  } finally {
    if (proxyProc && !proxyProc.killed) {
      proxyProc.kill("SIGTERM");
    }
    await logical.end().catch(() => {});
    await gear2.end().catch(() => {});
    stopCluster("logical");
    stopCluster("gear2");
    fs.rmSync(WORK_DIR, { recursive: true, force: true });
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
