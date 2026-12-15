import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { loadavg } from "node:os";
import { setTimeout as sleep } from "node:timers/promises";
import postgres from "../../src/index.ts";
import { percentiles } from "./workload.mjs";

// Steelmanned Postgres LISTEN/NOTIFY vs. Kyber concurrent write benchmark:
// compares 1, 8, 32, and 64 concurrent writers updating disjoint rows (zero
// row-lock contention, fsync=on, synchronous_commit=on) across three setups:
//   plain  — stock Postgres (wal_level = replica, no Kyber, no trigger)
//   notify — stock Postgres (wal_level = replica, no Kyber) with a minimal
//            AFTER UPDATE trigger calling pg_notify(chan, NEW.id::text),
//            ZERO refetch, and one listener draining 100% of notifications
//   kyber  — Postgres (wal_level = logical) with Kyber actively watching
//            1,000 live queries on the updated table (zero triggers)

const [mode, concArg = "1,8,32,64", durationArg = "4000"] = process.argv.slice(2);
const concurrencies = concArg.split(",").map(Number);
const durationMs = Number(durationArg);
if (!["plain", "notify", "kyber"].includes(mode) ||
    !concurrencies.length ||
    !concurrencies.every((c) => Number.isSafeInteger(c) && c >= 1 && c <= 128) ||
    !Number.isSafeInteger(durationMs) || durationMs < 500) {
  throw new Error("Usage: node notify-compare.mjs plain|notify|kyber [concurrencies=1,8,32,64] [durationMs=4000]");
}

const url = process.env.KYBER_BENCH_PG;
if (!url) throw new Error("Missing KYBER_BENCH_PG");

async function checkServer(conn, expectedMode) {
  const [{ wal_level, fsync, synchronous_commit, max_connections }] = await conn.unsafe(
    "select current_setting('wal_level') as wal_level, current_setting('fsync') as fsync, current_setting('synchronous_commit') as synchronous_commit, current_setting('max_connections') as max_connections",
  );
  const ext = await conn.unsafe("select extname from pg_extension where extname = 'kyber'");
  const hasKyber = ext.length > 0;
  assert.equal(fsync, "on", `Expected fsync=on, got ${fsync}`);
  assert.equal(synchronous_commit, "on", `Expected synchronous_commit=on, got ${synchronous_commit}`);
  if (expectedMode === "kyber") {
    assert.equal(wal_level, "logical", `Expected wal_level=logical for kyber, got ${wal_level}`);
    assert.equal(hasKyber, true, "Expected kyber extension to be installed");
  } else {
    assert.equal(wal_level, "replica", `Expected wal_level=replica for ${expectedMode}, got ${wal_level}`);
    assert.equal(hasKyber, false, `Expected stock Postgres without kyber for ${expectedMode}`);
  }
  return { wal_level, fsync, synchronous_commit, max_connections: Number(max_connections), hasKyber };
}

const admin = postgres(url, { max: 2, onnotice: () => {} });
const results = [];

try {
  const server = await checkServer(admin, mode);
  const maxC = Math.max(...concurrencies);
  assert.ok(server.max_connections >= maxC + 20, `max_connections (${server.max_connections}) too low for ${maxC} writers`);

  for (const concurrency of concurrencies) {
    const id = "ncw_" + randomUUID().replaceAll("-", "");
    const table = `public.${id}`;
    const fn = `public.${id}_fn`;
    const chan = id;
    let listener = null;
    let listenHandle = null;
    let watcher = null;
    const watches = [];
    let writers = [];
    let seeded = false;
    let notifications = 0;
    let deliveries = 0;

    try {
      await admin.begin(async (tx) => {
        await tx.unsafe(`create table ${table}(id int primary key, owner int not null, val int not null)`);
        await tx.unsafe(`create index on ${table}(owner, id)`);
        await tx.unsafe(`insert into ${table} select g, (g - 1) % 1000, 0 from generate_series(1, 10000) g`);
        await tx.unsafe(`analyze ${table}`);
        if (mode === "notify") {
          await tx.unsafe(`create function ${fn}() returns trigger language plpgsql as $$
            begin perform pg_notify('${chan}', new.id::text); return new; end $$`);
          await tx.unsafe(`create trigger ${id}_trg after update on ${table} for each row execute function ${fn}()`);
        }
      });
      seeded = true;

      if (mode === "notify") {
        listener = postgres(url, { max: 1, onnotice: () => {} });
        listenHandle = await listener.listen(chan, () => { notifications++; });
      } else if (mode === "kyber") {
        watcher = postgres(url, { max: 8, onnotice: () => {} });
        const query = `select id, val from ${table} where owner = $1 order by id`;
        for (let first = 0; first < 1000; first += 64) {
          const batch = await Promise.all(Array.from({ length: Math.min(64, 1000 - first) }, (_, i) =>
            watcher.watch(query, [first + i], {
              key: (r) => r.id,
              onValue: () => { deliveries++; },
              onError: (err) => { throw err; },
            }),
          ));
          watches.push(...batch);
        }
        assert.equal(watches.length, 1000);
      }

      writers = Array.from({ length: concurrency }, () => postgres(url, { max: 1, onnotice: () => {} }));
      const updateSql = `update ${table} set val = val + 1 where id = $1`;
      const perWriter = Math.floor(10000 / concurrency);
      assert.ok(perWriter >= 1);

      // Warmup: 10 disjoint updates per writer so prepared plans and sockets are hot.
      const warmupPerWriter = 10;
      await Promise.all(writers.map(async (w, idx) => {
        for (let k = 0; k < warmupPerWriter; k++) {
          const rowId = idx + 1 + (k % perWriter) * concurrency;
          await w.unsafe(updateSql, [rowId], { prepare: true });
        }
      }));
      if (mode === "notify") {
        const warmupTotal = concurrency * warmupPerWriter;
        const deadline = performance.now() + 5000;
        while (notifications < warmupTotal && performance.now() < deadline) await sleep(10);
        assert.equal(notifications, warmupTotal, `Expected ${warmupTotal} warmup notifications, got ${notifications}`);
      } else {
        await sleep(150);
      }
      notifications = 0;
      deliveries = 0;

      const lats = [];
      let ops = 0;
      const tStart = performance.now();
      const tEnd = tStart + durationMs;

      await Promise.all(writers.map(async (w, idx) => {
        let k = warmupPerWriter;
        while (performance.now() < tEnd) {
          const rowId = idx + 1 + (k++ % perWriter) * concurrency;
          const t0 = performance.now();
          await w.unsafe(updateSql, [rowId], { prepare: true });
          lats.push(performance.now() - t0);
          ops++;
        }
      }));

      const elapsedMs = performance.now() - tStart;
      assert.equal(lats.length, ops);

      if (mode === "notify") {
        const deadline = performance.now() + 10000;
        while (notifications < ops && performance.now() < deadline) await sleep(15);
        assert.equal(notifications, ops, `Expected ${ops} drained notifications, got ${notifications}`);
      } else if (mode === "kyber") {
        await sleep(250);
        assert.ok(deliveries > 0, "Expected Kyber live queries to deliver updates during concurrent writes");
      }

      results.push({
        concurrency,
        ops,
        elapsedMs: Number(elapsedMs.toFixed(1)),
        writesPerSec: Number((ops * 1000 / elapsedMs).toFixed(1)),
        commitLatency: percentiles(lats),
        notifications: mode === "notify" ? notifications : undefined,
        deliveries: mode === "kyber" ? deliveries : undefined,
        activeQueries: mode === "kyber" ? watches.length : 0,
      });
    } finally {
      await Promise.all(writers.map((w) => w.end({ timeout: 2 }).catch(() => {})));
      if (listenHandle) {
        try { await listenHandle.unlisten(); } catch {}
      }
      if (listener) await listener.end({ timeout: 2 }).catch(() => {});
      if (watches.length) await Promise.all(watches.map((h) => h.close().catch(() => {})));
      if (watcher) await watcher.end({ timeout: 2 }).catch(() => {});
      if (seeded) {
        await admin.unsafe(`drop table if exists ${table}`);
        if (mode === "notify") await admin.unsafe(`drop function if exists ${fn}()`);
      }
    }
    await sleep(100);
  }

  const output = {
    workload: "concurrent",
    mode,
    ...server,
    durationMs,
    order: concurrencies,
    results,
    node: process.version,
    measuredAt: new Date().toISOString(),
    hostLoad: loadavg(),
  };
  process.stdout.write(JSON.stringify(output) + "\n", () => process.exit(0));
} finally {
  await admin.end({ timeout: 2 });
}
