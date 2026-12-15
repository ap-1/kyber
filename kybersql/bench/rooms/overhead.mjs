import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { loadavg } from "node:os";
import { setTimeout as sleep, setImmediate as yieldNow } from "node:timers/promises";
import postgres from "../../src/index.ts";
import { fixture, percentiles } from "./workload.mjs";

// Measures ordinary Postgres write latency on an UNWATCHED table across four
// server configurations:
//   plain-replica  — stock Postgres, wal_level = replica, no Kyber loaded
//   plain-logical  — stock Postgres, wal_level = logical, no Kyber loaded
//   kyber-idle     — Kyber preloaded & created, 0 active live queries
//   kyber-1000     — Kyber preloaded & created, 1,000 active live room-join queries
//
// In kyber-1000 mode, verifies that 0 of the 1,000 live queries fire a spurious
// delivery while the unrelated table receives isolated and sustained writes.
const [label, isoCountArg = "200", rateArg = "1000", secondsArg = "4"] = process.argv.slice(2);
const isoCount = Number(isoCountArg);
const rate = Number(rateArg);
const seconds = Number(secondsArg);
if (!["plain-replica", "plain-logical", "kyber-idle", "kyber-1000"].includes(label) ||
    ![isoCount, rate, seconds].every((x) => Number.isSafeInteger(x) && x > 0)) {
  throw new Error("Usage: node overhead.mjs plain-replica|plain-logical|kyber-idle|kyber-1000 [isoCount=200] [rate=1000] [seconds=4]");
}

const url = process.env.KYBER_BENCH_PG;
if (!url) throw new Error("Missing KYBER_BENCH_PG");

const id = "ovh_" + randomUUID().replaceAll("-", "");
const unwatched = `public.${id}_items`;
const author = `public.${id}_author`;
const message = `public.${id}_message`;
const writer = postgres(url, { max: 1, max_pipeline: 1024, onnotice: () => {} });
const reader = postgres(url, { max: 4, onnotice: () => {} });
const lives = [];
let spurious = 0;
let seeded = false;

try {
  const [{ wal_level, fsync, synchronous_commit }] = await writer.unsafe(
    "select current_setting('wal_level') as wal_level, current_setting('fsync') as fsync, current_setting('synchronous_commit') as synchronous_commit",
  );
  const ext = await writer.unsafe("select extname from pg_extension where extname = 'kyber'");
  const hasKyber = ext.length > 0;
  if (label === "plain-replica") assert.equal(wal_level, "replica");
  if (label === "plain-logical") assert.equal(wal_level, "logical");
  if (label.startsWith("plain-")) assert.equal(hasKyber, false);
  if (label.startsWith("kyber-")) {
    assert.equal(wal_level, "logical");
    assert.equal(hasKyber, true);
  }

  await writer.begin(async (tx) => {
    await tx.unsafe(`create table ${unwatched}(id int primary key, val int not null, payload text not null)`);
    await tx.unsafe(
      `insert into ${unwatched} select g, 0, repeat('x', 64) from generate_series(1, 1000) g`,
    );
    await tx.unsafe(`analyze ${unwatched}`);
    if (label === "kyber-1000") {
      const data = fixture(1000);
      await tx.unsafe(`create table ${author}(id int primary key, name text not null)`);
      await tx.unsafe(`create table ${message}(id int primary key, room int not null, author int references ${author}, body text not null)`);
      await tx.unsafe(`create index on ${message}(room, id)`);
      await tx.unsafe(`create index on ${message}(author, room)`);
      await tx.unsafe(`insert into ${author} select * from jsonb_populate_recordset(null::${author}, $1::text::jsonb)`, [JSON.stringify(data.authors)]);
      await tx.unsafe(`insert into ${message} select * from jsonb_populate_recordset(null::${message}, $1::text::jsonb)`, [JSON.stringify(data.messages)]);
      await tx.unsafe(`analyze ${author}`);
      await tx.unsafe(`analyze ${message}`);
    }
  });
  seeded = true;

  if (label === "kyber-1000") {
    const query = `select m.id, a.name, m.body from ${message} m join ${author} a on m.author = a.id where m.room = $1 order by m.id`;
    for (let first = 0; first < 1000; first += 64) {
      const batch = await Promise.all(Array.from({ length: Math.min(64, 1000 - first) }, (_, i) =>
        reader.watch(query, [first + i], {
          key: (r) => r.id,
          onValue: () => { spurious++; },
          onError: (err) => { throw err; },
        }),
      ));
      lives.push(...batch);
    }
    assert.equal(lives.length, 1000);
    await sleep(100);
  }

  const doUpdate = (n) => writer.unsafe(
    `update ${unwatched} set val = $1 where id = $2`,
    [n, (n % 1000) + 1],
    { prepare: true },
  );

  // Warmup
  for (let i = 1; i <= 20; i++) await doUpdate(i);

  // Isolated writes (1 write, wait for commit reply, pause 5 ms)
  const isoTimes = [];
  for (let i = 1; i <= isoCount; i++) {
    await sleep(5);
    const t0 = performance.now();
    await doUpdate(1000 + i);
    isoTimes.push(performance.now() - t0);
  }

  // Sustained scheduled writes at `rate` writes/s for `seconds`
  await sleep(100);
  const pacedTimes = [];
  const pending = new Set();
  let skipped = 0;
  const offered = rate * seconds;
  const start = performance.now();
  for (let i = 0; i < offered; i++) {
    const due = start + i * 1000 / rate;
    while (performance.now() < due) {
      const left = due - performance.now();
      if (left > 1.2) await sleep(Math.max(1, Math.floor(left - 1)));
      else await yieldNow();
    }
    if (pending.size >= 64 || performance.now() >= due + 1000 / rate) {
      skipped++;
      continue;
    }
    const t0 = performance.now();
    const p = doUpdate(10000 + i).then(() => {
      pacedTimes.push(performance.now() - t0);
    }).finally(() => pending.delete(p));
    pending.add(p);
  }
  await Promise.all(pending);
  const durationMs = Math.max(seconds * 1000, performance.now() - start);

  // Let WAL decoding catch up and confirm zero spurious live-query notifications
  if (label === "kyber-1000") {
    await sleep(250);
    assert.equal(spurious, 0, `Expected 0 spurious notifications on 1,000 live queries, saw ${spurious}`);
  }

  process.stdout.write(JSON.stringify({
    label,
    wal_level,
    fsync,
    synchronous_commit,
    hasKyber,
    activeQueries: lives.length,
    spuriousNotifications: spurious,
    isolated: { count: isoTimes.length, ...percentiles(isoTimes) },
    sustained: {
      rate,
      offered,
      writes: pacedTimes.length,
      skipped,
      writesPerSec: Number((pacedTimes.length * 1000 / durationMs).toFixed(1)),
      ...percentiles(pacedTimes),
    },
    node: process.version,
    measuredAt: new Date().toISOString(),
    hostLoad: loadavg(),
  }) + "\n", () => process.exit(0));
} finally {
  for (const live of lives) {
    try { await live.close(); } catch {}
  }
  await reader.end();
  try {
    if (seeded) {
      await writer.unsafe(`drop table if exists ${unwatched}`);
      if (label === "kyber-1000") await writer.unsafe(`drop table if exists ${message}, ${author}`);
    }
  } finally {
    await writer.end();
  }
}
