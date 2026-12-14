// Neon Realtime's window workloads, on Kyber: its s07 statements and writes, and its threshold
// tables (10 rows a partition, a commit touching k partitions), each as Neon's SQL verbatim and
// with an ORDER BY, under the default replica identity and FULL. For each case: commit to event
// (from the commit's timestamp, on the server's clock) and write's ack to event (Neon's measure),
// the worker's CPU a write, how the worker answered, and the bytes a write sends its subscriber.
// After every write the live result must equal a fresh run.
//
//   KYBER_BENCH_PG=postgres://… node bench/windows.ts [writes per case] [warmup writes]
//
// KYBER_BENCH_PG names a database on a server with kyber created and preloaded and
// track_commit_timestamp on, and no other live queries. WINDOWS_ONLY=s07|threshold runs one
// family, and WINDOWS_GROUPS=4,100 some of the threshold tables. On Linux the worker's CPU comes from /proc/<pid>/schedstat, in nanoseconds; elsewhere
// from ps, in centiseconds, which needs many writes to say anything.
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { Postgres } from "../test/reference/index.ts";

const url = process.env.KYBER_BENCH_PG;
if (!url) throw new Error("KYBER_BENCH_PG names no server");
const writes = Number(process.argv[2] ?? 200);
const warmup = Number(process.argv[3] ?? 80);
assert.ok(Number.isInteger(writes) && writes > 0 && Number.isInteger(warmup) && warmup >= 0);
const only = process.env.WINDOWS_ONLY;
const db = new Postgres(url, { max: 4 });
const table = `window_bench_${process.pid}`;
const server = async () => JSON.parse((await db.query<{ s: string }>("select kyber.server() as s"))[0]!.s);

function cpu(pid: number): number {
  if (process.platform === "linux") return Number(readFileSync(`/proc/${pid}/schedstat`, "utf8").split(" ")[0]) / 1e9;
  return execFileSync("ps", ["-o", "time=", "-p", String(pid)]).toString().trim().split(":").reduce((a, v) => a * 60 + Number(v), 0);
}
const local = () => performance.timeOrigin + performance.now();
/** The server's clock less this process's, from the round trip that was shortest. */
async function clockOffset() {
  let best = Infinity;
  let offset = 0;
  for (let i = 0; i < 15; i++) {
    const start = local();
    const { ms } = (await db.query<{ ms: number }>("select extract(epoch from clock_timestamp())::float8 * 1000 as ms"))[0]!;
    const end = local();
    if (end - start < best) [best, offset] = [end - start, ms - (start + end) / 2];
  }
  return offset;
}
/**
 * Writes until the statement's probation is over: `warmup` writes, then blocks of 16 until one in which no probation passed. A classification's first changes are run as well as probed (kyber.delta_probation), and only turns that probe count them down, so a statement the cost rule sends to runs every other turn stays on probation longer. Returns how many writes it made.
 */
async function settle(write: (i: number) => Promise<unknown>) {
  let i = 0;
  for (; i < warmup; i++) await write(i);
  for (let block = 0; block < 60; block++) {
    const before = (await server()).probation_passes;
    for (let j = 0; j < 16; j++) await write(i++);
    if ((await server()).probation_passes === before) return i;
  }
  throw new Error("probation never ended");
}
const pct = (samples: number[], q: number) => Number([...samples].sort((a, b) => a - b)[Math.ceil(samples.length * q) - 1]!.toFixed(3));

type Shape = "rank" | "sum";
const statement = (shape: Shape, ordered: boolean) =>
  `select id, grp, val, ${shape === "rank" ? "row_number() over (partition by grp order by val desc, id) as rn" : "sum(val) over (partition by grp) as s"} from ${table}${ordered ? " order by id" : ""}`;
const byId = (a: { id: number }, b: { id: number }) => a.id - b.id;

/** Bytes of the bodies kyber.next hands the subscriber a write, read as the driver reads them. `at` is the next write of the cycle, where the timed writes left the table. */
async function bytesPerWrite(text: string, changes: string[], at: number) {
  const channel = String(Math.floor(Math.random() * 2 ** 48) + 1);
  const [sub] = await db.query<{ id: string; epoch: string }>("select id::text, epoch::text from kyber.subscribe($1, $2)", [channel, text]);
  let after = "0";
  let bytes = 0;
  let deliveries = 0;
  const read = async () => {
    const rows = await db.query<{ seq: string; sub: string; body: string }>("select seq::text, sub::text, body from kyber.next($1, $2, $3, $4)", [channel, after, "10000", sub!.epoch]);
    for (const row of rows) {
      after = row.seq;
      if (row.sub === sub!.id) {
        deliveries++;
        bytes += Buffer.byteLength(row.body);
      }
    }
    return rows.length;
  };
  try {
    while (deliveries === 0) await read();
    const write = async (i: number) => {
      const was = deliveries;
      await db.query(changes[(at + i) % changes.length]!);
      while (deliveries === was) assert.ok((await read()) > 0 || deliveries > was, "a write delivered nothing");
    };
    const from = await settle(write);
    bytes = deliveries = 0;
    const n = Math.min(writes, 40);
    for (let i = 0; i < n; i++) await write(from + i);
    return Math.round(bytes / n);
  } finally {
    await db.query("select kyber.unsubscribe($1)", [sub!.id]);
  }
}

async function measure(family: string, shape: Shape, ordered: boolean, full: boolean, groups: number, k: number, changes: string[]) {
  const text = statement(shape, ordered);
  const live = await db.watch<{ id: number }>(text, [], { key: (r) => r.id });
  let closed = false;
  const batches = live.batches()[Symbol.asyncIterator]();
  const offset = await clockOffset();
  const fromCommit: number[] = [];
  const fromAck: number[] = [];
  const run = async (i: number) => {
    const event = Promise.resolve(batches.next()).then((batch) => {
      assert.ok(!batch.done && !batch.value.resynced);
      return local();
    });
    const { xid } = (await db.query<{ xid: string }>(changes[i % changes.length] + " returning pg_current_xact_id()::text as xid"))[0]!;
    const acked = local();
    await live.awaitTxId(xid);
    const at = await Promise.race([event, new Promise<never>((_, reject) => setTimeout(() => reject(new Error(`No batch for transaction ${xid}`)), 10_000).unref())]);
    const { ms } = (await db.query<{ ms: number }>("select extract(epoch from pg_xact_commit_timestamp($1::xid))::float8 * 1000 as ms", [xid]))[0]!;
    assert.ok(ms > 0);
    const fresh = await db.query<{ id: number }>(text);
    if (ordered) assert.deepEqual(live.data, fresh);
    else assert.deepEqual([...live.data].sort(byId), [...fresh].sort(byId));
    return [at + offset - ms, at - acked];
  };
  try {
    const from = await settle(run);
    const before = await server();
    const start = cpu(before.worker);
    for (let i = 0; i < writes; i++) {
      const [c, a] = await run(from + i);
      fromCommit.push(c!);
      fromAck.push(a!);
    }
    const used = cpu(before.worker) - start;
    const after = await server();
    assert.equal(after.worker, before.worker);
    assert.equal(live.repairCount, 0);
    assert.equal(after.probation_failures, before.probation_failures);
    assert.equal(after.delta_mismatches, before.delta_mismatches);
    await live.close();
    closed = true;
    const bytes = await bytesPerWrite(text, changes, from + writes);
    console.log(JSON.stringify({
      family, shape, form: ordered ? "order by id" : "verbatim", identity: full ? "full" : "default", groups, k, writes,
      commit_p50_ms: pct(fromCommit, 0.5), commit_p95_ms: pct(fromCommit, 0.95), ack_p50_ms: pct(fromAck, 0.5), ack_p95_ms: pct(fromAck, 0.95),
      cpu_us: Math.round((used * 1e6) / writes), bytes,
      probes: after.probes - before.probes, deltas: after.deltas - before.deltas, runs: after.reruns - before.reruns,
    }));
  } finally {
    if (!closed) await live.close();
  }
}

/** Fills the table afresh for each case, so that every case starts from the same rows. */
async function cases(family: string, groups: number, ks: number[], changesFor: (k: number) => string[], fill: string) {
  for (const full of [false, true]) {
    await db.query(`create table ${table}(id int primary key, grp int, val int) with (autovacuum_enabled = false)`);
    try {
      if (full) await db.query(`alter table ${table} replica identity full`);
      await db.query(`create index on ${table}(grp)`);
      for (const k of ks)
        for (const ordered of [false, true])
          for (const shape of ["rank", "sum"] as const) {
            await db.query(`truncate ${table}`);
            await db.query(fill);
            await db.query(`analyze ${table}`);
            await measure(family, shape, ordered, full, groups, k, changesFor(k));
          }
    } finally {
      await db.query(`drop table ${table}`);
    }
  }
}

try {
  assert.equal((await db.query<{ t: string }>("select current_setting('track_commit_timestamp') as t"))[0]!.t, "on");
  // Neon's s07: 12 rows in 3 partitions, and its four writes, each undone by a later one so that they cycle.
  if (!only || only === "s07")
    await cases("s07", 3, [1], () => [
      `update ${table} set val = 107 - val where id = 1`,
      `insert into ${table} values (50, 2, 3)`,
      `update ${table} set grp = 1 - grp where id = 3`,
      `delete from ${table} where id = 50`,
    ], `insert into ${table} select g, g % 3, g * 7 % 20 from generate_series(1, 12) g`);
  // Neon's threshold tables: 10 rows a partition, a commit touching k of them.
  if (!only || only === "threshold")
    for (const groups of (process.env.WINDOWS_GROUPS ?? "4,100,1000").split(",").map(Number))
      await cases("threshold", groups, [1, 2, 4, 8, 32].filter((k) => k <= groups), (k) => [`update ${table} set val = val + 1 where id <= ${k}`, `update ${table} set val = val - 1 where id <= ${k}`],
        `insert into ${table} select g, g % ${groups}, g % 7 from generate_series(1, ${groups * 10}) g`);
} finally {
  await db.end();
}
