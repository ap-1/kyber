// Many live queries over one join, rooms' messages with their authors' names: node bench/joined-fanout.ts
// KYBER_BENCH_PG names a database with kyber created, on a preloaded server, with `enable_hashjoin` and
// `enable_mergejoin` off for it, where this makes and drops tables of its own (jf_*). One JSON line on stdout.
// KYBER_BENCH_ROUNDS commits (3) each move one message in every room to another author, which reaches every query once;
// then KYBER_BENCH_WRITES authors (50) are renamed one at a time, each in a few rooms. Each is measured by what it
// reached, probes, runs and deltas, and by the worker's CPU. KYBER_BENCH_N is the number of queries (500).
import { execFileSync } from "node:child_process";
import postgres from "../src/index.ts";

const url = process.env.KYBER_BENCH_PG;
if (!url) throw new Error("KYBER_BENCH_PG names the database to run in");
const n = Number(process.env.KYBER_BENCH_N ?? 500);
const writes = Number(process.env.KYBER_BENCH_WRITES ?? 50);

const admin = postgres(url, { max: 2, onnotice: () => {} });
const server = async () => JSON.parse((await admin.unsafe("select kyber.server() as s"))[0]!.s as string) as { probes: number; reruns: number; deltas: number };
const worker = async () => Number((await admin.unsafe("select pid from pg_stat_activity where backend_type = 'kyber worker' and datname = current_database()"))[0]?.pid ?? 0);
/** CPU seconds a process has used, from ps. */
const cpu = (pid: number) => {
  const [m, s] = execFileSync("ps", ["-o", "time=", "-p", String(pid)]).toString().trim().split(":");
  return Number(m) * 60 + Number(s);
};

const [{ gear }] = (await admin.unsafe("select coalesce((kyber.server()::json->>'gear')::int, 0) as gear")) as [{ gear: number }];
await admin.unsafe("drop table if exists jf_message, jf_author");
// Room on every page, so that a rename stays on its page and adds no index entry.
await admin.unsafe("create table jf_author (id int primary key, name text not null) with (fillfactor = 50, autovacuum_enabled = false)");
await admin.unsafe("create table jf_message (id int primary key, room int not null, author int not null, body text not null) with (autovacuum_enabled = false)");
await admin.unsafe("create index on jf_message (room)");
await admin.unsafe("insert into jf_author select g, 'author ' || g from generate_series(1, 20000) g");
// 20 messages a room, each by one of 20,000 authors: an author writes in about n / 1000 rooms.
await admin.unsafe(`insert into jf_message select g, g % ${n}, 1 + (g * 7919) % 20000, 'hello' from generate_series(1, ${n * 20}) g`);
await admin.unsafe("analyze jf_author, jf_message");

const sql = postgres(url, { max: 8, onnotice: () => {} });
// A nested loop: a run, and a probe, read each author by key.
const text = "select m.id, a.name from jf_message m join jf_author a on a.id = m.author where m.room = $1 order by m.id";
const lives: { sync: () => Promise<void> }[] = [];
for (let room = 0; room < n; room++) lives.push(await sql.watch(text, [room]));
await Promise.all(lives.map((l) => l.sync()));
// Three rounds of one message moved to another author in every room, in one commit a round: each reaches every query
// once, by its own room's row.
const pid = await worker();
const warmCpu = cpu(pid);
const before = await server();
const rounds = Number(process.env.KYBER_BENCH_ROUNDS ?? 3);
for (let round = 0; round < rounds; round++) {
  await admin.unsafe(`update jf_message set author = 1 + (id * 31 + ${round}) % 20000 where (id - 1) / ${n} = ${round % 20}`);
  await Promise.all(lives.map((l) => l.sync()));
}
const warm = await server();
const warmUsed = cpu(pid) - warmCpu;
if (process.env.KYBER_BENCH_DEBUG) console.log(JSON.stringify(warm));
const startCpu = cpu(pid);
const start = await server();
const t0 = performance.now();
for (let i = 0; i < writes; i++) {
  await admin.unsafe(`update jf_author set name = 'renamed ${i}' where id = ${1 + ((i * 104729) % 20000)}`);
  await Promise.all(lives.map((l) => l.sync()));
}
const ms = performance.now() - t0;
const end = await server();
const usedCpu = cpu(pid) - startCpu;
console.log(JSON.stringify({
  gear,
  queries: n,
  per_move_round: {
    probes: (warm.probes - before.probes) / rounds,
    runs: (warm.reruns - before.reruns) / rounds,
    deltas: (warm.deltas - before.deltas) / rounds,
    worker_cpu_ms: (warmUsed * 1000) / rounds,
  },
  per_rename: {
    probes: (end.probes - start.probes) / writes,
    runs: (end.reruns - start.reruns) / writes,
    deltas: (end.deltas - start.deltas) / writes,
    worker_cpu_ms: (usedCpu * 1000) / writes,
    wall_ms: ms / writes,
  },
}));
await sql.end();
await admin.unsafe("drop table if exists jf_message, jf_author");
await admin.end();
