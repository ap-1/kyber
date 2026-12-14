// KYBER_TEST_PG names a throwaway database. Concurrent writers, each awaiting its own commit on one live query
// the commit does not reach: how many awaits the listener's proof answers without a request of their own, and
// how long each takes. HOT=1: each writer's commit also reaches a live query of its own, so other writers'
// commits keep queries dirty while it waits (under a synchronous standby, until the standby answers).
import { setTimeout as sleep } from "node:timers/promises";
import postgres from "../src/index.ts";
import { faults } from "../src/live.ts";

const url = process.env.KYBER_TEST_PG;
if (!url) throw new Error("Set KYBER_TEST_PG to a throwaway database");
const writersList = (process.env.WRITERS ?? "1,16,64").split(",").map(Number);
const each = Number(process.env.EACH ?? 100);
const sizes = (process.env.SIZES ?? "1,10000").split(",").map(Number);
const sql = postgres(url, { max: Math.max(...writersList) + 10, onnotice: () => {} });
let fallbacks = 0;
let newest = 0n, mask = 0n;
const why = { ahead: 0, behind: 0, hole: 0 };
let proofs = 0;
faults.progress = (n, m) => { newest = n; mask = m; proofs++; };
faults.status = (txid) => {
  fallbacks++;
  const bit = newest - BigInt(txid);
  if (bit < 0n) why.ahead++;
  else if (bit >= 64n) why.behind++;
  else why.hole++;
};
try {
  await sql`drop table if exists progress_src, progress_dst`;
  await sql`create table progress_src(id int primary key)`;
  await sql`create table progress_dst(id int)`;
  const hot = process.env.HOT === "1";
  await sql`drop table if exists progress_hot`;
  await sql`create table progress_hot(id int primary key, n int)`;
  await sql`insert into progress_hot select g, 0 from generate_series(1, ${Math.max(...writersList)}) g`;
  const mine = hot ? await Promise.all(Array.from({ length: Math.max(...writersList) }, (_, i) => sql`select n from progress_hot where id = ${i + 1}`.watch())) : [];
  const watch = (id: number) => sql`select id from progress_src where id = ${id}`.watch();
  const live = await watch(0);
  let have = 1;
  for (const size of sizes) {
    for (; have < size; have += 100) await Promise.all(Array.from({ length: Math.min(100, size - have) }, (_, j) => watch(have + j)));
    for (const writers of writersList) {
      fallbacks = 0; why.ahead = why.behind = why.hole = 0; proofs = 0;
      const [b0] = await sql`select (kyber.server()::json->>'batches')::bigint as b`;
      const times: number[] = [];
      const started = performance.now();
      await Promise.all(Array.from({ length: writers }, async (_, w) => {
        for (let i = 0; i < each; i++) {
          const [row] = hot
            ? await sql`update progress_hot set n = n + 1 where id = ${w + 1} returning pg_current_xact_id()::text as x`
            : await sql`insert into progress_dst values (1) returning pg_current_xact_id()::text as x`;
          const t = performance.now();
          await live.awaitTxId(row!.x);
          times.push(performance.now() - t);
        }
      }));
      const wall = performance.now() - started;
      const [b1] = await sql`select (kyber.server()::json->>'batches')::bigint as b`;
      times.sort((a, b) => a - b);
      const at = (p: number) => times[Math.min(times.length - 1, Math.floor(times.length * p))]!.toFixed(3);
      console.log(JSON.stringify({ hot, size, writers, awaits: times.length, fallbacks, ...why, proofs, batches: Number(b1!.b) - Number(b0!.b), tps: Math.round(times.length / (wall / 1000)), p50: at(0.5), p99: at(0.99) }));
      await sleep(200);
    }
  }
  await Promise.all(mine.map((m) => m.close()));
} finally {
  faults.status = faults.progress = undefined;
  await sql.end();
}
