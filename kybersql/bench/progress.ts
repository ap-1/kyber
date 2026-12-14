// KYBER_TEST_PG names a throwaway database. Count foreground requests apart from the listener.
import assert from "node:assert/strict";
import { readFileSync, statSync } from "node:fs";
import { setTimeout as sleep } from "node:timers/promises";
import postgres from "../src/index.ts";

const url = process.env.KYBER_TEST_PG;
if (!url) throw new Error("Set KYBER_TEST_PG to a throwaway database");
// A private server with log_statement=all. postgres.js's debug hook sees only user statements.
const log = process.env.KYBER_PROGRESS_LOG;
const sql = postgres(url, { max: 10, onnotice: () => {} });
try {
  await sql`drop table if exists progress_src, progress_dst`;
  await sql`create table progress_src(id int primary key)`;
  await sql`create table progress_dst(id int)`;
  const watch = (id: number) => sql`select id from progress_src where id = ${id}`.watch();
  const live = await watch(0);
  for (const size of [1, 10_000]) {
    for (let i = 1; i < size; i += 100) await Promise.all(Array.from({ length: Math.min(100, size - i) }, (_, j) => watch(i + j)));
    const [state] = await sql`select kyber.server()::json as s`;
    assert.equal(state!.s.queries, size);
    for (const kind of ["sync", "immediate", "after 5 ms"]) {
      const times = [];
      const offset = log ? statSync(log).size : 0;
      for (let i = 0; i < 100; i++) {
        const [row] = await sql`insert into progress_dst values (1) returning pg_current_xact_id()::text as x`;
        if (kind === "after 5 ms") await sleep(5);
        const t = performance.now();
        if (kind === "sync") await live.sync();
        else await live.awaitTxId(row!.x);
        times.push(performance.now() - t);
      }
      times.sort((a, b) => a - b);
      const trips = log ? readFileSync(log).subarray(offset).toString().split("\n").filter((line) => /execute .*: .*?(pg_xact_status|kyber\.position|\$5::pg_lsn|select s\.status, n\.seq)/.test(line)).length : undefined;
      console.log({ size, kind, trips, p50: times[49], p99: times[98] });
    }
  }
} finally {
  await sql.end();
}
