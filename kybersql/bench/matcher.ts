// Run on a dedicated, preloaded database. The quiet case times a sync barrier;
// for one hit, time from the UPDATE's return to the changed query reflecting it.
// KYBER_BENCH_SHAPES picks shapes (cursor,window,watermark,feed), KYBER_BENCH_COUNTS the live queries.
// feed: cursor pages of 50 spread over 300,000 rows, its miss a write past every page, as an append is.
import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { type LiveQuery } from "../src/index.ts";
import { Postgres } from "../test/reference/index.ts";

const url = process.env.KYBER_BENCH_PG;
if (!url) throw Error("Set KYBER_BENCH_PG to a throwaway database");
const sql = new Postgres(url, { max: 6 });
const state = async () => JSON.parse((await sql.query<{ s: string }>("select kyber.server() as s"))[0]!.s);
const writes = Number(process.env.KYBER_BENCH_WRITES ?? 200);
const ticks = process.platform === "linux" ? Number(execFileSync("getconf", ["CLK_TCK"])) : 0;
function cpu(pid: number) {
  if (ticks) {
    const fields = readFileSync(`/proc/${pid}/stat`, "utf8").split(") ")[1]!.split(" ");
    return (Number(fields[11]) + Number(fields[12])) / ticks;
  }
  const [s, m, h] = execFileSync("ps", ["-o", "time=", "-p", String(pid)]).toString().trim().split(":").reverse().map(Number);
  return s! + m! * 60 + (h ?? 0) * 3600;
}
try {
  await sql.query("drop table if exists matcher_items");
  await sql.query("create table matcher_items (id int primary key, d date not null, n int not null default 0)");
  await sql.query("create index on matcher_items (d)");
  await sql.query("insert into matcher_items select g, date '2000-01-01' + g from generate_series(1, 5000) g");
  await sql.query("analyze matcher_items");
  await sql.query("drop table if exists matcher_feed");
  await sql.query("create table matcher_feed (id int primary key, n int not null default 0)");
  await sql.query("insert into matcher_feed select g from generate_series(1, 300000) g");
  await sql.query("analyze matcher_feed");
  const shapes = (process.env.KYBER_BENCH_SHAPES ?? "cursor,window,watermark,feed").split(",");
  for (const [shape, query, hit, miss] of ([
    ["cursor", "select id,n from matcher_items where id > $1 order by id limit 50", 5000, 1],
    ["window", "select id,n from matcher_items where d >= date '2000-01-01' + $1::int and d < date '2000-01-01' + $2::int", 5000, 1],
    ["watermark", "select id,n,$1::int as tag from matcher_items order by id limit $2", 2, 5000],
    ["feed", "select id,n from matcher_feed where id > $1 order by id limit 50", 25, 299999],
  ] as const).filter(([shape]) => shapes.includes(shape))) {
    const lives: LiveQuery<{ id: number; n: number }>[] = [];
    for (const count of (process.env.KYBER_BENCH_COUNTS ?? "100,1000,10000,100000").split(",").map(Number)) {
      while (lives.length < count) {
        const base = lives.length;
        lives.push(...await Promise.all(Array.from({ length: Math.min(100, count - base) }, (_, j) => {
          const i = base + j;
          return sql.watch<{ id: number; n: number }>(query, shape === "cursor" ? [4999 + i] : shape === "window" ? [5000 + i, 5001 + i] : shape === "feed" ? [2 * i] : [i, i ? 1 : 2]);
        })));
      }
      await lives[0]!.sync();
      for (const id of [miss, hit]) {
        const start = await state();
        const used = cpu(start.worker);
        const ms = [];
        const table = shape === "feed" ? "matcher_feed" : "matcher_items";
        for (let i = 0; i < writes; i++) {
          const [row] = await sql.query<{ xid: string; n: number }>(`update ${table} set n=n+1 where id=$1 returning pg_current_xact_id()::text xid,n`, [id]);
          const t = performance.now();
          if (id === hit) await lives[0]!.awaitTxId(row!.xid);
          else await lives[0]!.sync();
          ms.push(performance.now() - t);
          if (id === hit && !lives[0]!.data.some(r => r.id === hit && r.n === row!.n)) throw Error("missing write");
        }
        ms.sort((a, b) => a - b);
        console.log(JSON.stringify({ shape, count, hits: Number(id === hit), cpuUs: (cpu(start.worker) - used) * 1e6 / writes,
          checks: ((await state()).checks - start.checks) / writes, p50: ms[Math.floor(writes / 2)], p99: ms[Math.floor(writes * .99)] }));
      }
    }
    while (lives.length) await Promise.all(lives.splice(-100).map(l => l.close()));
  }
  await sql.query("drop table matcher_items");
  await sql.query("drop table matcher_feed");
} finally {
  await sql.end();
}
