// Run on a dedicated, preloaded database. The quiet case times a sync barrier;
// for one hit, time from the UPDATE's return to the changed query reflecting it.
// KYBER_BENCH_SHAPES picks shapes (cursor,window,watermark,feed, and those of matcher_board), KYBER_BENCH_COUNTS the live queries.
// feed: cursor pages of 50 spread over 300,000 rows, its miss a write past every page, as an append is.
// The board's share one project's index entries and differ in another condition of their WHERE, a policy's for `policy`:
// the miss is a write to a row of the same project that none of them returns.
import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { type LiveQuery } from "../src/index.ts";
import { Postgres } from "../test/reference/index.ts";

const url = process.env.KYBER_BENCH_PG;
if (!url) throw Error("Set KYBER_BENCH_PG to a throwaway database");
const sql = new Postgres(url, { max: 6 });
const state = async () => JSON.parse((await sql.query<{ s: string }>("select kyber.server() as s"))[0]!.s);
const writes = Number(process.env.KYBER_BENCH_WRITES ?? 200);
function cpu(pid: number) {
  // Its nanoseconds on a CPU, where `ps` and /proc/<pid>/stat count hundredths of a second.
  if (process.platform === "linux") return Number(readFileSync(`/proc/${pid}/schedstat`, "utf8").split(" ")[0]) / 1e9;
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
  await sql.query("drop table if exists matcher_board");
  await sql.query("create table matcher_board (id int primary key, project int not null, assignee int not null, status text not null, done boolean not null default false, at int not null, n int not null default 0)");
  await sql.query("create index on matcher_board (project)");
  await sql.query("create index on matcher_board (project, at, id)");
  await sql.query("insert into matcher_board select g, 1 + g % 10, g / 10, (array['open', 'doing'])[1 + g / 10 % 2], false, g / 10 from generate_series(10, 120009) g");
  await sql.query("insert into matcher_board values (1, 1, -1, 'open', false, -1)");
  await sql.query("drop role if exists matcher_reader");
  await sql.query("create role matcher_reader");
  await sql.query("grant select on matcher_board to matcher_reader");
  await sql.query("alter table matcher_board enable row level security");
  await sql.query("create policy mine on matcher_board to matcher_reader using (assignee = (select current_setting('app.user')::int))");
  await sql.query("vacuum analyze matcher_board");
  const shapes = (process.env.KYBER_BENCH_SHAPES ?? "cursor,window,watermark,feed,assignee,list,flag,keyset,windows,lists,policy").split(",");
  for (const [shape, query, hit, miss] of ([
    ["cursor", "select id,n from matcher_items where id > $1 order by id limit 50", 5000, 1],
    ["window", "select id,n from matcher_items where d >= date '2000-01-01' + $1::int and d < date '2000-01-01' + $2::int", 5000, 1],
    ["watermark", "select id,n,$1::int as tag from matcher_items order by id limit $2", 2, 5000],
    ["feed", "select id,n from matcher_feed where id > $1 order by id limit 50", 25, 299999],
    ["assignee", "select id,n from matcher_board where project = 1 and assignee = $1 order by id", 10, 1],
    ["list", "select id,n from matcher_board where project = 1 and status in ('open', 'doing') and assignee = $1 order by id", 10, 1],
    ["flag", "select id,n from matcher_board where project = 1 and not done and assignee = $1 order by id", 10, 1],
    ["keyset", "select id,n from matcher_board where project = 1 and (at, id) > ($1, 0) order by at, id limit 1", 10, 1],
    ["windows", "select id,n from matcher_board where project = 1 and at >= $1 and at < $2 order by id", 10, 1],
    ["lists", "select id,n from matcher_board where project = 1 and at in ($1, $2) order by id", 10, 1],
    ["policy", "select id,n from matcher_board where project = 1 order by id", 10, 1],
  ] as const).filter(([shape]) => shapes.includes(shape))) {
    const lives: LiveQuery<{ id: number; n: number }>[] = [];
    for (const count of (process.env.KYBER_BENCH_COUNTS ?? "100,1000,10000,100000").split(",").map(Number)) {
      while (lives.length < count) {
        const base = lives.length;
        lives.push(...await Promise.all(Array.from({ length: Math.min(100, count - base) }, (_, j) => {
          const i = base + j;
          const params = { cursor: [4999 + i], window: [5000 + i, 5001 + i], watermark: [i, i ? 1 : 2], feed: [2 * i], assignee: [1 + i], list: [1 + i], flag: [1 + i], keyset: [i], windows: [1 + i, 2 + i], lists: [1 + i, 1_000_000 + i], policy: [] }[shape];
          return (shape === "policy" ? sql.as({ role: "matcher_reader", settings: { "app.user": String(1 + i) } }) : sql).watch<{ id: number; n: number }>(query, params);
        })));
      }
      await lives[0]!.sync();
      for (const id of [miss, hit]) {
        const start = await state();
        const used = cpu(start.worker);
        const ms = [];
        const table = shape === "feed" ? "matcher_feed" : query.includes("matcher_board") ? "matcher_board" : "matcher_items";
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
  await sql.query("drop table matcher_board");
  await sql.query("drop role matcher_reader");
} finally {
  await sql.end();
}
