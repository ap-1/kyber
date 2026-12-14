// What a live query costs the worker, by the rows in its result and how they are read: bytes per live query from the worker's memory contexts, on and off the delta path.
// On the path, `changed` is the same once the path has taken a change to each query, which indexes the rows it holds,
// and `deltas` how many of the queries the last change's took.
// Run on a throwaway, preloaded server: each sample makes a database of its own, so that its worker is new and no block another sample left behind pays for its read sets.
//
//   KYBER_BENCH_PG=<url> node bench/key-memory.ts [shapes] [rows]
//
// shapes, comma-separated (all by default):
//   owner   `where owner = $1`: each query's own rows, in the index by key
//   range   `where id > $1 … limit n`: each query's own rows, on the scan list (in the range index, where there is one)
//   shared  `where owner = 1 and id > $1`, $1 below every id: every query the same rows, in the index by key
//   rls     `where owner = 1` as identities under row-level security that all see the same rows: one plan, a query each
import { setTimeout as sleep } from "node:timers/promises";
import { type LiveQuery } from "../src/index.ts";
import { Postgres } from "../test/reference/index.ts";
import { dropWithWorker } from "../test/helpers.ts";

const url = process.env.KYBER_BENCH_PG;
if (!url) throw Error("Set KYBER_BENCH_PG to a throwaway server's database");
const shapes = (process.argv[2] ?? "owner,range,shared,rls").split(",");
const sizes = (process.argv[3] ?? "1,20,100,10000").split(",").map(Number);
const admin = new Postgres(url, { max: 1 });
const name = "kyber_bench_keys";
type Row = { id: number; pad: string };
try {
  for (const rows of sizes)
    for (const shape of shapes)
      for (const delta of ["off", "on"]) {
        const count = rows >= 10000 ? 24 : 500;
        await dropWithWorker(admin, name);
        await admin.query(`create database ${name} template template0`);
        await admin.query(`alter database ${name} set kyber.delta_path = ${delta}`);
        const sql = new Postgres(Object.assign(new URL(url), { pathname: "/" + name }).href, { max: 4 });
        // The walk of every context comes once a second.
        const memory = async () => {
          await sleep(1300);
          return JSON.parse((await sql.query<{ s: string }>("select kyber.server() as s"))[0]!.s).memory as number;
        };
        try {
          await sql.query("create extension kyber");
          await sql.query("create table d (id int primary key, owner int not null, pad text not null)");
          await sql.query("create index on d (owner, id)");
          await sql.query(`insert into d select g, (g - 1) / ${rows}, repeat('x', 90) from generate_series(1, ${rows * (count + 1)}) g`);
          if (shape === "rls") {
            await sql.query("do $$ begin if not exists (select from pg_roles where rolname = 'kyber_bench_reader') then create role kyber_bench_reader nologin; end if; end $$");
            await sql.query("create table member (uid int primary key, owner int not null)");
            await sql.query(`insert into member select u, 1 from generate_series(0, ${count}) u`);
            await sql.query("alter table d enable row level security");
            await sql.query("create policy mine on d using (owner in (select owner from member where uid = current_setting('app.uid')::int))");
            await sql.query("grant select on d, member to kyber_bench_reader");
          }
          await sql.query("analyze");
          const start = (i: number): Promise<LiveQuery<Row>> => {
            switch (shape) {
              case "owner": return sql.watch<Row>("select id, pad from d where owner = $1 order by id", [i]);
              case "range": return sql.watch<Row>(`select id, pad from d where id > $1 order by id limit ${rows}`, [i * rows]);
              case "shared": return sql.watch<Row>("select id, pad from d where owner = 1 and id > $1 order by id", [-i]);
              case "rls": return sql.as({ role: "kyber_bench_reader", settings: { "app.uid": String(i) } }).watch<Row>("select id, pad from d where owner = 1 order by id", []);
            }
            throw Error(`no shape ${shape}`);
          };
          const warm = await start(0);
          const base = await memory();
          const lives: LiveQuery<Row>[] = [];
          for (let i = 1; i <= count; i++) {
            const live = await start(i);
            if (live.data.length !== rows) throw Error(`${shape}: ${live.data.length} rows, not ${rows}`);
            lives.push(live);
          }
          const bytes = Math.round(((await memory()) - base) / count);
          let changed: number | undefined;
          let deltas: number | undefined;
          if (delta === "on") {
            const server = async () => JSON.parse((await sql.query<{ s: string }>("select kyber.server() as s"))[0]!.s);
            // The first row of each query's own rows, past the warm query's, or of the rows every query shares: again until
            // the path takes every query's change, since a classification's first changes (kyber.delta_probation) also run.
            for (let round = 0; round < 8 && deltas !== count; round++) {
              const before = (await server()).deltas as number;
              await sql.query(`update d set pad = repeat('${"yz"[round % 2]}', 90) where (id - 1) % ${rows} = 0 and id > ${rows}`);
              await Promise.all([warm, ...lives].map((l) => l.sync()));
              deltas = (await server()).deltas - before;
            }
            changed = Math.round(((await memory()) - base) / count);
          }
          console.log(JSON.stringify({ shape, rows, delta, count, bytes, changed, deltas }));
          await Promise.all([warm, ...lives].map((l) => l.close()));
        } finally {
          await sql.end();
          await dropWithWorker(admin, name);
        }
      }
} finally {
  await admin.end();
}
