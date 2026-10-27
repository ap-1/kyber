// What crosses the network for live queries: 1,000 updates that change no live result and 2 that
// do, read by one subscriber over pgoutput (every change to a published table) and over pgkyber
// (only the commits that reached it). KYBER_BENCH_PG names a database with pgkyber created.
import { kyberpg } from "../src/index.ts";
import { resolve } from "../src/options.ts";
import { Feed } from "../src/replication.ts";

const url = process.env.KYBER_BENCH_PG ?? "postgres://postgres@127.0.0.1:56410/postgres";
const sql = kyberpg(url, { max: 2 });
await sql.unsafe("drop table if exists bench_items");
await sql.unsafe("create table bench_items (id int primary key, owner int not null, title text not null)");
await sql.unsafe("create index on bench_items (owner)");
const width = Number(process.env.KYBER_BENCH_WIDTH ?? 40);
await sql.unsafe(`insert into bench_items select g, g % 100, repeat('x', ${width}) from generate_series(1, 10000) g`);
await sql.unsafe("analyze bench_items");
await sql.unsafe("drop publication if exists bench").catch(() => {});
await sql.unsafe("create publication bench for table bench_items");

async function measure(plugin: "pgoutput" | "pgkyber"): Promise<{ bytes: number; commits: number }> {
  let commits = 0;
  const feed = new Feed(plugin, resolve(url, {}), "bench", { commit: () => commits++, lost: () => {}, refused: () => {} });
  await feed.start();
  if (plugin === "pgkyber") {
    // One subscription: the rows of owner 7, captured as the driver captures them.
    await sql.transaction(async (tx) => {
      await tx.unsafe("select kyber.capture_begin()");
      await tx.unsafe("select id, title from bench_items where owner = 7");
      await tx.unsafe("select kyber.capture_end($1, '1')", [feed.slot]);
    });
  }
  const start = feed.bytes;
  for (let i = 0; i < 1000; i++) await sql.unsafe("update bench_items set title = $1 where id = $2", [`t${i}`.padEnd(width, "y"), 1 + ((i * 37) % 10000)].map(String) as never);
  // owner 7's rows are ids ≡ 7 (mod 100); the loop above touched some by chance, so these two are on purpose.
  await sql.unsafe("update bench_items set title = 'hit' where id = 7");
  await sql.unsafe("update bench_items set title = 'hit' where id = 107");
  const lsn = (await sql.unsafe<{ l: string }[]>("select pg_current_wal_insert_lsn()::text as l"))[0]!.l;
  const [hi, lo] = lsn.split("/");
  const target = (BigInt(`0x${hi}`) << 32n) | BigInt(`0x${lo}`);
  while (feed.position < target) await new Promise((r) => setTimeout(r, 20));
  const bytes = feed.bytes - start;
  await feed.stop();
  return { bytes, commits };
}

const pgoutput = await measure("pgoutput");
const pgkyber = await measure("pgkyber");
console.log(JSON.stringify({ updates: 1002, width, pgoutput, pgkyber }));
await sql.unsafe("drop publication bench");
await sql.end();
