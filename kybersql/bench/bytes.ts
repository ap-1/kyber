// What crosses the network for live queries: 1,000 updates that change no live result and 2 that
// do, read by one subscriber rerunning in the client (the stream kyber's plugin filters: only the
// commits that reached it) and inside the server (only the edits of each changed result).
// KYBER_BENCH_PG names a database with kyber created, and preloaded for the second.
import net from "node:net";
import postgres from "postgres";
import { Postgres } from "../src/index.ts";
import { single } from "../src/client.ts";
import { resolve } from "../src/options.ts";
import { Feed } from "../src/replication.ts";

const url = process.env.KYBER_BENCH_PG ?? "postgres://postgres@127.0.0.1:56410/postgres";
const sql = new Postgres(url, { max: 2 });
await sql.unsafe("drop table if exists bench_items");
await sql.unsafe("create table bench_items (id int primary key, owner int not null, title text not null)");
await sql.unsafe("create index on bench_items (owner)");
const width = Number(process.env.KYBER_BENCH_WIDTH ?? 40);
await sql.unsafe(`insert into bench_items select g, g % 100, repeat('x', ${width}) from generate_series(1, 10000) g`);
await sql.unsafe("analyze bench_items");

/** The stream kyber's plugin filters, as the driver's client mode reads it. */
async function measureClient(): Promise<{ bytes: number; commits: number }> {
  let commits = 0;
  const feed = new Feed((params) => single(resolve(url, {}), params), { commit: () => commits++, lost: () => {}, refused: () => {} });
  await feed.start();
  // One subscription: the rows of owner 7, captured as the driver captures them.
  await sql.transaction(async (tx) => {
    await tx.unsafe("select kyber.capture_begin()");
    await tx.unsafe("select id, title from bench_items where owner = 7");
    await tx.unsafe("select kyber.capture_end($1, '1')", [feed.slot]);
  });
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

/** kyber's worker: the client subscribes and reads its results through kyber.next(), as the driver's server mode does. */
async function measureServer(): Promise<{ bytes: number; deliveries: number }> {
  // The listener's connection counts what the server sends it.
  let received = 0;
  const counted = postgres(url, {
    max: 1,
    onnotice: false,
    socket: (o, host, port) => {
      const s = o.path ? net.connect(o.path) : net.connect(port, host);
      s.on("data", (d: Buffer) => (received += d.length));
      return new Promise((resolve, reject) => s.once("connect", () => resolve(s)).once("error", reject));
    },
  });
  const channel = String(Math.floor(Math.random() * 2 ** 48) + 1);
  const [sub] = await sql.unsafe<{ id: string; epoch: string }[]>("select id::text, epoch::text from kyber.subscribe($1, 'select id, title from bench_items where owner = 7')", [channel]);
  const { id, epoch } = sub!;
  let after = "0";
  let deliveries = 0;
  const read = async () => {
    const rows = await counted.unsafe("select seq::text, sub::text, body from kyber.next($1, $2, $3, $4)", [channel, after, "200", epoch]).values();
    for (const row of rows as string[][]) {
      after = row[0]!;
      if (row[1] === id) deliveries++;
    }
    return rows.length;
  };
  while (deliveries === 0) await read(); // the first result
  const start = received;
  deliveries = 0;
  for (let i = 0; i < 1000; i++) await sql.unsafe("update bench_items set title = $1 where id = $2", [`s${i}`.padEnd(width, "z"), 1 + ((i * 37) % 10000)].map(String) as never);
  await sql.unsafe("update bench_items set title = 'server' where id = 7");
  await sql.unsafe("update bench_items set title = 'server' where id = 107");
  // Until the results stop coming: a read that waits 200 ms and finds nothing.
  while ((await read()) > 0);
  await sql.unsafe("select kyber.unsubscribe($1)", [id]);
  const bytes = received - start;
  await counted.end();
  return { bytes, deliveries };
}

const client = await measureClient();
const server = (await sql.unsafe<{ s: string | null }[]>("select kyber.server() as s"))[0]!.s ? await measureServer() : undefined;
console.log(JSON.stringify({ updates: 1002, width, client, server }));
await sql.end();
