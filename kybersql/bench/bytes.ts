// What crosses the network for live queries: 1,000 updates that change no live result and 2 that
// do, read by one subscriber: only the edits of each changed result reach it. KYBER_BENCH_PG names
// a database with kyber created and preloaded.
import net from "node:net";
import postgres from "postgres";
import { Postgres } from "../test/reference/index.ts";

const url = process.env.KYBER_BENCH_PG ?? "postgres://postgres@127.0.0.1:56410/postgres";
const sql = new Postgres(url, { max: 2 });
await sql.query("drop table if exists bench_items");
await sql.query("create table bench_items (id int primary key, owner int not null, title text not null)");
await sql.query("create index on bench_items (owner)");
const width = Number(process.env.KYBER_BENCH_WIDTH ?? 40);
await sql.query(`insert into bench_items select g, g % 100, repeat('x', ${width}) from generate_series(1, 10000) g`);
await sql.query("analyze bench_items");

/** The client subscribes and reads its results through kyber.next(), as the driver does. */
async function measure(): Promise<{ bytes: number; deliveries: number }> {
  // The listener's connection counts what the server sends it.
  let received = 0;
  const counted = postgres(url, {
    max: 1,
    onnotice: false,
    socket: (o, host, port) => {
      const s = o.path ? net.connect(o.path) : net.connect(port, host);
      s.on("data", (d: Buffer) => (received += d.length));
      return new Promise((resolve, reject) => s.once("connect", () => resolve(s as never)).once("error", reject));
    },
  });
  const channel = String(Math.floor(Math.random() * 2 ** 48) + 1);
  const [sub] = await sql.query<{ id: string; epoch: string }>("select id::text, epoch::text from kyber.subscribe($1, 'select id, title from bench_items where owner = 7')", [channel]);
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
  for (let i = 0; i < 1000; i++) await sql.query("update bench_items set title = $1 where id = $2", [`s${i}`.padEnd(width, "z"), 1 + ((i * 37) % 10000)].map(String) as never);
  await sql.query("update bench_items set title = 'server' where id = 7");
  await sql.query("update bench_items set title = 'server' where id = 107");
  // Until the results stop coming: a read that waits 200 ms and finds nothing.
  while ((await read()) > 0);
  await sql.query("select kyber.unsubscribe($1)", [id]);
  const bytes = received - start;
  await counted.end();
  return { bytes, deliveries };
}

console.log(JSON.stringify({ updates: 1002, width, ...(await measure()) }));
await sql.end();
