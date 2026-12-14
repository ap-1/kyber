// What one write costs 100 live queries over the same row: bytes from the server to the watching
// clients, and the time from the commit to the first and the last handler. The queries are one
// statement with the same parameter (one shared subscription) or with 100 (100 subscriptions, one
// plan), on 1 client or 10. KYBER_TEST_PG names a throwaway database with kyber created.
import net from "node:net";
import { Postgres } from "../test/reference/index.ts";

const url = process.env.KYBER_TEST_PG;
if (!url) throw new Error("Set KYBER_TEST_PG to a throwaway database");
const writes = Number(process.env.WRITES ?? 20);
const target = new URL(url);

// The watching clients connect through this, which counts what the server sends them. Without noDelay, the last
// segment of a reply waits for the client's delayed acknowledgement of the one before, 40 ms on Linux.
let received = 0;
const proxy = net.createServer({ noDelay: true }, (client) => {
  const server = net.connect({ port: Number(target.port || 5432), host: target.hostname, noDelay: true });
  client.on("data", (d) => server.write(d));
  server.on("data", (d: Buffer) => {
    received += d.length;
    client.write(d);
  });
  const end = () => {
    client.destroy();
    server.destroy();
  };
  client.on("close", end).on("error", end);
  server.on("close", end).on("error", end);
});
await new Promise<void>((resolve) => proxy.listen(0, "127.0.0.1", resolve));
const proxied = new URL(url);
proxied.hostname = "127.0.0.1";
proxied.port = String((proxy.address() as net.AddressInfo).port);

const writer = new Postgres(url, { max: 1 });
await writer.query("drop table if exists bench_dedup");
await writer.query("create table bench_dedup (id int primary key, title text not null)");
await writer.query("insert into bench_dedup values (1, 'x')");

const pct = (xs: number[], p: number) => [...xs].sort((a, b) => a - b)[Math.min(xs.length - 1, Math.floor(xs.length * p))]!;
for (const clients of [1, 10]) {
  for (const distinct of [false, true]) {
    const pools = Array.from({ length: clients }, () => new Postgres(proxied.toString(), { max: 2 }));
    let seen = 0;
    let first = 0;
    let last = 0;
    let wake: (() => void) | undefined;
    const lives = await Promise.all(
      Array.from({ length: 100 }, (_, i) =>
        pools[i % clients]!.watch<{ title: string }>("select id, title from bench_dedup where id = 1 and $1::int >= 0", [distinct ? i : 0], {
          onValue() {
            const now = performance.now();
            if (++seen === 1) first = now;
            last = now;
            if (seen === 100) wake?.();
          },
        }),
      ),
    );
    const bytes: number[] = [];
    const firsts: number[] = [];
    const lasts: number[] = [];
    for (let w = 0; w < writes; w++) {
      await new Promise((r) => setTimeout(r, 50));
      seen = 0;
      const done = new Promise<void>((resolve) => (wake = resolve));
      const before = received;
      const t = performance.now();
      await writer.query("update bench_dedup set title = $1 where id = 1", [`w${w}-${clients}-${distinct}`]);
      await done;
      bytes.push(received - before);
      firsts.push(first - t);
      lasts.push(last - t);
    }
    console.log(JSON.stringify({ clients, params: distinct ? 100 : 1, bytesPerWrite: pct(bytes, 0.5), firstP50: pct(firsts, 0.5).toFixed(2), lastP50: pct(lasts, 0.5).toFixed(2), lastP95: pct(lasts, 0.95).toFixed(2) }));
    await Promise.all(lives.map((l) => l.close()));
    await Promise.all(pools.map((p) => p.end()));
  }
}
await writer.end();
proxy.close();
