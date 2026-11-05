// Live queries inside the server under sustained writes: two clients each holding the same 1,000 live
// queries (so each query is shared), eight writers for SOAK_SECONDS, a probe timing commit-to-reflected
// every 250 ms, the worker's memory and the outbox's size every 10 s; then every live result is
// checked against a fresh run of its query.
import { execFileSync } from "node:child_process";
// KYBERSQL names the client's entry point, the shared checkout's by default.
const { Postgres } = (await import(process.env.KYBERSQL ?? "../../../kybersql/src/index.ts")) as typeof import("../../../kybersql/src/index.ts");

const url = process.env.SOAK_PG ?? "postgres://postgres@127.0.0.1:56410/postgres";
const seconds = Number(process.env.SOAK_SECONDS ?? 120);
const owners = 1000;
const admin = new Postgres(url, { max: 4 });
await admin.unsafe("drop table if exists soak_items");
await admin.unsafe("create table soak_items (id int primary key, owner int not null, title text not null, n int not null default 0)");
await admin.unsafe("create index on soak_items (owner)");
await admin.unsafe(`insert into soak_items select g, g % ${owners}, 't' || g, 0 from generate_series(1, ${owners * 20}) g`);
await admin.unsafe("analyze soak_items");
const text = "select id, title, n from soak_items where owner = $1 order by id";
const clients = [new Postgres(url, { max: 4, live: { mode: "server" } }), new Postgres(url, { max: 4, live: { mode: "server" } })];
const lives = await Promise.all(clients.map((c) => Promise.all(Array.from({ length: owners }, (_, o) => c.unsafe<{ id: number; title: string; n: number }[]>(text, [o]).watch({ key: (r) => r.id })))));
let t = performance.now();
await Promise.all(lives.flat().map((l) => l.sync({ timeout: 120_000 })));
console.log(`subscribed ${owners * 2} live queries in ${Math.round(performance.now() - t)} ms`);
const server = async () => JSON.parse(((await admin.unsafe<{ s: string }[]>("select kyber.server() as s")) as [{ s: string }])[0].s);
const worker = (await server()).worker as number;
console.log(`worker: ${JSON.stringify(await server())}`);

let stop = false;
let writes = 0;
let seed = 7;
const rand = (k: number) => ((seed = (seed * 1103515245 + 12345) % 2 ** 31), seed % k);
const writer = async () => {
  const w = new Postgres(url, { max: 1 });
  while (!stop) {
    const id = 1 + rand(owners * 22);
    switch (rand(4)) {
      case 0:
        await w.unsafe("insert into soak_items values ($1, $2, 'new', 0) on conflict (id) do update set n = soak_items.n + 1", [id, rand(owners)]);
        break;
      case 1:
        await w.unsafe("update soak_items set owner = $2 where id = $1", [id, rand(owners)]);
        break;
      case 2:
        await w.unsafe("update soak_items set n = n + 1, title = title || '.' where id = $1", [id]);
        break;
      default:
        await w.unsafe("delete from soak_items where id = $1", [id]);
    }
    writes++;
  }
  await w.end();
};
const lags: number[] = [];
const probe = async () => {
  const p = new Postgres(url, { max: 1 });
  while (!stop) {
    const o = rand(owners);
    const t0 = performance.now();
    const [{ x }] = (await p.unsafe<{ x: string }[]>("update soak_items set n = n + 1 where id = (select min(id) from soak_items where owner = $1) returning pg_current_xact_id()::text as x", [o])) as [{ x: string }];
    if (x) {
      await lives[0]![o]!.awaitTxId(x, { timeout: 60_000 });
      lags.push(performance.now() - t0);
    }
    await new Promise((r) => setTimeout(r, 250));
  }
  await p.end();
};
const monitor = async () => {
  while (!stop) {
    await new Promise((r) => setTimeout(r, 10_000));
    const rss = Number(execFileSync("ps", ["-o", "rss=", "-p", String(worker)]).toString().trim());
    const [{ n }] = (await admin.unsafe<{ n: number }[]>("select count(*)::int4 as n from kyber.outbox")) as [{ n: number }];
    console.log(`t=${Math.round((performance.now() - t) / 1000)}s writes=${writes} worker_rss=${Math.round(rss / 1024)}MB outbox=${n}`);
    if (process.env.SOAK_CONTEXTS) await admin.unsafe(`select pg_log_backend_memory_contexts(${worker})`);
  }
};
t = performance.now();
const running = [...Array.from({ length: 8 }, writer), probe(), monitor()];
await new Promise((r) => setTimeout(r, seconds * 1000));
stop = true;
await Promise.all(running);
const elapsed = (performance.now() - t) / 1000;
lags.sort((a, b) => a - b);
const pct = (q: number) => Math.round(lags[Math.min(lags.length - 1, Math.floor(lags.length * q))]! * 10) / 10;
console.log(`writes: ${writes} in ${Math.round(elapsed)} s (${Math.round(writes / elapsed)}/s); commit to reflected: p50 ${pct(0.5)} ms, p99 ${pct(0.99)} ms, max ${pct(1)} ms over ${lags.length} probes`);

// Every live result must equal a fresh run of its query.
t = performance.now();
await Promise.all(lives.flat().map((l) => l.sync({ timeout: 120_000 })));
console.log(`all caught up in ${Math.round(performance.now() - t)} ms`);
let mismatches = 0;
for (let o = 0; o < owners; o++) {
  const fresh = JSON.stringify(await admin.unsafe(text, [o]));
  for (const c of [0, 1]) if (JSON.stringify(lives[c]![o]!.data) !== fresh) mismatches++;
}
console.log(`mismatches: ${mismatches} of ${owners * 2} live results; repairs: ${lives.flat().reduce((n, l) => n + ((l as { repairs?: number }).repairs ?? 0), 0)}; worker: ${JSON.stringify(await server())}`);
await Promise.all(lives.flat().map((l) => l.close()));
await Promise.all(clients.map((c) => c.end()));
await admin.unsafe("drop table soak_items");
await admin.end();
