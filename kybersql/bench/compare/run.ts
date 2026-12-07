// One tool on one workload, on a fresh cluster: N subscribers, each to the rows of one owner (10
// rows each), then single-row updates at a fixed rate from a separate process.
//
//   node run.ts --tool kyber --subscribers 1000 --rate 100 --seconds 20 --bin "$(pg_config --bindir)" --port 56500
//
// Tools: none, poll (with --interval ms, 1000 by default), notify, kyber, electric.
// Prints one JSON line:
//   subscribeSeconds  until every subscriber has its first result
//   idle              CPU per second with subscribers and no writes (Postgres, the tool's container, this process)
//   load              the same while the writes run
//   latencyMs         from a write's COMMIT returning to its subscriber receiving that write or a later
//                     one to the same row, percentiles
//   undelivered       writes no subscriber received within the settle time
//   wrong             subscribers whose final result differs from a fresh run of the query
import { spawn } from "node:child_process";
import { dirname, join } from "node:path";
import { parseArgs } from "node:util";
import { fileURLToPath } from "node:url";
import postgres from "postgres";
import { containerCpu, now, sleep, startCluster, summarize } from "./lib.ts";
import { electric, hasura, supabase, zero, kyberTool, none, notify, poll, type Tool, type View } from "./tools.ts";

const { values: args } = parseArgs({
  options: {
    tool: { type: "string" },
    subscribers: { type: "string", default: "1000" },
    rate: { type: "string", default: "100" },
    seconds: { type: "string", default: "20" },
    idle: { type: "string", default: "10" },
    settle: { type: "string", default: "20" },
    interval: { type: "string", default: "1000" },
    seed: { type: "string", default: "1" },
    bin: { type: "string" },
    port: { type: "string", default: "56500" },
  },
});
const n = Number(args.subscribers);
const rate = Number(args.rate);
const seconds = Number(args.seconds);
const rowsPerOwner = 10;
const rows = n * rowsPerOwner;
const tools: Record<string, () => Tool> = {
  none,
  poll: () => poll(Number(args.interval)),
  notify,
  kyber: kyberTool,
  electric,
  hasura,
  supabase,
  zero,
};
const tool = tools[args.tool ?? ""]?.();
if (!tool || !args.bin) throw new Error(`usage: run.ts --tool ${Object.keys(tools).join("|")} --bin <postgres bin> [--port --subscribers --rate --seconds]`);

const cluster = startCluster(args.bin, Number(args.port), !!tool.preload);
try {
  const admin = postgres(cluster.url, { max: 1, onnotice: () => {} });
  await admin.unsafe(`
    create table items (id int primary key, owner int not null, title text not null, body text not null);
    create index on items (owner);
    insert into items select g, g % ${n}, 'item ' || g, repeat('x', 200) from generate_series(1, ${rows}) g;
    analyze items;
  `);
  await tool.prepare(cluster.url);

  // Receipts per row: [seq, receivedAt], in the order they arrived.
  const receipts = new Map<number, [number, number][]>();
  const onRow = (id: number, title: string) => {
    if (title[0] !== "w") return;
    let list = receipts.get(id);
    if (!list) receipts.set(id, (list = []));
    list.push([Number(title.slice(1)), now()]);
  };

  let t0 = now();
  const views: View[] = [];
  // In batches, as an app's subscribers arrive; all at once would measure only a connection storm.
  for (let owner = 0; owner < n; owner += 50) {
    views.push(...(await Promise.all(Array.from({ length: Math.min(50, n - owner) }, (_, i) => tool.subscribe(owner + i, onRow)))));
  }
  const subscribeSeconds = (now() - t0) / 1000;

  const containers = tool.containers();
  const sample = () => ({ at: now(), pg: cluster.cpu(), tool: containers.reduce((s, c) => s + containerCpu(c), 0), app: (process.cpuUsage().user + process.cpuUsage().system) / 1e6 });
  const rateOf = (a: ReturnType<typeof sample>, b: ReturnType<typeof sample>) => {
    const s = (b.at - a.at) / 1000;
    const r = (x: number) => Math.round((x / s) * 1000) / 1000;
    return { postgres: r(b.pg - a.pg), tool: r(b.tool - a.tool), app: r(b.app - a.app) };
  };

  await sleep(2000);
  const idle0 = sample();
  await sleep(Number(args.idle) * 1000);
  const idle1 = sample();

  const writer = spawn(process.execPath, [join(dirname(fileURLToPath(import.meta.url)), "writer.ts"), cluster.url, String(rows), String(rate), String(seconds), args.seed!], { stdio: ["ignore", "pipe", "inherit"] });
  let out = "";
  writer.stdout.on("data", (d) => (out += d));
  const load0 = sample();
  await new Promise((r) => writer.on("exit", r));
  const load1 = sample();
  const writes = JSON.parse(out) as [number, number, number][];

  // Settle: until every write is received, or the settle time runs out.
  const delivered = (seq: number, id: number) => receipts.get(id)?.some(([s]) => s >= seq) ?? false;
  t0 = now();
  while (tool.name !== "none" && now() - t0 < Number(args.settle) * 1000 && !writes.every(([seq, id]) => delivered(seq, id))) await sleep(200);

  const latencies: number[] = [];
  let undelivered = 0;
  for (const [seq, id, committed] of writes) {
    const hit = receipts.get(id)?.find(([s]) => s >= seq);
    if (hit) latencies.push(hit[1] - committed);
    else undelivered++;
  }

  // Every subscriber's result against a fresh run.
  let wrong = 0;
  const fresh = await admin.unsafe<{ id: number; owner: number; title: string }[]>("select id, owner, title from items");
  const expected = new Map<number, Map<number, string>>();
  for (const r of fresh) {
    if (!expected.has(r.owner)) expected.set(r.owner, new Map());
    expected.get(r.owner)!.set(r.id, r.title);
  }
  views.forEach((v, owner) => {
    const want = expected.get(owner)!;
    const got = v.rows;
    if (got.size !== want.size || [...want].some(([id, title]) => got.get(id) !== title)) wrong++;
  });

  console.log(
    JSON.stringify({
      tool: tool.name,
      subscribers: n,
      rate,
      seconds,
      writes: writes.length,
      subscribeSeconds: Math.round(subscribeSeconds * 100) / 100,
      cpuPerSecond: { idle: rateOf(idle0, idle1), load: rateOf(load0, load1) },
      ...(tool.name === "none" ? {} : { latencyMs: summarize(latencies), undelivered, wrong }),
    }),
  );
  // Teardown, after the result is out: a client that errors as its server goes away fails nothing.
  process.on("uncaughtException", (e) => console.error("during teardown:", e.message));
  for (const v of views) await v.close();
  await tool.close();
  await admin.end();
} finally {
  cluster.stop();
}
process.exit(0);
