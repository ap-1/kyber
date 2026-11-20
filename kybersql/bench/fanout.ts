// One chat room's last 20 messages, watched by many subscribers in one process, then inserts into
// the room one at a time, each timed from its commit's acknowledgement until the first and the last
// subscriber saw it. KYBER_BENCH_PG names a database with kyber created and preloaded;
// KYBER_BENCH_MODE is how the subscribers watch:
//
//   watch    a watch() per subscriber, as one per socket, each with a key function of its own (default)
//   own      the same, each with share: false, a Kyber subscription of its own
//   fanout   one watch(), its events sent on in the process to each subscriber, serialized once
//
// KYBER_BENCH_N the subscribers (10,000), KYBER_BENCH_CLIENTS the clients they are spread over (1),
// KYBER_BENCH_WRITES the inserts (100). Prints the worker's CPU and this process's per insert.
import { execFileSync } from "node:child_process";
import { Postgres } from "../src/index.ts";

const url = process.env.KYBER_BENCH_PG ?? "postgres://postgres@127.0.0.1:56410/postgres";
const mode = process.env.KYBER_BENCH_MODE ?? "watch";
const n = Number(process.env.KYBER_BENCH_N ?? 10_000);
const k = Number(process.env.KYBER_BENCH_CLIENTS ?? 1);
const writes = Number(process.env.KYBER_BENCH_WRITES ?? 100);
if (!["watch", "own", "fanout"].includes(mode)) throw new Error(`KYBER_BENCH_MODE is watch, own or fanout, not ${mode}`);

const admin = new Postgres(url, { max: 2 });
const server = async () => JSON.parse(((await admin.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s);
/** CPU seconds a process has used, from ps. */
const cpu = (pid: number) => {
  const [m, s] = execFileSync("ps", ["-o", "time=", "-p", String(pid)]).toString().trim().split(":");
  return Number(m) * 60 + Number(s);
};

await admin.query("drop table if exists fanout_chat");
await admin.query("create table fanout_chat (id serial primary key, room int not null, body text not null)");
await admin.query("create index on fanout_chat (room, id)");
await admin.query("insert into fanout_chat (room, body) select 1 + g % 10, 'hello ' || g from generate_series(1, 500) g");
await admin.query("analyze fanout_chat");

const clients = Array.from({ length: mode === "fanout" ? 1 : k }, () => new Postgres(url, { max: 4 }));
const text = "select id, body from fanout_chat where room = $1 order by id desc limit 20";
type Message = { id: number; body: string };

let marker = "";
let seen = 0;
let firstAt = 0;
let lastAt = 0;
let all: (() => void) | undefined;
const sinks: string[] = new Array(n);
const hit = () => {
  const now = performance.now();
  if (seen === 0) firstAt = now;
  if (++seen === n) {
    lastAt = now;
    all?.();
  }
};

let started = performance.now();
const lives =
  mode === "fanout"
    ? [
        await clients[0]!.watch<Message>(text, [1], {
          key: (r) => r.id,
          onAdded: (e) => {
            if (e.row.body !== marker) return;
            // Serialized once, the same text for every socket.
            const message = JSON.stringify({ kind: e.kind, row: e.row, at: e.newIndex });
            for (let i = 0; i < n; i++) {
              sinks[i] = message;
              hit();
            }
          },
        }),
      ]
    : await Promise.all(
        Array.from({ length: n }, (_, i) =>
          clients[Math.floor((i * clients.length) / n)]!.watch<Message>(text, [1], {
            key: (r) => r.id,
            onAdded: (e) => {
              if (e.row.body === marker) hit();
            },
            ...(mode === "own" ? { share: false } : {}),
          }),
        ),
      );
const subscribeMs = performance.now() - started;

const worker = (await server()).worker as number;
const w0 = cpu(worker);
const s0 = await server();
const p0 = process.cpuUsage();
const first: number[] = [];
const last: number[] = [];
started = performance.now();
for (let i = 0; i < writes; i++) {
  seen = 0;
  const done = new Promise<void>((r) => (all = r));
  marker = `move ${i}`;
  await admin.query("insert into fanout_chat (room, body) values (1, $1)", [marker]);
  const ack = performance.now();
  await Promise.race([done, new Promise((r) => setTimeout(r, 60_000).unref())]);
  if (seen < n) throw new Error(`insert ${i}: ${seen} of ${n} subscribers saw it`);
  // A subscriber can see an insert before its acknowledgement arrives.
  first.push(Math.max(0, firstAt - ack));
  last.push(Math.max(0, lastAt - ack));
  await new Promise((r) => setTimeout(r, 20));
}
const wall = performance.now() - started;
const p1 = process.cpuUsage(p0);
const s1 = await server();
const pct = (a: number[], p: number) => Math.round([...a].sort((x, y) => x - y)[Math.min(a.length - 1, Math.floor(a.length * p))]! * 100) / 100;
console.log(
  JSON.stringify({
    mode,
    subscribers: n,
    clients: clients.length,
    subscriptions: s1.subscriptions,
    subscribeSeconds: Math.round(subscribeMs / 10) / 100,
    firstMs: { p50: pct(first, 0.5), p90: pct(first, 0.9), max: pct(first, 1) },
    lastMs: { p50: pct(last, 0.5), p90: pct(last, 0.9), max: pct(last, 1) },
    workerCpuMsPerInsert: Math.round(((cpu(worker) - w0) / writes) * 1e5) / 100,
    driverCpuMsPerInsert: Math.round(((p1.user + p1.system) / 1000 / writes) * 100) / 100,
    rerunsPerInsert: (s1.reruns - s0.reruns) / writes,
    wallSeconds: Math.round(wall / 100) / 10,
  }),
);
await Promise.all(lives.map((l) => l.close()));
await Promise.all(clients.map((c) => c.end()));
await admin.query("drop table fanout_chat");
await admin.end();
