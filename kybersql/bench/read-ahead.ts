// One counter written at a steady rate and watched by another client, both over a network path of a fixed round trip,
// with the listener reading ahead (kyber.read_ahead on) and one read at a time (off). A proxy in this process holds every
// chunk KYBER_BENCH_ONE_WAY ms (45) in each direction, in order. KYBER_BENCH_PG names a database with kyber created and
// preloaded; KYBER_BENCH_RATES the commits a second (10,30,60,120), KYBER_BENCH_SECONDS each run's length (20). Prints,
// per rate and mode, the versions the listener saw, the time from each write's acknowledgement and from its sending to
// the listener seeing it, the listener connection's statements a second, and its server process's CPU. Then, at
// KYBER_BENCH_START_RATES (5,60), how long a client's first live query over a column of an enum takes to start while the
// counter streams to it: its type is looked up on the listener's connection, behind whatever reads wait there.
import { execFileSync } from "node:child_process";
import { existsSync, readFileSync } from "node:fs";
import net from "node:net";
import postgres from "../src/index.ts";

const url = process.env.KYBER_BENCH_PG ?? "postgres://postgres@127.0.0.1:56410/postgres";
const oneWay = Number(process.env.KYBER_BENCH_ONE_WAY ?? 45);
const rates = (process.env.KYBER_BENCH_RATES ?? "10,30,60,120").split(",").map(Number);
const seconds = Number(process.env.KYBER_BENCH_SECONDS ?? 20);
const startRates = (process.env.KYBER_BENCH_START_RATES ?? "5,60").split(",").map(Number);
const sleep = (ms: number) => new Promise((r) => setTimeout(r, Math.max(0, ms)));

/** CPU seconds a process has used: /proc where there is one, else ps (macOS: m:ss.cc). */
const cpu = (pid: number): number => {
  if (existsSync(`/proc/${pid}/stat`)) {
    const fields = readFileSync(`/proc/${pid}/stat`, "utf8").split(") ")[1]!.split(" ");
    return (Number(fields[11]) + Number(fields[12])) / 100;
  }
  return execFileSync("ps", ["-o", "time=", "-p", String(pid)]).toString().trim().split(":").reduce((t, part) => t * 60 + Number(part), 0);
};

/** Each of the watching client's connections' statements: a Sync or a simple Query is one. */
const statements = new Map<net.Socket, number>();
/** A path of the round trip to the server, counting each connection's statements where `counted`. */
const path = async (counted: boolean): Promise<string> => {
  const proxy = net.createServer({ noDelay: true }, (client) => {
    const target = new URL(url);
    const upstream = net.connect({ port: Number(target.port), host: target.hostname, noDelay: true });
    if (counted) statements.set(client, 0);
    let buffered = Buffer.alloc(0);
    let opening = true;
    const count = (chunk: Buffer) => {
      buffered = Buffer.concat([buffered, chunk]);
      for (;;) {
        if (opening) {
          if (buffered.length < 8 || buffered.length < buffered.readInt32BE(0)) return;
          opening = [80877103, 80877104].includes(buffered.readInt32BE(4));
          buffered = buffered.subarray(buffered.readInt32BE(0));
          continue;
        }
        if (buffered.length < 5 || buffered.length < 1 + buffered.readInt32BE(1)) return;
        if (buffered[0] === 0x53 || buffered[0] === 0x51) statements.set(client, statements.get(client)! + 1);
        buffered = buffered.subarray(1 + buffered.readInt32BE(1));
      }
    };
    client.on("data", (chunk: Buffer) => {
      if (counted) count(chunk);
      setTimeout(() => upstream.write(chunk), oneWay);
    });
    upstream.on("data", (chunk: Buffer) => void setTimeout(() => client.write(chunk), oneWay));
    const end = () => {
      statements.delete(client);
      client.destroy();
      upstream.destroy();
    };
    client.on("close", end).on("error", end);
    upstream.on("close", end).on("error", end);
  });
  await new Promise<void>((r) => proxy.listen(0, "127.0.0.1", r));
  proxy.unref();
  return Object.assign(new URL(url), { hostname: "127.0.0.1", port: String((proxy.address() as net.AddressInfo).port) }).href;
};
const [writing, watching] = [await path(false), await path(true)];

const admin = postgres(url, { max: 1, onnotice: () => {} });
await admin`drop table if exists read_ahead_ticks`;
await admin`create table read_ahead_ticks (id int primary key, v int not null)`;
await admin`insert into read_ahead_ticks values (1, 0)`;
await admin`drop table if exists read_ahead_moods`;
await admin`drop type if exists read_ahead_mood`;
await admin`create type read_ahead_mood as enum ('calm', 'busy')`;
await admin`create table read_ahead_moods (id int primary key, mood read_ahead_mood not null)`;
await admin`insert into read_ahead_moods values (1, 'calm')`;

const pct = (xs: number[], p: number) => {
  const s = [...xs].sort((a, b) => a - b);
  return s.length ? s[Math.min(s.length - 1, Math.floor((p / 100) * s.length))]! : NaN;
};

async function run(rate: number, mode: "on" | "off") {
  const writer = postgres(writing, { max: 1, onnotice: () => {} });
  const client = postgres(watching, { max: 2, onnotice: () => {}, connection: { "kyber.read_ahead": mode } });
  const sent = new Map<number, number>();
  const acked = new Map<number, number>();
  const seen = new Map<number, number>();
  try {
    let [{ v: start }] = await admin<{ v: number }[]>`select v from read_ahead_ticks where id = 1`;
    const live = await client<{ v: number }[]>`select v from read_ahead_ticks where id = 1`.watch({
      onValue: (rows) => void (!seen.has(rows[0]!.v) && seen.set(rows[0]!.v, performance.now())),
    });
    // Two seconds at the rate first, so that the listener is past its first reads and its connection's question.
    const write = (v: number) => {
      sent.set(v, performance.now());
      void writer`update read_ahead_ticks set v = ${v} where id = 1`.then(() => acked.set(v, performance.now()));
    };
    for (let i = 1, t0 = performance.now(); i <= 2 * rate; i++) {
      await sleep(t0 + (i * 1000) / rate - performance.now());
      write(start + i);
    }
    start += 2 * rate;
    await sleep(1000);
    const [{ pid }] = await admin<{ pid: number }[]>`select pid from pg_stat_activity where query like '%kyber.next%' and pid <> pg_backend_pid() and datname = current_database() and state = 'active' order by backend_start desc limit 1`;
    const cpu0 = cpu(pid);
    const stmts0 = new Map(statements);
    const n = Math.round(rate * seconds);
    const t0 = performance.now();
    for (let i = 1; i <= n; i++) {
      await sleep(t0 + (i * 1000) / rate - performance.now());
      write(start + i);
    }
    const last = start + n;
    for (let i = 0; i < 200 && !seen.has(last); i++) await sleep(50);
    const elapsed = (performance.now() - t0) / 1000;
    const cpuUsed = cpu(pid) - cpu0;
    let reads = 0;
    for (const [s, c] of statements) reads = Math.max(reads, c - (stmts0.get(s) ?? 0));
    const ackToSeen: number[] = [];
    const sendToSeen: number[] = [];
    for (let v = start + 1; v <= last; v++) {
      const at = seen.get(v);
      if (at === undefined) continue;
      ackToSeen.push(Math.max(0, at - acked.get(v)!));
      sendToSeen.push(at - sent.get(v)!);
    }
    await live.close();
    return {
      rate,
      mode,
      seen: `${ackToSeen.length}/${n}`,
      ackToSeen: [pct(ackToSeen, 50), pct(ackToSeen, 95)],
      sendToSeen: [pct(sendToSeen, 50), pct(sendToSeen, 95)],
      statementsPerSecond: reads / elapsed,
      cpuMsPerSecond: (cpuUsed * 1000) / elapsed,
    };
  } finally {
    await client.end({ timeout: 0 });
    await writer.end({ timeout: 0 });
  }
}

/** Milliseconds from a fresh client's watch() of the enum's table to its first result, the counter streaming at `rate` meanwhile. */
async function start(rate: number, mode: "on" | "off"): Promise<number> {
  const writer = postgres(writing, { max: 1, onnotice: () => {} });
  const client = postgres(watching, { max: 2, onnotice: () => {}, connection: { "kyber.read_ahead": mode } });
  let streaming = true;
  try {
    const [{ v }] = await admin<{ v: number }[]>`select v from read_ahead_ticks where id = 1`;
    const live = await client<{ v: number }[]>`select v from read_ahead_ticks where id = 1`.watch();
    const stream = (async () => {
      for (let i = 1, t0 = performance.now(); streaming; i++) {
        await sleep(t0 + (i * 1000) / rate - performance.now());
        void writer`update read_ahead_ticks set v = ${v + i} where id = 1`.catch(() => {});
      }
    })();
    await sleep(3000);
    const t0 = performance.now();
    const moods = await client`select id, mood from read_ahead_moods`.watch();
    const took = performance.now() - t0;
    streaming = false;
    await stream;
    await moods.close();
    await live.close();
    return took;
  } finally {
    streaming = false;
    await client.end({ timeout: 0 });
    await writer.end({ timeout: 0 });
  }
}

const f = (x: number) => x.toFixed(1);
console.log(`one way ${oneWay} ms, ${seconds} s a run`);
console.log("| Commits a second | Reading ahead | Versions seen | Ack to seen, p50 / p95 ms | Sent to seen, p50 / p95 ms | Listener statements a second | Listener CPU, ms a second |");
console.log("| --- | --- | --- | --- | --- | --- | --- |");
for (const rate of rates) {
  for (const mode of ["off", "on"] as const) {
    const r = await run(rate, mode);
    console.log(`| ${rate} | ${mode} | ${r.seen} | ${f(r.ackToSeen[0]!)} / ${f(r.ackToSeen[1]!)} | ${f(r.sendToSeen[0]!)} / ${f(r.sendToSeen[1]!)} | ${f(r.statementsPerSecond)} | ${f(r.cpuMsPerSecond)} |`);
  }
}
console.log();
console.log("| Commits a second | Reading ahead | A new live query's first result, median of 5 / slowest ms |");
console.log("| --- | --- | --- |");
for (const rate of startRates) {
  for (const mode of ["off", "on"] as const) {
    const took: number[] = [];
    for (let i = 0; i < 5; i++) took.push(await start(rate, mode));
    console.log(`| ${rate} | ${mode} | ${f(pct(took, 50))} / ${f(Math.max(...took))} |`);
  }
}
await admin`drop table read_ahead_ticks, read_ahead_moods`;
await admin`drop type read_ahead_mood`;
await admin.end();
