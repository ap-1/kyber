// The Neon Realtime stress harness's workloads, run against Kyber: node bench/neon-h2h.ts <section...>
// KYBER_TEST_PG names a database with kyber created, on a preloaded server. One JSON line per section on stdout.
// Latency is commit acknowledgement → arrival of the first batch naming the txid at the subscriber (same box).
import { readFileSync, writeFileSync } from "node:fs";
import net from "node:net";
import postgres from "../src/index.ts";

const url = process.env.KYBER_TEST_PG!;
const sections = process.argv.slice(2);
const admin = postgres(url, { max: 8, onnotice: () => {} });
// H2H_WATCH_URL: the subscribers' live queries run on that standby, whose worker the counters and CPU are read from. Writes and checks stay on KYBER_TEST_PG.
const watchUrl = process.env.H2H_WATCH_URL;
const onStandby = watchUrl ? { watchUrl } : {};
const workerDb = watchUrl ? postgres(watchUrl, { max: 2, onnotice: () => {} }) : admin;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const rand = (n: number) => Math.floor(Math.random() * n);
const pct = (xs: number[], p: number) => { if (!xs.length) return null; const s = [...xs].sort((a, b) => a - b); return Math.round(s[Math.min(s.length - 1, Math.floor(s.length * p))]! * 100) / 100; };
const stats = (xs: number[]) => ({ n: xs.length, p50: pct(xs, 0.5), p95: pct(xs, 0.95), p99: pct(xs, 0.99), max: pct(xs, 1) });
const server = async () => JSON.parse((await workerDb.unsafe("select kyber.server() as s"))[0]!.s as string);
const cpu = (pid: number) => { try { const f = readFileSync(`/proc/${pid}/stat`, "utf8").split(") ")[1]!.split(" "); return (Number(f[11]) + Number(f[12])) / 100; } catch { return NaN; } };
const COUNTERS = ["reruns", "deltas", "probes", "checks", "folds", "maintained", "delta_breaks", "probation_passes", "off_path", "delta_mismatches", "scrubs", "family_probes", "family_probe_queries", "families", "family_queries", "run_ms", "probe_ms"];
const diff = (a: any, b: any) => Object.fromEntries(COUNTERS.map((k) => [k, (b[k] ?? 0) - (a[k] ?? 0)]));
const emit = (o: object) => console.log(JSON.stringify(o));

type Rec = { live: any; arrivals: Map<string, number>; batches: { t: number; txids: string[]; resynced: boolean; n: number }[]; label: string; waiters: Map<string, (t: number) => void> };
// H2H_POLL=1 keeps the original wait, a 1 ms poll per subscriber, which at 10,000 subscribers runs 10,000 timers a millisecond on the client's event loop.
const POLL = process.env.H2H_POLL === "1";
async function watch(sql: any, text: string, params: unknown[], label = "", opts: object = {}): Promise<Rec> {
  const live = await sql.watch(text, params, opts);
  const rec: Rec = { live, arrivals: new Map(), batches: [], label, waiters: new Map() };
  (async () => { try { for await (const b of live.batches()) { const t = performance.now(); rec.batches.push({ t, txids: b.txids, resynced: b.resynced, n: b.events.length }); for (const x of b.txids) if (!rec.arrivals.has(x)) { rec.arrivals.set(x, t); const w = rec.waiters.get(x); if (w) { rec.waiters.delete(x); w(t); } } } } catch {} })();
  return rec;
}
async function commit(fn: (tx: any) => Promise<unknown>) {
  let txid = "";
  const tSend = performance.now();
  await admin.begin(async (tx: any) => { await fn(tx); txid = (await tx.unsafe("select pg_current_xact_id()::text as t"))[0].t; });
  return { txid, tSend, tAck: performance.now() };
}
async function arrival(rec: Rec, txid: string, ms = 15000): Promise<number | null> {
  if (POLL) { const t0 = performance.now(); for (;;) { const a = rec.arrivals.get(txid); if (a !== undefined) return a; if (performance.now() - t0 > ms) return null; await sleep(1); } }
  const a = rec.arrivals.get(txid); if (a !== undefined) return a;
  return new Promise((resolve) => { const to = setTimeout(() => { rec.waiters.delete(txid); resolve(null); }, ms); rec.waiters.set(txid, (t) => { clearTimeout(to); resolve(t); }); });
}
const settle = async (recs: Rec[]) => { await Promise.all(recs.map((r) => r.live.sync({ timeout: 600_000 }))); };
const closeAll = async (recs: Rec[]) => { await Promise.all(recs.map((r) => r.live.close().catch(() => {}))); };

async function seed() {
  await admin.unsafe(`
    drop table if exists items cascade;
    create table items (id int primary key, user_id int not null, tenant_id int not null, grp int not null, score int not null, val int not null, other text not null default 'x');
    insert into items select g, g % 1000, g % 100, g % 7, (g * 37) % 5000, 0, 'o' from generate_series(1, 5000) g;
    create index on items (user_id); create index on items (tenant_id);
    drop table if exists items_big;
    create table items_big (id int primary key, user_id int not null, val int not null, other text not null default 'x');
    insert into items_big select g, g % 10000, 0, 'o' from generate_series(1, 50000) g;
    create index on items_big (user_id); analyze items_big;
    drop table if exists ritems; create table ritems (id int primary key, score int not null, val int not null);
    insert into ritems select g, g, 0 from generate_series(1, 2000) g;
    drop table if exists b_orders; drop table if exists b_customers;
    create table b_customers (id int primary key, name text, balance int not null);
    create table b_orders (id int primary key, customer_id int not null references b_customers, total int not null);
    insert into b_customers select g, 'c' || g, 950 from generate_series(1, 20) g;
    insert into b_orders select g, 1 + (g % 20), 10 from generate_series(1, 100) g;
    analyze items; analyze ritems; analyze b_orders; analyze b_customers;`);
}
// user u's rows: ids u, u+U, …, u+4U (u = 0: U…5U), U the table's users
let U = 1000, TABLE = "items";
const rowOf = (u: number) => (u === 0 ? U : u) + U * rand(5);

async function eq(N: number) {
  const out: any = { section: "eq", N };
  U = N > 1000 ? 10000 : 1000; TABLE = N > 1000 ? "items_big" : "items"; out.table = TABLE;
  const client = postgres(url, { max: 4, onnotice: () => {}, ...onStandby });
  let t0 = performance.now();
  const recs: Rec[] = [];
  for (let u = 0; u < N; u++) recs.push(await watch(client, `select id, user_id, val from ${TABLE} where user_id = $1`, [u]));
  await settle(recs);
  out.subscribeMs = Math.round(performance.now() - t0);
  const s0 = await server(); const w = s0.worker; const c0 = cpu(w);
  const lat: number[] = []; let miss = 0; const before = recs.reduce((a, r) => a + r.batches.length, 0);
  for (let i = 0; i < 40; i++) {
    const u = rand(N); const tx = await commit((t) => t.unsafe(`update ${TABLE} set val = val + 1 where id = $1`, [rowOf(u)]));
    const at = await arrival(recs[u]!, tx.txid); if (at == null) miss++; else lat.push(at - tx.tAck);
    await sleep(20);
  }
  await sleep(500);
  const s1 = await server();
  out.single = { ackToDeliver: stats(lat), miss, subscriberBatches: recs.reduce((a, r) => a + r.batches.length, 0) - before, writes: 40, workerCpuMsPerWrite: Math.round(((cpu(w) - c0) / 40) * 1e5) / 100, perWrite: Object.fromEntries(Object.entries(diff(s0, s1)).map(([k, v]) => [k, (v as number) / 40])) };
  const M = Math.min(100, N), first: number[] = [], last: number[] = []; let bmiss = 0; const b0 = await server();
  for (let b = 0; b < 5; b++) {
    const users = [...Array(N).keys()].sort(() => Math.random() - 0.5).slice(0, M);
    const tx = await commit((t) => t.unsafe(`update ${TABLE} set val = val + 1 where id = any($1::int[])`, [users.map(rowOf)]));
    const ats = await Promise.all(users.map((u) => arrival(recs[u]!, tx.txid)));
    const ok = ats.filter((x): x is number => x != null).map((x) => x - tx.tAck); bmiss += ats.length - ok.length;
    first.push(Math.min(...ok)); last.push(Math.max(...ok)); await sleep(100);
  }
  out.bulk = { subscribersPerTx: M, first: stats(first), last: stats(last), miss: bmiss, perTx: Object.fromEntries(Object.entries(diff(b0, await server())).map(([k, v]) => [k, (v as number) / 5])) };
  const u0 = await server(); const ub = recs.reduce((a, r) => a + r.batches.length, 0);
  for (let i = 0; i < 10; i++) { const u = rand(N); const tx = await commit((t) => t.unsafe(`update ${TABLE} set other = other || 'y' where id = $1`, [rowOf(u)])); await recs[u]!.live.awaitTxId(tx.txid); }
  out.unreferencedColumn = { writes: 10, batchesDelivered: recs.reduce((a, r) => a + r.batches.length, 0) - ub, perWrite: Object.fromEntries(Object.entries(diff(u0, await server())).map(([k, v]) => [k, (v as number) / 10])) };
  const z0 = await server(); const zb = recs.reduce((a, r) => a + r.batches.length, 0); const zc = cpu(w);
  for (let i = 0; i < 10; i++) { const tx = await commit((t) => t.unsafe(TABLE === "items" ? "insert into items values ($1, -1, -1, 0, 0, 0, 'z') on conflict (id) do update set val = items.val + 1" : "insert into items_big values ($1, -1, 0, 'z') on conflict (id) do update set val = items_big.val + 1", [900000 + i])); await recs[0]!.live.awaitTxId(tx.txid); }
  out.noSubscriber = { writes: 10, batchesDelivered: recs.reduce((a, r) => a + r.batches.length, 0) - zb, workerCpuMsPerWrite: Math.round(((cpu(w) - zc) / 10) * 1e5) / 100, perWrite: Object.fromEntries(Object.entries(diff(z0, await server())).map(([k, v]) => [k, (v as number) / 10])) };
  await admin.unsafe(`delete from ${TABLE} where id >= 900000`); U = 1000; TABLE = "items";
  await closeAll(recs); await client.end();
  emit(out);
}

/** H2H_BYTES=1: the subscribers' connections go through a relay that counts the server's bytes to them (an extra hop, so latency is measured without it). */
const BYTES = process.env.H2H_BYTES === "1";
let received = 0;
async function counted(target: string): Promise<{ url: string; close: () => void }> {
  const t = new URL(target);
  const relay = net.createServer({ noDelay: true }, (c) => {
    const s = net.connect({ port: Number(t.port || 5432), host: t.hostname, noDelay: true });
    c.on("data", (d) => s.write(d));
    s.on("data", (d: Buffer) => { received += d.length; c.write(d); });
    const end = () => { c.destroy(); s.destroy(); };
    c.on("close", end).on("error", end); s.on("close", end).on("error", end);
  });
  await new Promise<void>((r) => relay.listen(0, "127.0.0.1", r));
  const u = new URL(target); u.hostname = "127.0.0.1"; u.port = String((relay.address() as net.AddressInfo).port);
  return { url: u.toString(), close: () => relay.close() };
}

async function range(N: number) {
  const out: any = { section: "range", N };
  await admin.unsafe("update ritems set score = id, val = 0");
  const T = (i: number) => 100000 + 10 * i;
  const relay = BYTES ? await counted(url) : null;
  const client = postgres(relay?.url ?? url, { max: 4, onnotice: () => {}, ...onStandby });
  const t0 = performance.now(); const recs: Rec[] = [];
  for (let i = 0; i < N; i++) recs.push(await watch(client, "select id, score, val from ritems where score > $1", [T(i)]));
  await settle(recs); out.subscribeMs = Math.round(performance.now() - t0);
  const s0 = await server(); const w = s0.worker; const c0 = cpu(w);
  const lat: number[] = []; let miss = 0;
  for (let i = 0; i < 40; i++) {
    const id = 1 + rand(2000);
    const a = await commit((t) => t.unsafe("update ritems set score = $2 where id = $1", [id, T(0) + 5])); const x = await arrival(recs[0]!, a.txid); x == null ? miss++ : lat.push(x - a.tAck);
    const b = await commit((t) => t.unsafe("update ritems set score = id where id = $1", [id])); const y = await arrival(recs[0]!, b.txid); y == null ? miss++ : lat.push(y - b.tAck);
    await sleep(20);
  }
  const others = recs.slice(1).reduce((a, r) => a + r.batches.length, 0);
  out.oneMatch = { ackToDeliver: stats(lat), miss, otherBatches: others, workerCpuMsPerWrite: Math.round(((cpu(w) - c0) / 80) * 1e5) / 100, perWrite: Object.fromEntries(Object.entries(diff(s0, await server())).map(([k, v]) => [k, (v as number) / 80])) };
  const z0 = await server(); const zc = cpu(w);
  for (let i = 0; i < 20; i++) { const tx = await commit((t) => t.unsafe("update ritems set val = val + 1 where id = $1", [1 + rand(2000)])); await recs[0]!.live.awaitTxId(tx.txid); }
  out.noMatch = { workerCpuMsPerWrite: Math.round(((cpu(w) - zc) / 20) * 1e5) / 100, perWrite: Object.fromEntries(Object.entries(diff(z0, await server())).map(([k, v]) => [k, (v as number) / 20])) };
  const first: number[] = [], last: number[] = []; let amiss = 0;
  const reps = Number(process.env.H2H_REPS ?? 5);
  // H2H_SERIES=1 adds each write's last arrival and worker CPU, in order. H2H_PROF=<file> writes the client's CPU profile of the writes below.
  const prof = process.env.H2H_PROF ? new (await import("node:inspector")).Session() : null;
  if (prof) { prof.connect(); await new Promise((r) => prof.post("Profiler.enable", () => prof.post("Profiler.start", r))); }
  // H2H_PERF=<file> records the worker with perf (sudo) during the writes below.
  const perf = process.env.H2H_PERF ? (await import("node:child_process")).spawn("sudo", ["perf", "record", "-F", "2999", "-g", "-p", String(w), "-o", process.env.H2H_PERF], { stdio: "ignore" }) : null;
  if (perf) await sleep(1500);
  const a0 = await server(); const ac = cpu(w); const cc = process.cpuUsage(); const wcpu: number[] = [], ccpu: number[] = []; const bytes0 = received;
  const series = process.env.H2H_SERIES === "1"; const steps: object[] = [];
  // H2H_INFLIGHT=k: k writes at once, each to a row of its own, so that commits arrive while a batch runs. Each write's figures are its own; the CPU is shared among them.
  const inflight = Number(process.env.H2H_INFLIGHT ?? 1);
  for (let i = 0; i < reps; i++) for (const sc of [T(N) + 5, 1 + rand(2000)]) {
    const before = series ? await server() : null;
    const w0 = cpu(w), c0 = process.cpuUsage();
    const txs = await Promise.all(Array.from({ length: inflight }, (_, j) => commit((t) => t.unsafe("update ritems set score = $1 where id = $2", [sc, 7 + j]))));
    for (const tx of txs) {
      const ats = await Promise.all(recs.map((r) => arrival(r, tx.txid, 60000)));
      const ok = ats.filter((x): x is number => x != null).map((x) => x - tx.tAck); amiss += ats.length - ok.length;
      first.push(Math.min(...ok)); last.push(Math.max(...ok));
    }
    wcpu.push(((cpu(w) - w0) * 1000) / inflight); const c1 = process.cpuUsage(c0); ccpu.push((c1.user + c1.system) / 1000 / inflight);
    if (before) steps.push(Object.fromEntries(Object.entries(diff(before, await server())).filter(([, v]) => v)));
  }
  const cdone = process.cpuUsage(cc);
  if (perf) { (await import("node:child_process")).execSync(`sudo pkill -INT -P ${perf.pid}`); await new Promise((r) => perf.on("exit", r)); }
  if (prof) await new Promise<void>((r) => prof.post("Profiler.stop", (_e: any, res: any) => { writeFileSync(process.env.H2H_PROF!, JSON.stringify(res.profile)); r(); }));
  out.allMatch = { inflight, first: stats(first), last: stats(last), ...(series && { lastSeries: last.map((x) => Math.round(x * 100) / 100), workerSeries: wcpu.map((x) => Math.round(x * 100) / 100), counterSeries: steps }), miss: amiss, poll: POLL, workerCpuMsPerWrite: stats(wcpu), clientCpuMsPerWrite: stats(ccpu), workerCpuMsTotal: Math.round((cpu(w) - ac) * 1e5) / 100, clientCpuMsTotal: Math.round((cdone.user + cdone.system) / 10) / 100, ...(BYTES && { bytesPerWrite: Math.round((received - bytes0) / (2 * reps * inflight)) }), perWrite: Object.fromEntries(Object.entries(diff(a0, await server())).map(([k, v]) => [k, (v as number) / (2 * reps * inflight)])) };
  // H2H_STREAM=<seconds>: H2H_INFLIGHT writers, each committing to a row of its own H2H_STREAM_GAP ms (200) after its last commit returns, none waiting for a delivery, so commits keep arriving while batches run.
  const streamFor = Number(process.env.H2H_STREAM ?? 0);
  if (streamFor > 0) {
    const gap = Number(process.env.H2H_STREAM_GAP ?? 200);
    const s0 = await server(); const sc0 = cpu(w); const acks: { txid: string; tAck: number }[] = []; const rb0 = recs.map((r) => r.batches.length);
    const until = performance.now() + streamFor * 1000;
    await Promise.all(Array.from({ length: inflight }, async (_, j) => {
      for (let n = 0; performance.now() < until; n++) {
        acks.push(await commit((t) => t.unsafe("update ritems set score = $1 where id = $2", [n % 2 === 0 ? T(N) + 5 : 1 + rand(2000), 7 + j])));
        await sleep(gap);
      }
    }));
    await settle(recs);
    // Every write moves its row into or out of every query's range, so each reaches all of them.
    const lastOf = acks.map((a) => { let last = -Infinity; for (const r of recs) { const t = r.arrivals.get(a.txid); if (t === undefined) return null; if (t > last) last = t; } return last - a.tAck; });
    const ok = lastOf.filter((x): x is number => x != null);
    out.stream = { writers: inflight, seconds: streamFor, gapMs: gap, writes: acks.length, last: stats(ok), miss: lastOf.length - ok.length, resyncedBatches: recs.reduce((a, r, i) => a + r.batches.slice(rb0[i]).filter((b) => b.resynced).length, 0), workerCpuMsPerWrite: Math.round(((cpu(w) - sc0) / acks.length) * 1e5) / 100, perWrite: Object.fromEntries(Object.entries(diff(s0, await server())).map(([k, v]) => [k, Math.round(((v as number) / acks.length) * 100) / 100])) };
  }
  await closeAll(recs); await client.end(); relay?.close();
  emit(out);
}

async function dup() {
  const out: any = { section: "dup" };
  for (const [name, pf] of [["identical", (_: number) => [7, 0]], ["distinctParams", (i: number) => [7, i]]] as const) {
    const clients = Array.from({ length: 10 }, () => postgres(url, { max: 2, onnotice: () => {}, ...onStandby }));
    const t0 = performance.now(); const recs: Rec[] = [];
    for (let i = 0; i < 100; i++) recs.push(await watch(clients[i % 10], "select id, user_id, val from items where user_id = $1 and $2::int >= 0", pf(i)));
    await settle(recs); const subMs = Math.round(performance.now() - t0);
    const s0 = await server();
    const first: number[] = [], last: number[] = [], spread: number[] = [];
    for (let w = 0; w < 20; w++) {
      const tx = await commit((t) => t.unsafe("update items set val = val + 1 where id = $1", [7 + 1000 * rand(5)]));
      const ats = (await Promise.all(recs.map((r) => arrival(r, tx.txid)))).filter((x): x is number => x != null).map((x) => x - tx.tAck);
      first.push(Math.min(...ats)); last.push(Math.max(...ats)); spread.push(Math.max(...ats) - Math.min(...ats)); await sleep(50);
    }
    out[name] = { subscribeMs: subMs, clients: 10, first: stats(first), last: stats(last), spread: stats(spread), perWrite: Object.fromEntries(Object.entries(diff(s0, await server())).map(([k, v]) => [k, (v as number) / 20])), subscriptions: (await server()).subscriptions, queries: (await server()).queries };
    await closeAll(recs); await Promise.all(clients.map((c) => c.end()));
  }
  emit(out);
}

async function agg() {
  const out: any = { section: "agg", N: 100, kinds: [] };
  const q = "select grp, count(*) as n, sum(val) as s from items where tenant_id = $1 group by grp";
  const client = postgres(url, { max: 4, onnotice: () => {}, ...onStandby });
  const recs: Rec[] = []; const t0 = performance.now();
  for (let t = 0; t < 100; t++) recs.push(await watch(client, q, [t]));
  await settle(recs); out.subscribeMs = Math.round(performance.now() - t0);
  const canon = (rows: any[]) => JSON.stringify(rows.map((r) => [Number(r.grp), Number(r.n), Number(r.s)]).sort((a, b) => a[0]! - b[0]!));
  // tenant t's rows: ids t + 100k (t = 0: 100…50000)
  const rowT = (t: number) => (t === 0 ? 100 : t) + 100 * rand(49);
  for (const [name, M, op] of [["update1", 1, "update"], ["update50", 50, "update"], ["insert1", 1, "insert"], ["delete1", 1, "delete"], ["moveGroup1", 1, "move"]] as const) {
    const first: number[] = [], last: number[] = []; let miss = 0, wrong = 0, right = 0; const s0 = await server(); const reps = M > 1 ? 8 : 15;
    for (let w = 0; w < reps; w++) {
      const tenants = op === "insert" || op === "delete" ? [(w * 7) % 100] : [...Array(100).keys()].sort(() => Math.random() - 0.5).slice(0, M);
      const tx = await commit(async (c) => {
        if (op === "update") await c.unsafe("update items set val = val + 1 where id = any($1::int[])", [tenants.map(rowT)]);
        if (op === "insert") await c.unsafe("insert into items values ($1, -1, $2, $3, 0, 5, 'a')", [800000 + w, tenants[0], rand(7)]);
        if (op === "delete") await c.unsafe("delete from items where id = $1", [800000 + w]);
        if (op === "move") await c.unsafe("update items set grp = (grp + 1) % 7 where id = $1", [rowT(tenants[0]!)]);
      });
      const ats = await Promise.all(tenants.map((t) => arrival(recs[t]!, tx.txid)));
      const ok = ats.filter((x): x is number => x != null).map((x) => x - tx.tAck); miss += ats.length - ok.length;
      if (ok.length) { first.push(Math.min(...ok)); last.push(Math.max(...ok)); }
      const t = tenants[0]!; const fresh = await admin.unsafe(q, [t]);
      if (canon(recs[t]!.live.data) === canon(fresh as any)) right++; else wrong++;
      await sleep(50);
    }
    out.kinds.push({ name, tenantsPerTx: M, first: stats(first), last: stats(last), miss, resultMatchesSelect: right, resultWrong: wrong, perTx: Object.fromEntries(Object.entries(diff(s0, await server())).map(([k, v]) => [k, (v as number) / reps])) });
  }
  await closeAll(recs); await client.end();
  emit(out);
}

async function shapes() {
  const SH: [string, string, unknown[]][] = [
    ["filter eq", "select id, user_id, val from items where user_id = $1", [3]],
    ["range", "select id, score, val from items where score > $1 and score < $2", [0, 300]],
    ["agg no filter", "select grp, count(*) as n, sum(val) as s from items group by grp", []],
    ["agg with param filter", "select grp, count(*) as n, sum(val) as s from items where tenant_id = $1 group by grp", [3]],
    ["agg literal filter", "select grp, count(*) as n, sum(val) as s from items where tenant_id = 3 group by grp", []],
    ["scalar count", "select count(*) as n, sum(val) as s from items where user_id = $1", [3]],
    ["order by limit", "select id, val from items where tenant_id = $1 order by val desc, id limit 3", [3]],
    ["join param", "select o.id, o.total, c.balance from b_orders o join b_customers c on c.id = o.customer_id where c.id = $1", [3]],
    ["join no param", "select o.id, o.total, c.balance from b_orders o join b_customers c on c.id = o.customer_id", []],
    ["distinct", "select distinct grp from items where tenant_id = $1", [3]],
  ];
  const WR: [string, string][] = [
    ["row id 3 val += 1000", "update items set val = val + 1000 where id = 3"],
    ["insert row user 3 tenant 3 score 50", "insert into items values (990003, 3, 3, 6, 50, 1, 'n')"],
    ["move row between groups", "update items set grp = (grp + 1) % 7 where id = 3"],
    ["delete that row", "delete from items where id = 990003"],
    ["update joined customer 3", "update b_customers set balance = balance - 1 where id = 3"],
    ["update joined order of customer 3", "update b_orders set total = total + 1 where id = 2"],
  ];
  const out: any = { section: "shapes", result: {} };
  for (const [name, text, params] of SH) try {
    const client = postgres(url, { max: 2, onnotice: () => {}, ...onStandby });
    const rec = await watch(client, text, params); await settle([rec]);
    // warm past probation: 12 rounds of the writes, record the last round per write
    const row: Record<string, string> = {}; let ok = true;
    for (let round = 0; round < 4; round++) for (const [wn, ws] of WR) {
      const a = await server(); const tx = await commit((t) => t.unsafe(ws)); await rec.live.awaitTxId(tx.txid, { timeout: 30000 }); const b = await server();
      const d = diff(a, b); const fresh = await admin.unsafe(text, params as any[]);
      const same = JSON.stringify([...(rec.live.data as any[])].map((r) => JSON.stringify(Object.values(r).map(String))).sort()) === JSON.stringify([...(fresh as any)].map((r: any) => JSON.stringify(Object.values(r).map(String))).sort());
      if (!same) ok = false;
      if (round === 3) row[wn] = Object.entries(d).filter(([, v]) => v).map(([k, v]) => `${k}:${v}`).join(" ") || "nothing";
    }
    out.result[name] = { ...row, allStatesMatchedSelect: ok };
    await rec.live.close(); await client.end();
  } catch (e: any) { out.result[name] = { error: String(e?.message ?? e).slice(0, 200) }; }
  emit(out);
}

async function throughput() {
  const out: any = { section: "throughput", N: 100, levels: [] };
  const client = postgres(url, { max: 4, onnotice: () => {}, ...onStandby });
  const writers = postgres(url, { max: 40, onnotice: () => {} });
  const recs: Rec[] = []; for (let u = 0; u < 100; u++) recs.push(await watch(client, "select id, user_id, val from items where user_id = $1", [u]));
  await settle(recs);
  const arr = new Map<string, number>(); for (const r of recs) { const orig = r.arrivals; r.arrivals = new Proxy(orig, { get(t, p) { if (p === "set") return (k: string, v: number) => { if (!arr.has(k)) arr.set(k, v); return t.set(k, v); }; const x = (t as any)[p]; return typeof x === "function" ? x.bind(t) : x; } }) as any; }
  for (const rate of [20, 100, 250, 1000]) {
    const acks: [string, number][] = []; const t0 = performance.now(); const dur = 15000; let inflight = 0, errors = 0;
    const one = async () => { inflight++; const u = rand(100); try { const r = await writers.unsafe("update items set val = val + 1 where id = $1 returning pg_current_xact_id()::text as t", [rowOf(u)]); acks.push([r[0]!.t as string, performance.now()]); } catch { errors++; } inflight--; };
    while (performance.now() - t0 < dur) { if (inflight < 38) void one(); await sleep(1000 / rate); }
    while (inflight) await sleep(5); await sleep(2000);
    const lat = acks.map(([t, a]) => (arr.has(t) ? arr.get(t)! - a : null));
    out.levels.push({ targetRate: rate, achievedCommitsPerSec: Math.round(acks.length / (dur / 1000)), errors, notDelivered: lat.filter((x) => x == null).length, ackToDeliver: stats(lat.filter((x): x is number => x != null)), maxTxidsPerBatch: Math.max(0, ...recs.flatMap((r) => r.batches.map((b) => b.txids.length))) });
  }
  await closeAll(recs); await client.end(); await writers.end();
  emit(out);
}

async function partB() {
  const out: any = { section: "partB" };
  const client = postgres(url, { max: 4, onnotice: () => {}, ...onStandby });
  await admin.unsafe("update b_customers set balance = 950; update b_orders set total = 10");
  // B1
  const join = await watch(client, "select o.id, o.total, c.balance from b_orders o join b_customers c on c.id = o.customer_id where c.id = $1", [1]);
  const ordersQ = await watch(client, "select id, customer_id, total from b_orders where customer_id = $1", [1]);
  const custQ = await watch(client, "select id, balance from b_customers where id = $1", [1]);
  await settle([join, ordersQ, custQ]);
  let viol = 0, checks = 0; const lat: number[] = []; let oneBatch = 0;
  const check = () => { const d = join.live.data as any[]; if (!d.length) return; checks++; const bal = Number(d[0].balance); if (bal + d.reduce((a, r) => a + Number(r.total), 0) !== 1000 || d.some((r) => Number(r.balance) !== bal)) viol++; };
  (async () => { for await (const _ of join.live.batches()) check(); })();
  for (let i = 0; i < 30; i++) {
    const tx = await commit(async (c) => { await c.unsafe("update b_customers set balance = balance - 10 where id = 1"); await c.unsafe("update b_orders set total = total + 10 where id = $1", [[20, 40, 60, 80, 100][rand(5)]]); });
    const [a] = await Promise.all([arrival(ordersQ, tx.txid), arrival(custQ, tx.txid), arrival(join, tx.txid)]);
    lat.push(a! - tx.tAck);
    if (join.batches.filter((b) => b.txids.includes(tx.txid)).length === 1) oneBatch++;
  }
  out.B1 = { txs: 30, joinOneBatchPerTx: oneBatch, joinChecks: checks, joinInvariantViolations: viol, ackToDeliver: stats(lat) };
  // B2
  const res: string[] = [];
  for (let i = 0; i < 10; i++) {
    const r = await admin.reserve(); await r.unsafe("begin"); await r.unsafe("update b_customers set balance = balance - 10 where id = 1");
    const txid = (await r.unsafe("select pg_current_xact_id()::text as t"))[0]!.t as string; await r.unsafe("rollback"); r.release();
    const t0 = performance.now();
    try { await custQ.live.awaitTxId(txid, { timeout: 4000 }); res.push(`resolved ${Math.round(performance.now() - t0)}ms`); } catch (e: any) { res.push(`rejected ${Math.round(performance.now() - t0)}ms: ${String(e.message).slice(0, 50)}`); }
  }
  out.B2 = { awaitTxIdOnAborted: res };
  await closeAll([join, ordersQ, custQ]);
  // B3
  await admin.unsafe("update items set val = 0, grp = id % 7 where true; delete from items where id > 5000");
  const qs: { name: string; sql: string; params: unknown[]; inv?: (rows: any[]) => boolean }[] = [
    { name: "wholeAgg", sql: "select grp, count(*) as n, sum(val) as s from items group by grp", params: [], inv: (rows) => rows.reduce((a, r) => a + Number(r.s), 0) === 0 && rows.reduce((a, r) => a + Number(r.n), 0) === 5000 },
    { name: "tenantAgg", sql: "select tenant_id, sum(val) as s, count(*) as n from items where tenant_id < $1 group by tenant_id", params: [20] },
    { name: "tenantRows3", sql: "select id, val from items where tenant_id = $1", params: [3] },
    { name: "tenantRows50", sql: "select id, val from items where tenant_id = $1", params: [50] },
    { name: "range", sql: "select id, score, val from items where score > $1 and score < $2", params: [100, 400] },
    { name: "orderedLimit", sql: "select id, val from items where tenant_id = $1 order by val desc, id limit 10", params: [7] },
    { name: "joinAgg", sql: "select c.id, c.balance, sum(o.total) as t from b_customers c join b_orders o on o.customer_id = c.id group by c.id, c.balance", params: [], inv: (rows) => rows.every((r) => Number(r.balance) + Number(r.t) === 1000) },
  ];
  await admin.unsafe("update b_customers set balance = 950; update b_orders set total = 10");
  const subs = await Promise.all(qs.map((q) => watch(client, q.sql, q.params, q.name)));
  await settle(subs);
  const invChecks: Record<string, number> = {}, invViol: Record<string, number> = {};
  qs.forEach((q, i) => { if (!q.inv) return; invChecks[q.name] = 0; invViol[q.name] = 0; (async () => { for await (const b of subs[i]!.live.batches()) { invChecks[q.name]!++; if (!q.inv!(b.value as any[])) invViol[q.name]!++; } })(); });
  const canon = (rows: any[], ordered: boolean) => { const x = rows.map((r) => JSON.stringify(Object.values(r).map(String))); return JSON.stringify(ordered ? x : x.sort()); };
  const s0 = await server(); const mism: any[] = []; const waits: Record<string, number[]> = {}; let deadlocks = 0;
  const retry = async <R,>(fn: () => Promise<R>): Promise<R> => { for (let i = 0; ; i++) { try { return await fn(); } catch (e: any) { if ((e.code === "40P01" || e.code === "40001") && i < 20) { deadlocks++; continue; } throw e; } } };
  for (let b = 0; b < 25; b++) {
    const lo = 1 + rand(2500); const txids: string[] = [];
    const heavy = retry(() => commit(async (c) => { await c.unsafe("update items set val = val + case when id % 2 = 0 then 1 else -1 end where id between $1 and $1 + 1999", [lo - (lo % 2) + 1]); if (b % 3 === 0) await c.unsafe("update items set grp = (grp + 1) % 7 where id between $1 and $1 + 299", [lo]); })).then((t) => txids.push(t.txid));
    const hammer = async () => { for (let i = 0; i < 15; i++) { const a = 1 + rand(5000), bb = 1 + rand(5000), amt = 1 + rand(5); const t = await retry(() => commit(async (c) => { await c.unsafe("update items set val = val - $2 where id = $1", [a, amt]); await c.unsafe("update items set val = val + $2 where id = $1", [bb, amt]); if (i % 3 === 0) { const cu = 1 + rand(20); await c.unsafe("update b_customers set balance = balance - 1 where id = $1", [cu]); await c.unsafe("update b_orders set total = total + 1 where id = (select min(id) from b_orders where customer_id = $1)", [cu]); } })); txids.push(t.txid); } };
    await Promise.all([heavy, hammer(), hammer(), hammer()]);
    const lastTx = txids.map(BigInt).reduce((a, x) => (x > a ? x : a)).toString();
    await Promise.all(qs.map(async (q, i) => {
      const t0 = performance.now(); let ok = true;
      try { await subs[i]!.live.awaitTxId(lastTx, { timeout: 30000 }); } catch { ok = false; }
      (waits[q.name] ??= []).push(performance.now() - t0);
      const snap = [...(subs[i]!.live.data as any[])]; const fresh = await admin.unsafe(q.sql, q.params as any[]);
      if (!ok || canon(snap, q.name === "orderedLimit") !== canon([...(fresh as any)], q.name === "orderedLimit")) mism.push({ b, q: q.name, resolved: ok });
    }));
  }
  out.B3 = { bursts: 25, resolutions: 25 * qs.length, mismatches: mism, awaitWaitMs: Object.fromEntries(Object.entries(waits).map(([k, v]) => [k, stats(v)])), invariantChecks: invChecks, invariantViolations: invViol, deadlockRetries: deadlocks, counters: diff(s0, await server()), repairs: subs.map((s) => s.live.repairCount) };
  await closeAll(subs); await client.end();
  emit(out);
}

async function ddl() {
  // C: one fresh table per step, five queries, the statement, then a probe update and insert.
  const SETUP = `drop table if exists d cascade; drop table if exists d_renamed cascade; drop table if exists dc cascade;
    create table dc (id int primary key, name text not null); insert into dc select g, 'n' || g from generate_series(1, 10) g;
    create table d (id int primary key, user_id int not null, grp int not null, val int not null, note text);
    insert into d select g, 1 + g % 10, g % 3, g, null from generate_series(1, 200) g; analyze d; analyze dc;`;
  const Q: [string, string, unknown[]][] = [["filter", "select id, user_id, val from d where user_id = $1", [3]], ["star", "select * from d where user_id = $1", [3]], ["join", "select d.id, d.val, dc.name from d join dc on dc.id = d.user_id where dc.id = $1", [3]], ["agg", "select grp, count(*) as n, sum(val) as s from d group by grp", []], ["notRef", "select id, user_id from d where user_id = $1", [4]]];
  const STEPS: [string, string, string?][] = [
    ["add column nullable", "alter table d add column extra text"], ["add column not null default", "alter table d add column extra2 int not null default 42"],
    ["drop unreferenced column", "alter table d drop column note"], ["drop referenced column (val)", "alter table d drop column val"],
    ["alter type val int→bigint", "alter table d alter column val type bigint"], ["alter type val int→text", "alter table d alter column val type text using val::text"],
    ["create index", "create index d_user_idx on d (user_id)"], ["drop index", "drop index d_user_idx", "create index d_user_idx on d (user_id)"],
    ["truncate", "truncate d"], ["truncate cascade join side", "truncate dc cascade"], ["vacuum", "vacuum d"], ["vacuum full", "vacuum full d"], ["analyze", "analyze d"],
    ["rename referenced column", "alter table d rename column val to val2"], ["replica identity full", "alter table d replica identity full"],
    ["replica identity nothing", "alter table d replica identity nothing"], ["drop primary key", "alter table d drop constraint d_pkey"],
    ["set unlogged", "alter table d set unlogged"], ["rename table", "alter table d rename to d_renamed"], ["drop table", "drop table d cascade"],
  ];
  const out: any = { section: "ddl", steps: [] };
  for (const [name, stmt, pre] of STEPS) {
    await admin.unsafe(SETUP); if (pre) await admin.unsafe(pre);
    const client = postgres(url, { max: 2, onnotice: () => {}, ...onStandby });
    const recs: Rec[] = []; const errs: string[] = [];
    for (const [qn, text, p] of Q) recs.push(await watch(client, text, p, qn, { onError: (e: any) => errs.push(`${qn}: ${e?.code ?? ""} ${String(e?.message).slice(0, 90)}`) }));
    await settle(recs); await sleep(300);
    const s0 = await server(); const tDdl = performance.now(); let stmtErr = null;
    try { await admin.unsafe(stmt); } catch (e: any) { stmtErr = e.message; }
    const s1 = await server();
    await sleep(500);
    let probeErr = null;
    try {
      const cols = (await admin.unsafe("select attname from pg_attribute where attrelid = 'd'::regclass and attnum > 0 and not attisdropped")).map((r: any) => r.attname);
      const vc = cols.includes("val") ? "val" : cols.includes("val2") ? "val2" : null;
      if (vc) await admin.unsafe(`update d set ${vc} = ${vc} ${name.includes("text") ? "|| '!'" : "+ 1"} where id = 3`); else await admin.unsafe("update d set grp = grp where id = 3");
      await admin.unsafe(`insert into d (id, user_id, grp${vc ? ", " + vc : ""}) values (1001, 3, 1${vc ? ", 7" : ""})`);
    } catch (e: any) { probeErr = String(e.message).slice(0, 90); }
    await sleep(1500);
    const per = await Promise.all(recs.map(async (r, i) => {
      const [qn, text, p] = Q[i]!; let matches: boolean | string = "n/a";
      try { const fresh = await admin.unsafe(text, p as any[]); matches = JSON.stringify([...(fresh as any)].map((x: any) => JSON.stringify(Object.values(x).map(String))).sort()) === JSON.stringify([...(r.live.data as any[])].map((x) => JSON.stringify(Object.values(x).map(String))).sort()); } catch (e: any) { matches = `select fails: ${String(e.message).slice(0, 60)}`; }
      const bs = r.batches.filter((b) => b.t > tDdl);
      return { q: qn, status: r.live.status, batches: bs.map((b) => `${b.resynced ? "resynced" : "batch"}(${b.n})@${Math.round(b.t - tDdl)}ms`).join(" ") || "-", matchesSelect: matches, cols: r.live.data?.[0] ? Object.keys(r.live.data[0]).join(",") : "" };
    }));
    const step = { name, stmt, stmtErr, probeErr, counters: diff(s0, await server()), countersDuringDdl: diff(s0, s1), per, errors: errs };
    out.steps.push(step);
    process.stderr.write(`ddl ${name}: ${JSON.stringify(step.counters)} ${per.map((x) => `${x.q}:${x.status}:${x.matchesSelect}`).join(" ")} ${errs.join(" | ")}\n`);
    await closeAll(recs); await client.end();
  }
  await admin.unsafe("drop table if exists d cascade; drop table if exists d_renamed cascade; drop table if exists dc cascade");
  emit(out);
}

async function blast() {
  const out: any = { section: "blast", N: 1000, steps: [] };
  await admin.unsafe("drop table if exists d; create table d (id int primary key, v int); insert into d select g, g from generate_series(1,10) g; drop table if exists zz; drop table if exists d2; create table d2 (id int primary key, v int)");
  const client = postgres(url, { max: 4, onnotice: () => {}, ...onStandby });
  const recs: Rec[] = []; for (let u = 0; u < 1000; u++) recs.push(await watch(client, "select id, user_id, val from items where user_id = $1", [u]));
  const dRec = await watch(client, "select id, v from d where id < $1", [5]); const rRec = await watch(client, "select id, score from ritems where id < $1", [5]);
  await settle([...recs, dRec, rRec]);
  const steps: [string, string][] = [
    ["create table (unrelated, new)", "create table zz (id int primary key)"], ["create index on unwatched table d2", "create index on d2 (v)"],
    ["alter unwatched table d2 add column", "alter table d2 add column w int"], ["truncate unwatched d2", "truncate d2"],
    ["create function", "create or replace function f_noop() returns int language sql as 'select 1'"], ["create index on watched table d", "create index on d (v)"],
    ["alter watched table items set (fillfactor)", "alter table items set (fillfactor = 90)"], ["comment on watched table d", "comment on table d is 'x'"],
    ["grant select on watched table d", "grant select on d to public"],
  ];
  for (const [name, stmt] of steps) {
    const all = [...recs, dRec, rRec]; const b0 = all.map((r) => r.batches.length);
    const s0 = await server(); const w = s0.worker; const c0 = cpu(w);
    let notLiveMax = 0; let stop = false; const watcher = (async () => { while (!stop) { notLiveMax = Math.max(notLiveMax, all.filter((r) => r.live.status !== "live").length); await sleep(10); } })();
    await admin.unsafe(stmt);
    // a write right after, to one items subscriber: how long until it lands
    const u = rand(1000); const tx = await commit((t) => t.unsafe("update items set val = val + 1 where id = $1", [rowOf(u)])); const at = await arrival(recs[u]!, tx.txid, 60000);
    await sleep(1000); stop = true; await watcher;
    const s1 = await server();
    out.steps.push({ name, stmt, counters: diff(s0, s1), workerCpuMs: Math.round((cpu(w) - c0) * 1000), maxNotLive: notLiveMax, subscribersWithNewBatches: all.filter((r, i) => r.batches.length > b0[i]!).length, resyncedBatches: all.reduce((a, r, i) => a + r.batches.slice(b0[i]).filter((b) => b.resynced).length, 0), writeAfterAckToDeliverMs: at == null ? null : Math.round((at - tx.tAck) * 100) / 100 });
    process.stderr.write(`blast ${name}: ${JSON.stringify(out.steps.at(-1))}\n`);
  }
  await closeAll([...recs, dRec, rRec]); await client.end();
  await admin.unsafe("drop table if exists zz; drop table if exists d2; drop table if exists d; drop function if exists f_noop(); alter table items reset (fillfactor)");
  emit(out);
}

await seed();
// A standby subscribes to the tables once it has replayed them.
if (watchUrl) {
  const lsn = (await admin.unsafe("select pg_current_wal_lsn()::text as l"))[0]!.l as string;
  while (!(await workerDb.unsafe("select pg_last_wal_replay_lsn() >= $1::pg_lsn as ok", [lsn]))[0]!.ok) await sleep(10);
}
for (const s of sections) {
  const [name, arg] = s.split(":");
  try {
    if (name === "eq") await eq(Number(arg));
    else if (name === "range") await range(Number(arg));
    else if (name === "dup") await dup();
    else if (name === "agg") await agg();
    else if (name === "shapes") await shapes();
    else if (name === "throughput") await throughput();
    else if (name === "partB") await partB();
    else if (name === "ddl") await ddl();
    else if (name === "blast") await blast();
  } catch (e: any) { emit({ section: s, error: String(e?.stack ?? e).slice(0, 2000) }); }
}
await admin.end();
if (workerDb !== admin) await workerDb.end();
process.exit(0);
