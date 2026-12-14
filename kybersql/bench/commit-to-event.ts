// Commit to event, per shape: the time from a write's acknowledgement to the delivery that names its commit, read from
// kybersql's "kybersql:live" trace. The shapes are Neon's stress probe's (A1 equality fan-out, A4 per-tenant aggregates,
// sustained writes over 100 subscriptions) and four of a client's own mix: one cheap query alone; a cheap query beside an
// expensive one on another table; a cheap and an expensive query that every commit reaches; and a cheap and a medium one
// that every commit reaches, at a rate where the medium one's share puts it off. KYBER_TEST_PG names a throwaway database
// with kyber created; SHAPES picks some (cheap,separate,shared,medium,a1,a4,sustained).
import diagnostics from "node:diagnostics_channel";
import { setTimeout as sleep } from "node:timers/promises";
import { Postgres } from "../test/reference/index.ts";

const url = process.env.KYBER_TEST_PG;
if (!url) throw new Error("Set KYBER_TEST_PG to a throwaway database");
const shapes = new Set((process.env.SHAPES ?? "cheap,separate,shared,medium,a1,a4,sustained").split(","));

// Every delivery that changed something, by commit: when, to which statement, and in which publication. The driver hands
// out one publication's deliveries in one task of the event loop, and reads the next publication in a later one.
const arrivals = new Map<string, { at: number; query: string; task: number }[]>();
let task = 0;
let inTask = false;
diagnostics.subscribe("kybersql:live", (m) => {
  const e = m as { event: string; query: string; events: number; txids: readonly string[] };
  if (e.event !== "delivery" || e.events === 0) return;
  const at = performance.now();
  if (!inTask) {
    inTask = true;
    task++;
    setImmediate(() => (inTask = false));
  }
  for (const t of e.txids) {
    let list = arrivals.get(t);
    if (!list) arrivals.set(t, (list = []));
    list.push({ at, query: e.query, task });
  }
});
/** How many publications a commit's deliveries came in. */
const publicationsOf = (txid: string) => new Set((arrivals.get(txid) ?? []).map((a) => a.task)).size;

const pct = (xs: number[], p: number) => (xs.length ? [...xs].sort((a, b) => a - b)[Math.min(xs.length - 1, Math.floor(xs.length * p))]! : NaN);
const ms = (x: number) => Number(x.toFixed(2));
const summary = (xs: number[]) => ({ n: xs.length, p50: ms(pct(xs, 0.5)), p95: ms(pct(xs, 0.95)), p99: ms(pct(xs, 0.99)), max: ms(Math.max(...xs)) });
const report = (shape: string, fields: Record<string, unknown>) => console.log(JSON.stringify({ shape, ...fields }));

const writer = new Postgres(url, { max: 40 });
await writer.query("drop table if exists items, big");
await writer.query("create table items (id int primary key, user_id int not null, tenant_id int not null, grp int not null, val int not null, other text not null default 'x')");
await writer.query("insert into items select g, g % 1000, g % 100, g % 7, 0 from generate_series(1, 5000) g");
await writer.query("create index on items (user_id)");
await writer.query("create index on items (tenant_id)");
await writer.query("create table big (id int primary key, val int not null)");
await writer.query("insert into big select g, 0 from generate_series(1, 100000) g");
await writer.query("vacuum analyze items, big");

/** A write, acknowledged: its transaction id and when its reply came. */
async function write(text: string, params: unknown[] = []): Promise<{ txid: string; ack: number }> {
  const [row] = (await writer.query<{ x: string }>(`with w as (${text} returning 1) select pg_current_xact_id()::text as x from (select count(*) from w) c`, params)) as [{ x: string }];
  return { txid: row.x, ack: performance.now() };
}

/** Until every one of `count` deliveries naming this commit has come, or `ms` has passed. */
async function delivered(txid: string, count = 1, wait = 5000, query?: string): Promise<number[]> {
  const until = performance.now() + wait;
  for (;;) {
    const got = (arrivals.get(txid) ?? []).filter((a) => query === undefined || a.query === query).map((a) => a.at);
    if (got.length >= count || performance.now() > until) return got;
    await sleep(1);
  }
}

/** The server's execution time of a statement, the median of five. */
async function cost(text: string, params: unknown[]): Promise<number> {
  const times: number[] = [];
  for (let i = 0; i < 5; i++) {
    const rows = (await writer.query<{ "QUERY PLAN": string }>(`explain (analyze, timing off) ${text}`, params)) as { "QUERY PLAN": string }[];
    times.push(Number(/Execution Time: ([\d.]+)/.exec(rows.at(-1)!["QUERY PLAN"])![1]));
  }
  return pct(times, 0.5);
}

/** A generate_series bound that takes the statement to about `target` ms. */
async function calibrate(text: (n: number) => string, params: unknown[], target: number): Promise<number> {
  let n = 1000;
  for (let i = 0; i < 6; i++) {
    const t = await cost(text(n), params);
    n = Math.max(100, Math.round((n * target) / Math.max(t, 0.05)));
  }
  return n;
}

const cheapText = "select id, user_id, val from items where user_id = $1";

/** One cheap query alone on its client: closed loop (each write waits for its event), then 100 writes a second. */
async function cheap() {
  const client = new Postgres(url!, { max: 2 });
  const live = await client.watch(cheapText, [1]);
  const closed: number[] = [];
  for (let i = 0; i < 200; i++) {
    const { txid, ack } = await write("update items set val = val + 1 where id = 1001");
    const [at] = await delivered(txid);
    if (at !== undefined) closed.push(at - ack);
  }
  const open = await openLoop(100, 10_000, () => write("update items set val = val + 1 where id = 1001"), (txid) => delivered(txid, 1, 5000, cheapText));
  report("cheap alone", { closed: summary(closed), open100: summary(open.lat), lost: open.lost });
  await live.close();
  await client.end();
}

/** Writes at `rate` a second for `duration` ms, each as its own request; the latency of each to its first matching delivery. */
async function openLoop(rate: number, duration: number, one: () => Promise<{ txid: string; ack: number }>, arrive: (txid: string, ack: number) => Promise<number[]>) {
  const lat: number[] = [];
  let lost = 0;
  const pending: Promise<void>[] = [];
  const t0 = performance.now();
  for (let i = 0; performance.now() - t0 < duration; i++) {
    pending.push(
      one().then(async ({ txid, ack }) => {
        const [at] = await arrive(txid, ack);
        if (at === undefined) lost++;
        else lat.push(at - ack);
      }),
    );
    const next = t0 + ((i + 1) * 1000) / rate;
    await sleep(Math.max(0, next - performance.now()));
  }
  await Promise.all(pending);
  return { lat, lost };
}

/** A cheap query and an expensive one on another table, on one client: the cheap one's writes never reach the expensive one. */
async function separate() {
  const n = await calibrate((n) => `select count(*)::int as n, sum(b.val)::int as s from big b, generate_series(1, ${n}) g where b.id <= 10 and g > 0`, [], 25);
  const expensive = `select count(*)::int as n, sum(b.val)::int as s from big b, generate_series(1, ${n}) g where b.id <= 10 and g > 0`;
  const client = new Postgres(url!, { max: 2 });
  const a = await client.watch(cheapText, [2]);
  const e = await client.watch(expensive, []);
  let stop = false;
  const background = (async () => {
    while (!stop) {
      await write("update big set val = val + 1 where id = 1");
      await sleep(100);
    }
  })();
  const open = await openLoop(100, 10_000, () => write("update items set val = val + 1 where id = 1002"), (txid) => delivered(txid, 1, 5000, cheapText));
  stop = true;
  await background;
  report("cheap beside expensive, other table", { expensiveMs: ms(await cost(expensive, [])), cheap: summary(open.lat), lost: open.lost });
  await a.close();
  await e.close();
  await client.end();
}

/** A cheap and an expensive query that every commit reaches, on one client: the expensive one has its own turn. */
async function shared() {
  const text = (n: number) => `select count(*)::int as n, max(i.val) as v from items i, generate_series(1, ${n}) g where i.user_id = $1 and g > 0`;
  const n = await calibrate(text, [3], 25);
  const client = new Postgres(url!, { max: 2 });
  const a = await client.watch(cheapText, [3]);
  const e = await client.watch(text(n), [3]);
  const both: number[] = [];
  const open = await openLoop(20, 10_000, () => write("update items set val = val + 1 where id = 1003"), async (txid) => {
    const got = await delivered(txid, 1, 5000, cheapText);
    const late = await delivered(txid, 1, 5000, text(n));
    if (got[0] !== undefined && late[0] !== undefined) both.push(late[0] - got[0]);
    return got;
  });
  report("cheap and expensive, one commit", { expensiveMs: ms(await cost(text(n), [3])), cheap: summary(open.lat), expensiveAfterCheap: summary(both), lost: open.lost });
  await a.close();
  await e.close();
  await client.end();
}

/**
 * A cheap and a medium query that every commit reaches, on one client, at 100 commits a second: the medium one's share
 * puts it off. MEDIUM_MS lists the medium query's costs, and TOGETHER the cheap query's `together` (true, false or
 * both); `gap` is how long after the cheap query's event the medium one's came, per commit.
 */
async function medium() {
  const text = (n: number) => `select count(*)::int as n, max(i.val) as v from items i, generate_series(1, ${n}) g where i.user_id = $1 and g > 0`;
  const [{ share }] = (await writer.query<{ share: string }>("select current_setting('kyber.rerun_max_share') as share")) as [{ share: string }];
  const runs = (process.env.MEDIUM_MS ?? "4").split(",").flatMap((target) => (process.env.TOGETHER ?? "true").split(",").map((together) => ({ target: Number(target), together: together === "true" })));
  for (const { target, together } of runs) {
    const n = await calibrate(text, [4], target);
    const client = new Postgres(url!, { max: 2 });
    const a = await client.watch(cheapText, [4], { together });
    const m = await client.watch(text(n), [4]);
    const late: number[] = [];
    const gap: number[] = [];
    let joint = 0;
    let commits = 0;
    const open = await openLoop(100, 10_000, () => write("update items set val = val + 1 where id = 1004"), async (txid, ack) => {
      const got = await delivered(txid, 1, 5000, cheapText);
      const [after] = await delivered(txid, 1, 5000, text(n));
      commits++;
      if (after !== undefined) late.push(after - ack);
      if (got[0] !== undefined && after !== undefined) gap.push(after - got[0]);
      if (got[0] !== undefined && after !== undefined && publicationsOf(txid) === 1) joint++;
      return got;
    });
    report("cheap and medium, one commit, 100/s", { share: Number(share), together, mediumMs: ms(await cost(text(n), [4])), cheap: summary(open.lat), medium: summary(late), gap: summary(gap), joint: `${joint}/${commits}`, lost: open.lost });
    await a.close();
    await m.close();
    await client.end();
  }
}

/** Neon's A1: N equality subscriptions, one per user, at most 250 per client. */
async function a1() {
  for (const N of [10, 100, 1000]) {
    const clients = Array.from({ length: Math.ceil(N / 250) }, () => new Postgres(url!, { max: 4 }));
    const t0 = performance.now();
    const lives = await Promise.all(Array.from({ length: N }, (_, u) => clients[Math.floor(u / 250)]!.watch(cheapText, [u])));
    const live = performance.now() - t0;
    const one: number[] = [];
    for (let i = 0; i < 40; i++) {
      const u = (i * 7919) % N;
      const { txid, ack } = await write("update items set val = val + 1 where id = $1", [u === 0 ? 1000 : u]);
      const [at] = await delivered(txid);
      if (at !== undefined) one.push(at - ack);
    }
    const firsts: number[] = [];
    const lasts: number[] = [];
    // A1_REACH: how many of the first client's queries each multi-row commit reaches (100, Neon's; 250 at most, one client's).
    const reach = Math.min(N, Number(process.env.A1_REACH ?? 100), 250);
    const publications: number[] = [];
    for (let i = 0; i < 20; i++) {
      const ids = Array.from({ length: reach }, (_, u) => (u === 0 ? 1000 : u) + 1000 * (i % 5));
      const { txid, ack } = await write("update items set val = val + 1 where id = any($1::int[])", [ids]);
      const got = await delivered(txid, reach, 10_000);
      firsts.push(Math.min(...got) - ack);
      lasts.push(Math.max(...got) - ack);
      publications.push(publicationsOf(txid));
    }
    report("A1 equality fan-out", { N, clients: clients.length, subscribeAllMs: ms(live), oneSubscriber: summary(one), txFirstP50: ms(pct(firsts, 0.5)), txLastP50: ms(pct(lasts, 0.5)), txReach: reach, inOne: `${publications.filter((p) => p === 1).length}/${publications.length}`, publicationsMax: Math.max(...publications) });
    await Promise.all(lives.map((l) => l.close()));
    await Promise.all(clients.map((c) => c.end()));
  }
}

/** Neon's A4: a per-tenant aggregate for 100 tenants, each write checked against a fresh SELECT. */
async function a4() {
  const text = "select grp, count(*)::int as n, sum(val)::int as s from items where tenant_id = $1 group by grp";
  const client = new Postgres(url!, { max: 4 });
  const lives = await Promise.all(Array.from({ length: 100 }, (_, t) => client.watch<{ grp: number; n: number; s: number }>(text, [t])));
  const check = async (tenant: number) => {
    const fresh = await writer.query<{ grp: number; n: number; s: number }>(text, [tenant]);
    const sort = (rows: readonly { grp: number }[]) => JSON.stringify([...rows].sort((a, b) => a.grp - b.grp));
    return sort(lives[tenant]!.data) === sort(fresh);
  };
  let nextId = 100_000;
  const cases: [string, number, (i: number) => [string, unknown[], number[]]][] = [
    ["update val, 1 tenant", 15, (i) => ["update items set val = val + 1 where tenant_id = $1", [i % 100], [i % 100]]],
    ["update val, 50 tenants in one tx", 8, () => ["update items set val = val + 1 where tenant_id < 50 and id % 50 = tenant_id % 50", [], Array.from({ length: 50 }, (_, t) => t)]],
    ["insert into 1 tenant", 15, (i) => ["insert into items values ($1, 0, $2, 3, 1)", [nextId++, i % 100], [i % 100]]],
    ["delete from 1 tenant", 15, (i) => ["delete from items where id = (select max(id) from items where tenant_id = $1 and id >= 100000)", [i % 100], [i % 100]]],
    ["move a row between groups", 15, (i) => ["update items set grp = (grp + 1) % 7 where id = (select min(id) from items where tenant_id = $1)", [i % 100], [i % 100]]],
  ];
  for (const [name, count, make] of cases) {
    const firsts: number[] = [];
    const lasts: number[] = [];
    let equal = 0;
    let checked = 0;
    for (let i = 0; i < count; i++) {
      const [sqlText, params, tenants] = make(i);
      const { txid, ack } = await write(sqlText, params);
      const got = await delivered(txid, tenants.length, 10_000);
      if (got.length) {
        firsts.push(Math.min(...got) - ack);
        lasts.push(Math.max(...got) - ack);
      }
      await Promise.all(tenants.map((t) => lives[t]!.awaitTxId(txid)));
      for (const t of tenants) {
        checked++;
        if (await check(t)) equal++;
      }
    }
    report("A4 aggregate", { write: name, n: count, first: summary(firsts), lastP50: ms(pct(lasts, 0.5)), equal: `${equal}/${checked}` });
  }
  await Promise.all(lives.map((l) => l.close()));
  await client.end();
}

/** Neon's sustained writes: 100 equality subscriptions on one client, writers at 20, 100 and 250 commits a second for 15 s. */
async function sustained() {
  const client = new Postgres(url!, { max: 4 });
  const lives = await Promise.all(Array.from({ length: 100 }, (_, u) => client.watch(cheapText, [u])));
  for (const rate of [20, 100, 250]) {
    let k = 0;
    const open = await openLoop(rate, 15_000, () => {
      const u = (k++ * 37) % 100;
      return write("update items set val = val + 1 where id = $1", [(u === 0 ? 1000 : u) + 1000 * (k % 5)]);
    }, (txid) => delivered(txid, 1, 10_000));
    report("sustained, 100 subscriptions", { rate, achieved: Math.round(open.lat.length / 15), latency: summary(open.lat), lost: open.lost });
  }
  await Promise.all(lives.map((l) => l.close()));
  await client.end();
}

const all: [string, () => Promise<void>][] = [["cheap", cheap], ["separate", separate], ["shared", shared], ["medium", medium], ["a1", a1], ["a4", a4], ["sustained", sustained]];
for (const [name, run] of all) if (shapes.has(name)) await run();
await writer.end();
