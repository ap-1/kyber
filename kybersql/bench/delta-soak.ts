// The delta path under sustained writes: per-owner single rows and small lists, every write a row
// entering, leaving, moving within or changing in a result, the worker's digests and delivery numbers
// checked by the client and its built results held against runs each few seconds. Every live result
// must end equal to a fresh run, with no repair and no mismatch, most of it applied rather than rerun.
//
// FEEDS (10) live feeds over the whole table, on the primary, in five orders, each loading pages every two seconds while the writers run, must end a prefix of a fresh run.
// SOAK_PG names a database of a server with kyber preloaded, the extension created in it; its `delta_soak` tables are its own. SOAK_SECONDS (120), OWNERS (2000), WRITERS (8).
// SOAK_WINDOWS=1 also watches the first three rows of each of four adjacent owners, under REPLICA IDENTITY FULL; SOAK_FULL=1 sets that identity alone.
// KYBER_TEST_LIVE names a physical standby for the subscriptions and worker counts.
import { standbyFor } from "../test/standby.ts";
import postgres, { type LiveFeed, Postgres } from "../src/index.ts";

const url = process.env.SOAK_PG;
if (!url) throw new Error("SOAK_PG names no database");
const seconds = Number(process.env.SOAK_SECONDS ?? 120);
const owners = Number(process.env.OWNERS ?? 2000);
const writers = Number(process.env.WRITERS ?? 8);
const db = new URL(url).pathname.slice(1);
const admin = new Postgres(url, { max: 4 });
const replica = standbyFor(url);
const worker = replica?.worker ?? admin;
const server = async () => JSON.parse(((await worker.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s) as Record<string, number>;

await admin.query(`alter database ${db} set kyber.delta_check_seconds = 5`);
// Four shapes per owner, each row's key and sort values and each read set held: past the default kyber.max_worker_memory at the default owners.
await admin.query(`alter database ${db} set kyber.max_worker_memory = '512MB'`);
await worker.query("select pg_terminate_backend(pid) from pg_stat_activity where application_name = 'kyber worker' and datname = current_database()");
await new Promise((r) => setTimeout(r, 500));
await admin.query("drop table if exists delta_soak");
await admin.query("create table delta_soak (id int primary key, owner int not null, rank int, title text not null, big text, n int not null default 0)");
await admin.query("alter table delta_soak alter big set storage external");
if (process.env.SOAK_WINDOWS || process.env.SOAK_FULL) await admin.query("alter table delta_soak replica identity full");
await admin.query("create index on delta_soak (owner)");
await admin.query(`insert into delta_soak select g, g % ${owners}, case when g % 3 > 0 then g % 50 end, 't' || g, case when g % 200 = 0 then repeat('b', 8000) end from generate_series(1, ${owners * 10}) g`);
await admin.query("analyze delta_soak");

const shapes: { text: string; param: (o: number) => number; key?: (r: { id: number }) => number }[] = [
  { text: "select id, owner, n from delta_soak where id >= $1 and id < $1::int + 10 order by id", param: (o) => o * 10 + 1, key: (r) => r.id },
  { text: "select id, owner, title, n from delta_soak where id = $1", param: (o) => o * 10 + 1 },
  { text: "select id, title, n from delta_soak where owner = $1 order by id", param: (o) => o, key: (r) => r.id },
  { text: "select id, rank, n from delta_soak where owner = $1 and rank is not null order by rank desc nulls last, id", param: (o) => o, key: (r) => r.id },
  { text: "select id, rank, n from delta_soak where owner = $1 order by rank desc nulls last, id limit 3", param: (o) => o, key: (r) => r.id },
];
if (process.env.SOAK_WINDOWS) shapes.push({
  text: `select id, owner, rn, total from (
           select id, owner, row_number() over (partition by owner order by rank desc nulls last, id)::int as rn,
                  sum(n) over (partition by owner)::int as total
             from delta_soak where owner between $1::int and $1::int + 3
         ) s where rn <= 3 order by owner, rn`,
  param: (o) => o, key: (r) => r.id,
});
await replica?.replayed(admin);
const clients = [new Postgres(url, { max: 4, ...(replica && { watchUrl: replica.url }) })];
const lives = await Promise.all(Array.from({ length: owners }, (_, o) => shapes.map((s) => clients[0]!.watch<{ id: number }>(s.text, [s.param(o)], s.key ? { key: s.key } : {}))).flat());
await Promise.all(lives.map((l) => l.sync({ timeout: 300_000 })));
// Each with the key a feed breaks ties by, in its last sort item's direction, for the fresh run it is held to.
const feedTexts = [
  ["select id, owner, rank, title, n from delta_soak", " order by id"],
  ["select id, rank, n from delta_soak order by rank desc nulls last", ", id desc"],
  ["select id, owner, title from delta_soak order by owner, title", ", id"],
  ["select id, title, n, length(big) as bl from delta_soak where owner < 100 order by n desc, id", ""],
  ["select id, rank from delta_soak where rank is not null order by rank", ", id"],
] as const;
const sql = replica ? undefined : postgres(url, { max: 4 });
const feeds: { text: string; check: string; feed: LiveFeed<Record<string, unknown>> }[] = sql
  ? await Promise.all(Array.from({ length: Number(process.env.FEEDS ?? 10) }, async (_, i) => {
      const [text, tie] = feedTexts[i % feedTexts.length]!;
      return { text, check: text + tie, feed: await sql.feed<Record<string, unknown>>(text, { pageSize: 50 + 50 * (i % 4) }) };
    }))
  : [];
const start = await server();
console.log(`${lives.length} live queries, ${start.delta_queries} on the path; ${feeds.length} feeds`);

let stop = false;
let writes = 0;
const random = (seed: number) => {
  let state = seed | 0;
  return (n: number) => {
    state = (state + 0x6d2b79f5) | 0;
    let t = Math.imul(state ^ (state >>> 15), 1 | state);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) % n;
  };
};
const writer = async (seed: number) => {
  const w = new Postgres(url, { max: 1 });
  const rand = random(seed);
  const ids = owners * 11;
  const one = async (q: { query: typeof w.query }) => {
    const id = 1 + rand(ids);
    switch (rand(8)) {
      case 0:
        return q.query("insert into delta_soak (id, owner, rank, title) values ($1, $2, $3, 'new') on conflict (id) do update set n = delta_soak.n + 1", [id, rand(owners), rand(50)]);
      case 1:
        return q.query("update delta_soak set owner = $2 where id = $1", [id, rand(owners)]);
      case 2:
        return q.query("update delta_soak set rank = $2 where id = $1", [id, rand(3) === 0 ? null : rand(50)]);
      case 3:
        return q.query("update delta_soak set title = title || '.', n = n + 1 where id = $1", [id]);
      case 4:
        return q.query("delete from delta_soak where id = $1", [id]);
      case 5:
        return q.query("update delta_soak set id = $2 where id = $1 and not exists (select 1 from delta_soak where id = $2)", [id, 1 + rand(ids)]);
      case 6:
        return q.query("update delta_soak set big = repeat('c', 8000 + $2) where id = $1", [id, rand(1000)]);
      default:
        return q.query("update delta_soak set n = n + 1 where id = $1", [id]);
    }
  };
  while (!stop) {
    try {
      if (rand(5) === 0) {
        const x = await w.transaction(async (tx) => {
          await one(tx); await one(tx); await one(tx);
          return (await tx.query<{ x: string }>("select pg_current_xact_id()::text as x"))[0]!.x;
        });
        await lives[rand(lives.length)]!.awaitTxId(x, { timeout: 300_000 });
      }
      else await one(w);
      writes++;
    } catch (e) {
      if (!/deadlock|duplicate key/.test((e as Error).message)) throw e;
    }
  }
  await w.end();
};
const running = Array.from({ length: writers }, (_, i) => writer(1000 + i));
const loader = setInterval(() => { for (const { feed } of feeds) if (!feed.complete && feed.data.length < 3000) void feed.loadMore().catch(() => {}); }, 2000);
const started = performance.now();
const monitor = setInterval(async () => {
  const s = await server();
  console.log(`t=${Math.round((performance.now() - started) / 1000)}s writes=${writes} deltas=${s.deltas! - start.deltas!} reruns=${s.reruns! - start.reruns!} breaks=${s.delta_breaks} checks=${s.delta_checks} mismatches=${s.delta_mismatches}`);
}, 30_000);
await new Promise((r) => setTimeout(r, seconds * 1000));
stop = true;
await Promise.all(running);
clearInterval(monitor);
clearInterval(loader);
await Promise.all(lives.map((l) => l.sync({ timeout: 300_000 })));
let mismatches = 0;
let i = 0;
for (let o = 0; o < owners; o++)
  for (const s of shapes) {
    const fresh = JSON.stringify(await admin.query(s.text, [s.param(o)]));
    if (JSON.stringify(lives[i++]!.data) !== fresh) mismatches++;
  }
let feedMismatches = 0;
for (const { text, check, feed } of feeds) {
  const fresh = await feed.sync({ timeout: 300_000 }).then(() => sql!.unsafe(check), (e: Error) => e);
  if (fresh instanceof Error || JSON.stringify(feed.data) !== JSON.stringify([...fresh].slice(0, feed.data.length))) {
    feedMismatches++;
    console.log(`feed ${text}: ${fresh instanceof Error ? fresh.message : `${feed.data.length} rows loaded differ from a fresh run's first`}`);
  }
}
const repairs = lives.reduce((n, l) => n + l.repairCount, 0);
const end = await server();
const deltas = end.deltas! - start.deltas!;
const reruns = end.reruns! - start.reruns!;
console.log(`writes ${writes} in ${seconds} s; deltas ${deltas}, reruns ${reruns}, breaks ${end.delta_breaks}, checks ${end.delta_checks}; mismatches ${mismatches} of ${lives.length} results, repairs ${repairs}, the checks' mismatches ${end.delta_mismatches}; feeds ${feeds.length} loaded ${feeds.reduce((n, f) => n + f.feed.data.length, 0)}, their mismatches ${feedMismatches}, events ${end.feed_events! - start.feed_events!}, refills ${end.feed_refills! - start.feed_refills!}, resets ${end.feed_resets! - start.feed_resets!}, the checks' ${end.feed_mismatches! - start.feed_mismatches!}; evictions ${end.evictions! - start.evictions!}`);
await Promise.all(feeds.map((f) => f.feed.close()));
await sql?.end();
await Promise.all(lives.map((l) => l.close()));
await Promise.all(clients.map((c) => c.end()));
await admin.query(`alter database ${db} reset kyber.delta_check_seconds`);
await admin.query("drop table delta_soak");
await replica?.worker.end();
await admin.end();
if (mismatches > 0 || repairs > 0 || end.delta_mismatches! > 0 || feedMismatches > 0 || end.feed_mismatches! > start.feed_mismatches!) process.exit(1);
process.exit(0);
