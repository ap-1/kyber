// Commit-to-delivery latency of ephemeral state at rising write rates: writers upsert rows stamped with the time they were
// sent, live queries watch them, and each row a batch delivers is timed from its stamp. One table per run, of a kind:
//
//   unlogged   an unlogged table kyber.track tracks
//   logged     a plain table
//   window     a plain table with a loss window (--window, 50 ms by default; the preload is needed)
//   coalesced  a plain table whose writes coalesce over its loss window (the preload is needed)
//
//   env -u NODE_COMPAT nub bench/ephemeral.ts --url <a throwaway server's database> --table unlogged [--rates 50,200,1000,5000]
//     [--seconds 10] [--writers 8] [--keys 200] [--rooms 8] [--queries 8] [--rows 1] [--window 50] [--out <file.jsonl>]
//     [--watch-url <a standby of that server>]
//
// --watch-url runs the live queries on a standby, as Kyberbase does, while the writers write to the primary.
//
// Each rate step prints one line: the writes it asked for and made, each write's own commit time, and the delivery
// latency of what the live queries showed (p50, p99, max), with the gap between one query's batches. A step whose writers
// fall more than a tenth behind, or whose deliveries fall a second behind, is where the configuration falls over.
import { appendFileSync } from "node:fs";
import { parseArgs } from "node:util";
import { type LiveQuery } from "../src/index.ts";
import { Postgres } from "../test/reference/index.ts";

const { values: args } = parseArgs({
  options: {
    url: { type: "string" },
    table: { type: "string", default: "unlogged" },
    rates: { type: "string", default: "50,200,1000,5000" },
    seconds: { type: "string", default: "10" },
    writers: { type: "string", default: "8" },
    keys: { type: "string", default: "200" },
    rooms: { type: "string", default: "8" },
    queries: { type: "string", default: "8" },
    rows: { type: "string", default: "1" },
    window: { type: "string", default: "50" },
    out: { type: "string" },
    "watch-url": { type: "string" },
    "probe-client": { type: "string", default: "shared" },
  },
});
const kind = args.table!;
if (!["unlogged", "logged", "window", "coalesced"].includes(kind)) throw new Error(`--table is unlogged, logged, window or coalesced, not ${kind}`);
const writersN = Number(args.writers);
const keys = Number(args.keys);
const rooms = Number(args.rooms);
const rowsPer = Number(args.rows);
const now = () => performance.timeOrigin + performance.now();
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const pct = (xs: number[], p: number) => {
  if (!xs.length) return NaN;
  const s = Float64Array.from(xs).sort();
  return s[Math.min(s.length - 1, Math.floor(s.length * p))]!;
};
const r1 = (n: number) => Math.round(n * 10) / 10;

type Row = { id: number; room: number; x: number; sent: number };
const admin = new Postgres(args.url!, { max: 2 });
const writer = new Postgres(args.url!, { max: writersN });
const reader = new Postgres(args["watch-url"] ?? args.url!, { max: 4 });
// --probe-client own subscribes the mid-step probes from a client of their own, so on a channel no other live query fills.
const prober = new Postgres(args["watch-url"] ?? args.url!, { max: 2 });
const server = async () => JSON.parse((await admin.query<{ s: string }>("select kyber.server() as s"))[0]!.s);

await admin.query("drop table if exists eph");
await admin.query(`create ${kind === "unlogged" ? "unlogged " : ""}table eph (id int primary key, room int not null, x int not null, sent float8 not null)`);
await admin.query("create index on eph (room)");
await admin.query(`insert into eph select g, g % ${rooms}, 0, 0 from generate_series(1, ${keys}) g`);
if (kind === "unlogged") await admin.query("select kyber.track('eph')");
if (kind === "window") await admin.query(`select kyber.loss_window('eph', '${args.window} ms')`);
if (kind === "coalesced") await admin.query(`select kyber.loss_window('eph', '${args.window} ms', coalesced => true)`);
const info = await server();
const settings = Object.fromEntries((await admin.query<{ name: string; setting: string }>("select name, setting from pg_settings where name in ('wal_writer_delay', 'synchronous_commit', 'shared_preload_libraries', 'server_version', 'max_wal_senders')")).map((r) => [r.name, r.setting]));
console.log(JSON.stringify({ table: kind, preloaded: info.preloaded, ...settings, ...(args["watch-url"] ? { standby: true } : {}) }));

// Live queries: half of them a room's rows, keyed; one the whole table, keyed; the rest unkeyed counts and sums.
const lat: number[] = [];
const gaps: number[] = [];
let delivered = 0;
let batches = 0;
const lives: LiveQuery<any>[] = [];
const queries = Number(args.queries);
for (let q = 0; q < queries; q++) {
  let live: LiveQuery<any>;
  if (q === 0) live = await reader.watch<Row>("select id, room, x, sent from eph order by id", [], { key: (r: Row) => r.id });
  else if (q % 2 === 1) live = await reader.watch<Row>("select id, room, x, sent from eph where room = $1::int order by id", [q % rooms], { key: (r: Row) => r.id });
  else live = await reader.watch<{ n: number; s: number }>("select count(*)::int as n, max(sent) as s from eph where room = $1::int", [q % rooms]);
  lives.push(live);
  const timed = q === 0 || q % 2 === 1;
  void (async () => {
    let last = 0;
    try {
      for await (const b of live.batches()) {
        const t = now();
        batches++;
        if (q === 0) {
          if (last) gaps.push(t - last);
          last = t;
        }
        if (!timed) continue;
        for (const e of b.events as { kind: string; row: Row }[]) {
          if (e.kind === "removed" || !e.row.sent) continue;
          lat.push(t - e.row.sent);
          delivered++;
        }
      }
    } catch {}
  })();
}
await Promise.all(lives.map((l) => l.sync()));

const upsert = `insert into eph (id, room, x, sent) select id, room, x, sent from unnest($1::int[], $2::int[], $3::int[], $4::float8[]) as u(id, room, x, sent) on conflict (id) do update set room = excluded.room, x = excluded.x, sent = excluded.sent`;
let seq = 0;
for (const rate of args.rates!.split(",").map(Number)) {
  lat.length = 0;
  gaps.length = 0;
  delivered = 0;
  batches = 0;
  const commits: number[] = [];
  let made = 0;
  let failed = 0;
  const seconds = Number(args.seconds);
  const start = now() + 50;
  const end = start + seconds * 1000;
  const per = (writersN * 1000) / rate;
  // Mid-step, three live queries subscribe one after another, each new to the worker: how long each waits for its first result.
  const subscribe_ms: number[] = [];
  const probes = (async () => {
    await sleep(seconds * 500);
    for (let k = 0; k < 3; k++) {
      const t = now();
      const probe = await (args["probe-client"] === "own" ? prober : reader).watch<Row>(`select id, x, ${++seq} as probe from eph where room = $1::int order by id`, [k % rooms], { key: (r: Row) => r.id });
      subscribe_ms.push(now() - t);
      await probe.close();
    }
  })();
  await Promise.all(
    Array.from({ length: writersN }, async (_, w) => {
      for (let i = 0; ; i++) {
        const due = start + (w * per) / writersN + i * per;
        if (due >= end) break;
        const wait = due - now();
        if (wait > 0) await sleep(wait);
        const ids: number[] = [];
        for (let j = 0; j < rowsPer; j++) ids.push(1 + ((w * 7919 + i * rowsPer + j) % keys));
        const sent = now();
        try {
          await writer.query(upsert, [ids, ids.map((id) => id % rooms), ids.map(() => ++seq), ids.map(() => sent)]);
          commits.push(now() - sent);
          made++;
        } catch (e) {
          failed++;
          if (failed < 5) console.error((e as Error).message);
        }
      }
    }),
  );
  const wrote = now();
  await probes;
  // What is still on its way: a second to arrive, the step's own end point.
  await Promise.all(lives.map((l) => l.sync({ timeout: 60_000 }).catch(() => {})));
  const caught = now() - wrote;
  const s = await server();
  const line = {
    table: kind,
    preloaded: info.preloaded,
    rate,
    asked: Math.round((rate * seconds)),
    made,
    failed,
    commit_ms: { p50: r1(pct(commits, 0.5)), p99: r1(pct(commits, 0.99)), max: r1(pct(commits, 1)) },
    latency_ms: { p50: r1(pct(lat, 0.5)), p99: r1(pct(lat, 0.99)), max: r1(pct(lat, 1)), n: lat.length },
    batch_gap_ms: { p50: r1(pct(gaps, 0.5)), p99: r1(pct(gaps, 0.99)) },
    batches,
    catch_up_ms: r1(caught),
    subscribe_ms: subscribe_ms.map(r1),
    fell_over: made < 0.9 * rate * seconds || pct(lat, 0.99) > 1000,
    tracked: s.tracked,
    coalesced: s.coalesce ?? s.coalesced,
  };
  console.log(JSON.stringify(line));
  if (args.out) appendFileSync(args.out, `${JSON.stringify({ ...settings, ...(args["watch-url"] ? { standby: true } : {}), ...line })}\n`);
}
await Promise.all(lives.map((l) => l.close()));
// A held write whose table is dropped first is dropped with it, and counted: let the sweeper land them, so a count is the run's own.
for (let i = 0; i < 300 && ((await server()).coalesced?.waiting ?? 0) > 0; i++) await new Promise((r) => setTimeout(r, 100));
await admin.query("drop table if exists eph");
await Promise.all([admin.end(), writer.end(), reader.end(), prober.end()]);
