// A disposable streaming pair on one Linux host. KYBER_TEST_PG is the primary,
// KYBER_TEST_LIVE the standby. The database and role names below must be free.
// One commit at a time, no sync on the timed path. CPU is per commit, not per row.
// COUNTS (100,1000,10000) and SHAPES (all) pick the runs; NOISE=<commits a second> keeps
// replay busy with writes to a table no live query reads, so probes meet replay mid-record.
// PRIMARY=1 watches on the primary instead, for the same shapes there. STEPS (400) is how many commits are timed.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { Postgres } from "../test/reference/index.ts";
import { standbyFor } from "../test/standby.ts";

const url = process.env.KYBER_TEST_PG;
const replica = url && standbyFor(url);
if (!url || !replica) throw new Error("Set KYBER_TEST_PG and KYBER_TEST_LIVE");
const onPrimary = process.env.PRIMARY === "1";
const sql = new Postgres(url, { max: 8, ...(!onPrimary && { watchUrl: replica.url }) });
const worker = onPrimary ? new Postgres(url, { max: 1 }) : replica.worker;
const state = async () => JSON.parse((await worker.query<{ s: string }>("select kyber.server() as s"))[0]!.s);
const cpu = (pid: number) => Number(readFileSync(`/proc/${pid}/schedstat`, "utf8").split(" ")[0]) / 1000;
const counts = (process.env.COUNTS ?? "100,1000,10000").split(",").map(Number);
const shapes = process.env.SHAPES?.split(",");
const noise = Number(process.env.NOISE ?? 0);
const steps = Number(process.env.STEPS ?? 400);
await sql.query("create role standby_bench");
await sql.query("create table sb_noise(id int primary key, v int not null)");
await sql.query("insert into sb_noise select g, 0 from generate_series(0, 999) g");
let noisy = noise > 0;
const noiseDone = (async () => {
  for (let i = 0; noisy; i++) {
    const next = performance.now() + 1000 / noise;
    await sql.query("update sb_noise set v = v + 1 where id = $1", [i % 1000]);
    await new Promise((r) => setTimeout(r, Math.max(0, next - performance.now())));
  }
})();
console.log("queries shape cpu_us first_ms_p50 first_ms_p95 last_ms_p50 last_ms_p99 deltas probes reruns families checks scrubs turns replay_waits replay_misses conflicts");
for (const count of counts) {
  for (const shape of count === 100 ? ["large"] : ["batch", "list", "filter", "group", "limit", "move", "join", "rls", "one"]) {
    if (shapes && !shapes.includes(shape)) continue;
    const size = shape === "large" ? 1000 : shape === "limit" ? 30 : 10;
    await sql.query("create table sb_rows(id int primary key, owner int, v int not null) with (autovacuum_enabled=false)");
    await sql.query("create table sb_owners(id int primary key, name text)");
    await sql.query(`insert into sb_owners select g, g::text from generate_series(0,${count - 1}) g`);
    await sql.query(`insert into sb_rows select g,g/${size},0 from generate_series(0,${size * count - 1}) g`);
    await sql.query("create index on sb_rows(owner)");
    await sql.query("analyze sb_rows");
    await sql.query("analyze sb_owners");
    if (shape === "rls") {
      await sql.query("grant select on sb_rows to standby_bench");
      await sql.query("alter table sb_rows enable row level security");
      await sql.query("create policy mine on sb_rows using(owner=current_setting('app.owner')::int)");
    }
    await replica.replayed(sql);
    const text = shape === "rls" ? "select id,v from sb_rows order by id"
      : shape === "one" ? "select id,v from sb_rows where id=$1"
      : shape === "join" ? "select r.id,r.v,o.name from sb_rows r join sb_owners o on r.owner=o.id where r.owner=$1 order by r.id"
      : shape === "filter" ? "select id,v from sb_rows where owner=$1"
      : shape === "group" ? "select owner,count(*)::int as n,sum(v)::int as total from sb_rows where owner=$1 group by owner"
      : "select id,v from sb_rows where owner=$1 order by id" + (shape === "limit" ? " limit 10" : "");
    const pending = new Map<number, (time: number) => void>();
    const watch = (owner: number) => {
      const client = shape === "rls" ? sql.as({ role: "standby_bench", settings: { "app.owner": String(owner) } }) : sql;
      return client.watch<{ id: number }>(text, shape === "rls" ? [] : [shape === "one" ? owner * size : owner], {
        ...(shape !== "group" && { key: (r: { id: number }) => r.id }),
        onValue: () => pending.get(owner)?.(performance.now()),
      });
    };
    const lives = [];
    for (let i = 0; i < count; i += 500)
      lives.push(...await Promise.all(Array.from({ length: Math.min(count - i, 500) }, (_, j) => watch(i + j))));
    await lives.at(-1)!.sync();
    const width = shape === "batch" ? 50 : shape === "move" ? 2 : 1;
    const step = async (i: number) => {
      const owner = (i * 97) % (count - width + 1);
      const id = owner * size;
      const delivered = Promise.all(Array.from({ length: width }, (_, j) =>
        new Promise<number>((resolve) => pending.set(owner + j, resolve))));
      if (shape === "batch") await sql.query("update sb_rows set v=v+1 where id=any($1::int[])", [Array.from({ length: width }, (_, j) => id + j * size)]);
      else if (shape === "move") await sql.query("update sb_rows set owner=case when owner=$1 then $1+1 else $1 end where id=$2", [owner, id]);
      else await sql.query("update sb_rows set v=v+1 where id=$1", [id]);
      const ack = performance.now();
      const timer = setTimeout(() => { throw new Error(`${shape} stalled at commit ${i}`); }, 10000);
      const times = await delivered;
      clearTimeout(timer);
      pending.clear();
      return [Math.max(0, Math.min(...times) - ack), Math.max(0, Math.max(...times) - ack)] as const;
    };
    for (let i = 0; i < 100; i++) await step(i);
    const start = await state();
    const t = cpu(start.worker);
    const first = [], last = [];
    for (let i = 100; i < 100 + steps; i++) {
      const [a, b] = await step(i);
      first.push(a);
      last.push(b);
    }
    const spent = cpu(start.worker) - t;
    const end = await state();
    assert.equal(start.epoch, end.epoch);
    if ("probation_failures" in end) assert.equal(end.probation_failures, 0);
    assert.equal(end.delta_mismatches, 0);
    assert.ok(lives.every((l) => l.repairCount === 0));
    first.sort((a, b) => a - b);
    last.sort((a, b) => a - b);
    const at = (xs: number[], q: number) => xs[Math.floor(q * xs.length)]!.toFixed(3);
    console.log(count, shape, (spent / steps).toFixed(1), at(first, 0.5), at(first, 0.95), at(last, 0.5), at(last, 0.99),
      end.deltas - start.deltas, end.probes - start.probes, end.reruns - start.reruns, end.families - start.families, end.delta_checks - start.delta_checks, end.scrubs - start.scrubs, (end.turns ?? 0) - (start.turns ?? 0),
      (end.replay_waits ?? 0) - (start.replay_waits ?? 0), (end.replay_misses ?? 0) - (start.replay_misses ?? 0), end.conflicts - start.conflicts);
    await Promise.all(lives.map((l) => l.close()));
    await sql.query("drop table sb_rows, sb_owners");
  }
}
noisy = false;
await noiseDone;
await sql.query("drop table sb_noise");
await sql.query("drop role standby_bench");
await worker.end();
if (onPrimary) await replica.worker.end();
await sql.end();
