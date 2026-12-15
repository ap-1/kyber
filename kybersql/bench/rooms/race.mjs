import { randomUUID } from "node:crypto";
import { loadavg } from "node:os";
import postgres from "../../src/index.ts";
import { feed } from "./postgres.mjs";
import { measureTicks } from "./refresh.mjs";

const [mode, n = "30", length = "4", order = "60,120,240,480,960,1920"] = process.argv.slice(2);
const count = Number(n);
const seconds = Number(length);
const rates = order.split(",").map(Number);
const includeSerial = process.env.BENCH_NO_SERIAL !== "1";
if (!["kyber", "broadcast", "changes", "convex"].includes(mode) ||
    ![count, seconds, ...rates].every((x) => Number.isSafeInteger(x) && x > 0) ||
    seconds > 60 || count > 1000 || rates.length > 16 || rates.some((x) => x > 2000)) {
  throw new Error("Usage: node race.mjs kyber|broadcast|changes|convex [count] [seconds] [rates]");
}

const run = "race_" + randomUUID().replaceAll("-", "");
const player = (v) => (v % 100 + 100) % 100;

async function convex() {
  const { ConvexClient } = await import("convex/browser");
  const { anyApi } = await import("convex/server");
  const url = process.env.CONVEX_BENCH_URL;
  if (!url) throw new Error("Missing CONVEX_BENCH_URL");
  const writer = new ConvexClient(url);
  const reader = new ConvexClient(url);
  let players;
  return {
    async listen(check, fail) {
      players = await writer.mutation(anyApi.race.seed, { run });
      reader.onUpdate(anyApi.race.top, { run }, check, fail);
    },
    write: (score) => writer.mutation(anyApi.race.rise, { player: players[player(score)], score }),
    async close() {
      await reader.close();
      try {
        if (players) await writer.mutation(anyApi.scores.remove, { players });
      } finally {
        await writer.close();
      }
    },
  };
}

function pg() {
  const url = process.env.KYBER_BENCH_PG;
  if (!url) throw new Error("Set KYBER_BENCH_PG to a disposable database");
  const writer = postgres(url, { max: 1, max_pipeline: 1024, onnotice: () => {} });
  const reader = postgres(url, { max: 1, onnotice: () => {} });
  const table = `public.${run}`;
  const query = `select id, score from ${table} where league = $1 order by score desc, id limit 10`;
  const league = 7;
  let service;
  let seeded = false;
  return {
    async listen(check, fail) {
      await writer.begin(async (tx) => {
        await tx.unsafe(`create table ${table}(id int primary key, league int not null, score int not null)`);
        await tx.unsafe(`create index on ${table}(league, score desc, id)`);
        await tx.unsafe(`insert into ${table} select (v+100)%100, 7, v from generate_series(-99,0) v`);
        await tx.unsafe(`analyze ${table}`);
        if (mode === "changes") {
          await tx.unsafe(`grant select on ${table} to anon`);
          await tx.unsafe(`alter publication supabase_realtime add table ${table}`);
        }
        if (mode === "broadcast") {
          await tx.unsafe(`create function ${table}() returns trigger language plpgsql as $$
            begin perform realtime.send(to_jsonb(new), 'rise', '${run}', false); return new; end $$`);
          await tx.unsafe(`create trigger rise after update on ${table} for each row execute function ${table}()`);
        }
      });
      seeded = true;
      if (mode === "kyber") {
        const live = await reader.watch(query, [league], { key: (r) => r.id, onValue: check, onError: fail });
        service = live;
        check(live.data);
      } else {
        let board;
        service = await feed(mode, run, run, (row) => {
          // Scores only rise, so a row below the cutoff can enter but never needs a refetch.
          if (row.league !== league) return;
          board = board.filter((r) => r.id !== row.id);
          board.push({ id: row.id, score: row.score });
          board.sort((a, b) => b.score - a.score || a.id - b.id);
          board.length = 10;
          check(board);
        }, fail, "rise");
        await service.ready;
        board = [...await reader.unsafe(query, [league])];
        check(board);
      }
    },
    write: (v) => writer.unsafe(`update ${table} set score = $1 where id = $2`, [v, player(v)], { prepare: true }),
    async close() {
      try {
        await service?.close();
        if (seeded) {
          await writer.unsafe(`drop table ${table}`);
          if (mode === "broadcast") await writer.unsafe(`drop function ${table}()`);
        }
      } finally {
        await Promise.all([reader.end(), writer.end()]);
      }
    },
  };
}

const backend = mode === "convex" ? await convex() : pg();
let result;
try {
  const adapter = {
    write: backend.write,
    listen: (emit, fail) => backend.listen((rows) => {
      const v = rows[0]?.score;
      if (rows.length !== 10 || !Number.isInteger(v) ||
          rows.some((r, i) => r.score !== v - i || r.id !== player(v - i))) {
        return fail(new Error("Invalid top ten at " + v));
      }
      emit(v);
    }, fail),
  };
  result = await measureTicks(adapter, { count, seconds, rates, includeSerial });
} finally {
  await backend.close();
}
process.stdout.write(JSON.stringify({
  mode, seconds, node: process.version, measuredAt: new Date().toISOString(), hostLoad: loadavg(), ...result,
}) + "\n", () => process.exit(0));
