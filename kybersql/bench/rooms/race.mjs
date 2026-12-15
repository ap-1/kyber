import { randomUUID } from "node:crypto";
import { loadavg } from "node:os";
import postgres from "../../src/index.ts";
import { feed } from "./postgres.mjs";
import { measureTicks } from "./refresh.mjs";

// 1,000 players split into two 500-player pools:
// - Pool A (0..499): steady ladder, promoted on steps 3c-1 to score 10c.
// - Pool B (500..999): challengers promoted to #1 on steps 3c-2 (score 10c-5),
//   then demoted off the board on steps 3c (score -10000), forcing #11 back into #10.
const POOL = 500;
const DEMOTED = -10000;
const slotA = (t) => ((t % POOL) + POOL) % POOL;
const slotB = (c) => POOL + (((c % POOL) + POOL) % POOL);

export function initialScores() {
  const rows = [];
  for (let t = -(POOL - 1); t <= 0; t++) rows.push({ id: slotA(t), score: 10 * t });
  for (let id = POOL; id < POOL * 2; id++) rows.push({ id, score: DEMOTED });
  rows.sort((a, b) => a.id - b.id);
  return rows;
}

export function writeForVersion(v) {
  const c = Math.ceil(v / 3);
  const phase = v % 3;
  if (phase === 1) return { id: slotB(c), score: 10 * c - 5 }; // promote challenger to #1
  if (phase === 2) return { id: slotA(c), score: 10 * c };     // promote ladder player to #1
  return { id: slotB(c), score: DEMOTED };                     // demote #2 off the board
}

export function expectedBoard(v) {
  if (v === 0) return Array.from({ length: 10 }, (_, i) => ({ id: slotA(-i), score: -10 * i }));
  const c = Math.ceil(v / 3);
  const phase = v % 3;
  if (phase === 1) {
    return [
      { id: slotB(c), score: 10 * c - 5 },
      ...Array.from({ length: 9 }, (_, i) => ({ id: slotA(c - 1 - i), score: 10 * (c - 1 - i) })),
    ];
  }
  if (phase === 2) {
    return [
      { id: slotA(c), score: 10 * c },
      { id: slotB(c), score: 10 * c - 5 },
      ...Array.from({ length: 8 }, (_, i) => ({ id: slotA(c - 1 - i), score: 10 * (c - 1 - i) })),
    ];
  }
  return Array.from({ length: 10 }, (_, i) => ({ id: slotA(c - i), score: 10 * (c - i) }));
}

export function verifyBoard(rows) {
  if (rows.length !== 10) return null;
  const s0 = rows[0]?.score;
  const s1 = rows[1]?.score;
  if (!Number.isInteger(s0) || !Number.isInteger(s1)) return null;
  let v;
  if (s0 === 0 && s1 === -10) {
    v = 0;
  } else if (((s0 % 10) + 10) % 10 === 5) {
    const c = (s0 + 5) / 10;
    if (c < 1) return null;
    v = 3 * c - 2;
  } else if (((s0 % 10) + 10) % 10 === 0) {
    const c = s0 / 10;
    if (c < 1) return null;
    if (s1 === s0 - 5) v = 3 * c - 1;
    else if (s1 === s0 - 10) v = 3 * c;
    else return null;
  } else {
    return null;
  }
  const want = expectedBoard(v);
  for (let i = 0; i < 10; i++) {
    if (rows[i].id !== want[i].id || rows[i].score !== want[i].score) return null;
  }
  return v;
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const [mode, n = "100", length = "4", order = "60,120,240,480,960,1920"] = process.argv.slice(2);
  const count = Number(n);
  const seconds = Number(length);
  const rates = order.split(",").map(Number);
  const includeSerial = process.env.BENCH_NO_SERIAL !== "1";
  if (!["kyber", "changes", "convex", "firestore"].includes(mode) ||
      ![count, seconds, ...rates].every((x) => Number.isSafeInteger(x) && x > 0) ||
      seconds > 60 || count > 1000 || rates.length > 16 || rates.some((x) => x > 2000)) {
    throw new Error("Usage: node race.mjs kyber|changes|convex|firestore [count] [seconds] [rates]");
  }

  const run = "race_" + randomUUID().replaceAll("-", "");
  const initial = initialScores();

  async function convex() {
    const { ConvexClient } = await import("convex/browser");
    const { anyApi } = await import("convex/server");
    const url = process.env.CONVEX_BENCH_URL;
    if (!url) throw new Error("Missing CONVEX_BENCH_URL");
    const writer = new ConvexClient(url);
    const reader = new ConvexClient(url);
    const players = [];
    return {
      async listen(check, fail) {
        for (let i = 0; i < initial.length; i += 250) {
          players.push(...await writer.mutation(anyApi.race.seed, { run, rows: initial.slice(i, i + 250) }));
        }
        reader.onUpdate(anyApi.race.top, { run }, check, fail);
      },
      write: (v) => {
        const { id, score } = writeForVersion(v);
        return writer.mutation(anyApi.race.setScore, { player: players[id], score });
      },
      async close() {
        await reader.close();
        try {
          for (let i = 0; i < players.length; i += 250) {
            await writer.mutation(anyApi.scores.remove, { players: players.slice(i, i + 250) });
          }
        } finally {
          await writer.close();
        }
      },
    };
  }

  async function firestore() {
    const { Firestore } = await import("@google-cloud/firestore");
    const projectId = process.env.FIRESTORE_EMULATOR_HOST ? "demo-rooms" : process.env.FIRESTORE_BENCH_PROJECT;
    if (!projectId) throw new Error("Missing FIRESTORE_EMULATOR_HOST or FIRESTORE_BENCH_PROJECT");
    const writer = new Firestore({ projectId });
    const reader = new Firestore({ projectId });
    const scores = writer.collection(run);
    let unsubscribe;
    return {
      async listen(check, fail) {
        for (let i = 0; i < initial.length; i += 400) {
          const batch = writer.batch();
          for (const row of initial.slice(i, i + 400)) {
            batch.create(scores.doc(String(row.id)), row);
          }
          await batch.commit();
        }
        unsubscribe = reader.collection(run).orderBy("score", "desc").limit(10)
          .onSnapshot((snapshot) => check(snapshot.docs.map((d) => d.data())), fail);
      },
      write: (v) => {
        const { id, score } = writeForVersion(v);
        return scores.doc(String(id)).update({ score });
      },
      async close() {
        unsubscribe?.();
        try {
          await writer.recursiveDelete(scores);
        } finally {
          await Promise.all([writer.terminate(), reader.terminate()]);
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
          await tx.unsafe(
            `insert into ${table} select id, 7, score from jsonb_to_recordset($1::text::jsonb) as x(id int, score int)`,
            [JSON.stringify(initial)],
          );
          await tx.unsafe(`analyze ${table}`);
          if (mode === "changes") {
            await tx.unsafe(`grant select on ${table} to anon`);
            await tx.unsafe(`alter publication supabase_realtime add table ${table}`);
          }
        });
        seeded = true;
        if (mode === "kyber") {
          const live = await reader.watch(query, [league], { key: (r) => r.id, onValue: check, onError: fail });
          service = live;
          check(live.data);
        } else {
          // Postgres Changes sends changed rows; refetch the indexed top-10 query
          // (coalescing concurrent triggers to one in-flight refetch) so demotions
          // pull #11 back into 10th place without mirroring the whole table in JS.
          let inFlight = false;
          let dirty = false;
          let closed = false;
          const refetch = async () => {
            if (closed) return;
            if (inFlight) {
              dirty = true;
              return;
            }
            inFlight = true;
            try {
              do {
                dirty = false;
                const rows = await reader.unsafe(query, [league], { prepare: true });
                if (!closed) check([...rows]);
              } while (dirty && !closed);
            } catch (err) {
              if (!closed) fail(err);
            } finally {
              inFlight = false;
            }
          };
          service = await feed("changes", run, run, (row) => {
            if (row.league === league) void refetch();
          }, fail);
          const origClose = service.close;
          service.close = () => {
            closed = true;
            return origClose();
          };
          await service.ready;
          check([...await reader.unsafe(query, [league], { prepare: true })]);
        }
      },
      write: (v) => {
        const { id, score } = writeForVersion(v);
        return writer.unsafe(`update ${table} set score = $1 where id = $2`, [score, id], { prepare: true });
      },
      async close() {
        try {
          await service?.close();
          if (seeded) await writer.unsafe(`drop table ${table}`);
        } finally {
          await Promise.all([reader.end(), writer.end()]);
        }
      },
    };
  }

  const backend = mode === "convex" ? await convex() : mode === "firestore" ? await firestore() : pg();
  let result;
  try {
    const adapter = {
      write: backend.write,
      listen: (emit, fail) => backend.listen((rows) => {
        const v = verifyBoard(rows);
        if (v === null) return fail(new Error("Invalid top ten: " + JSON.stringify(rows.slice(0, 3))));
        emit(v);
      }, fail),
    };
    result = await measureTicks(adapter, { count, seconds, rates, includeSerial });
  } finally {
    await backend.close();
  }
  process.stdout.write(JSON.stringify({
    mode, players: initial.length, workload: "mixed-rise-demote", seconds,
    node: process.version, measuredAt: new Date().toISOString(), hostLoad: loadavg(), ...result,
  }) + "\n", () => process.exit(0));
}
