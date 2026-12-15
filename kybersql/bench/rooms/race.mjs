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

export function createConcurrentVerifier() {
  const scores = new Int32Array(POOL * 2);
  for (const { id, score } of initialScores()) scores[id] = score;
  let settled = 0;
  let trackedUpTo = 0;
  const touched = new Map();
  const credited = new Set([0]);
  let reorderedCount = 0;

  function syncTouched(sent) {
    while (trackedUpTo < sent) {
      const w = ++trackedUpTo;
      const { id, score } = writeForVersion(w);
      let list = touched.get(id);
      if (!list) {
        list = [];
        touched.set(id, list);
      }
      list.push({ w, score });
    }
  }

  return {
    get reorderedCount() { return reorderedCount; },
    verify(rows, sent, ackedPrefix = sent, draining = true) {
      syncTouched(sent);
      const exact = verifyBoard(rows);
      // Only advance settled at quiet boundaries (initial state, single-write
      // isolated step where only one write occurred since settled, or end-of-burst
      // drain where every write 1..sent has been acknowledged and no new writes
      // are being issued). Never settle mid-burst so lagging reader snapshots
      // can never collide with a cleared touched map.
      const canSettle = exact !== null && exact === sent && (
        exact === 0 ||
        (exact === settled + 1 && ackedPrefix === sent) ||
        (draining && ackedPrefix === sent)
      );
      if (canSettle) {
        const prev = settled;
        for (let w = prev + 1; w <= exact; w++) {
          const { id, score } = writeForVersion(w);
          scores[id] = score;
        }
        settled = exact;
        touched.clear();
        trackedUpTo = settled;
        if (exact === 0) return { v: 0, settled: 0 };
        let pick = null;
        for (let w = exact; w > prev; w--) {
          if (!credited.has(w)) {
            pick = w;
            break;
          }
        }
        if (pick !== null) credited.add(pick);
        return { v: pick, settled: exact };
      }

      // Verify any in-flight board against (settled, sent].
      if (rows.length !== 10 || sent <= settled) return null;
      const inBoard = new Uint8Array(POOL * 2);
      for (let i = 0; i < 10; i++) {
        const { id, score } = rows[i] ?? {};
        if (!Number.isInteger(id) || id < 0 || id >= POOL * 2 || !Number.isInteger(score)) return null;
        if (inBoard[id]) return null;
        inBoard[id] = 1;
        if (i > 0) {
          const prev = rows[i - 1];
          if (score > prev.score || (score === prev.score && id <= prev.id)) return null;
        }
      }

      // Every displayed row must match its settled score or a write in (settled, sent].
      for (let i = 0; i < 10; i++) {
        const { id, score } = rows[i];
        if (score === scores[id]) continue;
        const list = touched.get(id);
        if (!list || !list.some((x) => x.score === score)) return null;
      }

      // Every player omitted from the top 10 must have a valid score that loses to rows[9].
      const cutScore = rows[9].score;
      const cutId = rows[9].id;
      for (let id = 0; id < POOL * 2; id++) {
        if (inBoard[id]) continue;
        const base = scores[id];
        if (base < cutScore || (base === cutScore && id > cutId)) continue;
        const list = touched.get(id);
        if (!list || !list.some((x) => x.score < cutScore || (x.score === cutScore && id > cutId))) {
          return null;
        }
      }

      // Credit at most one newly-visible write for this verified intermediate board.
      if (exact === null) reorderedCount++;
      let pick = null;
      for (let w = sent; w > settled; w--) {
        if (credited.has(w)) continue;
        const { id, score } = writeForVersion(w);
        if (score === DEMOTED) {
          if (!inBoard[id] && credited.has(w - 2)) {
            pick = w;
            break;
          }
        } else if (inBoard[id] && rows.some((r) => r.id === id && r.score === score)) {
          pick = w;
          break;
        }
      }
      if (pick !== null) credited.add(pick);
      return { v: pick, settled: null };
    },
  };
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const [mode, n = "100", length = "4", order = "60,120,240,480,960,1920"] = process.argv.slice(2);
  const count = Number(n);
  const seconds = Number(length);
  const rates = order.split(",").map(Number);
  const includeSerial = process.env.BENCH_NO_SERIAL !== "1";
  const writerCount = Number(process.env.BENCH_WRITERS ?? "1");
  const maxPending = Number(process.env.BENCH_MAX_PENDING ?? "64");
  if (!["kyber", "neon", "changes", "convex", "firestore"].includes(mode) ||
      ![count, seconds, writerCount, maxPending, ...rates].every((x) => Number.isSafeInteger(x) && x > 0) ||
      writerCount > 64 || maxPending > 1024 || seconds > 60 || count > 1000 || rates.length > 16 || rates.some((x) => x > 20000)) {
    throw new Error("Usage: node race.mjs kyber|neon|changes|convex|firestore [count] [seconds] [rates]");
  }
  if (mode === "neon" && (!process.env.NEON_REALTIME_SECRET || !process.env.NEON_REALTIME_URL)) {
    throw new Error("Missing NEON_REALTIME_SECRET or NEON_REALTIME_URL");
  }

  const run = "race_" + randomUUID().replaceAll("-", "");
  const initial = initialScores();

  async function convex() {
    const { ConvexClient } = await import("convex/browser");
    const { anyApi } = await import("convex/server");
    const url = process.env.CONVEX_BENCH_URL;
    if (!url) throw new Error("Missing CONVEX_BENCH_URL");
    const writers = Array.from({ length: writerCount }, () => new ConvexClient(url));
    const reader = new ConvexClient(url);
    const players = [];
    return {
      async listen(check, fail) {
        for (let i = 0; i < initial.length; i += 250) {
          players.push(...await writers[0].mutation(anyApi.race.seed, { run, rows: initial.slice(i, i + 250) }));
        }
        reader.onUpdate(anyApi.race.top, { run }, check, fail);
      },
      write: (v) => {
        const { id, score } = writeForVersion(v);
        // Key by player id so writes to the same document stay FIFO on one client.
        return writers[id % writers.length].mutation(anyApi.race.setScore, { player: players[id], score });
      },
      async close() {
        await reader.close();
        try {
          for (let i = 0; i < players.length; i += 250) {
            await writers[0].mutation(anyApi.scores.remove, { players: players.slice(i, i + 250) });
          }
        } finally {
          await Promise.all(writers.map((w) => w.close()));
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
    const byDoc = new Map();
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
        const prev = byDoc.get(id) ?? Promise.resolve();
        const next = prev.catch(() => {}).then(() => scores.doc(String(id)).update({ score }));
        byDoc.set(id, next);
        return next;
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
    const writer = postgres(url, { max: writerCount, max_pipeline: 1024, onnotice: () => {} });
    const reader = postgres(url, { max: 1, onnotice: () => {} });
    const table = `public.${run}`;
    const query = `select id, score from ${table} where league = $1 order by score desc, id limit 10`;
    const league = 7;
    const byDoc = writerCount > 1 ? new Map() : null;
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
            await tx.unsafe(`alter table ${table} disable row level security`);
            await tx.unsafe(`grant select on ${table} to anon`);
            await tx.unsafe(`alter publication supabase_realtime add table ${table}`);
          }
        });
        seeded = true;
        if (mode === "kyber") {
          const live = await reader.watch(query, [league], { key: (r) => r.id, onValue: check, onError: fail });
          service = live;
          check(live.data);
        } else if (mode === "neon") {
          const { createRealtime, rawSql } = await import("@neon/realtime/server");
          service = createRealtime({
            db: decodeURIComponent(new URL(url).pathname.slice(1)),
            secret: process.env.NEON_REALTIME_SECRET,
            url: process.env.NEON_REALTIME_URL,
          });
          const sub = await service.subscribe(rawSql(query, [league]));
          const observe = ({ status, error, data }) => {
            if (status === "error") fail(error);
            if (status === "live" && data) check(data);
          };
          sub.onChange(observe);
          observe(sub.getSnapshot());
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
        const runUpdate = () => writer.unsafe(`update ${table} set score = $1 where id = $2`, [score, id], { prepare: true });
        if (!byDoc) return runUpdate();
        const prev = byDoc.get(id) ?? Promise.resolve();
        const next = prev.catch(() => {}).then(runUpdate);
        byDoc.set(id, next);
        return next;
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
  const unordered = mode === "firestore" || writerCount > 1;
  const verifier = unordered ? createConcurrentVerifier() : null;
  let sentCount = 0;
  let ackedPrefix = 0;
  const ackedSet = new Set();
  let lastRows = null;
  let lastRowsAcked = 0;
  let draining = false;
  let drainTimer = null;
  let emitFn = null;
  let result;
  try {
    const adapter = {
      write: (v) => {
        draining = false;
        if (drainTimer) { clearTimeout(drainTimer); drainTimer = null; }
        sentCount = v;
        const p = Promise.resolve(backend.write(v));
        if (!unordered) return p;
        return p.then((res) => {
          ackedSet.add(v);
          while (ackedSet.has(ackedPrefix + 1)) {
            ackedSet.delete(++ackedPrefix);
          }
          return res;
        });
      },
      onDrain: (target) => {
        if (!unordered) return;
        draining = true;
        if (lastRows && emitFn && ackedPrefix === target && sentCount === target && verifyBoard(lastRows) === target) {
          const settleNow = () => {
            drainTimer = null;
            if (draining && lastRows && emitFn && ackedPrefix === target && sentCount === target && verifyBoard(lastRows) === target) {
              const checked = verifier.verify(lastRows, target, ackedPrefix, true);
              if (checked && checked.settled !== null) emitFn(checked.v, checked.settled);
            }
          };
          // A phase-0 board (target % 3 === 0) looks identical to (target-1)
          // before (target-2) commits, so never settle synchronously from a
          // pre-drain lastRows that may precede an in-flight refetch of (target-1).
          if (target % 3 !== 0) settleNow();
          else {
            drainTimer = setTimeout(settleNow, 700);
            drainTimer.unref();
          }
        }
      },
      listen: (emit, fail) => {
        emitFn = emit;
        return backend.listen((rows) => {
          if (!unordered) {
            const v = verifyBoard(rows);
            if (v === null) return fail(new Error("Invalid top ten: " + JSON.stringify(rows.slice(0, 3))));
            emit(v);
            return;
          }
          if (drainTimer) { clearTimeout(drainTimer); drainTimer = null; }
          lastRows = rows;
          lastRowsAcked = ackedPrefix;
          const checked = verifier.verify(rows, sentCount, ackedPrefix, draining);
          if (checked === null) return fail(new Error("Invalid top ten: " + JSON.stringify(rows.slice(0, 3))));
          emit(checked.v, checked.settled);
        }, fail);
      },
    };
    result = await measureTicks(adapter, { count, seconds, rates, includeSerial, unordered, maxPending });
  } finally {
    await backend.close();
  }
  process.stdout.write(JSON.stringify({
    mode, writers: writerCount, players: initial.length, workload: "mixed-rise-demote", seconds,
    ...(verifier ? { reorderedSnapshots: verifier.reorderedCount } : {}),
    node: process.version, measuredAt: new Date().toISOString(), hostLoad: loadavg(), ...result,
  }) + "\n", () => process.exit(0));
}
