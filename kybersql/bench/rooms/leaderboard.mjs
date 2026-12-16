import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { subscribe } from "node:diagnostics_channel";
import { loadavg } from "node:os";
import { setTimeout as sleep } from "node:timers/promises";
import postgres from "../../src/index.ts";
import { feed } from "./postgres.mjs";
import { documents } from "./scores.mjs";
import { percentiles } from "./workload.mjs";

const [mode, n = "20", w = "100"] = process.argv.slice(2);
const size = Number(n);
const writes = Number(w);
const operation = process.argv[5] ?? "demote";
const rename = operation === "rename";
const broadcast = ["broadcast", "refetch", "push", "patch"].includes(mode);
const url = process.env.KYBER_BENCH_PG;
const documentStore = mode === "convex" || mode === "firestore";
if ((!documentStore && (!url || (!broadcast && !["kyber", "neon", "changes"].includes(mode)))) ||
    !["rename", "demote"].includes(operation) || (mode === "patch" && rename) ||
    !Number.isInteger(size) || size < 1 || size > 1000 || !Number.isSafeInteger(writes) || writes < 1 || writes > 3000) {
  throw new Error("Configure the test backend and run leaderboard.mjs kyber|neon|changes|broadcast|refetch|push|patch|convex|firestore [size:1-1000] [writes:1-3000] [demote|rename]. Patch only handles demotions.");
}
if (mode === "neon" && (!process.env.NEON_REALTIME_SECRET || !process.env.NEON_REALTIME_URL)) {
  throw new Error("Missing NEON_REALTIME_SECRET or NEON_REALTIME_URL");
}

const table = "scores_" + randomUUID().replaceAll("-", "");
const query = `select id, name, points from public.${table} order by points desc, id limit ${size}`;
const store = documentStore ? await documents(mode, table, size) : null;
const writer = store ? null : postgres(url, { max: 1, onnotice: () => {} });
const reader = store ? null : postgres(url, { max: 1, onnotice: () => {} });
const sockets = [];
const neonEvents = { rows: 0, upsert: 0, move: 0, remove: 0 };
let service;
let seeded = false;

async function seed() {
  if (store) return store.seed();
  await writer.begin(async (tx) => {
    await tx.unsafe(`create table public.${table}(id int primary key, name text not null, points int not null)`);
    await tx.unsafe(`insert into public.${table} select i, 'player-' || i, 5001 - i from generate_series(1,5000) i`);
    await tx.unsafe(`create index on public.${table}(points desc, id)`);
    await tx.unsafe(`analyze public.${table}`);
    if (mode === "changes") {
      await tx.unsafe(`alter table public.${table} disable row level security`);
      await tx.unsafe(`grant select on public.${table} to anon`);
      await tx.unsafe(`alter publication supabase_realtime add table public.${table}`);
    }
    if (broadcast) {
      // General broadcast sends only the changed row (to_jsonb(new)); specialized
      // patch assumes every write knocks the leader out.
      const payload = {
        broadcast: "to_jsonb(new)",
        refetch: "jsonb_build_object('changed', new.id)",
        push: `(select jsonb_build_object('ranking', jsonb_agg(r order by r.points desc, r.id)) from (${query}) r)`,
        patch: `(select jsonb_build_object('out', old.id, 'replacement', to_jsonb(r))
                 from public.${table} r order by points desc, id offset ${size - 1} limit 1)`,
      }[mode];
      await tx.unsafe(`create function public.${table}() returns trigger language plpgsql as $$
        begin perform realtime.send(${payload}, 'score', '${table}', false); return new; end $$`);
      await tx.unsafe(`create trigger changed after update on public.${table} for each row execute function public.${table}()`);
    }
  });
  seeded = true;
}

async function listen(emit, fail) {
  if (store) return store.listen(emit, fail);
  if (mode === "kyber") {
    const live = await reader.watch(query, [], { key: (r) => r.id, onValue: emit, onError: fail });
    emit(live.data);
  } else if (mode === "neon") {
    const { createRealtime, rawSql } = await import("@neon/realtime/server");
    service = createRealtime({
      db: decodeURIComponent(new URL(url).pathname.slice(1)),
      secret: process.env.NEON_REALTIME_SECRET,
      url: process.env.NEON_REALTIME_URL,
    });
    const sub = await service.subscribe(rawSql(query));
    sub.onUpdate((update) => {
      if (update.type === "rows") neonEvents.rows += update.rows.length;
      else for (const change of update.changes) neonEvents[change.type]++;
    });
    const observe = ({ status, data, error }) => {
      if (status === "error") fail(error);
      if (status === "live" && data) emit(data);
    };
    sub.onChange(observe);
    observe(sub.getSnapshot());
  } else if (mode === "changes" || mode === "broadcast") {
    // Smart top-K client for both Postgres Changes and Broadcast: patch renames
    // and promotions locally in zero extra round trips, and on a demotion out of
    // top-K fetch only the single replacement row via keyset index lookup rather
    // than refetching all K rows.
    let closed = false;
    let ranking;
    const replacementQuery =
      `select id, name, points from public.${table} ` +
      `where points < $1 or (points = $1 and id > $2) ` +
      `order by points desc, id limit 1`;
    const applyRow = async (row) => {
      if (closed || !ranking) return;
      const idx = ranking.findIndex((r) => r.id === row.id);
      const tail = ranking[ranking.length - 1];
      const staysAboveTail =
        row.points > tail.points || (row.points === tail.points && row.id <= tail.id);
      const beatsTail =
        row.points > tail.points || (row.points === tail.points && row.id < tail.id);
      if (idx >= 0) {
        if (staysAboveTail) {
          ranking = [...ranking.slice(0, idx), row, ...ranking.slice(idx + 1)]
            .sort((a, b) => b.points - a.points || a.id - b.id);
          emit(ranking);
          return;
        }
        const without = [...ranking.slice(0, idx), ...ranking.slice(idx + 1)];
        const newTail = without[without.length - 1];
        const rows = newTail
          ? await reader.unsafe(replacementQuery, [newTail.points, newTail.id], { prepare: true })
          : await reader.unsafe(query, [], { prepare: true });
        if (closed) return;
        ranking = rows[0] ? [...without, rows[0]] : without;
        emit(ranking);
      } else if (beatsTail) {
        ranking = [...ranking, row]
          .sort((a, b) => b.points - a.points || a.id - b.id)
          .slice(0, size);
        emit(ranking);
      }
    };
    service = await feed(
      mode,
      table,
      table,
      (row) => { void applyRow(row).catch(fail); },
      fail,
      "score",
    );
    const origClose = service.close;
    service.close = () => {
      closed = true;
      return origClose();
    };
    await service.ready;
    ranking = [...await reader.unsafe(query, [], { prepare: true })];
    emit(ranking);
  } else {
    let ranking;
    const update = (payload) => {
      if (mode === "patch") {
        if (ranking[0].id !== payload.out) return fail(new Error("Unexpected leader"));
        ranking = [...ranking.slice(1), payload.replacement];
        emit(ranking);
      } else if (mode === "push") emit(payload.ranking);
      else reader.unsafe(query).then(emit, fail);
    };
    service = await feed("broadcast", table, table, update, fail, "score");
    await service.ready;
    ranking = await reader.unsafe(query);
    emit(ranking);
  }
}

async function run() {
  await seed();
  // Exclude the writer's existing Postgres connection. Count the observer's
  // socket reads, including notifications and any SELECTs it issues.
  subscribe("net.client.socket", ({ socket }) => sockets.push(socket));
  const failure = Promise.withResolvers();
  let next = Promise.withResolvers();
  let revision = -1;
  let repeats = 0;
  function emit(rows) {
    const at = performance.now();
    try {
      const first = rows[0].id;
      const version = rename ? Number(rows[0].name.split("-")[1]) - 1 : first - 1;
      assert.ok(version === revision || version === revision + 1);
      assert.equal(first, rename ? 1 : version + 1);
      assert.equal(rows.length, size);
      for (let i = 0; i < size; i++) {
        const id = first + i;
        assert.equal(rows[i].id, id);
        assert.equal(rows[i].name, "player-" + (rename && i === 0 ? version + 1 : id));
        assert.equal(rows[i].points, 5001 - id);
      }
      if (version === revision) {
        repeats++;
        return;
      }
      revision = version;
      next.resolve(at);
    } catch (e) {
      failure.reject(e);
    }
  }
  async function timed(fn) {
    const timer = setTimeout(() => failure.reject(new Error("Missing result after revision " + revision)), 30000);
    try {
      return await Promise.race([failure.promise, fn()]);
    } finally {
      clearTimeout(timer);
    }
  }
  const samples = [];
  const start = performance.now();
  await timed(async () => {
    await listen(emit, failure.reject);
    await next.promise;
  });
  const initialMs = performance.now() - start;
  let before;
  for (let id = 1; id <= writes + 5; id++) {
    assert.equal(revision, id - 1);
    next = Promise.withResolvers();
    if (id === 6) {
      before = sockets.map((s) => s.bytesRead);
      for (const key in neonEvents) neonEvents[key] = 0;
    }
    const sample = await timed(async () => {
      const sent = performance.now();
      if (store) await store.update(rename ? 1 : id, rename ? "player-" + (id + 1) : undefined);
      else if (rename) await writer.unsafe(`update public.${table} set name = $1 where id = 1`, ["player-" + (id + 1)]);
      else await writer.unsafe(`update public.${table} set points = 0 where id = $1`, [id]);
      const ack = performance.now();
      const arrival = await next.promise;
      assert.equal(revision, id);
      return { id, fromSend: arrival - sent, fromAck: arrival - ack, write: ack - sent };
    });
    if (id > 5) samples.push(sample);
    await timed(() => sleep(20));
  }
  assert.equal(sockets.length, before.length, "A new socket opened during measurement");
  const reads = sockets.map((s, i) => ({ type: s.constructor.name, bytes: s.bytesRead - before[i] }));
  const received = reads.reduce((sum, s) => sum + s.bytes, 0);
  assert.ok(received > 0);
  return {
    mode, size, writes, initialMs, repeats, received, bytesPerChange: received / writes,
    operation, sockets: reads, node: process.version, measuredAt: new Date().toISOString(), hostLoad: loadavg(),
    emulator: mode === "firestore" && !!process.env.FIRESTORE_EMULATOR_HOST,
    neonEvents: mode === "neon" ? neonEvents : undefined,
    fromSend: percentiles(samples.map((s) => s.fromSend)),
    fromAck: percentiles(samples.map((s) => s.fromAck)),
    samples,
  };
}

let result;
try {
  result = await run();
} finally {
  try {
    await service?.close();
    await store?.close();
    await reader?.end();
    if (seeded) {
      await writer.unsafe(`drop table public.${table}`);
      if (broadcast) await writer.unsafe(`drop function public.${table}()`);
    }
  } finally {
    await writer?.end();
  }
}
process.stdout.write(JSON.stringify(result) + "\n", () => process.exit(0));
