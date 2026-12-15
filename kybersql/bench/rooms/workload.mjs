import assert from "node:assert/strict";
import { loadavg } from "node:os";
import { isDeepStrictEqual } from "node:util";
import { setTimeout as sleep } from "node:timers/promises";

// A message belongs to one room. Each visible author posted once in three rooms.
export function fixture(count) {
  const rooms = Array.from({ length: count }, () => []);
  const authors = Array.from({ length: count * 10 + 1 }, (_, id) => ({ id, name: "author-" + id }));
  const messages = [];
  for (let author = 0; author < count * 10; author++) {
    for (let i = 0; i < 3; i++) {
      const room = (author + i * (count >= 1000 ? 317 : 3)) % count;
      const message = { id: messages.length, author, room, body: String(messages.length).padStart(64, "x") };
      messages.push(message);
      rooms[room].push(message);
    }
  }
  return { rooms, authors, messages };
}

// For row feeds and document listeners: build the reverse index from the actual
// initial read, not from the generator. Membership stays fixed in this workload.
export function join(rows, emit) {
  const rooms = new Map();
  const index = new Map();
  for (const { id, room, author, body, name } of rows) {
    if (!rooms.has(room)) rooms.set(room, []);
    if (!index.has(author)) index.set(author, []);
    const row = { id, body, name };
    rooms.get(room).push(row);
    index.get(author).push({ room, row });
  }
  for (const [room, list] of rooms) emit(room, list);
  return ({ id, name }) => {
    for (const { room, row } of index.get(id) ?? []) {
      row.name = name;
      emit(room, rooms.get(room));
    }
  };
}

export function percentiles(values) {
  const sorted = [...values].sort((a, b) => a - b);
  const at = (p) => sorted[Math.ceil(sorted.length * p) - 1];
  return { p50: at(0.5), p95: at(0.95), p99: at(0.99), max: at(1) };
}

export async function measure(adapter, data, writes, timeout = 30_000) {
  const names = data.authors.map((a) => a.name);
  const expected = (room) => data.rooms[room].map(({ id, author, body }) => [id, names[author], body]);
  const current = new Map();
  const failure = Promise.withResolvers();
  const fail = (error) => failure.reject(error);
  const initial = Promise.withResolvers();
  let pending;
  let extraSnapshots = 0;
  function emit(room, rows) {
    const at = performance.now();
    try {
      const value = rows.map(({ id, name, body }) => [id, name, body]);
      if (current.has(room)) {
        // A lifecycle notification may repeat the previous snapshot before the
        // write arrives. It neither completes the write nor resets its timer.
        if (isDeepStrictEqual(value, current.get(room))) {
          extraSnapshots++;
          return;
        }
        assert.ok(pending?.waiting.has(room), "unexpected change in room " + room);
        assert.deepEqual(value, expected(room), "wrong result in room " + room);
        pending.waiting.delete(room);
        pending.arrivals.push({ room, at });
        if (!pending.waiting.size) pending.done.resolve();
      } else {
        assert.deepEqual(value, expected(room), "wrong initial room " + room);
      }
      current.set(room, value);
      if (current.size === data.rooms.length) initial.resolve();
    } catch (error) {
      fail(error);
    }
  }

  async function timed(label, fn, limit = timeout) {
    const timer = setTimeout(() => fail(new Error("Timed out: " + label)), limit);
    try {
      return await Promise.race([failure.promise, fn()]);
    } finally {
      clearTimeout(timer);
    }
  }

  const start = performance.now();
  await timed("initial results", async () => {
    await adapter.listen(emit, fail);
    await initial.promise;
  }, Math.max(timeout, data.rooms.length * 100));
  const initialMs = performance.now() - start;
  const samples = [];
  // One unrelated write, then a visible write as a barrier. Never depend on
  // receiving an event for a change outside all the results.
  await timed("unrelated author", () => adapter.rename(names.length - 1, "unseen"));
  for (let i = -5; i < writes; i++) {
    const author = ((i + 5) * 7919) % (names.length - 1);
    const name = "renamed-" + (i + 5);
    const waiting = new Set(data.messages.slice(author * 3, author * 3 + 3).map((m) => m.room));
    assert.equal(waiting.size, 3);
    names[author] = name;
    pending = { waiting, arrivals: [], done: Promise.withResolvers() };
    const sample = await timed("rename " + i, async () => {
      const sent = performance.now();
      await adapter.rename(author, name);
      const ack = performance.now();
      await pending.done.promise;
      const last = pending.arrivals.at(-1).at;
      return { author, sent, ack, arrivals: pending.arrivals, fromSend: last - sent, fromAck: last - ack };
    });
    if (i >= 0) samples.push(sample);
    pending = undefined;
    await sleep(20);
  }
  await timed("settle", () => sleep(250));
  for (let i = 0; i < data.rooms.length; i++) assert.deepEqual(current.get(i), expected(i));
  return {
    initialMs, extraSnapshots, hostLoad: loadavg(),
    fromSend: percentiles(samples.map((s) => s.fromSend)),
    fromAck: percentiles(samples.map((s) => s.fromAck)),
    write: percentiles(samples.map((s) => s.ack - s.sent)),
    samples,
  };
}
