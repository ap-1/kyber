import assert from "node:assert/strict";
import { test } from "node:test";
import { fixture, join, measure, percentiles } from "./workload.mjs";

function trial(transform) {
  const data = fixture(10);
  let apply;
  return measure({
    async listen(emit) {
      const initial = data.messages.map((m) => ({ ...m, name: data.authors[m.author].name }));
      apply = join(initial, (room, rows) => transform(emit, room, rows));
    },
    async rename(id, name) {
      apply({ id, name });
    },
  }, data, 2, 500);
}

test("each rename changes only three ordered lists, even when delivery precedes acknowledgement", async () => {
  const { samples, extraSnapshots } = await trial((emit, room, rows) => emit(room, rows));
  assert.equal(extraSnapshots, 0);
  assert.equal(samples.length, 2);
  for (const s of samples) {
    assert.equal(s.arrivals.length, 3);
    assert.ok(s.fromAck <= 0);
  }
  assert.deepEqual(percentiles([2, 4, -1, 3]), { p50: 2, p95: 4, p99: 4, max: 4 });
});

test("a dropped delivery fails the trial", async () => {
  await assert.rejects(trial((emit, room, rows) => {
    if (!rows.some((r) => r.name === "renamed-0") || room !== 0) emit(room, rows);
  }), /Timed out: rename/);
});

test("an unchanged snapshot cannot stand in for a missing edit", async () => {
  const initial = new Map();
  await assert.rejects(trial((emit, room, rows) => {
    if (!initial.has(room)) initial.set(room, structuredClone(rows));
    emit(room, initial.get(room));
  }), /Timed out: rename/);
});

test("a wrong row or changed order fails the trial", async () => {
  await assert.rejects(trial((emit, room, rows) => {
    emit(room, rows.some((r) => r.name === "renamed-0") ? rows.toReversed() : rows);
  }), /wrong result/);
});
