import assert from "node:assert/strict";
import { test } from "node:test";
import { expectedBoard, initialScores, verifyBoard, writeForVersion } from "./race.mjs";
import { freshFrames, measureTicks, summarize } from "./refresh.mjs";

test("mixed promotion and demotion leaderboard maintains exact top 10 over 2,000 writes", () => {
  const scores = new Map(initialScores().map((r) => [r.id, r.score]));
  assert.equal(scores.size, 1000);
  const top10 = () => [...scores.entries()]
    .map(([id, score]) => ({ id, score }))
    .sort((a, b) => b.score - a.score || a.id - b.id)
    .slice(0, 10);
  assert.equal(verifyBoard(top10()), 0);
  for (let v = 1; v <= 2000; v++) {
    const { id, score } = writeForVersion(v);
    scores.set(id, score);
    const board = top10();
    assert.equal(verifyBoard(board), v);
    assert.deepEqual(board, expectedBoard(v));
  }
});

test("a 60 Hz interval counts once, excluding skipped versions and drain time", () => {
  const samples = [100, 101, 116, null, 117, 150, 1099, 1100, 1110].map((seen) => ({ seen }));
  assert.equal(freshFrames(samples, 100, 1), 4);
  assert.throws(() => freshFrames(samples, undefined, 1), /Missing paced trial start/);
});

test("only distinct delivered versions count, and the clock includes drain time", () => {
  const trial = summarize([
    { sent: 0, due: 0, ack: 3, seen: 2 },
    { sent: 10, due: 10, ack: 12, seen: null },
    { sent: 24, due: 20, ack: 26, seen: 38 },
    { sent: 32, due: 30, ack: 44, seen: 100 },
  ], 100);
  assert.equal(trial.delivered, 3);
  assert.equal(trial.perSecond, 30);
  assert.equal(trial.withinFrame, 1);
  assert.equal(trial.newestWithinFrame, 1);
  assert.equal(trial.within50ms, 2);
  assert.equal(trial.fromSend.p50, 14);
  assert.equal(trial.fromAck.p50, 12);
  assert.equal(trial.gap.max, 62);
  assert.equal(trial.finalMs, 68);
});

test("newestWithinFrame counts a superseded version reflected within 16.7 ms", () => {
  const trial = summarize([
    { sent: 0, due: 0, ack: 2, seen: null },
    { sent: 8, due: 8, ack: 10, seen: 14 },
  ], 100);
  assert.equal(trial.withinFrame, 1);
  assert.equal(trial.newestWithinFrame, 2);
});

function run(write, timeout = 1000) {
  let emit;
  return measureTicks({
    listen(cb) {
      emit = cb;
      emit(0);
    },
    write(v) {
      write(emit, v);
    },
  }, { count: 1, seconds: 0, rates: [], timeout });
}

test("a repeated counter does not complete a missing delivery", async () => {
  await assert.rejects(run((emit, v) => emit(v - 1), 200), /Last seen 0, sent 1/);
});

test("a listener cannot invent a write or go backwards", async () => {
  await assert.rejects(run((emit, v) => emit(v + 1)), /Invalid counter/);
  await assert.rejects(run((emit, v) => { emit(v); emit(v - 1); }), /Invalid counter/);
});

test("an update can beat the acknowledgement but not count twice", async () => {
  const { trials, repeated } = await run((emit, v) => { emit(v); emit(v); });
  assert.equal(repeated, 10);
  assert.equal(trials[0].delivered, 1);
  assert.ok(trials[0].fromAck.max <= 0);
  assert.equal(trials[0].hostLoad.length, 3);
});
