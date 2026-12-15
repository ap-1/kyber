import assert from "node:assert/strict";
import { test } from "node:test";
import { createConcurrentVerifier, expectedBoard, initialScores, verifyBoard, writeForVersion } from "./race.mjs";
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

test("concurrent verifier accepts reordered in-flight writes and rejects corrupt boards", () => {
  const scores = new Map(initialScores().map((r) => [r.id, r.score]));
  const top10 = () => [...scores.entries()]
    .map(([id, score]) => ({ id, score }))
    .sort((a, b) => b.score - a.score || a.id - b.id)
    .slice(0, 10);
  const verifier = createConcurrentVerifier();
  assert.deepEqual(verifier.verify(top10(), 0), { v: 0, settled: 0 });
  for (let v = 1; v <= 20; v++) {
    const { id, score } = writeForVersion(v);
    scores.set(id, score);
  }
  assert.deepEqual(verifier.verify(top10(), 20), { v: 20, settled: 20 });
  // Apply v=22 (promote 508 -> 75) before v=21 (demote 507 -> -10000).
  const w22 = writeForVersion(22);
  scores.set(w22.id, w22.score);
  const reordered = top10();
  assert.equal(verifyBoard(reordered), null);
  assert.deepEqual(verifier.verify(reordered, 22), { v: 22, settled: null });
  assert.equal(verifier.reorderedCount, 1);
  // Corrupt score or wrong sort order still fails immediately.
  assert.equal(verifier.verify([{ id: 508, score: 999999 }, ...reordered.slice(1)], 22), null);
  assert.equal(verifier.verify([reordered[1], reordered[0], ...reordered.slice(2)], 22), null);
  // Applying v=21 now reaches exact expectedBoard(22) and credits v=21.
  const w21 = writeForVersion(21);
  scores.set(w21.id, w21.score);
  assert.deepEqual(verifier.verify(top10(), 22, 22), { v: 21, settled: 22 });
  // Complete cycle 8: v=23 (promote 8) and v=24 (demote 508).
  for (const v of [23, 24]) {
    const w = writeForVersion(v);
    scores.set(w.id, w.score);
  }
  assert.deepEqual(verifier.verify(top10(), 24, 24), { v: 24, settled: 24 });

  // Cycle 9 (v=25 promote 509, v=26 promote 9, v=27 demote 509):
  // If v=26 commits before v=25 (unacked), the board looks identical to
  // expectedBoard(27) — must not advance settled past ackedPrefix!
  const w26 = writeForVersion(26);
  scores.set(w26.id, w26.score);
  assert.equal(verifyBoard(top10()), 27);
  assert.deepEqual(verifier.verify(top10(), 27, 24), { v: 26, settled: null });
  // Then v=25 commits and appears on the board (looks like expectedBoard(26)).
  const w25 = writeForVersion(25);
  scores.set(w25.id, w25.score);
  assert.deepEqual(verifier.verify(top10(), 27, 24), { v: 25, settled: null });
  // Finally v=27 demotes 509 and all writes ack.
  const w27 = writeForVersion(27);
  scores.set(w27.id, w27.score);
  assert.deepEqual(verifier.verify(top10(), 27, 27), { v: 27, settled: 27 });
});
