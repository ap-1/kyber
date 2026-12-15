import assert from "node:assert/strict";
import { createInterface } from "node:readline";
import { percentiles } from "./workload.mjs";

const includeInitial = process.argv.includes("--include-initial");
const groups = new Map();
for await (const line of createInterface({ input: process.stdin })) {
  if (!line.trim()) continue;
  const { mode, emulator, rooms, writes, samples, initialMs, extraSnapshots } = JSON.parse(line);
  const path = emulator ? mode + " (emulator)" : mode;
  assert.ok(writes > 0 && samples.length === writes);
  const key = path + ":" + rooms;
  if (!groups.has(key)) {
    groups.set(key, { path, rooms, initial: [], send: [], write: [], ack: [], runs: [], repeats: 0 });
  }
  const group = groups.get(key);
  group.initial.push(initialMs);
  group.repeats += extraSnapshots;
  const runSend = [];
  for (const sample of samples) {
    assert.equal(new Set(sample.arrivals.map((e) => e.room)).size, 3);
    group.send.push(sample.fromSend);
    group.write.push(sample.ack - sample.sent);
    group.ack.push(sample.fromAck);
    runSend.push(sample.fromSend);
  }
  group.runs.push(percentiles(runSend).p50.toFixed(2));
}
assert.ok(groups.size, "Expected one JSON result per line on stdin");
console.table([...groups.values()].map(({ path, rooms, initial, send, write, ack, runs, repeats }) => {
  const { p50, p95, p99 } = percentiles(send);
  return {
    path, rooms, runs: initial.length, writes: send.length, repeats,
    ...(includeInitial ? { initialP50: percentiles(initial).p50.toFixed(2) } : {}),
    sendP50: p50.toFixed(2), sendP95: p95.toFixed(2), sendP99: p99.toFixed(2),
    "each run's median": runs.join(", "),
    writeP50: percentiles(write).p50.toFixed(2),
    ackP50: percentiles(ack).p50.toFixed(2), ackP95: percentiles(ack).p95.toFixed(2),
  };
}));
