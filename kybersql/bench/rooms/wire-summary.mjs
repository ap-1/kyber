import assert from "node:assert/strict";
import { createInterface } from "node:readline";
import { percentiles } from "./workload.mjs";

const groups = new Map();
for await (const line of createInterface({ input: process.stdin })) {
  if (!line.trim()) continue;
  const r = JSON.parse(line);
  const { mode, size, operation = "demote", writes, received, bytesPerChange, repeats = 0, samples } = r;
  assert.ok(writes > 0 && samples.length === writes && received > 0);
  const key = `${operation}:${size}:${mode}`;
  if (!groups.has(key)) {
    groups.set(key, {
      operation, size, mode, runs: 0, writes: 0, received: 0, repeats: 0,
      bytesPerRun: [], send: [], ack: [],
    });
  }
  const g = groups.get(key);
  g.runs++;
  g.writes += writes;
  g.received += received;
  g.repeats += repeats;
  g.bytesPerRun.push(bytesPerChange);
  for (const s of samples) {
    g.send.push(s.fromSend);
    g.ack.push(s.fromAck);
  }
}
assert.ok(groups.size, "Expected one leaderboard JSON result per line on stdin");

const rows = [...groups.values()]
  .sort((a, b) => a.operation.localeCompare(b.operation) || a.size - b.size || (a.received / a.writes) - (b.received / b.writes))
  .map((g) => ({
    operation: g.operation,
    rows: g.size,
    mode: g.mode,
    runs: g.runs,
    writes: g.writes,
    "bytes/change": (g.received / g.writes).toFixed(1),
    "each run (B)": g.bytesPerRun.map((x) => x.toFixed(1)).join(", "),
    "send p50 (ms)": percentiles(g.send).p50.toFixed(2),
    "ack p50 (ms)": percentiles(g.ack).p50.toFixed(2),
    repeats: g.repeats,
  }));

console.table(rows);
