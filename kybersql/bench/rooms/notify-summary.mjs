import assert from "node:assert/strict";
import { createInterface } from "node:readline";
import { percentiles } from "./workload.mjs";

const concurrent = new Map();

for await (const line of createInterface({ input: process.stdin })) {
  if (!line.trim()) continue;
  const r = JSON.parse(line);
  assert.equal(r.workload, "concurrent", `Unexpected workload: ${r.workload}`);
  for (const entry of r.results) {
    const key = `${entry.concurrency}:${r.mode}`;
    if (!concurrent.has(key)) {
      concurrent.set(key, { concurrency: entry.concurrency, mode: r.mode, wps: [], p50: [], p95: [] });
    }
    const g = concurrent.get(key);
    g.wps.push(entry.writesPerSec);
    g.p50.push(entry.commitLatency.p50);
    g.p95.push(entry.commitLatency.p95);
  }
}

assert.ok(concurrent.size, "Expected notify-compare JSON lines on stdin");

const order = { plain: 0, kyber: 1, notify: 2 };
console.table([...concurrent.values()]
  .sort((a, b) => a.concurrency - b.concurrency || order[a.mode] - order[b.mode])
  .map((g) => ({
    writers: g.concurrency,
    mode: g.mode,
    runs: g.wps.length,
    "writes/s": Math.round(percentiles(g.wps).p50).toLocaleString("en-US"),
    "commit p50 (ms)": percentiles(g.p50).p50.toFixed(2),
    "commit p95 (ms)": percentiles(g.p95).p50.toFixed(2),
    "each run (writes/s)": g.wps.map((x) => Math.round(x)).join(", "),
  })));
