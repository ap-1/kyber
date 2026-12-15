import assert from "node:assert/strict";
import { createInterface } from "node:readline";
import { freshFrames } from "./refresh.mjs";
import { percentiles } from "./workload.mjs";

// Prints the two tests apart: one write at a time (isolated), and writes on a
// schedule that doesn't wait for the reader (paced). Serial runs are left out.
const groups = new Map();
for await (const line of createInterface({ input: process.stdin })) {
  if (!line.trim()) continue;
  const { mode, trials } = JSON.parse(line);
  for (const { kind, rate, samples, duration, offered, start, skippedBackpressure, skippedLate } of trials) {
    if (kind === "serial") continue;
    const key = mode + ":" + (rate ?? kind);
    if (!groups.has(key)) groups.set(key, {
      mode, kind, rate, offered: 0, writes: 0, duration: 0, seconds: 0, frames: 0,
      skippedBackpressure: 0, skippedLate: 0, hasSkipBreakdown: false,
      send: [], write: [], reply: [], gaps: [], runs: [],
    });
    const g = groups.get(key);
    assert.ok(samples.length && samples.length <= offered && samples.at(-1).seen !== null);
    const seen = samples.filter((s) => s.seen !== null);
    for (const { sent, ack, seen: at } of seen) assert.ok(at >= sent && ack >= sent);
    if (kind === "isolated") assert.equal(seen.length, offered);
    g.offered += offered;
    g.writes += samples.length;
    g.duration += duration;
    g.send.push(...seen.map((s) => s.seen - s.sent));
    g.write.push(...samples.map((s) => s.ack - s.sent));
    g.reply.push(...seen.map((s) => s.seen - s.ack));
    if (kind === "paced" && seen.length > 1) {
      const byArrival = [...seen].sort((a, b) => a.seen - b.seen);
      for (let i = 1; i < byArrival.length; i++) g.gaps.push(byArrival[i].seen - byArrival[i - 1].seen);
    }
    if (typeof skippedBackpressure === "number" || typeof skippedLate === "number") {
      g.hasSkipBreakdown = true;
      g.skippedBackpressure += skippedBackpressure ?? 0;
      g.skippedLate += skippedLate ?? 0;
    }
    if (kind === "paced") {
      const frames = freshFrames(samples, start, offered / rate);
      g.frames += frames;
      g.seconds += offered / rate;
      g.runs.push((frames / (offered / rate)).toFixed(1));
    } else {
      g.runs.push(percentiles(seen.map((s) => s.seen - s.sent)).p50.toFixed(2));
    }
  }
}
assert.ok(groups.size, "Expected one speed run per line");
const ms = (values, p) => percentiles(values)[p].toFixed(2);
const all = [...groups.values()];

console.log("One write at a time: send, wait for the reply and the result, pause 20 ms (milliseconds)");
console.table(all.filter((g) => g.kind === "isolated").map((g) => ({
  mode: g.mode, writes: g.send.length,
  median: ms(g.send, "p50"), p95: ms(g.send, "p95"), "each run's median": g.runs.join(", "),
  "write reply, median": ms(g.write, "p50"), "reply to result, median": ms(g.reply, "p50"),
})));

const paced = all.filter((g) => g.kind === "paced").sort((a, b) => a.rate - b.rate);
if (paced.length) {
  console.log("Writes on a schedule that doesn't wait for the reader");
  console.table(paced.map((g) => ({
    "scheduled/s": g.rate, mode: g.mode, scheduled: g.offered, sent: g.writes, "sent %": Math.round(100 * g.writes / g.offered), "distinct results": g.send.length,
    "results/s": (g.send.length * 1000 / g.duration).toFixed(1),
    "60 Hz intervals with a new result/s": (g.frames / g.seconds).toFixed(1), "each run": g.runs.join(", "),
    "median from send (ms)": ms(g.send, "p50"),
    "reply to result (ms)": ms(g.reply, "p50"),
    "median gap (ms)": g.gaps.length ? ms(g.gaps, "p50") : "—",
    ...(g.hasSkipBreakdown ? { "skipped (bp/late)": `${g.skippedBackpressure}/${g.skippedLate}` } : {}),
  })));
}
