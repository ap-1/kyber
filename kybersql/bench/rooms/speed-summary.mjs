import assert from "node:assert/strict";
import { createInterface } from "node:readline";
import { freshFrames } from "./refresh.mjs";
import { percentiles } from "./workload.mjs";

const groups = new Map();
for await (const line of createInterface({ input: process.stdin })) {
  if (!line.trim()) continue;
  const { mode, trials } = JSON.parse(line);
  for (const { kind, rate, samples, duration, offered, start } of trials) {
    const key = mode + ":" + (rate ?? kind);
    if (!groups.has(key)) groups.set(key, {
      mode, load: rate ?? kind, runs: 0, offered: 0, writes: 0, duration: 0, send: [], ack: [], frame: 0, timely: 0,
      frames: 0, seconds: 0, rates: [],
    });
    const g = groups.get(key);
    assert.ok(samples.length && samples.length <= offered && samples.at(-1).seen !== null);
    g.runs++;
    g.duration += duration;
    g.offered += offered;
    g.writes += samples.length;
    if (kind === "paced" && start !== undefined) {
      g.frames += freshFrames(samples, start, offered / rate);
      g.seconds += offered / rate;
    }
    const before = g.send.length;
    for (const { due, sent, ack, seen } of samples) {
      if (seen === null) continue;
      assert.ok(seen >= sent && ack >= sent);
      g.send.push(seen - sent);
      g.ack.push(seen - ack);
      if (seen - (due ?? sent) <= 1000 / 60) g.frame++;
      if (seen - (due ?? sent) <= 50) g.timely++;
    }
    if (kind !== "paced") assert.equal(g.send.length - before, offered);
    g.rates.push((g.send.length - before) * 1000 / duration);
  }
}
assert.ok(groups.size, "Expected one speed run per line");
console.table([...groups.values()].map(({ mode, load, runs, offered, writes, duration, send, ack, frame, timely, frames, seconds, rates }) => {
  const { p50, p95, p99 } = percentiles(send);
  return {
    mode, load, runs, offered, writes, seen: send.length,
    "updates/s": load === "isolated" ? "-" : (send.length * 1000 / duration).toFixed(2),
    "range/s": load === "isolated" ? "-" : [Math.min(...rates), Math.max(...rates)].map(Math.round).join("-"),
    "fresh frames/s": seconds && seconds * load === offered ? (frames / seconds).toFixed(2) : "-",
    p50: p50.toFixed(2), p95: p95.toFixed(2), p99: p99.toFixed(2),
    ackP50: percentiles(ack).p50.toFixed(2),
    "≤16.7ms %": (100 * frame / offered).toFixed(2),
    "≤50ms %": (100 * timely / offered).toFixed(1),
  };
}));
