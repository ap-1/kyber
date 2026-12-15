import { loadavg } from "node:os";
import { setTimeout as sleep, setImmediate as yieldNow } from "node:timers/promises";
import { percentiles } from "./workload.mjs";

// One writer, one row, a different listening client. A newer result can
// supersede any number of intermediate versions, but never the final one.
// When `unordered` is true (concurrent non-FIFO RPC writers such as Firestore),
// `emit(v, settled)` records `v` as an observed distinct board while requiring
// `settled === target` (exact full prefix) to resolve startup, isolated writes,
// and trial drains.
export async function measureTicks(adapter, { count, seconds, rates, timeout = 30000, includeSerial = true, unordered = false, maxPending = 64 }) {
  let latest = -1;
  let sent = 0;
  let repeated = 0;
  const observed = new Map();
  const failure = Promise.withResolvers();
  let stopped = false;
  failure.promise.catch(() => { stopped = true; });
  let target;
  let ready;
  function emit(v, settled = v) {
    const at = performance.now();
    if (!unordered) {
      if (!Number.isSafeInteger(v) || v < latest || v > sent || (latest === -1 && v !== 0)) {
        failure.reject(new Error(`Invalid counter: saw ${v}, previously ${latest}, sent ${sent}`));
      } else if (v === latest) {
        repeated++;
      } else {
        latest = v;
        observed.set(v, at);
        if (v === target) ready.resolve();
      }
      return;
    }
    if (latest === -1 && settled !== 0) {
      failure.reject(new Error(`Invalid initial state: saw v=${v}, settled=${settled}`));
      return;
    }
    if (v !== null) {
      if (!Number.isSafeInteger(v) || v < 0 || v > sent) {
        failure.reject(new Error(`Invalid unordered version: saw ${v}, sent ${sent}`));
        return;
      }
      if (observed.has(v)) repeated++;
      else observed.set(v, at);
    } else if (settled === null || settled === latest) {
      repeated++;
    }
    if (settled !== null) {
      if (!Number.isSafeInteger(settled) || settled < latest || settled > sent) {
        failure.reject(new Error(`Invalid settled version: saw ${settled}, previously ${latest}, sent ${sent}`));
        return;
      }
      if (settled > latest) latest = settled;
      if (latest === target) ready.resolve();
    }
  }
  function waitFor(v) {
    if (latest === v) return Promise.resolve();
    target = v;
    ready = Promise.withResolvers();
    return ready.promise;
  }
  async function timed(task, ms = timeout) {
    const timer = setTimeout(() => failure.reject(new Error(`Last seen ${latest}, sent ${sent}`)), ms);
    try {
      return await Promise.race([failure.promise, task()]);
    } finally {
      clearTimeout(timer);
    }
  }
  const start = performance.now();
  await timed(async () => {
    await adapter.listen(emit, failure.reject);
    await waitFor(0);
  });
  const initialMs = performance.now() - start;
  const write = async (samples, due) => {
    const v = ++sent;
    const s = { v, sent: performance.now(), due };
    samples.push(s);
    await adapter.write(v);
    s.ack = performance.now();
  };
  async function roundTrip(samples) {
    await timed(async () => {
      await write(samples);
      adapter.onDrain?.(sent);
      await waitFor(sent);
    });
  }
  for (let i = 0; i < 8; i++) await roundTrip([]);
  const trials = [];
  function finish(kind, samples, duration, rate, start, extra = {}) {
    for (const s of samples) s.seen = observed.get(s.v) ?? null;
    const offered = rate ? rate * seconds : samples.length;
    trials.push({ kind, rate, offered, duration, start, hostLoad: loadavg(), ...extra, samples, ...summarize(samples, duration) });
  }
  const isolated = [];
  const isoCpu = process.cpuUsage();
  for (let i = 0; i < count; i++) {
    await sleep(20);
    await roundTrip(isolated);
  }
  const isoDiff = process.cpuUsage(isoCpu);
  finish("isolated", isolated, performance.now() - isolated[0].sent, undefined, undefined, {
    cpuMs: { user: +(isoDiff.user / 1000).toFixed(2), system: +(isoDiff.system / 1000).toFixed(2) },
  });
  if (includeSerial) {
    const serial = [];
    const begin = performance.now();
    do {
      await roundTrip(serial);
    } while (performance.now() < begin + seconds * 1000);
    finish("serial", serial, performance.now() - begin);
  }
  for (const rate of rates) {
    await sleep(200);
    const samples = [];
    const pending = new Set();
    let skippedBackpressure = 0;
    let skippedLate = 0;
    const cpuStart = process.cpuUsage();
    const start = performance.now();
    await timed(async () => {
      for (let i = 0; i < rate * seconds; i++) {
        const due = start + i * 1000 / rate;
        while (performance.now() < due) {
          const left = due - performance.now();
          if (left > 1.2) await sleep(Math.max(1, Math.floor(left - 1)));
          else await yieldNow();
        }
        // Don't replay an overdue burst or let the client queue grow unbounded.
        // Unsent slots still count against the offered workload.
        if (stopped) return;
        if (pending.size >= maxPending) {
          skippedBackpressure++;
          continue;
        }
        // Only skip as late if the loop fell a full millisecond AND a full interval behind,
        // so sub-millisecond rates (>1,000/s) are not falsely dropped by single-tick jitter.
        if (performance.now() >= due + Math.max(1, 1000 / rate)) {
          skippedLate++;
          continue;
        }
        const p = write(samples, due).catch(failure.reject).finally(() => pending.delete(p));
        pending.add(p);
      }
      if (!samples.length) throw new Error("No write fit the requested interval");
      await Promise.all(pending);
      adapter.onDrain?.(sent);
      await waitFor(sent);
    }, timeout + seconds * 1000);
    const cpuDiff = process.cpuUsage(cpuStart);
    finish("paced", samples, Math.max(seconds * 1000, performance.now() - start), rate, start, {
      skippedBackpressure,
      skippedLate,
      cpuMs: { user: +(cpuDiff.user / 1000).toFixed(2), system: +(cpuDiff.system / 1000).toFixed(2) },
    });
  }
  await timed(() => sleep(200));
  return { initialMs, repeated, trials };
}

// Sample at 60 Hz. Several results in one frame supply one new board.
export function freshFrames(samples, start, seconds) {
  if (!Number.isFinite(start)) throw new Error("Missing paced trial start");
  const frames = new Set();
  for (const { seen } of samples) {
    if (seen === null || seen < start || seen >= start + seconds * 1000) continue;
    frames.add(Math.floor((seen - start) * 60 / 1000));
  }
  return frames.size;
}

export function summarize(samples, duration) {
  const delivered = samples.filter((s) => s.seen !== null);
  const gaps = delivered.slice(1).map((s, i) => s.seen - delivered[i].seen);
  let nextSeen = null;
  let newestWithinFrame = 0;
  for (let i = samples.length - 1; i >= 0; i--) {
    const s = samples[i];
    if (s.seen !== null) nextSeen = nextSeen === null ? s.seen : Math.min(nextSeen, s.seen);
    if (nextSeen !== null && nextSeen - (s.due ?? s.sent) <= 1000 / 60) newestWithinFrame++;
  }
  return {
    writes: samples.length,
    delivered: delivered.length,
    withinFrame: delivered.filter((s) => s.seen - (s.due ?? s.sent) <= 1000 / 60).length,
    newestWithinFrame,
    within50ms: delivered.filter((s) => s.seen - (s.due ?? s.sent) <= 50).length,
    perSecond: delivered.length * 1000 / duration,
    fromSend: percentiles(delivered.map((s) => s.seen - s.sent)),
    fromAck: percentiles(delivered.map((s) => s.seen - s.ack)),
    write: percentiles(samples.map((s) => s.ack - s.sent)),
    gap: gaps.length ? percentiles(gaps) : null,
    finalMs: samples.at(-1).seen - samples.at(-1).sent,
  };
}
