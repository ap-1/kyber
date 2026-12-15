// What the client spends on each delivery, from the listener's read resolving to `onValue`, with no
// server: the worker's bodies, written as it writes them (test/fake-link.ts), replayed through the
// real listener, `#apply`, the digest check, the events and the handles. A result of one row, and
// lists of 10 and 1,000 rows with one row changed a delivery, each watched as postgres.js's `sql`
// watches a query (rows as objects, each value by its type's parser), with one `onValue` handle.
//
//   node --expose-gc kybersql/bench/delivery.ts [--shapes one,ten,thousand] [--n 2000] [--cold 400] [--paused 100]
//
// `warm` deliveries go back to back. `cold` ones each follow a walk through 96 MB, which leaves the
// CPU's caches holding none of the client's code or data. `paused` ones each follow a 20 ms sleep, as
// the speed study's isolated writes did. Each phase interleaves the old delivery path and the new
// (`delivery.fast` in src/live.ts), one delivery each, and prints the
// median, the 10th and 90th percentiles, and the bytes allocated and collections per delivery.
// --keyed watches with a `key` option, so that a changed row is one `changed` event.
// --proofs on puts a proof of progress after each body, as a reply carries one for a client an await has waited on.
// --profile <file> writes a CPU profile of warm deliveries of one path (--path old|new).
import { writeFileSync } from "node:fs";
import { PerformanceObserver } from "node:perf_hooks";
import { setTimeout as sleep } from "node:timers/promises";
import { parseArgs } from "node:util";
import v8 from "node:v8";
import type { Field } from "../src/client.ts";
import { delivery, LiveManager, type LiveQuery, type Statement } from "../src/live.ts";
import { decoderFor } from "../src/values.ts";
import { fakeServer, type Page, type Text, Writer } from "../test/fake-link.ts";

const { values: a } = parseArgs({
  options: {
    shapes: { type: "string", default: "one,ten,thousand" },
    n: { type: "string", default: "2000" },
    cold: { type: "string", default: "400" },
    paused: { type: "string", default: "100" },
    warmup: { type: "string", default: "4000" },
    blocks: { type: "string", default: "8" },
    keyed: { type: "boolean", default: false },
    proofs: { type: "string", default: "off" },
    profile: { type: "string" },
    heap: { type: "string" },
    fresh: { type: "string" },
    "fresh-runs": { type: "string" },
    path: { type: "string", default: "new" },
  },
});

/** A query's rows read as postgres.js reads an awaited query's: an object a row, each value by its column type's parser (compat.ts's readRows). */
function decode(rows: (string | null)[][], fields: Field[]): Record<string, unknown>[] {
  const parsers = fields.map((f) => decoderFor(f.type));
  const out = new Array<Record<string, unknown>>(rows.length);
  for (let r = 0; r < rows.length; r++) {
    const raw = rows[r]!;
    const o: Record<string, unknown> = {};
    for (let j = 0; j < fields.length; j++) {
      const text = raw[j];
      o[fields[j]!.name] = text === null || text === undefined ? null : parsers[j]!(text);
    }
    out[r] = o;
  }
  return out;
}

interface Shape {
  name: string;
  cols: [string, number][];
  rows: Text[];
  /** The rows after the `i`th change: one row's value changed in place. */
  change(rows: Text[], i: number): Text[];
}

const list = (n: number): Shape => ({
  name: n === 10 ? "ten" : "thousand",
  cols: [["id", 23], ["title", 25], ["v", 23]],
  rows: Array.from({ length: n }, (_, i) => [String(i + 1), `row ${i + 1}`, "0"]),
  change: (rows, i) => {
    const at = (i * 7) % rows.length;
    const next = rows.slice();
    next[at] = [rows[at]![0]!, rows[at]![1]!, String(i + 1)];
    return next;
  },
});

const SHAPES: Record<string, Shape> = {
  one: { name: "one", cols: [["v", 23]], rows: [["0"]], change: (_, i) => [[String(i + 1)]] },
  ten: list(10),
  thousand: list(1000),
};

/** A live query of a shape on a fake server, and a way to hand it its next result and wait for `onValue`. */
async function open(shape: Shape) {
  const server = fakeServer();
  const manager = new LiveManager(server.link);
  const writer = new Writer(shape.cols);
  let seq = 0;
  let txid = 1000;
  let serial = 0;
  let seen: (() => void) | undefined;
  let at = 0;
  const statement: Statement<Record<string, unknown>[]> = { text: `select ${shape.name}`, params: [], decode, source: {}, rowwise: true };
  const watching = manager.subscribe(statement, {
    onValue: () => {
      at = performance.now();
      seen?.();
    },
    ...(a.keyed ? { key: (row: Record<string, unknown>) => row.id } : {}),
  } as never) as Promise<LiveQuery<Record<string, unknown>[]>>;
  await server.reading();
  const id = server.subscribed[0]!.id;
  server.page([[String(++seq), id, JSON.stringify(writer.whole(shape.rows))]]);
  const live = await watching;
  let rows = shape.rows;
  let i = 0;
  return {
    live,
    /** The next `count` results' pages, written before any is delivered, so that a measurement holds the client's work alone: each body, and the worker's proof after it, as every read carries one. */
    prepare(count: number): Page[] {
      const pages: Page[] = [];
      for (let k = 0; k < count; k++) {
        rows = shape.change(rows, i++);
        const s = String(++seq);
        const body = JSON.stringify(writer.next(rows, [String(++txid)]));
        const proof = JSON.stringify({ serial: String(++serial), newest: String(txid), mask: "18446744073709551615", epoch: server.epoch, told: 1, except: [] });
        pages.push(a.proofs === "on" ? [[s, id, body], [s, "-1", proof]] : [[s, id, body]]);
      }
      return pages;
    },
    /** The microseconds from the read resolving to `onValue`. */
    async deliver(page: Page): Promise<number> {
      await server.reading();
      const done = new Promise<void>((resolve) => (seen = resolve));
      const t0 = performance.now();
      server.page(page);
      await done;
      return (at - t0) * 1000;
    },
    async close() {
      server.close();
      await live.close();
      await manager.end();
    },
  };
}

/** A walk through more memory than the CPU's caches hold, writing a byte a cache line. */
const big = new Uint8Array(96 * 1024 * 1024);
function evict(): void {
  for (let i = 0; i < big.length; i += 64) big[i] = (big[i]! + 1) & 0xff;
}

const pct = (v: number[], p: number) => {
  const s = [...v].sort((x, y) => x - y);
  return s[Math.min(s.length - 1, Math.max(0, Math.ceil((s.length * p) / 100) - 1))]!;
};
const fmt = (v: number[]) => `p50 ${pct(v, 50).toFixed(1)}  p10 ${pct(v, 10).toFixed(1)}  p90 ${pct(v, 90).toFixed(1)}`;

let gcs = 0;
new PerformanceObserver((l) => (gcs += l.getEntries().length)).observe({ entryTypes: ["gc"] });
const allocated = () => (v8.getHeapStatistics() as { total_allocated_bytes: number }).total_allocated_bytes;

if (a.fresh) {
  // A process of its own on one path, as the speed study's isolated phase ran: 8 round trips, then each delivery after a 20 ms sleep, the code not yet warm.
  delivery.fast = a.fresh === "new";
  const q = await open(SHAPES[a.shapes.split(",")[0]!]!);
  for (const page of q.prepare(8)) await q.deliver(page);
  const times: number[] = [];
  for (const page of q.prepare(Number(a.n))) {
    await sleep(20);
    times.push(await q.deliver(page));
  }
  console.log(JSON.stringify(times));
  process.exit(0);
}
if (a["fresh-runs"]) {
  const { execFileSync } = await import("node:child_process");
  const runs: Record<"old" | "new", number[][]> = { old: [], new: [] };
  for (let r = 0; r < 2 * Number(a["fresh-runs"]); r++) {
    const p = r % 2 ? "new" : "old";
    const out = execFileSync(process.execPath, [import.meta.filename, "--fresh", p, "--shapes", a.shapes.split(",")[0]!, "--n", a.n], { encoding: "utf8" });
    runs[p].push(JSON.parse(out.trim().split("\n").at(-1)!));
  }
  for (const p of ["old", "new"] as const) {
    const all = runs[p].flat();
    const thirds = [0, 1, 2].map((t) => all.filter((_, i) => Math.floor((i % Number(a.n)) / (Number(a.n) / 3)) === t));
    console.log(`fresh ${p}  all ${fmt(all)}  by thirds of each run: ${thirds.map((v) => pct(v, 50).toFixed(1)).join(" / ")} µs, ${runs[p].length} processes`);
  }
  process.exit(0);
}
if (a.heap) {
  // Where warm deliveries of one path allocate, sampled every 64 bytes, collected objects included.
  const { Session } = await import("node:inspector/promises");
  const q = await open(SHAPES[a.shapes.split(",")[0]!]!);
  delivery.fast = a.path !== "old";
  for (const body of q.prepare(Number(a.warmup))) await q.deliver(body);
  const bodies = q.prepare(Number(a.n));
  const session = new Session();
  session.connect();
  await session.post("HeapProfiler.startSampling", { samplingInterval: 64, includeObjectsCollectedByMajorGC: true, includeObjectsCollectedByMinorGC: true });
  for (const body of bodies) await q.deliver(body);
  const { profile } = await session.post("HeapProfiler.stopSampling");
  writeFileSync(a.heap, JSON.stringify(profile));
  await q.close();
  process.exit(0);
}

if (a.profile) {
  const { Session } = await import("node:inspector/promises");
  const shape = SHAPES[a.shapes.split(",")[0]!]!;
  const q = await open(shape);
  delivery.fast = a.path !== "old";
  for (const body of q.prepare(Number(a.warmup))) await q.deliver(body);
  const bodies = q.prepare(Number(a.n));
  const session = new Session();
  session.connect();
  await session.post("Profiler.enable");
  await session.post("Profiler.setSamplingInterval", { interval: 20 });
  await session.post("Profiler.start");
  for (const body of bodies) await q.deliver(body);
  const { profile } = await session.post("Profiler.stop");
  writeFileSync(a.profile, JSON.stringify(profile));
  await q.close();
  process.exit(0);
}

const results: Record<string, unknown>[] = [];
for (const name of a.shapes.split(",")) {
  const shape = SHAPES[name]!;
  const q = await open(shape);
  const time: Record<"old" | "new", Record<string, number[]>> = { old: { warm: [], cold: [], paused: [] }, new: { warm: [], cold: [], paused: [] } };
  const paths = ["old", "new"] as const;
  // Both paths warmed, as an application long past its first deliveries is.
  for (const [k, body] of q.prepare(Number(a.warmup)).entries()) {
    delivery.fast = k % 2 === 1;
    await q.deliver(body);
  }
  for (const [k, body] of q.prepare(2 * Number(a.n)).entries()) {
    const p = paths[k % 2]!;
    delivery.fast = p === "new";
    time[p].warm!.push(await q.deliver(body));
  }
  for (const [k, body] of q.prepare(2 * Number(a.cold)).entries()) {
    const p = paths[k % 2]!;
    delivery.fast = p === "new";
    evict();
    time[p].cold!.push(await q.deliver(body));
  }
  for (const [k, body] of q.prepare(2 * Number(a.paused)).entries()) {
    const p = paths[k % 2]!;
    delivery.fast = p === "new";
    await sleep(20);
    time[p].paused!.push(await q.deliver(body));
  }
  // What a delivery allocates, how often that collects, and the CPU time it takes, the bench's own included: runs of one path at a time, alternated.
  const bytes: Record<"old" | "new", number[]> = { old: [], new: [] };
  const collections: Record<"old" | "new", number[]> = { old: [], new: [] };
  const cpu: Record<"old" | "new", number[]> = { old: [], new: [] };
  const run = 500;
  for (let r = 0; r < 2 * Number(a.blocks); r++) {
    const p = paths[r % 2]!;
    delivery.fast = p === "new";
    const pages = q.prepare(run);
    globalThis.gc?.();
    const before = allocated();
    const gcBefore = gcs;
    const usage = process.cpuUsage();
    for (const page of pages) await q.deliver(page);
    const used = process.cpuUsage(usage);
    bytes[p].push((allocated() - before) / run);
    cpu[p].push((used.user + used.system) / run);
    // An observer hears of a collection a turn later.
    await sleep(1);
    collections[p].push((gcs - gcBefore) / run);
  }
  await q.close();
  for (const p of paths) {
    const b = bytes[p].sort((x, y) => x - y)[Math.floor(bytes[p].length / 2)]!;
    const c = collections[p].reduce((x, y) => x + y, 0) / collections[p].length;
    const u = pct(cpu[p], 50);
    console.log(`${name.padEnd(8)} ${p}  warm ${fmt(time[p].warm!)}  cold ${fmt(time[p].cold!)}  paused ${fmt(time[p].paused!)}  µs; CPU ${u.toFixed(1)} µs, ${Math.round(b)} B and ${(c * 1000).toFixed(2)} GCs per 1000 deliveries`);
    results.push({ shape: name, path: p, keyed: a.keyed, warm: time[p].warm, cold: time[p].cold, paused: time[p].paused, cpu: cpu[p], bytes: b, gcsPer1000: c * 1000 });
  }
}
if (process.env.DELIVERY_OUT) writeFileSync(process.env.DELIVERY_OUT, JSON.stringify(results));
