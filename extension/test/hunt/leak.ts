// Whether the worker's memory and descriptors grow over a long life. Each workload runs in rounds that return to the
// same logical state, on a worker that stays up (a live query of its own keeps it from its idle exit), so whatever
// still grows after a warm-up is a leak, or something that only grows, and has to be named. After each round the
// worker is measured, a slope is fitted against the operations run, and the context that grew is named. Exits nonzero
// on a slope past its limit, or on a workload that did not reach what it is there to reach.
//
//   env -u NODE_COMPAT nub extension/test/hunt/leak.ts --url <url> --log <server log> [--workloads a,b] [--rounds 24] [--warmup 6] [--mixed-minutes 60] [--mixed-workloads a,b] [--out <file.json>] [--sanitized]
//
// --sanitized is for a server under AddressSanitizer, whose quarantine holds what is freed: nothing is asked of its
// allocator, and the contexts and descriptors alone are judged.
//
// LEAK_PG and LEAK_LOG name the server too. The server must be a throwaway with kyber preloaded: this makes and drops
// the database kyber_leak, changes settings with ALTER SYSTEM, makes roles, and cancels the worker's reruns.
//
// What is measured, after each round, with nothing running:
//   memory      kyber.server().memory: what the worker's memory contexts hold, walked once a second, blocks and all
//   used        what those contexts hold in use, from pg_log_backend_memory_contexts in the server's log: exact, with no
//               block's step in it, so the measure a small palloc leak shows on first; and it names the context that grew
//   malloc      vmmap's bytes allocated in the malloc zones, on macOS (RSS and the footprint count touched shared buffers,
//               this does not); /proc/<pid>/smaps_rollup's anonymous memory on Linux. It sees what no context does
//   allocs      how many allocations those zones hold, exact where bytes are rounded, so the measure a small malloc leak
//               shows on first; macOS only
//   footprint   the process's physical footprint less the empty regions malloc holds for reuse, macOS only; limited loosely,
//               since it follows shared buffers until they saturate
//   fds         open descriptors, from lsof or /proc, less the relation and WAL files Postgres keeps open itself: its file cache
//               holds up to max_files_per_process, and a cache rebuild that reads the catalogs from disk opens dozens at once
//   shm         what the process maps as shared memory: the delivery area, as it grows; macOS only
//   undelivered kyber.server().undelivered_bytes with every client caught up: bodies nothing will free
//
// vmmap takes its sample from a forked corpse: on the live process it suspends the worker for as long as it takes, and a
// rerun suspended past its limit and grace ends the worker, as a query that took no notice of its timeout.
//
// Run it on a small shared_buffers (16MB), so that the footprint saturates, and with max_prepared_transactions above 0.
import { execFile } from "node:child_process";
import { closeSync, openSync, readdirSync, readFileSync, readlinkSync, readSync, statSync, writeFileSync } from "node:fs";
import { platform } from "node:os";
import { parseArgs } from "node:util";
// KYBERSQL names the reference client's entry point, this checkout's by default.
const { Postgres } = (await import(process.env.KYBERSQL ?? "../../../kybersql/test/reference/index.ts")) as typeof import("../../../kybersql/test/reference/index.ts");
type Client = InstanceType<typeof Postgres>;
type Live = Awaited<ReturnType<Client["watch"]>>;

const { values: args } = parseArgs({
  options: {
    url: { type: "string" },
    log: { type: "string" },
    workloads: { type: "string" },
    rounds: { type: "string", default: "24" },
    warmup: { type: "string", default: "6" },
    "mixed-minutes": { type: "string", default: "0" },
    "mixed-workloads": { type: "string" },
    "cycle-seconds": { type: "string", default: "75" },
    out: { type: "string" },
    list: { type: "boolean", default: false },
    sanitized: { type: "boolean", default: false },
  },
});
const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));
const DB = process.env.LEAK_DB ?? "kyber_leak";
const LONG = 300_000;
const baseUrl = args.url ?? process.env.LEAK_PG ?? "";
const roundsWanted = Number(args.rounds);
const warmup = Number(args.warmup);
const lit = (s: string) => `'${s.replace(/'/g, "''")}'`;
const say = (s: string) => console.log(`${new Date().toISOString().slice(11, 19)} ${s}`);
const kb = (n: number) => `${(n / 1024).toFixed(0)} kB`;

// --- What a slope may be. A real leak passes both: bytes an operation, and what the whole run grew by. Allocators step by blocks, so neither alone. ---

type Measure = "memory" | "used" | "malloc" | "allocs" | "footprint" | "fds" | "shm" | "undelivered";
const LIMITS: Record<Measure, { floor: number; perOp: number; unit: string }> = {
  memory: { floor: 256 * 1024, perOp: 1, unit: "B" },
  used: { floor: 32 * 1024, perOp: 0.5, unit: "B" },
  malloc: { floor: 512 * 1024, perOp: 2, unit: "B" },
  allocs: { floor: 500, perOp: 0.02, unit: "allocs" },
  footprint: { floor: 32 * 1024 * 1024, perOp: 32, unit: "B" },
  fds: { floor: 8, perOp: 0, unit: "fds" },
  // The delivery area grows by doubling, to twice kyber.delivery_memory at most (the mixed run's 16 MB, each workload's 8 or 64 MB).
  shm: { floor: 256 * 1024 * 1024, perOp: 0, unit: "B" },
  undelivered: { floor: 256 * 1024, perOp: 0, unit: "B" },
};
const MEASURES = Object.keys(LIMITS) as Measure[];

type Named = Record<string, { total: number; used: number; n: number }>;
type Sample = {
  round: number;
  ops: number;
  reruns: number;
  pid: number;
  memory: number;
  used: number | null;
  decoding: number;
  undelivered: number;
  evictions: number;
  queries: number;
  deltaQueries: number;
  subscriptions: number;
  plans: number;
  recycles: number;
  footprint: number | null;
  peak: number | null;
  malloc: number | null;
  allocs: number | null;
  shm: number | null;
  fds: number | null;
  rss: number | null;
  contexts: Contexts | null;
};
type Contexts = { total: number; used: number; runUsed: number; heldUsed: number; byName: Named; cats: Record<string, number> };

const median = (a: number[]) => {
  const s = [...a].sort((x, y) => x - y);
  return s.length ? s[Math.floor(s.length / 2)]! : 0;
};
function theilSen(xs: number[], ys: number[]): number {
  const slopes: number[] = [];
  for (let i = 0; i < xs.length; i++) for (let j = i + 1; j < xs.length; j++) if (xs[j]! > xs[i]!) slopes.push((ys[j]! - ys[i]!) / (xs[j]! - xs[i]!));
  return median(slopes);
}
type Fit = { slope: number; net: number; first: number; last: number; n: number; limitPerOp: number; found: boolean };
function fit(samples: Sample[], m: Measure, floor = LIMITS[m].floor): Fit | null {
  const usable = samples.filter((s) => s[m] !== null);
  if (usable.length < 6) return null;
  const xs = usable.map((s) => s.ops);
  const ys = usable.map((s) => s[m] as number);
  const third = Math.max(2, Math.floor(usable.length / 3));
  const first = median(ys.slice(0, third));
  const last = median(ys.slice(-third));
  const slope = theilSen(xs, ys);
  const net = last - first;
  const limit = LIMITS[m];
  return { slope, net, first, last, n: usable.length, limitPerOp: limit.perOp, found: slope > limit.perOp && net >= floor };
}

// --- Measuring ---

const run = (cmd: string, cmdArgs: string[]) =>
  new Promise<string>((resolve, reject) => execFile(cmd, cmdArgs, { maxBuffer: 256 * 1024 * 1024, timeout: 300_000 }, (e, out) => (e ? reject(e) : resolve(out))));
const size = (s: string): number => {
  const m = /^([\d.]+)([KMGT]?)$/.exec(s);
  if (!m) return NaN;
  return Number(m[1]) * { "": 1, K: 1024, M: 1024 ** 2, G: 1024 ** 3, T: 1024 ** 4 }[m[2] as "" | "K"]!;
};
async function vmStats(pid: number) {
  const out: Pick<Sample, "footprint" | "peak" | "malloc" | "allocs" | "shm" | "rss"> = { footprint: null, peak: null, malloc: null, allocs: null, shm: null, rss: null };
  // Sampling a sanitized process takes long enough, under its shadow memory, to stall a rerun past its limit and grace.
  if (args.sanitized) return out;
  if (platform() === "linux") {
    const rollup = readFileSync(`/proc/${pid}/smaps_rollup`, "utf8");
    out.malloc = Number(/^Anonymous:\s+(\d+)/m.exec(rollup)?.[1] ?? NaN) * 1024;
    out.rss = Number(/^Rss:\s+(\d+)/m.exec(rollup)?.[1] ?? NaN) * 1024;
    return out;
  }
  const text = await run("vmmap", ["--summary", "-forkCorpse", String(pid)]);
  out.peak = size(/Physical footprint \(peak\):\s+(\S+)/.exec(text)?.[1] ?? "");
  const shm = /^shared memory\s+(\S+)/m.exec(text);
  out.shm = shm ? size(shm[1]!) : 0;
  let bytes = 0;
  let count = 0;
  const zones = text.slice(text.search(/^MALLOC ZONE/m));
  for (const line of zones.split("\n").slice(2)) {
    const p = line.trim().split(/\s+/);
    if (p.length < 8 || p[0] === "TOTAL") break;
    count += Number(p[5]);
    bytes += size(p[6]!);
  }
  out.malloc = bytes;
  out.allocs = count;
  const fp = await run("footprint", ["-f", "bytes", "-p", String(pid)]);
  out.footprint = Number(/phys_footprint:\s+(\d+)/.exec(fp)?.[1] ?? NaN);
  // Large blocks freed and held for reuse: macOS keeps gigabytes of them dirty, then lets them go when it chooses, and they are in no one's use.
  for (const [, dirty, swapped] of text.matchAll(/^MALLOC\S* \(empty\)\s+\S+\s+\S+\s+(\S+)\s+(\S+)/gm)) out.footprint -= size(dirty!) + size(swapped!);
  out.rss = Number((await run("ps", ["-o", "rss=", "-p", String(pid)])).trim()) * 1024;
  return out;
}
/** A table's, an index's or a fork's segment, or a WAL segment: files Postgres opens and closes itself. */
const POSTGRES_FILE = /\/(?:(?:base\/\d+|global|pg_tblspc\/\d+\/[^/]+\/\d+)\/(?:t\d+_)?\d+(?:_fsm|_vm|_init)?(?:\.\d+)?|pg_wal\/[0-9A-F]{24})$/;

async function fdCount(pid: number): Promise<number> {
  if (platform() === "linux")
    return readdirSync(`/proc/${pid}/fd`).filter((fd) => {
      try {
        return !POSTGRES_FILE.test(readlinkSync(`/proc/${pid}/fd/${fd}`));
      } catch {
        return false; // closed since it was listed
      }
    }).length;
  // lsof exits nonzero for what it cannot read; what it printed still counts.
  const out = await new Promise<string>((resolve) => execFile("lsof", ["-nP", "-p", String(pid)], { maxBuffer: 64 * 1024 * 1024, timeout: 300_000 }, (_e, o) => resolve(o)));
  // txt, cwd and the like are mappings; only those with a number are descriptors.
  return out.split("\n").filter((l) => /^\S+\s+\d+\s+\S+\s+\d+[rwu]/.test(l) && !POSTGRES_FILE.test(l.split(/\s+/).slice(8).join(" "))).length;
}

/** The worker's contexts, as the server's log says them: by name, and the sum of what a design decision needs apart. */
function parseContexts(lines: string[]): Contexts {
  const byName: Named = {};
  const cats: Record<string, number> = { queries: 0, readsets: 0, plans: 0, decoding: 0, caches: 0, run: 0, other: 0 };
  const stack: string[] = [];
  let total = 0;
  let used = 0;
  let runUsed = 0;
  let heldUsed = 0;
  for (const line of lines) {
    const grand = /Grand total: (\d+) bytes in \d+ blocks; \d+ free \(\d+ chunks\); (\d+) used/.exec(line);
    if (grand) {
      total = Number(grand[1]);
      used = Number(grand[2]);
      continue;
    }
    const m = /level: (\d+); (?:(\d+) more child contexts containing|([^:]+):) (\d+) total in \d+ blocks?; \d+ free \(\d+ chunks\); (\d+) used/.exec(line);
    if (!m) continue;
    const level = Number(m[1]);
    const t = Number(m[4]);
    const u = Number(m[5]);
    // Past a hundred children a parent's are summed, on a line of the parent's level: the name is the parent's.
    let name = m[3];
    if (name === undefined) {
      stack.length = level;
      name = `${stack[level - 1] ?? "?"}/rest`;
    } else {
      stack.length = level - 1;
      stack[level - 1] = name;
    }
    const e = (byName[name] ??= { total: 0, used: 0, n: 0 });
    e.total += t;
    e.used += u;
    e.n += m[2] ? Number(m[2]) : 1;
    const path = m[3] === undefined ? name : stack.join("/");
    let cat = "other";
    if (/kyber batch|kyber requests|kyber row|TopTransactionContext|TopPortalContext/.test(path)) cat = "run";
    else if (/kyber query|kyber delta rows|kyber delta queries|kyber changes|kyber worker\/rest/.test(path)) cat = "queries";
    else if (/kyber registry|kyber subscription/.test(path)) cat = "readsets";
    else if (/CachedPlan|SPI Plan|kyber delta plan/.test(path)) cat = "plans";
    else if (/ReorderBuffer|Logical decoding|Change|Tuples|TXN|Snapshot Builder|kyber transaction|kyber change/.test(path)) cat = "decoding";
    else if (/CacheMemoryContext/.test(path)) cat = "caches";
    cats[cat]! += t;
    if (cat === "run") runUsed += u;
    if (cat === "queries" || cat === "readsets") heldUsed += u;
  }
  return { total, used, runUsed, heldUsed, byName, cats };
}

class Probe {
  readonly admin: Client;
  readonly log: string;
  #lock: Promise<unknown> = Promise.resolve();
  constructor(admin: Client, log: string) {
    this.admin = admin;
    this.log = log;
  }
  async server(): Promise<any> {
    return JSON.parse(((await this.admin.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s);
  }
  /** One at a time: each takes the log from where it stood. */
  contexts(pid: number): Promise<Contexts | null> {
    const next = this.#lock.then(() => this.#contexts(pid));
    this.#lock = next.catch(() => null);
    return next;
  }
  async #contexts(pid: number): Promise<Contexts | null> {
    const from = statSync(this.log).size;
    await this.admin.query("select pg_log_backend_memory_contexts($1)", [pid]);
    const deadline = Date.now() + 60_000;
    const tag = `[${pid}]`;
    while (Date.now() < deadline) {
      await sleep(100);
      const fd = openSync(this.log, "r");
      const to = statSync(this.log).size;
      const buf = Buffer.alloc(to - from);
      readSync(fd, buf, 0, buf.length, from);
      closeSync(fd);
      const lines = buf.toString("utf8").split("\n").filter((l) => l.includes(tag));
      if (lines.some((l) => l.includes("Grand total:"))) return parseContexts(lines);
    }
    return null;
  }
}

// --- Workloads ---

type Ctx = {
  url: string;
  admin: Client;
  probe: Probe;
  /** A client for this workload, ended with it. */
  client(max?: number, extra?: Record<string, unknown>): Client;
  /** A number for a name this workload makes: never used in this run, or in the mixed run one of a few, so that what Postgres keeps per name saturates. */
  next(): number;
  /** Says a path was reached: a workload's `must` names those it is there for. */
  hit(label: string): void;
  /** Whether this is the mixed run: other workloads share the worker. */
  mixed: boolean;
};
type Workload = {
  name: string;
  /** ALTER DATABASE, for the worker that starts after it. */
  db?: Record<string, string>;
  /** ALTER SYSTEM, with a reload. */
  server?: Record<string, string>;
  /** The paths it is there for: a run that reaches none of one failed to test it. */
  must?: string[];
  /** Fewer rounds than asked, for one whose every round waits for a lease. */
  roundsOver?: number;
  setup(c: Ctx): Promise<void>;
  /** One round: back at the same state when it resolves, or `state` is what it holds. Returns the operations it ran. */
  round(c: Ctx, state: any): Promise<number>;
  /** What must have been reached, from the change in kyber.server() over the run; a reason when it was not. */
  covers?(before: any, after: any, c: Ctx): Promise<string | null> | string | null;
  /** Growth that is not a leak but cannot be avoided, in bytes per operation, and why: anything past it is still a finding. */
  known?: { perOp: number; why: string };
  /** What the queries and their read sets hold moves by up to megabytes either way as runs rebuild it: `used` leaves it out, and the measures that see blocks allow for it. */
  stateInQueries?: boolean;
};
const QUERY_STATE_FLOOR = 4 * 1024 * 1024;
const settled = async <T>(ps: Promise<T>[]) => {
  const r = await Promise.allSettled(ps);
  return r.filter((x): x is PromiseFulfilledResult<Awaited<T>> => x.status === "fulfilled").map((x) => x.value);
};
const closeAll = (lives: Live[]) => Promise.allSettled(lives.map((l) => l.close()));
const syncAll = (lives: Live[]) => Promise.allSettled(lives.map((l) => l.sync({ timeout: LONG })));
const SKIP = /max_worker_memory/;
/** A live query, waiting while the budget refuses one: another workload holds it, in the mixed run. */
async function watch(c: Client, text: string, params: unknown[] = [], options: any = {}): Promise<Live> {
  // An identity goes through as(), which the driver takes it by.
  const { as, ...rest } = options;
  const on = as ? c.as(as) : c;
  for (let i = 0; ; i++) {
    try {
      return await on.watch(text, params as never, rest);
    } catch (e) {
      if (!SKIP.test(String(e)) || i >= 60) throw e;
      await sleep(1000);
    }
  }
}
/** Live queries that stay across rounds: one that ended (a false timeout on a loaded machine, the mixed run's budget) comes back. */
class Holds {
  items: { text: string; params: unknown[]; options: any; live?: Live }[] = [];
  add(text: string, params: unknown[] = [], options: any = {}) {
    this.items.push({ text, params, options });
  }
  async ensure(c: Client) {
    await Promise.allSettled(
      this.items.map(async (h) => {
        if (h.live?.status !== "live") {
          await h.live?.close().catch(() => {});
          h.live = await watch(c, h.text, h.params, h.options);
        }
      }),
    );
  }
  async sync() {
    await syncAll(this.items.map((h) => h.live).filter((l): l is Live => l !== undefined));
  }
  get ended() {
    return this.items.filter((h) => h.live?.status !== "live").length;
  }
}
/** Waits for a live query to end in an error, as a rerun ends it: its message, or null. */
async function ended(l: Live, ms = 60_000): Promise<string | null> {
  const deadline = Date.now() + ms;
  while (Date.now() < deadline) {
    const e = await l.sync({ timeout: 5000 }).then(
      () => null,
      (x: unknown) => String(x),
    );
    if (l.status === "error") return e ?? "error";
    await sleep(50);
  }
  return null;
}
/** Each of these ended with a message matching: says so under `label`. */
async function endedWith(c: Ctx, label: string, lives: Live[], re: RegExp, ms = 60_000) {
  const messages = await Promise.all(lives.map((l) => ended(l, ms)));
  for (const m of messages) if (m !== null && re.test(m)) c.hit(label);
}
/** A statement that a first run refuses, with a message matching: says so under `label`. */
async function refused(c: Ctx, label: string, client: Client, text: string, params: unknown[], re: RegExp, options: any = {}) {
  await watch(client, text, params, options).then(
    (l) => l.close(),
    (e: unknown) => {
      if (re.test(String(e))) c.hit(label);
    },
  );
}
const arrayLit = (a: string[]) => `{${a.map((v) => `"${v.replace(/(["\\])/g, "\\$1")}"`).join(",")}}`;
/** Without the driver: a client that subscribes, and reads only when told to. */
const raw = {
  next: (() => {
    let channel = BigInt(Date.now()) * 1000n;
    return () => String(channel++);
  })(),
  sub: async (c: Client, channel: string, text: string, params: string[] = []) =>
    ((await c.query<{ id: string; epoch: string }>("select id::text, epoch::text from kyber.subscribe($1::bigint, $2, $3::text[], null, null)", [channel, text, arrayLit(params)])) as [{ id: string; epoch: string }])[0],
  read: async (c: Client, channel: string, after: string, epoch: string, ms: number) => c.query<{ seq: string; sub: string; body: string }>("select seq::text, sub::text, body from kyber.next($1::bigint, $2::bigint, $3::int, $4::bigint)", [channel, after, ms, epoch]),
  drop: (c: Client, id: string) => c.query("select kyber.unsubscribe($1::bigint)", [id]),
};

async function ownerTable(c: Ctx, name: string, owners: number, each: number, kind = "") {
  await c.admin.query(`create ${kind} table ${name} (id int primary key, owner int not null, n int not null default 0, title text not null)`);
  await c.admin.query(`create index on ${name} (owner)`);
  await c.admin.query(`insert into ${name} select g, g % ${owners}, 0, 't' || g from generate_series(1, ${owners * each}) g`);
  await c.admin.query(`analyze ${name}`);
}

const roundWrites = async (w: Client, table: string, owners: number, each: number, writes: number) => {
  let ops = 0;
  const rows = owners * each;
  await settled(
    Array.from({ length: 4 }, async (_, t) => {
      for (let i = 0; i < writes / 4; i++) {
        const id = 1 + Math.floor(Math.random() * rows);
        switch (i % 5) {
          case 0:
          case 1:
            await w.query(`update ${table} set n = 1 - n where id = $1`, [id]);
            ops++;
            break;
          case 2: {
            // In and out: the result grows and shrinks, and the key is learned and dropped.
            const added = 10_000_000 + t * 1_000_000 + i;
            await w.query(`insert into ${table} values ($1, $2, 0, 'new')`, [added, id % owners]);
            await w.query(`delete from ${table} where id = $1`, [added]);
            ops += 2;
            break;
          }
          case 3: {
            // To another owner and back: out of one result and into another.
            await w.query(`update ${table} set owner = owner + 1 where id = $1`, [id]);
            await w.query(`update ${table} set owner = owner - 1 where id = $1`, [id]);
            ops += 2;
            break;
          }
          default:
            await w.query(`update ${table} set title = title where id = $1`, [id]);
            ops++;
        }
      }
    }),
  );
  return ops;
};

const workloads: Workload[] = [
  {
    name: "churn-same",
    async setup(c) {
      await ownerTable(c, "lk_a", 20, 20);
    },
    async round(c, st) {
      st.c ??= c.client(4);
      const text = "select id, n, title from lk_a where owner = $1 order by id";
      const lives = await settled(Array.from({ length: 200 }, (_, i) => watch(st.c, text, [i % 4])));
      await syncAll(lives.slice(0, 1));
      await closeAll(lives);
      return 200;
    },
  },
  {
    name: "churn-params",
    async setup(c) {
      await ownerTable(c, "lk_b", 200, 5);
    },
    async round(c, st) {
      st.c ??= c.client(4);
      const text = "select id, n, title from lk_b where owner = $1 order by id";
      const lives = await settled(Array.from({ length: 200 }, (_, i) => watch(st.c, text, [i])));
      await st.c.query("update lk_b set n = 1 - n where id = 1");
      await syncAll(lives.slice(0, 1));
      await closeAll(lives);
      return 200;
    },
  },
  {
    name: "churn-text",
    async setup(c) {
      await ownerTable(c, "lk_c", 20, 5);
    },
    async round(c, st) {
      st.c ??= c.client(4);
      const lives = await settled(Array.from({ length: 100 }, (_, i) => watch(st.c, `select id as c${c.next()}, title from lk_c where owner = $1 order by id`, [i % 20])));
      await syncAll(lives.slice(0, 1));
      await closeAll(lives);
      return 100;
    },
  },
  {
    // An identity of its own each time, with a constant number live: the same setting's name, a new value, so that nothing Postgres keeps per name grows.
    name: "churn-identity",
    async setup(c) {
      await ownerTable(c, "lk_id", 20, 5);
    },
    async round(c, st) {
      st.c ??= c.client(4);
      const lives = await settled(Array.from({ length: 100 }, (_, i) => watch(st.c, "select id, title from lk_id where owner = $1 order by id", [i % 20], { as: { settings: { "app.who": String(c.next()) } } })));
      await syncAll(lives.slice(0, 1));
      await closeAll(lives);
      return 100;
    },
  },
  {
    // A new text each time that the worker refuses or that fails at its first run: nothing of it may stay.
    name: "churn-refused",
    async setup(c) {
      await ownerTable(c, "lk_rf", 20, 5);
    },
    async round(c, st) {
      st.c ??= c.client(4);
      const n = c.next();
      const texts: [string, unknown[]][] = [
        [`select now() as c${n}`, []],
        [`select id as c${n}, 1 / 0 as z from lk_rf`, []],
        [`select id as c${n} from lk_rf where id = $1::int`, ["not a number"]],
        [`select * from lk_no_such_${n}`, []],
        [`select from where ${n}`, []],
        [`insert into lk_rf values (${n}, 0, 0, 'x')`, []],
        [`select ${n} as a, $1::int as b`, []],
        [`select id, ${n} as c from lk_rf for update`, []],
      ];
      await Promise.allSettled(texts.map(([t, p]) => (st.c as Client).watch(t, p as never)));
      // And one that runs, a few times, then fails: its text and plan were kept.
      const live = await watch(st.c, `select id as c${n}, 1 / (n + 1) as z from lk_rf where owner = $1 order by id`, [n % 20]);
      await st.c.query("update lk_rf set n = -1 where owner = $1", [n % 20]);
      await ended(live, 20_000);
      await live.close();
      await st.c.query("update lk_rf set n = 0 where owner = $1", [n % 20]);
      return texts.length + 1;
    },
  },
  {
    // A row type of a new shape each time, which Postgres's own record cache keeps for the process's life.
    name: "churn-shapes",
    async setup(c) {
      await ownerTable(c, "lk_d", 20, 5);
    },
    known: { perOp: 2000, why: "Postgres's typcache keeps every anonymous row type a process has blessed (RecordCacheHash, never freed); a statement of a new shape each time is what costs it" },
    async round(c, st) {
      st.c ??= c.client(4);
      const lives = await settled(Array.from({ length: 50 }, (_, i) => watch(st.c, `select (select x from (select id as c${c.next()}) x) as r from lk_d where owner = $1 order by id`, [i % 20])));
      await syncAll(lives.slice(0, 1));
      await closeAll(lives);
      return 50;
    },
  },
  {
    // A custom setting of a new name each time: "stays defined, empty, for the worker's life".
    name: "churn-settings",
    known: { perOp: 1000, why: "a placeholder setting a rerun has named stays defined for the process's life, as docs/design.md says; any subscriber can name a new one" },
    async setup(c) {
      await ownerTable(c, "lk_e", 20, 5);
    },
    async round(c, st) {
      st.c ??= c.client(4);
      const lives = await settled(
        Array.from({ length: 50 }, async (_, i) => {
          const n = c.next();
          return i % 2 === 0
            ? watch(st.c, "select id from lk_e where owner = $1 order by id", [i % 20], { as: { settings: { [`lk.s${n}`]: "v" } } })
            : watch(st.c, "select id, set_config($2, 'v', true) as s from lk_e where owner = $1 order by id", [i % 20, `lk.f${n}`]);
        }),
      );
      await syncAll(lives.slice(0, 1));
      await closeAll(lives);
      return 50;
    },
  },
  {
    // A TimeZone of a new spelling each time, which Postgres would keep for the process's life: refused, and so free. And the time zone database's own names, a few hundred, which it keeps.
    name: "churn-timezone",
    known: { perOp: 30_000, why: "a zone the time zone database names is kept for the worker's life, about 24 kB, and there are a few hundred: the mixed run takes them from a pool, which saturates" },
    must: ["refused-zone"],
    async setup(c) {
      await ownerTable(c, "lk_z", 20, 5);
    },
    async round(c, st) {
      st.c ??= c.client(4);
      st.zones ??= ((await c.admin.query<{ name: string }>("select name from pg_timezone_names order by name")) as { name: string }[]).map((r) => r.name);
      const letters = (n: number) => {
        let out = "";
        for (let i = 0; i < 6; i++, n = Math.floor(n / 26)) out += String.fromCharCode(65 + (n % 26));
        return out;
      };
      const text = "select id, created from (select id, timestamptz '2020-01-01' as created from lk_z where owner = $1) x order by id";
      for (let i = 0; i < 10; i++) await refused(c, "refused-zone", st.c, text, [String(i)], /TimeZone/, { as: { settings: { TimeZone: `${letters(c.next())}+3` } } });
      // A few each round, the same few in each run, so that what Postgres keeps of them saturates.
      const named = await settled(Array.from({ length: 10 }, (_, i) => (st.c as Client).as({ settings: { TimeZone: st.zones[(c.next() * 7) % Math.min(st.zones.length, c.mixed ? 200 : 40)]! } }).watch(text, [String(i)] as never)));
      await syncAll(named.slice(0, 1));
      await closeAll(named);
      return 20;
    },
  },
  {
    name: "rerun",
    db: { "kyber.delta_path": "off", "kyber.rerun_max_share": "100" },
    async setup(c) {
      await ownerTable(c, "lk_r", 100, 20);
    },
    async round(c, st) {
      st.c ??= c.client(4);
      st.w ??= c.client(4);
      if (!st.h) {
        st.h = new Holds();
        for (let i = 0; i < 100; i++) st.h.add("select id, n, title from lk_r where owner = $1 order by id", [i]);
        // Read whole: every write reruns these, so that a round is thousands of runs.
        for (let i = 0; i < 40; i++) st.h.add("select count(*) as n from lk_r where n >= $1", [-i]);
      }
      await st.h.ensure(st.c);
      const before = (await c.probe.server()).reruns;
      for (let i = 0; i < 4; i++) {
        await roundWrites(st.w, "lk_r", 100, 20, 40);
        await st.h.sync();
      }
      return (await c.probe.server()).reruns - before;
    },
    covers: (a, b) => (b.reruns - a.reruns > 1000 ? null : `only ${b.reruns - a.reruns} reruns`),
  },
  {
    name: "delta",
    db: { "kyber.rerun_max_share": "100", "kyber.delta_check_seconds": "2" },
    stateInQueries: true,
    async setup(c) {
      await ownerTable(c, "lk_t", 100, 20);
    },
    async round(c, st) {
      st.c ??= c.client(4);
      st.w ??= c.client(4);
      if (!st.h) {
        st.h = new Holds();
        for (let i = 0; i < 70; i++) st.h.add("select id, n, title from lk_t where owner = $1 order by id", [i]);
        for (let i = 70; i < 90; i++) st.h.add("select id, n from lk_t where owner = $1 order by n, id limit 5", [i]);
        for (let i = 1; i <= 10; i++) st.h.add("select title from lk_t where id = $1", [i]);
        // Overlapping ranges: a write reaches many.
        for (let i = 0; i < 40; i++) st.h.add("select id, n from lk_t where owner >= $1 and owner < $2 order by id", [i, i + 60]);
      }
      await st.h.ensure(st.c);
      const before = await c.probe.server();
      for (let i = 0; i < 4; i++) {
        await roundWrites(st.w, "lk_t", 100, 20, 40);
        await st.h.sync();
      }
      // More changes in one commit than the path holds: the breaker sends the query to a run.
      await st.w.query("update lk_t set n = 1 - n where owner = 3");
      await st.w.transaction(async (tx: any) => {
        for (let i = 0; i < 70; i++) await tx.query("update lk_t set n = 1 - n where id = (select min(id) from lk_t where owner = 4)");
      });
      await st.h.sync();
      const after = await c.probe.server();
      return after.deltas - before.deltas + after.reruns - before.reruns;
    },
    covers: (a, b) => (b.deltas - a.deltas > 200 ? (b.delta_checks - a.delta_checks > 0 ? null : "no delta check ran") : `only ${b.deltas - a.deltas} deltas`),
  },
  {
    name: "reserve",
    // The rows a LIMIT window's runs read past it, kept as keys and sort values: taken one at a time and eight at once as the window loses its first rows, and read again when they run out.
    db: { "kyber.rerun_max_share": "100", "kyber.delta_check_seconds": "2" },
    stateInQueries: true,
    async setup(c) {
      await c.admin.query("create table lk_lead (id int primary key, score int not null, name text not null)");
      await c.admin.query("create index on lk_lead (score, id)");
      await c.admin.query("insert into lk_lead select x, x, 'b' || x from generate_series(1, 20000) x");
      await c.admin.query("analyze lk_lead");
    },
    async round(c, st) {
      st.c ??= c.client(4);
      st.w ??= c.client(4);
      if (!st.h) {
        st.h = new Holds();
        // A reserve of 32, of 128, and of 512 once a commit leaves the last window eight short.
        for (const n of [200, 600, 2500]) st.h.add(`select id, score, name from lk_lead order by score, id limit ${n}`, []);
      }
      await st.h.ensure(st.c);
      const before = await c.probe.server();
      // The first row goes to the end, a commit at a time, and then the first eight at once.
      for (let i = 0; i < 64; i++) {
        await st.w.query("update lk_lead set score = (select max(score) from lk_lead) + 1 where id = (select id from lk_lead order by score, id limit 1)");
        await st.h.sync();
      }
      await st.w.query("update lk_lead set score = score + (select max(score) from lk_lead) where id in (select id from lk_lead order by score, id limit 8)");
      await st.h.sync();
      const after = await c.probe.server();
      return after.deltas - before.deltas + after.reruns - before.reruns;
    },
    covers: (a, b) => (b.deltas - a.deltas > 150 ? (b.delta_checks - a.delta_checks > 0 ? null : "no delta check ran") : `only ${b.deltas - a.deltas} deltas`),
  },
  {
    name: "aggregates",
    // What the worker keeps for a statement's groups: states moved by commits of one row and of hundreds, read again where an inverse declines, let go at a run, made for every group at once, and begun and ended with their groups.
    db: { "kyber.rerun_max_share": "100", "kyber.delta_check_seconds": "2", "kyber.delta_probation": "0" },
    stateInQueries: true,
    async setup(c) {
      // No index on the grouping column: a read of one group reads the table, so commits over many groups come to a read of every group at once.
      await c.admin.query("create table lk_g (id int primary key, g int not null, v int not null, amt numeric not null, who text not null)");
      await c.admin.query("alter table lk_g replica identity full");
      await c.admin.query("insert into lk_g select x, x % 400, x % 7, (x % 5) + 0.5, 'u' || (x % 9) from generate_series(1, 20000) x");
      await c.admin.query("analyze lk_g");
    },
    async round(c, st) {
      st.c ??= c.client(4);
      st.w ??= c.client(4);
      if (!st.h) {
        st.h = new Holds();
        st.h.add("select g, count(*)::int as c, sum(v)::int as s, sum(amt) as a, max(who) as hi from lk_g group by g order by g", []);
        st.h.add("select g, sum(amt) as a from lk_g group by g order by a desc, g limit 5", []);
        st.h.add("select count(*)::int as c, avg(amt) as a from lk_g where g < $1", [200]);
      }
      await st.h.ensure(st.c);
      // More changes in one commit than the path takes: a run, which lets every state go.
      await st.w.query("update lk_g set v = v");
      await st.h.sync();
      // Commits over every group, none held: runs, then a read of every group at once, then moves.
      for (let i = 0; i < 8; i++) {
        await st.w.query(`update lk_g set v = (v + 1) % 7 where id % 50 = ${i}`);
        await st.h.sync();
      }
      // Groups begin and end, the value with the most decimal places leaves its group, and a maximum leaves.
      for (let i = 0; i < 10; i++) {
        await st.w.query(`insert into lk_g values (${100000 + i}, ${1000 + i}, 1, 0.125, 'zz')`);
        await st.w.query(`insert into lk_g values (${200000 + i}, ${i}, 1, 0.0625, 'zzz')`);
        await st.h.sync();
        await st.w.query(`delete from lk_g where id in (${100000 + i}, ${200000 + i})`);
        await st.h.sync();
      }
      // The eight commits of ones, undone: the table is as it was.
      await st.w.query("update lk_g set v = (v + 6) % 7 where id % 50 < 8");
      await st.h.sync();
      return 50;
    },
    covers: (a, b) =>
      b.whole_folds - a.whole_folds < 5 ? `only ${b.whole_folds - a.whole_folds} whole folds` : b.maintained - a.maintained < 1000 ? `only ${b.maintained - a.maintained} group rows from kept states` : b.folds - a.folds < 20 ? `only ${b.folds - a.folds} folds` : null,
  },
  {
    name: "join_aggregates",
    // What the worker keeps for the groups of an aggregate over joins: states moved by the join rows a commit to either table takes away and adds, read again by group, made for every group at once, let go at a run, and the read set each of those statements adds to.
    db: { "kyber.rerun_max_share": "100", "kyber.delta_check_seconds": "2", "kyber.delta_probation": "0" },
    stateInQueries: true,
    async setup(c) {
      // No index on what the join reads of the many rows: a read of one group reads the table, so commits over many groups come to a read of every group at once.
      await c.admin.query("create table lk_ju (id int primary key, team int not null, name text not null)");
      await c.admin.query("create table lk_jm (id int primary key, usr int not null, v int not null, amt numeric not null)");
      await c.admin.query("alter table lk_ju replica identity full");
      await c.admin.query("alter table lk_jm replica identity full");
      await c.admin.query("insert into lk_ju select x, x % 400, 'u' || (x % 9) from generate_series(1, 2000) x");
      await c.admin.query("insert into lk_jm select x, 1 + (hashint4(x) & 2147483647) % 2000, x % 7, (x % 5) + 0.5 from generate_series(1, 20000) x");
      await c.admin.query("analyze lk_ju");
      await c.admin.query("analyze lk_jm");
    },
    async round(c, st) {
      st.c ??= c.client(4);
      st.w ??= c.client(4);
      if (!st.h) {
        st.h = new Holds();
        st.h.add("select u.team, count(*)::int as c, sum(m.v)::int as s, sum(m.amt) as a, max(u.name) as hi from lk_jm m join lk_ju u on u.id = m.usr group by u.team order by u.team", []);
        st.h.add("select u.name, sum(m.amt) filter (where m.v > 2) as a from lk_ju u join lk_jm m on m.usr = u.id where u.team < $1 group by u.name order by u.name", [300]);
        st.h.add("select count(*)::int as c, avg(m.amt) as a from lk_jm m join lk_ju u on u.id = m.usr where u.team < $1", [200]);
      }
      await st.h.ensure(st.c);
      // More changes in one commit than the path takes: a run, which lets every state go.
      await st.w.query("update lk_jm set v = v");
      await st.h.sync();
      // Commits over every group, none held: runs, then a read of every group at once, then moves by join rows.
      for (let i = 0; i < 8; i++) {
        await st.w.query(`update lk_jm set v = (v + 1) % 7 where id % 50 = ${i}`);
        await st.h.sync();
      }
      // Users change teams, to teams nobody was in and back, and are renamed: each takes its join rows from one group to another.
      for (let i = 0; i < 10; i++) {
        await st.w.query(`update lk_ju set team = ${1000 + i}, name = 'zz' where id = ${1 + i}`);
        await st.h.sync();
        await st.w.query(`insert into lk_jm values (${100000 + i}, ${1 + i}, 1, 0.0625)`);
        await st.h.sync();
        await st.w.query(`delete from lk_jm where id = ${100000 + i}`);
        await st.w.query(`update lk_ju set team = ${(1 + i) % 400}, name = 'u' || ${(1 + i) % 9} where id = ${1 + i}`);
        await st.h.sync();
      }
      // Both tables in one commit: the groups reached are read again.
      await st.w.query("with a as (update lk_ju set name = name where id < 20 returning 1) update lk_jm set v = v where id < 20");
      await st.h.sync();
      // The eight commits of ones, undone: the tables are as they were.
      await st.w.query("update lk_jm set v = (v + 6) % 7 where id % 50 < 8");
      await st.h.sync();
      return 50;
    },
    covers: (a, b) =>
      b.whole_folds - a.whole_folds < 5 ? `only ${b.whole_folds - a.whole_folds} whole folds` : b.maintained - a.maintained < 1000 ? `only ${b.maintained - a.maintained} group rows from kept states` : b.folds - a.folds < 20 ? `only ${b.folds - a.folds} folds` : null,
  },
  {
    name: "tracked",
    db: { "kyber.rerun_max_share": "100", "kyber.delta_check_seconds": "2" },
    stateInQueries: true,
    async setup(c) {
      // An unlogged table kyber.track tracks: each transaction's rows go through shared memory to the worker.
      await ownerTable(c, "lk_u", 100, 20, "unlogged");
      await c.admin.query("select kyber.track('lk_u')");
    },
    async round(c, st) {
      st.c ??= c.client(4);
      st.w ??= c.client(4);
      if (!st.h) {
        st.h = new Holds();
        for (let i = 0; i < 60; i++) st.h.add("select id, n, title from lk_u where owner = $1 order by id", [i]);
        for (let i = 0; i < 20; i++) st.h.add("select id, n from lk_u where owner >= $1 and owner < $2 order by id", [i, i + 40]);
        st.h.add("select count(*)::int as c, sum(n)::int as n from lk_u", []);
      }
      await st.h.ensure(st.c);
      let ops = 0;
      for (let i = 0; i < 4; i++) {
        ops += await roundWrites(st.w, "lk_u", 100, 20, 40);
        await st.h.sync();
      }
      // Many rows in one transaction, and a savepoint that takes its own back.
      await st.w.transaction(async (tx: any) => {
        await tx.query("update lk_u set n = 1 - n where owner = 5");
        await tx.transaction(async (s: any) => {
          await s.query("update lk_u set n = 1 - n where owner = 6");
          throw new Error("rolled back");
        }).catch(() => {});
        await tx.query("update lk_u set n = 1 - n where owner = 5");
      });
      await st.h.sync();
      return ops + 3;
    },
    // On the commit ring the rows reach the worker through the ring, and none go through shared memory.
    covers: (a, b) =>
      b.gear === 2
        ? (b.tracked?.queued ?? 0) !== (a.tracked?.queued ?? 0) || (b.tracked?.whole ?? 0) !== (a.tracked?.whole ?? 0)
          ? "rows went through shared memory on the commit ring"
          : b.reruns + b.deltas - a.reruns - a.deltas > 200 ? null : `only ${b.reruns + b.deltas - a.reruns - a.deltas} reruns and deltas`
        : (b.tracked?.queued ?? 0) - (a.tracked?.queued ?? 0) > 200 ? ((b.tracked?.whole ?? 0) === (a.tracked?.whole ?? 0) ? null : "some transactions reached their queries whole") : `only ${(b.tracked?.queued ?? 0) - (a.tracked?.queued ?? 0)} transactions queued`,
  },
  {
    name: "family",
    db: { "kyber.delta_path": "off", "kyber.rerun_max_share": "100" },
    async setup(c) {
      await c.admin.query("create table lk_f_rooms (id int primary key, name text not null)");
      await c.admin.query("insert into lk_f_rooms select g, 'room' from generate_series(1, 4) g");
      await c.admin.query("create table lk_f_items (id int primary key, owner int not null, room int not null, v int not null)");
      await c.admin.query("create index on lk_f_items (owner)");
      await c.admin.query("insert into lk_f_items select g, g % 300, 1 + g % 4, g from generate_series(1, 3000) g");
      await c.admin.query("do $$ begin if not exists (select from pg_roles where rolname = 'lk_f_user') then create role lk_f_user nologin; end if; end $$");
      await c.admin.query("create table lk_f_notes (id int primary key, who int not null, body text not null)");
      await c.admin.query("create index on lk_f_notes (who)");
      await c.admin.query("insert into lk_f_notes select g, g % 100, 'note' from generate_series(1, 500) g");
      await c.admin.query("grant select on lk_f_notes to lk_f_user");
      await c.admin.query("alter table lk_f_notes enable row level security");
      await c.admin.query("create policy mine on lk_f_notes using (who = current_setting('app.who')::int)");
      await c.admin.query("analyze lk_f_rooms");
      await c.admin.query("analyze lk_f_items");
      await c.admin.query("analyze lk_f_notes");
    },
    async round(c, st) {
      st.c ??= c.client(4);
      st.w ??= c.client(2);
      if (!st.h) {
        st.h = new Holds();
        for (let i = 0; i < 300; i++) st.h.add("select i.id, i.v, r.name from lk_f_items i join lk_f_rooms r on r.id = i.room where i.owner = $1 order by i.id", [i]);
        for (let i = 0; i < 100; i++) st.h.add("select n.id, n.body from lk_f_notes n order by n.id", [], { as: { role: "lk_f_user", settings: { "app.who": String(i) } } });
      }
      await st.h.ensure(st.c);
      const before = (await c.probe.server()).reruns;
      for (let i = 0; i < 6; i++) {
        // Reaches every query on the join: they run as a family.
        await st.w.query("update lk_f_rooms set name = name || '' where id = $1", [1 + (i % 4)]);
        await st.w.query("update lk_f_notes set body = body where id = $1", [1 + i]);
        await st.h.sync();
      }
      await st.w.query("update lk_f_rooms set name = 'room'");
      // One member fails, inside the family, and runs alone to say why.
      const failing = await settled(Array.from({ length: 40 }, (_, i) => watch(st.c, "select i.id, 100 / (i.v - $2::int) as q from lk_f_items i join lk_f_rooms r on r.id = i.room where i.owner = $1 order by i.id", [i, 100000 + i])));
      for (let i = 0; i < 6; i++) {
        await st.w.query("update lk_f_rooms set name = name where id = 1");
        await syncAll(failing.slice(0, 1));
      }
      await st.w.query("update lk_f_items set v = 100001 where id = (select min(id) from lk_f_items where owner = 1)");
      await st.w.query("update lk_f_rooms set name = name where id = 1");
      await syncAll(failing.slice(0, 1));
      await closeAll(failing);
      await st.w.query("update lk_f_items set v = id where owner = 1");
      await st.h.sync();
      return (await c.probe.server()).reruns - before;
    },
    covers: (a, b) => (b.families - a.families > 20 ? null : `only ${b.families - a.families} families`),
  },
  {
    name: "errors",
    db: { "kyber.rerun_timeout": "250ms", "kyber.rerun_max_share": "100" },
    must: ["division", "raise", "raise-big", "timeout", "cancel", "caught", "revoked", "refused-clock", "refused-table", "refused-parse", "refused-param", "refused-write", "lock-retry", "family-timeout"],
    async setup(c) {
      await c.admin.query("create table lk_err (id int primary key, x int not null)");
      await c.admin.query("insert into lk_err select g, 1 from generate_series(1, 400) g");
      await c.admin.query("create table lk_granted (id int primary key, x int not null)");
      await c.admin.query("insert into lk_granted select g, 1 from generate_series(1, 20) g");
      await c.admin.query("create table lk_locked (id int primary key, x int not null)");
      await c.admin.query("insert into lk_locked select g, 1 from generate_series(1, 20) g");
      await c.admin.query("create table lk_slow (id int primary key, x int not null)");
      await c.admin.query("insert into lk_slow select g, 2 from generate_series(1, 300) g");
      await c.admin.query("analyze lk_slow");
      await c.admin.query("do $$ begin if not exists (select from pg_roles where rolname = 'lk_reader') then create role lk_reader nologin; end if; end $$");
      await c.admin.query("create sequence if not exists lk_seq");
      await c.admin.query(`create or replace function lk_raise(x int, big boolean) returns int language plpgsql stable as $$
        begin if x = 0 then if big then raise exception '%', repeat('e', 60000); else raise exception 'x is zero'; end if; end if; return x; end $$`);
      await c.admin.query(`create or replace function lk_catch(x int) returns int language plpgsql stable as $$
        declare v int; begin begin v := 1 / x; exception when division_by_zero then v := -1; end; return v; end $$`);
      await c.admin.query(`create or replace function lk_spin(x int) returns int language plpgsql stable as $$
        declare v int := 0; begin while x = 0 loop v := v + 1; end loop; return v; end $$`);
    },
    async round(c, st) {
      st.c ??= c.client(4);
      st.w ??= c.client(4);
      const on = (ids: [number, number], x: number) => st.w.query("update lk_err set x = $3 where id between $1 and $2", [ids[0], ids[1], x]);
      let ops = 0;
      // Each kind of query that ends in a rerun's error. Its rows go back after.
      const kinds: [string, string, [number, number], number, RegExp][] = [
        ["division", "select 1 / x as v from lk_err where id = $1", [1, 20], 20, /division by zero/],
        ["raise", "select lk_raise(x, false) as v from lk_err where id = $1", [21, 30], 10, /x is zero/],
        ["raise-big", "select lk_raise(x, true) as v from lk_err where id = $1", [31, 35], 5, /eeee/],
        ["timeout", "select lk_spin(x) as v from lk_err where id = $1", [41, 43], 3, /rerun_timeout|statement_timeout/],
      ];
      for (const [label, text, ids, n, re] of kinds) {
        const lives = await settled(Array.from({ length: n }, (_, i) => watch(st.c, text, [ids[0] + i])));
        await on(ids, 0);
        await endedWith(c, label, lives, re);
        await closeAll(lives);
        await on(ids, 1);
        ops += n;
      }
      // Canceled, by hand, while it spins.
      {
        const live = await watch(st.c, "select lk_spin(x) as v from lk_err where id = $1", [50]);
        await on([50, 50], 0);
        const { worker } = await c.probe.server();
        await sleep(20);
        await st.w.query("select pg_cancel_backend($1)", [worker]);
        const why = await ended(live);
        if (why !== null) c.hit("cancel");
        await live.close();
        await on([50, 50], 1);
        ops++;
      }
      // An error caught inside the rerun, whose inner subtransaction aborts each time.
      {
        const lives = await settled(Array.from({ length: 10 }, (_, i) => watch(st.c, "select lk_catch(x) as v from lk_err where id = $1", [60 + i])));
        for (let k = 0; k < 6; k++) await on([60, 69], k % 2);
        await syncAll(lives);
        if (lives.some((l) => l.status === "live")) c.hit("caught");
        await closeAll(lives);
        await on([60, 69], 1);
        ops += 10;
      }
      // Permissions taken away, mid-life.
      {
        await st.w.query("grant select on lk_granted to lk_reader");
        const lives = await settled(Array.from({ length: 10 }, (_, i) => watch(st.c, "select id, x from lk_granted where id = $1", [i + 1], { as: { role: "lk_reader" } })));
        await st.w.query("revoke select on lk_granted from lk_reader");
        await endedWith(c, "revoked", lives, /permission denied/);
        await closeAll(lives);
        ops += 10;
      }
      // Refused at its first run, by Postgres or the observer.
      for (const [label, text, params, re] of [
        ["refused-clock", "select now() as t", [], /changes with no write/],
        ["refused-table", "select * from lk_no_such_table", [], /does not exist/],
        ["refused-parse", "select 1 / 0", [], /division by zero/],
        ["refused-param", "select $1::int as a", ["abc"], /invalid input syntax/],
        ["refused-write", "insert into lk_err values (1000000, 1)", [], /write|read-only|one SELECT/],
        ["refused-write", "select nextval('lk_seq')", [], /write|read-only|clock|changes/],
        ["refused-parse", "select from where", [], /syntax/],
        ["refused-param", "select $1::int, $2::int", ["1"], /parameter/],
      ] as [string, string, string[], RegExp][]) {
        await refused(c, label, st.c, text, params, re);
        ops++;
      }
      // A rerun that meets a lock: it stays dirty, and tries again.
      {
        const held = st.w.transaction(async (tx: any) => {
          await tx.query("lock table lk_locked in access exclusive mode");
          await sleep(500);
        });
        await sleep(50);
        const before = Date.now();
        const lives = await settled(Array.from({ length: 10 }, (_, i) => watch(st.c, "select id, x from lk_locked where id = $1", [i + 1])));
        await held;
        await syncAll(lives);
        if (lives.length && Date.now() - before > 300) c.hit("lock-retry");
        await closeAll(lives);
        ops += 10;
      }
      // Past its limit in a family's turn: fast while the rows say no, until a write makes the first query's join whole.
      {
        const lives = await settled([1, 3, 4, 5].map((v) => watch(st.c, "select count(*) as n from lk_slow a, lk_slow b, lk_slow c where a.x = $1 and b.x = $1 and c.x = $1", [v])));
        for (let k = 0; k < 7; k++) {
          await st.w.query("update lk_slow set x = 2 where id = $1", [1 + k]);
          await syncAll(lives);
        }
        await st.w.query("update lk_slow set x = 1");
        await endedWith(c, "family-timeout", lives.slice(0, 1), /rerun_timeout/);
        await closeAll(lives);
        await st.w.query("update lk_slow set x = 2");
        ops += 8;
      }
      return ops;
    },
  },
  {
    name: "limits-bytes",
    must: ["bytes-first", "rows-first", "stored-too-large", "bytes-later"],
    async setup(c) {
      await c.admin.query("create table lk_lim (id int primary key, g int not null, pad text not null)");
      await c.admin.query("create index on lk_lim (g)");
      await c.admin.query("insert into lk_lim select g, g % 50, repeat('x', 1000) from generate_series(1, 2000) g");
      await c.admin.query("analyze lk_lim");
      await c.admin.query("create table lk_lim_big (id int primary key, big text)");
      await c.admin.query("alter table lk_lim_big alter column big set storage external");
      await c.admin.query("insert into lk_lim_big values (1, repeat('z', 800000))");
    },
    async round(c, st) {
      // The limits a subscription keeps are those in force in the session that subscribes.
      st.c ??= c.client(2, { connection: { "kyber.max_result_bytes": "65536", "kyber.max_result_rows": "200" } });
      st.w ??= c.client(2);
      let ops = 0;
      for (let i = 0; i < 5; i++) {
        await refused(c, "bytes-first", st.c, "select repeat('x', 100000) as a", [], /max_result_bytes/);
        await refused(c, "rows-first", st.c, "select g from generate_series(1, 1000) g", [], /max_result_rows/);
        await refused(c, "bytes-first", st.c, "select pad from lk_lim where g = $1 or g = $2 order by id", ["1", "2"], /max_result_bytes/);
        await refused(c, "stored-too-large", st.c, "select big from lk_lim_big where id = $1", ["1"], /max_result_bytes/);
        ops += 4;
      }
      // Over at a later run: it grows past the limit by a write.
      const lives = await settled(Array.from({ length: 10 }, (_, i) => watch(st.c, "select id, pad from lk_lim where g = $1 order by id", [i])));
      await st.w.query("insert into lk_lim select 100000 + g, g % 10, repeat('y', 2000) from generate_series(1, 400) g");
      await endedWith(c, "bytes-later", lives, /max_result_bytes/);
      await closeAll(lives);
      await st.w.query("delete from lk_lim where id > 100000");
      return ops + 10;
    },
  },
  {
    name: "limits-memory",
    db: { "kyber.max_worker_memory": "24MB" },
    must: ["refused-new", "grew-past-delta", "grew-past-run"],
    async setup(c) {
      // A live query of 5,000 rows holds about half a megabyte, so the budget refuses one after about 50 of the 200. At 1,000 rows, 200 came to 22 MB on Postgres 18, and none was refused.
      await ownerTable(c, "lk_m", 200, 5000);
      await c.admin.query("create table lk_m2 (id int primary key, g int not null)");
      await c.admin.query("create index on lk_m2 (g)");
      await c.admin.query("insert into lk_m2 select g, 1 from generate_series(1, 100) g");
      await c.admin.query("analyze lk_m2");
    },
    async round(c, st) {
      st.c ??= c.client(4);
      st.w ??= c.client(2);
      const lives: Live[] = [];
      let ops = 0;
      // Two that will grow past it, one on the delta path, made while there is room.
      const onPath = await watch(st.c, "select id, g from lk_m2 where g = $1 order by id", [2]).catch(() => null);
      const onRun = await watch(st.c, "select a.id from lk_m2 a join lk_m2 b on a.id = b.id where a.g = $1 order by a.id", [3]).catch(() => null);
      ops += 2;
      // Up to the limit, in steps, until a new one is refused.
      let saw = 0;
      for (let i = 0; i < 200 && saw === 0; i += 10) {
        const batch = await Promise.allSettled(Array.from({ length: 10 }, (_, k) => st.c.watch("select id, n from lk_m where owner = $1 order by id", [i + k])));
        for (const r of batch) {
          ops++;
          if (r.status === "fulfilled") lives.push(r.value as Live);
          else if (/max_worker_memory/.test(String(r.reason))) saw++;
        }
        await sleep(1100);
      }
      if (saw && !c.mixed) c.hit("refused-new");
      // A query already live that grows past it: the one told, and what it held goes.
      for (const [label, live, g] of [
        ["grew-past-delta", onPath, 2],
        ["grew-past-run", onRun, 3],
      ] as [string, Live | null, number][]) {
        if (!live) continue;
        await st.w.query("insert into lk_m2 select 1000000 * $1::int + g, $1::int from generate_series(1, 9000) g", [g]);
        await endedWith(c, label, [live], /max_worker_memory/, 120_000);
        await live.close();
        await st.w.query("delete from lk_m2 where g = $1", [g]);
        ops++;
      }
      await closeAll(lives);
      return ops;
    },
  },
  {
    name: "ddl",
    db: { "kyber.rerun_max_share": "100" },
    known: { perOp: 120, why: "Postgres's type cache keeps a dropped domain's entry and its constraints' contexts for the process's life, about 1.5 kB a domain, one in 18 statements" },
    async setup(c) {
      await ownerTable(c, "lk_base", 20, 5);
    },
    async round(c, st) {
      st.c ??= c.client(4);
      st.w ??= c.client(2);
      if (!st.h) {
        st.h = new Holds();
        for (let i = 0; i < 20; i++) st.h.add("select id, n from lk_base where owner = $1 order by id", [i]);
      }
      await st.h.ensure(st.c);
      const n = c.next();
      const t = `lk_ddl_${n}`;
      const q = (s: string) => st.w.query(s);
      let ops = 0;
      const ddl = async (s: string) => {
        ops++;
        await q(s).catch((e: unknown) => say(`  ddl: ${s}: ${e}`));
      };
      await ddl(`create table ${t} (id int primary key, a int not null, b text)`);
      await ddl(`insert into ${t} select g, g, 'x' from generate_series(1, 200) g`);
      const on = await settled([watch(st.c, `select id, a from ${t} where a = $1 order by id`, [1]), watch(st.c, `select * from ${t} where id = $1`, [2]), watch(st.c, `select count(*) as n from ${t}`)]);
      await ddl(`create index ${t}_a on ${t} (a)`);
      await ddl(`update ${t} set a = a where id < 20`);
      await syncAll(on);
      await ddl(`alter table ${t} add column c int`);
      await ddl(`update ${t} set c = 1 where id < 20`);
      await syncAll(on);
      await ddl(`alter table ${t} alter column a type bigint`);
      await syncAll(on);
      await ddl(`drop index ${t}_a`);
      await ddl(`analyze ${t}`);
      await ddl(`create view ${t}_v as select id, a from ${t}`);
      const views = await settled([watch(st.c, `select id, a from ${t}_v where id = $1`, [4])]);
      await ddl(`create or replace view ${t}_v as select id, a from ${t} where id > 0`);
      await syncAll(views);
      await ddl(`create type ${t}_e as enum ('a', 'b')`);
      await ddl(`create domain ${t}_d as int check (value > 0)`);
      const typed = await settled([watch(st.c, `select id::${t}_d as v, 'a'::${t}_e as e from ${t} where id = $1`, [5])]);
      await syncAll(typed);
      await ddl(`drop view ${t}_v`);
      await ddl(`drop table ${t} cascade`);
      await ddl(`drop domain ${t}_d cascade`);
      await ddl(`drop type ${t}_e cascade`);
      await Promise.all([...on, ...views, ...typed].map((l) => ended(l, 20_000)));
      await closeAll([...on, ...views, ...typed]);
      await st.h.sync();
      return ops;
    },
    covers: (a, b) => (b.reruns - a.reruns > 100 ? null : `only ${b.reruns - a.reruns} reruns`),
  },
  {
    // Functions called and dropped, apart from the rest of the DDL, whose limit they would swamp.
    name: "functions",
    db: { "kyber.rerun_max_share": "100" },
    must: ["new-body"],
    known: { perOp: 19000, why: "PL/pgSQL keeps a compiled function until it is next called, which a dropped one never is: about 18 kB each for the process's life (PL/pgSQL function contexts, TopMemoryContext, Cached function hash)" },
    async setup(c) {
      await ownerTable(c, "lk_fn", 20, 5);
    },
    async round(c, st) {
      st.c ??= c.client(4);
      st.w ??= c.client(2);
      if (!st.h) {
        st.h = new Holds();
        for (let i = 0; i < 20; i++) st.h.add("select id, n from lk_fn where owner = $1 order by id", [i]);
      }
      await st.h.ensure(st.c);
      const t = `lk_fn_${c.next()}`;
      await st.w.query(`create function ${t}_f(x int) returns int language plpgsql stable as $$ begin return x + 1; end $$`);
      await st.w.query(`create function ${t}_s(x int) returns int language sql stable as $$ select x + 2 $$`);
      // Its body replaced: the query that calls it runs again, on the new body, and the queries that cannot call it stay as they are.
      const fn = await settled([watch(st.c, `select ${t}_f(id::int) as v, ${t}_s(id::int) as w from lk_fn where id = $1`, [3])]);
      await syncAll(fn);
      await st.w.query(`create or replace function ${t}_f(x int) returns int language plpgsql stable as $$ begin return x + 3; end $$`);
      await syncAll(fn);
      if ((fn[0]?.data as { v: number }[] | undefined)?.[0]?.v === 6) c.hit("new-body");
      await st.w.query(`drop function ${t}_f(int)`);
      await st.w.query(`drop function ${t}_s(int)`);
      await Promise.all(fn.map((l) => ended(l, 20_000)));
      await closeAll(fn);
      await st.h.sync();
      return 1;
    },
  },
  {
    // Tables read a little while, then dropped: what the caches keep of each is what grows over months of partitions.
    name: "tables",
    known: { perOp: 100, why: "a table name read under a search path with a schema before its own keeps an entry in catalog_watches for the worker's life, about 40 bytes, which costs at most a sweep" },
    async setup() {},
    async round(c, st) {
      st.c ??= c.client(4);
      st.w ??= c.client(2);
      const names = Array.from({ length: 20 }, () => `lk_tbl_${c.next()}`);
      for (const t of names) {
        await st.w.query(`create table ${t} (id int primary key, v text)`);
        await st.w.query(`insert into ${t} values (1, 'a'), (2, 'b')`);
      }
      const lives = await settled(names.map((t) => watch(st.c, `select id, v from ${t} where id = $1`, [1])));
      await syncAll(lives.slice(0, 1));
      await closeAll(lives);
      for (const t of names) await st.w.query(`drop table ${t}`);
      return names.length;
    },
  },
  {
    name: "roles",
    db: { "kyber.rerun_max_share": "100" },
    must: ["revoked-role"],
    async setup(c) {
      await ownerTable(c, "lk_role", 50, 2);
      await c.admin.query("do $$ begin if not exists (select from pg_roles where rolname = 'lk_sub') then create role lk_sub login; end if; end $$");
      await c.admin.query("grant usage on schema kyber to lk_sub");
      await c.admin.query("grant select on lk_role to lk_sub");
    },
    async round(c, st) {
      st.c ??= c.client(4);
      st.w ??= c.client(2);
      if (!st.h) {
        st.h = new Holds();
        for (let i = 0; i < 50; i++) st.h.add("select id, n from lk_role where owner = $1 order by id", [i]);
      }
      await st.h.ensure(st.c);
      st.sub ??= new Postgres(Object.assign(new URL(c.url), { username: "lk_sub" }).href, { max: 2 });
      const before = (await c.probe.server()).reruns;
      const r = `${DB}_role_${c.next()}`;
      const q = (s: string) => st.w.query(s);
      await q(`create role ${r} nologin`);
      await q(`grant select on lk_role to ${r}`);
      await q(`grant ${r} to lk_sub`);
      const asRole = await settled(Array.from({ length: 5 }, (_, i) => watch(st.sub, "select id, n from lk_role where owner = $1 order by id", [i], { as: { role: r, settings: { "app.who": String(i) } } })));
      await q(`alter role ${r} set work_mem = '8MB'`);
      await q(`alter role ${r} nologin connection limit 1`);
      await st.h.sync();
      // Its subscriber may no longer be it: told, once, and gone.
      await q(`revoke ${r} from lk_sub`);
      await endedWith(c, "revoked-role", asRole, /permission to subscribe/, 30_000);
      await closeAll(asRole);
      await q(`alter database ${DB} owner to lk_sub`);
      await q(`alter database ${DB} owner to postgres`);
      await st.h.sync();
      await q(`revoke select on lk_role from ${r}`);
      await q(`drop owned by ${r}`);
      await q(`drop role ${r}`);
      await st.h.sync();
      return (await c.probe.server()).reruns - before;
    },
    covers: (a, b) => (b.reruns - a.reruns > 200 ? null : `only ${b.reruns - a.reruns} reruns`),
  },
  {
    // A reload: every query runs again, every plan goes.
    name: "reload",
    db: { "kyber.rerun_max_share": "100" },
    async setup(c) {
      await ownerTable(c, "lk_rl", 50, 2);
    },
    async round(c, st) {
      st.c ??= c.client(4);
      if (!st.h) {
        st.h = new Holds();
        for (let i = 0; i < 50; i++) st.h.add("select id, n from lk_rl where owner = $1 order by id", [i]);
      }
      await st.h.ensure(st.c);
      const before = (await c.probe.server()).reruns;
      for (let i = 0; i < 4; i++) {
        await st.c.query("select pg_reload_conf()");
        await sleep(300);
        await st.h.sync();
      }
      return (await c.probe.server()).reruns - before;
    },
    covers: (a, b) => (b.reruns - a.reruns > 100 ? null : `only ${b.reruns - a.reruns} reruns`),
  },
  {
    // Clients that subscribe and are never heard from again: every lease runs out, a minute on.
    name: "vanish-lease",
    db: { "kyber.rerun_max_share": "100" },
    roundsOver: 2,
    must: ["lease-lapsed"],
    async setup(c) {
      await ownerTable(c, "lk_v", 50, 10);
    },
    async round(c, st) {
      st.c ??= c.client(4);
      const before = (await c.probe.server()).subscriptions;
      const channels = Array.from({ length: 10 }, () => raw.next());
      const subs: { ch: string; epoch: string }[] = [];
      await settled(
        channels.flatMap((ch) =>
          Array.from({ length: 20 }, async (_, i) => {
            const s = await raw.sub(st.c, ch, "select id, n from lk_v where owner = $1 order by id", [String(i)]);
            subs.push({ ch, epoch: s.epoch });
          }),
        ),
      );
      // Their results queue, for no one.
      for (let i = 0; i < 40; i++) await st.c.query("update lk_v set n = 1 - n where id = $1", [1 + i]);
      if (c.mixed) await sleep(70_000);
      else for (const deadline = Date.now() + 200_000; Date.now() < deadline; await sleep(2000)) if ((await c.probe.server()).subscriptions <= before) break;
      // One comes back after its lease lapsed, is told, and subscribes again.
      if (subs.length) {
        const { ch, epoch } = subs[0]!;
        const told = await raw.read(st.c, ch, "0", epoch, 100);
        if (told.some((r) => r.body.includes('"expired"'))) c.hit("lease-lapsed");
        const again = await raw.sub(st.c, ch, "select id from lk_v where owner = $1 order by id", ["1"]);
        await raw.read(st.c, ch, "0", again.epoch, 500);
        await raw.drop(st.c, again.id);
      }
      return 200;
    },
  },
  {
    // A channel that stops reading while its results keep coming: past its share, evicted, and told when it reads again.
    name: "vanish-evict",
    server: { "kyber.delivery_memory": "8MB" },
    db: { "kyber.rerun_max_share": "100" },
    must: ["evicted"],
    async setup(c) {
      await c.admin.query("create table lk_ev (id int primary key, n int not null, pad text not null)");
      await c.admin.query("insert into lk_ev select g, 0, repeat(md5(g::text), 3200) from generate_series(1, 20) g");
    },
    async round(c, st) {
      st.c ??= c.client(4);
      const ch = raw.next();
      let epoch = "0";
      const ids: string[] = [];
      const n = 8;
      for (let i = 0; i < n; i++) {
        const s = await raw.sub(st.c, ch, "select id, n, pad from lk_ev where id = $1", [String(i + 1)]);
        epoch = s.epoch;
        ids.push(s.id);
      }
      // Read their first results, and then stop.
      let after = "0";
      let got = 0;
      for (let tries = 0; tries < 400 && got < n; tries++)
        for (const r of await raw.read(st.c, ch, after, epoch, 200)) {
          after = r.seq;
          got++;
        }
      await raw.read(st.c, ch, after, epoch, 1);
      const before = (await c.probe.server()).evictions;
      let writes = 0;
      for (; writes < 200; writes++) {
        await st.c.query("update lk_ev set n = 1 - n where id <= $1", [n]);
        await sleep(100);
        if ((await c.probe.server()).evictions > before) break;
      }
      for (let tries = 0; tries < 100; tries++) {
        const rows = await raw.read(st.c, ch, after, epoch, 200);
        for (const r of rows) after = r.seq;
        if (rows.some((r) => r.body.includes('"expired"'))) {
          c.hit("evicted");
          break;
        }
      }
      for (const id of ids) await raw.drop(st.c, id).catch(() => {});
      return writes + 1;
    },
  },
  {
    name: "resync",
    server: { "kyber.delivery_memory": "8MB" },
    db: { "kyber.rerun_max_share": "100", "kyber.rerun_timeout": "20s" },
    must: ["room-awaited", "too-big", "client-killed"],
    async setup(c) {
      await c.admin.query("create table lk_rs (id int primary key, n int not null, pad text not null)");
      await c.admin.query("insert into lk_rs select g, 0, repeat(md5(g::text), 3200) from generate_series(1, 60) g");
      await ownerTable(c, "lk_rs2", 20, 5);
    },
    async round(c, st) {
      st.c ??= c.client(4);
      st.big ??= c.client(4, { connection: { "kyber.max_result_bytes": "0" } });
      st.d ??= c.client(4, { applicationName: "lk_resync" });
      let ops = 0;
      // More first results than a channel holds: each waits for room, and the worker holds them back without running.
      const ch = raw.next();
      const ids: string[] = [];
      let epoch = "0";
      const n = 40;
      for (let i = 0; i < n; i++) {
        const s = await raw.sub(st.c, ch, "select id, n, pad from lk_rs where id = $1", [String(i + 1)]);
        epoch = s.epoch;
        ids.push(s.id);
      }
      await sleep(300);
      let after = "0";
      let got = 0;
      let bodies = 0;
      for (let tries = 0; tries < 2000 && got < n; tries++) {
        const rows = await raw.read(st.c, ch, after, epoch, 100);
        // The first read holds what fits a channel, which is not all of them.
        if (tries === 0) bodies = rows.length;
        for (const r of rows) {
          after = r.seq;
          got++;
        }
      }
      if (got === n && bodies < n) c.hit("room-awaited");
      await raw.read(st.c, ch, after, epoch, 1);
      for (const id of ids) await raw.drop(st.c, id);
      ops += n;
      // Larger than the whole area: ends with the sizes.
      const memory = Number(((await c.admin.query<{ v: string }>("select setting as v from pg_settings where name = 'kyber.delivery_memory'")) as [{ v: string }])[0].v);
      await refused(c, "too-big", st.big, "select repeat('x', $1::int) as a", [String((memory + 2) * 1024 * 1024)], /room for/);
      ops++;
      // The driver's connections killed under it: it reconnects, and what it missed is still queued for its channel.
      const lives = await settled(Array.from({ length: 10 }, (_, i) => watch(st.d, "select id, n from lk_rs2 where owner = $1 order by id", [i])));
      const runs = lives.reduce((s, l) => s + l.runCount, 0);
      await st.c.query("select pg_terminate_backend(pid) from pg_stat_activity where application_name = 'lk_resync'");
      await st.c.query("update lk_rs2 set n = 1 - n where id = 1");
      await syncAll(lives);
      if (lives.reduce((s, l) => s + l.runCount, 0) > runs) c.hit("client-killed");
      await closeAll(lives);
      ops += 10;
      return ops;
    },
  },
  {
    name: "stream",
    db: { logical_decoding_work_mem: "64kB", "kyber.rerun_max_share": "100" },
    stateInQueries: true,
    must: ["prepared"],
    async setup(c) {
      await ownerTable(c, "lk_s", 5, 20);
      await c.admin.query("create table lk_st (id int primary key, big text)");
      await c.admin.query("insert into lk_st select g, 'small' from generate_series(1, 10) g");
    },
    async round(c, st) {
      st.c ??= c.client(4);
      st.w ??= c.client(2);
      if (!st.h) {
        st.h = new Holds();
        for (let i = 0; i < 5; i++) st.h.add("select id, n, title from lk_s where owner = $1 order by id limit 50", [i]);
        st.h.add("select count(*) as n from lk_s");
        for (let i = 1; i <= 10; i++) st.h.add("select id, big from lk_st where id = $1", [i]);
      }
      await st.h.ensure(st.c);
      const fill = "insert into lk_s select g, g % 5, 0, repeat('r', 200) from generate_series($1::int, $2::int) g";
      // Past logical_decoding_work_mem, committed, and taken away.
      await st.w.query(fill, [1_000_000, 1_004_000]);
      await st.h.sync();
      await st.w.query("delete from lk_s where id >= 1000000");
      await st.h.sync();
      // Past it, and aborted.
      await st.w
        .transaction(async (tx: any) => {
          await tx.query(fill, [2_000_000, 2_004_000]);
          throw new Error("abort");
        })
        .catch(() => {});
      // Past it, a subtransaction at a time, half of them rolled back.
      await st.w.transaction(async (tx: any) => {
        for (let i = 0; i < 20; i++) {
          await tx
            .transaction(async (sub: any) => {
              await sub.query(fill, [3_000_000 + i * 1000, 3_000_000 + i * 1000 + 400]);
              if (i % 2) throw new Error("rollback");
            })
            .catch(() => {});
        }
      });
      await st.h.sync();
      await st.w.query("delete from lk_s where id >= 3000000");
      // TOASTed values, written and put back.
      await st.w.query("update lk_st set big = (select string_agg(md5(random()::text), '') from generate_series(1, 2000))");
      await st.h.sync();
      await st.w.query("update lk_st set big = 'small'");
      await st.h.sync();
      // A transaction prepared, then committed or rolled back: decoded as a commit or an abort at the end.
      // Through psql: the driver's transactions end with their functions, in a COMMIT.
      st.psql ??= `${(await c.admin.query<{ setting: string }>("select setting from pg_config where name = 'BINDIR'"))[0]!.setting}/psql`;
      for (const [end, from] of [["commit", 4_000_000], ["rollback", 5_000_000]] as const) {
        const gid = `lk_${c.next()}_${end}`;
        await run(st.psql, ["-X", "-q", "-v", "ON_ERROR_STOP=1", "-d", c.url, "-c", `begin; insert into lk_s select g, g % 5, 0, repeat('r', 200) from generate_series(${from}, ${from + 1000}) g; prepare transaction '${gid}'`, "-c", `${end} prepared '${gid}'`]).then(
          () => c.hit("prepared"),
          (e: unknown) => say(`  stream: prepared: ${e}`),
        );
      }
      await st.w.query("delete from lk_s where id >= 4000000");
      await st.h.sync();
      // Each write transaction and subtransaction: a leak per one of those is what to look for, and rows would dilute it.
      return 32;
    },
    async covers(_a, _b, c) {
      const rows = await c.admin.query<{ n: string }>("select coalesce(sum(stream_txns), 0)::text as n from pg_stat_replication_slots");
      return Number(rows[0]!.n) > 5 ? null : `only ${rows[0]!.n} transactions streamed`;
    },
  },
  {
    // Nothing but the worker's own loop and a commit a round, which says what noise the measures have.
    name: "idle",
    async setup() {},
    async round() {
      await sleep(5000);
      return 1;
    },
  },
];

// --- Running ---

/** Without the preload a worker's slot refuses the drop, even WITH (FORCE). Closing the database ends the worker, and its slot goes a moment after. */
async function dropDatabase(admin: Client): Promise<void> {
  if ((await admin.query("select 1 from pg_database where datname = $1", [DB])).length === 0) return;
  await admin.query(`alter database ${DB} allow_connections false`);
  for (let t = 0; t < 600; t++) {
    try {
      await admin.query(`drop database ${DB} with (force)`);
      return;
    } catch (e) {
      if ((e as { code?: string }).code !== "55006") throw e;
      await sleep(50);
    }
  }
  await admin.query(`drop database ${DB} with (force)`);
}

async function databaseUrl(admin: Client, wanted: Workload[], mixed: boolean) {
  await dropDatabase(admin);
  await admin.query(`create database ${DB}`);
  const url = Object.assign(new URL(baseUrl), { pathname: `/${DB}` }).href;
  const db = new Postgres(url, { max: 4 });
  await db.query("create extension kyber");
  const settings: Record<string, string> = {};
  for (const w of wanted) Object.assign(settings, w.db);
  if (mixed) {
    // What every workload can live with in one worker: the path on, so that both paths run, and a timeout a loaded machine does not reach by accident.
    delete settings["kyber.delta_path"];
    delete settings["kyber.max_worker_memory"];
    settings["kyber.rerun_timeout"] = "500ms";
  }
  for (const [k, v] of Object.entries(settings)) await db.query(`alter database ${DB} set ${k.includes(".") ? k : k} = ${lit(v)}`);
  await db.end();
  return url;
}
async function serverSettings(admin: Client, wanted: Workload[]) {
  const settings: Record<string, string> = {};
  for (const w of wanted) Object.assign(settings, w.server);
  for (const [k, v] of Object.entries(settings)) await admin.query(`alter system set ${k} = ${lit(v)}`);
  await admin.query("select pg_reload_conf()");
  return Object.keys(settings);
}
async function resetSettings(admin: Client, names: string[]) {
  for (const k of names) await admin.query(`alter system reset ${k}`);
  await admin.query("select pg_reload_conf()");
}

type Result = {
  name: string;
  rounds: number;
  ops: number;
  reruns: number;
  seconds: number;
  failures: string[];
  restarts: number;
  coverage: string | null;
  fits: Partial<Record<Measure, Fit | null>>;
  grew: { name: string; total: number; used: number; n: number }[];
  findings: string[];
  known?: string | undefined;
  hits?: Record<string, number>;
  opsBy?: Record<string, number>;
  design: DesignNumbers;
  samples: Omit<Sample, "contexts">[];
};
type DesignNumbers = {
  restMemory: number;
  peakMemory: number;
  restUnexplained: number | null;
  peakUnexplained: number | null;
  restCaches: number | null;
  peakCaches: number | null;
  restGap: number | null;
  peakGap: number | null;
  peakFootprint: number | null;
};

/** What no account of the worker's memory explains: all of it, less what queries hold, kept plans, decoding, catalog caches, and a run in progress. */
const unexplained = (c: Contexts) => c.total - c.cats.queries! - c.cats.readsets! - c.cats.plans! - c.cats.decoding! - c.cats.caches! - c.cats.run!;

function analyse(name: string, samples: Sample[], mids: { c: Contexts; malloc?: number | null }[], w: { known?: Workload["known"]; stateInQueries?: boolean }, failures: string[], seconds: number, restarts: number, coverage: string | null): Result {
  const findings: string[] = [];
  const fits: Result["fits"] = {};
  const judged = w.stateInQueries ? samples.map((s) => (s.used !== null && s.contexts ? { ...s, used: s.used - s.contexts.heldUsed } : s)) : samples;
  for (const m of MEASURES) {
    const f = w.stateInQueries && (m === "memory" || m === "malloc") ? fit(judged, m, QUERY_STATE_FLOOR) : fit(judged, m);
    fits[m] = f;
    if (f?.found && !(args.sanitized && (m === "malloc" || m === "allocs" || m === "footprint"))) {
      if (w.known && (m === "memory" || m === "used" || m === "malloc" || m === "allocs" || m === "footprint") && (m === "allocs" ? f.slope <= w.known.perOp / 100 : f.slope <= w.known.perOp)) continue;
      findings.push(`${m} grows ${f.slope.toFixed(m === "allocs" ? 3 : 1)} ${LIMITS[m].unit} per op, ${f.net} net over ${samples.length} samples`);
    }
  }
  if (coverage) findings.push(`did not reach its path: ${coverage}`);
  if (samples.length < 6) findings.push(`only ${samples.length} samples after the warm-up`);
  if (restarts > 0) findings.push(`the worker restarted ${restarts} times`);
  if (failures.length > samples.length / 3) findings.push(`${failures.length} rounds failed; the first: ${failures[0]}`);
  // What grew, by context name: the last third's median against the first third's.
  const grew: Result["grew"] = [];
  const withCtx = samples.filter((s) => s.contexts);
  if (withCtx.length >= 6) {
    const third = Math.max(2, Math.floor(withCtx.length / 3));
    const names = new Set(withCtx.flatMap((s) => Object.keys(s.contexts!.byName)));
    for (const n of names) {
      const at = (s: Sample) => s.contexts!.byName[n] ?? { total: 0, used: 0, n: 0 };
      const total = median(withCtx.slice(-third).map((s) => at(s).total)) - median(withCtx.slice(0, third).map((s) => at(s).total));
      const used = median(withCtx.slice(-third).map((s) => at(s).used)) - median(withCtx.slice(0, third).map((s) => at(s).used));
      const count = median(withCtx.slice(-third).map((s) => at(s).n)) - median(withCtx.slice(0, third).map((s) => at(s).n));
      if (Math.abs(total) >= 8192 || Math.abs(used) >= 8192) grew.push({ name: n, total, used, n: count });
    }
    grew.sort((a, b) => Math.abs(b.total) - Math.abs(a.total));
  }
  const ctxs = samples.map((s) => s.contexts).filter((c): c is Contexts => c !== null);
  const allCtx = [...ctxs, ...mids.map((m) => m.c)];
  const gaps = samples.filter((s) => s.malloc !== null && s.contexts).map((s) => s.malloc! - s.contexts!.total);
  const midGaps = mids.filter((m) => m.malloc != null).map((m) => m.malloc! - m.c.total);
  const design: DesignNumbers = {
    restMemory: median(samples.map((s) => s.memory)),
    peakMemory: Math.max(0, ...samples.map((s) => s.memory)),
    restUnexplained: ctxs.length ? median(ctxs.map(unexplained)) : null,
    peakUnexplained: allCtx.length ? Math.max(...allCtx.map(unexplained)) : null,
    restCaches: ctxs.length ? median(ctxs.map((c) => c.cats.caches!)) : null,
    peakCaches: allCtx.length ? Math.max(...allCtx.map((c) => c.cats.caches!)) : null,
    restGap: gaps.length ? median(gaps) : null,
    peakGap: gaps.length || midGaps.length ? Math.max(...gaps, ...midGaps) : null,
    peakFootprint: samples.some((s) => s.peak !== null) ? Math.max(...samples.map((s) => s.peak ?? 0)) : null,
  };
  const ops = samples.length > 1 ? samples.at(-1)!.ops - samples[0]!.ops : 0;
  const reruns = samples.length > 1 ? samples.at(-1)!.reruns - samples[0]!.reruns : 0;
  return { name, rounds: samples.length, ops, reruns, seconds, failures, restarts, coverage, fits, grew: grew.slice(0, 12), findings, known: w.known?.why, design, samples: samples.map(({ contexts, ...s }) => s) };
}

function print(r: Result) {
  const f = (m: Measure) => {
    const x = r.fits[m];
    return x ? `${m} ${x.slope.toFixed(m === "allocs" ? 3 : 1)}/op (${x.net >= 0 ? "+" : ""}${m === "fds" || m === "allocs" ? x.net : kb(x.net)})` : `${m} n/a`;
  };
  say(`[${r.name}] ${r.rounds} samples, ${r.ops} ops, ${r.reruns} reruns, ${Math.round(r.seconds)} s; ${MEASURES.map(f).join("; ")}`);
  if (r.grew.length) say(`[${r.name}] grew: ${r.grew.slice(0, 6).map((g) => `${g.name} ${kb(g.total)} (${g.n >= 0 ? "+" : ""}${g.n})`).join(", ")}`);
  say(`[${r.name}] design: ${JSON.stringify(r.design)}`);
  for (const x of r.findings) say(`[${r.name}] FINDING: ${x}`);
  if (r.failures.length) say(`[${r.name}] ${r.failures.length} rounds failed; the first: ${r.failures[0]}`);
}

const withTimeout = <T>(p: Promise<T>, ms: number, what: string) => {
  let t: NodeJS.Timeout;
  return Promise.race([p, new Promise<never>((_, rej) => (t = setTimeout(() => rej(new Error(`${what} took more than ${ms} ms`)), ms)))]).finally(() => clearTimeout(t!));
};

async function measure(probe: Probe, sentinel: Live, keep: Client, round: number, ops: number, withContexts = true): Promise<Sample> {
  // Past everything committed, then past the worker's next walk of its contexts.
  await keep.query("update lk_sentinel set n = n + 1");
  await sentinel.sync({ timeout: LONG }).catch(() => {});
  await sleep(1200);
  const s = await probe.server();
  const pid = s.worker as number;
  const [vm, fds, contexts] = await Promise.all([vmStats(pid).catch(() => null), fdCount(pid).catch(() => null), withContexts ? probe.contexts(pid).catch(() => null) : null]);
  return {
    round,
    ops,
    reruns: s.reruns,
    pid,
    memory: s.memory,
    // What a rerun or a delta's check holds while it runs is no part of what lasts: a dump can land inside one.
    used: contexts ? contexts.used - contexts.runUsed : null,
    decoding: s.decoding,
    undelivered: s.undelivered_bytes,
    evictions: s.evictions,
    queries: s.queries,
    deltaQueries: s.delta_queries,
    subscriptions: s.subscriptions,
    plans: s.plans,
    recycles: s.recycles ?? 0,
    footprint: vm?.footprint ?? null,
    peak: vm?.peak ?? null,
    malloc: vm?.malloc ?? null,
    allocs: vm?.allocs ?? null,
    shm: vm?.shm ?? null,
    rss: vm?.rss ?? null,
    fds,
    contexts,
  };
}

function makeContext(url: string, admin: Client, probe: Probe, mixed: boolean, clients: Client[], hits: Map<string, number>): Ctx {
  let counter = 0;
  return {
    url,
    admin,
    probe,
    mixed,
    next: () => (mixed ? ++counter % 200 : ++counter),
    hit: (label) => void hits.set(label, (hits.get(label) ?? 0) + 1),
    client(max = 4, extra = {}) {
      const c = new Postgres(url, { max, ...extra } as never);
      clients.push(c);
      return c;
    },
  };
}

async function startSentinel(admin: Client, url: string, clients: Client[]) {
  await admin.query("create table lk_sentinel (id int primary key, n int not null)");
  await admin.query("insert into lk_sentinel values (1, 0)");
  const keep = new Postgres(url, { max: 2 });
  clients.push(keep);
  const sentinel = await keep.watch("select id, n from lk_sentinel where id = $1", [1] as never);
  return { keep, sentinel };
}

/** During a round, what the contexts come to: the peak a threshold has to clear. */
function peakWatcher(probe: Probe, pid: () => number | undefined, mids: { c: Contexts; malloc?: number | null }[]) {
  let stop = false;
  const done = (async () => {
    while (!stop) {
      await sleep(4000);
      const p = pid();
      if (!p || stop || args.sanitized) continue;
      const c = await probe.contexts(p).catch(() => null);
      if (c) mids.push({ c, malloc: await vmStats(p).then((v) => v.malloc, () => null) });
    }
  })();
  return async () => {
    stop = true;
    await done;
  };
}

const endAll = async (clients: Client[]) => {
  await Promise.allSettled(clients.map((c) => withTimeout(c.end(), 60_000, "a client's end")));
  clients.length = 0;
};

async function runOne(w: Workload, admin: Client, log: string): Promise<Result> {
  say(`[${w.name}] starting`);
  const started = performance.now();
  const names = await serverSettings(admin, [w]);
  const url = await databaseUrl(admin, [w], false);
  const clients: Client[] = [];
  const dbAdmin = new Postgres(url, { max: 4 });
  const probe = new Probe(dbAdmin, log);
  const hits = new Map<string, number>();
  const ctx = makeContext(url, dbAdmin, probe, false, clients, hits);
  const { keep, sentinel } = await startSentinel(dbAdmin, url, clients);
  await w.setup(ctx);
  const st: any = {};
  const samples: Sample[] = [];
  const mids: { c: Contexts; malloc?: number | null }[] = [];
  const failures: string[] = [];
  let ops = 0;
  let restarts = 0;
  let pid = (await probe.server()).worker as number;
  const stopPeak = peakWatcher(probe, () => pid, mids);
  const total = warmup + Math.ceil(roundsWanted / (w.roundsOver ?? 1));
  let before: any;
  for (let round = 0; round < total; round++) {
    try {
      ops += await withTimeout(w.round(ctx, st), 900_000, `round ${round}`);
    } catch (e) {
      failures.push(`round ${round}: ${String(e)}`);
    }
    const s = await measure(probe, sentinel, keep, round, ops);
    if (s.pid !== pid) {
      // What it grew went with the process: the slope starts over.
      restarts++;
      pid = s.pid;
      say(`[${w.name}] the worker restarted at round ${round}`);
      samples.length = 0;
    }
    if (round === warmup) before = await probe.server();
    if (round >= warmup) samples.push(s);
    say(`[${w.name}] round ${round + 1}/${total} ops=${ops} reruns=${s.reruns} queries=${s.queries} memory=${kb(s.memory)} used=${s.used === null ? "n/a" : kb(s.used)} malloc=${s.malloc === null ? "n/a" : kb(s.malloc)} allocs=${s.allocs} footprint=${s.footprint === null ? "n/a" : kb(s.footprint)} fds=${s.fds} shm=${s.shm === null ? "n/a" : kb(s.shm)}`);
  }
  await stopPeak();
  const after = await probe.server();
  const missing = (w.must ?? []).filter((m) => !hits.has(m));
  const coverage = [w.covers && before ? await w.covers(before, after, ctx) : null, missing.length ? `never reached: ${missing.join(", ")}` : null].filter(Boolean).join("; ") || null;
  const res = analyse(w.name, samples, mids, w, failures, (performance.now() - started) / 1000, restarts, coverage);
  res.hits = Object.fromEntries(hits);
  await endAll(clients);
  await dbAdmin.end();
  await dropDatabase(admin);
  await resetSettings(admin, names);
  print(res);
  return res;
}

/** Every workload at once, on one worker, each going round until a cycle ends; measured between cycles. */
async function runMixed(wanted: Workload[], admin: Client, log: string, minutes: number): Promise<Result> {
  const started = performance.now();
  const only = args["mixed-workloads"]?.split(",");
  const chosen = wanted.filter((w) => w.name !== "idle" && (!only || only.includes(w.name)));
  say(`[mixed] ${chosen.map((w) => w.name).join(", ")}, ${minutes} min`);
  const names = await serverSettings(admin, [{ name: "x", server: { "kyber.delivery_memory": "16MB" }, setup: async () => {}, round: async () => 0 }]);
  const url = await databaseUrl(admin, chosen, true);
  const clients: Client[] = [];
  const dbAdmin = new Postgres(url, { max: 8 });
  const probe = new Probe(dbAdmin, log);
  const hits = new Map<string, number>();
  const ctx = makeContext(url, dbAdmin, probe, true, clients, hits);
  const { keep, sentinel } = await startSentinel(dbAdmin, url, clients);
  for (const w of chosen) await w.setup(ctx);
  const states = new Map(chosen.map((w) => [w.name, {} as any]));
  const samples: Sample[] = [];
  const mids: { c: Contexts; malloc?: number | null }[] = [];
  const failures: string[] = [];
  const opsBy: Record<string, number> = {};
  let ops = 0;
  let restarts = 0;
  let pid = (await probe.server()).worker as number;
  const stopPeak = peakWatcher(probe, () => pid, mids);
  const cycleMs = Number(args["cycle-seconds"]) * 1000;
  const deadline = Date.now() + minutes * 60_000;
  for (let cycle = 0; Date.now() < deadline || cycle < warmup + 6; cycle++) {
    const until = Date.now() + cycleMs;
    await Promise.all(
      chosen.map(async (w) => {
        do {
          try {
            const n = await withTimeout(w.round(ctx, states.get(w.name)), 1_200_000, `${w.name} in cycle ${cycle}`);
            ops += n;
            opsBy[w.name] = (opsBy[w.name] ?? 0) + n;
          } catch (e) {
            failures.push(`${w.name}, cycle ${cycle}: ${String(e)}`);
          }
        } while (Date.now() < until);
      }),
    );
    const s = await measure(probe, sentinel, keep, cycle, ops);
    if (s.pid !== pid) {
      restarts++;
      pid = s.pid;
      say(`[mixed] the worker restarted at cycle ${cycle}, ${s.recycles} recycles so far`);
      samples.length = 0;
    }
    if (cycle >= warmup) samples.push(s);
    say(`[mixed] cycle ${cycle + 1} ops=${ops} reruns=${s.reruns} queries=${s.queries} memory=${kb(s.memory)} used=${s.used === null ? "n/a" : kb(s.used)} malloc=${s.malloc === null ? "n/a" : kb(s.malloc)} allocs=${s.allocs} footprint=${s.footprint === null ? "n/a" : kb(s.footprint)} fds=${s.fds} failures=${failures.length}`);
    if (cycle % 5 === 0) writeOut([]);
  }
  await stopPeak();
  say(`[mixed] operations by workload: ${JSON.stringify(opsBy)}`);
  say(`[mixed] paths reached: ${JSON.stringify(Object.fromEntries(hits))}`);
  const res = analyse("mixed", samples, mids, { known: { perOp: 30, why: "the mixed run's ddl makes and drops a function a round, which Postgres keeps once compiled, and a type; every other workload's names come from a small pool, whose cost saturates in the warm-up" } }, failures.slice(0, 200), (performance.now() - started) / 1000, restarts, null);
  res.hits = Object.fromEntries(hits);
  res.opsBy = opsBy;
  await endAll(clients);
  await dbAdmin.end();
  await dropDatabase(admin);
  await resetSettings(admin, names);
  print(res);
  return res;
}

// --- The run ---

if (args.list) {
  console.log(workloads.map((w) => w.name).join("\n"));
  process.exit(0);
}
if (!baseUrl) throw new Error("--url or LEAK_PG names the server");
const logFile = args.log ?? process.env.LEAK_LOG ?? `/tmp/kyber-cluster-${new URL(baseUrl).port}.log`;
const admin = new Postgres(baseUrl, { max: 4 });
const names = args.workloads ? args.workloads.split(",") : workloads.map((w) => w.name);
const results: Result[] = [];
function writeOut(extra: Result[]) {
  if (args.out) writeFileSync(args.out, JSON.stringify([...results, ...extra], null, 1));
}
for (const n of names.filter((x) => x !== "mixed")) {
  const w = workloads.find((x) => x.name === n);
  if (!w) throw new Error(`No workload ${n}: ${workloads.map((x) => x.name).join(", ")}`);
  results.push(await runOne(w, admin, logFile));
  writeOut([]);
}
if (names.includes("mixed") || Number(args["mixed-minutes"]) > 0) {
  results.push(await runMixed(workloads, admin, logFile, Number(args["mixed-minutes"]) || 60));
  writeOut([]);
}
await admin.end();

const bad = results.filter((r) => r.findings.length > 0);
say(`${results.length} workloads, ${bad.length} with findings${bad.length ? `: ${bad.map((r) => r.name).join(", ")}` : ""}`);
process.exit(bad.length ? 1 : 0);
