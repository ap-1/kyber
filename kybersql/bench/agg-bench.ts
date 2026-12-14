// Correctness and cost harness for keeping an aggregate query's result up to date.
//
//   node kybersql/bench/agg-bench.ts fuzz  --url postgres://postgres@127.0.0.1:55772/postgres --engines run,live --rounds 300 --seeds 5 --identity default
//   node kybersql/bench/agg-bench.ts bench --url postgres://postgres@127.0.0.1:55772/postgres --engines run,live --rows 1000000 --identity default
//
// Two engines:
// - `run` keeps nothing: every register and sync runs the query afresh, so its sync time is a full rerun.
// - `live` is a kybersql live query (`watch`), answered by Kyber's worker, aggregates and all, on its delta
//   path. Its query is a hand-made Standard Query whose decode hands back the rows untouched, so `live.data`
//   is the server's text, as ground truth is; a sync is `live.sync()`, which resolves once the live result
//   has caught up with every commit made before it.
//
// Ground truth is the query itself, run after the writes on a connection of its own, its rows read with
// postgres.js's `.raw()`: postgres.js asks for every result column in text format, so `.raw()` hands back the
// bytes each type's output function printed, unparsed, in the order the server sent the rows, and nothing
// wraps or reorders the query. So `2.0` and `2.00`, `t` and `true`, and every digit of a float compare
// exactly. Every connection has extra_float_digits 1 (kybersql pins it; it is the server's default), so a
// float prints its shortest exact form on all of them. `selfTest` checks both at startup. The ground-truth
// connection runs with parallel query off, so a float sum over a big table is the same sum on every read; the
// `run` engine keeps Postgres's defaults, since its time is what a real rerun costs, so on a table big enough
// for a parallel plan its float sums can differ from ground truth in the last digits (marked "within 1e-9").
//
// The worker checks itself: kyber.server()'s probation_failures and delta_mismatches count the times a state
// it built differed from a run, and the fuzz reports their rise as "server mismatches". Each command makes
// the database `kyber_bench_agg` (dropped first, and at the end), and for the live engine sets on it, before
// its worker starts, kyber.delta_check_seconds = 1 and kyber.rerun_max_share = 100, and for the bench
// kyber.delta_probation = 0, so its timings are the path's own. It changes no server-wide setting.
//
// Options: --engines run,live  --workloads a,b  --rounds N  --seeds N (fuzz)  --rows N  --rooms N
//          --batch-rounds N  --batch N (bench)  --identity default|full  --out <file>
import fs from "node:fs";
import postgres from "../src/index.ts";
import { Postgres } from "../test/reference/index.ts";
import type { LiveQuery, StandardQueryV1 } from "../src/index.ts";

type Cell = string | null;
type Rows = Cell[][];

// ---------------------------------------------------------------------------------------------------------
// Arguments
// ---------------------------------------------------------------------------------------------------------

const argv = process.argv.slice(2);
const command = argv[0];
function flag(name: string, fallback: string): string {
  const i = argv.indexOf(name);
  return i >= 0 && argv[i + 1] !== undefined ? argv[i + 1]! : fallback;
}
function intFlag(name: string, fallback: number): number {
  const v = Number(flag(name, String(fallback)));
  if (!Number.isInteger(v) || v < 0) throw new Error(`${name} takes a whole number, not ${flag(name, "")}`);
  return v;
}

const BASE_URL = flag("--url", process.env.KYBER_AGG_PG ?? "");
const DB_NAME = "kyber_bench_agg";
const ALL_ENGINES = ["run", "live"] as const;
type EngineName = (typeof ALL_ENGINES)[number];
const isLive = (name: string) => name === "live";
/** `full` sets REPLICA IDENTITY FULL on every table the harness makes (fuzz's `t`, bench's `m`). */
const IDENTITY = flag("--identity", "default");
if (IDENTITY !== "default" && IDENTITY !== "full") throw new Error(`--identity is default or full, not ${IDENTITY}`);

// ---------------------------------------------------------------------------------------------------------
// Seeded PRNG (sfc32 seeded by cyrb128 of a string): the same seed gives the same writes to every engine.
// ---------------------------------------------------------------------------------------------------------

class Rng {
  #a: number;
  #b: number;
  #c: number;
  #d: number;
  constructor(seed: string) {
    let h1 = 1779033703, h2 = 3144134277, h3 = 1013904242, h4 = 2773480762;
    for (let i = 0; i < seed.length; i++) {
      const k = seed.charCodeAt(i);
      h1 = h2 ^ Math.imul(h1 ^ k, 597399067);
      h2 = h3 ^ Math.imul(h2 ^ k, 2869860233);
      h3 = h4 ^ Math.imul(h3 ^ k, 951274213);
      h4 = h1 ^ Math.imul(h4 ^ k, 2716044179);
    }
    h1 = Math.imul(h3 ^ (h1 >>> 18), 597399067);
    h2 = Math.imul(h4 ^ (h2 >>> 22), 2869860233);
    h3 = Math.imul(h1 ^ (h3 >>> 17), 951274213);
    h4 = Math.imul(h2 ^ (h4 >>> 19), 2716044179);
    this.#a = (h1 ^ h2 ^ h3 ^ h4) >>> 0;
    this.#b = (h2 ^ h1) >>> 0;
    this.#c = (h3 ^ h1) >>> 0;
    this.#d = (h4 ^ h1) >>> 0;
    for (let i = 0; i < 15; i++) this.next();
  }
  /** A float in [0, 1). */
  next(): number {
    const t = (((this.#a + this.#b) | 0) + this.#d) | 0;
    this.#d = (this.#d + 1) | 0;
    this.#a = this.#b ^ (this.#b >>> 9);
    this.#b = (this.#c + (this.#c << 3)) | 0;
    this.#c = (this.#c << 21) | (this.#c >>> 11);
    this.#c = (this.#c + t) | 0;
    return (t >>> 0) / 4294967296;
  }
  /** An integer in [lo, hi]. */
  int(lo: number, hi: number): number {
    return lo + Math.floor(this.next() * (hi - lo + 1));
  }
  chance(p: number): boolean {
    return this.next() < p;
  }
  pick<T>(xs: readonly T[]): T {
    return xs[Math.floor(this.next() * xs.length)]!;
  }
}

// ---------------------------------------------------------------------------------------------------------
// Connections, ground truth and engines
// ---------------------------------------------------------------------------------------------------------

function dbUrl(base: string, db: string): string {
  return Object.assign(new URL(base), { pathname: `/${db}` }).href;
}

type RawSql = ReturnType<typeof postgres>;

/** A query's rows exactly as the server printed them: each column's output function's text, or null. */
async function rawRows(sql: RawSql, text: string, params: readonly string[], prepare = false): Promise<Rows> {
  const rows = await sql.unsafe(text, params as string[], { prepare }).raw();
  return rows.map((r) => (r as (Buffer | null)[]).map((b) => (b === null ? null : b.toString("utf8"))));
}

interface Registered {
  supported: boolean;
  reason?: string;
  rows: Rows;
}

/** The live engine's: kyber.server()'s counters since its view was registered, and the worker's memory now. */
interface Stats {
  memory: number;
  reruns: number;
  deltas: number;
  probes: number;
  maintained: number;
  folds: number;
  probation_failures: number;
  delta_mismatches: number;
  run_ms: number;
  probe_ms: number;
}

interface Engine {
  name: EngineName;
  register(id: number, sql: string, params: readonly string[]): Promise<Registered>;
  sync(id: number): Promise<Rows>;
  unregister(id: number): Promise<void>;
  stats?(id: number): Promise<Stats>;
}

/** The baseline: no state, every register and sync is the query run afresh. */
function runEngine(sql: RawSql): Engine {
  const views = new Map<number, { text: string; params: readonly string[] }>();
  return {
    name: "run",
    async register(id, text, params) {
      views.set(id, { text, params });
      return { supported: true, rows: await rawRows(sql, text, params, true) };
    },
    async sync(id) {
      const v = views.get(id);
      if (!v) throw new Error(`run: view ${id} is not registered`);
      return rawRows(sql, v.text, v.params, true);
    },
    async unregister(id) {
      views.delete(id);
    },
  };
}

/** kyber.server(), the worker's counters. */
type Server = Record<string, unknown>;

async function serverStats(conn: Postgres): Promise<Server> {
  const [r] = await conn.query<{ s: string }>("select kyber.server()::text as s");
  return JSON.parse(r!.s) as Server;
}

const num = (s: Server, k: string) => (typeof s[k] === "number" ? (s[k] as number) : 0);

/** The counters the live engine reports, as increases from `before` to `after`. */
const LIVE_COUNTERS = ["reruns", "deltas", "probes", "maintained", "folds", "whole_folds", "delta_breaks", "probation_failures", "delta_mismatches", "run_ms", "probe_ms"] as const;
type Counters = Record<(typeof LIVE_COUNTERS)[number], number>;
function counterDelta(before: Server, after: Server): Counters {
  const out = {} as Counters;
  for (const k of LIVE_COUNTERS) out[k] = num(after, k) - num(before, k);
  return out;
}

/** reruns/deltas/maintained/folds/probes. */
function counts(d: Record<string, number>): string {
  return ["reruns", "deltas", "maintained", "folds", "probes"].map((k) => d[k] ?? 0).join("/");
}

/** A Standard Query whose decode hands back the server's text, row by row, untouched. */
function rawQuery(text: string, params: readonly string[]) {
  return {
    "~standard": {
      version: 1 as const,
      vendor: "agg-bench",
      types: undefined as unknown as { input: undefined; output: Rows },
      query: {
        dialect: "postgres" as const,
        text,
        encode: () => [...params],
        decode: (rows: readonly (readonly (string | null)[])[]) => rows as Rows,
        // Every workload's rows are read as a list, which a watch takes only when it is declared totally
        // ordered; one that is not is compared as such here (as a multiset, or tie-aware), not by the driver.
        ordered: true as const,
      },
    },
  } satisfies StandardQueryV1<undefined, Rows, "postgres">;
}

/** A kybersql live query, answered by the worker on its delta path. */
function liveEngine(c: Conns): Engine {
  const views = new Map<number, { live: LiveQuery<Rows>; base: Server }>();
  const rowsOf = (live: LiveQuery<Rows>): Rows => live.data.map((r) => [...r]);
  const view = (id: number) => {
    const v = views.get(id);
    if (!v) throw new Error(`live: view ${id} is not registered`);
    return v;
  };
  return {
    name: "live",
    async register(id, sql, params) {
      const base = await serverStats(c.writer);
      let live: LiveQuery<Rows>;
      try {
        live = (await c.live.watch(rawQuery(sql, params), undefined)) as LiveQuery<Rows>;
      } catch (e) {
        return { supported: false, reason: (e as Error).message, rows: [] };
      }
      views.set(id, { live, base });
      return { supported: true, rows: rowsOf(live) };
    },
    async sync(id) {
      const { live } = view(id);
      await live.sync({ timeout: 30_000 });
      return rowsOf(live);
    },
    async unregister(id) {
      const v = views.get(id);
      if (!v) return;
      views.delete(id);
      await v.live.close();
    },
    async stats(id) {
      const now = await serverStats(c.writer);
      return { memory: num(now, "memory"), ...counterDelta(view(id).base, now) };
    },
  };
}

interface Conns {
  admin: Postgres;
  writer: Postgres;
  /** The live engine's client. */
  live: Postgres;
  /** Ground truth, read raw. */
  truth: RawSql;
  /** The run engine's own session, read raw. */
  runner: RawSql;
  /** The database settings made for the live engine, and the server's kyber.delta_aggregates. */
  settings: Record<string, string>;
}

/** The engines named by --engines. */
function askedEngines(): string[] {
  const asked = flag("--engines", ALL_ENGINES.join(",")).split(",").map((s) => s.trim()).filter(Boolean);
  for (const name of asked) if (!(ALL_ENGINES as readonly string[]).includes(name)) throw new Error(`unknown engine "${name}": one of ${ALL_ENGINES.join(", ")}`);
  return asked;
}

function makeEngines(c: Conns, asked: readonly string[]): Engine[] {
  return asked.map((name) => (name === "run" ? runEngine(c.runner) : liveEngine(c)));
}

async function recreateDatabase(admin: Postgres): Promise<void> {
  await dropDatabase(admin);
  await admin.query(`create database ${DB_NAME} template template0`);
}

async function dropDatabase(admin: Postgres): Promise<void> {
  const exists = (await admin.query("select 1 from pg_database where datname = $1", [DB_NAME])).length > 0;
  if (!exists) return;
  await admin.query(`alter database ${DB_NAME} allow_connections false`);
  for (let t = 0; ; t++) {
    try {
      await admin.query(`drop database ${DB_NAME} with (force)`);
      return;
    } catch (e) {
      // A kyber worker may still be leaving the database.
      if ((e as { code?: string }).code !== "55006" || t > 600) throw e;
      await new Promise((r) => setTimeout(r, 50));
    }
  }
}

/**
 * The live engine's database settings, made before anything connects so they hold for the worker that
 * starts for the database: a check of each delta-built state every second, the worker free to spend all
 * its time rerunning, and, given, the probation a statement serves before its path's states go unchecked.
 */
async function liveSettings(admin: Postgres, probation: number | undefined): Promise<Record<string, string>> {
  const set: Record<string, string> = { "kyber.delta_check_seconds": "1", "kyber.rerun_max_share": "100" };
  if (probation !== undefined) set["kyber.delta_probation"] = String(probation);
  for (const [k, v] of Object.entries(set)) await admin.query(`alter database ${DB_NAME} set ${k} = ${v}`);
  console.log(`database settings for the live engine: ${Object.entries(set).map(([k, v]) => `${k} = ${v}`).join(", ")}${probation === undefined ? " (kyber.delta_probation at its default)" : ""}`);
  return set;
}

async function openConns(live: { probation?: number } | undefined): Promise<Conns> {
  if (!BASE_URL) throw new Error("--url is required (a server with kyber installed, wal_level = logical)");
  const admin = new Postgres(BASE_URL, { max: 1 });
  await recreateDatabase(admin);
  const settings = live ? await liveSettings(admin, live.probation) : {};
  const url = dbUrl(BASE_URL, DB_NAME);
  const c: Conns = {
    admin,
    writer: new Postgres(url, { max: 1 }),
    live: new Postgres(url, { max: 4 }),
    // Serial, so a float's sum is the heap order's on every read rather than whichever order parallel workers finish in.
    truth: postgres(url, { max: 1, onnotice: () => {}, connection: { max_parallel_workers_per_gather: "0" } }),
    runner: postgres(url, { max: 1, onnotice: () => {} }),
    settings,
  };
  await c.writer.query("create extension kyber");
  const [mode] = await c.writer.query<{ m: string }>("select current_setting('kyber.delta_aggregates', true) as m");
  if (mode?.m) settings["kyber.delta_aggregates"] = mode.m;
  await selfTest(c, live !== undefined);
  return c;
}

async function closeConns(c: Conns): Promise<void> {
  await c.live.end();
  await c.writer.end();
  await c.truth.end();
  await c.runner.end();
  await dropDatabase(c.admin);
  await c.admin.end();
}

/** Ground truth, and a live query's rows, must be the output functions' text: numeric scale kept, bool as `t`, a float's every digit. */
async function selfTest(c: Conns, live: boolean): Promise<void> {
  const q = "select 2.0::numeric, 2.00::numeric, 0.1::float8, 0.1::float8 + 0.2::float8, 1e16::float8, -0.0::float8, 1e-10::float8, true, null::int, 9007199254740993::bigint, sum(x) from (values (1.5), (2.50)) v(x)";
  const want: Rows = [["2.0", "2.00", "0.1", "0.30000000000000004", "1e+16", "-0", "1e-10", "t", null, "9007199254740993", "4.00"]];
  for (const [label, rows] of [["truth", await rawRows(c.truth, q, [])], ["run", await rawRows(c.runner, q, [], true)]] as const) {
    if (JSON.stringify(rows) !== JSON.stringify(want)) throw new Error(`ground-truth self-test failed on ${label}: ${JSON.stringify(rows)} != ${JSON.stringify(want)}`);
  }
  if (live) {
    await c.writer.query("create table agg_selftest_live (id int primary key, n numeric, f float8, b bool)");
    await c.writer.query("insert into agg_selftest_live values (1, 1.5, 0.1, true), (2, 2.50, 0.2, false), (3, 2.0, 1e16, true)");
    const text = "select sum(n) as n, sum(f) as f, max(n) as mx, bool_or(b) as b, avg(n) as a, count(*) as c from agg_selftest_live";
    const w = (await c.live.watch(rawQuery(text, []), undefined)) as LiveQuery<Rows>;
    const truth = await rawRows(c.truth, text, []);
    const got = w.data.map((r) => [...r]);
    await w.close();
    if (JSON.stringify(got) !== JSON.stringify(truth)) throw new Error(`a live query's rows and ground truth print differently: ${JSON.stringify(got)} vs ${JSON.stringify(truth)}`);
    await c.writer.query("drop table agg_selftest_live");
  }
}

// ---------------------------------------------------------------------------------------------------------
// Comparing rows
// ---------------------------------------------------------------------------------------------------------

interface Shape {
  /** The query has a top-level ORDER BY (declared, not parsed: `string_agg(… order by …)` would fool a regex). */
  ordered: boolean;
  /** When the ORDER BY does not order every row totally, the output columns it sorts by, and the query without its LIMIT. */
  ties?: { keyCols: number[]; unlimited: string };
}

type Verdict = "ok" | "content" | "order" | "tie";

const rowKey = (r: Cell[]) => JSON.stringify(r);

function multiset(rows: Rows): Map<string, number> {
  const m = new Map<string, number>();
  for (const r of rows) m.set(rowKey(r), (m.get(rowKey(r)) ?? 0) + 1);
  return m;
}

function sameMultiset(a: Rows, b: Rows): boolean {
  if (a.length !== b.length) return false;
  const m = multiset(a);
  for (const r of b) {
    const k = rowKey(r);
    const n = m.get(k) ?? 0;
    if (n === 0) return false;
    m.set(k, n - 1);
  }
  return true;
}

/**
 * ok, content (a different multiset of rows), order (the same rows in another order, for an ordered query),
 * or tie (an ordered query whose ORDER BY does not order every row: rows tied on its keys may come in any
 * order, and its LIMIT may keep any of them; the engine's rows have the expected sort keys in the expected
 * order and every one is a row of the whole result, so they are an answer Postgres could have given).
 */
async function judge(c: Conns, shape: Shape, params: readonly string[], expected: Rows, actual: Rows): Promise<Verdict> {
  if (!shape.ordered) return sameMultiset(expected, actual) ? "ok" : "content";
  if (expected.length === actual.length && expected.every((r, i) => rowKey(r) === rowKey(actual[i]!))) return "ok";
  // Rows tied on the sort keys may come in any order, and a LIMIT may keep any of them.
  if (shape.ties && expected.length === actual.length) {
    const keys = (r: Cell[]) => rowKey(shape.ties!.keyCols.map((k) => r[k] ?? null));
    if (expected.every((r, i) => keys(r) === keys(actual[i]!))) {
      const whole = multiset(await rawRows(c.truth, shape.ties.unlimited, params));
      let valid = new Set(actual.map(rowKey)).size === actual.length;
      for (const r of actual) if (!whole.has(rowKey(r))) valid = false;
      if (valid) return "tie";
    }
  }
  if (sameMultiset(expected, actual)) return "order";
  return "content";
}

const DUMP_CAP = 20;

/** The rows that differ: positions for an ordered query, missing and extra rows otherwise. */
function diffRows(ordered: boolean, expected: Rows, actual: Rows): Record<string, unknown> {
  if (ordered) {
    const at: { pos: number; expected: Cell[] | undefined; actual: Cell[] | undefined }[] = [];
    const n = Math.max(expected.length, actual.length);
    for (let i = 0; i < n && at.length < DUMP_CAP; i++) {
      if (rowKey(expected[i] ?? []) !== rowKey(actual[i] ?? [])) at.push({ pos: i, expected: expected[i], actual: actual[i] });
    }
    return { expectedCount: expected.length, actualCount: actual.length, differing: at };
  }
  const left = multiset(actual);
  const missing: Rows = [];
  for (const r of expected) {
    const k = rowKey(r);
    const n = left.get(k) ?? 0;
    if (n > 0) left.set(k, n - 1);
    else if (missing.length < DUMP_CAP) missing.push(r);
  }
  const extra: Rows = [];
  for (const [k, n] of left) for (let i = 0; i < n && extra.length < DUMP_CAP; i++) extra.push(JSON.parse(k) as Cell[]);
  return { expectedCount: expected.length, actualCount: actual.length, missing, extra };
}

const DECIMAL = /^-?\d+(\.\d+)?$/;
/** A decimal's text without trailing zeros after its point: the same number written at another scale reads the same. */
const unscaled = (x: string) => (x.includes(".") ? x.replace(/0+$/, "").replace(/\.$/, "") : x).replace(/^-0$/, "0");

/**
 * What the differing cells have in common, when they are all numbers: "same value" when each pair is the
 * same decimal at another scale (`62.25` and `62.250`), "within 1e-9" when each pair is within a relative
 * 1e-9 (a float summed in another order), and undefined otherwise. Either is still a mismatch.
 */
function numericNote(expected: Rows, actual: Rows): "same value" | "within 1e-9" | undefined {
  if (expected.length !== actual.length) return undefined;
  let same = true;
  let any = false;
  for (let i = 0; i < expected.length; i++) {
    const e = expected[i]!, a = actual[i]!;
    if (e.length !== a.length) return undefined;
    for (let j = 0; j < e.length; j++) {
      const x = e[j], y = a[j];
      if (x === y) continue;
      if (x === null || x === undefined || y === null || y === undefined) return undefined;
      any = true;
      if (DECIMAL.test(x) && DECIMAL.test(y) && unscaled(x) === unscaled(y)) continue;
      same = false;
      const nx = Number(x), ny = Number(y);
      if (!Number.isFinite(nx) || !Number.isFinite(ny)) return undefined;
      if (Math.abs(nx - ny) > 1e-9 * Math.max(Math.abs(nx), Math.abs(ny), 1e-300)) return undefined;
    }
  }
  if (!any) return undefined;
  return same ? "same value" : "within 1e-9";
}

// ---------------------------------------------------------------------------------------------------------
// Output
// ---------------------------------------------------------------------------------------------------------

function table(head: string[], rows: (string | number)[][]): string {
  const lines = [`| ${head.join(" | ")} |`, `| ${head.map(() => "---").join(" | ")} |`];
  for (const r of rows) lines.push(`| ${r.map((x) => String(x).replace(/\|/g, "\\|")).join(" | ")} |`);
  return lines.join("\n");
}

function median(xs: number[]): number {
  if (!xs.length) return NaN;
  const s = [...xs].sort((a, b) => a - b);
  const m = s.length >> 1;
  return s.length % 2 ? s[m]! : (s[m - 1]! + s[m]!) / 2;
}

function p95(xs: number[]): number {
  if (!xs.length) return NaN;
  const s = [...xs].sort((a, b) => a - b);
  return s[Math.min(s.length - 1, Math.ceil(s.length * 0.95) - 1)]!;
}

const ms = (x: number) => (Number.isFinite(x) ? x.toFixed(x < 10 ? 3 : 1) : "-");

function since(t0: bigint): number {
  return Number(process.hrtime.bigint() - t0) / 1e6;
}

function selected<T extends { name: string }>(all: readonly T[]): T[] {
  const want = flag("--workloads", "");
  if (!want) return [...all];
  const names = want.split(",").map((s) => s.trim()).filter(Boolean);
  for (const n of names) if (!all.some((w) => w.name === n)) throw new Error(`unknown workload "${n}": one of ${all.map((w) => w.name).join(", ")}`);
  return all.filter((w) => names.includes(w.name));
}

// ---------------------------------------------------------------------------------------------------------
// fuzz
// ---------------------------------------------------------------------------------------------------------

interface Workload extends Shape {
  name: string;
  sql: string;
  params: string[];
}

const FUZZ_WORKLOADS: Workload[] = [
  { name: "scalar_count", sql: "select count(*) as c from t where ok", params: [], ordered: false },
  { name: "scalar_sums", sql: "select count(*) as c, count(a) as ca, sum(a) as sa, avg(a) as aa from t where ok", params: [], ordered: false },
  { name: "numeric_sum", sql: "select sum(n) as s, avg(n) as a from t where ok", params: [], ordered: false },
  { name: "float_sum", sql: "select sum(f) as s, avg(f) as a from t where ok", params: [], ordered: false },
  { name: "group_count_ordered", sql: "select g, count(*) as c from t where ok group by g order by g", params: [], ordered: true },
  { name: "group_sums_ordered", sql: "select g, sum(a) as sa, sum(n) as sn, count(*) as c from t group by g order by g", params: [], ordered: true },
  { name: "group_unordered", sql: "select g, count(*) as c from t where ok group by g", params: [], ordered: false },
  { name: "minmax", sql: "select g, min(a) as lo, max(a) as hi, min(s) as slo, max(n) as nhi from t where ok group by g order by g", params: [], ordered: true },
  {
    name: "top_ties",
    sql: "select g, count(*) as c from t group by g order by c desc limit 3",
    params: [],
    ordered: true,
    ties: { keyCols: [1], unlimited: "select g, count(*) as c from t group by g order by c desc" },
  },
  { name: "top_total", sql: "select g, sum(a) as sa from t where ok group by g order by sa desc nulls last, g limit 3", params: [], ordered: true },
  { name: "having", sql: "select g, count(*) as c, sum(a) as sa from t group by g having count(*) > 2 order by g", params: [], ordered: true },
  {
    name: "filter_expr",
    sql: "select g, count(*) filter (where b) as cb, coalesce(sum(a) filter (where b), 0) as sb, sum(a) / nullif(count(*), 0) as q from t group by g order by g",
    params: [],
    ordered: true,
  },
  { name: "count_distinct", sql: "select g, count(distinct a) as d from t where ok group by g order by g", params: [], ordered: true },
  { name: "bool_string", sql: "select g, bool_or(b) as anyb, bool_and(b) as allb, string_agg(s, ',' order by id) as ss from t group by g order by g", params: [], ordered: true },
  { name: "param", sql: "select count(*) as c, sum(a) as sa from t where g = $1 and ok", params: ["3"], ordered: false },
  { name: "two_group_cols", sql: "select g, h, count(*) as c, sum(n) as sn from t group by g, h order by g, h", params: [], ordered: true },
];

const FUZZ_ROWS = 200;
const NUMERICS = ["1", "1.5", "2.50", "3.000", "2.0", "2.00", "0", "-1.25", "10.0", "0.001"];
const FLOATS = ["1.0", "0.1", "1e16", "-1e16", "0.5", "2.5", "3", "1e-10", "0.3", "-0.0"];
const STRINGS = ["a", "b", "c", "aa", ""];

/** The literals of one row's values, as SQL. */
class FuzzValues {
  readonly rng: Rng;
  constructor(rng: Rng) {
    this.rng = rng;
  }
  g(): string {
    return this.rng.chance(0.08) ? "null" : String(this.rng.int(1, 6));
  }
  h(): string {
    return `'${this.rng.pick(["x", "y", "z"])}'`;
  }
  a(): string {
    const r = this.rng.next();
    if (r < 0.1) return "null";
    if (r < 0.75) return String(this.rng.int(0, 9));
    if (r < 0.9) return String(-this.rng.int(1, 9));
    return this.rng.pick(["4611686018427387904", "-4611686018427387904", "9007199254740993", "1000000000000"]);
  }
  n(): string {
    return this.rng.chance(0.1) ? "null" : this.rng.pick(NUMERICS);
  }
  f(): string {
    return this.rng.chance(0.1) ? "null" : `'${this.rng.pick(FLOATS)}'::float8`;
  }
  b(): string {
    return this.rng.chance(0.5) ? "true" : "false";
  }
  s(): string {
    return this.rng.chance(0.12) ? "null" : `'${this.rng.pick(STRINGS)}'`;
  }
  ok(): string {
    return this.rng.chance(0.7) ? "true" : "false";
  }
  row(id: number): string {
    return `(${id}, ${this.g()}, ${this.h()}, ${this.a()}, ${this.n()}, ${this.f()}, ${this.b()}, ${this.s()}, ${this.ok()})`;
  }
}

/** One transaction of a round: autocommitted statements, or a transaction that commits or rolls back, maybe with a savepoint rolled back inside. */
interface Txn {
  kind: "auto" | "commit" | "rollback";
  stmts: string[];
  /** Statements in a savepoint that is rolled back, after the first `at` statements of a committing transaction. */
  savepoint?: { at: number; stmts: string[] };
}

class FuzzWriter {
  nextId = FUZZ_ROWS + 1;
  live: number[] = [];
  readonly v: FuzzValues;
  readonly rng: Rng;
  constructor(rng: Rng) {
    this.rng = rng;
    this.v = new FuzzValues(rng);
  }

  id(): number {
    // Now and then a row that is gone or never was, which the statement must match none of.
    if (!this.live.length || this.rng.chance(0.03)) return this.rng.int(1, this.nextId);
    return this.rng.pick(this.live);
  }

  op(): string {
    const r = this.rng.int(0, 99);
    if (r < 14) return `insert into t values ${this.v.row(this.nextId++)}`;
    if (r < 28) return `update t set a = ${this.v.a()} where id = ${this.id()}`;
    if (r < 37) return `update t set n = ${this.v.n()} where id = ${this.id()}`;
    if (r < 45) return `update t set f = ${this.v.f()} where id = ${this.id()}`;
    if (r < 57) return `update t set g = ${this.v.g()} where id = ${this.id()}`;
    if (r < 67) return `update t set ok = not ok where id = ${this.id()}`;
    if (r < 72) return `update t set b = not b where id = ${this.id()}`;
    if (r < 76) return `update t set s = ${this.v.s()} where id = ${this.id()}`;
    if (r < 79) return `update t set h = ${this.v.h()} where id = ${this.id()}`;
    if (r < 81) return `update t set a = ${this.v.a()}, g = ${this.v.g()}, ok = ${this.v.ok()} where id = ${this.id()}`;
    if (r < 93) return `delete from t where id = ${this.id()}`;
    return this.multi();
  }

  /** A statement that touches several rows at once. */
  multi(): string {
    const g = this.rng.int(1, 6);
    switch (this.rng.int(0, 7)) {
      case 0:
        return `update t set a = a + 1 where g = ${g}`;
      case 1:
        return `update t set ok = not ok where id % 7 = ${this.rng.int(0, 6)}`;
      case 2: {
        const lo = this.id();
        return `delete from t where id between ${lo} and ${lo + this.rng.int(1, 6)}`;
      }
      case 3: {
        const rows = Array.from({ length: this.rng.int(2, 6) }, () => this.v.row(this.nextId++));
        return `insert into t values ${rows.join(", ")}`;
      }
      case 4:
        return `update t set g = ${this.v.g()} where g = ${g}`;
      case 5:
        return `update t set n = n * 2 where g = ${g}`;
      case 6:
        return `update t set f = f + 0.1 where g = ${g}`;
      default:
        return `update t set a = ${this.v.a()}, n = ${this.v.n()} where g = ${g} and id % 2 = ${this.rng.int(0, 1)}`;
    }
  }

  round(): Txn[] {
    const ops = Array.from({ length: this.rng.int(1, 5) }, () => this.op());
    const txns: Txn[] = [];
    const how = this.rng.next();
    if (how < 0.45) txns.push(...ops.map((s): Txn => ({ kind: "auto", stmts: [s] })));
    else if (how < 0.75) txns.push({ kind: "commit", stmts: ops });
    else {
      // Several transactions, split at random.
      let cur: string[] = [];
      for (const s of ops) {
        cur.push(s);
        if (this.rng.chance(0.5)) {
          txns.push({ kind: "commit", stmts: cur });
          cur = [];
        }
      }
      if (cur.length) txns.push({ kind: "commit", stmts: cur });
    }
    if (this.rng.chance(0.08)) txns.push({ kind: "rollback", stmts: Array.from({ length: this.rng.int(1, 3) }, () => this.op()) });
    if (this.rng.chance(0.08)) {
      const outer = Array.from({ length: this.rng.int(1, 3) }, () => this.op());
      txns.push({ kind: "commit", stmts: outer, savepoint: { at: this.rng.int(0, outer.length), stmts: Array.from({ length: this.rng.int(1, 2) }, () => this.op()) } });
    }
    return txns;
  }
}

/** What the round did, as SQL a person can replay. */
function describe(txns: Txn[]): string[] {
  const out: string[] = [];
  for (const t of txns) {
    if (t.kind === "auto") {
      out.push(...t.stmts);
      continue;
    }
    out.push("begin");
    t.stmts.forEach((s, i) => {
      if (t.savepoint && t.savepoint.at === i) out.push("savepoint sp", ...t.savepoint.stmts, "rollback to savepoint sp");
      out.push(s);
    });
    if (t.savepoint && t.savepoint.at >= t.stmts.length) out.push("savepoint sp", ...t.savepoint.stmts, "rollback to savepoint sp");
    out.push(t.kind === "rollback" ? "rollback" : "commit");
  }
  return out;
}

const ROLLBACK = Symbol("rollback");

async function apply(writer: Postgres, txns: Txn[]): Promise<void> {
  for (const t of txns) {
    if (t.kind === "auto") {
      for (const s of t.stmts) await writer.query(s);
      continue;
    }
    try {
      await writer.transaction(async (tx) => {
        const savepoint = async () => {
          try {
            await tx.transaction(async (sp) => {
              for (const s of t.savepoint!.stmts) await sp.query(s);
              throw ROLLBACK;
            });
          } catch (e) {
            if (e !== ROLLBACK) throw e;
          }
        };
        for (let i = 0; i < t.stmts.length; i++) {
          if (t.savepoint && t.savepoint.at === i) await savepoint();
          await tx.query(t.stmts[i]!);
        }
        if (t.savepoint && t.savepoint.at >= t.stmts.length) await savepoint();
        if (t.kind === "rollback") throw ROLLBACK;
      });
    } catch (e) {
      if (e !== ROLLBACK) throw e;
    }
  }
}

interface Mismatch {
  engine: string;
  workload: string;
  seed: number;
  round: number;
  /** "sync", or "register" for the rows a (re-)registration hydrated. */
  phase: "sync" | "register";
  kind: "content" | "order";
  /** When every differing cell is a number: the same value at another scale, or within a relative 1e-9. */
  numeric?: "same value" | "within 1e-9";
  writes: string[];
  diff: Record<string, unknown>;
}

interface FuzzResult {
  workload: string;
  engine: string;
  supported: boolean;
  reason?: string;
  rounds: number;
  content: number;
  order: number;
  /** How many of the content and order mismatches were in what a (re-)registration hydrated, rather than a sync. */
  atRegister: number;
  ties: number;
  /**
   * A live engine's: how much kyber.server()'s probation_failures plus delta_mismatches rose from before its
   * registration to after its last round, the times the worker found a state it built differing from a run.
   */
  serverMismatches?: number;
  /** A live engine's: kyber.server()'s counters over its seeds, from before each registration to after the last round. */
  counters?: Record<string, number>;
  /** A live engine's: entries of kyber.server()'s off_path_statements first seen during this workload. */
  offPath?: unknown[];
  errors: { seed: number; round: number; message: string; writes: string[] }[];
  mismatches: Mismatch[];
}

async function fuzz(): Promise<void> {
  const rounds = intFlag("--rounds", 300);
  const seeds = intFlag("--seeds", 5);
  const out = flag("--out", "agg-fuzz.json");
  const asked = askedEngines();
  const c = await openConns(asked.some(isLive) ? {} : undefined);
  const started = Date.now();
  try {
    const engines = makeEngines(c, asked);
    const results: FuzzResult[] = [];
    const offPathSeen = new Set<string>();
    for (const w of selected(FUZZ_WORKLOADS)) {
      for (const engine of engines) {
        const res: FuzzResult = { workload: w.name, engine: engine.name, supported: true, rounds: 0, content: 0, order: 0, atRegister: 0, ties: 0, errors: [], mismatches: [] };
        if (isLive(engine.name)) res.serverMismatches = 0;
        results.push(res);
        for (let seed = 1; seed <= seeds; seed++) await fuzzOne(c, w, engine, seed, rounds, res);
        const line = res.supported
          ? `rounds ${res.rounds}, content ${res.content}, order ${res.order}, ties ${res.ties}, errors ${res.errors.length}${res.serverMismatches !== undefined ? `, server mismatches ${res.serverMismatches}` : ""}${res.counters ? `, reruns/deltas/maintained/folds/probes ${counts(res.counters)}` : ""}`
          : `declined: ${res.reason}`;
        console.log(`${w.name.padEnd(20)} ${engine.name.padEnd(14)} ${line}`);
        if (isLive(engine.name)) {
          const off = (await serverStats(c.writer)).off_path_statements;
          const fresh = (Array.isArray(off) ? off : []).filter((x) => !offPathSeen.has(JSON.stringify(x)));
          for (const x of fresh) offPathSeen.add(JSON.stringify(x));
          if (fresh.length) {
            res.offPath = fresh;
            console.log(`  off_path_statements: ${JSON.stringify(fresh)}`);
          }
        }
      }
    }
    const md = table(
      ["workload", "engine", "supported", "rounds", "content mismatches", "order-only mismatches", "of them at register", "tie-valid", "errors", "server mismatches"],
      results.map((r) => [r.workload, r.engine, r.supported ? "yes" : `no: ${r.reason}`, r.rounds, r.content, r.order, r.atRegister, r.ties, r.errors.length, r.serverMismatches ?? "-"]),
    );
    console.log(`\n${md}\n`);
    for (const r of results) {
      for (const m of r.mismatches.slice(0, 2)) console.log(`mismatch ${r.workload}/${r.engine} seed ${m.seed} round ${m.round} (${m.phase}, ${m.kind}${m.numeric ? `, numbers: ${m.numeric}` : ""})\n  writes: ${m.writes.join("; ")}\n  ${JSON.stringify(m.diff)}`);
      for (const e of r.errors.slice(0, 2)) console.log(`error ${r.workload}/${r.engine} seed ${e.seed} round ${e.round}: ${e.message}\n  writes: ${e.writes.join("; ")}`);
    }
    fs.writeFileSync(out, JSON.stringify({ command: "fuzz", rounds, seeds, identity: IDENTITY, settings: c.settings, engines: engines.map((e) => e.name), seconds: (Date.now() - started) / 1000, results }, null, 2));
    console.log(`\nwrote ${out}`);
  } finally {
    await closeConns(c);
  }
}

async function fuzzOne(c: Conns, w: Workload, engine: Engine, seed: number, rounds: number, res: FuzzResult): Promise<void> {
  // The same seed gives every engine the same table and the same writes.
  const rng = new Rng(`fuzz/${w.name}/${seed}`);
  const writer = new FuzzWriter(rng);
  await c.writer.query("drop table if exists t");
  await c.writer.query("create table t (id int primary key, g int, h text not null, a bigint, n numeric, f float8, b bool not null, s text, ok bool not null)");
  if (IDENTITY === "full") await c.writer.query("alter table t replica identity full");
  await c.writer.query(`insert into t values ${Array.from({ length: FUZZ_ROWS }, (_, i) => writer.v.row(i + 1)).join(", ")}`);
  await c.writer.query("analyze t");
  const refresh = async () => {
    writer.live = (await c.writer.query<{ id: number }>("select id from t")).map((r) => r.id);
  };
  await refresh();

  const id = 1;
  const check = async (round: number, phase: "sync" | "register", writes: string[], actual: Rows): Promise<boolean> => {
    const expected = await rawRows(c.truth, w.sql, w.params);
    const verdict = await judge(c, w, w.params, expected, actual);
    if (verdict === "ok") return true;
    if (verdict === "tie") {
      res.ties++;
      return true;
    }
    if (phase === "register") res.atRegister++;
    if (verdict === "content") res.content++;
    else res.order++;
    const m: Mismatch = { engine: engine.name, workload: w.name, seed, round, phase, kind: verdict, writes, diff: diffRows(w.ordered, expected, actual) };
    const note = numericNote(expected, actual);
    if (note) m.numeric = note;
    res.mismatches.push(m);
    return false;
  };
  /** Registers afresh, checks what it hydrated; false when the engine declines or fails. */
  const register = async (round: number, writes: string[]): Promise<boolean> => {
    try {
      await engine.unregister(id);
    } catch {}
    let reg: Registered;
    try {
      reg = await engine.register(id, w.sql, w.params);
    } catch (e) {
      res.errors.push({ seed, round, message: `register: ${(e as Error).message}`, writes });
      return false;
    }
    if (!reg.supported) {
      res.supported = false;
      res.reason = reg.reason ?? "(no reason given)";
      return false;
    }
    await check(round, "register", writes, reg.rows);
    return true;
  };

  const live = isLive(engine.name);
  const before = live ? await serverStats(c.writer) : undefined;
  if (!(await register(0, ["(initial load)"]))) return;
  try {
    for (let round = 1; round <= rounds; round++) {
      const txns = writer.round();
      const writes = describe(txns);
      await apply(c.writer, txns);
      res.rounds++;
      let synced: Rows;
      try {
        synced = await engine.sync(id);
      } catch (e) {
        res.errors.push({ seed, round, message: `sync: ${(e as Error).message}`, writes });
        if (!(await register(round, writes))) return;
        await refresh();
        continue;
      }
      if (!(await check(round, "sync", writes, synced))) {
        // Count it and go on from a fresh view.
        if (!(await register(round, writes))) return;
      }
      await refresh();
    }
  } finally {
    if (before) {
      try {
        const d = counterDelta(before, await serverStats(c.writer));
        res.serverMismatches = (res.serverMismatches ?? 0) + d.probation_failures + d.delta_mismatches;
        res.counters ??= {};
        for (const [k, v] of Object.entries(d)) res.counters[k] = (res.counters[k] ?? 0) + v;
      } catch (e) {
        res.errors.push({ seed, round: rounds, message: `kyber.server(): ${(e as Error).message}`, writes: [] });
      }
    }
    try {
      await engine.unregister(id);
    } catch {}
  }
}

// ---------------------------------------------------------------------------------------------------------
// bench
// ---------------------------------------------------------------------------------------------------------

interface BenchWorkload extends Workload {
  /** The room half of the writes go to. */
  target?: number;
}

const BENCH_WORKLOADS: BenchWorkload[] = [
  { name: "total", sql: "select count(*) as c, sum(amount) as s from m where ok", params: [], ordered: false },
  { name: "busy_room", sql: "select count(*) as c, sum(amount) as s from m where room = $1", params: ["1"], ordered: false, target: 1 },
  { name: "small_room", sql: "select count(*) as c, sum(amount) as s from m where room = $1", params: ["2"], ordered: false, target: 2 },
  { name: "all_rooms", sql: "select room, count(*) as c, sum(price) as s from m group by room order by room", params: [], ordered: true },
  { name: "leaderboard", sql: "select usr, sum(amount) as s from m group by usr order by s desc, usr limit 10", params: [], ordered: true },
  { name: "room_minmax", sql: "select room, min(price) as lo, max(price) as hi from m group by room order by room", params: [], ordered: true },
  { name: "float_total", sql: "select sum(score) as s from m where ok", params: [], ordered: false },
  // Aggregates over joins, the writes all to m, the joined table with the many rows: each write reaches a group of about rows / 1000 join rows.
  { name: "join_teams", sql: "select u.team, count(*) as c, sum(m.amount) as s from m join u on u.id = m.usr group by u.team order by u.team", params: [], ordered: true },
  { name: "join_rooms", sql: "select r.title, count(*) as c, sum(m.price) as s from m join r on r.id = m.room group by r.title order by r.title", params: [], ordered: true },
  { name: "join_three", sql: "select r.title, count(*) as c, sum(m.amount) as s from m join r on r.id = m.room join u on u.id = m.usr where u.team <= 100 group by r.title order by r.title", params: [], ordered: true },
];

const USERS = 100_000;

/** A set of ids with O(1) add, remove and a uniform pick. */
class IdSet {
  ids: Int32Array;
  pos: Int32Array;
  n = 0;
  constructor(cap: number) {
    this.ids = new Int32Array(cap);
    this.pos = new Int32Array(cap).fill(-1);
  }
  add(id: number): void {
    if (this.pos[id]! >= 0) return;
    this.pos[id] = this.n;
    this.ids[this.n++] = id;
  }
  remove(id: number): void {
    const p = this.pos[id]!;
    if (p < 0) return;
    const last = this.ids[--this.n]!;
    this.ids[p] = last;
    this.pos[last] = p;
    this.pos[id] = -1;
  }
  pick(rng: Rng): number {
    return this.ids[Math.floor(rng.next() * this.n)]!;
  }
  clone(): IdSet {
    const s = new IdSet(0);
    s.ids = this.ids.slice();
    s.pos = this.pos.slice();
    s.n = this.n;
    return s;
  }
}

interface BenchData {
  live: IdSet;
  room: Int32Array;
  nextId: number;
}

function price(rng: Rng): string {
  const cents = rng.int(0, 9_999_999);
  return `${Math.floor(cents / 100)}.${String(cents % 100).padStart(2, "0")}`;
}

/** Builds m_base, `rows` rows from a seeded PRNG, and what the writer needs to know of it. */
async function loadBase(c: Conns, rows: number, rooms: number, cap: number): Promise<BenchData> {
  const rng = new Rng("bench/load");
  await c.writer.query("drop table if exists m_base");
  await c.writer.query("create table m_base (id bigint, room int, usr int, amount bigint, price numeric(12,2), score float8, ok bool)");
  const data: BenchData = { live: new IdSet(cap), room: new Int32Array(cap), nextId: rows + 1 };
  const CHUNK = 50_000;
  for (let lo = 1; lo <= rows; lo += CHUNK) {
    const cols: string[][] = [[], [], [], [], [], [], []];
    for (let id = lo; id < Math.min(lo + CHUNK, rows + 1); id++) {
      const room = rng.chance(0.1) ? 1 : rng.int(1, rooms);
      data.room[id] = room;
      data.live.add(id);
      cols[0]!.push(String(id));
      cols[1]!.push(String(room));
      cols[2]!.push(String(rng.int(1, USERS)));
      cols[3]!.push(String(rng.int(1, 1000)));
      cols[4]!.push(price(rng));
      cols[5]!.push(String(rng.next() * 1000));
      cols[6]!.push(rng.chance(0.9) ? "t" : "f");
    }
    await c.writer.query(
      "insert into m_base select * from unnest($1::bigint[], $2::int[], $3::int[], $4::bigint[], $5::numeric[], $6::float8[], $7::bool[])",
      cols.map((xs) => `{${xs.join(",")}}`),
    );
  }
  return data;
}

/** One write of the bench's mix, its SQL, keeping `d` (and the target room's ids) in step. */
class BenchWriter {
  k = 0;
  readonly rng: Rng;
  readonly d: BenchData;
  readonly rooms: number;
  readonly target: number | undefined;
  readonly inTarget: IdSet | undefined;
  constructor(rng: Rng, d: BenchData, rooms: number, target: number | undefined, inTarget: IdSet | undefined) {
    this.rng = rng;
    this.d = d;
    this.rooms = rooms;
    this.target = target;
    this.inTarget = inTarget;
  }

  #setRoom(id: number, room: number): void {
    this.d.room[id] = room;
    if (this.inTarget) {
      if (room === this.target) this.inTarget.add(id);
      else this.inTarget.remove(id);
    }
  }

  next(): string {
    const k = ++this.k;
    const hit = this.target !== undefined && this.inTarget!.n > 0 && this.rng.chance(0.5);
    const pickRow = () => (hit ? this.inTarget!.pick(this.rng) : this.d.live.pick(this.rng));
    const otherRoom = (not: number) => {
      let r = this.rng.int(1, this.rooms);
      if (r === not) r = (r % this.rooms) + 1;
      return r;
    };
    if (k % 7 === 0) {
      const id = pickRow();
      this.d.live.remove(id);
      this.inTarget?.remove(id);
      return `delete from m where id = ${id}`;
    }
    if (k % 5 === 0) {
      const id = this.d.nextId++;
      const room = hit ? this.target! : this.rng.chance(0.1) ? 1 : this.rng.int(1, this.rooms);
      this.d.live.add(id);
      this.#setRoom(id, room);
      return `insert into m values (${id}, ${room}, ${this.rng.int(1, USERS)}, ${this.rng.int(1, 1000)}, ${price(this.rng)}, ${this.rng.next() * 1000}, ${this.rng.chance(0.9)})`;
    }
    if (k % 11 === 0) {
      // A hit moves a row out of the target room, or into it from elsewhere.
      let id: number, room: number;
      if (hit && this.rng.chance(0.5)) {
        id = this.inTarget!.pick(this.rng);
        room = otherRoom(this.target!);
      } else if (hit) {
        id = this.d.live.pick(this.rng);
        room = this.target!;
      } else {
        id = this.d.live.pick(this.rng);
        room = otherRoom(this.d.room[id]!);
      }
      this.#setRoom(id, room);
      return `update m set room = ${room} where id = ${id}`;
    }
    return `update m set amount = ${this.rng.int(1, 1000)}, price = ${price(this.rng)} where id = ${pickRow()}`;
  }
}

interface BenchResult {
  workload: string;
  engine: string;
  supported: boolean;
  reason?: string;
  hydrateMs?: number;
  single?: { rounds: number; medianMs: number; p95Ms: number };
  batch?: { rounds: number; size: number; medianMs: number; p95Ms: number };
  errors: string[];
  /** The live engine's: the worker's memory (kyber.server()) after hydrating, and after the timed rounds. */
  memoryBytes?: number | null;
  memoryAfterHydrateBytes?: number | null;
  stats?: Stats;
  check?: { verdict: Verdict; numeric?: "same value" | "within 1e-9"; diff?: Record<string, unknown> };
  /** WAL the timed rounds' writes made, per write: pg_current_wal_lsn() before and after them. */
  walBytesPerWrite?: number;
  /**
   * A live engine's: kyber.server()'s counters over the timed rounds, and the worker's time per write,
   * (run_ms + probe_ms) over the writes, for the 1-write rounds and the batch rounds apart.
   */
  worker?: {
    singleMsPerWrite: number;
    batchMsPerWrite: number;
    single: Record<string, number>;
    batch: Record<string, number>;
    total: Record<string, number>;
  };
}

async function bench(): Promise<void> {
  const rows = intFlag("--rows", 1_000_000);
  const rooms = intFlag("--rooms", 1000);
  const rounds = intFlag("--rounds", 300);
  const batchRounds = intFlag("--batch-rounds", 30);
  const batchSize = intFlag("--batch", 100);
  const out = flag("--out", "agg-bench.json");
  const asked = askedEngines();
  // Probation off, so the timings are the path's own rather than its checks'.
  const c = await openConns(asked.some(isLive) ? { probation: 0 } : undefined);
  const started = Date.now();
  try {
    const engines = makeEngines(c, asked);
    const cap = rows + 2 + rounds + batchRounds * batchSize;
    let t0 = process.hrtime.bigint();
    const base = await loadBase(c, rows, rooms, cap);
    console.log(`loaded m_base: ${rows} rows in ${ms(since(t0))} ms`);
    // What the join workloads join m to: its users, 100 to a team, and its rooms.
    await c.writer.query("drop table if exists u, r");
    await c.writer.query("create table u (id int primary key, name text not null, team int not null)");
    await c.writer.query("create table r (id int primary key, title text not null)");
    await c.writer.query(`insert into u select g, 'user ' || g, 1 + g % ${USERS / 100} from generate_series(1, ${USERS}) g`);
    await c.writer.query(`insert into r select g, 'room ' || g from generate_series(1, ${rooms}) g`);
    await c.writer.query("create index on u (team)");
    if (IDENTITY === "full") for (const t of ["u", "r"]) await c.writer.query(`alter table ${t} replica identity full`);
    await c.writer.query("analyze u");
    await c.writer.query("analyze r");
    const results: BenchResult[] = [];
    for (const w of selected(BENCH_WORKLOADS)) {
      for (const engine of engines) {
        const res: BenchResult = { workload: w.name, engine: engine.name, supported: true, errors: [] };
        results.push(res);
        t0 = process.hrtime.bigint();
        await c.writer.query("drop table if exists m");
        await c.writer.query("create table m (id bigint primary key, room int not null, usr int not null, amount bigint not null, price numeric(12,2) not null, score float8 not null, ok bool not null)");
        if (IDENTITY === "full") await c.writer.query("alter table m replica identity full");
        await c.writer.query("insert into m select * from m_base");
        await c.writer.query("create index on m (room)");
        await c.writer.query("create index on m (usr)");
        await c.writer.query("analyze m");
        const loadMs = since(t0);
        const d: BenchData = { live: base.live.clone(), room: base.room.slice(), nextId: base.nextId };
        let inTarget: IdSet | undefined;
        if (w.target !== undefined) {
          inTarget = new IdSet(cap);
          for (let i = 0; i < d.live.n; i++) {
            const id = d.live.ids[i]!;
            if (d.room[id] === w.target) inTarget.add(id);
          }
        }
        const writer = new BenchWriter(new Rng(`bench/${w.name}`), d, rooms, w.target, inTarget);
        await benchOne(c, w, engine, writer, res, rounds, batchRounds, batchSize);
        console.log(
          `${w.name.padEnd(12)} ${engine.name.padEnd(14)} load ${ms(loadMs)} ms, ` +
            (res.supported
              ? `hydrate ${ms(res.hydrateMs ?? NaN)} ms, 1-write ${ms(res.single?.medianMs ?? NaN)}/${ms(res.single?.p95Ms ?? NaN)} ms, ${batchSize}-write ${ms(res.batch?.medianMs ?? NaN)}/${ms(res.batch?.p95Ms ?? NaN)} ms, memory ${res.memoryBytes ?? "-"}, WAL/write ${res.walBytesPerWrite?.toFixed(0) ?? "-"}${res.worker ? `, worker ms/write ${ms(res.worker.singleMsPerWrite)}|${ms(res.worker.batchMsPerWrite)}, ${counts(res.worker.total)}` : ""}, check ${res.check?.verdict ?? "-"}${res.errors.length ? `, errors ${res.errors.length}` : ""}`
              : `declined: ${res.reason}`),
        );
      }
    }
    const md = table(
      ["workload", "engine", "supported", "hydrate ms", "1-write median ms", "1-write p95 ms", `${batchSize}-write median ms`, `${batchSize}-write p95 ms`, "worker memory bytes", "WAL bytes/write", `worker ms/write (1-write, ${batchSize}-write)`, "reruns/deltas/maintained/folds/probes", "final check"],
      results.map((r) =>
        r.supported
          ? [
              r.workload,
              r.engine,
              "yes",
              ms(r.hydrateMs ?? NaN),
              ms(r.single?.medianMs ?? NaN),
              ms(r.single?.p95Ms ?? NaN),
              ms(r.batch?.medianMs ?? NaN),
              ms(r.batch?.p95Ms ?? NaN),
              r.memoryBytes ?? "-",
              r.walBytesPerWrite?.toFixed(0) ?? "-",
              r.worker ? `${ms(r.worker.singleMsPerWrite)}, ${ms(r.worker.batchMsPerWrite)}` : "-",
              r.worker ? counts(r.worker.total) : "-",
              (r.check ? r.check.verdict + (r.check.numeric ? ` (${r.check.numeric})` : "") : "-") + (r.errors.length ? `; ${r.errors.length} errors` : ""),
            ]
          : [r.workload, r.engine, `no: ${r.reason}`, "-", "-", "-", "-", "-", "-", "-", "-", "-", "-"],
      ),
    );
    console.log(`\n${md}\n`);
    for (const r of results) {
      if (r.check && r.check.verdict !== "ok") console.log(`final check ${r.workload}/${r.engine}: ${r.check.verdict}${r.check.numeric ? ` (${r.check.numeric})` : ""} ${JSON.stringify(r.check.diff)}`);
      for (const e of r.errors.slice(0, 2)) console.log(`error ${r.workload}/${r.engine}: ${e}`);
    }
    if (engines.some((e) => isLive(e.name))) console.log("the live engine ran with kyber.delta_probation = 0 (no probation checks), kyber.delta_check_seconds = 1, kyber.rerun_max_share = 100");
    fs.writeFileSync(out, JSON.stringify({ command: "bench", rows, rooms, rounds, batchRounds, batchSize, identity: IDENTITY, settings: c.settings, engines: engines.map((e) => e.name), seconds: (Date.now() - started) / 1000, results }, null, 2));
    console.log(`\nwrote ${out}`);
  } finally {
    await closeConns(c);
  }
}

async function benchOne(c: Conns, w: BenchWorkload, engine: Engine, writer: BenchWriter, res: BenchResult, rounds: number, batchRounds: number, batchSize: number): Promise<void> {
  const id = 1;
  let t0 = process.hrtime.bigint();
  let reg: Registered;
  try {
    reg = await engine.register(id, w.sql, w.params);
  } catch (e) {
    res.supported = false;
    res.reason = `register failed: ${(e as Error).message}`;
    return;
  }
  res.hydrateMs = since(t0);
  if (!reg.supported) {
    res.supported = false;
    res.reason = reg.reason ?? "(no reason given)";
    return;
  }
  const memory = async (): Promise<number | null> => (engine.stats ? (await engine.stats(id)).memory : null);
  res.memoryAfterHydrateBytes = await memory();
  let last = reg.rows;

  /** The sync's time: for the live engine, from the write's commit returning to the live result reflecting it. */
  const timedSync = async (): Promise<number> => {
    const t = process.hrtime.bigint();
    try {
      last = await engine.sync(id);
    } catch (e) {
      res.errors.push(`sync: ${(e as Error).message}`);
      try {
        await engine.unregister(id);
      } catch {}
      last = (await engine.register(id, w.sql, w.params)).rows;
    }
    return since(t);
  };

  const live = isLive(engine.name);
  const [lsn0] = await c.writer.query<{ l: string }>("select pg_current_wal_lsn()::text as l");
  const s0 = live ? await serverStats(c.writer) : undefined;
  const single: number[] = [];
  for (let r = 0; r < rounds; r++) {
    await c.writer.query(writer.next());
    single.push(await timedSync());
  }
  res.single = { rounds, medianMs: median(single), p95Ms: p95(single) };
  const s1 = live ? await serverStats(c.writer) : undefined;

  const batch: number[] = [];
  for (let r = 0; r < batchRounds; r++) {
    const stmts = Array.from({ length: batchSize }, () => writer.next());
    await c.writer.transaction(async (tx) => {
      for (const s of stmts) await tx.query(s);
    });
    batch.push(await timedSync());
  }
  res.batch = { rounds: batchRounds, size: batchSize, medianMs: median(batch), p95Ms: p95(batch) };
  const [wal] = await c.writer.query<{ b: string }>("select pg_wal_lsn_diff(pg_current_wal_lsn(), $1::pg_lsn)::text as b", [lsn0!.l]);
  const writes = rounds + batchRounds * batchSize;
  res.walBytesPerWrite = Number(wal!.b) / writes;
  if (s0 && s1) {
    const s2 = await serverStats(c.writer);
    const single = counterDelta(s0, s1);
    const batch = counterDelta(s1, s2);
    res.worker = {
      singleMsPerWrite: (single.run_ms + single.probe_ms) / Math.max(1, rounds),
      batchMsPerWrite: (batch.run_ms + batch.probe_ms) / Math.max(1, batchRounds * batchSize),
      single,
      batch,
      total: counterDelta(s0, s2),
    };
  }

  res.memoryBytes = await memory();
  if (engine.stats) res.stats = await engine.stats(id);
  const expected = await rawRows(c.truth, w.sql, w.params);
  const verdict = await judge(c, w, w.params, expected, last);
  res.check = { verdict };
  if (verdict !== "ok") {
    res.check.diff = diffRows(w.ordered, expected, last);
    const note = numericNote(expected, last);
    if (note) res.check.numeric = note;
  }
  try {
    await engine.unregister(id);
  } catch {}
}

// ---------------------------------------------------------------------------------------------------------

if (command === "fuzz") await fuzz();
else if (command === "bench") await bench();
else {
  console.error("usage: node kybersql/bench/agg-bench.ts fuzz|bench --url <postgres url> [--engines run,live] [--workloads a,b] [--rounds N] [--seeds N] [--rows N] [--rooms N] [--batch-rounds N] [--batch N] [--identity default|full] [--out file]");
  process.exit(2);
}
