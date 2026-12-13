// Correctness and cost harness for engines that keep an aggregate query's result up to date incrementally.
//
//   node kybersql/bench/agg-bench.ts fuzz  --url postgres://postgres@127.0.0.1:55781/postgres --engines zset,run --rounds 300 --seeds 5
//   node kybersql/bench/agg-bench.ts bench --url postgres://postgres@127.0.0.1:55781/postgres --engines zset,run --rows 1000000
//
// Engines: `zset` (kyber.ivm_sql_*), `moving`, `probe`, `remember` (kyber.agg_* with that mode), and `run`,
// which keeps nothing and executes the query afresh on every register and sync. An engine whose functions
// are missing from the server is skipped with a line saying so. Each engine keeps its views in the memory of
// the session that registered them, so every engine call goes through one dedicated connection, and the
// writes go through another; a sync is called only after the writes it should see have committed.
//
// Ground truth is the query itself, run after the writes on a connection of its own, its rows read with
// postgres.js's `.raw()`: postgres.js asks for every result column in text format, so `.raw()` hands back the
// bytes each type's output function printed, unparsed, in the order the server sent the rows. That is the
// same text an engine's JSON carries (they use OutputFunctionCall), so `2.0` and `2.00`, `t` and `true`, and
// every digit of a float compare exactly, and nothing wraps or reorders the query. Every connection pins
// extra_float_digits to 1 (kybersql does, and the server's default is 1), so a float prints its shortest
// exact form on all of them. `selfTest` checks this at startup. The ground-truth connection runs with
// parallel query off, so a float sum over a big table is the same sum on every read; the `run` engine keeps
// Postgres's defaults, since its time is what a real rerun costs, so on a table big enough for a parallel
// plan its float sums can differ from ground truth in the last digits (the bench marks that "within 1e-9").
//
// Options: --engines a,b  --workloads a,b  --rounds N  --seeds N (fuzz)  --rows N  --rooms N
//          --batch-rounds N  --batch N (bench)  --out <file>
import fs from "node:fs";
import postgres, { Postgres } from "../src/index.ts";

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
const DB_NAME = "kyber_agg_bench";
const ALL_ENGINES = ["zset", "moving", "probe", "remember", "run"] as const;
type EngineName = (typeof ALL_ENGINES)[number];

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

/** A text[] literal for a parameter: every element quoted, so nothing in one is read as syntax. */
function textArray(xs: readonly string[]): string {
  return `{${xs.map((x) => `"${x.replace(/\\/g, "\\\\").replace(/"/g, '\\"')}"`).join(",")}}`;
}

interface Registered {
  supported: boolean;
  reason?: string;
  rows: Rows;
}
interface Synced {
  overrun: boolean;
  rows: Rows;
}
interface Stats {
  bytes: number;
  groups?: number;
  maintained?: number;
  group_probes?: number;
  runs?: number;
}
interface Engine {
  name: EngineName;
  register(id: number, sql: string, params: readonly string[]): Promise<Registered>;
  sync(id: number): Promise<Synced>;
  unregister(id: number): Promise<void>;
  stats?(id: number): Promise<Stats>;
  /** Bytes the engine's views hold in its session, where it has no stats of its own; undefined where it keeps nothing. */
  memory?(): Promise<number>;
}

/** The rows of an engine's JSON, every cell a string or null. */
function cells(rows: unknown): Rows {
  if (!Array.isArray(rows)) return [];
  return rows.map((r) => (r as unknown[]).map((c) => (c === null || c === undefined ? null : typeof c === "string" ? c : JSON.stringify(c))));
}

function parseRegistered(s: string): Registered {
  const j = JSON.parse(s) as { supported?: boolean; reason?: string; rows?: unknown };
  const out: Registered = { supported: j.supported === true, rows: cells(j.rows) };
  if (j.reason !== undefined) out.reason = j.reason;
  else if (!out.supported) out.reason = "(no reason given)";
  return out;
}

function parseSynced(s: string): Synced {
  const j = JSON.parse(s) as { overrun?: boolean; rows?: unknown };
  return { overrun: j.overrun === true, rows: cells(j.rows) };
}

/**
 * The bytes under the engine session's topmost memory context named `top`, the context's own included.
 * Postgres 18's pg_backend_memory_contexts gives each context `path`, the ids of its ancestors from
 * TopMemoryContext down to itself (`path[level]` is its own id), ids that hold for one query: so a context
 * is in the subtree of the one with id X at level L when its `path[L] = X`. The registry's hash table makes
 * a child context of the same name, so the topmost of them (the least level) is the one summed.
 */
async function contextBytes(conn: Postgres, top: string): Promise<number> {
  const [r] = await conn.query<{ bytes: string | null }>(
    `with c as materialized (select level, path, total_bytes from pg_backend_memory_contexts),
          t as (select level, path[level] as id from pg_backend_memory_contexts where name = $1 order by level limit 1)
     select sum(c.total_bytes)::text as bytes from c, t where c.path[t.level] = t.id`,
    [top],
  );
  return r?.bytes ? Number(r.bytes) : 0;
}

function zsetEngine(conn: Postgres): Engine {
  return {
    name: "zset",
    async register(id, sql, params) {
      const [r] = await conn.query<{ s: string }>("select kyber.ivm_sql_register($1::bigint, $2::text, $3::text[]) as s", [String(id), sql, params.length ? textArray(params) : null]);
      return parseRegistered(r!.s);
    },
    async sync(id) {
      const [r] = await conn.query<{ s: string }>("select kyber.ivm_sql_sync($1::bigint) as s", [String(id)]);
      return parseSynced(r!.s);
    },
    async unregister(id) {
      await conn.query("select kyber.ivm_sql_unregister($1::bigint)", [String(id)]);
    },
    memory: () => contextBytes(conn, "kyber ivm_sql views"),
  };
}

function aggEngine(conn: Postgres, mode: "moving" | "probe" | "remember"): Engine {
  return {
    name: mode,
    async register(id, sql, params) {
      const [r] = await conn.query<{ s: string }>("select kyber.agg_register($1::bigint, $2::text, $3::text[], $4::text) as s", [String(id), sql, params.length ? textArray(params) : null, mode]);
      return parseRegistered(r!.s);
    },
    async sync(id) {
      const [r] = await conn.query<{ s: string }>("select kyber.agg_sync($1::bigint) as s", [String(id)]);
      return parseSynced(r!.s);
    },
    async unregister(id) {
      await conn.query("select kyber.agg_unregister($1::bigint)", [String(id)]);
    },
    async stats(id) {
      const [r] = await conn.query<{ s: string }>("select kyber.agg_stats($1::bigint) as s", [String(id)]);
      return JSON.parse(r!.s) as Stats;
    },
  };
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
      return { overrun: false, rows: await rawRows(sql, v.text, v.params, true) };
    },
    async unregister(id) {
      views.delete(id);
    },
  };
}

interface Conns {
  admin: Postgres;
  /** The engines' session: every register, sync, unregister and stats call. */
  engine: Postgres;
  writer: Postgres;
  /** Ground truth, read raw. */
  truth: RawSql;
  /** The run engine's own session, read raw. */
  runner: RawSql;
}

async function hasFunction(conn: Postgres, name: string): Promise<boolean> {
  const r = await conn.query("select 1 from pg_proc p join pg_namespace n on n.oid = p.pronamespace where n.nspname = 'kyber' and p.proname = $1", [name]);
  return r.length > 0;
}

/** The engines asked for that this server has, each skipped one named with why. */
async function pickEngines(c: Conns, asked: readonly string[]): Promise<{ engines: Engine[]; skipped: { name: string; why: string }[] }> {
  const engines: Engine[] = [];
  const skipped: { name: string; why: string }[] = [];
  const haveZset = await hasFunction(c.engine, "ivm_sql_register");
  const haveAgg = await hasFunction(c.engine, "agg_register");
  for (const name of asked) {
    if (!(ALL_ENGINES as readonly string[]).includes(name)) throw new Error(`unknown engine "${name}": one of ${ALL_ENGINES.join(", ")}`);
    if (name === "run") engines.push(runEngine(c.runner));
    else if (name === "zset") {
      if (haveZset) engines.push(zsetEngine(c.engine));
      else skipped.push({ name, why: "kyber.ivm_sql_register is not in this build" });
    } else {
      if (haveAgg) engines.push(aggEngine(c.engine, name as "moving" | "probe" | "remember"));
      else skipped.push({ name, why: "kyber.agg_register is not in this build" });
    }
  }
  for (const s of skipped) console.log(`skipping engine ${s.name}: ${s.why}`);
  return { engines, skipped };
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

async function openConns(): Promise<Conns> {
  if (!BASE_URL) throw new Error("--url is required (a server with kyber installed)");
  const admin = new Postgres(BASE_URL, { max: 1 });
  await recreateDatabase(admin);
  const url = dbUrl(BASE_URL, DB_NAME);
  const c: Conns = {
    admin,
    engine: new Postgres(url, { max: 1 }),
    writer: new Postgres(url, { max: 1 }),
    // Serial, so a float's sum is the heap order's on every read rather than whichever order parallel workers finish in.
    truth: postgres(url, { max: 1, onnotice: () => {}, connection: { max_parallel_workers_per_gather: "0" } }),
    runner: postgres(url, { max: 1, onnotice: () => {} }),
  };
  await c.writer.query("create extension kyber");
  await c.engine.query("select kyber.core_enable(true)");
  await selfTest(c);
  return c;
}

async function closeConns(c: Conns): Promise<void> {
  await c.engine.end();
  await c.writer.end();
  await c.truth.end();
  await c.runner.end();
  await dropDatabase(c.admin);
  await c.admin.end();
}

/** Ground truth must be the output functions' text: numeric scale kept, bool as `t`, a float's every digit. */
async function selfTest(c: Conns): Promise<void> {
  const q = "select 2.0::numeric, 2.00::numeric, 0.1::float8, 0.1::float8 + 0.2::float8, 1e16::float8, -0.0::float8, 1e-10::float8, true, null::int, 9007199254740993::bigint, sum(x) from (values (1.5), (2.50)) v(x)";
  const want: Rows = [["2.0", "2.00", "0.1", "0.30000000000000004", "1e+16", "-0", "1e-10", "t", null, "9007199254740993", "4.00"]];
  for (const [label, rows] of [["truth", await rawRows(c.truth, q, [])], ["run", await rawRows(c.runner, q, [], true)]] as const) {
    if (JSON.stringify(rows) !== JSON.stringify(want)) throw new Error(`ground-truth self-test failed on ${label}: ${JSON.stringify(rows)} != ${JSON.stringify(want)}`);
  }
  // And the same values through the zset engine's own printing, when it is there: its text must be comparable.
  if (await hasFunction(c.engine, "ivm_sql_register")) {
    await c.writer.query("create table agg_selftest (id int primary key, n numeric, f float8)");
    await c.writer.query("insert into agg_selftest values (1, 1.5, 0.1), (2, 2.50, 0.2)");
    const text = "select sum(n) as n, sum(f) as f, count(*) as c from agg_selftest";
    const z = zsetEngine(c.engine);
    const reg = await z.register(-1, text, []);
    const truth = await rawRows(c.truth, text, []);
    if (reg.supported && JSON.stringify(reg.rows) !== JSON.stringify(truth)) throw new Error(`zset and ground truth print differently: ${JSON.stringify(reg.rows)} vs ${JSON.stringify(truth)}`);
    await z.unregister(-1);
    await c.writer.query("drop table agg_selftest");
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
  overruns: number;
  content: number;
  order: number;
  /** How many of the content and order mismatches were in what a (re-)registration hydrated, rather than a sync. */
  atRegister: number;
  ties: number;
  errors: { seed: number; round: number; message: string; writes: string[] }[];
  mismatches: Mismatch[];
}

async function fuzz(): Promise<void> {
  const rounds = intFlag("--rounds", 300);
  const seeds = intFlag("--seeds", 5);
  const out = flag("--out", "agg-fuzz.json");
  const c = await openConns();
  const started = Date.now();
  try {
    const { engines, skipped } = await pickEngines(c, flag("--engines", ALL_ENGINES.join(",")).split(",").map((s) => s.trim()).filter(Boolean));
    const results: FuzzResult[] = [];
    for (const w of selected(FUZZ_WORKLOADS)) {
      for (const engine of engines) {
        const res: FuzzResult = { workload: w.name, engine: engine.name, supported: true, rounds: 0, overruns: 0, content: 0, order: 0, atRegister: 0, ties: 0, errors: [], mismatches: [] };
        results.push(res);
        for (let seed = 1; seed <= seeds; seed++) await fuzzOne(c, w, engine, seed, rounds, res);
        const line = res.supported
          ? `rounds ${res.rounds}, overruns ${res.overruns}, content ${res.content}, order ${res.order}, ties ${res.ties}, errors ${res.errors.length}`
          : `declined: ${res.reason}`;
        console.log(`${w.name.padEnd(20)} ${engine.name.padEnd(8)} ${line}`);
      }
    }
    const md = table(
      ["workload", "engine", "supported", "rounds", "overruns", "content mismatches", "order-only mismatches", "of them at register", "tie-valid", "errors"],
      results.map((r) => [r.workload, r.engine, r.supported ? "yes" : `no: ${r.reason}`, r.rounds, r.overruns, r.content, r.order, r.atRegister, r.ties, r.errors.length]),
    );
    console.log(`\n${md}\n`);
    for (const r of results) {
      for (const m of r.mismatches.slice(0, 2)) console.log(`mismatch ${r.workload}/${r.engine} seed ${m.seed} round ${m.round} (${m.phase}, ${m.kind}${m.numeric ? `, numbers: ${m.numeric}` : ""})\n  writes: ${m.writes.join("; ")}\n  ${JSON.stringify(m.diff)}`);
      for (const e of r.errors.slice(0, 2)) console.log(`error ${r.workload}/${r.engine} seed ${e.seed} round ${e.round}: ${e.message}\n  writes: ${e.writes.join("; ")}`);
    }
    fs.writeFileSync(out, JSON.stringify({ command: "fuzz", rounds, seeds, engines: engines.map((e) => e.name), skipped, seconds: (Date.now() - started) / 1000, results }, null, 2));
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

  if (!(await register(0, ["(initial load)"]))) return;
  try {
    for (let round = 1; round <= rounds; round++) {
      const txns = writer.round();
      const writes = describe(txns);
      await apply(c.writer, txns);
      res.rounds++;
      let synced: Synced;
      try {
        synced = await engine.sync(id);
      } catch (e) {
        res.errors.push({ seed, round, message: `sync: ${(e as Error).message}`, writes });
        if (!(await register(round, writes))) return;
        await refresh();
        continue;
      }
      if (synced.overrun) {
        res.overruns++;
        if (!(await register(round, writes))) return;
      } else if (!(await check(round, "sync", writes, synced.rows))) {
        // Count it and go on from a fresh view.
        if (!(await register(round, writes))) return;
      }
      await refresh();
    }
  } finally {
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
  overruns: number;
  errors: string[];
  memoryBytes?: number | null;
  memoryAfterHydrateBytes?: number | null;
  stats?: Stats;
  check?: { verdict: Verdict; numeric?: "same value" | "within 1e-9"; diff?: Record<string, unknown> };
}

async function bench(): Promise<void> {
  const rows = intFlag("--rows", 1_000_000);
  const rooms = intFlag("--rooms", 1000);
  const rounds = intFlag("--rounds", 300);
  const batchRounds = intFlag("--batch-rounds", 30);
  const batchSize = intFlag("--batch", 100);
  const out = flag("--out", "agg-bench.json");
  const c = await openConns();
  const started = Date.now();
  try {
    const { engines, skipped } = await pickEngines(c, flag("--engines", ALL_ENGINES.join(",")).split(",").map((s) => s.trim()).filter(Boolean));
    const cap = rows + 2 + rounds + batchRounds * batchSize;
    let t0 = process.hrtime.bigint();
    const base = await loadBase(c, rows, rooms, cap);
    console.log(`loaded m_base: ${rows} rows in ${ms(since(t0))} ms`);
    const results: BenchResult[] = [];
    for (const w of selected(BENCH_WORKLOADS)) {
      for (const engine of engines) {
        const res: BenchResult = { workload: w.name, engine: engine.name, supported: true, overruns: 0, errors: [] };
        results.push(res);
        t0 = process.hrtime.bigint();
        await c.writer.query("drop table if exists m");
        await c.writer.query("create table m (id bigint primary key, room int not null, usr int not null, amount bigint not null, price numeric(12,2) not null, score float8 not null, ok bool not null)");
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
          `${w.name.padEnd(12)} ${engine.name.padEnd(8)} load ${ms(loadMs)} ms, ` +
            (res.supported
              ? `hydrate ${ms(res.hydrateMs ?? NaN)} ms, 1-write ${ms(res.single?.medianMs ?? NaN)}/${ms(res.single?.p95Ms ?? NaN)} ms, ${batchSize}-write ${ms(res.batch?.medianMs ?? NaN)}/${ms(res.batch?.p95Ms ?? NaN)} ms, overruns ${res.overruns}, memory ${res.memoryBytes ?? "-"}, check ${res.check?.verdict ?? "-"}${res.errors.length ? `, errors ${res.errors.length}` : ""}`
              : `declined: ${res.reason}`),
        );
      }
    }
    const md = table(
      ["workload", "engine", "supported", "hydrate ms", "1-write median ms", "1-write p95 ms", `${batchSize}-write median ms`, `${batchSize}-write p95 ms`, "overruns", "memory bytes", "final check"],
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
              r.overruns,
              r.memoryBytes ?? "-",
              (r.check ? r.check.verdict + (r.check.numeric ? ` (${r.check.numeric})` : "") : "-") + (r.errors.length ? `; ${r.errors.length} errors` : ""),
            ]
          : [r.workload, r.engine, `no: ${r.reason}`, "-", "-", "-", "-", "-", "-", "-", "-"],
      ),
    );
    console.log(`\n${md}\n`);
    for (const r of results) {
      if (r.check && r.check.verdict !== "ok") console.log(`final check ${r.workload}/${r.engine}: ${r.check.verdict}${r.check.numeric ? ` (${r.check.numeric})` : ""} ${JSON.stringify(r.check.diff)}`);
      for (const e of r.errors.slice(0, 2)) console.log(`error ${r.workload}/${r.engine}: ${e}`);
    }
    fs.writeFileSync(out, JSON.stringify({ command: "bench", rows, rooms, rounds, batchRounds, batchSize, engines: engines.map((e) => e.name), skipped, seconds: (Date.now() - started) / 1000, results }, null, 2));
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
  const memory = async (): Promise<number | null> => {
    if (engine.stats) return (await engine.stats(id)).bytes;
    if (engine.memory) return engine.memory();
    return null;
  };
  res.memoryAfterHydrateBytes = await memory();
  let last = reg.rows;

  /** The sync's time, with an overrun's unregister and register counted in it. */
  const timedSync = async (): Promise<number> => {
    const t = process.hrtime.bigint();
    try {
      const s = await engine.sync(id);
      if (s.overrun) {
        res.overruns++;
        await engine.unregister(id);
        const r = await engine.register(id, w.sql, w.params);
        last = r.rows;
      } else last = s.rows;
    } catch (e) {
      res.errors.push(`sync: ${(e as Error).message}`);
      try {
        await engine.unregister(id);
      } catch {}
      last = (await engine.register(id, w.sql, w.params)).rows;
    }
    return since(t);
  };

  const single: number[] = [];
  for (let r = 0; r < rounds; r++) {
    await c.writer.query(writer.next());
    single.push(await timedSync());
  }
  res.single = { rounds, medianMs: median(single), p95Ms: p95(single) };

  const batch: number[] = [];
  for (let r = 0; r < batchRounds; r++) {
    const stmts = Array.from({ length: batchSize }, () => writer.next());
    await c.writer.transaction(async (tx) => {
      for (const s of stmts) await tx.query(s);
    });
    batch.push(await timedSync());
  }
  res.batch = { rounds: batchRounds, size: batchSize, medianMs: median(batch), p95Ms: p95(batch) };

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
  console.error("usage: node kybersql/bench/agg-bench.ts fuzz|bench --url <postgres url> [--engines zset,run] [--workloads a,b] [--rounds N] [--seeds N] [--rows N] [--rooms N] [--batch-rounds N] [--batch N] [--out file]");
  process.exit(2);
}
