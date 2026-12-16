import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import { existsSync, readFileSync } from "node:fs";
import net from "node:net";
import { test, type TestContext, type TestOptions } from "node:test";
import { fileURLToPath } from "node:url";
import { inspect } from "node:util";
import { type LiveBatch, type LiveEvent, type LiveQuery } from "../src/index.ts";
import { faults, type SyncOptions } from "../src/live.ts";
import { Postgres } from "./reference/index.ts";

/** Why the live tests skip on the test database: unless kyber is created in it. */
export async function liveSkip(url: string | undefined): Promise<string | false> {
  if (!url) return "KYBER_TEST_PG names no test database";
  const sql = new Postgres(url, { max: 1 });
  try {
    const installed = (await sql.query("select 1 from pg_extension where extname = 'kyber'")).length > 0;
    return installed ? false : "kyber is not created in the test database (CREATE EXTENSION kyber)";
  } finally {
    await sql.end();
  }
}

/**
 * Whether the server's kyber has probation, a test's oracle that a build for tests (-DKYBER_FAULTS) and one with assertions compile in. A release build accepts kyber.delta_probation and does nothing with it.
 */
export async function probationBuilt(admin: Postgres): Promise<boolean> {
  const [row] = (await admin.query<{ faults: string | null; asserts: string }>("select current_setting('kyber.delta_faults', true) as faults, current_setting('debug_assertions') as asserts")) as [{ faults: string | null; asserts: string }];
  return row.faults !== null || row.asserts === "on";
}

/**
 * Whether the worker reads commits from Postgres's commit ring (Gear 2: a Postgres patched with patches/postgres-18-kyber-core.patch), where every old
 * row is whole, a query hears a commit by what its last run locked and the keys its held rows hold, and no check runs between changes.
 */
export async function onRing(sql: Postgres): Promise<boolean> {
  const [{ core, mode }] = (await sql.query<{ core: string; mode: string | null }>("select kyber.core_info() as core, current_setting('kyber.core_mode', true) as mode")) as [{ core: string; mode: string | null }];
  return JSON.parse(core).core_hooks === true && mode !== "logical";
}

/**
 * On a server with the commit ring, has a database's worker decode the WAL instead, as `kyber.core_mode = logical` does, for a test of what only logical decoding has: a slot, a stream, a read set's terms. Before the database's first live query. `sql` is connected to a database with the extension.
 */
export async function decodeLogically(sql: Postgres, admin: Postgres, name: string): Promise<void> {
  const [{ core }] = (await sql.query<{ core: string }>("select kyber.core_info() as core")) as [{ core: string }];
  if (JSON.parse(core).core_hooks === true) await admin.query(`alter database ${name} set kyber.core_mode = 'logical'`);
}

/**
 * Drops a test's database. Its worker's active slot keeps DROP DATABASE out even WITH (FORCE): preloaded, a hook stops the
 * worker first; without the preload there is no hook, and closing the database to connections is what ends it.
 */
export async function dropWithWorker(admin: Postgres, name: string): Promise<void> {
  const [{ server }] = (await admin.query<{ server: string }>("select kyber.server() as server")) as [{ server: string }];
  const exists = (await admin.query(`select 1 from pg_database where datname = '${name}'`)).length > 0;
  if (exists && !JSON.parse(server).preloaded) {
    await admin.query(`alter database ${name} allow_connections false`);
    // A worker may not have its slot yet, and its slot outlasts it by a moment: only the statement can say the slot has gone.
    for (let t = 0; t < 600; t++) {
      try {
        await admin.query(`drop database ${name} with (force)`);
        return;
      } catch (e) {
        if ((e as { code?: string }).code !== "55006") throw e;
        await sleep(50);
      }
    }
  }
  await admin.query(`drop database if exists ${name} with (force)`);
}

/**
 * Ends a database's worker, so that the next one takes the database's settings as they are now (`ALTER DATABASE … SET`). A
 * client that waits starts the next at once, so one may be starting as this begins: it read the settings as it connected,
 * and pg_stat_activity names its database only once it has. So every worker started before this call is ended, one still
 * starting once it names its database, and this returns when none is left, its slot held by none, three looks in a row.
 */
export async function restartWorker(admin: Postgres, db: string): Promise<void> {
  const [{ since }] = (await admin.query<{ since: string }>("select clock_timestamp()::text as since")) as [{ since: string }];
  for (let i = 0, clear = 0; clear < 3; i++) {
    if (i === 400) throw new Error(`${db}'s workers from before ${since} did not end`);
    await admin.query("select pg_terminate_backend(pid) from pg_stat_activity where backend_type = 'kyber worker' and datname = $1 and backend_start < $2::timestamptz", [db, since]);
    const left = await admin.query(
      `select 1 from pg_stat_activity where backend_type = 'kyber worker' and (datname = $1 or datname is null) and backend_start < $2::timestamptz
       union all select 1 from pg_replication_slots s join pg_stat_activity a on a.pid = s.active_pid where s.database = $1 and a.backend_start < $2::timestamptz`,
      [db, since],
    );
    clear = left.length === 0 ? clear + 1 : 0;
    await sleep(50);
  }
}

/** A throwaway cluster of a test's own, of the test server's Postgres, its kyber installed and preloaded, for what a shared server's other tests must not meet. */
export interface OwnServer {
  url: string;
  /** The file its server log goes to. */
  log: string;
  /** Restarts it with these settings, until the next restart. */
  restart(settings?: Record<string, string>): void;
  /** Stops it as a process crash would, keeping only what it had written to its files, runs `down` while it is stopped, and starts it again with these settings. */
  crash(settings?: Record<string, string>, down?: () => void): void;
  /** The records pg_waldump reads in its WAL files from this position on, while it is stopped. */
  waldump(start: string): string;
  /** Runs a script through its psql, stopping at the first error, and returns what it printed. */
  psql(script: string): string;
  stop(): void;
}

/** Why a test cannot have a server of its own: unless the test server's Postgres can be run from here. */
export async function ownServerSkip(url: string | undefined): Promise<string | false> {
  const skip = await liveSkip(url);
  if (skip) return skip;
  const bin = await bindir(url!);
  return existsSync(`${bin}/initdb`) ? false : `the test server's Postgres is not on this machine (${bin})`;
}

export async function bindir(url: string): Promise<string> {
  const sql = new Postgres(url, { max: 1 });
  try {
    return (await sql.query<{ setting: string }>("select setting from pg_config where name = 'BINDIR'"))[0]!.setting;
  } finally {
    await sql.end();
  }
}

/** The first port from `start` nothing listens on. */
export async function freePort(start: number): Promise<number> {
  for (let port = start; port < start + 30; port++) {
    const free = await new Promise<boolean>((resolve) => {
      const s = net.createServer();
      s.once("error", () => resolve(false));
      s.listen(port, "127.0.0.1", () => s.close(() => resolve(true)));
    });
    if (free) return port;
  }
  throw new Error(`No free port from ${start}`);
}

/** Starts one on the first free port from 50 above the test server's. */
export async function ownServer(testUrl: string): Promise<OwnServer> {
  const bin = await bindir(testUrl);
  const port = await freePort(Number(new URL(testUrl).port) + 50);
  const cluster = fileURLToPath(new URL("../../scripts/cluster.sh", import.meta.url));
  const run = (...args: string[]) => execFileSync("bash", [cluster, ...args], { env: { ...process.env, KYBER_PRELOAD: "1" }, stdio: ["ignore", "pipe", "ignore"] }).toString().trim();
  run("stop", String(port));
  const url = run("start", bin, String(port));
  const dir = `/tmp/kyber-cluster-${port}`;
  const admin = new Postgres(url, { max: 1 });
  await admin.query("create extension kyber");
  await admin.end();
  const options = (settings: Record<string, string>) => `-p ${port} -k /tmp ${Object.entries(settings).map(([name, value]) => `-c ${name}=${value}`).join(" ")}`;
  const pgCtl = (...args: string[]) => execFileSync(`${bin}/pg_ctl`, ["-D", dir, ...args], { env: { ...process.env, LANG: "en_US.UTF-8" }, stdio: "ignore" });
  return {
    url,
    log: `${dir}.log`,
    restart(settings = {}) {
      pgCtl("-o", options(settings), "-l", `${dir}.log`, "-w", "restart");
    },
    crash(settings = {}, down = () => {}) {
      pgCtl("-m", "immediate", "-w", "stop");
      down();
      pgCtl("-o", options(settings), "-l", `${dir}.log`, "-w", "start");
    },
    // pg_waldump exits nonzero where the valid WAL ends, which is where it is meant to stop.
    waldump: (start) => spawnSync(`${bin}/pg_waldump`, ["-p", `${dir}/pg_wal`, "-s", start], { encoding: "utf8" }).stdout,
    psql: (script) => execFileSync(`${bin}/psql`, ["-X", "-q", "-At", "-v", "ON_ERROR_STOP=1", url], { input: script, stdio: ["pipe", "pipe", "pipe"] }).toString(),
    stop: () => void run("stop", String(port)),
  };
}

/** Reads a live query's batches in the background, for a test to await one at a time. */
export class Reader<T> {
  readonly batches: LiveBatch<T>[] = [];
  #taken = 0;
  #wake: (() => void) | undefined;
  #error: unknown;
  readonly done: Promise<void>;

  /** Its first batch is the live query's first result, `initialData`, with no events; then a batch per delivery. */
  constructor(live: LiveQuery<T, boolean>) {
    this.batches.push({ events: [], value: live.initialData as T, txids: [], resynced: false });
    this.done = (async () => {
      try {
        for await (const b of live.batches()) {
          this.batches.push(b as LiveBatch<T>);
          this.#wake?.();
        }
      } catch (e) {
        this.#error = e;
        this.#wake?.();
      }
    })();
  }

  /** The next batch not yet taken, within `ms`. */
  async next(ms = 5000): Promise<LiveBatch<T>> {
    const deadline = Date.now() + ms;
    while (this.batches.length <= this.#taken) {
      if (this.#error !== undefined) throw this.#error;
      const left = deadline - Date.now();
      if (left <= 0) throw new Error(`No batch within ${ms} ms`);
      await new Promise<void>((r) => {
        this.#wake = r;
        setTimeout(r, Math.min(left, 50));
      });
    }
    return this.batches[this.#taken++]!;
  }

  /** Asserts no batch arrives within `ms`. */
  async none(ms = 300): Promise<void> {
    await new Promise((r) => setTimeout(r, ms));
    if (this.batches.length > this.#taken) throw new Error(`Unexpected batch: ${JSON.stringify(this.batches[this.#taken], replacer)}`);
  }

  /** Every batch not yet taken. */
  drain(): LiveBatch<T>[] {
    const out = this.batches.slice(this.#taken);
    this.#taken = this.batches.length;
    return out;
  }

  get error(): unknown {
    return this.#error;
  }
}

export const replacer = (_: string, v: unknown) => (typeof v === "bigint" ? `${v}n` : v);

/** Applies a list's events in order, as a consumer would. */
export function apply<R>(rows: readonly R[], events: LiveEvent<R[]>[]): R[] {
  const out = [...rows];
  for (const e of events) {
    switch (e.kind) {
      case "added":
        out.splice(e.newIndex, 0, e.row);
        break;
      case "removed":
        out.splice(e.oldIndex, 1);
        break;
      case "changed":
        out.splice(e.oldIndex, 1);
        out.splice(e.newIndex, 0, e.row);
        break;
    }
  }
  return out;
}

export const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** The first await can get its status reply before the listener wakes. Count trips only once the listener has brought a proof. */
export async function warmProofs(live: Pick<LiveQuery<unknown>, "awaitTxId">, write: () => Promise<string>, options?: SyncOptions): Promise<void> {
  let newest = 0n;
  faults.progress = (n) => void (newest = n);
  try {
    const x = await write();
    await live.awaitTxId(x, options);
    const xid = BigInt(x);
    // A nudge can precede the idle read it would wake. That read returns on its own after 5 s.
    for (const until = Date.now() + 10_000; newest < xid && Date.now() < until; ) await sleep(5);
    assert.ok(newest >= xid, `the listener's proofs reached ${newest}, expected at least ${x}`);
  } finally {
    faults.progress = undefined;
  }
}

/**
 * Where a statement's own ORDER BY starts, outside every parenthesis, or -1. One a window's OVER, an
 * aggregate's arguments, a subquery or a CTE holds orders only what is inside it. Strings, quoted
 * names, dollar-quoted bodies and comments are skipped.
 */
function orderAt(text: string): number {
  let depth = 0;
  for (let i = 0; i < text.length; i++) {
    const c = text[i]!;
    const word = i === 0 || !/[\w$]/.test(text[i - 1]!);
    if (c === "'") {
      // E'…' takes backslash escapes; every string takes '' for a quote.
      const backslashes = i > 0 && /[eE]/.test(text[i - 1]!) && (i < 2 || !/[\w$]/.test(text[i - 2]!));
      for (i++; i < text.length; i++) {
        if (backslashes && text[i] === "\\") i++;
        else if (text[i] === "'" && text[i + 1] === "'") i++;
        else if (text[i] === "'") break;
      }
    } else if (c === '"') {
      for (i++; i < text.length && !(text[i] === '"' && text[i + 1] !== '"'); i++) if (text[i] === '"') i++;
    } else if (c === "-" && text[i + 1] === "-") {
      while (i < text.length && text[i] !== "\n") i++;
    } else if (c === "/" && text[i + 1] === "*") {
      // Postgres nests block comments.
      let nested = 0;
      do {
        if (text.startsWith("/*", i)) (nested++, (i += 2));
        else if (text.startsWith("*/", i)) (nested--, (i += 2));
        else i++;
      } while (nested > 0 && i < text.length);
      i--;
    } else if (c === "$" && word) {
      const tag = /^\$(?:[A-Za-z_][\w]*)?\$/.exec(text.slice(i))?.[0];
      if (tag) {
        const end = text.indexOf(tag, i + tag.length);
        i = end < 0 ? text.length : end + tag.length - 1;
      }
    } else if (c === "(") depth++;
    else if (c === ")") depth--;
    else if (depth === 0 && word && /^order\s+by\b/i.test(text.slice(i, i + 32))) return i;
  }
  return -1;
}

/** Whether a statement orders its result. Without an ORDER BY of its own, its result is a multiset. */
export const ordered = (text: string): boolean => orderAt(text) >= 0;

/** A statement less its own ORDER BY and the LIMIT or OFFSET after it: the same rows, as a multiset. */
export function unordered(text: string): string {
  const at = orderAt(text);
  return at < 0 ? text : text.slice(0, at).trimEnd();
}

/**
 * Holds rows a live query delivered to a fresh run of its statement: in order where the statement
 * orders its result, and otherwise as a multiset, which is all SQL says of a result it does not
 * order. A run in parallel, or on another plan, returns the same rows in another order.
 */
export function sameRows(actual: unknown, fresh: unknown, text: string, message?: string): void {
  const equal = (a: unknown, b: unknown) => (message === undefined ? assert.deepEqual(a, b) : assert.deepEqual(a, b, message));
  if (ordered(text) || !Array.isArray(actual) || !Array.isArray(fresh)) return equal(actual, fresh);
  const key = (row: unknown) => inspect(row, { depth: Infinity, sorted: true, breakLength: Infinity, maxArrayLength: Infinity, maxStringLength: Infinity });
  const bag = (rows: readonly unknown[]) => rows.map((row) => [key(row), row] as const).sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)).map(([, row]) => row);
  equal(bag(actual), bag(fresh));
}

/** `sameRows` against the statement run now, with its parameters where it takes them. */
export async function sameAsRun(
  actual: unknown,
  sql: { query(text: string, params?: readonly unknown[]): Promise<unknown> },
  text: string,
  ...rest: [message?: string] | [params: readonly unknown[], message?: string]
): Promise<void> {
  const [params, message] = Array.isArray(rest[0]) ? [rest[0], rest[1]] : [undefined, rest[0] as string | undefined];
  sameRows(actual, await sql.query(text, params), text, message);
}

/**
 * How long, in milliseconds, the server's kernel has kept the process `pid` ready to run and off every CPU: Linux's run delay, the second field of
 * /proc/<pid>/schedstat, read through pg_read_file as a superuser. kyber.rerun_max_share charges a run or a probe what it took less the worker's run
 * delay meanwhile, so a test that holds a charge to what a turn took allows for it. 0 where the kernel keeps no such file.
 */
export async function runDelayMs(sql: Postgres, pid: number): Promise<number> {
  try {
    const [{ s }] = (await sql.query<{ s: string }>("select pg_read_file('/proc/' || $1::int4 || '/schedstat') as s", [pid])) as [{ s: string }];
    return Number(s.trim().split(/\s+/)[1]) / 1e6;
  } catch {
    return 0;
  }
}

/**
 * A promise a test awaits later, after awaiting something else: handled from now, since it can
 * reject first, as a reader's does when its live query ends during that other await, and node:test
 * fails the test with a rejection that had no handler yet. Awaiting it still gives its outcome.
 */
export function later<T>(p: Promise<T>): Promise<T> {
  p.catch(() => {});
  return p;
}

let faultsBuilt: Promise<boolean> | undefined;

/**
 * Whether kyber was built with -DKYBER_FAULTS, which defines settings a release build has none of: asked of the test server
 * once the library is loaded, which without the preload is only when a session asks, or else read from the library
 * KYBER_TEST_BIN's Postgres has installed, which holds the settings' names only in that build.
 */
function plantsFaults(): Promise<boolean> {
  return (faultsBuilt ??= (async () => {
    const url = process.env.KYBER_TEST_PG;
    if (url) {
      const sql = new Postgres(url, { max: 1 });
      try {
        await sql.query("load 'kyber'");
        return (await sql.query<{ s: string | null }>("select current_setting('kyber.delta_faults', true) as s"))[0]!.s !== null;
      } finally {
        await sql.end();
      }
    }
    const bin = process.env.KYBER_TEST_BIN;
    if (!bin) return false;
    const lib = execFileSync(`${bin}/pg_config`, ["--pkglibdir"], { encoding: "utf8" }).trim();
    return ["kyber.so", "kyber.dylib"].some((f) => existsSync(`${lib}/${f}`) && readFileSync(`${lib}/${f}`).includes("kyber.delta_faults"));
  })());
}

/**
 * A test of what only a build with -DKYBER_FAULTS plants. Its name ends in "(KYBER_FAULTS)", by which CI's run on that build
 * finds it ([matrix.sh](../../.github/scripts/matrix.sh)), and it skips on a release build: a test that asked for the build
 * itself, under a name that did not say so, ran on neither.
 */
export function faultsTest(name: string, options: TestOptions, fn: (t: TestContext) => Promise<void>): void {
  test(`${name} (KYBER_FAULTS)`, options, async (t) => {
    if (!(await plantsFaults())) return t.skip("kyber was built without -DKYBER_FAULTS, which plants what this tests");
    await fn(t);
  });
}

/** A repeatable random source, mulberry32: every bit of its output varies. A multiplication past 2^53 in a double would not, its low bits all zero. */
export function randomFrom(seed: number): (n: number) => number {
  let state = seed | 0;
  return (n) => {
    state = (state + 0x6d2b79f5) | 0;
    let t = Math.imul(state ^ (state >>> 15), 1 | state);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) % n;
  };
}

/** What `raceWorkerStart` saw: the most workers the database had at once, and each that ran beside another. */
export type WorkerRace = {
  most: number;
  /** Workers seen beside another that were gone within the bound: a duplicate, which connects, finds the database's worker and leaves, is listed until it has. */
  left: number[];
  /** Workers seen beside another and still there past the bound: a second worker running. */
  stayed: number[];
  /** Lines of the server's log about the workers seen beside another, when `log` names it. */
  lines: string[];
};

/**
 * Starts a database's worker from many clients at once, arriving a few milliseconds apart on connections of
 * their own, some of them cancelled by a statement timeout of a millisecond or a few while they wait for the
 * worker they launched, round after round. One worker runs: two would share its request queue. A worker that
 * finds another already running leaves once it has connected, so it can be listed beside the one that runs
 * for as long as it takes to leave; one still listed beside another `bound` ms after the clients are done is
 * a second worker. With `log`, the server's log, says what it says of each worker seen beside another. Stops
 * at the first that stayed, and throws if the server restarted meanwhile.
 */
export async function raceWorkerStart(admin: Postgres, dbUrl: string, db: string, rounds: number, options: { log?: string | undefined; bound?: number } = {}): Promise<WorkerRace> {
  const bound = options.bound ?? 15_000;
  const workers = async () => (await admin.query<{ pid: number }>("select pid from pg_stat_activity where backend_type = 'kyber worker' and datname = $1", [db])).map((r) => r.pid);
  const started = async () => (await admin.query<{ t: string }>("select pg_postmaster_start_time()::text as t"))[0]!.t;
  const before = await started();
  const race: WorkerRace = { most: 0, left: [], stayed: [], lines: [] };
  const seen = new Set<number>();
  let channel = 7_700_000_000 + Math.floor(Math.random() * 1_000_000) * 100;
  for (let round = 0; round < rounds && race.stayed.length === 0; round++) {
    await admin.query("select pg_terminate_backend(pid) from pg_stat_activity where backend_type = 'kyber worker' and datname = $1", [db]);
    for (let i = 0; i < 200 && (await workers()).length > 0; i++) await sleep(10);
    const crowded = new Set<number>();
    let done = false;
    const clients = Promise.all(
      Array.from({ length: 10 }, async (_, i) => {
        await sleep(Math.floor(Math.random() * 30));
        const c = new Postgres(dbUrl, { max: 1 });
        try {
          await c.query(`set statement_timeout = '${["1ms", "2ms", "5ms", "10ms", "0"][i % 5]}'`);
          await c.query("select id from kyber.subscribe($1, 'select 1 as one')", [String(++channel)]);
        } catch {
          // A cancelled subscribe is the point.
        } finally {
          await c.end();
        }
      }),
    ).finally(() => {
      done = true;
    });
    // While the clients start it, and 1.5 s after: a worker that should not run would by then, as it starts in milliseconds. A
    // time, not a count of looks: each look takes longer on a loaded machine, and 30 of them a round took the 80 rounds past
    // the test's five minutes there, where they take two on a quiet one.
    let after = 0;
    while (!done || Date.now() - after < 1500) {
      const now = await workers();
      race.most = Math.max(race.most, now.length);
      for (const pid of now) seen.add(pid);
      if (now.length > 1) for (const pid of now) crowded.add(pid);
      if (done && after === 0) after = Date.now();
      await sleep(done ? 50 : 10);
    }
    await clients;
    if (crowded.size === 0) continue;
    // One worker of those seen together runs on; each other leaves within the bound, or is a second worker.
    const deadline = Date.now() + bound;
    let now = await workers();
    while (now.filter((pid) => crowded.has(pid)).length > 1 && Date.now() < deadline) {
      await sleep(20);
      now = await workers();
    }
    for (const pid of crowded) {
      if (!now.includes(pid)) race.left.push(pid);
      else if (now.filter((p) => crowded.has(p)).length > 1) race.stayed.push(pid);
    }
  }
  if (options.log) {
    const text = existsSync(options.log) ? readFileSync(options.log, "utf8") : "";
    // Every worker that runs says so in the server's log ("starting logical decoding for slot"): a file with none of theirs is not this server's log, and would say nothing of any of them.
    if (![...seen].some((pid) => text.includes(`[${pid}] `))) throw new Error(`${options.log} holds no line from any of the ${seen.size} workers the race saw: it is not this server's log (with log_line_prefix's [%p])`);
    const tags = [...race.left, ...race.stayed].map((pid) => `[${pid}] `);
    race.lines = text.split("\n").filter((line) => tags.some((tag) => line.includes(tag)) && /kyber|worker|TRAP|terminat/.test(line));
  }
  // A worker that leaves must leave cleanly: on a build with assertions, one that left holding what it could not release took the server down with it.
  if ((await started()) !== before) throw new Error(`the server restarted while workers raced to start${race.lines.length ? `:\n${race.lines.join("\n")}` : ""}`);
  return race;
}

const SSL_REQUEST = 80877103;
const GSS_REQUEST = 80877104;
const CANCEL_REQUEST = 80877102;

function startup(code: number, params: Record<string, string>): Buffer {
  const body = Buffer.concat([...Object.entries(params).flatMap(([k, v]) => [Buffer.from(`${k}\0${v}\0`)]), Buffer.from([0])]);
  const head = Buffer.alloc(8);
  head.writeInt32BE(body.length + 8, 0);
  head.writeInt32BE(code, 4);
  return Buffer.concat([head, body]);
}

function parameterStatus(name: string, value: string): Buffer {
  const body = Buffer.from(`${name}\0${value}\0`);
  const head = Buffer.alloc(5);
  head.write("S", 0, "latin1");
  head.writeInt32BE(body.length + 4, 1);
  return Buffer.concat([head, body]);
}

export interface Proxy {
  url: string;
  /** Each connection's startup settings, as the client sent them. */
  seen: Record<string, string>[];
  close(): Promise<void>;
}

/**
 * A server in front of Postgres that routes live queries itself, as a host can: it announces kyber.live = routed in each
 * connection's startup reply (unless `announce` is false), takes kyber.live out of the startup settings it forwards, and
 * sends a connection that asks with kyber.live = on to `standby`, when given, and every other one to `target`. It records
 * the startup settings each connection asked with. `oneFlight` holds a live connection's first two statements until both
 * are in, for the startup budget test.
 */
export async function proxy(target: string, announce: boolean, oneFlight = false, standby?: string): Promise<Proxy> {
  const to = new URL(target);
  const toStandby = standby ? new URL(standby) : undefined;
  const seen: Record<string, string>[] = [];
  const sockets = new Set<net.Socket>();
  const server = net.createServer({ noDelay: true }, (client) => {
    // Which server it goes to is known once its startup packet is read.
    let upstream!: net.Socket;
    const connect = (where: URL) => {
      upstream = net.connect({ port: Number(where.port || 5432), host: where.hostname, noDelay: true });
      for (const s of [client, upstream]) {
        sockets.add(s);
        s.on("error", () => {});
        s.on("close", () => {
          sockets.delete(s);
          client.destroy();
          upstream.destroy();
        });
      }
      serve();
    };
    // The client's side: an SSL or GSS request refused, so the startup comes in the clear, then the startup packet, rewritten without kyber.live, then everything as it is.
    let pending = Buffer.alloc(0);
    let started = false;
    // For the startup budget test, forward neither statement until both Syncs are in.
    // Count protocol messages, not TCP packets: a single flight can span several writes.
    let hold = false;
    let offset = 0;
    let syncs = 0;
    client.on("data", (d) => {
      if (hold) {
        pending = Buffer.concat([pending, Buffer.from(d)]);
        while (pending.length >= offset + 5) {
          const end = offset + 1 + pending.readInt32BE(offset + 1);
          if (pending.length < end) return;
          if (pending[offset] === 0x53 && ++syncs === 2) {
            hold = false;
            upstream.write(pending);
            pending = Buffer.alloc(0);
            return;
          }
          offset = end;
        }
        return;
      }
      if (started) return void upstream.write(d);
      pending = Buffer.concat([pending, Buffer.from(d)]);
      while (!started && pending.length >= 8 && pending.length >= pending.readInt32BE(0)) {
        const length = pending.readInt32BE(0);
        const code = pending.readInt32BE(4);
        const packet = pending.subarray(0, length);
        pending = pending.subarray(length);
        if (code === SSL_REQUEST || code === GSS_REQUEST) {
          client.write("N");
          continue;
        }
        started = true;
        if (code === CANCEL_REQUEST) {
          connect(to);
          upstream.write(packet);
        } else {
          const words = packet.subarray(8).toString().split("\0");
          const params: Record<string, string> = {};
          for (let i = 0; i + 1 < words.length && words[i] !== ""; i += 2) params[words[i]!] = words[i + 1]!;
          seen.push({ ...params });
          hold = oneFlight && params["kyber.live"] === "on" && params.application_name === "kybersql live";
          connect(toStandby && params["kyber.live"] === "on" ? toStandby : to);
          delete params["kyber.live"];
          upstream.write(startup(code, params));
        }
        if (pending.length) upstream.write(pending);
      }
    });
    // The server's side: each message passed on as it arrives, the authentication exchange's included, with the announcement put in before the first ReadyForQuery.
    let reply = Buffer.alloc(0);
    let announced = !announce;
    const serve = () => upstream.on("data", (d) => {
      if (announced) return void client.write(d);
      reply = Buffer.concat([reply, Buffer.from(d)]);
      while (!announced && reply.length >= 5 && reply.length >= reply.readInt32BE(1) + 1) {
        const length = reply.readInt32BE(1) + 1;
        if (reply[0] === 0x5a) {
          client.write(parameterStatus("kyber.live", "routed"));
          announced = true;
          client.write(reply);
          reply = Buffer.alloc(0);
          return;
        }
        client.write(reply.subarray(0, length));
        reply = reply.subarray(length);
      }
    });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const via = new URL(target);
  via.hostname = "127.0.0.1";
  via.port = String((server.address() as net.AddressInfo).port);
  return {
    url: via.toString(),
    seen,
    close: () =>
      new Promise<void>((resolve) => {
        for (const s of sockets) s.destroy();
        server.close(() => resolve());
      }),
  };
}

export interface Message {
  type: string;
  /** A DataRow's values, or a RowDescription's column names. */
  cols?: (string | null)[];
}

/** A proxy in front of the test server that records what each connection reads from it, message by message. */
export async function wire(target: string): Promise<{ url: string; sockets: Message[][]; close(): Promise<void> }> {
  const sockets: Message[][] = [];
  const open = new Set<net.Socket>();
  const to = new URL(target);
  const server = net.createServer({ noDelay: true }, (client) => {
    const messages: Message[] = [];
    sockets.push(messages);
    const upstream = net.connect({ port: Number(to.port || 5432), host: to.hostname, noDelay: true });
    for (const s of [client, upstream]) {
      open.add(s);
      s.on("error", () => {});
      s.on("close", () => {
        open.delete(s);
        client.destroy();
        upstream.destroy();
      });
    }
    client.pipe(upstream);
    let buf = Buffer.alloc(0);
    let first = true;
    upstream.on("data", (chunk: Buffer) => {
      client.write(chunk);
      buf = Buffer.concat([buf, chunk]);
      // A refused SSLRequest is answered with one byte.
      if (first && buf[0] === 0x4e) buf = buf.subarray(1);
      first = false;
      while (buf.length >= 5 && buf.length >= buf.readInt32BE(1) + 1) {
        const end = buf.readInt32BE(1) + 1;
        const type = String.fromCharCode(buf[0]!);
        const body = buf.subarray(5, end);
        messages.push(type === "D" ? { type, cols: values(body) } : type === "T" ? { type, cols: names(body) } : { type });
        buf = buf.subarray(end);
      }
    });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const url = new URL(target);
  url.hostname = "127.0.0.1";
  url.port = String((server.address() as net.AddressInfo).port);
  return {
    url: url.href,
    sockets,
    close: () => {
      for (const s of open) s.destroy();
      return new Promise((resolve) => server.close(() => resolve()));
    },
  };
}

function values(body: Buffer): (string | null)[] {
  const out: (string | null)[] = [];
  let at = 2;
  for (let i = body.readUInt16BE(0); i > 0; i--) {
    const length = body.readInt32BE(at);
    at += 4;
    out.push(length < 0 ? null : body.subarray(at, (at += length)).toString());
  }
  return out;
}

function names(body: Buffer): string[] {
  const out: string[] = [];
  let at = 2;
  for (let i = body.readUInt16BE(0); i > 0; i--) {
    const end = body.indexOf(0, at);
    out.push(body.subarray(at, end).toString());
    at = end + 1 + 18;
  }
  return out;
}
