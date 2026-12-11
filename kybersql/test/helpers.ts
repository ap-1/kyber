import { execFileSync } from "node:child_process";
import { existsSync, readFileSync } from "node:fs";
import net from "node:net";
import { fileURLToPath } from "node:url";
import { Postgres, type LiveBatch, type LiveEvent, type LiveQuery } from "../src/index.ts";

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

/** A throwaway cluster of a test's own, of the test server's Postgres, its kyber installed and preloaded, for what a shared server's other tests must not meet. */
export interface OwnServer {
  url: string;
  /** The file its server log goes to. */
  log: string;
  /** Restarts it with these settings, until the next restart. */
  restart(settings?: Record<string, string>): void;
  /** Stops it as a crash would, with nothing flushed that was not already, and starts it again with these settings. */
  crash(settings?: Record<string, string>): void;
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
    crash(settings = {}) {
      pgCtl("-m", "immediate", "-w", "stop");
      pgCtl("-o", options(settings), "-l", `${dir}.log`, "-w", "start");
    },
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

/**
 * A promise a test awaits later, after awaiting something else: handled from now, since it can
 * reject first, as a reader's does when its live query ends during that other await, and node:test
 * fails the test with a rejection that had no handler yet. Awaiting it still gives its outcome.
 */
export function later<T>(p: Promise<T>): Promise<T> {
  p.catch(() => {});
  return p;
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
    // While the clients start it, and a while after: a worker that should not run would by then, as it starts in milliseconds.
    let after = 0;
    while (!done || after < 30) {
      const now = await workers();
      race.most = Math.max(race.most, now.length);
      for (const pid of now) seen.add(pid);
      if (now.length > 1) for (const pid of now) crowded.add(pid);
      if (done) after++;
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
