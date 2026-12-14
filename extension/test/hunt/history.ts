// Every state a live query delivers must be a state the database was in, in commit order: never a transaction torn
// in two, never a state no commit made. Two oracles, under the same modes.
//
// - `--oracle serial`: one writer commits transactions of one to several statements over several tables, and after
//   each commit, before the next begins, every live query is run fresh and its result recorded as the history's
//   next state. Every state a live query delivers must be one of its history's, at or after the last it delivered,
//   at or after each commit its batch names; a batch names only commits, each once, none an earlier state showed;
//   and once `sync()` or `awaitTxId()` resolves, the result is the latest state.
// - `--oracle invariants`: several writers at once, each transaction keeping invariants a state can be checked
//   against alone (a ledger whose transfers keep every group's sum, rows inserted and deleted in pairs, a parent
//   holding the count of its children), checked on every delivered state; once the writers stop and `sync()`
//   resolves, each result is a fresh run's. No delivered state names a transaction that rolled back.
//
// Delta-path statements (keyed lists, many times over with other parameters, so that they run as families) take
// changes on the path with `kyber.delta_check_seconds`, `kyber.delta_probation` and `kyber.delta_scrub_share` at 0,
// so that nothing repairs what the path builds; `--repairs` leaves them as they are. It says how many changes took it.
// Now and then a live query is closed and watched again while the writers write, so that a first registration meets
// commits in flight, and in `held` mode commits the worker decoded that no snapshot shows yet.
//
//   env -u NODE_COMPAT nub extension/test/hunt/history.ts --url <url of a throwaway server's database> --oracle serial|invariants \
//     --mode plain|streaming|chaos|prepared|held|overflow|crash [--seed 1] [--seeds 1] [--rounds 4] [--steps 16] [--writers 4] \
//     [--only <regex of live query names>] [--repairs] [--tables logged|unlogged|mixed|loss-window] [--log <server log>] [--out <directory>]
//
// `--tables` says what the oracle's tables are: `logged`, the default; `unlogged`, each unlogged and tracked (kyber.track), so
// that a transaction writing them alone writes no WAL but kyber's message; `mixed`, some of each, so that a transaction
// writes both kinds; `loss-window`, each with a loss window (the preload is needed). The serial oracle's own log of
// commits stays logged, and is written only where a mode reads it, so that most transactions write the tables alone.
// A crash empties every unlogged table, a state no commit made: `crash` runs with `logged` and `loss-window` alone.
//
// Modes: `streaming` streams every transaction (`debug_logical_replication_streaming = immediate`, from 16) at the
// smallest `logical_decoding_work_mem`; `chaos` terminates and cancels the worker at random moments; `prepared`
// prepares transactions and commits or rolls them back in another order (`max_prepared_transactions` above 0);
// `held` holds commits back with a synchronous standby that never answers, and lets each go with a cancel in another
// order, so that commits become visible out of WAL order; `overflow` writes in more than 64 subtransactions of a
// transaction held open across other commits; `crash` kills the worker with SIGKILL, which restarts the server, so run
// it on a server of its own on this machine. A commit made with synchronous_commit off that a crash took back leaves
// the serial history, and the state recovery left is its next state; a live query that named that commit fails. Each
// mode sets what it needs with ALTER SYSTEM and resets it at the end.
// A failure is written to --out with its seed, mode, statement and every transaction before it; the same --seed
// replays the same writes (timing aside, in the concurrent oracle and the modes that kill).
import { createHash } from "node:crypto";
import { mkdirSync, statSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { parseArgs } from "node:util";
import postgresjs from "../../../kybersql/node_modules/postgres/src/index.js";
import { LiveError, type LiveQuery } from "../../../kybersql/src/index.ts";
import { Postgres } from "../../../kybersql/test/reference/index.ts";
import { apply, Reader, replacer, sleep } from "../../../kybersql/test/helpers.ts";
import { scanServer } from "./report.ts";

const { values: args } = parseArgs({
  options: {
    url: { type: "string" },
    oracle: { type: "string", default: "serial" },
    mode: { type: "string", default: "plain" },
    seed: { type: "string", default: "1" },
    seeds: { type: "string", default: "1" },
    rounds: { type: "string", default: "4" },
    steps: { type: "string", default: "16" },
    writers: { type: "string", default: "4" },
    only: { type: "string" },
    repairs: { type: "boolean", default: false },
    "sync-timeout": { type: "string", default: "60000" },
    log: { type: "string" },
    out: { type: "string", default: "/tmp/kyber-history" },
    "max-failures": { type: "string", default: "20" },
    tables: { type: "string", default: "logged" },
  },
});
const url = args.url!;
const oracle = args.oracle!;
const mode = args.mode!;
if (!["serial", "invariants"].includes(oracle)) throw new Error(`--oracle is serial or invariants, not ${oracle}`);
if (!["plain", "streaming", "chaos", "prepared", "held", "overflow", "crash"].includes(mode)) throw new Error(`no mode ${mode}`);
const tables = args.tables!;
if (!["logged", "unlogged", "mixed", "loss-window"].includes(tables)) throw new Error(`--tables is logged, unlogged, mixed or loss-window, not ${tables}`);
if (mode === "crash" && (tables === "unlogged" || tables === "mixed")) throw new Error("a crash empties unlogged tables, a state no commit made: --mode crash runs with --tables logged or loss-window");
mkdirSync(args.out!, { recursive: true });
const only = args.only ? new RegExp(args.only) : null;

const prng = (seed: number) => {
  let a = seed >>> 0;
  const next = () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
  return {
    int: (n: number) => Math.floor(next() * n),
    pick: <T>(xs: readonly T[]): T => xs[Math.floor(next() * xs.length)]!,
    chance: (p: number) => next() < p,
  };
};
type Rng = ReturnType<typeof prng>;
type Row = Record<string, unknown>;
type Identity = { role?: string; settings?: Record<string, string> };
type Scope = { query: (text: string, params?: readonly unknown[]) => Promise<Row[]>; watch: (text: string, params?: readonly unknown[]) => Promise<LiveQuery<Row[]>> };

const canon = (rows: unknown): string => JSON.stringify(rows, replacer);
const digest = (s: string) => createHash("sha1").update(s).digest("hex");
// Writes that fail as writes do under load or by design (a unique key two writers both took, a deadlock): the transaction rolls back, which is a state too.
const expected = (e: Error) => /duplicate key|deadlock|could not serialize|violates|canceling statement due to user request/i.test(e.message);
/** What a cancel of the worker does to the rerun it lands on: that live query ends, as the extension's README says. */
const cancelled = (e: Error) => /^canceling statement due to user request$/.test(e.message);
/**
 * Postgres's own assertion in reorderbuffer.c (BUG #19839), with test_decoding as well: a subtransaction's changes streamed, then a change
 * later in its transaction that is not whole when decoded (an `INSERT … ON CONFLICT`, or a TOASTed value), which spills the transaction to
 * disk and its emptied subtransaction with it, trips `Assert(txn->final_lsn != InvalidXLogRecPtr)` when the transaction streams again.
 * Release builds delete no file for it and go on. Streaming mode leaves such a write out after a savepoint (`select 1` in its place), so
 * that the hunt's own servers stay up.
 */
const trap = (subtransaction: boolean, s: string) => mode === "streaming" && subtransaction && /\bon conflict\b|repeat\(md5\(/i.test(s);
let maxPrepared = 0;
const lost = (e: Error) => /connection|terminat|shutting down|recovery mode|not yet accepting|ECONNREFUSED|ECONNRESET|starting up|the database system is|CONNECTION_|write after end|EPIPE/i.test(e.message);

/** A statement live, with what checks a state of it alone (the concurrent oracle) and what it has delivered. */
type Spec = { name: string; text: string; params?: unknown[]; identity?: Identity; check?: (rows: Row[]) => string | undefined };
type Tracked = Spec & {
  scope: Scope;
  live: LiveQuery<Row[]>;
  reader: Reader<Row[]>;
  state: Row[];
  /** The history's states, by index: each a hash of its text. */
  hist: string[];
  byHash: Map<string, number[]>;
  texts: Map<string, string>;
  /** The index of the history state the last delivered state was, the earliest it can have been. */
  pos: number;
  named: Set<string>;
  ended?: string;
};

const settingsFor = async (admin: Postgres, version: number): Promise<string[]> => {
  const s: string[] = [];
  if (!args.repairs) s.push("kyber.delta_check_seconds = 0", "kyber.delta_probation = 0", "kyber.delta_scrub_share = 0");
  if (mode === "streaming") {
    if (version >= 160000) s.push("debug_logical_replication_streaming = immediate");
    s.push("logical_decoding_work_mem = '64kB'");
  }
  if (mode === "held") s.push("synchronous_commit = local", "synchronous_standby_names = 'nobody'");
  if (mode === "prepared") {
    const [{ setting }] = (await admin.query<{ setting: string }>("select setting from pg_settings where name = 'max_prepared_transactions'")) as [{ setting: string }];
    if (setting === "0") {
      console.log("--mode prepared needs max_prepared_transactions above 0, set before the server started");
      process.exit(2);
    }
    maxPrepared = Number(setting);
  }
  s.push("deadlock_timeout = '100ms'");
  return s;
};

const serverState = async (admin: Postgres) => JSON.parse(((await admin.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s) as Record<string, number | string>;

/** Counts what the worker counts across its restarts: a count that went down started over. */
class Tally {
  last: Record<string, number> = {};
  total: Record<string, number> = {};
  async read(admin: Postgres) {
    let s: Record<string, number | string>;
    try {
      s = await serverState(admin);
    } catch {
      return;
    }
    for (const k of ["deltas", "reruns", "families", "probes", "delta_breaks", "delta_mismatches", "probation_failures"]) {
      const v = Number(s[k] ?? 0);
      const before = this.last[k] ?? 0;
      this.total[k] = (this.total[k] ?? 0) + (v >= before ? v - before : v);
      this.last[k] = v;
    }
  }
}

let totalFailures = 0;
const totals = { seeds: 0, commits: 0, rollbacks: 0, states: 0, compared: 0, deltas: 0, families: 0, reruns: 0, kills: 0, cancels: 0, crashes: 0, prepared: 0, held: 0, overflowed: 0, lateSync: 0, ended: 0, unnamed: 0, spared: 0, undone: 0, rewatched: 0 };

// Before Postgres 17, ALTER SYSTEM takes a custom setting only in a session that has loaded its library, which without the
// preload none has: these run on one connection that loads kyber first. A cleanup goes on past a statement that fails.
const alterSystem = async (statements: string[], cleanup = false) => {
  const one = new Postgres(url, { max: 1 });
  try {
    await one.query("load 'kyber'").catch((e) => {
      if (!cleanup) throw e;
    });
    for (const s of statements)
      await one.query(s).catch((e) => {
        if (!cleanup) throw e;
      });
  } finally {
    await one.end().catch(() => {});
  }
};

const runSeed = async (seed: number): Promise<number> => {
  const r = prng(seed * 7919 + (oracle === "serial" ? 1 : 2));
  const p = `hs${seed}`;
  const admin = new Postgres(url, { max: 4 });
  // A crash the last seed set off in its final moments can still be recovering.
  let version = 0;
  for (let i = 0; !version; i++) {
    try {
      version = Number(((await admin.query<{ v: string }>("select current_setting('server_version_num') as v")) as [{ v: string }])[0].v);
    } catch (e) {
      if (i > 480 || !lost(e as Error)) throw e;
      await sleep(250);
    }
  }
  const client = new Postgres(url, { max: 10 });
  const pg = postgresjs(url, { max: Number(args.writers) + 8, onnotice: () => {}, idle_timeout: 5, connect_timeout: 30 });
  const failures: unknown[] = [];
  const log: { n: number; k?: number; txid?: string; outcome: string; statements: string[] }[] = [];
  const stats = { commits: 0, rollbacks: 0, states: 0, compared: 0, kills: 0, cancels: 0, crashes: 0, prepared: 0, held: 0, overflowed: 0, lateSync: 0, ended: 0, unnamed: 0, spared: 0, undone: 0, errors: 0, rewatched: 0 };
  const tally = new Tally();
  const logStart = args.log ? statSync(args.log).size : 0;
  const startedAt = Date.now();
  const restore = await settingsFor(admin, version);
  await alterSystem(restore.map((s) => `alter system set ${s}`));
  await admin.query("select pg_reload_conf()");
  await sleep(300);
  /** What a seed leaves the server, however it ends: its settings, and the transactions it prepared, which the next seed's worker would wait on for its slot. */
  const cleanUp = async () => {
    await alterSystem(restore.map((s) => `alter system reset ${s.split(" = ")[0]}`), true).catch(() => {});
    await admin.query("select pg_reload_conf()").catch(() => {});
    const left = (await admin.query<{ gid: string }>("select gid from pg_prepared_xacts where gid like $1", [`${p}\\_%`]).catch(() => [])) as { gid: string }[];
    for (const { gid } of left) await admin.query(`rollback prepared '${gid}'`).catch(() => {});
  };
  let stopping = false;

  const fail = (kind: string, t: Tracked | null, detail: unknown) => {
    const f = { kind, oracle, mode, tables, seed, version, query: t ? { name: t.name, text: t.text, params: t.params, identity: t.identity } : undefined, detail, transactions: log.slice(-80) };
    failures.push(f);
    const file = join(args.out!, `failure-${oracle}-${mode}-${tables}-${seed}-${failures.length}.json`);
    writeFileSync(file, JSON.stringify(f, replacer, 1));
    // The whole history once a seed, for what the last 80 transactions leave out.
    if (failures.length === 1) writeFileSync(join(args.out!, `log-${oracle}-${mode}-${tables}-${seed}.json`), JSON.stringify(log, replacer, 1));
    console.log(`FAILURE ${kind}: ${t?.name ?? ""} ${t?.text ?? ""} see ${file}`);
    if (failures.length >= Number(args["max-failures"]) && !stopping) {
      stopping = true;
      console.log(`stopping after ${failures.length} failures`);
      void cleanUp().finally(() => process.exit(1));
    }
  };

  const serverUp = async () => {
    for (let i = 0; i < 480; i++) {
      try {
        await admin.query("select 1");
        await pg`select 1`;
        if (mode === "crash") {
          await forgetReissued();
          await forgetLost();
        }
        return;
      } catch {
        await sleep(250);
      }
    }
    throw new Error("the server did not come back in two minutes");
  };
  const workerPid = async () => ((await admin.query<{ pid: number }>("select coalesce((kyber.server()::json->>'worker')::int, 0) as pid")) as [{ pid: number }])[0].pid;
  const terminate = async () => {
    stats.kills++;
    await tally.read(admin);
    const pid = await workerPid().catch(() => 0);
    if (pid) await admin.query(`select pg_terminate_backend(${pid})`).catch(() => {});
  };
  const cancel = async () => {
    stats.cancels++;
    const pid = await workerPid().catch(() => 0);
    if (pid) await admin.query(`select pg_cancel_backend(${pid})`).catch(() => {});
  };
  const crash = async () => {
    const pid = await workerPid().catch(() => 0);
    if (!pid) return;
    await tally.read(admin);
    stats.crashes++;
    try {
      process.kill(pid, "SIGKILL");
    } catch {
      // It has already gone.
    }
  };

  // The schema, its rows, and a role that row-level security filters by a placeholder setting.
  for (const s of withTables(oracle === "serial" ? serialSchema(p) : invariantSchema(p), p, seed)) await admin.query(s);

  const specs = (oracle === "serial" ? serialSpecs(p) : invariantSpecs(p)).filter((s) => !only || only.test(s.name));
  const lives: Tracked[] = [];
  const scopeOf = (identity?: Identity): Scope => (identity ? (client.as(identity) as unknown as Scope) : (client as unknown as Scope));
  await Promise.all(
    specs.map(async (s) => {
      const scope = scopeOf(s.identity);
      try {
        const live = await scope.watch(s.text, s.params ?? []);
        lives.push({ ...s, scope, live, reader: new Reader(live), state: live.initialData as Row[], hist: [], byHash: new Map(), texts: new Map(), pos: 0, named: new Set() });
      } catch (e) {
        fail(e instanceof LiveError ? "refused" : "watch threw", { ...s } as Tracked, (e as Error).message);
      }
    }),
  );
  lives.sort((a, b) => (a.name < b.name ? -1 : 1));
  console.log(`seed ${seed} (${oracle}, ${mode}, ${tables}, ${version}): ${lives.length} live of ${specs.length}`);

  // The history: after each commit, every live query's fresh result.
  const commitIndex = new Map<string, number>();
  const aborted = new Set<string>();
  /**
   * Xids a crash may hand out again: those of transactions that rolled back, or were lost, past the last the WAL kept, which recovery
   * does not know were ever used. A batch may name one for the commit that got it next, so they are checked as neither.
   */
  const reissuable = new Set<string>();
  const nextXid = async () => BigInt(((await admin.query<{ x: string }>("select pg_snapshot_xmax(pg_current_snapshot())::text as x")) as [{ x: string }])[0].x);
  const forgetReissued = async () => {
    const next = await nextXid();
    for (const x of aborted)
      if (BigInt(x) >= next) {
        aborted.delete(x);
        reissuable.add(x);
      }
  };
  let k = 0;
  const fresh = async (t: Tracked): Promise<Row[]> => {
    for (let i = 0; ; i++) {
      try {
        return await t.scope.query(t.text, t.params ?? []);
      } catch (e) {
        if (i > 200 || !lost(e as Error)) throw e;
        await sleep(250);
      }
    }
  };
  const record = async (index: number) => {
    const states = await Promise.all(lives.map((t) => fresh(t)));
    lives.forEach((t, i) => {
      const text = canon(states[i]);
      const h = digest(text);
      t.hist[index] = h;
      if (!t.byHash.has(h)) t.byHash.set(h, []);
      t.byHash.get(h)!.push(index);
      t.texts.set(h, text);
    });
  };
  const committed = async (txid: string | undefined, entry: (typeof log)[number]) => {
    k++;
    stats.commits++;
    entry.k = k;
    entry.txid = txid;
    entry.outcome = "committed";
    if (txid) commitIndex.set(txid, k);
    if (oracle === "serial") await record(k);
  };
  /**
   * Commits made with synchronous_commit off, acknowledged before their WAL was flushed, which a crash takes back. Once the server is
   * up, a commit of its own that writes flushes every record before it, and one whose row the log then lacks was lost: its xid may be
   * handed out again, and the database as recovery left it is a state of its own, after every commit before. A live query that named
   * a lost commit showed a state that never lasted. A commit that only took an xid flushes nothing: Postgres commits a transaction
   * that wrote no WAL as if synchronous_commit were off, so a crash still on its way took back commits the log had just shown.
   */
  const unflushed: { txid: string; id: number; entry: (typeof log)[number] }[] = [];
  const forgetLost = async () => {
    if (!unflushed.length) return;
    const these = unflushed.splice(0);
    let kept: Set<number>;
    try {
      await pg.begin(async (sql) => {
        // Set here, so that a loss window on the log does not make this commit asynchronous too.
        await sql.unsafe("set local synchronous_commit = on");
        await sql.unsafe(`insert into ${p}_log values (0)`);
        await sql.unsafe(`delete from ${p}_log where n = 0`);
      });
      kept = new Set((await pg.unsafe(`select n from ${p}_log where n in (${these.map((u) => u.id).join(", ")})`)).map((row) => Number(row.n)));
    } catch (e) {
      // A crash in the middle: the next time the server is up, they are looked for again.
      unflushed.unshift(...these);
      if (!lost(e as Error)) throw e;
      return;
    }
    const gone = these.filter((u) => !kept.has(u.id));
    if (!gone.length) return;
    for (const u of gone) {
      commitIndex.delete(u.txid);
      reissuable.add(u.txid);
      u.entry.outcome = "lost in a crash";
      stats.undone++;
      for (const t of lives) if (t.named.has(u.txid)) fail("a batch named a commit a crash took back", t, { txid: u.txid, commit: u.entry.k });
    }
    k++;
    if (oracle === "serial") await record(k);
  };
  if (oracle === "serial") {
    await record(0);
    for (const t of lives) if (t.hist[0] !== digest(canon(t.live.initialData))) fail("the first result is not the database's", t, { first: t.live.initialData, fresh: t.texts.get(t.hist[0]!) });
  }

  /** Every batch delivered since the last look, each against the history or the invariants. */
  const look = (t: Tracked) => {
    if (t.ended) return;
    for (const b of t.reader.drain()) {
      stats.states++;
      const value = b.value as Row[];
      if (!b.resynced && canon(apply(t.state, b.events as never)) !== canon(value)) fail("a batch's events do not rebuild its value", t, { before: t.state, events: b.events, value });
      t.state = value;
      for (const x of b.txids) if (aborted.has(x)) fail("a batch names a transaction that rolled back", t, { txid: x, txids: b.txids, value });
      if (oracle === "invariants") {
        const why = t.check?.(value);
        if (why) {
          fail("a delivered state breaks an invariant", t, { why, value, txids: b.txids, resynced: b.resynced });
          // Whether the database breaks it too, read as soon as this turn lets: a write of the fuzzer's own, or a state no commit made.
          const at = failures.length;
          void fresh(t).then(
            (rows) => writeFileSync(join(args.out!, `failure-${oracle}-${mode}-${tables}-${seed}-${at}.fresh.json`), JSON.stringify({ why: t.check?.(rows) ?? "holds", rows }, replacer, 1)),
            () => {},
          );
        }
        continue;
      }
      // At or after the last state, and at or after every commit the batch is the first to show.
      let lo = t.pos;
      for (const x of b.txids) {
        const c = commitIndex.get(x);
        if (c === undefined) {
          if (!aborted.has(x) && !reissuable.has(x)) fail("a batch names a transaction that is not a commit", t, { txid: x, txids: b.txids });
          continue;
        }
        if (t.named.has(x)) fail("a batch names a commit an earlier batch named", t, { txid: x, commit: c, txids: b.txids });
        else if (c <= t.pos && t.pos > 0) fail("a batch names a commit an earlier state already showed", t, { txid: x, commit: c, previous: t.pos, txids: b.txids });
        t.named.add(x);
        lo = Math.max(lo, c);
      }
      const h = digest(canon(value));
      const at = t.byHash.get(h) ?? [];
      const j = at.find((i) => i >= lo);
      if (j === undefined) {
        const earlier = at.filter((i) => i < lo);
        fail(earlier.length ? "a delivered state goes back in the history" : "a delivered state is no state of the database", t, {
          value,
          txids: b.txids,
          resynced: b.resynced,
          atLeast: lo,
          matches: earlier,
          last: t.texts.get(t.hist[t.pos]!),
          next: t.texts.get(t.hist[Math.min(t.pos + 1, k)]!),
          latest: t.texts.get(t.hist[k]!),
        });
        continue;
      }
      t.pos = j;
    }
  };
  /** Whether a live query has ended: the first time it is seen to, that end is checked against the mode. */
  const ended = (t: Tracked) => {
    if (t.ended) return true;
    if (!t.reader.error) return false;
    t.ended = (t.reader.error as Error).message ?? String(t.reader.error);
    stats.ended++;
    // Only the modes that take the server or the worker away may end a live query, or cancel the rerun it was in.
    if (!["chaos", "crash"].includes(mode) || !(lost(t.reader.error as Error) || cancelled(t.reader.error as Error))) fail("a live query ended", t, t.ended);
    return true;
  };

  /** Every live query caught up and compared with a fresh run, and with the history's latest state. */
  const settle = async (when: string, compare: boolean) => {
    for (const t of lives) {
      if (ended(t)) continue;
      try {
        await t.live.sync({ timeout: Number(args["sync-timeout"]) });
      } catch (e) {
        // The end that failed it can reach the reader a moment after.
        if (["chaos", "crash"].includes(mode) && cancelled(e as Error)) await sleep(100);
        if (ended(t)) continue;
        if (["chaos", "crash"].includes(mode) && lost(e as Error)) {
          await serverUp();
          try {
            await t.live.sync({ timeout: Number(args["sync-timeout"]) });
          } catch (again) {
            if (!ended(t)) fail("sync() failed", t, `${when}: ${(again as Error).message}`);
            continue;
          }
        } else {
          fail("sync() failed", t, `${when}: ${(e as Error).message}`);
          continue;
        }
      }
      // A sync() outlasts a crash: what the crash took back is forgotten, and the state recovery left recorded, before its result is read.
      if (mode === "crash") await serverUp();
      look(t);
      if (!compare) continue;
      const want = async () => (oracle === "serial" ? t.texts.get(t.hist[k]!)! : canon(await fresh(t)));
      let target = await want();
      stats.compared++;
      if (canon(t.live.data) === target) continue;
      const deadline = Date.now() + 4_000;
      while (Date.now() < deadline && canon(t.live.data) !== target) {
        await sleep(50);
        target = await want();
      }
      look(t);
      if (canon(t.live.data) === target) {
        stats.lateSync++;
        fail("sync() resolved before the result caught up", t, when);
      } else {
        // A fresh run now says which is wrong: the live result, or the history's latest state.
        const now = canon(await fresh(t));
        const agrees = now === canon(t.live.data) ? "the live result" : now === target ? "the history" : "neither";
        fail("after sync() the result is not the latest state", t, { when, live: t.live.data, latest: target, commit: k, fresh: now, agrees });
      }
    }
  };

  /**
   * A live query closed and watched again where it stands: once the worker has let the old one go, a first registration.
   * Its first run's snapshot may not show a commit the worker has decoded (one a synchronous standby holds back, in
   * `held` mode), which the worker reports to the new read set rather than handing over its rows; a later commit's rows
   * that it does hand over must not stand for that one. The first result waits for that commit to show, so the serial
   * writer goes on meanwhile, and the new subscription takes the old one's place where the history has every state
   * (adopt).
   */
  type Rewatched = { t: Tracked; live: LiveQuery<Row[]>; reader: Reader<Row[]>; from: number };
  const rewatching = new Set<Tracked>();
  const rewatch = async (t: Tracked | undefined): Promise<Rewatched | undefined> => {
    if (!t || rewatching.has(t) || ended(t)) return;
    rewatching.add(t);
    look(t);
    await t.live.close().catch(() => {});
    const from = k;
    try {
      const live = await t.scope.watch(t.text, t.params ?? []);
      return { t, live, reader: new Reader(live), from };
    } catch (e) {
      // Closed and not watched again, it delivers nothing more, and is left out from here on.
      t.ended = (e as Error).message;
      rewatching.delete(t);
      if (!["chaos", "crash"].includes(mode) || !(lost(e as Error) || cancelled(e as Error))) fail("watching again threw", t, t.ended);
    }
  };
  /** Each state the new subscription delivered, its first result among them, is checked from the history's state at its watch on. */
  const adopt = (w: Rewatched | undefined) => {
    if (!w) return;
    rewatching.delete(w.t);
    stats.rewatched++;
    Object.assign(w.t, { live: w.live, reader: w.reader, state: w.live.initialData as Row[], pos: w.from, named: new Set<string>() });
    look(w.t);
  };

  // Transactions held open across others, whose locks the others keep away from: by id, for those written alone, and by SKIP LOCKED for the rest.
  const pendingIds = new Set<string>();
  let n = 0;
  type Pending = { kind: "prepared" | "held" | "overflow"; c: Awaited<ReturnType<typeof pg.reserve>>; txid: string; gid?: string; pid?: number; ids: string[]; entry: (typeof log)[number]; commit?: Promise<unknown> };
  const pending: Pending[] = [];

  const runSerial = async () => {
    const stmt = serialGrammar(r, p, pendingIds);
    /** One transaction: its statements, savepoints rolled back, and an end; it may be held open, by the mode. */
    const transaction = async (kind: "plain" | "prepared" | "held" | "overflow") => {
      const id = ++n;
      const entry: (typeof log)[number] = { n: id, outcome: "running", statements: [] };
      log.push(entry);
      let c: Awaited<ReturnType<typeof pg.reserve>>;
      for (;;) {
        try {
          c = await pg.reserve();
          break;
        } catch (e) {
          if (mode !== "crash" || !lost(e as Error)) throw e;
          await serverUp();
        }
      }
      let subtransaction = false;
      const run = async (s: string) => {
        if (trap(subtransaction, s)) {
          stats.spared++;
          s = "select 1";
        }
        subtransaction ||= /^savepoint /.test(s);
        entry.statements.push(s);
        await c.unsafe(s);
      };
      let txid: string | undefined;
      const ids: string[] = [];
      try {
        await run("begin");
        let unsynced = false;
        if (kind === "held") await run("set local synchronous_commit = on");
        else if (r.chance(0.15)) {
          await run("set local synchronous_commit = off");
          unsynced = true;
        }
        // Every table has a loss window, the log among them: the commit does not wait for its flush either.
        if (tables === "loss-window" && kind !== "held") unsynced = true;
        txid = ((await c.unsafe("select pg_current_xact_id()::text as x")) as unknown as { x: string }[])[0]!.x;
        if (logEach || kind === "held") await c.unsafe(`insert into ${p}_log values (${id})`);
        const alone = kind !== "plain";
        const count = kind === "overflow" || (kind === "prepared" && r.chance(0.3)) ? 66 + r.int(30) : 1 + r.int(5);
        for (let i = 0; i < count; i++) {
          const s = stmt(alone);
          ids.push(...s.ids);
          if (count > 10 || r.chance(0.25)) {
            await run(`savepoint s${i}`);
            await run(s.sql);
            await run(r.chance(count > 10 ? 0.2 : 0.6) ? `rollback to savepoint s${i}` : `release savepoint s${i}`);
          } else await run(s.sql);
        }
        if (kind === "plain") {
          if (r.chance(0.1)) {
            await run("rollback");
            aborted.add(txid);
            entry.outcome = "rolled back";
            stats.rollbacks++;
          } else {
            await run("commit");
            await committed(txid, entry);
            if (unsynced && mode === "crash") unflushed.push({ txid, id, entry });
          }
          c.release();
          return;
        }
        for (const x of ids) pendingIds.add(x);
        const held: Pending = { kind, c, txid, ids, entry };
        if (kind === "prepared") {
          held.gid = `${p}_${id}`;
          await run(`prepare transaction '${held.gid}'`);
          stats.prepared++;
        } else if (kind === "held") {
          held.pid = ((await c.unsafe("select pg_backend_pid() as pid")) as unknown as { pid: number }[])[0]!.pid;
          entry.statements.push("commit");
          held.commit = c.unsafe("commit").then(
            () => "committed",
            (e: Error) => e,
          );
          for (let i = 0; i < 400 && (await admin.query("select 1 from pg_stat_activity where pid = $1 and wait_event = 'SyncRep'", [held.pid])).length === 0; i++) await sleep(25);
          stats.held++;
        } else stats.overflowed++;
        entry.outcome = "pending";
        pending.push(held);
      } catch (e) {
        if (txid) aborted.add(txid);
        entry.outcome = `failed: ${(e as Error).message}`;
        stats.errors++;
        if (lost(e as Error) && mode === "crash") {
          // Whether it committed: its own row in the log says.
          if (txid) aborted.delete(txid);
          await serverUp();
          const done = (await pg`select 1 from ${pg(`${p}_log`)} where n = ${id}`).length > 0;
          if (done && txid) await committed(txid, entry);
          else if (txid) (BigInt(txid) >= (await nextXid()) ? reissuable : aborted).add(txid);
        } else if (!expected(e as Error)) fail("a write failed", null, { statement: entry.statements.at(-1), error: (e as Error).message });
        await c.unsafe("rollback").catch(() => {});
        c.release();
      }
    };
    /** One transaction held open, ended: committed, or rolled back. */
    const resolve = async (which: Pending) => {
      pending.splice(pending.indexOf(which), 1);
      const commit = which.kind === "held" || r.chance(0.8);
      try {
        if (which.kind === "prepared") {
          which.entry.statements.push(`${commit ? "commit" : "rollback"} prepared '${which.gid}'`);
          await admin.query(`${commit ? "commit" : "rollback"} prepared '${which.gid}'`);
        } else if (which.kind === "held") {
          await admin.query("select pg_cancel_backend($1)", [which.pid]);
          const outcome = await which.commit;
          if (outcome !== "committed") throw outcome as Error;
        } else {
          which.entry.statements.push(commit ? "commit" : "rollback");
          await which.c.unsafe(commit ? "commit" : "rollback");
        }
      } catch (e) {
        fail("ending a held transaction failed", null, { entry: which.entry, error: (e as Error).message });
      }
      which.c.release();
      for (const x of which.ids) pendingIds.delete(x);
      if (commit) await committed(which.txid, which.entry);
      else {
        aborted.add(which.txid);
        which.entry.outcome = "rolled back";
        stats.rollbacks++;
      }
    };

    // Watches begun and not yet given their first result, which a held commit holds back.
    const watching: Promise<Rewatched | undefined>[] = [];
    for (let round = 0; round < Number(args.rounds); round++) {
      for (let step = 0; step < Number(args.steps); step++) {
        const kind = ["prepared", "held", "overflow"].includes(mode) && pending.length < 4 && r.chance(0.3) ? (mode as "prepared" | "held" | "overflow") : "plain";
        if (mode === "crash" && r.chance(0.12)) {
          // The worker killed while the next transaction is on its way, or while the last is being decoded.
          const at = r.int(40);
          // One that lands while the server is still recovering from the last finds no worker to kill.
          setTimeout(() => void crash().catch(() => {}), at);
        }
        if (r.chance(0.08)) watching.push(rewatch(r.pick(lives)));
        await transaction(kind);
        if (pending.length && r.chance(0.3)) await resolve(r.pick(pending));
        if (!pending.length) for (const w of await Promise.all(watching.splice(0))) adopt(w);
        if (mode === "chaos" && r.chance(0.15)) {
          if (r.chance(0.5)) await terminate();
          else for (let i = 0; i < 3; i++) {
            await cancel();
            await sleep(r.int(20));
          }
        }
        if (mode === "crash" && r.chance(0.08)) for (let i = 0; i < 3; i++) {
          await cancel();
          await sleep(r.int(20));
        }
        if (mode === "crash") await serverUp();
        for (const t of lives) if (!ended(t)) look(t);
        // Now and then every result is caught up while nothing is held, and must be the latest state; or one awaits the last commit by its txid.
        if (!pending.length && r.chance(0.1)) await settle(`round ${round} step ${step}`, true);
        else if (!pending.length && r.chance(0.15) && log.at(-1)?.outcome === "committed") {
          const t = r.pick(lives);
          const txid = log.at(-1)!.txid ?? [...commitIndex.entries()].find(([, c]) => c === k)?.[0];
          if (t && !t.ended && txid) {
            try {
              await t.live.awaitTxId(txid, { timeout: Number(args["sync-timeout"]) });
              look(t);
              if (canon(t.live.data) !== t.texts.get(t.hist[k]!)) {
                await sleep(500);
                if (canon(t.live.data) !== t.texts.get(t.hist[k]!)) fail("after awaitTxId() the result is not that commit's", t, { txid, commit: k, live: t.live.data, latest: t.texts.get(t.hist[k]!) });
              }
            } catch (e) {
              if (!ended(t) && !lost(e as Error)) {
                // A commit a crash took back: the wait outlasts the restart, and Postgres then says it rolled back, or that its xid is in the future.
                if (mode === "crash") await serverUp();
                if (commitIndex.has(txid)) fail("awaitTxId() failed", t, (e as Error).message);
              }
            }
          }
        }
      }
      while (pending.length) await resolve(r.pick(pending));
      for (const w of await Promise.all(watching.splice(0))) adopt(w);
      await settle(`round ${round}`, true);
      await tally.read(admin);
      console.log(`seed ${seed} round ${round}: ${JSON.stringify(stats)} failures ${failures.length}`);
    }
  };

  const runInvariants = async () => {
    const tx = invariantGrammar(p);
    let writing = true;
    const writer = async (w: number) => {
      const rw = prng(seed * 104729 + w * 31);
      for (let i = 0; i < Number(args.steps); i++) {
        const id = ++n;
        const entry: (typeof log)[number] = { n: id, outcome: "running", statements: [] };
        log.push(entry);
        let c: Awaited<ReturnType<typeof pg.reserve>>;
        try {
          c = await pg.reserve();
        } catch (e) {
          if (!lost(e as Error)) throw e;
          await sleep(200);
          continue;
        }
        let subtransaction = false;
        const run = async (s: string) => {
          if (trap(subtransaction, s)) {
            stats.spared++;
            s = "select 1";
          }
          subtransaction ||= /^savepoint /.test(s);
          entry.statements.push(s);
          return (await c.unsafe(s)) as unknown as Row[];
        };
        let txid: string | undefined;
        let prepared: string | undefined;
        try {
          await run("begin");
          const heldBack = mode === "held" && rw.chance(0.3);
          if (heldBack) await run("set local synchronous_commit = on");
          else if (rw.chance(0.15)) await run("set local synchronous_commit = off");
          txid = ((await run("select pg_current_xact_id()::text as x"))[0] as { x: string }).x;
          const many = mode === "overflow" && rw.chance(0.4) ? 66 + rw.int(20) : rw.chance(0.3) ? 2 + rw.int(3) : 1;
          for (let s = 0; s < many; s++) {
            if (many > 1) await run(`savepoint s${s}`);
            await rw.pick(tx)(rw, run);
            if (many > 1) await run(rw.chance(0.15) ? `rollback to savepoint s${s}` : `release savepoint s${s}`);
            if (mode === "overflow" && many > 10 && s === 40) await sleep(rw.int(40));
          }
          if (rw.chance(0.08)) {
            await run("rollback");
            aborted.add(txid);
            entry.outcome = "rolled back";
            stats.rollbacks++;
          } else if (mode === "prepared" && preparedGids.length + preparing < maxPrepared && rw.chance(0.35)) {
            prepared = `${p}_${id}`;
            preparing++;
            await run(`prepare transaction '${prepared}'`).finally(() => preparing--);
            stats.prepared++;
            entry.outcome = "pending";
            preparedGids.push({ gid: prepared, txid, entry });
          } else {
            if (heldBack) stats.held++;
            await run("commit");
            await committed(txid, entry);
          }
        } catch (e) {
          if (txid) aborted.add(txid);
          entry.outcome = `failed: ${(e as Error).message}`;
          stats.errors++;
          if (lost(e as Error)) {
            // Lost with the server: whether it committed is not known, so it names nothing either way.
            if (txid) aborted.delete(txid);
            if (mode === "crash" || mode === "chaos") await serverUp().catch(() => {});
            else fail("a write lost the server", null, { statement: entry.statements.at(-1), error: (e as Error).message });
          } else if (!expected(e as Error)) fail("a write failed", null, { statement: entry.statements.at(-1), error: (e as Error).message });
          await c.unsafe("rollback").catch(() => {});
        }
        c.release();
      }
    };
    const preparedGids: { gid: string; txid: string; entry: (typeof log)[number] }[] = [];
    // Those being prepared or ended, which the server counts until they finish: with those held, never more than it allows.
    let preparing = 0;
    const resolvePrepared = async (rr: Rng) => {
      const which = preparedGids.splice(rr.int(preparedGids.length), 1)[0]!;
      const commit = rr.chance(0.8);
      which.entry.statements.push(`${commit ? "commit" : "rollback"} prepared '${which.gid}'`);
      preparing++;
      await admin.query(`${commit ? "commit" : "rollback"} prepared '${which.gid}'`).finally(() => preparing--);
      if (commit) await committed(which.txid, which.entry);
      else {
        aborted.add(which.txid);
        which.entry.outcome = "rolled back";
        stats.rollbacks++;
      }
    };
    const releaseHeld = async (rr: Rng, all: boolean) => {
      const waiting = (await admin.query<{ pid: number }>("select pid from pg_stat_activity where wait_event = 'SyncRep' and datname = current_database()")) as { pid: number }[];
      if (!waiting.length) return 0;
      const go = all ? waiting : [rr.pick(waiting)];
      for (const w of go) await admin.query("select pg_cancel_backend($1)", [w.pid]);
      return waiting.length;
    };
    for (let round = 0; round < Number(args.rounds); round++) {
      writing = true;
      const rr = prng(seed * 31337 + round);
      const writers = Array.from({ length: Number(args.writers) }, (_, w) => writer(w + round * 100));
      // What runs beside the writers, by the mode: transactions resolved, commits let go, the worker interrupted.
      const beside = (async () => {
        while (writing) {
          await sleep(10 + rr.int(60));
          if (mode === "prepared" && preparedGids.length && rr.chance(0.5)) await resolvePrepared(rr);
          if (mode === "held" && rr.chance(0.5)) await releaseHeld(rr, false);
          if (rr.chance(0.1)) adopt(await rewatch(rr.pick(lives)));
          if (mode === "chaos" && rr.chance(0.08)) await (rr.chance(0.4) ? terminate() : cancel());
          if (mode === "crash" && rr.chance(0.04)) {
            await crash();
            await serverUp().catch(() => {});
          } else if (mode === "crash" && rr.chance(0.04)) await cancel();
        }
      })();
      // Held commits block the writers behind their locks: they are let go until the writers are done.
      const done = Promise.all(writers);
      if (mode === "held") {
        let finished = false;
        void done.then(() => (finished = true));
        while (!finished) {
          await sleep(100);
          await releaseHeld(rr, rr.chance(0.2));
        }
      }
      await done;
      writing = false;
      await beside;
      while (preparedGids.length) await resolvePrepared(rr);
      if (mode === "held") while ((await releaseHeld(rr, true)) > 0) await sleep(50);
      if (mode === "crash") await serverUp();
      await settle(`round ${round}`, true);
      await tally.read(admin);
      console.log(`seed ${seed} round ${round}: ${JSON.stringify(stats)} failures ${failures.length}`);
    }
  };

  try {
    if (oracle === "serial") await runSerial();
    else await runInvariants();
  } finally {
    await cleanUp();
  }
  await tally.read(admin);
  await Promise.all(lives.map((t) => t.live.close().catch(() => {})));
  await client.end();
  await pg.end({ timeout: 5 });
  for (const s of dropSchema(p)) await admin.query(s).catch(() => {});
  await admin.end();
  if (args.log) {
    const state = scanServer(args.log, logStart, startedAt);
    for (const t of [...state.traps, ...state.signals.filter((x) => !(mode === "crash" && /signal 9/.test(x))), ...state.sanitizer, ...state.probation, ...state.mismatches]) {
      failures.push(t);
      console.log(`SERVER: ${t}`);
    }
  }
  const counted = { deltas: tally.total.deltas ?? 0, families: tally.total.families ?? 0, reruns: tally.total.reruns ?? 0 };
  // Commits that changed a result and that no batch of it named: a run names only what it decoded, so this counts, and fails nothing.
  if (oracle === "serial") for (const t of lives) for (const [x, c] of commitIndex) if (t.hist[c] !== t.hist[c - 1] && !t.named.has(x)) stats.unnamed++;
  console.log(`seed ${seed}: ${JSON.stringify({ ...stats, ...counted })}; ${failures.length} failures`);
  totals.seeds++;
  for (const key of Object.keys(stats) as (keyof typeof stats)[]) if (key in totals) (totals as Record<string, number>)[key] += stats[key];
  totals.deltas += counted.deltas;
  totals.families += counted.families;
  totals.reruns += counted.reruns;
  return failures.length;
};

// The serial oracle's schema: accounts in groups with owners, each with a TOASTed value at times; items of accounts, under row-level security; pairs.
const serialSchema = (p: string) => `
drop table if exists ${p}_acc, ${p}_own, ${p}_item, ${p}_pr, ${p}_log cascade;
create table ${p}_acc (id int primary key, grp int not null, owner int not null, bal int not null, note text, big text);
alter table ${p}_acc alter big set storage external;
create index on ${p}_acc (grp);
create index on ${p}_acc (owner);
create index on ${p}_acc (bal);
create table ${p}_own (id int primary key, name text not null);
create table ${p}_item (id int primary key, acc int not null, k int not null);
create index on ${p}_item (acc);
create table ${p}_pr (id int primary key, twin int not null, grp int not null);
create index on ${p}_pr (grp);
create table ${p}_log (n int primary key);
alter table ${p}_item enable row level security;
create policy mine on ${p}_item using (k::text = current_setting('app.user', true));
do $$ begin if not exists (select from pg_roles where rolname = 'hs_user') then create role hs_user; end if; end $$;
grant select on ${p}_acc, ${p}_own, ${p}_item, ${p}_pr to hs_user;
insert into ${p}_own select i, 'o' || i from generate_series(0, 4) i;
insert into ${p}_acc select i, i % 8, i % 5, 100, 'n' || i, case when i % 10 = 0 then repeat(md5(i::text), 300) end from generate_series(1, 80) i;
insert into ${p}_item select i, 1 + i % 40, i % 4 from generate_series(1, 60) i;
insert into ${p}_pr select i, case when i % 2 = 0 then i + 1 else i - 1 end, (i / 2) % 4 from generate_series(2, 41) i;
analyze ${p}_acc, ${p}_own, ${p}_item, ${p}_pr;
`;

/** The tables --tables makes unlogged and tracked, or gives a loss window, by oracle. The serial oracle's log stays logged, and in `loss-window` has a window too, so that a commit writing it waits no more than one writing the rest. */
const persisted: Record<string, Record<string, string[]>> = {
  serial: { unlogged: ["acc", "own", "item", "pr"], mixed: ["acc", "item"], "loss-window": ["acc", "own", "item", "pr", "log"] },
  invariants: { unlogged: ["led", "own", "pr", "par", "kid"], mixed: ["led", "pr", "kid"], "loss-window": ["led", "own", "pr", "par", "kid"] },
};
/** The serial oracle's log is written only where something reads it: a crash, a commit held back, and `logged` and `loss-window`, as before --tables. */
const logEach = tables === "logged" || tables === "loss-window" || mode === "crash";
/** A schema's statements, its tables as --tables has them. */
const withTables = (schema: string, p: string, seed: number): string[] => {
  const statements = schema.split(/;\n/).filter((s) => s.trim());
  const names = persisted[oracle]![tables];
  if (!names) return statements;
  if (tables === "loss-window") return [...statements, ...names.map((t, i) => `select kyber.loss_window('${p}_${t}', '${1 + ((seed * 7 + i * 13) % 50)} ms')`)];
  const unlogged = new RegExp(`^create table (${p}_(?:${names.join("|")})) `, "m");
  return [...statements.map((s) => s.replace(unlogged, "create unlogged table $1 ")), ...names.map((t) => `select kyber.track('${p}_${t}')`)];
};

const dropSchema = (p: string) => [`drop table if exists ${p}_acc, ${p}_own, ${p}_item, ${p}_pr, ${p}_log, ${p}_led, ${p}_par, ${p}_kid cascade`];

const generic = { plan_cache_mode: "force_generic_plan" };
/** The serial oracle's live queries: lists the delta path takes, many times over, and shapes it does not. Columns not keys are text, so that two states compare as Postgres prints them. */
const serialSpecs = (p: string): Spec[] => {
  const each = (name: string, text: string, values: unknown[][], identity?: Identity): Spec[] => values.map((params, i) => ({ name: `${name}.${i}`, text, params, identity }));
  const groups = Array.from({ length: 8 }, (_, g) => [g]);
  return [
    ...each("group", `select id, bal::text as bal, note from ${p}_acc where grp = $1::int order by id`, groups),
    ...each("group generic", `select id, grp::text as grp, bal::text as bal from ${p}_acc where grp = $1::int order by id`, groups, { settings: generic }),
    { name: "all", text: `select id, grp::text as grp, bal::text as bal, owner::text as owner from ${p}_acc order by id` },
    { name: "toast", text: `select id, big from ${p}_acc where big is not null order by id` },
    { name: "toast group", text: `select id, big, bal::text as bal from ${p}_acc where grp = $1::int order by id`, params: [0] },
    { name: "sums", text: `select grp, count(*)::int as n, sum(bal)::text as s from ${p}_acc group by grp order by grp` },
    { name: "total", text: `select count(*)::int as n, coalesce(sum(bal), 0)::text as s from ${p}_acc` },
    { name: "top", text: `select id, bal::text as bal from ${p}_acc order by bal desc, id limit 5` },
    ...each("rich", `select id, bal::text as bal from ${p}_acc where bal > $1::int order by id`, [[100], [104]]),
    ...each("owned", `select a.id, o.name, a.bal::text as bal from ${p}_acc a join ${p}_own o on o.id = a.owner where a.grp = $1::int order by a.id`, [[1], [2], [3]]),
    ...each("items", `select id, k::text as k from ${p}_item where acc = $1::int order by id`, [[1], [2], [3], [4], [5]]),
    ...each("counted", `select a.id, (select count(*)::int from ${p}_item i where i.acc = a.id) as n from ${p}_acc a where a.grp = $1::int order by a.id`, [[1], [2]]),
    ...each("joined", `select a.id, i.id as item from ${p}_acc a left join ${p}_item i on i.acc = a.id where a.grp = $1::int order by a.id, i.id nulls first`, [[3], [4]]),
    ...each("pairs", `select id, twin::text as twin from ${p}_pr where grp = $1::int order by id`, [[0], [1], [2], [3]]),
    { name: "owners", text: `select owner, array_agg(id order by id)::text as ids from ${p}_acc group by owner order by owner` },
    ...Array.from({ length: 4 }, (_, u) => ({ name: `mine.${u}`, text: `select id, acc::text as acc from ${p}_item order by id`, identity: { role: "hs_user", settings: { "app.user": String(u) } } })),
  ];
};

/** The serial oracle's statements; `alone` keeps to one row by id at a time, for a transaction held open, whose ids the others then keep away from. */
const serialGrammar = (r: Rng, p: string, held: Set<string>) => {
  const free = (table: string, lo: number, hi: number) => {
    for (let i = 0; i < 50; i++) {
      const id = lo + r.int(hi - lo);
      if (!held.has(`${table}:${id}`)) return id;
    }
    return hi + 1000 + r.int(100000);
  };
  const acc = () => free("acc", 1, 130);
  const freeRange = (table: string, lo: number, hi: number, n: number) => {
    for (let i = 0; i < 50; i++) {
      const a = lo + r.int(hi - lo);
      if (Array.from({ length: n }, (_, j) => a + j).every((x) => !held.has(`${table}:${x}`))) return a;
    }
    return 100000 + r.int(100000);
  };
  type S = { sql: string; ids: string[] };
  const one: (() => S)[] = [
    () => {
      const a = acc();
      return { sql: `update ${p}_acc set bal = bal + ${r.int(11) - 5} where id = ${a}`, ids: [`acc:${a}`] };
    },
    () => {
      const a = acc();
      const b = acc();
      const d = 1 + r.int(9);
      return { sql: `update ${p}_acc set bal = bal + case when id = ${a} then ${-d} else ${d} end where id in (${a}, ${b})`, ids: [`acc:${a}`, `acc:${b}`] };
    },
    () => {
      const a = acc();
      return { sql: `update ${p}_acc set grp = ${r.int(8)} where id = ${a}`, ids: [`acc:${a}`] };
    },
    () => {
      const a = acc();
      return { sql: `update ${p}_acc set note = 'n${r.int(1000)}' where id = ${a}`, ids: [`acc:${a}`] };
    },
    () => {
      const a = acc();
      return { sql: `update ${p}_acc set big = ${r.chance(0.3) ? "null" : `repeat(md5('${r.int(1000)}'), ${r.pick([1, 300, 900])})`} where id = ${a}`, ids: [`acc:${a}`] };
    },
    () => {
      const a = acc();
      return { sql: `insert into ${p}_acc values (${a}, ${r.int(8)}, ${r.int(5)}, ${90 + r.int(20)}, 'i${r.int(100)}', ${r.chance(0.2) ? `repeat(md5('${r.int(9)}'), 300)` : "null"}) on conflict (id) do update set bal = excluded.bal, grp = excluded.grp`, ids: [`acc:${a}`] };
    },
    () => {
      const a = acc();
      return { sql: `delete from ${p}_acc where id = ${a}`, ids: [`acc:${a}`] };
    },
    () => {
      const a = acc();
      const b = acc();
      return { sql: `update ${p}_acc set id = ${b} where id = ${a} and not exists (select 1 from ${p}_acc where id = ${b})`, ids: [`acc:${a}`, `acc:${b}`] };
    },
    () => {
      const a = acc();
      return { sql: `update ${p}_acc set grp = grp where id = ${a}`, ids: [`acc:${a}`] };
    },
    () => {
      const i = free("item", 1, 90);
      return { sql: `insert into ${p}_item values (${i}, ${1 + r.int(45)}, ${r.int(5)}) on conflict (id) do update set acc = excluded.acc, k = excluded.k`, ids: [`item:${i}`] };
    },
    () => {
      const i = free("item", 1, 90);
      return { sql: `update ${p}_item set acc = ${1 + r.int(45)} where id = ${i}`, ids: [`item:${i}`] };
    },
    () => {
      const i = free("item", 1, 90);
      return { sql: `update ${p}_item set k = ${r.int(5)} where id = ${i}`, ids: [`item:${i}`] };
    },
    () => {
      const i = free("item", 1, 90);
      return { sql: `delete from ${p}_item where id = ${i}`, ids: [`item:${i}`] };
    },
    () => {
      const o = free("own", 0, 5);
      return { sql: `update ${p}_own set name = 'o${r.int(100)}' where id = ${o}`, ids: [`own:${o}`] };
    },
    () => {
      const a = 2 * free("pr", 1, 30);
      if (held.has(`pr:${a}`) || held.has(`pr:${a + 1}`)) return { sql: "select 1", ids: [] };
      return { sql: `insert into ${p}_pr values (${a}, ${a + 1}, ${r.int(4)}), (${a + 1}, ${a}, ${r.int(4)}) on conflict do nothing`, ids: [`pr:${a}`, `pr:${a + 1}`] };
    },
    () => {
      const a = 2 * free("pr", 1, 30);
      if (held.has(`pr:${a + 1}`)) return { sql: "select 1", ids: [] };
      return { sql: `delete from ${p}_pr where id in (${a}, ${a + 1})`, ids: [`pr:${a}`, `pr:${a + 1}`] };
    },
    () => {
      const a = 2 * free("pr", 1, 30);
      if (held.has(`pr:${a + 1}`)) return { sql: "select 1", ids: [] };
      return { sql: `update ${p}_pr set grp = ${r.int(4)} where id in (${a}, ${a + 1})`, ids: [`pr:${a}`, `pr:${a + 1}`] };
    },
  ];
  // Many rows at once; rows a held transaction locked are passed over, and inserts keep to ids none holds.
  const many: (() => S)[] = [
    () => ({ sql: `update ${p}_acc set bal = bal + 1 where id in (select id from ${p}_acc where grp = ${r.int(8)} for update skip locked)`, ids: [] }),
    () => ({ sql: `delete from ${p}_acc where id in (select id from ${p}_acc where grp = ${r.int(8)} and id % 4 = ${r.int(4)} for update skip locked)`, ids: [] }),
    () => {
      const a = freeRange("acc", 1, 126, 4);
      return { sql: `insert into ${p}_acc select i, i % 8, i % 5, 100, 'm' || i, null from generate_series(${a}, ${a + 3}) i on conflict do nothing`, ids: [] };
    },
    () => ({ sql: `update ${p}_acc set grp = (grp + 1) % 8 where id in (select id from ${p}_acc where grp = ${r.int(8)} and id % 3 = ${r.int(3)} for update skip locked)`, ids: [] }),
    () => ({ sql: `update ${p}_item set k = (k + 1) % 4 where id in (select id from ${p}_item where acc < ${r.int(45)} for update skip locked)`, ids: [] }),
    () => ({ sql: `update ${p}_acc set big = repeat(md5(id::text || '${r.int(9)}'), 300) where id in (select id from ${p}_acc where grp = ${r.int(8)} for update skip locked)`, ids: [] }),
  ];
  return (alone: boolean): S => (!alone && r.chance(0.3) ? r.pick(many)() : r.pick(one)());
};

// The concurrent oracle's schema: a ledger of 48 accounts in 6 groups of 8, each group summing to 800; owners; pairs; parents counting their children.
const invariantSchema = (p: string) => `
drop table if exists ${p}_led, ${p}_own, ${p}_pr, ${p}_par, ${p}_kid cascade;
create table ${p}_led (id int primary key, grp int not null, owner int not null, bal int not null);
create index on ${p}_led (grp);
create index on ${p}_led (bal);
create table ${p}_own (id int primary key, name text not null);
create table ${p}_pr (id int primary key, twin int not null, grp int not null);
create index on ${p}_pr (grp);
create table ${p}_par (id int primary key, n int not null);
create table ${p}_kid (id int primary key, par int not null);
create index on ${p}_kid (par);
alter table ${p}_led enable row level security;
create policy mine on ${p}_led using (owner::text = current_setting('app.user', true));
do $$ begin if not exists (select from pg_roles where rolname = 'hs_user') then create role hs_user; end if; end $$;
grant select on ${p}_led, ${p}_own to hs_user;
insert into ${p}_own select i, 'o' || i from generate_series(0, 3) i;
insert into ${p}_led select i, i % 6, i % 4, 100 from generate_series(1, 48) i;
insert into ${p}_pr select i, case when i % 2 = 0 then i + 1 else i - 1 end, (i / 2) % 4 from generate_series(2, 41) i;
insert into ${p}_par select i, 5 from generate_series(1, 6) i;
insert into ${p}_kid select i, 1 + i % 6 from generate_series(1, 30) i;
analyze ${p}_led, ${p}_own, ${p}_pr, ${p}_par, ${p}_kid;
`;

const sum = (rows: Row[], c: string) => rows.reduce((a, x) => a + Number(x[c]), 0);
/** The concurrent oracle's live queries, each with what any state of it must hold. */
const invariantSpecs = (p: string): Spec[] => {
  const group = (rows: Row[]) => (rows.length !== 8 ? `${rows.length} accounts in a group, not 8` : sum(rows, "bal") !== 800 ? `a group sums to ${sum(rows, "bal")}, not 800` : undefined);
  const twins = (rows: Row[]) => {
    const ids = new Map(rows.map((x) => [Number(x.id), x]));
    for (const x of rows) {
      const t = ids.get(Number(x.twin));
      if (!t) return `${x.id} is here without its twin ${x.twin}`;
      if (Number(t.twin) !== Number(x.id)) return `${x.id}'s twin ${x.twin} names ${t.twin}`;
      if ("grp" in x && t.grp !== x.grp) return `${x.id} and its twin are in groups ${x.grp} and ${t.grp}`;
    }
    return undefined;
  };
  const each = (name: string, text: string, values: unknown[][], check: Spec["check"], identity?: Identity): Spec[] => values.map((params, i) => ({ name: `${name}.${i}`, text, params, identity, check }));
  const groups = Array.from({ length: 6 }, (_, g) => [g]);
  return [
    { name: "total", text: `select sum(bal)::int as s, count(*)::int as n from ${p}_led`, check: (rows) => (rows[0]?.s !== 4800 || rows[0]?.n !== 48 ? `total ${rows[0]?.s} over ${rows[0]?.n} accounts` : undefined) },
    { name: "groups", text: `select grp, sum(bal)::int as s, count(*)::int as n from ${p}_led group by grp order by grp`, check: (rows) => (rows.length !== 6 || rows.some((x) => x.s !== 800 || x.n !== 8) ? `groups ${JSON.stringify(rows)}` : undefined) },
    { name: "having", text: `select grp from ${p}_led group by grp having sum(bal) = 800 order by grp`, check: (rows) => (rows.length !== 6 ? `${rows.length} groups sum to 800` : undefined) },
    { name: "top", text: `select id, bal, (sum(bal) over ())::int as t from ${p}_led order by bal desc, id limit 5`, check: (rows) => (rows.length !== 5 || rows.some((x) => x.t !== 4800) ? `top ${JSON.stringify(rows)}` : undefined) },
    {
      name: "ledger",
      text: `select id, grp, bal from ${p}_led order by id`,
      check: (rows) => {
        if (rows.length !== 48) return `${rows.length} accounts`;
        for (let g = 0; g < 6; g++) {
          const why = group(rows.filter((x) => x.grp === g));
          if (why) return `group ${g}: ${why}`;
        }
        return undefined;
      },
    },
    ...each("group", `select id, bal from ${p}_led where grp = $1::int order by id`, groups, group),
    ...each("group generic", `select id, bal from ${p}_led where grp = $1::int order by id`, groups, group, { settings: generic }),
    ...each("group ranged", `select id, bal, grp from ${p}_led where grp = $1::int and bal > -100000 order by id`, groups, group),
    ...each("owned", `select l.id, l.bal, o.name from ${p}_led l join ${p}_own o on o.id = l.owner where l.grp = $1::int order by l.id`, groups, group),
    ...each("pairs", `select id, twin from ${p}_pr where grp = $1::int order by id`, [[0], [1], [2], [3]], twins),
    { name: "all pairs", text: `select id, twin, grp from ${p}_pr order by id`, check: twins },
    { name: "parents", text: `select p.id, p.n, (select count(*)::int from ${p}_kid k where k.par = p.id) as c from ${p}_par p order by p.id`, check: (rows) => (rows.length !== 6 ? `${rows.length} parents` : rows.find((x) => x.n !== x.c) ? `parent ${JSON.stringify(rows.find((x) => x.n !== x.c))}` : undefined) },
    ...each(
      "children",
      `select k.id, p.n from ${p}_kid k join ${p}_par p on p.id = k.par where k.par = $1::int order by k.id`,
      [[1], [2], [3], [4], [5], [6]],
      (rows) => (rows.some((x) => x.n !== rows.length) ? `${rows.length} children of a parent counting ${JSON.stringify(rows.map((x) => x.n))}` : undefined),
    ),
    ...each(
      "parent",
      `select p.id, p.n, k.id as kid from ${p}_par p left join ${p}_kid k on k.par = p.id where p.id = $1::int order by k.id nulls first`,
      [[1], [2], [3], [4], [5], [6]],
      (rows) => (rows.length === 0 ? "no parent" : rows[0]!.kid === null ? (rows.length !== 1 || rows[0]!.n !== 0 ? `no children, counting ${rows[0]!.n}` : undefined) : rows.some((x) => x.n !== rows.length) ? `${rows.length} children, counting ${rows[0]!.n}` : undefined),
    ),
    ...Array.from({ length: 4 }, (_, o) => ({
      name: `mine.${o}`,
      text: `select id, owner from ${p}_led order by id`,
      identity: { role: "hs_user", settings: { "app.user": String(o) } },
      check: (rows: Row[]) => (rows.some((x) => x.owner !== o) ? `another owner's account under row-level security for ${o}` : undefined),
    })),
  ];
};

type Run = (s: string) => Promise<Row[]>;
/** The concurrent oracle's transactions: each keeps every invariant, whatever runs beside it. */
const invariantGrammar = (p: string): ((r: Rng, run: Run) => Promise<void>)[] => {
  const lockOne = async (r: Rng, run: Run) => (await run(`select id, grp, bal from ${p}_led where id = (select id from ${p}_led order by random() limit 1) for update skip locked`))[0] as { id: number; grp: number; bal: number } | undefined;
  return [
    // A transfer within a group, in two statements.
    async (r, run) => {
      const a = await lockOne(r, run);
      if (!a) return;
      const [b] = (await run(`select id from ${p}_led where grp = ${a.grp} and id <> ${a.id} order by random() limit 1 for update skip locked`)) as { id: number }[];
      if (!b) return;
      const d = 1 + r.int(30);
      await run(`update ${p}_led set bal = bal - ${d} where id = ${a.id}`);
      await run(`update ${p}_led set bal = bal + ${d} where id = ${b.id}`);
    },
    // In one statement.
    async (r, run) => {
      const a = await lockOne(r, run);
      if (!a) return;
      const [b] = (await run(`select id from ${p}_led where grp = ${a.grp} and id <> ${a.id} order by random() limit 1 for update skip locked`)) as { id: number }[];
      if (!b) return;
      const d = 1 + r.int(30);
      await run(`update ${p}_led set bal = bal + case when id = ${a.id} then ${-d} else ${d} end where id in (${a.id}, ${b.id})`);
    },
    // Two accounts of two groups trade places, balances and all: each moves between groups, and each group's sum and count stay.
    async (r, run) => {
      const a = await lockOne(r, run);
      if (!a) return;
      const [b] = (await run(`select id, grp, bal from ${p}_led where grp <> ${a.grp} order by random() limit 1 for update skip locked`)) as { id: number; grp: number; bal: number }[];
      if (!b) return;
      await run(`update ${p}_led set grp = case when id = ${a.id} then ${b.grp} else ${a.grp} end, bal = case when id = ${a.id} then ${b.bal} else ${a.bal} end where id in (${a.id}, ${b.id})`);
    },
    // A key changes.
    async (r, run) => {
      const a = await lockOne(r, run);
      if (!a) return;
      await run(`update ${p}_led set id = ${100 + r.int(400)} where id = ${a.id}`);
    },
    // Up to four accounts of a group, amounts summing to nothing.
    async (r, run) => {
      const rows = (await run(`select id from ${p}_led where grp = ${r.int(6)} order by random() limit ${2 + r.int(3)} for update skip locked`)) as { id: number }[];
      if (rows.length < 2) return;
      const d = rows.map(() => r.int(41) - 20);
      d[d.length - 1] = -d.slice(0, -1).reduce((a, x) => a + x, 0);
      await run(`update ${p}_led set bal = bal + v.d from (values ${rows.map((x, i) => `(${x.id}, ${d[i]})`).join(", ")}) v(id, d) where ${p}_led.id = v.id`);
    },
    // A broken write, rolled back to a savepoint.
    async (r, run) => {
      const a = await lockOne(r, run);
      if (!a) return;
      await run("savepoint broken");
      await run(`update ${p}_led set bal = bal + 1000 where id = ${a.id}`);
      await run(`insert into ${p}_pr values (${1000 + r.int(1000)}, 0, ${r.int(4)}) on conflict do nothing`);
      await run("rollback to savepoint broken");
    },
    async (r, run) => {
      await run(`update ${p}_own set name = 'o${r.int(1000)}' where id = ${r.int(4)}`);
    },
    // A pair in, out or moved, in one statement or two, each under its pair's lock: under read committed, a delete of one twin and then the
    // other, around a commit that put the pair in, would leave the second alone, and the database itself would break the invariant.
    async (r, run) => {
      const a = 2 * (1 + r.int(40));
      const g = r.int(4);
      await run(`select pg_advisory_xact_lock(${a})`);
      if (r.chance(0.5)) await run(`insert into ${p}_pr values (${a}, ${a + 1}, ${g}), (${a + 1}, ${a}, ${g})`);
      else {
        await run(`insert into ${p}_pr values (${a + 1}, ${a}, ${g})`);
        await run(`insert into ${p}_pr values (${a}, ${a + 1}, ${g})`);
      }
    },
    async (r, run) => {
      const a = 2 * (1 + r.int(40));
      await run(`select pg_advisory_xact_lock(${a})`);
      if (r.chance(0.5)) await run(`delete from ${p}_pr where id in (${a}, ${a + 1})`);
      else {
        await run(`delete from ${p}_pr where id = ${a}`);
        await run(`delete from ${p}_pr where id = ${a + 1}`);
      }
    },
    async (r, run) => {
      const a = 2 * (1 + r.int(40));
      await run(`select pg_advisory_xact_lock(${a})`);
      await run(`update ${p}_pr set grp = ${r.int(4)} where id in (${a}, ${a + 1})`);
    },
    // A child born, gone or moved, its parents' counts with it.
    async (r, run) => {
      const par = 1 + r.int(6);
      await run(`insert into ${p}_kid values (${100 + r.int(400)}, ${par})`);
      await run(`update ${p}_par set n = n + 1 where id = ${par}`);
    },
    async (r, run) => {
      const [k] = (await run(`delete from ${p}_kid where id = (select id from ${p}_kid order by random() limit 1 for update skip locked) returning par`)) as { par: number }[];
      if (k) await run(`update ${p}_par set n = n - 1 where id = ${k.par}`);
    },
    async (r, run) => {
      const [k] = (await run(`select id, par from ${p}_kid where id = (select id from ${p}_kid order by random() limit 1) for update skip locked`)) as { id: number; par: number }[];
      if (!k) return;
      const to = 1 + r.int(6);
      if (to === k.par) return;
      await run(`select id from ${p}_par where id in (${k.par}, ${to}) order by id for update`);
      await run(`update ${p}_kid set par = ${to} where id = ${k.id}`);
      await run(`update ${p}_par set n = n - 1 where id = ${k.par}`);
      await run(`update ${p}_par set n = n + 1 where id = ${to}`);
    },
  ];
};

const firstSeed = Number(args.seed);
const began = Date.now();
for (let s = firstSeed; s < firstSeed + Number(args.seeds); s++) totalFailures += await runSeed(s);
const summary = { oracle, mode, tables, seeds: Number(args.seeds), from: firstSeed, failures: totalFailures, seconds: Math.round((Date.now() - began) / 1000), ...totals };
console.log(`summary ${JSON.stringify(summary)}`);
writeFileSync(join(args.out!, `summary-${oracle}-${mode}-${tables}-${firstSeed}.json`), JSON.stringify(summary, null, 1));
// A run in which no change took the delta path tested runs alone.
process.exit(totalFailures ? 1 : 0);
