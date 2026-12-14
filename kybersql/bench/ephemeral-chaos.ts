// Ephemeral state under load and under failure, on a cluster of this script's own: writers commit rows in pairs while
// live queries, keyed and not, watch them, and something goes wrong mid-load. Every delivered state is checked as it
// arrives, and every live query is held against a fresh run at each quiet point and at the end.
//
//   env -u NODE_COMPAT nub bench/ephemeral-chaos.ts --bin <postgres bin> --port <free port> [--preload] [--scenario a,b]
//     [--seconds 20] [--writers 8] [--rate 4000] [--rounds 3] [--out <file.jsonl>] [--keep]
//
// --rate caps the writers' commits a second between them (0 for none). Past what the worker decodes, it falls behind
// for good, and a live query subscribed then waits for it: that is capacity, which bench/ephemeral.ts measures.
//
// What a state is checked for as it arrives:
// - pairs: each transaction writes rows k and k + 1000 with one stamp, so a state holding one of them without the
//   other, or the two with different stamps, is half a transaction;
// - epochs: each row carries the epoch a sentinel unlogged table held when it was written, which a crash empties and
//   the script then fills with the next, so a state mixing two epochs is one no database was ever in, and a state of an
//   older epoch after a newer one has been shown is a state going back;
// - kept: with a loss window, each row's version only grows, and a crash may not take back a version a live query showed.
//
// Scenarios: load, crash, immediate, restart, worker, trigger, ddl, tracked-limits, coalesce, coalesce-limits,
// expiry, window-crash. A failure prints a line starting FAIL and makes the exit status 1.
import { execFileSync } from "node:child_process";
import { appendFileSync, readFileSync, rmSync } from "node:fs";
import { parseArgs } from "node:util";
import { type LiveQuery } from "../src/index.ts";
import { Postgres } from "../test/reference/index.ts";

const { values: args } = parseArgs({
  options: {
    bin: { type: "string" },
    port: { type: "string" },
    preload: { type: "boolean", default: false },
    scenario: { type: "string", default: "load,crash,immediate,restart,worker,trigger,ddl,tracked-limits,coalesce,coalesce-limits,expiry,window-crash" },
    seconds: { type: "string", default: "20" },
    writers: { type: "string", default: "8" },
    rate: { type: "string", default: "4000" },
    rounds: { type: "string", default: "3" },
    out: { type: "string" },
    keep: { type: "boolean", default: false },
  },
});
const bin = args.bin!;
const port = Number(args.port);
const dir = `/tmp/kyber-chaos-${port}`;
const env = { ...process.env, LANG: "en_US.UTF-8" };
const seconds = Number(args.seconds);
const writersN = Number(args.writers);
const rate = Number(args.rate);
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const now = () => performance.timeOrigin + performance.now();
const P = 1000;
let failures = 0;
let scenarioName = "";
const fail = (what: string, detail?: unknown) => {
  failures++;
  console.log(`FAIL [${scenarioName}] ${what}${detail === undefined ? "" : ` ${JSON.stringify(detail).slice(0, 2000)}`}`);
};
const note = (what: string, detail?: unknown) => console.log(`  [${scenarioName}] ${what}${detail === undefined ? "" : ` ${JSON.stringify(detail)}`}`);

// --- The cluster ---
const pgCtl = (...a: string[]) => execFileSync(`${bin}/pg_ctl`, ["-D", dir, ...a], { env, stdio: "ignore" });
const opts = `-p ${port} -k /tmp`;
const cluster = {
  url: (db = "chaos") => `postgres://postgres@127.0.0.1:${port}/${db}`,
  init() {
    rmSync(dir, { recursive: true, force: true });
    execFileSync(`${bin}/initdb`, ["-D", dir, "-U", "postgres", "--auth=trust", "-E", "UTF8", "--locale=C"], { env, stdio: "ignore" });
    const conf = [
      "wal_level = logical",
      "max_replication_slots = 20",
      "max_wal_senders = 20",
      "max_connections = 300",
      "max_prepared_transactions = 10",
      "max_worker_processes = 32",
      "kyber.sweep_interval = '100ms'",
      // A crash's recovery restarts every process, and this keeps it from restarting again in a loop of its own.
      "restart_after_crash = on",
      ...(args.preload ? ["shared_preload_libraries = 'kyber'"] : []),
    ];
    appendFileSync(`${dir}/postgresql.conf`, conf.map((l) => `${l}\n`).join(""));
    this.start();
  },
  start() {
    pgCtl("-o", opts, "-l", `${dir}.log`, "-w", "-t", "120", "start");
  },
  stop(mode: "fast" | "immediate") {
    pgCtl("-m", mode, "-w", "-t", "120", "stop");
  },
  restart() {
    pgCtl("-m", "fast", "-o", opts, "-l", `${dir}.log`, "-w", "-t", "120", "restart");
  },
  postmaster: () => Number(readFileSync(`${dir}/postmaster.pid`, "utf8").split("\n")[0]),
  psql: (db: string, sql: string) => execFileSync(`${bin}/psql`, ["-X", "-q", "-At", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-p", String(port), "-U", "postgres", "-d", db], { input: sql, env }).toString(),
  destroy() {
    try {
      this.stop("immediate");
    } catch {}
    if (!args.keep) rmSync(dir, { recursive: true, force: true });
  },
};
const lost = (e: unknown) => /connection|terminat|shutting down|recovery mode|not yet accepting|ECONNREFUSED|ECONNRESET|starting up|the database system is|CONNECTION_|write after end|EPIPE|Connection terminated|server closed/i.test(String((e as Error)?.message ?? e));
async function up(admin: Postgres, ms = 120_000) {
  const deadline = Date.now() + ms;
  for (;;) {
    try {
      await admin.query("select 1");
      return;
    } catch (e) {
      if (Date.now() > deadline) throw e;
      await sleep(200);
    }
  }
}

// --- The workload ---
type Kind = "unlogged" | "logged" | "window" | "coalesced";
type Row = { id: number; room: number; epoch: number; n: string; ver?: number };
type Watched = {
  name: string;
  text: string;
  params: unknown[];
  keyed: boolean;
  live?: LiveQuery<any[]>;
  ended?: string | undefined;
  batches: number;
  resynced: number;
  maxEpoch: number;
  /** The highest version of each key this query showed, for --window-crash. */
  shown: Map<number, number>;
  lastAt: number;
};

class Load {
  writer: Postgres;
  reader: Postgres;
  admin: Postgres;
  watched: Watched[] = [];
  running = false;
  paused = false;
  inflight = 0;
  stats = { commits: 0, errors: 0, lostErrors: 0, otherErrors: [] as string[], deletes: 0, rollbacks: 0 };
  tick = 0;
  db: string;
  kind: Kind;
  opts: { rooms?: number; keys?: number; hot?: number; deletes?: boolean; big?: number; versions?: boolean };
  constructor(db: string, kind: Kind, opts: Load["opts"] = {}) {
    this.db = db;
    this.kind = kind;
    this.opts = opts;
    this.writer = new Postgres(cluster.url(db), { max: writersN + 2 });
    this.reader = new Postgres(cluster.url(db), { max: 6 });
    this.admin = new Postgres(cluster.url(db), { max: 2 });
  }
  get rooms() {
    return this.opts.rooms ?? 8;
  }
  get keys() {
    return this.opts.keys ?? 300;
  }
  async setup() {
    const a = this.admin;
    await a.query("create extension if not exists kyber");
    await a.query("drop table if exists eph, sentinel");
    await a.query("create unlogged table sentinel (n int not null)");
    await a.query("insert into sentinel values (1)");
    await a.query(`create ${this.kind === "unlogged" ? "unlogged " : ""}table eph (id int primary key, room int not null, epoch int not null, n bigint not null, ver int not null default 1, v text)`);
    await a.query("create index on eph (room)");
    if (this.kind === "unlogged") await a.query("select kyber.track('eph')");
    if (this.kind === "window") await a.query("select kyber.loss_window('eph', '50 ms')");
    if (this.kind === "coalesced") await a.query("select kyber.loss_window('eph', '30 ms', coalesced => true)");
  }
  async watchAll() {
    const specs: Omit<Watched, "batches" | "resynced" | "maxEpoch" | "shown" | "lastAt">[] = [];
    specs.push({ name: "all", text: "select id, room, epoch, n::text as n, ver from eph order by id", params: [], keyed: true });
    for (let r = 0; r < this.rooms; r++) specs.push({ name: `room.${r}`, text: "select id, room, epoch, n::text as n, ver from eph where room = $1::int order by id", params: [r], keyed: true });
    for (let r = 0; r < 3; r++) specs.push({ name: `count.${r}`, text: "select count(*)::int as c, coalesce(sum(n), 0)::text as s, coalesce(min(epoch), 0) as lo, coalesce(max(epoch), 0) as hi from eph where room = $1::int", params: [r], keyed: false });
    specs.push({ name: "rooms", text: "select room, count(*)::int as c, sum(n)::text as s from eph group by room order by room", params: [], keyed: false });
    for (const s of specs) {
      const w: Watched = { ...s, batches: 0, resynced: 0, maxEpoch: 0, shown: new Map(), lastAt: 0 };
      this.watched.push(w);
      await this.watch(w);
    }
  }
  async watch(w: Watched) {
    w.ended = undefined;
    try {
      w.live = await this.reader.watch<any>(w.text, w.params, w.keyed ? { key: (r: Row) => r.id, onError: () => {} } : { onError: () => {} });
    } catch (e) {
      w.ended = `watch: ${(e as Error).message}`;
      return;
    }
    this.check(w, w.live.data, "first");
    void (async () => {
      try {
        for await (const b of w.live!.batches()) {
          w.batches++;
          w.lastAt = now();
          if (b.resynced) w.resynced++;
          this.check(w, b.value as any[], b.resynced ? "resynced" : "batch");
        }
      } catch (e) {
        w.ended = (e as Error).message;
      }
    })();
  }
  /** What any state of the table holds, whatever ran. */
  check(w: Watched, rows: any[], how: string) {
    if (w.name === "all" || w.name.startsWith("room.")) {
      const by = new Map<number, Row>(rows.map((r: Row) => [r.id, r]));
      const epochs = new Set<number>();
      for (const r of rows as Row[]) {
        epochs.add(r.epoch);
        const twin = by.get(r.id < P ? r.id + P : r.id - P);
        if (!twin) return fail("half a pair", { query: w.name, how, row: r });
        if (twin.n !== r.n) return fail("a pair with two stamps", { query: w.name, how, row: r, twin });
        if (this.opts.versions) {
          const v = Number(r.ver);
          if (v > (w.shown.get(r.id) ?? 0)) w.shown.set(r.id, v);
        }
      }
      if (epochs.size > 1) return fail("a state mixing epochs", { query: w.name, how, epochs: [...epochs] });
      const e = epochs.size ? [...epochs][0]! : w.maxEpoch;
      if (e < w.maxEpoch) return fail("a state of an older epoch after a newer one", { query: w.name, how, epoch: e, shown: w.maxEpoch });
      w.maxEpoch = Math.max(w.maxEpoch, e);
    } else if (w.name.startsWith("count.")) {
      const r = rows[0];
      if (r && (r.c % 2 !== 0 || BigInt(r.s) % 2n !== 0n)) return fail("an odd count or sum", { query: w.name, how, row: r });
      if (r && r.c > 0 && r.lo !== r.hi) return fail("a state mixing epochs", { query: w.name, how, row: r });
    } else if (w.name === "rooms") {
      for (const r of rows) if (r.c % 2 !== 0 || BigInt(r.s) % 2n !== 0n) return fail("an odd count or sum", { query: w.name, how, row: r });
    }
  }
  /** One writer: pairs upserted, sometimes deleted, sometimes rolled back to a savepoint. */
  async writer_(w: number) {
    let i = 0;
    const hot = this.opts.hot ?? 10;
    const every = rate > 0 ? (writersN * 1000) / rate : 0;
    let due = now();
    while (this.running) {
      if (this.paused) {
        await sleep(5);
        due = now();
        continue;
      }
      if (every) {
        due += every;
        const wait = due - now();
        if (wait > 1) await sleep(wait);
        else if (wait < -1000) due = now();
      }
      this.inflight++;
      const k = Math.random() < 0.3 ? 1 + ((w + i) % hot) : 1 + Math.floor(Math.random() * this.keys);
      const room = (k * 7 + this.tick) % this.rooms;
      const stamp = BigInt(w + 1) * 1_000_000_000n + BigInt(++i);
      // Rows that do not compress, so that they take their whole size in the tracked rows' shared memory.
      const big = this.opts.big ? `(select string_agg(md5(random()::text || g), '') from generate_series(1, ${this.opts.big}) g)` : "null";
      try {
        const r = Math.random();
        if (this.kind === "coalesced") {
          if (this.opts.deletes && r < 0.05) {
            await this.writer.transaction(async (tx) => {
              await tx.query("delete from eph where id = $1", [k]);
              await tx.query("delete from eph where id = $1", [k + P]);
            });
            this.stats.deletes++;
          } else {
            await this.writer.query(
              `insert into eph (id, room, epoch, n, v) select x, $2::int, (select n from sentinel), $3::bigint, ${big} from unnest(array[$1::int, $1::int + ${P}]) x on conflict (id) do update set room = excluded.room, epoch = excluded.epoch, n = excluded.n, ver = excluded.ver, v = excluded.v`,
              [k, room, String(stamp)],
            );
          }
        } else if (this.opts.deletes && r < 0.05) {
          await this.writer.query("delete from eph where id in ($1::int, $1::int + 1000)", [k]);
          this.stats.deletes++;
        } else if (r < 0.1) {
          await this.writer.transaction(async (tx) => {
            await tx.query(`insert into eph (id, room, epoch, n, v) select x, $2::int, (select n from sentinel), $3::bigint, ${big} from unnest(array[$1::int, $1::int + ${P}]) x on conflict (id) do update set room = excluded.room, epoch = excluded.epoch, n = excluded.n, ver = eph.ver + 1, v = excluded.v`, [k, room, String(stamp)]);
            await tx
              .transaction(async (sp) => {
                await sp.query("update eph set n = n + 1 where id = $1", [k]);
                throw new Error("rolled back");
              })
              .catch(() => {});
          });
          this.stats.rollbacks++;
        } else {
          await this.writer.query(
            `insert into eph (id, room, epoch, n, v) select x, $2::int, (select n from sentinel), $3::bigint, ${big} from unnest(array[$1::int, $1::int + ${P}]) x on conflict (id) do update set room = excluded.room, epoch = excluded.epoch, n = excluded.n, ver = eph.ver + 1, v = excluded.v`,
            [k, room, String(stamp)],
          );
        }
        this.stats.commits++;
      } catch (e) {
        this.stats.errors++;
        if (lost(e) || /null value in column "epoch"/.test((e as Error).message)) {
          this.stats.lostErrors++;
          await sleep(100);
        } else if (this.stats.otherErrors.length < 20) this.stats.otherErrors.push((e as Error).message);
      } finally {
        this.inflight--;
      }
    }
  }
  writers: Promise<void>[] = [];
  start() {
    this.running = true;
    this.writers = Array.from({ length: writersN }, (_, w) => this.writer_(w));
  }
  async stop() {
    this.running = false;
    await Promise.all(this.writers);
  }
  /** Writers held, every live query caught up and held against a fresh run. */
  async quiet(label: string, { allowEnded = false, settle = 0 } = {}) {
    this.paused = true;
    while (this.inflight > 0) await sleep(5);
    if (settle) await sleep(settle);
    let compared = 0;
    let differ = 0;
    for (const w of this.watched) {
      if (w.ended || !w.live) {
        if (!allowEnded) fail("a live query ended", { query: w.name, label, why: w.ended });
        continue;
      }
      let ok = false;
      for (let t = 0; t < 3 && !ok; t++) {
        try {
          await w.live.sync({ timeout: 30_000 });
          ok = true;
        } catch (e) {
          if (t === 2) fail("sync() failed", { query: w.name, label, error: (e as Error).message, status: w.live.status });
          else await sleep(1000);
        }
      }
      if (!ok) continue;
      const fresh = await this.reader.query(w.text, w.params);
      compared++;
      const a = JSON.stringify(w.live.data);
      const b = JSON.stringify(fresh);
      if (a !== b) {
        // A moment more, in case the sync and the read crossed a commit of the sweeper's.
        await sleep(500);
        const again = JSON.stringify(await this.reader.query(w.text, w.params));
        if (JSON.stringify(w.live.data) !== again) {
          differ++;
          fail("after sync() a live query is not a fresh run", { query: w.name, label, live: w.live.data.slice(0, 6), fresh: JSON.parse(again).slice(0, 6), liveN: w.live.data.length, freshN: JSON.parse(again).length });
        }
      }
    }
    this.paused = false;
    return { compared, differ };
  }
  async close() {
    await this.stop();
    await Promise.all(this.watched.map((w) => w.live?.close().catch(() => {})));
    await Promise.allSettled([this.writer.end(), this.reader.end(), this.admin.end()]);
  }
  summary() {
    return { ...this.stats, otherErrors: this.stats.otherErrors.slice(0, 5), batches: this.watched.reduce((a, w) => a + w.batches, 0), resynced: this.watched.reduce((a, w) => a + w.resynced, 0), ended: this.watched.filter((w) => w.ended).map((w) => `${w.name}: ${w.ended}`).slice(0, 4) };
  }
}

async function freshDb(name: string) {
  const root = new Postgres(cluster.url("postgres"), { max: 1 });
  await up(root);
  await root.query(`select pg_terminate_backend(pid) from pg_stat_activity where datname = '${name}' and pid <> pg_backend_pid()`).catch(() => {});
  for (let t = 0; t < 100; t++) {
    try {
      await root.query(`drop database if exists ${name} with (force)`);
      break;
    } catch (e) {
      if (!/active logical replication slot|being accessed/.test((e as Error).message) || t === 99) throw e;
      await root.query(`alter database ${name} allow_connections false`).catch(() => {});
      await root.query(`select pg_terminate_backend(pid) from pg_stat_activity where datname = '${name}'`).catch(() => {});
      await sleep(200);
    }
  }
  await root.query(`create database ${name}`);
  await root.end();
}
const server = async (a: Postgres) => JSON.parse((await a.query<{ s: string }>("select kyber.server() as s"))[0]!.s);
const record = (line: Record<string, unknown>) => {
  console.log(JSON.stringify(line));
  if (args.out) appendFileSync(args.out, `${JSON.stringify({ preload: args.preload, port, ...line })}\n`);
};
/** After a crash: the sentinel's next epoch, once the server takes connections again. */
async function nextEpoch(load: Load, epoch: number) {
  await up(load.admin);
  for (;;) {
    try {
      const n = (await load.admin.query<{ n: number }>("select n from sentinel"))[0]?.n;
      if (n === undefined) await load.admin.query("insert into sentinel values ($1)", [epoch]);
      else if (n !== epoch) await load.admin.query("update sentinel set n = $1", [epoch]);
      return;
    } catch (e) {
      if (!lost(e)) throw e;
      await sleep(200);
    }
  }
}
/** How long until every live query that has not ended delivered something after `since`. */
async function recovered(load: Load, since: number, ms = 60_000) {
  const deadline = Date.now() + ms;
  while (Date.now() < deadline) {
    if (load.watched.every((w) => w.ended || w.lastAt > since)) return now() - since;
    await sleep(50);
  }
  return NaN;
}

// --- Scenarios ---
const scenarios: Record<string, () => Promise<void>> = {
  async load() {
    for (const kind of (args.preload ? ["unlogged", "logged", "window"] : ["unlogged", "logged"]) as Kind[]) {
      await freshDb("chaos");
      const load = new Load("chaos", kind, { deletes: true });
      await load.setup();
      await load.watchAll();
      load.start();
      for (let r = 0; r < Number(args.rounds); r++) {
        await sleep((seconds * 1000) / Number(args.rounds));
        const q = await load.quiet(`round ${r}`);
        note(`${kind} round ${r}`, { ...q, ...load.summary() });
      }
      await load.stop();
      const q = await load.quiet("end");
      record({ scenario: "load", kind, ...q, ...load.summary() });
      await load.close();
    }
  },

  async crash() {
    await crashLike("crash", async (load) => {
      // A backend killed: the postmaster ends every other and recovers, as from any crash.
      const [{ pid }] = (await load.admin.query<{ pid: number }>("select pid from pg_stat_activity where backend_type = 'client backend' and pid <> pg_backend_pid() and datname = current_database() limit 1")) as [{ pid: number }];
      process.kill(pid, "SIGKILL");
    });
  },
  async immediate() {
    await crashLike("immediate", async () => {
      cluster.stop("immediate");
      cluster.start();
    });
  },
  async restart() {
    await freshDb("chaos");
    const load = new Load("chaos", "unlogged");
    await load.setup();
    await load.watchAll();
    load.start();
    const times: number[] = [];
    for (let r = 0; r < Number(args.rounds); r++) {
      await sleep((seconds * 1000) / Number(args.rounds));
      const before = (await load.reader.query<{ c: number }>("select count(*)::int as c from eph"))[0]!.c;
      const t = now();
      cluster.restart();
      await up(load.admin);
      const took = await recovered(load, t);
      times.push(took);
      const after = (await load.reader.query<{ c: number }>("select count(*)::int as c from eph"))[0]!.c;
      if (after === 0 && before > 0) fail("a clean restart emptied the unlogged table", { before, after });
      await sleep(1000);
      const q = await load.quiet(`after restart ${r}`, { allowEnded: false });
      note(`restart ${r}`, { recover_ms: Math.round(took), rowsBefore: before, rowsAfter: after, ...q });
    }
    await load.stop();
    const q = await load.quiet("end");
    record({ scenario: "restart", kind: "unlogged", recover_ms: times.map(Math.round), ...q, ...load.summary() });
    await load.close();
  },

  async worker() {
    await freshDb("chaos");
    const load = new Load("chaos", "unlogged", { deletes: true });
    await load.setup();
    await load.watchAll();
    load.start();
    const times: number[] = [];
    for (let r = 0; r < Number(args.rounds) * 3; r++) {
      await sleep((seconds * 1000) / (Number(args.rounds) * 3));
      const s = await server(load.admin);
      const t = now();
      await load.admin.query("select pg_terminate_backend($1)", [s.worker]);
      times.push(await recovered(load, t));
      if (r % 3 === 2) note(`worker kill ${r}`, await load.quiet(`after kill ${r}`));
    }
    await load.stop();
    const q = await load.quiet("end");
    record({ scenario: "worker", kind: "unlogged", recover_ms: { p50: pct(times, 0.5), max: pct(times, 1) }, ...q, ...load.summary() });
    await load.close();
  },

  async trigger() {
    for (const how of ["disable", "drop", "origin", "in-one-transaction"]) {
      await freshDb("chaos");
      const load = new Load("chaos", "unlogged");
      await load.setup();
      await load.watchAll();
      load.start();
      await sleep(seconds * 200);
      const t = now();
      if (how === "disable") await load.admin.query("alter table eph disable trigger kyber_capture");
      if (how === "drop") await load.admin.query("drop trigger kyber_capture_truncate on eph");
      // Enabled for the origin only: a session at session_replication_role = replica would skip it.
      if (how === "origin") await load.admin.query("alter table eph enable trigger kyber_capture");
      if (how === "in-one-transaction") {
        // Rows written while the trigger is off, inside a transaction that turns it back on: its DDL reruns the queries.
        await load.admin.transaction(async (tx) => {
          await tx.query("alter table eph disable trigger kyber_capture");
          await tx.query("update eph set n = n + 2 where id < 1000 and id % 3 = 0");
          await tx.query("update eph set n = n + 2 where id >= 1000 and id % 3 = 1");
          await tx.query("alter table eph enable always trigger kyber_capture");
        });
      }
      let endMs = NaN;
      for (const deadline = Date.now() + 5000; Date.now() < deadline; await sleep(10))
        if (how !== "in-one-transaction" && load.watched.every((w) => w.ended)) {
          endMs = now() - t;
          break;
        }
      if (how === "in-one-transaction") await sleep(2000);
      const ended = load.watched.filter((w) => w.ended);
      if (how === "in-one-transaction") {
        if (ended.length) fail("a trigger turned off and on in one transaction ended live queries", { ended: ended.map((w) => w.ended) });
        const q = await load.quiet("after the transaction");
        record({ scenario: "trigger", how, ...q, ...load.summary() });
      } else if ((await server(load.admin)).gear === 2) {
        // A patched Postgres's commit ring carries an unlogged table's rows itself, and needs no trigger: every live query goes on, a new one starts, and each holds what a run returns.
        if (ended.length) fail(`a trigger ${how} on the commit ring ended live queries`, { ended: ended.map((w) => w.ended) });
        const l = await load.reader.watch("select id from eph where room = 1");
        await l.close();
        const q = await load.quiet(`after a trigger ${how}`);
        record({ scenario: "trigger", how, ring: true, ...q, ...load.summary() });
      } else {
        if (ended.length !== load.watched.length) fail(`a trigger ${how}: not every live query on the table ended`, { ended: ended.length, of: load.watched.length, still: load.watched.filter((w) => !w.ended).map((w) => w.name) });
        const why = [...new Set(ended.map((w) => w.ended))];
        let refused = "";
        try {
          const l = await load.reader.watch("select id from eph where room = 1");
          await l.close();
          fail("a live query started on a table whose trigger is off");
        } catch (e) {
          refused = (e as Error).message;
        }
        await load.admin.query("select kyber.track('eph')");
        for (const w of load.watched) await load.watch(w);
        const q = await load.quiet("after kyber.track");
        record({ scenario: "trigger", how, end_ms: Math.round(endMs), why, refused, ...q, ...load.summary() });
      }
      await load.close();
    }
  },

  async ddl() {
    for (const step of ["add column", "drop column", "alter type", "rename", "set logged", "set unlogged", "truncate", "drop table"]) {
      await freshDb("chaos");
      const load = new Load("chaos", "unlogged");
      await load.setup();
      await load.admin.query("alter table eph add column extra int");
      await load.watchAll();
      load.start();
      await sleep(seconds * 150);
      try {
        if (step === "add column") await load.admin.query("alter table eph add column more text default 'x'");
        if (step === "drop column") await load.admin.query("alter table eph drop column extra");
        if (step === "alter type") await load.admin.query("alter table eph alter column extra type bigint");
        if (step === "rename") {
          await load.admin.query("alter table eph rename to eph2");
          await load.admin.query("alter table eph2 rename to eph");
        }
        if (step === "set logged") await load.admin.query("alter table eph set logged");
        if (step === "set unlogged") {
          await load.admin.query("alter table eph set logged");
          await sleep(1000);
          await load.admin.query("alter table eph set unlogged");
        }
        if (step === "truncate") await load.admin.query("truncate eph");
        if (step === "drop table") {
          await load.stop();
          await load.admin.query("drop table eph");
        }
      } catch (e) {
        fail(`${step} failed`, (e as Error).message);
      }
      await sleep(2000);
      const ended = load.watched.filter((w) => w.ended).map((w) => `${w.name}: ${w.ended}`);
      if (step === "drop table") {
        record({ scenario: "ddl", step, endedQueries: ended.length, of: load.watched.length, why: [...new Set(ended.map((e) => e.split(": ").slice(1).join(": ")))] });
        if (ended.length !== load.watched.length) fail("a dropped table left live queries running", { still: load.watched.filter((w) => !w.ended).map((w) => w.name) });
      } else {
        const q = await load.quiet(`after ${step}`, { allowEnded: true });
        record({ scenario: "ddl", step, endedQueries: ended.length, why: [...new Set(ended.map((e) => e.split(": ").slice(1).join(": ")))].slice(0, 3), ...q, ...load.summary() });
      }
      await load.close();
    }
  },

  async "tracked-limits"() {
    if (!args.preload) return note("needs the preload: without it no rows wait in shared memory");
    await freshDb("chaos");
    // 1 MB: a few transactions of 4 kB rows fill it, and the rest reach every query on the table whole.
    cluster.psql("chaos", "alter system set kyber.tracked_memory = '1MB'; select pg_reload_conf();");
    const load = new Load("chaos", "unlogged", { big: 256, deletes: true });
    await load.setup();
    await load.watchAll();
    const before = (await server(load.admin)).tracked;
    load.start();
    // More writers than the worker keeps up with, for a while.
    const extra = Array.from({ length: 24 }, (_, w) => load.writer_(writersN + w));
    await sleep(seconds * 1000);
    const mid = (await server(load.admin)).tracked;
    await load.stop();
    await Promise.all(extra);
    const q = await load.quiet("end");
    const after = (await server(load.admin)).tracked;
    cluster.psql("chaos", "alter system reset kyber.tracked_memory; select pg_reload_conf();");
    record({ scenario: "tracked-limits", before, mid, after, ...q, ...load.summary() });
    if (after.whole === before.whole) note("no transaction went past the limit: the limit was not met");
    if (after.waiting !== 0) {
      await sleep(3000);
      const later = (await server(load.admin)).tracked;
      if (later.waiting !== 0) fail("rows still wait in shared memory with nothing writing", later);
    }
    await load.close();
  },

  async coalesce() {
    if (!args.preload) return note("needs the preload");
    await freshDb("chaos");
    const load = new Load("chaos", "coalesced", { deletes: true });
    await load.setup();
    await load.watchAll();
    load.start();
    for (let r = 0; r < Number(args.rounds); r++) {
      await sleep((seconds * 1000) / Number(args.rounds));
      note(`round ${r}`, await load.quiet(`round ${r}`, { settle: 300 }));
    }
    await load.stop();
    const q = await load.quiet("end", { settle: 300 });
    const s = await server(load.admin);
    record({ scenario: "coalesce", ...q, ...load.summary(), coalesced: s.coalesced });
    await load.close();
  },

  async "coalesce-limits"() {
    if (!args.preload) return note("needs the preload");
    // The 8,192-transaction cap: a minute's window holds every transaction, and one past the cap fails.
    await freshDb("chaos");
    const a = new Postgres(cluster.url("chaos"), { max: 40 });
    await a.query("create extension if not exists kyber");
    await a.query("create table c (id int primary key, v int not null)");
    await a.query("select kyber.loss_window('c', '20 s', coalesced => true)");
    const live = await a.watch<{ n: number }>("select count(*)::int as n, coalesce(sum(v), 0)::int as s from c");
    let ok = 0;
    const errors = new Map<string, number>();
    const t0 = Date.now();
    await Promise.all(
      Array.from({ length: 32 }, async (_, w) => {
        for (let i = 0; i < 300; i++) {
          try {
            await a.query("insert into c values ($1, 1) on conflict (id) do update set v = excluded.v", [w * 1000 + i]);
            ok++;
          } catch (e) {
            const m = (e as Error).message;
            errors.set(m, (errors.get(m) ?? 0) + 1);
          }
        }
      }),
    );
    const filled = Date.now() - t0;
    const mid = await server(a);
    // Once the window passes they land, and room comes back.
    let landed = 0;
    const deadline = Date.now() + 60_000;
    while (Date.now() < deadline) {
      landed = (await a.query<{ n: number }>("select count(*)::int as n from c"))[0]!.n;
      if (landed >= Math.min(ok, 8192)) break;
      await sleep(500);
    }
    let after = 0;
    for (let i = 0; i < 50; i++) {
      try {
        await a.query("insert into c values ($1, 1) on conflict (id) do update set v = excluded.v", [900000 + i]);
        after++;
      } catch {}
    }
    await live.sync({ timeout: 60_000 }).catch((e) => fail("sync failed", (e as Error).message));
    const fresh = await a.query("select count(*)::int as n, coalesce(sum(v), 0)::int as s from c");
    // The 50 just written wait for their own window: the live result is compared after it passes.
    await sleep(21_000);
    await live.sync({ timeout: 60_000 }).catch(() => {});
    const fresh2 = await a.query("select count(*)::int as n, coalesce(sum(v), 0)::int as s from c");
    if (JSON.stringify(live.data) !== JSON.stringify(fresh2)) fail("coalesced: after sync() the live count is not a fresh run's", { live: live.data, fresh: fresh2 });
    record({ scenario: "coalesce-limits", cap: { written: ok, refused: Object.fromEntries(errors), fill_ms: filled, landed, writesAfterLanding: after, mid: mid.coalesced, freshAtSync: fresh, final: fresh2 } });
    if (ok > 8192) fail("more transactions held than the cap allows", { ok });
    if (after < 50) fail("writes still refused after the held ones landed", { after });
    await live.close();
    // kyber.coalesce_memory: rows of 64 kB against 2 MB.
    await a.query("drop table c");
    await a.query("create table c (id int primary key, v text not null)");
    await a.query("select kyber.loss_window('c', '2 s', coalesced => true)");
    cluster.psql("chaos", "alter system set kyber.coalesce_memory = '2MB'; select pg_reload_conf();");
    await sleep(300);
    let okm = 0;
    const errm = new Map<string, number>();
    await Promise.all(
      Array.from({ length: 16 }, async (_, w) => {
        for (let i = 0; i < 20; i++) {
          try {
            // 64 kB that does not compress, so that each row takes its size in shared memory.
            await a.query("insert into c select $1::int, string_agg(md5(random()::text || g), '') from generate_series(1, 2048) g on conflict (id) do update set v = excluded.v", [w * 100 + i]);
            okm++;
          } catch (e) {
            const m = (e as Error).message;
            errm.set(m, (errm.get(m) ?? 0) + 1);
          }
        }
      }),
    );
    await sleep(3000);
    let afterm = 0;
    for (let i = 0; i < 10; i++) {
      try {
        await a.query("insert into c values ($1, repeat('x', 1000)) on conflict (id) do update set v = excluded.v", [90000 + i]);
        afterm++;
      } catch {}
    }
    cluster.psql("chaos", "alter system reset kyber.coalesce_memory; select pg_reload_conf();");
    const sm = await server(a);
    record({ scenario: "coalesce-limits", memory: { written: okm, refused: Object.fromEntries(errm), writesAfter: afterm, server: sm.coalesced } });
    if (errm.size === 0) fail("kyber.coalesce_memory was never reached", { written: okm });
    if (afterm < 10) fail("coalesced writes still refused after memory freed", { afterm });
    await a.end();
  },

  async expiry() {
    if (!args.preload) return note("needs the preload");
    await freshDb("chaos");
    const a = new Postgres(cluster.url("chaos"), { max: writersN + 6 });
    await a.query("create extension if not exists kyber");
    await a.query("create unlogged table s (id int primary key, room int not null, ends timestamptz not null)");
    await a.query("create index on s (ends)");
    await a.query("select kyber.track('s')");
    await a.query("select kyber.expiry('s', 'ends')");
    const lives = await Promise.all([a.watch("select id, room from s order by id", [], { key: (r: any) => r.id }), a.watch("select count(*)::int as n from s"), ...[0, 1, 2].map((r) => a.watch("select id from s where room = $1::int order by id", [r], { key: (x: any) => x.id }))]);
    // Each writer keeps its own rows alive, every 100 ms for a lease of 600 ms, and lets one in ten lapse.
    let running = true;
    let premature = 0;
    let lapsed = 0;
    let renewals = 0;
    const lastEnds = new Map<number, number>();
    const writers = Array.from({ length: writersN }, async (_, w) => {
      const mine = Array.from({ length: 20 }, (_, i) => w * 100 + i);
      for (const id of mine) {
        const r = await a.query<{ e: number }>("insert into s values ($1, $2, clock_timestamp() + interval '600 ms') on conflict (id) do update set ends = excluded.ends returning extract(epoch from ends) * 1000 as e", [id, id % 3]);
        lastEnds.set(id, Number(r[0]!.e));
      }
      while (running) {
        for (const id of mine) {
          if (!running) break;
          if (id % 10 === 0 && Math.random() < 0.02) {
            lastEnds.delete(id);
            continue;
          }
          if (!lastEnds.has(id)) {
            const r = await a.query<{ e: number }>("insert into s values ($1, $2, clock_timestamp() + interval '600 ms') on conflict (id) do update set ends = excluded.ends returning extract(epoch from ends) * 1000 as e", [id, id % 3]);
            lastEnds.set(id, Number(r[0]!.e));
            continue;
          }
          const r = await a.query<{ e: number; t: number }>("update s set ends = clock_timestamp() + interval '600 ms' where id = $1 returning extract(epoch from ends) * 1000 as e, extract(epoch from clock_timestamp()) * 1000 as t", [id]);
          if (r.length) {
            renewals++;
            lastEnds.set(id, Number(r[0]!.e));
          } else {
            // Gone: only right if its last time had passed. The renewal comes within 100 ms of the last, against a lease of 600.
            const was = lastEnds.get(id)!;
            const t = Number((await a.query<{ t: number }>("select extract(epoch from clock_timestamp()) * 1000 as t"))[0]!.t);
            if (was > t) premature++;
            else lapsed++;
            lastEnds.delete(id);
          }
        }
        await sleep(100);
      }
    });
    for (let r = 0; r < Number(args.rounds); r++) {
      await sleep((seconds * 1000) / Number(args.rounds));
      for (const l of lives) await l.sync({ timeout: 30_000 }).catch((e) => fail("sync failed", (e as Error).message));
    }
    running = false;
    await Promise.all(writers);
    // Everything expires once nothing renews it.
    await sleep(1500);
    let compared = 0;
    for (const l of lives) {
      await l.sync({ timeout: 30_000 }).catch((e) => fail("sync failed", (e as Error).message));
    }
    const left = (await a.query<{ n: number }>("select count(*)::int as n from s"))[0]!.n;
    const n0 = lives[1]!.data as any;
    compared++;
    if (JSON.stringify(n0) !== JSON.stringify(await a.query("select count(*)::int as n from s"))) fail("expiry: the live count is not a fresh run's", { live: n0 });
    if (left !== 0) fail("rows left after their time passed with nothing renewing them", { left });
    if (premature) fail("rows deleted before their time", { premature });
    const s = await server(a);
    record({ scenario: "expiry", renewals, lapsed, premature, left, compared, expiry: s.expiry });
    await Promise.all(lives.map((l) => l.close()));
    await a.end();
  },

  async "window-crash"() {
    if (!args.preload) return note("needs the preload");
    await freshDb("chaos");
    const load = new Load("chaos", "window", { versions: true });
    await load.setup();
    await load.watchAll();
    load.start();
    let takenBack = 0;
    for (let r = 0; r < Number(args.rounds); r++) {
      await sleep((seconds * 1000) / Number(args.rounds));
      // What every live query has shown, per key, just before the crash.
      const shown = new Map<number, number>();
      for (const w of load.watched) for (const [k, v] of w.shown) shown.set(k, Math.max(shown.get(k) ?? 0, v));
      const [{ pid }] = (await load.admin.query<{ pid: number }>("select pid from pg_stat_activity where backend_type = 'client backend' and pid <> pg_backend_pid() and datname = current_database() limit 1")) as [{ pid: number }];
      process.kill(pid, "SIGKILL");
      await sleep(500);
      await up(load.admin);
      const kept = new Map((await load.admin.query<{ id: number; ver: number }>("select id, ver from eph")).map((x) => [x.id, x.ver]));
      let behind = 0;
      for (const [k, v] of shown) if ((kept.get(k) ?? 0) < v) behind++;
      if (behind) fail("a crash took back a version a live query showed", { keys: behind });
      // Each query's shown versions start again from what recovery kept.
      for (const w of load.watched) w.shown = new Map();
      await sleep(1000);
      note(`crash ${r}`, { behind, ...(await load.quiet(`after crash ${r}`, { allowEnded: false })) });
      takenBack++;
    }
    await load.stop();
    const q = await load.quiet("end");
    record({ scenario: "window-crash", crashes: takenBack, ...q, ...load.summary() });
    await load.close();
  },
};

const pct = (xs: number[], p: number) => {
  const s = xs.filter((x) => !Number.isNaN(x)).sort((a, b) => a - b);
  return s.length ? Math.round(s[Math.min(s.length - 1, Math.floor(s.length * p))]!) : NaN;
};

/** A crash, or an immediate shutdown, under load on a tracked unlogged table: Postgres empties it at recovery. */
async function crashLike(name: string, act: (load: Load) => Promise<void>) {
  await freshDb("chaos");
  const load = new Load("chaos", "unlogged", { deletes: true });
  await load.setup();
  await load.watchAll();
  load.start();
  const times: number[] = [];
  let epoch = 1;
  for (let r = 0; r < Number(args.rounds); r++) {
    await sleep((seconds * 1000) / Number(args.rounds));
    const t = now();
    await act(load);
    await sleep(300);
    epoch++;
    await nextEpoch(load, epoch);
    const took = await recovered(load, t);
    times.push(took);
    const rows = (await load.reader.query<{ c: number }>("select count(*)::int as c from eph"))[0]!.c;
    await sleep(1500);
    const q = await load.quiet(`after ${name} ${r}`, { allowEnded: false });
    note(`${name} ${r}`, { recover_ms: Math.round(took), rowsAfterRecovery: rows, ...q });
  }
  await load.stop();
  const q = await load.quiet("end");
  record({ scenario: name, kind: "unlogged", recover_ms: times.map(Math.round), ...q, ...load.summary() });
  await load.close();
}

cluster.init();
const version = cluster.psql("postgres", "select current_setting('server_version')").trim();
console.log(`cluster ${dir} on ${port}, Postgres ${version}, ${args.preload ? "preloaded" : "not preloaded"}`);
try {
  for (const name of args.scenario!.split(",")) {
    scenarioName = name;
    const f = scenarios[name];
    if (!f) throw new Error(`no scenario ${name}: ${Object.keys(scenarios).join(", ")}`);
    const t = Date.now();
    console.log(`=== ${name}`);
    try {
      await f();
    } catch (e) {
      fail("the scenario threw", { error: (e as Error).stack?.split("\n").slice(0, 4).join(" | ") });
    }
    console.log(`=== ${name} took ${Math.round((Date.now() - t) / 1000)} s`);
  }
} finally {
  cluster.destroy();
}
console.log(`${failures} failures`);
process.exit(failures ? 1 : 0);
