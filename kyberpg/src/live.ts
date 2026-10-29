// Live queries. A live query is its statement's result, read again after every commit that can
// change it and compared with the last one, so every state it delivers is one Postgres returned.
//
// - The read half: what the statement read, captured as it runs. With the pgkyber extension, the
//   observer records the index ranges and row keys each scan read, inside the server. Without it,
//   the tables it scanned, from the transaction's own scan counters (`pg_stat_xact_user_tables`),
//   which count the scans inside function bodies and row-level security policies too.
// - The write half: the replication stream (replication.ts). With pgkyber the server matches each
//   change against the registered read sets; with pgoutput the driver matches a commit's tables.
// - A rerun runs the statement again in a REPEATABLE READ transaction, with the snapshot it saw.
//   A commit that snapshot already shows is skipped, one it does not show marks the query dirty
//   again: so no commit is missed between a rerun and the next, and none counts twice.
import { randomBytes } from "node:crypto";
import { Connection, type ConnectionOptions } from "./connection.ts";
import { diff } from "./diff.ts";
import type { LiveSettings } from "./options.ts";
import type { Pool } from "./pool.ts";
import type { Field } from "./protocol.ts";
import { type Commit, Feed } from "./replication.ts";
import { parseSnapshot, type Snapshot, visible, widen } from "./snapshot.ts";
import { encode } from "./values.ts";

/** A statement, its parameters as text, and how its rows become its output. */
export interface Statement<T> {
  text: string;
  params: readonly (string | null)[];
  decode(rows: (string | null)[][], fields: Field[]): T;
}

type RowOf<T> = T extends readonly (infer R)[] ? R : never;

/** A change to a live result that is a list: each index is into the list as the earlier events left it. */
export type RowEvent<R> =
  | { kind: "snapshot"; rows: R[]; txids: string[] }
  | { kind: "added"; index: number; row: R; txids: string[] }
  | { kind: "removed"; index: number; row: R; txids: string[] }
  | { kind: "changed"; index: number; from: number; row: R; previous: R; txids: string[] };

/** A change to a live result that is one value: an object, `null`, a count. */
export type ValueEvent<T> = { kind: "snapshot"; value: T; txids: string[] } | { kind: "changed"; value: T; txids: string[] };

/** The events of a live query: row events for a list, value events for anything else. */
export type LiveEvent<T> = [T] extends [readonly unknown[]] ? RowEvent<RowOf<T>> : ValueEvent<T>;

/** One delivery: the events that bring the result up to date, and the result after them. */
export interface LiveBatch<T> {
  events: LiveEvent<T>[];
  value: T;
  /** The committed transactions this batch is the first to show, as `pg_current_xact_id()::text` prints them. */
  txids: string[];
  /** True when the result was read again after the stream was lost. */
  resynced: boolean;
}

export type LiveStatus = "connecting" | "live" | "closed" | "error";

export interface LiveQueryOptions<T> {
  /** What identifies a row of a list, so a row that changed in place is `changed` rather than removed and added. */
  key?: (row: RowOf<T>) => unknown;
  /**
   * Whom the query runs as, every time it runs: a role this client's own may SET ROLE to, and
   * settings for it (`{ "request.jwt.claims": … }`), so that row-level security filters it as
   * that subscriber's own query.
   */
  as?: { role?: string; settings?: Record<string, string> };
  /** Ends the live query when aborted. */
  signal?: AbortSignal;
}

/** Why a statement cannot be live, or why a live query stopped. */
export class LiveError extends Error {
  override name = "LiveError";
}

// ---------------------------------------------------------------------------------------------

interface Consumer<T> {
  mode: "events" | "values" | "batches";
  queue: unknown[];
  wake: (() => void) | undefined;
  error: unknown;
  done: boolean;
}

/** A live query: an async iterable of its events, and of its values or batches through `values()` and `batches()`. */
export class LiveQuery<T> implements AsyncIterable<LiveEvent<T>> {
  readonly #manager: LiveManager;
  readonly #statement: Statement<T>;
  readonly #options: LiveQueryOptions<T>;
  #sub: Subscription<T> | undefined;
  #consumers = new Set<Consumer<T>>();
  #closed = false;

  constructor(manager: LiveManager, statement: Statement<T>, options: LiveQueryOptions<T>) {
    this.#manager = manager;
    this.#statement = statement;
    this.#options = options;
    options.signal?.addEventListener("abort", () => void this.close(), { once: true });
  }

  get status(): LiveStatus {
    if (this.#closed) return "closed";
    return this.#sub?.status ?? "connecting";
  }

  /** The latest result, once the first has arrived. */
  get value(): T | undefined {
    return this.#sub?.value;
  }

  /** How many times the statement has run: once for the snapshot, then once per rerun. */
  get runs(): number {
    return this.#sub?.runs ?? 0;
  }

  [Symbol.asyncIterator](): AsyncIterator<LiveEvent<T>> {
    return this.#iterate("events");
  }
  /** The whole result now, then after every commit that changes it. A slow reader gets the latest. */
  values(): AsyncIterable<T> {
    return { [Symbol.asyncIterator]: () => this.#iterate("values") as AsyncIterator<T> };
  }
  /** One batch per delivery, with the txids it covers. */
  batches(): AsyncIterable<LiveBatch<T>> {
    return { [Symbol.asyncIterator]: () => this.#iterate("batches") as AsyncIterator<LiveBatch<T>> };
  }

  #iterate(mode: Consumer<T>["mode"]): AsyncIterator<any> {
    const consumer: Consumer<T> = { mode, queue: [], wake: undefined, error: undefined, done: this.#closed };
    if (!this.#closed) {
      this.#consumers.add(consumer);
      if (!this.#sub) this.#sub = this.#manager.open(this.#statement, this.#options, this);
      else if (this.#sub.started) this.#push(consumer, this.#sub.snapshotBatch());
    }
    const finish = async () => {
      consumer.done = true;
      this.#consumers.delete(consumer);
      if (this.#consumers.size === 0) await this.#stop();
      return { done: true as const, value: undefined };
    };
    return {
      next: async () => {
        for (;;) {
          if (consumer.queue.length) return { done: false, value: consumer.queue.shift() };
          if (consumer.error !== undefined) {
            const e = consumer.error;
            consumer.error = undefined;
            consumer.done = true;
            throw e;
          }
          if (consumer.done) return { done: true, value: undefined };
          await new Promise<void>((r) => (consumer.wake = r));
          consumer.wake = undefined;
        }
      },
      return: finish,
      throw: async (e: unknown) => {
        await finish();
        throw e;
      },
    };
  }

  #push(c: Consumer<T>, batch: LiveBatch<T>): void {
    if (c.mode === "batches") c.queue.push(batch);
    else if (c.mode === "values") c.queue = [batch.value];
    else c.queue.push(...batch.events);
    c.wake?.();
  }

  /** Called by the subscription with each delivery. */
  deliver(batch: LiveBatch<T>): void {
    for (const c of this.#consumers) this.#push(c, batch);
  }

  /** Called by the subscription when it fails: every reader's next step throws. */
  fail(e: unknown): void {
    for (const c of this.#consumers) {
      c.error = e;
      c.wake?.();
    }
    this.#consumers.clear();
    this.#sub = undefined;
  }

  async #stop(): Promise<void> {
    const sub = this.#sub;
    this.#sub = undefined;
    if (sub) await this.#manager.close(sub);
  }

  /** Ends every reader and the subscription. */
  async close(): Promise<void> {
    this.#closed = true;
    for (const c of this.#consumers) {
      c.done = true;
      c.wake?.();
    }
    this.#consumers.clear();
    await this.#stop();
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.close();
  }
}

// ---------------------------------------------------------------------------------------------

/** The rows a statement returned, as identities for the comparison. */
interface State<T> {
  rows: (string | null)[][];
  value: T;
  sigs: string[];
  ids: string[];
}

class Subscription<T> {
  readonly id: number;
  readonly statement: Statement<T>;
  readonly options: LiveQueryOptions<T>;
  readonly query: LiveQuery<T>;
  status: LiveStatus = "connecting";
  started = false;
  closed = false;
  state: State<T> | undefined;
  /** The tables the last run read. */
  relids = new Set<number>();
  snapshot: Snapshot | undefined;
  dirty = true;
  running = false;
  resync = false;
  /** Where in the manager's commit log the running rerun began. */
  since = 0;
  /** Transactions that reached this query and that no delivered state shows yet. */
  pending = new Set<bigint>();
  /** Committed transactions the last run's snapshot did not show yet: the next run waits for them. */
  awaiting = new Set<bigint>();
  /** Without pgkyber, whether the statement's plan was checked for what no commit reports. */
  explained = false;
  runs = 0;

  constructor(id: number, statement: Statement<T>, options: LiveQueryOptions<T>, query: LiveQuery<T>) {
    this.id = id;
    this.statement = statement;
    this.options = options;
    this.query = query;
  }

  get value(): T | undefined {
    return this.state?.value;
  }

  snapshotBatch(): LiveBatch<T> {
    const value = this.state!.value;
    const event = (Array.isArray(value) ? { kind: "snapshot", rows: value, txids: [] } : { kind: "snapshot", value, txids: [] }) as unknown as LiveEvent<T>;
    return { events: [event], value, txids: [], resynced: false };
  }
}

/** The capture of one run: what it read and the snapshot it read it in. */
interface Run {
  rows: (string | null)[][];
  fields: Field[];
  snapshot: Snapshot;
  relids: Set<number>;
  /** Tables were added to the publication after the snapshot: commits between were not streamed. */
  again?: boolean;
}

/** A name as an SQL identifier. */
const ident = (name: string) => `"${name.replace(/"/g, '""')}"`;

/** In a run's transaction, the subscriber's role and settings, local to it; one statement, pipelined. */
function asSubscriber(c: Connection, sub: Subscription<any>): Promise<unknown> {
  const as = sub.options.as;
  const pairs = [...(as?.role !== undefined ? [["role", as.role]] : []), ...Object.entries(as?.settings ?? {})];
  if (pairs.length === 0) return Promise.resolve();
  return c.query("select set_config(n, v, true) from unnest($1::text[], $2::text[]) as s(n, v)", [encode(pairs.map((p) => p[0])), encode(pairs.map((p) => p[1]))]);
}

/** Recent commits kept for the runs to check: more than any run's window of commits not yet visible. */
const LOG_SIZE = 10_000;
const PUBLISH_WAIT_MS = 10_000;
/** What the plan's text shows of a value that changes with no write. */
const CLOCK =
  /\b(now|statement_timestamp|transaction_timestamp|clock_timestamp|timeofday|random|random_normal|setseed|gen_random_uuid|uuidv4|uuidv7|nextval|currval|lastval|setval|txid_current|pg_current_xact_id|pg_current_snapshot|txid_current_snapshot|pg_backend_pid)\(|\b(CURRENT_DATE|CURRENT_TIME|CURRENT_TIMESTAMP|LOCALTIME|LOCALTIMESTAMP)\b/;

const STATS = `select coalesce(json_agg(json_build_array(s.relid::int8, s.seq_scan + coalesce(s.idx_scan, 0), c.relkind, c.relpersistence, n.nspname, c.relname,
    c.relreplident, exists (select 1 from pg_index i where i.indrelid = c.oid and (i.indisprimary or i.indisreplident)))), '[]')::text
  from pg_stat_xact_user_tables s join pg_class c on c.oid = s.relid join pg_namespace n on n.oid = c.relnamespace
  where s.seq_scan > 0 or s.idx_scan > 0`;

export class LiveManager {
  readonly #pool: Pool;
  readonly #connection: ConnectionOptions;
  readonly #settings: LiveSettings;
  #feed: Feed | undefined;
  #starting: Promise<Feed> | undefined;
  #subs = new Map<number, Subscription<any>>();
  #nextId = 1;
  /** Commits read while a rerun was running, for that rerun to check when it ends. */
  #log: { seq: number; commit: Commit }[] = [];
  #seq = 0;
  #published = new Map<number, boolean>();
  #running = 0;
  #queue: Subscription<any>[] = [];
  #ended = false;

  constructor(pool: Pool, connection: ConnectionOptions, settings: LiveSettings) {
    this.#pool = pool;
    this.#connection = connection;
    this.#settings = settings;
  }

  get #publication(): string {
    return this.#settings.publication ?? "kyber";
  }

  subscribe<T>(statement: Statement<T>, options: LiveQueryOptions<T>): LiveQuery<T> {
    return new LiveQuery(this, statement, options);
  }

  open<T>(statement: Statement<T>, options: LiveQueryOptions<T>, query: LiveQuery<T>): Subscription<T> {
    const sub = new Subscription(this.#nextId++, statement, options, query);
    this.#subs.set(sub.id, sub);
    void this.#mode().then(
      (mode) => (mode === "server" ? this.#server!.subscribe(sub) : this.#schedule(sub)),
      (e) => this.#fail(sub, e),
    );
    return sub;
  }

  #resolvedMode: Promise<"server" | "pgkyber" | "pgoutput"> | undefined;
  #server: Server | undefined;

  /**
   * How this client's live queries run: inside the server where pgkyber is preloaded, else over a
   * replication stream of its own, matched by pgkyber's plugin where the extension is installed,
   * else by pgoutput.
   */
  #mode(): Promise<"server" | "pgkyber" | "pgoutput"> {
    this.#resolvedMode ??= (async () => {
      const wanted = this.#settings.mode ?? "auto";
      if (wanted === "pgkyber" || wanted === "pgoutput") return wanted;
      const c = await this.#pool.shared();
      const installed = (await c.query("select 1 from pg_extension where extname = 'pgkyber'")).rows.length > 0;
      const preloaded = installed && (await c.query("select kyber.server()")).rows[0]![0] !== null;
      if (wanted === "server" && !preloaded)
        throw new LiveError("Live queries inside the server need the pgkyber extension, preloaded: shared_preload_libraries = 'pgkyber', a restart, then CREATE EXTENSION pgkyber");
      const mode = preloaded ? "server" : installed ? "pgkyber" : "pgoutput";
      if (mode === "server") this.#server = new Server(this.#pool, this.#connection, (sub, e) => this.#fail(sub, e), (sub, run, txids, resynced) => this.#serverDeliver(sub, run, txids, resynced));
      return mode;
    })();
    this.#resolvedMode.catch(() => (this.#resolvedMode = undefined));
    return this.#resolvedMode;
  }

  #serverDeliver(sub: Subscription<any>, run: Run, txids: string[], resynced: boolean): void {
    if (sub.closed) return;
    try {
      this.#deliver(sub, run, txids, resynced);
    } catch (e) {
      this.#fail(sub, e);
      return;
    }
    sub.runs++;
    sub.status = "live";
  }

  async close(sub: Subscription<any>): Promise<void> {
    sub.closed = true;
    sub.status = "closed";
    this.#subs.delete(sub.id);
    if (this.#server) {
      await this.#server.unsubscribe(sub);
      if (this.#subs.size === 0) await this.#server.stop();
      return;
    }
    await this.#unwatch(sub);
    if (this.#subs.size === 0 && this.#feed) {
      // The last live query is gone: drop the stream, and its slot with it.
      const f = this.#feed;
      this.#feed = undefined;
      this.#starting = undefined;
      await f.stop();
    }
  }

  /** Withdraws a query's read set from pgkyber's stream: a closed or failed query reaches nothing. */
  async #unwatch(sub: Subscription<any>): Promise<void> {
    const feed = this.#feed;
    if (feed?.plugin !== "pgkyber" || sub.running) return; // a running query is withdrawn when its run ends
    const c = await this.#pool.shared().catch(() => undefined);
    await c?.query("select kyber.unwatch($1, $2)", [feed.slot, String(sub.id)]).catch(() => {});
  }

  /** The replication stream, started on first use in the mode the settings and the database decide. */
  async #ensureFeed(): Promise<Feed> {
    if (this.#feed) return this.#feed;
    this.#starting ??= (async () => {
      const mode = await this.#mode();
      if (mode === "server") throw new LiveError("Live queries inside the server open no replication stream");
      if (mode === "pgoutput") await this.#ensurePublication();
      const options = this.#settings.url ? (await import("./options.ts")).resolve(this.#settings.url, {}) : this.#connection;
      const feed = new Feed(mode, options, this.#publication, {
        commit: (c) => this.#onCommit(feed, c),
        lost: (e) => this.#onLost(feed, e),
        refused: (id, reason) => {
          const sub = this.#subs.get(id);
          if (sub) this.#fail(sub, new LiveError(`pgkyber refused the live query's read set: ${reason}`));
        },
      });
      try {
        await feed.start();
      } catch (e) {
        const hint = (e as { hint?: string }).hint;
        if (mode === "pgkyber" && /output_plugin_libraries/.test(`${(e as Error).message} ${(e as { detail?: string }).detail ?? ""}`))
          throw new LiveError(
            `The server does not let replication connections load pgkyber's output plugin. As a superuser: ALTER SYSTEM SET output_plugin_libraries = 'pgoutput', 'test_decoding', 'pgkyber'; SELECT pg_reload_conf(); (keeping any other library already listed)`,
            { cause: e },
          );
        throw hint ? new LiveError(`${(e as Error).message} (${hint})`, { cause: e }) : e;
      }
      if (mode === "pgkyber") {
        // pgkyber takes read sets only from the stream's own role.
        const c = await this.#pool.shared();
        const queries = (await c.query("select current_user")).rows[0]![0];
        if (queries !== feed.role) {
          await feed.stop();
          throw new LiveError(
            `pgkyber registers a live query's read set on the replication stream only from the stream's own role: the stream signs in as "${feed.role}" and the queries as "${queries}". Use one role for both.`,
          );
        }
      }
      this.#feed = feed;
      return feed;
    })();
    try {
      return await this.#starting;
    } catch (e) {
      this.#starting = undefined;
      throw e;
    }
  }

  /**
   * The publication pgoutput streams, created empty when missing: a live query adds the tables it
   * reads. Never FOR ALL TABLES, which would make every UPDATE and DELETE fail on a table without
   * a replica identity, the application's own included.
   */
  async #ensurePublication(): Promise<void> {
    const c = await this.#pool.shared();
    const name = this.#publication;
    const r = await c.query("select 1 from pg_publication where pubname = $1", [name]);
    if (r.rows.length) return;
    try {
      await c.query(`create publication ${ident(name)}`);
    } catch (e) {
      if ((e as { code?: string }).code === "42710") return; // created at the same moment by another client
      throw new LiveError(
        `Live queries without the pgkyber extension stream the publication "${name}", which does not exist, and this role cannot create it (${(e as Error).message}). Create it for the tables live queries read: CREATE PUBLICATION ${ident(name)} FOR TABLE …;`,
        { cause: e },
      );
    }
  }

  #onCommit(feed: Feed, commit: Commit): void {
    if (feed !== this.#feed) return;
    if (this.#subs.size === 0) return;
    // Every recent commit is kept: one in the stream before a run can still be invisible to the
    // run's snapshot (its backend leaves the proc array after its commit record), and the run's
    // new read set may reach it.
    this.#log.push({ seq: ++this.#seq, commit });
    if (this.#log.length > LOG_SIZE) this.#log.splice(0, this.#log.length - LOG_SIZE);
    for (const sub of this.#subs.values()) {
      if (sub.running || !sub.snapshot) continue;
      this.#consider(sub, commit, sub.snapshot);
    }
  }

  /** Whether a commit reaches a query, by what its last run read. */
  #reaches(sub: Subscription<any>, commit: Commit): boolean {
    if (commit.subs) return commit.subs.includes(sub.id);
    for (const r of commit.relids!) if (sub.relids.has(r)) return true;
    return false;
  }

  /** A commit that reaches a query and that its snapshot does not show makes it dirty. */
  #consider(sub: Subscription<any>, commit: Commit, snapshot: Snapshot): void {
    if (!this.#reaches(sub, commit)) return;
    const xid = widen(commit.xid, snapshot.xmax);
    if (visible(snapshot, xid)) return;
    sub.pending.add(xid);
    this.#schedule(sub);
  }

  #fail(sub: Subscription<any>, e: unknown): void {
    sub.status = "error";
    sub.closed = true;
    this.#subs.delete(sub.id);
    sub.query.fail(e);
    if (this.#server) void this.#server.unsubscribe(sub);
    else void this.#unwatch(sub);
  }

  /** Streams lost in a row with nothing delivered between: past a few, the cause is not passing. */
  #losses = 0;

  #onLost(feed: Feed, e: Error): void {
    if (feed !== this.#feed) return;
    this.#feed = undefined;
    this.#starting = undefined;
    if (this.#ended) return;
    if (++this.#losses > 5) {
      for (const sub of [...this.#subs.values()]) this.#fail(sub, new LiveError(`The replication stream keeps failing: ${e.message}`, { cause: e }));
      return;
    }
    // Every query is read again on a new stream, after a pause that grows with each loss: nothing
    // is missed, and what did not change produces no event.
    const pause = Math.min(5000, 100 * 2 ** this.#losses);
    for (const sub of this.#subs.values()) {
      sub.resync = true;
      sub.snapshot = undefined;
      sub.dirty = true;
    }
    setTimeout(() => {
      for (const sub of this.#subs.values()) this.#schedule(sub);
    }, pause).unref();
  }

  #schedule(sub: Subscription<any>): void {
    sub.dirty = true;
    if (sub.running || this.#queue.includes(sub)) return;
    this.#queue.push(sub);
    // A burst of commits makes one rerun: the queue drains after the current turn.
    setImmediate(() => this.#drain());
  }

  #drain(): void {
    while (this.#running < Math.max(1, this.#pool.max - 1) && this.#queue.length) {
      const sub = this.#queue.shift()!;
      if (sub.closed || sub.running) continue;
      this.#running++;
      void this.#rerun(sub).finally(() => {
        this.#running--;
        if (sub.dirty && !sub.closed) this.#schedule(sub);
        if (sub.closed) void this.#unwatch(sub);
        this.#drain();
      });
    }
  }


  async #rerun<T>(sub: Subscription<T>): Promise<void> {
    sub.running = true;
    sub.dirty = false;
    sub.since = this.#seq + 1;
    const covered = new Set(sub.pending);
    sub.pending.clear();
    let run: Run;
    let feed: Feed;
    try {
      feed = await this.#ensureFeed();
      const c = await this.#pool.reserve();
      try {
        if (sub.awaiting.size) await this.#awaitVisible(c, sub.awaiting);
        if (feed.plugin === "pgoutput" && !sub.explained) await this.#explain(c, sub);
        run = feed.plugin === "pgkyber" ? await this.#capturePgkyber(c, feed, sub) : await this.#capturePgoutput(c, sub);
      } finally {
        this.#pool.release(c);
      }
    } catch (e) {
      sub.running = false;
      if (sub.closed) return;
      // A stream that was lost is not this query's failure: it runs again on the next one.
      if (!this.#feed && !this.#ended && sub.resync) {
        sub.dirty = true;
        await new Promise((r) => setTimeout(r, 200));
        return;
      }
      this.#fail(sub, e);
      return;
    }
    sub.running = false;
    sub.runs++;
    if (sub.closed) return;
    if (feed !== this.#feed) {
      // The stream was replaced while this ran: its read set is registered on the old one.
      sub.dirty = true;
      for (const x of covered) sub.pending.add(x);
      return;
    }

    // Recent commits that reach it by what it read just now: those its snapshot shows are in this
    // result (the ones read while it ran are this batch's); the others make it dirty again.
    const before = sub.relids;
    sub.relids = run.relids;
    sub.snapshot = run.snapshot;
    sub.awaiting.clear();
    for (const { seq, commit } of this.#log) {
      if (!this.#reaches(sub, commit)) continue;
      const xid = widen(commit.xid, run.snapshot.xmax);
      if (visible(run.snapshot, xid)) {
        if (seq >= sub.since) covered.add(xid);
      } else {
        sub.pending.add(xid);
        sub.awaiting.add(xid);
        sub.dirty = true;
      }
    }
    // With pgkyber, a table the old read set did not name was not watched until the new read set
    // was registered: read again to be sure no commit to it slipped between.
    if (feed.plugin === "pgkyber" && sub.started) for (const r of run.relids) if (!before.has(r)) sub.dirty = true;
    // pgoutput: a table just added to the publication was not streamed before; read again.
    if (run.again) sub.dirty = true;
    // A commit the stream reported before its backend left the proc array: not in this snapshot
    // yet, so the next run waits until it is.
    for (const x of [...covered])
      if (!visible(run.snapshot, x)) {
        covered.delete(x);
        sub.pending.add(x);
        sub.awaiting.add(x);
        sub.dirty = true;
      }

    try {
      this.#deliver(sub, run, [...covered].map(String), sub.resync);
    } catch (e) {
      this.#fail(sub, e);
      return;
    }
    sub.resync = false;
    sub.status = "live";
    this.#losses = 0;
  }

  #deliver<T>(sub: Subscription<T>, run: Run, txids: string[], resynced: boolean): void {
    const value = sub.statement.decode(run.rows, run.fields);
    const sigs = run.rows.map((r) => JSON.stringify(r));
    const list = Array.isArray(value);
    const ids =
      list && sub.options.key
        ? (value as unknown[]).map((row) => {
            const k = sub.options.key!(row as never);
            return typeof k === "string" ? k : JSON.stringify(k, (_, v) => (typeof v === "bigint" ? `${v}n` : v));
          })
        : sigs;
    const next: State<T> = { rows: run.rows, value, sigs, ids };
    const prev = sub.state;
    sub.state = next;
    if (!sub.started) {
      sub.started = true;
      sub.query.deliver({ ...sub.snapshotBatch(), txids, resynced });
      return;
    }
    const events: LiveEvent<T>[] = [];
    if (list && Array.isArray(prev!.value)) {
      if ((value as unknown[]).length !== run.rows.length)
        throw new LiveError("A live query's decode returned a list whose length is not the number of rows");
      const oldRows = prev!.value as unknown[];
      const newRows = value as unknown[];
      for (const e of diff(prev!.ids, prev!.sigs, ids, sigs)) {
        if (e.kind === "removed") events.push({ kind: "removed", index: e.index, row: oldRows[e.oldIndex], txids } as LiveEvent<T>);
        else if (e.kind === "added") events.push({ kind: "added", index: e.index, row: newRows[e.newIndex], txids } as LiveEvent<T>);
        else events.push({ kind: "changed", index: e.index, from: e.from, row: newRows[e.newIndex], previous: oldRows[e.oldIndex], txids } as LiveEvent<T>);
      }
    } else if (prev!.sigs.join("\n") !== sigs.join("\n")) {
      events.push({ kind: "changed", value, txids } as LiveEvent<T>);
    }
    if (events.length === 0 && !resynced) return;
    sub.query.deliver({ events, value, txids, resynced });
  }

  /**
   * One run without the extension, pipelined in one round trip: the snapshot, the scan counters,
   * the statement, the counters again. The tables whose counters moved are what it read.
   */
  async #capturePgoutput<T>(c: Connection, sub: Subscription<T>): Promise<Run> {
    const s = sub.statement;
    const begin = c.query("begin isolation level repeatable read read only");
    // A parallel worker's scans count in its own statistics, not this backend's.
    const serial = c.query("set local max_parallel_workers_per_gather = 0");
    const as = asSubscriber(c, sub);
    const head = c.query(`select pg_current_snapshot()::text, (${STATS})`);
    const body = c.query(s.text, s.params);
    const tail = c.query(STATS);
    const end = c.query("commit");
    let failed: unknown;
    const settle = async <R>(p: Promise<R>) => p.catch((e) => ((failed ??= e), undefined));
    const [, , , h, b, t] = await Promise.all([settle(begin), settle(serial), settle(as), settle(head), settle(body), settle(tail), settle(end)]);
    if (failed !== undefined) {
      if (c.status !== "I") await c.query("rollback").catch(() => {});
      throw failed;
    }
    type Stat = [relid: number, scans: number, relkind: string, persistence: string, schema: string, name: string, replident: string, keyed: boolean];
    const counts = (json: string) => new Map((JSON.parse(json) as Stat[]).map((r) => [r[0], r]));
    const was = counts(h!.rows[0]![1]!);
    const now = counts(t!.rows[0]![0]!);
    const relids = new Set<number>();
    let again = false;
    for (const [relid, row] of now) {
      if (row[1] <= (was.get(relid)?.[1] ?? 0)) continue;
      const name = `${ident(row[4])}.${ident(row[5])}`;
      if (row[3] !== "p") throw new LiveError(`The query reads ${name}, a ${row[3] === "u" ? "unlogged" : "temporary"} table, whose changes logical decoding does not report`);
      if (row[2] === "m") throw new LiveError(`The query reads ${name}, a materialized view, whose refreshes logical decoding does not report`);
      relids.add(relid);
      if (!(await this.#isPublished(relid))) {
        if (row[6] === "n" || (row[6] === "d" && !row[7]))
          throw new LiveError(
            `The query reads ${name}, which has no replica identity, so a change to it cannot say which row it was, and publishing it would make its UPDATEs and DELETEs fail. Give it a primary key, or ALTER TABLE ${name} REPLICA IDENTITY FULL; or install the pgkyber extension, which watches such a table whole.`,
          );
        await this.#publish(relid, name);
        again = true;
      }
    }
    return { rows: b!.rows, fields: b!.fields, snapshot: parseSnapshot(h!.rows[0]![0]!), relids, again };
  }

  /**
   * Adds a table to the publication, then waits for every transaction that was running when it
   * did to end: one of them may have written the table before the change, and its changes would
   * be decoded as unpublished.
   */
  async #publish(relid: number, name: string): Promise<void> {
    const c = await this.#pool.shared();
    try {
      await c.query(`alter publication ${ident(this.#publication)} add table ${name}`);
    } catch (e) {
      if ((e as { code?: string }).code !== "42710")
        throw new LiveError(
          `The query reads ${name}, which the publication "${this.#publication}" does not include, and this role cannot add it (${(e as Error).message}): ALTER PUBLICATION ${ident(this.#publication)} ADD TABLE ${name};`,
          { cause: e },
        );
    }
    const r = await c.query("select coalesce(array_agg(x)::text, '{}') from pg_snapshot_xip(pg_current_snapshot()) x");
    const running = r.rows[0]![0]!;
    // Ended means visible or aborted: the commit log says committed before the proc array does.
    const deadline = Date.now() + PUBLISH_WAIT_MS;
    for (let wait = 1; ; wait = Math.min(wait * 2, 100)) {
      const left = await c.query(
        "select x::text from unnest($1::xid8[]) x where pg_xact_status(x) = 'in progress' or (pg_xact_status(x) = 'committed' and not pg_visible_in_snapshot(x, pg_current_snapshot())) limit 1",
        [running],
      );
      if (left.rows.length === 0) break;
      if (Date.now() > deadline)
        throw new LiveError(
          `Adding ${name} to the publication "${this.#publication}" waits for the transactions running when it did, and transaction ${left.rows[0]![0]} is still running after ${PUBLISH_WAIT_MS / 1000} s (an idle transaction, or a prepared one): end it, and the live query can start.`,
        );
      await new Promise((resolve) => setTimeout(resolve, wait));
    }
    this.#published.set(relid, true);
  }

  async #isPublished(relid: number): Promise<boolean> {
    if (this.#published.get(relid)) return true;
    const c = await this.#pool.shared();
    const r = await c.query(
      `select 1 from pg_publication p where p.pubname = $1 and (p.puballtables or exists (
         select 1 from pg_publication_tables t join pg_class c on c.relname = t.tablename join pg_namespace n on n.oid = c.relnamespace and n.nspname = t.schemaname
         where t.pubname = p.pubname and c.oid = $2::oid))`,
      [this.#publication, String(relid)],
    );
    const yes = r.rows.length > 0;
    if (yes) this.#published.set(relid, true);
    return yes;
  }

  /** Waits until committed transactions are visible to a new snapshot, for a while at most. */
  async #awaitVisible(c: Connection, xids: Set<bigint>): Promise<void> {
    const list = `{${[...xids].join(",")}}`;
    const deadline = Date.now() + 2000;
    for (let wait = 1; Date.now() < deadline; wait = Math.min(wait * 2, 50)) {
      const r = await c.query("select bool_and(pg_visible_in_snapshot(x, pg_current_snapshot()) or pg_xact_status(x) = 'aborted') from unnest($1::xid8[]) x", [list]);
      if (r.rows[0]![0] === "t") return;
      await new Promise((resolve) => setTimeout(resolve, wait));
    }
  }

  /**
   * Without pgkyber nothing observes a run, so the statement's plan is read once for what no commit
   * can report: the clock and other values that change with no write, system catalogs, sequences,
   * foreign tables and sampled scans. A function body's own statements are not in the plan; the
   * extension sees those.
   */
  async #explain<T>(c: Connection, sub: Subscription<T>): Promise<void> {
    const s = sub.statement;
    const begin = c.query("begin");
    const as = asSubscriber(c, sub);
    const explained = c.query(`explain (verbose, format json) ${s.text}`, s.params);
    const end = c.query("commit");
    await Promise.all([begin, as, explained.catch(() => {}), end.catch(() => {})]);
    const r = await explained;
    const plan = JSON.parse(r.rows.map((row) => row[0]).join("\n")) as unknown;
    const relations = new Map<string, [string, string]>();
    let reason: string | undefined;
    const walk = (node: unknown): void => {
      if (reason || node === null || typeof node !== "object") return;
      if (Array.isArray(node)) return node.forEach(walk);
      const n = node as Record<string, unknown>;
      if (n["Node Type"] === "Foreign Scan") reason = "The query reads a foreign table, whose changes logical decoding does not report";
      if (n["Node Type"] === "Sample Scan") reason = "The query samples a table (TABLESAMPLE), which returns other rows with no write";
      if (typeof n["Relation Name"] === "string" && typeof n.Schema === "string") relations.set(`${n.Schema}.${n["Relation Name"]}`, [n.Schema, n["Relation Name"]]);
      for (const [k, v] of Object.entries(n)) {
        const texts = typeof v === "string" ? [v] : Array.isArray(v) && v.every((e) => typeof e === "string") ? (v as string[]) : [];
        if (k !== "Relation Name" && k !== "Schema" && k !== "Alias")
          for (const t of texts) {
            const m = CLOCK.exec(t);
            if (m) reason = `The query calls ${m[1] ? `${m[1]}()` : m[2]}, whose value changes with no write, so no commit can say when its result changes`;
          }
        if (typeof v === "object") walk(v);
      }
    };
    walk(plan);
    if (!reason && relations.size) {
      const pairs = [...relations.values()];
      const kinds = await c.query(
        "select n.nspname, c.relname, c.relkind from pg_class c join pg_namespace n on n.oid = c.relnamespace where (n.nspname, c.relname) in (select * from unnest($1::text[], $2::text[]))",
        [encode(pairs.map((p) => p[0])), encode(pairs.map((p) => p[1]))],
      );
      for (const [schema, name, kind] of kinds.rows) {
        if (schema === "pg_catalog" || schema === "information_schema") reason = `The query reads the system catalog ${schema}.${name}, whose changes logical decoding does not report`;
        else if (kind === "S") reason = `The query reads the sequence ${schema}.${name}, whose changes logical decoding does not report`;
        else if (kind === "f") reason = `The query reads ${schema}.${name}, a foreign table, whose changes logical decoding does not report`;
        if (reason) break;
      }
    }
    if (reason) throw new LiveError(reason);
    sub.explained = true;
  }

  /**
   * One run with the pgkyber extension, pipelined in one round trip. Before the snapshot, the
   * query is watched provisionally (the tables it read last time, or every table the first time);
   * then the observer captures what this run reads, and capture_end registers it in its place.
   */
  async #capturePgkyber<T>(c: Connection, feed: Feed, sub: Subscription<T>): Promise<Run> {
    const s = sub.statement;
    // The read set text pgkyber's plugin reads (pgkyber/src/pgkyber.h): every table the first time,
    // then each table the last run read, whole.
    const provisional = sub.started && sub.relids.size ? [...sub.relids].map((r) => `R ${r} C\n`).join("") : "A\n";
    const watch = c.query("select kyber.watch($1, $2, $3)", [feed.slot, String(sub.id), provisional]);
    const begin = c.query("begin isolation level repeatable read read only");
    const as = asSubscriber(c, sub);
    const head = c.query("select pg_current_snapshot()::text, kyber.capture_begin()");
    const body = c.query(s.text, s.params);
    const tail = c.query("select kyber.capture_end($1, $2)", [feed.slot, String(sub.id)]);
    const end = c.query("commit");
    let failed: unknown;
    const settle = async <R>(p: Promise<R>) => p.catch((e) => ((failed ??= e), undefined));
    const [, , , h, b, t] = await Promise.all([settle(watch), settle(begin), settle(as), settle(head), settle(body), settle(tail), settle(end)]);
    if (failed !== undefined) {
      if (c.status !== "I") await c.query("rollback").catch(() => {});
      await c.query("select kyber.capture_reset()").catch(() => {});
      throw failed;
    }
    const capture = JSON.parse(t!.rows[0]![0]!) as { relations: { oid: number; name: string }[]; refused?: string };
    if (capture.refused) throw new LiveError(capture.refused);
    return {
      rows: b!.rows,
      fields: b!.fields,
      snapshot: parseSnapshot(h!.rows[0]![0]!),
      relids: new Set(capture.relations.map((r) => r.oid)),
    };
  }

  async end(): Promise<void> {
    this.#ended = true;
    for (const sub of this.#subs.values()) {
      sub.closed = true;
      sub.query.fail(new LiveError("The client ended"));
    }
    this.#subs.clear();
    const f = this.#feed;
    this.#feed = undefined;
    await f?.stop();
    await this.#server?.stop();
  }
}

// ---------------------------------------------------------------------------------------------

/**
 * Live queries rerun inside the server, by pgkyber's worker (shared_preload_libraries): each is one
 * kyber.subscribe(), and one connection waits in kyber.next() for every result's edits, which are
 * applied to the rows the client holds. The client opens no replication stream.
 */
class Server {
  readonly #pool: Pool;
  readonly #options: ConnectionOptions;
  readonly #fail: (sub: Subscription<any>, e: unknown) => void;
  readonly #deliver: (sub: Subscription<any>, run: Run, txids: string[], resynced: boolean) => void;
  /** This client's channel: a random 63-bit number its results are written under. */
  readonly channel = (BigInt.asUintN(63, BigInt(`0x${randomBytes(8).toString("hex")}`)) || 1n).toString();
  #epoch = "0";
  #after = "0";
  #byId = new Map<string, Subscription<any>>();
  #ids = new Map<Subscription<any>, string>();
  #rows = new Map<Subscription<any>, { rows: (string | null)[][]; fields: Field[] }>();
  #listening: Promise<void> | undefined;
  #conn: Connection | undefined;
  #stopped = false;

  constructor(pool: Pool, options: ConnectionOptions, fail: (sub: Subscription<any>, e: unknown) => void, deliver: (sub: Subscription<any>, run: Run, txids: string[], resynced: boolean) => void) {
    this.#pool = pool;
    this.#options = options;
    this.#fail = fail;
    this.#deliver = deliver;
  }

  async subscribe(sub: Subscription<any>): Promise<void> {
    this.#stopped = false;
    try {
      const c = await this.#pool.shared();
      // The worker reads timestamps in this client's zone, so their text is what a query here returns.
      const settings = ["TimeZone", c.parameters.TimeZone ?? "UTC", ...Object.entries(sub.options.as?.settings ?? {}).flat()];
      const r = await c.query("select id::text, epoch::text from kyber.subscribe($1, $2, $3::text[], $4::text[], $5::regrole)", [
        this.channel,
        sub.statement.text,
        encode([...sub.statement.params]),
        encode(settings),
        sub.options.as?.role ?? null,
      ]);
      const [id, epoch] = r.rows[0] as [string, string];
      this.#byId.set(id, sub);
      this.#ids.set(sub, id);
      if (epoch !== this.#epoch) this.#epoch = epoch;
      this.#listening ??= this.#listen();
    } catch (e) {
      this.#fail(sub, e);
    }
  }

  async unsubscribe(sub: Subscription<any>): Promise<void> {
    const id = this.#ids.get(sub);
    if (id === undefined) return;
    this.#ids.delete(sub);
    this.#byId.delete(id);
    this.#rows.delete(sub);
    const c = await this.#pool.shared().catch(() => undefined);
    await c?.query("select kyber.unsubscribe($1)", [id]).catch(() => {});
  }

  async #listen(): Promise<void> {
    while (!this.#stopped) {
      try {
        this.#conn ??= await new Connection({ ...this.#options, params: { ...this.#options.params, application_name: "kyberpg live" } }).connect();
        const r = await this.#conn.query("select seq::text, sub::text, body from kyber.next($1, $2, $3, $4)", [this.channel, this.#after, "5000", this.#epoch]);
        for (const [seq, id, body] of r.rows as [string, string, string][]) this.#receive(seq, id, JSON.parse(body));
      } catch (e) {
        if (this.#stopped) break;
        this.#conn?.close().catch(() => {});
        this.#conn = undefined;
        await new Promise((resolve) => setTimeout(resolve, 200));
      }
    }
    this.#listening = undefined;
  }

  #receive(seq: string, id: string, body: Record<string, unknown>): void {
    if (BigInt(seq) > BigInt(this.#after)) this.#after = seq;
    if (id === "0") {
      // The worker restarted (or this client subscribed before it ran): subscribe every query again.
      const subs = [...this.#ids.keys()];
      this.#byId.clear();
      this.#ids.clear();
      this.#epoch = String(body.epoch ?? "0");
      for (const sub of subs) {
        sub.resync = true;
        void this.subscribe(sub);
      }
      return;
    }
    const sub = this.#byId.get(id);
    if (!sub) return;
    if (typeof body.error === "string") {
      this.#ids.delete(sub);
      this.#byId.delete(id);
      this.#fail(sub, new LiveError(body.error));
      return;
    }
    const txids = (body.txids as string[]) ?? [];
    let held = this.#rows.get(sub);
    if (Array.isArray(body.cols)) {
      held = {
        rows: body.rows as (string | null)[][],
        fields: (body.cols as [string, number][]).map(([name, type]) => ({ name, type, table: 0, column: 0, typmod: -1 })),
      };
    } else if (held && Array.isArray(body.edits)) {
      const rows = [...held.rows];
      for (const edit of body.edits as [string, number, unknown?][]) {
        if (edit[0] === "r") rows.splice(edit[1], 1);
        else if (edit[0] === "a") rows.splice(edit[1], 0, edit[2] as (string | null)[]);
        else rows.splice(edit[2] as number, 0, ...rows.splice(edit[1], 1));
      }
      held = { rows, fields: held.fields };
    } else return;
    this.#rows.set(sub, held);
    const resynced = sub.resync;
    sub.resync = false;
    this.#deliver(sub, { rows: held.rows, fields: held.fields, snapshot: { xmin: 0n, xmax: 0n, xip: new Set() }, relids: new Set() }, txids, resynced);
  }

  async stop(): Promise<void> {
    this.#stopped = true;
    const conn = this.#conn;
    this.#conn = undefined;
    await conn?.close();
  }
}
