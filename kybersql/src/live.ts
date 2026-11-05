// Live queries. A live query is its statement's result, read again after every commit that can
// change it and compared with the last one, so every state it delivers is one Postgres returned.
//
// Live queries need the kyber extension, and run in one of two places:
//
// - Inside the server (`server`), where kyber is preloaded: its worker reruns each query and
//   sends the edits of each changed result (the Server class below).
// - In the client (`client`), where the extension is created: kyber's observer records the index
//   ranges and row keys each run read (the read half), its output plugin matches every committed
//   change against them on a replication stream of this client's (the write half,
//   replication.ts), and the driver reruns a query in a REPEATABLE READ transaction when a commit
//   reaches it. A commit that the rerun's snapshot already shows is skipped, one it does not show
//   marks the query dirty again: so no commit is missed between a rerun and the next, and none
//   counts twice.
import { randomBytes } from "node:crypto";
import { execute, type Field, type Link, type PgClient, type PgHandle, type Result, single, type Typed } from "./client.ts";
import { Digest } from "./digest.ts";
import { PostgresError } from "./errors.ts";
import { diff } from "./diff.ts";
import { type LiveSettings, resolve } from "./options.ts";
import { type Commit, Feed, formatLsn, parseLsn } from "./replication.ts";
import { parseSnapshot, type Snapshot, visible, widen } from "./snapshot.ts";
import { encode, type Types } from "./values.ts";

/** A statement, its parameters as text, and how its rows become its output. */
export interface Statement<T> {
  text: string;
  params: readonly (string | null)[];
  decode(rows: (string | null)[][], fields: Field[]): T;
  /** Learns what `decode` needs of the columns' types, through `h`, before it runs; undefined when it needs nothing. */
  learn?(fields: Field[], h: PgHandle, shared: boolean): Promise<void> | undefined;
  /**
   * The output from rows postgres.js built with kybersql's decoders as its parsers, where it did:
   * SQL written by hand, run once. Columns of a type the database created are their text there.
   */
  direct?(rows: Record<string, unknown>[], fields: Field[]): T;
  /** The names of the columns that identify each row, from a Standard Query's `key`. */
  key?: readonly string[];
  /**
   * Whether a list result must have a total order to be watched: a Standard Query's, which says so
   * with `ordered: true`. Undefined for SQL written by hand, whose order nothing reports.
   */
  ordered?: boolean;
  /**
   * A Standard Query's own columns, where it gives them with an `output`: each column's decoder by
   * its name, which postgres.js runs as it reads each value, and the output of the rows built so.
   */
  typed?: { decoders: Typed; names: readonly string[]; output(rows: readonly Record<string, unknown>[]): T };
}

type RowOf<T> = T extends readonly (infer R)[] ? R : never;

/** The positions of a key's columns among a result's; undefined when there is no key, or a name is missing or repeated. */
function keyColumns(key: readonly string[] | undefined, fields: readonly Field[]): number[] | undefined {
  if (!key || key.length === 0) return undefined;
  const positions: number[] = [];
  for (const name of key) {
    const i = fields.findIndex((f) => f.name === name);
    if (i < 0 || fields.findIndex((f, j) => j > i && f.name === name) >= 0) return undefined;
    positions.push(i);
  }
  return positions;
}

/**
 * A change to a live result that is a list, in Firestore's shape: `newIndex` into the list as the
 * earlier events of its batch left it with this one applied, `oldIndex` into it before this one.
 * `key` is the row's identity where the result has one: the `key` option's value, else the
 * Standard Query's key columns, as an object of their values.
 */
export type RowEvent<R> =
  | { kind: "added"; row: R; newIndex: number; key?: unknown; txids: string[] }
  | { kind: "changed"; row: R; previous: R; oldIndex: number; newIndex: number; key?: unknown; txids: string[] }
  | { kind: "removed"; row: R; oldIndex: number; key?: unknown; txids: string[] };

/** A change to a live result that is one value: an object, `null`, a count. */
export type ValueEvent<T> = { kind: "changed"; value: T; previous: T; txids: string[] };

/** The events of a live query: row events for a list, value events for anything else. Changes only. */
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

type Of<E, K> = Extract<E, { kind: K }>;

/**
 * The handlers of a live query, each called with each change as it is delivered, in order: row
 * handlers for a list (none for a one-row or value query, a type error there), and `onValue` with
 * the whole result after each delivery that changed it. None is called for the first result.
 */
export type WatchHandlers<T> = [T] extends [readonly unknown[]]
  ? {
      onAdded?(e: Of<RowEvent<RowOf<T>>, "added">): void;
      onChanged?(e: Of<RowEvent<RowOf<T>>, "changed">): void;
      onRemoved?(e: Of<RowEvent<RowOf<T>>, "removed">): void;
      onValue?(value: T): void;
    }
  : {
      onAdded?: never;
      onRemoved?: never;
      onChanged?(e: ValueEvent<T>): void;
      onValue?(value: T): void;
    };

/** What `watch()` takes: the live query's options and its handlers. */
export type WatchOptions<T> = LiveQueryOptions<T> & WatchHandlers<T>;

export interface SyncOptions {
  /** How long to wait, in milliseconds; 10 seconds by default. */
  timeout?: number;
}

const SYNC_TIMEOUT_MS = 10_000;
/** How often, and for how long, a client asks the primary to log what a slot on a standby waits for. */
const NUDGE_EVERY_MS = 200;
const NUDGE_MS = 60_000;
/** A statement that failed through no fault of its own: a connection lost, a server restarting, a recovery conflict. */
const transient = (e: unknown): boolean => {
  const { name, code } = e as { name?: string; code?: string };
  return name === "ConnectionError" || (code !== undefined && /^(40001|57P0[123]|08|CONNECT|ECONN)/.test(code));
};
/** How long a body for a subscription not known yet waits for the kyber.subscribe calls in flight. */
const MAKING_WAIT_MS = 5_000;

/** Why a statement cannot be live, or why a live query stopped. */
export class LiveError extends Error {
  override name = "LiveError";
}

/** Freezes a result deeply enough to stop an accidental edit: it, its rows, and their objects and arrays. */
function deepFreeze<T>(value: T): T {
  if (value === null || typeof value !== "object" || Object.isFrozen(value) || ArrayBuffer.isView(value)) return value;
  Object.freeze(value);
  for (const v of Object.values(value as object)) deepFreeze(v);
  return value;
}

// ---------------------------------------------------------------------------------------------

interface Consumer {
  mode: "events" | "batches";
  queue: unknown[];
  wake: (() => void) | undefined;
  error: unknown;
  done: boolean;
}

/**
 * A live query, which `watch()` resolves to once its first result is in: `initialData`, that
 * result, frozen; `data`, the result now, kept current by every change; the changes themselves,
 * through the options' handlers, as an async iterable of events, and as batches. `close()` ends it,
 * as do `await using` and the options' `signal`.
 */
export class LiveQuery<T> implements AsyncIterable<LiveEvent<T>> {
  readonly #manager: LiveManager;
  readonly #options: WatchOptions<T>;
  readonly #sub: Subscription<T>;
  #consumers = new Set<Consumer>();
  #closed = false;
  #error: unknown;
  #initial: T | undefined;
  #data: T | undefined;
  #settle: { resolve(q: LiveQuery<T>): void; reject(e: unknown): void } | undefined;
  /** Settles once the first result is in, or the live query failed or closed before it. */
  readonly ready: Promise<LiveQuery<T>>;

  constructor(manager: LiveManager, statement: Statement<T>, options: WatchOptions<T>) {
    this.#manager = manager;
    this.#options = options;
    this.ready = new Promise((resolve, reject) => (this.#settle = { resolve, reject }));
    this.ready.catch(() => {});
    this.#sub = manager.open(statement, options, this);
    const signal = options.signal;
    if (signal?.aborted) void this.#abort(signal);
    else signal?.addEventListener("abort", () => void this.#abort(signal), { once: true });
  }

  async #abort(signal: AbortSignal): Promise<void> {
    this.#settle?.reject(signal.reason ?? new LiveError("The live query was aborted"));
    this.#settle = undefined;
    await this.close();
  }

  get status(): LiveStatus {
    if (this.#closed) return "closed";
    return this.#sub.status;
  }

  /** The first result, frozen: never mutated, whatever changes after it. */
  get initialData(): Readonly<T> {
    return this.#initial as T;
  }

  /** The result now: the first, then kept current by every change delivered (a list is changed in place). */
  get data(): T {
    return this.#data as T;
  }

  /** How many times the statement has run: once for the first result, then once per rerun. */
  get runs(): number {
    return this.#sub.runs;
  }

  /**
   * How many times the result this client rebuilt from the worker's edits was found not to be the
   * worker's (a delivery missed or seen twice, or a digest that differs) and was made again. Always
   * 0 when the query reruns in the client, which reads every result whole.
   */
  get repairs(): number {
    return this.#sub.repairs;
  }

  /** The changes, as they are delivered after the iteration starts. Ending a loop ends only that loop. */
  [Symbol.asyncIterator](): AsyncIterator<LiveEvent<T>> {
    return this.#iterate("events");
  }
  /** One batch per delivery of changes, with the txids it covers. */
  batches(): AsyncIterable<LiveBatch<T>> {
    return { [Symbol.asyncIterator]: () => this.#iterate("batches") as AsyncIterator<LiveBatch<T>> };
  }

  /**
   * Resolves once the result reflects every transaction committed before the call: each one that
   * changed it is in `data`, and was delivered.
   */
  sync(options: SyncOptions = {}): Promise<void> {
    if (this.#error !== undefined) return Promise.reject(this.#error);
    if (this.#closed) return Promise.reject(new LiveError("The live query is closed"));
    return this.#manager.sync(this.#sub, options.timeout ?? SYNC_TIMEOUT_MS);
  }

  /**
   * Resolves once the result reflects the transaction `txid`, as `pg_current_xact_id()::text`
   * prints it: at once if a delivery named it, else once it has committed and the result has
   * caught up with it. Rejects if it rolls back.
   */
  awaitTxId(txid: string | bigint, options: SyncOptions = {}): Promise<void> {
    if (this.#error !== undefined) return Promise.reject(this.#error);
    if (this.#closed) return Promise.reject(new LiveError("The live query is closed"));
    return this.#manager.awaitTxId(this.#sub, String(txid), options.timeout ?? SYNC_TIMEOUT_MS);
  }

  #iterate(mode: Consumer["mode"]): AsyncIterator<any> {
    const consumer: Consumer = { mode, queue: [], wake: undefined, error: this.#error, done: this.#closed && this.#error === undefined };
    if (!this.#closed) this.#consumers.add(consumer);
    const finish = async () => {
      consumer.done = true;
      this.#consumers.delete(consumer);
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

  /**
   * Called by the subscription with the first result, and `again`, which decodes it once more:
   * one copy is frozen as `initialData`, the other is `data`. A list a Standard Query does not
   * order totally is refused here, since its rows' positions would not be the result's.
   */
  start(value: T, again: () => T): void {
    if (this.#sub.statement.ordered === false && Array.isArray(value)) {
      this.#manager.fail(
        this.#sub,
        new LiveError(
          "A watched list needs a total order, so that each row's position is the result's: end the query's ORDER BY with a column, or columns, unique among its rows (a primary key)",
        ),
      );
      return;
    }
    this.#initial = deepFreeze(value);
    this.#data = again();
    this.#settle?.resolve(this);
    this.#settle = undefined;
  }

  /** Called by the subscription with each delivery of changes. */
  deliver(batch: LiveBatch<T>): void {
    this.#apply(batch);
    for (const c of this.#consumers) {
      if (c.mode === "batches") c.queue.push(batch);
      else c.queue.push(...batch.events);
      c.wake?.();
    }
    if (batch.events.length === 0) return;
    const o = this.#options as WatchHandlers<unknown[]> & WatchHandlers<{}>;
    for (const e of batch.events as { kind: string }[]) {
      const handler = e.kind === "added" ? o.onAdded : e.kind === "removed" ? o.onRemoved : o.onChanged;
      if (handler) call(handler as (e: unknown) => void, e);
    }
    if (o.onValue) call(o.onValue as (v: unknown) => void, batch.value);
  }

  /** `data` brought up to date by a batch's events, in order; a list is changed in place. */
  #apply(batch: LiveBatch<T>): void {
    const data = this.#data;
    if (!Array.isArray(data) || !Array.isArray(batch.value)) {
      this.#data = batch.value;
      return;
    }
    for (const e of batch.events as RowEvent<unknown>[]) {
      if (e.kind === "added") data.splice(e.newIndex, 0, e.row);
      else if (e.kind === "removed") data.splice(e.oldIndex, 1);
      else {
        data.splice(e.oldIndex, 1);
        data.splice(e.newIndex, 0, e.row);
      }
    }
    // The events rebuild the result by construction; a result read again after a lost stream is taken whole.
    if (data.length !== batch.value.length || batch.resynced) data.splice(0, data.length, ...(batch.value as unknown[]));
  }

  /** Called by the subscription when it fails: `watch()` rejects if it had not resolved, and every reader's next step throws. */
  fail(e: unknown): void {
    this.#error = e;
    this.#settle?.reject(e);
    this.#settle = undefined;
    for (const c of this.#consumers) {
      c.error = e;
      c.wake?.();
    }
    this.#consumers.clear();
  }

  /** Ends every reader and the subscription. */
  async close(): Promise<void> {
    if (this.#closed) return;
    this.#closed = true;
    this.#settle?.reject(new LiveError("The live query closed before its first result"));
    this.#settle = undefined;
    for (const c of this.#consumers) {
      c.done = true;
      c.wake?.();
    }
    this.#consumers.clear();
    await this.#manager.close(this.#sub);
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.close();
  }
}

/** Calls a caller's handler: what it throws is the caller's, thrown where nothing of the live query's is waiting on it. */
function call(handler: (x: unknown) => void, x: unknown): void {
  try {
    handler(x);
  } catch (e) {
    queueMicrotask(() => {
      throw e;
    });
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
  runs = 0;
  /** Why it failed. */
  error: unknown;
  /** The transactions deliveries named, the latest thousand. */
  named = new Set<string>();
  /** How many times its result was found not to be the worker's, and made again. */
  repairs = 0;

  constructor(id: number, statement: Statement<T>, options: LiveQueryOptions<T>, query: LiveQuery<T>) {
    this.id = id;
    this.statement = statement;
    this.options = options;
    this.query = query;
  }

  get value(): T | undefined {
    return this.state?.value;
  }

  saw(txids: readonly string[]): void {
    for (const t of txids) {
      this.named.add(t);
      if (this.named.size > 1000) this.named.delete(this.named.values().next().value!);
    }
  }

}

/** The capture of one run: what it read and the snapshot it read it in. */
interface Run {
  rows: (string | null)[][];
  fields: Field[];
  snapshot: Snapshot;
  relids: Set<number>;
}

/** In a run's transaction, the subscriber's role and settings, local to it; one statement, pipelined. */
function asSubscriber(q: Query, sub: Subscription<any>): Promise<unknown> {
  const as = sub.options.as;
  const pairs = [...(as?.role !== undefined ? [["role", as.role]] : []), ...Object.entries(as?.settings ?? {})];
  if (pairs.length === 0) return Promise.resolve();
  return q("select set_config(n, v, true) from unnest($1::text[], $2::text[]) as s(n, v)", [encode(pairs.map((p) => p[0])), encode(pairs.map((p) => p[1]))]);
}

/** One statement on a connection: its text, its parameters as text, whether to name it there. */
type Query = (text: string, params?: readonly (string | null)[]) => Promise<Result>;

/** Recent commits kept for the runs to check: more than any run's window of commits not yet visible. */
const LOG_SIZE = 10_000;
export class LiveManager {
  readonly #link: Link;
  readonly #max: number;
  readonly #types: Types;
  readonly #settings: LiveSettings;
  /** Where live queries go when not where everything else does: a standby. */
  readonly #elsewhere: Link | undefined;
  #feed: Feed | undefined;
  #starting: Promise<Feed> | undefined;
  #subs = new Map<number, Subscription<any>>();
  #nextId = 1;
  /** Commits read while a rerun was running, for that rerun to check when it ends. */
  #log: { seq: number; commit: Commit }[] = [];
  #seq = 0;
  #running = 0;
  #queue: Subscription<any>[] = [];
  #ended = false;
  /** Who waits for the next sign of progress: a delivery, a rerun's end, the stream moving on. */
  #waiters = new Set<() => void>();
  #requested = 0;

  constructor(link: Link, max: number, types: Types, settings: LiveSettings, elsewhere?: Link) {
    this.#link = link;
    this.#elsewhere = elsewhere;
    this.#max = max;
    this.#types = types;
    this.#settings = settings;
  }

  /** One statement on the shared pool. */
  #query: Query = (text, params = []) => execute(this.#link.sql, this.#link.text, text, params, true);

  /** A connection of the pool's for this caller alone, until `release`, and a way to run statements on it. */
  async #reserve(): Promise<{ query: Query; handle: PgHandle; release(): void }> {
    const h = await this.#link.sql.reserve();
    return { query: (text, params = []) => execute(h, this.#link.text, text, params), handle: h, release: () => h.release() };
  }

  /** Learns the types a statement's decode needs, through `h`, when it needs any. */
  async #learn(sub: Subscription<any>, fields: Field[], h: PgHandle): Promise<void> {
    const learning = sub.statement.learn?.(fields, h, false);
    if (learning) await learning;
  }

  /** A live query of `statement`, once its first result is in. */
  subscribe<T>(statement: Statement<T>, options: WatchOptions<T>): Promise<LiveQuery<T>> {
    return new LiveQuery(this, statement, options).ready;
  }

  /** Ends a live query with an error. */
  fail(sub: Subscription<any>, e: unknown): void {
    this.#fail(sub, e);
  }

  #wake(): void {
    const waiters = [...this.#waiters];
    this.#waiters.clear();
    for (const w of waiters) w();
  }

  /** Resolves at the next sign of progress, or after `ms`. */
  #progress(ms: number): Promise<void> {
    return new Promise((resolve) => {
      const done = () => {
        clearTimeout(timer);
        this.#waiters.delete(done);
        resolve();
      };
      const timer = setTimeout(done, ms);
      timer.unref();
      this.#waiters.add(done);
    });
  }

  /**
   * Resolves once a subscription's result reflects every transaction committed before the call.
   * The target is kyber.position(), past the commit of every transaction visible now and flushed
   * (an asynchronous commit is visible before its record is flushed); inside the server, the
   * worker says when every result of every commit before it is written, and in the client, the
   * stream says how far it decoded and the subscription then has no rerun left. A subscription
   * being made again after its worker restarted has not caught up until its new result arrives.
   */
  async sync(sub: Subscription<any>, timeout: number): Promise<void> {
    const deadline = Date.now() + timeout;
    const target = parseLsn((await this.#query("select kyber.position()::text")).rows[0]![0]!);
    const mode = await this.#mode();
    for (;;) {
      if (sub.error !== undefined) throw sub.error;
      if (sub.closed) throw new LiveError("The live query closed before it caught up");
      const left = deadline - Date.now();
      if (mode === "server") {
        const current = sub.started && !sub.resync;
        if (current && this.#server!.processed >= target) return;
        if (left <= 0) throw new LiveError(`The live query did not catch up within ${timeout} ms`);
        if (current) await this.#server!.wait(target, Math.min(left, 5000));
        else await this.#progress(Math.min(left, 50));
        continue;
      }
      const feed = this.#feed;
      if (feed && feed.position >= target && sub.started && !sub.dirty && !sub.running) return;
      if (left <= 0) throw new LiveError(`The live query did not catch up within ${timeout} ms`);
      // A keepalive says how far the stream decoded; ask for one, at most every 10 ms.
      if (feed && feed.position < target && Date.now() - this.#requested >= 10) {
        this.#requested = Date.now();
        feed.requestPosition();
      }
      await this.#progress(Math.min(left, 10));
    }
  }

  /** Resolves once a subscription's result reflects one transaction, after it commits. */
  async awaitTxId(sub: Subscription<any>, txid: string, timeout: number): Promise<void> {
    const deadline = Date.now() + timeout;
    for (;;) {
      if (sub.named.has(txid)) return;
      const status = (await this.#query("select pg_xact_status($1::xid8)", [txid])).rows[0]![0];
      if (status === "committed") return this.sync(sub, Math.max(1, deadline - Date.now()));
      if (status === "aborted") throw new LiveError(`Transaction ${txid} rolled back`);
      if (status === null) throw new LiveError(`The server no longer knows whether transaction ${txid} committed`);
      if (Date.now() >= deadline) throw new LiveError(`Transaction ${txid} did not commit within ${timeout} ms`);
      await this.#progress(5);
    }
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

  #resolvedMode: Promise<"server" | "client"> | undefined;
  #server: Server | undefined;

  /**
   * Where this client's live queries rerun: inside the server where kyber is preloaded, else in
   * the client over a replication stream kyber's plugin filters. Without the extension, nowhere.
   */
  #mode(): Promise<"server" | "client"> {
    this.#resolvedMode ??= (async () => {
      const wanted = this.#elsewhere ? "server" : (this.#settings.mode ?? "auto");
      const link = this.#elsewhere ?? this.#link;
      const there: Query = (text, params = []) => execute(link.sql, link.text, text, params, true);
      const installed = (await there("select 1 from pg_extension where extname = 'kyber'")).rows.length > 0;
      if (!installed)
        throw new LiveError(
          "Live queries need the kyber extension, which this database does not have: install it on the server, then CREATE EXTENSION kyber. Preloaded too (shared_preload_libraries = 'kyber'), it reruns them inside Postgres.",
        );
      const preloaded = wanted !== "client" && (await there("select kyber.server()")).rows[0]![0] !== null;
      if (wanted === "server" && !preloaded)
        throw new LiveError("Live queries inside the server need the kyber extension preloaded: shared_preload_libraries = 'kyber', and a restart");
      const mode = preloaded ? "server" : "client";
      if (mode === "server")
        this.#server = new Server(
          link,
          (sub, e) => this.#fail(sub, e),
          (sub, run, txids, resynced) => this.#serverDeliver(sub, run, txids, resynced),
          () => this.#wake(),
          this.#elsewhere ? () => this.#query("select kyber.log_standby_snapshot()") : undefined,
        );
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

  /** Withdraws a query's read set from the stream: a closed or failed query reaches nothing. */
  async #unwatch(sub: Subscription<any>): Promise<void> {
    const feed = this.#feed;
    if (!feed || sub.running) return; // a running query is withdrawn when its run ends
    await this.#query("select kyber.unwatch($1, $2)", [feed.slot, String(sub.id)]).catch(() => {});
  }

  /** The replication stream, started on first use. */
  async #ensureFeed(): Promise<Feed> {
    if (this.#feed) return this.#feed;
    this.#starting ??= (async () => {
      if ((await this.#mode()) === "server") throw new LiveError("Live queries inside the server open no replication stream");
      const url = this.#settings.url;
      const open = (params: Record<string, string>): PgClient => (url ? single(resolve(url, {}), params) : this.#link.open(params));
      const feed = new Feed(open, {
        commit: (c) => this.#onCommit(feed, c),
        progress: () => this.#wake(),
        lost: (e) => this.#onLost(feed, e),
        refused: (id, reason) => {
          const sub = this.#subs.get(id);
          if (sub) this.#fail(sub, new LiveError(`kyber refused the live query's read set: ${reason}`));
        },
      });
      try {
        await feed.start();
      } catch (e) {
        const hint = (e as { hint?: string }).hint;
        if (/output_plugin_libraries/.test(`${(e as Error).message} ${(e as { detail?: string }).detail ?? ""}`))
          throw new LiveError(
            `The server does not let replication connections load kyber's output plugin. As a superuser: ALTER SYSTEM SET output_plugin_libraries = 'pgoutput', 'test_decoding', 'kyber'; SELECT pg_reload_conf(); (keeping any other library already listed)`,
            { cause: e },
          );
        throw hint ? new LiveError(`${(e as Error).message} (${hint})`, { cause: e }) : e;
      }
      // From here every way out but the last stops the stream, so that no replication connection,
      // and no slot, outlives the start: the client may end, or its last live query close, while it starts.
      try {
        if (this.#ended) throw new LiveError("The client ended");
        // kyber takes read sets only from the stream's own role.
        const queries = (await this.#query("select current_user")).rows[0]![0];
        if (queries !== feed.role)
          throw new LiveError(
            `kyber registers a live query's read set on the replication stream only from the stream's own role: the stream signs in as "${feed.role}" and the queries as "${queries}". Use one role for both.`,
          );
        if (this.#ended) throw new LiveError("The client ended");
        if (this.#subs.size === 0) throw new LiveError("Every live query closed while the stream was starting");
      } catch (e) {
        await feed.stop();
        throw e;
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
    return commit.subs.includes(sub.id);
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
    sub.error = e;
    sub.closed = true;
    this.#wake();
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
    while (this.#running < Math.max(1, this.#max - 1) && this.#queue.length) {
      const sub = this.#queue.shift()!;
      if (sub.closed || sub.running) continue;
      this.#running++;
      void this.#rerun(sub).finally(() => {
        this.#running--;
        if (sub.dirty && !sub.closed) this.#schedule(sub);
        if (sub.closed) void this.#unwatch(sub);
        this.#wake();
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
      const c = await this.#reserve();
      try {
        if (sub.awaiting.size) await this.#awaitVisible(c.query, sub.awaiting);
        run = await this.#capture(c.query, feed, sub);
        await this.#learn(sub, run.fields, c.handle);
      } finally {
        c.release();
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
    // A table the old read set did not name was not watched until the new read set was
    // registered: read again to be sure no commit to it slipped between.
    if (sub.started) for (const r of run.relids) if (!before.has(r)) sub.dirty = true;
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
    sub.saw(txids);
    const value = sub.statement.decode(run.rows, run.fields);
    const sigs = run.rows.map((r) => JSON.stringify(r));
    const list = Array.isArray(value);
    // A row's identity: the caller's key, else the query's own (a Standard Query's `key`, read from
    // those columns' text as the server wrote it), else the row's whole content.
    const columns = list && !sub.options.key ? keyColumns(sub.statement.key, run.fields) : undefined;
    const ids =
      list && sub.options.key
        ? (value as unknown[]).map((row) => {
            const k = sub.options.key!(row as never);
            return typeof k === "string" ? k : JSON.stringify(k, (_, v) => (typeof v === "bigint" ? `${v}n` : v));
          })
        : columns
          ? run.rows.map((r) => JSON.stringify(columns.map((i) => r[i])))
          : sigs;
    const next: State<T> = { rows: run.rows, value, sigs, ids };
    const prev = sub.state;
    sub.state = next;
    if (!sub.started) {
      sub.started = true;
      sub.query.start(value, () => sub.statement.decode(run.rows, run.fields));
      return;
    }
    const events: LiveEvent<T>[] = [];
    if (list && Array.isArray(prev!.value)) {
      if ((value as unknown[]).length !== run.rows.length)
        throw new LiveError("A live query's decode returned a list whose length is not the number of rows");
      const oldRows = prev!.value as unknown[];
      const newRows = value as unknown[];
      // The row's identity, where the result has one: the key option's value, else the key columns' values.
      const keyOf = sub.options.key
        ? (row: unknown) => ({ key: sub.options.key!(row as never) })
        : sub.statement.key && columns
          ? (row: unknown) => (row !== null && typeof row === "object" ? { key: Object.fromEntries(sub.statement.key!.map((c) => [c, (row as Record<string, unknown>)[c]])) } : {})
          : () => ({});
      for (const e of diff(prev!.ids, prev!.sigs, ids, sigs)) {
        if (e.kind === "removed") {
          const row = oldRows[e.oldIndex];
          events.push({ kind: "removed", row, oldIndex: e.index, ...keyOf(row), txids } as LiveEvent<T>);
        } else if (e.kind === "added") {
          const row = newRows[e.newIndex];
          events.push({ kind: "added", row, newIndex: e.index, ...keyOf(row), txids } as LiveEvent<T>);
        } else {
          const row = newRows[e.newIndex];
          events.push({ kind: "changed", row, previous: oldRows[e.oldIndex], oldIndex: e.from, newIndex: e.index, ...keyOf(row), txids } as LiveEvent<T>);
        }
      }
    } else if (prev!.sigs.join("\n") !== sigs.join("\n")) {
      events.push({ kind: "changed", value, previous: prev!.value, txids } as LiveEvent<T>);
    }
    if (events.length === 0 && !resynced) return;
    sub.query.deliver({ events, value, txids, resynced });
  }

  /** Waits until committed transactions are visible to a new snapshot, for a while at most. */
  async #awaitVisible(q: Query, xids: Set<bigint>): Promise<void> {
    const list = `{${[...xids].join(",")}}`;
    const deadline = Date.now() + 2000;
    for (let wait = 1; Date.now() < deadline; wait = Math.min(wait * 2, 50)) {
      const r = await q("select bool_and(pg_visible_in_snapshot(x, pg_current_snapshot()) or pg_xact_status(x) = 'aborted') from unnest($1::xid8[]) x", [list]);
      if (r.rows[0]![0] === "t") return;
      await new Promise((resolve) => setTimeout(resolve, wait));
    }
  }

  /**
   * One run, pipelined in one round trip. Before the snapshot, the
   * query is watched provisionally (the tables it read last time, or every table the first time);
   * then the observer captures what this run reads, and capture_end registers it in its place.
   */
  async #capture<T>(q: Query, feed: Feed, sub: Subscription<T>): Promise<Run> {
    const s = sub.statement;
    // The read set text kyber's plugin reads (extension/src/kyber.h): every table the first time,
    // then each table the last run read, whole.
    const provisional = sub.started && sub.relids.size ? [...sub.relids].map((r) => `R ${r} C\n`).join("") : "A\n";
    const watch = q("select kyber.watch($1, $2, $3)", [feed.slot, String(sub.id), provisional]);
    const begin = q("begin isolation level repeatable read read only");
    const as = asSubscriber(q, sub);
    const head = q("select pg_current_snapshot()::text, kyber.capture_begin()");
    // Unnamed, as every statement is, so that every run is planned for its own values.
    const body = q(s.text, s.params);
    const tail = q("select kyber.capture_end($1, $2)", [feed.slot, String(sub.id)]);
    // A transaction a statement failed in answers COMMIT with ROLLBACK: either way it has ended.
    const end = q("commit");
    let failed: unknown;
    const settle = async <R>(p: Promise<R>) => p.catch((e) => ((failed ??= e), undefined));
    const [, , , h, b, t] = await Promise.all([settle(watch), settle(begin), settle(as), settle(head), settle(body), settle(tail), settle(end)]);
    if (failed !== undefined) {
      await q("select kyber.capture_reset()").catch(() => {});
      // The run is read-only: a write the statement tried, in a function's body or through nextval(), is refused.
      if (failed instanceof PostgresError && failed.code === "25006") throw new LiveError(`A live query cannot write: ${failed.message}`, { cause: failed });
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
    const starting = this.#starting;
    this.#feed = undefined;
    this.#starting = undefined;
    await f?.stop();
    // A stream still starting stops itself once it sees the client ended; wait for that.
    await starting?.then((feed) => feed.stop(), () => {});
    await this.#server?.stop();
  }
}

// ---------------------------------------------------------------------------------------------

/** A subscription's result inside the server, as this client rebuilt it from the worker's bodies. */
interface Held {
  rows: (string | null)[][];
  fields: Field[];
  /** The number of the last body applied, where the worker writes one. */
  n: number | undefined;
  /** The XOR of the rows' hashes, kept as they change. */
  digest: Digest;
}

/**
 * Faults for the tests to inject: `body` sees each body for a subscription inside the server before
 * it is applied, and may return it altered, or null to lose it. Never set outside the tests.
 */
export const faults: {
  body?: ((sub: number, body: Record<string, unknown>) => Record<string, unknown> | null) | undefined;
  /** Awaited before the listener's each kyber.next: a client that stops reading. */
  listen?: (() => Promise<void>) | undefined;
} = {};

/**
 * Live queries rerun inside the server, by kyber's worker (shared_preload_libraries): each is one
 * kyber.subscribe(), and one connection of its own waits in kyber.next() for every result's edits,
 * which are applied to the rows the client holds. The client opens no replication stream.
 */
class Server {
  readonly #link: Link;
  readonly #fail: (sub: Subscription<any>, e: unknown) => void;
  readonly #deliver: (sub: Subscription<any>, run: Run, txids: string[], resynced: boolean) => void;
  readonly #wake: () => void;
  /** This client's channel: a random 63-bit number its results are written under. */
  readonly channel = (BigInt.asUintN(63, BigInt(`0x${randomBytes(8).toString("hex")}`)) || 1n).toString();
  #epoch = "0";
  #after = "0";
  #byId = new Map<string, Subscription<any>>();
  #ids = new Map<Subscription<any>, string>();
  /** Each subscription's result as rebuilt from the bodies, the number of the last body, and its rows' digest. */
  #rows = new Map<Subscription<any>, Held>();
  #listening: Promise<void> | undefined;
  #conn: PgClient | undefined;
  #stopped = false;
  #processed = 0n;
  /** The results being applied, in the order they were read. */
  #applying: Promise<void> = Promise.resolve();
  /** The kyber.subscribe calls whose reply has not been read yet. */
  readonly #making = new Set<Promise<void>>();
  /** On a standby: asks the primary to log what a new worker's slot waits for. */
  readonly #nudge: (() => Promise<unknown>) | undefined;
  #nudging = false;
  /** How long a first subscription on a standby keeps trying. */
  #makingUntil: number | undefined;
  /** Whether the worker of this epoch has answered: from then on its slot is ready. */
  #heard = false;

  constructor(
    link: Link,
    fail: (sub: Subscription<any>, e: unknown) => void,
    deliver: (sub: Subscription<any>, run: Run, txids: string[], resynced: boolean) => void,
    wake: () => void,
    nudge?: () => Promise<unknown>,
  ) {
    this.#link = link;
    this.#nudge = nudge;
    this.#fail = fail;
    this.#deliver = deliver;
    this.#wake = wake;
  }

  /** How far the worker had gotten when this client last asked: every result before it is applied. */
  get processed(): bigint {
    return this.#processed;
  }

  /**
   * Waits in kyber.next, on a connection of the pool's, until the worker passes `target` or `ms`
   * pass, applying the results it returns. The listener may read the same rows; each is applied once.
   */
  async wait(target: bigint, ms: number): Promise<void> {
    const h = await this.#link.sql.reserve();
    try {
      const r = await execute(h, this.#link.text, "select seq::text, sub::text, body from kyber.next($1, $2, $3, $4, $5::pg_lsn)", [
        this.channel,
        this.#after,
        String(Math.max(1, Math.round(ms))),
        this.#epoch,
        formatLsn(target),
      ]);
      await this.#apply(r.rows as [string, string, string][], h);
    } catch (e) {
      // Recovery cancelled the wait, or the server restarted: the caller looks again, within its own deadline.
      if (!transient(e)) throw e;
      await new Promise((r) => setTimeout(r, 50).unref());
    } finally {
      h.release();
    }
  }

  /**
   * Applies what kyber.next returned, after every batch read before it. A result whose columns are
   * of a type the database created is applied once that type is learned, through `h`; a live
   * query whose type could not be learned fails with the reason, since its values would otherwise
   * be text now and decoded later, which would read as changed rows.
   */
  #apply(rows: [string, string, string][], h: PgHandle): Promise<void> {
    const next = this.#applying.then(async () => {
      // The worker can write a subscription's first body before this client reads the reply to the
      // kyber.subscribe that made it. A body for an id not known yet waits for the subscriptions
      // being made, rather than being taken for a dropped one's and lost: within a bound, so that
      // a pool every connection of which waits here can still make them.
      if (this.#making.size > 0 && rows.some(([, id]) => id !== "0" && id !== "-1" && !this.#byId.has(id))) {
        await Promise.race([Promise.allSettled([...this.#making]), new Promise((r) => setTimeout(r, MAKING_WAIT_MS).unref())]);
      }
      const bodies = rows.map(([seq, id, body]) => [seq, id, JSON.parse(body) as Record<string, unknown>] as const);
      if (rows.some(([, id]) => id !== "0" && id !== "-1")) {
        this.#heard = true;
        this.#makingUntil = undefined;
      }
      for (const [, id, body] of bodies) {
        const sub = this.#byId.get(id);
        if (!sub || !Array.isArray(body.cols)) continue;
        const fields = (body.cols as [string, number][]).map(([name, type]) => ({ name, type, table: 0, column: 0 }));
        try {
          await sub.statement.learn?.(fields, h, false);
        } catch (e) {
          this.#fail(sub, new LiveError(`The types of the live query's columns could not be read from the catalog: ${(e as Error).message}`, { cause: e }));
        }
      }
      for (const [seq, id, original] of bodies) {
        if (id === "-1") {
          const at = parseLsn((original as { processed: string }).processed);
          if (at > this.#processed) this.#processed = at;
          continue;
        }
        if (id !== "0" && BigInt(seq) <= BigInt(this.#after)) continue;
        // The tests' faults: a body lost or altered on its way.
        const body = id !== "0" && faults.body ? faults.body(Number(id), original) : original;
        if (body === null) {
          if (BigInt(seq) > BigInt(this.#after)) this.#after = seq;
          continue;
        }
        this.#receive(seq, id, body);
      }
      this.#wake();
    });
    this.#applying = next.catch(() => {});
    return next;
  }

  async subscribe(sub: Subscription<any>): Promise<void> {
    const making = this.#subscribe(sub);
    this.#making.add(making);
    try {
      await making;
    } finally {
      this.#making.delete(making);
    }
  }

  /**
   * A worker starting on a standby makes a logical slot, which is ready at the next record of the
   * primary's running transactions, and a quiet primary logs none. A standby cannot ask, so this
   * client does, on its connection to the primary, until the worker first answers.
   */
  async #nudgePrimary(): Promise<void> {
    if (!this.#nudge || this.#nudging) return;
    this.#nudging = true;
    const deadline = Date.now() + NUDGE_MS;
    while (!this.#heard && !this.#stopped && Date.now() < deadline) {
      await new Promise((r) => setTimeout(r, NUDGE_EVERY_MS).unref());
      if (!this.#heard) await this.#nudge().catch(() => {});
    }
    this.#nudging = false;
  }

  async #subscribe(sub: Subscription<any>): Promise<void> {
    this.#stopped = false;
    void this.#nudgePrimary();
    try {
      // The worker reads timestamps in this client's zone, so their text is what a query here returns.
      const settings = ["TimeZone", this.#link.sql.parameters.TimeZone ?? "UTC", ...Object.entries(sub.options.as?.settings ?? {}).flat()];
      const r = await execute(this.#link.sql, this.#link.text, "select id::text, epoch::text from kyber.subscribe($1, $2, $3::text[], $4::text[], $5::regrole)", [
        this.channel,
        sub.statement.text,
        encode([...sub.statement.params]),
        encode(settings),
        sub.options.as?.role ?? null,
      ]);
      const [id, epoch] = r.rows[0] as [string, string];
      // Made with a worker that another has since replaced: made again with the new one.
      if (this.#epoch !== "0" && BigInt(epoch) < BigInt(this.#epoch)) {
        sub.resync = true;
        return this.subscribe(sub);
      }
      this.#adopt(epoch);
      this.#byId.set(id, sub);
      this.#ids.set(sub, id);
      this.#listening ??= this.#listen();
    } catch (e) {
      // The server restarted, or on a standby recovery cancelled the statement, and it can simply be made again: a live query it has served goes on waiting, as its listener does; a new one on a standby waits a while for it.
      if (transient(e) && !sub.closed && (sub.resync || (this.#nudge && Date.now() < (this.#makingUntil ??= Date.now() + NUDGE_MS)))) {
        await new Promise((r) => setTimeout(r, 200).unref());
        return this.#subscribe(sub);
      }
      this.#fail(sub, e);
    }
  }

  /**
   * Takes the worker's epoch. Under a new one, the worker restarted: what it had queued is gone,
   * so this client reads from the beginning, and every query it made with
   * the old worker is made again (the first subscription of all has none to make again).
   */
  #adopt(epoch: string): void {
    if (epoch === this.#epoch) return;
    const again = this.#epoch !== "0" ? [...this.#ids.keys()] : [];
    this.#epoch = epoch;
    this.#heard = false;
    this.#after = "0";
    this.#processed = 0n;
    this.#byId.clear();
    this.#ids.clear();
    for (const sub of again) {
      sub.resync = true;
      void this.subscribe(sub);
    }
  }

  /**
   * This client's channel had lost its lease: it was silent for longer than a lease lasts (a
   * process paused, a starved event loop) or fell behind by more than a channel may hold, and the
   * worker drops every subscription on it. Each is dropped for certain, in case the worker had not
   * yet, then made again, its result read anew. A subscription being made may have joined the lease
   * that was lost, so those are waited for first, and made again with the rest.
   */
  async #renew(): Promise<void> {
    await Promise.allSettled([...this.#making]);
    const held = [...this.#ids];
    this.#byId.clear();
    this.#ids.clear();
    this.#processed = 0n;
    for (const [sub, id] of held) {
      sub.resync = true;
      void execute(this.#link.sql, this.#link.text, "select kyber.unsubscribe($1)", [id])
        .catch(() => {})
        .then(() => this.subscribe(sub));
    }
  }

  async unsubscribe(sub: Subscription<any>): Promise<void> {
    const id = this.#ids.get(sub);
    if (id === undefined) return;
    this.#ids.delete(sub);
    this.#byId.delete(id);
    this.#rows.delete(sub);
    await execute(this.#link.sql, this.#link.text, "select kyber.unsubscribe($1)", [id]).catch(() => {});
  }

  async #listen(): Promise<void> {
    while (!this.#stopped) {
      try {
        await faults.listen?.();
        // A client of one connection, which postgres.js opens again after one is lost.
        const conn = (this.#conn ??= this.#link.open({ application_name: "kybersql live" }));
        const r = await execute(conn, this.#link.text, "select seq::text, sub::text, body from kyber.next($1, $2, $3, $4)", [this.channel, this.#after, "5000", this.#epoch]);
        await this.#apply(r.rows as [string, string, string][], conn);
      } catch (e) {
        if (this.#stopped) break;
        await new Promise((resolve) => setTimeout(resolve, 200));
      }
    }
    this.#listening = undefined;
  }

  #receive(seq: string, id: string, body: Record<string, unknown>): void {
    if (BigInt(seq) > BigInt(this.#after)) this.#after = seq;
    if (id === "0") {
      if (body.expired === true) {
        void this.#renew();
        return;
      }
      // The worker restarted, or none runs: every query is made again.
      this.#adopt(String(body.epoch ?? "0"));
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
    const n = typeof body.n === "number" ? body.n : undefined;
    let held = this.#rows.get(sub);
    if (Array.isArray(body.cols)) {
      // A whole result: what came before it no longer matters, whatever its number.
      const rows = body.rows as (string | null)[][];
      held = { rows, fields: (body.cols as [string, number][]).map(([name, type]) => ({ name, type, table: 0, column: 0 })), n, digest: Digest.of(rows) };
    } else if (Array.isArray(body.edits)) {
      // Edits apply to the result the body before them left: one missed, or seen twice, and they do not.
      if (!held || (n !== undefined && held.n !== undefined && n !== held.n + 1)) return this.#repair(sub);
      const rows = [...held.rows];
      const digest = held.digest;
      for (const edit of body.edits as [string, number, unknown?][]) {
        if (edit[0] === "r") {
          const [removed] = rows.splice(edit[1], 1);
          if (!removed) return this.#repair(sub);
          digest.toggle(removed);
        } else if (edit[0] === "a") {
          const added = edit[2] as (string | null)[];
          if (edit[1] > rows.length) return this.#repair(sub);
          rows.splice(edit[1], 0, added);
          digest.toggle(added);
        } else {
          if (edit[1] >= rows.length || (edit[2] as number) > rows.length - 1) return this.#repair(sub);
          rows.splice(edit[2] as number, 0, ...rows.splice(edit[1], 1));
        }
      }
      held = { rows, fields: held.fields, n, digest };
    } else return;
    // The result as rebuilt is the worker's: its row count, its rows' hashes, its first and last.
    if (typeof body.digest === "string" && held.digest.of(held.rows) !== body.digest) return this.#repair(sub);
    this.#rows.set(sub, held);
    const resynced = sub.resync;
    sub.resync = false;
    this.#deliver(sub, { rows: held.rows, fields: held.fields, snapshot: { xmin: 0n, xmax: 0n, xip: new Set() }, relids: new Set() }, txids, resynced);
  }

  /**
   * Makes a subscription again whose result, as this client rebuilt it, is not the worker's: a body
   * was missed or seen twice, or the edits rebuilt rows whose digest is not the one the worker
   * wrote. Nothing of it is delivered; the new subscription's whole result is, as a resync, its
   * events those that turn what was delivered last into it.
   */
  #repair(sub: Subscription<any>): void {
    const id = this.#ids.get(sub);
    if (id === undefined) return;
    sub.repairs++;
    sub.resync = true;
    this.#ids.delete(sub);
    this.#byId.delete(id);
    this.#rows.delete(sub);
    void execute(this.#link.sql, this.#link.text, "select kyber.unsubscribe($1)", [id]).catch(() => {});
    void this.subscribe(sub);
  }

  async stop(): Promise<void> {
    this.#stopped = true;
    const conn = this.#conn;
    this.#conn = undefined;
    // Its kyber.next waits up to five seconds: the connection is closed under it.
    await conn?.end({ timeout: 0 });
  }
}
