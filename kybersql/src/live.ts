// Live queries. A live query is its statement's result, read again after every commit that can
// change it and compared with the last one, so every state it delivers is one Postgres returned.
//
// Live queries need the kyber extension: its worker reruns each query inside the server
// and sends the edits of each changed result (the Server class below). A server without it refuses
// a live query, saying what to do.
import { randomBytes } from "node:crypto";
import diagnostics from "node:diagnostics_channel";
import { type Cancel, execute, type Field, type Link, type PgClient, type PgHandle, type Result, type Typed } from "./client.ts";
import type { Endpoint, Stream } from "./https.ts";
import { Digest, digestIs, hash, hashOf, short } from "./digest.ts";
import { applyEdits, diff, type Edit, follow, followSimple, type Layout, type Moved, type Placed, relay, type Script, script, splice, type Splice } from "./diff.ts";
import type { StandardQueryV1 } from "./standard.ts";
import { encode } from "./values.ts";

/**
 * What live queries do, for a tracer or a log, beside postgres.js's own channels: each first result
 * (`start`), each delivery of changes, resyncs among them (`delivery`), and each live query that
 * ends with an error (`error`), with the statement's text and the transactions a delivery shows.
 */
export const liveChannel = diagnostics.channel("kybersql:live");

/** What `kybersql:live` publishes. */
export type LiveTrace =
  | { event: "start"; query: string; rows: number }
  | { event: "delivery"; query: string; rows: number; events: number; txids: readonly string[]; resynced: boolean }
  | { event: "error"; query: string; error: unknown };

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
  /** Cancels the statement when its signal aborts. */
  cancel?: Cancel | undefined;
  /** The names of the columns that identify each row, from a Standard Query's `key`. */
  key?: readonly string[];
  /** How many rows the statement returns, from a Standard Query's `cardinality`. Undefined where nothing says. */
  cardinality?: StandardQueryV1.Cardinality;
  /**
   * A Standard Query's own columns, where it gives them with an `output`: each column's decoder by
   * its name, which postgres.js runs as it reads each value, and the output of the rows built so.
   */
  typed?: { decoders: Typed; names: readonly string[]; output(rows: readonly Record<string, unknown>[]): T };
  /**
   * What decodes its rows: the client's row decoder, or the Standard Query. Live queries share a
   * subscription only where it is the same, since two decoders of one statement are two results.
   */
  source?: object;
  /** Whether `decode` maps each row alone, so that some rows decode as they would among all: SQL written by hand. */
  rowwise?: boolean;
  /**
   * Whether its parameters were serialized for the types Postgres gives them now, where they were serialized for the
   * types an earlier describe of its text found, while a describe checks them: a handle's first result, and everything
   * after it, waits for this. False, the handle closes and `watch()` rejects with STALE_STATEMENT.
   */
  check?: Promise<boolean>;
}

type RowOf<T> = T extends readonly (infer R)[] ? R : never;

/** Whether an output is a list of rows by its type alone, where nothing says how many rows its statement returns. */
type ListOf<T> = [T] extends [readonly unknown[]] ? true : false;

/** Whether a result is a list of rows: by the statement's cardinality, since one row's value may be an array, else by what it is. */
function isList<T>(statement: Statement<T>, value: T): boolean {
  return statement.cardinality === undefined ? Array.isArray(value) : statement.cardinality === "many";
}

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

/** A row's text as JSON, by its text array, which nothing changes once it holds a row: one body delivered to many subscriptions is written out once. */
const ROW_TEXT = new WeakMap<readonly (string | null)[], string>();

function rowText(row: readonly (string | null)[]): string {
  let text = ROW_TEXT.get(row);
  if (text === undefined) ROW_TEXT.set(row, (text = JSON.stringify(row)));
  return text;
}

/** A row's text as JSON: written again for a short row, which costs less than remembering it, and remembered for a long one, by `rowText`. */
function textOf(row: readonly (string | null)[]): string {
  return short(row) ? JSON.stringify(row) : rowText(row);
}

/** Moves a list kept beside a result's rows as the worker's edits (`script`) move the rows, in place: `adds` are what it holds for the rows added. */
function placeAll<V>(list: V[], read: Script, adds: readonly V[]): void {
  if (read.layout) {
    if (list.length !== read.layout.before) throw new LiveError("A live query's edits named a row its result does not have");
    relay(list, read.layout);
    if (adds.length > 0) for (const p of read.placed) if ("add" in p) list[p.at] = adds[p.add]!;
    return;
  }
  // Each row removed replaced by the row added at its index, as rows changed in place are: no other row moves.
  const { gone, placed } = read;
  if (gone.length > 1 && gone.length === placed.length && list.length > gone[gone.length - 1]!) {
    let same = true;
    for (let i = 0; same && i < gone.length; i++) {
      const p = placed[i]!;
      same = "add" in p && p.at === gone[i];
    }
    if (same) {
      for (let i = 0; i < gone.length; i++) list[gone[i]!] = adds[(placed[i] as { add: number }).add]!;
      return;
    }
  }
  const splices: Splice<V>[] = [];
  for (let i = read.gone.length - 1; i >= 0; i--) splices.push({ at: read.gone[i]!, insert: false });
  for (const p of read.placed) {
    if ("add" in p) splices.push({ at: p.at, insert: true, row: adds[p.add]! });
    else splices.push({ at: p.from, insert: false }, { at: p.at, insert: true, row: list[p.old]! });
  }
  if (!splice(list, splices)) throw new LiveError("A live query's edits named a row its result does not have");
}

/**
 * Whether one body number is past another. Both are an int8 as Postgres prints it, digits with no leading zero, so the
 * longer is the larger and two of a length compare as text; anything else, by BigInt, as before.
 */
function later(a: string, b: string): boolean {
  if (a.charCodeAt(0) === 45 || b.charCodeAt(0) === 45 || (a.length > 1 && a.charCodeAt(0) === 48) || (b.length > 1 && b.charCodeAt(0) === 48)) return BigInt(a) > BigInt(b);
  return a.length !== b.length ? a.length > b.length : a > b;
}

/** Whether a result's own edits take the row at old index `o`: a removal, or a move. */
function taken(read: Script, o: number): boolean {
  const { gone, placed } = read;
  let lo = 0;
  let hi = gone.length;
  while (lo < hi) {
    const mid = (lo + hi) >> 1;
    if (gone[mid]! < o) lo = mid + 1;
    else hi = mid;
  }
  if (lo < gone.length && gone[lo] === o) return true;
  for (let i = 0; i < placed.length; i++) {
    const p = placed[i]!;
    if (!("add" in p) && p.old === o) return true;
  }
  return false;
}

/**
 * The first row of the list a result's own edits (`script`) leave, read before they are made: the row they place at
 * index 0, else the first of the rows that stay, which keep their order behind the placed ones.
 */
function firstAfter(rows: readonly Text[], read: Script): Text | undefined {
  const p = read.placed[0];
  if (p && p.at === 0) return ("add" in p ? read.added[p.add] : rows[p.old]) as Text;
  if (read.layout) return rowAt(rows, read, 0);
  return untaken(rows, read, 0, 1);
}

/** The last row of the `count` the edits leave, read before they are made, as `firstAfter` reads the first. */
function lastAfter(rows: readonly Text[], read: Script, count: number): Text | undefined {
  const p = read.placed[read.placed.length - 1];
  if (p && p.at === count - 1) return ("add" in p ? read.added[p.add] : rows[p.old]) as Text;
  if (read.layout) return rowAt(rows, read, count - 1);
  return untaken(rows, read, rows.length - 1, -1);
}

/** The row at new index `at` of the list a result's own edits leave, by their `layout`, where no edit put it. */
function rowAt(rows: readonly Text[], read: Script, at: number): Text | undefined {
  const { lo, from, before, length } = read.layout!;
  if (at < 0 || at >= length) return undefined;
  // Before the layout's rows, and after them, the rows stay where they are.
  return rows[at < lo ? at : at >= lo + from.length ? at - length + before : from[at - lo]!];
}

/** The most old rows `untaken` asks `taken` about, which looks through every row placed, before it marks the rows the edits take. */
const FEW_TAKEN = 16;

/** The first old row from index `o` on, by `step`, that a result's own edits do not take. */
function untaken(rows: readonly Text[], read: Script, o: number, step: 1 | -1): Text | undefined {
  for (let asked = 0; o >= 0 && o < rows.length; o += step, asked++) {
    if (asked === FEW_TAKEN) {
      const marks = new Uint8Array(rows.length);
      for (const g of read.gone) marks[g] = 1;
      for (const q of read.placed) if (!("add" in q)) marks[q.old] = 1;
      for (; o >= 0 && o < rows.length; o += step) if (!marks[o]) return rows[o];
      return undefined;
    }
    if (!taken(read, o)) return rows[o];
  }
  return undefined;
}

/** A proof's text, which #applyPage parses only when it comes to it. */
const unread = Symbol("unread");
interface Unread {
  [unread]: string;
}

/** Whether a result's columns are a typed query's, by count and name in order: then each value is the column's it was typed for. */
export function sameColumns(fields: readonly Field[], names: readonly string[]): boolean {
  if (fields.length !== names.length) return false;
  for (let i = 0; i < names.length; i++) if (fields[i]!.name !== names[i]) return false;
  return true;
}

/** Why a result whose columns are not its typed query's is refused. */
export function staleColumns(fields: readonly Field[], names: readonly string[]): string {
  return `The statement returned the columns ${fields.map((f) => f.name).join(", ") || "(none)"} where its query was typed for ${names.join(", ") || "(none)"}: the database has changed since the query was typed.`;
}

/**
 * A change to a live result that is a list, in Firestore's shape: `newIndex` into the list as the
 * earlier events of its batch left it with this one applied, `oldIndex` into it before this one.
 * `key` is the row's identity where the result has one: the `key` option's value, else the
 * Standard Query's key columns, as an object of their values. Each kind is an interface of its own,
 * so an editor's hover on an event names the three kinds on one line, and the one kind once narrowed.
 */
export type RowEvent<R> = RowAdded<R> | RowChanged<R> | RowRemoved<R>;

/** A row that is new to the result, at `newIndex`. */
export interface RowAdded<R> { kind: "added"; row: R; newIndex: number; key?: unknown; txids: string[] }

/** A row of the result that changed, `previous` before it, moved from `oldIndex` to `newIndex`. */
export interface RowChanged<R> { kind: "changed"; row: R; previous: R; oldIndex: number; newIndex: number; key?: unknown; txids: string[] }

/** A row that left the result, from `oldIndex`. */
export interface RowRemoved<R> { kind: "removed"; row: R; oldIndex: number; key?: unknown; txids: string[] }

/** A change to a live result that is one value: an object, `null`, a count. */
export type ValueEvent<T> = { kind: "changed"; value: T; previous: T; txids: string[] };

/**
 * The events of a live query: row events for a list, value events for anything else. Changes only.
 * `L` says which: a Standard Query's cardinality where its type gives one, else what `T` is. The
 * list's kinds are named here rather than as `RowEvent`, which an editor would show by its name.
 */
export type LiveEvent<T, L extends boolean = ListOf<T>> = [L] extends [true]
  ? RowAdded<RowOf<T>> | RowChanged<RowOf<T>> | RowRemoved<RowOf<T>>
  : ValueEvent<T>;

/** One delivery: the events that bring the result up to date, and the result after them. */
export interface LiveBatch<T, L extends boolean = ListOf<T>> {
  events: LiveEvent<T, L>[];
  value: T;
  /** The committed transactions this batch is the first to show, as `pg_current_xact_id()::text` prints them. */
  txids: string[];
  /** True when the result was read again after the stream was lost. */
  resynced: boolean;
}

/**
 * `live`: the result follows every commit. `connecting`: no result yet, or the one held is not known
 * to be current, and the next whole result is on its way: the worker was replaced or restarted, this
 * client lost its connection to the server or its lease, or a result is being made again. `closed`:
 * ended by `close()`. `error`: ended by an error.
 */
export type LiveStatus = "connecting" | "live" | "closed" | "error";

/** What a live query's first result waits for: the database's worker making its slot. */
export interface LiveWait {
  /** `transactions`: a new slot waits for every transaction running now to end. `logical_wal`: Postgres 19 at `wal_level = replica`, for every process to start writing logical WAL. `primary`: on a standby, for the primary to log its running transactions. */
  for: "transactions" | "logical_wal" | "primary";
  /** How long it has waited. */
  seconds: number;
  /** The sessions it waits on, with how long each one's transaction has been open; a prepared transaction has none to name. */
  blockers: { pid?: number; application_name?: string; xact_seconds?: number; prepared?: boolean }[];
}

export interface LiveQueryOptions<T, L extends boolean = ListOf<T>> {
  /** What identifies a row of a list, so a row that changed in place is `changed` rather than removed and added. */
  key?: [L] extends [true] ? (row: RowOf<T>) => unknown : never;
  /** Ends the live query when aborted. */
  signal?: AbortSignal;
  /**
   * Called every few seconds while its first result waits on the database's worker making its slot,
   * which takes as long as a transaction stays open anywhere in the server. Without it, the client
   * emits a process warning.
   */
  onWaiting?: (wait: LiveWait) => void;
  /**
   * Called when the live query ends with an error after `watch()` resolved, as `status` becomes
   * `error` and every reader's next step throws it: the statement failed, a handler threw, or its connection cannot
   * read its results. Without it and with no reader, the client emits a process warning. Never
   * called for a `close()`, or for the client's `end()`.
   */
  onError?: (error: unknown) => void;
  /**
   * `false` gives this live query a subscription of its own. By default, live queries of one client
   * with the same statement, parameters and identity share one subscription, which the worker
   * reruns and delivers once, and each handle still has its own `data`, events and readers.
   */
  share?: boolean;
  /**
   * `false` delivers each commit to this live query as soon as its result is ready. By default, the
   * live queries of one client that a commit reached deliver it together, so the client never shows
   * the commit in one and not in another: a cheap one waits for a slower one, up to 50 ms.
   */
  together?: boolean;
  /**
   * Delivers at most once a tick of this many milliseconds, with every commit since the last
   * delivery: one batch of the net change, naming each of their transactions. A commit after a quiet
   * tick is delivered at once. Live queries with one throttle tick together, and `sync()` waits for
   * the next tick. 0, the default, delivers every commit; at most 60000.
   */
  throttle?: number;
}

/**
 * The handlers of a live query, each called with each change as it is delivered, in order: row
 * handlers for a list (none for a one-row or value query, a type error there), and `onValue` with
 * the whole result after each delivery that changed it. None is called for the first result.
 */
export type WatchHandlers<T, L extends boolean = ListOf<T>> = [L] extends [true]
  ? {
      onAdded?(e: RowAdded<RowOf<T>>): void;
      onChanged?(e: RowChanged<RowOf<T>>): void;
      onRemoved?(e: RowRemoved<RowOf<T>>): void;
      onValue?(value: T): void;
    }
  : {
      onAdded?: never;
      onRemoved?: never;
      onChanged?(e: ValueEvent<T>): void;
      onValue?(value: T): void;
    };

/** What `watch()` takes: the live query's options and its handlers. */
export type WatchOptions<T, L extends boolean = ListOf<T>> = LiveQueryOptions<T, L> & WatchHandlers<T, L>;

/** A changes() loop owns the watch: if the loop falls behind, no other reader can use it. */
export const closeOnOverflow = Symbol("closeOnOverflow");

/** Whom a live query runs as, every time it runs, as `db.as()` gave it. */
export type Subscribed<T> = LiveQueryOptions<T> & { as?: { role?: string; settings?: Record<string, string> }; [closeOnOverflow]?: boolean };

export interface SyncOptions {
  /** How long to wait, in milliseconds; 10 seconds by default. */
  timeout?: number;
}

const SYNC_TIMEOUT_MS = 10_000;
/** How often, and for how long, a client asks the primary to log what a slot on a standby waits for. */
const NUDGE_EVERY_MS = 500;
const NUDGE_MS = 60_000;
/** A statement that failed through no fault of its own: a connection lost, a server restarting, a recovery conflict. */
const transient = (e: unknown): boolean => {
  const { name, code, severity } = e as { name?: string; code?: string; severity?: string };
  // A FATAL ended that connection alone, and the next is another, but for a login refused.
  if (severity === "FATAL") return !/^(28|3D)/.test(code ?? "");
  return name === "ConnectionError" || (code !== undefined && /^(40001|57P0[123]|08|CONNECT|ECONN)/.test(code));
};
/** A read of a live query's results that may succeed if asked again: as `transient`, or cancelled (a statement_timeout shorter than its wait), or the server out of something for now. */
const retriable = (e: unknown): boolean => {
  const code = (e as { code?: string }).code;
  return transient(e) || (code !== undefined && /^(57014|40P01|53)/.test(code));
};
/** How often one live query may warn that its reruns are slow or held back. */
const WARN_EVERY_MS = 60_000;
/** How many whole results in a row may disagree with their digests before a live query ends. */
const WHOLE_MISMATCHES = 3;
/** The longest throttle, the extension's KYBER_THROTTLE_MAX_MS. */
const THROTTLE_MAX_MS = 60_000;
/** Whether the server's worker throttles (kyber.throttle): a library that defines the setting once kyber.version() has loaded it. */
const THROTTLES = "with v as materialized (select kyber.version()) select pg_catalog.current_setting('kyber.throttle', true) is not null from v";
/** How long a body for a subscription not known yet waits for the kyber.subscribe calls in flight. */
const MAKING_WAIT_MS = 5_000;

/**
 * Which path a page of deliveries takes, read as each is taken: `#applyPage`, or `#applyBefore`, the general path it
 * specializes, which only the tests and kybersql/bench/delivery.ts choose, to hold the two against each other.
 */
export const delivery = { fast: true };

/** Why a statement cannot be live, or why a live query stopped. */
export class LiveError extends Error {
  override name = "LiveError";
  /** The server's SQLSTATE, where the error that ended the live query is the server's: 42501 for a revoked grant, 0A000 for a query no commit can report. */
  declare readonly code?: string;

  constructor(message?: string, options?: { cause?: unknown; code?: string | undefined }) {
    super(message, options && "cause" in options ? { cause: options.cause } : undefined);
    if (options?.code !== undefined) this.code = options.code;
  }
}

/** The SQLSTATE of an error the server reported, if `e` is one. */
function sqlState(e: unknown): string | undefined {
  const code = (e as { code?: unknown } | null | undefined)?.code;
  return typeof code === "string" && /^[0-9A-Z]{5}$/.test(code) ? code : undefined;
}

/** What `watch()` rejects with where a statement's `check` found its parameters' types changed: made again, it is subscribed again. */
export const STALE_STATEMENT = new LiveError("The live query's statement was made for parameter types its text no longer has");

function catchUpTimeout(timeout: number, cause?: unknown): LiveError {
  const message = `The live query did not catch up within ${timeout} ms`;
  return cause === undefined ? new LiveError(message) : new LiveError(`${message}: ${(cause as Error).message}`, { cause });
}

/** Freeze as before, but only share plain trees we froze ourselves. Freezing a Date does not
 * freeze its time, and a view's bytes stay writable. Other decoders may have private state too. */
function freezeForSharing(value: unknown): boolean {
  if (value === null || typeof value !== "object") return typeof value !== "function";
  if (Object.isFrozen(value) || ArrayBuffer.isView(value)) return false;
  Object.freeze(value);
  const proto = Object.getPrototypeOf(value);
  let share = proto === Object.prototype || proto === Array.prototype || proto === null;
  for (const v of Object.values(value)) if (!freezeForSharing(v)) share = false;
  return share;
}

/** A result as `data` keeps it: a list is changed in place, so one a decode froze is copied. */
function changeable<T>(value: T): T {
  return Array.isArray(value) && Object.isFrozen(value) ? ([...value] as T) : value;
}

// ---------------------------------------------------------------------------------------------

/**
 * The most a reader that does not keep up may hold in unread changes, by estimate. Past it, that reader ends with an error, which it meets at its next read, and everything queued for it goes: nothing else would bound a loop stuck on an await, or an iterator asked for and never read, and a whole result queued per delivery would end the process in a few thousand of them. The live query goes on, `data` with it.
 */
const READER_MAX_BYTES = 256 * 1024 * 1024;
/** What an event holds beyond its rows' text, and a row of a batch's whole result beyond its own: measured by bench/leak-soak.ts. */
const EVENT_BYTES = 1024;
const ROW_BYTES = 64;

interface Consumer {
  mode: "events" | "batches";
  queue: unknown[];
  /** What each thing queued holds, by estimate, and all of it. */
  costs: number[];
  held: number;
  wake: (() => void) | undefined;
  failure: { reason: unknown } | undefined;
  done: boolean;
}

/**
 * A live query, which `watch()` resolves to once its first result is in: `initialData`, that
 * result, frozen; `data`, the result now, kept current by every change; the changes themselves,
 * through the options' handlers, as an async iterable of events, and as batches. `close()` ends it,
 * as do `await using` and the options' `signal`.
 */
export interface LiveQuery<T, L extends boolean = ListOf<T>> extends AsyncIterable<LiveEvent<T, L>>, AsyncDisposable {
  /** `live` only while `data` follows every commit: `connecting` again from the moment this client learns it may not, until the result made again arrives. */
  readonly status: LiveStatus;
  /** The first result, frozen: never mutated, whatever changes after it. */
  readonly initialData: Readonly<T>;
  /** The result now: the first, then kept current by every change delivered (a list is changed in place). */
  readonly data: T;
  /** How many times the statement has run: once for the first result, then once per rerun. */
  readonly runCount: number;
  /**
   * How many times the result this client rebuilt from the worker's edits was found not to be the
   * worker's (a delivery missed or seen twice, or a digest that differs) and was made again.
   */
  readonly repairCount: number;
  /** The changes, as they are delivered after the iteration starts; begun as soon as `watch()` resolves, every change since `initialData`. Ending a loop ends only that loop. */
  [Symbol.asyncIterator](): AsyncIterator<LiveEvent<T, L>>;
  /** One batch per delivery of changes, with the txids it covers. */
  batches(): AsyncIterable<LiveBatch<T, L>>;
  /**
   * Resolves once the result reflects every transaction committed before the call: each one that
   * changed it is in `data`, and was delivered.
   */
  sync(options?: SyncOptions): Promise<void>;
  /**
   * Resolves once the result reflects the transaction `txid`, as `pg_current_xact_id()::text`
   * prints it: at once if a delivery named it, else once it has committed and the result has
   * caught up with it. Rejects if it rolls back.
   */
  awaitTxId(txid: string | bigint, options?: SyncOptions): Promise<void>;
  /** Ends every reader and the live query. */
  close(): Promise<void>;
}

/** The latest transactions named, as many as it keeps, each once: the oldest goes when another comes. */
export class Named {
  readonly #set = new Set<string>();
  /** The same transactions in the order they came, a ring from `#oldest`. */
  #came: string[] = [];
  #oldest = 0;
  readonly #keeps: number;

  constructor(keeps: number) {
    this.#keeps = keeps;
  }

  has(txid: string): boolean {
    return this.#set.has(txid);
  }

  clear(): void {
    this.#set.clear();
    this.#came = [];
    this.#oldest = 0;
  }

  add(txid: string): void {
    if (this.#set.has(txid)) return;
    this.#set.add(txid);
    if (this.#set.size <= this.#keeps) {
      this.#came.push(txid);
      return;
    }
    // The set's first is the oldest, which its iterator finds by walking past every entry deleted before it. The newest takes its place in the ring.
    if (delivery.fast) this.#set.delete(this.#came[this.#oldest]!);
    else this.#set.delete(this.#set.values().next().value!);
    this.#came[this.#oldest] = txid;
    this.#oldest = (this.#oldest + 1) % this.#came.length;
  }
}

/** How many handles of this process are returning their first result: while none is, a publication need not look for one to wait for. */
let openingHandles = 0;

/**
 * The live query behind the handle `watch()` gives: the methods its subscription calls are not the
 * handle's. Handles of one shared subscription each have their own rows, events and readers.
 */
class LiveHandle<T> implements LiveQuery<T> {
  #manager: LiveManager;
  readonly #statement: Statement<T>;
  readonly #options: WatchOptions<T> & Subscribed<T>;
  #sub: Subscription<T>;
  #consumers = new Set<Consumer>();
  #closed = false;
  // A handler can reject with any value, including undefined.
  #failure: { reason: unknown; quietly: boolean } | undefined;
  #initial: T | undefined;
  #data: T | undefined;
  /** The subscription's runs and repairs before this handle's first result, which its counts start after. */
  #runsAt = 0;
  #repairsAt = 0;
  #ended: { runs: number; repairs: number } | undefined;
  /**
   * What the subscription makes this handle's next events from: for a list, the rows of its last
   * result, this handle's own objects in order, which `data` holds too and its caller may change;
   * for any other result, its last value.
   */
  current: unknown;
  #settle: { resolve(q: LiveQuery<T>): void; reject(e: unknown): void } | undefined;
  /** Takes its listener off the options' signal, which may outlive it, holding it and its rows. */
  #unlisten: (() => void) | undefined;
  /** What arrived after the first result and before the handle was out, in order. */
  #held: (() => void)[] | undefined;
  /** Settles once what was held has been delivered. */
  #out: Promise<void> | undefined;
  /** Whether `openingHandles` counts it: from its first result until it is out, or until it closes and so leaves its subscription. */
  #counted = false;
  /** Settles once the first result is in, or the live query failed or closed before it. */
  readonly ready: Promise<LiveQuery<T>>;

  constructor(manager: LiveManager, statement: Statement<T>, options: WatchOptions<T> & Subscribed<T>) {
    this.#manager = manager;
    this.#statement = statement;
    this.#options = options;
    this.ready = new Promise((resolve, reject) => (this.#settle = { resolve, reject }));
    this.ready.catch(() => {});
    this.#sub = manager.open(statement, options, this);
    const signal = options.signal;
    if (signal?.aborted) void this.#abort(signal);
    else if (signal) {
      const abort = () => void this.#abort(signal);
      signal.addEventListener("abort", abort, { once: true });
      this.#unlisten = () => signal.removeEventListener("abort", abort);
    }
  }

  /** Before its first result, goes to another manager: one on main, for a statement its standby can't read. */
  move(manager: LiveManager): void {
    this.#manager = manager;
    this.#sub = manager.open(this.#statement, this.#options, this);
  }

  async #abort(signal: AbortSignal): Promise<void> {
    this.#settle?.reject(signal.reason ?? new LiveError("The live query was aborted"));
    this.#settle = undefined;
    await this.close();
  }

  get status(): LiveStatus {
    if (this.#closed) return "closed";
    // Ended with an error of its own, while its subscription goes on for other handles; the client's end() says closed.
    if (this.#failure && !this.#failure.quietly) return "error";
    const status = this.#sub.status;
    return status === "live" && !this.#manager.current(this.#sub) ? "connecting" : status;
  }

  /** The options' `key`: handles whose key is the same function share their events' shape. */
  get key(): ((row: never) => unknown) | undefined {
    return this.#options.key as ((row: never) => unknown) | undefined;
  }

  get onWaiting(): ((wait: LiveWait) => void) | undefined {
    return this.#options.onWaiting;
  }

  /** Whether a delivery's whole result is read: by `onValue`, a reader of batches, or a delivery held, which a reader may yet take. */
  get needsValue(): boolean {
    if (this.#held || this.#options.onValue) return true;
    for (const c of this.#consumers) if (c.mode === "batches") return true;
    return false;
  }

  get initialData(): Readonly<T> {
    return this.#initial as T;
  }

  get data(): T {
    return this.#data as T;
  }

  get opening(): Promise<void> | undefined {
    return this.#out;
  }

  get runCount(): number {
    return this.#ended?.runs ?? this.#sub.runs - this.#runsAt;
  }

  get repairCount(): number {
    return this.#ended?.repairs ?? this.#sub.repairs - this.#repairsAt;
  }

  /** Its counts stop where it ended, though its subscription goes on for other handles. */
  #stop(): void {
    this.#ended ??= { runs: this.runCount, repairs: this.repairCount };
  }

  [Symbol.asyncIterator](): AsyncIterator<LiveEvent<T>> {
    return this.#iterate("events");
  }
  batches(): AsyncIterable<LiveBatch<T>> {
    return { [Symbol.asyncIterator]: () => this.#iterate("batches") as AsyncIterator<LiveBatch<T>> };
  }

  sync(options: SyncOptions = {}): Promise<void> {
    if (this.#out) return this.#out.then(() => this.sync(options));
    if (this.#failure) return Promise.reject(this.#failure.reason);
    if (this.#closed) return Promise.reject(new LiveError("The live query is closed"));
    return this.#own(this.#manager.sync(this.#sub, options.timeout ?? SYNC_TIMEOUT_MS));
  }

  awaitTxId(txid: string | bigint, options: SyncOptions = {}): Promise<void> {
    if (this.#out) return this.#out.then(() => this.awaitTxId(txid, options));
    if (this.#failure) return Promise.reject(this.#failure.reason);
    if (this.#closed) return Promise.reject(new LiveError("The live query is closed"));
    return this.#own(this.#manager.awaitTxId(this.#sub, String(txid), options.timeout ?? SYNC_TIMEOUT_MS));
  }

  /** A wait on the subscription, as this handle's: it ends with this handle's own error, or its close, while the subscription goes on for others. */
  async #own(wait: Promise<void>): Promise<void> {
    try {
      await wait;
    } catch (e) {
      throw this.#failure ? this.#failure.reason : e;
    }
    if (this.#failure) throw this.#failure.reason;
    if (this.#closed) throw new LiveError("The live query closed before it caught up");
  }

  #iterate(mode: Consumer["mode"]): AsyncIterator<any> {
    const consumer: Consumer = { mode, queue: [], costs: [], held: 0, wake: undefined, failure: this.#failure, done: this.#closed };
    if (!this.#closed && !this.#failure) this.#consumers.add(consumer);
    const finish = async () => {
      consumer.done = true;
      this.#consumers.delete(consumer);
      consumer.wake?.();
      return { done: true as const, value: undefined };
    };
    // Only the oldest read waits on the consumer. Each subsequent read takes its turn even
    // when the one before it threw: a terminal error is read once, then the iterator is done.
    let followers: (() => void)[] | undefined;
    return {
      next: async () => {
        if (consumer.wake) await new Promise<void>((resolve) => (followers ??= []).push(resolve));
        while (!consumer.queue.length && !consumer.failure && !consumer.done) {
          await new Promise<void>((resolve) => (consumer.wake = resolve));
        }
        consumer.wake = followers?.shift();
        consumer.wake?.();
        if (consumer.queue.length) {
          consumer.held -= consumer.costs.shift()!;
          return { done: false, value: consumer.queue.shift() };
        }
        if (consumer.failure) {
          const { reason } = consumer.failure;
          consumer.failure = undefined;
          consumer.done = true;
          throw reason;
        }
        return { done: true, value: undefined };
      },
      return: finish,
      throw: async (e: unknown) => {
        await finish();
        throw e;
      },
    };
  }

  /**
   * Called by the subscription with this handle's first result: `initial`, frozen, and `own`,
   * decoded for this handle alone, which is `data`.
   * `runsAt` and `repairsAt` are the subscription's counts before it.
   */
  start(initial: T, own: T, list: boolean, runsAt: number, repairsAt: number): void {
    this.#initial = initial;
    this.#data = changeable(own);
    this.current = list ? [...(own as unknown[])] : own;
    this.#runsAt = runsAt;
    this.#repairsAt = repairsAt;
    this.#held = [];
    if (!this.#closed) this.#count(true);
    const check = this.#statement.check;
    if (!check) return this.#open();
    // Its parameters' types are checked: until then nothing of it is out, and a change they make it miss is never shown.
    this.#out = check.then(
      (same) => this.#checked(same),
      () => this.#checked(false),
    );
  }

  #checked(same: boolean): Promise<void> | undefined {
    if (this.#closed) return;
    if (same) {
      this.#open();
      return this.#out;
    }
    this.#held = undefined;
    this.#out = undefined;
    this.#settle?.reject(STALE_STATEMENT);
    this.#settle = undefined;
    void this.close();
  }

  #open(): void {
    // `await watch()` goes on in a microtask of this turn, and everything after the first result waits for the next turn: the changes come after the handle, which a handler may use.
    this.#out = new Promise((resolve) =>
      setImmediate(() => {
        const held = this.#held!;
        this.#held = undefined;
        this.#out = undefined;
        this.#count(false);
        for (const f of held) if (!this.#closed) f();
        resolve();
      }),
    );
    this.#settle?.resolve(this);
    this.#settle = undefined;
  }

  #count(opening: boolean): void {
    if (opening === this.#counted) return;
    this.#counted = opening;
    openingHandles += opening ? 1 : -1;
  }

  /**
   * Called by the subscription with each delivery of changes, the size of its rows' text, and for a
   * list this handle's rows after it, which the subscription changes again with the next delivery.
   */
  deliver(batch: LiveBatch<T>, size: Size, rows: readonly unknown[] | undefined, moved?: Moved): void {
    if (this.#closed) return;
    if (this.#held) {
      const now = rows && [...rows];
      this.#held.push(() => this.deliver(batch, size, now, moved));
      return;
    }
    this.#apply(batch, rows, moved);
    if (this.#consumers.size > 0) this.#enqueue(batch, size);
    if (batch.events.length === 0) return;
    this.#manager.notify(() => this.#notify(batch));
  }

  #notify(batch: LiveBatch<T>): void {
    if (this.#closed || this.#failure) return;
    const o = this.#options as WatchHandlers<unknown[]> & WatchHandlers<{}>;
    for (const e of batch.events as { kind: string }[]) {
      const handler = e.kind === "added" ? o.onAdded : e.kind === "removed" ? o.onRemoved : o.onChanged;
      if (handler) call(handler as (e: unknown) => void, e, this.threw);
      // A handler that threw, or that closed the live query, gets nothing more of the batch.
      if (this.#closed || this.#failure) return;
    }
    if (o.onValue) call(o.onValue as (v: unknown) => void, batch.value, this.threw);
  }

  /** What a handler threw, or what a promise it returned rejected with: the live query ends with it, as with a statement's error, so `onError` and every reader hear of it. Other handles of its subscription go on. */
  readonly threw = (e: unknown): void => {
    if (!this.#closed && !this.#failure) this.#manager.drop(this.#sub, this, e);
  };

  /** Queues a delivery for each reader, and ends one that holds too much. */
  #enqueue(batch: LiveBatch<T>, { rows, text }: Size): void {
    const eachEvent = EVENT_BYTES + (rows > 0 ? (2 * text) / rows : 0);
    const whole = EVENT_BYTES + text + ROW_BYTES * rows;
    const limit = faults.readerMaxBytes ?? READER_MAX_BYTES;
    for (const c of this.#consumers) {
      if (c.mode === "batches") {
        c.queue.push(batch);
        c.costs.push(whole);
        c.held += whole;
      } else
        for (const e of batch.events) {
          c.queue.push(e);
          c.costs.push(eachEvent);
          c.held += eachEvent;
        }
      if (c.held > limit) {
        c.queue = [];
        c.costs = [];
        c.held = 0;
        const stream = this.#options[closeOnOverflow];
        const action = stream ? "Start a new watch for the current result." : "The live query goes on: its data is current, and a new loop reads the changes from there.";
        c.failure = { reason: new LiveError(`This reader of the live query fell behind by more than ${Math.round(limit / (1024 * 1024))} MB of changes it had not read, so it ended and they were dropped. ${action}`) };
        this.#consumers.delete(c);
        // A changes() loop has no other owner. It may never ask for the error.
        if (stream) void this.close();
      }
      c.wake?.();
    }
  }

  /**
   * `data` brought up to date by a batch's events, in order, to `rows` for a list, which is changed in place: where the
   * handle's rows were put in their new order at once (`moved`), so is `data`, each row an edit put in taken from `rows`.
   */
  #apply(batch: LiveBatch<T>, rows: readonly unknown[] | undefined, moved?: Moved): void {
    const data = this.#data;
    if (!rows) {
      this.#data = changeable(batch.value);
      return;
    }
    if (!Array.isArray(data)) {
      this.#data = [...rows] as T;
      return;
    }
    if (moved && !batch.resynced && data.length === moved.layout.before) {
      relay(data, moved.layout);
      for (const e of moved.edits) if (e.kind !== "removed") data[e.newIndex] = rows[e.newIndex];
      return;
    }
    if (!batch.resynced) {
      const splices: Splice<unknown>[] = [];
      for (const e of batch.events as RowEvent<unknown>[]) {
        if (e.kind === "added") splices.push({ at: e.newIndex, insert: true, row: e.row });
        else if (e.kind === "removed") splices.push({ at: e.oldIndex, insert: false });
        else splices.push({ at: e.oldIndex, insert: false }, { at: e.newIndex, insert: true, row: e.row });
      }
      splice(data, splices);
    }
    // The events rebuild the result by construction; a result read again after a lost stream is taken whole, row by row, since as arguments a large one would overflow the stack.
    if (data.length !== rows.length || batch.resynced) {
      data.length = 0;
      for (const row of rows) data.push(row);
    }
  }

  /** Called by the subscription when it fails: `watch()` rejects if it had not resolved, and every reader's next step throws. */
  fail(e: unknown, quietly = false): void {
    if (this.#held) {
      this.#held.push(() => this.fail(e, quietly));
      return;
    }
    this.#stop();
    this.#failure = { reason: e, quietly };
    this.#unlisten?.();
    // watch() rejecting says it, to whoever called it.
    const told = this.#settle !== undefined || quietly;
    const readers = this.#consumers.size;
    this.#settle?.reject(e);
    this.#settle = undefined;
    for (const c of this.#consumers) {
      c.failure = this.#failure;
      c.wake?.();
    }
    this.#consumers.clear();
    if (told) return;
    const { onError } = this.#options;
    // What onError itself throws has nowhere left to go.
    if (onError) this.#manager.notify(() => call(onError, e, (thrown) => process.emitWarning(`A live query's onError threw: ${thrown instanceof Error ? thrown.message : String(thrown)}`, "KyberWarning")));
    else if (readers === 0) process.emitWarning(`A live query ended: ${(e as Error | undefined)?.message}`, "KyberWarning");
  }

  async close(): Promise<void> {
    if (this.#closed) return;
    this.#stop();
    this.#closed = true;
    this.#count(false);
    this.#unlisten?.();
    this.#settle?.reject(new LiveError("The live query closed before its first result"));
    this.#settle = undefined;
    for (const c of this.#consumers) {
      c.done = true;
      c.wake?.();
    }
    this.#consumers.clear();
    await this.#manager.close(this.#sub, this);
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.close();
  }
}

/** Calls a caller's handler. What it throws goes to `threw`, and so does what a promise it returns rejects with: thrown from here, either would end the process, since nothing of the caller's is on the stack to catch it. */
function call(handler: (x: unknown) => unknown, x: unknown, threw: (e: unknown) => void): void {
  try {
    const returned = handler(x);
    if (returned !== null && typeof returned === "object" && typeof (returned as PromiseLike<unknown>).then === "function") (returned as PromiseLike<unknown>).then(undefined, threw);
  } catch (e) {
    threw(e);
  }
}

// ---------------------------------------------------------------------------------------------

/** A result as the subscription last delivered it. */
interface State<T> {
  rows: (string | null)[][];
  fields: Field[];
  /**
   * The rows decoded once for the subscription: read for its handles' keys, and handed to a handle
   * only where it is the only one. Undefined for a list brought up to date from the worker's edits,
   * which decodes the rows they add alone.
   */
  value: T | undefined;
  /** Each row's text under its columns' names and types: the row's content, and its identity where nothing else gives one. */
  sigs: string[];
  /** The columns' names and types, the start of each row's text in `sigs`. */
  shape: string;
  /** The length of the rows' text in `sigs`, together. */
  text: number;
  list: boolean;
}

/** How many rows a result has and the length of their text: what a reader's queue counts a delivery as holding. */
interface Size {
  rows: number;
  text: number;
}

/** A result's edits as the worker sends them: `["r", index]`, `["a", index, row]`, `["m", from, index]`. */
type Edits = readonly (readonly [string, number, unknown?])[];

/** A text row as the worker writes it. */
type Text = (string | null)[];

/**
 * The new rows a list's added and changed rows are decoded from, where a delivery decodes only
 * those: their text, the place of each new index among them, and, decoded once for the
 * subscription, the rows the one handle there is may take.
 */
interface Fresh {
  rows: (string | null)[][];
  at: Map<number, number>;
  shared?: unknown[] | undefined;
}

/** The rows a result's own edits place, in their new order, which #handFast takes each edit's new row from: their text, where they are (`placed`), and, decoded once for the subscription, the rows the one handle there is may take. Where the edits are moves alone and put every row at once, `moves` is their layout, which is each handle's too. */
interface Placing {
  rows: Text[];
  placed: readonly Placed[];
  shared: unknown[];
  moves?: Layout;
}

/** No identity for an event: #hand's keyOf gave `{}`, which spread nothing. */
const NO_KEY = Symbol("no key");

/** An event's identity as #hand's keyOf gives it: the key option's value, else the key columns' values of a row that is an object, else NO_KEY. */
function keyFor(row: unknown, key: ((row: never) => unknown) | undefined, names: readonly string[] | undefined): unknown {
  if (key) return key(row as never);
  if (names && row !== null && typeof row === "object") return Object.fromEntries(names.map((c) => [c, (row as Record<string, unknown>)[c]]));
  return NO_KEY;
}

/** Whether two lists of identities are the same, item by item. */
function sameIds(a: readonly string[], b: readonly string[]): boolean {
  if (a.length !== b.length) return false;
  for (let i = 0; i < a.length; i++) if (a[i] !== b[i]) return false;
  return true;
}

/** The handles of a subscription whose `key` is one function, or none: one set of row identities, so one set of edits. */
interface Group {
  ids: string[];
  handles: Set<LiveHandle<any>>;
}

/**
 * One kyber subscription and the handles it serves: every `watch()` of this client with the same
 * statement, decoder, parameters and identity while it lasts, but one that asked for its own.
 */
class Subscription<T> {
  readonly id: number;
  readonly statement: Statement<T>;
  readonly role: string | undefined;
  /** Overrides for this watch, applied after the connection's settings on either transport. */
  readonly settings: Record<string, string> | undefined;
  /** What it is shared by, where it is shared. */
  readonly key: string | undefined;
  status: LiveStatus = "connecting";
  started = false;
  closed = false;
  /** Whether its first kyber.subscribe has been sent: a handle that comes after waits for a result as new as itself. */
  sent = false;
  state: State<T> | undefined;
  /** Whether the next result is one made again: delivered as a resync. */
  resync = false;
  runs = 0;
  /** Why it failed. */
  error: unknown;
  /** The transactions deliveries named, the latest thousand. */
  readonly named = new Named(1000);
  /** How many times its result was found not to be the worker's, and made again. */
  repairs = 0;
  /** How many whole results in a row had another digest than the worker's. */
  wholeMismatches = 0;
  /** Handles that came before it was asked for, waiting for its first result, whose run comes after them. */
  readonly waiting = new Set<LiveHandle<T>>();
  /** Handles that came after: each starts from its result once that has caught up with every commit before the handle came. */
  readonly joining = new Set<LiveHandle<T>>();
  /** Catches its result up for the handles joining it. */
  catching: Promise<void> | undefined;
  /** On a standby, where the primary was when it was asked for, which its first result follows (kyber.subscribe_after). */
  after: string | undefined;
  /** The handles it delivers to, by their `key`. */
  readonly groups = new Map<unknown, Group>();
  /** The first decode can start one handle, or every handle if freezing made it safe to share. */
  frozen: { state: State<T>; value: T; shared: boolean } | undefined;
  /** Its groups' identities by their text, for the result now, so that a group starting from it takes another's list where they agree. */
  canon: { state: State<T>; ids: Map<string, string[]> } | undefined;

  /** Its `throttle`, in milliseconds: 0 for none. */
  readonly throttle: number;
  /** The tick of its last delivery, where this client throttles it (the server's worker does not). */
  tick: number | undefined;
  /** What arrived since then, held for the next tick: the latest result, every transaction it covers, and whether one was a resync. */
  held: { run: Run; txids: string[]; resynced: boolean; timer: NodeJS.Timeout; waiters?: Set<() => void> } | undefined;

  constructor(id: number, statement: Statement<T>, as: Subscribed<T>["as"], key: string | undefined, apart: boolean, throttle: number) {
    this.id = id;
    this.statement = statement;
    this.role = as?.role;
    this.throttle = throttle;
    const own = { ...(apart ? { "kyber.deliver_together": "off" } : {}), ...(throttle > 0 && !faults.unthrottled ? { "kyber.throttle": String(throttle) } : {}) };
    this.settings = Object.keys(own).length ? { ...as?.settings, ...own } : as?.settings;
    this.key = key;
  }

  saw(txids: readonly string[]): void {
    for (const t of txids) this.named.add(t);
  }

  /** Every handle it serves, started or not. */
  *handles(): Generator<LiveHandle<T>> {
    yield* this.waiting;
    yield* this.joining;
    for (const g of this.groups.values()) yield* g.handles;
  }

  get empty(): boolean {
    return this.waiting.size === 0 && this.joining.size === 0 && this.groups.size === 0;
  }

  /** Whether it had the handle. */
  detach(h: LiveHandle<T>): boolean {
    const had = this.waiting.delete(h) || this.joining.delete(h);
    const g = this.groups.get(h.key);
    if (!g?.handles.delete(h)) return had;
    if (g.handles.size === 0) this.groups.delete(h.key);
    return true;
  }
}

/** One result: its rows as the server's text, and its columns. */
interface Run {
  rows: (string | null)[][];
  fields: Field[];
}

/** An LSN, 64 bits, as Postgres prints it: two hexadecimal halves. */
function formatLsn(lsn: bigint): string {
  return `${(lsn >> 32n).toString(16).toUpperCase()}/${(lsn & 0xffffffffn).toString(16).toUpperCase()}`;
}

function parseLsn(text: string): bigint {
  const [hi, lo] = text.split("/");
  return (BigInt(`0x${hi}`) << 32n) | BigInt(`0x${lo}`);
}

/** A key's value as a row's identity: text as it is, anything else as JSON, a bigint marked. */
function identity(k: unknown): string {
  return typeof k === "string" ? k : JSON.stringify(k, (_, v) => (typeof v === "bigint" ? `${v}n` : v));
}

/**
 * A role refused one of kyber's functions, as a lock-down does that revokes them from PUBLIC (`REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA kyber FROM PUBLIC`): what happened and what to grant, naming the role this client calls them as. Anything else as it is.
 */
async function lockedOut(e: unknown, query: (text: string) => Promise<Result>): Promise<unknown> {
  const m = /^permission denied for function (subscribe|unsubscribe|next|position|server|log_standby_snapshot)$/.exec((e as { message?: string } | undefined)?.message ?? "");
  if ((e as { code?: string } | undefined)?.code !== "42501" || !m) return e;
  const role = await query("select quote_ident(current_user::text)").then((r) => r.rows[0]![0]!, () => "the role this client connects as");
  return new LiveError(`This client's role may not use live queries: permission denied for kyber.${m[1]}(), which this database's administrator has revoked. GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA kyber TO ${role} allows it.`, { cause: e, code: "42501" });
}

/** The transactions a proof of progress names, the newest and those just before it: the extension's KYBER_PROOF_BITS. */
const PROOF_BITS = 64;
/** Proofs a listener is woken for with no await in progress before it stops being woken for them. */
const WARM_PROOFS = 2;
/** How long after an await a listener not woken for proofs reads again within 100 ms, rather than 5 s. */
const AWAITED_LATELY_MS = 60_000;
/** How long an await waits for a proof with none arriving, or for one to name a transaction a newer one skipped, before it asks the server. */
const PROOF_WAIT_MS = 20;
/**
 * What a listener that wants no proof passes as for_sub: a serial newer than any the worker publishes, so none rides on
 * its replies, though its read still returns when an await nudges it, as only a read that listens for proofs does.
 */
const NO_PROOFS = String(-1n - (((1n << 62n) - 1n) << 1n));
/**
 * The most reads the listener keeps in flight, while publications come faster than a reply and the next read can cross
 * the network: one read a round trip would deliver them a batch a round trip, late by up to that round trip.
 */
const READ_AHEAD = 16;
/**
 * The span the listener counts publications over, for their rate: four round trips, or 100 ms where those are shorter.
 * Each one's weight decays by e over it. Several in one reply came together because they waited for a read, at the rate
 * they were published, which a span far longer than a local connection's round trip sees.
 */
const RATE_TRIPS = 4;
const RATE_MIN_MS = 100;
/**
 * The longest a read sent ahead waits. It helps only while results come faster than a round trip, and it holds up
 * whatever else the listener's connection runs (a type lookup) for as long as it waits.
 */
const AHEAD_WAIT_MS = 1000;

const NOT_INSTALLED = "Live queries need the kyber extension, which this database does not have: install its files on the server, then CREATE EXTENSION kyber.";

export class LiveManager {
  #notifications: (() => void)[] | undefined;

  notify(handler: () => void): void {
    if (this.#notifications) this.#notifications.push(handler);
    else handler();
  }

  /** No user handler runs between two handles installing results from one worker snapshot. */
  #publish(install: () => void): void {
    const notifications: (() => void)[] = [];
    this.#notifications = notifications;
    try {
      install();
    } finally {
      this.#notifications = undefined;
    }
    for (const notify of notifications) notify();
  }

  readonly #link: Link;
  /** Where live queries go when not where everything else does: a standby. */
  #elsewhere: Link | undefined;
  /** The pool this manager opened for a server that routes live queries itself, which it closes. */
  #routed: Link | undefined;
  /**
   * Where a routed server's live queries go when they read an unlogged table, which a standby has none of, as the table
   * writes no WAL: a manager on main, through a connection that asks for `kyber.live = main`. Made when a standby first
   * refuses one, and the statements it refused go there from then on.
   */
  #main: { manager: LiveManager; link: Link } | undefined;
  readonly #mainStatements = new Set<string>();
  /** Whether this manager's live queries run on main, through `elsewhere`, as the one a routed manager makes does: there, no slot waits on a primary. */
  readonly #onMain: boolean;
  #subs = new Map<number, Subscription<any>>();
  #nextId = 1;
  /** The subscriptions live queries share, by what they are shared by. */
  #shared = new Map<string, Subscription<any>>();
  /** A number for each statement's decoder, in the keys of `#shared`. */
  #sources = new WeakMap<object, number>();
  #nextSource = 1;
  /** Who waits for the next sign of progress: a delivery, or a result applied. */
  #waiters = new Set<() => void>();
  #starting: Promise<Server> | undefined;
  #server: Server | undefined;

  #opening: PgClient | undefined;
  #ended = false;
  #idle: NodeJS.Timeout | undefined;

  readonly #endpoint: Endpoint | undefined;
  #request: AbortController | undefined;

  constructor(link: Link, elsewhere?: Link, options: { onMain?: boolean; endpoint?: Endpoint | undefined } = {}) {
    this.#endpoint = options.endpoint;
    this.#link = link;
    this.#elsewhere = elsewhere;
    this.#onMain = options.onMain ?? false;
  }

  /** One statement on the shared pool. */
  #query(text: string, params: readonly (string | null)[] = []): Promise<Result> {
    return execute(this.#link.sql, text, params, true);
  }


  /** A live query of `statement`, once its first result is in. */
  subscribe<T>(statement: Statement<T>, options: WatchOptions<T> & Subscribed<T>): Promise<LiveQuery<T>> {
    if (this.#ended) return Promise.reject(new LiveError("The client ended"));
    const main = this.#main && this.#mainStatements.has(statement.text) ? this.#main.manager : this;
    return new LiveHandle(main, statement, options).ready;
  }

  #wake(): void {
    const waiters = [...this.#waiters];
    this.#waiters.clear();
    for (const w of waiters) w();
  }

  /** Resolves at the next sign of progress, or after `ms`. */
  #progress(ms: number, waiters = this.#waiters): Promise<void> {
    return new Promise((resolve) => {
      const done = () => {
        clearTimeout(timer);
        waiters.delete(done);
        resolve();
      };
      const timer = ms > 0x7fffffff ? undefined : setTimeout(done, ms).unref();
      waiters.add(done);
    });
  }

  /** kyber.position(): past the commit of every transaction visible now and flushed (an asynchronous commit is visible before its record is flushed). */
  #position(): Promise<bigint> {
    return execute(this.#link.sql, "select kyber.position()::text", [], true, true).then(
      (r) => parseLsn(r.rows[0]![0]!),
      async (e) => Promise.reject(await lockedOut(e, (t) => this.#query(t))),
    );
  }

  /**
   * Resolves once a subscription's result reflects every transaction committed before the call.
   * The target is kyber.position(); the worker says when every result of every commit before it is
   * written. A subscription being made again after its worker restarted has not caught up until its
   * new result arrives. A connection lost or a server restarting ends no live query, so it ends no
   * wait for one either: only `timeout` does.
   */
  async sync(sub: Subscription<any>, timeout: number): Promise<void> {
    const deadline = Date.now() + timeout;
    // A separate watch route can lag the writer. Only on the same server may next take its own target.
    const target = this.#elsewhere ? await this.#persist(sub, () => this.#position(), deadline, timeout) : undefined;
    await this.#persist(sub, (cause) => this.#reach(sub, target, deadline, timeout, cause), deadline, timeout);
    if (sub.held) await this.#waitForTick(sub, deadline, timeout);
  }

  /**
   * One step of a wait for a subscription, asked again while it fails through no fault of its own
   * (`retriable`: a connection lost, a server restarting or in recovery) and the subscription lives,
   * until `deadline`. Then the wait ends with the reason: as a timeout where it has one to name.
   */
  async #persist<R>(sub: Subscription<any>, step: (cause: unknown) => Promise<R>, deadline: number, timeout?: number): Promise<R> {
    let cause: unknown;
    for (;;) {
      try {
        return await step(cause);
      } catch (e) {
        if (sub.error !== undefined) throw sub.error;
        if (sub.closed) throw new LiveError("The live query closed before it caught up");
        if (!retriable(e)) throw e;
        const left = deadline - Date.now();
        if (left > 0) await new Promise((r) => setTimeout(r, Math.min(50, left)).unref());
        if (Date.now() >= deadline) throw timeout === undefined ? e : catchUpTimeout(timeout, e);
        // The deadline can still pass on the way into the next attempt.
        cause = e;
        faults.retry?.(e, timeout);
      }
    }
  }

  /** Resolves once a subscription's result has caught up with `target`, by `deadline`. */
  async #reach(sub: Subscription<any>, target: bigint | undefined, deadline: number, timeout: number, cause?: unknown, nudge = false): Promise<void> {
    const server = await this.#start();
    let reached = false;
    for (;;) {
      if (sub.error !== undefined) throw sub.error;
      if (sub.closed) throw new LiveError("The live query closed before it caught up");
      const left = deadline - Date.now();
      const current = sub.started && !sub.resync;
      if (current && reached) return;
      if (left <= 0) throw catchUpTimeout(timeout, cause ?? (current ? undefined : server.failed));
      // Once this attempt gets a turn, an earlier refusal no longer explains a timeout.
      cause = undefined;
      // The worker is asked every time, though it may have said it passed the target: it knows of a catalog change only from a queue of messages, sent after the commit it decoded.
      if (current) {
        reached = await server.wait(target, Math.min(left, 5000), sub, nudge);
        // A truncated reply or a restart: pin a target for all further reads.
        if (!reached && target === undefined) target = await this.#position();
      } else {
        // Made again since: its new result is what has to reach the target.
        reached = false;
        await this.#progress(Math.min(left, 50));
      }
    }
  }

  /**
   * Whether a subscription's result is known to follow every commit: not while it is being made again
   * (its worker replaced, this client's lease lost, a result repaired), nor while the listener cannot
   * reach the server. The worker that ends takes every result's upkeep with it, and the next cannot
   * start while a transaction older than its slot runs anywhere in the server, however long that is.
   */
  current(sub: Subscription<any>): boolean {
    return !sub.resync && this.#server?.reading !== false;
  }

  /**
   * Resolves once a subscription's result reflects one transaction, after it commits. A delivery that
   * names it, or a proof of the worker's, answers with no request of its own. A proof comes to the
   * listener only while it is woken for one, so an await that finds it not woken, or that no proof
   * answers in time, asks the server in one trip (`awaitCommit`).
   */
  async awaitTxId(sub: Subscription<any>, txid: string, timeout: number): Promise<void> {
    const deadline = Date.now() + timeout;
    if (!sub.held?.txids.includes(txid)) await this.#awaitTxId(sub, txid, timeout, deadline);
    if (sub.held && !sub.named.has(txid)) await this.#waitForTick(sub, deadline, timeout);
  }

  async #awaitTxId(sub: Subscription<any>, txid: string, timeout: number, deadline: number): Promise<void> {
    const shown = () => !sub.resync && (sub.named.has(txid) || this.#server?.standing(sub, txid) === "shown");
    const server = this.#server;
    if (shown()) return server?.used();
    const done = server?.awaiting();
    try {
      // The listener's read in flight returns for a proof: wait for one, while they keep coming. One that places the
      // subscription answers no await of it, so an await of a subscription not yet placed asks at once.
      if (server?.woken && server.placed(sub)) {
        const wait = faults.proofWaitMs ?? PROOF_WAIT_MS;
        let since = Date.now();
        let serial = server.serial;
        let skipped = 0;
        while (this.#server === server && server.woken && Date.now() - since < wait && deadline - Date.now() > 2) {
          await this.#progress(Math.max(1, Math.min(wait - (Date.now() - since), deadline - Date.now() - 2)));
          if (shown()) return;
          const standing = server.standing(sub, txid);
          if (standing === "behind") break;
          if (server.serial !== serial) {
            serial = server.serial;
            since = Date.now();
            // A newer proof without it: its commit may still be finishing, or it rolled back.
            if (server.passed(txid) && ++skipped > 2) break;
          }
        }
      }
      for (;;) {
        if (shown()) return;
        faults.status?.(txid);
        const left = Math.max(1, deadline - Date.now());
        if (this.#elsewhere) {
          // Another route: the status and the position from the writer, then the wait where live queries are read.
          const [status, goal] = (await this.#persist(sub, () => execute(this.#link.sql, "select status, case when status = 'committed' then kyber.position()::text end from (select pg_xact_status($1::xid8) as status offset 0) x", [txid], true, true), deadline, timeout)).rows[0]! as [string | null, string | null];
          if (status === "committed") return this.#persist(sub, (cause) => this.#reach(sub, parseLsn(goal!), deadline, timeout, cause, true), deadline, timeout);
          this.#settle(txid, status);
        } else {
          const current = sub.started && !sub.resync;
          const trip = current ? this.#persist(sub, async () => (await this.#start()).awaitCommit(txid, Math.min(left, 5000), sub), deadline, timeout) : undefined;
          // The listener, nudged, can bring a proof before the trip returns.
          const answer = trip && (await Promise.race([trip, this.#shownBy(shown, trip)]));
          if (answer === "shown") return;
          if (answer !== undefined) {
            if (answer.status === "committed") {
              if (answer.reached || shown()) return;
              // A reply cut short, a restart or a lease lost: the ordinary wait, from a position of its own.
              return this.sync(sub, Math.max(1, deadline - Date.now()));
            }
            this.#settle(txid, answer.status);
          } else if (Date.now() >= deadline) throw catchUpTimeout(timeout, server?.failed);
        }
        if (Date.now() >= deadline) throw new LiveError(`Transaction ${txid} did not commit within ${timeout} ms`);
        await this.#progress(5);
      }
    } finally {
      done?.();
    }
  }

  /** Resolves "shown" once `shown()` holds, checked at each sign of progress, unless `trip` settles first. */
  async #shownBy(shown: () => boolean, trip: Promise<unknown>): Promise<"shown" | undefined> {
    let settled = false;
    trip.then(() => (settled = true), () => (settled = true));
    while (!settled) {
      if (shown()) return "shown";
      await this.#progress(50);
    }
    return undefined;
  }

  /** What a transaction's status other than committed means for an await of it: an error, or nothing while it runs. */
  #settle(txid: string, status: string | null): void {
    if (status === "aborted") throw new LiveError(`Transaction ${txid} rolled back`);
    if (status === null) throw new LiveError(`The server no longer knows whether transaction ${txid} committed`);
  }

  /**
   * What a live query is shared by: everything kyber.subscribe is given for it, and what decodes its
   * rows, so that a handle joining it would have had the same result and events from one of its own;
   * undefined where it is not shared. The settings the client adds to every live query, its startup
   * parameters' and its zone, are the client's own, and the same for each.
   */
  #keyOf(statement: Statement<unknown>, options: LiveQueryOptions<unknown> & Subscribed<unknown>): string | undefined {
    if (options.share === false || statement.source === undefined) return undefined;
    let source = this.#sources.get(statement.source);
    if (source === undefined) this.#sources.set(statement.source, (source = this.#nextSource++));
    const as = options.as;
    return JSON.stringify([source, statement.text, statement.params, as?.role ?? null, as?.settings ? Object.entries(as.settings) : null, options.together === false, options.throttle ?? 0]);
  }

  open<T>(statement: Statement<T>, options: WatchOptions<T> & Subscribed<T>, handle: LiveHandle<T>): Subscription<T> {
    const throttle = options.throttle ?? 0;
    if (!Number.isInteger(throttle) || throttle < 0 || throttle > THROTTLE_MAX_MS) throw new TypeError(`A live query's throttle is a whole number of milliseconds from 0 to ${THROTTLE_MAX_MS}, not ${String(options.throttle)}`);
    const key = this.#keyOf(statement, options as LiveQueryOptions<unknown> & Subscribed<unknown>);
    const shared = key === undefined ? undefined : (this.#shared.get(key) as Subscription<T> | undefined);
    if (shared) {
      if (!shared.sent) shared.waiting.add(handle);
      else {
        shared.joining.add(handle);
        shared.catching ??= this.#catchUp(shared);
      }
      return shared;
    }
    const sub = new Subscription(this.#nextId++, statement, options.as, key, options.together === false, throttle);
    sub.waiting.add(handle);
    this.#subs.set(sub.id, sub);
    if (key !== undefined) this.#shared.set(key, sub);
    void this.#start(sub)
      .then(
        async (server) => {
          if (sub.closed) return;
          if (this.#elsewhere && !this.#onMain && sub.after === undefined && server.standby) sub.after = await this.#after(sub);
          if (sub.closed) return;
          await server.subscribe(sub);
        },
        (e) => this.#fail(sub, e),
      )
      .catch((e) => this.#fail(sub, e));
    return sub;
  }

  /**
   * Where the primary is now, for a live query asked for on a standby: its first run waits for
   * replay to reach it, so that it shows every commit made before it was asked for, a write its
   * client made just before or a table it had just made among them.
   */
  async #after(sub: Subscription<any>): Promise<string> {
    return formatLsn(await this.#persist(sub, () => this.#position(), Date.now() + NUDGE_MS));
  }

  /**
   * Starts the handles that joined a subscription after it was asked for, once its result reflects
   * every transaction committed before they came, as `sync()` waits: so each first result is as new
   * as one from a subscription of its own. Those that come meanwhile wait for the next round.
   */
  async #catchUp(sub: Subscription<any>): Promise<void> {
    let until: number | undefined;
    while (sub.joining.size > 0 && !sub.closed) {
      const round = [...sub.joining];
      try {
        // A connection lost or a server busy for now is asked again, for as long as a subscription being made is.
        await this.#persist(sub, async () => this.#reach(sub, await this.#position(), Infinity, Infinity), (until ??= Date.now() + NUDGE_MS));
        if (sub.held) await this.#waitForTick(sub, Infinity, Infinity);
      } catch (e) {
        // Its failure, or its end, reached every handle.
        if (sub.closed) break;
        for (const h of round) if (sub.joining.has(h)) this.drop(sub, h, e);
        continue;
      }
      until = undefined;
      if (sub.closed) break;
      // A joining handle starts from the result the others were handed.
      for (const h of round) if (sub.joining.delete(h)) this.#begin(sub, h, sub.runs - 1);
      void this.#release(sub);
    }
    sub.catching = undefined;
  }

  /** Only for a host that advertises a separate live route. An idle listener never holds up a normal query. */
  warm(): void {
    if (this.#ended || this.#starting || this.#elsewhere) return;
    this.#route();
    if (!this.#endpoint) void this.#start().catch(() => {});
  }

  #route(): void {
    if (!this.#elsewhere && this.#link.with) this.#elsewhere = this.#routed = this.#link.with({ "kyber.live": "on" });
  }

  /** One handshake for the checks, the first subscription and the listener. */
  #start(sub?: Subscription<any>): Promise<Server> {
    const warming = !sub;
    clearTimeout(this.#idle);
    this.#starting ??= (async () => {
      // A proxy announces routing at startup, usually on the connection that described the query.
      // Without that announcement, check the listener's own startup before sending it any SQL.
      if (this.#link.sql.parameters["kyber.live"] === "routed") this.#route();
      let conn = (this.#opening = listener(this.#elsewhere ?? this.#link));
      try {
        let channel = newChannel();
        const nudge = () => this.#query("select kyber.log_standby_snapshot()");
        let stream: Stream | undefined;
        if (sub && this.#endpoint && this.#routed && !faults.listen) {
          this.#request = new AbortController();
          sub.sent = true;
          void nudgePrimary(this.#routed, nudge, () => !this.#request || sub.closed);
          // Without it, the subscription made over SQL instead reads it again.
          const after = this.#onMain ? undefined : this.#after(sub).then((lsn) => (sub.after = lsn));
          after?.catch(() => {});
          stream = await this.#endpoint({
            ...subscription(sub, channel),
            after,
            settings: Object.entries(this.#routed.session?.() ?? {}),
            identity: Object.entries(sub.settings ?? {}),
          }, this.#request.signal).catch(() => undefined);
          this.#request = undefined;
          if (this.#ended || sub.closed) {
            stream?.close();
            stream = undefined;
            if (this.#ended || !this.#subs.size) throw new LiveError("The live query closed");
          }
        }
        // An ambiguous failure can leave a subscription in flight on the old channel.
        if (!stream) {
          if (this.#endpoint) channel = newChannel();
          (await conn.reserve()).release();
        }
        if (!this.#elsewhere && this.#link.with && conn.parameters["kyber.live"] === "routed") {
          // Waiting for the unreferenced discovery socket to close before opening the routed
          // connection would let a script with nothing but an awaited watch exit here.
          void conn.end({ timeout: 0 });
          if (this.#ended) throw new LiveError("The client ended");
          this.#route();
          conn = (this.#opening = listener(this.#routed!));
          (await conn.reserve()).release();
        }
        const server = new Server(
          this.#elsewhere ?? this.#link,
          conn,
          !!this.#routed,
          channel,
          stream,
          (sub, e) => this.#fail(sub, e),
          (sub, run, txids, resynced, read, fast) => this.#receive(sub, run, txids, resynced, read, fast),
          (install) => this.#publish(install),
          () => this.#wake(),
          this.#elsewhere && !this.#onMain ? nudge : undefined,
        );
        if (this.#ended || (!warming && !this.#subs.size)) await server.stop();
        // A client that never watches should not keep a standby session for its lifetime.
        if (warming && !this.#ended && !this.#subs.size) {
          this.#idle = setTimeout(() => {
            this.#server = undefined;
            this.#starting = undefined;
            void server.stop();
          }, 30_000).unref();
        }
        return (this.#server = server);
      } catch (e) {
        await conn.end({ timeout: 0 });
        throw e;
      } finally {
        this.#request = undefined;
        this.#opening = undefined;
      }
    })();
    this.#starting.catch(() => (this.#starting = undefined));
    return this.#starting;
  }

  #receive(sub: Subscription<any>, run: Run, txids: string[], resynced: boolean, read: Script | undefined, fast = false, flushed = false): void {
    if (sub.closed) return;
    // A server whose worker does not throttle: this client holds what comes within a tick that delivered already, for the next. The first result is never held.
    if (sub.throttle > 0 && sub.started && !flushed && this.#server?.throttles === false) {
      const now = Date.now();
      const tick = Math.floor(now / sub.throttle);
      if (sub.held || sub.tick === tick) {
        if (sub.held) {
          sub.held.run = run;
          sub.held.txids.push(...txids);
          sub.held.resynced ||= resynced;
        } else {
          const timer = this.#nextTick(sub, now);
          sub.held = { run, txids: [...txids], resynced, timer };
        }
        return;
      }
      sub.tick = tick;
    }
    try {
      if (fast) this.#deliverFast(sub, run, txids, resynced, read);
      else this.#deliver(sub, run, txids, resynced, read);
    } catch (e) {
      this.#fail(sub, e);
      return;
    }
    // A handler ended it, by what it threw or by closing it.
    if (sub.closed) return;
    sub.runs++;
    // Every handle of its first result may have ended with an error of its own.
    if (!sub.closed) sub.status = "live";
  }

  #nextTick(sub: Subscription<any>, now: number): NodeJS.Timeout {
    return setTimeout(() => this.#flush(sub), sub.throttle - (now % sub.throttle)).unref();
  }

  /** The worker has caught up, but the client hasn't shown this batch yet. Wait only for this one, not a later tick. */
  async #waitForTick(sub: Subscription<any>, deadline: number, timeout: number): Promise<void> {
    const held = sub.held!;
    const left = deadline - Date.now();
    if (left > 0) await this.#progress(left, (held.waiters ??= new Set()));
    if (sub.error !== undefined) throw sub.error;
    if (sub.closed) throw new LiveError("The live query closed before it caught up");
    if (sub.held === held) throw catchUpTimeout(timeout);
  }

  /** A batch leaves the throttle on delivery or when its subscription ends. */
  #clearTick(sub: Subscription<any>): void {
    const held = sub.held;
    if (!held) return;
    clearTimeout(held.timer);
    sub.held = undefined;
    if (held.waiters) for (const done of held.waiters) done();
  }

  /**
   * Delivers what a client-side throttle held, as one delivery: the latest result, diffed against the last delivered (the
   * worker's edits each followed a result this client did not hand out), with every transaction since.
   */
  #flush(sub: Subscription<any>): void {
    const held = sub.held;
    if (!held) return;
    const now = Date.now();
    const tick = Math.floor(now / sub.throttle);
    // A timer can fire before the clock has crossed the tick boundary.
    if (tick === sub.tick) {
      held.timer = this.#nextTick(sub, now);
      return;
    }
    this.#clearTick(sub);
    if (sub.closed) return;
    sub.tick = tick;
    this.#receive(sub, held.run, held.txids, held.resynced, undefined, false, true);
  }

  /** Ends a handle: its subscription goes on while another handle has it. */
  async close(sub: Subscription<any>, handle: LiveHandle<any>): Promise<void> {
    sub.detach(handle);
    await this.#release(sub);
  }

  /** Ends a subscription no handle has any more. */
  async #release(sub: Subscription<any>): Promise<void> {
    if (sub.closed || !sub.empty) return;
    sub.closed = true;
    sub.status = "closed";
    this.#clearTick(sub);
    this.#subs.delete(sub.id);
    this.#unshare(sub);
    if (!this.#server) {
      if (!this.#subs.size) this.#request?.abort();
      return;
    }
    await this.#server.unsubscribe(sub);
    await this.#stopIfIdle();
  }

  #stopIfIdle(): Promise<void> | undefined {
    if (this.#subs.size) return;
    const server = this.#server;
    // The next watch opens its own POST, even on a client that has watched before.
    if (this.#endpoint && server) {
      this.#server = undefined;
      this.#starting = undefined;
    }
    return server?.stop();
  }

  #unshare(sub: Subscription<any>): void {
    if (sub.key !== undefined && this.#shared.get(sub.key) === sub) this.#shared.delete(sub.key);
  }

  /** Ends one handle with an error, its subscription going on for the others. */
  drop(sub: Subscription<any>, handle: LiveHandle<any>, e: unknown): void {
    // A handle ends once: a second handler's throw, held with the first, finds it gone.
    if (!sub.detach(handle)) return;
    handle.fail(e);
    if (liveChannel.hasSubscribers) liveChannel.publish({ event: "error", query: sub.statement.text, error: e } satisfies LiveTrace);
    void this.#release(sub);
  }

  #fail(sub: Subscription<any>, e: unknown): void {
    if (this.#toMain(sub, e)) return;
    sub.status = "error";
    sub.error = e;
    sub.closed = true;
    this.#clearTick(sub);
    this.#wake();
    this.#subs.delete(sub.id);
    this.#unshare(sub);
    const handles = [...sub.handles()];
    sub.waiting.clear();
    sub.joining.clear();
    sub.groups.clear();
    for (const h of handles) {
      h.fail(e);
      if (liveChannel.hasSubscribers) liveChannel.publish({ event: "error", query: sub.statement.text, error: e } satisfies LiveTrace);
    }
    void this.#server?.unsubscribe(sub);
    // A handle that failed need never be closed: nothing else would let go of the listener's connection.
    void this.#stopIfIdle();
  }

  /** Moves a routed live query its standby refused for reading an unlogged table to main, if nothing of it was delivered yet. */
  #toMain(sub: Subscription<any>, e: unknown): boolean {
    if (!this.#routed || !this.#link.with || this.#ended || sub.closed || sub.runs > 0 || !unloggedInRecovery(e)) return false;
    this.#mainStatements.add(sub.statement.text);
    const main = this.#mainManager();
    const handles = [...sub.handles()];
    sub.closed = true;
    sub.status = "closed";
    sub.waiting.clear();
    sub.joining.clear();
    sub.groups.clear();
    this.#subs.delete(sub.id);
    this.#unshare(sub);
    void this.#server?.unsubscribe(sub);
    void this.#stopIfIdle();
    for (const h of handles) h.move(main);
    return true;
  }

  /** The manager of a routed server's live queries that run on main. */
  #mainManager(): LiveManager {
    if (!this.#main) {
      const link = this.#link.with!({ "kyber.live": "main" });
      this.#main = { manager: new LiveManager(this.#link, link, { onMain: true }), link };
    }
    return this.#main.manager;
  }

  /** A result decoded for one handle alone: a decode may return the rows it was given, so those of a Standard Query are copied. */
  #decode<T>(sub: Subscription<T>, state: State<T>): T {
    return sub.statement.decode(sub.statement.rowwise ? state.rows : state.rows.map((r) => r.slice()), state.fields);
  }

  /**
   * A list's row identities for handles with this `key`: the key's value, else the query's own
   * (a Standard Query's `key`, read from those columns' text as the server wrote it), else the
   * row's whole content. `value` is the result decoded.
   */
  #ids<T>(sub: Subscription<T>, key: ((row: never) => unknown) | undefined, state: State<T>, value: T): string[] {
    if (!state.list) return state.sigs;
    if (key) return (value as unknown[]).map((row) => identity(key(row as never)));
    const columns = keyColumns(sub.statement.key, state.fields);
    return columns ? state.rows.map((r) => JSON.stringify(columns.map((i) => r[i]))) : state.sigs;
  }

  /** A new group's identities as the list another group already has, where they are the same, so that the two share their edits from here. */
  #canon<T>(sub: Subscription<T>, state: State<T>, ids: string[]): string[] {
    // The first group has no other to share with: its text is made if a second comes, from the groups there are then.
    if (!state.list || sub.groups.size === 0) {
      sub.canon = undefined;
      return ids;
    }
    let canon = sub.canon;
    if (canon?.state !== state) {
      canon = sub.canon = { state, ids: new Map() };
      for (const g of sub.groups.values()) canon.ids.set(JSON.stringify(g.ids), g.ids);
    }
    const text = JSON.stringify(ids);
    const found = canon.ids.get(text);
    if (found) return found;
    canon.ids.set(text, ids);
    return ids;
  }

  /** Starts a handle from its subscription's result now, sharing the frozen snapshot where possible. */
  #begin<T>(sub: Subscription<T>, h: LiveHandle<T>, runsAt: number): void {
    const state = sub.state!;
    let group = sub.groups.get(h.key);
    let own: T;
    let initial = sub.frozen?.state === state ? sub.frozen.value : undefined;
    if (sub.frozen && !sub.frozen.shared) sub.frozen = undefined;
    try {
      own = this.#decode(sub, state);
      if (!group) group = { ids: this.#canon(sub, state, this.#ids(sub, h.key, state, own)), handles: new Set() };
      if (initial === undefined) {
        initial = this.#decode(sub, state);
        if (freezeForSharing(initial)) sub.frozen = { state, value: initial, shared: true };
      }
    } catch (e) {
      // Its own `key` threw, or the decode: the caller lets the subscription go if no handle is left.
      h.fail(e);
      if (liveChannel.hasSubscribers) liveChannel.publish({ event: "error", query: sub.statement.text, error: e } satisfies LiveTrace);
      return;
    }
    sub.groups.set(h.key, group);
    group.handles.add(h);
    h.start(initial, own, state.list, runsAt, sub.repairs);
    if (liveChannel.hasSubscribers) liveChannel.publish({ event: "start", query: sub.statement.text, rows: state.rows.length } satisfies LiveTrace);
  }

  /**
   * A subscription's next result: `read` is the worker's edits, where the result came as edits to
   * the last in the worker's order. A list whose statement decodes each row alone follows them;
   * anything else is decoded whole and compared with the last result.
   */
  #deliver<T>(sub: Subscription<T>, run: Run, txids: string[], resynced: boolean, read?: Script): void {
    // A statement's own `decode` reads its rows by position, so another set of columns would be misread under the names it was typed for.
    const typed = sub.statement.typed;
    if (typed && !sameColumns(run.fields, typed.names)) throw new LiveError(staleColumns(run.fields, typed.names));
    sub.saw(txids);
    const prev = sub.state;
    if (read && prev?.list && sub.started && !resynced && sub.statement.rowwise && prev.fields === run.fields) return this.#follow(sub, prev, run, read, txids);
    const value = sub.statement.decode(run.rows, run.fields);
    // Each row's signature names the columns too: the same text under a column retyped or renamed is another value.
    const shape = JSON.stringify(run.fields.map((f) => [f.name, f.type]));
    const sigs = run.rows.map((r) => shape + JSON.stringify(r));
    let text = 0;
    for (const sig of sigs) text += sig.length;
    const list = isList(sub.statement, value);
    if (list && !Array.isArray(value)) throw new LiveError("A live query whose cardinality is many returned something other than a list from its decode");
    const next: State<T> = { rows: run.rows, fields: run.fields, value, sigs, shape, text, list };
    sub.state = next;
    if (!sub.started) {
      sub.started = true;
      sub.frozen = { state: next, value, shared: freezeForSharing(value) };
      const waiting = [...sub.waiting];
      sub.waiting.clear();
      for (const h of waiting) this.#begin(sub, h, sub.runs);
      void this.#release(sub);
      return;
    }
    const lists = list && prev!.list;
    if (lists && (value as unknown[]).length !== run.rows.length) throw new LiveError("A live query's decode returned a list whose length is not the number of rows");
    const changed = !lists && prev!.sigs.join("\n") !== sigs.join("\n");
    sub.canon = undefined;
    // What started handles from the last result: they hold their own initialData.
    sub.frozen = undefined;
    const groups = [...sub.groups];
    // One handle alone may have the rows decoded for the subscription: nothing else holds them.
    const sole = groups.length === 1 && groups[0]![1].handles.size === 1;
    const columns = keyColumns(sub.statement.key, run.fields);
    // The rows no row of the last result had the text of: the only ones whose identity is not the last result's.
    const fresh: number[] = [];
    if (lists) {
      const before = new Set(prev!.sigs);
      for (let i = 0; i < sigs.length; i++) if (!before.has(sigs[i]!)) fresh.push(i);
    }
    const idAt = (key: ((row: never) => unknown) | undefined, i: number): string =>
      key ? identity(key((value as unknown[])[i] as never)) : columns ? JSON.stringify(columns.map((c) => run.rows[i]![c])) : sigs[i]!;
    // Groups whose identities were one list share its edits while their keys agree on the fresh rows: a key is a function of the row, so on every other row they agree as they did.
    const classes = new Map<string[], { ids: string[]; edits: Edit[] | undefined; fresh?: Fresh | undefined }>();
    for (const [k, group] of groups) {
      const key = k as ((row: never) => unknown) | undefined;
      let made = classes.get(group.ids);
      try {
        if (made && lists && !fresh.every((i) => idAt(key, i) === made!.ids[i])) made = undefined;
        if (!made) {
          const ids = this.#ids(sub, key, next, value);
          made = { ids, edits: lists ? diff(group.ids, prev!.sigs, ids, sigs) : undefined };
          if (!classes.has(group.ids)) classes.set(group.ids, made);
        }
      } catch (e) {
        // The handles' own `key` threw: theirs alone end.
        for (const h of [...group.handles]) this.drop(sub, h, e);
        continue;
      }
      group.ids = made.ids;
      const edits = made.edits;
      // The new rows a handle's added and changed rows are decoded from, where each decodes only those.
      if (edits && sub.statement.rowwise && !resynced && !sole && !made.fresh) {
        const kept = edits.filter((e) => e.kind !== "removed");
        made.fresh = { rows: kept.map((e) => run.rows[e.newIndex]!), at: new Map(kept.map((e, i) => [e.newIndex, i])) };
      }
      this.#handAll(sub, group, next, edits, made.fresh, sole, changed, columns, txids, resynced);
    }
  }

  /**
   * A list's next result from the worker's edits to the last, for a statement that decodes each row
   * alone: the rows the edits place are decoded and keyed, every other row's text and identity are
   * the last result's, moved as the edits move them, and the handles' edits come from the worker's
   * (`follow`). So a delivery costs the rows the edits name, never the result's.
   */
  #follow<T>(sub: Subscription<T>, prev: State<T>, run: Run, read: Script, txids: string[]): void {
    const added = read.added as Text[];
    const addSigs = added.map((r) => prev.shape + rowText(r));
    // Every row placed, in their new order. A moved one is decoded too, though its handles keep the object it was, since a move carries no new text (`same`).
    const fresh: Fresh = { rows: read.placed.map((p) => run.rows[p.at]!), at: new Map(read.placed.map((p, i) => [p.at, i])) };
    const decoded = sub.statement.decode(fresh.rows, run.fields);
    if (!Array.isArray(decoded) || decoded.length !== fresh.rows.length) throw new LiveError("A live query's decode returned a list whose length is not the number of rows");
    fresh.shared = decoded;
    // Where each added row is among those placed.
    const addAt: number[] = [];
    read.placed.forEach((p, i) => "add" in p && addAt.push(i));
    const groups = [...sub.groups];
    const sole = groups.length === 1 && groups[0]![1].handles.size === 1;
    const columns = keyColumns(sub.statement.key, run.fields);
    // Groups whose identities were one list share its edits while their keys agree on the rows added: on every other row they agree as they did.
    type Made = { old: string[]; adds: string[]; edits: Edit[]; ids: string[] };
    const made = new Map<Group, Made>();
    const classes: Made[] = [];
    for (const [k, group] of groups) {
      const key = k as ((row: never) => unknown) | undefined;
      let adds: string[];
      try {
        adds = key ? addAt.map((i) => identity(key(decoded[i] as never))) : columns ? added.map((r) => JSON.stringify(columns.map((c) => r[c]))) : addSigs;
      } catch (e) {
        // The handles' own `key` threw: theirs alone end.
        for (const h of [...group.handles]) this.drop(sub, h, e);
        continue;
      }
      let m = classes.find((c) => c.old === group.ids && c.adds.every((id, i) => id === adds[i]));
      if (!m) classes.push((m = { old: group.ids, adds, edits: follow(group.ids, prev.sigs, read.gone, read.placed, adds, addSigs, run.rows.length), ids: group.ids }));
      made.set(group, m);
    }
    // Each list of identities moves as the result's rows do, in place for the first class that had it, a copy for any other.
    const claimed = new Set<string[]>();
    for (const m of classes) {
      if (claimed.has(m.old)) m.ids = m.old.slice();
      claimed.add(m.old);
    }
    let text = prev.text;
    for (let g = 0; g < read.gone.length; g++) text -= prev.sigs[read.gone[g]!]!.length;
    for (let a = 0; a < addSigs.length; a++) text += addSigs[a]!.length;
    // A group with no key of any kind holds the result's own `sigs` as its identities: each list moves once.
    for (const m of classes) placeAll(m.ids, read, m.adds);
    if (!classes.some((m) => m.ids === prev.sigs)) placeAll(prev.sigs, read, addSigs);
    const next: State<T> = { rows: run.rows, fields: run.fields, value: undefined, sigs: prev.sigs, shape: prev.shape, text, list: true };
    sub.state = next;
    sub.canon = undefined;
    sub.frozen = undefined;
    for (const [, group] of groups) {
      const m = made.get(group);
      if (!m) continue;
      group.ids = m.ids;
      this.#handAll(sub, group, next, m.edits, fresh, sole, false, columns, txids, false);
    }
  }

  /**
   * #deliver for edits #take took, with less work: a list whose statement decodes each row alone follows them in
   * #followFast; anything else is #deliver's.
   */
  #deliverFast<T>(sub: Subscription<T>, run: Run, txids: string[], resynced: boolean, read?: Script): void {
    const prev = sub.state;
    if (!read || !prev?.list || !sub.started || resynced || !sub.statement.rowwise || prev.fields !== run.fields) return this.#deliver(sub, run, txids, resynced, read);
    const typed = sub.statement.typed;
    if (typed && !sameColumns(run.fields, typed.names)) throw new LiveError(staleColumns(run.fields, typed.names));
    sub.saw(txids);
    this.#followFast(sub, prev, run, read, txids);
  }

  /**
   * #follow with less work: the rows the edits place decoded once, as there, and the handles' edits from
   * `followSimple` where it makes them, else `follow`; no map, set or closure for the groups, which are
   * usually one.
   */
  #followFast<T>(sub: Subscription<T>, prev: State<T>, run: Run, read: Script, txids: string[]): void {
    const added = read.added as Text[];
    const placed = read.placed;
    const addSigs: string[] = [];
    for (let a = 0; a < added.length; a++) addSigs.push(prev.shape + textOf(added[a]!));
    const placedRows: Text[] = [];
    for (let i = 0; i < placed.length; i++) placedRows.push(run.rows[placed[i]!.at]!);
    const decoded = sub.statement.decode(placedRows, run.fields);
    if (!Array.isArray(decoded) || decoded.length !== placedRows.length) throw new LiveError("A live query's decode returned a list whose length is not the number of rows");
    const fresh: Placing = { rows: placedRows, placed, shared: decoded };
    if (read.layout && read.gone.length === 0 && added.length === 0) fresh.moves = read.layout;
    // One handle alone may have the rows decoded for the subscription: nothing else holds them. Read before any key ends a handle.
    const alone = sub.groups.size === 1;
    let sole = false;
    const columns = keyColumns(sub.statement.key, run.fields);
    type Made = { old: string[]; adds: string[]; edits: Edit[]; ids: string[] };
    // Each group's class, in the order of the groups: groups whose identities were one list share its edits while their keys agree on the rows added.
    const groups: Group[] = [];
    const made: Made[] = [];
    const classes: Made[] = [];
    for (const k of sub.groups.keys()) {
      const group = sub.groups.get(k)!;
      const key = k as ((row: never) => unknown) | undefined;
      if (alone) sole = group.handles.size === 1;
      let adds: string[];
      try {
        if (key) {
          adds = [];
          for (let i = 0; i < placed.length; i++) if ("add" in placed[i]!) adds.push(identity(key(decoded[i] as never)));
        } else if (columns) {
          adds = [];
          for (let a = 0; a < added.length; a++) adds.push(JSON.stringify(columns.map((c) => added[a]![c])));
        } else adds = addSigs;
      } catch (e) {
        // The handles' own `key` threw: theirs alone end.
        for (const h of [...group.handles]) this.drop(sub, h, e);
        continue;
      }
      let m: Made | undefined;
      for (let c = 0; c < classes.length; c++)
        if (classes[c]!.old === group.ids && sameIds(classes[c]!.adds, adds)) {
          m = classes[c];
          break;
        }
      if (!m) {
        const edits = followSimple(group.ids, prev.sigs, read.gone, placed, adds, addSigs) ?? follow(group.ids, prev.sigs, read.gone, placed, adds, addSigs, run.rows.length);
        classes.push((m = { old: group.ids, adds, edits, ids: group.ids }));
      }
      groups.push(group);
      made.push(m);
    }
    // Each list of identities moves as the result's rows do, in place for the first class that had it, a copy for any other.
    for (let c = 1; c < classes.length; c++)
      for (let d = 0; d < c; d++)
        if (classes[d]!.old === classes[c]!.old) {
          classes[c]!.ids = classes[c]!.old.slice();
          break;
        }
    let text = prev.text;
    for (const o of read.gone) text -= prev.sigs[o]!.length;
    for (const sig of addSigs) text += sig.length;
    // A group with no key of any kind holds the result's own `sigs` as its identities: each list moves once.
    let sigsMoved = false;
    for (let c = 0; c < classes.length; c++) {
      const m = classes[c]!;
      placeAll(m.ids, read, m.adds);
      if (m.ids === prev.sigs) sigsMoved = true;
    }
    if (!sigsMoved) placeAll(prev.sigs, read, addSigs);
    const next: State<T> = { rows: run.rows, fields: run.fields, value: undefined, sigs: prev.sigs, shape: prev.shape, text, list: true };
    sub.state = next;
    sub.canon = undefined;
    sub.frozen = undefined;
    for (let g = 0; g < groups.length; g++) {
      const group = groups[g]!;
      const m = made[g]!;
      group.ids = m.ids;
      if (m.edits.length === 0) continue;
      for (const h of group.handles) {
        try {
          this.#handFast(sub, h, next, m.edits, fresh, sole, columns, txids);
        } catch (e) {
          this.drop(sub, h, e);
        }
      }
    }
  }

  /**
   * #hand for edits #followFast made: its events, with rows decoded for it alone (removed and previous rows are the
   * ones it held), and its rows brought to the new result. Each edit's new row is found by walking the placed rows,
   * whose new indexes rise as the edits' do.
   */
  #handFast<T>(sub: Subscription<T>, h: LiveHandle<T>, next: State<T>, edits: Edit[], fresh: Placing, sole: boolean, columns: number[] | undefined, named: readonly string[]): void {
    // The handle's own, as each subscription's were.
    const txids = named.slice();
    const some = sole ? fresh.shared : (sub.statement.decode(fresh.rows, next.fields) as unknown[]);
    const key = h.key;
    const names = columns && sub.statement.key;
    const rows = h.current as unknown[];
    // The rows each edit puts in, in the edits' order, and then every edit at once. A row that only moved keeps the object it was.
    const puts: unknown[] = [];
    let j = 0;
    for (let i = 0; i < edits.length; i++) {
      const e = edits[i]!;
      if (e.kind === "removed") {
        puts.push(undefined);
        continue;
      }
      if (e.kind === "changed" && e.same) puts.push(rows[e.oldIndex]);
      else {
        while (fresh.placed[j]!.at !== e.newIndex) j++;
        puts.push(some[j]);
      }
    }
    const { removed, moved } = applyEdits(rows, edits, puts, fresh.moves);
    const events: LiveEvent<T>[] = [];
    let gone = 0;
    for (let i = 0; i < edits.length; i++) {
      const e = edits[i]!;
      const row = puts[i];
      // The row's identity, where the result has one: the key option's value, else the key columns' values; as #hand's keyOf spread it.
      if (e.kind === "removed") {
        const old = removed[gone++];
        const k = keyFor(old, key, names);
        events.push((k === NO_KEY ? { kind: "removed", row: old, oldIndex: e.index, txids } : { kind: "removed", row: old, oldIndex: e.index, key: k, txids }) as LiveEvent<T>);
      } else if (e.kind === "added") {
        const k = keyFor(row, key, names);
        events.push((k === NO_KEY ? { kind: "added", row, newIndex: e.index, txids } : { kind: "added", row, newIndex: e.index, key: k, txids }) as LiveEvent<T>);
      } else {
        const previous = removed[gone++];
        const k = keyFor(row, key, names);
        events.push((k === NO_KEY ? { kind: "changed", row, previous, oldIndex: e.from, newIndex: e.index, txids } : { kind: "changed", row, previous, oldIndex: e.from, newIndex: e.index, key: k, txids }) as LiveEvent<T>);
      }
    }
    h.deliver({ events, value: (h.needsValue ? [...rows] : undefined) as T, txids, resynced: false }, { rows: next.sigs.length, text: next.text }, rows, moved);
    if (liveChannel.hasSubscribers) liveChannel.publish({ event: "delivery", query: sub.statement.text, rows: next.rows.length, events: events.length, txids, resynced: false } satisfies LiveTrace);
  }

  /** A group's handles' delivery, each that a handler of another has not closed or ended by now; none where nothing changed. */
  #handAll<T>(sub: Subscription<T>, group: Group, next: State<T>, edits: Edit[] | undefined, fresh: Fresh | undefined, sole: boolean, changed: boolean, columns: number[] | undefined, txids: string[], resynced: boolean): void {
    if (edits ? edits.length === 0 && !resynced : !changed && !resynced) return;
    for (const h of [...group.handles]) {
      if (!group.handles.has(h)) continue;
      try {
        this.#hand(sub, h, next, edits, fresh, sole, changed, columns, txids, resynced);
      } catch (e) {
        this.drop(sub, h, e);
      }
    }
  }

  /**
   * One handle's delivery: its events, with rows decoded for it alone (removed and previous rows
   * are the ones it held), and its rows brought to the new result.
   */
  #hand<T>(
    sub: Subscription<T>,
    h: LiveHandle<T>,
    next: State<T>,
    edits: Edit[] | undefined,
    fresh: Fresh | undefined,
    sole: boolean,
    changed: boolean,
    columns: number[] | undefined,
    named: readonly string[],
    resynced: boolean,
  ): void {
    // The handle's own, as each subscription's were.
    const txids = [...named];
    if (!edits) {
      const value = sole ? (next.value as T) : this.#decode(sub, next);
      const events = changed ? [{ kind: "changed", value, previous: h.current, txids } as LiveEvent<T>] : [];
      // A list from here on: the handle's rows are its own array, which `data` is not.
      h.current = next.list ? [...(value as unknown[])] : value;
      h.deliver({ events, value, txids, resynced }, { rows: next.sigs.length, text: next.text }, undefined);
      if (liveChannel.hasSubscribers) liveChannel.publish({ event: "delivery", query: sub.statement.text, rows: next.rows.length, events: events.length, txids, resynced } satisfies LiveTrace);
      return;
    }
    const whole = fresh ? undefined : sole ? (next.value as unknown[]) : (this.#decode(sub, next) as unknown[]);
    const some = fresh ? (sole && fresh.shared ? fresh.shared : (sub.statement.decode(fresh.rows, next.fields) as unknown[])) : undefined;
    const take = (i: number): unknown => (whole ? whole[i] : some![fresh!.at.get(i)!]);
    // The row's identity, where the result has one: the key option's value, else the key columns' values.
    const key = h.key;
    const names = sub.statement.key;
    const keyOf = key
      ? (row: unknown) => ({ key: key(row as never) })
      : names && columns
        ? (row: unknown) => (row !== null && typeof row === "object" ? { key: Object.fromEntries(names.map((c) => [c, (row as Record<string, unknown>)[c]])) } : {})
        : () => ({});
    const rows = h.current as unknown[];
    const events: LiveEvent<T>[] = [];
    // The rows each edit adds, decoded in the edits' order, and then every edit at once. A row that only moved keeps the object it was, but in a result read again, whose every row is new.
    const added = edits.map((e) => (e.kind === "removed" ? undefined : e.kind === "changed" && e.same && !resynced ? rows[e.oldIndex] : take(e.newIndex)));
    const { removed, moved } = applyEdits(rows, edits, added);
    let gone = 0;
    edits.forEach((e, i) => {
      const row = added[i];
      if (e.kind === "removed") {
        const old = removed[gone++];
        events.push({ kind: "removed", row: old, oldIndex: e.index, ...keyOf(old), txids } as LiveEvent<T>);
      } else if (e.kind === "added") events.push({ kind: "added", row, newIndex: e.index, ...keyOf(row), txids } as LiveEvent<T>);
      else events.push({ kind: "changed", row, previous: removed[gone++], oldIndex: e.from, newIndex: e.index, ...keyOf(row), txids } as LiveEvent<T>);
    });
    // A result read again is taken whole, row by row, since as arguments a large one would overflow the stack.
    if (resynced) {
      rows.length = 0;
      for (const row of whole!) rows.push(row);
    }
    h.deliver({ events, value: (h.needsValue ? [...rows] : undefined) as T, txids, resynced }, { rows: next.sigs.length, text: next.text }, rows, resynced ? undefined : moved);
    if (liveChannel.hasSubscribers) liveChannel.publish({ event: "delivery", query: sub.statement.text, rows: next.rows.length, events: events.length, txids, resynced } satisfies LiveTrace);
  }

  async end(): Promise<void> {
    for (const sub of this.#subs.values()) {
      sub.closed = true;
      sub.status = "closed";
      this.#clearTick(sub);
      for (const h of sub.handles()) h.fail(new LiveError("The client ended"), true);
    }
    this.#subs.clear();
    this.#shared.clear();
    this.#ended = true;
    clearTimeout(this.#idle);
    this.#request?.abort();
    await this.#opening?.end({ timeout: 0 });
    await this.#starting?.catch(() => {});
    await this.#server?.stop();
    await this.#main?.manager.end();
    await this.#main?.link.end();
    await this.#routed?.end();
  }
}

/** Postgres's refusal, on a standby, of a query that reads an unlogged table: a standby has none of its rows. */
function unloggedInRecovery(e: unknown): boolean {
  return /cannot access temporary or unlogged relations during recovery/.test((e as { message?: unknown } | undefined)?.message as string ?? "");
}

// ---------------------------------------------------------------------------------------------

/** A subscription's result, as this client rebuilt it from the worker's bodies. */
interface Held {
  rows: (string | null)[][];
  fields: Field[];
  /** The number of the last body applied, where the worker writes one. */
  n: number | undefined;
  /** The XOR of the rows' hashes, kept as they change. */
  digest: Digest;
}

/**
 * Faults for the tests to inject: `body` sees each body for a subscription before
 * it is applied, and may return it altered, or null to lose it. Never set outside the tests.
 */
export const faults: {
  /** A server whose worker does not throttle, as one before kyber.throttle: no live query sends the setting, and this client throttles them. */
  unthrottled?: boolean | undefined;
  /** After a wait admits a retry, before it starts the next attempt. */
  retry?: ((cause: unknown, timeout?: number) => void) | undefined;
  status?: ((txid: string) => void) | undefined;
  progress?: ((newest: bigint, mask: bigint) => void) | undefined;
  body?: ((sub: number, body: Record<string, unknown>) => Record<string, unknown> | null) | undefined;
  /** Called each time this client asks a primary to log what a standby's new slot waits for. */
  nudged?: (() => void) | undefined;
  /** Awaited before the listener's each kyber.next: a client that stops reading. */
  listen?: (() => Promise<void>) | undefined;
  /** Awaited with the listener's connection just before each kyber.next it sends with none in flight: a test's statement on the listener's own session. */
  listener?: ((conn: PgClient) => Promise<void>) | undefined;
  /** In place of READER_MAX_BYTES. */
  readerMaxBytes?: number | undefined;
  /** In place of PROOF_WAIT_MS. */
  proofWaitMs?: number | undefined;
  /** Called with the channel of each subscription this client makes. */
  channel?: ((channel: string) => void) | undefined;
} = {};

// The extension may be missing altogether (even parsing a call then fails), or the server may
// use core hooks instead of logical WAL. Only those cases need another trip to diagnose.
async function check(conn: PgClient): Promise<void> {
  const there = (text: string): Promise<Result> => execute(conn, text, []);
  const row = (await there("select current_setting('wal_level'), current_setting('server_version_num')::int from pg_extension where extname = 'kyber'")).rows[0];
  if (!row) throw new LiveError(NOT_INSTALLED);
  const [walLevel, version] = row;
  // From Postgres 19 the worker's slot can switch on logical WAL at replica.
  if (walLevel === "logical" || (walLevel === "replica" && Number(version) >= 190000)) return;
  try {
    // The commit ring reads no WAL, unless kyber.core_mode = logical or this is a standby.
    const [raw, mode, standby] = (await there("select kyber.core_info(), current_setting('kyber.core_mode', true), pg_is_in_recovery()")).rows[0] ?? [];
    if (raw && JSON.parse(raw).core_hooks && mode?.toLowerCase() !== "logical" && standby !== "t") return;
  } catch {
    // A version without core hooks needs logical WAL.
  }
  throw new LiveError(`Live queries need wal_level = logical, and this server has wal_level = ${walLevel}: set it, and restart.`);
}

const SUBSCRIBE = "select id::text, epoch::text, lease::text from kyber.subscribe($1, $2, $3::text[], $4::text[], quote_ident($5)::regrole)";
// On a standby: where the primary was, set before kyber.subscribe reads it.
const SUBSCRIBE_AFTER = `with ready as materialized (select pg_catalog.set_config('kyber.subscribe_after', $6, true) as after)
  select id::text, epoch::text, lease::text from ready, lateral kyber.subscribe($1, $2, $3::text[], $4::text[], quote_ident($5)::regrole)`;
// The argument depends on the check, so even a function named kyber.subscribe in a database
// without the extension cannot run. At replica, Postgres 19 turns logical WAL on for the slot.
function checkedSubscribe(epoch: string, after = false): string {
  return `with ready as materialized (
    select $1::bigint as channel${after ? ", pg_catalog.set_config('kyber.subscribe_after', $6, true) as after" : ""} from pg_catalog.pg_extension where extname = 'kyber'
      and (current_setting('wal_level') = 'logical' or
           (current_setting('wal_level') = 'replica' and current_setting('server_version_num')::int >= 190000))
  )
  select id::text, ${epoch}, lease::text from ready,
    lateral kyber.subscribe(ready.channel, $2, $3::text[], $4::text[], quote_ident($5)::regrole)`;
}

const CHECKED = checkedSubscribe("epoch::text");
const CHECKED_AFTER = checkedSubscribe("epoch::text", true);
// Only on the routed listener's private session. The two statements have separate Syncs in one
// flight: the worker takes the request at commit, and the read needs that exact worker's epoch.
// Without the setting (a refusal, or a new session), do not call next. The normal read follows.
const PIPELINED = checkedSubscribe("pg_catalog.set_config('kybersql.first_epoch', epoch::text, false)");
const PIPELINED_AFTER = checkedSubscribe("pg_catalog.set_config('kybersql.first_epoch', epoch::text, false)", true);
const FIRST_READ = `with ready as materialized (
  select nullif(current_setting('kybersql.first_epoch', true), '')::bigint as epoch
  from pg_catalog.pg_extension where extname = 'kyber'
)
select seq::text, sub::text, body from ready,
  lateral kyber.next($1, 0, 5000, ready.epoch) where ready.epoch is not null`;

function newChannel(): string {
  return (BigInt.asUintN(63, BigInt(`0x${randomBytes(8).toString("hex")}`)) || 1n).toString();
}

function subscription(sub: Subscription<any>, channel: string) {
  const role = sub.role;
  return { channel, query: sub.statement.text, params: encode([...sub.statement.params]), role: role === undefined || role === "none" ? null : role };
}

// A quiet primary must log its running transactions for the standby's new slot. Start
// checking even before the first HTTP batch: the slot can be what holds that batch up.
async function nudgePrimary(link: Link, nudge: () => Promise<unknown>, done: () => boolean): Promise<void> {
  const deadline = Date.now() + NUDGE_MS;
  while (!done() && Date.now() < deadline) {
    await new Promise((r) => setTimeout(r, NUDGE_EVERY_MS).unref());
    if (done()) break;
    const waiting = await execute(link.sql, "select kyber.server()", [], true).then(
      (r) => (JSON.parse(r.rows[0]![0] ?? "{}") as { waiting?: unknown }).waiting !== undefined,
      () => false,
    );
    if (!waiting || done()) continue;
    faults.nudged?.();
    await nudge().catch(() => {});
  }
}

function listener(link: Link): PgClient {
  return link.open({ application_name: "kybersql live" });
}

/**
 * Live queries, rerun inside the server by kyber's worker: each is one kyber.subscribe(), and one
 * connection of its own waits in kyber.next() for every result's edits, which are applied to the
 * rows the client holds.
 */
class Server {
  readonly #publish: (install: () => void) => void;
  #partial: [string, string, Record<string, unknown>][] = [];
  readonly #link: Link;
  readonly #fail: (sub: Subscription<any>, e: unknown) => void;
  /** Hands a subscription its result, with the worker's edits as `script` reads them where it came as edits to the last, and `fast` where #take took them. */
  readonly #deliver: (sub: Subscription<any>, run: Run, txids: string[], resynced: boolean, read: Script | undefined, fast?: boolean) => void;
  readonly #wake: () => void;
  /** This client's channel: a random 63-bit number its results are written under. */
  readonly channel: string;
  #stream: Stream | undefined;
  #epoch = "0";
  #after = "0";
  #serial = 0n;
  #newest = 0n;
  #mask = 0n;
  #except = new Set<string>();
  /** Awaits in progress, and proofs that arrived since the last with none: a listener woken by every proof costs every commit a round trip. */
  #awaiting = 0;
  #idleProofs = WARM_PROOFS;
  /** Whether an await's nudge has returned the listener's read, and whether the read whose reply it applies is the one sent after: that read's proof is the await's, even once its own trip has answered it. */
  #nudged = false;
  #readNudged = false;
  #lastAwait = -Infinity;
  /** Whether the listener's last read sent returns for a proof. */
  #woken = false;
  /**
   * Whether an await has waited on this client: only an await reads proofs, so the listener asks for them, once the
   * worker has shown it sends them, only from the first. Until then each read brings its bodies alone, but for one that
   * places a subscription (#unplaced).
   */
  #awaited = false;
  /** Whether the read whose reply the listener applies, or its last, asked for proofs. */
  #asked = false;
  /**
   * Subscriptions whose first result came while the listener asked for no proofs: the serial held may be older than the
   * worker's when it took them, and a proof the worker published before then does not know them. The listener asks,
   * woken, until a reply brings a proof, which is where each starts counting.
   */
  readonly #unplaced = new Set<Subscription<any>>();
  /**
   * The listener's reads in flight, in the order they were sent, each with whether it asked for proofs and returns for
   * one, whether it is the read after an await's nudge (#nudged), the subscriptions its proof places (#unplaced) and the
   * serial held when it was sent, the worker it read from, when it was sent and what it acknowledges.
   */
  #reads: { reply: Promise<Result>; asked: boolean; woken: boolean; nudged: boolean; placing: Subscription<any>[]; serial: bigint; epoch: string; sent: number; after: string }[] = [];
  /** What the listener's last read to return acknowledged. */
  #readAfter = "0";
  /** Whether the listener's connection may read ahead (kyber.read_ahead), once asked after a read reached its library. */
  #ahead: Promise<void> | undefined;
  #aheadOn = false;
  /**
   * The listener connection's round trip in milliseconds: the shortest any statement on it took, from that question to each
   * read, none of which can take less. A moment the client spends elsewhere lengthens a sample, never shortens it.
   */
  #rtt = Infinity;
  /** The publications the listener has brought of late, each weighed by how recently (RATE_TRIPS), and when last counted. */
  #published = 0;
  #publishedAt = 0;
  /** The connection the reads in flight, and what was asked and timed on it, belong to. */
  #readsOn: PgClient | undefined;
  /** Whether the listener's last reply brought results. */
  #broughtLast = false;
  /** Whether this worker has sent a proof, and so takes a nudge (awaitCommit). */
  #proving = false;
  readonly #admitted = new WeakMap<Subscription<any>, bigint>();
  #byId = new Map<string, Subscription<any>>();
  #ids = new Map<Subscription<any>, string>();
  /** Each subscription's result as rebuilt from the bodies, the number of the last body, and its rows' digest. */
  #rows = new Map<Subscription<any>, Held>();
  #listening: Promise<void> | undefined;
  #conn: PgClient | undefined;
  readonly #reported: Record<string, string>;
  #checked = false;
  /** Whether its worker throttles live queries (kyber.throttle): undefined until a throttled one asks. Where it does not, this client throttles them. */
  throttles: boolean | undefined;
  #first = true;
  readonly #routed: boolean;
  #stopped = false;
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
  /** The newest lease of its channel this client has heard of, from a subscription made under it or a notice that the one before was lost: what it holds is under this one. */
  #told = 0;
  /** Whether the listener's last read reached the server: until one does again, nothing says a result is current. */
  reading = true;
  /** What the listener's last read failed with, until one succeeds: the reason a wait that runs out meanwhile names. */
  failed: unknown;

  constructor(
    link: Link,
    conn: PgClient,
    routed: boolean,
    channel: string,
    stream: Stream | undefined,
    fail: (sub: Subscription<any>, e: unknown) => void,
    deliver: (sub: Subscription<any>, run: Run, txids: string[], resynced: boolean, read: Script | undefined, fast?: boolean) => void,
    publish: (install: () => void) => void,
    wake: () => void,
    nudge?: () => Promise<unknown>,
  ) {
    this.#link = link;
    this.#conn = conn;
    this.channel = channel;
    this.#stream = stream;
    this.#reported = stream ? { TimeZone: stream.first.TimeZone, DateStyle: stream.first.DateStyle } : conn.parameters;
    this.#routed = routed;
    this.#nudge = nudge;
    this.#fail = fail;
    this.#deliver = deliver;
    this.#publish = publish;
    this.#wake = wake;
  }

  /** Whether its live queries may run on a standby: unless its listener's server says it is none, as Postgres does from 14 (`in_hot_standby`). */
  get standby(): boolean {
    return this.#reported.in_hot_standby !== "off";
  }

  /**
   * Waits in kyber.next, on a connection of the pool's, until the worker passes `target` or `ms`
   * pass, applying the results it returns. The listener may read the same rows; each is applied once.
   * Returns whether it passed.
   */
  async wait(target: bigint | undefined, ms: number, sub?: Subscription<any>, nudge = false): Promise<boolean> {
    const deadline = Date.now() + ms;
    const h = await this.#link.sql.reserve();
    try {
      const epoch = this.#epoch;
      const id = sub && this.#ids.get(sub);
      const stream = this.#stream;
      // Named, the subscription is answered for alone: a query of this client's that the worker put off holds back only its own.
      const statement = target === undefined
        ? "select seq::text, sub::text, body, goal::text from (select kyber.position() as goal) g, lateral kyber.next($1, $2, $3, $4, goal, $5::int8)"
        : "select seq::text, sub::text, body from kyber.next($1, $2, $3, $4, $5::pg_lsn, $6::int8)";
      // Each wait on a connection of the pool's runs one of the two: prepared once there.
      const r = await execute(h, statement, [
        this.channel,
        this.#after,
        String(Math.max(1, Math.round(ms))),
        epoch,
        ...(target === undefined ? [] : [formatLsn(target)]),
        this.#named(sub, nudge),
      ], false, true);
      const rows = r.rows as [string, string, string][];
      await this.#apply(rows, h, epoch);
      const last = rows[rows.length - 1];
      if (last === undefined || last[1] !== "-1") return false;
      // A position of a worker this client has since left says nothing of the next one's results, and its lease may be another server's, whose numbers start over.
      if (epoch !== this.#epoch) return false;
      const { processed, told } = JSON.parse(last[2]) as { processed: string; told: number };
      // Another of this client's reads was told its subscriptions were dropped, and that reply has not come, or was lost: the position says nothing of a result this client no longer has.
      if (this.#expired(told)) return false;
      if (parseLsn(processed) < (target ?? parseLsn(r.rows.at(-1)![3]!))) return false;
      if (stream && stream.first.subscription[0] === id && !(await stream.confirm(deadline - Date.now()))) return false;
      return epoch === this.#epoch && (!sub || this.#ids.get(sub) === id);
    } catch (e) {
      // #persist owns the deadline and the reason for a failed attempt, including a lost reserve.
      throw await lockedOut(e, (t) => execute(h, t, []));
    } finally {
      h.release();
    }
  }

  /** A subscription named to kyber.next with a position: negative to a worker that sends proofs, when an await also wants the listener to return and read again woken for them. */
  #named(sub: Subscription<any> | undefined, nudge: boolean): string | null {
    const id = sub && this.#ids.get(sub);
    if (id === undefined) return null;
    if (!(nudge && this.#proving && !this.#readWoken)) return id;
    this.#nudged = true;
    return `-${id}`;
  }

  /**
   * One trip for an await no proof answered: the transaction's status, then, once it has committed, a
   * position taken after it and kyber.next waiting for the worker to pass it, for this subscription.
   * The position is taken only after the status says committed, so it is past the commit record.
   */
  async awaitCommit(txid: string, ms: number, sub: Subscription<any>): Promise<{ status: string | null; reached: boolean }> {
    const h = await this.#link.sql.reserve();
    try {
      const epoch = this.#epoch;
      const r = await execute(h, `select s.status, n.seq::text, n.sub::text, n.body, s.goal::text
        from (select status, case when status = 'committed' then kyber.position() end as goal
              from (select pg_xact_status($1::xid8) as status offset 0) x) s
        left join lateral kyber.next($2, $3, case when s.status = 'committed' then $4::int else 0 end, $5, s.goal, $6::int8) n on true`, [
        txid,
        this.channel,
        this.#after,
        String(Math.max(1, Math.round(ms))),
        epoch,
        this.#named(sub, true),
      ], false, true);
      const status = (r.rows[0]?.[0] ?? null) as string | null;
      const rows = (r.rows as (string | null)[][]).filter((row) => row[1] !== null).map((row) => [row[1], row[2], row[3]] as [string, string, string]);
      await this.#apply(rows, h, epoch);
      if (status !== "committed") return { status, reached: false };
      const last = rows[rows.length - 1];
      if (last === undefined || last[1] !== "-1" || epoch !== this.#epoch) return { status, reached: false };
      const { processed, told } = JSON.parse(last[2]) as { processed: string; told: number };
      if (this.#expired(told)) return { status, reached: false };
      return { status, reached: parseLsn(processed) >= parseLsn(r.rows[0]![4] as string) };
    } catch (e) {
      throw await lockedOut(e, (t) => execute(h, t, []));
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
  #apply(rows: [string, string, string][], h: PgHandle, epoch: string): Promise<void> {
    // Which path a page takes is read as it is taken.
    const next = this.#applying.then(() => (delivery.fast ? this.#applyPage(rows, h, epoch) : this.#applyBefore(rows, h, epoch)));
    this.#applying = next.catch(() => {});
    return next;
  }

  /** The general path, as #apply took every page before `#applyPage`, which takes each step with less work: test/delivery-paths.test.ts holds the two against each other. */
  async #applyBefore(rows: [string, string, string][], h: PgHandle, epoch: string): Promise<void> {
    if (epoch !== this.#epoch) return;
    // What an earlier read already brought (each read returns bodies in order, from the last it acknowledged) is left out.
    const fresh = rows.filter(([seq, id]) => id === "0" || id === "-1" || BigInt(seq) > BigInt(this.#after));
    const bodies: [string, string, Record<string, unknown>][] = [];
    // Each body this page carried by its number, parsed once, for the aliases that name it.
    const carried = new Map<string, Record<string, unknown>>();
    for (const [seq, id, text] of fresh) {
      const body = JSON.parse(text) as Record<string, unknown>;
      if (id !== "-2") {
        bodies.push([seq, id, body]);
        if (id !== "0" && id !== "-1") carried.set(seq, body);
        continue;
      }
      // Subscriptions whose bodies were another's this publication carried, word for word but their numbers:
      // "<seq> <sub>:<n> <sub>:<n>;<seq> …", each run after the body it names.
      const at = bodies.length;
      for (const run of (body.same as string).split(";")) {
        const [same, ...subs] = run.split(" ");
        for (const each of subs) {
          const [sub, n] = each.split(":") as [string, string];
          bodies.push([seq, sub, { same, n: Number(n), continues: true }]);
        }
      }
      if (bodies.length > at && body.continues !== true) delete bodies[bodies.length - 1]![2].continues;
    }
    // Each gets the body it names, on this page or one before it, under its own number and with its own place in the
    // publication. They share that body's values: nothing changes an edit's rows, and a whole result's rows are copied
    // as #receive takes them, since the held rows are changed in place.
    const named = new Map<string, Record<string, unknown> | undefined>();
    for (const [i, [seq, id, alias]] of bodies.entries()) {
      if (typeof alias.same !== "string") continue;
      let base = named.get(alias.same);
      if (!named.has(alias.same)) {
        const found = carried.get(alias.same) ?? this.#partial.find(([s]) => s === alias.same)?.[2];
        if (found && typeof found.same !== "string") {
          const { continues: _, ...rest } = found;
          base = rest;
        }
        named.set(alias.same, base);
      }
      const continues = alias.continues === true ? { continues: true } : {};
      bodies[i] = [seq, id, base ? { ...base, n: alias.n, ...continues } : { lost: true, ...continues }];
    }
    // The worker can write a subscription's first body before this client reads the reply to the
    // kyber.subscribe that made it. A body for an id not known yet waits for the subscriptions
    // being made, rather than being taken for a dropped one's and lost: within a bound, so that
    // a pool every connection of which waits here can still make them.
    if (this.#making.size > 0 && bodies.some(([, id]) => id !== "0" && id !== "-1" && !this.#byId.has(id))) {
      await Promise.race([Promise.allSettled([...this.#making]), new Promise((r) => setTimeout(r, MAKING_WAIT_MS).unref())]);
    }
    if (bodies.some(([, id]) => id !== "0" && id !== "-1")) {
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
        // The connection went, as close() ends the listener's: nothing of this read is applied, so the caller reads it again.
        if (transient(e)) throw e;
        this.#fail(sub, new LiveError(`The types of the live query's columns could not be read from the catalog: ${(e as Error).message}`, { cause: e, code: sqlState(e) }));
      }
    }
    for (const [seq, id, original] of bodies) {
      // Type loading and a handle's first turn can both yield to a subscription on a
      // replacement worker. Its sequence and publication start over.
      if (epoch !== this.#epoch) return;
      if (id === "-1") {
        this.#prove(original);
        continue;
      }
      if (id === "0") {
        this.#receive(seq, id, original);
        continue;
      }
      // A publication can span several reads. Acknowledge each page, but install nothing
      // until the worker's last body for this channel under that snapshot.
      this.#after = seq;
      this.#partial.push([seq, id, original]);
      if (original.continues === true) continue;
      const publication = this.#partial;
      this.#partial = [];
      // A handle still returning its initialData holds back the whole publication, not just
      // its own handlers. A handler on another handle can read its data too.
      const opening: Promise<void>[] = [];
      for (const [, key] of publication) {
        const sub = this.#byId.get(key);
        if (sub) for (const handle of sub.handles()) if (handle.opening) opening.push(handle.opening);
      }
      if (opening.length) await Promise.all(opening);
      if (epoch !== this.#epoch) return;
      this.#publish(() => {
        for (const [number, key, raw] of publication) {
          const body = faults.body ? faults.body(Number(key), raw) : raw;
          if (body !== null) this.#receive(number, key, body);
        }
      });
    }
    this.#wake();
  }

  /**
   * #applyBefore's page with less work: body numbers compared as text, the aliases and the columns' types looked at
   * only where the page has them, and each subscription's edits taken by #take.
   */
  #applyPage(rows: [string, string, string][], h: PgHandle, epoch: string): Promise<void> | undefined {
    if (epoch !== this.#epoch) return;
    const bodies: [string, string, Record<string, unknown>][] = [];
    // Each body this page carried by its number, for the aliases that name it: made at the page's first alias.
    let carried: Map<string, Record<string, unknown>> | undefined;
    let subs = false;
    let wholes = false;
    for (let i = 0; i < rows.length; i++) {
      const row = rows[i]!;
      const seq = row[0];
      const id = row[1];
      const text = row[2];
      // What an earlier read already brought (each read returns bodies in order, from the last it acknowledged) is left out.
      if (id !== "0" && id !== "-1" && !later(seq, this.#after)) continue;
      // A proof is read in its turn, after the publications before it are installed: nothing before it needs it.
      if (id === "-1") {
        bodies.push([seq, id, { [unread]: text } as Unread as unknown as Record<string, unknown>]);
        continue;
      }
      const body = JSON.parse(text) as Record<string, unknown>;
      if (id !== "-2") {
        bodies.push([seq, id, body]);
        if (id !== "0" && id !== "-1") {
          subs = true;
          if (Array.isArray(body.cols)) wholes = true;
          carried?.set(seq, body);
        }
        continue;
      }
      if (!carried) {
        carried = new Map();
        for (const [s, b, parsed] of bodies) if (b !== "0" && b !== "-1") carried.set(s, parsed);
      }
      const at = bodies.length;
      for (const run of (body.same as string).split(";")) {
        const [same, ...named] = run.split(" ");
        for (const each of named) {
          const [sub, n] = each.split(":") as [string, string];
          bodies.push([seq, sub, { same, n: Number(n), continues: true }]);
          subs = true;
        }
      }
      if (bodies.length > at && body.continues !== true) delete bodies[bodies.length - 1]![2].continues;
    }
    // As #applyBefore gives each alias the body it names; an alias can name a whole result.
    if (carried) {
      this.#resolve(bodies, carried);
      wholes = true;
    }
    // Most pages wait for nothing: they are taken now, with no promise made for them.
    if (wholes || (this.#making.size > 0 && bodies.some(([, id]) => id !== "0" && id !== "-1" && !this.#byId.has(id)))) return this.#applyWaiting(bodies, subs, wholes, h, epoch);
    if (subs) {
      this.#heard = true;
      this.#makingUntil = undefined;
    }
    return this.#install(bodies, 0, epoch);
  }

  /** The rest of a page that waits first, as #applyBefore does: for the subscriptions being made, and for its whole results' columns' types. */
  async #applyWaiting(bodies: [string, string, Record<string, unknown>][], subs: boolean, wholes: boolean, h: PgHandle, epoch: string): Promise<void> {
    if (this.#making.size > 0 && bodies.some(([, id]) => id !== "0" && id !== "-1" && !this.#byId.has(id))) {
      await Promise.race([Promise.allSettled([...this.#making]), new Promise((r) => setTimeout(r, MAKING_WAIT_MS).unref())]);
    }
    if (subs) {
      this.#heard = true;
      this.#makingUntil = undefined;
    }
    if (wholes)
      for (const [, id, body] of bodies) {
        const sub = this.#byId.get(id);
        if (!sub || !Array.isArray(body.cols)) continue;
        const fields = (body.cols as [string, number][]).map(([name, type]) => ({ name, type, table: 0, column: 0 }));
        try {
          await sub.statement.learn?.(fields, h, false);
        } catch (e) {
          // The connection went, as close() ends the listener's: nothing of this read is applied, so the caller reads it again.
          if (transient(e)) throw e;
          this.#fail(sub, new LiveError(`The types of the live query's columns could not be read from the catalog: ${(e as Error).message}`, { cause: e, code: sqlState(e) }));
        }
      }
    return this.#install(bodies, 0, epoch);
  }

  /**
   * A page's bodies from `from` on, in order, each publication installed once its last body is in, as #applyBefore
   * installs them: a promise only where one waits for a handle still returning its first result.
   */
  #install(bodies: [string, string, Record<string, unknown>][], from: number, epoch: string): Promise<void> | undefined {
    for (let i = from; i < bodies.length; i++) {
      const entry = bodies[i]!;
      const seq = entry[0];
      const id = entry[1];
      const original = entry[2];
      if (epoch !== this.#epoch) return;
      if (id === "-1") {
        this.#prove(JSON.parse((original as unknown as Unread)[unread]) as Record<string, unknown>);
        continue;
      }
      if (id === "0") {
        this.#receive(seq, id, original);
        continue;
      }
      this.#after = seq;
      this.#partial.push([seq, id, original]);
      if (original.continues === true) continue;
      const publication = this.#partial;
      this.#partial = [];
      // A handle still returning its initialData holds back the whole publication: looked for only while one is.
      if (openingHandles > 0) {
        const waits: Promise<void>[] = [];
        for (const [, key] of publication) {
          const sub = this.#byId.get(key);
          if (sub) for (const handle of sub.handles()) if (handle.opening) waits.push(handle.opening);
        }
        if (waits.length)
          return Promise.all(waits).then(() => {
            if (epoch !== this.#epoch) return;
            this.#publish(() => this.#takeAll(publication));
            return this.#install(bodies, i + 1, epoch);
          });
      }
      this.#publish(() => this.#takeAll(publication));
    }
    this.#wake();
    return undefined;
  }

  /** A publication's bodies, each to #take, as the test's faults leave them. */
  #takeAll(publication: [string, string, Record<string, unknown>][]): void {
    for (let p = 0; p < publication.length; p++) {
      const entry = publication[p]!;
      const raw = entry[2];
      const body = faults.body ? faults.body(Number(entry[1]), raw) : raw;
      if (body !== null) this.#take(entry[0], entry[1], body);
    }
  }

  /** Gives each alias among `bodies` the body it names, as #applyBefore does: on this page (`carried`) or one before it. */
  #resolve(bodies: [string, string, Record<string, unknown>][], carried: Map<string, Record<string, unknown>>): void {
    const named = new Map<string, Record<string, unknown> | undefined>();
    for (let i = 0; i < bodies.length; i++) {
      const [seq, id, alias] = bodies[i]!;
      if (typeof alias.same !== "string") continue;
      let base = named.get(alias.same);
      if (!named.has(alias.same)) {
        const found = carried.get(alias.same) ?? this.#partial.find(([s]) => s === alias.same)?.[2];
        if (found && typeof found.same !== "string") {
          const { continues: _, ...rest } = found;
          base = rest;
        }
        named.set(alias.same, base);
      }
      const continues = alias.continues === true ? { continues: true } : {};
      bodies[i] = [seq, id, base ? { ...base, n: alias.n, ...continues } : { lost: true, ...continues }];
    }
  }

  /** A proof of the worker's, taken where it is newer than the last and of this worker and lease. */
  #prove(proof: Record<string, unknown>): void {
    if (proof.epoch === this.#epoch && typeof proof.serial === "string" && !this.#expired(proof.told as number) && proof.told === this.#told && BigInt(proof.serial) > this.#serial) {
      this.#serial = BigInt(proof.serial);
      this.#newest = BigInt(proof.newest as string);
      this.#mask = BigInt(proof.mask as string);
      this.#except = new Set(proof.except as string[]);
      this.#proving = true;
      if (this.#awaiting === 0 && !this.#readNudged && this.#idleProofs < WARM_PROOFS) this.#idleProofs++;
      faults.progress?.(this.#newest, this.#mask);
    }
  }

  /** An await begins: from the listener's next read, until a few proofs have come with none, a proof is a reason to return. */
  awaiting(): () => void {
    this.used();
    this.#awaited = true;
    this.#awaiting++;
    let done = false;
    return () => {
      if (!done) this.#awaiting--;
      done = true;
    };
  }

  /** An await a proof answered, or one beginning: the next few proofs are worth a wake. */
  used(): void {
    this.#idleProofs = 0;
    this.#lastAwait = Date.now();
  }

  /** Whether a proof newer than this transaction has arrived. */
  passed(txid: string): boolean {
    return /^[1-9]\d{0,19}$/.test(txid) && this.#newest > BigInt(txid);
  }

  /** Whether the listener's read in flight returns for the next proof. */
  get woken(): boolean {
    return this.reading && this.#readWoken;
  }

  /** Whether the read the server runs next for the listener returns for a proof: the oldest in flight, else the last sent. */
  get #readWoken(): boolean {
    return this.#reads[0]?.woken ?? this.#woken;
  }

  /** The proofs so far, for an await deciding whether to wait for the next. */
  get serial(): bigint {
    return this.#serial;
  }

  /**
   * What the proofs say of a transaction for a subscription: `"shown"`, `"behind"` when no proof can
   * name it any more (a proof skipped it, or the subscription is put off), else `"wait"`: newer
   * than every proof, or one may yet name it.
   */
  standing(sub: Subscription<any>, txid: string): "shown" | "behind" | "wait" {
    if (this.proved(sub, txid)) return "shown";
    const id = this.#ids.get(sub);
    if (id !== undefined && this.#except.has(id)) return "behind";
    if (!/^[1-9]\d{0,19}$/.test(txid)) return "behind";
    return this.#newest - BigInt(txid) >= BigInt(PROOF_BITS) ? "behind" : "wait";
  }

  /** Whether proofs can answer an await of this subscription: a first result read with no proof waits for the next. */
  placed(sub: Subscription<any>): boolean {
    return !this.#unplaced.has(sub);
  }

  proved(sub: Subscription<any>, txid: string): boolean {
    const id = this.#ids.get(sub);
    if (!this.reading || !id || this.#except.has(id) || sub.resync || !sub.started || (this.#admitted.get(sub) ?? this.#serial) >= this.#serial || !/^[1-9]\d{0,19}$/.test(txid)) return false;
    const bit = this.#newest - BigInt(txid);
    return bit >= 0n && bit < BigInt(PROOF_BITS) && (this.#mask & (1n << bit)) !== 0n;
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
   * client does, on its connection to the primary, while the standby says its worker waits for its
   * slot, and until the worker first answers.
   */
  async #nudgePrimary(): Promise<void> {
    if (!this.#nudge || this.#nudging) return;
    this.#nudging = true;
    await nudgePrimary(this.#link, this.#nudge, () => this.#heard || this.#stopped);
    this.#nudging = false;
  }

  async #subscribe(sub: Subscription<any>): Promise<void> {
    this.#stopped = false;
    faults.channel?.(this.channel);
    void this.#nudgePrimary();
    try {
      // The worker runs under a session's settings: this client's, and its zone and DateStyle, as the server reports them, so that their text is what a query here returns; an identity's, from db.as(), over them.
      // DateStyle whole, its order with it: a connection's own `ISO` keeps the order the server's file gives, since a startup parameter outranks the role's and the database's, where the worker applies those first and then `ISO` keeps theirs, reading '01/02/2026' as another day.
      const reported = this.#reported;
      const settings = Object.entries({ TimeZone: reported.TimeZone ?? "UTC", ...this.#link.session?.(), ...(reported.DateStyle ? { DateStyle: reported.DateStyle } : {}), ...sub.settings }).flat();
      // The role by its exact name, as set_config('role', …) takes it for a query: left to regrole's own reading, Admin is the role admin, 16384 the role of that number and "-" no role at all. And `none` is no role, the client's own, as SET ROLE reads it.
      const args = subscription(sub, this.channel);
      // From here a handle joining it is not in its first run's reach for certain, and catches up.
      sub.sent = true;
      // Until the first read, the listener is free. Once it waits in kyber.next, nothing else queues behind it.
      const first = this.#first && !!this.#conn;
      this.#first = false;
      const h = first && this.#conn ? this.#conn : this.#link.sql;
      const after = sub.after !== undefined;
      const params = [args.channel, args.query, args.params, encode(settings), args.role, ...(after ? [sub.after!] : [])];
      const stream = first ? this.#stream : undefined;
      const pipeline = first && this.#routed && !faults.listen && !stream;
      const statement = pipeline ? (after ? PIPELINED_AFTER : PIPELINED) : this.#checked ? (after ? SUBSCRIBE_AFTER : SUBSCRIBE) : after ? CHECKED_AFTER : CHECKED;
      const making = stream ? Promise.resolve({ rows: [stream.first.subscription] }) : execute(h, statement, params);
      const read = pipeline ? execute(h, FIRST_READ, [this.channel]) : undefined;
      read?.catch(() => {});
      let r: Pick<Result, "rows">;
      try {
        r = await making;
      } catch (e) {
        if (!this.#checked && !transient(e)) await check(h);
        throw e;
      }
      if (!r.rows.length) {
        await check(h);
        r = await execute(h, after ? SUBSCRIBE_AFTER : SUBSCRIBE, params);
      }
      this.#checked = true;
      const [id, epoch, lease] = r.rows[0] as [string, string, string];
      // Made with a worker that another has since replaced: made again with the new one.
      if (this.#epoch !== "0" && BigInt(epoch) < BigInt(this.#epoch)) {
        sub.resync = true;
        return this.subscribe(sub);
      }
      this.#adopt(epoch);
      // Made under a lease its channel has since lost, as a later reply or a notice said before this reply was read: dropped for certain, since the worker may have taken it under the new one, and made again.
      if (Number(lease) < this.#told) {
        await execute(this.#link.sql, "select kyber.unsubscribe($1)", [id]).catch(() => {});
        if (sub.closed) return;
        sub.resync = true;
        return this.subscribe(sub);
      }
      // Under a newer lease than the subscriptions this client holds: its channel lost theirs, and with nothing read since, nothing had said so. A channel that lost its place in a full table and came back by this call has no other way to learn it.
      this.#expired(Number(lease));
      // Asked before this reply, a client that had heard the last worker did not look: this may be a new one, making a slot.
      void this.#nudgePrimary();
      this.#byId.set(id, sub);
      this.#ids.set(sub, id);
      if (faults.unthrottled) this.throttles = false;
      else if (sub.throttle > 0 && this.throttles === undefined) {
        this.throttles = true;
        void execute(this.#link.sql, THROTTLES, [], true).then(
          (r) => (this.throttles = r.rows[0]?.[0] === "t"),
          () => (this.throttles = undefined),
        );
      }
      // Closed while it was being made: nothing else would end it.
      if (sub.closed) return this.unsubscribe(sub);
      this.#listening ??= this.#listen(read, stream ? sub : undefined);
    } catch (e) {
      // The server restarted, or on a standby recovery cancelled the statement, and it can simply be made again: a live query it has served goes on waiting, as its listener does; a new one on a standby waits a while for it.
      // No room for its request yet is the same: a worker reads those waiting with each pass.
      const noRoom = (e as { code?: string }).code === "53200";
      if ((transient(e) || noRoom) && !sub.closed && ((sub.resync && !noRoom) || ((this.#nudge || noRoom) && Date.now() < (this.#makingUntil ??= Date.now() + NUDGE_MS)))) {
        await new Promise((r) => setTimeout(r, 200).unref());
        return this.#subscribe(sub);
      }
      this.#fail(sub, await lockedOut(e, (t) => execute(this.#link.sql, t, [], true)));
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
    // Another worker may be another version's: the next throttled live query made asks again.
    this.throttles = undefined;
    this.#told = 0;
    this.#heard = false;
    this.#after = "0";
    this.#readAfter = "0";
    this.#serial = this.#newest = this.#mask = 0n;
    this.#except.clear();
    this.#proving = false;
    this.#partial = [];
    this.#byId.clear();
    this.#ids.clear();
    for (const sub of again) {
      sub.resync = true;
      void this.subscribe(sub);
    }
  }

  /** Whether this names a lease of its channel newer than any this client had heard of: the subscriptions it holds were of a lease now lost, and it makes them again, once for each. */
  #expired(told: number): boolean {
    if (told <= this.#told) return false;
    this.#told = told;
    this.#renew();
    return true;
  }

  /**
   * This client's channel had lost its lease: it was silent for longer than a lease lasts (a
   * process paused, a starved event loop), fell behind by more than a channel may hold, or lost
   * its place in a full table, and the worker drops every subscription on it. Each is dropped for
   * certain, in case the worker had not yet, then made again, its result read anew. A subscription
   * being made is not among them: its reply names the lease it joined, which says whether it is one
   * of the lost.
   */
  #renew(): void {
    this.#partial = [];
    const held = [...this.#ids];
    this.#byId.clear();
    this.#ids.clear();
    for (const [sub, id] of held) {
      // At once, for a sync() that reads this as it returns.
      sub.resync = true;
      void execute(this.#link.sql, "select kyber.unsubscribe($1)", [id])
        .catch(() => {})
        .then(() => this.subscribe(sub));
    }
  }

  async unsubscribe(sub: Subscription<any>): Promise<void> {
    // Whatever else has gone: a live query that failed left the other two already, and this holds its rows and, through its key, its handle.
    this.#rows.delete(sub);
    const id = this.#ids.get(sub);
    if (id === undefined) return;
    this.#ids.delete(sub);
    this.#byId.delete(id);
    if (this.#stream?.first.subscription[0] === id) {
      this.#stream.close();
      return;
    }
    await execute(this.#link.sql, "select kyber.unsubscribe($1)", [id]).catch(() => {});
  }

  async #listen(first?: Promise<Result>, owner?: Subscription<any>): Promise<void> {
    const stream = this.#stream;
    if (stream && owner) {
      const [id, epoch] = stream.first.subscription;
      try {
        let batch = stream.first.rows;
        stream.first.rows = [];
        while (!this.#stopped && this.#epoch === epoch && this.#ids.get(owner) === id) {
          // A sync may hold the pool's only connection while waiting for this batch.
          // Use the idle listener for type lookups, just as on the wire.
          await this.#apply(batch, this.#conn!, epoch);
          if (this.#stopped || this.#epoch !== epoch || this.#ids.get(owner) !== id) break;
          batch = (await stream.next()).rows;
        }
      } catch {
        // The box drops its subscription when the response ends. Rebuild it on the wire;
        // other subscriptions on this channel resume from the last applied sequence.
      } finally {
        stream.close();
        this.#stream = undefined;
      }
      if (!this.#stopped && this.#ids.get(owner) === id) {
        this.reading = false;
        owner.resync = true;
        this.#ids.delete(owner);
        this.#byId.delete(id);
        void this.subscribe(owner);
      }
    }
    // Whether the last reply asks for reads sent ahead: they go out at the top of the next turn, as every read does.
    let more = false;
    while (!this.#stopped) {
      try {
        await faults.listen?.();
        if (this.#stopped) break;
        // A client of one connection, which postgres.js opens again after one is lost.
        const conn = (this.#conn ??= listener(this.#link));
        // A connection made again after a stop: what was sent, asked and counted on the last says nothing of this one.
        if (this.#readsOn !== conn) {
          this.#readsOn = conn;
          this.#forget();
        }
        // The first read after one that failed is a short one: its answer, even an empty one, is what says the server is reached again.
        const pending = first;
        first = undefined;
        if (!pending && this.#reads.length === 0) await faults.listener?.(conn);
        if (pending) this.#reads.push({ reply: pending, asked: false, woken: false, nudged: false, placing: [], serial: this.#serial, epoch: this.#epoch, sent: performance.now(), after: this.#after });
        // Results came, and while more come than one a round trip, a read must already wait at the server for each: reads are
        // sent ahead, each taking up where the one before it left off. A reply that brings none makes those sent after it
        // return at once.
        else if (more && this.#aheadOn) for (const n = this.#window(); this.#reads.length < n; ) this.#send(conn, this.#reads.length > 0);
        else if (this.#reads.length === 0) this.#send(conn, false);
        more = false;
        const { reply, asked, nudged, placing, serial, epoch, sent: readSent, after: readAfter } = this.#reads[0]!;
        const r = await reply;
        this.#reads.shift();
        this.#readAfter = readAfter;
        this.#rtt = Math.min(this.#rtt, performance.now() - readSent);
        this.reading = true;
        this.failed = undefined;
        // The library serving this connection is loaded once a read has run on it: whether it reads ahead is asked once,
        // with no read in flight, so the answer also times the round trip. A library that does not define the setting is
        // not in pg_settings, which leaves out a placeholder the connection set.
        if (!this.#ahead) {
          const sent = performance.now();
          const asked: Promise<void> = execute(conn, "select setting from pg_catalog.pg_settings where name = 'kyber.read_ahead'", []).then(
            (a) => {
              // An answer for a connection since lost says nothing of the next.
              if (this.#ahead !== asked) return;
              this.#aheadOn = a.rows[0]?.[0] === "on";
              this.#rtt = Math.min(this.#rtt, performance.now() - sent);
            },
            // Lost with its connection, which postgres.js opens again: the next is asked.
            (e) => void (this.#ahead === asked && transient(e) && (this.#ahead = undefined)),
          );
          this.#ahead = asked;
        }
        let rows = r.rows as [string, string, string][];
        const brought = rows.some(([, id]) => id !== "0" && id !== "-1");
        // Each publication ends with the one body the worker does not mark as continuing (protocol.md, Publications).
        const now = performance.now();
        this.#published *= Math.exp((this.#publishedAt - now) / this.#span());
        this.#publishedAt = now;
        for (const [, id, body] of rows) if (id !== "0" && id !== "-1" && !body.endsWith(',"continues":true}')) this.#published++;
        // A read sent ahead that did not wait: the read before it brought nothing, or ran on another server connection (a
        // pooler's), which would follow nothing this one read. Behind one that brought results, it must be the second: this
        // connection reads one at a time.
        if (rows.length === 1 && rows[0]![1] === "0" && rows[0]![2] === '{"ahead":false}') {
          if (this.#broughtLast) this.#aheadOn = false;
          rows = [];
        }
        this.#broughtLast = brought;
        this.#asked = asked;
        this.#readNudged = nudged;
        await this.#apply(rows, conn, epoch);
        // A proof this read brought, or one since it was sent, is the worker's latest as of a moment after it took them, so
        // every proof newer than it knows them. A reply with none says nothing: the worker holds one back while it writes its
        // floors.
        if (placing.length && epoch === this.#epoch && this.#serial > serial) {
          for (const sub of placing) if (this.#unplaced.delete(sub)) this.#admitted.set(sub, this.#serial);
        }
        more = brought && epoch === this.#epoch;
      } catch (e) {
        // Each read still in flight fails, or brings what the next read brings again.
        this.#forget();
        more = false;
        if (this.#stopped) break;
        if (!retriable(e)) {
          this.#cannotRead(await lockedOut(e, (t) => execute(this.#link.sql, t, [], true)));
          break;
        }
        // A connection lost or a server restarting, not a read cancelled and asked again at once.
        if (transient(e)) this.reading = false;
        this.failed = e;
        await new Promise((resolve) => setTimeout(resolve, 200));
      }
    }
    this.#listening = undefined;
  }

  /**
   * How many reads the listener keeps in flight: one waiting at the server for each publication a round trip brings at
   * the rate they come of late, and one more, up to READ_AHEAD. While fewer than one a round trip come, as on a local
   * connection, one read at a time delivers each as it comes. A read more than needed waits at the server, and holds up
   * whatever else the connection runs (a type lookup) until a publication or its wait ends it.
   */
  #window(): number {
    const perTrip = (this.#published / this.#span()) * this.#trip();
    return perTrip <= 1 ? 1 : Math.min(READ_AHEAD, 1 + Math.ceil(perTrip));
  }

  #span(): number {
    return Math.max(RATE_TRIPS * this.#trip(), RATE_MIN_MS);
  }

  /** The round trip, or none until a statement has timed it. */
  #trip(): number {
    return Number.isFinite(this.#rtt) ? this.#rtt : 0;
  }

  /** The reads in flight, and what was asked and counted of the connection they ran on, as a read that failed leaves them. */
  #forget(): void {
    this.#reads = [];
    this.#broughtLast = false;
    this.#ahead = undefined;
    this.#aheadOn = false;
    this.#rtt = Infinity;
    this.#published = 0;
  }

  /**
   * Sends one of the listener's reads. Asked for, a proof newer than the last rides on every reply. Only an await reads
   * one, so a client asks until the first, which shows the worker sends them, then while a subscription waits to be
   * placed, and once an await has waited on it (NO_PROOFS until then). Woken for one only while it can answer an await,
   * while one places a subscription, and until the first: the worker seals a subscription's first result before its first
   * proof, so a cold read can miss it and sleep, and an await nudges only a server known to send proofs. A read sent ahead
   * of the last one's reply says so with its wait negated (protocol.md, Reading ahead).
   */
  #send(conn: PgClient, ahead: boolean): void {
    const epoch = this.#epoch;
    for (const sub of this.#unplaced) if (!this.#ids.has(sub)) this.#unplaced.delete(sub);
    const placing = [...this.#unplaced];
    const asks = !this.#proving || this.#awaited || placing.length > 0;
    this.#woken = asks && (!this.#proving || this.#awaiting > 0 || this.#idleProofs < WARM_PROOFS || placing.length > 0);
    const nudged = this.#nudged;
    this.#nudged = false;
    const known = asks ? String(-1n - ((this.#serial << 1n) | (this.#woken ? 1n : 0n))) : NO_PROOFS;
    // Not woken for proofs by a client that awaited lately: it reads again soon, to be woken for the next await's.
    const ms = !this.reading ? 250 : !this.#woken && Date.now() - this.#lastAwait < AWAITED_LATELY_MS ? 100 : 5000;
    // The same statement on a connection of its own, each read: prepared once, it is a Bind and an Execute after the first.
    const reply = execute(conn, "select seq::text, sub::text, body from kyber.next($1, $2, $3, $4, null, $5::int8)", [this.channel, this.#after, String(ahead ? -Math.min(ms, AHEAD_WAIT_MS) : ms), epoch, known], false, true);
    // Read in order by the loop, which may have stopped: a reply never read must not throw unhandled.
    reply.catch(() => {});
    this.#reads.push({ reply, asked: asks, woken: this.#woken, nudged, placing, serial: this.#serial, epoch, sent: performance.now(), after: this.#after });
  }

  /** The listener cannot read, and asking again would not help (its role lost the right, the extension was dropped): every live query it serves would go stale in silence, so each ends, with the reason. */
  #cannotRead(e: unknown): void {
    const error = e instanceof LiveError ? e : new LiveError(`The live query cannot read its results: ${(e as Error).message}`, { cause: e });
    for (const sub of [...this.#ids.keys()]) this.#fail(sub, error);
    void this.stop();
  }

  #receive(seq: string, id: string, body: Record<string, unknown>): void {
    if (BigInt(seq) > BigInt(this.#after)) this.#after = seq;
    if (id === "0") {
      if (body.expired === true) {
        // Of the worker this client reads from: a notice from before another server started names a lease of the last one's, whose numbers start over.
        if (String(body.epoch) === this.#epoch) this.#expired(body.told as number);
        return;
      }
      if (body.waiting) return this.#waiting(body.waiting as LiveWait);
      // The worker could not make its slot, and another would only say the same.
      if (typeof body.failed === "string") {
        const held = [...this.#ids.keys()];
        this.#byId.clear();
        this.#ids.clear();
        for (const sub of held) this.#fail(sub, new LiveError(`kyber's worker could not start: ${body.failed}`));
        return;
      }
      // The worker restarted, or none runs: every query is made again.
      this.#adopt(String(body.epoch ?? "0"));
      return;
    }
    const sub = this.#byId.get(id);
    if (!sub) return;
    // An alias whose body did not reach this client: the query runs again.
    if (body.lost === true) return this.#repair(sub);
    if (body.warning) return this.#warn(sub, body.warning as { message?: unknown });
    if (typeof body.error === "string") {
      this.#ids.delete(sub);
      this.#byId.delete(id);
      this.#fail(sub, new LiveError(body.error, { code: typeof body.code === "string" ? body.code : undefined }));
      return;
    }
    const txids = (body.txids as string[]) ?? [];
    const n = typeof body.n === "number" ? body.n : undefined;
    let held = this.#rows.get(sub);
    let read: Script | undefined;
    let checked = false;
    if (Array.isArray(body.cols)) {
      // A whole result: what came before it no longer matters, whatever its number. Its rows are this subscription's own
      // array, which later edits change in place: another subscription can have been given the same body.
      const rows = (body.rows as (string | null)[][]).slice();
      held = { rows, fields: (body.cols as [string, number][]).map(([name, type]) => ({ name, type, table: 0, column: 0 })), n, digest: Digest.ofBody(body.rows as Text[]) };
    } else if (Array.isArray(body.edits)) {
      // Edits apply to the result the body before them left: one missed, or seen twice, and they do not.
      if (!held || (n !== undefined && held.n !== undefined && n !== held.n + 1)) return this.#repair(sub);
      const raw = body.edits as Edits;
      read = script(raw, held.rows.length);
      if (read && read.placed.every((p) => "add" in p)) {
        // Removals and additions alone, as both of the worker's paths send a result whose rows keep their places: the digest is checked before anything changes, and then the held rows change in place, nothing else holding them.
        const { gone, placed } = read;
        const added = read.added as Text[];
        // A decode that returns the rows it is given made them the first result's frozen `initialData`, which stays as it was.
        const rows = Object.isFrozen(held.rows) ? held.rows.slice() : held.rows;
        const digest = held.digest.copy();
        for (const o of gone) digest.toggle(rows[o]!);
        for (const row of added) digest.toggle(row);
        const count = rows.length - gone.length + added.length;
        let lo = 0;
        for (let g = 0; g < gone.length && gone[g] === lo; g++) lo++;
        let hi = rows.length - 1;
        for (let g = gone.length - 1; g >= 0 && gone[g] === hi; g--) hi--;
        const first = placed[0] && placed[0].at === 0 ? added[0] : rows[lo];
        const last = placed.length && placed[placed.length - 1]!.at === count - 1 ? added[added.length - 1] : rows[hi];
        if (typeof body.digest === "string" && digest.ends(count, first, last) !== body.digest) return this.#repair(sub);
        placeAll(rows, read, added);
        held = { rows, fields: held.fields, n, digest };
        checked = true;
      } else if (read) {
        // Moves too, which leave the hashes as they are and change which rows are first and last: made on a copy, and checked after.
        const rows = held.rows.slice();
        const digest = held.digest.copy();
        for (const o of read.gone) digest.toggle(rows[o]!);
        for (const row of read.added as Text[]) digest.toggle(row);
        placeAll(rows, read, read.added as Text[]);
        held = { rows, fields: held.fields, n, digest };
      } else {
        // Edits in another order than the worker's: made one at a time on a copy, and checked after.
        const rows = [...held.rows];
        const digest = held.digest.copy();
        for (const edit of raw) {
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
      }
    } else return;
    // The result as rebuilt is the worker's: its row count, its rows' hashes, its first and last.
    if (!checked && typeof body.digest === "string" && held.digest.of(held.rows) !== body.digest) {
      // A whole result has no edits to have gone wrong, so making it again gets the same: past a few, this client and the worker do not read it alike, and it ends rather than runs for ever.
      if (Array.isArray(body.cols) && ++sub.wholeMismatches >= WHOLE_MISMATCHES) {
        return this.#fail(sub, new LiveError(`The digest of the live query's whole result, read ${WHOLE_MISMATCHES} times, is never the worker's: this client does not read its values as the worker wrote them.`));
      }
      return this.#repair(sub);
    }
    sub.wholeMismatches = 0;
    this.#rows.set(sub, held);
    if (!sub.started || sub.resync) {
      sub.named.clear();
      this.#admitted.set(sub, this.#serial);
      if (this.#asked) this.#unplaced.delete(sub);
      else this.#unplaced.add(sub);
    }
    const resynced = sub.resync;
    sub.resync = false;
    this.#deliver(sub, { rows: held.rows, fields: held.fields }, txids, resynced, read);
  }

  /**
   * #receive for edits in the worker's order to a result this client holds, with less work: the digest checked
   * against the rows the edits would leave before any changes, with no string made for it, then the held rows
   * changed in place, moves among them. Every other body, and edits in another order, #receive takes.
   */
  #take(seq: string, id: string, body: Record<string, unknown>): void {
    const sub = id === "0" ? undefined : this.#byId.get(id);
    const held = sub && this.#rows.get(sub);
    const raw = body.edits;
    if (!sub || !held || !Array.isArray(raw) || body.lost === true || body.warning || typeof body.error === "string" || Array.isArray(body.cols)) return this.#receive(seq, id, body);
    const n = typeof body.n === "number" ? body.n : undefined;
    // Edits apply to the result the body before them left: one missed, or seen twice, and they do not.
    if (n !== undefined && held.n !== undefined && n !== held.n + 1) return this.#receive(seq, id, body);
    const read = script(raw as Edits, held.rows.length);
    if (!read) return this.#receive(seq, id, body);
    if (later(seq, this.#after)) this.#after = seq;
    const txids = (body.txids as string[]) ?? [];
    const { gone, placed } = read;
    const added = read.added as Text[];
    // A decode that returns the rows it is given made them the first result's frozen `initialData`, which stays as it was.
    const rows = Object.isFrozen(held.rows) ? held.rows.slice() : held.rows;
    let xhi = held.digest.hi;
    let xlo = held.digest.lo;
    for (let g = 0; g < gone.length; g++) {
      hashOf(rows[gone[g]!]!);
      xhi = (xhi ^ hash.hi) >>> 0;
      xlo = (xlo ^ hash.lo) >>> 0;
    }
    for (let a = 0; a < added.length; a++) {
      hashOf(added[a]!);
      xhi = (xhi ^ hash.hi) >>> 0;
      xlo = (xlo ^ hash.lo) >>> 0;
    }
    const count = rows.length - gone.length + added.length;
    if (typeof body.digest === "string" && !digestIs(body.digest, count, xhi, xlo, firstAfter(rows, read), lastAfter(rows, read, count))) return this.#repair(sub);
    placeAll(rows, read, added);
    held.rows = rows;
    held.n = n;
    held.digest.hi = xhi;
    held.digest.lo = xlo;
    sub.wholeMismatches = 0;
    if (!sub.started || sub.resync) {
      sub.named.clear();
      this.#admitted.set(sub, this.#serial);
      if (this.#asked) this.#unplaced.delete(sub);
      else this.#unplaced.add(sub);
    }
    const resynced = sub.resync;
    sub.resync = false;
    this.#deliver(sub, { rows, fields: held.fields }, txids, resynced, read, true);
  }

  /** When each subscription was last warned about, so that a query slow at every rerun warns once a minute. */
  readonly #warned = new WeakMap<Subscription<any>, number>();

  /** A warning the worker sent about a query (a rerun that took long, a query its share of the worker held back), as a process warning: the query goes on. */
  #warn(sub: Subscription<any>, warning: { message?: unknown }): void {
    const now = Date.now();
    if (now - (this.#warned.get(sub) ?? -Infinity) < WARN_EVERY_MS || typeof warning.message !== "string") return;
    this.#warned.set(sub, now);
    const text = sub.statement.text.replace(/\s+/g, " ").trim();
    process.emitWarning(`A live query (${text.length > 80 ? `${text.slice(0, 79)}…` : text}): ${warning.message}`, "KyberWarning");
  }

  /** Says what the subscriptions still without a first result wait for: to their handlers, else as a warning. */
  #waiting(wait: LiveWait): void {
    let told = false;
    for (const sub of this.#ids.keys())
      for (const h of sub.handles()) {
        if (!h.onWaiting) continue;
        call(h.onWaiting as (x: unknown) => void, wait, h.threw);
        told = true;
      }
    if (told || this.#ids.size === 0) return;
    const who = wait.blockers.map((b) => (b.prepared ? "a prepared transaction" : `session ${b.pid}${b.application_name ? ` (${b.application_name})` : ""}, its transaction open ${Math.round(b.xact_seconds ?? 0)} s`)).join("; ");
    process.emitWarning(
      wait.for === "logical_wal"
        ? `A live query has waited ${Math.round(wait.seconds)} s for every Postgres process to start writing logical WAL${who ? `; a backend blocked writing to its client holds that up: ${who}` : ""}.`
        : wait.for === "primary"
          ? `A live query has waited ${Math.round(wait.seconds)} s for the standby's slot, which waits for the primary to log its running transactions, as it does after a write.`
          : `A live query has waited ${Math.round(wait.seconds)} s for its worker's slot, which waits for the transactions running now to end${who ? `: ${who}` : ""}.`,
      "KyberWarning",
    );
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
    void execute(this.#link.sql, "select kyber.unsubscribe($1)", [id]).catch(() => {});
    void this.subscribe(sub);
  }

  async stop(): Promise<void> {
    this.#stopped = true;
    this.#stream?.close();
    // The server has taken the acknowledgement of the read running there, the oldest in flight, and of none queued behind
    // it, which the closed connection drops. What the listener applied since reaches it only with another read: else it
    // stays in shared memory for the channel's lease. Never waited for, as the client may be ending.
    if (BigInt(this.#after) > BigInt(this.#reads[0]?.after ?? this.#readAfter)) {
      this.#readAfter = this.#after;
      void execute(this.#link.sql, "select 1 from kyber.next($1, $2, 0, $3)", [this.channel, this.#after, this.#epoch]).catch(() => {});
    }
    const conn = this.#conn;
    this.#conn = undefined;
    // Its kyber.next waits up to five seconds: the connection is closed under it.
    await conn?.end({ timeout: 0 });
  }
}
