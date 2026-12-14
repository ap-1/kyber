// Live feeds: a statement's rows, loaded as the client asks in the statement's order (its ORDER BY,
// then its table's key, which breaks every tie; the key's alone with no ORDER BY), and after that
// each row a commit changes within what is loaded, as its new row and the row it follows, or its
// removal. The worker holds none of the rows (extension/src/worker.c, "Live feeds"): this client holds
// them, chunk by chunk as the worker cut them at each read's last row, places each row after the one
// the worker names, never comparing two itself, and holds each chunk against the count, digest and
// order of the worker's checks of it.
//
// The bodies, in the order the worker's batches took their snapshots, so that a read lands among the
// changes where its snapshot falls:
//   {"feed":"start","cols":[…]}                          a feed made, or started again over nothing loaded
//   {"feed":[[chunk,key,row,after]|[chunk,key,null]…]}   rows changed within what is loaded, each placed after a key of its chunk, wherever it was;
//                                                        "part":true on all but the last of one turn's, which apply as one
//   {"feed":[[chunk,key,row]…],"refill":n}             every row of the n chunks loaded, in order, read whole again in place of what is held
//   {"read":{"id","rows":[[chunk,key,row]…],"chunk","more","bound","end"}}   a read's rows, in order; a chunk added when bound or end
//   {"check":{"chunk","rows","xor","order"}}             a chunk run whole: its rows' count, their hashes' XOR, and its keys in order
import type { Field } from "./client.ts";
import { diff } from "./diff.ts";
import { rowHash } from "./digest.ts";
import { LiveError, type LiveStatus, type RowAdded, type RowChanged, type RowRemoved, type Statement, type SyncOptions } from "./live.ts";

/** What `feed()` takes. */
export interface FeedOptions<R> {
  /** How many rows `loadMore()` asks for, and the feed loads before it resolves: 100 by default. A read returns at most `kyber.max_result_rows`. */
  pageSize?: number;
  /** Ends the feed when aborted. */
  signal?: AbortSignal;
  /** Called with every row loaded, in the statement's order, after each delivery that changed them. */
  onValue?(rows: readonly R[]): void;
  /** A row a commit added to what is loaded. */
  onAdded?(e: RowAdded<R>): void;
  /** A loaded row a commit changed, which may have moved. */
  onChanged?(e: RowChanged<R>): void;
  /** A loaded row a commit removed, or changed so the statement no longer returns it. */
  onRemoved?(e: RowRemoved<R>): void;
  /** Called when the feed ends with an error. Without it, the client emits a process warning. */
  onError?(error: unknown): void;
}

/** A live feed: the rows loaded so far, in the statement's order, each kept current by every commit. */
export interface LiveFeed<R> extends AsyncDisposable {
  /** Every row loaded, in the statement's order: its ORDER BY, then its table's key. */
  readonly data: readonly R[];
  /** Whether a read has reached the last row: from then on a row a commit adds past it is loaded too. */
  readonly complete: boolean;
  /** `live` while `data` follows every commit; `connecting` while the feed loads again what it had, after it started over. */
  readonly status: LiveStatus;
  /** Loads the next `rows` rows (the page size by default). Resolves false once nothing is left to load. */
  loadMore(rows?: number): Promise<boolean>;
  /** Loads every row left. */
  loadAll(): Promise<void>;
  /** Resolves once `data` reflects every transaction committed before the call. */
  sync(options?: SyncOptions): Promise<void>;
  /** Resolves once `data` reflects the transaction `txid`, as `pg_current_xact_id()::text` prints it. */
  awaitTxId(txid: string | bigint, options?: SyncOptions): Promise<void>;
  close(): Promise<void>;
}

/** What a feed asks of the client that made it. */
export interface FeedLink {
  /** Asks for a read; false when the feed is being made again, which asks for it at its start. */
  read(id: number, limit: number | null, until: string | null): Promise<boolean>;
  /** Says what this client held of a chunk is not what the worker's check of it returned. */
  mismatch(chunk: number): Promise<void>;
  sync(options?: SyncOptions): Promise<void>;
  awaitTxId(txid: string | bigint, options?: SyncOptions): Promise<void>;
  close(): Promise<void>;
  /** Whether `data` is known to follow every commit: not while what was loaded is loaded again. */
  reloading(on: boolean): void;
  saw(txids: readonly string[]): void;
}

type Text = (string | null)[];
interface Entry {
  key: string;
  text: Text;
  row: unknown;
}

/** What is loaded: chunks in the feed's order, each the rows after the bound before it and up to its own. */
class Loaded {
  readonly chunks: Entry[][] = [];
  /** Each chunk's bound, null for the tail that a read reaching the end made. */
  readonly bounds: (string | null)[] = [];
  readonly where = new Map<string, number>();
  complete = false;

  get empty(): boolean {
    return this.chunks.length === 0;
  }

  /** Where a chunk's rows start among all of them. */
  offset(chunk: number): number {
    let n = 0;
    for (let i = 0; i < chunk; i++) n += this.chunks[i]!.length;
    return n;
  }
}

interface Read {
  limit: number | null;
  until: string | null;
  /** The restart it loads again for, or 0 for one asked by loadMore(). */
  reload: number;
  done?: (more: boolean) => void;
  failed?: (e: unknown) => void;
}

const hex = (h: [number, number]) => h[0].toString(16).padStart(8, "0") + h[1].toString(16).padStart(8, "0");

/** A feed's rows as this client rebuilt them from the bodies, and the handle `feed()` gives. */
export class Feed<R> implements LiveFeed<R> {
  readonly #statement: Statement<R[]>;
  readonly #options: FeedOptions<R>;
  readonly pageSize: number;
  #link: FeedLink | undefined;
  #fields: Field[] | undefined;
  #current = new Loaded();
  /** What is loaded again after the feed started over, shown once it reaches what was shown. */
  #shadow: Loaded | undefined;
  #restarts = 0;
  /** The last body's number, which each next body follows by one. */
  #n: number | undefined;
  readonly #reads = new Map<number, Read>();
  #nextRead = 1;
  /** The parts of one turn's changes, applied with its last. */
  #parts: unknown[][] = [];
  /** The chunks a turn's parts read whole again, when they do. */
  #refill: number | undefined;
  /** loadMore()s answered while what was loaded is loaded again: they resolve once it is shown. */
  #held: (() => void)[] = [];
  #data: R[] | undefined;
  #status: LiveStatus = "connecting";
  #error: unknown;
  #started: { resolve: () => void; reject: (e: unknown) => void } | undefined;
  #loading: Promise<boolean> | undefined;
  #closing: Promise<void> | undefined;
  /** Resolves once the feed has started; `feed()` then loads its first page. */
  readonly started: Promise<void>;

  constructor(statement: Statement<R[]>, options: FeedOptions<R>) {
    const size = options.pageSize ?? 100;
    if (!Number.isSafeInteger(size) || size <= 0) throw new RangeError("pageSize must be a positive safe integer");
    this.#statement = statement;
    this.#options = options;
    this.pageSize = size;
    this.started = new Promise((resolve, reject) => (this.#started = { resolve, reject }));
    this.started.catch(() => {});
  }

  attach(link: FeedLink): void {
    this.#link = link;
  }

  get data(): readonly R[] {
    if (!this.#data) {
      const rows: R[] = [];
      for (const chunk of this.#current.chunks) for (const e of chunk) rows.push(e.row as R);
      this.#data = rows;
    }
    return this.#data;
  }

  get complete(): boolean {
    return this.#current.complete;
  }

  get status(): LiveStatus {
    return this.#status;
  }

  loadMore(rows = this.pageSize): Promise<boolean> {
    if (!Number.isSafeInteger(rows) || rows <= 0) return Promise.reject(new RangeError("rows must be a positive safe integer"));
    try {
      this.#check();
    } catch (e) {
      return Promise.reject(e);
    }
    if (this.#current.complete && !this.#shadow) return Promise.resolve(false);
    // One load at a time: the next asks from where the last ended.
    const previous = this.#loading ?? Promise.resolve(true);
    const next = previous.then(
      () => this.#ask(rows),
      () => this.#ask(rows),
    );
    this.#loading = next;
    void next.finally(() => {
      if (this.#loading === next) this.#loading = undefined;
    }).catch(() => {});
    return next;
  }

  async loadAll(): Promise<void> {
    while (await this.loadMore(Number.MAX_SAFE_INTEGER));
  }

  sync(options?: SyncOptions): Promise<void> {
    if (this.#error !== undefined) return Promise.reject(this.#error);
    return this.#link!.sync(options);
  }

  awaitTxId(txid: string | bigint, options?: SyncOptions): Promise<void> {
    if (this.#error !== undefined) return Promise.reject(this.#error);
    return this.#link!.awaitTxId(txid, options);
  }

  close(): Promise<void> {
    if (!this.#closing) {
      this.#end(new LiveError("The live feed closed"), "closed");
      this.#closing = this.#link ? this.#link.close() : Promise.resolve();
    }
    return this.#closing;
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  /** The feed ended with an error: the worker's, or this client's. */
  fail(e: unknown): void {
    if (this.#status === "closed" || this.#status === "error") return;
    this.#end(e, "error");
    if (this.#options.onError) {
      try {
        this.#options.onError(e);
      } catch (thrown) {
        process.emitWarning(String(thrown));
      }
    } else process.emitWarning(`A live feed ended: ${(e as Error).message ?? e}`, "KyberWarning");
  }

  #end(e: unknown, status: LiveStatus): void {
    this.#status = status;
    if (status === "error") this.#error = e;
    this.#started?.reject(e);
    this.#started = undefined;
    for (const read of this.#reads.values()) read.failed?.(e);
    this.#reads.clear();
    this.#held = [];
  }

  #check(): void {
    if (this.#error !== undefined) throw this.#error;
    if (this.#status === "closed") throw new LiveError("The live feed is closed");
  }

  /** A read of `rows` more, from where what is loaded ends. */
  #ask(rows: number): Promise<boolean> {
    this.#check();
    if (this.#current.complete && !this.#shadow) return Promise.resolve(false);
    return new Promise<boolean>((done, failed) => {
      this.#send({ limit: rows === Number.MAX_SAFE_INTEGER ? null : rows, until: null, reload: 0, done, failed });
    });
  }

  #send(read: Read): void {
    const id = this.#nextRead++;
    this.#reads.set(id, read);
    void this.#link!.read(id, read.limit, read.until).catch((e) => {
      // The request did not reach the server: asked again at the feed's next start, as one sent while it was made again is.
      if (this.#reads.get(id) === read && read.reload === 0 && !(e as { code?: string }).code?.startsWith("08")) {
        this.#reads.delete(id);
        read.failed?.(e);
      }
    });
  }

  /** A body for this feed, numbered `n`. Says whether this client should make the feed again: a body missed, or seen twice. */
  receive(body: Record<string, unknown>, n: number | undefined): "repair" | undefined {
    if (this.#status === "closed" || this.#status === "error") return undefined;
    const start = body.feed === "start";
    if (n !== undefined) {
      if (this.#n !== undefined && n !== this.#n + 1 && !(start && n === 1)) return "repair";
      this.#n = n;
    }
    if (Array.isArray(body.txids)) this.#link?.saw(body.txids as string[]);
    try {
      if (start) this.#start(body.cols as [string, number][], n === 1);
      else if (Array.isArray(body.feed)) {
        this.#parts.push(...(body.feed as unknown[][]));
        if (typeof body.refill === "number") this.#refill = body.refill;
        if (body.part !== true) {
          const refill = this.#refill;
          this.#refill = undefined;
          if (refill === undefined) this.#changes(this.#parts.splice(0), (body.txids as string[]) ?? []);
          else this.#refilled(this.#parts.splice(0), refill, (body.txids as string[]) ?? []);
        }
      }
      else if (body.read && typeof body.read === "object") this.#read(body.read as Record<string, unknown>);
      else if (body.check && typeof body.check === "object") this.#chunkCheck(body.check as Record<string, unknown>);
    } catch (e) {
      this.fail(e);
    }
    return undefined;
  }

  /** The feed made, or started again over nothing loaded: by a new subscription when `fresh`, else by the worker. */
  #start(cols: [string, number][], fresh: boolean): void {
    // Parts of a turn the last subscription did not finish are not this one's.
    this.#parts = [];
    this.#refill = undefined;
    const fields = cols.map(([name, type]) => ({ name, type, table: 0, column: 0 }));
    const typed = this.#statement.typed;
    if (typed && (fields.length !== typed.names.length || fields.some((f, i) => f.name !== typed.names[i])))
      throw new LiveError(`The statement returned the columns ${fields.map((f) => f.name).join(", ")} where its query was typed for ${typed.names.join(", ")}`);
    this.#fields = fields;
    const first = this.#started !== undefined;
    if (first) {
      this.#status = "live";
      this.#started!.resolve();
      this.#started = undefined;
      return;
    }
    this.#restarts++;
    // A new subscription never had the reads asked of the last: each is asked again, after the reads that load again what was shown.
    const lost = fresh ? [...this.#reads.values()].filter((r) => r.reload === 0) : [];
    if (fresh) this.#reads.clear();
    if (this.#current.empty) {
      this.#current = new Loaded();
      this.#shadow = undefined;
      this.#link!.reloading(false);
      this.#changed();
    } else {
      this.#shadow = new Loaded();
      this.#link!.reloading(true);
      const last = this.#current.bounds[this.#current.bounds.length - 1];
      this.#send({ limit: null, until: this.#current.complete ? null : (last ?? null), reload: this.#restarts });
    }
    for (const read of lost) this.#send(read);
  }

  /** Decodes rows as the statement's own decode does, each to its value. */
  #decode(texts: Text[]): unknown[] {
    if (texts.length === 0) return [];
    const rows = this.#statement.decode(this.#statement.rowwise ? texts : texts.map((r) => r.slice()), this.#fields!);
    if (!Array.isArray(rows) || rows.length !== texts.length) throw new LiveError("A live feed's decode returned something other than one value for each row");
    return rows;
  }

  #changes(changes: unknown[][], txids: string[]): void {
    const into = this.#shadow ?? this.#current;
    const shown = into === this.#current;
    const decoded = this.#decode(changes.filter((c) => c[2] !== null).map((c) => c[2] as Text));
    const events: (() => void)[] = [];
    let at = 0;
    for (const c of changes) {
      const chunk = c[0] as number;
      const key = c[1] as string;
      const text = c[2] as Text | null;
      // A change can move a row, within its chunk or to another: it leaves where this client holds it.
      const was = into.where.get(key);
      let previous: Entry | undefined;
      let oldIndex = -1;
      if (was !== undefined) {
        const held = into.chunks[was]!;
        const i = held.findIndex((e) => e.key === key);
        if (i < 0) return this.#mismatch(was);
        oldIndex = into.offset(was) + i;
        previous = held.splice(i, 1)[0];
        into.where.delete(key);
      }
      if (text === null) {
        if (previous && shown) {
          const row = previous.row as R;
          events.push(() => this.#options.onRemoved?.({ kind: "removed", row, oldIndex, txids }));
        }
        continue;
      }
      const entries = into.chunks[chunk];
      if (!entries) return this.#mismatch(chunk);
      const entry: Entry = { key, text, row: decoded[at++] };
      const after = c[3] as string | null;
      let place = 0;
      if (after !== null) {
        const p = entries.findIndex((e) => e.key === after);
        // The row it follows is one the worker's snapshot shows within what is loaded: this client lacks it.
        if (p < 0) return this.#mismatch(chunk);
        place = p + 1;
      }
      entries.splice(place, 0, entry);
      into.where.set(key, chunk);
      if (shown) {
        const newIndex = into.offset(chunk) + place;
        const row = entry.row as R;
        if (previous) {
          const before = previous.row as R;
          events.push(() => this.#options.onChanged?.({ kind: "changed", row, previous: before, oldIndex, newIndex, txids }));
        } else events.push(() => this.#options.onAdded?.({ kind: "added", row, newIndex, txids }));
      }
    }
    if (!shown) return;
    this.#data = undefined;
    for (const e of events) this.#call(e);
    this.#changed();
  }

  /** Every loaded chunk read whole again: shown in place of what was held, with the events that turn one into the other. */
  #refilled(rows: unknown[][], chunks: number, txids: string[]): void {
    const into = this.#shadow ?? this.#current;
    if (chunks !== into.chunks.length) return this.#mismatch(Math.min(chunks, into.chunks.length));
    const next = new Loaded();
    next.bounds.push(...into.bounds);
    next.complete = into.complete;
    for (let i = 0; i < chunks; i++) next.chunks.push([]);
    const decoded = this.#decode(rows.map((r) => r[2] as Text));
    for (let i = 0; i < rows.length; i++) {
      const chunk = rows[i]![0] as number;
      const key = rows[i]![1] as string;
      const entries = next.chunks[chunk];
      if (!entries || next.where.has(key)) return this.#mismatch(chunk);
      entries.push({ key, text: rows[i]![2] as Text, row: decoded[i] });
      next.where.set(key, chunk);
    }
    if (into === this.#shadow) this.#shadow = next;
    else {
      this.#show(next, txids);
      this.#changed();
    }
  }

  #read(read: Record<string, unknown>): void {
    const id = read.id as number;
    const asked = this.#reads.get(id);
    this.#reads.delete(id);
    const into = this.#shadow ?? this.#current;
    const rows = read.rows as unknown[][];
    const bound = read.bound as string | null;
    const end = read.end === true;
    if (rows.length > 0 || bound !== null || end) {
      if ((read.chunk as number) !== into.chunks.length) return this.#mismatch(read.chunk as number);
      const decoded = this.#decode(rows.map((r) => r[2] as Text));
      const entries = rows.map((r, i) => ({ key: r[1] as string, text: r[2] as Text, row: decoded[i] }));
      const chunk = into.chunks.length;
      into.chunks.push(entries);
      into.bounds.push(bound);
      for (const e of entries) into.where.set(e.key, chunk);
      if (end) into.complete = true;
    }
    const more = read.more === true;
    if (asked?.reload && asked.reload === this.#restarts && this.#shadow) {
      // Loading again what was shown: on to the bound it reached, then shown in its place.
      if (more) this.#send({ limit: null, until: asked.until, reload: asked.reload });
      else this.#switch();
    } else if (into === this.#current) this.#data = undefined;
    if (asked?.done) {
      const done = asked.done;
      const result = !into.complete;
      if (this.#shadow) this.#held.push(() => done(!this.#current.complete));
      else done(result);
    }
    if (!this.#shadow) this.#changed();
  }

  /** Shows what was loaded again in place of what was shown, with the events that turn one into the other. */
  #switch(): void {
    const shadow = this.#shadow!;
    this.#shadow = undefined;
    this.#link!.reloading(false);
    this.#show(shadow, []);
    const held = this.#held;
    this.#held = [];
    for (const h of held) h();
    this.#changed();
  }

  /** Shows `next` in place of what is shown, with the events that turn one into the other, each index counted as if the events before it had been applied. */
  #show(next: Loaded, txids: string[]): void {
    const before = this.data;
    const old = this.#current;
    this.#current = next;
    this.#data = undefined;
    const after = this.data;
    const ids = (l: Loaded) => l.chunks.flatMap((c) => c.map((e) => e.key));
    const sigs = (l: Loaded) => l.chunks.flatMap((c) => c.map((e) => JSON.stringify(e.text)));
    for (const e of diff(ids(old), sigs(old), ids(next), sigs(next))) {
      if (e.kind === "removed") {
        const row = before[e.oldIndex] as R;
        this.#call(() => this.#options.onRemoved?.({ kind: "removed", row, oldIndex: e.index, txids }));
      } else if (e.kind === "added") {
        const row = after[e.newIndex] as R;
        this.#call(() => this.#options.onAdded?.({ kind: "added", row, newIndex: e.index, txids }));
      } else {
        const row = after[e.newIndex] as R;
        const previous = before[e.oldIndex] as R;
        this.#call(() => this.#options.onChanged?.({ kind: "changed", row, previous, oldIndex: e.from, newIndex: e.index, txids }));
      }
    }
  }

  #chunkCheck(check: Record<string, unknown>): void {
    const into = this.#shadow ?? this.#current;
    const chunk = check.chunk as number;
    const entries = into.chunks[chunk];
    if (!entries) return this.#mismatch(chunk);
    let hi = 0;
    let lo = 0;
    for (const e of entries) {
      const [h, l] = rowHash(e.text);
      hi = (hi ^ h) >>> 0;
      lo = (lo ^ l) >>> 0;
    }
    const order = hex(rowHash(entries.map((e) => e.key)));
    if (entries.length !== check.rows || hex([hi, lo]) !== check.xor || order !== check.order) return this.#mismatch(chunk);
  }

  /** What this client holds of a chunk is not the worker's: said, which ends the feed and takes its statement off the delta path. */
  #mismatch(chunk: number): void {
    void this.#link?.mismatch(chunk).catch(() => {});
    this.fail(new LiveError(`What this client held of the live feed's chunk ${chunk} differed from a run of its statement: the statement leaves the delta path while the server is up`));
  }

  #changed(): void {
    this.#data = undefined;
    const on = this.#options.onValue;
    if (on) this.#call(() => on(this.data));
  }

  #call(f: () => void): void {
    try {
      f();
    } catch (e) {
      this.fail(e);
    }
  }
}
