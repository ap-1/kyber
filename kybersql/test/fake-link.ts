// A postgres.js client for live queries with no server behind it, for what the client does with the
// worker's bodies alone: the differential test of the delivery path and its benchmark
// (bench/delivery.ts). kyber.subscribe answers with the next id, under one epoch and lease; the
// listener's kyber.next waits for the page the caller hands it, one page a read; every other
// statement returns no rows. What it is asked is kept, so a caller sees a repair as the
// kyber.unsubscribe and kyber.subscribe it sends.
import type { Link, PgClient, PgHandle, PgQuery } from "../src/client.ts";
import { Digest } from "../src/digest.ts";

/** A row of kyber.next as the client reads it: the body's number, its subscription and its text. */
export type Page = [seq: string, sub: string, body: string][];

const TEXT = 25;
const columns = (names: string[]) => names.map((name) => ({ name, table: 0, number: 0, type: TEXT }));

/** A result as postgres.js resolves one under `.values()`: the rows as arrays, and its columns, command and count. */
function rowsOf(rows: (string | null)[][], names: string[]): unknown {
  return Object.assign(rows, { columns: columns(names), command: "SELECT", count: rows.length });
}

export interface FakeServer {
  readonly link: Link;
  /** The epoch kyber.subscribe answers with. */
  readonly epoch: string;
  /** Each kyber.subscribe: the id it was given, its statement and its parameters. */
  readonly subscribed: { id: string; query: string; params: string | null }[];
  /** The ids kyber.unsubscribe was called with, in order. */
  readonly unsubscribed: string[];
  /** The `after` of each read of the listener's, in order. */
  readonly afters: string[];
  /** Resolves once the listener waits in kyber.next for the next page. */
  reading(): Promise<void>;
  /** Whether the listener waits in kyber.next now. */
  readonly waiting: boolean;
  /** Hands the listener's read in flight a page. */
  page(rows: Page): void;
  /** Ends the listener's read in flight with no rows, so that the listener stops once stopped. */
  close(): void;
}

export function fakeServer(options: { epoch?: string; firstId?: number } = {}): FakeServer {
  const epoch = options.epoch ?? "7";
  let nextId = options.firstId ?? 1;
  const subscribed: FakeServer["subscribed"] = [];
  const unsubscribed: string[] = [];
  const afters: string[] = [];
  let pending: ((rows: Page) => void) | undefined;
  let waiters: (() => void)[] = [];
  let closed = false;

  const answer = (text: string, args: unknown[]): Promise<unknown> => {
    if (text.includes("kyber.subscribe(")) {
      const id = String(nextId++);
      subscribed.push({ id, query: args[1] as string, params: args[2] as string | null });
      return Promise.resolve(rowsOf([[id, epoch, "1"]], ["id", "epoch", "lease"]));
    }
    if (text.includes("kyber.unsubscribe(")) {
      unsubscribed.push(args[0] as string);
      return Promise.resolve(rowsOf([[null]], ["unsubscribe"]));
    }
    if (text.includes("from kyber.next(") && !text.includes("kyber.position()")) {
      if (closed) return Promise.resolve(rowsOf([], ["seq", "sub", "body"]));
      afters.push(args[1] as string);
      return new Promise((resolve) => {
        pending = (rows) => resolve(rowsOf(rows, ["seq", "sub", "body"]));
        const woken = waiters;
        waiters = [];
        for (const w of woken) w();
      });
    }
    return Promise.resolve(rowsOf([], ["result"]));
  };

  const handle = (): PgHandle => ({
    unsafe(text: string, args: unknown[] = []): PgQuery {
      const q = answer(text, args) as PgQuery;
      q.values = () => q;
      q.parsers = () => q;
      q.cancel = async () => {};
      return q;
    },
    typed: (value) => value,
    batch: async () => [],
  });

  const client = (): PgClient => {
    const h = handle();
    return {
      ...h,
      reserve: async () => ({ ...handle(), release() {} }),
      begin: async (_mode, fn) => fn(handle()),
      end: async () => {},
      parameters: { TimeZone: "UTC", DateStyle: "ISO, MDY", in_hot_standby: "off" },
      stats: { waiting: 0 },
    };
  };

  const sql = client();
  const link: Link = {
    sql,
    open: () => client(),
    end: async () => {},
  };

  return {
    link,
    epoch,
    subscribed,
    unsubscribed,
    afters,
    reading: () => (pending ? Promise.resolve() : new Promise<void>((resolve) => waiters.push(resolve))),
    get waiting() {
      return pending !== undefined;
    },
    page(rows) {
      const p = pending;
      if (!p) throw new Error("The listener is not reading");
      pending = undefined;
      p(rows);
    },
    close() {
      closed = true;
      const p = pending;
      pending = undefined;
      p?.([]);
    },
  };
}

/** A text row as the worker writes it. */
export type Text = (string | null)[];
/** A result's edits as the worker writes them: `["r", i]`, `["a", i, row]`, `["m", from, i]`. */
export type WorkerEdit = [string, number, unknown?];

/**
 * The edits that turn `before` into `after` as the worker writes them (edits_json in
 * extension/src/worker.c): rows matched by their content, a repeated row by its occurrence;
 * removals from the end, then each new position in order, the first kept row of that content
 * that is not placed yet moved there, or the row added.
 */
export function workerEdits(before: readonly Text[], after: readonly Text[]): WorkerEdit[] {
  const groups = new Map<string, number>();
  const unclaimed: number[] = [];
  const front: number[] = [];
  const afterGroup = after.map((row) => {
    const text = JSON.stringify(row);
    let g = groups.get(text);
    if (g === undefined) {
      groups.set(text, (g = unclaimed.length));
      unclaimed.push(0);
      front.push(-1);
    }
    unclaimed[g]!++;
    return g;
  });
  const edits: WorkerEdit[] = [];
  const keptOf: number[] = new Array(before.length);
  for (let i = before.length - 1; i >= 0; i--) {
    const g = groups.get(JSON.stringify(before[i]));
    if (g !== undefined && unclaimed[g]! > 0) {
      unclaimed[g]!--;
      keptOf[i] = g;
    } else {
      keptOf[i] = -1;
      edits.push(["r", i]);
    }
  }
  const kept = keptOf.filter((g) => g >= 0);
  const nextKept: number[] = new Array(kept.length);
  for (let i = kept.length - 1; i >= 0; i--) {
    nextKept[i] = front[kept[i]!]!;
    front[kept[i]!] = i;
  }
  const tree = new Int32Array(kept.length + 1);
  for (let k = 1; k <= kept.length; k++) tree[k] = k & -k;
  const prefix = (n: number) => {
    let sum = 0;
    for (; n > 0; n -= n & -n) sum += tree[n]!;
    return sum;
  };
  let head = 0;
  for (let i = 0; i < after.length; i++) {
    const g = afterGroup[i]!;
    while (head < kept.length && kept[head]! < 0) head++;
    if (head < kept.length && kept[head] === g) {
      front[g] = nextKept[head]!;
      head++;
      continue;
    }
    const k = front[g]!;
    if (k >= 0) {
      edits.push(["m", i + prefix(k) - prefix(head), i]);
      front[g] = nextKept[k]!;
      kept[k] = -1;
      for (let t = k + 1; t <= kept.length; t += t & -t) tree[t]!--;
    } else edits.push(["a", i, after[i]]);
  }
  return edits;
}

/**
 * The bodies kyber's worker writes for one subscription, in its words and order: its first result
 * whole, then each next result as the edits to the last, each with its number and the digest of the
 * rows it leaves.
 */
export class Writer {
  rows: Text[] = [];
  n = 0;
  cols: [string, number][];

  constructor(cols: [string, number][]) {
    this.cols = cols;
  }

  /** A whole result, as a first result is written, or one whose columns changed. */
  whole(rows: Text[], txids: string[] = []): Record<string, unknown> {
    this.rows = rows;
    return { cols: this.cols, rows, txids, n: ++this.n, digest: digestOf(rows) };
  }

  /** The next result as edits to the last: `edits` in place of the worker's own where given. */
  next(rows: Text[], txids: string[], edits?: WorkerEdit[]): Record<string, unknown> {
    const body = { edits: edits ?? workerEdits(this.rows, rows), txids, n: ++this.n, digest: digestOf(rows) };
    this.rows = rows;
    return body;
  }
}

function digestOf(rows: readonly Text[]): string {
  return Digest.of(rows).of(rows);
}
