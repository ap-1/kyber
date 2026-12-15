// The two delivery paths (`delivery.fast`) against each other, with no server: the same pages of the
// worker's, written as it writes them (fake-link.ts), handed to one client on the path before and to
// another on the fast path, must leave every handle the same `data`, row objects kept where they were,
// the same events and values, and the same repairs. Random lists with keys and without, a row repeated,
// rows added, removed, changed and moved; several subscriptions and handles of different keys, one of
// which throws; statements whose parameters' check holds their handles' first results, or finds them stale;
// aliases, publications across bodies and pages, a whole result mid-stream, a digest that is wrong, a body
// missed, edits in another order than the worker's, warnings and proofs.
// KYBER_DELIVERY_SEEDS sets how many seeds run (500), KYBER_DELIVERY_SEED one to run alone.
import assert from "node:assert/strict";
import { test } from "node:test";
import type { Field } from "../src/client.ts";
import { followSimple, follow, type Placed, script } from "../src/diff.ts";
import { delivery, faults, type LiveEvent, LiveManager, type LiveQuery, Named, type Statement } from "../src/live.ts";
import { fakeServer, type FakeServer, type Page, type Text, type WorkerEdit, workerEdits, Writer } from "./fake-link.ts";
import { randomFrom } from "./helpers.ts";

type Row = Record<string, unknown>;

/** Rows as postgres.js reads an awaited query's: an object a row, `id` an int4 by its parser. */
function decodeRows(rows: (string | null)[][], fields: Field[]): Row[] {
  return rows.map((r) => {
    const o: Row = {};
    fields.forEach((f, j) => (o[f.name] = r[j] === null ? null : f.type === 23 ? Number(r[j]) : r[j]));
    return o;
  });
}

/** What a query is: rows decoded one at a time (SQL written by hand) or whole (a Standard Query), with key columns or none, a list or one value. */
interface Query {
  text: string;
  kind: "rows" | "keyed rows" | "whole" | "value";
  cols: [string, number][];
  rows: Text[];
}

const COLS: [string, number][] = [["id", 23], ["v", 25]];

function statementOf(q: Query, source: object): Statement<unknown> {
  if (q.kind === "rows") return { text: q.text, params: [], decode: decodeRows, source, rowwise: true };
  if (q.kind === "keyed rows") return { text: q.text, params: [], decode: decodeRows, source, rowwise: true, key: ["id"] };
  if (q.kind === "whole") return { text: q.text, params: [], decode: (rows, fields) => decodeRows(rows, fields), source, cardinality: "many" };
  return { text: q.text, params: [], decode: (rows, fields) => decodeRows(rows, fields)[0] ?? null, source, cardinality: "maybeOne" };
}

/** One client and what its handles saw, each row object numbered as it was first seen, so that two clients' identities compare. */
class Client {
  readonly server: FakeServer;
  readonly manager: LiveManager;
  readonly log: unknown[] = [];
  readonly lives: { name: string; live: LiveQuery<unknown> | undefined; error?: unknown }[] = [];
  #ids = new WeakMap<object, number>();
  #next = 1;
  /** Each statement's `check` not yet answered, in the order they were made. */
  #checks: (() => void)[] = [];

  constructor() {
    this.server = fakeServer();
    this.manager = new LiveManager(this.server.link);
  }

  id(x: unknown): unknown {
    if (x === null || typeof x !== "object") return x;
    let n = this.#ids.get(x);
    if (n === undefined) this.#ids.set(x, (n = this.#next++));
    return [n, structuredClone(x)];
  }

  event(name: string, e: LiveEvent<unknown, boolean>): void {
    const { kind, txids, ...rest } = e as unknown as Record<string, unknown> & { kind: string; txids: string[] };
    const out: Record<string, unknown> = { name, kind, keys: Object.keys(e), txids: [...txids] };
    for (const [k, v] of Object.entries(rest)) out[k] = k === "row" || k === "previous" || k === "value" ? this.id(v) : structuredClone(v);
    this.log.push(out);
  }

  /** A reader of each handle's batches that never reads, which ends once it holds more than the test's limit: when, by the sizes the client counts. */
  readonly readers: { name: string; it: AsyncIterator<unknown> }[] = [];

  watch(name: string, statement: Statement<unknown>, key: ((row: never) => unknown) | undefined): void {
    const entry: Client["lives"][number] = { name, live: undefined };
    this.lives.push(entry);
    void this.manager
      .subscribe(statement, {
        ...(key ? { key } : {}),
        onAdded: (e: LiveEvent<unknown, boolean>) => this.event(name, e),
        onChanged: (e: LiveEvent<unknown, boolean>) => this.event(name, e),
        onRemoved: (e: LiveEvent<unknown, boolean>) => this.event(name, e),
        onValue: (v: unknown) => this.log.push({ name, value: Array.isArray(v) ? v.map((r) => this.id(r)) : this.id(v) }),
        onError: (e: unknown) => this.log.push({ name, error: String((e as Error).message) }),
      } as never)
      .then(
        (live) => {
          entry.live = live;
          this.readers.push({ name, it: live.batches()[Symbol.asyncIterator]() });
          this.log.push({ name, initial: structuredClone(live.initialData), frozen: Object.isFrozen(live.initialData) });
        },
        (e) => {
          entry.error = e;
          this.log.push({ name, failed: String((e as Error).message) });
        },
      );
  }

  /** A statement's `check`, answered `same` when the test lets it go. */
  check(same: boolean): Promise<boolean> {
    return new Promise((resolve) => this.#checks.push(() => resolve(same)));
  }

  /** Answers every check not yet answered, and says how many. */
  release(why: string): void {
    const checks = this.#checks;
    this.#checks = [];
    for (const answer of checks) answer();
    if (checks.length) this.log.push({ released: checks.length, why });
  }

  /** Whether a handle is open, or opening: with none, the client has nothing to read for, and reads no more. */
  get open(): boolean {
    return this.lives.some(({ live, error }) => error === undefined && (live === undefined || (live.status !== "closed" && live.status !== "error")));
  }

  /**
   * Waits for the listener's next read, and says whether it came. One held by a handle whose check is not answered
   * reads only once the checks are; a client with no handle open reads no more.
   */
  async next(): Promise<boolean> {
    if (this.server.waiting) return true;
    if (!this.open) return false;
    const reading = this.server.reading();
    let read = false;
    await Promise.race([reading.then(() => (read = true)), settle()]);
    if (!read) this.release("held");
    await reading;
    return true;
  }

  /** Every handle's data now, each row by its number, and its counts. */
  snapshot(): unknown {
    return this.lives.map(({ name, live }) => {
      if (!live) return { name };
      const data = live.data;
      return { name, status: live.status, runs: live.runCount, repairs: live.repairCount, data: Array.isArray(data) ? data.map((r) => this.id(r)) : this.id(data) };
    });
  }
}

/** Lets every chain of promises and immediates the client started run to its end. */
async function settle(): Promise<void> {
  for (let i = 0; i < 2; i++) await new Promise((r) => setImmediate(r));
}

/** The next rows of a list: rows added, removed, changed and moved, some content repeated. */
function changeRows(random: (n: number) => number, rows: Text[], keyed: boolean, nextId: () => number): Text[] {
  const out = rows.slice();
  const ops = 1 + random(4);
  for (let k = 0; k < ops; k++) {
    const op = random(out.length === 0 ? 1 : 5);
    const v = ["a", "b", "c", null][random(4)]!;
    if (op === 0 && out.length < 50) out.splice(random(out.length + 1), 0, [String(keyed ? nextId() : random(6)), v]);
    else if (op === 1) out.splice(random(out.length), 1);
    else if (op === 2) {
      const i = random(out.length);
      out[i] = [out[i]![0]!, v];
    } else if (op === 3) {
      const [moved] = out.splice(random(out.length), 1);
      out.splice(random(out.length + 1), 0, moved!);
    } else if (op === 4 && !keyed) out.splice(random(out.length + 1), 0, out[random(out.length)]!.slice());
  }
  return out;
}

/** Edits from `before` to `after` in another order than the worker's: every row removed from the front, then the new rows added. */
function otherOrder(before: Text[], after: Text[]): WorkerEdit[] {
  return [...before.map((): WorkerEdit => ["r", 0]), ...after.map((row, i): WorkerEdit => ["a", i, row])];
}

async function run(seed: number): Promise<void> {
  const random = randomFrom(seed);
  let id = 1000;
  const nextId = () => id++;
  const kinds: Query["kind"][] = ["rows", "keyed rows", "whole", "value"];
  const queries: Query[] = [];
  for (let q = 0, n = 1 + random(3); q < n; q++) {
    const kind = q === 0 ? (random(2) ? "rows" : "keyed rows") : kinds[random(4)]!;
    const keyed = kind !== "rows" || random(2) === 0;
    const length = kind === "value" ? random(2) : random(12);
    queries.push({ text: `select ${seed} ${q}`, kind, cols: COLS, rows: Array.from({ length }, () => [String(keyed ? nextId() : random(6)), ["a", "b", null][random(3)]!]) });
  }
  const clients = [new Client(), new Client()];
  // Each client's statements and handles, alike: two handles of a list share a key function or not, one keys by id, one by a key that repeats, and one throws now and then.
  const keys: ((row: never) => unknown)[] = [
    (r: Row) => r.id,
    (r: Row) => Number(r.id) % 3,
    (r: Row) => {
      if (Number(r.id) % 17 === 5) throw new Error(`key of ${String(r.id)}`);
      return r.id;
    },
  ] as never[];
  // A key that throws at its 40th call, so that a path that calls keys more often, or in another order, ends its handle elsewhere.
  const counted = () => {
    let calls = 0;
    return ((r: Row) => {
      if (++calls === 40) throw new Error("the 40th key");
      return r.id;
    }) as never;
  };
  // Which handles each statement has, chosen once for both clients.
  const plan = queries.map((q, i) => {
    const list = q.kind !== "value";
    // A check of its parameters' types, now and then, which finds them stale one time in four: never the first
    // statement's, whose handles keep the listener reading.
    const check = random(3) === 0 ? i === 0 || random(4) !== 0 : undefined;
    return { same: list && random(2) === 0, byId: list && random(3) !== 0, repeats: list && random(2) === 0, throws: list && random(3) === 0, counted: list && random(3) === 0, apart: random(3) === 0, check };
  });
  for (const c of clients) {
    queries.forEach((q, i) => {
      const p = plan[i]!;
      const s = { ...statementOf(q, {}), ...(p.check === undefined ? {} : { check: c.check(p.check) }) };
      const list = q.kind !== "value";
      c.watch(`${i}/plain`, s, undefined);
      if (p.same) c.watch(`${i}/same`, s, undefined);
      if (p.byId) c.watch(`${i}/by id`, s, keys[0]);
      if (p.repeats) c.watch(`${i}/repeats`, s, keys[1]);
      if (p.throws) c.watch(`${i}/throws`, s, keys[2]);
      if (p.counted) c.watch(`${i}/counted`, s, counted());
      // A subscription of its own, which the worker's aliases serve.
      if (p.apart) {
        const apart = { ...s, source: {} };
        c.watch(`${i}/apart`, apart, undefined);
        if (p.same) c.watch(`${i}/apart, same`, apart, undefined);
      }
    });
  }
  // Each client has made one subscription per statement and source, in the same order.
  await settle();
  for (const c of clients) await c.server.reading();
  assert.deepEqual(clients[0]!.server.subscribed, clients[1]!.server.subscribed);

  // The worker's side: each subscription's writer, by id.
  const writers = new Map<string, { q: Query; writer: Writer; fresh: boolean }>();
  let seq = 1;
  let serial = 0;
  let txid = 5000;
  const bind = () => {
    for (const s of clients[0]!.server.subscribed) {
      if (writers.has(s.id) || clients[0]!.server.unsubscribed.includes(s.id)) continue;
      writers.set(s.id, { q: queries.find((q) => q.text === s.query)!, writer: new Writer(COLS), fresh: true });
    }
    for (const gone of clients[0]!.server.unsubscribed) writers.delete(gone);
  };

  let compared = 0;
  let last: Page = [];
  /** Hands both clients the same pages, the path before to one and the fast path to the other, and compares them after. */
  const deliver = async (pages: Page[], step: string) => {
    // Now and then a page comes as soon as the listener reads again, before a handle that has just started is out.
    const hurried = pages.map(() => random(4) === 0);
    // And now and then the checks not answered yet are, before a page.
    const answered = pages.map(() => random(3) === 0);
    for (const [c, fast] of [[clients[0]!, false], [clients[1]!, true]] as const) {
      for (const [i, page] of pages.entries()) {
        if (answered[i]) c.release("before a page");
        if (!(await c.next())) {
          c.log.push({ stopped: true });
          break;
        }
        delivery.fast = fast;
        c.server.page(page);
        if (!hurried[i]) await settle();
      }
      await settle();
    }
    delivery.fast = true;
    const [a, b] = clients as [Client, Client];
    assert.deepEqual(b.log.slice(compared), a.log.slice(compared), `seed ${seed}, ${step}: every event, value and error`);
    compared = a.log.length;
    assert.deepEqual(b.snapshot(), a.snapshot(), `seed ${seed}, ${step}: every handle's data`);
    assert.deepEqual(b.server.subscribed, a.server.subscribed, `seed ${seed}, ${step}: the same repairs`);
    assert.deepEqual(b.server.unsubscribed, a.server.unsubscribed, `seed ${seed}, ${step}: the same repairs`);
    assert.deepEqual(b.server.afters, a.server.afters, `seed ${seed}, ${step}: each read acknowledges the same body`);
  };

  for (let step = 0; step < 24; step++) {
    bind();
    // One publication a step, or two: then a result made whole in the first can meet its edits in the second on one page, while its handle is still returning its first result.
    const bodies: [string, string, Record<string, unknown>][] = [];
    const fault = random(8);
    for (let round = 0, rounds = random(3) === 0 ? 2 : 1; round < rounds; round++) {
      const txids = [String(++txid)];
      const changed = new Set(queries.filter(() => random(3) !== 0));
      for (const q of changed) if (q.kind !== "value") q.rows = changeRows(random, q.rows, q.kind !== "rows", nextId);
      for (const q of changed) if (q.kind === "value") q.rows = random(4) ? [[String(nextId()), "z"]] : [];
      // Every subscription's body, in id order, some as aliases of an earlier one.
      const said = new Map<string, string>();
      const at = bodies.length;
      for (const [sub, w] of [...writers].sort(([x], [y]) => Number(x) - Number(y))) {
        let body: Record<string, unknown>;
        if (w.fresh || random(30) === 0) {
          w.fresh = false;
          body = w.writer.whole(w.q.rows.map((r) => r.slice()), txids);
        } else if (!changed.has(w.q) && random(2)) continue;
        else if (fault === 0 && random(2)) body = w.writer.next(w.q.rows.map((r) => r.slice()), txids, otherOrder(w.writer.rows, w.q.rows));
        else body = w.writer.next(w.q.rows.map((r) => r.slice()), txids);
        if (fault === 1 && random(3) === 0) body.digest = String(body.digest).replace(/:(.)/, (_, d) => `:${d === "0" ? "1" : "0"}`);
        // A digest of another count, which can be another length.
        if (fault === 5 && random(3) === 0) body.digest = String(body.digest).replace(/^\d+/, (count) => String(Number(count) + 1));
        if (fault === 2 && random(4) === 0 && typeof body.n === "number") {
          // A body missed: the worker wrote it, and this client never read it.
          body = w.writer.next(w.q.rows.map((r) => r.slice()), txids);
        }
        const s = String(seq++);
        const text = JSON.stringify({ ...body, n: undefined });
        const named = said.get(text);
        if (named && random(2)) bodies.push([s, "-2", { same: `${named} ${sub}:${body.n}` }]);
        else {
          bodies.push([s, sub, body]);
          said.set(text, s);
        }
      }
      if (fault === 3) for (const sub of writers.keys()) if (random(3) === 0) bodies.push([String(seq++), sub, { warning: { kind: "slow", ms: 1, message: "slow" } }]);
      // A notice for the channel, which no publication holds.
      if (fault === 4) bodies.push([String(seq++), "0", { waiting: { for: "transactions", seconds: 1, blockers: [] }, epoch: clients[0]!.server.epoch }]);
      // All but the last of the round continue its publication; an alias row's own `continues` says it of the last subscription it names.
      for (let i = at; i < bodies.length - 1; i++) bodies[i]![2].continues = true;
    }
    if (bodies.length === 0) continue;
    const rows: Page = bodies.map(([s, sub, body]) => [s, sub, JSON.stringify(body)]);
    const pages: Page[] = [];
    let from = 0;
    while (from < rows.length) {
      const to = from + 1 + random(rows.length - from);
      pages.push(rows.slice(from, to));
      from = to;
    }
    if (random(2)) pages[pages.length - 1]!.push([String(seq - 1), "-1", JSON.stringify({ serial: String(++serial), newest: String(txid), mask: "3", epoch: clients[0]!.server.epoch, told: 1, except: [] })]);
    // A read can return bodies an earlier read returned, which each client takes once.
    if (last.length && random(4) === 0) pages[0]!.unshift(...last.slice(random(last.length)));
    last = rows;
    await deliver(pages, `step ${step}`);
  }
  // The checks still held let go, as one more page would, one client after the other.
  for (const c of clients) {
    c.release("at the end");
    await settle();
  }
  assert.deepEqual(clients[1]!.log.slice(compared), clients[0]!.log.slice(compared), `seed ${seed}, at the end: every event, value and error`);
  assert.deepEqual(clients[1]!.snapshot(), clients[0]!.snapshot(), `seed ${seed}, at the end: every handle's data`);
  // Whether each reader outgrew the limit, by the sizes each path counted.
  const outgrown = async (c: Client) => {
    const out: unknown[] = [];
    for (const { name, it } of c.readers) {
      // A handle out only since the last checks were answered has had nothing for its reader yet.
      let read: unknown = [name, "nothing"];
      const next = it.next().then(
        (r) => (read = [name, r.done ? "done" : (r.value as { events: unknown[] }).events.length]),
        (e) => (read = [name, String((e as Error).message).slice(0, 40)]),
      );
      await Promise.race([next, settle()]);
      out.push(read);
    }
    return out;
  };
  assert.deepEqual(await outgrown(clients[1]!), await outgrown(clients[0]!), `seed ${seed}: the same readers outgrew their limit`);
  for (const c of clients) {
    c.server.close();
    await c.manager.end();
  }
}

test("each delivery leaves the same data, events and repairs on either path", async () => {
  const one = process.env.KYBER_DELIVERY_SEED;
  const seeds = one ? [Number(one)] : Array.from({ length: Number(process.env.KYBER_DELIVERY_SEEDS ?? 500) }, (_, i) => i + 1);
  // The worker's warnings reach the process, once a minute a subscription, and thousands of subscriptions come and go here.
  const listeners = process.listeners("warning");
  process.removeAllListeners("warning");
  // A limit some readers that never read outgrow, so that the sizes each path counts for a delivery are compared.
  faults.readerMaxBytes = 40_000;
  try {
    for (const seed of seeds) {
      const t = performance.now();
      await run(seed);
      if (process.env.KYBER_DELIVERY_TIMES) console.log(seed, Math.round(performance.now() - t));
    }
  } finally {
    delivery.fast = true;
    faults.readerMaxBytes = undefined;
    for (const l of listeners) process.on("warning", l);
  }
});

test("followSimple's edits are follow's wherever it makes them", () => {
  const random = randomFrom(11);
  let made = 0;
  for (let round = 0; round < 200_000; round++) {
    const n = random(12);
    const ids = Array.from({ length: n }, () => String(random(8)));
    const sigs = ids.map((id) => `${id}:${random(2)}`);
    // A result's own edits as the worker writes them, from the old rows to new ones: some removed, some added, and now and then one moved.
    const after = ids.map((id, i) => [id, sigs[i]!]).filter(() => random(4) !== 0);
    for (let k = random(4); k > 0; k--) {
      const id = String(random(8));
      after.splice(random(after.length + 1), 0, [id, `${id}:${random(2)}`]);
    }
    if (random(6) === 0 && after.length > 1) after.splice(random(after.length), 0, after.splice(random(after.length), 1)[0]!);
    const edits = workerEdits(
      ids.map((id, i) => [id, sigs[i]!]),
      after,
    );
    const read = script(edits, n)!;
    assert.ok(read);
    const addSigs = (read.added as Text[]).map((r) => r[1]!);
    const addIds = (read.added as Text[]).map((r) => r[0]!);
    const simple = followSimple(ids, sigs, read.gone, read.placed as Placed[], addIds, addSigs);
    if (simple === undefined) continue;
    made++;
    assert.deepEqual(simple, follow(ids, sigs, read.gone, read.placed, addIds, addSigs, after.length));
  }
  assert.ok(made > 50_000, `followSimple made ${made} of 200,000`);
});

test("a subscription keeps the latest thousand transactions named, each once, on either path", () => {
  const random = randomFrom(5);
  try {
    for (const fast of [false, true]) {
      delivery.fast = fast;
      const named = new Named(1000);
      // The same, kept the plain way: in the order each first came, the oldest dropped past a thousand.
      let latest: string[] = [];
      for (let i = 0; i < 20_000; i++) {
        if (random(5000) === 0) {
          named.clear();
          latest = [];
        }
        // Many repeats at first, while the set is full, then mostly new ones; one that went comes back as the newest.
        const t = String(random(i < 10_000 ? 1500 : 30_000));
        named.add(t);
        if (!latest.includes(t)) {
          latest.push(t);
          if (latest.length > 1000) latest.shift();
        }
        if (i % 97 === 0)
          for (let k = 0; k < 30; k++) {
            const q = String(random(30_000));
            assert.equal(named.has(q), latest.includes(q), `${fast ? "fast" : "before"}, after ${i + 1}: ${q}`);
          }
      }
      for (const t of latest) assert.ok(named.has(t));
    }
  } finally {
    delivery.fast = true;
  }
});
