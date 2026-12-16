// Deliveries that reorder or replace many rows, with no server: the same pages of the worker's (fake-link.ts) handed
// to three clients, one making every handle's edits by splices one at a time, one putting a list in its new order at
// once wherever a row moves (`atOnce`), and one by the cutoff between them, must leave every handle the same data, the
// same row objects, events, values and queued batches, each the expected result's. Results of 1, 10, 50 and 600
// rows, shuffled, reversed, rotated, moved a little way and far, replaced in place a few at a time and many, with rows
// added and removed among them; keys by id, by a key that repeats, by key columns, and none, rows of the same content
// repeated; a reader of batches and one of events that read only at the end; a caller's own change to `data`; a body
// with a wrong digest, whose subscription is made again and reads the same result.
import assert from "node:assert/strict";
import { describe, test } from "node:test";
import type { Field } from "../src/client.ts";
import { atOnce } from "../src/diff.ts";
import { type LiveBatch, type LiveEvent, LiveManager, type LiveQuery, type Statement } from "../src/live.ts";
import { fakeServer, type FakeServer, type Text, Writer } from "./fake-link.ts";
import { randomFrom } from "./helpers.ts";

type Row = { id: number; v: string | null };

const COLS: [string, number][] = [["id", 23], ["v", 25]];

/** The cutoff the driver ships with. */
const CUTOFF = atOnce.past;

function decodeRows(rows: (string | null)[][], fields: Field[]): Row[] {
  return rows.map((r) => ({ id: Number(r[fields.findIndex((f) => f.name === "id")]), v: r[fields.findIndex((f) => f.name === "v")] ?? null }));
}

/** A reader's next item, which must come within a few seconds. */
async function within<T>(it: AsyncIterator<T>, what: string): Promise<IteratorResult<T>> {
  let timer: NodeJS.Timeout | undefined;
  try {
    return await Promise.race([it.next(), new Promise<never>((_, reject) => (timer = setTimeout(() => reject(new Error(`No ${what} within 5 s`)), 5000)))]);
  } finally {
    clearTimeout(timer);
  }
}

/** Lets every chain of promises and immediates the client started run to its end. */
async function settle(): Promise<void> {
  for (let i = 0; i < 2; i++) await new Promise((r) => setImmediate(r));
}

/** A handle of one of the statements, and what it was given: by key function, by key columns, or by content. */
type Plan = { name: string; text: string; columns: boolean; key?: (row: Row) => unknown };

const PLANS: Plan[] = [
  { name: "by id", text: "select 1", columns: false, key: (r) => r.id },
  { name: "by a key that repeats", text: "select 1", columns: false, key: (r) => r.id % 3 },
  { name: "by content", text: "select 1", columns: false },
  { name: "by key columns", text: "select 2", columns: true },
  { name: "by id, its data changed by its caller", text: "select 2", columns: true, key: (r) => r.id },
];

/** One client and what its handles saw, each row object numbered as it was first seen, so that clients' identities compare. */
class Client {
  readonly server: FakeServer = fakeServer();
  readonly manager = new LiveManager(this.server.link);
  readonly log: unknown[] = [];
  readonly lives: LiveQuery<Row[]>[] = [];
  /** The worker's writer of each subscription by its id, and whether it writes a whole result next, as for one made again. */
  readonly writers = new Map<string, { writer: Writer; whole: boolean }>();
  /** The number of the next body it is handed. */
  seq = 1;
  readonly events: AsyncIterator<LiveEvent<Row[]>>[] = [];
  readonly batches: AsyncIterator<LiveBatch<Row[]>>[] = [];
  #ids = new WeakMap<object, number>();
  #next = 1;

  /** Its `atOnce.past`, set around each delivery it is handed. */
  readonly past: number;

  constructor(past: number) {
    this.past = past;
  }

  /** A row by its number and its values. */
  id(x: unknown): unknown {
    if (x === null || typeof x !== "object") return x;
    let n = this.#ids.get(x);
    if (n === undefined) this.#ids.set(x, (n = this.#next++));
    return [n, (x as Row).id, (x as Row).v];
  }

  async watch(plan: Plan, h: number, source: object): Promise<void> {
    const statement: Statement<Row[]> = { text: plan.text, params: [], decode: decodeRows, source, rowwise: true, ...(plan.columns ? { key: ["id"] } : {}) } as never;
    const event = (e: LiveEvent<Row[]>) => {
      const { kind, txids, ...rest } = e as unknown as Record<string, unknown> & { kind: string; txids: string[] };
      const out: Record<string, unknown> = { name: plan.name, kind, keys: Object.keys(e), txids: [...txids] };
      for (const [k, v] of Object.entries(rest)) out[k] = k === "row" || k === "previous" ? this.id(v) : k === "key" ? JSON.stringify(v) : v;
      this.log.push(out);
    };
    const live = (await this.manager.subscribe(statement, {
      ...(plan.key ? { key: plan.key } : {}),
      onAdded: event,
      onChanged: event,
      onRemoved: event,
      onValue: (v: Row[]) => this.log.push({ name: plan.name, value: v.map((r) => this.id(r)) }),
      onError: (e: unknown) => this.log.push({ name: plan.name, error: String((e as Error).message) }),
    } as never)) as LiveQuery<Row[]>;
    this.lives[h] = live;
    this.events[h] = live[Symbol.asyncIterator]();
    this.batches[h] = live.batches()[Symbol.asyncIterator]();
  }

  /** Every handle's data now, each row by its number, and its counts. */
  snapshot(): unknown {
    return this.lives.map((live) => ({ status: live.status, runs: live.runCount, repairs: live.repairCount, data: live.data.map((r) => this.id(r)) }));
  }
}

/** The next result: rows shuffled, reversed, rotated, moved, replaced, added and removed, some content repeated. */
function nextRows(random: (n: number) => number, rows: Text[], step: number, nextId: () => number): Text[] {
  const out = rows.slice();
  const v = () => ["a", "b", "c", null][random(4)]!;
  switch (random(9)) {
    case 0:
      for (let i = out.length - 1; i > 0; i--) {
        const j = random(i + 1);
        [out[i], out[j]] = [out[j]!, out[i]!];
      }
      break;
    case 1:
      out.reverse();
      break;
    case 2:
      // Rotated either way: every row a step, which the worker sends as a move per row.
      if (random(2)) out.push(...out.splice(0, 1));
      else out.unshift(...out.splice(out.length - 1, 1));
      break;
    case 3:
      // Rows moved a little way, and one far.
      for (let k = 1 + random(40); k > 0 && out.length > 1; k--) {
        const a = random(out.length);
        out.splice(Math.min(out.length - 1, Math.max(0, a + random(9) - 4)), 0, ...out.splice(a, 1));
      }
      if (out.length > 1) out.splice(random(out.length), 0, ...out.splice(random(out.length), 1));
      break;
    case 4:
      // Rows changed where they stand: a few, or many.
      for (let k = random(2) ? 1 + random(3) : Math.ceil(out.length / 3); k > 0 && out.length > 0; k--) {
        const at = random(out.length);
        out[at] = [out[at]![0]!, `${step}:${k}`];
      }
      break;
    case 5: {
      // The leaders: every third row to the front, in their order.
      const lead = out.filter((_, i) => i % 3 === step % 3);
      const rest = out.filter((_, i) => i % 3 !== step % 3);
      out.splice(0, out.length, ...lead, ...rest);
      break;
    }
    case 6:
      // A row of the same content as another, added beside rows that change.
      if (out.length > 0) out.splice(random(out.length + 1), 0, out[random(out.length)]!.slice());
      for (let k = random(4); k > 0 && out.length > 0; k--) out[random(out.length)] = [String(nextId()), v()];
      break;
    default:
      // Shuffled, with rows added, removed and changed among them.
      for (let i = out.length - 1; i > 0; i--) {
        const j = random(i + 1);
        [out[i], out[j]] = [out[j]!, out[i]!];
      }
      for (let k = random(1 + (out.length >> 2)); k > 0 && out.length > 0; k--) out.splice(random(out.length), 1);
      for (let k = random(1 + (out.length >> 2)); k > 0; k--) out.splice(random(out.length + 1), 0, [String(nextId()), v()]);
      for (let k = random(1 + (out.length >> 3)); k > 0 && out.length > 0; k--) {
        const at = random(out.length);
        out[at] = [out[at]![0]!, v()];
      }
  }
  return out;
}

async function run(n: number, seed: number): Promise<void> {
  const random = randomFrom(seed);
  let id = 100000;
  const nextId = () => id++;
  const start: Text[] = Array.from({ length: n }, (_, i) => [String(i), ["a", "b", null][i % 3]!]);
  let rows = start;
  const clients = [new Client(Infinity), new Client(CUTOFF), new Client(-1)];
  let compared = 0;
  // The results each handle's batches hold, in order.
  const batches: Row[][][] = PLANS.map(() => []);
  const fields = COLS.map(([name, type]) => ({ name, type, table: 0, column: 0 }));
  /** Hands a client the next result, as its own cutoff makes it: whole to a subscription made again, and with a wrong digest in the first body where `wrong` says. */
  const deliver = async (c: Client, txids: string[], wrong: boolean) => {
    for (const s of c.server.subscribed) if (!c.writers.has(s.id)) c.writers.set(s.id, { writer: new Writer(COLS), whole: true });
    const page: [string, string, string][] = [];
    for (const [id, w] of c.writers) {
      if (c.server.unsubscribed.includes(id)) continue;
      const body = w.whole ? w.writer.whole(rows.map((r) => r.slice()), txids) : w.writer.next(rows.map((r) => r.slice()), txids);
      w.whole = false;
      if (wrong && page.length === 0) body.digest = String(body.digest).replace(/:(.)/, (_, d: string) => `:${d === "0" ? "1" : "0"}`);
      page.push([String(c.seq++), id, JSON.stringify(body)]);
    }
    atOnce.past = c.past;
    try {
      await c.server.reading();
      c.server.page(page);
      await settle();
    } finally {
      atOnce.past = CUTOFF;
    }
  };
  for (let step = 0; step < 14; step++) {
    const last = JSON.stringify(rows);
    // At step 7 the first subscription's body has a wrong digest, so it is made again, and its whole result at step 8 is the same as the last: a result read again with nothing changed.
    if (step !== 7 && step !== 8) rows = nextRows(random, rows, step, nextId);
    // A result the same as the last is no delivery, so no batch, but for a result read again.
    if (JSON.stringify(rows) !== last) for (const b of batches) b.push(decodeRows(rows, fields));
    else if (step === 8) PLANS.forEach((p, h) => p.text === "select 1" && batches[h]!.push(decodeRows(rows, fields)));
    const txids = [String(5000 + step)];
    for (const c of clients) {
      if (step === 0) {
        // Two statements, so two subscriptions, each written by its own writer; and the first change comes as soon as the listener reads again, before the handles are out, which hold it.
        const source = {};
        const waiting = PLANS.map((p, h) => c.watch(p, h, source));
        await settle();
        await c.server.reading();
        assert.deepEqual(
          c.server.subscribed.map((s) => s.query),
          ["select 1", "select 2"],
        );
        for (const s of c.server.subscribed) c.writers.set(s.id, { writer: new Writer(COLS), whole: false });
        c.server.page([...c.writers].map(([id, w]) => [String(c.seq++), id, JSON.stringify(w.writer.whole(start.map((r) => r.slice())))] as [string, string, string]));
        await Promise.all(waiting);
        assert.ok(c.lives.every((live) => (live as unknown as { opening: unknown }).opening !== undefined), "the handles are not out yet");
      }
      await deliver(c, txids, step === 7);
      if (step === 7) {
        await settle();
        assert.equal(c.server.subscribed.length, 3, "the first subscription is made again");
      }
      // A caller's own row in place of one of its handle's, and later one more row of its own, which the next delivery gives back.
      const mine = c.lives[4]!;
      if (step === 3 && mine.data.length > 0) mine.data[Math.floor(mine.data.length / 2)] = { id: -1, v: "mine" };
      if (step === 9) mine.data.push({ id: -2, v: "mine" });
    }
    const [base, ...rest] = clients as [Client, ...Client[]];
    for (const c of rest) {
      assert.deepEqual(c.log.slice(compared), base.log.slice(compared), `${n} rows, seed ${seed}, step ${step}: by splices, and ${c.past === CUTOFF ? "by the cutoff" : "at once"}, every event and value`);
      assert.deepEqual(c.snapshot(), base.snapshot(), `${n} rows, seed ${seed}, step ${step}: every handle's data`);
    }
    for (const live of base.lives.slice(0, 4)) assert.deepEqual(live.data, decodeRows(rows, fields), `${n} rows, seed ${seed}, step ${step}: the result`);
    compared = base.log.length;
  }
  assert.deepEqual(
    clients[0]!.lives.map((live) => live.repairCount),
    [1, 1, 1, 0, 0],
  );
  // The readers that read nothing until now: each batch the result as it was delivered, each event as it came, alike on every client.
  const read = async (c: Client) => {
    const out: unknown[] = [];
    for (let h = 0; h < c.lives.length; h++) {
      const values: unknown[] = [];
      for (let k = 0; k < batches[h]!.length; k++) {
        const b = await within(c.batches[h]!, `batch ${k} of handle ${h}`);
        assert.equal(b.done, false);
        values.push((b.value as LiveBatch<Row[]>).value.map((r) => c.id(r)));
        if (h < 4) assert.deepEqual((b.value as LiveBatch<Row[]>).value, batches[h]![k], `${n} rows, seed ${seed}: handle ${h}'s batch ${k} is the result it delivered`);
      }
      const events: unknown[] = [];
      const count = c.log.filter((l) => (l as { kind?: string }).kind !== undefined && (l as { name: string }).name === PLANS[h]!.name).length;
      for (let k = 0; k < count; k++) {
        const e = await within(c.events[h]!, `event ${k} of handle ${h}`);
        events.push([(e.value as LiveEvent<Row[]>).kind, c.id((e.value as { row?: unknown }).row)]);
      }
      out.push({ values, events });
    }
    return out;
  };
  const [base, ...rest] = clients as [Client, ...Client[]];
  const want = await read(base);
  for (const c of rest) assert.deepEqual(await read(c), want, `${n} rows, seed ${seed}: the queued batches and events`);
  for (const c of clients) {
    for (const live of c.lives) await live.close();
    c.server.close();
    await c.manager.end();
  }
}

describe("deliveries that reorder or replace many rows", () => {
  for (const n of [1, 10, 50, 600])
    test(`${n} rows: by splices, at once and by the cutoff, the same data, objects, events, values and queued batches, each the result's`, async () => {
      for (let seed = 1; seed <= (n >= 600 ? 4 : 12); seed++) await run(n, seed * 7919 + n);
    });
});
