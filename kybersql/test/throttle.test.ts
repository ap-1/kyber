// kyber.throttle: a live query delivers at most once a tick of its throttle, with every commit since its last delivery, and
// a commit after a quiet tick at once. The worker holds the query until its tick (query_due in extension/src/worker.c);
// on a server whose worker does not, the client holds the deliveries (faults.unthrottled). A database of its own.
import assert from "node:assert/strict";
import { after, afterEach, before, describe, test } from "node:test";
import { faults, type LiveBatch } from "../src/live.ts";
import { Postgres } from "./reference/index.ts";
import { dropWithWorker, liveSkip, sleep } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await liveSkip(url);

type Row = { id: number; v: number };

describe("kyber.throttle", { skip }, () => {
  const name = "kyber_test_throttle";
  const at = () => Object.assign(new URL(url!), { pathname: `/${name}` }).href;
  const admin = new Postgres(url!, { max: 1 });
  const sql = new Postgres(at(), { max: 4 });
  const server = async () => JSON.parse(((await sql.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s) as { plans: number; queries: number };
  /** A write in a transaction of its own, and the transaction's id. */
  const write = async (id: number) => ((await sql.query<{ x: string }>("update t set v = v + 1 where id = $1 returning pg_current_xact_id()::text as x", [id])) as [{ x: string }])[0].x;

  before(async () => {
    await dropWithWorker(admin, name);
    await admin.query(`create database ${name} template template0`);
    await sql.query("create extension kyber");
    await sql.query("create table t (id int primary key, v int not null)");
    await sql.query("insert into t select g, 0 from generate_series(1, 20) g");
  });
  afterEach(() => {
    faults.unthrottled = undefined;
  });
  after(async () => {
    try {
      await sql.end();
      await dropWithWorker(admin, name);
    } finally {
      await admin.end();
    }
  });

  /** A live query's batches as they arrive, each with when it came. */
  const record = (live: { batches(): AsyncIterable<LiveBatch<Row[]>> }) => {
    const seen: { at: number; batch: LiveBatch<Row[]> }[] = [];
    void (async () => {
      for await (const batch of live.batches()) seen.push({ at: Date.now(), batch });
    })();
    return seen;
  };

  for (const side of ["worker", "client"] as const) {
    describe(side === "worker" ? "held by the worker" : "held by the client, on a server whose worker does not throttle", () => {
      test("a burst is delivered once a tick, each delivery the net change with every commit it covers", async () => {
        faults.unthrottled = side === "client" || undefined;
        const text = "select id, v from t where id <= 5 order by id";
        await using throttled = await sql.watch<Row>(text, [], { throttle: 200, share: false, key: (r) => r.id });
        await using plain = await sql.watch<Row>(text, [], { share: false });
        const slow = record(throttled);
        const fast = record(plain);
        const xids: string[] = [];
        const started = Date.now();
        for (let i = 0; i < 40; i++) {
          xids.push(await write((i % 5) + 1));
          await sleep(15);
        }
        await throttled.sync();
        await plain.sync();
        const elapsed = Date.now() - started;
        assert.deepEqual(throttled.data, plain.data);
        assert.deepEqual(throttled.data.map((r) => r.v), plain.data.map((r) => r.v));
        // Every transaction is named by some delivery, the throttled one's as the other's.
        const named = new Set(slow.flatMap((s) => s.batch.txids));
        for (const x of xids) assert.ok(named.has(x), `transaction ${x} was named by no throttled delivery`);
        // At most one a tick: the ticks the burst spanned, and the one sync() may have found after it.
        const ticks = Math.ceil(elapsed / 200) + 2;
        assert.ok(slow.length <= ticks, `${slow.length} throttled deliveries in ${elapsed} ms, more than ${ticks} ticks of 200 ms`);
        assert.ok(slow.length < fast.length / 2, `${slow.length} throttled deliveries against ${fast.length}`);
        // A row changed several times within a tick is one event, not one per commit.
        assert.ok(slow.some((s) => s.batch.txids.length > 1));
        for (const s of slow) assert.ok(s.batch.events.length <= 5, `${s.batch.events.length} events for five rows, each a row's change`);
      });

      test("commits after a delivered one wait for the next tick, which comes with no further commit", async () => {
        faults.unthrottled = side === "client" || undefined;
        await using live = await sql.watch<Row>("select id, v from t where id = 6", [], { throttle: 600, share: false });
        const seen = record(live);
        const base = live.data[0]!.v;
        // The first after a quiet tick goes at once; wait for it, so that the next two fall in its tick. Ticks are multiples of
        // the throttle on the server's clock, this machine's: the first is written as one begins, so its tick has time left.
        await sleep(650);
        while (Date.now() % 600 > 20) await sleep(Math.max(1, 600 - (Date.now() % 600)));
        const first = await write(6);
        for (let t = 0; t < 100 && live.data[0]!.v < base + 1; t++) await sleep(5);
        assert.equal(live.data[0]!.v, base + 1);
        const held = [await write(6), await write(6)];
        await sleep(30);
        assert.equal(live.data[0]!.v, base + 1, "the commits after it were delivered within its tick");
        for (let t = 0; t < 400 && live.data[0]!.v < base + 3; t++) await sleep(5);
        assert.equal(live.data[0]!.v, base + 3, "the held commits did not come at the next tick");
        const last = seen.at(-1)!.batch;
        assert.deepEqual([...last.txids].sort(), [...held].sort());
        assert.ok(seen.some((s) => s.batch.txids.includes(first)));
      });

      test("sync() and awaitTxId() wait for the tick, then show the commits", async () => {
        faults.unthrottled = side === "client" || undefined;
        await using live = await sql.watch<Row>("select id, v from t where id = 7", [], { throttle: 1000, share: false });
        const base = live.data[0]!.v;
        await sleep(1050);
        await write(7);
        for (let t = 0; t < 100 && live.data[0]!.v < base + 1; t++) await sleep(5);
        await write(7);
        const started = Date.now();
        await live.sync();
        assert.equal(live.data[0]!.v, base + 2);
        assert.ok(Date.now() - started < 2000, `sync() took ${Date.now() - started} ms`);
        const x = await write(7);
        await live.awaitTxId(x);
        assert.equal(live.data[0]!.v, base + 3);
      });
    });
  }

  test("a client tick ends by the clock, not an early timer, a wait or a joining handle", async (t) => {
    faults.unthrottled = true;
    const watch = () => sql.watch<Row>("select id, v from t where id = 12", [], { throttle: 200 });
    await using live = await watch();
    const base = live.data[0]!.v;
    const seen = record(live);
    // Even after the timer's five milliseconds pass, the clock still reads the same tick.
    let now = (Math.floor(Date.now() / 200) + 1) * 200 - 5;
    t.mock.method(Date, "now", () => now);
    const first = await write(12);
    await live.sync();
    assert.equal(live.data[0]!.v, base + 1);
    const second = await write(12);
    await assert.rejects(live.sync({ timeout: 50 }), /did not catch up within 50 ms/);
    await live.awaitTxId(first);
    const joining = watch();
    t.after(async () => {
      now += 5;
      await (await joining).close();
    });
    await assert.rejects(live.awaitTxId(second, { timeout: 50 }), /did not catch up within 50 ms/);
    assert.equal(live.data[0]!.v, base + 1);
    const waits = [live.sync(), live.awaitTxId(second)];
    now += 5;
    await Promise.all(waits);
    assert.equal((await joining).initialData[0]!.v, base + 2);
    assert.deepEqual(seen.map(({ batch }) => batch.txids), [[first], [second]]);
  });

  test("closing a subscription releases a wait for its client tick", async (t) => {
    faults.unthrottled = true;
    await using live = await sql.watch<Row>("select id, v from t where id = 13", [], { throttle: 1000 });
    const now = Date.now();
    t.mock.method(Date, "now", () => now);
    await write(13);
    await live.sync();
    const x = await write(13);
    await assert.rejects(live.sync({ timeout: 50 }), /did not catch up within 50 ms/);
    const waiting = assert.rejects(live.awaitTxId(x), /closed/);
    await live.close();
    await waiting;
  });

  test("live queries of one statement with other throttles are other queries, on one plan", async () => {
    const text = "select id, v from t where id = $1";
    await using a = await sql.watch<Row>(text, [8], { throttle: 100 });
    const before = await server();
    await using b = await sql.watch<Row>(text, [8], { throttle: 250 });
    await using c = await sql.watch<Row>(text, [8]);
    await write(8);
    await Promise.all([a.sync(), b.sync(), c.sync()]);
    const now = await server();
    assert.equal(now.queries, before.queries + 2);
    assert.equal(now.plans, before.plans);
    assert.deepEqual(a.data, c.data);
    assert.deepEqual(b.data, c.data);
  });

  test("handles with one throttle share a subscription, and with another do not", async () => {
    const text = "select id, v from t where id = 9";
    await using a = await sql.watch<Row>(text, [], { throttle: 100 });
    const before = await server();
    await using b = await sql.watch<Row>(text, [], { throttle: 100 });
    assert.equal((await server()).queries, before.queries);
    await using c = await sql.watch<Row>(text, [], { throttle: 300 });
    assert.equal((await server()).queries, before.queries + 1);
    await write(9);
    await Promise.all([a.sync(), b.sync(), c.sync()]);
    assert.deepEqual(a.data, b.data);
    assert.deepEqual(a.data, c.data);
  });

  test("a throttle that is no time from 0 to 60 s is refused", async () => {
    for (const throttle of [-1, 1.5, 60_001, Number.NaN])
      await assert.rejects(sql.watch("select 1 as one", [], { throttle }), (e: Error) => e instanceof TypeError && /throttle/.test(e.message), String(throttle));
    for (const value of ["abc", "-5", "61s"])
      await assert.rejects(sql.query("select kyber.subscribe(1, 'select 1', null, array['kyber.throttle', $1])", [value]), (e: { code?: string; message?: string }) => e.code === "22023" && /kyber\.throttle/.test(e.message ?? ""), value);
  });

  test("a session's kyber.throttle is the subscription's, as the same throttle in its settings is", async () => {
    const raw = new Postgres(at(), { max: 1 });
    try {
      const before = await server();
      const text = "select id, v from t where id = 11";
      await raw.query("set kyber.throttle = '150ms'");
      await raw.query("select kyber.subscribe(424242, $1, null, array['TimeZone', 'UTC'])", [text]);
      await raw.query("reset kyber.throttle");
      await raw.query("select kyber.subscribe(424242, $1, null, array['TimeZone', 'UTC', 'kyber.throttle', '150'])", [text]);
      await raw.query("select kyber.subscribe(424242, $1, null, array['TimeZone', 'UTC'])", [text]);
      let now = await server();
      for (let t = 0; t < 200 && now.queries < before.queries + 2; t++) now = (await sleep(10), await server());
      await sleep(100);
      now = await server();
      // The first two are one query, throttled; the third, unthrottled, another.
      assert.equal(now.queries, before.queries + 2);
    } finally {
      await raw.end();
    }
  });
});
