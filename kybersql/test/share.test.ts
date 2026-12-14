// Live queries of one client with the same statement, parameters and identity share one subscription, and each handle is still its own: its data, events, readers, counts and end. A database of its own, whose worker these tests restart.
import assert from "node:assert/strict";
import { after, before, beforeEach, describe, test } from "node:test";
import { liveChannel, LiveError, type LiveQuery, type LiveTrace, postgres, type RowEvent, type StandardQueryV1 } from "../src/index.ts";
import { Postgres } from "./reference/index.ts";
import { faults } from "../src/live.ts";
import { dropWithWorker, liveSkip, sleep } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await liveSkip(url);
const dbUrl = (name: string) => Object.assign(new URL(url!), { pathname: `/${name}` }).href;

type Message = { id: number; body: string };

function gate() {
  let resolve!: () => void;
  const promise = new Promise<void>((r) => (resolve = r));
  return { promise, resolve };
}

/** A Standard Query of one room's messages, as a query library would make it. */
type Room = StandardQueryV1<{ room: number }, Message[], "postgres"> & { readonly "~standard": { readonly query: { readonly cardinality: "many"; readonly ordered: true } } };
const roomQuery = (): Room =>
  ({
    "~standard": {
      version: 1,
      vendor: "test",
      query: {
        dialect: "postgres",
        text: "select id, body from chat where room = $1 order by id",
        encode: (input: unknown) => [String((input as { room: number }).room)],
        decode: (rows: readonly (readonly (string | null)[])[]) => rows.map(([id, body]) => ({ id: Number(id), body: body! })),
        cardinality: "many",
        key: ["id"],
        ordered: true,
      },
    },
  }) as unknown as Room;

describe("live queries shared within a client", { skip }, () => {
  const admin = new Postgres(url!, { max: 1 });
  let db: Postgres;
  const server = async () => JSON.parse((await db.query<{ s: string }>("select kyber.server() as s"))[0]!.s) as { subscriptions: number; queries: number; worker: number; reruns: number };
  /** Waits for the worker to hold this many subscriptions: an unsubscribe reaches it between the records it decodes. */
  const subscriptions = async (n: number) => {
    for (let t = 0; t < 500; t++) {
      if ((await server()).subscriptions === n) return;
      await sleep(10);
    }
    assert.equal((await server()).subscriptions, n);
  };
  const text = "select id, body from chat where room = $1 order by id";

  /** Wait for an event-only consumer's initial result without introducing a second live query. */
  function starting() {
    const ready = gate();
    const listen = (event: unknown) => {
      if ((event as LiveTrace).event === "start") ready.resolve();
    };
    liveChannel.subscribe(listen);
    return { ready: ready.promise, [Symbol.dispose]() { liveChannel.unsubscribe(listen); } };
  }

  before(async () => {
    await dropWithWorker(admin, "kyber_test_share");
    await admin.query("create database kyber_test_share");
    db = new Postgres(dbUrl("kyber_test_share"), { max: 6 });
    await db.query("create extension kyber");
    await db.query("create table chat (id int primary key, room int not null, body text not null)");
    await db.query("create role kyber_test_share_reader");
    await db.query("grant select on chat to kyber_test_share_reader");
    await db.query("grant kyber_test_share_reader to current_user");
  });
  beforeEach(async () => {
    await db.query("delete from chat");
    await db.query("insert into chat values (1, 1, 'a'), (2, 1, 'b'), (3, 2, 'c')");
  });
  after(async () => {
    await db.end();
    await dropWithWorker(admin, "kyber_test_share");
    await admin.query("drop role if exists kyber_test_share_reader");
    await admin.end();
  });

  test("watches of one statement, parameters and identity are one subscription, and each handle has its own rows and events", async () => {
    const a: RowEvent<Message>[] = [];
    const b: RowEvent<Message>[] = [];
    const [one, two] = await Promise.all([
      db.watch<Message>(text, [1], { key: (r) => r.id, onAdded: (e) => a.push(e), onChanged: (e) => a.push(e) }),
      db.watch<Message>(text, [1], { key: (r) => r.id, onAdded: (e) => b.push(e), onChanged: (e) => b.push(e) }),
    ]);
    await subscriptions(1);
    assert.deepEqual(one.data, [{ id: 1, body: "a" }, { id: 2, body: "b" }]);
    assert.deepEqual(two.data, one.data);
    assert.notEqual(one.data, two.data);
    assert.notEqual(one.data[0], two.data[0]);
    assert.ok(Object.isFrozen(one.initialData) && Object.isFrozen(two.initialData));
    // One caller's change to its own rows reaches nobody else's.
    one.data[0]!.body = "mine";
    one.data.push({ id: 99, body: "mine" });
    await db.query("insert into chat values (4, 1, 'd')");
    await Promise.all([one.sync(), two.sync()]);
    await db.query("update chat set body = 'B' where id = 2");
    await Promise.all([one.sync(), two.sync()]);
    assert.deepEqual(two.data, [{ id: 1, body: "a" }, { id: 2, body: "B" }, { id: 4, body: "d" }]);
    assert.deepEqual(a.map((e) => e.kind), ["added", "changed"]);
    assert.deepEqual(b.map((e) => e.kind), ["added", "changed"]);
    assert.notEqual(a[0]!.row, b[0]!.row);
    assert.deepEqual(a[0]!.row, b[0]!.row);
    // The row a change replaced is the one that handle held, untouched by the other's edits.
    assert.deepEqual((a[1] as { previous: Message }).previous, { id: 2, body: "b" });
    assert.deepEqual((b[1] as { previous: Message }).previous, { id: 2, body: "b" });
    assert.notEqual((a[1] as { previous: Message }).previous, (b[1] as { previous: Message }).previous);
    assert.equal(one.runCount, two.runCount);
    await one.close();
    assert.equal(one.status, "closed");
    assert.equal(two.status, "live");
    await subscriptions(1);
    await db.query("insert into chat values (5, 1, 'e')");
    await two.sync();
    assert.equal(two.data.length, 4);
    await two.close();
    await subscriptions(0);
  });

  test("a handle that joins a live subscription starts from a result as new as itself", async () => {
    const first = await db.watch<Message>(text, [1], { key: (r) => r.id });
    // The listener held back, so that what the first handle holds when the second comes is older than a commit before it.
    let open!: () => void;
    faults.listen = () => new Promise<void>((r) => (open = r));
    await sleep(200);
    await db.query("insert into chat values (6, 1, 'f')");
    assert.deepEqual(first.data.map((r) => r.id), [1, 2]);
    const added: Message[] = [];
    const second = await db.watch<Message>(text, [1], { key: (r) => r.id, onAdded: (e) => added.push(e.row) });
    faults.listen = undefined;
    open();
    await subscriptions(1);
    assert.deepEqual(second.initialData.map((r) => r.id), [1, 2, 6]);
    assert.deepEqual(second.data.map((r) => r.id), [1, 2, 6]);
    assert.equal(second.runCount, 1);
    assert.equal(second.repairCount, 0);
    await db.query("insert into chat values (7, 1, 'g')");
    await second.sync();
    assert.deepEqual(added.map((r) => r.id), [7]);
    assert.equal(second.runCount, 2);
    await first.sync();
    assert.deepEqual(first.data.map((r) => r.id), [1, 2, 6, 7]);
    assert.ok(first.runCount > second.runCount || first.runCount === second.runCount + 1);
    await Promise.all([first.close(), second.close()]);
    await subscriptions(0);
  });

  test("leaving both loops on a reserved query closes only the stream's watch", { timeout: 15000 }, async () => {
    await using sql = postgres(dbUrl("kyber_test_share"));
    const reserved = await sql.reserve();
    try {
      const q = reserved<Message[]>`select id, body from chat where room = 1 order by id`;
      await using live = await q.watch();
      const fromHandle = (async () => {
        for await (const e of live) return e;
      })();
      using start = starting();
      const fromQuery = (async () => {
        for await (const e of q.changes()) return e;
      })();
      await start.ready;
      await subscriptions(1);
      await db.query("insert into chat values (4, 1, 'd')");
      const [a, b] = await Promise.all([fromHandle, fromQuery]);
      assert.deepEqual(a?.row, { id: 4, body: "d" });
      assert.deepEqual(a, b);
      await db.query("insert into chat values (5, 1, 'e')");
      await live.sync();
      assert.deepEqual(live.data.map((r) => r.id), [1, 2, 4, 5]);
    } finally {
      reserved.release();
    }
    await subscriptions(0);
  });

  test("a late watch catches up to a change stream even with the listener stopped", { timeout: 30000 }, async () => {
    await using sql = postgres(dbUrl("kyber_test_share"));
    const q = sql<Message[]>`select id, body from chat where room = ${1} order by id`;
    const key = (row: Message) => row.id;
    using start = starting();
    const events = q.changes({ key })[Symbol.asyncIterator]();
    const first = events.next();
    await start.ready;
    const paused = gate();
    const resume = gate();
    faults.listen = () => {
      paused.resolve();
      return resume.promise;
    };
    try {
      await paused.promise;
      await db.query("insert into chat values (4, 1, 'd')");
      const before = await server();
      const seen: number[][] = [];
      await using watch = await q.watch({ key, onValue: (rows) => seen.push(rows.map((r) => r.id)) });
      await watch.sync();
      assert.equal((await first).value.row.id, 4);
      assert.deepEqual(watch.initialData.map((r) => r.id), [1, 2, 4]);
      assert.deepEqual(seen, []);
      const caught = await server();
      await using late = await q.watch({ key });
      const changes = late[Symbol.asyncIterator]();
      await subscriptions(1);
      assert.equal(before.subscriptions, 1);
      assert.deepEqual(late.initialData, watch.data);
      assert.equal(late.runCount, 1);
      assert.equal(typeof caught.reruns, "number");
      assert.equal((await server()).reruns, caught.reruns);
      await db.query("insert into chat values (5, 1, 'e')");
      await late.sync();
      assert.equal((await changes.next()).value.row.id, 5);
      assert.deepEqual(seen, [[1, 2, 4, 5]]);
      await watch.close();
      await events.return!();
      await db.query("insert into chat values (6, 1, 'f')");
      await late.sync();
      assert.equal((await changes.next()).value.row.id, 6);
      assert.equal(seen.length, 1);
      assert.equal(late.repairCount, 0);
    } finally {
      faults.listen = undefined;
      resume.resolve();
      await events.return!();
    }
    await subscriptions(0);
  });

  test("concurrent joins partition a run of commits into one seed and its exact suffix", { timeout: 30000 }, async () => {
    await using sql = postgres(dbUrl("kyber_test_share"));
    const q = sql<Message[]>`select id, body from chat where room = 1 and id >= 10 order by id`;
    const readers: Promise<LiveQuery<Message[]>>[] = [];
    const histories: number[][] = [];
    const additions: number[][] = [];
    const delivered: number[] = [];
    await using first = await q.watch({ onValue: (rows) => delivered.push(rows.length) });
    using start = starting();
    const streamed = (async () => {
      const ids: number[] = [];
      for await (const e of q.changes()) {
        assert.equal(e.kind, "added");
        ids.push(e.row.id);
        if (e.row.id === 34) break;
      }
      return ids;
    })();
    await start.ready;
    try {
      for (let i = 0; i < 24; i++) {
        const write = db.query("insert into chat values ($1, 1, 'x')", [10 + i]);
        const sizes: number[] = [];
        const ids: number[] = [];
        histories.push(sizes);
        additions.push(ids);
        readers.push(q.watch({ onValue: (rows) => sizes.push(rows.length) }), q.watch({ onAdded: (e) => ids.push(e.row.id) }));
        await write;
      }
      const handles = await Promise.all(readers);
      await db.query("insert into chat values (34, 1, 'last')");
      await first.sync();
      await Promise.all(handles.map((h) => h.sync()));
      await subscriptions(1);
      const expected = Array.from({ length: 25 }, (_, j) => j + 10);
      assert.deepEqual(await streamed, expected);
      for (const [i, h] of handles.entries()) {
        const round = Math.floor(i / 2);
        const seed = h.initialData.length;
        assert.ok(seed >= round && seed <= 24);
        assert.deepEqual(h.initialData.map((r) => r.id), expected.slice(0, seed));
        // One delivery may cover several commits. Every row still belongs to exactly one side of the join.
        if (i % 2) assert.deepEqual(additions[round], expected.slice(seed));
        else assert.deepEqual(histories[round], delivered.filter((size) => size > seed));
        assert.deepEqual(h.data.map((r) => r.id), expected);
        assert.equal(h.repairCount, 0);
      }
    } finally {
      await Promise.all(readers.map(async (r) => (await r).close()));
    }
  });

  test("a change stream owns only its loop, including return during a pending read", { timeout: 15000 }, async () => {
    await using sql = postgres(dbUrl("kyber_test_share"));
    const q = sql.unsafe<Message[]>(text, [1]);
    const stream = q.changes();
    const unopened = stream[Symbol.asyncIterator]();
    await unopened.return!();
    await subscriptions(0);
    using start = starting();
    const idle = stream[Symbol.asyncIterator]();
    const pending = idle.next();
    await start.ready;
    await idle.return!();
    assert.equal((await pending).done, true);
    await subscriptions(0);
    using again = starting();
    const one = (async () => {
      for await (const e of stream) return e;
    })();
    await again.ready;
    await db.query("insert into chat values (4, 1, 'd')");
    assert.equal((await one)?.row.id, 4);
    await subscriptions(0);
  });

  test("aborting a separate change stream wakes a pending read and leaves the watch open", { timeout: 15000 }, async () => {
    await using sql = postgres(dbUrl("kyber_test_share"));
    const q = sql<Message[]>`select id, body from chat where room = 1 order by id`;
    await using live = await q.watch();
    const cancel = new AbortController();
    using start = starting();
    const stream = q.changes({ share: false, signal: cancel.signal })[Symbol.asyncIterator]();
    const pending = stream.next();
    await start.ready;
    await subscriptions(2);
    cancel.abort();
    assert.equal((await pending).done, true);
    await subscriptions(1);
    await db.query("insert into chat values (4, 1, 'd')");
    await live.sync();
    assert.deepEqual(live.data.map((r) => r.id), [1, 2, 4]);
  });

  test("abort before opening, return while opening and a slow reader release only their own handles", { timeout: 15000 }, async () => {
    await using sql = postgres(dbUrl("kyber_test_share"));
    const q = sql<Message[]>`select id, body from chat where room = 1 order by id`;
    await using active = await q.watch();
    const signal = AbortSignal.abort(Error("cancelled"));
    await assert.rejects(q.changes({ signal })[Symbol.asyncIterator]().next(), /cancelled/);
    const opening = q.changes()[Symbol.asyncIterator]();
    const pending = opening.next();
    await opening.return!();
    assert.equal((await pending).done, true);
    using start = starting();
    const slow = q.changes()[Symbol.asyncIterator]();
    const next = slow.next();
    await start.ready;
    try {
      await db.query("insert into chat values (4, 1, 'd')");
      assert.equal((await next).value.row.id, 4);
      faults.readerMaxBytes = 1;
      await db.query("insert into chat values (5, 1, 'e')");
      await active.sync();
      assert.deepEqual(active.data.map((r) => r.id), [1, 2, 4, 5]);
      await active.close();
      // No pending next() to receive the error: the loop must already have released its watch.
      await subscriptions(0);
      await assert.rejects(slow.next(), /fell behind/);
    } finally {
      faults.readerMaxBytes = undefined;
      await slow.return!();
    }
  });

  test("a late join after lost deliveries starts at the recovered result, without replaying it", { timeout: 30000 }, async () => {
    await using sql = postgres(dbUrl("kyber_test_share"));
    const q = sql<Message[]>`select id, body from chat where room = 1 order by id`;
    const key = (row: Message) => row.id;
    const seen: string[][] = [];
    await using watch = await q.watch({ key, onValue: (rows) => seen.push(rows.map((r) => r.body)) });
    const batches = watch.batches()[Symbol.asyncIterator]();
    using start = starting();
    const changes = q.changes({ key })[Symbol.asyncIterator]();
    const pending = changes.next();
    await start.ready;
    const paused = gate();
    const resume = gate();
    faults.listen = () => {
      paused.resolve();
      return resume.promise;
    };
    try {
      await paused.promise;
      const { worker } = await server();
      await db.query("select pg_terminate_backend($1, 5000)", [worker]);
      await db.query("update chat set body = 'B' where id = 2");
      await db.query("delete from chat where id = 1");
      const joining = q.watch({ key });
      resume.resolve();
      await using late = await joining;
      const next = late[Symbol.asyncIterator]();
      assert.deepEqual(late.initialData, [{ id: 2, body: "B" }]);
      const recovered = (await batches.next()).value;
      assert.equal(recovered.resynced, true);
      assert.deepEqual(recovered.value, late.initialData);
      assert.deepEqual([(await pending).value, (await changes.next()).value], recovered.events);
      await db.query("insert into chat values (4, 1, 'd')");
      await late.sync();
      assert.equal((await next.next()).value.row.id, 4);
      assert.equal((await changes.next()).value.row.id, 4);
      assert.deepEqual(seen, [["B"], ["B", "d"]]);
      await subscriptions(1);
    } finally {
      resume.resolve();
      faults.listen = undefined;
      await changes.return!();
    }
  });

  test("a throwing watch callback does not stop the query's change stream", { timeout: 15000 }, async () => {
    await using sql = postgres(dbUrl("kyber_test_share"));
    const q = sql<Message[]>`select id, body from chat where room = 1 order by id`;
    const errors: unknown[] = [];
    await using bad = await q.watch({ onValue: () => { throw Error("callback"); }, onError: (e) => errors.push(e) });
    using start = starting();
    const events = q.changes()[Symbol.asyncIterator]();
    try {
      const next = events.next();
      await start.ready;
      await db.query("insert into chat values (4, 1, 'd')");
      assert.equal((await next).value.row.id, 4);
      await assert.rejects(bad.sync(), /callback/);
      assert.equal(errors.length, 1);
      assert.equal(bad.status, "error");
      await db.query("insert into chat values (5, 1, 'e')");
      assert.equal((await events.next()).value.row.id, 5);
    } finally {
      await events.return!();
    }
    await subscriptions(0);
  });

  test("handles whose keys differ get the events of their own key", async () => {
    const byId: RowEvent<Message>[] = [];
    const byBody: RowEvent<Message>[] = [];
    const none: RowEvent<Message>[] = [];
    const record = (to: RowEvent<Message>[]) => ({ onAdded: (e: RowEvent<Message>) => to.push(e), onChanged: (e: RowEvent<Message>) => to.push(e), onRemoved: (e: RowEvent<Message>) => to.push(e) });
    const lives = await Promise.all([
      db.watch<Message>(text, [1], { key: (r) => r.id, ...record(byId) }),
      db.watch<Message>(text, [1], { key: (r) => r.body, ...record(byBody) }),
      db.watch<Message>(text, [1], record(none)),
    ]);
    await subscriptions(1);
    await db.query("update chat set body = 'z' where id = 1");
    await Promise.all(lives.map((l) => l.sync()));
    assert.deepEqual(byId.map((e) => [e.kind, e.key]), [["changed", 1]]);
    assert.deepEqual(byBody.map((e) => [e.kind, e.key]).sort(), [["added", "z"], ["removed", "a"]].sort());
    assert.deepEqual(none.map((e) => e.kind).sort(), ["added", "removed"]);
    for (const l of lives) assert.deepEqual(l.data, [{ id: 1, body: "z" }, { id: 2, body: "b" }]);
    await Promise.all(lives.map((l) => l.close()));
  });

  test("ten thousand handles with keys alike but each its own function share one subscription and get every change", async () => {
    let seen = 0;
    const lives = await Promise.all(Array.from({ length: 10_000 }, () => db.watch<Message>(text, [1], { key: (r) => r.id, onAdded: () => void seen++ })));
    await subscriptions(1);
    await db.query("insert into chat values (8, 1, 'h')");
    await Promise.all(lives.map((l) => l.sync()));
    assert.equal(seen, 10_000);
    for (const l of lives) assert.deepEqual(l.data.map((r) => r.id), [1, 2, 8]);
    await Promise.all(lives.map((l) => l.close()));
    await subscriptions(0);
  });

  test("another statement, parameter or identity is another subscription, and so is share: false", async () => {
    const lives = await Promise.all([
      db.watch<Message>(text, [1]),
      db.watch<Message>(text, [2]),
      db.watch<Message>(`${text} `, [1]),
      db.as({ role: "kyber_test_share_reader" }).watch<Message>(text, [1]),
      db.as({ settings: { "app.user": "ada" } }).watch<Message>(text, [1]),
      db.as({ settings: { "app.user": "ada" } }).watch<Message>(text, [1]),
      db.watch<Message>(text, [1], { share: false }),
    ]);
    await subscriptions(6);
    await Promise.all(lives.map((l) => l.close()));
    await subscriptions(0);
  });

  test("a Standard Query shares with itself, and not with another query of the same text", async () => {
    const q = roomQuery();
    const lives = await Promise.all([db.watch(q, { room: 1 }), db.watch(q, { room: 1 }), db.watch(roomQuery(), { room: 1 }), db.watch<Message>(text, [1])]);
    await subscriptions(3);
    await db.query("insert into chat values (9, 1, 'i')");
    await Promise.all(lives.map((l) => l.sync()));
    for (const l of lives) assert.deepEqual(l.data.map((r) => r.id), [1, 2, 9]);
    assert.notEqual(lives[0]!.data[2], lives[1]!.data[2]);
    await Promise.all(lives.map((l) => l.close()));
    await subscriptions(0);
  });

  test("a key that throws ends its own handle, and the others go on", async () => {
    const errors: unknown[] = [];
    const good = await db.watch<Message>(text, [1], { key: (r) => r.id });
    const bad = await db.watch<Message>(text, [1], {
      key: (r) => {
        if (r.id === 10) throw new Error("no key for 10");
        return r.id;
      },
      onError: (e) => errors.push(e),
    });
    await db.query("insert into chat values (10, 1, 'j')");
    await good.sync();
    await assert.rejects(bad.sync(), /no key for 10/);
    assert.equal(bad.status, "error");
    assert.equal(errors.length, 1);
    assert.equal(good.status, "live");
    assert.deepEqual(good.data.map((r) => r.id), [1, 2, 10]);
    await subscriptions(1);
    await Promise.all([good.close(), bad.close()]);
    await subscriptions(0);
  });

  test("a handler that throws, or rejects, ends its own handle, and the others go on", async () => {
    const errors: unknown[] = [];
    const seen: number[] = [];
    const good = await db.watch<Message>(text, [1], { key: (r) => r.id, onAdded: (e) => seen.push(e.row.id) });
    const thrower = await db.watch<Message>(text, [1], {
      key: (r) => r.id,
      onAdded: () => {
        throw new Error("thrown");
      },
      onError: (e) => errors.push(e),
    });
    const rejecter = await db.watch<Message>(text, [1], {
      key: (r) => r.id,
      onAdded: async () => {
        throw new Error("rejected");
      },
      onError: (e) => errors.push(e),
    });
    await db.query("insert into chat values (10, 1, 'j'), (11, 1, 'k')");
    await good.sync();
    await sleep(20);
    assert.equal(thrower.status, "error");
    assert.equal(rejecter.status, "error");
    assert.deepEqual(errors.map((e) => (e as Error).message).sort(), ["rejected", "thrown"]);
    assert.equal(good.status, "live");
    await db.query("insert into chat values (12, 1, 'l')");
    await good.sync();
    assert.deepEqual(seen, [10, 11, 12]);
    await subscriptions(1);
    await Promise.all([good.close(), thrower.close(), rejecter.close()]);
    await subscriptions(0);
  });

  test("a key that throws on the first result ends its own handle, and one beside it goes on", async () => {
    const [bad, good] = await Promise.allSettled([
      db.watch<Message>(text, [1], {
        key: (r) => {
          if (r.id === 1) throw new Error("no key for 1");
          return r.id;
        },
      }),
      db.watch<Message>(text, [1], { key: (r) => r.id }),
    ]);
    assert.equal(bad.status, "rejected");
    assert.equal(good.status, "fulfilled");
    const live = (good as PromiseFulfilledResult<LiveQuery<Message[]>>).value;
    await db.query("insert into chat values (13, 1, 'm')");
    await live.sync();
    assert.equal(live.status, "live");
    assert.deepEqual(live.data.map((r) => r.id), [1, 2, 13]);
    await live.close();
    await subscriptions(0);
  });

  test("a handle closed by another's handler gets nothing more, and its counts stop", async () => {
    const key = (r: Message) => r.id;
    let late = 0;
    // One key function, so one group, delivered in the order the handles came: the closer's handler runs first.
    let target!: LiveQuery<Message[]>;
    const closer = await db.watch<Message>(text, [1], { key, onAdded: () => void target.close() });
    target = await db.watch<Message>(text, [1], { key, onAdded: () => void late++ });
    await db.query("insert into chat values (14, 1, 'n')");
    await closer.sync();
    assert.equal(target.status, "closed");
    assert.equal(late, 0);
    // Every handle has the snapshot's data before any handler runs, the closed one too.
    assert.deepEqual(target.data.map((r) => r.id), [1, 2, 14]);
    const runs = target.runCount;
    await db.query("insert into chat values (15, 1, 'o')");
    await closer.sync();
    assert.equal(target.runCount, runs);
    assert.ok(closer.runCount > runs);
    await closer.close();
    await subscriptions(0);
  });

  test("a result that turns from one value into a list is applied once", async () => {
    // No cardinality, and an array only where there are rows: a value, then a list.
    const maybeRows = {
      "~standard": {
        version: 1,
        vendor: "test",
        query: {
          dialect: "postgres",
          text: "select id, body from chat where room = $1 order by id",
          encode: (input: unknown) => [String((input as { room: number }).room)],
          decode: (rows: readonly (readonly (string | null)[])[]) => (rows.length ? rows.map(([id, body]) => ({ id: Number(id), body: body! })) : null),
        },
      },
    } as unknown as StandardQueryV1<{ room: number }, Message[] | null, "postgres">;
    const lives = await Promise.all([db.watch(maybeRows, { room: 3 }), db.watch(maybeRows, { room: 3 })]);
    for (const l of lives) assert.equal(l.data, null);
    for (const [i, id] of [16, 17, 18].entries()) {
      await db.query("insert into chat values ($1, 3, $2)", [id, `p${i}`]);
      await Promise.all(lives.map((l) => l.sync()));
      for (const l of lives) assert.deepEqual((l.data as Message[]).map((r) => r.id), [16, 17, 18].slice(0, i + 1));
    }
    await Promise.all(lives.map((l) => l.close()));
  });

  test("an aborted signal ends its own handle", async () => {
    const ac = new AbortController();
    const [kept, aborted] = await Promise.all([db.watch<Message>(text, [1]), db.watch<Message>(text, [1], { signal: ac.signal })]);
    ac.abort();
    await sleep(10);
    assert.equal(aborted.status, "closed");
    assert.equal(kept.status, "live");
    await db.query("insert into chat values (11, 1, 'k')");
    await kept.sync();
    assert.equal(kept.data.length, 3);
    await kept.close();
    await subscriptions(0);
  });

  test("a failure of the shared query reaches every handle", async () => {
    await db.query("create table doomed (id int primary key)");
    const errors: unknown[][] = [[], []];
    const lives = await Promise.all([0, 1].map((i) => db.watch("select id from doomed order by id", [], { onError: (e) => errors[i]!.push(e) })));
    await subscriptions(1);
    await db.query("drop table doomed");
    for (let t = 0; t < 500 && lives.some((l) => l.status !== "error"); t++) await sleep(10);
    for (const l of lives) assert.equal(l.status, "error");
    assert.equal(errors[0]!.length, 1);
    assert.equal(errors[1]!.length, 1);
    for (const l of lives) await assert.rejects(l.sync());
    await subscriptions(0);
  });

  test("a resync after the worker restarts reaches every handle, and a new watch joins the subscription made again", async () => {
    const resynced: boolean[] = [];
    const lives = await Promise.all([db.watch<Message>(text, [1], { key: (r) => r.id }), db.watch<Message>(text, [1], { key: (r) => r.id })]);
    const readers = lives.map(async (l) => {
      for await (const batch of l.batches()) {
        resynced.push(batch.resynced);
        return batch;
      }
    });
    const { worker } = await server();
    await db.query("insert into chat values (12, 1, 'l')");
    await db.query("select pg_terminate_backend($1)", [worker]);
    const third = await db.watch<Message>(text, [1], { key: (r) => r.id });
    await Promise.all([...lives, third].map((l) => l.sync({ timeout: 30_000 })));
    for (const l of [...lives, third]) assert.deepEqual(l.data.map((r) => r.id), [1, 2, 12]);
    const batches = await Promise.all(readers);
    for (const b of batches) assert.deepEqual(b!.value.map((r) => r.id), [1, 2, 12]);
    await subscriptions(1);
    await Promise.all([...lives, third].map((l) => l.close()));
    await subscriptions(0);
  });

  test("the client's end() ends every handle", async () => {
    const own = new Postgres(dbUrl("kyber_test_share"), { max: 2 });
    const lives = await Promise.all([own.watch<Message>(text, [1]), own.watch<Message>(text, [1])]);
    await own.end();
    for (const l of lives) {
      assert.equal(l.status, "closed");
      await assert.rejects(l.sync(), LiveError);
    }
  });
});
