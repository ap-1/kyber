// What the worker holds between runs: a hash per row, never a row's text. Everything that needs rows gets them from a run, so these check that each reader of a result still sees whole, current states.
import assert from "node:assert/strict";
import { after, afterEach, before, describe, test } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import { LiveError, Postgres } from "../src/index.ts";
import { faults } from "../src/live.ts";
import { liveModes, Reader } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const { modes, skip } = await liveModes(url);

describe("the worker keeps a hash per row", { skip: skip || (modes.includes("server") ? false : "kyber is not preloaded on the test server") }, () => {
  const sql = new Postgres(url!, { max: 6, live: { mode: "server" } });
  type Row = { id: number; n: number };
  const ledger = "select id, n from mem_ledger order by id";
  /** Every transfer keeps the total, so a state that mixes two transactions, or one rebuilt wrongly, shows in its sum. */
  const whole = (rows: readonly Row[]) => rows.length === 50 && rows.reduce((sum, r) => sum + r.n, 0) === 5000;

  before(async () => {
    await sql.unsafe("drop table if exists mem_ledger, mem_shape");
    await sql.unsafe("create table mem_ledger (id int primary key, n int not null)");
    await sql.unsafe("insert into mem_ledger select g, 100 from generate_series(1, 50) g");
    await sql.unsafe("create table mem_shape (id int primary key, a text)");
    await sql.unsafe("insert into mem_shape values (1, 'x'), (2, 'y')");
  });
  afterEach(() => {
    faults.body = undefined;
  });
  after(async () => {
    await sql.unsafe("drop table if exists mem_ledger, mem_shape");
    await sql.end();
  });

  const transfer = async () => {
    const from = 1 + Math.floor(Math.random() * 50);
    const to = 1 + Math.floor(Math.random() * 50);
    await sql.transaction(async (tx) => {
      await tx.unsafe("update mem_ledger set n = n - 1 where id = $1", [from]);
      await tx.unsafe("update mem_ledger set n = n + 1 where id = $1", [to]);
    });
  };

  test("subscriptions that join a shared query under writes each get a whole state, in step with those there already", async () => {
    const first = await sql.unsafe<Row[]>(ledger).watch({ key: (r) => r.id });
    const firstReader = new Reader(first);
    let stop = false;
    const writers = Promise.all(
      Array.from({ length: 3 }, async () => {
        while (!stop) await transfer();
      }),
    );
    const joiners: (typeof first)[] = [];
    const readers: Reader<Row[]>[] = [];
    try {
      for (let i = 0; i < 12; i++) {
        const joiner = await sql.unsafe<Row[]>(ledger).watch({ key: (r) => r.id });
        assert.ok(whole(joiner.initialData), "a joiner's first result is a state the query returned");
        assert.ok(Object.isFrozen(joiner.initialData));
        joiners.push(joiner);
        readers.push(new Reader(joiner));
        // Some leave as others join: the query lives on, its hashes with it.
        if (i % 3 === 2) await joiners.shift()!.close();
        await sleep(20);
      }
    } finally {
      stop = true;
      await writers;
    }
    const final = await sql.unsafe<Row[]>(ledger);
    for (const live of [first, ...joiners]) {
      await live.sync();
      assert.deepEqual(live.data, [...final]);
      assert.equal(live.repairs, 0);
    }
    for (const b of firstReader.batches) assert.ok(whole(b.value));
    for (const r of readers) for (const b of r.batches) assert.ok(whole(b.value));
    await Promise.all([first, ...joiners].map((l) => l.close()));
  });

  test("a client's repair gets the whole current result, and the query's other subscribers see nothing of it", async () => {
    await sql.unsafe("update mem_ledger set n = 100");
    const fine = await sql.unsafe<Row[]>(ledger).watch({ key: (r) => r.id });
    const hurt = await sql.unsafe<Row[]>(ledger).watch({ key: (r) => r.id });
    await Promise.all([fine.sync(), hurt.sync()]);
    // One of the two loses one body of edits, so its next one finds the gap.
    let lost = false;
    faults.body = (_, body) => {
      if (lost || !Array.isArray(body.edits) || (body.edits as unknown[]).length === 0) return body;
      lost = true;
      return null;
    };
    await sql.unsafe("update mem_ledger set n = n + 1 where id = 1");
    await sleep(50);
    faults.body = undefined;
    await sql.unsafe("update mem_ledger set n = n - 1 where id = 1");
    await Promise.all([fine.sync(), hurt.sync()]);
    const final = await sql.unsafe<Row[]>(ledger);
    assert.deepEqual(fine.data, [...final]);
    assert.deepEqual(hurt.data, [...final]);
    assert.equal(fine.repairs + hurt.repairs, 1);
    await Promise.all([fine.close(), hurt.close()]);
  });

  test("a result whose columns change is sent whole to every subscriber, and the next run's diff starts from it", async () => {
    const lives = await Promise.all([1, 2].map(() => sql.unsafe<Record<string, unknown>[]>("select * from mem_shape order by id").watch()));
    await sql.unsafe("alter table mem_shape add column b text default 'new'");
    await Promise.all(lives.map((l) => l.sync()));
    for (const l of lives) assert.deepEqual(l.data, [{ id: 1, a: "x", b: "new" }, { id: 2, a: "y", b: "new" }]);
    await sql.unsafe("alter table mem_shape drop column a");
    await Promise.all(lives.map((l) => l.sync()));
    for (const l of lives) assert.deepEqual(l.data, [{ id: 1, b: "new" }, { id: 2, b: "new" }]);
    await sql.unsafe("update mem_shape set b = 'changed' where id = 2");
    await Promise.all(lives.map((l) => l.sync()));
    for (const l of lives) {
      assert.deepEqual(l.data, [{ id: 1, b: "new" }, { id: 2, b: "changed" }]);
      assert.equal(l.repairs, 0);
    }
    await Promise.all(lives.map((l) => l.close()));
  });

  test("a result that shrinks to nothing and grows again is diffed from what was kept", async () => {
    await sql.unsafe("truncate mem_shape");
    const live = await sql.unsafe<{ id: number }[]>("select id from mem_shape order by id").watch({ key: (r) => r.id });
    assert.deepEqual(live.initialData, []);
    await sql.unsafe("insert into mem_shape (id) select generate_series(1, 40)");
    await live.sync();
    assert.equal(live.data.length, 40);
    await sql.unsafe("delete from mem_shape");
    await live.sync();
    assert.deepEqual(live.data, []);
    await sql.unsafe("insert into mem_shape (id) values (7)");
    await live.sync();
    assert.deepEqual(live.data, [{ id: 7 }]);
    assert.equal(live.repairs, 0);
    await live.close();
  });

  test("a result past kyber.max_result_bytes ends its live query with the reason, whether at its first run or as it grows, and only that one", async () => {
    await sql.unsafe("drop table if exists mem_grow");
    await sql.unsafe("create table mem_grow (id int primary key, v text not null)");
    await sql.unsafe("insert into mem_grow values (1, 'a')");
    const capped = new Postgres(url!, { max: 2, live: { mode: "server" }, connection: { "kyber.max_result_bytes": "1kB" } });
    const named = (e: unknown) => e instanceof LiveError && /max_result_bytes/.test(e.message);
    try {
      await assert.rejects(capped.unsafe("select id, repeat('x', 100) as pad from mem_ledger order by id").watch(), named);
      const growing = await capped.unsafe<{ v: string }[]>("select v from mem_grow order by id").watch();
      const other = await capped.unsafe<{ id: number }[]>("select id from mem_ledger where id <= 3 order by id").watch();
      await sql.unsafe("insert into mem_grow select g, repeat('y', 100) from generate_series(2, 20) g");
      await assert.rejects(growing.sync(), named);
      await sql.unsafe("update mem_ledger set n = n where id = 1");
      await other.sync();
      assert.equal(other.data.length, 3);
      await other.close();
      // Refused from its size in storage, before it is read back from TOAST to be printed.
      await sql.unsafe("insert into mem_grow values (100, repeat(md5(random()::text), 1000))");
      await assert.rejects(capped.unsafe("select v from mem_grow where id = 100").watch(), named);
    } finally {
      await capped.end();
      await sql.unsafe("drop table mem_grow");
    }
  });

  test("a subscriber under another kyber.max_result_bytes has a query of its own", async () => {
    const capped = new Postgres(url!, { max: 2, live: { mode: "server" }, connection: { "kyber.max_result_bytes": "1kB" } });
    try {
      const text = "select id, repeat('x', 100) as pad from mem_ledger order by id";
      const free = await sql.unsafe<{ id: number }[]>(text).watch();
      await assert.rejects(capped.unsafe(text).watch(), (e) => e instanceof LiveError && /max_result_bytes/.test(e.message));
      assert.equal(free.data.length, 50);
      await free.close();
    } finally {
      await capped.end();
    }
  });
});
