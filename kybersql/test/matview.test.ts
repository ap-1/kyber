// Live queries that read a materialized view. A plain refresh writes the view's rows where decoding reports none of them, and
// reaches each query on the view by the invalidation its commit logs; a concurrent refresh deletes and inserts the view's rows,
// which decoding reports as it does a table's. Either way the live result after sync() is a fresh run's.
import assert from "node:assert/strict";
import { test } from "node:test";
import { LiveError } from "../src/index.ts";
import { Postgres } from "./reference/index.ts";
import { liveSkip, sleep } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await liveSkip(url);

type Total = { owner: string; total: number };

async function setup(sql: Postgres) {
  for (const q of [
    "drop view if exists mv_shown",
    "drop materialized view if exists mv_totals",
    "drop table if exists mv_items",
    "create table mv_items (id int primary key, owner text not null, n int not null)",
    "insert into mv_items values (1, 'a', 1), (2, 'a', 2), (3, 'b', 10)",
    "create materialized view mv_totals as select owner, sum(n)::int as total from mv_items group by owner",
    // A concurrent refresh needs a unique index.
    "create unique index on mv_totals (owner)",
  ])
    await sql.query(q);
}

test("a live query on a materialized view takes each refresh, plain or concurrent, and no write before one", { skip }, async () => {
  const sql = new Postgres(url!, { max: 4 });
  try {
    await setup(sql);
    const text = "select owner, total from mv_totals order by owner";
    const live = await sql.watch<Total>(text, []);
    const events: string[] = [];
    void (async () => {
      for await (const b of live.batches()) for (const e of b.events) events.push(e.kind);
    })();
    assert.deepEqual(live.data, [{ owner: "a", total: 3 }, { owner: "b", total: 10 }]);

    // The view holds what its last refresh read, so a write to the table under it reruns nothing.
    const runs = live.runCount;
    await sql.query("insert into mv_items values (4, 'b', 5)");
    await live.sync();
    assert.equal(live.runCount, runs);
    assert.deepEqual(live.data, [{ owner: "a", total: 3 }, { owner: "b", total: 10 }]);

    await sql.query("refresh materialized view mv_totals");
    await live.sync();
    assert.deepEqual(live.data, [{ owner: "a", total: 3 }, { owner: "b", total: 15 }]);

    await sql.query("insert into mv_items values (5, 'c', 7)");
    await sql.query("refresh materialized view concurrently mv_totals");
    await live.sync();
    assert.deepEqual(live.data, [{ owner: "a", total: 3 }, { owner: "b", total: 15 }, { owner: "c", total: 7 }]);

    // A write and a refresh in one transaction, each kind.
    for (const refresh of ["refresh materialized view mv_totals", "refresh materialized view concurrently mv_totals"]) {
      await sql.transaction(async (tx) => {
        await tx.query("update mv_items set n = n + 1 where owner = 'a'");
        await tx.query(refresh);
      });
      await live.sync();
      assert.deepEqual(live.data, await sql.query(text), refresh);
    }

    // A refresh that changes nothing runs the query again and delivers no event.
    await live.sync();
    const before = events.length;
    const reruns = live.runCount;
    await sql.query("refresh materialized view mv_totals");
    await live.sync();
    assert.ok(live.runCount > reruns, "a plain refresh reruns the query");
    assert.equal(events.length, before);
    await live.close();
  } finally {
    await sql.end();
  }
});

test("a refresh reruns no query but those on the view, and one rolled back to a savepoint changes nothing", { skip }, async () => {
  const sql = new Postgres(url!, { max: 4 });
  try {
    await setup(sql);
    await sql.query("drop table if exists mv_other");
    await sql.query("create table mv_other (id int primary key)");
    const text = "select owner, total from mv_totals order by owner";
    const live = await sql.watch<Total>(text, []);
    const other = await sql.watch("select id from mv_other", []);
    await other.sync();
    const otherRuns = other.runCount;
    await sql.query("insert into mv_items values (4, 'b', 5)");
    for (const refresh of ["refresh materialized view mv_totals", "refresh materialized view concurrently mv_totals"]) {
      await sql.transaction(async (tx) => {
        await tx.query("savepoint s");
        await tx.query(refresh);
        await tx.query("rollback to savepoint s");
      });
      await live.sync();
      assert.deepEqual(live.data, [{ owner: "a", total: 3 }, { owner: "b", total: 10 }], refresh);
    }
    await sql.query("refresh materialized view mv_totals");
    await sql.query("refresh materialized view concurrently mv_totals");
    await live.sync();
    assert.deepEqual(live.data, [{ owner: "a", total: 3 }, { owner: "b", total: 15 }]);
    await other.sync();
    assert.equal(other.runCount, otherRuns);
    await live.close();
    await other.close();
  } finally {
    await sql.end();
  }
});

test("a materialized view joined to a table, and read through a view, takes a refresh and the table's writes", { skip }, async () => {
  const sql = new Postgres(url!, { max: 4 });
  try {
    await setup(sql);
    await sql.query("create view mv_shown as select owner, total from mv_totals where total > 2");
    const text = "select i.id, i.n, s.total from mv_items i join mv_shown s using (owner) order by i.id";
    const live = await sql.watch(text, []);
    for (const w of [
      "update mv_items set n = 4 where id = 3",
      "refresh materialized view mv_totals",
      "insert into mv_items values (6, 'b', 1)",
      "refresh materialized view concurrently mv_totals",
      "delete from mv_items where id = 1",
      "refresh materialized view mv_totals",
    ]) {
      await sql.query(w);
      await live.sync();
      assert.deepEqual(live.data, await sql.query(text), w);
    }
    await live.close();
  } finally {
    await sql.end();
  }
});

test("a first run that meets a refresh's lock waits for its commit, then reads what it wrote", { skip }, async () => {
  const sql = new Postgres(url!, { max: 4 });
  try {
    await setup(sql);
    await sql.query("insert into mv_items values (4, 'b', 5)");
    let locked!: () => void;
    const holding = new Promise<void>((resolve) => (locked = resolve));
    const refresh = sql.transaction(async (tx) => {
      await tx.query("refresh materialized view mv_totals");
      locked();
      await sleep(500);
    });
    await holding;
    const live = await sql.watch<Total>("select owner, total from mv_totals order by owner", []);
    await refresh;
    assert.deepEqual(live.data, [{ owner: "a", total: 3 }, { owner: "b", total: 15 }]);
    await live.close();
  } finally {
    await sql.end();
  }
});

test("a refresh with no data ends a live query on the view with Postgres's own error", { skip }, async () => {
  const sql = new Postgres(url!, { max: 4 });
  try {
    await setup(sql);
    const live = await sql.watch("select owner, total from mv_totals order by owner", []);
    await sql.query("refresh materialized view mv_totals with no data");
    await assert.rejects(live.sync(), (e) => e instanceof LiveError && /has not been populated/.test(e.message));
  } finally {
    await sql.end();
  }
});
