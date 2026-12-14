import assert from "node:assert/strict";
import { test } from "node:test";
import { Postgres, type LiveQuery } from "../src/index.ts";
import { faults } from "../src/live.ts";
import { liveSkip } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await liveSkip(url);

test("list and count handlers read the same publication across independent subscriptions", { skip }, async () => {
  const db = new Postgres(url!, { max: 4 });
  try {
    await db.query("drop table if exists pub_list");
    await db.query("create table pub_list(id integer primary key)");
    const observations: [number, number][] = [];
    let together = false;
    const read = () => {
      if (together) observations.push([list.data.length, count.data[0]!.n]);
    };
    const list = await db.watch<{ id: number }>("select id from pub_list order by id", [], { onValue: read });
    const count = await db.watch<{ n: number }>("select count(*)::int as n from pub_list", [], { onValue: read });
    // Only a shared snapshot promises agreement. Distinguish it from two consecutive
    // snapshots in a single read without depending on the worker's scheduling.
    let first = true;
    faults.body = (_, body) => {
      if (first) together = body.continues === true;
      first = body.continues !== true;
      return body;
    };
    for (let i = 1; i <= 50; i++) {
      await db.query("insert into pub_list values ($1)", [i]);
      await Promise.all([list.sync(), count.sync()]);
    }
    assert.ok(observations.length > 0);
    for (const [length, n] of observations) assert.equal(length, n);
    await Promise.all([list.close(), count.close()]);
  } finally {
    faults.body = undefined;
    await db.end();
  }
});

test("the first handler sees every handle of the snapshot, even across next pages", { skip }, async () => {
  const db = new Postgres(url!, { max: 8 });
  try {
    await db.query("drop table if exists pub_page");
    await db.query("create table pub_page(v integer)");
    await db.query("insert into pub_page values (0)");
    const handles: LiveQuery<{ v: number }[]>[] = [];
    const seen: number[] = [];
    // One worker query, more independent subscriptions than a read takes, and two handles
    // on the last subscription. Every one of them is in the same publication by construction.
    const watch = (share: boolean) => db.watch<{ v: number }>("select v from pub_page", [], {
      share,
      onValue() {
        if (!seen.length) seen.push(...handles.map((h) => h.data[0]!.v));
      },
    });
    for (let i = 0; i < 10; i++) handles.push(...await Promise.all(Array.from({ length: 100 }, () => watch(false))));
    handles.push(...await Promise.all([watch(true), watch(true)]));
    await db.query("update pub_page set v=1");
    await handles[0]!.sync();
    assert.equal(seen.length, handles.length);
    assert.equal(seen.filter((n) => n !== 1).length, 0);
    await Promise.all(handles.map((h) => h.close()));
  } finally {
    await db.end();
  }
});

test("a list and its count, and both sides of transfers in a single live statement", { skip }, async () => {
  const db = new Postgres(url!, { max: 4 });
  try {
    await db.query("drop table if exists pub_accounts");
    await db.query("create table pub_accounts(id integer primary key, balance integer)");
    await db.query("insert into pub_accounts values (1,0), (2,100)");
    type Summary = { ids: number[]; n: number; debit: number; credit: number };
    const seen: Summary[] = [];
    const live = await db.watch<Summary>(`
      select array(select id from pub_accounts where balance > 0 order by id) as ids,
             (select count(*)::int from pub_accounts where balance > 0) as n,
             (select balance from pub_accounts where id = 1) as debit,
             (select balance from pub_accounts where id = 2) as credit`, [], {
      onValue: (rows) => seen.push(rows[0]!),
    });
    for (let i = 1; i <= 100; i++) {
      const [row] = await db.query<{ x: string }>("update pub_accounts set balance = balance + case id when 1 then 1 else -1 end returning pg_current_xact_id()::text as x");
      await live.awaitTxId(row!.x);
      assert.equal(live.data[0]!.debit, i);
    }
    assert.equal(seen.length, 100);
    for (const row of seen) {
      assert.equal(row.ids.length, row.n);
      assert.equal(row.debit + row.credit, 100);
    }
    await live.close();
  } finally {
    await db.end();
  }
});

test("a transaction that writes two tables reaches both queries' handles before either handler runs", { skip }, async () => {
  const db = new Postgres(url!, { max: 4 });
  try {
    await db.query("drop table if exists pub_left, pub_right");
    await db.query("create table pub_left(id integer primary key, n integer)");
    await db.query("create table pub_right(id integer primary key, n integer)");
    await db.query("insert into pub_left values (1, 0)");
    await db.query("insert into pub_right values (1, 0)");
    const seen: [string, number, number][] = [];
    let together = false;
    const read = (side: string) => () => {
      if (together) seen.push([side, left.data[0]!.n, right.data[0]!.n]);
    };
    const left = await db.watch<{ n: number }>("select n from pub_left where id = 1", [], { onValue: read("left") });
    const right = await db.watch<{ n: number }>("select n from pub_right where id = 1", [], { onValue: read("right") });
    // A batch can end between the two queries (a slow run makes one expensive), and then
    // each has its own snapshot. Check the publications whose bodies share one.
    let first = true;
    faults.body = (_, body) => {
      if (first) together = body.continues === true;
      first = body.continues !== true;
      return body;
    };
    for (let i = 1; i <= 30; i++) {
      const x = await db.transaction(async (tx) => {
        await tx.query("update pub_left set n = $1 where id = 1", [i]);
        await tx.query("update pub_right set n = $1 where id = 1", [i]);
        return (await tx.query<{ x: string }>("select pg_current_xact_id()::text as x"))[0]!.x;
      });
      await Promise.all([left.awaitTxId(x), right.awaitTxId(x)]);
    }
    // Each handler, on either side, read both handles' data from the same commit.
    assert.ok(seen.length >= 2);
    for (const [side, l, r] of seen) assert.equal(l, r, `the ${side} handler saw ${l} beside ${r}`);
    await Promise.all([left.close(), right.close()]);
  } finally {
    faults.body = undefined;
    await db.end();
  }
});
