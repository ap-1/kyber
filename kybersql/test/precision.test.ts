// kyber's precision, counted in the client's reruns: a write that falls outside every range a
// live query scanned, and touches no row it returned, does not run the query again. Needs the
// extension created in the test database.
import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";
import { Postgres, LiveError } from "../src/index.ts";
import { liveModes, Reader } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const { skip } = await liveModes(url);
// A database of its own: these tests count reruns, and another test file's writes reach a query
// while its first run watches every table, rerunning it at a moment no test here chose.
const db = url ? Object.assign(new URL(url), { pathname: "/kyber_test_precision" }).href : "";

describe("kyber's precision", { skip }, () => {
  const admin = new Postgres(url!, { max: 1 });
  const sql = new Postgres(db, { max: 6, live: { mode: "client" } });

  before(async () => {
    await admin.unsafe("drop database if exists kyber_test_precision with (force)");
    await admin.unsafe("create database kyber_test_precision");
    await sql.unsafe("create extension kyber");
    await sql.unsafe(`drop table if exists px_items, px_tags, px_full, px_nokey cascade`);
    await sql.unsafe(`create table px_items (id uuid primary key, owner text not null, at timestamptz not null, title text)`);
    await sql.unsafe(`create index on px_items (owner, at)`);
    await sql.unsafe(`create table px_tags (item uuid not null references px_items, tag text not null, primary key (item, tag))`);
    await sql.unsafe(`create table px_full (id int primary key, k int not null, v text)`);
    await sql.unsafe(`create index on px_full (k)`);
    await sql.unsafe(`alter table px_full replica identity full`);
    await sql.unsafe(`create table px_nokey (k int, v text)`);
    await sql.unsafe(`create index on px_nokey (k)`);
    await sql.unsafe(`insert into px_items select gen_random_uuid(), 'user' || (g % 20), timestamptz '2026-01-01' + g * interval '1 hour', 't' || g from generate_series(1, 2000) g`);
    await sql.unsafe(`insert into px_full select g, g % 50, 'v' from generate_series(1, 1000) g`);
    await sql.unsafe(`insert into px_nokey select g % 50, 'v' from generate_series(1, 1000) g`);
    await sql.unsafe(`analyze px_items, px_full, px_nokey`);
  });
  after(async () => {
    await sql.end();
    await admin.unsafe("drop database if exists kyber_test_precision with (force)");
    await admin.end();
  });

  /** How many runs the query has had once every commit so far has reached it, or not, and its reruns are done. */
  const settled = async (live: { runs: number; sync(): Promise<void> }) => {
    await live.sync();
    return live.runs;
  };

  test("text and timestamptz ranges: a write outside them does not rerun, one inside does", async () => {
    const live = sql
      .unsafe<{ id: string; title: string }[]>(
        `select id, title from px_items where owner = $1 and at >= $2 and at < $3 order by at`,
        ["user7", "2026-01-10", "2026-01-20"],
      )
      .watch({ key: (r) => r.id });
    const reader = new Reader(live);
    const first = await reader.next();
    assert.ok(first.value.length > 0);
    const runs = await settled(live);

    // Another owner, and the same owner outside the time range: no rerun.
    await sql.unsafe(`insert into px_items values (gen_random_uuid(), 'user8', '2026-01-15', 'other owner')`);
    await sql.unsafe(`insert into px_items values (gen_random_uuid(), 'user7', '2026-02-15', 'later')`);
    await sql.unsafe(`update px_items set title = 'x' where owner = 'user9'`);
    await reader.none(500);
    assert.equal(await settled(live), runs, "writes outside the ranges ran the query again");

    // Inside: one rerun, one event.
    await sql.unsafe(`insert into px_items values (gen_random_uuid(), 'user7', '2026-01-15 00:30', 'inside')`);
    const b = await reader.next();
    assert.deepEqual(b.events.map((e) => e.kind), ["added"]);
    assert.equal(await settled(live), runs + 1);
    await live.close();
  });

  test("a row the query returned, moved out of the range, is caught by its key", async () => {
    const [row] = await sql.unsafe<{ id: string }[]>(`select id from px_items where owner = 'user3' order by at limit 1`);
    const live = sql.unsafe<{ id: string }[]>(`select id from px_items where owner = 'user3' order by at, id`).watch({ key: (r) => r.id });
    const reader = new Reader(live);
    await reader.next();
    // The update's new row is outside the range, and the stream carries only its key: the key
    // was one the scan returned.
    await sql.unsafe(`update px_items set owner = 'user4' where id = $1`, [row!.id]);
    const b = await reader.next();
    assert.deepEqual(b.events.map((e) => e.kind), ["removed"]);
    await sql.unsafe(`delete from px_items where id = $1`, [row!.id]);
    await reader.none(400);
    await live.close();
  });

  test("a nested loop's probes: only the keys it probed reach it", async () => {
    // A client whose planner must use a nested loop, so each outer row probes the inner index.
    const nested = new Postgres(db, { max: 3, live: { mode: "client" }, connection: { enable_hashjoin: "off", enable_mergejoin: "off" } });
    try {
      await sql.unsafe(`insert into px_tags select id, 'seed' from px_items on conflict do nothing`);
      await sql.unsafe(`analyze px_tags`);
      const items = await sql.unsafe<{ id: string }[]>(`select id from px_items where owner = 'user5' and at < '2026-02-01' order by at`);
      const outside = await sql.unsafe<{ id: string }[]>(`select id from px_items where owner = 'user6' order by at limit 1`);
      const live = nested
        .unsafe(`select i.id, t.tag from px_items i join px_tags t on t.item = i.id where i.owner = 'user5' and i.at < '2026-02-01' order by 1, 2`)
        .watch();
      const reader = new Reader(live);
      const first = await reader.next();
      assert.equal(first.value.length, items.length);
      const runs = await settled(live);
      await sql.unsafe(`insert into px_tags values ($1, 'elsewhere')`, [outside[0]!.id]);
      await reader.none(400);
      assert.equal(await settled(live), runs, "a tag on an item the loop never probed ran the query again");
      await sql.unsafe(`insert into px_tags values ($1, 'probed')`, [items[1]!.id]);
      const b = await reader.next();
      assert.deepEqual(b.events.map((e) => e.kind), ["added"]);
      await live.close();
    } finally {
      await nested.end();
    }
  });

  test("REPLICA IDENTITY FULL: old rows are whole, and leaving the range is seen from them", async () => {
    const live = sql.unsafe<{ id: number }[]>(`select id from px_full where k = 7 order by id`).watch({ key: (r) => r.id });
    const reader = new Reader(live);
    const first = await reader.next();
    const runs = await settled(live);
    await sql.unsafe(`update px_full set v = 'w' where k = 8`);
    await reader.none(400);
    assert.equal(await settled(live), runs);
    await sql.unsafe(`update px_full set k = 9 where id = $1`, [first.value[0]!.id]);
    const b = await reader.next();
    assert.deepEqual(b.events.map((e) => e.kind), ["removed"]);
    await live.close();
  });

  test("a table without a replica identity is watched whole", async () => {
    const live = sql.unsafe(`select count(*)::int4 as n from px_nokey where k = 3`).watch();
    const reader = new Reader(live);
    await reader.next();
    const runs = await settled(live);
    await sql.unsafe(`update px_nokey set v = 'w' where k = 4`);
    assert.equal(await settled(live), runs + 1, "an update to any row reruns it: nothing says which row it was");
    await live.close();
  });

  test("a replication role other than the queries' is refused, since kyber takes read sets only from the stream's own role", async () => {
    const port = new URL(url!).port;
    await sql.unsafe("alter role kyber_scram replication");
    const other = new Postgres(db, { live: { mode: "client", url: `postgres://kyber_scram:secret@127.0.0.1:${port}/kyber_test_precision` } });
    try {
      const live = other.unsafe("select 1 as one").watch();
      await assert.rejects(async () => {
        for await (const _ of live) void _;
      }, (e) => e instanceof LiveError && /own role/.test(e.message));
    } finally {
      await other.end();
    }
  });

  test("many live queries on one table: a write reruns only those whose ranges or rows it touches", async () => {
    await sql.unsafe("create table px_rooms (id int primary key, room int not null, body text)");
    await sql.unsafe("create index on px_rooms (room)");
    await sql.unsafe("insert into px_rooms select g, g % 300, 'm' from generate_series(1, 6000) g");
    await sql.unsafe("analyze px_rooms");
    const lives = Array.from({ length: 300 }, (_, room) => sql.unsafe<{ id: number }[]>("select id from px_rooms where room = $1 order by id", [room]).watch({ key: (r) => r.id }));
    await Promise.all(lives.map((l) => l.sync()));
    const runs = () => lives.map((l) => l.runs);
    const before = runs();
    // A message to room 7 reruns room 7's query alone.
    await sql.unsafe("insert into px_rooms values (7001, 7, 'new')");
    await Promise.all(lives.map((l) => l.sync()));
    const after = runs();
    assert.deepEqual(after.map((n, i) => n - before[i]!).flatMap((d, i) => (d ? [[i, d]] : [])), [[7, 1]]);
    assert.ok(lives[7]!.value!.some((r) => r.id === 7001));
    // A row moved from room 8 to room 9 reruns both: room 9's by its range, room 8's by the row its scan returned.
    await sql.unsafe("update px_rooms set room = 9 where id = 8");
    await Promise.all(lives.map((l) => l.sync()));
    const moved = runs();
    assert.deepEqual(moved.map((n, i) => n - after[i]!).flatMap((d, i) => (d ? [[i, d]] : [])), [[8, 1], [9, 1]]);
    assert.ok(!lives[8]!.value!.some((r) => r.id === 8) && lives[9]!.value!.some((r) => r.id === 8));
    await Promise.all(lives.map((l) => l.close()));
  });

  test("the clock is refused, with the reason", async () => {
    const live = sql.unsafe(`select id from px_items where at > now() - interval '1 day'`).watch();
    await assert.rejects(async () => {
      for await (const _ of live) void _;
    }, (e) => e instanceof LiveError && /now\(\)/.test(e.message));
  });

  test("a system catalog is refused", async () => {
    const live = sql.unsafe(`select count(*) from pg_class`).watch();
    await assert.rejects(async () => {
      for await (const _ of live) void _;
    }, (e) => e instanceof LiveError && /system catalog/.test(e.message));
  });
});
