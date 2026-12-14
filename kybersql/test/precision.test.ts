// kyber's precision, counted in the worker's reruns: a write that falls outside every range a
// live query scanned, and touches no row it returned, does not run the query again.
import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";
import { LiveError } from "../src/index.ts";
import { Postgres } from "./reference/index.ts";
import { dropWithWorker, liveSkip, onRing, Reader } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await liveSkip(url);
// A database of its own: these tests count reruns, and DDL elsewhere in the database can rerun a query at a moment no test here chose.
const db = url ? Object.assign(new URL(url), { pathname: "/kyber_test_precision" }).href : "";

describe("kyber's precision", { skip }, () => {
  const admin = new Postgres(url!, { max: 1 });
  const sql = new Postgres(db, { max: 6 });

  before(async () => {
    await dropWithWorker(admin, "kyber_test_precision");
    await admin.query("create database kyber_test_precision template template0");
    await sql.query("create extension kyber");
    await sql.query(`drop table if exists px_items, px_tags, px_full, px_nokey cascade`);
    await sql.query(`create table px_items (id uuid primary key, owner text not null, at timestamptz not null, title text)`);
    await sql.query(`create index on px_items (owner, at)`);
    await sql.query(`create table px_tags (item uuid not null references px_items, tag text not null, primary key (item, tag))`);
    await sql.query(`create table px_full (id int primary key, k int not null, v text)`);
    await sql.query(`create index on px_full (k)`);
    await sql.query(`alter table px_full replica identity full`);
    await sql.query(`create table px_nokey (k int, v text)`);
    await sql.query(`create index on px_nokey (k)`);
    await sql.query(`insert into px_items select gen_random_uuid(), 'user' || (g % 20), timestamptz '2026-01-01' + g * interval '1 hour', 't' || g from generate_series(1, 2000) g`);
    await sql.query(`insert into px_full select g, g % 50, 'v' from generate_series(1, 1000) g`);
    await sql.query(`insert into px_nokey select g % 50, 'v' from generate_series(1, 1000) g`);
    await sql.query(`analyze px_items, px_full, px_nokey`);
  });
  after(async () => {
    await sql.end();
    await dropWithWorker(admin, "kyber_test_precision");
    await admin.end();
  });

  /** How many runs the query has had once every commit so far has reached it, or not, and its reruns are done. */
  const settled = async (live: { runCount: number; sync(): Promise<void> }) => {
    await live.sync();
    return live.runCount;
  };

  test("text and timestamptz ranges: a write outside them does not rerun, one inside does", async () => {
    const live = await sql
      .watch<{ id: string; title: string }>(`select id, title from px_items where owner = $1 and at >= $2 and at < $3 order by at`, ["user7", "2026-01-10", "2026-01-20"], { key: (r) => r.id });
    const reader = new Reader(live);
    const first = await reader.next();
    assert.ok(first.value.length > 0);
    const runs = await settled(live);

    // Another owner, and the same owner outside the time range: no rerun.
    await sql.query(`insert into px_items values (gen_random_uuid(), 'user8', '2026-01-15', 'other owner')`);
    await sql.query(`insert into px_items values (gen_random_uuid(), 'user7', '2026-02-15', 'later')`);
    await sql.query(`update px_items set title = 'x' where owner = 'user9'`);
    await reader.none(500);
    assert.equal(await settled(live), runs, "writes outside the ranges ran the query again");

    // Inside: one rerun, one event.
    await sql.query(`insert into px_items values (gen_random_uuid(), 'user7', '2026-01-15 00:30', 'inside')`);
    const b = await reader.next();
    assert.deepEqual(b.events.map((e) => e.kind), ["added"]);
    assert.equal(await settled(live), runs + 1);
    await live.close();
  });

  test("a row the query returned, moved out of the range, is caught by its key", async () => {
    const [row] = await sql.query<{ id: string }>(`select id from px_items where owner = 'user3' order by at limit 1`);
    const live = await sql.watch<{ id: string }>(`select id from px_items where owner = 'user3' order by at, id`, [], { key: (r) => r.id });
    const reader = new Reader(live);
    await reader.next();
    // The update's new row is outside the range, and the stream carries only its key: the key
    // was one the scan returned.
    await sql.query(`update px_items set owner = 'user4' where id = $1`, [row!.id]);
    const b = await reader.next();
    assert.deepEqual(b.events.map((e) => e.kind), ["removed"]);
    await sql.query(`delete from px_items where id = $1`, [row!.id]);
    await reader.none(400);
    await live.close();
  });

  test("a nested loop's probes: only the keys it probed reach it", async () => {
    // A planner that must use a nested loop, so each outer row probes the inner index: the worker runs the query with the settings it subscribed with.
    await sql.query(`insert into px_tags select id, 'seed' from px_items on conflict do nothing`);
    await sql.query(`analyze px_tags`);
    const items = await sql.query<{ id: string }>(`select id from px_items where owner = 'user5' and at < '2026-02-01' order by at`);
    const outside = await sql.query<{ id: string }>(`select id from px_items where owner = 'user6' order by at limit 1`);
    const live = await sql.as({ settings: { enable_hashjoin: "off", enable_mergejoin: "off" } }).watch(`select i.id, t.tag from px_items i join px_tags t on t.item = i.id where i.owner = 'user5' and i.at < '2026-02-01' order by 1, 2`, []);
    const reader = new Reader(live);
    const first = await reader.next();
    assert.equal(first.value.length, items.length);
    const runs = await settled(live);
    await sql.query(`insert into px_tags values ($1, 'elsewhere')`, [outside[0]!.id]);
    if (await onRing(sql)) {
      // On the commit ring, what the loop's probes read of the inner index it holds as WatchLocks on the index's leaf pages, not the keys it looked up: a tag that lands on one of those pages reaches the query, and a run or a probe answers it, as the cost of each says.
      await live.sync();
      assert.deepEqual(live.data, await sql.as({ settings: { enable_hashjoin: "off", enable_mergejoin: "off" } }).query(`select i.id, t.tag from px_items i join px_tags t on t.item = i.id where i.owner = 'user5' and i.at < '2026-02-01' order by 1, 2`));
      reader.drain();
    } else {
      await reader.none(400);
      assert.equal(await settled(live), runs, "a tag on an item the loop never probed ran the query again");
    }
    await sql.query(`insert into px_tags values ($1, 'probed')`, [items[1]!.id]);
    const b = await reader.next();
    assert.deepEqual(b.events.map((e) => e.kind), ["added"]);
    await live.close();
  });

  test("a VACUUM's message, taken in while another transaction replays, reaches no query", async () => {
    const live = await sql.watch<{ id: number }>(`select id from px_full where k = 11 order by id`, [], { key: (r) => r.id });
    const reader = new Reader(live);
    await reader.next();
    const runs = await settled(live);
    const end = Date.now() + 3000;
    let vacuums = 0;
    await Promise.all([
      // Goes out through the queue of messages, in no transaction's record.
      (async () => {
        while (Date.now() < end) {
          await sql.query(`insert into px_full select g, 100000 + g, 'v' from generate_series(100000, 100500 + ${vacuums % 7}) g`);
          await sql.query(`delete from px_full where id >= 100000`);
          await sql.query(`vacuum px_full`);
          vacuums++;
        }
      })(),
      // A replay that reads the catalogs takes that queue in as it goes.
      (async () => {
        while (Date.now() < end) {
          await sql.query(`create table px_other (id int primary key, a text, b text)`);
          await sql.query(`drop table px_other`);
        }
      })(),
    ]);
    assert.equal(await settled(live), runs, "another session's message ran the query again");
    await live.close();
  });

  test("an ANALYZE that moves a table's statistics runs no query on it, and a later write still reaches it", async () => {
    const live = await sql.watch<{ id: number }>(`select id from px_full where k = 9 order by id`, [], { key: (r) => r.id });
    const reader = new Reader(live);
    await reader.next();
    const stats = async () => (await sql.query<{ reltuples: number }>(`select reltuples from pg_class where relname = 'px_full'`))[0]!.reltuples;
    const before = await stats();
    // On a table a vacuum has emptied, the query may be a scan of the whole table, which this insert reaches, as it should.
    await sql.query(`insert into px_full select g, 100000 + g, 'v' from generate_series(100000, 110000 + (random() * 1000)::int) g`);
    const runs = await settled(live);
    reader.drain();
    await sql.query(`analyze px_full`);
    assert.notEqual(await stats(), before, "the statistics moved");
    await reader.none(400);
    assert.equal(await settled(live), runs, "the ANALYZE ran the query again");
    await sql.query(`insert into px_full values (200000 + (random() * 100000)::int, 9, 'after')`);
    await reader.next();
    assert.deepEqual(live.data, await sql.query(`select id from px_full where k = 9 order by id`));
    await sql.query(`delete from px_full where id >= 100000`);
    await live.close();
  });

  test("REPLICA IDENTITY FULL: old rows are whole, and leaving the range is seen from them", async () => {
    const live = await sql.watch<{ id: number }>(`select id from px_full where k = 7 order by id`, [], { key: (r) => r.id });
    const reader = new Reader(live);
    const first = await reader.next();
    const runs = await settled(live);
    await sql.query(`update px_full set v = 'w' where k = 8`);
    await reader.none(400);
    assert.equal(await settled(live), runs);
    await sql.query(`update px_full set k = 9 where id = $1`, [first.value[0]!.id]);
    const b = await reader.next();
    assert.deepEqual(b.events.map((e) => e.kind), ["removed"]);
    await live.close();
  });

  test("a table without a replica identity is watched whole", async () => {
    const live = await sql.watch(`select count(*)::int4 as n from px_nokey where k = 3`);
    const reader = new Reader(live);
    await reader.next();
    await live.sync();
    // The count is one group: an update reaches it as a run, or as that group read again on the delta path.
    const reached = async () => {
      const [{ s }] = (await sql.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }];
      const { reruns, deltas } = JSON.parse(s) as { reruns: number; deltas: number };
      return reruns + deltas;
    };
    const before = await reached();
    await sql.query(`update px_nokey set v = 'w' where k = 4`);
    if (await onRing(sql)) {
      // The commit ring's frame carries the old row whole whatever the replica identity, so the query's filter sees that the row was never in its range.
      await live.sync();
      assert.equal(await reached(), before, "an update to a row outside its range reaches nothing");
      await sql.query(`insert into px_nokey values (3, 'in')`);
      await live.sync();
      assert.equal(await reached(), before + 1, "and a row written into it reaches it");
      assert.deepEqual(live.data, await sql.query(`select count(*)::int4 as n from px_nokey where k = 3`));
    } else {
      await live.sync();
      assert.equal(await reached(), before + 1, "an update to any row reaches it: nothing says which row it was");
    }
    await live.close();
  });

  test("many live queries on one table: a write reruns only those whose ranges or rows it touches", async () => {
    await sql.query("create table px_rooms (id int primary key, room int not null, body text)");
    await sql.query("create index on px_rooms (room)");
    await sql.query("insert into px_rooms select g, g % 300, 'm' from generate_series(1, 6000) g");
    await sql.query("analyze px_rooms");
    const lives = await Promise.all(Array.from({ length: 300 }, (_, room) => sql.watch<{ id: number }>("select id from px_rooms where room = $1 order by id", [room], { key: (r) => r.id })));
    await Promise.all(lives.map((l) => l.sync()));
    const runs = () => lives.map((l) => l.runCount);
    const before = runs();
    // A message to room 7 reruns room 7's query alone.
    await sql.query("insert into px_rooms values (7001, 7, 'new')");
    await Promise.all(lives.map((l) => l.sync()));
    const after = runs();
    assert.deepEqual(after.map((n, i) => n - before[i]!).flatMap((d, i) => (d ? [[i, d]] : [])), [[7, 1]]);
    assert.ok(lives[7]!.data.some((r) => r.id === 7001));
    // A row moved from room 8 to room 9 reruns both: room 9's by its range, room 8's by the row its scan returned.
    await sql.query("update px_rooms set room = 9 where id = 8");
    await Promise.all(lives.map((l) => l.sync()));
    const moved = runs();
    assert.deepEqual(moved.map((n, i) => n - after[i]!).flatMap((d, i) => (d ? [[i, d]] : [])), [[8, 1], [9, 1]]);
    assert.ok(!lives[8]!.data.some((r) => r.id === 8) && lives[9]!.data.some((r) => r.id === 8));
    await Promise.all(lives.map((l) => l.close()));
  });

  test("the clock is refused, with the reason", async () => {
    await assert.rejects(sql.watch(`select id from px_items where at > now() - interval '1 day'`), (e) => e instanceof LiveError && /now\(\)/.test(e.message));
  });

  test("a system catalog is refused", async () => {
    await assert.rejects(sql.watch(`select count(*) from pg_class`), (e) => e instanceof LiveError && /system catalog/.test(e.message));
  });

  test("unindexed SeqScan qpqual suppresses writes outside WHERE predicates", async () => {
    await sql.query(`create table px_seq (id int primary key, owner text, tag text)`);
    await sql.query(`insert into px_seq select g, 'u' || (g % 20), case when g % 5 = 0 then null else 't' || g end from generate_series(1, 200) g`);
    await sql.query(`analyze px_seq`);

    const plan = await sql.query<{ "QUERY PLAN": string }>(`explain select id, tag from px_seq where owner = 'u3' and tag is not null order by id`);
    assert.ok(plan.some((r) => r["QUERY PLAN"].includes("Seq Scan")), `expected Seq Scan, got: ${JSON.stringify(plan)}`);

    const live = await sql.watch<{ id: number; tag: string }>(`select id, tag from px_seq where owner = 'u3' and tag is not null order by id`, [], { key: (r) => r.id });
    const reader = new Reader(live);
    await reader.next();
    const runs = await settled(live);

    // Other owner and NULL tag for same owner should not rerun.
    await sql.query(`insert into px_seq values (9001, 'u4', 'other')`);
    await sql.query(`insert into px_seq values (9002, 'u3', null)`);
    await reader.none(300);
    assert.equal(await settled(live), runs, "writes outside unindexed qpqual reran the query");

    // Matching write must wake and deliver.
    await sql.query(`insert into px_seq values (9003, 'u3', 'match')`);
    const b = await reader.next();
    assert.deepEqual(b.events.map((e) => e.kind), ["added"]);
    await live.close();
  });

  test("an array's containment and a domain's equality: a row without the tag or the value reaches no query, and one with it reaches its own", async () => {
    await sql.query(`create domain px_mail as text check (value like '%@%')`);
    await sql.query(`create table px_arr (id int primary key, tags text[] not null, mail px_mail not null)`);
    await sql.query(`insert into px_arr select g, array['t' || (g % 50)], 'u' || (g % 100) || '@x' from generate_series(1, 2000) g`);
    await sql.query(`create index on px_arr using gin (tags)`);
    await sql.query(`create index on px_arr (mail)`);
    await sql.query(`analyze px_arr`);
    const tagged = await sql.watch<{ id: number }>(`select id from px_arr where tags @> array['t7'] order by id`, [], { key: (r) => r.id });
    const mailed = await sql.watch<{ id: number }>(`select id from px_arr where mail = 'u7@x' order by id`, [], { key: (r) => r.id });
    await tagged.sync();
    await mailed.sync();
    // Runs and probes both: on the commit ring a GIN index's pending list meets every insert, and only the filter's array term keeps a row without the tag from the query.
    const cost = async () => {
      const s = JSON.parse(((await sql.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s) as { reruns: number; probes: number };
      return s.reruns + s.probes;
    };
    const reached = async (write: string) => {
      const a = await cost();
      await sql.query(write);
      await tagged.sync();
      await mailed.sync();
      return (await cost()) - a;
    };
    assert.equal(await reached(`insert into px_arr values (9001, array['t8'], 'u8@x')`), 0, "a row with neither");
    assert.equal(await reached(`update px_arr set tags = array['t10'] where id = 9`), 0, "a row's tag changed to another");
    assert.equal(await reached(`update px_arr set mail = 'u10@x' where id = 9`), 0, "a row's value changed to another");
    assert.ok((await reached(`insert into px_arr values (9002, array['t1', 't7'], 'u1@x')`)) >= 1, "a row with the tag");
    assert.ok((await reached(`insert into px_arr values (9003, array['t3'], 'u7@x')`)) >= 1, "a row with the value");
    // Stored compressed, a row's array is not unpacked to be weighed: it reaches the query, and the query says whether it holds the tag.
    assert.ok((await reached(`insert into px_arr values (9004, array_fill('t7'::text, array[3000]) || array['zz'], 'u4@x')`)) >= 1, "a row whose array, stored compressed, has the tag");
    assert.deepEqual(tagged.data, await sql.query(`select id from px_arr where tags @> array['t7'] order by id`));
    assert.deepEqual(mailed.data, await sql.query(`select id from px_arr where mail = 'u7@x' order by id`));
    assert.ok(tagged.data.some((r) => r.id === 9002) && tagged.data.some((r) => r.id === 9004) && mailed.data.some((r) => r.id === 9003));
    await tagged.close();
    await mailed.close();
  });

  test("a commit still running when a run took its snapshot, to a table the run did not read, reaches no query when it commits", async () => {
    // No key, so that a commit that reaches its query sends it to a run.
    await sql.query(`create table px_set_a (id int not null, room int not null)`);
    await sql.query(`create table px_set_b (id int primary key, room int not null)`);
    await sql.query(`insert into px_set_a select g, g % 400 from generate_series(1, 4000) g`);
    await sql.query(`insert into px_set_b select g, g % 400 from generate_series(1, 4000) g`);
    await sql.query(`create index on px_set_a (room)`);
    await sql.query(`create index on px_set_b (room)`);
    await sql.query(`analyze px_set_a, px_set_b`);
    const a = await sql.watch<{ id: number }>(`select id from px_set_a where room = 1 order by id`, []);
    const b = await sql.watch<{ id: number }>(`select id from px_set_b where room = 1 order by id`, []);
    await a.sync();
    await b.sync();
    const cost = async () => {
      const s = JSON.parse(((await sql.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s) as { reruns: number; probes: number };
      return s.reruns + s.probes;
    };
    const before = await sql.transaction(async (tx) => {
      await tx.query("update px_set_b set room = 3 where id = 2");
      // a's run takes its snapshot with this transaction still running: whether it wrote what the run read is known once it commits.
      await sql.query("update px_set_a set room = 1 where id = 2");
      await a.sync();
      return await cost();
    });
    await a.sync();
    await b.sync();
    assert.equal((await cost()) - before, 0, "a write to px_set_b outside b's range");
    assert.deepEqual(a.data, await sql.query(`select id from px_set_a where room = 1 order by id`));
    assert.deepEqual(b.data, await sql.query(`select id from px_set_b where room = 1 order by id`));
    await a.close();
    await b.close();
  });

  test("a commit still running when a query's first run took its snapshot, which wrote a table no query read before, reaches it when it commits", async () => {
    await sql.query(`create table px_first_a (id int primary key, room int not null, note text)`);
    await sql.query(`create table px_first_b (id int primary key, v text not null)`);
    await sql.query(`insert into px_first_a select g, g % 50, 'n' from generate_series(1, 4000) g`);
    await sql.query(`insert into px_first_b select g, 'old' from generate_series(1, 4000) g`);
    await sql.query(`create index on px_first_a (room)`);
    await sql.query(`analyze px_first_a, px_first_b`);
    // Another query reads px_first_a first, so a write to it is carried whole; nothing has read px_first_b.
    const other = await sql.watch<{ id: number }>(`select id from px_first_a where room = 2 order by id`, [], { key: (r) => r.id });
    await other.sync();
    const text = `select a.id, b.v from px_first_a a join px_first_b b on b.id = a.id where a.room = 1 order by a.id`;
    const joined = await sql.transaction(async (tx) => {
      await tx.query("update px_first_b set v = 'new' where id = 51");
      await tx.query("update px_first_a set note = 'x' where id = 7");
      const live = await sql.watch<{ id: number; v: string }>(text, [], { key: (r) => r.id });
      await live.sync();
      assert.equal(live.data.find((r) => r.id === 51)?.v, "old");
      return live;
    });
    await joined.sync();
    assert.equal(joined.data.find((r) => r.id === 51)?.v, "new", "the write to a row the run read, before anything watched its table");
    assert.deepEqual(joined.data, await sql.query(text));
    await joined.close();
    await other.close();
  });

  test("a window of an enum's labels, which the worker cannot compare outside a transaction: a row past it and a row into it are both delivered as Postgres returns them", async () => {
    await sql.query(`create type px_level as enum ('low', 'high')`);
    // A label added between two others gets an odd OID, and comparing one looks the label up in the catalog.
    await sql.query(`alter type px_level add value 'mid' before 'high'`);
    await sql.query(`create table px_lvl (id int primary key, level px_level not null, note text)`);
    await sql.query(`create index on px_lvl (level, id)`);
    await sql.query(`insert into px_lvl select g, (case when g <= 1997 then 'low' else 'high' end)::px_level, 'n' from generate_series(1, 2000) g`);
    await sql.query(`analyze px_lvl`);
    // A column outside the index, so the scan reads the table, and the commit ring weighs a new row by the window's last.
    const text = `select id, level, note from px_lvl order by level desc, id desc limit 3`;
    const top = await sql.watch<{ id: number; level: string; note: string }>(text, [], { key: (r) => r.id });
    const r = new Reader(top);
    await r.next();
    await sql.query(`insert into px_lvl values (3000, 'mid', 'n')`);
    await top.sync();
    await sql.query(`insert into px_lvl values (3001, 'high', 'n')`);
    assert.deepEqual((await r.next()).value.map((x) => x.id), [3001, 2000, 1999]);
    assert.deepEqual(top.data, await sql.query(text));
    await top.close();
  });

  test("ORDER BY ... LIMIT N watermarks suppress historical writes on ASC, DESC, and partial windows", async () => {
    await sql.query(`create table px_feed (id int primary key, score int not null, title text)`);
    await sql.query(`create index px_feed_score_desc on px_feed (score desc, id desc)`);
    await sql.query(`insert into px_feed select g, g, 'p' || g from generate_series(1, 500) g`);
    await sql.query(`analyze px_feed`);

    // 1. Backward scan on ASC PK index (ORDER BY id DESC LIMIT 5)
    const descPk = await sql.watch<{ id: number }>(`select id, title from px_feed order by id desc limit 5`, [], { key: (r) => r.id });
    const r1 = new Reader(descPk);
    await r1.next();
    const runs1 = await settled(descPk);
    await sql.query(`update px_feed set title = 'old' where id = 10`);
    await sql.query(`insert into px_feed values (-1, -1, 'older')`);
    await r1.none(300);
    assert.equal(await settled(descPk), runs1, "writes below DESC PK watermark reran the query");
    await sql.query(`insert into px_feed values (501, 501, 'newest')`);
    const next1 = await r1.next();
    assert.equal(next1.value[0]!.id, 501);
    await descPk.close();

    // 2. Forward scan on explicit DESC index (ORDER BY score DESC, id DESC LIMIT 5)
    const descIdx = await sql.watch<{ id: number }>(`select id, score from px_feed order by score desc, id desc limit 5`, [], { key: (r) => r.id });
    const r2 = new Reader(descIdx);
    await r2.next();
    const runs2 = await settled(descIdx);
    await sql.query(`update px_feed set title = 'low' where id = 20`);
    await r2.none(300);
    assert.equal(await settled(descIdx), runs2, "writes below DESC index watermark reran the query");
    await sql.query(`insert into px_feed values (502, 600, 'top-score')`);
    const next2 = await r2.next();
    assert.equal(next2.value[0]!.id, 502);
    await descIdx.close();

    // 3. Under-full window (< LIMIT N rows) must NOT miss new inserts
    await sql.query(`create table px_few (id int primary key, title text)`);
    await sql.query(`insert into px_few values (10, 'ten')`);
    const partial = await sql.watch<{ id: number }>(`select id, title from px_few order by id desc limit 5`, [], { key: (r) => r.id });
    const r3 = new Reader(partial);
    await r3.next();
    await sql.query(`insert into px_few values (5, 'five')`);
    const next3 = await r3.next();
    assert.deepEqual(next3.value.map((r) => r.id), [10, 5]);
    await partial.close();

    // 4. UNION ALL combining an equality lookup with an ORDER BY ... LIMIT N scan on the same table must never drop the watermark or miss partial-window inserts
    const unionLive = await sql.watch<{ id: number }>(
      `(select id from px_few where id = 10) union all (select id from px_few order by id desc limit 5)`,
      [],
    );
    const r4 = new Reader(unionLive);
    await r4.next();
    await sql.query(`insert into px_few values (20, 'twenty')`);
    const next4 = await r4.next();
    assert.ok(next4.value.some((r) => r.id === 20), "UNION ALL missed insert into second LIMIT branch");
    await unionLive.close();

    // 5. Nested LATERAL LIMIT must not treat cumulative rows across iterations as a full top-level watermark
    await sql.query(`create table px_lat_a (id int primary key)`);
    await sql.query(`create table px_lat_b (id int primary key, title text)`);
    await sql.query(`insert into px_lat_a values (1), (2)`);
    await sql.query(`insert into px_lat_b values (10, 'ten')`);
    const lat = await sql.watch<{ aid: number; bid: number }>(
      `select a.id as aid, b.id as bid from px_lat_a a cross join lateral (select id from px_lat_b order by id desc limit 2) b order by 1, 2`,
      [],
    );
    const r5 = new Reader(lat);
    await r5.next();
    await sql.query(`insert into px_lat_b values (5, 'five')`);
    const next5 = await r5.next();
    assert.deepEqual(next5.value, [{ aid: 1, bid: 5 }, { aid: 1, bid: 10 }, { aid: 2, bid: 5 }, { aid: 2, bid: 10 }]);
    await lat.close();

    // 6. Non-B-tree immutable operator (regex ~) on a SeqScan must fall back safely without executing regex in the decoder
    await sql.query(`create table px_rx (id int primary key, body text)`);
    await sql.query(`insert into px_rx values (1, 'ok')`);
    const rx = await sql.watch<{ id: number }>(`select id from px_rx where body ~ '^ok' order by id`, [], { key: (r) => r.id });
    const r6 = new Reader(rx);
    await r6.next();
    await sql.query(`insert into px_rx values (2, 'ok2')`);
    const next6 = await r6.next();
    assert.deepEqual(next6.value.map((r) => r.id), [1, 2]);
    await rx.close();
  });
});
