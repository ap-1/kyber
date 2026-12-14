import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";
import postgres, { Postgres, type LiveFeed } from "../src/index.ts";
import { faults } from "../src/live.ts";
import { dropWithWorker, liveSkip } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
type Row = { id: number; v: string };

/** Resolves once `ok` holds of the feed, after every delivery that could make it. */
async function until<R>(feed: LiveFeed<R>, ok: () => boolean, what: string, ms = 10_000): Promise<void> {
  const deadline = Date.now() + ms;
  while (!ok()) {
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}`);
    await new Promise((r) => setTimeout(r, 10));
  }
}

const server = async (sql: postgres.Sql) => JSON.parse((await sql`select kyber.server() as s`)[0]!.s) as Record<string, number>;

describe("live feeds", { skip: await liveSkip(url) }, () => {
  // A read returns at most kyber.max_result_rows: a feed loads past it, read by read.
  const sql = postgres(url!, { connection: { "kyber.max_result_rows": "1000" } as Record<string, string> });
  before(async () => {
    await sql`drop table if exists feed_items, feed_pairs, feed_joined, feed_ranked`;
    await sql`create table feed_items(id int primary key, v text not null)`;
    await sql`insert into feed_items select g, 'v' || g from generate_series(1, 2500) g`;
    await sql`create table feed_pairs(a int, b text, n int, primary key (a, b))`;
    await sql`create table feed_joined(id int primary key, item int)`;
    // Priorities with ties and nulls, for feeds in a statement's own order.
    await sql`create table feed_ranked(id int primary key, priority int, name text not null)`;
    await sql`insert into feed_ranked select g, case when g % 11 = 0 then null else g % 13 end, 'n' || (g * 7919 % 1000) from generate_series(1, 600) g`;
  });
  after(() => sql.end());

  test("loads in key order, a page at a time, past kyber.max_result_rows", async () => {
    await using feed = await sql<Row[]>`select id, v from feed_items`.feed({ pageSize: 1000 });
    assert.equal(feed.data.length, 1000);
    assert.equal(feed.complete, false);
    assert.equal(await feed.loadMore(), true);
    assert.equal(await feed.loadMore(), false);
    assert.equal(feed.complete, true);
    assert.deepEqual(feed.data.map((r) => r.id), Array.from({ length: 2500 }, (_, i) => i + 1));
    assert.equal(feed.data[41]!.v, "v42");
  });

  test("a change within what is loaded arrives, in place; one past it waits for its row to load", async () => {
    const events: string[] = [];
    await using feed = await sql<Row[]>`select id, v from feed_items where id <= 2500`.feed({
      pageSize: 10,
      onAdded: (e) => events.push(`added ${e.row.id} at ${e.newIndex}`),
      onChanged: (e) => events.push(`changed ${e.previous.v}->${e.row.v} at ${e.newIndex}`),
      onRemoved: (e) => events.push(`removed ${e.row.id} at ${e.oldIndex}`),
    });
    try {
      // One commit, so one turn: its removals first, then its rows in their order.
      await sql.begin(async (tx) => {
        await tx`update feed_items set v = 'five' where id = 5`;
        await tx`update feed_items set v = 'far' where id = 500`;
        await tx`insert into feed_items values (0, 'zero')`;
        await tx`delete from feed_items where id = 3`;
      });
      await feed.sync();
      assert.deepEqual(events, ["removed 3 at 2", "added 0 at 0", "changed v5->five at 4"]);
      assert.deepEqual(feed.data.map((r) => r.id), [0, 1, 2, 4, 5, 6, 7, 8, 9, 10]);
      await feed.loadAll();
      assert.equal(feed.data.find((r) => r.id === 500)!.v, "far");
      assert.equal(events.length, 3);
    } finally {
      await sql`delete from feed_items where id = 0`;
      await sql`insert into feed_items values (3, 'v3') on conflict do nothing`;
      await sql`update feed_items set v = 'v' || id where id in (5, 500)`;
    }
  });

  test("a row added between loaded rows takes its key's place, in a two-column key", async () => {
    await sql`insert into feed_pairs select g / 10, 'k' || (g % 10), g from generate_series(0, 99) g where g % 2 = 0`;
    await using feed = await sql<{ a: number; b: string; n: number }[]>`select a, b, n from feed_pairs`.feed({ pageSize: 20 });
    const keys = () => feed.data.map((r) => `${r.a}${r.b}`);
    assert.deepEqual(keys().slice(0, 6), ["0k0", "0k2", "0k4", "0k6", "0k8", "1k0"]);
    await sql`insert into feed_pairs values (0, 'k5', 5), (1, 'k1', 11), (0, 'a', -1)`;
    await feed.sync();
    assert.deepEqual(keys().slice(0, 9), ["0a", "0k0", "0k2", "0k4", "0k5", "0k6", "0k8", "1k0", "1k1"]);
    assert.equal(feed.data.length, 23);
  });

  test("a row that stops matching the statement leaves, and one that starts matching comes back in place", async () => {
    await using feed = await sql<Row[]>`select id, v from feed_items where v not like 'hidden%'`.feed({ pageSize: 20 });
    try {
      await sql`update feed_items set v = 'hidden' where id = 7`;
      await feed.sync();
      assert.equal(feed.data.some((r) => r.id === 7), false);
      await sql`update feed_items set v = 'seen' where id = 7`;
      await feed.sync();
      assert.deepEqual(feed.data.slice(5, 8).map((r) => r.id), [6, 7, 8]);
    } finally {
      await sql`update feed_items set v = 'v7' where id = 7`;
    }
  });

  test("DDL starts the feed again, which loads what it had again and shows the same rows", async () => {
    const before = (await server(sql)).feed_resets ?? 0;
    await using feed = await sql<Row[]>`select id, v from feed_items`.feed({ pageSize: 30 });
    await feed.loadMore();
    try {
      await sql`alter table feed_items add column extra int`;
      await sql`update feed_items set v = 'after' where id = 12`;
      await until(feed, () => feed.data[11]?.v === "after", "the update after the DDL");
      await feed.sync();
      assert.equal(feed.data.length, 60);
      assert.deepEqual(feed.data.map((r) => r.id), Array.from({ length: 60 }, (_, i) => i + 1));
      assert.equal(feed.status, "live");
      assert.ok((await server(sql)).feed_resets! > before);
    } finally {
      await sql`alter table feed_items drop column extra`;
      await sql`update feed_items set v = 'v12' where id = 12`;
    }
  });

  type Ranked = { id: number; priority: number | null; name: string };
  const ranked = (order: string) => sql.unsafe<Ranked[]>(`select id, priority, name from feed_ranked order by ${order}`);

  test("loads in the statement's ORDER BY, nulls where it puts them, ties broken by the key in the last item's direction", async () => {
    await using feed = await sql<Ranked[]>`select id, priority, name from feed_ranked order by priority desc nulls last`.feed({ pageSize: 37 });
    while (await feed.loadMore(53));
    assert.deepEqual(feed.data, [...(await ranked("priority desc nulls last, id desc"))]);
    await using up = await sql<Ranked[]>`select id, priority, name from feed_ranked order by priority nulls first, name`.feed({ pageSize: 41 });
    await up.loadMore(100);
    assert.deepEqual(up.data, (await ranked("priority nulls first, name, id")).slice(0, 141));
  });

  test("a change moves a row within its chunk, to another, out of what is loaded and into it", async () => {
    const events: string[] = [];
    await using feed = await sql<Ranked[]>`select id, priority, name from feed_ranked order by priority desc nulls last`.feed({
      pageSize: 40,
      onAdded: (e) => events.push(`added ${e.row.id}`),
      onChanged: (e) => events.push(`moved ${e.row.id}`),
      onRemoved: (e) => events.push(`removed ${e.row.id}`),
    });
    await feed.loadMore(40);
    await feed.loadMore(40);
    const prefix = async () => (await ranked("priority desc nulls last, id desc")).slice(0, feed.data.length);
    const [top, middle, last] = [feed.data[0]!, feed.data[60]!, feed.data[119]!];
    const far = (await ranked("priority desc nulls last, id desc"))[400]!;
    try {
      await sql.begin(async (tx) => {
        // The first row to the last chunk, a middle row past what is loaded, and a row from far past it to the top.
        await tx`update feed_ranked set priority = ${last.priority} where id = ${top.id}`;
        await tx`update feed_ranked set priority = null where id = ${middle.id}`;
        await tx`update feed_ranked set priority = 100 where id = ${far.id}`;
      });
      await feed.sync();
      assert.deepEqual(feed.data, await prefix());
      assert.equal(feed.data[0]!.id, far.id);
      assert.ok(!feed.data.some((r) => r.id === middle.id));
      assert.deepEqual(events.sort(), [`added ${far.id}`, `moved ${top.id}`, `removed ${middle.id}`].sort());
      // A row's place changes with a value of a later sort item too, through a tie.
      await sql`update feed_ranked set priority = ${feed.data[10]!.priority} where id = ${feed.data[30]!.id}`;
      await feed.sync();
      assert.deepEqual(feed.data, await prefix());
    } finally {
      await sql`update feed_ranked set priority = case when id % 11 = 0 then null else id % 13 end`;
    }
  });

  test("a feed ordered by an expression follows every change, which decoding cannot place", async () => {
    await using feed = await sql<Ranked[]>`select id, priority, name from feed_ranked order by lower(name) desc, priority`.feed({ pageSize: 50 });
    const truth = async () => (await ranked("lower(name) desc, priority, id")).slice(0, feed.data.length);
    try {
      await sql`update feed_ranked set name = 'zzz' || id where id % 97 = 0`;
      await sql`update feed_ranked set name = 'a' where id = ${feed.data[3]!.id}`;
      await feed.sync();
      assert.deepEqual(feed.data, await truth());
      assert.ok(feed.data[0]!.name.startsWith("zzz"));
    } finally {
      await sql`update feed_ranked set name = 'n' || (id * 7919 % 1000)`;
    }
  });

  test("what is loaded stays a prefix of the statement's order through random writes and loads", async () => {
    let seed = 7;
    const random = (n: number) => ((seed = (seed * 1103515245 + 12345) % 2 ** 31) % n);
    await using feed = await sql<Ranked[]>`select id, priority, name from feed_ranked where name <> 'hidden' order by priority nulls last, name desc`.feed({ pageSize: 30 });
    const truth = async () => [...(await sql<Ranked[]>`select id, priority, name from feed_ranked where name <> 'hidden' order by priority nulls last, name desc, id desc`)];
    try {
      for (let round = 0; round < 40; round++) {
        await sql.begin(async (tx) => {
          for (let w = 0; w < 6; w++) {
            const id = 1 + random(700);
            const kind = random(5);
            if (kind === 0) await tx`delete from feed_ranked where id = ${id}`;
            else if (kind === 1) await tx`insert into feed_ranked values (${id}, ${random(4) ? random(15) : null}, ${"n" + random(1000)}) on conflict (id) do update set priority = excluded.priority`;
            else if (kind === 2) await tx`update feed_ranked set name = ${random(3) ? "n" + random(1000) : "hidden"} where id = ${id}`;
            else await tx`update feed_ranked set priority = ${random(4) ? random(15) : null} where id = ${id}`;
          }
        });
        if (round % 7 === 3) await feed.loadMore(random(40) + 1);
        await feed.sync();
        const all = await truth();
        assert.deepEqual(feed.data, all.slice(0, feed.data.length), `round ${round}`);
      }
      await feed.loadAll();
      assert.deepEqual(feed.data, await truth());
    } finally {
      await sql`delete from feed_ranked where id > 600`;
      await sql`insert into feed_ranked select g, case when g % 11 = 0 then null else g % 13 end, 'n' || (g * 7919 % 1000) from generate_series(1, 600) g on conflict (id) do update set priority = excluded.priority, name = excluded.name`;
    }
  });

  // A value's function that raises as a change is decoded would end the worker, and every live query with it: a build for tests (-DKYBER_FAULTS) raises one where nothing else can.
  test("a commit that changes more rows than are loaded reads them whole again, and its events still turn what was shown into what is", async () => {
    type Bulk = { id: number; rank: number; v: number };
    await sql`drop table if exists feed_bulk`;
    await sql`create table feed_bulk(id int primary key, rank int not null, v int not null)`;
    await sql`insert into feed_bulk select g, g % 97, 0 from generate_series(1, 3000) g`;
    for (const [text, order] of [
      ["select id, rank, v from feed_bulk", (a: Bulk, b: Bulk) => a.id - b.id],
      ["select id, rank, v from feed_bulk order by rank", (a: Bulk, b: Bulk) => a.rank - b.rank || a.id - b.id],
    ] as const) {
      const mirror: Bulk[] = [];
      let replayed = true;
      await using feed = await sql.feed<Bulk>(text, {
        pageSize: 50,
        onAdded: (e) => mirror.splice(e.newIndex, 0, e.row),
        onRemoved: (e) => void (replayed &&= JSON.stringify(mirror.splice(e.oldIndex, 1)[0]) === JSON.stringify(e.row)),
        onChanged: (e) => {
          replayed &&= JSON.stringify(mirror.splice(e.oldIndex, 1)[0]) === JSON.stringify(e.previous);
          mirror.splice(e.newIndex, 0, e.row);
        },
      });
      await feed.loadMore(100);
      mirror.push(...feed.data);
      const truth = async () => (await sql<Bulk[]>`select id, rank, v from feed_bulk`).sort(order).slice(0, feed.data.length);
      const refills = (await server(sql)).feed_refills!;
      // Every row twice in one commit, some gone and some new: more changes than rows loaded.
      await sql.begin(async (tx) => {
        await tx`update feed_bulk set v = v + 1, rank = id * 7 % 97`;
        await tx`update feed_bulk set v = v + 1`;
        await tx`delete from feed_bulk where id % 10 = 3`;
        await tx`insert into feed_bulk select g, g % 89, -1 from generate_series(3001, 3400) g`;
      });
      await feed.sync();
      assert.ok((await server(sql)).feed_refills! > refills, `a read whole again for ${text}`);
      assert.ok(replayed, "each event's row was where its index said");
      assert.deepEqual(mirror, feed.data);
      assert.deepEqual(feed.data, await truth());
      // A change to a few rows is probed, as before.
      await sql`update feed_bulk set v = 100 where id in (select id from feed_bulk order by rank, id limit 3)`;
      await feed.sync();
      assert.ok(replayed);
      assert.deepEqual(mirror, feed.data);
      assert.deepEqual(feed.data, await truth());
      await sql`update feed_bulk set rank = id % 97, v = 0`;
      await sql`delete from feed_bulk where id > 3000`;
      await sql`insert into feed_bulk select g, g % 97, 0 from generate_series(1, 3000) g on conflict do nothing`;
    }
  });

  test("a feed ordered by a virtual generated column, which no tuple holds, probes every change", async (t) => {
    if (Number((await sql`select current_setting('server_version_num')::int as v`)[0]!.v) < 180000) return t.skip("virtual generated columns, from Postgres 18");
    await sql`drop table if exists feed_virtual`;
    await sql`create table feed_virtual(id int primary key, i int, v int generated always as (i * 3) virtual)`;
    await sql`insert into feed_virtual(id, i) select g, g from generate_series(1, 100) g`;
    await using feed = await sql<{ id: number; i: number; v: number }[]>`select id, i, v from feed_virtual order by v`.feed({ pageSize: 5 });
    // Read off the tuple, its v would be null, which sorts past what is loaded.
    await sql`insert into feed_virtual(id, i) values (1000, 2)`;
    await sql`update feed_virtual set i = 0 where id = 50`;
    await feed.sync();
    assert.deepEqual(feed.data.map((r) => r.id), [50, 1, 2, 1000, 3, 4, 5]);
  });

  test("a value that raises as a change is decoded sends the change to a probe, and the worker carries on (KYBER_FAULTS)", { timeout: 60_000 }, async (t) => {
    const on = (await sql<{ on: string | null }[]>`select current_setting('kyber.feed_faults', true) as on`)[0]!.on;
    if (on === null) return t.skip("kyber was built without -DKYBER_FAULTS, which plants the error this needs");
    const name = "kyber_test_feed_faults";
    const admin = new Postgres(url!, { max: 1 });
    const own = postgres(Object.assign(new URL(url!), { pathname: `/${name}` }).href);
    try {
      await dropWithWorker(admin, name);
      await admin.query(`create database ${name} template template0`);
      await own`create extension kyber`;
      await own`create table ranked(id int primary key, priority int)`;
      await own`insert into ranked select g, g from generate_series(1, 100) g`;
      // The worker reads the setting when it starts, which it does for this database's first live query.
      await admin.query(`alter database ${name} set kyber.feed_faults = 2`);
      await using feed = await own<{ id: number; priority: number }[]>`select id, priority from ranked order by priority`.feed({ pageSize: 10 });
      const worker = async () => (await own<{ pid: number }[]>`select pid from pg_stat_activity where backend_type = 'kyber worker' and datname = current_database()`)[0]?.pid;
      const pid = await worker();
      // Past what is loaded, so only the planted error makes it reach the feed: its probe finds it past what is loaded and lets it go.
      await own`update ranked set priority = 500 where id = 50`;
      // Into what is loaded, past the planted errors: it joins the ten rows loaded, and none leaves.
      await own`update ranked set priority = -1 where id = 60`;
      await feed.sync();
      assert.deepEqual(feed.data.map((r) => r.id), [60, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
      assert.equal(await worker(), pid, "the worker that decoded the changes is the one still running");
    } finally {
      await own.end();
      await dropWithWorker(admin, name);
      await admin.end();
    }
  });

  test("a statement a feed cannot follow is refused with the reason", async () => {
    await assert.rejects(sql`select i.id from feed_items i join feed_joined j on j.item = i.id`.feed(), /reads one table/);
    await assert.rejects(sql`select id from feed_items order by id limit 5`.feed(), /no LIMIT/);
    // The delta path keeps aggregates and windows by group, and a feed's rows are each one row of its table.
    await assert.rejects(sql`select count(*) from feed_items`.feed(), /no aggregate, GROUP BY, DISTINCT or window function/);
    await assert.rejects(sql`select v, count(*) from feed_items group by v`.feed(), /no aggregate, GROUP BY, DISTINCT or window function/);
    await assert.rejects(sql`select id, v, row_number() over (partition by v order by id) from feed_items`.feed(), /no aggregate, GROUP BY, DISTINCT or window function/);
    await assert.rejects(sql`select distinct on (v) id, v from feed_items order by v, id`.feed(), /no aggregate, GROUP BY, DISTINCT or window function/);
    await assert.rejects(sql`select distinct v from feed_items`.feed(), /no aggregate, GROUP BY, DISTINCT or window function/);
    await assert.rejects(sql`select id, v from feed_items where id < 10 union all select id, v from feed_items where id > 2490`.feed(), /no UNION|set operation/);
    // The delta path keys a table with no key by its whole row, and a feed loads rows in the order of a key.
    await sql`create table if not exists feed_keyless (id int, v text)`;
    await sql`alter table feed_keyless replica identity full`;
    await assert.rejects(sql`select id, v from feed_keyless`.feed(), /replica identity index/);
  });

  test("what this client holds differing from a check ends the feed and takes the statement off the path", async () => {
    // Off the path while the server is up: a statement of its own each run.
    const text = `select id, v, 'mismatch ${process.pid} ${Date.now()}' as tag from feed_items`;
    const mismatches = (await server(sql)).feed_mismatches ?? 0;
    let failed: unknown;
    // A change altered on its way: the probation check of its chunk, in the same turn, finds the difference.
    faults.body = (_id, body) =>
      Array.isArray(body.feed) ? { ...body, feed: (body.feed as unknown[][]).map((c) => (Array.isArray(c[2]) ? [c[0], c[1], (c[2] as string[]).map((v) => (v === "lost" ? "altered" : v)), c[3]] : c)) } : body;
    try {
      const feed = await sql.feed<Row>(text, { pageSize: 10, onError: (e) => (failed = e) });
      await sql`update feed_items set v = 'lost' where id = 2`;
      await until(feed, () => feed.status === "error", "the feed to fail");
      assert.match(String(failed), /differed from a run/);
      assert.equal((await server(sql)).feed_mismatches, mismatches + 1);
      await assert.rejects(sql.feed(text), /stays on runs while the server is up/);
    } finally {
      faults.body = undefined;
      await sql`update feed_items set v = 'v2' where id = 2`;
    }
  });

  test("a feed that starts over partway through a turn's parts drops the parts it held of the old subscription", async () => {
    // Small results, so that reading what is loaded whole again takes several parts.
    const small = postgres(url!, { max: 2, connection: { "kyber.max_result_bytes": "4096" } as Record<string, string> });
    await sql`drop table if exists feed_parts`;
    await sql`create table feed_parts(id int primary key, v int not null)`;
    await sql`insert into feed_parts select g, 0 from generate_series(1, 2000) g`;
    let refillParts = 0;
    try {
      await using feed = await small<{ id: number; v: number }[]>`select id, v from feed_parts`.feed({ pageSize: 500 });
      await feed.loadAll();
      // The second part of a turn read whole again goes missing: the client subscribes again, holding the first.
      faults.body = (_id, body) => (body.refill !== undefined && ++refillParts === 2 ? null : body);
      await sql.begin(async (tx) => {
        await tx`update feed_parts set v = v + 1`;
        await tx`update feed_parts set v = v + 1`;
      });
      await until(feed, () => refillParts >= 2 && feed.status === "live" && feed.data.length === 2000 && feed.data.every((r) => r.v === 2), "the feed to load again");
      faults.body = undefined;
      // The next turn's changes are its own: none of the old subscription's parts come with them.
      await sql`update feed_parts set v = 3 where id = 7`;
      await feed.sync();
      assert.equal(feed.data.length, 2000);
      assert.deepEqual(feed.data.filter((r) => r.v !== 2), [{ id: 7, v: 3 }]);
      assert.deepEqual(feed.data.map((r) => r.id), Array.from({ length: 2000 }, (_, i) => i + 1));
    } finally {
      faults.body = undefined;
      await small.end();
    }
  });

  test("the worker holds no row of a feed, and the feeds of one statement share its plans", async () => {
    const open = () => sql<Row[]>`select id, v, 'held' as tag from feed_items`.feed({ pageSize: 1000 });
    // The worker counts what it holds beyond each query's own memory once a second.
    const held = async () => {
      await new Promise((resolve) => setTimeout(resolve, 2200));
      return (await server(sql)).memory!;
    };
    await using first = await open();
    await first.loadAll();
    const before = await held();
    const more: LiveFeed<Row>[] = [];
    try {
      for (let i = 0; i < 5; i++) {
        const feed = await open();
        await feed.loadAll();
        assert.equal(feed.data.length, 2500);
        more.push(feed);
      }
      const each = ((await held()) - before) / more.length;
      const text = first.data.reduce((n, r) => n + JSON.stringify(r).length, 0);
      // A watch of these rows holds every row's text and its hashes; a feed in its key's order holds a place per read, and its statement's classification and plans are the first feed's.
      assert.ok(each < text / 4, `the worker grew by ${each} bytes a feed for ${text} bytes of rows`);
    } finally {
      for (const feed of more) await feed.close();
    }
  });
});
