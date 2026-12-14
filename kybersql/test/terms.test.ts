// A read set's terms, evaluated by the worker as it decodes: in its own session, under the server's settings and not the query's, on rows no scan gave them, with types as they are by then. A comparison that reads a setting is not replayed there, so a change the query's time zone lets in is not missed; and a term that can no longer be evaluated counts as a match, where it used to end the worker and with it every live query of the database. In a database of its own.
import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";
import { Postgres } from "./reference/index.ts";
import { dropWithWorker, liveSkip, onRing, sleep } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await liveSkip(url);
const name = "kyber_test_terms";

describe("a read set's terms in the worker's session", { skip }, () => {
  const db = url ? Object.assign(new URL(url), { pathname: `/${name}` }).href : "";
  const admin = new Postgres(url!, { max: 1 });
  const sql = new Postgres(db, { max: 6 });
  const server = async () => JSON.parse(((await sql.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s) as { reruns: number; deltas: number; probes: number; coarse_queries: { statement: string }[] };
  const worker = async () => ((await admin.query<{ pid: number }>(`select pid from pg_stat_activity where datname = '${name}' and backend_type = 'kyber worker'`)) as { pid: number }[]).map((r) => r.pid);
  const drop = async () => {
    await admin.query(`select pg_terminate_backend(pid) from pg_stat_activity where datname = '${name}' and backend_type = 'kyber worker'`);
    for (let i = 0; i < 100 && (await admin.query(`select 1 from pg_replication_slots where database = '${name}' and active`)).length > 0; i++) await sleep(50);
    await dropWithWorker(admin, name);
  };
  before(async () => {
    await drop();
    await admin.query(`create database ${name} template template0`);
    await sql.query("create extension kyber");
    await sql.query("create table by (id int primary key, n int not null default 0)");
    await sql.query("insert into by values (1)");
  });
  after(async () => {
    try {
      await sql.end();
      await drop();
    } finally {
      await admin.end();
    }
  });

  // Kiribati's Line Islands are at UTC+14, where each day starts before it does anywhere else: 10:30 UTC on the 1st is the 2nd there, and the 1st in every other zone, the server's among them.
  const zones: [string, string[], string, string[], string][] = [
    [
      "a timestamptz against a date",
      ["create table tz_date (id int primary key, ts timestamptz not null)", "insert into tz_date select g, timestamptz '2000-01-01 00:00+00' + g * interval '1 minute' from generate_series(1, 5000) g", "create index on tz_date (ts)", "analyze tz_date"],
      "select id from tz_date where ts >= $1::date order by id",
      ["2026-01-02"],
      "insert into tz_date values (9001, '2026-01-01 10:30+00')",
    ],
    [
      "a timestamp against a timestamptz",
      ["create table tz_plain (id int primary key, ts timestamp not null)", "insert into tz_plain select g, timestamp '2000-01-01 00:00' + g * interval '1 minute' from generate_series(1, 5000) g", "create index on tz_plain (ts)", "analyze tz_plain"],
      "select id from tz_plain where ts >= $1::timestamptz order by id",
      ["2026-01-01 10:00+00"],
      // Midnight on the 2nd there is 10:00 UTC on the 1st: a local 00:30 on the 2nd is past it there, and before it in every other zone.
      "insert into tz_plain values (9001, '2026-01-02 00:30')",
    ],
  ];
  for (const [title, setup, text, params, write] of zones) {
    test(`${title}, under the query's time zone and not the server's`, async () => {
      for (const s of setup) await sql.query(s);
      const there = sql.as({ settings: { TimeZone: "Pacific/Kiritimati" } });
      const live = await there.watch<{ id: number }>(text, params);
      try {
        assert.deepEqual(live.data, []);
        await sql.query(write);
        await live.sync();
        assert.deepEqual(live.data, [{ id: 9001 }], "the row is in the result under the query's time zone");
        assert.deepEqual(live.data, await there.query(text, params));
        if (await onRing(sql)) {
          // On the commit ring a write reaches the query by the index pages its scan locked, which read no setting, and its filter leaves the comparison out: nothing is read whole.
          await live.sync();
          assert.equal((await server()).coarse_queries.some((q) => q.statement === text), false, "not reported among the queries that read a table whole");
          return;
        }
        // The comparison reads TimeZone, so it is no term of the read set: the query watches the table whole, and is reported so, once the worker has counted it.
        let reported = false;
        for (let i = 0; i < 100 && !reported; i++) {
          reported = (await server()).coarse_queries.some((q) => q.statement === text);
          if (!reported) await sleep(50);
        }
        assert.ok(reported, "reported among the queries that read a table whole");
      } finally {
        await live.close();
      }
    });
  }

  test("a comparison that reads a setting is left out, and the terms beside it still narrow the read set", async () => {
    await sql.query("create table tz_ten (id int primary key, tenant int not null, ts timestamptz not null, n int not null default 0)");
    await sql.query("insert into tz_ten select g, g % 50, timestamptz '2000-01-01 00:00+00' + g * interval '1 minute', 0 from generate_series(1, 5000) g");
    await sql.query("create index on tz_ten (tenant, ts)");
    await sql.query("analyze tz_ten");
    const text = "select id from tz_ten where tenant = $1 and ts >= $2::date order by id";
    const there = sql.as({ settings: { TimeZone: "Pacific/Kiritimati" } });
    const live = await there.watch<{ id: number }>(text, [7, "2026-01-02"]);
    try {
      await live.sync();
      const before = await server();
      for (let i = 0; i < 5; i++) await sql.query(`insert into tz_ten values (${9100 + i}, 8, '2026-01-01 10:30+00')`);
      await live.sync();
      const quiet = await server();
      assert.equal(quiet.reruns + quiet.deltas - before.reruns - before.deltas, 0, "another tenant's rows reach nothing");
      await sql.query("insert into tz_ten values (9200, 7, '2026-01-01 10:30+00')");
      await live.sync();
      assert.deepEqual(live.data, [{ id: 9200 }]);
    } finally {
      await live.close();
    }
  });

  /** A live query on another table of the database, which must outlive whatever a term does: the same worker serves both. */
  const bystander = async () => {
    const by = await sql.watch<{ n: number }>("select n from by where id = 1");
    const [pid] = await worker();
    assert.ok(pid, "the database has its worker");
    return {
      async alive() {
        const [{ n }] = (await sql.query<{ n: number }>("update by set n = n + 1 where id = 1 returning n")) as [{ n: number }];
        await by.sync();
        assert.deepEqual(by.data, [{ n }], "a live query on another table still follows its writes");
        assert.deepEqual(await worker(), [pid], "the worker is the one that was there");
      },
      close: () => by.close(),
    };
  };

  test("a composite type given a column: a term whose value no longer reads is a match, and the worker goes on", async () => {
    await sql.query("create type pt as (a int, b int)");
    await sql.query("create table comp (id int primary key, v pt)");
    await sql.query("insert into comp select g, row(g, g)::pt from generate_series(1, 5000) g");
    await sql.query("create index on comp (v)");
    await sql.query("analyze comp");
    await sql.query("create table comp_pick (id int primary key, v pt)");
    await sql.query("insert into comp_pick values (1, row(7, 7))");
    const by = await bystander();
    // The value comes from a row of another table, so the statement still runs once the type has changed, and its scan of comp is a range of the index: the range's term holds the value as the type wrote it then.
    const text = "select id from comp where v = (select v from comp_pick where id = 1) order by id";
    const live = await sql.watch<{ id: number }>(text);
    try {
      assert.deepEqual(live.data, [{ id: 7 }]);
      await sql.query("alter type pt add attribute z int");
      await sql.query("insert into comp values (9001, row(1, 2, 3))");
      await sql.query("insert into comp values (9002, row(7, 7, null))");
      await live.sync();
      assert.deepEqual(live.data, await sql.query(text));
      assert.deepEqual(live.data, [{ id: 7 }, { id: 9002 }]);
      await by.alive();
    } finally {
      await live.close();
      await by.close();
    }
  });

  test("an enum's label renamed in the transaction that writes: the term is a match, and the worker goes on", async () => {
    await sql.query("create type mood as enum ('sad', 'ok', 'happy')");
    await sql.query("create table moods (id int primary key, m mood not null)");
    await sql.query("insert into moods select g, case when g = 7 then 'ok' else 'sad' end::mood from generate_series(1, 5000) g");
    await sql.query("create index on moods (m)");
    await sql.query("analyze moods");
    await sql.query("create table moods_pick (id int primary key, m mood not null)");
    await sql.query("insert into moods_pick values (1, 'ok')");
    const by = await bystander();
    // The term holds the label as it was sent, which the type no longer has once the transaction renames it.
    const text = "select id from moods where m = (select m from moods_pick where id = 1)";
    // With three labels and a value the planner cannot see, it would read the table whole, or by its primary key for an ORDER BY, and no term would be evaluated.
    const live = await sql.as({ settings: { enable_seqscan: "off", enable_bitmapscan: "off" } }).watch<{ id: number }>(text);
    const ids = (rows: readonly { id: number }[]) => rows.map((r) => r.id).sort((a, b) => a - b);
    try {
      assert.deepEqual(ids(live.data), [7]);
      await sql.transaction(async (tx) => {
        await tx.query("alter type mood rename value 'ok' to 'fine'");
        await tx.query("insert into moods values (9001, 'fine')");
      });
      await live.sync();
      assert.deepEqual(ids(live.data), ids(await sql.query<{ id: number }>(text)));
      assert.deepEqual(ids(live.data), [7, 9001]);
      await by.alive();
    } finally {
      await live.close();
      await by.close();
    }
  });

  test("a term given more to work on than the plugin allows is not asked: its row counts as a match, and the run decides", async () => {
    await sql.query("create table js (id int primary key, d jsonb not null)");
    await sql.query("insert into js select g, jsonb_build_array(g) from generate_series(1, 2000) g");
    await sql.query("create index on js using gin (d)");
    await sql.query("analyze js");
    const numbers = (n: number) => Array.from({ length: n }, (_, i) => i + 1);
    // With 2,001 keys to look up, the planner would rather read this small table by its primary key and filter each row: no term would be recorded, and every row would run the query.
    const scan = sql.as({ settings: { enable_seqscan: "off", enable_indexscan: "off" } });
    const text = "select id from js where d @> $1::jsonb order by id";
    // No row holds -1, nor will one: asked, either term says of every row that it is no match, and nothing runs.
    const small = await scan.watch<{ id: number }>(text, [JSON.stringify([1, -1])]);
    const large = await scan.watch<{ id: number }>(text, [JSON.stringify([...numbers(2000), -1])]);
    try {
      await small.sync();
      await large.sync();
      assert.deepEqual((await server()).coarse_queries.filter((q) => q.statement === text), [], "each reads its index by a term");
      const before = (await server()).reruns;
      if (await onRing(sql)) {
        // On the commit ring no term is asked. A new row waits in the index's pending list until a vacuum, and every scan locks that list whole, so each insert reaches both queries, and a probe of each by the row's key decides.
        const was = (await server()).probes;
        for (const [i, row] of [[1, [5001, 5002, 5003]], [2, numbers(2000).map((n) => n + 5000)]] as const) {
          await sql.query("insert into js values ($1, $2::jsonb)", [9000 + i, JSON.stringify(row)]);
          await small.sync();
          await large.sync();
          const now = await server();
          assert.equal(now.probes - was, 2 * i, `insert ${i} probed both queries`);
          assert.equal(now.reruns - before, 0, `insert ${i} ran neither`);
        }
        assert.deepEqual(small.data, []);
        assert.deepEqual(large.data, []);
        return;
      }
      // A row of a few bytes: 10 kB of parameter against it is within what a term may be given.
      await sql.query("insert into js values (9001, $1::jsonb)", [JSON.stringify([5001, 5002, 5003])]);
      await small.sync();
      await large.sync();
      assert.equal((await server()).reruns - before, 0, "both terms were asked, and neither matched");
      // A row of 2,000 numbers: a containment of one such array in another is a comparison for each pair of their elements.
      await sql.query("insert into js values (9002, $1::jsonb)", [JSON.stringify(numbers(2000).map((n) => n + 5000))]);
      await small.sync();
      await large.sync();
      assert.equal((await server()).reruns - before, 1, "the large parameter's term was not asked, and its query ran");
      assert.deepEqual(small.data, []);
      assert.deepEqual(large.data, []);
    } finally {
      await small.close();
      await large.close();
    }
  });

  test("a term that takes too long over a row is stopped: its rows count as matches from then on, and the run decides", { timeout: 120_000 }, async () => {
    await sql.query("create table held_up (id int primary key, d jsonb not null)");
    await sql.query("insert into held_up select g, jsonb_build_array(g + 10) from generate_series(1, 2000) g");
    await sql.query("create index on held_up using gin (d)");
    await sql.query("analyze held_up");
    const by = await bystander();
    // Each `.**` yields every level below the one it is at, so ten of them over a hundred nested arrays yield about 100^10 / 10! items: years, for 201 bytes, where no size is large. The index looks the row up by the 2 it does not hold, so no run meets it.
    const path = `$${".**".repeat(10)} ? (@ == 2)`;
    const text = "select id from held_up where d @? $1::jsonpath order by id";
    const live = await sql.as({ settings: { enable_seqscan: "off" } }).watch<{ id: number }>(text, [path]);
    try {
      assert.deepEqual(live.data, []);
      // The worker publishes its counts at the end of a pass, after it has delivered the first result: a sync is answered by a later one.
      await live.sync();
      assert.deepEqual((await server()).coarse_queries.filter((q) => q.statement === text), [], "it reads its index by a term");
      const before = (await server()).reruns;
      if (await onRing(sql)) {
        // On the commit ring no term is asked: a new row waits in the index's pending list, which every scan locks whole, so each insert reaches the query, and a probe by the row's key decides.
        // That probe asks the function of the deep row, where the index would not: it gives way to a run at its bound, a second, and from then on the query's changes run with no probe, as a term that took too long stays a match.
        const probes: number[] = [];
        const runs: number[] = [];
        for (const [i, row] of [[1, "[5]"], [2, `${"[".repeat(100)}1${"]".repeat(100)}`], [3, "[6]"]] as const) {
          const was = (await server()).probes;
          await sql.query("insert into held_up values ($1, $2::jsonb)", [9000 + i, row]);
          await live.sync({ timeout: 5_000 });
          const now = await server();
          probes.push(now.probes - was);
          runs.push(now.reruns - before);
        }
        assert.deepEqual(probes, [1, 0, 0], "the deep row's probe gave way, uncounted, and the row after it ran with none");
        assert.deepEqual(runs, [0, 1, 2], "the first row's probe decided, and the deep row and the row after it ran");
        assert.deepEqual(live.data, []);
        await by.alive();
        return;
      }
      // A row of a few bytes: the term is asked, says it is no match, and nothing runs.
      await sql.query("insert into held_up values (9001, '[5]')");
      await live.sync();
      assert.equal((await server()).reruns - before, 0, "the term was asked, and the row was no match");
      // Asked to its end, the term would hold the worker for as long as it took, every other live query of the database waiting behind it.
      await sql.query("insert into held_up values (9002, (repeat('[', 100) || '1' || repeat(']', 100))::jsonb)");
      // The row goes to a run, which asks the index. A probe of the row by its key would ask the function again, in the executor, for the whole of kyber.rerun_timeout, 10 s.
      await live.sync({ timeout: 5_000 });
      assert.equal((await server()).reruns - before, 1, "stopped, the term counted the row as a match, and the query ran");
      assert.deepEqual(live.data, []);
      // The term is not asked again: a row it would have called no match runs the query too.
      await sql.query("insert into held_up values (9003, '[6]')");
      await live.sync();
      assert.equal((await server()).reruns - before, 2, "the term stays a match for every row");
      await by.alive();
    } finally {
      await live.close();
      await by.close();
    }
  });

  test("a term whose function raises on a row the scan never met: the query ends with Postgres's error, and the worker goes on", async (t) => {
    if ((await sql.query("select 1 from pg_available_extensions where name = 'pg_trgm'")).length === 0) return t.skip("pg_trgm is not installed for this server");
    await sql.query("create extension if not exists pg_trgm");
    await sql.query("create table docs (id int primary key, body text not null)");
    await sql.query("insert into docs select g, 'document ' || g from generate_series(1, 2000) g");
    await sql.query("create index on docs using gin (body gin_trgm_ops)");
    await sql.query("analyze docs");
    const by = await bystander();
    // No row holds the pattern's trigrams, so the index returns none and LIKE is never called: the run does not fail, and the read set's term is LIKE with a pattern it refuses.
    const text = "select id from docs where body like '%qqq\\' order by id";
    const ended: unknown[] = [];
    const live = await sql.as({ settings: { enable_seqscan: "off" } }).watch<{ id: number }>(text, [], { onError: (e) => ended.push(e) });
    try {
      assert.deepEqual(live.data, []);
      await sql.query("insert into docs values (9001, 'qqqq')");
      await assert.rejects(live.sync(), /LIKE pattern must not end with escape character/);
      assert.equal(live.status, "error");
      assert.equal(ended.length, 1);
      await by.alive();
    } finally {
      await live.close();
      await by.close();
    }
  });
});
