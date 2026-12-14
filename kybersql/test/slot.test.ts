// The worker's logical slot on a server with default settings: what it costs, and what ends it.
import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";
import { Postgres } from "./reference/index.ts";
import { decodeLogically, dropWithWorker, liveSkip, raceWorkerStart, Reader } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skipped = await liveSkip(url);
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const at = (db: string) => Object.assign(new URL(url!), { pathname: `/${db}` }).href;

describe("the worker's slot", { skip: skipped }, () => {
  const admin = new Postgres(url ?? "", { max: 2 });
  const dropDatabase = (name: string) => dropWithWorker(admin, name);
  const fresh = async (name: string): Promise<Postgres> => {
    await dropDatabase(name);
    await admin.query(`create database ${name} template template0`);
    const sql = new Postgres(at(name), { max: 4 });
    await sql.query("create extension kyber");
    return sql;
  };

  after(async () => {
    await admin.end();
  });

  describe("a transaction past logical_decoding_work_mem", () => {
    const name = "kyber_test_streamed";
    let sql: Postgres;
    /** Every stream the worker's slot has started. */
    const streams = async (): Promise<number> => {
      await admin.query("select pg_stat_clear_snapshot()");
      const [row] = (await admin.query<{ n: number }>(`select coalesce(sum(s.stream_txns), 0)::int4 as n from pg_stat_replication_slots s join pg_replication_slots r using (slot_name) where r.database = '${name}'`)) as [{ n: number }];
      return row.n;
    };
    const reruns = async (): Promise<number> => {
      const [row] = (await sql.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }];
      return JSON.parse(row.s).reruns as number;
    };
    /** Runs `then` with a transaction open that wrote the last `rows` rows of the table, and was streamed. */
    const whileStreamed = async (rows: number, then: () => Promise<void>, end: "commit" | "rollback"): Promise<void> => {
      const before = await streams();
      const rolledBack = new Error("rolled back");
      const open = new Postgres(at(name), { max: 1 });
      try {
        await open.transaction(async (tx) => {
          await tx.query(`update t set v = v + 1 where id >= ${5001 - rows}`);
          for (let i = 0; i < 200 && (await streams()) === before; i++) await sleep(50);
          assert.ok((await streams()) > before, "the worker streamed the transaction");
          await then();
          if (end === "rollback") throw rolledBack;
        });
      } catch (e) {
        if (e !== rolledBack) throw e;
      } finally {
        await open.end();
      }
    };

    before(async () => {
      sql = await fresh(name);
      // A stream is logical decoding's: the commit ring hands a transaction over whole when it commits.
      await decodeLogically(sql, admin, name);
      await admin.query(`alter database ${name} set logical_decoding_work_mem = '64kB'`);
      await admin.query(`alter database ${name} set kyber.rerun_timeout = 10000`);
      await admin.query(`alter database ${name} set kyber.rerun_max_share = 100`);
      await sql.end();
      sql = new Postgres(at(name), { max: 4 });
      await sql.query("create table t (id int primary key, v int not null)");
      await sql.query("insert into t select g, 0 from generate_series(1, 5000) g");
    });
    after(async () => {
      await sql.end();
      await dropDatabase(name);
    });

    test("reaches a query only when it commits", async () => {
      const live = await sql.watch<{ v: number }>("select v from t where id = 1001", []);
      const reader = new Reader(live);
      await reader.next();
      const before = live.data[0]!.v;
      await whileStreamed(
        4000,
        async () => {
          const ran = await reruns();
          await reader.none(300);
          assert.equal(await reruns(), ran, "no rerun while it is open");
        },
        "commit",
      );
      await live.sync();
      assert.equal(live.data[0]!.v, before + 1);
      await live.close();
    });

    test("a type it changes reaches the query whose function holds the type, when it commits", async () => {
      await sql.query("create type streamed_pair as (a int, b int)");
      await sql.query("create function streamed_pair_text(i int) returns text language plpgsql stable as $$ declare p streamed_pair; begin p.a := i; p.b := 0; return p::text; end $$");
      await sql.query("create table held (id int primary key)");
      await sql.query("insert into held values (1)");
      // Nothing the transaction writes is in this query's read set, and no plan of it shows the type.
      const live = await sql.watch<{ v: string }>("select streamed_pair_text(id) as v from held order by id", []);
      await live.sync();
      assert.deepEqual(live.data, [{ v: "(1,0)" }]);
      const before = await streams();
      const open = new Postgres(at(name), { max: 1 });
      try {
        await open.transaction(async (tx) => {
          await tx.query("update t set v = v + 1 where id >= 1001");
          for (let i = 0; i < 200 && (await streams()) === before; i++) await sleep(50);
          assert.ok((await streams()) > before, "the worker streamed the transaction");
          // In a block of its own, after the rows already streamed, and with rows after it.
          await tx.query("alter type streamed_pair add attribute z int");
          await tx.query("update t set v = v + 1 where id >= 1001");
        });
      } finally {
        await open.end();
      }
      await live.sync();
      assert.deepEqual(live.data, [{ v: "(1,0,)" }]);
      await live.close();
    });

    test("a type it makes and then changes reaches no query: the type was in no result", async () => {
      await sql.query("create table apart (id int primary key)");
      await sql.query("insert into apart values (1)");
      const live = await sql.watch<{ id: number }>("select id from apart order by id", []);
      await live.sync();
      const before = await streams();
      const ran = await reruns();
      const open = new Postgres(at(name), { max: 1 });
      try {
        await open.transaction(async (tx) => {
          await tx.query("update t set v = v + 1 where id >= 1001");
          for (let i = 0; i < 200 && (await streams()) === before; i++) await sleep(50);
          assert.ok((await streams()) > before, "the worker streamed the transaction");
          // Each made in one block and changed in a later one, whose snapshot shows it as it shows a type that was there before.
          await tx.query("create type streamed_own as (a int)");
          await tx.query("create domain streamed_own_d as int");
          await tx.query("update t set v = v + 1 where id >= 1001");
          await tx.query("alter type streamed_own add attribute b int");
          await tx.query("alter domain streamed_own_d add check (value > 0)");
          await tx.query("update t set v = v + 1 where id >= 1001");
          await tx.query("drop type streamed_own");
          await tx.query("drop domain streamed_own_d");
          await tx.query("update t set v = v + 1 where id >= 1001");
        });
      } finally {
        await open.end();
      }
      await live.sync();
      await sleep(300);
      assert.equal(await reruns(), ran, "no query ran again");
      await live.close();
    });

    test("a transaction that rolled back before its changes are read costs a catalog read nothing later", async () => {
      await sql.query("create type mood as enum ('sad', 'ok', 'happy')");
      await sql.query("create table m (id int primary key, mood mood not null, pad text)");
      await sql.query("insert into m select g, 'ok', '' from generate_series(1, 2000) g");
      await sql.query("create index on m (mood)");
      await sql.query("create table slow (id int primary key, v int)");
      await sql.query("insert into slow values (1, 0)");
      await sql.query("analyze m");
      const [{ t }] = (await admin.query("select pg_postmaster_start_time()::text as t")) as unknown as [{ t: string }];
      // From 18, Postgres drops a transaction it finds rolled back rather than stream it.
      const server18 = Number((await admin.query<{ v: string }>("select current_setting('server_version_num') as v"))[0]!.v) >= 180000;
      const live = await sql.as({ settings: { enable_seqscan: "off", enable_bitmapscan: "off" } }).watch<{ id: number }>("select id from m where mood = 'sad' order by id", []);
      // A rerun holds the worker from reading the WAL, so that all of what follows is behind it when it reads again.
      await sql.query("create or replace function hold(seconds float8) returns int language plpgsql as $$ declare slept text; begin slept := pg_sleep(seconds)::text; return 1; end $$");
      const held = await sql.watch("select hold(3), v from slow where id = 1", []);
      await sql.query("update slow set v = v + 1");
      const inRun = () => admin.query("select 1 from pg_stat_activity where backend_type = 'kyber worker' and state = 'active' and query like '%hold(3)%'");
      for (let i = 0; i < 400 && (await inRun()).length === 0; i++) await sleep(5);
      // The catalog moved, so the worker reads what is behind it with empty caches; and this finds the table again, in a change that looks at no term.
      await sql.query("alter table slow add column z int");
      await sql.query("delete from m where id = 1");
      const was = await streams();
      const rolledBack = new Error("rolled back");
      await sql
        .transaction(async (tx) => {
          await tx.query("update m set pad = repeat('x', 50), mood = 'sad'");
          throw rolledBack;
        })
        .catch((e) => {
          if (e !== rolledBack) throw e;
        });
      // Rolled back before the worker reads it, so its first look in the catalog for the term fails, and Postgres takes that failure for the rollback it is. The next row to reach the term must not use what the look left half done.
      await sql.query("update m set mood = 'sad' where id = 7");
      await live.sync({ timeout: 30_000 });
      assert.deepEqual(live.data, [{ id: 7 }]);
      assert.deepEqual(await admin.query("select pg_postmaster_start_time()::text as t"), [{ t }], "the server did not restart");
      for (let i = 0; i < 200 && (await streams()) === was; i++) await sleep(50);
      assert.ok((await streams()) > was || server18, "the worker streamed the transaction");
      await held.close();
      await live.close();
    });

    test("that rolls back reaches nothing", async () => {
      const live = await sql.watch<{ v: number }>("select v from t where id = 1002", []);
      const reader = new Reader(live);
      await reader.next();
      const before = live.data[0]!.v;
      await whileStreamed(4000, async () => {}, "rollback");
      const ran = await reruns();
      await sql.query("update t set v = v where id = 5");
      await live.sync();
      await reader.none(200);
      assert.equal(await reruns(), ran, "the rollback reran nothing");
      assert.equal(live.data[0]!.v, before);
      await live.close();
    });

    test("a savepoint of it rolled back, its child too, reaches nothing; one released reaches", async () => {
      const live = await sql.watch<{ v: number }>("select v from t where id = 1004", []);
      const before = live.data[0]!.v;
      const streamedIn = async (body: (tx: { query: (text: string) => PromiseLike<unknown> }) => Promise<void>): Promise<void> => {
        const was = await streams();
        const open = new Postgres(at(name), { max: 1 });
        try {
          await open.transaction(async (tx) => {
            await body(tx);
            for (let i = 0; i < 200 && (await streams()) === was; i++) await sleep(50);
            assert.ok((await streams()) > was, "the worker streamed the transaction");
          });
        } finally {
          await open.end();
        }
      };
      const ran = await reruns();
      await streamedIn(async (tx) => {
        await tx.query("savepoint a");
        await tx.query("update t set v = v + 1 where id >= 1001");
        await tx.query("rollback to a");
        await tx.query("update t set v = v + 1 where id = 1");
      });
      await streamedIn(async (tx) => {
        await tx.query("savepoint a");
        await tx.query("savepoint b");
        await tx.query("update t set v = v + 1 where id >= 1001");
        await tx.query("release b");
        await tx.query("rollback to a");
        await tx.query("update t set v = v + 1 where id = 2");
      });
      await live.sync();
      assert.equal(await reruns(), ran, "what rolled back reran nothing");
      assert.equal(live.data[0]!.v, before);
      await streamedIn(async (tx) => {
        await tx.query("savepoint a");
        await tx.query("update t set v = v + 1 where id >= 1001");
        await tx.query("release a");
      });
      await live.sync();
      assert.equal(live.data[0]!.v, before + 1);
      assert.ok((await reruns()) > ran, "a streamed commit reruns the query, off the delta path");
      await live.close();
    });

    test("reaches a query subscribed while it was open, though its changes were matched before the query existed", async () => {
      let live: Awaited<ReturnType<typeof subscribe>> | undefined;
      const subscribe = () => sql.watch<{ v: number }>("select v from t where id = 1003", []);
      let before = 0;
      await whileStreamed(
        4000,
        async () => {
          live = await subscribe();
          before = live.data[0]!.v;
        },
        "commit",
      );
      await live!.sync();
      assert.equal(live!.data[0]!.v, before + 1);
      await live!.close();
    });
  });

  test("one worker to a database, however many clients start it at once and however many of them are cancelled while they do", { timeout: 300_000 }, async (t) => {
    const name = "kyber_test_worker_race";
    const sql = await fresh(name);
    try {
      await sql.query("create table t (id int primary key, v int not null)");
      await sql.query("insert into t values (1, 0)");
      // KYBER_TEST_PG_LOG names the test server's log, where a worker that ran beside another says why it left.
      const log = process.env.KYBER_TEST_PG_LOG;
      const race = await raceWorkerStart(admin, at(name), name, 80, { log });
      t.diagnostic(`most at once ${race.most}; ${race.left.length} beside another left, ${race.stayed.length} stayed`);
      assert.deepEqual(race.stayed, [], `a second worker ran beside the first:\n${race.lines.join("\n")}`);
      if (log) for (const pid of race.left) assert.ok(race.lines.some((line) => line.includes(`[${pid}]`) && /: this one ends|terminating background worker/.test(line)), `worker ${pid} ran beside another and left without saying why:\n${race.lines.join("\n")}`);
      // And the one there is serves every live query: none is left with a worker that no longer reads it.
      const live = await sql.watch<{ v: number }>("select v from t where id = 1", []);
      await sql.query("update t set v = 1 where id = 1");
      await live.sync({ timeout: 30_000 });
      assert.deepEqual(live.data, [{ v: 1 }]);
      await live.close();
    } finally {
      await sql.end();
      await dropDatabase(name);
    }
  });

  test("the WAL across segment switches: each page the worker fills its result from, from the WAL buffers or a file, is of its own segment", { timeout: 120_000 }, async () => {
    const name = "kyber_test_segments";
    const sql = await fresh(name);
    try {
      await sql.query("create table t (id int primary key, pad text not null)");
      const live = await sql.watch<{ n: number }>("select count(*)::int as n from t", []);
      const worker = async () => (JSON.parse((await sql.query<{ s: string }>("select kyber.server() as s"))[0]!.s) as { worker: number }).worker;
      const first = await worker();
      let id = 0;
      for (let s = 0; s < 3; s++) {
        await admin.query("select pg_switch_wal()");
        // From 17 the worker reads the page the WAL ends in from the WAL buffers while it fills, and from the new segment's file once it is full.
        for (let i = 0; i < 40; i++) await sql.query("insert into t values ($1, repeat('x', 400))", [String(++id)]);
        await live.sync();
        assert.deepEqual(live.data, [{ n: id }]);
      }
      assert.equal(await worker(), first, "the worker ended");
      await live.close();
    } finally {
      await sql.end();
      await dropDatabase(name);
    }
  });

  test("a server that lists no plugin but the defaults: the worker loads its own, for itself", async () => {
    const sql = await fresh("kyber_test_default");
    try {
      const [{ list }] = (await sql.query<{ list: string | null }>("select current_setting('output_plugin_libraries', true) as list")) as [{ list: string | null }];
      assert.ok(list === null || !/kyber/.test(list), `the test needs a default install, but the list is ${list}`);
      // A live query runs in the worker: only for its own decoding contexts does the worker's session list the plugin.
      const live = await sql.watch<{ s: string | null }>("select current_setting('output_plugin_libraries', true) as s", []);
      assert.deepEqual(live.initialData, [{ s: list }]);
      await live.close();
    } finally {
      await sql.end();
      await dropDatabase("kyber_test_default");
    }
  });
});
