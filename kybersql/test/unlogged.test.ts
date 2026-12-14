// Tracked unlogged tables (kyber.track): after each write to one, alone or in a transaction that writes a logged table too, a live query's result is a fresh run's once sync() says it caught up, and with kyber preloaded a write to a row no query read reruns none of them. A database of its own. Without the preload, test/no-preload.test.ts.
import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";
import { LiveError } from "../src/index.ts";
import { Postgres, type Transaction } from "./reference/index.ts";
import { dropWithWorker, liveSkip, onRing, ownServer, ownServerSkip, Reader, sleep } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await liveSkip(url);
const ownSkip = await ownServerSkip(url);

type Server = { preloaded: boolean; reruns: number; deltas: number; off_path: number; delta_mismatches: number; tracked?: { waiting: number; queued: number; whole: number } };
/** A write: a statement, a transaction of several, or, as a function, whatever a transaction does. */
type Write = string | string[] | ((tx: Transaction) => Promise<unknown>);

describe("tracked unlogged tables", { skip }, () => {
  const name = "kyber_test_unlogged";
  const db = url ? Object.assign(new URL(url), { pathname: `/${name}` }).href : "";
  const admin = new Postgres(url!, { max: 1 });
  const sql = new Postgres(db, { max: 4 });
  const server = async () => JSON.parse(((await sql.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s) as Server;
  let preloaded = false;
  /** On the commit ring, which reads a write to an unlogged table from the heap as it reads a logged table's: no trigger is any part of it. */
  let ring = false;
  before(async () => {
    await dropWithWorker(admin, name);
    await admin.query(`create database ${name} template template0`);
    // Every change a query on the delta path takes builds what it delivers, unchecked until the test compares it with a run.
    for (const setting of ["kyber.delta_probation = 0", "kyber.delta_check_seconds = 0", "kyber.delta_scrub_share = 0"]) await admin.query(`alter database ${name} set ${setting}`);
    await sql.query("create extension kyber");
    preloaded = (await server()).preloaded;
    ring = await onRing(sql);
  });
  after(async () => {
    try {
      await sql.end();
      await dropWithWorker(admin, name);
    } finally {
      await admin.end();
    }
  });

  const write = async (w: Write) => {
    if (typeof w === "string") await sql.query(w);
    else if (Array.isArray(w))
      await sql.transaction(async (tx) => {
        for (const q of w) await tx.query(q);
      });
    else await sql.transaction(w);
  };

  /** Runs each write and holds the live result against a fresh run after each. */
  const scenario = async (setup: string[], text: string, writes: Write[]) => {
    for (const s of setup) await sql.query(s);
    const live = await sql.watch(text, []);
    await live.sync();
    try {
      for (const w of writes) {
        await write(w);
        await live.sync();
        assert.deepEqual(live.data, await sql.query(text), `after ${typeof w === "function" ? w.toString() : JSON.stringify(w)}`);
      }
    } finally {
      await live.close();
    }
  };

  test("an unlogged table is refused until kyber.track tracks it, with the call that does", async () => {
    await sql.query("create unlogged table u0 (id int primary key, v int)");
    if (ring) {
      // Live untracked, as a logged table is.
      await scenario([], "select id, v from u0 order by id", ["insert into u0 values (1, 1)", "update u0 set v = 2 where id = 1"]);
      await sql.query("select kyber.track('u0')");
      await scenario([], "select id, v from u0 order by id", ["insert into u0 values (2, 1)", "delete from u0 where id = 1"]);
      return;
    }
    await assert.rejects(sql.watch("select id, v from u0", []), (e) => e instanceof LiveError && /u0, an unlogged table, .*select kyber\.track\('public\.u0'\) tracks it/.test(e.message));
    await sql.query("select kyber.track('u0')");
    await scenario([], "select id, v from u0 order by id", ["insert into u0 values (1, 1)", "update u0 set v = 2 where id = 1"]);
  });

  test("each write reaches the live query: rows in and out of its range, a savepoint rolled back, a TRUNCATE, and a transaction that writes a logged table too", () =>
    scenario(
      ["create unlogged table u1 (id int primary key, room int not null, name text)", "create table l1 (id int primary key, room int not null)", "select kyber.track('u1')", "insert into l1 values (1, 1), (2, 2)"],
      "select u.id, u.name, l.id as lid from u1 u left join l1 l on l.room = u.room where u.room = 1 order by u.id, l.id",
      [
        "insert into u1 values (1, 1, 'a')",
        "insert into u1 values (2, 2, 'b')",
        "update u1 set name = 'aa' where id = 1",
        "update u1 set room = 1 where id = 2",
        "update u1 set room = 3 where id = 1",
        "delete from u1 where id = 2",
        "insert into u1 select g, 1 + g % 2, 'n' || g from generate_series(10, 40) g",
        async (tx) => {
          await tx.query("insert into u1 values (3, 1, 'kept')");
          await tx
            .transaction(async (s) => {
              await s.query("insert into u1 values (4, 1, 'rolled back')");
              await s.query("update u1 set name = 'rolled back' where id = 3");
              throw new Error("roll back");
            })
            .catch(() => {});
          await tx.query("insert into l1 values (3, 1)");
        },
        ["update l1 set room = 2 where id = 3", "update u1 set name = 'with a logged write' where id = 3"],
        "truncate u1",
        "insert into u1 values (5, 1, 'after the truncate')",
      ],
    ));

  test("a table's shape changed in the transaction that writes it, and an out-of-line value updated beside it and deleted", () =>
    scenario(
      ["create unlogged table u2 (id int primary key, t text, n int)", "select kyber.track('u2')"],
      "select id, md5(t) as t, n, to_jsonb(u2) - 't' as rest from u2 order by id",
      [
        ["insert into u2 values (1, 'one', 1)", "alter table u2 add column extra int default 7", "insert into u2 values (2, 'two', 2, 8)", "update u2 set n = 10 where id = 1"],
        ["alter table u2 drop column extra", "insert into u2 values (3, 'three', 3)"],
        // Hex of random bytes, which compresses too little to stay in the row: stored out of line.
        "insert into u2 select 4, string_agg(md5(random()::text), ''), 4 from generate_series(1, 4000)",
        "update u2 set n = 40 where id = 4",
        "delete from u2 where id = 4",
      ],
    ));

  test("a write to a row no live query read reruns none of them, keyed or not", async (t) => {
    if (!preloaded) return t.skip("a tracked table's rows reach the worker only through the preload's shared memory");
    await sql.query("create unlogged table u3 (id int primary key, room int)");
    // No key at all: what a change reaches is read from its whole old row.
    await sql.query("create unlogged table u4 (room int, who text)");
    await sql.query("select kyber.track('u3'), kyber.track('u4')");
    // Enough rooms that a room's rows are read through the index, a range, rather than by reading the table whole.
    await sql.query("insert into u3 select g, g % 400 from generate_series(1, 4000) g");
    await sql.query("insert into u4 select g % 400, 'w' || g from generate_series(1, 4000) g");
    await sql.query("create index on u3 (room)");
    await sql.query("create index on u4 (room)");
    await sql.query("analyze u3, u4");
    const keyed = await sql.watch("select id from u3 where room = 1 order by id", []);
    const whole = await sql.watch("select who from u4 where room = 1 order by who", []);
    await keyed.sync();
    await whole.sync();
    const a = await server();
    for (const w of ["update u3 set room = 3 where id = 2", "delete from u3 where room = 2", "insert into u3 values (100000, 0)", "update u4 set who = who || '!' where room = 2", "delete from u4 where room = 3", "insert into u4 values (0, 'new')"]) {
      await sql.query(w);
      await keyed.sync();
      await whole.sync();
    }
    const b = await server();
    assert.equal(b.reruns + b.deltas, a.reruns + a.deltas, "no write reached either query");
    if (ring) {
      // The ring carries the rows itself: none went through shared memory, where nothing would take them.
      assert.deepEqual(b.tracked, a.tracked, "no transaction's rows went through shared memory");
      assert.equal(b.tracked!.waiting, 0);
    } else {
      assert.ok(b.tracked!.queued >= a.tracked!.queued + 6, "every transaction's rows went through shared memory");
      assert.equal(b.tracked!.whole, a.tracked!.whole);
      assert.equal(b.tracked!.waiting, 0, "and the worker took every one");
    }
    await sql.query("update u4 set who = 'moved' where who = 'w1'");
    await sql.query("delete from u3 where id = 401");
    await keyed.sync();
    await whole.sync();
    assert.deepEqual(keyed.data, await sql.query("select id from u3 where room = 1 order by id"));
    assert.deepEqual(whole.data, await sql.query("select who from u4 where room = 1 order by who"));
    const c = await server();
    // What else the worker counted, so that a failure says what reached the queries.
    const moved = Object.entries(c as unknown as Record<string, unknown>).filter(([k, v]) => typeof v === "number" && v !== (b as unknown as Record<string, unknown>)[k] && !/ms$|memory|bytes/.test(k)).map(([k, v]) => `${k} ${(v as number) - ((b as unknown as Record<string, number>)[k] ?? 0)}`).join(", ");
    assert.equal(c.reruns + c.deltas, b.reruns + b.deltas + 2, `and a write to each query's rows reached it once: ${moved}`);
    await keyed.close();
    await whole.close();
  });

  test("a message under the tracked tables' prefix from a role with no rights reaches no query", async () => {
    await sql.query("create unlogged table u8 (id int primary key, v int)");
    await sql.query("select kyber.track('u8')");
    await sql.query("insert into u8 select g, g from generate_series(1, 100) g");
    // The first write to a tracked table made the key its messages are signed with.
    const [{ size }] = (await sql.query<{ size: string }>("select (pg_stat_file('kyber_track.key')).size::text as size")) as [{ size: string }];
    assert.equal(size, "32");
    const [{ relid }] = (await sql.query<{ relid: string }>("select 'u8'::regclass::oid::text as relid")) as [{ relid: string }];
    await admin.query("do $$ begin if not exists (select from pg_roles where rolname = 'kyber_unlogged_none') then create role kyber_unlogged_none; end if; end $$");
    const live = await sql.watch("select v from u8 where id = 1", []);
    await live.sync();
    const a = await server();
    try {
      const le = (...n: number[]) =>
        Buffer.concat(
          n.map((x) => {
            const b = Buffer.alloc(4);
            b.writeUInt32LE(x >>> 0);
            return b;
          }),
        );
      for (const mac of [Buffer.alloc(0), Buffer.alloc(16), Buffer.alloc(16, 0xab)])
        await sql.transaction(async (tx) => {
          await tx.query("set local role kyber_unlogged_none");
          const [{ xid }] = (await tx.query<{ xid: string }>("select (txid_current() % 4294967296)::text as xid")) as [{ xid: string }];
          // As track.c lays a message out: its version, rows waiting, this transaction's id, one table, truncated and kept whole.
          const forged = Buffer.concat([le(1, 1, Number(xid), 1, Number(relid), 3), mac]);
          await tx.query("select pg_logical_emit_message(true, 'kyber.track', decode($1, 'hex'))", [forged.toString("hex")]);
        });
      await live.sync();
      const b = await server();
      assert.equal(b.reruns + b.deltas, a.reruns + a.deltas, "no forged message reached the query");
      await sql.query("update u8 set v = 0 where id = 1");
      await live.sync();
      assert.deepEqual(live.data, await sql.query("select v from u8 where id = 1"));
    } finally {
      await live.close();
      await admin.query("drop role kyber_unlogged_none");
    }
  });

  test("a trigger disabled under a live query ends it, saying why, and kyber.track enables it again", async () => {
    await sql.query("create unlogged table u5 (id int primary key)");
    await sql.query("select kyber.track('u5')");
    const live = new Reader(await sql.watch<{ id: number }>("select id from u5 order by id", []));
    await live.next();
    await sql.query("alter table u5 disable trigger kyber_capture");
    if (ring) {
      // The worker does not need the trigger: the query goes on, and another is taken.
      await sql.query("insert into u5 values (1)");
      assert.deepEqual((await live.next()).value, [{ id: 1 }]);
      await scenario([], "select id from u5 order by id", ["insert into u5 values (2)", "delete from u5 where id = 1"]);
      return;
    }
    await assert.rejects(live.next(), (e) => e instanceof LiveError && /u5, an unlogged table/.test(e.message));
    await sql.query("insert into u5 values (1)");
    await assert.rejects(sql.watch("select id from u5", []), (e) => e instanceof LiveError && /kyber\.track/.test(e.message));
    await sql.query("select kyber.track('u5')");
    await scenario([], "select id from u5 order by id", ["insert into u5 values (2)"]);
    // Enabled for some sessions only, it does not see every write.
    await sql.query("alter table u5 enable trigger kyber_capture_truncate");
    await assert.rejects(sql.watch("select id from u5", []), (e) => e instanceof LiveError && /kyber\.track/.test(e.message));
  });

  test("kyber.track refuses a logged, a temporary and a partitioned table, and a role that does not own the table", async () => {
    await sql.query("create table l6 (id int)");
    await assert.rejects(sql.query("select kyber.track('l6')"), /"l6" is logged/);
    await sql.query("create unlogged table p6 (id int) partition by range (id)").catch(async () => {
      // Postgres 18 and later refuse an unlogged partitioned table, and any partitioned table is refused the same.
      await sql.query("create table p6 (id int) partition by range (id)");
    });
    await assert.rejects(sql.query("select kyber.track('p6')"), /"p6" is partitioned/);
    await assert.rejects(
      sql.transaction(async (tx) => {
        await tx.query("create temporary table t6 (id int)");
        await tx.query("select kyber.track('t6')");
      }),
      /"t6" is temporary/,
    );
    await admin.query("do $$ begin if not exists (select from pg_roles where rolname = 'kyber_unlogged_other') then create role kyber_unlogged_other; end if; end $$");
    try {
      await sql.query("create unlogged table u6 (id int)");
      await assert.rejects(
        sql.transaction(async (tx) => {
          await tx.query("set local role kyber_unlogged_other");
          await tx.query("select kyber.track('u6')");
        }),
        /must be owner of table u6/,
      );
    } finally {
      await admin.query("drop role kyber_unlogged_other");
    }
  });

  // A server of its own: the shared one takes no prepared transactions.
  test("a prepared transaction's rows reach the query at its COMMIT PREPARED", { skip: ownSkip }, async () => {
    const own = await ownServer(url!);
    let client: Postgres | undefined;
    try {
      own.restart({ max_prepared_transactions: "2" });
      client = new Postgres(own.url, { max: 2 });
      await client.query("create unlogged table u7 (id int primary key)");
      await client.query("select kyber.track('u7')");
      const live = await client.watch("select id from u7 order by id", []);
      await live.sync();
      own.psql("begin; insert into u7 values (1), (2); prepare transaction 'kyber_unlogged_7';");
      await sleep(50);
      await live.sync();
      assert.deepEqual(live.data, []);
      await client.query("commit prepared 'kyber_unlogged_7'");
      await live.sync();
      assert.deepEqual(live.data, [{ id: 1 }, { id: 2 }]);
      await live.close();
    } finally {
      await client?.end().catch(() => {});
      own.stop();
    }
  });

  test("the delta path built some of these results from tracked rows, and none of them differed from a run", async () => {
    const [{ streaming }] = (await sql.query<{ streaming: string | null }>("select current_setting('debug_logical_replication_streaming', true) as streaming")) as [{ streaming: string | null }];
    const s = await server();
    // Without the preload a write reaches its queries whole, and a streamed transaction reaches them at its commit: runs answer both.
    if (preloaded && streaming !== "immediate") assert.ok(s.deltas > 0);
    assert.equal(s.off_path + s.delta_mismatches, 0);
  });
});
