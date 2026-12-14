// Loss windows (extension/src/tick.c): tables whose commits do not wait for their flush, the flusher that bounds them, and what a crash takes back. A server of its own: it slows the WAL writer, and crashes.
import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";
import { Postgres } from "./reference/index.ts";
import { type OwnServer, ownServer, ownServerSkip, sleep } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await ownServerSkip(url);
// The WAL writer flushes on its own every 10 s at most, and autovacuum commits nothing: a flush these tests see is a commit's own, the flusher's or the worker's.
const quiet = { wal_writer_delay: "10s", autovacuum: "off" };

type Stats = { commits: number; flushes: number; flusher: number | null };

describe("loss windows", { skip }, () => {
  let server: OwnServer;
  let admin: Postgres;
  before(async () => {
    server = await ownServer(url!);
    server.restart(quiet);
    admin = new Postgres(server.url, { max: 2 });
    await admin.query("create table lw_ticked (id int primary key, x int)");
    await admin.query("create table lw_plain (id int primary key, x int)");
    await admin.query("create unlogged table lw_unlogged (id int primary key, x int)");
    // A minute: no flusher's flush comes before these tests look.
    await admin.query("select kyber.loss_window('lw_ticked', '1 minute')");
    await admin.query("create table lw_marks (id int primary key)");
    await admin.query("select kyber.loss_window('lw_marks', '1 minute')");
  });
  after(async () => {
    await admin?.end();
    server?.stop();
  });

  const windowMs = async (table: string) => Number((await admin.query<{ ms: string }>("select (extract(epoch from kyber.loss_window($1::regclass)) * 1000)::text as ms", [table]))[0]!.ms);
  const stats = async () => (JSON.parse((await admin.query<{ s: string }>("select kyber.server() as s"))[0]!.s) as { loss_windows: Stats }).loss_windows;
  const flushedTo = async (at: string) => (await admin.query<{ f: boolean }>("select pg_current_wal_flush_lsn() >= $1::pg_lsn as f", [at]))[0]!.f;
  const refusal = async (statement: string) => {
    try {
      await admin.query(statement);
    } catch (e) {
      return (e as Error).message;
    }
    return "";
  };

  /** Runs the statements in one transaction, and returns where the WAL ended before its commit record: flushed there, the commit is flushed. */
  async function commit(db: Postgres, statements: string[]): Promise<string> {
    return await db.transaction(async (tx) => {
      for (const s of statements) await tx.query(s);
      return (await tx.query<{ l: string }>("select pg_current_wal_insert_lsn()::text as l"))[0]!.l;
    });
  }

  /**
   * Waits for the WAL writer to flush on its own, which it then does not do again for its delay of 10 s, time enough for a test to commit and crash.
   * Until then it flushes at once a commit that fills a page. It checks each 10 s whether 10 s have passed since its last flush, so a check a hair early waits for the next: up to 20 s.
   * The commit is to a table with a window of a minute, which the worker's pass leaves to the flusher, as it would not one to a table with none.
   */
  async function walWriterFlushed(id: number) {
    const off = new Postgres(server.url, { max: 1, connection: { synchronous_commit: "off" } });
    try {
      const at = await commit(off, [`insert into lw_marks values (${id})`]);
      for (let i = 0; i < 2500 && !(await flushedTo(at)); i++) await sleep(10);
      assert.ok(await flushedTo(at), "the WAL writer flushed nothing in 25 s");
    } finally {
      await off.end();
    }
  }

  test("a table's owner declares its window, from 1 ms to a minute, on a logged table", async () => {
    assert.equal(await windowMs("lw_ticked"), 60000);
    assert.equal(await windowMs("lw_plain"), 0);
    await admin.query("create table lw_set (id int primary key)");
    assert.deepEqual(await admin.query("select kyber.loss_window('lw_set', '250 ms')::text as w"), [{ w: "00:00:00.25" }]);
    assert.equal(await windowMs("lw_set"), 250);
    await admin.query("select kyber.loss_window('lw_set', '1 ms')");
    assert.equal(await windowMs("lw_set"), 1);
    // Null and 0 both end it.
    await admin.query("select kyber.loss_window('lw_set', null)");
    assert.equal(await windowMs("lw_set"), 0);
    await admin.query("select kyber.loss_window('lw_set', '20 ms')");
    assert.deepEqual(await admin.query("select kyber.loss_window('lw_set', '0')::text as w"), [{ w: "00:00:00" }]);
    assert.deepEqual(await admin.query("select relid::text from kyber.loss_windows where relid = 'lw_set'::regclass"), []);

    const range = /a loss window is from 1 ms to 1 minute, or 0 for none/;
    for (const w of ["61 seconds", "0.5 ms", "1 day", "1 month", "-1 ms"]) assert.match(await refusal(`select kyber.loss_window('lw_set', '${w}')`), range, w);
    assert.match(await refusal("select kyber.loss_window('lw_unlogged', '10 ms')"), /"lw_unlogged" is unlogged, so a crash takes back all of it/);
    await admin.query("create table lw_parted (id int) partition by range (id)");
    await admin.query("create table lw_part partition of lw_parted for values from (0) to (10)");
    assert.match(await refusal("select kyber.loss_window('lw_parted', '10 ms')"), /is partitioned or a partition/);
    assert.match(await refusal("select kyber.loss_window('lw_part', '10 ms')"), /is partitioned or a partition/);
    await admin.query("create view lw_view as select * from lw_plain");
    assert.match(await refusal("select kyber.loss_window('lw_view', '10 ms')"), /"lw_view" is not a table/);
    assert.match(await refusal("select kyber.loss_window('pg_class', '10 ms')"), /is a system catalog/);
    assert.match(await refusal("select kyber.loss_window('kyber.loss_windows', '10 ms')"), /"loss_windows" is kyber's own/);
    assert.match(await refusal("select kyber.loss_window(null, '10 ms')"), /needs a table/);
    assert.match(await refusal("select kyber.loss_window(4294967295::oid::regclass, '10 ms')"), /does not exist/);
    await admin.query("create role lw_other login");
    await admin.query("create role lw_owners");
    await admin.query("create table lw_owned (id int primary key)");
    await admin.query("alter table lw_owned owner to lw_owners");
    const other = new Postgres(server.url.replace("postgres@", "lw_other@"), { max: 1 });
    const failure = (statement: string) => other.query(statement).then(() => "", (e: Error) => e.message);
    try {
      assert.match(await failure("select kyber.loss_window('lw_plain', '10 ms')"), /must be owner of table lw_plain/);
      assert.match(await failure("select kyber.loss_window('lw_owned', '10 ms')"), /must be owner of table lw_owned/);
      // A member of the owning role may: an owner's privileges are its members'.
      await admin.query("grant lw_owners to lw_other");
      await other.query("select kyber.loss_window('lw_owned', '10 ms')");
      assert.equal(await windowMs("lw_owned"), 10);
      // The table itself is the extension owner's to write, through kyber.loss_window.
      assert.match(await failure("delete from kyber.loss_windows"), /permission denied/);
      assert.deepEqual(await other.query("select relid::text from kyber.loss_windows where relid = 'lw_owned'::regclass"), [{ relid: "lw_owned" }]);
    } finally {
      await other.end();
    }
  });

  test("a dropped table's window goes with it", async () => {
    await admin.query("create table lw_dropped (id int primary key)");
    const [{ oid }] = (await admin.query<{ oid: string }>("select 'lw_dropped'::regclass::oid::text as oid")) as [{ oid: string }];
    await admin.query("select kyber.loss_window('lw_dropped', '10 ms')");
    await admin.query("drop table lw_dropped");
    assert.deepEqual(await admin.query("select 1 from kyber.loss_windows where relid::oid = $1::oid", [oid]), []);
    await admin.query("create schema lw_gone");
    await admin.query("create table lw_gone.t (id int primary key)");
    await admin.query("select kyber.loss_window('lw_gone.t', '10 ms')");
    await admin.query("drop schema lw_gone cascade");
    assert.deepEqual(await admin.query("select relid::text from kyber.loss_windows where relid::text like 'lw_gone%' or relid::oid not in (select oid from pg_class)"), []);
  });

  test("a commit that wrote only tables with a window, or tables that need no flush, does not wait for its flush", async () => {
    const one = new Postgres(server.url, { max: 1 });
    try {
      await one.query("create temp table lw_temp (id int)");
      await admin.query("create table lw_serial (id serial primary key, x int)");
      await admin.query("select kyber.loss_window('lw_serial', '1 minute')");
      await admin.query("create table lw_second (id int primary key)");
      await admin.query("select kyber.loss_window('lw_second', '30 s')");
      const cases: [string, string[]][] = [
        ["one row", ["insert into lw_ticked values (1, 1)"]],
        ["an update and a delete", ["update lw_ticked set x = 2 where id = 1", "delete from lw_ticked where id = 1"]],
        ["two tables with windows", ["insert into lw_ticked values (2, 1)", "insert into lw_second values (2)"]],
        ["an unlogged table beside", ["insert into lw_ticked values (3, 1)", "insert into lw_unlogged values (3, 1)"]],
        ["a temporary table beside", ["insert into lw_ticked values (4, 1)", "insert into lw_temp values (4)"]],
        ["a sequence's default", ["insert into lw_serial (x) values (1)"]],
        ["a data-modifying WITH", ["with moved as (delete from lw_ticked where id = 4 returning id, x) insert into lw_second select id from moved"]],
        ["a function's statements", ["do $$ begin insert into lw_ticked values (5, 1); end $$"]],
        ["a prepared statement", ["prepare lw_ins as insert into lw_ticked values ($1, 1)", "execute lw_ins (6)", "deallocate lw_ins"]],
      ];
      // Counted by the commit that did not wait: whether it is flushed by the time a test looks is the WAL writer's to say too, which flushes at once when a commit fills a page and it has not flushed for its delay.
      for (const [what, statements] of cases) {
        const before = (await stats()).commits;
        await commit(one, statements);
        assert.equal((await stats()).commits - before, 1, `${what}: waited for its flush`);
      }
      // COPY writes its table past the executor.
      const before = (await stats()).commits;
      server.psql("copy lw_ticked (id, x) from stdin;\n100\t1\n\\.\n");
      assert.equal((await stats()).commits - before, 1, "COPY: waited for its flush");
    } finally {
      await one.end();
    }
  });

  test("a commit that wrote any other table, or a catalog, waits for its flush", async () => {
    await admin.query("create table lw_audited (id int primary key)");
    await admin.query("select kyber.loss_window('lw_audited', '1 minute')");
    await admin.query("create function lw_audit() returns trigger language plpgsql as $$ begin insert into lw_plain values (new.id + 1000, 0); return new; end $$");
    await admin.query("create trigger lw_audit after insert on lw_audited for each row execute function lw_audit()");
    const cases: [string, string[]][] = [
      ["a table with none", ["insert into lw_plain values (10, 1)"]],
      ["a table with none beside", ["insert into lw_ticked values (10, 1)", "insert into lw_plain values (11, 1)"]],
      ["a trigger's write to a table with none", ["insert into lw_audited values (10)"]],
      ["synchronous_commit set in the transaction", ["set local synchronous_commit = on", "insert into lw_ticked values (11, 1)"]],
      ["a table made", ["insert into lw_ticked values (12, 1)", "create table lw_made (id int)"]],
      ["a temporary table made", ["insert into lw_ticked values (13, 1)", "create temp table lw_made_temp (id int)"]],
      ["a large object", ["insert into lw_ticked values (14, 1)", "select lo_create(0)"]],
      ["a catalog a function writes", ["insert into lw_ticked values (15, 1)", "select pg_replication_origin_create('lw_origin')"]],
    ];
    for (const [what, statements] of cases) {
      const before = (await stats()).commits;
      const at = await commit(admin, statements);
      assert.equal(await flushedTo(at), true, `${what}: not flushed at its commit`);
      assert.equal((await stats()).commits - before, 0, `${what}: counted as not waiting`);
    }
    await admin.query("select pg_replication_origin_drop('lw_origin')");
    const at = server.psql("begin;\ncopy lw_plain (id, x) from stdin;\n100\t1\n\\.\nselect pg_current_wal_insert_lsn();\ncommit;\n").trim();
    assert.equal(await flushedTo(at), true, "COPY to a table with none: not flushed at its commit");
  });

  test("the flusher flushes a commit by the end of its table's window", async () => {
    await admin.query("create table lw_fast (id int primary key)");
    await admin.query("select kyber.loss_window('lw_fast', '50 ms')");
    for (let i = 0; i < 5; i++) {
      const before = await stats();
      const started = Date.now();
      const at = await commit(admin, [`insert into lw_fast values (${i})`]);
      assert.equal((await stats()).commits - before.commits, 1, "waited for its flush");
      while (!(await flushedTo(at)) && Date.now() - started < 5000) await sleep(2);
      const took = Date.now() - started;
      // 50 ms, and time for a loaded machine to schedule the flusher; the WAL writer would take seconds.
      assert.ok(took < 1000, `flushed after ${took} ms`);
      const now = await stats();
      assert.ok(now.flushes > before.flushes, "the flusher flushed");
      assert.equal(typeof now.flusher, "number");
    }
  });

  test("a live query shows a commit to a table with a window once the flusher has flushed it", async () => {
    await admin.query("create table lw_seen (id int primary key)");
    await admin.query("select kyber.loss_window('lw_seen', '200 ms')");
    const db = new Postgres(server.url, { max: 2 });
    try {
      const live = await db.watch<{ id: number }>("select id from lw_seen order by id");
      for (let i = 1; i <= 3; i++) {
        const started = Date.now();
        const at = await commit(admin, [`insert into lw_seen values (${i})`]);
        while (live.data.length < i && Date.now() - started < 5000) await sleep(2);
        const took = Date.now() - started;
        assert.equal(live.data.length, i, `not shown within ${took} ms`);
        assert.ok(await flushedTo(at), "shown before it was flushed");
        assert.ok(took < 2000, `shown after ${took} ms`);
      }
      await live.close();
    } finally {
      await db.end();
    }
  });

  test("an asynchronous commit reaches a live query at the worker's next pass, which flushes it, unless it wrote a table with a window", async () => {
    await admin.query("create table lw_async (id int primary key)");
    const db = new Postgres(server.url, { max: 2 });
    const off = new Postgres(server.url, { max: 1, connection: { synchronous_commit: "off" } });
    try {
      const live = await db.watch<{ id: number }>("select id from lw_async order by id");
      for (let i = 1; i <= 3; i++) {
        const started = Date.now();
        const at = await commit(off, [`insert into lw_async values (${i})`]);
        while (live.data.length < i && Date.now() - started < 5000) await sleep(2);
        const took = Date.now() - started;
        assert.equal(live.data.length, i, `not shown within ${took} ms`);
        assert.ok(await flushedTo(at), "shown before it was flushed");
        // The WAL writer flushes every 10 s here.
        assert.ok(took < 2000, `shown after ${took} ms`);
      }
      await live.close();
      // Off the delta path, so that no check runs a batch, whose flush covers every asynchronous commit.
      const ticked = await db.watch<{ id: number }>("select id from lw_marks where id >= 2000 order by id offset 0");
      await walWriterFlushed(1);
      const at = await commit(off, ["insert into lw_marks values (2000)"]);
      await sleep(1000);
      assert.equal(await flushedTo(at), false, "the worker flushed a commit its window covers");
      assert.deepEqual(ticked.data, []);
      await ticked.close();
    } finally {
      await off.end();
      await db.end();
    }
  });

  test("a crash takes back commits within their window, keeps every other, and keeps every state a live query showed", async () => {
    await admin.query("create table lw_lost (id int primary key)");
    await admin.query("create table lw_kept (id int primary key)");
    await admin.query("create table lw_shown (id int primary key)");
    await admin.query("select kyber.loss_window('lw_lost', '1 minute')");
    await admin.query("select kyber.loss_window('lw_shown', '1 minute')");
    const db = new Postgres(server.url, { max: 2 });
    // Off the delta path, which shows only what decoding read: a run shows whatever its snapshot does.
    const live = await db.watch<{ id: number }>("select id from lw_shown order by id offset 0");
    await walWriterFlushed(0);
    await admin.query("insert into lw_kept values (1)");
    const lost = await commit(admin, ["insert into lw_lost values (1)"]);
    const mixed = await commit(admin, ["insert into lw_kept values (2)", "insert into lw_lost values (2)"]);
    const lostAgain = await commit(admin, ["insert into lw_lost values (3)"]);
    assert.ok(await flushedTo(lost), "a later synchronous commit flushes what came before it");
    assert.ok(await flushedTo(mixed));
    assert.equal(await flushedTo(lostAgain), false);
    // Each synchronous commit flushes those before it, which then reach the query. A pass that did something holds the next a second after it began, while commits come at two or more to that gap: a shorter gap is passed with no wait on a slow server, whose commits come at fewer than two to it.
    await admin.query("alter system set kyber.pass_gap_ms = 1000");
    await admin.query("select pg_reload_conf()");
    await sleep(200);
    let shown: number[] = [];
    try {
      for (let i = 1; i <= 199; i++) {
        await admin.query(`insert into lw_shown values (${i})`);
        await admin.query(`insert into lw_kept values (${i + 100})`);
      }
      // A pass has just shown the 199th row, so the next waits a second. Row 200, the last synchronous commit that flushes it, and the twenty after it, which nothing flushes, come within that second: the run for row 200 shows the twenty.
      for (const started = Date.now(); live.data.length < 199 && Date.now() - started < 5000; ) await sleep(1);
      await admin.query("insert into lw_shown values (200)");
      await admin.query("insert into lw_kept values (300)");
      await admin.query("insert into lw_shown select g from generate_series(201, 220) g");
      for (const started = Date.now(); live.data.length <= 200 && Date.now() - started < 5000; ) await sleep(5);
      shown = live.data.map((r) => r.id);
    } finally {
      await live.close();
      await db.end();
      await admin.end();
    }
    server.crash(quiet);
    admin = new Postgres(server.url, { max: 2 });
    await admin.query("alter system reset kyber.pass_gap_ms");
    await admin.query("select pg_reload_conf()");
    assert.ok(shown.length > 200, `shown ${shown.length} rows, none the last synchronous commit left unflushed`);
    const kept = new Set((await admin.query<{ id: number }>("select id from lw_shown")).map((r) => r.id));
    assert.deepEqual(
      shown.filter((id) => !kept.has(id)),
      [],
      "rows a live query showed, lost",
    );
    assert.equal((await admin.query<{ n: number }>("select count(*)::int as n from lw_kept"))[0]!.n, 202, "synchronous commits lost");
    // The synchronous commits after lw_lost's last flushed it with them.
    assert.deepEqual(await admin.query("select id from lw_lost order by id"), [{ id: 1 }, { id: 2 }, { id: 3 }]);
    // The window outlives the crash. The first commit under it waits for its flush while it starts a flusher, and those after it do not.
    assert.equal(await windowMs("lw_lost"), 60000);
    assert.equal((await stats()).flusher, null);
    assert.equal(await flushedTo(await commit(admin, ["insert into lw_lost values (4)"])), true, "committed with no flusher to flush it");
    for (let i = 0; i < 500 && (await stats()).flusher === null; i++) await sleep(10);
    assert.equal(typeof (await stats()).flusher, "number", "no flusher started");
    const before = (await stats()).commits;
    await commit(admin, ["insert into lw_lost values (5)"]);
    assert.equal((await stats()).commits - before, 1, "waited for its flush with a flusher running");
  });

  test("a crash takes back a commit that reached no WAL file", async () => {
    await admin.query("create table lw_gone (id int primary key)");
    await admin.query("select kyber.loss_window('lw_gone', '1 minute')");
    // A commit unflushed when it returns can still be written to the WAL files before the crash, which keeps it: a round where the files hold it shows nothing, and another runs.
    for (let round = 1; ; round++) {
      const id = round * 2;
      await walWriterFlushed(1000 + round);
      await admin.query(`insert into lw_gone values (${id - 1})`);
      const { lost, xid } = await admin.transaction(async (tx) => {
        await tx.query(`insert into lw_gone values (${id})`);
        return (await tx.query<{ lost: string; xid: string }>("select pg_current_wal_insert_lsn()::text as lost, (txid_current() % 4294967296)::text as xid"))[0]!;
      });
      assert.equal(await flushedTo(lost), false);
      await admin.end();
      let wal = "";
      server.crash(quiet, () => (wal = server.waldump(lost)));
      admin = new Postgres(server.url, { max: 2 });
      const kept = await admin.query("select id from lw_gone where id = $1", [id]);
      if (!new RegExp(`tx: +${xid}, .*desc: COMMIT`).test(wal)) {
        // Only the second commit was seen unflushed: the WAL writer may have reached the first.
        assert.deepEqual(kept, [], "a commit no WAL file held, kept");
        break;
      }
      assert.deepEqual(kept, [{ id }], "a commit the WAL files held, lost");
      assert.ok(round < 3, `in each of 3 rounds, the commit was written before the crash:\n${wal}`);
    }
  });
});
