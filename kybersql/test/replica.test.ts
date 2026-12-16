// Topologies, on clusters this file makes and deletes: a primary that never loads kyber with a physical standby that runs it, and a preloaded server to crash. Runs with KYBER_TEST_BIN, a Postgres install's bin directory with kyber installed, and KYBER_TEST_PORT, the first of four free ports.
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { appendFileSync, cpSync, mkdtempSync, readFileSync, readdirSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { after, afterEach, before, describe, test } from "node:test";
import { Postgres } from "./reference/index.ts";
import { faults } from "../src/live.ts";
import { faultsTest, probationBuilt, Reader, sameAsRun, sleep, warmProofs } from "./helpers.ts";

const bin = process.env.KYBER_TEST_BIN;
const base = Number(process.env.KYBER_TEST_PORT ?? 0);
const skip = !bin || !base ? "KYBER_TEST_BIN and KYBER_TEST_PORT name no Postgres to make clusters with" : false;

// psql goes on past a failed command and exits 0, so a setting refused (before 17, a kyber one with the library not loaded) would go unseen.
const run = (tool: string, ...args: string[]) =>
  execFileSync(`${bin}/${tool}`, tool === "psql" ? ["-v", "ON_ERROR_STOP=1", ...args] : args, { env: { ...process.env, LANG: "en_US.UTF-8" }, stdio: ["ignore", "pipe", "pipe"] }).toString();
const urlOf = (port: number, db = "postgres") => `postgres://postgres@127.0.0.1:${port}/${db}`;
const start = (dir: string, port: number) => {
  try {
    return run("pg_ctl", "-D", dir, "-o", `-p ${port} -k /tmp`, "-l", `${dir}.log`, "-w", "start");
  } catch (e) {
    // What stopped it is in its log, which the suite's cleanup deletes.
    throw new Error(`${dir} did not start: ${readFileSync(`${dir}.log`, "utf8").split("\n").slice(-6).join("\n")}`, { cause: e });
  }
};
const stop = (dir: string, mode = "fast") => run("pg_ctl", "-D", dir, "-m", mode, "-w", "stop");
const conf = (dir: string, ...lines: string[]) => appendFileSync(join(dir, "postgresql.conf"), lines.join("\n") + "\n");
const initdb = (dir: string) => {
  run("initdb", "-D", dir, "-U", "postgres", "--auth=trust", "-E", "UTF8", "--locale=C");
  conf(dir, "wal_level = logical", "max_wal_senders = 10", "max_replication_slots = 10", "listen_addresses = '127.0.0.1'");
};
const version = bin ? Number(run("pg_config", "--version").match(/PostgreSQL (\d+)/)![1]) : 0;

type State = { preloaded: boolean; standby: boolean; enabled: boolean; worker: number; epoch: number; queries: number; subscriptions: number; reruns: number; families: number; deltas: number; probes: number; probation_passes: number; probation_failures: number; delta_mismatches: number; delta_checks: number; family_probes: number; family_probe_queries: number; conflicts: number; replay_waits: number; replay_misses: number; batches: number; turns: number; member_seeds: number; parallel_runs: number };
/** The worker's state; on a standby with a conflict going on, any statement may be cancelled, this one too. */
const server = async (sql: Postgres): Promise<State> => {
  for (let i = 0; ; i++) {
    try {
      return JSON.parse(((await sql.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s) as State;
    } catch (e) {
      if ((e as { code?: string }).code !== "40001" || i === 20) throw e;
      await sleep(50);
    }
  }
};
/** Clients a test opens, ended after it: one a failed test left open keeps its live queries, and with them the standby's worker, which a later test waits to see end. */
const clients: Postgres[] = [];
const client = (url: string, options: ConstructorParameters<typeof Postgres>[1]) => {
  const c = new Postgres(url, options);
  clients.push(c);
  return c;
};
afterEach(async () => {
  for (const c of clients.splice(0)) await c.end().catch(() => {});
});
const until = async (what: string, ok: () => boolean | Promise<boolean>, ms = 30_000) => {
  const deadline = Date.now() + ms;
  while (!(await ok())) {
    if (Date.now() > deadline) throw new Error(`Not within ${ms} ms: ${what}`);
    await sleep(25);
  }
};

describe("a primary that never loads kyber, and a standby that runs it", { skip }, () => {
  const root = skip ? "" : mkdtempSync(join(tmpdir(), "kyber-replica-"));
  const primaryDir = join(root, "primary");
  const standbyDir = join(root, "standby");
  const primaryPort = base;
  const standbyPort = base + 1;
  const primaryUrl = urlOf(primaryPort);
  const standbyUrl = urlOf(standbyPort);
  let primary: Postgres;
  let standby: Postgres;
  let replayed: () => Promise<void>;
  /**
   * For a test that turns hot_standby_feedback off and holds the worker to going on: without the feedback, a catalog row
   * the primary removes while the standby's slot still needs it invalidates that slot and restarts the worker, whose counts
   * start again from none, as an earlier test's catalog changes did on CI. The catalogs are vacuumed now, and a logical slot
   * on the primary holds back their cleanup alone until the test ends: the vacuum of a watched table still removes its rows.
   */
  const holdCatalogs = async (t: { after: (fn: () => Promise<unknown>) => void }) => {
    await primary.query("vacuum pg_class, pg_attribute, pg_type, pg_depend, pg_statistic, pg_index, pg_constraint, pg_attrdef");
    await primary.query("select pg_create_logical_replication_slot('kyber_test_catalogs', 'pgoutput')");
    t.after(() => primary.query("select pg_drop_replication_slot('kyber_test_catalogs')"));
    await replayed();
  };

  before(async () => {
    initdb(primaryDir);
    start(primaryDir, primaryPort);
    primary = new Postgres(primaryUrl, { max: 4 });
    await primary.query("select pg_create_physical_replication_slot('standby')");
    // Created where catalogs replicate from; its validator loads the library into this session, no more.
    await primary.query("create extension kyber");
    await primary.query("create table items (id int primary key, owner int not null, title text not null)");
    await primary.query("create index on items (owner)");
    await primary.query("insert into items select g, g % 10, 'item ' || g from generate_series(1, 1000) g");
    run("pg_basebackup", "-h", "127.0.0.1", "-p", String(primaryPort), "-U", "postgres", "-D", standbyDir, "-R", "-S", "standby");
    // Probation is off by default; on here, for the tests below that hold a standby's probes on probation against its runs where a build has it.
    conf(standbyDir, "hot_standby = on", ...(process.env.KYBER_TEST_NO_PRELOAD ? [] : ["shared_preload_libraries = 'kyber'"]), "hot_standby_feedback = on", "kyber.rerun_timeout = 0", "kyber.delta_probation = 64");
    start(standbyDir, standbyPort);
    standby = new Postgres(standbyUrl, { max: 4 });
    replayed = async () => {
      const [{ lsn }] = (await primary.query<{ lsn: string }>("select pg_current_wal_lsn()::text as lsn")) as [{ lsn: string }];
      await until("the standby replays", async () => (await standby.query("select 1 where pg_last_wal_replay_lsn() >= $1::pg_lsn", [lsn])).length > 0);
    };
    await replayed();
  });
  after(async () => {
    await Promise.all(clients.map((c) => c.end().catch(() => {})));
    await standby?.end().catch(() => {});
    await primary?.end().catch(() => {});
    for (const d of [standbyDir, primaryDir]) {
      try {
        stop(d, "immediate");
      } catch {}
    }
    if (!process.env.KYBER_TEST_KEEP) rmSync(root, { recursive: true, force: true });
  });

  test("the primary has the extension without preloading it, and runs no worker until a live query asks for one", async () => {
    const [{ s }] = (await primary.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }];
    assert.equal(JSON.parse(s).preloaded, false);
    assert.deepEqual(await primary.query("select pid from pg_stat_activity where backend_type = 'kyber worker'"), []);
    assert.deepEqual(await primary.query("select slot_name from pg_replication_slots where slot_type = 'logical'"), []);
    // An ordinary role can log what a standby's slot waits for: pg_log_standby_snapshot() it cannot.
    await primary.query("do $$ begin if not exists (select from pg_roles where rolname = 'kyber_plain') then create role kyber_plain; end if; end $$");
    await primary.transaction(async (tx) => {
      await tx.query("set local role kyber_plain");
      await tx.query("select kyber.log_standby_snapshot()");
    });
    if (version >= 16)
      await assert.rejects(
        primary.transaction(async (tx) => {
          await tx.query("set local role kyber_plain");
          await tx.query("select pg_log_standby_snapshot()");
        }),
        /permission denied/,
      );
  });

  if (version < 16) {
    test("before Postgres 16 a standby cannot decode: kyber.subscribe says so", async () => {
      await assert.rejects(async () => await standby.query("select * from kyber.subscribe(1, 'select 1')"), /need Postgres 16 or later/);
      const live = client(primaryUrl, { max: 2, watchUrl: standbyUrl });
      await assert.rejects(async () => await live.watch("select 1 as a"), /need Postgres 16 or later/);
      await live.end();
    });
    return;
  }

  test("on a quiet primary, a first watch through the driver asks the primary for what the slot waits for", { timeout: 120_000 }, async () => {
    // A slot on a standby starts at its last restartpoint and waits for a record of running transactions after it. After a clean restart of the primary there is none, and a primary with no writes logs none.
    stop(primaryDir);
    start(primaryDir, primaryPort);
    await until("the primary answers, and the standby is following it", async () => {
      try {
        await replayed();
        return (await standby.query("select 1 from pg_stat_wal_receiver where status = 'streaming'")).length > 0;
      } catch {
        return false;
      }
    });
    await standby.query("checkpoint");
    const sql = client(primaryUrl, { max: 2, watchUrl: standbyUrl });
    let nudges = 0;
    faults.nudged = () => void nudges++;
    const t0 = Date.now();
    const live = await sql.watch<{ id: number }>("select id from items where owner = 1 and id < 50 order by id", [], { key: (r) => r.id });
    assert.ok(Date.now() - t0 < 10_000, `in ${Date.now() - t0} ms, well short of the 15 s the primary's own snapshots come at, if it logged any`);
    assert.deepEqual(live.data.slice(0, 2), [{ id: 1 }, { id: 11 }]);
    assert.equal((await server(standby)).standby, true);
    assert.ok(nudges > 0, "it asked");
    await live.close();
    await sql.end();
  });

  test("an ordinary role's calls of kyber.log_standby_snapshot write one record a second at most, and the driver makes none while no slot is waited for", { timeout: 60_000 }, async () => {
    await replayed();
    const before = (await primary.query<{ lsn: string }>("select pg_current_wal_insert_lsn() as lsn"))[0]!.lsn;
    const t0 = Date.now();
    await primary.transaction(async (tx) => {
      await tx.query("set local role kyber_plain");
      await tx.query("select count(kyber.log_standby_snapshot()) from generate_series(1, 20000)");
    });
    const seconds = (Date.now() - t0) / 1000;
    const [{ bytes }] = (await primary.query<{ bytes: string }>("select (pg_current_wal_insert_lsn() - $1::pg_lsn)::text as bytes", [before])) as [{ bytes: string }];
    // A record of running transactions is about 50 bytes: 20,000 of them would be a megabyte. The rest of the server may write some in that time, an autovacuum or a checkpoint.
    assert.ok(Number(bytes) < 100_000 + 2000 * seconds, `${bytes} bytes of WAL in ${seconds} s`);

    const sql = client(primaryUrl, { max: 2, watchUrl: standbyUrl });
    // Its worker is up and its slot made, so a further watch waits for neither.
    const warm = await sql.watch<{ id: number }>("select id from items where id = 2");
    const other = client(primaryUrl, { max: 2, watchUrl: standbyUrl });
    let nudges = 0;
    faults.nudged = () => void nudges++;
    // Its first answer is late, as a slot not ready would make it, while the standby says nothing waits.
    faults.listen = () => sleep(1500).then(() => {});
    const live = await other.watch<{ id: number }>("select id from items where id = 1");
    faults.listen = undefined;
    assert.equal(nudges, 0);
    await live.close();
    await warm.close();
    await other.end();
    await sql.end();
  });

  test("a commit reaches a client of the standby by replay's wake, not a timer, with no one asking for a position", { timeout: 120_000 }, async () => {
    await primary.query("create table woken (id int primary key, v int not null)");
    await primary.query("insert into woken values (1, 0)");
    await replayed();
    const [{ id, epoch }] = (await standby.query<{ id: string; epoch: string }>("select id::text, epoch::text from kyber.subscribe(7700000020, 'select v from woken')")) as [{ id: string; epoch: string }];
    const read = (after: string, wait: number) => standby.query<{ seq: string; sub: string; body: string }>("select seq::text, sub::text, body from kyber.next(7700000020, $1, $2, $3)", [after, String(wait), epoch]);
    let after = "0";
    for (let rows = await read(after, 1000); ; rows = await read(after, 1000)) {
      if (rows.some((r) => r.sub === id)) {
        after = rows.at(-1)!.seq;
        break;
      }
    }
    // The worker's timer is 100 ms, so a commit it finds by the timer takes about 50 at the median, however fast the machine. Most of a slow machine's delay falls on a few probes.
    const took: number[] = [];
    for (let i = 1; i <= 40; i++) {
      const t0 = performance.now();
      await primary.query("update woken set v = $1 where id = 1", [String(i)]);
      for (;;) {
        const rows = await read(after, 5000);
        if (rows.length === 0) continue;
        after = rows.at(-1)!.seq;
        if (rows.some((r) => r.sub === id)) break;
      }
      took.push(performance.now() - t0);
      await sleep(7 + i % 13);
    }
    took.sort((a, b) => a - b);
    assert.ok(took[20]! < 35, `commit to event, median: ${took[20]} ms`);
    await standby.query("select kyber.unsubscribe($1)", [id]);
  });

  test("on the standby, an await is answered by the standby's own proofs, and never before replay shows its commit", async () => {
    const sql = client(primaryUrl, { max: 4, watchUrl: standbyUrl });
    const live = await sql.watch<{ id: number; title: string }>("select id, title from items where owner = 7 order by id", [], { key: (r) => r.id });
    const write = async (id: number, title: string) => ((await sql.query<{ x: string }>("update items set title = $2 where id = $1 returning pg_current_xact_id()::text as x", [id, title])) as [{ x: string }])[0].x;
    const asked: string[] = [];
    faults.status = (x) => asked.push(x);
    try {
      // The first await asks the primary, and nudges the standby's listener to be woken for proofs.
      await warmProofs(live, () => write(1, "warm"), { timeout: 20_000 });
      asked.length = 0;
      // An await asks once no proof has come for 20 ms, which a runner that stalls between a commit and its proof meets in a
      // correct run. Waiting longer here, an await that asks is one no proof of the standby's answered.
      faults.proofWaitMs = 5_000;
      for (let i = 0; i < 10; i++) await live.awaitTxId(await write(1, `unrelated ${i}`), { timeout: 20_000 });
      faults.proofWaitMs = undefined;
      assert.deepEqual(asked, [], "commits that reach no query of the standby's are answered by its proofs");
      // With replay paused, the standby has not shown the commit, and nothing may say it has.
      await standby.query("select pg_wal_replay_pause()");
      let x = "";
      try {
        x = await write(7, "paused");
        await assert.rejects(live.awaitTxId(x, { timeout: 500 }), /within 500 ms/);
        assert.notEqual(live.data.find((r) => r.id === 7)?.title, "paused");
      } finally {
        await standby.query("select pg_wal_replay_resume()");
      }
      await live.awaitTxId(x, { timeout: 20_000 });
      assert.equal(live.data.find((r) => r.id === 7)?.title, "paused");
    } finally {
      faults.status = undefined;
      faults.proofWaitMs = undefined;
      // Open, it would keep the standby's worker for the next test's wait for it to end.
      await live.close();
    }
  });

  test("reads on the standby: a write on the primary reaches it, sync waits for replay, and the transaction is named", async () => {
    const sql = client(primaryUrl, { max: 4, watchUrl: standbyUrl });
    const live = await sql.watch<{ id: number; title: string }>("select id, title from items where owner = 2 order by id", [], { key: (r) => r.id });
    const reader = new Reader(live);
    await reader.next();
    // A write reaches the query as a run, or as a change the delta path applies.
    const reached = async () => {
      const s = await server(standby);
      return s.reruns + s.deltas;
    };
    const before = await reached();
    await sql.query("update items set title = 'first' where id = 2");
    await live.sync();
    assert.equal(live.data[0]!.title, "first", "sync waits for the standby's worker");
    const [{ x }] = (await sql.query<{ x: string }>("update items set title = 'second' where id = 2 returning pg_current_xact_id()::text as x")) as [{ x: string }];
    await live.awaitTxId(x);
    assert.equal(live.data[0]!.title, "second");
    await sql.query("update items set title = 'elsewhere' where id = 3");
    await live.sync();
    assert.equal((await reached()) - before, 2, "only the two writes it read reached it, though the third was decoded");
    await live.close();
    await sql.end();
  });

  test("reads on the standby of a materialized view take each refresh on the primary, plain or concurrent", async () => {
    await primary.query("create table refreshed (id int primary key, owner int not null)");
    await primary.query("insert into refreshed select g, g % 3 from generate_series(1, 30) g");
    await primary.query("create materialized view refreshed_counts as select owner, count(*)::int as n from refreshed group by owner");
    await primary.query("create unique index on refreshed_counts (owner)");
    await replayed();
    const sql = client(primaryUrl, { max: 4, watchUrl: standbyUrl });
    const text = "select owner, n from refreshed_counts order by owner";
    const live = await sql.watch<{ owner: number; n: number }>(text, []);
    assert.deepEqual(live.data, [{ owner: 0, n: 10 }, { owner: 1, n: 10 }, { owner: 2, n: 10 }]);
    let id = 30;
    for (const refresh of ["refresh materialized view refreshed_counts", "refresh materialized view concurrently refreshed_counts"]) {
      await sql.query("insert into refreshed values ($1, 1)", [++id]);
      await sql.query(refresh);
      await live.sync();
      await sameAsRun(live.data, sql, text, refresh);
    }
    assert.deepEqual(live.data, [{ owner: 0, n: 10 }, { owner: 1, n: 12 }, { owner: 2, n: 10 }]);
    await live.close();
    await sql.end();
  });

  test("a successful standby run rolls back a function's SET before the next identity", async () => {
    const sql = client(primaryUrl, { max: 4, watchUrl: standbyUrl });
    await sql.query(`create function set_marker() returns text language plpgsql volatile as $$
      declare previous text := current_setting('app.marker', true);
      begin
        execute format('set app.marker = %L', current_setting('app.who'));
        return coalesce(previous, '');
      end $$`);
    await sql.query("create function previous_marker() returns text language plpgsql stable as $$ begin return set_marker(); end $$");
    await replayed();
    for (const who of ["a", "b"]) {
      const live = await sql.as({ settings: { "app.who": who } }).watch<{ marker: string }>("select previous_marker() as marker", []);
      assert.equal(live.data[0]!.marker, "");
      await live.close();
    }
    await sql.end();
  });

  test("a standby's turn goes on across runs that leave it nothing, and a run calling a function of its own ends it: the cursor it opened reaches no other identity", async () => {
    const configure = (...settings: string[]) => run("psql", "-h", "/tmp", "-p", String(standbyPort), "-U", "postgres", "-d", "postgres", "-c", "load 'kyber'", ...settings.flatMap((s) => ["-c", "alter system " + s]), "-c", "select pg_reload_conf()");
    const sql = client(primaryUrl, { max: 4, watchUrl: standbyUrl });
    // Only the end of a transaction closes a cursor a function opened, so the next run that opens one under the same name finds it there, if it shares the transaction.
    await sql.query(`create function open_cursor() returns text language plpgsql volatile as $$
      declare c refcursor := 'kyber_turn_cursor';
      begin
        open c for select 1;
        return 'ok';
      exception when duplicate_cursor then return 'found another run''s cursor';
      end $$`);
    await replayed();
    // Every query runs: no probe takes a turn of its own.
    configure("set kyber.delta_path = off", "set kyber.rerun_max_share = 100");
    const plain = ["select id, title from items where owner = 6 order by id", "select id from items where owner = 6 and id > 0 order by id", "select title from items where owner = 6 order by title"];
    const lives = await Promise.all(plain.map((text) => sql.watch<Record<string, unknown>>(text, [])));
    const own = await Promise.all(["a", "b", "c"].map((who) => sql.as({ settings: { "app.who": who } }).watch<{ seen: string }>("select open_cursor() as seen from items where id = 6", [])));
    const all = () => Promise.all([...lives, ...own].map((l) => l.sync()));
    try {
      await all();
      const before = await server(standby);
      for (let i = 0; i < 20; i++) {
        await sql.query("update items set title = $1 where id = 6", [`turn ${i}`]);
        await all();
      }
      for (const live of own) assert.deepEqual(live.data, [{ seen: "ok" }]);
      const after = await server(standby);
      const runs = after.reruns - before.reruns, turns = after.turns - before.turns, batches = after.batches - before.batches;
      // Each commit runs the six. A batch's turn goes on until a run opens a cursor, and the run after that takes another: at most one more turn than it has such runs, and more than one where it has two.
      assert.ok(runs >= 6 * 20, JSON.stringify({ runs, turns, batches }));
      assert.ok(turns <= batches * 4, `the plain runs shared a turn: ${JSON.stringify({ runs, turns, batches })}`);
      assert.ok(turns > batches, `a run after one that opened a cursor took a turn of its own: ${JSON.stringify({ runs, turns, batches })}`);
      for (const [i, live] of lives.entries()) await sameAsRun(live.data, sql, plain[i]!);
    } finally {
      configure("reset kyber.delta_path", "reset kyber.rerun_max_share");
      await Promise.all([...lives, ...own].map((l) => l.close()));
      await sql.end();
    }
  });

  // A standby runs a query in parallel as a primary does, and a recovery conflict reaches the parallel workers as it reaches the worker: each is cancelled, and the leader hears it as an error in its own transaction, which a standby's run has no subtransaction under.
  test("a run in parallel on a standby, and a recovery conflict that cancels it and its workers: the worker goes on, and the result is the primary's", { timeout: 180_000 }, async (t) => {
    const configure = (...settings: string[]) => run("psql", "-h", "/tmp", "-p", String(standbyPort), "-U", "postgres", "-d", "postgres", "-c", "load 'kyber'", ...settings.flatMap((s) => ["-c", "alter system " + s]), "-c", "select pg_reload_conf()");
    // No delta path, which folds each write into the aggregates and runs nothing.
    configure("set hot_standby_feedback = off", "set max_standby_streaming_delay = 0", "set kyber.rerun_max_share = 100", "set kyber.delta_path = off", "set parallel_setup_cost = 0", "set parallel_tuple_cost = 0", "set min_parallel_table_scan_size = 0", "set parallel_leader_participation = off");
    await holdCatalogs(t);
    const sql = client(primaryUrl, { max: 4, watchUrl: standbyUrl });
    // Slow enough a run that a conflict meets it: each row's value is worked for.
    const text = "select count(*)::int as n, sum(length(repeat(md5(id::text), 60)))::int8 as l from parallel_big";
    await sql.query("create table parallel_big (id int primary key, v int not null)");
    await sql.query("insert into parallel_big select g, 0 from generate_series(1, 400000) g");
    await sql.query("analyze parallel_big");
    await replayed();
    try {
      const live = await sql.watch<{ n: number; l: string }>(text, []);
      const first = await server(standby);
      let id = 400001;
      // Its first run read the table whole: its runs from the next are in parallel.
      await sql.query(`update parallel_big set v = 1 where id = 2`);
      await live.sync();
      await until("a run in parallel", async () => (await server(standby)).parallel_runs > first.parallel_runs);
      const start = await server(standby);
      for (let i = 0; i < 60 && (await server(standby)).conflicts === start.conflicts; i++) {
        // A write starts a run; a row deleted and vacuumed away while it reads is one its snapshot may still see.
        await sql.query(`insert into parallel_big values (${id++}, 0)`);
        await sleep(150);
        await sql.query(`delete from parallel_big where id = ${id - 1}`);
        await sql.query("vacuum parallel_big");
        await sleep(200);
      }
      const now = await server(standby);
      assert.ok(now.conflicts > start.conflicts, "a conflict cancelled a run");
      assert.equal(now.epoch, start.epoch, "the worker went on");
      await sql.query(`update parallel_big set v = 1 where id = 1`);
      await live.sync();
      await sameAsRun(live.data, sql, text);
      await until("a run in parallel after the conflict", async () => (await server(standby)).parallel_runs > now.parallel_runs);
      assert.equal(live.repairCount, 0);
      await live.close();
    } finally {
      configure("reset hot_standby_feedback", "reset max_standby_streaming_delay", "reset kyber.rerun_max_share", "reset kyber.delta_path", "reset parallel_setup_cost", "reset parallel_tuple_cost", "reset min_parallel_table_scan_size", "reset parallel_leader_participation");
      await sql.query("drop table parallel_big");
    }
  });

  test("a standby probes a plan calling a function of its own one query at a time, and what one identity's probe left in the session reaches no other's", async () => {
    const sql = client(primaryUrl, { max: 4, watchUrl: standbyUrl });
    // Each looks for what another identity left on entry, by SET or SET LOCAL, which a standby undoes at a nest level rather than with a subtransaction, then leaves its own.
    await sql.query(`create function peek_leave(who text) returns text language plpgsql volatile as $$
      begin
        if coalesce(current_setting('app.marker', true), '') not in ('', who) then return 'saw ' || current_setting('app.marker'); end if;
        if coalesce(current_setting('app.local', true), '') not in ('', who) then return 'saw local ' || current_setting('app.local'); end if;
        execute format('set app.marker = %L', who);
        execute format('set local app.local = %L', who);
        return null;
      end $$`);
    await sql.query("create function peek(id int) returns text language plpgsql stable as $$ begin return coalesce(peek_leave(current_setting('app.who')), 'ok'); end $$");
    await replayed();
    const text = "select id, title, peek(id) as seen from items where owner = 8 order by id";
    const as = ["a", "b", "c"].map((who) => sql.as({ settings: { "app.who": who } }));
    const lives = await Promise.all(as.map((s) => s.watch<{ id: number; title: string; seen: string }>(text, [], { key: (r) => r.id })));
    const all = () => Promise.all(lives.map((l) => l.sync()));
    // The first probe finds the function starting an executor of its own, which only a capture reads, and runs.
    await sql.query("update items set title = title || '!' where id = 8");
    await all();
    const before = await server(standby);
    // Probation first where a build has it, each probe held against a run in the same transaction, then changes applied.
    const probation = await probationBuilt(standby);
    for (let i = 0; i < 40; i++) {
      await sql.query("update items set title = $1 where id = $2", [`alone ${i}`, 18 + 10 * (i % 90)]);
      await all();
    }
    const after = await server(standby);
    if (probation) assert.ok(after.probation_passes > before.probation_passes);
    assert.equal(after.probation_failures, before.probation_failures);
    assert.ok(after.deltas - before.deltas >= 24, `the probes applied changes: ${JSON.stringify({ deltas: after.deltas - before.deltas, probes: after.probes - before.probes, reruns: after.reruns - before.reruns })}`);
    assert.equal(after.delta_mismatches, 0);
    for (const [j, live] of lives.entries()) {
      await sameAsRun(live.data, as[j]!, text, `a fresh run's, as ${"abc"[j]}`);
      assert.deepEqual(live.data.filter((r) => r.seen !== "ok"), [], "nothing another identity left");
      assert.equal(live.repairCount, 0);
    }
    await Promise.all(lives.map((l) => l.close()));
    await sql.end();
  });

  test("a standby runs a family in one top-level transaction", async () => {
    const sql = client(primaryUrl, { max: 4, watchUrl: standbyUrl });
    const text = "select i.id, i.title, o.n from items i, (select count(*)::int4 as n from items) o where i.owner = $1 order by i.id";
    const before = await server(standby);
    const lives = await Promise.all([1, 2].map((o) => sql.watch<{ id: number; title: string; n: number }>(text, [o], { key: (r) => r.id })));
    try {
      // A family waits for the plan cache's generic plan, leaves out a query whose last run took 10 ms, which a busy host can make one take, and
      // forms none for five seconds after a run meets a lock: writes come for 15 seconds, past all of these, where 40 have not brought one.
      const started = Date.now();
      const until = started + 15_000;
      let writes = 0;
      for (; (writes < 40 || Date.now() < until) && (await server(standby)).families === before.families; writes++) {
        await sql.query("update items set title = title where owner in (1, 2)");
        await Promise.all(lives.map((l) => l.sync()));
        if (writes >= 40) await new Promise((r) => setTimeout(r, 50));
      }
      const after = await server(standby);
      const counts = (["worker", "reruns", "families", "deltas", "probes", "conflicts", "parallel_runs"] as const).map((k) => `${k} ${before[k]} to ${after[k]}`).join(", ");
      assert.ok(after.families > before.families, `a family within ${writes} writes and ${Date.now() - started} ms: ${counts}`);
      await sql.query("update items set title = 'each its own' where owner in (1, 2)");
      await Promise.all(lives.map((l) => l.sync()));
      for (const live of lives) assert.ok(live.data.every((r) => r.title === "each its own"));
    } finally {
      await Promise.all(lives.map((l) => l.close()));
      await sql.end();
    }
  });

  test("a standby probes, on probation where a build has it, applies changes, then checks the result", async () => {
    const sql = client(primaryUrl, { max: 4, watchUrl: standbyUrl });
    const text = "select id, title from items where owner = $1 order by id";
    const live = await sql.watch<{ id: number; title: string }>(text, [3], { key: (r) => r.id });
    const before = await server(standby);
    for (let i = 0; i < 72; i++) {
      await sql.query("update items set title = $1 where id = 3", [String(i)]);
      await live.sync();
      assert.equal(live.data[0]!.title, String(i));
    }
    await until("the standby checks a delta", async () => (await server(standby)).delta_checks > before.delta_checks);
    const after = await server(standby);
    if (await probationBuilt(standby)) assert.ok(after.probation_passes > before.probation_passes);
    assert.ok(after.deltas > before.deltas);
    assert.equal(after.probation_failures, (await probationBuilt(standby)) ? 0 : undefined);
    assert.equal(after.delta_mismatches, 0);
    assert.equal(live.repairCount, 0);
    await sameAsRun(live.data, sql, text, [3]);
    await live.close();
    await sql.end();
  });

  test("a standby probes the queries of one statement a commit reaches together in one pass, once any probation has run what it worked out", { timeout: 120_000 }, async () => {
    const sql = client(primaryUrl, { max: 4, watchUrl: standbyUrl });
    const text = "select id, title from items where owner = 4 and id >= $1 order by id";
    const params = [0, 100, 200, 300, 400, 500];
    const lives = await Promise.all(params.map((p) => sql.watch<{ id: number; title: string }>(text, [p], { key: (r) => r.id })));
    const before = await server(standby);
    try {
      // On a standby a change on the statement's probation is probed alone, and then a family probe on its own answers the turn's query alone, the one its run checks: a probe answers all six only after both.
      let answered = 0;
      for (let i = 0; i < 300 && answered < params.length; i++) {
        const a = await server(standby);
        await sql.query("update items set title = $1 where id = 994", [`f${i}`]);
        await Promise.all(lives.map((l) => l.sync()));
        answered = (await server(standby)).family_probe_queries - a.family_probe_queries;
      }
      assert.equal(answered, params.length, "one family probe answered all six");
      const after = await server(standby);
      assert.ok(after.family_probes > before.family_probes);
      assert.equal(after.probation_failures, before.probation_failures);
      assert.equal(after.delta_mismatches, before.delta_mismatches);
      for (const [i, live] of lives.entries()) {
        await sameAsRun(live.data, sql, text, [params[i]], `query ${params[i]} is a run's`);
        assert.equal(live.repairCount, 0);
      }
    } finally {
      await Promise.all(lives.map((l) => l.close()));
      await sql.end();
    }
  });

  // A standby has no subtransaction to read past a window in, so it reads past only a statement whose filters cannot fail on a row's values.
  test("a standby reads past a LIMIT whose ORDER BY can tie only where nothing it computes can fail on a row's values", async () => {
    const sql = client(primaryUrl, { max: 4, watchUrl: standbyUrl });
    await sql.query("create table edges (id int primary key, owner int not null, score int not null, d int not null, title text)");
    await sql.query("create index on edges (owner, score)");
    await sql.query("insert into edges select g, g % 20, 0, 1, 't' from generate_series(1, 2000) g");
    // The row just past the window, 81, holds a zero no row the statements show holds.
    await sql.query("update edges set score = case id when 21 then 10 when 41 then 9 when 61 then 8 when 81 then 5 else 0 end, d = case id when 81 then 0 else 1 end where owner = 1");
    await sql.query("analyze edges");
    await replayed();
    const shown = "select id, 100 / d as q from edges where owner = 1 order by score desc limit 3";
    const filtered = "select id from edges where owner = 1 and 100 / d > 0 order by score desc limit 3";
    for (const [text, probed] of [[shown, true], [filtered, false]] as const) {
      const live = await sql.watch<{ id: number }>(text, [], { key: (r) => r.id });
      await live.sync();
      const before = await server(standby);
      for (let i = 0; i < 4; i++) {
        await sql.query("update edges set title = $1 where id = 41", [String(i)]);
        await live.sync();
        await sameAsRun(live.data, sql, text);
      }
      const after = await server(standby);
      assert.equal(after.probes > before.probes, probed, `${text}: probed`);
      await live.close();
    }
    await sql.query("drop table edges");
    await sql.end();
  });

  // Under the default replica identity an update's or a delete's old row names only its key, so the worker finds its group in a map of rows to groups it makes after a run, at that run's snapshot: right after the first, for a table this small.
  for (const identity of ["full", "default"])
  test(`a standby keeps an aggregate's groups under replica identity ${identity}: each change moves its group's row, and every result is a run's`, async () => {
    const sql = client(primaryUrl, { max: 4, watchUrl: standbyUrl });
    await sql.query("create table tallies (id int primary key, owner int not null, n int not null)");
    if (identity === "full") await sql.query("alter table tallies replica identity full");
    await sql.query("insert into tallies select g, g % 10, g from generate_series(1, 1000) g");
    await replayed();
    const text = "select owner, count(*)::int4 as c, sum(n)::int4 as s, max(n) as hi from tallies where owner < $1 group by owner order by owner";
    // Read before the first run, after which the map can be made at once.
    const before = await server(standby);
    const live = await sql.watch<{ owner: number; c: number; s: number; hi: number }>(text, [8], { key: (r) => r.owner });
    for (let i = 0; i < 90; i++) {
      // A row joins a group, changes in it, moves to another and leaves, the group's maximum among them.
      const write = [`insert into tallies values (${2000 + i}, 3, ${5000 + i})`, `update tallies set n = n + 1 where id = ${2000 + i - 1}`, `update tallies set owner = 4 where id = ${2000 + i - 2}`, `delete from tallies where id = ${2000 + i - 3}`][i % 4]!;
      await sql.query(write);
      await live.sync();
      await sameAsRun(live.data, sql, text, [8], write);
    }
    const after = await server(standby);
    assert.ok(after.deltas > before.deltas, "changes applied without a run");
    if (identity === "default") assert.ok(after.member_seeds > before.member_seeds, "a map of rows to groups made on the standby");
    assert.equal(after.probation_failures, (await probationBuilt(standby)) ? 0 : undefined);
    assert.equal(after.delta_mismatches, 0);
    assert.equal(live.repairCount, 0);
    await live.close();
    await sql.query("drop table tallies");
    await sql.end();
  });

  // A sublink's table correlated on a column outside its replica identity: an update's or a delete's old row names only its key, so the worker finds the value it had in a map of the table it makes after a run, at that run's snapshot.
  test("a standby maps a sublink's table: an update or a deletion the log names by key alone probes, and every result is a run's", async () => {
    const sql = client(primaryUrl, { max: 4, watchUrl: standbyUrl });
    await sql.query("create table sl_items (id int primary key, owner int not null, g int)");
    await sql.query("create index on sl_items (g)");
    await sql.query("create table sl_notes (id int primary key, g int, v int not null)");
    await sql.query("create index on sl_notes (g)");
    await sql.query("insert into sl_items select x, x % 4, x % 10 from generate_series(1, 200) x");
    await sql.query("insert into sl_notes select x, x % 10, x from generate_series(1, 40) x");
    await sql.query("analyze sl_items, sl_notes");
    await replayed();
    const text = "select id, g from sl_items i where owner = 1 and exists (select 1 from sl_notes n where n.g = i.g and n.v > 30) order by id";
    // Read whole, by a hash: the read set holds the rows the sublink's filter returned, and the map follows every change that reaches the query.
    const before = await server(standby);
    const live = await sql.as({ settings: { enable_nestloop: "off", enable_mergejoin: "off" } }).watch<{ id: number; g: number }>(text, []);
    for (let i = 0; i < 100; i++) {
      // A row comes in, its value changes, it moves to another and leaves, and a row of the first load changes in and out of the filter.
      const write = [`insert into sl_notes values (${100 + i}, ${i % 10}, ${25 + (i % 20)})`, `update sl_notes set v = v + 7 where id = ${100 + i - 1}`, `update sl_notes set g = ${(i * 3) % 10} where id = ${100 + i - 2}`, `delete from sl_notes where id = ${100 + i - 3}`, `update sl_notes set v = 61 - v where id = ${1 + (i % 40)}`][i % 5]!;
      await sql.query(write);
      await live.sync();
      await sameAsRun(live.data, sql, text, write);
    }
    const after = await server(standby);
    assert.ok(after.deltas > before.deltas, "changes applied without a run");
    assert.ok(after.member_seeds > before.member_seeds, "a map of the sublink's table made on the standby");
    assert.equal(after.probation_failures, (await probationBuilt(standby)) ? 0 : undefined);
    assert.equal(after.delta_mismatches, 0);
    assert.equal(live.repairCount, 0);
    await live.close();
    await sql.query("drop table sl_notes, sl_items");
    await sql.end();
  });

  test("the standby falling behind: sync waits and says so, and the result stays one Postgres returned", async () => {
    const sql = client(primaryUrl, { max: 4, watchUrl: standbyUrl });
    const live = await sql.watch<{ id: number; title: string }>("select id, title from items where owner = 4 order by id", [], { key: (r) => r.id });
    await live.sync();
    await standby.query("select pg_wal_replay_pause()");
    try {
      await sql.query("update items set title = 'while paused' where id = 4");
      await assert.rejects(live.sync({ timeout: 700 }), /did not catch up/);
      assert.equal(live.data[0]!.title, "item 4");
    } finally {
      await standby.query("select pg_wal_replay_resume()");
    }
    await live.sync({ timeout: 20_000 });
    assert.equal(live.data[0]!.title, "while paused");
    await live.close();
    await sql.end();
  });

  test("on a standby that lags, a first result shows every commit made before it was asked for: a table made just then, the client's own write and another client's", { timeout: 60_000 }, async () => {
    const delay = (value: string) => run("psql", "-h", "/tmp", "-p", String(standbyPort), "-U", "postgres", "-d", "postgres", "-c", `alter system set recovery_min_apply_delay = '${value}'`, "-c", "select pg_reload_conf()");
    delay("500ms");
    try {
      const sql = client(primaryUrl, { max: 4, watchUrl: standbyUrl });
      // Asked for at once, its first run would not find the table, which the standby has yet to replay.
      await sql.query("create table lagged (id int primary key, title text not null)");
      const empty = await sql.watch<{ id: number; title: string }>("select id, title from lagged order by id", [], { key: (r) => r.id });
      assert.deepEqual(empty.data, []);
      await sql.query("insert into lagged values (1, 'its own')");
      const t0 = Date.now();
      const own = await sql.watch<{ id: number; title: string }>("select id, title from lagged where id > 0 order by id", [], { key: (r) => r.id });
      assert.deepEqual(own.data, [{ id: 1, title: "its own" }]);
      assert.ok(Date.now() - t0 >= 300, `the first result waited for replay: ${Date.now() - t0} ms`);
      await primary.query("insert into lagged values (2, 'another client')");
      const other = await sql.watch<{ id: number; title: string }>("select id, title from lagged where id < 100 order by id", [], { key: (r) => r.id });
      assert.deepEqual(other.data.map((r) => r.id), [1, 2]);
      for (const live of [empty, own, other]) await live.close();
      await sql.end();
    } finally {
      delay("0");
    }
  });

  test("on a standby whose replay is paused, a live query asked for after a commit it has not replayed is refused after 10 s, saying how far replay got", { timeout: 60_000 }, async () => {
    const sql = client(primaryUrl, { max: 4, watchUrl: standbyUrl });
    // The worker is up, so the wait is for replay alone.
    const warm = await sql.watch<{ id: number }>("select id from items where id = 6");
    await standby.query("select pg_wal_replay_pause()");
    try {
      await sql.query("update items set title = 'not replayed' where id = 16");
      const t0 = Date.now();
      await assert.rejects(
        sql.watch<{ title: string }>("select title from items where id = 16"),
        /this standby has replayed the WAL to [0-9A-F]+\/[0-9A-F]+, short of [0-9A-F]+\/[0-9A-F]+, where the primary was when the live query was asked for, and got no further in 10000 ms/,
      );
      assert.ok(Date.now() - t0 >= 9_500, `refused after ${Date.now() - t0} ms`);
    } finally {
      await standby.query("select pg_wal_replay_resume()");
    }
    const live = await sql.watch<{ title: string }>("select title from items where id = 16");
    assert.deepEqual(live.data, [{ title: "not replayed" }]);
    await live.close();
    await warm.close();
    await sql.end();
  });

  test("kyber.subscribe_after on a standby: a subscription dropped while it waits for replay never starts, and one that waits too long is refused once", { timeout: 60_000 }, async () => {
    const sql = client(primaryUrl, { max: 2, watchUrl: standbyUrl });
    const warm = await sql.watch<{ id: number }>("select id from items where id = 6");
    const channel = "7700000031";
    // As a client sets it, in the statement that subscribes: a position replay will not reach.
    const subscribe = async (query: string) =>
      ((await standby.query<{ id: string; epoch: string }>(
        "with ready as materialized (select pg_catalog.set_config('kyber.subscribe_after', 'FFFFFFFF/0', true) as after) select id::text, epoch::text from ready, lateral kyber.subscribe($1, $2)",
        [channel, query],
      )) as [{ id: string; epoch: string }])[0];
    const waits = await subscribe("select 1 as waits");
    const dropped = await subscribe("select 2 as dropped");
    await standby.query("select kyber.unsubscribe($1)", [dropped.id]);
    const t0 = Date.now();
    const seen: { seq: string; sub: string; body: string }[] = [];
    let after = "0";
    const read = async (wait: number) => {
      const rows = await standby.query<{ seq: string; sub: string; body: string }>("select seq::text, sub::text, body from kyber.next($1, $2, $3, $4)", [channel, after, String(wait), waits.epoch]);
      if (rows.length) after = rows.at(-1)!.seq;
      seen.push(...rows);
    };
    while (!seen.some((r) => r.sub === waits.id) && Date.now() - t0 < 30_000) await read(1000);
    assert.ok(Date.now() - t0 >= 9_000, `refused after ${Date.now() - t0} ms`);
    const body = JSON.parse(seen.find((r) => r.sub === waits.id)!.body) as { error: string; code: string };
    assert.match(body.error, /short of FFFFFFFF\/0, where the primary was when the live query was asked for, and got no further in 10000 ms/);
    assert.equal(body.code, "55000");
    await read(500);
    assert.deepEqual(seen.filter((r) => r.sub === dropped.id), [], "the dropped one neither ran nor was refused");
    assert.equal(seen.filter((r) => r.sub === waits.id).length, 1);
    await warm.close();
    await sql.end();
  });

  test("a first result arrives while a transaction is open on the primary, and that transaction's commit reaches it", async () => {
    // A standby's snapshot keeps xids in progress elsewhere than a primary's: a run it does not show must not count as having shown it.
    const sql = client(primaryUrl, { max: 4, watchUrl: standbyUrl });
    const [{ x }, finish] = await new Promise<[{ x: string }, () => void]>((resolve, reject) => {
      sql
        .transaction(async (tx) => {
          const [row] = (await tx.query<{ x: string }>("update items set title = 'open' where id = 5 returning pg_current_xact_id()::text as x")) as [{ x: string }];
          await new Promise<void>((done) => resolve([row, done]));
        })
        .catch(reject);
    });
    let finished = false;
    try {
      const live = await sql.watch<{ id: number; title: string }>("select id, title from items where owner = 5 order by id", [], { key: (r) => r.id });
      assert.equal(live.data[0]!.title, "item 5");
      await sql.query("update items set title = 'other' where id = 15");
      await live.sync();
      assert.equal(live.data[0]!.title, "item 5");
      finish();
      finished = true;
      await live.awaitTxId(x, { timeout: 20_000 });
      assert.equal(live.data[0]!.title, "open");
      await live.close();
    } finally {
      if (!finished) finish();
    }
    await sql.end();
  });

  test("a recovery conflict cancels a rerun, which runs again: no error, no restart, the right result", { timeout: 120_000 }, async (t) => {
    run("psql", "-h", "/tmp", "-p", String(standbyPort), "-U", "postgres", "-d", "postgres", "-c", "load 'kyber'", "-c", "alter system set max_standby_streaming_delay = '50ms'", "-c", "alter system set kyber.rerun_timeout = 0", "-c", "alter system set hot_standby_feedback = off", "-c", "alter system set kyber.rerun_max_share = 100", "-c", "select pg_reload_conf()");
    await holdCatalogs(t);
    await sleep(300);
    const sql = client(primaryUrl, { max: 4, watchUrl: standbyUrl });
    await sql.query("create table slow (id int primary key, v int not null)");
    await sql.query("insert into slow select g, 0 from generate_series(1, 200) g");
    await replayed();
    // Long enough for the primary's vacuum to arrive while it runs: a million rows of work for each row of the table. A query this slow would run less often under kyber.rerun_max_share, and this needs it running.
    const live = await sql.watch<{ total: string }>("select sum(s.v)::text as total, (select count(*) from generate_series(1, 2000000)) as work from slow s", []);
    const before = await server(standby);
    let conflicts = before.conflicts;
    for (let i = 0; i < 40 && conflicts === before.conflicts; i++) {
      await sql.query("update slow set v = v + 1");
      await sql.query("vacuum slow");
      await sleep(100);
      const now = await server(standby);
      assert.equal(now.epoch, before.epoch, "the worker went on, its counts with it");
      conflicts = now.conflicts;
    }
    assert.ok(conflicts > before.conflicts, "a rerun was cancelled");
    await live.sync({ timeout: 60_000 });
    const [{ total }] = (await sql.query<{ total: string }>("select sum(v)::text as total from slow")) as [{ total: string }];
    assert.equal(live.data[0]!.total, total);
    assert.equal((await server(standby)).epoch, before.epoch, "the worker went on");
    assert.equal(live.repairCount, 0);
    await live.close();
    await sql.end();
  });

  for (const path of ["probe", "family"]) {
    faultsTest(`VACUUM, a lock and DROP TABLE during a standby ${path}`, { timeout: 120_000 }, async (t) => {
      const configure = (...settings: string[]) => run("psql", "-h", "/tmp", "-p", String(standbyPort), "-U", "postgres", "-d", "postgres", "-c", "load 'kyber'", ...settings.flatMap((s) => ["-c", "alter system " + s]), "-c", "select pg_reload_conf()");
      // An aggregate takes the delta path, which would leave the family nothing to run.
      configure("set hot_standby_feedback = off", "set max_standby_streaming_delay = 0", "set kyber.rerun_max_share = 100", ...(path === "family" ? ["set kyber.delta_aggregates = off"] : []));
      await holdCatalogs(t);
      const sql = client(primaryUrl, { max: 4, watchUrl: standbyUrl });
      const table = "interrupt_" + path;
      await sql.query(`create table ${table} (id int primary key, owner int, v int)`);
      await sql.query(`insert into ${table} select g, g % 2, 0 from generate_series(1, 200) g`);
      await replayed();
      const text = path === "family" ? `select sum(v)::int as total from ${table} where owner = $1` : `select id, v from ${table} where owner = $1 order by id`;
      const errors: unknown[] = [];
      const owners = path === "family" ? [0, 1] : [0];
      const as = sql.as({ settings: { plan_cache_mode: "force_generic_plan" } });
      const lives = await Promise.all(owners.map((owner) => as.watch(text, [owner], { onError: (e) => errors.push(e) })));
      try {
        const sync = () => Promise.all(lives.map((l) => l.sync()));
        const initial = await server(standby);
        for (let i = 0; i < 40 && (i < 8 || (path === "family" && (await server(standby)).families === initial.families)); i++) {
          await sql.query(`update ${table} set v = v + 1 where id in (1,2)`);
          await sync();
        }
        const start = await server(standby);
        if (path === "family") assert.ok(start.families > initial.families);
        configure("set kyber.standby_pause = 3000");
        await until("the pause is enabled", async () => (await standby.query("select 1 where current_setting('kyber.standby_pause') = '3000'")).length > 0);
        await sync(); // A reload invalidates the kept plan and runs every query alone.
        for (const cause of ["vacuum", "lock", "drop"]) {
          const before = await server(standby);
          // For five seconds after a lock the worker runs no families, so a commit then runs the queries alone, past the family's pause: commits come until one stops inside.
          const inside = async () => (await standby.query("select 1 from pg_stat_activity where pid = $1 and wait_event = 'PgSleep'", [start.worker])).length > 0;
          await until(`inside the ${path} before ${cause}`, async () => {
            await sql.query(`update ${table} set v = v + 1 where id in (1,2)`);
            for (let i = 0; i < 20; i++) if (await inside()) return true; else await sleep(100);
            return false;
          }, 60_000);
          if (cause === "vacuum") {
            // The snapshot covers the database. Vacuuming the watched table
            // would invalidate its plan before the next lock conflict.
            await sql.query("update items set title = title where id = 4");
            await sql.query("vacuum items");
          } else if (cause === "lock") {
            await sql.transaction(async (tx) => { await tx.query(`lock table ${table} in access exclusive mode`); });
          } else await sql.query(`drop table ${table}`);
          await until(`${cause} cancels the ${path}`, async () => (await server(standby)).conflicts > before.conflicts);
          if (cause === "drop") {
            await until("the dropped table reaches every query", () => errors.length === owners.length);
            for (const e of errors) assert.match(String(e), /does not exist/);
          } else {
            await sync();
            for (const [i, l] of lives.entries()) {
              await sameAsRun(l.data, sql, text, [owners[i]!]);
              assert.equal(l.repairCount, 0);
            }
          }
          assert.equal((await server(standby)).epoch, start.epoch);
        }
      } finally {
        configure("reset kyber.standby_pause", "reset kyber.delta_aggregates");
        await Promise.all(lives.map((l) => l.close()));
        await sql.end();
      }
    });
  }

  // A standby decodes only outside a transaction: decoding hands each commit over in a subtransaction, which a recovery conflict must not meet, and holding the conflict off there would hold a shutdown off too, for as long as a large transaction takes to decode. The fault build's pause, at the first change of each transaction decoded to catch up with a probe's snapshot, stands for that decoding. Held decoding fails both checks: a snapshot held throughout, and a termination that waited out the pause.
  faultsTest("a large transaction a standby probe must decode first: the worker decodes it holding no snapshot, and a termination ends it at once", { timeout: 180_000 }, async (t) => {
    const configure = (...settings: string[]) => run("psql", "-h", "/tmp", "-p", String(standbyPort), "-U", "postgres", "-d", "postgres", "-c", "load 'kyber'", ...settings.flatMap((s) => ["-c", "alter system " + s]), "-c", "select pg_reload_conf()");
    // No scrub or check takes a batch of its own, so the batch the test sees stop is the probe's.
    configure("set kyber.rerun_max_share = 100", "set kyber.delta_scrub_share = 0", "set kyber.delta_check_seconds = 0");
    const sql = client(primaryUrl, { max: 4, watchUrl: standbyUrl });
    // No autovacuum, whose catalog writes replayed here would send the probe to a run before it catches up.
    await sql.query("create table decode_live (id int primary key, owner int, v int) with (autovacuum_enabled = off)");
    await sql.query("insert into decode_live select g, g % 2, 0 from generate_series(1, 200) g");
    await sql.query("create table decode_big (id int primary key, v int) with (autovacuum_enabled = off)");
    await sql.query("insert into decode_big select g, 0 from generate_series(1, 200000) g");
    await sql.query("analyze decode_live, decode_big");
    await replayed();
    const text = "select id, v from decode_live where owner = $1 order by id";
    const live = await sql.watch<{ id: number; v: number }>(text, [0], { key: (r) => r.id });
    const worker = new Postgres(standbyUrl, { max: 1 });
    const pause = 8000;
    const state = async () => (await worker.query<{ pid: number; wait_event: string | null; snapshot: boolean; decoding: boolean }>("select pid, wait_event, backend_xmin is not null as snapshot, query = 'kyber.decode_pause' and wait_event = 'Extension' as decoding from pg_stat_activity where backend_type = 'kyber worker'"))[0];
    const reset = () => configure("reset kyber.decode_pause", "reset kyber.delta_scrub_share", "reset kyber.delta_check_seconds");
    try {
      for (let i = 0; i < 8; i++) {
        await sql.query("update decode_live set v = v + 1 where id = 2");
        await live.sync();
      }
      configure(`set kyber.decode_pause = ${pause}`);
      await until("the pause is enabled", async () => (await standby.query(`select 1 where current_setting('kyber.decode_pause') = '${pause}'`)).length > 0);
      // The reload reruns every query, in a batch that stops too, and again at each snapshot it takes to catch up with replay.
      await live.sync({ timeout: 60_000 });
      // The probe's turn stops before its snapshot, which then shows a large transaction replayed meanwhile and not decoded yet.
      await sql.query("update decode_live set v = v + 1 where id = 2");
      await until("the turn stops before its snapshot", async () => (await state())?.wait_event === "PgSleep", 30_000);
      await sql.query("update decode_big set v = v + 1");
      await replayed();
      await until("the worker decodes the large transaction", async () => (await state())?.decoding === true, 30_000);
      const decoding = performance.now();
      const { pid, snapshot } = (await state())!;
      assert.equal(snapshot, false, "the worker decodes holding no snapshot");
      await worker.query("select pg_terminate_backend($1)", [pid]);
      await until("the worker ends", async () => (await state())?.pid !== pid, 10_000);
      const ended = performance.now();
      assert.ok(ended - decoding < 1000, `a termination took ${Math.round(ended - decoding)} ms to end the worker`);
      reset();
      await live.sync();
      await sameAsRun(live.data, sql, text, [0]);
    } finally {
      reset();
      await worker.end();
      await live.close();
      await sql.end();
    }
  });

  // A standby's snapshot runs ahead of decoding, and a run names the commits that reached its query: so before it runs, decoding catches up with the snapshot, as for a probe. The fault build's pause before each batch's snapshot has a commit replayed then, which the run shows.
  faultsTest("a commit a standby's run shows before decoding reaches it is named by the batch that shows it", { timeout: 180_000 }, async (t) => {
    const configure = (...settings: string[]) => run("psql", "-h", "/tmp", "-p", String(standbyPort), "-U", "postgres", "-d", "postgres", "-c", "load 'kyber'", ...settings.flatMap((s) => ["-c", "alter system " + s]), "-c", "select pg_reload_conf()");
    const reset = () => configure("reset kyber.decode_pause", "reset kyber.delta_path", "reset kyber.rerun_max_share");
    // Runs alone: a probe already catches up.
    configure("set kyber.rerun_max_share = 100", "set kyber.delta_path = off");
    const sql = client(primaryUrl, { max: 4, watchUrl: standbyUrl });
    await sql.query("create table named_standby (id int primary key, v int not null) with (autovacuum_enabled = off)");
    await sql.query("insert into named_standby values (1, 0)");
    await replayed();
    const text = "select id, v from named_standby where id = 1";
    const live = await sql.watch<{ id: number; v: number }>(text, []);
    const reader = new Reader(live);
    const write = async (v: number) => (await sql.query<{ x: string }>("update named_standby set v = $1 where id = 1 returning pg_current_xact_id()::text as x", [v]))[0]!.x;
    const worker = new Postgres(standbyUrl, { max: 1 });
    const pausing = async () => (await worker.query("select 1 from pg_stat_activity where backend_type = 'kyber worker' and wait_event = 'PgSleep'")).length > 0;
    try {
      await live.sync();
      configure("set kyber.decode_pause = 1000");
      await until("the pause is enabled", async () => (await standby.query("select 1 where current_setting('kyber.decode_pause') = '1000'")).length > 0);
      // The reload reruns every query, in a batch that stops too.
      await live.sync();
      const first = await write(1);
      await until("the batch stops before its snapshot", pausing);
      const second = await write(2);
      await replayed();
      await live.awaitTxId(second, { timeout: 30_000 });
      await until("a batch names it", () => reader.batches.some((b) => b.txids.includes(second)), 10_000).catch(() => {});
      const naming = reader.batches.filter((b) => b.txids.includes(second));
      assert.equal(naming.length, 1, `${second} was named by ${naming.length} batches`);
      assert.deepEqual(naming[0]!.value, [{ id: 1, v: 2 }], "the batch that names it is the one that shows it");
      assert.deepEqual(naming[0]!.txids, [first, second]);
    } finally {
      reset();
      await worker.end();
      await live.close();
      await reader.done;
      await sql.query("drop table if exists named_standby");
    }
  });

  test("a recovery conflict while the worker makes its slot fails no live query: they subscribe again", { timeout: 300_000 }, async () => {
    const sql = client(primaryUrl, { max: 4, watchUrl: standbyUrl });
    run("psql", "-h", "/tmp", "-p", String(standbyPort), "-U", "postgres", "-d", "postgres", "-c", "alter system set max_standby_streaming_delay = '50ms'", "-c", "alter system set hot_standby_feedback = off", "-c", "select pg_reload_conf()");
    await sleep(300);
    const errors: unknown[] = [];
    const live = await sql.watch<{ id: number; title: string }>("select id, title from items where owner = 9 order by id", [], { key: (r) => r.id, onError: (e) => errors.push(e) });
    await live.sync();
    let churn = true;
    let n = 0;
    const churning = (async () => {
      while (churn) {
        n++;
        await sql.query(`create table conflict_${n} (a int)`);
        await sql.query(`drop table conflict_${n}`);
        await sql.query("vacuum pg_class, pg_attribute, pg_type");
      }
    })();
    try {
      // Each worker ended makes the next one's slot, under the vacuums that cancel what holds them back.
      for (let round = 0; round < 40 && live.status !== "error"; round++) {
        const { worker } = await server(standby);
        // The same conflicts can cancel this session as it connects, which is the standby doing its work, not the test's failure.
        try {
          if (worker !== 0) run("psql", "-h", "/tmp", "-p", String(standbyPort), "-U", "postgres", "-d", "postgres", "-Atqc", `select pg_terminate_backend(${worker})`);
        } catch (e) {
          if (!/conflict with recovery/.test(String((e as { stderr?: unknown }).stderr))) throw e;
        }
        await sleep(150);
      }
    } finally {
      churn = false;
      await churning;
    }
    assert.notEqual(live.status, "error", `the live query ended: ${String(errors[0])}`);
    await sql.query("update items set title = 'after the conflicts' where id = 9");
    await replayed();
    await until("it comes back", () => live.data[0]?.title === "after the conflicts", 60_000);
    await live.close();
    await sql.end();
  });

  test("a slot that recovery must invalidate: replay goes on, and clients subscribe again", { timeout: 120_000 }, async () => {
    // hot_standby_feedback stays off from the last test, so vacuum on the primary can remove what the slot still needs.
    const sql = client(primaryUrl, { max: 4, watchUrl: standbyUrl });
    const live = await sql.watch<{ id: number; title: string }>("select id, title from items where owner = 6 order by id", [], { key: (r) => r.id });
    await live.sync();
    const before = await server(standby);
    let state = before;
    for (let i = 0; i < 200 && state.epoch === before.epoch; i++) {
      await sql.query(`create table churn_${i} (a int)`);
      await sql.query(`drop table churn_${i}`);
      await sql.query("vacuum pg_class, pg_attribute, pg_type");
      await sleep(50);
      state = await server(standby);
    }
    await until("the worker lets the slot go, and the next is running", async () => {
      const now = await server(standby);
      return now.epoch !== before.epoch && now.worker !== 0;
    }, 60_000);
    await replayed();
    await sql.query("update items set title = 'after the slot' where id = 6");
    await live.sync({ timeout: 30_000 });
    assert.equal(live.data[0]!.title, "after the slot");
    await live.close();
    await sql.end();
    run("psql", "-h", "/tmp", "-p", String(standbyPort), "-U", "postgres", "-d", "postgres", "-c", "load 'kyber'", "-c", "alter system reset hot_standby_feedback", "-c", "alter system reset max_standby_streaming_delay", "-c", "alter system reset kyber.rerun_timeout", "-c", "alter system reset kyber.rerun_max_share", "-c", "select pg_reload_conf()");
    await sleep(300);
  });

  test("with no live query left, a standby's worker ends and its slot goes, and the next watch starts another", { timeout: 420_000 }, async () => {
    const sql = client(primaryUrl, { max: 4, watchUrl: standbyUrl });
    const live = await sql.watch<{ id: number }>("select id from items where id = 11");
    await live.sync();
    await live.close();
    await until("the worker ends", async () => (await server(standby)).worker === 0, 300_000);
    assert.deepEqual(await standby.query("select slot_name from pg_replication_slots where slot_type = 'logical'"), []);
    // A primary gone quiet, as after its clean restart: the next slot starts at this restartpoint, and no record of running transactions follows it unless this client asks for one. A worker that heard this client before is no reason not to.
    stop(primaryDir);
    start(primaryDir, primaryPort);
    await until("the primary answers, and the standby is following it", async () => {
      try {
        await replayed();
        return (await standby.query("select 1 from pg_stat_wal_receiver where status = 'streaming'")).length > 0;
      } catch {
        return false;
      }
    });
    await standby.query("checkpoint");
    let nudges = 0;
    faults.nudged = () => void nudges++;
    const t0 = Date.now();
    const again = await sql.watch<{ id: number }>("select id from items where id = 12");
    faults.nudged = undefined;
    assert.deepEqual(again.data, [{ id: 12 }]);
    assert.ok(Date.now() - t0 < 10_000, `in ${Date.now() - t0} ms, well short of the 15 s the primary's own snapshots come at, if it logged any`);
    assert.ok(nudges > 0, "it asked");
    await again.close();
    await sql.end();
  });

  test("recovery invalidating a slot while it is made is no failure: the client hears the worker ended, and subscribes again", { timeout: 120_000 }, async () => {
    const setting = (statement: string) => run("psql", "-h", "/tmp", "-p", String(standbyPort), "-U", "postgres", "-d", "postgres", "-c", statement, "-c", "select pg_reload_conf()");
    setting("alter system set hot_standby_feedback = off");
    setting("alter system set max_standby_streaming_delay = '50ms'");
    await sleep(300);
    try {
      const channel = 7001;
      let ended = false;
      // A quiet primary logs what a new slot waits for only every 15 s, so most tries find the slot still being made; one that does not, finishes making it, and goes round again.
      for (let attempt = 0; attempt < 10 && !ended; attempt++) {
        const worker = (await server(standby)).worker;
        if (worker !== 0) {
          await standby.query("select pg_terminate_backend($1)", [worker]);
          await until("the worker has gone", async () => (await server(standby)).worker === 0);
        }
        await replayed();
        await until("a worker making a slot", async () => {
          await standby.query(`select * from kyber.subscribe(${channel}, 'select 1')`).catch(() => {});
          return (await server(standby)).worker !== 0;
        });
        for (let i = 0; i < 100 && !ended; i++) {
          await primary.query(`create table churn_making_${i} (a int)`);
          await primary.query(`drop table churn_making_${i}`);
          await primary.query("vacuum pg_class, pg_attribute, pg_type");
          ended = (await server(standby)).worker === 0;
        }
      }
      assert.ok(ended, "recovery ended a worker");
      const rows = await standby.query<{ body: string }>(`select body from kyber.next(${channel}, 0, 0, 0)`);
      assert.deepEqual(rows.map((r) => Object.keys(JSON.parse(r.body) as object)), [["epoch"]], "told to subscribe again, not told it failed");
    } finally {
      setting("alter system reset hot_standby_feedback");
      setting("alter system reset max_standby_streaming_delay");
      await sleep(300);
    }
  });

  test("a standby restart reaches the driver as subscribing again, not an error", { timeout: 120_000 }, async () => {
    const sql = client(primaryUrl, { max: 4, watchUrl: standbyUrl });
    const live = await sql.watch<{ id: number; title: string }>("select id, title from items where owner = 7 order by id", [], { key: (r) => r.id });
    await live.sync();
    stop(standbyDir);
    await sql.query("update items set title = 'while it was down' where id = 7");
    start(standbyDir, standbyPort);
    await until("the live query comes back", () => live.data[0]!.title === "while it was down", 60_000);
    await sql.query("update items set title = 'and after' where id = 7");
    await live.sync({ timeout: 30_000 });
    assert.equal(live.data[0]!.title, "and after");
    assert.equal(live.status, "live");
    await live.close();
    await sql.end();
  });

  test("a standby restarted with a live query holds no slot, with nobody connected to end a transaction", { timeout: 60_000 }, async () => {
    const sql = client(primaryUrl, { max: 2, watchUrl: standbyUrl });
    const live = await sql.watch<{ id: number }>("select id from items where owner = 2 and id < 50 order by id", [], { key: (r) => r.id });
    stop(standbyDir);
    assert.deepEqual(readdirSync(join(standbyDir, "pg_replslot")), [], "nothing on disk to pin its WAL and the primary's catalog_xmin");
    start(standbyDir, standbyPort);
    await until("the client is back", async () => {
      await primary.query("update items set title = title where id = 12");
      return (await server(standby).catch(() => ({ worker: 0 }))).worker !== 0;
    });
    await live.close();
    await sql.end();
  });

  test("kyber.worker = off refuses, naming the setting, and a worker running ends", { timeout: 60_000 }, async () => {
    const sql = client(primaryUrl, { max: 4, watchUrl: standbyUrl });
    const live = await sql.watch<{ id: number }>("select id from items where id = 8", []);
    const reader = new Reader(live);
    run("psql", "-h", "/tmp", "-p", String(standbyPort), "-U", "postgres", "-d", "postgres", "-c", "load 'kyber'", "-c", "alter system set kyber.worker = off", "-c", "select pg_reload_conf()");
    try {
      await until("the worker ends", async () => (await server(standby)).worker === 0);
      assert.equal((await server(standby)).enabled, false);
      await assert.rejects(async () => await standby.query("select * from kyber.subscribe(1, 'select 1')"), /live queries are turned off on this server \(kyber\.worker = off\)/);
      await until("the live query is told", () => reader.error !== undefined);
      assert.match(String(reader.error), /kyber\.worker = off/);
    } finally {
      run("psql", "-h", "/tmp", "-p", String(standbyPort), "-U", "postgres", "-d", "postgres", "-c", "load 'kyber'", "-c", "alter system reset kyber.worker", "-c", "select pg_reload_conf()");
    }
    await live.close().catch(() => {});
    await sql.end();
  });

  test("promotion: clients subscribe again, and the promoted server runs them as a primary", { timeout: 120_000 }, async () => {
    const sql = client(primaryUrl, { max: 4, watchUrl: standbyUrl });
    const live = await sql.watch<{ id: number; title: string }>("select id, title from items where owner = 9 order by id", [], { key: (r) => r.id });
    await live.sync();
    await standby.query("select pg_promote()");
    await until("promoted", async () => !(await server(standby)).standby);
    await standby.query("update items set title = 'after promotion' where id = 9");
    await until("the live query comes back on the promoted server", () => live.data[0]!.title === "after promotion", 60_000);
    assert.equal((await server(standby)).standby, false);
    await live.close();
    await sql.end();
  });
});

describe("a standby that follows a timeline switch", { skip: skip || (version < 16 && "live queries on a standby need Postgres 16") }, () => {
  const root = skip ? "" : mkdtempSync(join(tmpdir(), "kyber-timeline-"));
  const aDir = join(root, "a");
  const cDir = join(root, "c");
  const bDir = join(root, "b");
  const aPort = base + 5;
  const cPort = base + 6;
  const bPort = base + 7;
  const dirs = [bDir, cDir, aDir];

  before(() => {
    initdb(aDir);
    conf(aDir, "hot_standby_feedback = on");
    start(aDir, aPort);
    run("psql", "-h", "/tmp", "-p", String(aPort), "-U", "postgres", "-d", "postgres", "-qc", "create extension kyber", "-c", "create table t (id int primary key, v int not null)", "-c", "insert into t select g, 0 from generate_series(1, 20) g");
    run("pg_basebackup", "-h", "/tmp", "-p", String(aPort), "-U", "postgres", "-D", cDir, "-R", "-X", "stream");
    start(cDir, cPort);
    run("pg_basebackup", "-h", "/tmp", "-p", String(cPort), "-U", "postgres", "-D", bDir, "-R", "-X", "stream");
    conf(bDir, ...(process.env.KYBER_TEST_NO_PRELOAD ? [] : ["shared_preload_libraries = 'kyber'"]), "hot_standby_feedback = on", "kyber.rerun_timeout = 0");
    start(bDir, bPort);
  });
  after(async () => {
    for (const c of clients.splice(0)) await c.end().catch(() => {});
    for (const dir of dirs) {
      try {
        stop(dir, "immediate");
      } catch {}
    }
    rmSync(root, { recursive: true, force: true });
  });

  test("the switch reaches a running worker, and the next worker makes a slot of its own", { timeout: 180_000 }, async () => {
    const primary = client(urlOf(aPort), { max: 2 });
    const db = client(urlOf(aPort), { max: 2, watchUrl: urlOf(bPort) });
    const b = client(urlOf(bPort), { max: 2 });
    const slots = async () => (await b.query<{ slot_name: string; active: boolean }>("select slot_name, active from pg_replication_slots where slot_name like 'kyber_worker_%' order by 1"));
    const live = await db.watch<{ v: number }>("select v from t where id = 1", []);
    const before = await slots();
    assert.equal(before.length, 1);
    await primary.query("update t set v = 1 where id = 1");
    await until("the update reached the standby's query", () => live.data[0]?.v === 1);

    // The standby in the middle is promoted: the standby below it follows it onto timeline 2, staying in recovery.
    run("pg_ctl", "-D", cDir, "-w", "promote");
    stop(aDir, "immediate");
    dirs.splice(dirs.indexOf(aDir), 1);
    const promoted = client(urlOf(cPort), { max: 2 });
    await until("the standby below replays the new timeline", async () => {
      await promoted.query("update t set v = v where id = 2");
      return (await b.query<{ tli: number }>("select received_tli as tli from pg_stat_wal_receiver"))[0]?.tli === 2;
    }, 60_000);
    assert.equal((await b.query<{ r: boolean }>("select pg_is_in_recovery() as r"))[0]!.r, true);

    // The worker that was running goes on, under its name, through the switch.
    const pid = (await server(b)).worker;
    await promoted.query("update t set v = 2 where id = 1");
    await until("a write after the switch reached the running worker's query", () => live.data[0]?.v === 2, 60_000);
    assert.equal((await server(b)).worker, pid);

    // The next worker makes a slot of its own.
    await b.query(`select pg_terminate_backend(${pid})`);
    const onNew = client(urlOf(cPort), { max: 2, watchUrl: urlOf(bPort) });
    await promoted.query("update t set v = 3 where id = 1");
    const after = await onNew.watch<{ v: number }>("select v from t where id = 1", []);
    await until("a query on the new slot", () => after.data[0]?.v === 3, 30_000);
    await promoted.query("update t set v = 4 where id = 1");
    await until("a write reaches it", () => after.data[0]?.v === 4, 30_000);
    await after.close();
    await live.close();
  });
});

describe("a preloaded server, crashing and copied", { skip }, () => {
  const root = skip ? "" : mkdtempSync(join(tmpdir(), "kyber-solo-"));
  const dir = join(root, "data");
  const copy = join(root, "copy");
  const port = base + 2;
  let sql: Postgres;

  before(async () => {
    initdb(dir);
    conf(dir, "shared_preload_libraries = 'kyber'", "kyber.rerun_timeout = 0");
    start(dir, port);
    sql = new Postgres(urlOf(port), { max: 4 });
    await sql.query("create extension kyber");
    await sql.query("create table items (id int primary key, title text not null)");
    await sql.query("insert into items select g, 'item ' || g from generate_series(1, 100) g");
  });
  after(async () => {
    await sql?.end().catch(() => {});
    for (const d of [dir, copy]) {
      try {
        stop(d, "immediate");
      } catch {}
    }
    if (!process.env.KYBER_TEST_KEEP) rmSync(root, { recursive: true, force: true });
  });

  test("a preloaded server with no live query starts no worker, and holds no slot", async () => {
    assert.deepEqual(await sql.query("select pid from pg_stat_activity where backend_type = 'kyber worker'"), []);
    assert.deepEqual(await sql.query("select slot_name from pg_replication_slots"), []);
    assert.equal((await server(sql)).worker, 0);
  });

  test("a crash restart gives a new epoch, and clients subscribe again", { timeout: 120_000 }, async () => {
    const live = await sql.watch<{ id: number; title: string }>("select id, title from items where id = 1", [], { key: (r) => r.id });
    await live.sync();
    const before = await server(sql);
    const other = new Postgres(urlOf(port), { max: 1 });
    const [{ pid }] = (await other.query<{ pid: number }>("select pg_backend_pid() as pid")) as [{ pid: number }];
    process.kill(Number(pid), "SIGKILL");
    await other.end().catch(() => {});
    const answers = async () => {
      try {
        await sql.query("select 1");
        return true;
      } catch {
        return false;
      }
    };
    // A restart can come and go between two polls, so what says it happened is the worker's epoch, reset with shared memory: an answer before that is the old server's.
    await until(
      "the server restarts",
      async () => {
        try {
          return (await server(sql)).epoch !== before.epoch;
        } catch {
          return false;
        }
      },
      30_000,
    );
    await until("the server is back", answers, 60_000);
    await sql.query("update items set title = 'after the crash' where id = 1");
    await until("the live query comes back", () => live.data[0]!.title === "after the crash", 60_000);
    assert.notEqual((await server(sql)).epoch, before.epoch);
    await live.close();
  });

  test("a database copied from one with live queries, and a cluster copied while stopped, have no worker and deliver nothing until their own first subscription", { timeout: 120_000 }, async () => {
    const live = await sql.watch<{ id: number; title: string }>("select id, title from items where id = 2", [], { key: (r) => r.id });
    await live.sync();
    if (version >= 15) {
      await sql.query("create database other");
      const other = new Postgres(urlOf(port, "other"), { max: 2 });
      await other.query("create extension kyber");
      await other.query("create table t (a int)");
      await other.query("insert into t values (1)");
      await sql.query("select * from kyber.subscribe(9, 'select 1')");
      await other.end();
      await sql.query("create database branch template other strategy file_copy");
      const branch = new Postgres(urlOf(port, "branch"), { max: 2 });
      assert.equal((await server(branch)).worker, 0);
      assert.deepEqual(await branch.query("select slot_name from pg_replication_slots where database = 'branch'"), []);
      const rows = await branch.query<{ sub: string; body: string }>("select sub::text, body from kyber.next(9, 0, 0, 0)");
      assert.deepEqual(rows.map((r) => [r.sub, JSON.parse(r.body)]), [["0", { epoch: 0 }]], "nothing but that no worker runs");
      const live2 = await branch.watch<{ a: number }>("select a from t", []);
      assert.deepEqual(live2.data, [{ a: 1 }]);
      await live2.close();
      await branch.end();
    }
    stop(dir);
    cpSync(dir, copy, { recursive: true });
    start(dir, port);
    start(copy, base + 3);
    const clone = new Postgres(urlOf(base + 3), { max: 2 });
    assert.deepEqual(await clone.query("select slot_name from pg_replication_slots"), []);
    assert.equal((await server(clone)).worker, 0);
    assert.deepEqual(await clone.query("select pid from pg_stat_activity where backend_type = 'kyber worker'"), []);
    const delivered = await clone.query<{ sub: string; body: string }>("select sub::text, body from kyber.next(9, 0, 0, 0)");
    assert.deepEqual(delivered.map((r) => [r.sub, JSON.parse(r.body)]), [["0", { epoch: 0 }]], "nothing but that no worker runs");
    assert.deepEqual(await clone.query("select pid from pg_stat_activity where backend_type = 'kyber worker'"), [], "reading started none");
    await clone.end();
    stop(copy, "immediate");
    await live.close().catch(() => {});
  });
});
