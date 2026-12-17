// Queries inside the server that differ only by parameters or by placeholder settings: what they share in the worker, and that nothing of one reaches another.
import assert from "node:assert/strict";
import { setTimeout as sleep } from "node:timers/promises";
import { after, before, describe, test, type TestContext } from "node:test";
import { LiveError, type LiveQuery } from "../src/index.ts";
import { Postgres } from "./reference/index.ts";
import { dropWithWorker, faultsTest, liveSkip, restartWorker, sameAsRun } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await liveSkip(url);

describe("queries that differ by parameters or identity", { skip }, () => {
  // A database of its own, so that its worker counts only these queries.
  const db = url ? Object.assign(new URL(url), { pathname: "/kyber_test_family" }).href : "";
  const admin = new Postgres(url!, { max: 1 });
  const sql = new Postgres(db, { max: 4 });
  const server = async () => JSON.parse(((await sql.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s) as { queries: number; subscriptions: number; reruns: number; plans: number; families: number; family_queries: number };
  /**
   * A reading of the worker's counts that the worker has caught up to, for the test `t`. The worker publishes its counts at the end of each pass: a first result is delivered before its query is counted, and a query that was closed is counted until the worker takes that in and frees its plan. A sync is answered by a pass that began after it was asked, so each reading first syncs a query of its own. That query stays open until the test ends and is counted in every reading alike, so readings are compared with each other and none is taken alone.
   */
  const settling = async (t: TestContext) => {
    const held = await sql.watch("select 1 as settled", []);
    t.after(() => held.close());
    return async () => {
      await held.sync();
      return server();
    };
  };
  // The database's worker holds a logical slot, which keeps DROP DATABASE out even WITH (FORCE).
  const drop = async () => {
    await admin.query("select pg_terminate_backend(pid) from pg_stat_activity where datname = 'kyber_test_family' and backend_type = 'kyber worker'");
    for (let i = 0; i < 100 && (await admin.query("select 1 from pg_replication_slots where database = 'kyber_test_family' and active")).length > 0; i++) await sleep(50);
    await dropWithWorker(admin, "kyber_test_family");
  };
  const restart = () => restartWorker(admin, "kyber_test_family");
  type Note = { id: number; owner: number; body: string };
  /** A live list of `notes` as an identity: the role `family_user`, with `app.user` set to it. */
  const watchAs = (user: number, text = "select id, owner, body from notes order by id") => sql.as({ role: "family_user", settings: { "app.user": String(user) } }).watch<Note>(text, [], { key: (r) => r.id });
  const owners = (rows: readonly Note[]) => [...new Set(rows.map((r) => r.owner))];

  before(async () => {
    slowBuild = ((await admin.query<{ debug_assertions: string }>("show debug_assertions")) as [{ debug_assertions: string }])[0].debug_assertions === "on";
    await drop();
    await admin.query("create database kyber_test_family template template0");
    await sql.query("create extension kyber");
    // Its worker holds no query on the delta path, which would answer these writes with no run, and puts none off for the share of its time it took.
    await sql.query("alter database kyber_test_family set kyber.delta_path = off");
    await sql.query("alter database kyber_test_family set kyber.rerun_max_share = 100");
    // Where a test turns the delta path on, it counts the path's own changes: none is run on probation as well.
    await sql.query("alter database kyber_test_family set kyber.delta_probation = 0");
    await sql.query("do $$ begin if not exists (select from pg_roles where rolname = 'family_user') then create role family_user nologin; end if; end $$");
    // Every table here leaves autovacuum off: what it sends the worker when it comes by makes a family's queries run alone, and keeps a first run's rows from seeding the delta path.
    await sql.query("create table notes (id int primary key, owner int not null, body text not null) with (autovacuum_enabled = false)");
    await sql.query("create index on notes (owner)");
    await sql.query("insert into notes select g, g % 5, 'note ' || g from generate_series(1, 50) g");
    await sql.query("grant select on notes to family_user");
    await sql.query("alter table notes enable row level security");
    await sql.query("create policy mine on notes using (owner = current_setting('app.user')::int)");
    await sql.query("analyze notes");
  });
  after(async () => {
    try {
      await sql.end();
      await drop();
    } finally {
      await admin.end();
    }
  });

  test("identities that differ by a placeholder setting hold one plan, and each sees its own rows", async (t) => {
    const counts = await settling(t);
    const before = await counts();
    const lives = await Promise.all([0, 1, 2, 3, 4].map((u) => watchAs(u)));
    const state = await counts();
    assert.equal(state.queries - before.queries, 5);
    assert.equal(state.plans - before.plans, 1, "one plan for five identities");
    lives.forEach((l, u) => assert.deepEqual(owners(l.data), [u]));
    await sql.query("insert into notes values (1001, 2, 'for two')");
    await Promise.all(lives.map((l) => l.sync()));
    lives.forEach((l, u) => assert.deepEqual(owners(l.data), [u]));
    assert.ok(lives[2]!.data.some((r) => r.id === 1001));
    assert.ok(!lives[1]!.data.some((r) => r.id === 1001));
    await Promise.all(lives.map((l) => l.close()));
  });

  // One hashed sub-select the plan holds in several places: each copy keeps a hash table of its own over one plan, so a query's turn on the executor another's just left has to make every copy again.
  describe("copies of one hashed sub-select in a plan: each query reads by its own", () => {
    type Copied = { role?: string; user: number; text: string; room: number };
    const as = (w: { role?: string; user: number }) => sql.as({ ...(w.role ? { role: w.role } : {}), settings: { "app.user": String(w.user) } });
    const identities = (role: string | undefined, text: string): Copied[] => [1, 2, 3].flatMap((user) => [0, 1].map((room) => ({ ...(role ? { role } : {}), user, text, room })));
    /** A write every query of a room answers, so that those of one statement run one after another. */
    const rooms = (table: string) => [0, 1, 0, 1, 0, 1].map((room) => `update ${table} set n = n + 1 where room = ${room}`);
    /** The plan of `text` has `least` hashed copies: a planner that stopped making them would leave a test here testing nothing. */
    const hashed = async (text: string, least: number, role?: string) => {
      const plan = (await as({ ...(role ? { role } : {}), user: 1 }).query<{ "QUERY PLAN": string }>(`explain (verbose, costs off) ${text.replace("$1", "0")}`, [])).map((r) => r["QUERY PLAN"]).join("\n");
      assert.ok((plan.match(/hashed SubPlan/g) ?? []).length >= least, `fewer than ${least} hashed copies in\n${plan}`);
    };
    /** Each query's result is its own fresh run's, at first and after each write, and holds no row `forbidden` to its user. */
    const each = async (watched: Copied[], writes: string[], forbidden?: (user: number, row: Record<string, unknown>) => boolean) => {
      const lives = await Promise.all(watched.map((w) => as(w).watch<Record<string, unknown>>(w.text, [w.room])));
      const compare = async (what: string) => {
        for (const [j, live] of lives.entries()) {
          const w = watched[j]!;
          await live.sync();
          if (forbidden) assert.deepEqual(live.data.filter((r) => forbidden(w.user, r)), [], `${what}: user ${w.user} reads rows its policy keeps from it`);
          assert.deepEqual(live.data, [...(await as(w).query(w.text, [w.room]))], `${what}: ${w.text} as ${w.user} in room ${w.room}`);
        }
      };
      await compare("first runs");
      for (const write of writes) {
        await sql.query(write);
        await compare(write);
      }
      await Promise.all(lives.map((l) => l.close()));
    };
    const teams: Record<number, number[]> = { 1: [1], 2: [2], 3: [1, 2] };
    const others = (user: number, row: Record<string, unknown>) => !teams[user]!.includes(row.team as number);
    const policy = "team in (select team from c_crew where uid = current_setting('app.user')::int)";
    const parted = async (using: string, rows = 8) => {
      await sql.query("create table c_parted (id int primary key, room int not null, team int not null, n int not null default 0) partition by range (id)");
      for (const p of [0, 1, 2]) await sql.query(`create table c_parted_${p} partition of c_parted for values from (${p * 1000}) to (${p * 1000 + 1000}) with (autovacuum_enabled = false)`);
      await sql.query("create index on c_parted (room)");
      await sql.query("alter table c_parted enable row level security");
      await sql.query(`create policy member on c_parted using (${using})`);
      await sql.query("grant select on c_parted to family_user");
      await sql.query(`insert into c_parted (id, room, team) select p * 1000 + g, g % 2, 1 + g % 2 from generate_series(0, 2) p, generate_series(1, ${rows}) g`);
      await sql.query("analyze c_parted");
    };

    before(async () => {
      await sql.query("create table c_crew (uid int, team int, primary key (uid, team)) with (autovacuum_enabled = false)");
      await sql.query("insert into c_crew values (1, 1), (2, 2), (3, 1), (3, 2)");
      await sql.query("grant select on c_crew to family_user");
      await sql.query("analyze c_crew");
    });
    after(() => sql.query("drop table c_crew"));

    test("a policy's `in (select …)` in each partition's scan, and the same sub-select written into the WHERE", async () => {
      await parted(policy);
      try {
        const under = "select id, team, n from c_parted where room = $1 order by id";
        // With a role the policy does not bind, and an OR that keeps the sub-select from becoming a join.
        const written = `select id, team, n from c_parted where room = $1 and (${policy} or id < 0) order by id`;
        await hashed(under, 2, "family_user");
        await hashed(written, 2);
        await each(
          [...identities("family_user", under), ...identities(undefined, written)],
          // The rooms' writes, then a partition with no row for one room, and then one.
          [...rooms("c_parted"), "delete from c_parted where id >= 2000 and room = 0", "insert into c_parted (id, room, team) values (2500, 0, 2)"],
          others,
        );
      } finally {
        await sql.query("drop table c_parted");
      }
    });

    test("a policy's `in (select …)` in the scan of each child of an inheritance parent", async () => {
      await sql.query("create table c_inh (id int, room int not null, team int not null, n int not null default 0) with (autovacuum_enabled = false)");
      for (const p of [0, 1, 2]) await sql.query(`create table c_inh_${p} () inherits (c_inh) with (autovacuum_enabled = false)`);
      for (const p of [0, 1, 2]) await sql.query(`insert into c_inh_${p} (id, room, team) select ${p * 1000} + g, g % 2, 1 + g % 2 from generate_series(1, 8) g`);
      await sql.query("alter table c_inh enable row level security");
      await sql.query(`create policy member on c_inh using (${policy})`);
      await sql.query("grant select on c_inh to family_user");
      await sql.query("analyze c_inh");
      try {
        const text = "select id, team, n from c_inh where room = $1 order by id";
        await hashed(text, 2, "family_user");
        await each(identities("family_user", text), rooms("c_inh"), others);
      } finally {
        await sql.query("drop table c_inh cascade");
      }
    });

    test("a policy's `not in (select …)` in each partition's scan", async () => {
      await parted("team not in (select team from c_crew where uid = current_setting('app.user')::int and team > 1)");
      try {
        const text = "select id, team, n from c_parted where room = $1 order by id";
        await hashed(text, 2, "family_user");
        await each(identities("family_user", text), rooms("c_parted"), (user, row) => row.team === 2 && teams[user]!.includes(2));
      } finally {
        await sql.query("drop table c_parted");
      }
    });

    test("a policy's `exists (select …)`, which Postgres hashes in each partition's scan where it expects to ask it often", async () => {
      // Rows and members enough for the hashed form of the EXISTS to be the cheaper one.
      await parted("exists (select 1 from c_crew where c_crew.team = c_parted.team and c_crew.uid = current_setting('app.user')::int)", 400);
      await sql.query("insert into c_crew select g, 3 + g % 5 from generate_series(10, 2000) g");
      await sql.query("analyze c_crew");
      try {
        await each(identities("family_user", "select id, team, n from c_parted where room = $1 order by id"), rooms("c_parted"), others);
      } finally {
        await sql.query("drop table c_parted");
        await sql.query("delete from c_crew where uid >= 10");
        await sql.query("analyze c_crew");
      }
    });

    test("a sub-select an equality carries into the scans of both tables of a join, and into two conditions of one scan", async () => {
      await sql.query("create table c_a (id int primary key, room int, flag int, flag2 int, n int default 0) with (autovacuum_enabled = false)");
      await sql.query("create table c_b (id int primary key, flag int) with (autovacuum_enabled = false)");
      await sql.query("insert into c_a select g, g % 2, (g / 2) % 2, (g / 2) % 2 from generate_series(1, 40) g");
      await sql.query("insert into c_b select g, (g / 2) % 2 from generate_series(1, 40) g");
      await sql.query("analyze c_a");
      await sql.query("analyze c_b");
      try {
        const member = "(1 = any(select team from c_crew where uid = current_setting('app.user')::int))::int";
        const joined = `select a.id, a.flag, a.n from c_a a join c_b b on b.id = a.id where a.room = $1 and a.flag = b.flag and b.flag = ${member} order by a.id`;
        const alone = `select id, flag, n from c_a where room = $1 and flag = flag2 and flag2 = ${member} order by id`;
        await each([...identities(undefined, joined), ...identities(undefined, alone)], rooms("c_a"));
      } finally {
        await sql.query("drop table c_a, c_b");
      }
    });

    test("on the delta path: a key's rows, a batch of keys across partitions, and a change of teams", async () => {
      await admin.query("alter database kyber_test_family set kyber.delta_path = on");
      await admin.query("alter database kyber_test_family set plan_cache_mode = force_generic_plan");
      await restart();
      try {
        await parted(policy);
        const text = "select id, team, n from c_parted where room = $1 order by id";
        const before = (await server()) as unknown as { deltas: number };
        await each(
          identities("family_user", text),
          [
            // Runs that seed the path, then one key, keys of several partitions one at a time and as a batch, a user who joins a team and leaves it, and rows that change teams.
            ...[0, 1, 2].map(() => "update c_parted set n = n where room in (0, 1)"),
            "update c_parted set n = n + 1 where id = 1002",
            "update c_parted set n = n + 1 where id in (2, 2004)",
            "update c_parted set n = n + 1 where id in (2, 1004, 2006)",
            "update c_parted set n = n + 1 where room = 0",
            "update c_parted set n = n + 1 where room = 1",
            "update c_parted set n = n + 1 where id in (1, 3, 1001, 1003, 2001, 2003)",
            "insert into c_crew values (1, 2)",
            "update c_parted set n = n + 1 where room = 0",
            "delete from c_crew where uid = 1 and team = 2",
            "update c_parted set n = n + 1 where room = 0",
            "update c_parted set team = 3 - team where id in (2, 1002, 2002, 4)",
            "update c_parted set n = n + 1 where room = 0",
          ],
        );
        assert.ok(((await server()) as unknown as { deltas: number }).deltas > before.deltas, "no change was answered on the delta path");
      } finally {
        await sql.query("drop table if exists c_parted");
        await admin.query("alter database kyber_test_family set kyber.delta_path = off");
        await admin.query("alter database kyber_test_family reset plan_cache_mode");
        await restart();
      }
    });
  });

  test("a setting Postgres itself reads keeps a plan per value: it can change what the statement parses to", async (t) => {
    const at = (zone: string) => sql.as({ settings: { TimeZone: zone } }).watch<{ t: string }>("select '2020-01-01 00:00'::timestamptz::text as t from notes limit 1", []);
    const counts = await settling(t);
    const before = (await counts()).plans;
    const lives = await Promise.all([at("UTC"), at("Asia/Tokyo")]);
    assert.equal((await counts()).plans - before, 2);
    assert.notDeepEqual(lives[0]!.data, lives[1]!.data);
    await Promise.all(lives.map((l) => l.close()));
  });

  // Each of these says it is IMMUTABLE and reads the setting, so the planner calls it once and folds what it returned into the plan.
  for (const [what, setup, text] of [
    ["called by the statement", "create function lying_user() returns int immutable language sql as $$ select current_setting('app.user')::int $$", "select id, owner, body from notes where owner = lying_user() order by id"],
    ["called through an inlined SQL function", "create function lying_inner() returns int immutable language plpgsql as $$ begin return current_setting('app.user')::int; end $$;;create function honest_outer() returns int stable language sql as $$ select lying_inner() $$", "select id, owner, body from notes where owner = honest_outer() order by id"],
  ] as const) {
    test(`a mislabelled IMMUTABLE function ${what} keeps a plan per identity, so no identity sees another's rows`, async (t) => {
      await sql.query("alter table notes disable row level security");
      for (const statement of setup.split(";;")) await sql.query(statement);
      const counts = await settling(t);
      try {
        const before = (await counts()).plans;
        const lives = [];
        // One at a time, more than the plan cache's five custom plans, so that a shared plan would have gone generic.
        for (const u of [0, 1, 2, 3, 4, 0, 1, 2]) lives.push(await watchAs(u, text));
        for (let i = 0; i < 8; i++) {
          await sql.query("update notes set body = body || '.' where id in (1, 2, 3, 4, 5)");
          await Promise.all(lives.map((l) => l.sync()));
        }
        lives.forEach((l, i) => assert.deepEqual(owners(l.data), [[0, 1, 2, 3, 4, 0, 1, 2][i]]));
        assert.equal((await counts()).plans - before, 5, "a plan per identity");
        await Promise.all(lives.map((l) => l.close()));
      } finally {
        await sql.query("alter table notes enable row level security");
      }
    });
  }

  test("a function redefined to fold a setting moves its identities off the plan they shared", async (t) => {
    await sql.query("create function now_honest() returns int stable language plpgsql as $$ begin return current_setting('app.user')::int; end $$");
    const text = "select id, owner, body from notes where owner = now_honest() order by id";
    await sql.query("alter table notes disable row level security");
    try {
      const counts = await settling(t);
      const before = (await counts()).plans;
      const lives = await Promise.all([0, 1, 2].map((u) => watchAs(u, text)));
      assert.equal((await counts()).plans - before, 1);
      await sql.query("create or replace function now_honest() returns int immutable language plpgsql as $$ begin return current_setting('app.user')::int; end $$");
      for (let i = 0; i < 8; i++) {
        await sql.query("update notes set body = body || '.' where id in (1, 2, 3, 4, 5)");
        await Promise.all(lives.map((l) => l.sync()));
      }
      lives.forEach((l, u) => assert.deepEqual(owners(l.data), [u]));
      assert.equal((await counts()).plans - before, 3);
      await Promise.all(lives.map((l) => l.close()));
    } finally {
      await sql.query("alter table notes enable row level security");
    }
  });
  test("a query that has not run takes the plan of its statement, and is refused what a parse of its own would refuse", async (t) => {
    await sql.query("create table stamped (id int primary key, at timestamptz not null, tag int not null) with (autovacuum_enabled = false)");
    await sql.query("insert into stamped select g, '2020-01-01'::timestamptz + g * interval '1 day', g % 3 from generate_series(1, 30) g");
    await sql.query("analyze stamped");
    const text = "select id from stamped where at < $1 and tag = $2 order by id";
    const params: [string, number | string][] = [["2020-01-10", 1], ["2020-01-20", 2], ["2020-01-05", 0], ["2020-01-25", 1], ["2020-01-15", 2], ["2020-01-30", 0], ["2020-01-12", 1]];
    const counts = await settling(t);
    const before = (await counts()).plans;
    // One at a time, more than the plan cache's five custom plans, so that the later ones run on its generic plan.
    const lives = [];
    for (const p of params) lives.push(await sql.watch<{ id: number }>(text, p, { key: (r) => r.id }));
    assert.equal((await counts()).plans - before, 1, "one plan for every query");
    for (const [i, live] of lives.entries()) await sameAsRun(live.data, sql, text, params[i]!);
    // A word Postgres reads as the time each time it binds it, which the plan would take, and a count of parameters the statement does not take.
    await assert.rejects(sql.watch(text, ["now", 1]), (e) => e instanceof LiveError && /parameter \$1 is 'now'/.test(e.message));
    await assert.rejects(sql.watch(text, ["2020-01-10"]), (e) => e instanceof LiveError && /takes 2 parameters, and 1 were given/.test(e.message));
    // Retyped, the column is read as text by a query that arrives after it, as a parse infers it now.
    await sql.query("alter table stamped alter column tag type text using 'tag ' || tag");
    const retyped = await sql.watch<{ id: number }>(text, ["2020-02-01", "tag 1"], { key: (r) => r.id });
    assert.ok(retyped.data.length > 0);
    await sameAsRun(retyped.data, sql, text, ["2020-02-01", "tag 1"]);
    // A word of the time in a text parameter is only text: it goes live, from a parse of its own.
    const word = await sql.watch<{ id: number }>(text, ["2020-02-01", "today"], { key: (r) => r.id });
    assert.deepEqual(word.data, []);
    await word.close();
    await sql.query("update stamped set tag = 'tag 1' where id = 2");
    await Promise.all([...lives, retyped].map((l) => l.sync()));
    await sameAsRun(retyped.data, sql, text, ["2020-02-01", "tag 1"]);
    for (const [i, live] of lives.entries()) await sameAsRun(live.data, sql, text, [params[i]![0], String(params[i]![1])]);
    await Promise.all([...lives, retyped].map((l) => l.close()));
  });

  test("a rerun whose read set differs only by a key of the same length is registered again", async () => {
    await sql.query("create table swapped (id int primary key, owner int not null) with (autovacuum_enabled = false)");
    await sql.query("create index on swapped (owner)");
    await sql.query("insert into swapped select g, 1000 + g from generate_series(1, 500) g");
    await sql.query("insert into swapped values (1001, 1), (1002, 2)");
    await sql.query("analyze swapped");
    const live = await sql.watch<{ id: number }>("select id from swapped where owner = $1 order by id", [1], { key: (r) => r.id });
    assert.deepEqual(live.data, [{ id: 1001 }]);
    // The query's one row is another now: its read set has the other key, of the same length.
    await sql.query("update swapped set owner = case id when 1001 then 2 else 1 end where id in (1001, 1002)");
    await live.sync();
    assert.deepEqual(live.data, [{ id: 1002 }]);
    // Only that key can say this row left: its new values are in no range the query read.
    await sql.query("update swapped set owner = 3 where id = 1002");
    await live.sync();
    assert.deepEqual(live.data, []);
    await live.close();
  });

  // A family's plan is the plan cache's generic one, which it reaches after five custom plans and a generic one.
  const warm = async (lives: { sync(): Promise<void> }[], write: string) => {
    for (let i = 0; i < 8; i++) {
      await sql.query(write);
      await Promise.all(lives.map((l) => l.sync()));
    }
  };
  /** Runs one write, and how many families ran and how many queries they and the rest ran for it. */
  const counted = async (lives: { sync(): Promise<void> }[], write: string) => {
    const before = await server();
    await sql.query(write);
    await Promise.all(lives.map((l) => l.sync()));
    const now = await server();
    return { families: now.families - before.families, queries: now.family_queries - before.family_queries, reruns: now.reruns - before.reruns };
  };
  // A build with assertions can take past 10 ms over any statement, and a query that does runs alone: right all the same, and not a family.
  let slowBuild = false;
  const ranAsFamily = (families: number) => {
    if (!slowBuild) assert.ok(families >= 1, "ran as a family");
  };
  /**
   * Runs `act` while no session can change pg_database. A change to a shared catalog's row reaches the worker of every database as an invalidation that can change any plan: autovacuum's to pg_database as it moves a database's oldest xid, in any database, and any session's ALTER DATABASE. The worker then runs each query alone and checks its plan again, and a probe gives way to a run. A share lock holds each such change back until `act` is done.
   */
  const noDatabaseChanges = <T>(act: () => Promise<T>) =>
    admin.transaction(async (tx) => {
      await tx.query("lock table pg_database in share mode");
      return act();
    });
  /**
   * Runs `act` with no change to pg_database (`noDatabaseChanges`), once `write` runs every query in a family: the worker takes in a change made before the lock as it runs `write`, each query alone, and plans them again. The plan cache can then give custom plans for a few runs, having set the generic plan's cost against those of custom plans made when the table was smaller: these tables grow with every write, autovacuum being off.
   */
  const settled = <T>(lives: { sync(): Promise<void> }[], write: string, act: () => Promise<T>) =>
    noDatabaseChanges(async () => {
      for (let writes = 1; ; writes++) {
        const before = await server();
        await sql.query(write);
        await Promise.all(lives.map((l) => l.sync()));
        if (slowBuild || (await server()).family_queries - before.family_queries === lives.length) break;
        assert.ok(writes < 10, `ran as a family: no write of ${writes} ran every query in one`);
      }
      return act();
    });
  /** Runs `write` as `settled` does, then `then`, then `write` once more as a family: how many families ran that write and how many queries they and the rest ran for it. */
  const asFamily = (lives: { sync(): Promise<void> }[], write: string, then?: string) =>
    settled(lives, write, async () => {
      if (then) await sql.query(then);
      const ran = await counted(lives, write);
      ranAsFamily(ran.families);
      return ran;
    });
  const fresh = async (text: string, params: unknown[]) => JSON.stringify(await sql.query(text, params as never));
  /** Closes a test's live queries when it ends, failed or not: one left open is counted in every later test's readings. */
  const closing = <L extends { close(): Promise<void> }[]>(t: TestContext, lives: L) => {
    t.after(() => Promise.all(lives.map((l) => l.close())));
    return lives;
  };

  describe("a family", () => {
    before(async () => {
      await sql.query("create table rows_f (id int primary key, owner int not null, rank int not null, body text not null) with (autovacuum_enabled = false)");
      await sql.query("create index on rows_f (owner)");
      await sql.query("insert into rows_f select g, g % 40, 1000 - g, 'row ' || g from generate_series(1, 400) g");
      await sql.query("analyze rows_f");
    });

    test("one write that reaches queries on one statement runs them as one family, each with its own rows, order and limit", async (t) => {
      const text = "select id, rank from rows_f where owner = $1 order by rank desc, id limit $2";
      const args = [[1, 3], [2, 1], [3, 5], [4, 2], [5, 4], [6, 50]];
      const lives = closing(t, await Promise.all(args.map((a) => sql.watch<{ id: number; rank: number }>(text, a as never, { key: (r) => r.id }))));
      const write = `update rows_f set body = body || '.', rank = rank + 1 where owner between 1 and 6`;
      await warm(lives, write);
      assert.equal((await asFamily(lives, write)).reruns, 6);
      for (let i = 0; i < args.length; i++) assert.equal(JSON.stringify(lives[i]!.data), await fresh(text, args[i]!), `query ${i}`);
      await Promise.all(lives.map((l) => l.close()));
    });

    test("each query's reads are its own: after a family, a write reruns only the query it reaches", async (t) => {
      const text = "select id, body from rows_f where owner = $1 order by id";
      const lives = closing(t, await Promise.all([11, 12, 13, 14].map((o) => sql.watch<{ id: number; body: string }>(text, [o], { key: (r) => r.id }))));
      const write = "update rows_f set body = body || '.' where owner between 11 and 14";
      await warm(lives, write);
      await asFamily(lives, write);
      // By the row a scan returned, and by the range it covered.
      for (const [i, owner] of [11, 12, 13, 14].entries()) {
        assert.equal((await counted(lives, `update rows_f set body = 'a' where id = (select min(id) from rows_f where owner = ${owner})`)).reruns, 1);
        assert.equal((await counted(lives, `insert into rows_f values (${100001 + i}, ${owner}, 0, 'new')`)).reruns, 1);
        assert.ok(lives[i]!.data.some((r) => r.id === 100001 + i));
      }
      await Promise.all(lives.map((l) => l.close()));
    });

    test("a change to a table none of them read leaves the family whole: its plan is still the one they were verified on", async (t) => {
      await sql.query("create table elsewhere (id int primary key) with (autovacuum_enabled = false)");
      const text = "select id, body from rows_f where owner = $1 order by id";
      const lives = closing(t, await Promise.all([24, 25, 26, 27].map((o) => sql.watch<{ id: number; body: string }>(text, [o], { key: (r) => r.id }))));
      const write = "update rows_f set body = body || '.' where owner between 24 and 27";
      await warm(lives, write);
      for (const fillfactor of [90, 80, 70]) {
        const { families, queries } = await asFamily(lives, write, `alter table elsewhere set (fillfactor = ${fillfactor})`);
        if (!slowBuild) assert.deepEqual({ families, queries }, { families: 1, queries: 4 }, `after fillfactor ${fillfactor}`);
      }
    });

    test("a bitmap scan that steps through an array's elements reads its table whole for every query of the family, not the first alone", async (t) => {
      // An index that cannot search an array itself (hash): the executor steps through the elements, and its scan key holds only the last. Only a bitmap scan can use it for = any.
      await sql.query("create table arr_f (id int primary key, t text) with (autovacuum_enabled = false)");
      await sql.query("create index on arr_f using hash (t)");
      await sql.query("insert into arr_f select g, 't' || (g % 20) from generate_series(1, 400) g");
      await sql.query("analyze arr_f");
      const text = "select id from arr_f where t = any(array[$1::text, $2::text]) order by id limit 12";
      const settings = { plan_cache_mode: "force_generic_plan", enable_seqscan: "off", enable_indexscan: "off" };
      const args = [["t1", "t2"], ["t3", "t4"], ["t5", "t6"], ["t7", "t8"]];
      const lives = closing(t, await Promise.all(args.map((a) => sql.as({ settings }).watch<{ id: number }>(text, a))));
      const write = "update arr_f set t = t where id in (1, 3, 5, 7)";
      await warm(lives, write);
      // A row of each query's own result leaves it, by its first element's value and by its second's: whichever query of the family read it.
      for (const [i, [x, y]] of args.entries()) {
        await sql.query(`update arr_f set t = 'gone' where id = (select min(id) from arr_f where t = '${x}')`);
        await sql.query(`delete from arr_f where id = (select min(id) from arr_f where t = '${y}')`);
        await lives[i]!.sync();
        await sameAsRun(lives[i]!.data, sql.as({ settings }), text, [x, y], `query ${i}`);
      }
      await asFamily(lives, "update arr_f set t = t where t in ('t1', 't3', 't5', 't7')");
      await Promise.all(lives.map((l) => l.close()));
    });

    test("a scan with the keys the last query's had records them for this query too", async (t) => {
      const text = "select id from rows_f where owner = $1 and id >= $2 order by id";
      // The index on owner bounds both, with one key: only a range the second query recorded can place a new row for it.
      const lives = closing(t, await Promise.all([1, 2].map((from) => sql.watch<{ id: number }>(text, [21, from], { key: (r) => r.id }))));
      await warm(lives, "update rows_f set body = body || '.' where owner = 21");
      await asFamily(lives, "update rows_f set body = body || '.' where owner = 21");
      await sql.query("insert into rows_f values (200001, 21, 0, 'for both')");
      await Promise.all(lives.map((l) => l.sync()));
      for (const l of lives) assert.ok(l.data.some((r) => r.id === 200001));
      await Promise.all(lives.map((l) => l.close()));
    });

    test("identities on one plan run as a family, each seeing what its policy lets it", async (t) => {
      const lives = closing(t, await Promise.all([0, 1, 2, 3, 4].map((u) => watchAs(u))));
      await warm(lives, "update notes set body = body || '.' where id <= 10");
      await asFamily(lives, "update notes set body = body || '.' where id <= 10");
      lives.forEach((l, u) => assert.deepEqual(owners(l.data), [u]));
      await Promise.all(lives.map((l) => l.close()));
    });

    // The shape of Supabase's auth.uid(): a STABLE SQL function over a setting, called in a policy directly or through a subquery.
    for (const [how, policy] of [["directly", "owner::text = claim_sub()"], ["through a subquery", "owner::text = (select claim_sub())"]] as const) {
      test(`a policy that calls an inlined SQL function ${how} runs as a family on one plan, each identity seeing its own rows`, async (t) => {
        await sql.query("create or replace function claim_sub() returns text stable language sql as $$ select nullif(current_setting('request.jwt.claims', true), '')::jsonb ->> 'sub' $$");
        await sql.query("create table claimed (id int primary key, owner int not null) with (autovacuum_enabled = false)");
        await sql.query("insert into claimed select g, g % 4 from generate_series(1, 40) g");
        await sql.query("grant select on claimed to family_user");
        await sql.query("alter table claimed enable row level security");
        await sql.query(`create policy mine on claimed using (${policy})`);
        await sql.query("analyze claimed");
        try {
          // The test before this one closed four queries on a plan of their own just now.
          const counts = await settling(t);
          const plans = (await counts()).plans;
          const lives = closing(t, await Promise.all([0, 1, 2, 3].map((u) => sql.as({ role: "family_user", settings: { "request.jwt.claims": JSON.stringify({ sub: String(u) }) } }).watch<{ id: number; owner: number }>("select id, owner from claimed order by id", [], { key: (r) => r.id }))));
          assert.equal((await counts()).plans - plans, 1);
          const write = "update claimed set id = id where owner in (0, 1, 2, 3)";
          await warm(lives, write);
          await asFamily(lives, write);
          lives.forEach((l, u) => assert.deepEqual([...new Set(l.data.map((r) => r.owner))], [u]));
          await Promise.all(lives.map((l) => l.close()));
        } finally {
          await sql.query("drop table claimed");
        }
      });
    }

    // A shape that fell back would still be right, so each is held to having run as a family too.
    for (const [name, text, each, write] of [
      ["an order and a limit", "select id from rows_f where owner = $1 order by rank desc limit 3", [[35], [36], [37]], "owner in (35, 36, 37)"],
      ["an aggregate", "select owner, count(*)::int4 as n, max(rank) as m from rows_f where owner = $1 group by owner", [[35], [36], [37]], "owner in (35, 36, 37)"],
      ["a window function", "select id, row_number() over (order by rank)::int4 as r from rows_f where owner = $1 order by id", [[35], [36], [37]], "owner in (35, 36, 37)"],
      ["an InitPlan that reads no parameter", "select id, (select count(*)::int4 from rows_f where owner = 38) as c from rows_f where owner = $1 order by id", [[35], [36], [37]], "owner in (35, 36, 37, 38)"],
      ["an InitPlan that reads the parameter", "select id from rows_f where owner = (select $1::int) order by id", [[35], [36], [37]], "owner in (35, 36, 37)"],
      ["a correlated subquery", "select r.id, (select count(*)::int4 from rows_f s where s.owner = r.owner and s.id <= r.id) as c from rows_f r where r.owner = $1 order by r.id", [[35], [36], [37]], "owner in (35, 36, 37)"],
      ["a hashed subquery", "select id from rows_f where owner = $1 and id not in (select id from rows_f where rank < $2) order by id", [[35, 700], [36, 800], [37, 900]], "owner in (35, 36, 37)"],
      ["a self join", "select a.id, b.id as other from rows_f a join rows_f b on b.owner = a.owner and b.id > a.id where a.owner = $1 order by 1, 2 limit 20", [[35], [36], [37]], "owner in (35, 36, 37)"],
      ["a union", "select id from rows_f where owner = $1 union select id from rows_f where owner = $2 order by 1", [[35, 36], [36, 37], [37, 38]], "owner in (35, 36, 37, 38)"],
      ["DISTINCT ON", "select distinct on (owner) owner, id from rows_f where id > $1 and owner < 3 order by owner, id desc", [[10], [20], [30]], "owner < 3"],
    ] as [string, string, unknown[][], string][]) {
      test(`${name}: each query's result is its own fresh run's`, async (t) => {
        const lives = closing(t, await Promise.all(each.map((params) => sql.watch<Record<string, unknown>>(text, params as never))));
        const statement = `update rows_f set body = body || '.', rank = rank + 1 where ${write}`;
        await warm(lives, statement);
        await asFamily(lives, statement);
        for (let i = 0; i < each.length; i++) assert.equal(JSON.stringify(lives[i]!.data), await fresh(text, each[i]!), `with ${JSON.stringify(each[i])}`);
        await Promise.all(lives.map((l) => l.close()));
      });
    }

    // These the plan cache would give custom plans, so the database is told to take the generic one, on a worker that starts with that setting.
    describe("on a generic plan the plan cache would not choose", () => {
      before(async () => {
        await admin.query("alter database kyber_test_family set plan_cache_mode = force_generic_plan");
        await restart();
      });
      after(async () => {
        await admin.query("alter database kyber_test_family reset plan_cache_mode");
        await restart();
      });
      for (const [name, text, each, write] of [
        ["a hash join", "select a.id, b.rank from rows_f a join (select distinct owner, rank from rows_f) b on b.owner = a.owner and b.rank = a.rank where a.id < $1 order by 1 limit 10", [[100], [200], [300]], "id < 300"],
        ["a merge of sorted scans", "select id from rows_f where owner in ($1, $2) order by id limit 40", [[35, 36], [36, 37], [37, 38]], "owner in (35, 36, 37, 38)"],
        ["an array parameter", "select id from rows_f where owner = any($1::int[]) order by id", [["{35,36}"], ["{36,37}"], ["{37,38}"]], "owner in (35, 36, 37, 38)"],
      ] as [string, string, unknown[][], string][]) {
        test(`${name}: each query's result is its own fresh run's`, async (t) => {
          const lives = closing(t, await Promise.all(each.map((params) => sql.watch<Record<string, unknown>>(text, params as never))));
          const statement = `update rows_f set body = body || '.', rank = rank + 1 where ${write}`;
          await asFamily(lives, statement);
          for (let i = 0; i < each.length; i++) assert.equal(JSON.stringify(lives[i]!.data), await fresh(text, each[i]!), `with ${JSON.stringify(each[i])}`);
          await Promise.all(lives.map((l) => l.close()));
        });
      }

      // The executor runs a function in FROM again only for a change of the plan's own parameters: it would return the last query's rows.
      test("a function in FROM runs per query, and each result is its own", async (t) => {
        const text = "select id, g from rows_f, generate_series(1, $1::int) g where owner = 35 order by id, g limit 30";
        const lives = closing(t, await Promise.all([1, 2, 3].map((n) => sql.watch<Record<string, unknown>>(text, [n]))));
        const statement = "update rows_f set body = body || '.' where owner = 35";
        await sql.query(statement);
        await Promise.all(lives.map((l) => l.sync()));
        assert.equal((await counted(lives, statement)).families, 0);
        for (const [i, n] of [1, 2, 3].entries()) assert.equal(JSON.stringify(lives[i]!.data), await fresh(text, [n]));
        await Promise.all(lives.map((l) => l.close()));
      });
    });

    test("a WITH query's plan runs per query, and each result is its own", async (t) => {
      const text = "with x as materialized (select id, rank from rows_f where owner = $1) select id, rank from x order by id";
      const lives = closing(t, await Promise.all([35, 36].map((o) => sql.watch<Record<string, unknown>>(text, [o]))));
      const statement = "update rows_f set rank = rank + 1 where owner in (35, 36)";
      await warm(lives, statement);
      assert.equal((await counted(lives, statement)).families, 0);
      for (const [i, o] of [35, 36].entries()) assert.equal(JSON.stringify(lives[i]!.data), await fresh(text, [o]));
      await Promise.all(lives.map((l) => l.close()));
    });

    test("a query that fails fails alone, with its reason, and the others go on", async (t) => {
      await sql.query("create table ratio (id int primary key, owner int not null, n int not null) with (autovacuum_enabled = false)");
      await sql.query("create index on ratio (owner)");
      await sql.query("insert into ratio select g, g % 6, 1 from generate_series(1, 600) g");
      await sql.query("analyze ratio");
      const text = "select id, 100 / n as r from ratio where owner = $1 order by id";
      const owner = (o: number) => sql.watch<{ id: number; r: number }>(text, [o], { key: (r) => r.id });
      // A family runs its queries in the order they were subscribed in, and the others run alone after the one that fails: so owner 3's comes last, after a family of the rest.
      const lives = closing(t, [await owner(1), await owner(2), await owner(4), await owner(3)]);
      // One row of each owner's, so that the table stays the size the plan cache costed its plans at.
      const write = "update ratio set id = id where id between 1 and 4";
      await warm(lives, write);
      await settled(lives, write, async () => {
        const before = await server();
        await sql.query("update ratio set n = case when owner = 3 then 0 else 2 end where owner between 1 and 4");
        await assert.rejects(lives[3]!.sync(), (e) => e instanceof LiveError && /division by zero/.test(e.message));
        for (const i of [0, 1, 2]) await lives[i]!.sync();
        const now = await server();
        ranAsFamily(now.family_queries - before.family_queries);
        assert.equal(now.queries, before.queries - 1);
      });
      for (const i of [0, 1, 2]) assert.ok(lives[i]!.data.every((r) => r.r === 50));
      await Promise.all([0, 1, 2].map((i) => lives[i]!.close()));
    });

    test("kyber.max_result_rows holds per query: the one past it ends, saying so", async () => {
      const capped = new Postgres(db, { max: 2, connection: { "kyber.max_result_rows": "60" } as never });
      try {
        await sql.query("create table limited (id int primary key, owner int not null) with (autovacuum_enabled = false)");
        await sql.query("create index on limited (owner)");
        await sql.query("insert into limited select g, g % 4 from generate_series(1, 200) g");
        await sql.query("analyze limited");
        const text = "select id from limited where owner = $1 order by id";
        const lives = await Promise.all([1, 2, 3].map((o) => capped.watch<{ id: number }>(text, [o], { key: (r) => r.id })));
        await warm(lives, "update limited set owner = owner where owner in (1, 2, 3)");
        // One commit that reaches all three, so that they run as one family.
        await sql.query("with touched as (update limited set owner = owner where owner in (1, 3)) insert into limited select g, 2 from generate_series(1001, 1020) g");
        await assert.rejects(lives[1]!.sync(), (e) => e instanceof LiveError && /max_result_rows/.test(e.message));
        await lives[0]!.sync();
        await lives[2]!.sync();
        assert.equal(lives[0]!.data.length, 50);
        await Promise.all([lives[0]!.close(), lives[2]!.close()]);
      } finally {
        await capped.end();
      }
    });

    test("a function that could change the session keeps every query's run to itself: no identity sees what another's left", async (t) => {
      // STABLE, so it passes for harmless, and PL/pgSQL may still call set_config, in an expression no plan of the executor's runs: only a rollback undoes it.
      await sql.query(`create function leaves_a_mark() returns text stable language plpgsql as $$
        declare seen text := current_setting('app.seen', true); ignored text;
        begin ignored := set_config('app.seen', current_setting('app.user'), false); return seen; end $$`);
      const text = "select id, owner, leaves_a_mark() as seen from notes order by id";
      const lives = closing(t, await Promise.all([0, 1, 2].map((u) => sql.as({ role: "family_user", settings: { "app.user": String(u) } }).watch<Note & { seen: string | null }>(text, [], { key: (r) => r.id }))));
      const write = "update notes set body = body || '.' where id <= 15";
      await warm(lives, write);
      const { families } = await counted(lives, write);
      assert.equal(families, 0);
      for (let u = 0; u < 3; u++) {
        // Within one run the mark is its own query's, and nothing crosses into another's. A setting rolled back reads as empty.
        assert.ok(lives[u]!.data.every((r) => !r.seen || r.seen === String(u)), JSON.stringify(lives[u]!.data));
      }
      await Promise.all(lives.map((l) => l.close()));
    });

    test("a domain's check keeps a statement out of families: it can call anything", async (t) => {
      await sql.query("create domain positive_int as int check (value > 0)");
      // Its parameter is read through the domain, or a value in the plan is cast to it.
      for (const text of ["select id from rows_f where owner = $1::positive_int order by id", "select id::positive_int as id from rows_f where owner = $1 order by 1"]) {
        const lives = closing(t, await Promise.all([31, 32].map((o) => sql.watch<{ id: number }>(text, [o], { key: (r) => r.id }))));
        const write = "update rows_f set body = body || '.' where owner in (31, 32)";
        await warm(lives, write);
        assert.equal((await counted(lives, write)).families, 0, text);
        await Promise.all(lives.map((l) => l.close()));
      }
    });

    // Code of the database's own that Postgres's own functions run for a value's type, with no node of the plan to name it.
    describe("code a type runs for its values keeps every query's run to itself", () => {
      type Typed = { id: number; owner: number; seen: string | null };
      // Each leaves the identity it ran as in app.seen, as leaves_a_mark does above, in an expression no plan of the executor's runs: only a rollback undoes it.
      const marks = "ignored := set_config('app.seen', coalesce(current_setting('app.user', true), ''), false);";
      const watchTyped = (t: TestContext, text: string, users = [0, 1, 2]) =>
        Promise.all(users.map((u) => sql.as({ role: "family_user", settings: { "app.user": String(u) } }).watch<Typed>(text, [], { key: (r) => r.id }))).then((lives) => closing(t, lives));
      const write = (table: string) => `update ${table} set n = n + 1 where id <= 12`;
      /** No family ran `write`, and no query's rows show the mark another identity's turn left. */
      const alone = async (lives: { sync(): Promise<void>; data: readonly Typed[] }[], table: string, what: string) => {
        assert.equal((await counted(lives, write(table))).families, 0, what);
        lives.forEach((l, u) => assert.ok(l.data.length > 0 && l.data.every((r) => !r.seen || r.seen === String(u)), `${what}: ${JSON.stringify(l.data)}`));
      };
      const marked = async (table: string, columns: string) => {
        await sql.query(`create table ${table} (id int primary key, owner int not null, n int not null default 0, ${columns}) with (autovacuum_enabled = false)`);
        await sql.query(`create index on ${table} (owner)`);
        await sql.query(`insert into ${table} (id, owner) select g, g % 3 from generate_series(1, 30) g`);
        await sql.query(`grant select on ${table} to family_user`);
        await sql.query(`alter table ${table} enable row level security`);
        await sql.query(`create policy mine on ${table} using (owner = current_setting('app.user')::int)`);
        await sql.query(`analyze ${table}`);
      };

      before(async () => {
        // STABLE, so it passes for harmless, and PL/pgSQL may still call set_config.
        await sql.query(`create function f_marks(text) returns boolean stable language plpgsql as $$ declare ignored text; begin ${marks} return true; end $$`);
        await sql.query("create domain f_marked as text check (f_marks(value))");
        await sql.query("create type f_comp as (v f_marked, n int)");
        await sql.query("create type f_pair as (a int, b int)");
        await sql.query("create type f_kind as enum ('a', 'b')");
        await sql.query("create type f_cast as enum ('a', 'b')");
        await sql.query(`create function f_cast_json(f_cast) returns json stable language plpgsql as $$
          declare seen text := current_setting('app.seen', true); ignored text;
          begin ${marks} return to_json(coalesce(seen, '')); end $$`);
        await sql.query("create cast (f_cast as json) with function f_cast_json(f_cast)");
        await sql.query(`create function f_span_diff(int4, int4) returns float8 immutable language plpgsql as $$ declare ignored text; begin ${marks} return ($1 - $2)::float8; end $$`);
        await sql.query("create type f_span as range (subtype = int4, subtype_diff = f_span_diff)");
        // Types that run none of the database's code, and a domain only read.
        await marked("typed", `kind f_kind not null default 'a', pair f_pair not null default '(1,2)', label f_marked, data jsonb not null default '{"v": "x", "n": 1}', doc text not null default '<r><c>(x,1)</c></r>'`);
        await marked("coded", "cast_kind f_cast not null default 'a', span f_span not null default '[1,5)'");
        await sql.query("update coded set span = f_span(id, id + 5)");
        await sql.query("analyze coded");
      });
      after(async () => {
        await sql.query("drop table typed, coded");
        await sql.query("drop type f_comp, f_pair, f_kind, f_cast, f_span cascade");
        await sql.query("drop domain f_marked");
        await sql.query("drop function f_marks(text), f_span_diff(int4, int4)");
      });

      test("a composite that holds a domain, filled by jsonb_populate_record: the check is run with no node to name it", async (t) => {
        // The mark is read before the row's own check sets it.
        const lives = await watchTyped(t, "select id, owner, current_setting('app.seen', true) as seen, (jsonb_populate_record(null::f_comp, data)).n as n from typed order by id");
        await warm(lives, write("typed"));
        await alone(lives, "typed", "jsonb_populate_record");
        await Promise.all(lives.map((l) => l.close()));
      });

      test("a composite column of XMLTABLE, read by the composite's input", async (t) => {
        // The subquery reads the mark for a row before XMLTABLE fills that row's composite.
        const lives = await watchTyped(
          t,
          "select t.id, t.owner, t.seen, (x.c).n as n from (select id, owner, doc, current_setting('app.seen', true) as seen from typed offset 0) t, xmltable('/r' passing (t.doc::xml) columns c f_comp path 'c') x order by t.id",
        );
        await warm(lives, write("typed"));
        await alone(lives, "typed", "xmltable");
        await Promise.all(lives.map((l) => l.close()));
      });

      test("a type's cast to json, which to_json looks up for itself", async (t) => {
        const lives = await watchTyped(t, "select id, owner, to_json(cast_kind) #>> '{}' as seen from coded order by id");
        await warm(lives, write("coded"));
        await alone(lives, "coded", "to_json");
        await Promise.all(lives.map((l) => l.close()));
      });

      test("a range's difference function, which the planner runs to estimate a condition on its column", async (t) => {
        const lives = await watchTyped(t, "select id, owner, current_setting('app.seen', true) as seen from coded where span && '[3,20)'::f_span order by id");
        await warm(lives, write("coded"));
        await alone(lives, "coded", "a range's difference function");
        await Promise.all(lives.map((l) => l.close()));
      });

      test("types that run none of the database's code share a run: an enum, a composite of Postgres's own types, a domain's column only read", async (t) => {
        const text = "select id, owner, kind, to_json(kind) as j, (pair).a as a, to_json(pair) as p, label from typed where label is null or label <> 'x' order by id";
        const lives = await watchTyped(t, text);
        await warm(lives, write("typed"));
        await asFamily(lives, write("typed"));
        lives.forEach((l, u) => assert.deepEqual([...new Set(l.data.map((r) => r.owner))], [u]));
        await Promise.all(lives.map((l) => l.close()));
        // A row filled from JSON, as the statements below that run alone fill one: its type holds no domain, so the family forms.
        const filled = await watchTyped(t, "select id, owner, current_setting('app.seen', true) as seen, (jsonb_populate_record(null::f_pair, data)).a as a from typed order by id");
        await warm(filled, write("typed"));
        await asFamily(filled, write("typed"));
        await Promise.all(filled.map((l) => l.close()));
        // A parameter's value is made by record_in, which runs int4in and nothing else.
        const keyed = "select id from rows_f where owner = ($1::f_pair).a order by id";
        const pairs = closing(t, await Promise.all([31, 32].map((o) => sql.watch<{ id: number }>(keyed, [`(${o},0)`], { key: (r) => r.id }))));
        const owners = "update rows_f set body = body || '.' where owner in (31, 32)";
        await warm(pairs, owners);
        await asFamily(pairs, owners);
        for (const [i, o] of [31, 32].entries()) assert.equal(JSON.stringify(pairs[i]!.data), await fresh(keyed, [`(${o},0)`]));
        await Promise.all(pairs.map((l) => l.close()));
      });

      test("a parameter of a composite that holds a domain is made in its query's turn alone", async (t) => {
        const keyed = "select id from rows_f where owner = ($1::f_comp).n order by id";
        const lives = closing(t, await Promise.all([31, 32].map((o) => sql.watch<{ id: number }>(keyed, [`(x,${o})`], { key: (r) => r.id }))));
        const owners = "update rows_f set body = body || '.' where owner in (31, 32)";
        await warm(lives, owners);
        assert.equal((await counted(lives, owners)).families, 0);
        await Promise.all(lives.map((l) => l.close()));
      });

      test("a cast to json made after its type's queries shared a run reaches them: they run again, each alone", async (t) => {
        const lives = await watchTyped(t, "select id, owner, to_json(kind) #>> '{}' as seen from typed order by id");
        await warm(lives, write("typed"));
        await asFamily(lives, write("typed"));
        lives.forEach((l) => assert.ok(l.data.every((r) => r.seen === "a")));
        await sql.query(`create function f_kind_json(f_kind) returns json stable language plpgsql as $$
          declare seen text := current_setting('app.seen', true); ignored text;
          begin ${marks} return to_json(coalesce(seen, '')); end $$`);
        await sql.query("create cast (f_kind as json) with function f_kind_json(f_kind)");
        try {
          // The cast alone, with no row written, changes what each returns.
          await Promise.all(lives.map((l) => l.sync()));
          lives.forEach((l, u) => assert.ok(l.data.every((r) => !r.seen || r.seen === String(u)), `after the cast: ${JSON.stringify(l.data)}`));
          await warm(lives, write("typed"));
          await alone(lives, "typed", "a cast made after");
          await Promise.all(lives.map((l) => l.close()));
        } finally {
          await sql.query("drop cast (f_kind as json)");
          await sql.query("drop function f_kind_json(f_kind)");
        }
      });

      test("a type given a send function its owner wrote, after its queries shared a run: no plan depends on a type's row, and no sweep follows", async (t) => {
        // A base type made of Postgres's own functions, as a superuser makes one.
        await sql.query("create type f_code");
        await sql.query("create function f_code_in(cstring) returns f_code immutable strict language internal as 'int4in'");
        await sql.query("create function f_code_out(f_code) returns cstring immutable strict language internal as 'int4out'");
        await sql.query("create type f_code (input = f_code_in, output = f_code_out, like = int4)");
        await sql.query(`create function f_code_send(f_code) returns bytea stable strict language plpgsql as $$ declare ignored text; begin ${marks} return int4send(0); end $$`);
        t.after(async () => {
          await sql.query("drop table if exists sent");
          await sql.query("drop type f_code cascade");
        });
        await marked("sent", "code f_code not null default '1'");
        // The column itself: from Postgres 19 the planner folds a test for NULL on a NOT NULL column away, and with it the statement's one value of the type.
        const lives = await watchTyped(t, "select id, owner, current_setting('app.seen', true) as seen, code from sent order by id");
        await warm(lives, write("sent"));
        await asFamily(lives, write("sent"));
        await sql.query("alter type f_code set (send = f_code_send)");
        // Each query runs alone once after any catalog message, which says nothing of the plan's answer: the writes that follow are grouped by it.
        await warm(lives, write("sent"));
        await alone(lives, "sent", "a send function");
        await Promise.all(lives.map((l) => l.close()));
      });

      test("a row filled from JSON makes a value of a type that only a column names", async (t) => {
        // A record built in place keeps its column's domain, and jsonb_populate_record_valid returns a boolean: no node's own type is the domain's.
        const texts = [`select id, owner, current_setting('app.seen', true) as seen, jsonb_populate_record(row(label), '{"f1": "y"}') is not null as ok from typed order by id`];
        const [{ version }] = (await sql.query<{ version: number }>("select current_setting('server_version_num')::int as version")) as [{ version: number }];
        if (version >= 170000) texts.push(`select id, owner, current_setting('app.seen', true) as seen, jsonb_populate_record_valid(typed, '{"label": "y"}') as ok from typed order by id`);
        for (const text of texts) {
          const lives = await watchTyped(t, text);
          await warm(lives, write("typed"));
          await alone(lives, "typed", text);
          await Promise.all(lives.map((l) => l.close()));
        }
      });

      test("a type's input called as a function, for a type its argument names", async (t) => {
        const lives = await watchTyped(t, "select id, owner, current_setting('app.seen', true) as seen, record_in('(y,1)', 'f_comp'::regtype, -1) is not null as ok from typed order by id");
        await warm(lives, write("typed"));
        await alone(lives, "typed", "record_in");
        await Promise.all(lives.map((l) => l.close()));
      });

      test("a domain is found however deep a type holds it", async (t) => {
        await sql.query("create type f_outer as (c f_comp, k int)");
        await sql.query("create type f_list as (vs f_marked[], k int)");
        await sql.query("create domain f_num as int check (f_marks(value::text))");
        await sql.query("create type f_nums as range (subtype = f_num, multirange_type_name = f_numm)");
        await sql.query("create type f_ranged as (r f_nums, k int)");
        await sql.query("create type f_multi as (m f_numm, k int)");
        await sql.query("create domain f_checked as f_pair check (f_marks(((value).a)::text))");
        t.after(async () => {
          await sql.query("drop domain f_checked");
          await sql.query("drop type f_outer, f_list, f_ranged, f_multi");
          await sql.query("drop type f_nums");
          await sql.query("drop domain f_num");
        });
        const filled = (type: string, json: string, field: string) => `select id, owner, current_setting('app.seen', true) as seen, (jsonb_populate_record(null::${type}, '${json}')).${field} as n from typed order by id`;
        const texts: [string, string][] = [
          ["a composite's composite", filled("f_outer", '{"c": {"v": "y", "n": 1}, "k": 1}', "k")],
          ["an array", filled("f_list", '{"vs": ["y"], "k": 1}', "k")],
          ["a range's subtype", filled("f_ranged", '{"r": "[1,3)", "k": 1}', "k")],
          ["a multirange", filled("f_multi", '{"m": "{[1,3)}", "k": 1}', "k")],
          ["a domain of a composite", filled("f_checked", '{"a": 1, "b": 2}', "a")],
          // The subquery reads the mark for a row before the function fills that row's columns.
          ["a FROM item's column list", "select t.id, t.owner, t.seen, x.n from (select id, owner, data, current_setting('app.seen', true) as seen from typed offset 0) t, jsonb_to_record(t.data) as x(v f_marked, n int) order by t.id"],
        ];
        for (const [what, text] of texts) {
          const lives = await watchTyped(t, text);
          await warm(lives, write("typed"));
          await alone(lives, "typed", what);
          await Promise.all(lives.map((l) => l.close()));
        }
      });

      test("a range's canonical function whose body its owner replaced", async (t) => {
        // Made from one of Postgres's own, as a superuser makes a discrete range's, and then given a body in a language any role can write.
        await sql.query("create type f_disc");
        await sql.query("create function f_disc_canon(f_disc) returns f_disc immutable strict language internal as 'int4range_canonical'");
        await sql.query("create type f_disc as range (subtype = int4, canonical = f_disc_canon)");
        t.after(async () => {
          await sql.query("drop table if exists ranged");
          await sql.query("drop type f_disc cascade");
        });
        await marked("ranged", "disc f_disc");
        await sql.query("update ranged set disc = f_disc(id, id + 5)");
        await sql.query("analyze ranged");
        await sql.query(`create or replace function f_disc_canon(f_disc) returns f_disc immutable strict language plpgsql as $$ declare ignored text; begin ${marks} return $1; end $$`);
        const lives = await watchTyped(t, "select id, owner, current_setting('app.seen', true) as seen, isempty(disc * disc) as e from ranged order by id");
        await warm(lives, write("ranged"));
        await alone(lives, "ranged", "a canonical function");
        await Promise.all(lives.map((l) => l.close()));
      });

      test("a literal the parser checked and the planner folded away gives each identity a plan of its own", async (t) => {
        const lives = await watchTyped(t, "select id, owner, current_setting('app.seen', true) as seen from typed where ('(y,1)'::f_comp).n = 1 order by id");
        await warm(lives, write("typed"));
        for (let round = 0; round < 3; round++) {
          // A message that names no table of the statement's: the worker empties its caches, and the plan cache parses the statement again in the turn of whichever query runs first.
          await sql.query("analyze rows_f");
          await alone(lives, "typed", "a folded literal");
        }
        await Promise.all(lives.map((l) => l.close()));
      });

      test("a sub-select hashed on a domain's column shares a run: its values are only handed on", async (t) => {
        await sql.query("create domain f_room as int check (value > 0)");
        await sql.query("create table f_members (usr int not null, room f_room not null, primary key (usr, room)) with (autovacuum_enabled = false)");
        await sql.query("insert into f_members select u, r from generate_series(0, 2) u, generate_series(1, 6) r where (u + r) % 2 = 0");
        await sql.query("create table f_posts (id int primary key, room f_room not null, n int not null default 0) with (autovacuum_enabled = false)");
        await sql.query("insert into f_posts (id, room) select g, g % 6 + 1 from generate_series(1, 60) g");
        await sql.query("grant select on f_members, f_posts to family_user");
        await sql.query("alter table f_posts enable row level security");
        await sql.query("create policy rooms on f_posts using (room in (select m.room from f_members m where m.usr = current_setting('app.user')::int))");
        await sql.query("analyze f_members");
        await sql.query("analyze f_posts");
        t.after(async () => {
          await sql.query("drop table f_posts, f_members");
          await sql.query("drop domain f_room");
        });
        const text = "select id, room, n from f_posts order by id";
        const lives = closing(t, await Promise.all([0, 1, 2].map((u) => sql.as({ role: "family_user", settings: { "app.user": String(u) } }).watch<{ id: number; room: number; n: number }>(text, [], { key: (r) => r.id }))));
        const posted = "update f_posts set n = n + 1 where id <= 12";
        await warm(lives, posted);
        await asFamily(lives, posted);
        lives.forEach((l, u) => assert.ok(l.data.length > 0 && l.data.every((r) => (u + r.room) % 2 === 0), JSON.stringify(l.data)));
        await Promise.all(lives.map((l) => l.close()));
      });
    });

    test("a plan whose partitions are pruned as the executor starts runs per query: they are pruned by its parameters", async (t) => {
      await sql.query("create table parted (id int, owner int not null, primary key (owner, id)) partition by list (owner)");
      for (const o of [1, 2, 3]) await sql.query(`create table parted_${o} partition of parted for values in (${o}) with (autovacuum_enabled = false)`);
      await sql.query("insert into parted select g, g % 3 + 1 from generate_series(1, 60) g");
      await sql.query("analyze parted");
      const text = "select id, owner from parted where owner = $1 order by id";
      // Tiny partitions, so that the plan cache prefers its generic plan, which prunes as the executor starts.
      const lives = closing(t, await Promise.all([1, 2, 3].map((o) => sql.watch<{ id: number; owner: number }>(text, [o], { key: (r) => r.id }))));
      const write = "update parted set id = id where owner in (1, 2, 3)";
      await warm(lives, write);
      await warm(lives, write);
      await sql.query("update parted set id = id + 1000 where id % 10 = 0");
      await Promise.all(lives.map((l) => l.sync()));
      for (const [i, o] of [1, 2, 3].entries()) assert.equal(JSON.stringify(lives[i]!.data), await fresh(text, [o]));
      assert.equal((await counted(lives, write)).families, 0);
      await Promise.all(lives.map((l) => l.close()));
    });

    test("a statement the plan cache gives custom plans runs per query, on the plan it would have had alone", async (t) => {
      const text = "select id from rows_f where owner = $1 order by id";
      const lives = closing(t, await Promise.all([33, 34].map((o) => sql.as({ settings: { plan_cache_mode: "force_custom_plan" } }).watch<{ id: number }>(text, [o], { key: (r) => r.id }))));
      const write = "update rows_f set body = body || '.' where owner in (33, 34)";
      await warm(lives, write);
      assert.equal((await counted(lives, write)).families, 0);
      await Promise.all(lives.map((l) => l.close()));
    });

    test("a family's time is capped: its queries go out in turns, and none runs past the rest's", async (t) => {
      await sql.query("create table flag (id int primary key, n int not null) with (autovacuum_enabled = false)");
      await sql.query("insert into flag values (1, 0)");
      // A few milliseconds each, so that 12 pass the 5 ms a family runs for. On a machine so loaded that each passes 10 ms, they are expensive and run alone, which holds too.
      const text = "select count(*)::int8 as c, max(f.n) as n from rows_f a, (select id from rows_f where id <= 30) b, flag f where a.owner <> 1000 + $1";
      const lives = closing(t, await Promise.all(Array.from({ length: 12 }, (_, i) => sql.watch<{ c: string; n: number }>(text, [i]))));
      await warm(lives, "update flag set n = n + 1");
      const { families, queries, reruns } = await counted(lives, "update flag set n = n + 1");
      assert.equal(reruns, 12);
      assert.ok(families === 0 || queries / families < 12, `${families} families ran ${queries} queries of a few milliseconds each`);
      await Promise.all(lives.map((l) => l.close()));
    });

    test("a query past its timeout ends alone, saying so, and the others in its family go on", async (t) => {
      await admin.query("alter database kyber_test_family set kyber.rerun_timeout = 300");
      await restart();
      try {
        await sql.query("create table slowness (id int primary key, owner int not null) with (autovacuum_enabled = false)");
        await sql.query("create index on slowness (owner)");
        await sql.query("insert into slowness select g, g % 500 + 10 from generate_series(11, 5000) g");
        await sql.query("insert into slowness values (1, 1), (2, 2), (3, 3)");
        await sql.query("analyze slowness");
        // Cheap until the write below gives owner 3 enough rows that this would read a billion, far longer than the test waits. It comes last, so that the timer it needs is the one armed for it: a family runs its queries in the order they were subscribed in, so each is subscribed before the next. Subscribed first, it would meet its limit before the others had run, and they would run as a family only if nothing invalidated their plan in those 300 ms, which autovacuum does when it comes by.
        const text = "select count(*)::int8 as n from slowness a, slowness b, slowness c where a.owner = $1 and b.owner = $1 and c.owner = $1";
        const lives = closing(t, [await sql.watch<{ n: string }>(text, [1]), await sql.watch<{ n: string }>(text, [2]), await sql.watch<{ n: string }>(text, [3])]);
        const write = "update slowness set owner = owner where id in (1, 2, 3)";
        await warm(lives, write);
        await settled(lives, write, async () => {
          const before = await server();
          await sql.query("with moved as (update slowness set owner = owner where id in (1, 2)) insert into slowness select g, 3 from generate_series(100001, 101000) g");
          await assert.rejects(lives[2]!.sync({ timeout: 20_000 }), (e) => e instanceof LiveError && /rerun_timeout/.test(e.message));
          await lives[0]!.sync();
          await lives[1]!.sync();
          const now = await server();
          ranAsFamily(now.families - before.families);
          assert.equal(now.queries, before.queries - 1);
        });
        await Promise.all([lives[0]!.close(), lives[1]!.close()]);
      } finally {
        await admin.query("alter database kyber_test_family reset kyber.rerun_timeout");
        await restart();
      }
    });

    test("a query canceled in a family ends with the cancel, without running again", async (t) => {
      await admin.query("alter database kyber_test_family set kyber.rerun_timeout = 0");
      await restart();
      try {
        await sql.query("create table canceled (id int primary key, owner int not null) with (autovacuum_enabled = false)");
        await sql.query("create index on canceled (owner)");
        await sql.query("insert into canceled select g, g % 500 + 10 from generate_series(11, 5000) g");
        await sql.query("insert into canceled values (1, 1), (2, 2), (3, 3)");
        await sql.query("analyze canceled");
        const text = "select count(*)::int8 as n from canceled a, canceled b, canceled c where a.owner = $1 and b.owner = $1 and c.owner = $1";
        const lives = closing(t, await Promise.all([1, 2, 3].map((o) => sql.watch<{ n: string }>(text, [o]))));
        await warm(lives, "update canceled set owner = owner where id in (1, 2, 3)");
        await sql.query("with moved as (update canceled set owner = owner where id in (1, 2)) insert into canceled select g, 3 from generate_series(100001, 101000) g");
        const worker = (await server() as unknown as { worker: number }).worker;
        await sleep(300);
        await sql.query("select pg_cancel_backend($1)", [worker]);
        await assert.rejects(lives[2]!.sync({ timeout: 15_000 }), (e) => e instanceof LiveError && /cancel/.test(e.message));
        await Promise.all([lives[0]!.close(), lives[1]!.close()]);
      } finally {
        await admin.query("alter database kyber_test_family reset kyber.rerun_timeout");
        await restart();
      }
    });

    test("a row the delta path took out of a read set, and a run read again, still reaches its query", async (t) => {
      await admin.query("alter database kyber_test_family set kyber.delta_path = on");
      await restart();
      let live: LiveQuery<{ id: number }[]> | undefined;
      try {
        await sql.query("create table comes_back (id int primary key, owner int not null) with (autovacuum_enabled = false)");
        await sql.query("create index on comes_back (owner)");
        await sql.query("insert into comes_back select g, g % 500 + 10 from generate_series(1001, 5000) g");
        await sql.query("insert into comes_back values (1, 1), (2, 1)");
        await sql.query("analyze comes_back");
        // The worker takes in the ANALYZE's message first: one that arrives during a run leaves that run unclassified.
        const [first] = closing(t, [await sql.watch("select id from comes_back where id = 1")]);
        await first.sync();
        await first.close();
        live = await sql.watch<{ id: number }>("select id from comes_back where owner = 1 order by id", [], { key: (r) => r.id });
        // A result is delivered before the worker publishes its counts. A run an invalidation met, an autovacuum's on a busy server, leaves its query off the path until its next run, which counts it in delta_revalidations.
        const paths = async () => (await server()) as unknown as { delta_queries: number; delta_revalidations: number };
        for (let tries = 0; ; tries++) {
          const before = await paths();
          for (const deadline = Date.now() + 5_000; (await paths()).delta_queries !== 1 && Date.now() < deadline; await sleep(50));
          if ((await paths()).delta_queries === 1) break;
          await sql.query("update comes_back set owner = owner where id = 1");
          await live.sync();
          assert.ok(tries < 5 && (await paths()).delta_revalidations > before.delta_revalidations, "on the delta path after its first run");
        }
        // Out, by the change alone, which takes its key from what the worker holds.
        await sql.query("update comes_back set owner = 2 where id = 2");
        await live.sync();
        assert.deepEqual(live.data, [{ id: 1 }]);
        // Back, in a commit of more changes than the path holds, which only a run answers: it reads the rows the first run read, so its read set says what that one's did.
        await sql.query("do $$ begin for i in 1..70 loop update comes_back set owner = 1 where id = 1; end loop; update comes_back set owner = 1 where id = 2; end $$");
        await live.sync();
        assert.deepEqual(live.data, [{ id: 1 }, { id: 2 }]);
        // Only its key can say this row left: its new values are in no range the query read.
        await sql.query("update comes_back set owner = 3 where id = 2");
        await live.sync();
        assert.deepEqual(live.data, [{ id: 1 }]);
      } finally {
        // Closed whatever happened: left open, it would subscribe again to the next test's worker.
        await live?.close();
        await admin.query("alter database kyber_test_family set kyber.delta_path = off");
        await restart();
      }
    });

    test("a query that runs in a family is seeded for the delta path, and takes the next change without a run", async (t) => {
      await admin.query("alter database kyber_test_family set kyber.delta_path = on");
      await admin.query("alter database kyber_test_family set plan_cache_mode = force_generic_plan");
      await restart();
      try {
        await sql.query("create table seeded (id int primary key, owner int not null, title text) with (autovacuum_enabled = false)");
        await sql.query("create index on seeded (owner)");
        await sql.query("insert into seeded select g, g % 40, 't' || g from generate_series(1, 2000) g");
        await sql.query("analyze seeded");
        const text = "select id, title from seeded where owner = $1 order by id";
        const lives = closing(t, await Promise.all([1, 2, 3].map((o) => sql.watch<{ id: number; title: string }>(text, [o], { key: (r) => r.id }))));
        await Promise.all(lives.map((l) => l.sync()));
        // A first run an invalidation met keeps no seed, and an autovacuum of any table in the database sends one: the query's next run seeds it, and counts the invalidation.
        for (let tries = 0, last = (await server()) as unknown as { delta_queries: number; delta_revalidations: number }; last.delta_queries !== 3; tries++) {
          await sql.query("update seeded set title = title where owner in (1, 2, 3)");
          await Promise.all(lives.map((l) => l.sync()));
          const now = (await server()) as unknown as { delta_queries: number; delta_revalidations: number };
          assert.ok(tries < 5 && now.delta_revalidations > last.delta_revalidations, `${last.delta_queries} of 3 queries seeded, with no invalidation to explain it`);
          last = now;
        }
        // A TRUNCATE only a run can answer, then a table refilled and an index made: they run, in families once the plan is current again.
        await sql.query("truncate seeded");
        await Promise.all(lives.map((l) => l.sync()));
        await sql.query("insert into seeded select g, g % 40, 't' || g from generate_series(1, 2000) g");
        await Promise.all(lives.map((l) => l.sync()));
        await sql.query("create index on seeded (title)");
        await sql.query("update seeded set title = title || '.' where owner in (1, 2, 3)");
        await Promise.all(lives.map((l) => l.sync()));
        await sql.query("update seeded set title = title || '.' where owner in (1, 2, 3)");
        await Promise.all(lives.map((l) => l.sync()));
        const ran = (await server()) as unknown as { deltas: number; families: number };
        const applied = ran.deltas;
        let revalidations = (ran as unknown as { delta_revalidations: number }).delta_revalidations;
        await noDatabaseChanges(async () => {
          for (let tries = 0; ; tries++) {
            await sql.query("update seeded set title = 'one change' where id = (select min(id) from seeded where owner = 2)");
            await Promise.all(lives.map((l) => l.sync()));
            const after = (await server()) as unknown as { deltas: number; delta_revalidations: number };
            if (after.deltas > applied) break;
            // Only an invalidation arriving late may have made this one a run.
            assert.ok(tries < 5 && after.delta_revalidations > revalidations, "the change was applied, with no run");
            revalidations = after.delta_revalidations;
          }
        });
        assert.ok(lives[1]!.data.some((r) => r.title === "one change"));
        for (const [i, o] of [1, 2, 3].entries()) assert.equal(JSON.stringify(lives[i]!.data), await fresh(text, [o]));
        await Promise.all(lives.map((l) => l.close()));
      } finally {
        await admin.query("alter database kyber_test_family set kyber.delta_path = off");
        await admin.query("alter database kyber_test_family reset plan_cache_mode");
        await restart();
      }
    });
  });
});

faultsTest("a cast to json made for a type under a batch that has its snapshot keeps that batch's queries to themselves", { skip, timeout: 240_000 }, async () => {
  const admin = new Postgres(url!, { max: 1 });
  const name = "kyber_test_family_late";
  type Late = { id: number; owner: number; seen: string | null };
  try {
    await dropWithWorker(admin, name);
    await admin.query(`create database ${name} template template0`);
    // Each batch stops once it has its snapshot. DDL committed then is one the snapshot does not show, so the batch does not wait for decoding to reach it: its first run takes the message in, after its queries were grouped, and the plan cache keeps the plan they share through it, since no plan depends on a cast.
    for (const setting of ["kyber.catch_up_pause = 1000", "kyber.delta_path = off", "kyber.rerun_max_share = 100"]) await admin.query(`alter database ${name} set ${setting}`);
    const db = new Postgres(Object.assign(new URL(url!), { pathname: `/${name}` }).href, { max: 4 });
    try {
      const slow = ((await admin.query<{ debug_assertions: string }>("show debug_assertions")) as [{ debug_assertions: string }])[0].debug_assertions === "on";
      const marks = "ignored := set_config('app.seen', coalesce(current_setting('app.user', true), ''), false);";
      await db.query("create extension kyber");
      await db.query("do $$ begin if not exists (select from pg_roles where rolname = 'family_user') then create role family_user nologin; end if; end $$");
      await db.query("create type late_kind as enum ('a', 'b')");
      await db.query(`create function late_kind_json(late_kind) returns json stable language plpgsql as $$
        declare seen text := current_setting('app.seen', true); ignored text;
        begin ${marks} return to_json(coalesce(seen, '')); end $$`);
      await db.query("create table late (id int primary key, owner int not null, n int not null default 0, kind late_kind not null default 'a') with (autovacuum_enabled = false)");
      await db.query("create index on late (owner)");
      await db.query("insert into late (id, owner) select g, g % 3 from generate_series(1, 30) g");
      await db.query("grant select on late to family_user");
      await db.query("alter table late enable row level security");
      await db.query("create policy mine on late using (owner = current_setting('app.user')::int)");
      await db.query("analyze late");
      const families = async () => (JSON.parse(((await db.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s) as { families: number }).families;
      const write = "update late set n = n + 1 where id <= 12";
      /** The worker's stop after a batch's snapshot it is in, counted from its start, or 0. */
      const stop = async () => {
        const [row] = await admin.query<{ query: string }>(`select query from pg_stat_activity where datname = '${name}' and backend_type = 'kyber worker' and wait_event = 'PgSleep'`);
        return Number(/^kyber\.catch_up_pause (\d+)$/.exec(row?.query ?? "")?.[1] ?? 0);
      };
      /** Until the worker is in no such stop, or in one, which it returns. */
      const stopped = async (wanted: boolean) => {
        for (let i = 0; i < 3000; i++) {
          const n = await stop();
          if ((n > 0) === wanted) return n;
          await sleep(5);
        }
        return assert.fail(wanted ? "the worker never stopped after a batch's snapshot" : "the worker never left its stop");
      };
      const ddl = "create cast (late_kind as json) with function late_kind_json(late_kind)";
      const lives = await Promise.all(
        [0, 1, 2].map((u) => db.as({ role: "family_user", settings: { "app.user": String(u) } }).watch<Late>("select id, owner, to_json(kind) #>> '{}' as seen from late order by id", [], { key: (r) => r.id })),
      );
      try {
        // The plan cache's generic plan, and a family on it: the type runs none of the database's code yet.
        let shared = false;
        for (let i = 0; i < 16 && !shared; i++) {
          const before = await families();
          await db.query(write);
          await Promise.all(lives.map((l) => l.sync()));
          shared = (await families()) > before;
        }
        // A server with assertions can take past 10 ms over any statement, and a query that does runs alone: where none of these writes made a family, there is none for the cast to reach.
        if (!shared && slow) return;
        assert.ok(shared, "no write ran the queries as a family");
        for (let attempt = 1; ; attempt++) {
          // The stop that follows is of the batch that runs for this write: the worker was in none when it was made.
          await stopped(false);
          const before = await families();
          await db.query(write);
          const at = await stopped(true);
          await db.query(ddl);
          const within = (await stop()) === at;
          await Promise.all(lives.map((l) => l.sync()));
          if (within) {
            // The count is what shows a family that ran on the plan's old answer: the rows it delivered are replaced, before the sync returns, by the runs the cast's own sweep makes.
            assert.equal((await families()) - before, 0, "the queries shared a run");
            lives.forEach((l, u) => assert.ok(l.data.length > 0 && l.data.every((r) => !r.seen || r.seen === String(u)), JSON.stringify(l.data)));
            break;
          }
          // The stop ended before the cast committed, on a machine that slow: undone, and tried again.
          assert.ok(attempt < 5, "no cast committed within the worker's stop");
          await db.query("drop cast (late_kind as json)");
          await Promise.all(lives.map((l) => l.sync()));
        }
      } finally {
        await Promise.all(lives.map((l) => l.close()));
      }
    } finally {
      await db.end();
    }
  } finally {
    await dropWithWorker(admin, name);
    await admin.end();
  }
});

