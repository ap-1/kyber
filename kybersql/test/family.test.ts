// Queries inside the server that differ only by parameters or by placeholder settings: what they share in the worker, and that nothing of one reaches another.
import assert from "node:assert/strict";
import { setTimeout as sleep } from "node:timers/promises";
import { after, before, describe, test } from "node:test";
import { LiveError, Postgres } from "../src/index.ts";
import { liveModes } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const { modes, skip } = await liveModes(url);

describe("queries that differ by parameters or identity", { skip: skip || (modes.includes("server") ? false : "kyber is not preloaded on the test server") }, () => {
  // A database of its own, so that its worker counts only these queries.
  const db = url ? Object.assign(new URL(url), { pathname: "/kyber_test_family" }).href : "";
  const admin = new Postgres(url!, { max: 1 });
  const sql = new Postgres(db, { max: 4, live: { mode: "server" } });
  const server = async () => JSON.parse(((await sql.unsafe<{ s: string }[]>("select kyber.server() as s")) as [{ s: string }])[0].s) as { queries: number; subscriptions: number; reruns: number; plans: number; families: number; family_queries: number };
  // The database's worker holds a logical slot, which keeps DROP DATABASE out even WITH (FORCE).
  const drop = async () => {
    await admin.unsafe("select pg_terminate_backend(pid) from pg_stat_activity where datname = 'kyber_test_family' and backend_type = 'kyber worker'");
    for (let i = 0; i < 100 && (await admin.unsafe("select 1 from pg_replication_slots where database = 'kyber_test_family' and active")).length > 0; i++) await sleep(50);
    await admin.unsafe("drop database if exists kyber_test_family with (force)");
  };
  type Note = { id: number; owner: number; body: string };
  /** A live list of `notes` as an identity: the role `family_user`, with `app.user` set to it. */
  const watchAs = (user: number, text = "select id, owner, body from notes order by id") => sql.unsafe<Note[]>(text).watch({ key: (r) => r.id, as: { role: "family_user", settings: { "app.user": String(user) } } });
  const owners = (rows: readonly Note[]) => [...new Set(rows.map((r) => r.owner))];

  before(async () => {
    await drop();
    await admin.unsafe("create database kyber_test_family");
    await sql.unsafe("create extension kyber");
    await sql.unsafe("do $$ begin if not exists (select from pg_roles where rolname = 'family_user') then create role family_user nologin; end if; end $$");
    await sql.unsafe("create table notes (id int primary key, owner int not null, body text not null)");
    await sql.unsafe("create index on notes (owner)");
    await sql.unsafe("insert into notes select g, g % 5, 'note ' || g from generate_series(1, 50) g");
    await sql.unsafe("grant select on notes to family_user");
    await sql.unsafe("alter table notes enable row level security");
    await sql.unsafe("create policy mine on notes using (owner = current_setting('app.user')::int)");
    await sql.unsafe("analyze notes");
  });
  after(async () => {
    try {
      await sql.end();
      await drop();
    } finally {
      await admin.end();
    }
  });

  test("identities that differ by a placeholder setting hold one plan, and each sees its own rows", async () => {
    const lives = await Promise.all([0, 1, 2, 3, 4].map((u) => watchAs(u)));
    const state = await server();
    assert.equal(state.queries, 5);
    assert.equal(state.plans, 1, "one plan for five identities");
    lives.forEach((l, u) => assert.deepEqual(owners(l.data), [u]));
    await sql.unsafe("insert into notes values (1001, 2, 'for two')");
    await Promise.all(lives.map((l) => l.sync()));
    lives.forEach((l, u) => assert.deepEqual(owners(l.data), [u]));
    assert.ok(lives[2]!.data.some((r) => r.id === 1001));
    assert.ok(!lives[1]!.data.some((r) => r.id === 1001));
    await Promise.all(lives.map((l) => l.close()));
  });

  test("a setting Postgres itself reads keeps a plan per value: it can change what the statement parses to", async () => {
    const at = (zone: string) => sql.unsafe<{ t: string }[]>("select '2020-01-01 00:00'::timestamptz::text as t from notes limit 1").watch({ as: { settings: { TimeZone: zone } } });
    const lives = await Promise.all([at("UTC"), at("Asia/Tokyo")]);
    assert.equal((await server()).plans, 2);
    assert.notDeepEqual(lives[0]!.data, lives[1]!.data);
    await Promise.all(lives.map((l) => l.close()));
  });

  // Each of these says it is IMMUTABLE and reads the setting, so the planner calls it once and folds what it returned into the plan.
  for (const [what, setup, text] of [
    ["called by the statement", "create function lying_user() returns int immutable language sql as $$ select current_setting('app.user')::int $$", "select id, owner, body from notes where owner = lying_user() order by id"],
    ["called through an inlined SQL function", "create function lying_inner() returns int immutable language plpgsql as $$ begin return current_setting('app.user')::int; end $$;;create function honest_outer() returns int stable language sql as $$ select lying_inner() $$", "select id, owner, body from notes where owner = honest_outer() order by id"],
  ] as const) {
    test(`a mislabelled IMMUTABLE function ${what} keeps a plan per identity, so no identity sees another's rows`, async () => {
      await sql.unsafe("alter table notes disable row level security");
      for (const statement of setup.split(";;")) await sql.unsafe(statement);
      try {
        const before = (await server()).plans;
        const lives = [];
        // One at a time, more than the plan cache's five custom plans, so that a shared plan would have gone generic.
        for (const u of [0, 1, 2, 3, 4, 0, 1, 2]) lives.push(await watchAs(u, text));
        for (let i = 0; i < 8; i++) {
          await sql.unsafe("update notes set body = body || '.' where id in (1, 2, 3, 4, 5)");
          await Promise.all(lives.map((l) => l.sync()));
        }
        lives.forEach((l, i) => assert.deepEqual(owners(l.data), [[0, 1, 2, 3, 4, 0, 1, 2][i]]));
        assert.equal((await server()).plans - before, 5, "a plan per identity");
        await Promise.all(lives.map((l) => l.close()));
      } finally {
        await sql.unsafe("alter table notes enable row level security");
      }
    });
  }

  test("a function redefined to fold a setting moves its identities off the plan they shared", async () => {
    await sql.unsafe("create function now_honest() returns int stable language plpgsql as $$ begin return current_setting('app.user')::int; end $$");
    const text = "select id, owner, body from notes where owner = now_honest() order by id";
    await sql.unsafe("alter table notes disable row level security");
    try {
      const before = (await server()).plans;
      const lives = await Promise.all([0, 1, 2].map((u) => watchAs(u, text)));
      assert.equal((await server()).plans - before, 1);
      await sql.unsafe("create or replace function now_honest() returns int immutable language plpgsql as $$ begin return current_setting('app.user')::int; end $$");
      for (let i = 0; i < 8; i++) {
        await sql.unsafe("update notes set body = body || '.' where id in (1, 2, 3, 4, 5)");
        await Promise.all(lives.map((l) => l.sync()));
      }
      lives.forEach((l, u) => assert.deepEqual(owners(l.data), [u]));
      assert.equal((await server()).plans - before, 3);
      await Promise.all(lives.map((l) => l.close()));
    } finally {
      await sql.unsafe("alter table notes enable row level security");
    }
  });
  test("a rerun whose read set differs only by a key of the same length is registered again", async () => {
    await sql.unsafe("create table swapped (id int primary key, owner int not null)");
    await sql.unsafe("create index on swapped (owner)");
    await sql.unsafe("insert into swapped select g, 1000 + g from generate_series(1, 500) g");
    await sql.unsafe("insert into swapped values (1001, 1), (1002, 2)");
    await sql.unsafe("analyze swapped");
    const live = await sql.unsafe<{ id: number }[]>("select id from swapped where owner = $1 order by id", [1]).watch({ key: (r) => r.id });
    assert.deepEqual(live.data, [{ id: 1001 }]);
    // The query's one row is another now: its read set has the other key, of the same length.
    await sql.unsafe("update swapped set owner = case id when 1001 then 2 else 1 end where id in (1001, 1002)");
    await live.sync();
    assert.deepEqual(live.data, [{ id: 1002 }]);
    // Only that key can say this row left: its new values are in no range the query read.
    await sql.unsafe("update swapped set owner = 3 where id = 1002");
    await live.sync();
    assert.deepEqual(live.data, []);
    await live.close();
  });

  // Only the row's key can say it left: its new values are in no range the query read.
  for (const [type, ...ids] of [["int2", "7", "-7"], ["int8", "9000000000", "-9000000000"], ["uuid", "00000000-0000-0000-0000-00000000000a", "ffffffff-0000-4000-8000-00000000000b"], ["text", "alpha", "beta"]] as const) {
    test(`a row with a ${type} key that leaves the query's range reaches it`, async () => {
      const t = `keyed_${type}`;
      await sql.unsafe(`create table ${t} (id ${type} primary key, owner int not null)`);
      await sql.unsafe(`create index on ${t} (owner)`);
      await sql.unsafe(`insert into ${t} select ${type === "int2" ? "(g + 100)::int2" : type === "int8" ? "g::int8 + 100" : type === "uuid" ? "gen_random_uuid()" : "'k' || g"}, 1000 + g from generate_series(1, 300) g`);
      for (const id of ids) await sql.unsafe(`insert into ${t} values ('${id}', 1)`);
      await sql.unsafe(`analyze ${t}`);
      const live = await sql.unsafe<{ id: unknown }[]>(`select id::text as id from ${t} where owner = $1 order by 1`, [1]).watch({ key: (r) => r.id });
      assert.equal(live.data.length, 2);
      for (const [i, id] of ids.entries()) {
        await sql.unsafe(`update ${t} set owner = 2 where id = '${id}'`);
        await live.sync();
        assert.equal(live.data.length, 1 - i);
      }
      await live.close();
    });
  }

  // A family's plan is the plan cache's generic one, which it reaches after five custom plans and a generic one.
  const warm = async (lives: { sync(): Promise<void> }[], write: string) => {
    for (let i = 0; i < 8; i++) {
      await sql.unsafe(write);
      await Promise.all(lives.map((l) => l.sync()));
    }
  };
  /** Runs one write, and how many families ran and how many queries they and the rest ran for it. */
  const counted = async (lives: { sync(): Promise<void> }[], write: string) => {
    const before = await server();
    await sql.unsafe(write);
    await Promise.all(lives.map((l) => l.sync()));
    const now = await server();
    return { families: now.families - before.families, queries: now.family_queries - before.family_queries, reruns: now.reruns - before.reruns };
  };
  const fresh = async (text: string, params: unknown[]) => JSON.stringify(await sql.unsafe(text, params as never));

  describe("a family", () => {
    before(async () => {
      await sql.unsafe("create table rows_f (id int primary key, owner int not null, rank int not null, body text not null)");
      await sql.unsafe("create index on rows_f (owner)");
      await sql.unsafe("insert into rows_f select g, g % 40, 1000 - g, 'row ' || g from generate_series(1, 2000) g");
      await sql.unsafe("analyze rows_f");
    });

    test("one write that reaches queries on one statement runs them as one family, each with its own rows, order and limit", async () => {
      const text = "select id, rank from rows_f where owner = $1 order by rank desc, id limit $2";
      const args = [[1, 3], [2, 1], [3, 5], [4, 2], [5, 4], [6, 50]];
      const lives = await Promise.all(args.map((a) => sql.unsafe<{ id: number; rank: number }[]>(text, a as never).watch({ key: (r) => r.id })));
      const write = `update rows_f set body = body || '.', rank = rank + 1 where owner between 1 and 6`;
      await warm(lives, write);
      const { families, reruns } = await counted(lives, write);
      assert.ok(families >= 1);
      assert.equal(reruns, 6);
      for (let i = 0; i < args.length; i++) assert.equal(JSON.stringify(lives[i]!.data), await fresh(text, args[i]!), `query ${i}`);
      await Promise.all(lives.map((l) => l.close()));
    });

    test("each query's reads are its own: after a family, a write reruns only the query it reaches", async () => {
      const text = "select id, body from rows_f where owner = $1 order by id";
      const lives = await Promise.all([11, 12, 13, 14].map((o) => sql.unsafe<{ id: number; body: string }[]>(text, [o]).watch({ key: (r) => r.id })));
      const write = "update rows_f set body = body || '.' where owner between 11 and 14";
      await warm(lives, write);
      assert.ok((await counted(lives, write)).families >= 1);
      // By the row a scan returned, and by the range it covered.
      for (const [i, owner] of [11, 12, 13, 14].entries()) {
        assert.equal((await counted(lives, `update rows_f set body = 'a' where id = (select min(id) from rows_f where owner = ${owner})`)).reruns, 1);
        assert.equal((await counted(lives, `insert into rows_f values (${100001 + i}, ${owner}, 0, 'new')`)).reruns, 1);
        assert.ok(lives[i]!.data.some((r) => r.id === 100001 + i));
      }
      await Promise.all(lives.map((l) => l.close()));
    });

    test("a scan with the keys the last query's had records them for this query too", async () => {
      const text = "select id from rows_f where owner = $1 and id >= $2 order by id";
      // The index on owner bounds both, with one key: only a range the second query recorded can place a new row for it.
      const lives = await Promise.all([1, 2].map((from) => sql.unsafe<{ id: number }[]>(text, [21, from]).watch({ key: (r) => r.id })));
      await warm(lives, "update rows_f set body = body || '.' where owner = 21");
      assert.ok((await counted(lives, "update rows_f set body = body || '.' where owner = 21")).families >= 1);
      await sql.unsafe("insert into rows_f values (200001, 21, 0, 'for both')");
      await Promise.all(lives.map((l) => l.sync()));
      for (const l of lives) assert.ok(l.data.some((r) => r.id === 200001));
      await Promise.all(lives.map((l) => l.close()));
    });

    test("identities on one plan run as a family, each seeing what its policy lets it", async () => {
      const lives = await Promise.all([0, 1, 2, 3, 4].map((u) => watchAs(u)));
      await warm(lives, "update notes set body = body || '.' where id <= 10");
      assert.ok((await counted(lives, "update notes set body = body || '.' where id <= 10")).families >= 1);
      lives.forEach((l, u) => assert.deepEqual(owners(l.data), [u]));
      await Promise.all(lives.map((l) => l.close()));
    });

    // The shape of Supabase's auth.uid(): a STABLE SQL function over a setting, called in a policy directly or through a subquery.
    for (const [how, policy] of [["directly", "owner::text = claim_sub()"], ["through a subquery", "owner::text = (select claim_sub())"]] as const) {
      test(`a policy that calls an inlined SQL function ${how} runs as a family on one plan, each identity seeing its own rows`, async () => {
        await sql.unsafe("create or replace function claim_sub() returns text stable language sql as $$ select nullif(current_setting('request.jwt.claims', true), '')::jsonb ->> 'sub' $$");
        await sql.unsafe("create table claimed (id int primary key, owner int not null)");
        await sql.unsafe("insert into claimed select g, g % 4 from generate_series(1, 40) g");
        await sql.unsafe("grant select on claimed to family_user");
        await sql.unsafe("alter table claimed enable row level security");
        await sql.unsafe(`create policy mine on claimed using (${policy})`);
        await sql.unsafe("analyze claimed");
        try {
          const plans = (await server()).plans;
          const lives = await Promise.all([0, 1, 2, 3].map((u) => sql.unsafe<{ id: number; owner: number }[]>("select id, owner from claimed order by id").watch({ key: (r) => r.id, as: { role: "family_user", settings: { "request.jwt.claims": JSON.stringify({ sub: String(u) }) } } })));
          assert.equal((await server()).plans - plans, 1);
          const write = "update claimed set id = id where owner in (0, 1, 2, 3)";
          await warm(lives, write);
          assert.ok((await counted(lives, write)).families >= 1);
          lives.forEach((l, u) => assert.deepEqual([...new Set(l.data.map((r) => r.owner))], [u]));
          await Promise.all(lives.map((l) => l.close()));
        } finally {
          await sql.unsafe("drop table claimed");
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
      ["a hashed subquery", "select id from rows_f where owner = $1 and id not in (select id from rows_f where rank < $2) order by id", [[35, 400], [36, 500], [37, 600]], "owner in (35, 36, 37)"],
      ["a self join", "select a.id, b.id as other from rows_f a join rows_f b on b.owner = a.owner and b.id > a.id where a.owner = $1 order by 1, 2 limit 20", [[35], [36], [37]], "owner in (35, 36, 37)"],
      ["a union", "select id from rows_f where owner = $1 union select id from rows_f where owner = $2 order by 1", [[35, 36], [36, 37], [37, 38]], "owner in (35, 36, 37, 38)"],
      ["DISTINCT ON", "select distinct on (owner) owner, id from rows_f where id > $1 and owner < 3 order by owner, id desc", [[10], [20], [30]], "owner < 3"],
    ] as [string, string, unknown[][], string][]) {
      test(`${name}: each query's result is its own fresh run's`, async () => {
        const lives = await Promise.all(each.map((params) => sql.unsafe<Record<string, unknown>[]>(text, params as never).watch()));
        const statement = `update rows_f set body = body || '.', rank = rank + 1 where ${write}`;
        await warm(lives, statement);
        assert.ok((await counted(lives, statement)).families >= 1, "ran as a family");
        for (let i = 0; i < each.length; i++) assert.equal(JSON.stringify(lives[i]!.data), await fresh(text, each[i]!), `with ${JSON.stringify(each[i])}`);
        await Promise.all(lives.map((l) => l.close()));
      });
    }

    // These the plan cache would give custom plans, so the database is told to take the generic one, on a worker that starts with that setting.
    describe("on a generic plan the plan cache would not choose", () => {
      const restartWorker = async () => {
        await admin.unsafe("select pg_terminate_backend(pid) from pg_stat_activity where datname = 'kyber_test_family' and backend_type = 'kyber worker'");
        for (let i = 0; i < 100 && (await admin.unsafe("select 1 from pg_stat_activity where datname = 'kyber_test_family' and backend_type = 'kyber worker'")).length > 0; i++) await sleep(50);
      };
      before(async () => {
        await admin.unsafe("alter database kyber_test_family set plan_cache_mode = force_generic_plan");
        await restartWorker();
      });
      after(async () => {
        await admin.unsafe("alter database kyber_test_family reset plan_cache_mode");
        await restartWorker();
      });
      for (const [name, text, each, write] of [
        ["a hash join", "select a.id, b.rank from rows_f a join (select distinct owner, rank from rows_f) b on b.owner = a.owner and b.rank = a.rank where a.id < $1 order by 1 limit 10", [[100], [200], [300]], "id < 300"],
        ["a merge of sorted scans", "select id from rows_f where owner in ($1, $2) order by id limit 40", [[35, 36], [36, 37], [37, 38]], "owner in (35, 36, 37, 38)"],
        ["an array parameter", "select id from rows_f where owner = any($1::int[]) order by id", [["{35,36}"], ["{36,37}"], ["{37,38}"]], "owner in (35, 36, 37, 38)"],
      ] as [string, string, unknown[][], string][]) {
        test(`${name}: each query's result is its own fresh run's`, async () => {
          const lives = await Promise.all(each.map((params) => sql.unsafe<Record<string, unknown>[]>(text, params as never).watch()));
          const statement = `update rows_f set body = body || '.', rank = rank + 1 where ${write}`;
          await sql.unsafe(statement);
          await Promise.all(lives.map((l) => l.sync()));
          assert.ok((await counted(lives, statement)).families >= 1, "ran as a family");
          for (let i = 0; i < each.length; i++) assert.equal(JSON.stringify(lives[i]!.data), await fresh(text, each[i]!), `with ${JSON.stringify(each[i])}`);
          await Promise.all(lives.map((l) => l.close()));
        });
      }

      // The executor runs a function in FROM again only for a change of the plan's own parameters: it would return the last query's rows.
      test("a function in FROM runs per query, and each result is its own", async () => {
        const text = "select id, g from rows_f, generate_series(1, $1::int) g where owner = 35 order by id, g limit 30";
        const lives = await Promise.all([1, 2, 3].map((n) => sql.unsafe<Record<string, unknown>[]>(text, [n]).watch()));
        const statement = "update rows_f set body = body || '.' where owner = 35";
        await sql.unsafe(statement);
        await Promise.all(lives.map((l) => l.sync()));
        assert.equal((await counted(lives, statement)).families, 0);
        for (const [i, n] of [1, 2, 3].entries()) assert.equal(JSON.stringify(lives[i]!.data), await fresh(text, [n]));
        await Promise.all(lives.map((l) => l.close()));
      });
    });

    test("a WITH query's plan runs per query, and each result is its own", async () => {
      const text = "with x as materialized (select id, rank from rows_f where owner = $1) select id, rank from x order by id";
      const lives = await Promise.all([35, 36].map((o) => sql.unsafe<Record<string, unknown>[]>(text, [o]).watch()));
      const statement = "update rows_f set rank = rank + 1 where owner in (35, 36)";
      await warm(lives, statement);
      assert.equal((await counted(lives, statement)).families, 0);
      for (const [i, o] of [35, 36].entries()) assert.equal(JSON.stringify(lives[i]!.data), await fresh(text, [o]));
      await Promise.all(lives.map((l) => l.close()));
    });

    test("a query that fails fails alone, with its reason, and the others go on", async () => {
      await sql.unsafe("create table ratio (id int primary key, owner int not null, n int not null)");
      await sql.unsafe("create index on ratio (owner)");
      await sql.unsafe("insert into ratio select g, g % 6, 1 from generate_series(1, 600) g");
      await sql.unsafe("analyze ratio");
      const text = "select id, 100 / n as r from ratio where owner = $1 order by id";
      const lives = await Promise.all([1, 2, 3, 4].map((o) => sql.unsafe<{ id: number; r: number }[]>(text, [o]).watch({ key: (r) => r.id })));
      await warm(lives, "update ratio set id = id where owner between 1 and 4");
      const before = await server();
      await sql.unsafe("update ratio set n = case when owner = 3 then 0 else 2 end where owner between 1 and 4");
      await assert.rejects(lives[2]!.sync(), (e) => e instanceof LiveError && /division by zero/.test(e.message));
      for (const i of [0, 1, 3]) await lives[i]!.sync();
      const now = await server();
      assert.ok(now.family_queries - before.family_queries >= 1, "the write ran a family");
      assert.equal(now.queries, before.queries - 1);
      for (const i of [0, 1, 3]) assert.ok(lives[i]!.data.every((r) => r.r === 50));
      await Promise.all([0, 1, 3].map((i) => lives[i]!.close()));
    });

    test("kyber.max_result_rows holds per query: the one past it ends, saying so", async () => {
      const capped = new Postgres(db, { max: 2, live: { mode: "server" }, connection: { "kyber.max_result_rows": "60" } });
      try {
        await sql.unsafe("create table limited (id int primary key, owner int not null)");
        await sql.unsafe("create index on limited (owner)");
        await sql.unsafe("insert into limited select g, g % 4 from generate_series(1, 200) g");
        await sql.unsafe("analyze limited");
        const text = "select id from limited where owner = $1 order by id";
        const lives = await Promise.all([1, 2, 3].map((o) => capped.unsafe<{ id: number }[]>(text, [o]).watch({ key: (r) => r.id })));
        await warm(lives, "update limited set owner = owner where owner in (1, 2, 3)");
        // One commit that reaches all three, so that they run as one family.
        await sql.unsafe("with touched as (update limited set owner = owner where owner in (1, 3)) insert into limited select g, 2 from generate_series(1001, 1020) g");
        await assert.rejects(lives[1]!.sync(), (e) => e instanceof LiveError && /max_result_rows/.test(e.message));
        await lives[0]!.sync();
        await lives[2]!.sync();
        assert.equal(lives[0]!.data.length, 50);
        await Promise.all([lives[0]!.close(), lives[2]!.close()]);
      } finally {
        await capped.end();
      }
    });

    test("a function that could change the session keeps every query's run to itself: no identity sees what another's left", async () => {
      // STABLE, so it passes for harmless, and PL/pgSQL may still call set_config: only a rollback undoes it.
      await sql.unsafe(`create function leaves_a_mark() returns text stable language plpgsql as $$
        declare seen text := current_setting('app.seen', true);
        begin perform set_config('app.seen', current_setting('app.user'), false); return seen; end $$`);
      const text = "select id, owner, leaves_a_mark() as seen from notes order by id";
      const lives = await Promise.all([0, 1, 2].map((u) => sql.unsafe<(Note & { seen: string | null })[]>(text).watch({ key: (r) => r.id, as: { role: "family_user", settings: { "app.user": String(u) } } })));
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

    test("a domain's check keeps a statement out of families: it can call anything", async () => {
      await sql.unsafe("create domain positive_int as int check (value > 0)");
      // Its parameter is read through the domain, or a value in the plan is cast to it.
      for (const text of ["select id from rows_f where owner = $1::positive_int order by id", "select id::positive_int as id from rows_f where owner = $1 order by 1"]) {
        const lives = await Promise.all([31, 32].map((o) => sql.unsafe<{ id: number }[]>(text, [o]).watch({ key: (r) => r.id })));
        const write = "update rows_f set body = body || '.' where owner in (31, 32)";
        await warm(lives, write);
        assert.equal((await counted(lives, write)).families, 0, text);
        await Promise.all(lives.map((l) => l.close()));
      }
    });

    test("a plan whose partitions are pruned as the executor starts runs per query: they are pruned by its parameters", async () => {
      await sql.unsafe("create table parted (id int, owner int not null, primary key (owner, id)) partition by list (owner)");
      for (const o of [1, 2, 3]) await sql.unsafe(`create table parted_${o} partition of parted for values in (${o})`);
      await sql.unsafe("insert into parted select g, g % 3 + 1 from generate_series(1, 60) g");
      await sql.unsafe("analyze parted");
      const text = "select id, owner from parted where owner = $1 order by id";
      // Tiny partitions, so that the plan cache prefers its generic plan, which prunes as the executor starts.
      const lives = await Promise.all([1, 2, 3].map((o) => sql.unsafe<{ id: number; owner: number }[]>(text, [o]).watch({ key: (r) => r.id })));
      const write = "update parted set id = id where owner in (1, 2, 3)";
      await warm(lives, write);
      await warm(lives, write);
      await sql.unsafe("update parted set id = id + 1000 where id % 10 = 0");
      await Promise.all(lives.map((l) => l.sync()));
      for (const [i, o] of [1, 2, 3].entries()) assert.equal(JSON.stringify(lives[i]!.data), await fresh(text, [o]));
      assert.equal((await counted(lives, write)).families, 0);
      await Promise.all(lives.map((l) => l.close()));
    });

    test("a statement the plan cache gives custom plans runs per query, on the plan it would have had alone", async () => {
      const text = "select id from rows_f where owner = $1 order by id";
      const lives = await Promise.all([33, 34].map((o) => sql.unsafe<{ id: number }[]>(text, [o]).watch({ key: (r) => r.id, as: { settings: { plan_cache_mode: "force_custom_plan" } } })));
      const write = "update rows_f set body = body || '.' where owner in (33, 34)";
      await warm(lives, write);
      assert.equal((await counted(lives, write)).families, 0);
      await Promise.all(lives.map((l) => l.close()));
    });

    test("the batch's time cap holds inside a family", async () => {
      await sql.unsafe("create table flag (id int primary key, n int not null)");
      await sql.unsafe("insert into flag values (1, 0)");
      // About 10 ms each, so that 12 of them pass the 50 ms cap. The condition is one no value makes a custom plan cheaper for.
      const text = "select count(*)::int8 as c, max(f.n) as n from rows_f a, (select id from rows_f where id <= 300) b, flag f where a.owner <> 1000 + $1";
      const lives = await Promise.all(Array.from({ length: 12 }, (_, i) => sql.unsafe<{ c: string; n: number }[]>(text, [i]).watch()));
      await warm(lives, "update flag set n = n + 1");
      const { families, reruns } = await counted(lives, "update flag set n = n + 1");
      assert.equal(reruns, 12);
      assert.ok(families >= 2, `${families} families for 12 queries of about 10 ms`);
      await Promise.all(lives.map((l) => l.close()));
    });
  });
});
