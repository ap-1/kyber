// The hazards of the delta path's probe, named one at a time: after each write, the live result is a fresh run's, as the same role and settings. A database of its own, with probation, checks and scrubbing off, so that what is held against a run is the probe's work alone. Then the probe fuzz (bench/probe-fuzz.ts) for a few seeds.
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import { after, before, describe, test } from "node:test";
import { Postgres } from "../src/index.ts";
import { dropWithWorker, liveSkip, sleep } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await liveSkip(url);

type Server = { reruns: number; deltas: number; probes: number };
type As = { role: string; settings: Record<string, string> };

describe("the delta path's hazards", { skip }, () => {
  const name = "kyber_test_hazards";
  const db = url ? Object.assign(new URL(url), { pathname: `/${name}` }).href : "";
  const admin = new Postgres(url!, { max: 1 });
  const sql = new Postgres(db, { max: 4 });
  const server = async () => JSON.parse(((await sql.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s) as Server;
  const drop = async () => {
    await admin.query(`select pg_terminate_backend(pid) from pg_stat_activity where datname = '${name}' and backend_type = 'kyber worker'`);
    for (let i = 0; i < 100 && (await admin.query(`select 1 from pg_replication_slots where database = '${name}' and active`)).length > 0; i++) await sleep(50);
    await dropWithWorker(admin, name);
  };
  before(async () => {
    await drop();
    await admin.query(`create database ${name} template template0`);
    for (const setting of ["kyber.delta_probation = 0", "kyber.delta_check_seconds = 0", "kyber.delta_scrub_share = 0"]) await admin.query(`alter database ${name} set ${setting}`);
    await sql.query("create extension kyber");
    await sql.query("do $$ begin if not exists (select from pg_roles where rolname = 'kyber_hazard_user') then create role kyber_hazard_user nologin; end if; end $$");
  });
  after(async () => {
    try {
      await sql.end();
      await drop();
    } finally {
      await admin.end();
    }
  });

  /** Runs each write, a statement or a transaction of several, and holds the live result against a fresh run after each. `path` says whether some write must be probed, or none may be. */
  const scenario = async (setup: string[], text: string, writes: (string | string[])[], path: boolean, as?: As) => {
    for (const s of setup) await sql.query(s);
    const fresh = () =>
      as
        ? sql.transaction(async (tx) => {
            for (const [k, v] of Object.entries(as.settings)) await tx.query("select set_config($1, $2, true)", [k, v]);
            await tx.query(`set local role ${as.role}`);
            return await tx.query(text);
          })
        : sql.query(text);
    const live = await (as ? sql.as(as) : sql).watch(text, []);
    await live.sync();
    const a = await server();
    for (const write of writes) {
      if (typeof write === "string") await sql.query(write);
      else await sql.transaction(async (tx) => {
        for (const q of write) await tx.query(q);
      });
      await live.sync();
      assert.deepEqual(live.data, await fresh(), `after ${write}`);
    }
    const b = await server();
    if (path) assert.ok(b.deltas > a.deltas, "the path took some of them");
    else assert.equal(b.probes, a.probes, "the statement stays on runs");
    assert.equal(live.repairCount, 0);
    await live.close();
  };

  test("a new join partner is read, then changes", () =>
    scenario(
      ["create table o1 (id int primary key, name text)", "create table i1 (id int primary key, owner int, org int)", "create index on i1 (owner)", "insert into o1 values (1, 'one'), (2, 'two'), (3, 'three')", "insert into i1 select g, g % 3, 1 from generate_series(1, 30) g", "analyze o1, i1"],
      "select i.id, o.name from i1 i join o1 o on o.id = i.org where i.owner = 1 order by i.id",
      ["update i1 set org = 2 where id = 1", "update o1 set name = 'zwei' where id = 2", "update i1 set org = 3 where id = 4", "update o1 set name = 'drei' where id = 3", "update o1 set name = 'eins' where id = 1", "delete from o1 where id = 3", "insert into o1 values (3, 'back')", ["update i1 set org = 2 where id = 7", "update o1 set name = 'both' where id = 2"]],
      true,
    ));

  test("a policy's subquery no run has reached yet", () =>
    scenario(
      ["create table m2 (room int, u int, primary key (room, u))", "create table msg2 (id int primary key, room int, body text)", "create index on msg2 (room, id)", "alter table msg2 enable row level security", "create policy p2 on msg2 using (exists (select 1 from m2 where m2.room = msg2.room and m2.u = current_setting('app.user')::int))", "insert into m2 values (1, 7)", "grant select on m2, msg2 to kyber_hazard_user", "analyze m2, msg2"],
      "select id, body from msg2 where room = 1 order by id desc limit 3",
      ["insert into msg2 values (1, 1, 'a')", "delete from m2 where u = 7", "insert into msg2 values (2, 1, 'b')", "insert into m2 values (1, 7)", "insert into msg2 values (3, 1, 'c')", "update m2 set room = 2 where u = 7", "update m2 set room = 1 where u = 7", "insert into msg2 values (4, 1, 'd')"],
      true,
      { role: "kyber_hazard_user", settings: { "app.user": "7" } },
    ));

  test("a correlated subquery that some rows reach", () =>
    scenario(
      ["create table t3 (item int, w int, primary key (item, w))", "create table i3 (id int primary key, owner int, x int)", "create index on i3 (owner)", "insert into i3 select g, g % 3, g % 2 from generate_series(1, 30) g", "analyze t3, i3"],
      "select i.id, i.x from i3 i where i.owner = 1 and i.x > 0 and exists (select 1 from t3 where t3.item = i.id and t3.w > 0) order by i.id",
      ["insert into t3 values (1, 1)", "insert into t3 values (4, 1)", "update i3 set x = 1 where id = 4", "update t3 set w = 0 where item = 4", "insert into t3 values (7, 5)", "update i3 set x = 0 where id = 7", "update t3 set w = 9 where item = 7", "update i3 set x = 1 where id = 7", "delete from t3 where item = 7"],
      true,
    ));

  test("a key given up and taken again in one transaction", () =>
    scenario(
      ["create table i4 (id int primary key, owner int, v text)", "create index on i4 (owner)", "insert into i4 select g, g % 3, 'v' || g from generate_series(1, 30) g", "analyze i4"],
      "select id, v from i4 where owner = 1 order by id",
      [["delete from i4 where id = 1", "insert into i4 values (1, 1, 'again')"], ["delete from i4 where id = 4", "insert into i4 values (4, 2, 'elsewhere')"], ["update i4 set id = 1000 where id = 7", "insert into i4 values (7, 1, 'new seven')"], ["update i4 set owner = 2 where id = 10", "update i4 set owner = 1 where id = 10"]],
      true,
    ));

  test("a built-in that reads a table through an executor of its own, table_to_xml of a regclass column: what it reads reaches the query", async (t) => {
    // A Postgres built without libxml has no XML functions at all.
    if (await admin.query("select '<a/>'::xml").then(() => false, () => true)) return t.skip("this Postgres was built without libxml");
    await scenario(
      ["create table p13 (id int primary key, v text)", "insert into p13 values (1, 'before')", "create table t13 (id int primary key, owner int not null, src regclass, show bool not null default false)", "create index on t13 (owner)", "insert into t13 select g, g % 50, 'p13', false from generate_series(1, 2000) g", "analyze p13, t13"],
      "select id, case when show then table_to_xml(src, false, false, '') end as x from t13 where owner = 1 order by id",
      ["update t13 set show = false where id = 51", "update t13 set show = true where id = 51", "update p13 set v = 'after'", "insert into p13 values (2, 'two')", "update t13 set owner = 1 where id = 2", "update p13 set v = 'again'"],
      true,
    );
  });

  test("a partition whose replica identity does not carry the key, NOTHING or an index of part of it: it runs", async () => {
    await scenario(
      ["create table a14 (id int not null, owner int not null, x int, primary key (id, owner)) partition by list (owner)", "create table a14_a partition of a14 for values in (1, 2)", "create table a14_b partition of a14 for values in (3, 4)", "insert into a14 select g, 1 + g % 4, g % 100 from generate_series(1, 400) g", "alter table a14_b replica identity nothing", "analyze a14"],
      "select id, owner, x from a14 where x < 10 order by x, id, owner",
      ["update a14 set x = 5 where id = 300", "update a14 set id = id + 10000 where id = 303", "update a14 set owner = 3 where id = 301"],
      false,
    );
    await scenario(
      ["create table a15 (id int not null, owner int not null, x int, primary key (id, owner)) partition by list (owner)", "create table a15_a partition of a15 for values in (1, 2)", "create table a15_b partition of a15 for values in (3, 4)", "insert into a15 select g, 1 + g % 4, g % 100 from generate_series(1, 400) g", "create unique index a15_a_id on a15_a (id)", "alter table a15_a replica identity using index a15_a_id", "analyze a15"],
      "select id, owner, x from a15 where x < 10 order by x, id, owner",
      ["update a15 set x = 5 where id = 300", "update a15 set owner = 2 where id = 304"],
      false,
    );
  });

  test("a partition's replica identity set to NOTHING under a live query on the path", () =>
    scenario(
      ["create table a16 (id int not null, owner int not null, x int, primary key (id, owner)) partition by list (owner)", "create table a16_a partition of a16 for values in (1, 2)", "create table a16_b partition of a16 for values in (3, 4)", "insert into a16 select g, 1 + g % 4, g % 100 from generate_series(1, 400) g", "analyze a16"],
      "select id, owner, x from a16 where x < 10 order by x, id, owner",
      ["update a16 set x = 5 where id = 300", "alter table a16_b replica identity nothing", "update a16 set id = id + 10000 where id = 303", "update a16 set x = 7 where id = 300", "update a16 set id = id + 10000 where id = 307"],
      true,
    ));

  test("keys swapped under a deferrable key, which no replica identity takes rows by: it runs", () =>
    scenario(
      ["create table i5 (id int primary key deferrable initially immediate, owner int, x int)", "create index on i5 (owner)", "insert into i5 select g, g % 3, g from generate_series(1, 30) g", "analyze i5"],
      "select id, x from i5 where owner = 1 order by id",
      ["update i5 set id = case id when 1 then 4 when 4 then 1 end where id in (1, 4)", ["set constraints all deferred", "update i5 set id = 100 where id = 7", "update i5 set id = 7 where id = 10", "update i5 set id = 10 where id = 100"]],
      false,
    ));

  test("a window under a join", () =>
    scenario(
      ["create table o6 (id int primary key, rank int)", "create table i6 (id int primary key, org int, n int)", "create index on i6 (org)", "insert into o6 select g, g from generate_series(1, 5) g", "insert into i6 select g, 1 + g % 5, g from generate_series(1, 40) g", "analyze o6, i6"],
      "select i.id, o.rank, i.n from i6 i join o6 o on o.id = i.org order by i.n desc, i.id limit 3",
      ["update i6 set n = 1000 where id = 1", "update i6 set n = 0 where id = 1", "insert into i6 values (100, 1, 500)", "delete from i6 where id = 100", "update o6 set rank = 99 where id = 1", "update i6 set n = 40 where id = 2", "update i6 set org = 9 where id = 40", "update i6 set org = 2 where id = 40"],
      true,
    ));

  test("rows that tie on the first sort column", () =>
    scenario(
      ["create table i7 (id int primary key, owner int, n int)", "create index on i7 (owner)", "insert into i7 select g, 1, g from generate_series(1, 10) g", "analyze i7"],
      "select id, n from i7 where owner = 1 order by n, id",
      ["update i7 set n = 5 where id = 1", "update i7 set n = 5 where id = 2", "update i7 set n = 100 where id = 5"],
      true,
    ));

  test("an order that ties once a change comes: the change runs, and the plan says which row is first", () =>
    scenario(
      ["create table i12 (id int primary key, owner int, n int)", "create index on i12 (owner)", "insert into i12 select g, 1, g * 10 from generate_series(1, 10) g", "analyze i12"],
      "select id, n from i12 where owner = 1 order by n",
      ["update i12 set n = 35 where id = 1", "update i12 set n = 50 where id = 2", "update i12 set n = 50 where id = 9", "insert into i12 values (11, 1, 70)", "update i12 set n = 1000 where id = 5"],
      true,
    ));

  test("a sort value that moves while its row prints the same: at extra_float_digits 0, 0.3 and 0.30000000000000004 print alike", async () => {
    // A client's own connection setting, over the digits the class pins for its decoders: its live queries take it, as its sessions do.
    const lossy = new Postgres(db, { max: 2, connection: { extra_float_digits: "0" } });
    await sql.query("do $$ begin if not exists (select from pg_roles where rolname = 'kyber_hazard_floats') then create role kyber_hazard_floats nologin; end if; end $$");
    for (const q of ["create table f18 (id int primary key, owner int not null, x float8)", "create index on f18 (owner)", "insert into f18 values (100001, 1, 0.3), (100002, 1, 0.3), (100003, 2, 0.3)", "insert into f18 select g, 3, 1 from generate_series(1, 2000) g", "analyze f18", "grant select on f18 to kyber_hazard_floats"]) await sql.query(q);
    const text = "select id, x from f18 where owner = 1 and x < 1 order by x";
    const fresh = () => lossy.transaction(async (tx) => {
      await tx.query("set local role kyber_hazard_floats");
      return await tx.query(text);
    });
    try {
      const live = await lossy.as({ role: "kyber_hazard_floats" }).watch(text, []);
      await live.sync();
      const a = await server();
      for (const write of ["update f18 set x = 0.30000000000000004 where id = 100002", "update f18 set x = 0.3000000000000001 where id = 100001", "update f18 set x = 0.30000000000000004 where id = 100002", "update f18 set x = 0.3 where id = 100001"]) {
        await sql.query(write);
        await live.sync();
        assert.deepEqual(live.data, await fresh(), `after ${write}`);
      }
      assert.deepEqual(live.data.map((r) => r.x), [0.3, 0.3], "read at the client's digits");
      assert.ok((await server()).deltas > a.deltas, "the path took some of them");
      await live.close();
    } finally {
      await lossy.end();
    }
  });

  test("a sort value that moves while its row prints the same: two overloads of one name as regproc", () =>
    scenario(
      ["create function f19(int) returns int language sql immutable as 'select 1'", "create function f19(text) returns int language sql immutable as 'select 2'", "create table r19 (id int primary key, owner int not null, fn regproc)", "create index on r19 (owner)", "insert into r19 select g, g % 50, (select min(oid) from pg_proc where proname = 'f19') from generate_series(1, 2000) g", "update r19 set fn = (select max(oid) from pg_proc where proname = 'f19') where id = 50", "analyze r19"],
      "select id, fn from r19 where owner = 0 order by fn, id",
      ["update r19 set fn = (select max(oid) from pg_proc where proname = 'f19') where id = 100", "update r19 set fn = (select min(oid) from pg_proc where proname = 'f19') where id = 50", "update r19 set fn = (select max(oid) from pg_proc where proname = 'f19') where id = 150"],
      true,
    ));

  test("one row by a unique column, with no order: it runs", () =>
    scenario(
      ["create table i8 (id int primary key, email text unique, v text)", "insert into i8 select g, 'e' || g, 'v' from generate_series(1, 30) g", "analyze i8"],
      "select id, v from i8 where email = 'e7'",
      ["update i8 set v = 'w' where id = 7", "update i8 set email = 'gone' where id = 7", "update i8 set email = 'e7' where id = 8", "delete from i8 where id = 8", "insert into i8 values (1000, 'e7', 'new')"],
      false,
    ));

  test("a stable function that reads the driving table: it runs", () =>
    scenario(
      ["create table i9 (id int primary key, owner int, n int)", "create index on i9 (owner)", "insert into i9 select g, g % 3, g from generate_series(1, 30) g", "create function i9_sum(o int) returns bigint language plpgsql stable as 'begin return (select sum(n) from i9 where owner = o); end'", "analyze i9"],
      "select id, i9_sum(owner) as s from i9 where owner = 1 order by id",
      ["update i9 set n = 100 where id = 1", "update i9 set n = 200 where id = 4"],
      false,
    ));

  test("a self join: it runs", () =>
    scenario(
      ["create table i10 (id int primary key, parent int, owner int, v text)", "create index on i10 (owner)", "insert into i10 select g, g - 1, g % 3, 'v' from generate_series(1, 30) g", "analyze i10"],
      "select a.id, b.v from i10 a left join i10 b on b.id = a.parent where a.owner = 1 order by a.id",
      ["update i10 set v = 'w' where id = 3", "update i10 set parent = 5 where id = 1"],
      false,
    ));

  test("a row a policy takes away and gives back", () =>
    scenario(
      ["create table n11 (id int primary key, owner int, v text)", "create index on n11 (owner)", "alter table n11 enable row level security", "create policy p11 on n11 using (owner = current_setting('app.user')::int)", "grant select on n11 to kyber_hazard_user", "insert into n11 select g, g % 3, 'v' from generate_series(1, 30) g", "analyze n11"],
      "select id, v from n11 order by id",
      ["update n11 set v = 'w' where id = 1", "update n11 set owner = 2 where id = 1", "update n11 set owner = 1 where id = 1", "insert into n11 values (100, 1, 'n')", "delete from n11 where id = 100", "update n11 set owner = 1 where id = 3"],
      true,
      { role: "kyber_hazard_user", settings: { "app.user": "1" } },
    ));

  // The fuzz makes and drops a database of its own on the same server.
  for (const seed of [1, 2]) {
    test(`the probe fuzz, seed ${seed}`, { timeout: 600_000 }, () => {
      const script = fileURLToPath(new URL("../bench/probe-fuzz.ts", import.meta.url));
      const out = execFileSync(process.execPath, [script, String(seed), "4"], { env: { ...process.env, FUZZ_PG: url! }, encoding: "utf8", stdio: ["ignore", "pipe", "pipe"] });
      assert.match(out, / bad 0;/);
    });
  }
});
