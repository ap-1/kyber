// The output plugin's index by value inside the server: a write that reaches no query checks only a bucket's read sets, and a value equal under its column's operator with other bytes is never taken for a non-match. Counts the plugin's checks, in a database of its own; KYBER_ORACLE sets the fuzz's rounds. Needs kyber preloaded.
import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";
import { type LiveQuery } from "../src/index.ts";
import { Postgres } from "./reference/index.ts";
import { dropWithWorker, liveSkip, onRing, sleep } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const rounds = Number(process.env.KYBER_ORACLE ?? 0) * 40;
const skip = await liveSkip(url);
const name = "kyber_test_matcher";

describe("the index by value", { skip }, () => {
  const db = url ? Object.assign(new URL(url), { pathname: `/${name}` }).href : "";
  const admin = new Postgres(url!, { max: 1 });
  const sql = new Postgres(db, { max: 6 });
  const server = async () => JSON.parse(((await sql.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s) as { reruns: number; deltas: number; checks: number };
  const drop = async () => {
    await admin.query(`select pg_terminate_backend(pid) from pg_stat_activity where datname = '${name}' and backend_type = 'kyber worker'`);
    for (let i = 0; i < 100 && (await admin.query(`select 1 from pg_replication_slots where database = '${name}' and active`)).length > 0; i++) await sleep(50);
    await dropWithWorker(admin, name);
  };
  before(async () => {
    await drop();
    await admin.query(`create database ${name} template template0`);
    await sql.query("create extension kyber");
  });
  after(async () => {
    try {
      await sql.end();
      await drop();
    } finally {
      await admin.end();
    }
  });

  const queries = 200;
  const shapes = [
    { name: "two bounds under DESC NULLS FIRST", text: "select id from m_span where k >= $1 and k < $2 order by id", param: (i: number) => [String(i), String(i + 1)], write: "update m_span set n = n + 1 where id = 0", hit: "update m_span set n = n + 1 where id = 7", setup: ["create table m_span (id int primary key, k int, n int not null default 0)", "insert into m_span select g, g from generate_series(0, 5000) g", "create index on m_span (k desc nulls first)", "analyze m_span"] },
    { name: "a page read in index order", text: "select id from m_page where id > $1 order by id limit 3", param: (i: number) => [String(10 * i)], write: "update m_page set n = n + 1 where id = 4000", hit: "update m_page set n = n + 1 where id = 12", setup: ["create table m_page (id int primary key, n int not null default 0)", "insert into m_page select g from generate_series(1, 5000) g", "analyze m_page"] },
    { name: "text", text: "select id from m_text where k = $1 order by id", param: (i: number) => [`u${i}`], write: "update m_text set n = n + 1 where id = 0", hit: "update m_text set n = n + 1 where id = 7", setup: ["create table m_text (id int primary key, k text not null, n int not null default 0)", `insert into m_text select g, 'u' || g, 0 from generate_series(1, 5000) g`, "insert into m_text values (0, 'nobody', 0)", "create index on m_text (k)", "analyze m_text"] },
    { name: "varchar", text: "select id from m_var where k = $1 order by id", param: (i: number) => [`u${i}`], write: "update m_var set n = n + 1 where id = 0", hit: "update m_var set n = n + 1 where id = 7", setup: ["create table m_var (id int primary key, k varchar(20) not null, n int not null default 0)", `insert into m_var select g, 'u' || g, 0 from generate_series(1, 5000) g`, "insert into m_var values (0, 'nobody', 0)", "create index on m_var (k)", "analyze m_var"] },
    { name: "a compound index in one tenant", text: "select id from m_ten where tenant = 1 and k = $1 order by id", param: (i: number) => [String(i)], write: "update m_ten set n = n + 1 where id = 0", hit: "update m_ten set n = n + 1 where id = 7", setup: ["create table m_ten (id int primary key, tenant int not null, k int not null, n int not null default 0)", `insert into m_ten select g, 1, g, 0 from generate_series(1, 5000) g`, "insert into m_ten values (0, 1, -1, 0)", "create index on m_ten (tenant, k)", "analyze m_ten"] },
    { name: "a compound index of a text tenant and a date", text: "select id from m_day where tenant = 'a' and d = $1 and n >= 0 order by id", param: (i: number) => [new Date(Date.UTC(2020, 0, 1 + i)).toISOString().slice(0, 10)], write: "update m_day set n = n + 1 where id = 0", hit: "update m_day set n = n + 1 where id = 7", setup: ["create table m_day (id int primary key, tenant text not null, d date not null, n int not null default 0)", `insert into m_day select g, 'a', date '2020-01-01' + g, 0 from generate_series(1, 5000) g`, "insert into m_day values (0, 'a', '1999-01-01', 0)", "create index on m_day (tenant, d)", "analyze m_day"] },
  ];
  for (const shape of shapes) {
    test(`${shape.name}: a write that reaches nobody checks no read set, and one that reaches a query reruns it`, async () => {
      for (const s of shape.setup) await sql.query(s);
      const lives = await Promise.all(Array.from({ length: queries }, (_, i) => sql.watch<{ id: number }>(shape.text, shape.param(i + 1))));
      await lives[0]!.sync();
      const before = await server();
      for (let i = 0; i < 20; i++) await sql.query(shape.write);
      await lives[0]!.sync();
      const quiet = await server();
      // A run or, on the delta path, a change applied to the result held: either is the query answering a commit.
      assert.equal(quiet.reruns + quiet.deltas - before.reruns - before.deltas, 0);
      assert.ok(quiet.checks - before.checks <= 20, `${quiet.checks - before.checks} read sets checked for 20 writes that reach none`);
      await sql.query(shape.hit);
      await lives[0]!.sync();
      const hit = await server();
      assert.equal(hit.reruns + hit.deltas - quiet.reruns - quiet.deltas, 1, "the one query that read the row runs again, or takes the change");
      await Promise.all(lives.map((l) => l.close()));
    });
  }

  test("shared composite keys survive dictionary growth, removal and reuse", async () => {
    await sql.query("create table m_keys (tenant int, id text, k int, primary key (tenant,id))");
    await sql.query("create index on m_keys (k)");
    await sql.query("insert into m_keys select 1, md5(g::text), g % 100 from generate_series(1,5000) g");
    await sql.query("analyze m_keys");
    const text = "select id from m_keys where k = 1 and tenant > $1 order by id";
    const lives = await Promise.all(Array.from({ length: 17 }, (_, i) => sql.watch<{ id: string }>(text, [-i])));
    for (let round = 0; round < 8; round++) {
      await lives.splice((round * 7) % lives.length, 1)[0]!.close();
      await sql.transaction(async tx => {
        await tx.query("delete from m_keys where k = 1");
        await tx.query(`insert into m_keys select 1, md5('new-${round}-' || g), 1 from generate_series(1,100) g`);
        await tx.query("update m_keys set id = md5(id) where k = 1");
      });
      const fresh = await sql.query<{ id: string }>(text, [0]);
      for (const live of lives) {
        await live.sync();
        assert.deepEqual(live.data, [...fresh]);
      }
    }
    await Promise.all(lives.map(live => live.close()));
  });

  test("row keys of every shape stay exact through updates, key changes and deletes, in the index by key and off it", async () => {
    // Each key column type packs to its own shape: a fixed width, a text of any length, a composite longer than a key's slot holds inline (22 bytes).
    const keys = [
      { name: "int", type: "int", value: (i: number) => String(i) },
      { name: "bigint", type: "bigint", value: (i: number) => String(9_000_000_000 + i * 7) },
      { name: "uuid", type: "uuid", value: (i: number) => `00000000-0000-4000-8000-${i.toString(16).padStart(12, "0")}` },
      { name: "text", type: "text", value: (i: number) => "k".repeat(i % 9) + i },
      { name: "bytea", type: "bytea", value: (i: number) => "\\x" + (i * 2654435761 % 2 ** 32).toString(16).padStart(8, "0").repeat(1 + (i % 3)) },
      { name: "uuid and text", type: "uuid", value: (i: number) => `00000000-0000-4000-8000-${i.toString(16).padStart(12, "0")}`, second: (i: number) => "second-" + i },
    ];
    let seed = 7;
    const rand = (n: number) => ((seed = (seed * 1103515245 + 12345) % 2 ** 31), (seed >> 8) % n);
    for (const key of keys) {
      const table = "m_key_" + key.name.replace(/ /g, "_");
      const pk = key.second ? "k, k2" : "k";
      await sql.query(`create table ${table} (k ${key.type}, ${key.second ? "k2 text, " : ""}g int not null, n int not null, primary key (${pk}))`);
      await sql.query(`create index on ${table} (g)`);
      const insert = async (i: number, g: number) => sql.query(`insert into ${table} (${pk}, g, n) values ($1${key.second ? ", $4" : ""}, $2, $3)`, key.second ? [key.value(i), g, i % 10, key.second(i)] : [key.value(i), g, i % 10]);
      for (let i = 0; i < 400; i++) await insert(i, i % 20);
      await sql.query(`analyze ${table}`);
      // In the index by key: an equality on g, each group's rows shared by the queries on it with any threshold. Off it: a range with no equality.
      const statements = [
        ...Array.from({ length: 12 }, (_, i) => ({ text: `select ${pk}, n from ${table} where g = $1 and n >= $2 order by ${pk}`, params: [i % 4, i % 3] })),
        ...Array.from({ length: 4 }, (_, i) => ({ text: `select ${pk}, g from ${table} where n between $1 and $2 order by ${pk}`, params: [i, i + 2] })),
      ];
      const lives = await Promise.all(statements.map((s) => sql.watch<Record<string, unknown>>(s.text, s.params)));
      let next = 400;
      for (let round = 0; round < 40; round++) {
        const i = rand(next);
        const where = key.second ? `k = $1 and k2 = $2` : `k = $1`;
        const at = key.second ? [key.value(i), key.second(i)] : [key.value(i)];
        switch (rand(5)) {
          case 0: await sql.query(`update ${table} set n = ${rand(10)} where ${where}`, at); break;
          case 1: await sql.query(`update ${table} set g = ${rand(6)} where ${where}`, at); break;
          case 2: await sql.query(`update ${table} set k = $${at.length + 1} where ${where}`, [...at, key.value(next++)]); break;
          case 3: await sql.query(`delete from ${table} where ${where}`, at); break;
          default: await insert(next, rand(6)); next++; break;
        }
        if (round % 4 === 3)
          for (let s = 0; s < statements.length; s++) {
            await lives[s]!.sync();
            assert.deepEqual(lives[s]!.data, [...(await sql.query(statements[s]!.text, statements[s]!.params))], `${key.name}, round ${round}: ${statements[s]!.text} ${statements[s]!.params}`);
          }
      }
      await Promise.all(lives.map((l) => l.close()));
    }
  });

  test("a rerun that reads much the rows the last one did keeps their places in the index by key, for keys of every shape", async () => {
    // Every commit runs, and each result holds keys enough for its next read set to take the last one's places.
    await admin.query(`alter database ${name} set kyber.delta_path = off`);
    const keys = [
      { name: "int", type: "int", value: (i: number) => String(i) },
      { name: "text", type: "text", value: (i: number) => "k".repeat(i % 9) + i },
      { name: "long text", type: "text", value: (i: number) => (i % 5 === 0 ? "long".repeat(60) : "k") + i },
      { name: "uuid and text", type: "uuid", value: (i: number) => `00000000-0000-4000-8000-${i.toString(16).padStart(12, "0")}`, second: (i: number) => "second-" + i },
    ];
    let seed = 11;
    const rand = (n: number) => ((seed = (seed * 1103515245 + 12345) % 2 ** 31), (seed >> 8) % n);
    for (const key of keys) {
      const table = "m_again_" + key.name.replace(/ /g, "_");
      const pk = key.second ? "k, k2" : "k";
      await sql.query(`create table ${table} (k ${key.type}, ${key.second ? "k2 text, " : ""}i int not null, g int not null, n int not null, primary key (${pk}))`);
      await sql.query(`create index on ${table} (g)`);
      const row = (i: number) => (key.second ? [key.value(i), key.second(i)] : [key.value(i)]);
      const insert = (i: number, g: number) => sql.query(`insert into ${table} (${pk}, i, g, n) values (${row(i).map((_, at) => `$${at + 1}`)}, ${i}, ${g}, 0)`, row(i));
      for (let i = 0; i < 300; i++) await insert(i, i % 3);
      await sql.query(`analyze ${table}`);
      const statements = [
        ...[0, 0, 1, 2].map((g) => ({ text: `select ${pk}, n from ${table} where g = $1 order by ${pk}`, params: [g] })),
        // A page in the key's own order: what its range holds is not in the index by key, and the range moves with the rows.
        ...[0, 40].map((i) => ({ text: `select ${pk}, n from ${table} where k > $1 order by ${pk} limit 64`, params: [key.value(i)] })),
      ];
      const lives = await Promise.all(statements.map((s) => sql.watch<Record<string, unknown>>(s.text, s.params)));
      const agree = async (what: string) => {
        for (let s = 0; s < statements.length; s++) {
          await lives[s]!.sync();
          assert.deepEqual(lives[s]!.data, [...(await sql.query(statements[s]!.text, statements[s]!.params))], `${key.name}, ${what}: ${statements[s]!.text} ${statements[s]!.params}`);
        }
      };
      let next = 300;
      for (let round = 0; round < 40; round++) {
        const i = rand(next);
        switch (rand(6)) {
          case 0: await sql.query(`update ${table} set n = n + 1 where i = ${i}`); break;
          case 1: await sql.query(`update ${table} set g = ${rand(4)} where i = ${i}`); break;
          case 2: await sql.query(`update ${table} set k = $1 where i = ${i}`, [key.value(next++)]); break;
          case 3: await sql.query(`delete from ${table} where i = ${i}`); break;
          case 4: await sql.query(`update ${table} set g = ${rand(4)} where i % 11 = ${rand(11)}`); break;
          default: await insert(next++, rand(3)); break;
        }
        await agree(`round ${round}`);
      }
      // Whatever the last read set says is watched, is: a change to any row reaches each query that shows it.
      for (let m = 0; m < 4; m++) {
        await sql.query(`update ${table} set n = n + 1 where i % 4 = ${m}`);
        await agree(`every fourth row from ${m}`);
      }
      // And what it no longer says is not: the places of the queries that close are given back, and no change finds one.
      const left = lives.splice(1);
      await Promise.all(left.map((l) => l.close()));
      statements.splice(1);
      await sql.query(`update ${table} set n = n + 1, g = (g + 1) % 3`);
      await agree("every row, with one query left");
      await lives[0]!.close();
    }
    // A new index gives the statement another plan: the range that covered every key is gone, and the rows left in the result are watched by their keys.
    await sql.query("create table m_replanned (k int primary key, g int not null, n int not null)");
    await sql.query("insert into m_replanned select i, i % 30, 0 from generate_series(1, 6000) i");
    await sql.query("analyze m_replanned");
    const text = "select k, n from m_replanned where g = $1 and k > $2 order by k";
    const live = await sql.as({ settings: { enable_seqscan: "off" } }).watch<{ k: number; n: number }>(text, [0, 10]);
    await sql.query("create index on m_replanned (g, k)");
    for (const write of ["update m_replanned set n = 1 where k = 2100", "update m_replanned set g = 1 where k = 2400", "update m_replanned set g = 1 where k = 2700"]) {
      await sql.query(write);
      await live.sync();
      assert.deepEqual(live.data, [...(await sql.query(text, [0, 10]))], write);
    }
    await live.close();
    // An empty key has no bytes, alone in a read set or beside others.
    await sql.query("create table m_empty (k text primary key, g int not null, n int not null)");
    await sql.query("insert into m_empty select case when i = 0 then '' else 'k' || i end, i % 500, 0 from generate_series(0, 4999) i");
    await sql.query("create index on m_empty (g)");
    await sql.query("analyze m_empty");
    const alone = "select k, n from m_empty where k = $1";
    const beside = "select k, n from m_empty where g = $1 order by k";
    const empties = [await sql.watch<{ k: string; n: number }>(alone, [""]), await sql.watch<{ k: string; n: number }>(beside, [0])];
    for (const write of ["update m_empty set n = 1 where k = ''", "update m_empty set g = 1 where k = ''", "update m_empty set k = 'gone' where k = ''"]) {
      await sql.query(write);
      for (const [i, [text, param]] of ([[alone, ""], [beside, 0]] as const).entries()) {
        await empties[i]!.sync();
        assert.deepEqual(empties[i]!.data, [...(await sql.query(text, [param]))], `${write}: ${text}`);
      }
    }
    await Promise.all(empties.map((l) => l.close()));
    await admin.query(`alter database ${name} reset kyber.delta_path`);
  });

  test("the index by key gives its room back once the queries that grew it close, and the query left still hears its rows", async () => {
    await sql.query("create table m_room (id int primary key, owner int not null, n int not null default 0)");
    await sql.query("create index on m_room (owner)");
    await sql.query("insert into m_room select g, g / 100, 0 from generate_series(0, 30099) g");
    await sql.query("analyze m_room");
    const memory = async () => JSON.parse(((await sql.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s).memory as number;
    // The worker's walk of its contexts comes once a second.
    const settled = async () => (await sleep(1300), memory());
    const text = "select id, n from m_room where owner = $1 order by id";
    const kept = await sql.watch<{ id: number; n: number }>(text, [300]);
    const base = await settled();
    const burst = await Promise.all(Array.from({ length: 300 }, (_, i) => sql.watch<{ id: number; n: number }>(text, [i])));
    const grown = (await settled()) - base;
    await Promise.all(burst.map((l) => l.close()));
    const left = (await settled()) - base;
    assert.ok(left < grown / 8, `the worker grew by ${grown} bytes for 30,000 keys and still holds ${left} of them`);
    await sql.query("update m_room set n = n + 1 where id = 30005");
    await sql.query("delete from m_room where id = 30007");
    await kept.sync();
    assert.deepEqual(kept.data, [...(await sql.query(text, [300]))]);
    await kept.close();
  });

  test("identities under row-level security that read the same rows each hear every change to them", async () => {
    await sql.query("do $$ begin if not exists (select from pg_roles where rolname = 'm_reader') then create role m_reader nologin; end if; end $$");
    await sql.query("create table m_team (uid int, team int, primary key (uid, team))");
    await sql.query("create table m_doc (id uuid primary key, team int not null, n int not null default 0)");
    await sql.query("create index on m_doc (team)");
    await sql.query("insert into m_doc select ('00000000-0000-4000-8000-' || lpad(to_hex(g), 12, '0'))::uuid, g % 3, 0 from generate_series(1, 900) g");
    await sql.query("insert into m_team select u, u % 2 from generate_series(0, 199) u");
    await sql.query("insert into m_team select u, 2 from generate_series(0, 199, 5) u");
    await sql.query("alter table m_doc enable row level security");
    await sql.query("create policy member on m_doc using (team in (select team from m_team where uid = current_setting('app.uid')::int))");
    await sql.query("grant select on m_doc, m_team to m_reader");
    await sql.query("analyze m_doc, m_team");
    const text = "select id, n from m_doc where team = $1 order by id";
    const as = (uid: number) => sql.as({ role: "m_reader", settings: { "app.uid": String(uid) } });
    const watched = Array.from({ length: 200 }, (_, uid) => ({ uid, team: [uid % 2, 2][uid % 3 === 0 ? 1 : 0]! }));
    const lives = await Promise.all(watched.map((w) => as(w.uid).watch<{ id: string; n: number }>(text, [w.team])));
    const compare = async (what: string) => {
      for (let i = 0; i < watched.length; i += 7) {
        await lives[i]!.sync();
        assert.deepEqual(lives[i]!.data, [...(await as(watched[i]!.uid).query(text, [watched[i]!.team]))], `${what}: identity ${watched[i]!.uid}`);
      }
    };
    await compare("at first");
    await sql.query("update m_doc set n = n + 1 where team = 1 and n = 0 and id < '00000000-0000-4000-8000-000000000100'");
    await compare("an update every member of team 1 reads");
    await sql.query("delete from m_doc where id = '00000000-0000-4000-8000-000000000003'");
    await sql.query("update m_doc set team = 2 where id = '00000000-0000-4000-8000-000000000004'");
    await compare("a delete, and a row moved to another team");
    await sql.query("delete from m_team where team = 2 and uid < 100");
    await compare("members who left a team");
    await Promise.all(lives.map((l) => l.close()));
    await sql.query("drop table m_doc, m_team");
    await sql.query("drop role m_reader");
  });


  test("overlapping and empty windows survive removal of shared cuts and moves out of range", async () => {
    await sql.query("create table m_cut (id int primary key, k int, n int)");
    await sql.query("insert into m_cut select i, null, 1 from generate_series(1,1000) i");
    await sql.query("analyze m_cut");
    const text = "select id from m_cut where n > 0 and k > $1 and k <= $2 order by id";
    for (const identity of ["default", "full"]) {
      await sql.query(`alter table m_cut replica identity ${identity}`);
      const windows = await Promise.all(Array.from({ length: 97 }, async (_, i) => {
        const lo = i % 13 - 6;
        const hi = lo + i % 5 - 1;
        return { lo, hi, live: await sql.watch<{ id: number }>(text, [lo, hi]) };
      }));
      for (const k of [-6, -1, 0, 2, 5, 9, null]) {
        await sql.query("update m_cut set k = $1 where id = 1", [k]);
        for (const { lo, hi, live } of windows) {
          await live.sync();
          assert.deepEqual(live.data.map(r => r.id), k !== null && k > lo && k <= hi ? [1] : []);
        }
        for (let i = 0; i < 11; i++) await windows.splice((i * 37) % windows.length, 1)[0]!.live.close();
      }
      await Promise.all(windows.map(w => w.live.close()));
    }
  });

  test("a query that reads a table whole is reported, and one a plan change costs its precision is too", async () => {
    await sql.query("create table m_plan (id int primary key, k int not null)");
    await sql.query("insert into m_plan select g, g from generate_series(1, 5000) g");
    await sql.query("create index m_plan_k on m_plan (k)");
    await sql.query("analyze m_plan");
    const report = async () => JSON.parse(((await sql.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s) as { coarse: number; coarse_queries: { statement: string; tables: string; queries: number }[] };
    const settled = async (want: number) => {
      let state = await report();
      for (let i = 0; i < 100 && (state.coarse !== want || state.coarse_queries.reduce((n, q) => n + q.queries, 0) !== want); i++) {
        await sleep(50);
        state = await report();
      }
      return state;
    };
    const text = "select id from m_plan where k = $1 order by id";
    const coarseClient = sql.as({ settings: { "kyber.qual_capture": "off" } });
    const lives = await Promise.all([1, 2, 3].map((k) => coarseClient.watch<{ id: number }>(text, [k])));
    await lives[0]!.sync();
    assert.deepEqual((await settled(0)).coarse_queries, []);
    // An index dropped runs nothing again: the ranges its scans recorded are on the table's columns, and hold whatever the plan. On the commit ring their runs locked its pages, which go with it, so they run again, and read the table whole.
    const ring = await onRing(sql);
    await sql.query("drop index m_plan_k");
    await lives[0]!.sync();
    assert.deepEqual((await settled(ring ? 3 : 0)).coarse_queries, ring ? [{ statement: text, tables: "public.m_plan", queries: 3 }] : []);
    // Their next runs read the table whole. A grant on it reaches every query on it.
    await sql.query("grant select on m_plan to public");
    await lives[0]!.sync();
    assert.deepEqual((await settled(3)).coarse_queries, [{ statement: text, tables: "public.m_plan", queries: 3 }]);
    await sql.query("create index m_plan_k on m_plan (k)");
    await sql.query("revoke select on m_plan from public");
    await lives[0]!.sync();
    assert.deepEqual((await settled(0)).coarse_queries, []);
    await sql.query("drop index m_plan_k");
    await sql.query("grant select on m_plan to public");
    await lives[0]!.sync();
    await settled(3);
    await Promise.all(lives.map((l) => l.close()));
    assert.equal((await settled(0)).coarse, 0, "a query that ended is no longer counted");
  });

  test("fuzz: values equal under each column's operator with other bytes, every result equal to a fresh run", { skip: rounds ? false : "KYBER_ORACLE is not set" }, async () => {
    // A build without ICU lists ICU's collations and refuses to make one.
    const collation = await sql.query("create collation m_ci (provider = icu, locale = 'und-u-ks-level2', deterministic = false)").then(
      () => true,
      (e: { code?: string }) => {
        if (e.code !== "0A000") throw e;
        return false;
      },
    );
    await sql.query("create extension if not exists citext");
    await sql.query("create domain m_dom as text");
    const long = (c: string) => c.repeat(5000); // compressed inline
    const toast = (seed: number) => Array.from({ length: 3000 }, (_, i) => ((i * 7919 + seed) % 65536).toString(16)).join(""); // too long, and too random, to stay in the row
    const columns: { col: string; type: string; values: string[]; index?: string }[] = [
      { col: "t", type: "text", values: ["a", "A", "é", "e\u0301", "", " ", "a ", long("x"), long("y")] },
      { col: "h", type: "text", values: ["a", toast(1), toast(2)], index: "hash" },
      { col: "v", type: "varchar(20000)", values: ["a", "A", "é", "a ", long("x")] },
      { col: "c", type: "text collate \"C\"", values: ["a", "b", "é"] },
      ...(collation ? [{ col: "ci", type: "text collate m_ci", values: ["a", "A", "é", "É", "e\u0301"] }] : []),
      { col: "cit", type: "citext", values: ["a", "A", "é", "É"] },
      { col: "bp", type: "char(4)", values: ["a", "a ", "b"] },
      { col: "bpn", type: "bpchar", values: ["a", "a  ", "b"] },
      { col: "num", type: "numeric", values: ["1", "1.0", "1.00", "2", "NaN"] },
      { col: "by", type: "bytea", values: ["\\x00", "\\x0000", "\\xc3a9", "\\x"] },
      { col: "u", type: "uuid", values: ["00000000-0000-0000-0000-000000000001", "00000000-0000-0000-0000-000000000002"] },
      { col: "iv", type: "interval", values: ["1 day", "24 hours", "1 month", "30 days"] },
      { col: "f8", type: "float8", values: ["0", "-0", "1", "NaN"] },
      { col: "dm", type: "m_dom", values: ["a", "A"] },
      { col: "s", type: "int2", values: ["-32768", "-1", "0", "32767"] },
      { col: "b", type: "int8", values: ["-9223372036854775808", "0", "9223372036854775807"] },
      { col: "o", type: "oid", values: ["0", "4294967295"] },
      ...["date", "timestamp", "timestamptz"].map((type, i) => ({ col: "d" + i, type, values: ["-infinity", "1930-01-01", "infinity"] })),
      { col: "ten", type: "int", values: ["1", "2"] },
    ];
    await sql.query(`create table fz (id int primary key, ${columns.map((c) => `${c.col} ${c.type}`).join(", ")})`);
    for (const c of columns) await sql.query(`create index on fz using ${c.index ?? "btree"} (${c.col})`);
    // A compound index in a shared tenant over a type the index reads, and one it does not.
    await sql.query("create index on fz (ten, t)");
    await sql.query("create index on fz (ten, ci)".replace("ci", collation ? "ci" : "v"));
    // A cursor's page: a Limit over an ordered scan, whose last row bounds what it read.
    const paged = ["s", "b", "o", "d0", "d2", "u", "c", "by"];
    for (const col of paged) await sql.query(`create index on fz (${col}, id)`);
    await sql.query("create index on fz (ten, c, id)");
    await sql.query(`insert into fz (id, ${columns.map((c) => c.col).join(", ")}) select g, ${columns.map(() => "null").join(", ")} from generate_series(1, 2000) g`);
    await sql.query("analyze fz");
    const statements: { text: string; params: string[] }[] = [];
    for (const c of columns) for (const v of c.values) statements.push({ text: `select id from fz where ${c.col} = $1::${c.type.split(" ")[0]} order by id`, params: [v] });
    for (const c of columns) for (const [i, v] of c.values.entries()) {
      const op = ["<", "<=", ">", ">="][i % 4];
      statements.push({ text: `select id from fz where ${c.col} ${op} $1::${c.type.split(" ")[0]} order by id`, params: [v] });
    }
    for (const v of ["a", "é", "A"]) statements.push({ text: "select id from fz where ten = 1 and t = $1 order by id", params: [v] });
    for (const col of paged) {
      const c = columns.find((x) => x.col === col)!;
      const type = c.type.split(" ")[0];
      for (const v of c.values) {
        statements.push({ text: `select id from fz where ${col} > $1::${type} order by ${col}, id limit 3`, params: [v] });
        statements.push({ text: `select id from fz where ${col} <= $1::${type} order by ${col} desc, id desc limit 3`, params: [v] });
      }
    }
    for (const v of ["a", "b"]) statements.push({ text: "select id from fz where ten = 1 and c >= $1 order by c, id limit 2", params: [v] });
    // A row outside the query for its other column's sake, whose TOASTed value is not in the write that brings it in.
    for (const v of columns.find((c) => c.col === "h")!.values) statements.push({ text: "select id from fz where ten = 1 and h = $1 order by id", params: [v] });
    if (collation) for (const v of ["a", "A", "é"]) statements.push({ text: "select id from fz where ten = 1 and ci = $1 order by id", params: [v] });
    const lives: LiveQuery<{ id: number }[]>[] = await Promise.all(statements.map((s) => sql.watch<{ id: number }>(s.text, s.params)));
    let seed = Number(process.env.KYBER_ORACLE_SEED ?? 42);
    const rand = (n: number) => ((seed = (seed * 1103515245 + 12345) % 2 ** 31), (seed >> 8) % n);
    const compare = async (round: number) => {
      for (const l of lives) await l.sync();
      for (let i = 0; i < statements.length; i++) {
        const s = statements[i]!;
        const fresh = await sql.query<{ id: number }>(s.text, s.params);
        assert.deepEqual(lives[i]!.data, [...fresh], `round ${round}: ${s.text} with ${s.params[0]!.slice(0, 20)}`);
      }
    };
    let next = 3000;
    for (let round = 0; round < rounds; round++) {
      const c = columns[rand(columns.length)]!;
      const value = c.values[rand(c.values.length)]!;
      const id = 1 + rand(12);
      switch (rand(6)) {
        case 0: await sql.query(`insert into fz (id, ${c.col}) values (${next++}, $1::${c.type.split(" ")[0]})`, [value]); break;
        case 1: await sql.query(`update fz set ${c.col} = $1::${c.type.split(" ")[0]} where id = ${id}`, [value]); break;
        case 2: await sql.query(`update fz set ten = ${1 + rand(2)} where id = ${id}`); break; // the TOASTed values unchanged
        case 3: await sql.query(`update fz set ${c.col} = null where id = ${id}`); break;
        case 4: await sql.query(`delete from fz where id = ${id}`); await sql.query(`insert into fz (id) values (${id}) on conflict do nothing`); break;
        default: await sql.transaction(async (tx) => { await tx.query(`update fz set ${c.col} = $1::${c.type.split(" ")[0]} where id = ${id}`, [value]); await tx.query(`update fz set t = 'a' where id = ${1 + rand(12)}`); }); break;
      }
      if (round % 5 === 4) await compare(round);
    }
    await compare(rounds);
    await Promise.all(lives.map((l) => l.close()));
  });
});
