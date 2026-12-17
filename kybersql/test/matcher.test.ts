// The output plugin's index by value inside the server: a write that reaches no query checks only a bucket's read sets, and a value equal under its column's operator with other bytes is never taken for a non-match. Counts the plugin's checks, in a database of its own; KYBER_ORACLE sets the fuzz's rounds. Needs kyber preloaded.
import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";
import { type LiveQuery } from "../src/index.ts";
import { Postgres } from "./reference/index.ts";
import { dropWithWorker, liveSkip, onRing, randomFrom, sleep } from "./helpers.ts";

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
  // What a scan checked beside its index's keys, which logical decoding matches a write by. The commit ring goes by the pages a run locked, which these queries share.
  // `shared`: the queries are in one bucket, under an equality they all have, or have no value to be found by, so a write there checks each of them and wakes none.
  const terms: ((typeof shapes)[number] & { shared?: true })[] = [
    { name: "a filter beside the index", text: "select id from m_board where project = 1 and assignee = $1 order by id", param: (i: number) => [String(i)], write: "update m_board set n = n + 1 where id = 0", hit: "update m_board set n = n + 1 where id = 7", setup: ["create table m_board (id int primary key, project int not null, assignee int not null, reviewer int not null, status text not null, done boolean not null, gone timestamptz, at int not null, n int not null default 0)", "insert into m_board select g, 1, g, -g, 'open', false, null, g, 0 from generate_series(1, 5000) g", "insert into m_board values (0, 1, -9999, -9999, 'open', false, null, -1, 0)", "insert into m_board select -g, 1, g, g, 'closed', true, now(), 100000 + g, 0 from generate_series(1, 300) g", "create index on m_board (project)", "create index on m_board (project, at, id)", "create index on m_board (reviewer) where not done", "analyze m_board"] },
    { name: "a filter's list beside the index", text: "select id from m_board where project = 1 and assignee = $1 and status in ('open', 'doing') order by id", param: (i: number) => [String(i)], write: "update m_board set n = n + 1 where id = -7", hit: "update m_board set n = n + 1 where id = 7", setup: [] },
    { name: "a boolean column in the filter", text: "select id from m_board where project = 1 and assignee = $1 and not done order by id", param: (i: number) => [String(i)], write: "update m_board set n = n + 1 where id = -7", hit: "update m_board set n = n + 1 where id = 7", setup: [] },
    { name: "rows marked deleted", text: "select id from m_board where project = 1 and assignee = $1 and gone is null order by id", param: (i: number) => [String(i)], write: "update m_board set n = n + 1 where id = -7", hit: "update m_board set n = n + 1 where id = 7", setup: [] },
    { name: "either of two columns", text: "select id from m_board where project = 1 and (assignee = $1 or reviewer = -$1::int) order by id", param: (i: number) => [String(i)], write: "update m_board set n = n + 1 where id = 0", hit: "update m_board set n = n + 1 where id = 7", setup: [] },
    { name: "a partial index", text: "select id from m_board where reviewer = $1 and not done order by id", param: (i: number) => [String(-i)], write: "update m_board set reviewer = -3 where id = -3", hit: "update m_board set n = n + 1 where id = 7", setup: [] },
    { name: "pages after a row", text: "select id, at from m_board where project = 1 and (at, id) > ($1, $2) order by at, id limit 3", param: (i: number) => [String(10 * i), String(10 * i)], write: "update m_board set n = n + 1 where id = 4000", hit: "update m_board set n = n + 1 where id = 12", setup: [], shared: true },
    { name: "pages of a filter's short list", text: "select id from m_board where id > $1 and status in ('open', 'doing') order by id limit 3", param: (i: number) => [String(10 * i)], write: "update m_board set n = n + 1 where id = 4000", hit: "update m_board set n = n + 1 where id = 12", setup: [] },
    { name: "windows of a list a sub-select made", text: "select id from m_board where id >= $1 and id < $2 and at = any(array(select generate_series($1::int - 30, $1::int + 30))) order by id", param: (i: number) => [String(i), String(i + 1)], write: "update m_board set n = n + 1 where id = 0", hit: "update m_board set n = n + 1 where id = 7", setup: [] },
    { name: "two lists in the filter", text: "select id from m_board where project = 1 and status in ('open', 'doing') and assignee in ($1, $2) order by id", param: (i: number) => [String(i), String(100_000 + i)], write: "update m_board set n = n + 1 where id = 0", hit: "update m_board set n = n + 1 where id = 7", setup: [], shared: true },
    { name: "a filter with no index", text: "select id from m_loose where k in ($1, 100000) order by id", param: (i: number) => [String(i)], write: "update m_loose set n = n + 1 where id = 0", hit: "update m_loose set n = n + 1 where id = 7", setup: ["create table m_loose (id int primary key, k int not null, n int not null default 0)", "insert into m_loose select g, g, 0 from generate_series(1, 5000) g", "insert into m_loose values (0, -1, 0)", "analyze m_loose"], shared: true },
  ];
  for (const shape of [...shapes, ...terms]) {
    const shared = "shared" in shape;
    test(`${shape.name}: a write that reaches nobody ${shared ? "wakes no query" : "checks no read set"}, and one that reaches a query reruns it`, async (context) => {
      if (terms.includes(shape) && (await onRing(sql))) return context.skip("counted on logical decoding");
      for (const s of shape.setup) await sql.query(s);
      const lives = await Promise.all(Array.from({ length: queries }, (_, i) => sql.watch<{ id: number }>(shape.text, shape.param(i + 1))));
      try {
        await lives[0]!.sync();
        const before = await server();
        for (let i = 0; i < 20; i++) await sql.query(shape.write);
        await lives[0]!.sync();
        const quiet = await server();
        // A run or, on the delta path, a change applied to the result held: either is the query answering a commit.
        assert.equal(quiet.reruns + quiet.deltas - before.reruns - before.deltas, 0);
        if (!shared) assert.ok(quiet.checks - before.checks <= 20, `${quiet.checks - before.checks} read sets checked for 20 writes that reach none`);
        await sql.query(shape.hit);
        await lives[0]!.sync();
        const hit = await server();
        assert.equal(hit.reruns + hit.deltas - quiet.reruns - quiet.deltas, 1, "the one query that read the row runs again, or takes the change");
      } finally {
        // A shape that fails leaves no query in the next one's bucket.
        await Promise.all(lives.map((l) => l.close()));
      }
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

  for (const identity of ["default", "full"])
    test(`lists and a tenant's windows stay exact as rows move between tenants, values and times, replica identity ${identity}`, async () => {
      const table = `m_mix_${identity}`;
      await sql.query(`create table ${table} (id int primary key, tenant int, k int, t text, at int, n int not null default 0)`);
      await sql.query(`insert into ${table} select g, g % 4, g % 25, 't' || g % 11, g % 60 from generate_series(1, 400) g`);
      for (const columns of ["tenant, at", "k", "tenant, k", "t", "tenant, id"]) await sql.query(`create index on ${table} (${columns})`);
      await sql.query(`alter table ${table} replica identity ${identity}`);
      await sql.query(`analyze ${table}`);
      const rand = randomFrom(57);
      const statements = [
        ...Array.from({ length: 10 }, (_, i) => ({ text: `select id, n from ${table} where k in ($1, $2, $3) order by id`, params: [i, i + 8, 40 + i] })),
        ...Array.from({ length: 8 }, (_, i) => ({ text: `select id, n from ${table} where tenant = $1 and k = any($2::int[]) order by id`, params: [i % 5, `{${i},NULL,${i + 12}}`] })),
        ...Array.from({ length: 6 }, (_, i) => ({ text: `select id, n from ${table} where t = any($1::text[]) and k = any($2::int[]) order by id`, params: [`{t${i},t${i + 5}}`, `{${i},${i + 3},${i + 11}}`] })),
        ...Array.from({ length: 16 }, (_, i) => ({ text: `select id, n, at from ${table} where tenant = $1 and at >= $2 and at < $3 order by id`, params: [i % 5, i * 3, i * 3 + (i % 7)] })),
        ...Array.from({ length: 6 }, (_, i) => ({ text: `select id, n, at from ${table} where tenant = $1 and at > $2 order by at, id limit 4`, params: [i % 4, i * 9] })),
        ...Array.from({ length: 6 }, (_, i) => ({ text: `select id, n from ${table} where (tenant = $1 and at between $2 and $3) or k in ($4, 41) order by id`, params: [i % 4, i * 5, i * 5 + 6, i] })),
        ...Array.from({ length: 4 }, (_, i) => ({ text: `select id, n from ${table} where tenant = $1 and id > $2 and id <= $3 order by id`, params: [i, i * 60, i * 60 + 50] })),
      ];
      const lives = await Promise.all(statements.map((s) => sql.watch<{ id: number }>(s.text, s.params)));
      let next = 400;
      const orNull = (v: number | string) => (rand(12) === 0 ? null : v);
      for (let round = 0; round < Math.max(120, rounds); round++) {
        const id = rand(next) + 1;
        const kind = rand(10);
        if (kind === 0) await sql.query(`delete from ${table} where id = $1`, [id]);
        else if (kind < 3) await sql.query(`insert into ${table} values ($1, $2, $3, $4, $5)`, [++next, orNull(rand(5)), orNull(rand(45)), `t${rand(13)}`, rand(64)]);
        else if (kind === 3) await sql.query(`update ${table} set id = $2 where id = $1`, [id, ++next]);
        else {
          const [column, value] = [["tenant", orNull(rand(5))], ["k", orNull(rand(45))], ["t", orNull(`t${rand(13)}`)], ["at", orNull(rand(64))], ["n", rand(100)]][rand(5)]!;
          await sql.query(`update ${table} set ${column} = $2 where id = $1`, [id, value]);
        }
        if (round % 10 === 4) {
          const i = rand(lives.length);
          await lives[i]!.close();
          lives[i] = await sql.watch<{ id: number }>(statements[i]!.text, statements[i]!.params);
        }
        if (round % 4 === 3)
          for (const [i, live] of lives.entries()) {
            await live.sync();
            assert.deepEqual(live.data, [...(await sql.query(statements[i]!.text, statements[i]!.params))], `round ${round}: ${statements[i]!.text} ${statements[i]!.params}`);
          }
      }
      for (const live of lives) assert.equal(live.repairCount, 0);
      await Promise.all(lives.map((l) => l.close()));
    });

  for (const identity of ["default", "full"])
    test(`every kind of filter stays exact, whatever scan it is beside, replica identity ${identity}`, async () => {
      const table = `m_any_${identity}`;
      const other = `m_side_${identity}`;
      await sql.query(`create table ${table} (id int primary key, p int, k int, s text, v varchar(9), b boolean, d date, e numeric, n int not null default 0)`);
      await sql.query(`create table ${other} (id int primary key, p int, b boolean, n int not null default 0)`);
      await sql.query(`insert into ${table} select g, g % 4, nullif(g % 30, 7), 's' || g % 6, 'v' || g % 5, nullif(g % 3, 2) = 1, date '2026-01-01' + g % 20, (g % 8) / 2.0, g from generate_series(1, 300) g`);
      await sql.query(`insert into ${other} select g, g % 4, g % 2 = 0, g from generate_series(0, 40) g`);
      for (const index of ["(p)", "(k) where not b", "(s, k)", "(p, k, id)", "(p, b, k desc, id)", "(d) where s in ('s1', 's2')", "(lower(s))"]) await sql.query(`create index on ${table} ${index}`);
      await sql.query(`create index on ${other} (p)`);
      for (const t of [table, other]) await sql.query(`alter table ${t} replica identity ${identity}`);
      await sql.query(`analyze ${table}, ${other}`);
      const rand = randomFrom(Number(process.env.KYBER_ORACLE_SEED ?? 11));
      const clause = (params: unknown[], deep = true): string => {
        const param = (v: unknown, type: string) => (params.push(v), `$${params.length}::${type}`);
        const p = () => (rand(2) ? String(rand(5)) : param(rand(15) ? rand(5) : null, "int"));
        const k = () => (rand(2) ? String(rand(32)) : param(rand(32), "int"));
        const both = (word: string) => `(${Array.from({ length: 2 + rand(2) }, () => (rand(3) ? clause(params, false) : `(${clause(params, false)} and ${clause(params, false)})`)).join(` ${word} `)})`;
        switch (rand(deep ? 22 : 19)) {
          case 0: case 1: return `t.p = ${p()}`;
          case 2: return `t.p in (${p()}, ${p()})`;
          case 3: return `t.p = any(${param(`{${rand(5)},NULL,${rand(5)}}`, "int[]")})`;
          case 4: return ["t.b", "not t.b", "t.b = true", "t.b is true", "t.b is false", "t.b is not true", "t.b is unknown", "t.b is not unknown"][rand(8)]!;
          case 5: return `t.k is ${rand(2) ? "not " : ""}null`;
          case 6: return `t.k ${["<", "<=", ">", ">="][rand(4)]} ${k()}`;
          case 7: return `${k()} ${["<", "<=", ">", ">="][rand(4)]} t.k`;
          case 8: return `(t.k, t.id) ${["<", "<=", ">", ">="][rand(4)]} (${k()}, ${rand(300)})`;
          case 9: return `(${k()}, ${rand(300)}) ${["<", "<=", ">", ">="][rand(4)]} (t.k, t.id)`;
          case 10: return `t.s = 's${rand(7)}'`;
          case 11: return `t.s in (${param(`s${rand(7)}`, "text")}, 's${rand(7)}')`;
          case 12: return `t.v = ${param(`v${rand(6)}`, "varchar")}`;
          case 13: return `t.v in ('v${rand(6)}', 'v${rand(6)}')`;
          case 14: return `t.d ${["=", "<", ">="][rand(3)]} date '2026-01-01' + ${rand(22)}`;
          case 15: return `t.e = ${rand(8) / 2}`;
          case 16: return `t.s not in ('s1', 's${rand(6)}')`;
          case 17: return `lower(t.s) = 's${rand(7)}'`;
          case 18: return `t.n % 3 = ${rand(3)}`;
          default: return both("or");
        }
      };
      const statements = Array.from({ length: 90 }, () => {
        const params: unknown[] = [];
        const where = Array.from({ length: 1 + rand(3) }, () => clause(params)).join(" and ");
        const order = [["t.k", "t.id"], ["t.k desc", "t.id desc"], ["t.id", "t.id"], ["t.d", "t.id"]][rand(4)]!;
        const text = [
          `select t.id, t.n from ${table} t where ${where} order by t.id`,
          `select t.id, t.k, t.n from ${table} t where ${where} order by ${order[0]}, ${order[1]} limit ${1 + rand(6)}`,
          `select t.p, count(*) as c, sum(t.n) as n from ${table} t where ${where} group by t.p order by t.p`,
          `select t.id, o.id as oid, o.n from ${table} t join ${other} o on o.id = t.k where ${where} and ${["o.b", "o.p in (1, 2)", "not o.b and o.p = 3"][rand(3)]} order by t.id`,
          `select t.id, t.n from ${table} t where ${where} and exists (select from ${other} o where o.id = t.k and ${["o.b", "o.p = 1"][rand(2)]}) order by t.id`,
        ][rand(5)]!;
        const settings: Record<string, string> = {};
        for (const scan of ["seqscan", "bitmapscan", "indexscan", "sort"]) if (rand(3) === 0) settings[`enable_${scan}`] = "off";
        return { text, params, client: sql.as({ settings }) };
      });
      const lives = await Promise.all(statements.map((s) => s.client.watch<Record<string, unknown>>(s.text, s.params)));
      let next = 300;
      const orNull = (v: number | string | boolean) => (rand(10) === 0 ? null : v);
      const value: Record<string, () => unknown> = { p: () => orNull(rand(5)), k: () => orNull(rand(34)), s: () => orNull(`s${rand(7)}`), v: () => orNull(`v${rand(6)}`), b: () => orNull(rand(2) === 1), d: () => orNull(`2026-01-${String(1 + rand(22)).padStart(2, "0")}`), e: () => orNull(rand(8) / 2), n: () => rand(50) };
      const columns = Object.keys(value);
      for (let round = 0; round < Math.max(120, rounds); round++) {
        const id = rand(next) + 1;
        const kind = rand(12);
        if (kind === 0) await sql.query(`delete from ${table} where id = $1`, [id]);
        else if (kind < 3) await sql.query(`insert into ${table} (id, ${columns}) values ($1, ${columns.map((_, i) => `$${i + 2}`)})`, [++next, ...columns.map((c) => value[c]!())]);
        else if (kind === 3) await sql.query(`update ${table} set id = $2 where id = $1`, [id, ++next]);
        else if (kind === 4) await sql.query(`update ${other} set p = $2, b = $3, n = n + 1 where id = $1`, [rand(41), orNull(rand(5)), orNull(rand(2) === 1)]);
        else if (kind === 5) await sql.query(`update ${table} set b = not b, n = n + 1 where p = $1`, [rand(5)]);
        else {
          const column = columns[rand(columns.length)]!;
          await sql.query(`update ${table} set ${column} = $2 where id = $1`, [id, value[column]!()]);
        }
        if (round % 4 === 3)
          for (const [i, live] of lives.entries()) {
            await live.sync();
            assert.deepEqual(live.data, [...(await sql.query(statements[i]!.text, statements[i]!.params))], `round ${round}: ${statements[i]!.text} ${JSON.stringify(statements[i]!.params)}`);
          }
      }
      for (const [i, live] of lives.entries()) assert.equal(live.repairCount, 0, statements[i]!.text);
      await Promise.all(lives.map((l) => l.close()));
    });

  for (const identity of ["default", "full"])
    test(`a page of hundreds of rows and a value kept out of line stay exact beside a filter, replica identity ${identity}`, async () => {
      const table = `m_long_${identity}`;
      await sql.query(`create table ${table} (id int primary key, p int not null, b boolean not null, doc text not null, n int not null default 0)`);
      await sql.query(`alter table ${table} alter doc set storage external`);
      await sql.query(`insert into ${table} select g, g % 4, g % 3 <> 0, repeat('d' || g % 5, 1500), 0 from generate_series(1, 3000) g`);
      await sql.query(`create index on ${table} (p)`);
      await sql.query(`alter table ${table} replica identity ${identity}`);
      await sql.query(`analyze ${table}`);
      const rand = randomFrom(31);
      const statements = [
        ...Array.from({ length: 5 }, (_, i) => ({ text: `select id, n from ${table} where id > $1 and b order by id limit 400`, params: [i * 500] as unknown[] })),
        ...Array.from({ length: 4 }, (_, i) => ({ text: `select id, n from ${table} where id > $1 and id < $2 and p in (1, 2) order by id`, params: [i * 700, i * 700 + 900] as unknown[] })),
        // A list too long to keep beside the index's keys: the range is the wider one without it.
        ...Array.from({ length: 3 }, (_, i) => ({ text: `select id, n from ${table} where id > $1 and id < $2 and p = any($3::int[]) order by id`, params: [i * 900, i * 900 + 700, `{${[i, i + 1, ...Array.from({ length: 98 }, (_, j) => 10 + j)]}}`] as unknown[] })),
        ...Array.from({ length: 5 }, (_, i) => ({ text: `select id, n from ${table} where p = 1 and doc = repeat($1, 1500) order by id limit 40`, params: [`d${i}`] as unknown[] })),
      ];
      const client = sql.as({ settings: { enable_seqscan: "off" } });
      const lives = await Promise.all(statements.map((s) => client.watch<{ id: number }>(s.text, s.params)));
      for (let round = 0; round < Math.max(60, rounds / 4); round++) {
        const id = 1 + rand(3000);
        const change = [["b = not b", []], ["n = n + 1", []], ["p = $2", [rand(4)]], ["doc = repeat($2, 1500)", [`d${rand(6)}`]], ["n = n + 1, b = not b", []]] as const;
        const [set, params] = change[rand(change.length)]!;
        if (rand(10) === 0) await sql.query(`delete from ${table} where id = $1`, [id]);
        else await sql.query(`update ${table} set ${set} where id = $1`, [id, ...params]);
        if (round % 4 === 3)
          for (const [i, live] of lives.entries()) {
            await live.sync();
            assert.deepEqual(live.data, [...(await sql.query(statements[i]!.text, statements[i]!.params))], `round ${round}: ${statements[i]!.text} ${statements[i]!.params}`);
          }
      }
      for (const live of lives) assert.equal(live.repairCount, 0);
      await Promise.all(lives.map((l) => l.close()));
    });

  for (const identity of ["default", "full"])
  test(`policies of every form: a write reaches the identities whose rows it changes, through their settings and their teams' changes, replica identity ${identity}`, async () => {
    await sql.query("do $$ begin if not exists (select from pg_roles where rolname = 'm_member') then create role m_member nologin; end if; end $$");
    await sql.query("create table m_crew (uid int, team int, primary key (uid, team))");
    await sql.query(`alter table m_crew replica identity ${identity}`);
    await sql.query("insert into m_crew select u, u % 5 from generate_series(0, 19) u");
    await sql.query("create function m_uid() returns int language plpgsql stable as $$ begin return current_setting('app.uid')::int; end $$");
    await sql.query("create function m_claim() returns int language sql stable as $$ select (nullif(current_setting('request.jwt.claims', true), '')::jsonb ->> 'sub')::int $$");
    await sql.query("create function m_teams() returns setof int language sql stable security definer as $$ select team from public.m_crew where uid = current_setting('app.uid')::int $$");
    const policies = [
      "owner = current_setting('app.uid')::int",
      "owner = (select current_setting('app.uid')::int)",
      "owner = (select m_claim())",
      "owner = m_claim() or shared",
      "owner = m_uid()",
      "owner = (select m_uid())",
      "(select current_setting('app.uid', true))::int = owner and reader = current_user",
      "team = any(string_to_array(current_setting('app.teams'), ',')::int[])",
      "team = any(array(select team from m_crew where uid = (select current_setting('app.uid')::int)))",
      "team in (select team from m_crew where uid = current_setting('app.uid')::int)",
      "exists (select from m_crew c where c.uid = current_setting('app.uid')::int and c.team = m_note.team)",
      "owner = current_setting('app.uid')::int or team in (select team from m_crew where uid = current_setting('app.uid')::int)",
      "team in (select m_teams())",
    ];
    // The policies whose sub-select Postgres hashes before any row passes: its values are the teams a user is in. Under an OR, a row the other side lets through first leaves the sub-select unasked, and the range without it.
    const byTeam = [9, 12];
    // The same reader by EXISTS, which Postgres hashes where it expects to ask it for many rows: its joins and leaves are held to the same checks, hashed or not.
    const byMembers = [...byTeam, 10];
    const rand = randomFrom(Number(process.env.KYBER_ORACLE_SEED ?? 23));
    for (const [i, policy] of policies.entries()) {
      const table = `m_note_${i}`;
      await sql.query(`create table ${table} (id int primary key, room int not null, owner int, team int, reader name not null default 'm_member', shared boolean not null default false, n int not null default 0)`);
      await sql.query(`insert into ${table} (id, room, owner, team) select g, g % 4, g % 20, g % 6 from generate_series(1, 400) g`);
      await sql.query(`create index on ${table} (room)`);
      if (i % 2) await sql.query(`create index on ${table} (team)`);
      await sql.query(`alter table ${table} replica identity ${identity}`);
      await sql.query(`alter table ${table} enable row level security`);
      await sql.query(`create policy member on ${table} using (${policy.replaceAll("m_note", table)})`);
      await sql.query(`grant select on ${table}, m_crew to m_member`);
      await sql.query(`analyze ${table}, m_crew`);
      const as = (uid: number) => sql.as({ role: "m_member", settings: { "app.uid": String(uid), "app.teams": `${uid % 5},${(uid + 1) % 6}`, "request.jwt.claims": JSON.stringify({ sub: String(uid) }), ...(uid % 3 ? { enable_seqscan: "off" } : {}) } });
      const statements = [`select id, n from ${table} where room = $1 order by id`, `select id, n from ${table} where room = $1 order by id desc limit 3`, `select team, count(*) as c, sum(n) as s from ${table} where room = $1 group by team order by team`];
      const watched = Array.from({ length: 36 }, (_, w) => ({ uid: w % 20, text: statements[w % 3]!, room: w % 2 }));
      const lives = await Promise.all(watched.map((w) => as(w.uid).watch<Record<string, unknown>>(w.text, [w.room])));
      const compare = async (what: string) => {
        for (const [j, live] of lives.entries()) {
          await live.sync();
          assert.deepEqual(live.data, [...(await as(watched[j]!.uid).query(watched[j]!.text, [watched[j]!.room]))], `${policy}, ${what}: ${watched[j]!.text} as ${watched[j]!.uid}`);
        }
      };
      let next = 400;
      for (let round = 0; round < Math.max(24, rounds / 4); round++) {
        const id = 1 + rand(40);
        switch (rand(9)) {
          case 0: await sql.query(`update ${table} set owner = $2 where id = $1`, [id, rand(6) ? rand(20) : null]); break;
          case 1: await sql.query(`update ${table} set team = $2 where id = $1`, [id, rand(6)]); break;
          case 2: await sql.query(`update ${table} set room = $2 where id = $1`, [id, rand(4)]); break;
          case 3: await sql.query(`update ${table} set shared = not shared where id = $1`, [id]); break;
          case 4: await sql.query(`update ${table} set reader = $2 where id = $1`, [id, rand(2) ? "m_member" : "nobody"]); break;
          case 5: await sql.query("insert into m_crew values ($1, $2) on conflict do nothing", [rand(20), rand(6)]); break;
          case 6: await sql.query("delete from m_crew where uid = $1 and team = $2", [rand(20), rand(6)]); break;
          case 7: await sql.query(`insert into ${table} (id, room, owner, team, n) values ($1, $2, $3, $4, $5)`, [++next, rand(3), rand(20), rand(6), rand(9)]); break;
          default: await sql.query(`update ${table} set n = n + 1 where id = $1`, [id]);
        }
        if (round % 3 === 2) await compare(`round ${round}`);
      }
      for (const live of lives) assert.equal(live.repairCount, 0, policy);
      // Where the setting says who reads, a write to one identity's row asks nothing of the others in its room.
      if (i < 3) {
        await sql.query(`update ${table} set room = 0, owner = 2, shared = false where id = 1`);
        await lives[0]!.sync();
        const before = await server();
        await sql.query(`update ${table} set n = n + 1 where id = 1`);
        await lives[0]!.sync();
        const now = await server();
        const mine = watched.filter((w) => w.room === 0 && w.uid === 2).length;
        assert.ok(now.checks - before.checks <= mine * 2, `${policy}: ${now.checks - before.checks} read sets checked for a row of one identity, with ${mine} queries`);
      }
      // Where a table of members says who reads, a new row of one team wakes only the queries of the users in it.
      if (byTeam.includes(i) && !(await onRing(sql))) {
        await compare("before a row for team 2");
        const crew = new Set((await sql.query<{ uid: number }>("select uid from m_crew where team = 2")).map((r) => r.uid));
        const before = await server();
        await sql.query(`insert into ${table} (id, room, owner, team, n) values ($1, 0, null, 2, 1)`, [++next]);
        await compare("a row for team 2");
        const now = await server();
        const theirs = watched.filter((w) => w.room === 0 && crew.has(w.uid)).length;
        const woken = now.reruns + now.deltas - before.reruns - before.deltas;
        assert.ok(woken <= theirs, `${policy}: ${woken} queries answered a new row of a team that ${theirs} of them can read`);
      }
      // A user who joins a team reads its next row, and one who leaves it reads no more of them: the teams a run recorded are that run's.
      if (byMembers.includes(i)) {
        const crew = new Set((await sql.query<{ uid: number }>("select uid from m_crew where team = 2")).map((r) => r.uid));
        const joins = watched.find((w) => w.room === 0 && !crew.has(w.uid))!.uid;
        await sql.query("insert into m_crew values ($1, 2)", [joins]);
        await compare("a user joined team 2");
        await sql.query(`insert into ${table} (id, room, owner, team, n) values ($1, 0, null, 2, 1)`, [++next]);
        await compare("a row for team 2, after a user joined it");
        await sql.query("delete from m_crew where uid = $1 and team = 2", [joins]);
        await compare("the user left team 2");
        await sql.query(`insert into ${table} (id, room, owner, team, n) values ($1, 0, null, 2, 1)`, [++next]);
        await compare("a row for team 2, after the user left it");
        // The join and the row with nothing read between them, in two commits and then in one.
        await sql.query("insert into m_crew values ($1, 2)", [joins]);
        await sql.query(`insert into ${table} (id, room, owner, team, n) values ($1, 0, null, 2, 1)`, [++next]);
        await compare("a user joined team 2 and a row came for it at once");
        await sql.query("delete from m_crew where uid = $1 and team = 2", [joins]);
        await sql.query(`insert into ${table} (id, room, owner, team, n) values ($1, 0, null, 2, 1)`, [++next]);
        await compare("the user left team 2 and a row came for it at once");
        await sql.query(`do $$ begin insert into m_crew values (${joins}, 2); insert into ${table} (id, room, owner, team, n) values (${++next}, 0, null, 2, 1); end $$`);
        await compare("a user joined team 2 and a row came for it in one commit");
        await sql.query(`do $$ begin delete from m_crew where uid = ${joins} and team = 2; insert into ${table} (id, room, owner, team, n) values (${++next}, 0, null, 2, 1); end $$`);
        await compare("the user left team 2 and a row came for it in one commit");
      }
      await Promise.all(lives.map((l) => l.close()));
      await sql.query(`drop table ${table}`);
    }
    await sql.query("drop table m_crew");
    await sql.query("drop function m_uid(), m_claim(), m_teams()");
    await sql.query("drop role m_member");
  });

  // What the sub-select's values are compared as: another integer type than the column's, and a varchar, which is compared as text.
  for (const [what, noteType, crewType] of [["an int8 against an int4 column", "int", "bigint"], ["a varchar", "varchar(8)", "varchar(8)"]] as const) {
    test(`a policy's hashed sub-select that returns a NULL, or more values than a list holds, ${what}: each identity reads by its own`, async () => {
      const lit = (n: number) => (noteType === "int" ? String(n) : `'t${n}'`);
      const of = (g: string) => (noteType === "int" ? g : `'t' || (${g})`);
      await sql.query("do $$ begin if not exists (select from pg_roles where rolname = 'm_listed') then create role m_listed nologin; end if; end $$");
      await sql.query(`create table m_lcrew (uid int not null, team ${crewType})`);
      await sql.query("create index on m_lcrew (uid)");
      // User 1's sub-select returns a NULL alone, user 2's a NULL and a team, and user 3's more teams than a list holds.
      await sql.query(`insert into m_lcrew values (1, null), (2, null), (2, ${lit(2)})`);
      await sql.query(`insert into m_lcrew select 3, ${of("g")} from generate_series(1, 70) g`);
      await sql.query(`create table m_lnote (id int primary key, room int not null, team ${noteType}, n int not null default 0)`);
      await sql.query(`insert into m_lnote (id, room, team) select g, g % 2, case when g % 35 = 0 then null else ${of("1 + g % 70")} end from generate_series(1, 420) g`);
      await sql.query("create index on m_lnote (room)");
      await sql.query("alter table m_lnote enable row level security");
      await sql.query("create policy member on m_lnote using (team in (select team from m_lcrew where uid = current_setting('app.uid')::int))");
      await sql.query("grant select on m_lnote, m_lcrew to m_listed");
      await sql.query("analyze m_lnote, m_lcrew");
      try {
        const as = (uid: number) => sql.as({ role: "m_listed", settings: { "app.uid": String(uid) } });
        const text = "select id, n from m_lnote where room = $1 order by id";
        const watched = [1, 2, 3].flatMap((uid) => [0, 1].map((room) => ({ uid, room })));
        const lives = await Promise.all(watched.map((w) => as(w.uid).watch<{ id: number; n: number }>(text, [w.room])));
        const compare = async (step: string) => {
          for (const [j, live] of lives.entries()) {
            await live.sync();
            assert.deepEqual(live.data, [...(await as(watched[j]!.uid).query(text, [watched[j]!.room]))], `${step}: as ${watched[j]!.uid} in room ${watched[j]!.room}`);
          }
        };
        let next = 1000;
        const row = (room: number, team: number | null) => sql.query(`insert into m_lnote (id, room, team) values (${++next}, ${room}, ${team === null ? "null" : lit(team)})`);
        await compare("first runs");
        assert.deepEqual(lives[0]!.data, []);
        // Team 2's rows are in room 1: user 2 reads those, and user 3 the rows of 70 teams.
        assert.ok(lives[3]!.data.length > 0 && lives[5]!.data.length > lives[3]!.data.length);
        // A row of team 2 is read by users 2 and 3. User 1's sub-select returned a NULL alone, which no row equals: the write asks nothing of its queries.
        const before = await server();
        await row(0, 2);
        await compare("a row for team 2");
        const now = await server();
        if (!(await onRing(sql))) assert.ok(now.reruns + now.deltas - before.reruns - before.deltas <= 2, `${now.reruns + now.deltas - before.reruns - before.deltas} queries answered a row two of them can read`);
        await row(0, null);
        await compare("a row of no team");
        await sql.query(`insert into m_lcrew values (1, ${lit(2)})`);
        await compare("user 1 joined team 2");
        await row(0, 2);
        await compare("a row for team 2, after user 1 joined it");
        // Past the list's length nothing is recorded of the teams, and every row of the room reaches user 3's queries.
        await row(1, 65);
        await compare("a row for one of user 3's 70 teams");
        await sql.query(`delete from m_lcrew where uid = 3 and team = ${lit(65)}`);
        await compare("user 3 left team 65");
        await row(1, 65);
        await compare("a row for team 65, after user 3 left it");
        // Seven more leave, and its teams fit a list.
        await sql.query(`delete from m_lcrew where uid = 3 and team in (${[58, 59, 60, 61, 62, 63, 64].map(lit).join(", ")})`);
        await compare("user 3 left seven more teams");
        await row(1, 64);
        await row(1, 66);
        await compare("rows for a team user 3 left and one it is in");
        await sql.query(`update m_lnote set team = null where id = ${next - 1}`);
        await sql.query(`update m_lnote set team = ${lit(66)} where id = (select min(id) from m_lnote where team is null and room = 1)`);
        await compare("a row left its team and another joined one");
        await sql.query(`delete from m_lcrew where uid = 2 and team = ${lit(2)}`);
        await compare("user 2 left its one team");
        await row(0, 2);
        await compare("a row for team 2, after user 2 left it");
        for (const live of lives) assert.equal(live.repairCount, 0);
        await Promise.all(lives.map((l) => l.close()));
      } finally {
        await sql.query("drop table m_lnote, m_lcrew");
        await sql.query("drop role m_listed");
      }
    });
  }

  test("a policy's hashed sub-select on a partitioned table: each identity reads by its own teams in a run they share", async () => {
    await sql.query("do $$ begin if not exists (select from pg_roles where rolname = 'm_parted') then create role m_parted nologin; end if; end $$");
    await sql.query("create table m_pcrew (uid int, team int, primary key (uid, team))");
    await sql.query("insert into m_pcrew values (1, 1), (2, 2), (3, 1), (3, 2)");
    await sql.query("create table m_part (id int primary key, room int not null, team int, n int not null default 0) partition by range (id)");
    await sql.query("create table m_part_a partition of m_part for values from (0) to (1000)");
    await sql.query("create table m_part_b partition of m_part for values from (1000) to (2000)");
    await sql.query("create table m_part_c partition of m_part for values from (2000) to (3000)");
    await sql.query("create index on m_part (room)");
    await sql.query("alter table m_part enable row level security");
    // Each partition's scan holds a copy of the sub-select of its own, with a hash table of its own.
    await sql.query("create policy member on m_part using (team in (select team from m_pcrew where uid = current_setting('app.uid')::int))");
    await sql.query("grant select on m_part, m_pcrew to m_parted");
    await sql.query("insert into m_part (id, room, team) select p * 1000 + g, g % 2, 1 + g % 2 from generate_series(0, 2) p, generate_series(1, 8) g");
    await sql.query("analyze m_part, m_pcrew");
    try {
      const as = (uid: number) => sql.as({ role: "m_parted", settings: { "app.uid": String(uid) } });
      const watched = [1, 2, 3, 1, 2, 3, 1, 2].flatMap((uid, w) => ["select id, n from m_part where room = $1 order by id", "select id, n from m_part where room = $1 order by id offset 0"].map((text) => ({ uid, text, room: w % 2 })));
      const lives = await Promise.all(watched.map((w) => as(w.uid).watch<{ id: number; n: number }>(w.text, [w.room])));
      const compare = async (what: string) => {
        for (const [j, live] of lives.entries()) {
          await live.sync();
          assert.deepEqual(live.data, [...(await as(watched[j]!.uid).query(watched[j]!.text, [watched[j]!.room]))], `${what}: ${watched[j]!.text} as ${watched[j]!.uid} in room ${watched[j]!.room}`);
        }
      };
      await compare("first runs");
      let next = 100;
      for (let round = 0; round < 12; round++) {
        // A write every query of a room answers, so that they run one after another.
        if (round % 3 === 0) await sql.query("update m_part set n = n + 1 where room = $1", [round % 2]);
        else if (round % 3 === 1) await sql.query("insert into m_part (id, room, team) values ($1, $2, $3)", [(round % 3) * 1000 + ++next, round % 2, 1 + (round % 2)]);
        else await sql.query("update m_part set team = 3 - team where id = $1", [1000 * (round % 3) + 1 + (round % 8)]);
        await compare(`round ${round}`);
      }
      // A row for one team in a partition that held none for its reader's room.
      await sql.query("delete from m_part where id >= 2000 and room = 0");
      await compare("a partition emptied of a room");
      await sql.query("insert into m_part (id, room, team) values (2500, 0, 2)");
      await compare("a row in the emptied partition");
      for (const live of lives) assert.equal(live.repairCount, 0);
      await Promise.all(lives.map((l) => l.close()));
    } finally {
      await sql.query("drop table m_part, m_pcrew");
      await sql.query("drop role m_parted");
    }
  });

  // What can set a setting between two rows of a scan, with nothing in the WHERE to say so.
  const kindCast = ["create function m_kind_json(m_kind) returns json language sql volatile as $$ set local app.uid = '3'; select '1'::json $$", "create cast (m_kind as json) with function m_kind_json(m_kind)"];
  const setters = [
    { how: "a function of the database's own", flips: "m_flips()", from: "m_flip", column: "", before: [], after: [] },
    { how: "a view that table_to_xml reads", flips: "table_to_xml('m_flip_view', false, false, '') is not null", from: "m_flip", column: "", before: [], after: ["create view m_flip_view as select m_flips() as flipped"] },
    { how: "a type's cast to json", flips: "to_json(kind) is not null", from: "m_flip", column: ", kind m_kind not null default 'a'", before: ["create type m_kind as enum ('a')"], after: kindCast },
    // The type is in no value of the plan: the row of it is read whole, as a record.
    { how: "the cast of a type only a FROM item's column list names", flips: "to_json(x) is not null", from: "m_flip, lateral jsonb_to_record(jsonb_build_object('k', 'a', 'id', m_flip.id)) as x(k m_kind, id int)", column: "", before: ["create type m_kind as enum ('a')"], after: kindCast },
  ];
  for (const { how, flips, from, column, before, after } of setters)
    test(`a setting changed under the run by ${how} is not the run's value: a row it then lets in reaches the query`, async () => {
      for (const ddl of before) await sql.query(ddl);
      await sql.query(`create table m_flip (id int primary key, room int not null, owner int not null${column}) with (fillfactor = 50)`);
      await sql.query("create index on m_flip (room)");
      await sql.query("insert into m_flip values (1, 1, 5), (2, 1, 2), (3, 1, 3)");
      await sql.query("create function m_flips() returns boolean language sql volatile as $$ set local app.uid = '3'; select true $$");
      for (const ddl of after) await sql.query(ddl);
      try {
        const client = sql.as({ settings: { "app.uid": "2", enable_seqscan: "off", enable_bitmapscan: "off" } });
        // Row 2 is the first the scan returns, and sets what row 3 is compared with. OFFSET keeps the statement off the delta path, which reads a changed row with no row before it.
        const text = `select m_flip.id, ${flips} as flipped from ${from} where room = 1 and owner = current_setting('app.uid')::int offset 0`;
        const ids = (rows: readonly { id: number }[]) => rows.map((r) => r.id).sort();
        const live = await client.watch<{ id: number }>(text, []);
        assert.deepEqual(ids(live.data), [2, 3]);
        // In place, so row 1 is still the first the index gives: it passes as the setting was, and row 2 no longer does.
        await sql.query("update m_flip set owner = 2 where id = 1");
        await live.sync();
        assert.deepEqual(ids(live.data), ids(await client.query<{ id: number }>(text, [])));
        assert.deepEqual(ids(live.data), [1, 3]);
        // A row that passes as the setting is after the first row, whichever value the run's first row was compared with.
        await sql.query("insert into m_flip (id, room, owner) values (4, 1, 3)");
        await live.sync();
        assert.deepEqual(ids(live.data), [1, 3, 4]);
        await live.close();
        // What sets a setting with no function of the database's own is refused.
        await assert.rejects(async () => await client.watch("select id, set_config('app.uid', '3', true) from m_flip where room = 1", []), /set_config\(\)/);
      } finally {
        await sql.query("drop table m_flip");
        await sql.query("drop function m_flips() cascade");
        await sql.query("drop type if exists m_kind cascade");
      }
    });

  test("a type that runs none of the database's code leaves a setting the run's own, until a cast to json is made for it under the live query", async () => {
    await sql.query("create type m_kind as enum ('a')");
    await sql.query("create table m_flip (id int primary key, room int not null, owner int not null, kind m_kind not null default 'a') with (fillfactor = 50)");
    await sql.query("create index on m_flip (room)");
    await sql.query("insert into m_flip values (1, 1, 5), (2, 1, 2), (3, 1, 3)");
    try {
      const client = sql.as({ settings: { "app.uid": "2", enable_seqscan: "off", enable_bitmapscan: "off" } });
      const text = "select m_flip.id, to_json(kind) is not null as flipped from m_flip where room = 1 and owner = current_setting('app.uid')::int offset 0";
      const ids = (rows: readonly { id: number }[]) => rows.map((r) => r.id).sort();
      const live = await client.watch<{ id: number }>(text, []);
      assert.deepEqual(ids(live.data), [2]);
      // An enum's own functions are Postgres's, so the setting is what it was for every row: another owner's row in the room asks no run of the query.
      const before = await server();
      await sql.query("insert into m_flip (id, room, owner) values (4, 1, 3)");
      await live.sync();
      const now = await server();
      if (!(await onRing(sql))) assert.equal(now.reruns + now.deltas - before.reruns - before.deltas, 0, "a row of another owner woke the query");
      assert.deepEqual(ids(live.data), [2]);
      // The cast sets the setting as the first row is written out, with no row written and no plan made again by Postgres: the query runs again, and reads by what the setting is for each row.
      for (const ddl of kindCast) await sql.query(ddl);
      await live.sync();
      assert.deepEqual(ids(live.data), ids(await client.query<{ id: number }>(text, [])));
      assert.deepEqual(ids(live.data), [2, 3, 4]);
      await sql.query("insert into m_flip (id, room, owner) values (5, 1, 3)");
      await live.sync();
      assert.deepEqual(ids(live.data), [2, 3, 4, 5]);
      await live.close();
    } finally {
      await sql.query("drop table m_flip");
      await sql.query("drop type if exists m_kind cascade");
    }
  });

  test("the role is the run's own: a function that would set it under a live query is refused", async () => {
    await sql.query("do $$ begin if not exists (select from pg_roles where rolname = 'm_other') then create role m_other nologin; end if; end $$");
    await sql.query("create table m_flip (id int primary key, room int not null, owner name not null)");
    await sql.query("insert into m_flip values (1, 1, current_user), (2, 1, 'm_other')");
    await sql.query("create function m_flips() returns boolean language sql volatile as $$ set local role m_other; select true $$");
    try {
      await assert.rejects(async () => await sql.watch("select id, m_flips() as flipped from m_flip where room = 1 and owner = current_user", []), /cannot set parameter "role"/);
    } finally {
      await sql.query("drop table m_flip");
      await sql.query("drop function m_flips()");
    }
  });

  test("a filter's value that raises where no row asked for it is recorded as nothing: the row that asks ends the query with the run's error", async () => {
    await sql.query("create table m_raise (id int primary key, room int not null, owner int not null)");
    await sql.query("create index on m_raise (room)");
    await sql.query("insert into m_raise select g, 2, g from generate_series(1, 50) g");
    // A plan kept for any parameters leaves 10 / $2 to the executor, which asks it of no row in an empty room.
    const client = sql.as({ settings: { plan_cache_mode: "force_generic_plan", enable_seqscan: "off" } });
    const errors: unknown[] = [];
    const live = await client.watch<{ id: number }>("select id from m_raise where room = $1 and owner = 10 / $2 order by id", [99, 0], { onError: (e: unknown) => errors.push(e) });
    assert.deepEqual(live.data, []);
    await sql.query("insert into m_raise values (100, 99, 7)");
    for (let i = 0; i < 100 && errors.length === 0; i++) await sleep(50);
    assert.match(String((errors[0] as Error | undefined)?.message), /division by zero/);
    // The error was that query's alone: the worker answers the next.
    const next = await sql.watch<{ id: number }>("select id from m_raise where room = 99 order by id", []);
    assert.deepEqual(next.data, [{ id: 100 }]);
    await next.close();
    await sql.query("drop table m_raise");
  });

  for (const identity of ["default", "full"])
    test(`two indexes' rows taken together: each condition of the bitmap AND and the rest of the WHERE stay exact, replica identity ${identity}`, async () => {
      const table = `m_and_${identity}`;
      await sql.query(`create table ${table} (id int primary key, a int not null, b int not null, c int not null, n int not null default 0)`);
      await sql.query(`insert into ${table} select g, g % 10, g / 10 % 10, g % 7, 0 from generate_series(1, 20000) g`);
      await sql.query(`create index on ${table} (a)`);
      await sql.query(`create index on ${table} (b)`);
      await sql.query(`alter table ${table} replica identity ${identity}`);
      await sql.query(`vacuum analyze ${table}`);
      const client = sql.as({ settings: { enable_seqscan: "off", enable_indexscan: "off" } });
      const text = `select id, n from ${table} where a = $1 and b = $2 and c < $3 order by id`;
      assert.match((await client.query<Record<string, string>>(`explain (costs off) ${text.replace("$1", "1").replace("$2", "2").replace("$3", "4")}`)).map((r) => Object.values(r)[0]).join("\n"), /BitmapAnd/);
      const params = Array.from({ length: 12 }, (_, i) => [i % 4, (i + 1) % 3, 2 + (i % 4)]);
      const lives = await Promise.all(params.map((p) => client.watch<{ id: number }>(text, p)));
      const rand = randomFrom(41);
      let next = 20000;
      for (let round = 0; round < Math.max(60, rounds / 2); round++) {
        const id = 1 + rand(400);
        const kind = rand(8);
        if (kind === 0) await sql.query(`delete from ${table} where id = $1`, [id]);
        else if (kind === 1) await sql.query(`insert into ${table} values ($1, $2, $3, $4, 0)`, [++next, rand(4), rand(3), rand(7)]);
        else {
          const column = ["a", "b", "c", "n"][rand(4)]!;
          await sql.query(`update ${table} set ${column} = $2 where id = $1`, [id, column === "n" ? rand(50) : rand(column === "c" ? 7 : 4)]);
        }
        if (round % 4 === 3)
          for (const [i, live] of lives.entries()) {
            await live.sync();
            assert.deepEqual(live.data, [...(await client.query(text, params[i]!))], `round ${round}: ${params[i]}`);
          }
      }
      for (const live of lives) assert.equal(live.repairCount, 0);
      await Promise.all(lives.map((l) => l.close()));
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
