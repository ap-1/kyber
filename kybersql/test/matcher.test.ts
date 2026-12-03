// The output plugin's index by value inside the server: a write that reaches no query checks only a bucket's read sets, and a value equal under its column's operator with other bytes is never taken for a non-match. Counts the plugin's checks, in a database of its own; KYBER_ORACLE sets the fuzz's rounds. Needs kyber preloaded.
import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";
import { Postgres, type LiveQuery } from "../src/index.ts";
import { dropWithWorker, liveSkip, sleep } from "./helpers.ts";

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
    await sql.query("drop index m_plan_k");
    await lives[0]!.sync();
    assert.deepEqual((await settled(3)).coarse_queries, [{ statement: text, tables: "public.m_plan", queries: 3 }]);
    await sql.query("create index m_plan_k on m_plan (k)");
    await lives[0]!.sync();
    assert.deepEqual((await settled(0)).coarse_queries, []);
    await sql.query("drop index m_plan_k");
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
      { col: "ten", type: "int", values: ["1", "2"] },
    ];
    await sql.query(`create table fz (id int primary key, ${columns.map((c) => `${c.col} ${c.type}`).join(", ")})`);
    for (const c of columns) await sql.query(`create index on fz using ${c.index ?? "btree"} (${c.col})`);
    // A compound index in a shared tenant over a type the index reads, and one it does not.
    await sql.query("create index on fz (ten, t)");
    await sql.query("create index on fz (ten, ci)".replace("ci", collation ? "ci" : "v"));
    await sql.query(`insert into fz (id, ${columns.map((c) => c.col).join(", ")}) select g, ${columns.map(() => "null").join(", ")} from generate_series(1, 2000) g`);
    await sql.query("analyze fz");
    const statements: { text: string; params: string[] }[] = [];
    for (const c of columns) for (const v of c.values) statements.push({ text: `select id from fz where ${c.col} = $1::${c.type.split(" ")[0]} order by id`, params: [v] });
    for (const v of ["a", "é", "A"]) statements.push({ text: "select id from fz where ten = 1 and t = $1 order by id", params: [v] });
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
