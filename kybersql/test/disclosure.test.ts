// What one role can learn of another's live queries from outside them. A statement can hold a literal, so kyber.server() shows its text only as pg_stat_activity shows a session's query. Needs kyber preloaded.
import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";
import { Postgres } from "./reference/index.ts";
import { dropWithWorker, liveSkip, sleep } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await liveSkip(url);
const name = "kyber_test_disclosure";
const role = (s: string) => `kyberdis_${s}`;
const [A, A2, R, MEMBER, RMEMBER, STATS, NOBODY] = ["a", "a2", "r", "member", "rmember", "stats", "nobody"].map(role) as [string, string, string, string, string, string, string];
const roles = [MEMBER, RMEMBER, A, A2, R, STATS, NOBODY];
const HIDDEN = "<insufficient privilege>";
const secret = "TENANT_B_SECRET_LITERAL";
type Report = { coarse: number; coarse_queries: { statement: string; tables: string; queries: number }[]; off_path: number; off_path_statements: { statement: string; why: string }[] };

describe("what kyber.server() shows of another role's statements", { skip }, () => {
  const at = (user?: string) => Object.assign(new URL(url!), { pathname: `/${name}`, ...(user ? { username: user } : {}) }).href;
  const admin = new Postgres(url!, { max: 1 });
  const sql = new Postgres(at(), { max: 2 });
  const clients = new Map<string, Postgres>();
  const as = (r: string) => {
    if (!clients.has(r)) clients.set(r, new Postgres(at(r), { max: 2 }));
    return clients.get(r)!;
  };
  const raw = async (on: Postgres) => (await on.query<{ s: string }>("select kyber.server() as s"))[0]!.s;
  const report = async (on: Postgres) => JSON.parse(await raw(on)) as Report;
  /** Until the report, made at most once a second, shows what `ready` wants. */
  const until = async (on: Postgres, ready: (r: Report) => boolean) => {
    let r = await report(on);
    for (let i = 0; i < 200 && !ready(r); i++) {
      await sleep(25);
      r = await report(on);
    }
    assert.ok(ready(r), JSON.stringify(r.coarse_queries));
    return r;
  };
  const drop = async () => {
    await dropWithWorker(admin, name);
    for (const r of roles) await admin.query(`drop role if exists ${r}`);
  };
  before(async () => {
    await drop();
    await admin.query(`create database ${name} template template0`);
    for (const r of roles) await admin.query(`create role ${r} login`);
    await admin.query(`grant ${A} to ${MEMBER}`);
    await admin.query(`grant ${R} to ${RMEMBER}, ${A}, ${A2}`);
    await admin.query(`grant pg_read_all_stats to ${STATS}`);
    await sql.query("create extension kyber");
    await sql.query("create table dz (id int primary key, note text not null)");
    await sql.query("insert into dz values (1, 'x')");
    await sql.query(`grant select on dz to ${A}, ${A2}, ${R}`);
  });
  after(async () => {
    try {
      await Promise.all([...clients.values()].map((c) => c.end()));
      await sql.end();
      await drop();
    } finally {
      await admin.end();
    }
  });

  // A table read whole whichever way the worker learns of commits: a sequential scan, whose OR no read set term or filter weighs.
  const text = `select id from dz where note <> '${secret}' or id < 0`;

  test("a statement's text and tables reach only who pg_stat_activity would show them to", async () => {
    const live = await as(A).watch<{ id: number }>(text);
    try {
      const shown = [{ statement: text, tables: "public.dz", queries: 1 }];
      for (const who of [A, MEMBER, STATS]) assert.deepEqual((await until(as(who), (r) => r.coarse === 1 && r.coarse_queries.length === 1)).coarse_queries, shown, who);
      assert.deepEqual((await report(sql)).coarse_queries, shown, "a superuser");
      for (const who of [NOBODY, A2, R]) {
        assert.deepEqual((await until(as(who), (r) => r.coarse === 1)).coarse_queries, [{ statement: HIDDEN, tables: HIDDEN, queries: 1 }], who);
        assert.ok(!(await raw(as(who))).includes(secret), who);
        assert.ok(!(await raw(as(who))).includes("dz"), who);
      }
      // The worker runs it where pg_stat_activity holds its text back too.
      const [activity] = await as(NOBODY).query<{ query: string }>("select query from pg_stat_activity where application_name = 'kyber worker' and datname = current_database()");
      assert.equal(activity!.query, HIDDEN);
    } finally {
      await live.close();
    }
    await until(sql, (r) => r.coarse === 0 && r.coarse_queries.length === 0);
  });

  test("run as a role, it is the role that subscribed whose statement it is, as in pg_stat_activity after SET ROLE", async () => {
    const live = await as(A).as({ role: R }).watch<{ id: number }>(text);
    try {
      await until(as(A), (r) => r.coarse_queries[0]?.statement === text);
      for (const who of [R, RMEMBER]) assert.equal((await until(as(who), (r) => r.coarse === 1)).coarse_queries[0]!.statement, HIDDEN, who);
    } finally {
      await live.close();
    }
    await until(sql, (r) => r.coarse_queries.length === 0);
  });

  test("two subscribers to one query each see it, and one that left does not", async () => {
    const first = await as(A).as({ role: R }).watch<{ id: number }>(text);
    const second = await as(A2).as({ role: R }).watch<{ id: number }>(text);
    try {
      for (const who of [A, A2]) assert.deepEqual((await until(as(who), (r) => r.coarse_queries[0]?.statement === text)).coarse_queries, [{ statement: text, tables: "public.dz", queries: 1 }], who);
      await second.close();
      await until(as(A2), (r) => r.coarse_queries[0]?.statement === HIDDEN);
      assert.equal((await report(as(A))).coarse_queries[0]!.statement, text);
    } finally {
      await first.close();
    }
    await until(sql, (r) => r.coarse_queries.length === 0);
  });
  test("a statement a result built wrong takes off the delta path is named only to who could read its text", { timeout: 60_000 }, async (t) => {
    const [{ faults }] = (await sql.query<{ faults: string | null }>("select current_setting('kyber.delta_faults', true) as faults")) as [{ faults: string | null }];
    if (faults === null) return t.skip("kyber was built without -DKYBER_FAULTS, which plants the wrong result that takes a statement off the path");
    const restart = async () => {
      await admin.query(`select pg_terminate_backend(pid) from pg_stat_activity where datname = '${name}' and backend_type = 'kyber worker'`);
      for (let i = 0; i < 100 && (await admin.query(`select 1 from pg_replication_slots where database = '${name}' and active`)).length > 0; i++) await sleep(50);
    };
    // One value built wrong, and each statement's first change on probation, where a run finds it.
    await admin.query(`alter database ${name} set kyber.delta_faults = 1`);
    await admin.query(`alter database ${name} set kyber.delta_probation = 1`);
    await restart();
    const offText = `select id, note from dz where note <> '${secret}' order by id`;
    try {
      const live = await as(A).watch<{ id: number; note: string }>(offText, [], { key: (r) => r.id });
      const before = (await report(sql)).off_path;
      await sql.query("update dz set note = 'y' where id = 1");
      await live.sync();
      await until(sql, (r) => r.off_path === before + 1);
      const shown = { statement: offText, why: "probation" };
      for (const who of [A, MEMBER, STATS]) assert.deepEqual((await report(as(who))).off_path_statements[0], shown, who);
      assert.deepEqual((await report(sql)).off_path_statements[0], shown, "a superuser");
      for (const who of [NOBODY, A2, R]) {
        assert.deepEqual((await report(as(who))).off_path_statements[0], { statement: HIDDEN, why: "probation" }, who);
        assert.ok(!(await raw(as(who))).includes(secret), who);
      }
      await live.close();
      // Nobody subscribes to it now: still only those who could read it then, and pg_read_all_stats.
      await until(sql, (r) => r.coarse_queries.length === 0);
      assert.equal((await report(as(A))).off_path_statements[0]!.statement, offText);
      assert.equal((await report(as(NOBODY))).off_path_statements[0]!.statement, HIDDEN);
    } finally {
      await admin.query(`alter database ${name} reset kyber.delta_faults`);
      await admin.query(`alter database ${name} reset kyber.delta_probation`);
      await restart();
    }
  });
});
