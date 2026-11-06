// A live query runs under the settings a session of its role and database would have: what pg_db_role_setting holds for them, under the subscriber's own, and nothing of the role the worker logged in as. Each result is held against a query in such a session. Needs kyber preloaded.
import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";
import { Postgres } from "../src/index.ts";
import { dropWithWorker, liveSkip, sleep } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await liveSkip(url);
const name = "kyber_test_settings";
const R = "kyberset_r";
const R2 = "kyberset_r2";
const roles = [R, R2];

describe("a live query's settings", { skip }, () => {
  const at = (user?: string) => Object.assign(new URL(url!), { pathname: `/${name}`, ...(user ? { username: user } : {}) }).href;
  const admin = new Postgres(url!, { max: 1 });
  const sql = new Postgres(at(), { max: 4 });
  const server = async (on: Postgres = sql) => JSON.parse((await on.query<{ s: string }>("select kyber.server() as s"))[0]!.s) as { worker: number; queries: number };
  const stopWorker = async () => {
    await admin.query(`select pg_terminate_backend(pid) from pg_stat_activity where datname = '${name}' and backend_type = 'kyber worker'`);
    for (let i = 0; i < 100 && (await admin.query(`select 1 from pg_replication_slots where database = '${name}' and active`)).length > 0; i++) await sleep(50);
  };
  const drop = async () => {
    await stopWorker();
    await dropWithWorker(admin, name);
    for (const r of roles) await admin.query(`drop role if exists ${r}`);
  };
  /** As this role: its client, a query in a session of it, and the live query, the worker started after the settings were made. */
  const session = async <T>(role: string | undefined, f: (c: Postgres) => Promise<T>, options: Record<string, unknown> = {}) => {
    await stopWorker();
    const c = new Postgres(at(role), { max: 3, ...options });
    try {
      return await f(c);
    } finally {
      await c.end();
    }
  };
  const same = async (c: Postgres, text: string, params: unknown[] = []) => {
    const live = await c.watch<Record<string, unknown>>(text, params as never);
    try {
      assert.deepEqual(live.data, [...(await c.query<Record<string, unknown>>(text, params as never))]);
    } finally {
      await live.close();
    }
  };

  before(async () => {
    await drop();
    await admin.query(`create database ${name}`);
    for (const r of roles) await admin.query(`create role ${r} login`);
    await sql.query("create extension kyber");
    for (const s of ["app", "other"]) {
      await sql.query(`create schema ${s}`);
      await sql.query(`grant usage on schema ${s} to public`);
      await sql.query(`create table ${s}.t (id int primary key, who text not null)`);
      await sql.query(`insert into ${s}.t values (1, '${s}')`);
      await sql.query(`grant select on ${s}.t to public`);
    }
    await sql.query("create table public.t (id int primary key, who text not null)");
    await sql.query("insert into public.t values (1, 'public')");
    await sql.query("grant select on public.t to public");
  });
  after(async () => {
    try {
      await sql.end();
      await drop();
    } finally {
      await admin.end();
    }
  });

  test("a role's search_path, for the roles that have one, each on its own plan", async () => {
    await sql.query(`alter role ${R} set search_path = app, public`);
    await sql.query(`alter role ${R2} set search_path = other, public`);
    try {
      await stopWorker();
      const a = new Postgres(at(R), { max: 2 });
      const b = new Postgres(at(R2), { max: 2 });
      try {
        const text = "select id, who from t order by id";
        const [la, lb] = await Promise.all([a.watch<{ who: string }>(text), b.watch<{ who: string }>(text)]);
        assert.deepEqual(la.data.map((r) => r.who), ["app"]);
        assert.deepEqual(lb.data.map((r) => r.who), ["other"]);
        // The kept plans, on the next run of each: a write to each table the two read, and none to the one neither does.
        await sql.query("update app.t set who = 'app2'");
        await sql.query("update other.t set who = 'other2'");
        await la.sync();
        await lb.sync();
        assert.deepEqual(la.data.map((r) => r.who), ["app2"]);
        assert.deepEqual(lb.data.map((r) => r.who), ["other2"]);
        await la.close();
        await lb.close();
        await sql.query("update app.t set who = 'app'");
        await sql.query("update other.t set who = 'other'");
      } finally {
        await a.end();
        await b.end();
      }
    } finally {
      await sql.query(`alter role ${R} reset search_path`);
      await sql.query(`alter role ${R2} reset search_path`);
    }
  });

  test("a setting a policy reads", async () => {
    await sql.query("create table rls (id int primary key, tenant text not null)");
    await sql.query("insert into rls values (1, 'a'), (2, 'b')");
    await sql.query("alter table rls enable row level security");
    await sql.query("create policy p on rls using (tenant = current_setting('app.tenant', true))");
    await sql.query(`grant select on rls to ${R}`);
    await sql.query(`alter role ${R} set app.tenant = 'a'`);
    try {
      await session(R, async (c) => {
        const text = "select id from rls order by id";
        const live = await c.watch<{ id: number }>(text);
        assert.deepEqual(live.data, [{ id: 1 }]);
        await sql.query("insert into rls values (3, 'a'), (4, 'b')");
        await live.sync();
        assert.deepEqual(live.data, [{ id: 1 }, { id: 3 }]);
        await live.close();
      });
    } finally {
      await sql.query(`alter role ${R} reset app.tenant`);
    }
  });

  test("a setting a statement folds into its plan", async () => {
    await sql.query("create function folded() returns text language sql immutable as $$ select current_setting('app.folded', true) $$");
    await sql.query(`alter role ${R} set app.folded = 'r'`);
    await sql.query(`alter role ${R2} set app.folded = 'r2'`);
    try {
      await stopWorker();
      const a = new Postgres(at(R), { max: 2 });
      const b = new Postgres(at(R2), { max: 2 });
      try {
        // On one worker at once, each on a plan kept across its reruns: neither may read the value folded into the other's.
        const text = "select id, folded() as v from public.t order by id";
        const [la, lb] = await Promise.all([a.watch<{ v: string }>(text), b.watch<{ v: string }>(text)]);
        for (let i = 0; i < 2; i++) {
          await sql.query("update public.t set who = who");
          await la.sync();
          await lb.sync();
        }
        assert.deepEqual([la.data[0]!.v, lb.data[0]!.v], ["r", "r2"]);
        await la.close();
        await lb.close();
      } finally {
        await a.end();
        await b.end();
      }
    } finally {
      await sql.query(`alter role ${R} reset app.folded`);
      await sql.query(`alter role ${R2} reset app.folded`);
    }
  });

  test("the order a login takes them in: everyone, the database, the role, the role in the database, then the subscriber's", async () => {
    const who = "select current_setting('app.level', true) as level, id from public.t order by id";
    const steps: [string, string][] = [
      [`alter role all set app.level = 'all'`, "all"],
      [`alter database ${name} set app.level = 'database'`, "database"],
      [`alter role ${R} set app.level = 'role'`, "role"],
      [`alter role ${R} in database ${name} set app.level = 'both'`, "both"],
    ];
    try {
      for (const [statement, level] of steps) {
        await sql.query(statement);
        await session(R, async (c) => {
          await same(c, who);
          const live = await c.watch<{ level: string }>(who);
          assert.equal(live.data[0]!.level, level);
          await live.close();
        });
      }
      await session(R, async (c) => {
        const live = await c.watch<{ level: string }>(who, [], { as: { settings: { "app.level": "mine" } } });
        assert.equal(live.data[0]!.level, "mine");
        await live.close();
      });
    } finally {
      await sql.query(`alter role ${R} in database ${name} reset app.level`);
      await sql.query(`alter role ${R} reset app.level`);
      await sql.query(`alter database ${name} reset app.level`);
      await sql.query("alter role all reset app.level");
    }
  });

  test("nothing of the role the worker logged in as, whose own query keeps its settings", async () => {
    await sql.query(`alter role postgres in database ${name} set search_path = other, public`);
    try {
      await session(R, (c) => same(c, "select id, who from t order by id"));
      await session(undefined, (c) => same(c, "select id, who from t order by id"));
    } finally {
      await sql.query(`alter role postgres in database ${name} reset search_path`);
    }
  });

  test("with no write, ALTER ROLE and ALTER DATABASE reach a running query, from this database or another, once sync() resolves", async () => {
    await session(R, async (c) => {
      const live = await c.watch<{ who: string }>("select id, who from t order by id");
      // Two runs, so that it runs on a kept plan.
      for (let i = 0; i < 2; i++) {
        await sql.query("update public.t set who = 'public'");
        await live.sync();
      }
      const steps: [Postgres, string, string][] = [
        [sql, `alter role ${R} set search_path = app`, "public"],
        [sql, `alter role ${R} reset search_path`, "app"],
        [sql, `alter database ${name} set search_path = other`, "public"],
        [sql, `alter role ${R} in database ${name} set search_path = app`, "other"],
        [sql, `alter role ${R} in database ${name} reset search_path`, "app"],
        [sql, `alter database ${name} reset search_path`, "other"],
        [sql, `alter role all set search_path = other`, "public"],
        [sql, `alter role all reset search_path`, "other"],
        [admin, `alter role ${R} set search_path = app`, "public"],
        [admin, `alter role ${R} reset all`, "app"],
      ];
      try {
        for (const [on, statement, before] of steps) {
          assert.equal(live.data[0]!.who, before, statement);
          await on.query(statement);
          // A connection's settings are read at its login: a new one is the session to hold it against.
          const session = new Postgres(at(R), { max: 1 });
          const expected = await session.query<{ id: number; who: string }>("select id, who from t order by id");
          await session.end();
          await live.sync();
          assert.deepEqual(live.data, [...expected], statement);
        }
      } finally {
        await live.close();
      }
    });
  });

  test("a read that finds nothing changed reruns nothing", async () => {
    const live = await sql.watch<{ id: number }>("select id from public.t order by id");
    await live.sync();
    const reruns = async () => JSON.parse((await sql.query<{ s: string }>("select kyber.server() as s"))[0]!.s).reruns as number;
    // The first temporary table of a connection makes its schema, which is a catalog change of its own.
    const temp = new Postgres(at(), { max: 1 });
    const table = () => temp.transaction((tx) => tx.query("create temp table settings_tmp (id int) on commit drop"));
    await table();
    await live.sync();
    const before = await reruns();
    for (let i = 0; i < 10; i++) await table();
    await temp.end();
    await live.sync();
    assert.equal(await reruns(), before);
    await sql.query(`alter role ${R} set app.other = 'x'`);
    await live.sync();
    assert.equal(await reruns(), before + 1, "a change to the catalog is a sweep");
    await sql.query(`alter role ${R} reset app.other`);
    await live.close();
  });

  test("transaction_timeout does not end the worker, a role's or a subscriber's", { timeout: 30_000 }, async () => {
    const slow = "select count(*)::int4 as n, id from generate_series(1, 200000) g, public.t group by id";
    // Before Postgres 17 the setting does not exist: a role cannot have it, and a subscriber's is refused.
    const has = (await sql.query("select 1 from pg_settings where name = 'transaction_timeout'")).length > 0;
    if (!has) return;
    await sql.query(`alter role ${R} set transaction_timeout = '20ms'`);
    try {
      for (const as of [{ role: R }, { settings: { transaction_timeout: "20ms" } }]) {
        await stopWorker();
        const live = await sql.watch<{ n: number }>(slow, [], { as });
        const { worker } = await server();
        await sql.query("update public.t set who = who");
        await live.sync();
        assert.equal(live.data[0]!.n, 200000);
        assert.equal((await server()).worker, worker);
        await live.close();
      }
    } finally {
      await sql.query(`alter role ${R} reset transaction_timeout`);
    }
  });
});
