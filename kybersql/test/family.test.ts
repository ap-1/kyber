// Queries inside the server that differ only by parameters or by placeholder settings: what they share in the worker, and that nothing of one reaches another.
import assert from "node:assert/strict";
import { setTimeout as sleep } from "node:timers/promises";
import { after, before, describe, test } from "node:test";
import { Postgres } from "../src/index.ts";
import { liveModes, Reader } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const { modes, skip } = await liveModes(url);

describe("queries that differ by parameters or identity", { skip: skip || (modes.includes("server") ? false : "kyber is not preloaded on the test server") }, () => {
  // A database of its own, so that its worker counts only these queries.
  const db = url ? Object.assign(new URL(url), { pathname: "/kyber_test_family" }).href : "";
  const admin = new Postgres(url!, { max: 1 });
  const sql = new Postgres(db, { max: 4, live: { mode: "server" } });
  const server = async () => JSON.parse(((await sql.unsafe<{ s: string }[]>("select kyber.server() as s")) as [{ s: string }])[0].s) as { queries: number; subscriptions: number; reruns: number; plans: number };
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
});
