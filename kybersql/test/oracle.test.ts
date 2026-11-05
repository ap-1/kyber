// The live oracle, heavier: many statement shapes, live at once, under concurrent transactions
// with savepoints and rollbacks. After every round of writes, each live result must come to equal
// a fresh run of its statement, and every batch's events must rebuild its value from the one
// before. Runs with KYBER_ORACLE set (rounds), in every place the database lets live queries rerun.
import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";
import { Postgres } from "../src/index.ts";
import { apply, liveModes, randomFrom, Reader, replacer, sleep } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const rounds = Number(process.env.KYBER_ORACLE ?? 0);
const { modes, skip: noLive } = rounds ? await liveModes(url) : { modes: [], skip: "KYBER_ORACLE is not set" };
const skip = !url ? "KYBER_TEST_PG names no test database" : noLive;

if (skip) describe("the live oracle", { skip }, () => {});

for (const mode of modes) {
  describe(`the live oracle, ${mode}`, () => {
    // Nested loops, so that inner scans probe an index once per outer row.
    const sql = new Postgres(url!, { max: 8, live: { mode }, connection: { enable_hashjoin: "off", enable_mergejoin: "off" } });
    const p = `oracle_${mode}`;
    before(async () => {
      await sql.unsafe(`drop table if exists ${p}_tasks, ${p}_members, ${p}_projects cascade`);
      await sql.unsafe(`create table ${p}_projects (id int primary key, name text not null, archived bool not null default false)`);
      await sql.unsafe(`create table ${p}_members (project int not null, member int not null, primary key (project, member))`);
      await sql.unsafe(`create table ${p}_tasks (id int primary key, project int not null, title text not null, done bool not null, due date)`);
      await sql.unsafe(`create index on ${p}_tasks (project, due)`);
      await sql.unsafe(`create index on ${p}_members (member)`);
      await sql.unsafe(`create or replace function ${p}_open(project int) returns bigint language plpgsql stable as $$
        begin return (select count(*) from ${p}_tasks t where t.project = $1 and not t.done); end $$`);
      await sql.unsafe(`insert into ${p}_projects select g, 'p' || g, false from generate_series(1, 8) g`);
      await sql.unsafe(`insert into ${p}_members select g % 8 + 1, g % 5 from generate_series(1, 20) g on conflict do nothing`);
      await sql.unsafe(`insert into ${p}_tasks select g, g % 8 + 1, 't' || g, g % 3 = 0, date '2026-01-01' + g from generate_series(1, 60) g`);
      await sql.unsafe(`analyze ${p}_projects, ${p}_members, ${p}_tasks`);
    });
    after(() => sql.end());

    test(`${rounds} rounds of concurrent writes`, async () => {
      const statements: { text: string; key?: (r: Record<string, unknown>) => unknown }[] = [
        { text: `select id, title, done from ${p}_tasks where project = 3 order by id`, key: (r) => r.id },
        { text: `select id, due from ${p}_tasks where project = 2 and due between '2026-01-10' and '2026-02-10' order by due, id` },
        { text: `select t.id, t.title from ${p}_members m join ${p}_tasks t on t.project = m.project where m.member = 1 and not t.done order by t.id`, key: (r) => r.id },
        { text: `select p.id, p.name from ${p}_projects p where not p.archived and exists (select 1 from ${p}_members m where m.project = p.id and m.member = 2) order by p.id`, key: (r) => r.id },
        { text: `select project, count(*)::int4 as n, count(*) filter (where done)::int4 as finished from ${p}_tasks group by project order by project` },
        { text: `select id, title from ${p}_tasks where not done order by due desc, id limit 5`, key: (r) => r.id },
        { text: `select p.id, ${p}_open(p.id) as open from ${p}_projects p where p.id in (1, 4) order by p.id` },
        { text: `select count(*)::int4 as n from ${p}_tasks where project = 5 and due is null` },
      ];
      const lives = await Promise.all(statements.map((s) => sql.unsafe<Record<string, unknown>[]>(s.text).watch(s.key ? { key: s.key } : {})));
      const readers = lives.map((l) => new Reader(l));
      const states: Record<string, unknown>[][] = [];
      for (const r of readers) states.push((await r.next(10_000)).value);

      const rand = randomFrom(12345);
      const write = (): string => {
        switch (rand(9)) {
          case 0:
            return `insert into ${p}_tasks values (${100 + rand(200)}, ${1 + rand(8)}, 'n${rand(50)}', ${rand(2) === 1}, ${rand(4) === 0 ? "null" : `date '2026-01-01' + ${rand(90)}`}) on conflict (id) do update set title = excluded.title, due = excluded.due`;
          case 1:
            return `update ${p}_tasks set project = ${1 + rand(8)} where id = ${1 + rand(80)}`;
          case 2:
            return `update ${p}_tasks set done = not done where id = ${1 + rand(80)}`;
          case 3:
            return `update ${p}_tasks set due = ${rand(3) === 0 ? "null" : `date '2026-01-01' + ${rand(90)}`} where id = ${1 + rand(80)}`;
          case 4:
            return `delete from ${p}_tasks where id = ${1 + rand(300)}`;
          case 5:
            return `insert into ${p}_members values (${1 + rand(8)}, ${rand(5)}) on conflict do nothing`;
          case 6:
            return `delete from ${p}_members where project = ${1 + rand(8)} and member = ${rand(5)}`;
          case 7:
            return `update ${p}_projects set archived = not archived where id = ${1 + rand(8)}`;
          default:
            return `update ${p}_tasks set title = title || '.' where project = ${1 + rand(8)} and id % 7 = ${rand(7)}`;
        }
      };
      // A transaction of a few writes, with a savepoint rolled back half the time, and the whole
      // transaction rolled back one time in five.
      const writer = async () => {
        for (let i = 0; i < 15; i++) {
          await sql
            .transaction(async (tx) => {
              await tx.unsafe(write());
              await tx.unsafe("savepoint s");
              await tx.unsafe(write());
              if (rand(2) === 0) await tx.unsafe("rollback to savepoint s");
              await tx.unsafe(write());
              if (rand(5) === 0) throw new Error("rolled back");
            })
            .catch((e: Error) => {
              if (e.message !== "rolled back" && !/deadlock|could not serialize/.test(e.message)) throw e;
            });
        }
      };

      // Every live result must come to equal a fresh run of its statement, each batch's events
      // rebuilding its value from the one before.
      const settle = async (when: string) => {
        for (let i = 0; i < statements.length; i++) {
          const fresh = await sql.unsafe<Record<string, unknown>[]>(statements[i]!.text);
          const deadline = Date.now() + 3_000;
          for (;;) {
            for (const b of readers[i]!.drain()) {
              const rebuilt = apply(states[i]!, b.events as never);
              assert.equal(JSON.stringify(rebuilt, replacer), JSON.stringify(b.value, replacer), `${when}: a batch's events rebuild its value (${statements[i]!.text})`);
              states[i] = b.value;
            }
            if (readers[i]!.error) throw readers[i]!.error;
            if (JSON.stringify(states[i], replacer) === JSON.stringify(fresh, replacer)) break;
            if (Date.now() > deadline) assert.deepEqual(states[i], fresh, `${when}: ${statements[i]!.text}`);
            await sleep(20);
          }
        }
      };

      for (let round = 0; round < rounds; round++) {
        // Concurrent transactions, for the races; a change one of them misses can hide behind a
        // later commit that reruns the query anyway, so then single writes, each checked alone.
        await Promise.all([writer(), writer(), writer(), writer()]);
        await settle(`round ${round}`);
        for (let step = 0; step < 6; step++) {
          const w = write();
          await sql.unsafe(w);
          await settle(`round ${round}, after ${w}`);
        }
      }
      // A clean stream: no result was found to differ from the worker's.
      assert.deepEqual(lives.map((l) => l.repairs), lives.map(() => 0));
      await Promise.all(lives.map((l) => l.close()));
    });
  });
}

// The same writes through the statements the delta path takes, each delivered state held against a
// real query: the commits are put in one order, a table of the same shape is filled with the rows as
// that order leaves them, and the statement run on it. So a state is right only if Postgres itself
// returns it from the commits up to some point, and those points only move forward. Then writers with
// no order among them, for the races, the results checked against the tables as they end.
if (rounds && modes.includes("server"))
  describe("the live oracle, the delta path", () => {
    const db = Object.assign(new URL(url!), { pathname: "/kyber_test_delta_oracle" }).href;
    const admin = new Postgres(url!, { max: 1 });
    const sql = new Postgres(db, { max: 8, live: { mode: "server" } });
    // One connection, whose temporary tables are the shadows.
    const shadow = new Postgres(db, { max: 1 });
    const drop = async () => {
      await admin.unsafe("select pg_terminate_backend(pid) from pg_stat_activity where datname = 'kyber_test_delta_oracle' and backend_type = 'kyber worker'");
      for (let i = 0; i < 100 && (await admin.unsafe("select 1 from pg_replication_slots where database = 'kyber_test_delta_oracle' and active")).length > 0; i++) await sleep(50);
      await admin.unsafe("drop database if exists kyber_test_delta_oracle with (force)");
    };
    const tables: Record<string, string[]> = { items: ["id"], full_rows: ["id"], pairs: ["a", "b"] };
    before(async () => {
      await drop();
      await admin.unsafe("create database kyber_test_delta_oracle");
      await sql.unsafe("create extension kyber");
      await sql.unsafe(`create table items (id int primary key, owner int not null, rank int, title text collate "C", at timestamptz, flag bool not null default false, big text)`);
      await sql.unsafe("alter table items alter big set storage external");
      await sql.unsafe("create index on items (owner)");
      await sql.unsafe("create index on items (at)");
      await sql.unsafe("create table full_rows (id int primary key, owner int not null, v text)");
      await sql.unsafe("alter table full_rows replica identity full");
      await sql.unsafe("create table pairs (a int, b int, owner int not null, v text, primary key (a, b))");
      await sql.unsafe("create index on pairs (owner)");
      await sql.unsafe("create table audit (seq bigserial primary key, xid text not null, tab text not null, old_row jsonb, new_row jsonb)");
      await sql.unsafe("create table commits (xid text primary key, ord bigint not null)");
      await sql.unsafe("create sequence commit_order");
      await sql.unsafe(`create function audited() returns trigger language plpgsql as $$ begin
        insert into audit (xid, tab, old_row, new_row) values (pg_current_xact_id()::text, tg_table_name, case when tg_op <> 'INSERT' then to_jsonb(old) end, case when tg_op <> 'DELETE' then to_jsonb(new) end);
        return null; end $$`);
      for (const t of Object.keys(tables)) await sql.unsafe(`create trigger a after insert or update or delete on ${t} for each row execute function audited()`);
      await sql.unsafe(`insert into items select g, g % 8, case when g % 5 > 0 then g % 17 end, 't' || (g % 13), timestamptz '2026-01-01 00:00:00+00' + g * interval '1 day', g % 3 = 0, case when g % 20 = 0 then repeat('b', 9000) end from generate_series(1, 120) g`);
      await sql.unsafe(`insert into full_rows select g, g % 6, 'v' || g from generate_series(1, 60) g`);
      await sql.unsafe(`insert into pairs select g % 7, g, g % 4, 'p' || g from generate_series(1, 60) g`);
      await sql.unsafe("analyze items, full_rows, pairs");
      for (const t of Object.keys(tables)) await shadow.unsafe(`create temp table shadow_${t} (like ${t} including defaults)`);
    });
    after(async () => {
      try {
        await sql.end();
        await shadow.end();
        await drop();
      } finally {
        await admin.end();
      }
    });

    test(`${rounds} rounds, every delivered state a real query's`, { timeout: 1_800_000 }, async (t) => {
      const statements: { table: string; text: string; params?: unknown[]; as?: { settings: Record<string, string> } }[] = [
        { table: "items", text: "select * from {} where id = 7" },
        { table: "items", text: "select id, owner, rank, title, at, flag from {} where id = $1", params: [8] },
        { table: "items", text: "select id, owner, rank from {} where owner = $1 order by rank, id", params: [3] },
        { table: "items", text: "select id, rank, title from {} where owner = any($1::int[]) and rank > 5 order by rank desc nulls last, id desc", params: [[1, 2]] },
        { table: "items", text: "select id, title, at from {} where flag order by title, id" },
        { table: "items", text: "select id, upper(title) as loud, rank + 1 as next, coalesce(rank, -1) as r from {} where owner = 4 order by r desc, id" },
        { table: "items", text: "select id, at from {} where at >= '2026-02-01 00:00:00+00' and at < '2026-03-15 00:00:00+00' and rank is not null order by at, id" },
        { table: "items", text: "select id, owner, big from {} where owner = 5 order by id" },
        // By its index: a sequential scan says nothing of which row it returned, and this result does not show its key.
        { table: "items", text: "select owner, rank, title from {} where id = 21", as: { settings: { enable_seqscan: "off" } } },
        { table: "items", text: "select id, rank, title from {} where owner = $1 order by rank desc nulls last, id limit 3", params: [6] },
        { table: "items", text: "select id, at, flag from {} order by at desc, id limit 5" },
        { table: "items", text: "select id, title from {} where flag order by title, id desc limit $1", params: [4] },
        { table: "full_rows", text: "select id, owner, v from {} where owner = 2 order by id" },
        { table: "pairs", text: "select a, b, v from {} where owner = 1 order by b, a" },
        { table: "pairs", text: "select a, b, v from {} where a = 3 and b = 3" },
      ];
      const on = (s: { text: string; table: string }) => s.text.replaceAll("{}", s.table);
      const before = JSON.parse(((await sql.unsafe<{ s: string }[]>("select kyber.server() as s")) as [{ s: string }])[0].s);
      const lives = await Promise.all(statements.map((s) => sql.unsafe<Record<string, unknown>[]>(on(s), (s.params ?? []) as never).watch(s.as ? { as: s.as } : {})));
      const readers = lives.map((l) => new Reader(l));
      await Promise.all(lives.map((l) => l.sync()));
      const server = async () => JSON.parse(((await sql.unsafe<{ s: string }[]>("select kyber.server() as s")) as [{ s: string }])[0].s) as { reruns: number; deltas: number; delta_queries: number };
      assert.equal((await server()).delta_queries - before.delta_queries, statements.length, "every statement is on the path");

      const rand = randomFrom(987654321);
      const value = (n: number, each: number) => (rand(each) === 0 ? "null" : String(rand(n)));
      const write = (): string => {
        const id = 1 + rand(140);
        switch (rand(16)) {
          case 0:
            return `insert into items (id, owner, rank, title, at, flag) values (${id}, ${rand(8)}, ${value(17, 4)}, 'n${rand(13)}', timestamptz '2026-01-01 00:00:00+00' + ${rand(120)} * interval '1 day', ${rand(2) === 0}) on conflict (id) do update set rank = excluded.rank, title = excluded.title`;
          case 1:
            return `update items set owner = ${rand(8)} where id = ${id}`;
          case 2:
            return `update items set rank = ${value(17, 3)} where id = ${id}`;
          case 3:
            return `update items set title = 't${rand(13)}', flag = not flag where id = ${id}`;
          case 4:
            return `update items set at = timestamptz '2026-01-01 00:00:00+00' + ${rand(120)} * interval '1 day' where id = ${id}`;
          case 5:
            return `delete from items where id = ${id}`;
          case 6:
            return `update items set id = ${1 + rand(140)} where id = ${id}`;
          case 7:
            return `update items set rank = rank where id = ${id}`;
          case 8:
            return `update items set big = repeat('${"abc"[rand(3)]}', ${6000 + rand(6000)}) where id = ${id}`;
          case 9:
            return `update items set rank = coalesce(rank, 0) + 1 where owner = ${rand(8)}`;
          case 10:
            return `insert into full_rows values (${1 + rand(80)}, ${rand(6)}, 'n${rand(50)}') on conflict (id) do update set owner = excluded.owner`;
          case 11:
            return `update full_rows set v = v || '.' where id = ${1 + rand(80)}`;
          case 12:
            return `delete from full_rows where id = ${1 + rand(80)}`;
          case 13:
            return `insert into pairs values (${rand(7)}, ${1 + rand(80)}, ${rand(4)}, 'n${rand(50)}') on conflict (a, b) do update set v = excluded.v, owner = excluded.owner`;
          case 14:
            return `update pairs set b = ${1 + rand(80)}, owner = ${rand(4)} where a = ${rand(7)} and b = ${1 + rand(80)}`;
          default:
            return `delete from pairs where a = ${rand(7)} and b = ${1 + rand(80)}`;
        }
      };
      // A transaction of a few writes, some rolled back to a savepoint, some rolled back whole; in
      // order, it takes its place in the commits' one order as its last act.
      const writer = async (ordered: boolean, n: number) => {
        for (let i = 0; i < n; i++) {
          await sql
            .transaction(async (tx) => {
              await tx.unsafe(write());
              if (rand(3) === 0) {
                await tx.unsafe("savepoint s");
                await tx.unsafe(write());
                if (rand(2) === 0) await tx.unsafe("rollback to savepoint s");
              }
              if (rand(2) === 0) await tx.unsafe(write());
              if (rand(8) === 0) throw new Error("rolled back");
              if (ordered) {
                await tx.unsafe("select pg_advisory_xact_lock(4242)");
                await tx.unsafe("insert into commits values (pg_current_xact_id()::text, nextval('commit_order')) on conflict do nothing");
              }
            })
            .catch((e: Error) => {
              if (e.message !== "rolled back" && !/deadlock|could not serialize|duplicate key/.test(e.message)) throw e;
            });
        }
      };
      const rowsOf = async (t: string) => {
        const map = new Map<string, unknown>();
        for (const { r } of await sql.unsafe<{ r: Record<string, unknown> }[]>(`select to_jsonb(x) as r from ${t} x`)) map.set(tables[t]!.map((k) => r[k]).join("|"), r);
        return map;
      };
      const json = (v: unknown) => JSON.stringify(v, replacer);

      let checked = 0;
      // Every state a statement delivered since `base`: Postgres's answer on the rows as some point of the commits' order leaves them.
      const checkStates = async (i: number, base: Map<string, unknown>, order: { xid: string; entries: { old_row: Record<string, unknown> | null; new_row: Record<string, unknown> | null }[] }[]) => {
        const s = statements[i]!;
        const keys = tables[s.table]!;
        const place = new Map(order.map((c, at) => [c.xid, at]));
        const state = new Map(base);
        let point = -1;
        const advance = (to: number) => {
          for (; point < to; ) {
            point++;
            for (const e of order[point]!.entries) {
              if (e.old_row) state.delete(keys.map((k) => e.old_row![k]).join("|"));
              if (e.new_row) state.set(keys.map((k) => e.new_row![k]).join("|"), e.new_row);
            }
          }
        };
        const real = async () => {
          await shadow.unsafe(`delete from shadow_${s.table}`);
          await shadow.unsafe(`insert into shadow_${s.table} select * from jsonb_populate_recordset(null::shadow_${s.table}, $1::jsonb)`, [JSON.stringify([...state.values()])]);
          return json(await shadow.unsafe(on({ text: s.text, table: `shadow_${s.table}` }), (s.params ?? []) as never));
        };
        for (const b of readers[i]!.drain()) {
          checked++;
          for (const x of b.txids) if (place.has(x)) advance(place.get(x)!);
          // A rerun can show commits it does not name yet: only a later point can be its answer, never an earlier one.
          const got = json(b.value);
          let expected = await real();
          while (expected !== got && point < order.length - 1) {
            advance(point + 1);
            expected = await real();
          }
          assert.equal(got, expected, `a delivered state is not a real query's result: ${s.text}, commit ${point} of ${order.length}, txids ${b.txids}`);
        }
      };

      for (let round = 0; round < rounds; round++) {
        const bases = new Map<string, Map<string, unknown>>();
        for (const t of Object.keys(tables)) bases.set(t, await rowsOf(t));
        await sql.unsafe("truncate commits, audit");
        for (const r of readers) r.drain();
        await Promise.all([writer(true, 25), writer(true, 25), writer(true, 25), writer(true, 25)]);
        await Promise.all(lives.map((l) => l.sync()));
        const audit = await sql.unsafe<{ xid: string; tab: string; old_row: Record<string, unknown> | null; new_row: Record<string, unknown> | null }[]>("select a.xid, a.tab, a.old_row, a.new_row from audit a join commits c using (xid) order by c.ord, a.seq");
        for (let i = 0; i < statements.length; i++) {
          const order = new Map<string, { xid: string; entries: typeof audit }>();
          for (const e of audit) {
            if (e.tab !== statements[i]!.table) continue;
            if (!order.has(e.xid)) order.set(e.xid, { xid: e.xid, entries: [] });
            order.get(e.xid)!.entries.push(e);
          }
          await checkStates(i, bases.get(statements[i]!.table)!, [...order.values()]);
        }
        // No order among the commits now: each result must still come to be its statement's.
        await Promise.all([writer(false, 15), writer(false, 15), writer(false, 15), writer(false, 15)]);
        await Promise.all(lives.map((l) => l.sync()));
        for (let i = 0; i < statements.length; i++) assert.equal(json(lives[i]!.data), json(await sql.unsafe(on(statements[i]!), (statements[i]!.params ?? []) as never)), `round ${round}: ${statements[i]!.text}`);
        if (round % 3 === 0) await sql.unsafe("analyze items");
      }
      const state = await server();
      t.diagnostic(`${state.deltas} deltas, ${state.reruns} reruns, ${checked} states checked`);
      assert.ok(state.deltas > state.reruns, `the writes went through the delta path: ${state.deltas} deltas, ${state.reruns} reruns`);
      assert.deepEqual(lives.map((l) => l.repairs), lives.map(() => 0), "no repair");
      await Promise.all(lives.map((l) => l.close()));
    });
  });
