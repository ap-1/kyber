// The live oracle, heavier: many statement shapes, live at once, under concurrent transactions
// with savepoints and rollbacks. After every round of writes, each live result must come to equal
// a fresh run of its statement, and every batch's events must rebuild its value from the one
// before. Runs with KYBER_ORACLE set (rounds), and with KYBER_TEST_LIVE also set, on the standby it
// names, with the writes on KYBER_TEST_PG.
import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";
import { standbyFor } from "./standby.ts";
import postgres, { Postgres, watchPages } from "../src/index.ts";
import { apply, dropWithWorker, liveSkip, randomFrom, Reader, replacer, sleep } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const rounds = Number(process.env.KYBER_ORACLE ?? 0);
const standby = process.env.KYBER_TEST_LIVE;
const skip = rounds ? await liveSkip(standby ?? url) : "KYBER_ORACLE is not set";

describe("the live oracle", { skip }, () => {
  const sql = new Postgres(url!, standby ? { max: 8, watchUrl: standby } : { max: 8 });
  // Nested loops, so that inner scans probe an index once per outer row: the worker runs each query with the settings it subscribed with.
  const as = { settings: { enable_hashjoin: "off", enable_mergejoin: "off" } };
  const p = "oracle";
  before(async () => {
    await sql.query(`drop table if exists ${p}_tasks, ${p}_members, ${p}_projects cascade`);
    await sql.query(`create table ${p}_projects (id int primary key, name text not null, archived bool not null default false)`);
    await sql.query(`create table ${p}_members (project int not null, member int not null, primary key (project, member))`);
    await sql.query(`create table ${p}_tasks (id int primary key, project int not null, title text not null, done bool not null, due date)`);
    await sql.query(`create index on ${p}_tasks (project, due)`);
    await sql.query(`create index on ${p}_members (member)`);
    await sql.query(`create or replace function ${p}_open(project int) returns bigint language plpgsql stable as $$
      begin return (select count(*) from ${p}_tasks t where t.project = $1 and not t.done); end $$`);
    await sql.query(`insert into ${p}_projects select g, 'p' || g, false from generate_series(1, 8) g`);
    await sql.query(`insert into ${p}_members select g % 8 + 1, g % 5 from generate_series(1, 20) g on conflict do nothing`);
    await sql.query(`insert into ${p}_tasks select g, g % 8 + 1, 't' || g, g % 3 = 0, date '2026-01-01' + g from generate_series(1, 60) g`);
    await sql.query(`analyze ${p}_projects, ${p}_members, ${p}_tasks`);
  });
  after(() => sql.end());

  test("every published page is one committed version, never an older one", async () => {
    type Row = { id: number; version: number };
    await sql.query("drop table if exists oracle_pages");
    await sql.query("create table oracle_pages(id int primary key, version int not null)");
    await sql.query("insert into oracle_pages select g,0 from generate_series(1,$1::int) g", [10 * (rounds + 1)]);
    let last = 0;
    const seen: Row[][] = [];
    const inspect = (rows: readonly Row[]) => seen.push([...rows]);
    await using pages = await watchPages<Row>(5, ({after, limit, watch}) =>
      sql.watch<Row>("select * from oracle_pages where id > $1 order by id limit $2", [after?.id ?? 0,limit], watch),
      { onValue: inspect });
    inspect(pages.data);
    for (let i = 1; i <= rounds; i++) {
      const writer = async () => {
        for (let j = 0; j < 8; j++) await sql.query("update oracle_pages set version = version + 1");
      };
      await Promise.all([writer(), i % 2 ? pages.loadMore() : pages.nextPage()]);
      await pages.sync();
      assert.equal(pages.data[0]!.version, i * 8);
      assert.equal(pages.data[0]!.id, Math.floor(i / 2) * 10 + 1);
      assert.equal(pages.data.length, i % 2 ? 10 : 5);
      for (const rows of seen.splice(0)) {
        const { id, version } = rows[0]!;
        assert.ok(version >= last && version <= i * 8);
        assert.deepEqual(rows, Array.from({length: rows.length}, (_, j) => ({id: id+j, version})));
        last = version;
      }
    }
  });

  test("every state a feed shows is one committed version of what it loaded, and versions only go forward", async () => {
    type Row = { id: number; version: number };
    // Version v holds every id from 1 to n but those with id % 7 = v % 7, each at version v: one transaction makes each version from the last.
    const n = 70 * (rounds + 2);
    const present = (id: number, v: number) => id % 7 !== v % 7;
    const db = postgres(url!, { max: 4 });
    await db`drop table if exists oracle_feed`;
    await db`create table oracle_feed(id int primary key, version int not null)`;
    await db`insert into oracle_feed select g, 0 from generate_series(1, ${n}::int) g where g % 7 <> 0`;
    let version = 0;
    const write = async () => {
      const v = ++version;
      await db.begin(async (tx) => {
        await tx`update oracle_feed set version = ${v}`;
        await tx`delete from oracle_feed where id % 7 = ${v % 7}`;
        await tx`insert into oracle_feed select g, ${v} from generate_series(1, ${n}::int) g where g % 7 = ${(v - 1) % 7}`;
      });
    };
    const seen: Row[][] = [];
    let last = 0;
    try {
      await using feed = await db<Row[]>`select id, version from oracle_feed`.feed({ pageSize: 25, onValue: (rows) => seen.push([...rows]) });
      seen.push([...feed.data]);
      const audit = (final?: number) => {
        for (const rows of seen.splice(0)) {
          if (rows.length === 0) continue;
          const v = rows[0]!.version;
          assert.ok(v >= last, `version ${v} after ${last}`);
          last = v;
          // One version: every row at it, and every id it holds up to the last row shown, in order.
          const top = rows[rows.length - 1]!.id;
          const ids = Array.from({ length: top }, (_, i) => i + 1).filter((id) => present(id, v));
          assert.deepEqual(rows.map((r) => r.id), ids, `the ids at version ${v}`);
          assert.ok(rows.every((r) => r.version === v), `one version in a state at ${v}`);
        }
        if (final !== undefined) assert.equal(last, final);
      };
      for (let i = 1; i <= rounds; i++) {
        // Loads land among the commits, wherever their snapshots fall.
        const writers = (async () => {
          for (let j = 0; j < 6; j++) await write();
        })();
        await Promise.all([writers, feed.loadMore(), feed.loadMore(10)]);
        await feed.sync();
        audit(version);
        assert.ok(feed.data.length >= Math.min(n - n / 7 - 1, 30 * i), `${feed.data.length} rows loaded after round ${i}`);
      }
      await feed.loadAll();
      await feed.sync();
      seen.push([...feed.data]);
      audit(version);
      assert.equal(feed.data.length, Array.from({ length: n }, (_, i) => i + 1).filter((id) => present(id, version)).length);
    } finally {
      await db.end();
    }
  });

  test("every state a feed in its statement's order shows is a prefix of one committed version, and versions only go forward", async () => {
    type Row = { id: number; version: number; rank: number };
    // Each version reorders every row: a row's rank is a function of its id and the version, ties broken by the id.
    const n = 70 * (rounds + 2);
    const present = (id: number, v: number) => id % 7 !== v % 7;
    const rank = (id: number, v: number) => (id * (v + 3)) % 101;
    const orders = new Map<number, number[]>();
    const order = (v: number) => {
      let ids = orders.get(v);
      if (!ids) {
        ids = Array.from({ length: n }, (_, i) => i + 1).filter((id) => present(id, v));
        ids.sort((a, b) => rank(a, v) - rank(b, v) || a - b);
        orders.set(v, ids);
      }
      return ids;
    };
    const db = postgres(url!, { max: 4 });
    await db`drop table if exists oracle_feed_ranked`;
    await db`create table oracle_feed_ranked(id int primary key, version int not null, rank int not null)`;
    await db`insert into oracle_feed_ranked select g, 0, g * 3 % 101 from generate_series(1, ${n}::int) g where g % 7 <> 0`;
    let version = 0;
    const write = async () => {
      const v = ++version;
      await db.begin(async (tx) => {
        await tx`update oracle_feed_ranked set version = ${v}, rank = id * ${v + 3} % 101`;
        await tx`delete from oracle_feed_ranked where id % 7 = ${v % 7}`;
        await tx`insert into oracle_feed_ranked select g, ${v}, g * ${v + 3} % 101 from generate_series(1, ${n}::int) g where g % 7 = ${(v - 1) % 7}`;
      });
    };
    const seen: Row[][] = [];
    let last = 0;
    try {
      await using feed = await db<Row[]>`select id, version, rank from oracle_feed_ranked order by rank`.feed({ pageSize: 25, onValue: (rows) => seen.push([...rows]) });
      seen.push([...feed.data]);
      const audit = (final?: number) => {
        for (const rows of seen.splice(0)) {
          if (rows.length === 0) continue;
          const v = rows[0]!.version;
          assert.ok(v >= last, `version ${v} after ${last}`);
          last = v;
          assert.ok(rows.every((r) => r.version === v && r.rank === rank(r.id, v)), `one version in a state at ${v}`);
          // What is loaded is every row of that version up to the last one shown, in the statement's order.
          const ids = order(v);
          const end = ids.indexOf(rows[rows.length - 1]!.id);
          assert.deepEqual(rows.map((r) => r.id), ids.slice(0, end + 1), `the rows at version ${v}`);
        }
        if (final !== undefined) assert.equal(last, final);
        for (const v of orders.keys()) if (v < last) orders.delete(v);
      };
      for (let i = 1; i <= rounds; i++) {
        const writers = (async () => {
          for (let j = 0; j < 6; j++) await write();
        })();
        await Promise.all([writers, feed.loadMore(), feed.loadMore(10)]);
        await feed.sync();
        audit(version);
      }
      await feed.loadAll();
      await feed.sync();
      seen.push([...feed.data]);
      audit(version);
      assert.deepEqual(feed.data.map((r) => r.id), order(version));
    } finally {
      await db.end();
    }
  });

  test(`${rounds} rounds of concurrent writes`, async () => {
    const statements: { text: string; params?: unknown[]; key?: (r: Record<string, unknown>) => unknown }[] = [
      { text: `select id, title, done from ${p}_tasks where project = 3 order by id`, key: (r) => r.id },
      { text: `select id, due from ${p}_tasks where project = 2 and due between '2026-01-10' and '2026-02-10' order by due, id` },
      { text: `select t.id, t.title from ${p}_members m join ${p}_tasks t on t.project = m.project where m.member = 1 and not t.done order by t.id`, key: (r) => r.id },
      { text: `select p.id, p.name from ${p}_projects p where not p.archived and exists (select 1 from ${p}_members m where m.project = p.id and m.member = 2) order by p.id`, key: (r) => r.id },
      { text: `select project, count(*)::int4 as n, count(*) filter (where done)::int4 as finished from ${p}_tasks group by project order by project` },
      { text: `select id, title from ${p}_tasks where not done order by due desc, id limit 5`, key: (r) => r.id },
      { text: `select p.id, ${p}_open(p.id) as open from ${p}_projects p where p.id in (1, 4) order by p.id` },
      { text: `select count(*)::int4 as n from ${p}_tasks where project = 5 and due is null` },
      // A UNION ALL of two tables whose keys collide: a probe for one key reads both arms.
      { text: `select id, title as label, 't' as src from ${p}_tasks where project = 2 and not done union all select id, name, 'p' from ${p}_projects where not archived order by src, id` },
      { text: `select id, title as label, 't' as src from ${p}_tasks where project < 4 union all select id, name, 'p' from ${p}_projects where not archived order by label, src, id limit 6` },
      // A UNION: a row there while either arm has it, each probed by its values in both.
      { text: `select project as id from ${p}_tasks where not done union select id from ${p}_projects where archived order by id` },
      { text: `select title as label, project as n from ${p}_tasks where project < 3 union select name, id from ${p}_projects where not archived order by label, n` },
    ];
    // The same statements with other parameters: these rerun as families, one executor state run again for each, so that each node of each shape has to start over.
    const family = (text: string, ...each: unknown[][]) => each.map((params) => ({ text, params }));
    statements.push(
      ...family(`select t.id, t.title from ${p}_members m join ${p}_tasks t on t.project = m.project where m.member = $1 and not t.done order by t.id`, [0], [3], [4]),
      ...family(`select id, title from ${p}_tasks where not done and project = $1 order by due desc nulls last, id limit $2 offset 0`, [2, 1], [3, 3], [5, 7]),
      ...family(`select p.id, p.name from ${p}_projects p where not p.archived and exists (select 1 from ${p}_members m where m.project = p.id and m.member = $1) order by p.id`, [1], [3]),
      ...family(`select project, count(*)::int4 as n from ${p}_tasks where due >= $1::date group by project order by project`, ["2026-01-20"], ["2026-02-10"]),
      ...family(`select id, (select count(*)::int4 from ${p}_projects where archived) as archived from ${p}_tasks where project = $1 order by id`, [2], [7]),
      ...family(`select id, row_number() over (order by due, id)::int4 as r from ${p}_tasks where project = $1 order by id`, [3], [8]),
      ...family(`select id, project, rn from (select id, project, row_number() over (partition by project order by due, id) as rn from ${p}_tasks) s where rn <= $1 order by project, rn`, [1], [3]),
      { text: `select id, project, count(*) filter (where done) over (partition by project) as finished from ${p}_tasks order by finished, id`, key: (r) => r.id },
      ...family(`with x as materialized (select id, project from ${p}_tasks where project = $1) select x.id, m.member from x left join ${p}_members m on m.project = x.project order by 1, 2`, [1], [5]),
      ...family(`select t.id, g from ${p}_tasks t, generate_series(1, $1::int) g where t.project = 2 order by t.id, g`, [1], [2]),
      ...family(`select id from ${p}_tasks where project = $1 union select id from ${p}_tasks where project = $2 order by 1`, [1, 2], [3, 4]),
      ...family(`select p.id, (select count(*)::int4 from ${p}_tasks t where t.project = p.id and t.done = $1) as n from ${p}_projects p order by p.id`, [true], [false]),
      ...family(`select distinct on (project) project, id from ${p}_tasks where id > $1 order by project, id`, [5], [40]),
      ...family(`select t.id, p.name from ${p}_tasks t join ${p}_projects p on p.id = t.project where t.id > $1 order by t.id`, [10], [50]),
      ...family(`select id from ${p}_tasks where project = any($1::int[]) order by id offset 0`, ["{1,2}"], ["{3,4,5}"]),
    );
    const lives = await Promise.all(statements.map((s) => sql.as(as).watch<Record<string, unknown>>(s.text, s.params ?? [], s.key ? { key: s.key } : {})));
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
            await tx.query(write());
            await tx.query("savepoint s");
            await tx.query(write());
            if (rand(2) === 0) await tx.query("rollback to savepoint s");
            await tx.query(write());
            if (rand(5) === 0) throw new Error("rolled back");
          })
          .catch((e: Error) => {
            if (e.message !== "rolled back" && !/deadlock|could not serialize/.test(e.message)) throw e;
          });
      }
    };

    // Statistics moving under the runs: a plan can change, and no read set or result may depend on it.
    const analyzer = async () => {
      for (let i = 0; i < 5; i++) await sql.query(`analyze ${p}_projects, ${p}_members, ${p}_tasks`);
    };

    // Every live result must come to equal a fresh run of its statement, each batch's events
    // rebuilding its value from the one before.
    const settle = async (when: string) => {
      for (let i = 0; i < statements.length; i++) {
        const fresh = await sql.query<Record<string, unknown>>(statements[i]!.text, statements[i]!.params ?? []);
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
      await Promise.all([writer(), writer(), writer(), writer(), analyzer()]);
      await settle(`round ${round}`);
      for (let step = 0; step < 6; step++) {
        const w = write();
        await sql.query(w);
        await settle(`round ${round}, after ${w}`);
      }
    }
    // A clean stream: no result was found to differ from the worker's.
    assert.deepEqual(lives.map((l) => l.repairCount), lives.map(() => 0));
    {
      const worker = standby ? new Postgres(standby, { max: 1 }) : sql;
      const [{ s }] = (await worker.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }];
      if (standby) await worker.end();
      assert.ok(JSON.parse(s).families > 0, "the statements with other parameters ran as families");
    }
    await Promise.all(lives.map((l) => l.close()));
  });
});

// The same writes through the statements the delta path takes, each delivered state held against a
// real query: the commits are put in one order, a table of the same shape is filled with the rows as
// that order leaves them, and the statement run on it. So a state is right only if Postgres itself
// returns it from the commits up to some point, and those points only move forward. Then writers with
// no order among them, for the races, the results checked against the tables as they end.
describe("the live oracle, the delta path", { skip }, () => {
    const db = Object.assign(new URL(url!), { pathname: "/kyber_test_delta_oracle" }).href;
    const admin = new Postgres(url!, { max: 1 });
    const replica = standbyFor(db);
    const sql = new Postgres(db, { max: 8, ...(replica && { watchUrl: replica.url }) });
    const worker = replica?.worker ?? sql;
    const control = standby ? new Postgres(standby, { max: 1 }) : admin;
    // One connection, whose temporary tables are the shadows.
    const shadow = new Postgres(db, { max: 1 });
    const drop = async () => {
      await control.query("select pg_terminate_backend(pid) from pg_stat_activity where datname = 'kyber_test_delta_oracle' and backend_type = 'kyber worker'");
      for (let i = 0; i < 100 && (await control.query("select 1 from pg_replication_slots where database = 'kyber_test_delta_oracle' and active")).length > 0; i++) await sleep(50);
      await dropWithWorker(admin, "kyber_test_delta_oracle");
    };
    // No key: a table logged whole is keyed by its whole row, its copies a multiset.
    const tables: Record<string, string[]> = { items: ["id"], full_rows: ["id"], pairs: ["a", "b"], rev: ["a", "b"], uidx: ["c", "d"], full_rev: ["a", "b"], copies: [] };
    before(async () => {
      await drop();
      await admin.query("create database kyber_test_delta_oracle template template0");
      // Each statement's first two changes are run as well as probed, each held against the other; the rest take the path alone.
      await admin.query("alter database kyber_test_delta_oracle set kyber.delta_probation = 2");
      await sql.query("create extension kyber");
      await sql.query(`create table items (id int primary key, owner int not null, rank int, title text collate "C", at timestamptz, flag bool not null default false, big text)`);
      await sql.query("alter table items alter big set storage external");
      await sql.query("create index on items (owner)");
      await sql.query("create index on items (at)");
      await sql.query("create table full_rows (id int primary key, owner int not null, v text)");
      await sql.query("alter table full_rows replica identity full");
      // A standby never sees unlogged rows. On a primary, two tables unlogged and tracked, whose rows reach the path through kyber.track's triggers, in transactions that write logged tables too.
      await sql.query("create " + (standby ? "" : "unlogged ") + "table pairs (a int, b int, owner int not null, v text, primary key (a, b))");
      await sql.query("create index on pairs (owner)");
      // Keys whose index lists its columns against their numbers, one of them after a dropped column; a stored generated column; a column added with a default after the rows were written.
      // Few rows, so that the writes keep reaching the one row a statement reads.
      await sql.query("create table rev (a int, gone text, b int, owner int not null, v text, s int generated always as (owner * 2) stored, primary key (b, a))");
      await sql.query("create index on rev (owner)");
      await sql.query("create " + (standby ? "" : "unlogged ") + "table uidx (id int, c text collate \"C\" not null, d int not null, owner int not null, v text)");
      await sql.query("create unique index uidx_key on uidx (d, c)");
      await sql.query("alter table uidx replica identity using index uidx_key");
      await sql.query("create index on uidx (owner)");
      if (!standby) await sql.query("select kyber.track('pairs'), kyber.track('uidx')");
      await sql.query("create table full_rev (a int, b int, owner int not null, v text, primary key (b, a))");
      await sql.query("alter table full_rev replica identity full");
      await sql.query("create index on full_rev (owner)");
      await sql.query("create table copies (g int not null, v int)");
      await sql.query("alter table copies replica identity full");
      await sql.query("create table audit (seq bigserial primary key, xid text not null, tab text not null, old_row jsonb, new_row jsonb)");
      await sql.query("create table commits (xid text primary key, ord bigint not null)");
      await sql.query("create sequence commit_order");
      await sql.query(`create function audited() returns trigger language plpgsql as $$ begin
        insert into audit (xid, tab, old_row, new_row) values (pg_current_xact_id()::text, tg_table_name, case when tg_op <> 'INSERT' then to_jsonb(old) end, case when tg_op <> 'DELETE' then to_jsonb(new) end);
        return null; end $$`);
      for (const t of Object.keys(tables)) await sql.query(`create trigger a after insert or update or delete on ${t} for each row execute function audited()`);
      await sql.query(`insert into items select g, g % 8, case when g % 5 > 0 then g % 17 end, 't' || (g % 13), timestamptz '2026-01-01 00:00:00+00' + g * interval '1 day', g % 3 = 0, case when g % 20 = 0 then repeat('b', 9000) end from generate_series(1, 120) g`);
      await sql.query(`insert into full_rows select g, g % 6, 'v' || g from generate_series(1, 60) g`);
      await sql.query(`insert into pairs select g % 7, g, g % 4, 'p' || g from generate_series(1, 60) g`);
      await sql.query("insert into rev (a, b, owner, v) select a, b, (a + b) % 4, 'r' || a || b from generate_series(1, 4) a, generate_series(1, 3) b");
      await sql.query("alter table rev add column added text default 'was missing'");
      await sql.query("alter table rev drop column gone");
      await sql.query("insert into uidx select c * 10 + d, 'c' || c, d, (c + d) % 4, 'u' || c || d from generate_series(0, 2) c, generate_series(1, 3) d");
      await sql.query("insert into full_rev select a, b, (a + b) % 4, 'f' || a || b from generate_series(1, 10) a, generate_series(1, 6) b");
      await sql.query("insert into copies select g % 5, g % 3 from generate_series(1, 40) g");
      await sql.query("analyze items, full_rows, pairs, rev, uidx, full_rev, copies");
      for (const t of Object.keys(tables)) await shadow.query(`create temp table shadow_${t} (like ${t} including defaults)`);
      // SQL functions Postgres inlines, each with a twin over its shadow: the statements that call them take the path through their bodies.
      for (const [db, t] of [[sql, ""], [shadow, "shadow_"]] as const) {
        await db.query(`create function ${t}items_owned(o int) returns table (id int, owner int, rank int, title text) language sql stable as $$ select id, owner, rank, title from ${t}items where owner = o $$`);
        await db.query(`create function ${t}pairs_owned(o int) returns table (a int, b int, v text) language sql stable begin atomic select a, b, v from ${t}pairs where owner = o; end`);
      }
    });
    after(async () => {
      try {
        await replica?.worker.end();
        await sql.end();
        await shadow.end();
        await drop();
      } finally {
        if (standby) await control.end();
        await admin.end();
      }
    });

    test(`${rounds} rounds, every delivered state a real query's`, { timeout: 1_800_000 }, async (t) => {
      // `runs`: at most one row by a unique index, which a run answers as a probe would.
      const statements: { table: string; text: string; params?: unknown[]; as?: { settings: Record<string, string> }; runs?: boolean; bag?: boolean }[] = [
        { table: "items", text: "select * from {} where id = 7", runs: true },
        { table: "items", text: "select id, owner, rank, title, at, flag from {} where id = $1", params: [8], runs: true },
        { table: "items", text: "select id, owner, rank from {} where owner = $1 order by rank, id", params: [3] },
        { table: "items", text: "select id, rank, title from {} where owner = any($1::int[]) and rank > 5 order by rank desc nulls last, id desc", params: [[1, 2]] },
        { table: "items", text: "select id, title, at from {} where flag order by title, id" },
        { table: "items", text: "select id, upper(title) as loud, rank + 1 as next, coalesce(rank, -1) as r from {} where owner = 4 order by r desc, id" },
        { table: "items", text: "select id, at from {} where at >= '2026-02-01 00:00:00+00' and at < '2026-03-15 00:00:00+00' and rank is not null order by at, id" },
        { table: "items", text: "select id, owner, big from {} where owner = 5 order by id" },
        // By its index: a sequential scan says nothing of which row it returned, and this result does not show its key.
        { table: "items", text: "select owner, rank, title from {} where id = 21", as: { settings: { enable_seqscan: "off" } }, runs: true },
        { table: "items", text: "select id, rank, title from {} where owner = $1 order by rank desc nulls last, id limit 3", params: [6] },
        { table: "items", text: "select id, at, flag from {} order by at desc, id limit 5" },
        { table: "items", text: "select id, title from {} where flag order by title, id desc limit $1", params: [4] },
        { table: "full_rows", text: "select id, owner, v from {} where owner = 2 order by id" },
        { table: "pairs", text: "select a, b, v from {} where owner = 1 order by b, a" },
        { table: "pairs", text: "select a, b, v from {} where a = 3 and b = 3", runs: true },
        { table: "rev", text: "select v, s, added from {} where b = 3 and a = 3", as: { settings: { enable_seqscan: "off" } }, runs: true },
        { table: "rev", text: "select a, b, s, added from {} where owner = 1 order by s, b, a" },
        { table: "rev", text: "select a, b, v from {} where owner = 2 order by b desc, a limit 2" },
        { table: "uidx", text: "select v from {} where d = 2 and c = 'c2'", as: { settings: { enable_seqscan: "off" } }, runs: true },
        { table: "uidx", text: "select c, d, v from {} where owner = 1 order by d, c" },
        { table: "full_rev", text: "select a, b, v from {} where owner = 1 order by b, a" },
        { table: "items", text: "select id, owner, rank from {}_owned($1) order by rank, id", params: [2] },
        { table: "items", text: "select id, rank, title from {}_owned($1) where rank > 3 order by rank desc nulls last, id limit 3", params: [7] },
        { table: "pairs", text: "select a, b, v from {}_owned(2) order by b, a" },
        // With no ORDER BY a result is a multiset, held against Postgres's as one; the last two show no key, so equal rows repeat.
        { table: "items", text: "select id, owner, rank from {} where owner = $1", params: [3], bag: true },
        { table: "pairs", text: "select a, b, v from {} where owner = 1", bag: true },
        { table: "items", text: "select owner, rank from {} where flag", bag: true },
        { table: "items", text: "select rank, title from {}_owned($1)", params: [5], bag: true },
        // Windows, a partition's probe each: by the rows the worker remembers, the log's whole old rows, a tracked table's, an identity index's.
        { table: "items", text: "select id, owner, rank, row_number() over (partition by owner order by rank nulls first, id) as rn from {} where owner <= 3 order by owner, rn" },
        { table: "items", text: "select id, owner, r from (select id, owner, rank() over (partition by owner order by rank desc nulls last) as r from {}) s where r <= 2 order by owner, r, id" },
        { table: "full_rows", text: "select id, owner, count(*) over (partition by owner) as n, min(v) over (partition by owner) as least from {} order by owner, id" },
        { table: "pairs", text: "select a, b, owner, dense_rank() over (partition by owner order by v) as r from {} order by owner, r, b, a" },
        { table: "full_rev", text: "select a, b, owner, lag(v) over (partition by owner order by b, a) as prev from {} order by owner, b, a" },
        { table: "uidx", text: "select c, d, owner, sum(d) over (partition by owner) as total from {} order by owner, d, c" },
        { table: "rev", text: "select a, b, owner, count(*) over (partition by owner order by s groups between 1 preceding and 1 following) as near from {} order by owner, s, b, a" },
        // Windows with no ORDER BY, as Neon writes them: a partition's rows a multiset, the first of each by a subquery's row number.
        { table: "items", text: "select id, owner, rank, row_number() over (partition by owner order by rank nulls first, id) as rn from {} where owner <= 3", bag: true },
        { table: "full_rows", text: "select id, owner, rn from (select id, owner, row_number() over (partition by owner order by id desc) as rn from {}) s where rn <= 2", bag: true },
        // A table with no key, each row its own key and its copies under it.
        { table: "copies", text: "select g, v from {} where g < 3", bag: true },
        { table: "copies", text: "select g, v, g * 10 + v as gv from {} where v is not null", bag: true },
      ];
      const on = (s: { text: string; table: string }) => s.text.replaceAll("{}", s.table);
      await replica?.replayed(sql);
      const before = JSON.parse(((await worker.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s);
      const lives = await Promise.all(statements.map((s) => (s.as ? sql.as(s.as) : sql).watch<Record<string, unknown>>(on(s), (s.params ?? []) as never)));
      const readers = lives.map((l) => new Reader(l));
      await Promise.all(lives.map((l) => l.sync()));
      const server = async () => JSON.parse(((await worker.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s) as { reruns: number; deltas: number; delta_queries: number; probation_passes: number; probation_failures: number };
      assert.equal((await server()).delta_queries - before.delta_queries, statements.filter((s) => !s.runs).length, "every statement but those of one row is on the path");

      const rand = randomFrom(987654321);
      const value = (n: number, each: number) => (rand(each) === 0 ? "null" : String(rand(n)));
      const write = (): string => {
        const id = 1 + rand(140);
        switch (rand(28)) {
          case 24:
            return `insert into copies values (${rand(5)}, ${value(3, 6)})`;
          case 25:
            return `update copies set v = ${value(3, 6)} where ctid = (select ctid from copies where g = ${rand(5)} and v = ${rand(3)} limit 1)`;
          case 26:
            return `delete from copies where ctid = (select ctid from copies where g = ${rand(5)} limit 1)`;
          case 27:
            return `update copies set g = ${rand(5)} where g = ${rand(5)} and v = ${rand(3)}`;
          case 16:
            return `insert into rev (a, b, owner, v) values (${1 + rand(4)}, ${1 + rand(3)}, ${rand(4)}, 'n${rand(50)}') on conflict (b, a) do update set v = excluded.v, owner = excluded.owner`;
          case 17:
            return `update rev set a = ${1 + rand(4)}, b = ${1 + rand(3)} where a = ${1 + rand(4)} and b = ${1 + rand(3)}`;
          case 18:
            return `delete from rev where a = ${1 + rand(4)} and b = ${1 + rand(3)}`;
          case 19:
            return `update rev set v = v || '.', owner = ${rand(4)} where a = ${1 + rand(4)} and b = ${1 + rand(3)}`;
          case 20:
            return `insert into uidx values (${rand(90)}, 'c${rand(3)}', ${1 + rand(3)}, ${rand(4)}, 'n${rand(50)}') on conflict (d, c) do update set v = excluded.v, owner = excluded.owner`;
          case 21:
            return `update uidx set c = 'c${rand(3)}', v = v || '.' where d = ${1 + rand(3)} and c = 'c${rand(3)}'`;
          case 22:
            return `delete from uidx where d = ${1 + rand(3)} and c = 'c${rand(3)}'`;
          case 23:
            return rand(2) === 0 ? `update full_rev set a = ${1 + rand(10)}, owner = ${rand(4)} where a = ${1 + rand(10)} and b = ${1 + rand(6)}` : `insert into full_rev values (${1 + rand(10)}, ${1 + rand(6)}, ${rand(4)}, 'n') on conflict (b, a) do update set v = excluded.v || '.'`;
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
      // Without the preload, before Postgres 16 (or with no WAL sender to wake), nothing wakes the worker for a commit, and it looks every 10 ms: commits closer together than that reach a query in one pass, where applying them costs more than a run, and it runs. So there each writer leaves a look between its commits, and the delta path is held to taking most writes as everywhere else.
      const [{ v, senders }] = (await sql.query<{ v: number; senders: number }>("select current_setting('server_version_num')::int as v, current_setting('max_wal_senders')::int as senders")) as [{ v: number; senders: number }];
      const polled = !before.preloaded && (v < 160000 || senders === 0);
      // A transaction of a few writes, some rolled back to a savepoint, some rolled back whole; in
      // order, it takes its place in the commits' one order as its last act.
      const writer = async (ordered: boolean, n: number) => {
        for (let i = 0; i < n; i++) {
          if (polled && i > 0) await sleep(40);
          await sql
            .transaction(async (tx) => {
              await tx.query(write());
              if (rand(3) === 0) {
                await tx.query("savepoint s");
                await tx.query(write());
                if (rand(2) === 0) await tx.query("rollback to savepoint s");
              }
              if (rand(2) === 0) await tx.query(write());
              if (rand(8) === 0) throw new Error("rolled back");
              if (ordered) {
                await tx.query("select pg_advisory_xact_lock(4242)");
                await tx.query("insert into commits values (pg_current_xact_id()::text, nextval('commit_order')) on conflict do nothing");
              }
            })
            .catch((e: Error) => {
              if (e.message !== "rolled back" && !/deadlock|could not serialize|duplicate key/.test(e.message)) throw e;
            });
        }
      };
      const json = (v: unknown) => JSON.stringify(v, replacer);
      // A row's place in a table's state: its key, or with none its text and which of its copies it is.
      const copy = (state: Map<string, unknown>, row: Record<string, unknown>, free: boolean) => {
        for (let n = 0; n <= state.size; n++) if (state.has(`${json(row)}#${n}`) !== free) return `${json(row)}#${n}`;
        return `${json(row)}#none`;
      };
      const rowsOf = async (t: string) => {
        const map = new Map<string, unknown>();
        for (const { r } of await sql.query<{ r: Record<string, unknown> }>(`select to_jsonb(x) as r from ${t} x`)) map.set(tables[t]!.length === 0 ? copy(map, r, true) : tables[t]!.map((k) => r[k]).join("|"), r);
        return map;
      };
      const look = (i: number, v: unknown) => (statements[i]!.bag ? json((v as unknown[]).map(json).sort()) : json(v));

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
              if (e.old_row) state.delete(keys.length === 0 ? copy(state, e.old_row, false) : keys.map((k) => e.old_row![k]).join("|"));
              if (e.new_row) state.set(keys.length === 0 ? copy(state, e.new_row, true) : keys.map((k) => e.new_row![k]).join("|"), e.new_row);
            }
          }
        };
        const real = async () => {
          await shadow.query(`delete from shadow_${s.table}`);
          await shadow.query(`insert into shadow_${s.table} select * from jsonb_populate_recordset(null::shadow_${s.table}, $1::jsonb)`, [JSON.stringify([...state.values()])]);
          return look(i, await shadow.query(on({ text: s.text, table: `shadow_${s.table}` }), (s.params ?? []) as never));
        };
        for (const b of readers[i]!.drain()) {
          checked++;
          for (const x of b.txids) if (place.has(x)) advance(place.get(x)!);
          // A rerun can show commits it does not name yet: only a later point can be its answer, never an earlier one.
          const got = look(i, b.value);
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
        await sql.query("truncate commits, audit");
        for (const r of readers) r.drain();
        await Promise.all([writer(true, 25), writer(true, 25), writer(true, 25), writer(true, 25)]);
        await Promise.all(lives.map((l) => l.sync()));
        const audit = await sql.query<{ xid: string; tab: string; old_row: Record<string, unknown> | null; new_row: Record<string, unknown> | null }>("select a.xid, a.tab, a.old_row, a.new_row from audit a join commits c using (xid) order by c.ord, a.seq");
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
        for (let i = 0; i < statements.length; i++) assert.equal(look(i, lives[i]!.data), look(i, await sql.query(on(statements[i]!), (statements[i]!.params ?? []) as never)), `round ${round}: ${statements[i]!.text}`);
        if (round % 3 === 0) await sql.query("analyze items");
      }
      const state = await server();
      t.diagnostic(`${state.deltas} deltas, ${state.reruns} reruns, ${state.probation_passes} changes through probation, ${checked} states checked`);
      assert.ok(state.deltas > state.reruns, `the writes went through the delta path: ${state.deltas} deltas, ${state.reruns} reruns`);
      assert.ok(state.probation_passes > 0, "changes went through probation");
      assert.equal(state.probation_failures, 0, "and every one agreed with its run");
      assert.deepEqual(lives.map((l) => l.repairCount), lives.map(() => 0), "no repair");
      await Promise.all(lives.map((l) => l.close()));
    });

    // A probe reads the batch's snapshot, which can show a commit decoding has not reached yet: a state that showed the rows that commit's changes named, and not the rest, would be half of it.
    test(`${rounds * 2} s of transfers, no delivered state half of a commit`, { timeout: 600_000 }, async (t) => {
      const groups = 100;
      await sql.query("create table transfers (id int primary key, grp int not null, bal int not null)");
      await sql.query("create index on transfers (grp)");
      await sql.query(`insert into transfers select g, g % ${groups}, 100 from generate_series(0, ${groups * 4 - 1}) g`);
      await sql.query("analyze transfers");
      let states = 0;
      const torn: string[] = [];
      const lives = await Promise.all(Array.from({ length: groups }, (_, g) => sql.watch<{ id: number; bal: number }>("select id, bal from transfers where grp = $1 order by id", [g], {
        key: (r) => r.id,
        onValue: (rows) => {
          states++;
          const sum = rows.reduce((n, r) => n + r.bal, 0);
          if (sum !== 400) torn.push(`group ${g} sums to ${sum}: ${JSON.stringify(rows)}`);
        },
      })));
      await Promise.all(lives.map((l) => l.sync()));
      let stop = false;
      const writer = async (w: number) => {
        const rand = randomFrom(4242 + w);
        while (!stop) {
          // Two rows of one group, in id order, so that writers do not deadlock.
          const g = rand(groups);
          const [x, y] = [g + groups * rand(2), g + groups * (2 + rand(2))];
          await sql.transaction(async (tx) => {
            // Half the writers commit asynchronously: such a commit can be visible before its record is flushed, which decoding stops at.
            if (w % 2 === 1) await tx.query("set local synchronous_commit = off");
            await tx.query("update transfers set bal = bal - 1 where id = $1", [x]);
            await tx.query("update transfers set bal = bal + 1 where id = $1", [y]);
          });
        }
      };
      const writers = Array.from({ length: 6 }, (_, w) => writer(w));
      await sleep(rounds * 2000);
      stop = true;
      await Promise.all(writers);
      await Promise.all(lives.map((l) => l.sync()));
      for (const [g, l] of lives.entries()) assert.deepEqual(l.data, await sql.query("select id, bal from transfers where grp = $1 order by id", [g]));
      const state = JSON.parse(((await worker.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s) as { probes: number };
      t.diagnostic(`${states} states, ${state.probes} probes`);
      assert.deepEqual(torn.slice(0, 3), [], `${torn.length} of ${states} states were half of a commit`);
      assert.ok(state.probes > 0, "the transfers went through probes");
      await Promise.all(lives.map((l) => l.close()));
    });
  });
