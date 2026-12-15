// The postgres.js-compatible `sql` against a real server: KYBER_TEST_PG names a throwaway one. It
// makes and drops a database of its own, kyber_test_compat, for the types it creates; its live tests
// skip unless kyber is created in the test database.
import assert from "node:assert/strict";
import diagnostics from "node:diagnostics_channel";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { after, before, describe, test } from "node:test";
import postgres, { exact, type LiveTrace } from "../src/index.ts";
import { Postgres } from "./reference/index.ts";
import { dropWithWorker, later, liveSkip, sleep } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skip = url ? false : "KYBER_TEST_PG names no test database";
const noLive = await liveSkip(url);
/** A query as code without types sees it. */
type Watchable = { watch(): Promise<unknown> };

const db = url ? Object.assign(new URL(url), { pathname: "/kyber_test_compat" }).href : "";

/** A value of every kind the driver's type tests cover, and the types a database creates. */
const VALUES = `
  9007199254740993::int8 as i8, 1.5::float8 as f8, 'NaN'::float8 as nan, 'Infinity'::float4 as inf4, 2::int2 as i2,
  7::int4 as i4, 26::oid as o, true as yes, 12345678901234567890.123::numeric as n, 'NaN'::numeric as nn,
  '2026-10-22 14:46:00.123456+02'::timestamptz as tz, '2026-10-22 14:46:00.5'::timestamp as ts, '2026-10-22'::date as d,
  'infinity'::timestamptz as tz_inf, '-infinity'::date as d_neg, '12345-01-01 10:00:00.5+00'::timestamptz as far,
  '0002-06-01 12:00:00+00 BC'::timestamptz as bc, '1 year 2 mons 3 days 04:05:06.789'::interval as iv, '-1 days'::interval as neg,
  '{"a":[1,2]}'::jsonb as j, '{"snake_key":{"inner_key":1}}'::json as snake, '\\x00ff'::bytea as by,
  array[1, null, 3]::int4[] as arr, array['a,b', 'c"d', null]::text[] as tarr, array[[1, 2], [3, 4]]::int8[] as i8s,
  array[1.5]::float8[] as f8s, array[true, false]::bool[] as bools, array['2026-10-22 14:46:00.5+00']::timestamptz[] as tzs,
  array['1 day']::interval[] as ivs, '{}'::int4[] as empty, array['\\x01']::bytea[] as bys, array['{"a":1}']::jsonb[] as jss,
  array['2026-10-22']::date[] as ds, '7a2e5bd2-6f1c-4e5d-9a3b-2f8e1c0d4b6a'::uuid as u, '10.0.0.1'::inet as ip,
  '12:00:01.5'::time as t, '12:00+02'::timetz as ttz, B'101'::bit(3) as bits, point(1, 2) as pt, 'a b'::tsvector as tsv,
  'x'::char(3) as ch, 'n'::name as nm, '[1,5)'::int4range as r, 'happy'::mood as mood, array['happy', 'sad']::mood[] as moods,
  7::big as one_big, array[1, 2]::big[] as bigs, row(1, 'a')::pair as comp, null::text as nul, ''::text as emp,
  'a=>1'::hstore as h, 'Ada'::text as owner_name`;

/** The ways a codebase reads its values: postgres.js's own, camelCase names, kybersql's exact values, and both. */
const CONFIGS = [
  { name: "postgres.js's values", options: {} },
  { name: "postgres.camel", options: { transform: postgres.camel } },
  { name: "kybersql's exact values", options: { types: exact } },
  { name: "exact values and postgres.camel", options: { types: exact, transform: postgres.camel } },
] as const;

describe("the postgres.js-compatible sql", { skip }, () => {
  const admin = new Postgres(url!, { max: 1 });
  let sql: ReturnType<typeof postgres>;
  before(async () => {
    await dropWithWorker(admin, "kyber_test_compat");
    await admin.query("create database kyber_test_compat template template0");
    sql = postgres(db, { max: 4, onnotice: () => {} });
    await sql`create extension hstore`;
    if (!noLive) await sql`create extension kyber`;
    await sql`create type mood as enum ('happy', 'sad')`;
    await sql`create domain big as int8`;
    await sql`create type pair as (n int, s text)`;
    // The types it created, learned by a client of its own.
    await sql.end();
    sql = postgres(db, { max: 4, onnotice: () => {} });
  });
  after(async () => {
    await sql?.end();
    await dropWithWorker(admin, "kyber_test_compat");
    await admin.end();
  });

  test("it is postgres.js's instance: its options, statics, helpers and errors", async () => {
    assert.equal(typeof postgres.camel, "object");
    assert.equal(postgres.PostgresError, sql.PostgresError);
    assert.equal(sql.options.max, 4);
    const users = [{ name: "Murray", age: 68 }, { name: "Walter", age: 80 }];
    const q = sql`insert into users ${sql(users, "name", "age")}`;
    assert.equal(q.text, 'insert into users ("name","age")values($1,$2),($3,$4)');
    const result = await sql`select 1 as one`;
    assert.equal(result.count, 1);
    assert.equal(result.command, "SELECT");
    const e = await sql`select 1/0`.catch((e) => e);
    assert.ok(e instanceof postgres.PostgresError);
    assert.equal(e.code, "22012");
  });

  test("a query is still a query: awaited, nested in another, and given watch of its own", async () => {
    const id = sql`id = ${1}`;
    assert.equal(typeof (id as { watch?: unknown }).watch, "function");
    const [row] = await sql`select * from (select 1 as id) t where ${id}`;
    assert.deepEqual(row, { id: 1 });
  });

  for (const config of CONFIGS) {
    test(`${config.name}: a live query's rows are the awaited query's, first and after a change`, { skip: noLive }, async () => {
      const c = postgres(db, { max: 2, onnotice: () => {}, ...config.options } as never);
      try {
        await c`drop table if exists compat_values`;
        await c.unsafe(`create table compat_values as select 1 as id, ${VALUES}`);
        const query = () => c`select * from compat_values order by id`;
        const awaited = await query();
        await using live = await query().watch({ key: (row) => row.id });
        assert.deepEqual(live.initialData, [...awaited]);
        const { txid } = (await c.unsafe(`insert into compat_values select 2 as id, ${VALUES} returning pg_current_xact_id()::text as txid`))[0]!;
        await live.awaitTxId(txid);
        assert.deepEqual(live.data, [...(await query())]);
      } finally {
        await c.end();
      }
    });

    test(`${config.name}: a parameter of every kind is the value the awaited query sends`, { skip: noLive }, async () => {
      const c = postgres(db, { max: 2, onnotice: () => {}, ...config.options } as never);
      try {
        const query = () => c`
          select ${new Date(Date.UTC(2026, 9, 22, 12, 0, 0, 123))}::timestamptz as at, ${"2026-10-22 14:46:00.123456+02"}::timestamptz as text_at,
                 ${2n ** 60n}::int8 as big, ${Buffer.from([1, 2, 255])}::bytea as bytes, ${c.json({ a: [1, "x"] })} as doc,
                 ${[1, 2, 3]}::int4[] as ints, ${true}::bool as yes, ${1.5}::float8 as f, ${"it's"}::text as s, ${null}::text as nothing,
                 ${"2026-10-22"}::date as day, ${"1 day"}::interval as span, ${"happy"}::mood as mood,
                 '$1' as literal, $$ $2 $$ as dollar_quoted, ${new Date(Date.UTC(2026, 0, 1))} as untyped_at, ${Buffer.from([7])} as untyped_bytes,
                 ${false} as untyped_no, ${-(2n ** 62n)} as untyped_big, ${[new Date(Date.UTC(1999, 11, 31, 23, 59, 59))]} as untyped_ats,
                 ${c.json([1, { b_c: null }])} as untyped_doc, ${c.typed("10.0.0.1", 869)} as untyped_inet /* $3 */ -- $4
                 `;
        const awaited = await query();
        await using live = await query().watch();
        assert.deepEqual(live.initialData, [...awaited]);
      } finally {
        await c.end();
      }
    });
  }

  describe("as an identity", () => {
    let one: ReturnType<typeof postgres>;
    before(async () => {
      await sql`do $$ begin if not exists (select 1 from pg_roles where rolname = 'kyber_compat_user') then create role kyber_compat_user; end if; end $$`;
      await sql`drop table if exists compat_todos`;
      await sql`create table compat_todos (id int primary key, owner text not null, title text not null)`;
      await sql`insert into compat_todos values (1, 'ada', 'Ship'), (2, 'grace', 'Test')`;
      await sql`alter table compat_todos enable row level security`;
      await sql`create policy mine on compat_todos using (owner = current_setting('app.who', true))`;
      await sql`grant select, insert, update on compat_todos to kyber_compat_user`;
      // One connection, so that what a statement as an identity could leave on it would reach the next.
      one = postgres(db, { max: 1, onnotice: () => {} });
    });
    after(() => one?.end());
    const ada = { role: "kyber_compat_user", settings: { "app.who": "ada" } };

    test("a statement runs as the role and settings, and the session is put back behind it", async () => {
      const [as] = await one.as(ada)`select current_user as u, current_setting('app.who', true) as who`;
      assert.deepEqual(as, { u: "kyber_compat_user", who: "ada" });
      const [own] = await one`select current_user as u, current_setting('app.who', true) as who`;
      assert.deepEqual(own, { u: "postgres", who: "" });
    });

    test("row-level security filters its queries, and what one leaves on the session does not reach the next", async () => {
      const rows = await one.as(ada)`select id from compat_todos order by id`;
      assert.deepEqual([...rows], [{ id: 1 }]);
      await one.as(ada)`select set_config('search_path', 'nowhere', false)`;
      const { search_path } = (await one`show search_path`)[0]!;
      assert.notEqual(search_path, "nowhere");
    });

    test("a BEGIN as an identity is refused, since the connection it would run on is shared", async () => {
      const e = await one.as(ada)`begin`.catch((e) => e);
      assert.equal(e.code, "UNSAFE_TRANSACTION");
    });

    test("a transaction sets the identity once, with savepoints, rollback(), and the session put back after", async () => {
      const result = await one.as(ada).begin(async (tx) => {
        const { u } = (await tx`select current_user as u`)[0]!;
        await tx.savepoint(async (sp) => {
          await sp`insert into compat_todos values (3, 'ada', 'Kept')`;
        });
        await tx
          .savepoint(async (sp) => {
            await sp`insert into compat_todos values (4, 'ada', 'Undone')`;
            throw new Error("undo it");
          })
          .catch(() => {});
        await tx`set search_path = nowhere`;
        return u;
      });
      assert.equal(result, "kyber_compat_user");
      const ids = await sql`select id from compat_todos where id in (3, 4) order by id`;
      assert.deepEqual([...ids], [{ id: 3 }]);
      const { search_path } = (await one`show search_path`)[0]!;
      assert.notEqual(search_path, "nowhere");
      const [own] = await one`select current_user as u`;
      assert.equal(own!.u, "postgres");
      await assert.rejects(
        one.as(ada).begin(async (tx) => {
          await tx`insert into compat_todos values (5, 'ada', 'Rolled back')`;
          await tx.rollback();
          await tx`select 1`;
        }),
        { code: "TRANSACTION_ROLLED_BACK" },
      );
      assert.equal((await sql`select 1 from compat_todos where id = 5`).length, 0);
    });

    test("a reserved connection runs as the identity until it is released, then goes back as it was", async () => {
      const r = await one.as(ada).reserve();
      const [as] = await r`select current_user as u, current_setting('app.who', true) as who`;
      assert.deepEqual(as, { u: "kyber_compat_user", who: "ada" });
      r.release();
      const [own] = await one`select current_user as u, current_setting('app.who', true) as who`;
      assert.deepEqual(own, { u: "postgres", who: "" });
    });

    test("a cursor and a batch run as the identity", async () => {
      const seen: unknown[] = [];
      for await (const rows of one.as(ada)`select current_user as u, id from compat_todos order by id`.cursor(1)) seen.push(...rows);
      assert.deepEqual(seen, [{ u: "kyber_compat_user", id: 1 }, { u: "kyber_compat_user", id: 3 }]);
      const as = one.as(ada);
      const [a, b] = await as.batch([as`select current_user as u`, as`select current_setting('app.who', true) as who`]);
      assert.deepEqual([...a!], [{ u: "kyber_compat_user" }]);
      assert.deepEqual([...b!], [{ who: "ada" }]);
    });

    test("a statement with a signal runs on a connection of its own, and the abort stops it", async () => {
      const controller = new AbortController();
      const q = one.as(ada)`select pg_sleep(5)`.signal(controller.signal);
      setTimeout(() => controller.abort(), 100);
      const e = await q.catch((e) => e);
      assert.equal(e.code, "57014");
      const [own] = await one`select current_user as u`;
      assert.equal(own!.u, "postgres");
    });

    test("a live query reruns as the identity, its rows filtered by its policy", { skip: noLive }, async () => {
      await using live = await sql.as(ada)`select id, title from compat_todos order by id`.watch({ key: (r) => r.id });
      assert.deepEqual(live.initialData, [{ id: 1, title: "Ship" }, { id: 3, title: "Kept" }]);
      const { txid } = (await sql`insert into compat_todos values (6, 'ada', 'New'), (7, 'grace', 'Hidden') returning pg_current_xact_id()::text as txid`)[0]!;
      await live.awaitTxId(txid);
      assert.deepEqual(live.data.map((r) => r.id), [1, 3, 6]);
    });

    test("sql.watch works as a tagged template literal and with a plain SQL string", { skip: noLive }, async () => {
      await using tagged = await sql.watch<{ id: number; title: string }[]>`select id, title from compat_todos where owner = ${"ada"} order by id`;
      await using plain = await sql.watch<{ id: number; title: string }[]>("select id, title from compat_todos where owner = $1 order by id", ["ada"]);
      await using keyed = await sql.watch<{ id: number; title: string }[]>("select id, title from compat_todos where owner = 'ada' order by id", { key: (r) => r.id });
      await using asTagged = await sql.as(ada).watch<{ id: number; title: string }[]>`select id, title from compat_todos order by id`;
      const reserved = await sql.as(ada).reserve();
      const std = {
        "~standard": {
          version: 1,
          vendor: "kybersql-test",
          query: {
            dialect: "postgres",
            text: "select id, title from compat_todos order by id",
            encode: () => [],
            decode: (rows: string[][]) => rows.map(([id, title]) => ({ id: Number(id), title })),
            ordered: true,
          },
        },
      } as const;
      try {
        await using rTagged = await reserved.watch<{ id: number; title: string }[]>`select id, title from compat_todos order by id`;
        await using rPlain = await reserved.watch<{ id: number; title: string }[]>("select id, title from compat_todos order by id");
        await using rStd = await reserved.watch(std as never, undefined as never);
        assert.deepEqual(tagged.initialData, plain.initialData);
        assert.deepEqual(tagged.initialData, keyed.initialData);
        assert.deepEqual(tagged.initialData, asTagged.initialData);
        assert.deepEqual(tagged.initialData, rTagged.initialData);
        assert.deepEqual(tagged.initialData, rPlain.initialData);
        assert.deepEqual(tagged.initialData, rStd.initialData);
        const { txid } = (await sql`insert into compat_todos values (8, 'ada', 'Tagged'), (9, 'grace', 'Hidden') returning pg_current_xact_id()::text as txid`)[0]!;
        await Promise.all([tagged.awaitTxId(txid), plain.awaitTxId(txid), keyed.awaitTxId(txid), asTagged.awaitTxId(txid), rTagged.awaitTxId(txid), rPlain.awaitTxId(txid), rStd.awaitTxId(txid)]);
        assert.ok(tagged.data.some((r) => r.id === 8));
        assert.ok(plain.data.some((r) => r.id === 8));
        assert.ok(keyed.data.some((r) => r.id === 8));
        assert.ok(asTagged.data.some((r) => r.id === 8) && !asTagged.data.some((r) => r.id === 9));
        assert.ok(rTagged.data.some((r) => r.id === 8) && !rTagged.data.some((r) => r.id === 9));
        assert.ok(rPlain.data.some((r) => r.id === 8) && !rPlain.data.some((r) => r.id === 9));
        assert.ok((rStd.data as { id: number }[]).some((r) => r.id === 8) && !(rStd.data as { id: number }[]).some((r) => r.id === 9));
      } finally {
        reserved.release();
      }
    });

    test("a cancel reaches a batch on the server, and one that comes before a query runs keeps it from running", async () => {
      const as = one.as(ada);
      /** A batch as postgres.js makes one, a query that can be cancelled, which its types leave out. */
      type Batch = Promise<unknown> & { cancel(): Promise<void>; execute(): unknown };
      // Ten seconds, so that no stall of a loaded runner's passes for the end of the statement.
      const b = as.batch([as`insert into compat_todos values (100, 'ada', 'Cancelled')`, as`select pg_sleep(10)`]) as unknown as Batch;
      setTimeout(() => void b.cancel(), 200);
      const t0 = performance.now();
      await assert.rejects(b, { code: "57014" });
      assert.ok(performance.now() - t0 < 5000, "rejected long before the statement's end");
      // Stopped on the server, where it would otherwise sleep on and then commit its insert.
      const running = await sql`select count(*)::int as n from pg_stat_activity where query like ${"%pg_sleep(10)%"} and pid <> pg_backend_pid()`;
      assert.equal(running[0]!.n, 0);
      const first = as`insert into compat_todos values (101, 'ada', 'Never')`;
      const early = as.batch([first, as`select 1`]) as unknown as Batch;
      early.execute();
      void early.cancel();
      await assert.rejects(early, { code: "57014" });
      await assert.rejects(first, { code: "57014" });
      await assert.rejects(as`insert into compat_todos values (102, 'ada', 'Never')`.signal(AbortSignal.abort()), { code: "57014" });
      const q = as`insert into compat_todos values (103, 'ada', 'Never')`;
      void q.cancel();
      await assert.rejects(q, { code: "57014" });
      // A query read row by row runs in a transaction of its own, which the cancel keeps it from starting.
      const each = as`select pg_sleep(1.5)`.forEach(() => {}) as unknown as Promise<unknown> & { cancel(): Promise<void> };
      void each.cancel();
      await assert.rejects(each, { code: "57014" });
      assert.deepEqual([...(await sql`select id from compat_todos where id between 100 and 103`)], []);
    });

    test("an error reads as postgres.js's: where the query was written, its place in a batch, and a timeout", async () => {
      const e = await one.as(ada)`select 1/0`.catch((e) => e);
      assert.equal(e.code, "22012");
      assert.equal("index" in e, false);
      assert.match(e.stack, /compat\.test\.ts/);
      const as = one.as(ada);
      const failed = await as.batch([as`select 1`, as`select 1/0`]).catch((e) => e);
      assert.equal(failed.index, 1);
      const timed = postgres(db, { max: 2, query_timeout: 0.2, onnotice: () => {} });
      try {
        await assert.rejects(timed.as(ada)`select pg_sleep(2)`, { code: "QUERY_TIMEOUT" });
      } finally {
        await timed.end();
      }
    });

    test("a reserved connection's statements after release() are refused, as postgres.js refuses them", async () => {
      const r = await one.as(ada).reserve();
      r.release();
      await assert.rejects(r`select current_user`, { code: "UNSAFE_TRANSACTION" });
      await assert.rejects(r.unsafe("select set_config('search_path', 'nowhere', false)"), { code: "UNSAFE_TRANSACTION" });
      const { search_path } = (await one`show search_path`)[0]!;
      assert.notEqual(search_path, "nowhere");
    });

    test("a transaction refuses a COMMIT of its own, and takes a savepoint written as a template", async () => {
      await assert.rejects(
        one.as(ada).begin(async (tx) => {
          await tx`insert into compat_todos values (104, 'ada', 'Rolled back')`;
          await tx.unsafe("commit").catch(() => {});
          return tx`select 1`;
        }),
        /ends with its function/,
      );
      assert.equal((await sql`select 1 from compat_todos where id = 104`).length, 0);
      const savepoint = (tx: unknown) => (tx as { savepoint(s: TemplateStringsArray): Promise<unknown[]> }).savepoint`select current_user as u`;
      const rows = await one.as(ada).begin((tx) => savepoint(tx));
      assert.deepEqual([...rows], [{ u: "kyber_compat_user" }]);
    });

    test("a text of several statements runs as the identity, a file's too, and one that would end a transaction is refused", async () => {
      const [u, who] = await one.as(ada).unsafe("select current_user as u; select current_setting('app.who', true) as who");
      assert.deepEqual([[...u!], [...who!]], [[{ u: "kyber_compat_user" }], [{ who: "ada" }]]);
      const dir = mkdtempSync(join(tmpdir(), "kyber-compat-"));
      try {
        writeFileSync(join(dir, "two.sql"), "select current_user as u;\nselect current_setting('app.who', true) as who;\n");
        const [fu, fwho] = (await one.as(ada).file(join(dir, "two.sql"))) as unknown as unknown[][];
        assert.deepEqual([[...fu!], [...fwho!]], [[{ u: "kyber_compat_user" }], [{ who: "ada" }]]);
      } finally {
        rmSync(dir, { recursive: true, force: true });
      }
      await assert.rejects(one.as(ada).unsafe("select 1; commit"), { code: "UNSAFE_TRANSACTION" });
      const [own] = await one`select current_user as u, current_setting('app.who', true) as who`;
      assert.deepEqual(own, { u: "postgres", who: "" });
    });

    test("end() holds to its timeout while a statement as an identity runs, and refuses what comes after it", async () => {
      const c = postgres(db, { max: 2, onnotice: () => {} });
      // Ten seconds, so that no stall of a loaded runner's passes for the end of the statement.
      const running = c.as(ada)`select pg_sleep(10)`.catch((e) => e);
      await sleep(200);
      const t0 = performance.now();
      await c.end({ timeout: 0 });
      assert.ok(performance.now() - t0 < 5000, `ended in ${Math.round(performance.now() - t0)} ms, long before the statement's end`);
      assert.match((await running).code, /^CONNECTION_/);
      await assert.rejects(c.as(ada)`select 1`, { code: "CONNECTION_ENDED" });
    });
  });

  describe("live queries", { skip: noLive }, () => {
    test("one that cannot be watched is refused, saying why", async () => {
      const ran = sql`select 1 as one`;
      await ran;
      await assert.rejects(ran.watch(), /has run/);
      await assert.rejects(ran.changes()[Symbol.asyncIterator]().next(), /has run/);
      // Neither is typed with watch; a codebase without types can still call it.
      await assert.rejects((sql`select 1 as one`.values() as unknown as Watchable).watch(), /are objects/);
      await assert.rejects(
        sql.begin(async (tx) => {
          const q = tx`select 1 as one` as unknown as typeof ran;
          await assert.rejects(q.changes()[Symbol.asyncIterator]().next(), /inside a transaction/);
          await q.watch();
        }),
        /inside a transaction/,
      );
    });

    test("sql.watch(query) is query.watch(), and a reserved connection's query is live as the client's", async () => {
      await using a = await sql.watch(sql`select 1 as one`);
      assert.deepEqual(a.initialData, [{ one: 1 }]);
      const r = await sql.reserve();
      try {
        await using b = await r`select 2 as two`.watch();
        assert.deepEqual(b.initialData, [{ two: 2 }]);
      } finally {
        r.release();
      }
    });

    test("a full application pool cannot hold up live types, another watch's updates or sync", { timeout: 10_000 }, async () => {
      await sql`create table compat_busy (id int primary key)`;
      const c = postgres(db, { max: 1 });
      try {
        await using live = await c`select id from compat_busy`.watch();
        const r = await c.reserve();
        try {
          await using moods = await r`select array['happy']::mood[] as moods`.watch();
          assert.deepEqual(moods.data, [{ moods: ["happy"] }]);
          await sql`insert into compat_busy values (1)`;
          await live.sync();
          assert.deepEqual(live.data, [{ id: 1 }]);
          await using param = await r`select ${["sad"]}::mood[] as moods`.watch();
          assert.deepEqual(param.data, [{ moods: ["sad"] }]);
        } finally {
          r.release();
        }
      } finally {
        await c.end();
        await sql`drop table compat_busy`;
      }
    });

    test("a reservation taking the last idle connection while a watch starts cannot strand its parameters", { timeout: 10_000 }, async () => {
      const c = postgres(db, { max: 1, types: { whole: { from: 23, parse: Number } } });
      try {
        await c`select 1`;
        const reserving = c.reserve();
        const watching = later(c`select ${1}::int as n`.watch());
        const r = await reserving;
        try {
          await using live = await watching;
          assert.deepEqual(live.data, [{ n: 1 }]);
        } finally {
          r.release();
        }
      } finally {
        await c.end();
      }
    });

    test("a text described before goes live with the types found then, and is made again where a column's type has changed since", { timeout: 20_000 }, async () => {
      const c = postgres(db, { max: 2 });
      try {
        await c`create table compat_retyped (id int primary key, tag jsonb not null, label text not null)`;
        await c`insert into compat_retyped values (1, '"a"', 'x'), (2, '"b"', 'y')`;
        // postgres.js sends a string for a jsonb parameter as JSON, and for a text one as it is.
        const byTag = () => c`select id from compat_retyped where tag = ${"a"} order by id`.watch();
        const byLabel = () => c`select id from compat_retyped where label = ${"x"} order by id`.watch();
        for (let i = 0; i < 2; i++) {
          await using tag = await byTag();
          await using label = await byLabel();
          assert.deepEqual([tag.data, label.data], [[{ id: 1 }], [{ id: 1 }]]);
        }
        await c`alter table compat_retyped alter tag type text using tag #>> '{}', alter label type jsonb using to_jsonb(label)`;
        // Sent as JSON for the jsonb it was, '"a"' would match no row: the describe finds text, and the statement is made again.
        await using tag = await byTag();
        assert.deepEqual(tag.data, [{ id: 1 }]);
        // Sent as it is for the text it was, 'x' is no JSON, and the first run fails: made again, it is '"x"'.
        await using label = await byLabel();
        assert.deepEqual(label.data, [{ id: 1 }]);
        // Each goes on live as the statement made again.
        const { txid } = (await c`update compat_retyped set tag = 'a', label = '"x"' where id = 2 returning pg_current_xact_id()::text as txid`)[0]!;
        await tag.awaitTxId(txid);
        await label.awaitTxId(txid);
        assert.deepEqual([tag.data, label.data], [[{ id: 1 }, { id: 2 }], [{ id: 1 }, { id: 2 }]]);
      } finally {
        await c`drop table if exists compat_retyped`;
        await c.end();
      }
    });

    test("named parsers work on a first watch, and fetch_types: false leaves a database array as text", async () => {
      const named = postgres(db, { types: { mood: { from: "mood", parse: (s: string) => s.toUpperCase() } } });
      const text = postgres(db, { fetch_types: false });
      try {
        await using parsed = await named`select array['happy']::mood[] as moods`.watch();
        assert.deepEqual(parsed.data, [{ moods: ["HAPPY"] }]);
        await using raw = await text`select array['happy']::mood[] as moods`.watch();
        assert.deepEqual(raw.data, [{ moods: "{happy}" }]);
      } finally {
        await named.end();
        await text.end();
      }
    });

    test("a query's own parsers read its live rows, as they read its awaited ones", async () => {
      const query = () => sql`select 1.50::numeric as n, 2::int4 as i`.parsers({ 1700: (x: string) => `text:${x}` });
      const awaited = await query();
      await using live = await query().watch();
      assert.deepEqual(live.initialData, [...awaited]);
      assert.deepEqual(live.initialData, [{ n: "text:1.50", i: 2 }]);
    });

    test("a database's DateStyle reaches its live rows as it reaches its awaited ones, style and order", async () => {
      await sql`drop table if exists compat_dates`;
      await sql`create table compat_dates (id int primary key, written text, d date)`;
      await sql`insert into compat_dates values (1, '01/02/2026', '2026-03-04')`;
      for (const style of ["SQL, DMY", "ISO, DMY"]) {
        await sql.unsafe(`alter database kyber_test_compat set DateStyle = '${style}'`);
        // A client of its own, whose sessions start under the database's setting.
        const c = postgres(db, { max: 2, onnotice: () => {} });
        try {
          const query = () => c`select id, written::date::text as parsed, d::text as printed, current_setting('DateStyle') as style from compat_dates order by id`;
          const awaited = await query();
          assert.equal(awaited[0]!.style, style);
          await using live = await query().watch();
          assert.deepEqual(live.initialData, [...awaited]);
        } finally {
          await c.end();
          await sql`alter database kyber_test_compat reset DateStyle`;
        }
      }
    });

    test("a database's IntervalStyle and extra_float_digits reach its live rows as they reach its awaited ones", async () => {
      await sql`alter database kyber_test_compat set IntervalStyle = 'sql_standard'`;
      await sql`alter database kyber_test_compat set extra_float_digits = 0`;
      const c = postgres(db, { max: 2, onnotice: () => {} });
      try {
        const query = () => c`select '-1 day 2 hours'::interval as i, 0.1::float8 + 0.2::float8 as f`;
        const awaited = await query();
        assert.deepEqual([...awaited], [{ i: "-1 2:00:00", f: 0.3 }]);
        await using live = await query().watch();
        assert.deepEqual(live.initialData, [...awaited]);
      } finally {
        await c.end();
        await sql`alter database kyber_test_compat reset IntervalStyle`;
        await sql`alter database kyber_test_compat reset extra_float_digits`;
      }
    });

    test("kybersql:live hears each first result and each delivery", async () => {
      const heard: LiveTrace[] = [];
      const listen = (m: unknown) => heard.push(m as LiveTrace);
      diagnostics.subscribe("kybersql:live", listen);
      try {
        await sql`drop table if exists compat_heard`;
        await sql`create table compat_heard (id int primary key)`;
        await using live = await sql`select id from compat_heard order by id`.watch();
        const { txid } = (await sql`insert into compat_heard values (1) returning pg_current_xact_id()::text as txid`)[0]!;
        await live.awaitTxId(txid);
        const mine = heard.filter((h) => "query" in h && h.query.includes("compat_heard"));
        assert.equal(mine[0]?.event, "start");
        assert.ok(mine.some((h) => h.event === "delivery" && h.events === 1 && h.txids.includes(txid)));
      } finally {
        diagnostics.unsubscribe("kybersql:live", listen);
      }
    });

    test("the exact types refuse a date, a time or an interval in another DateStyle or IntervalStyle, awaited and live, saying what to set", async () => {
      const cases = [
        [{ DateStyle: "SQL, DMY" }, "'2026-03-04 05:06:07+00'::timestamptz", /DateStyle to ISO with the order the app writes dates in/],
        [{ DateStyle: "German" }, "'2026-03-04'::date", /The exact date reads DateStyle ISO/],
        [{ DateStyle: "Postgres" }, "'2026-03-04 05:06:07'::timestamp", /The exact timestamp reads DateStyle ISO/],
        [{ IntervalStyle: "sql_standard" }, "'-1 day 2 hours 3.5 seconds'::interval", /set IntervalStyle to postgres/],
        [{ IntervalStyle: "iso_8601" }, "'1 day'::interval", /The exact interval reads IntervalStyle postgres/],
      ] as const;
      for (const [connection, value, reason] of cases) {
        const c = postgres(db, { types: exact, connection, max: 2 });
        try {
          await assert.rejects(c.unsafe(`select ${value} as v`), reason);
          await assert.rejects(c.unsafe(`select ${value} as v`).watch(), reason);
          assert.deepEqual([...(await c`select 1 as n`)], [{ n: 1 }]);
        } finally {
          await c.end();
        }
      }
      // The defaults' output, with the order the app's dates are written in.
      const c = postgres(db, { types: exact, connection: { DateStyle: "ISO, DMY" }, max: 2 });
      try {
        const query = () => c`select '03/04/2026'::date as d, '2026-03-04 05:06:07+01'::timestamptz as tz, '-1 days +02:00:03.5'::interval as i`;
        const [awaited] = await query();
        assert.equal(awaited!.d, "2026-04-03");
        assert.equal(awaited!.tz, "2026-03-04T04:06:07Z");
        await using live = await query().watch();
        assert.deepEqual(live.initialData, [awaited]);
      } finally {
        await c.end();
      }
    });

    test("a type created after the instance loaded the database's types is text, awaited and live alike, as postgres.js reads it", async () => {
      const c = postgres(db, { max: 2, onnotice: () => {} });
      try {
        assert.deepEqual([...(await c`select array['happy']::mood[] as m`)], [{ m: ["happy"] }]);
        await c`create type compat_late as enum ('x')`;
        const query = () => c`select array['x']::compat_late[] as v`;
        const awaited = [...(await query())];
        assert.deepEqual(awaited, [{ v: "{x}" }]);
        await using live = await query().watch();
        assert.deepEqual(live.initialData, awaited);
      } finally {
        await c`drop type if exists compat_late`;
        await c.end();
      }
    });

    test("a live query that learns types first shares the snapshot with awaited queries", async () => {
      const c = postgres(db, { max: 1 });
      try {
        await using first = await c`select array['happy']::mood[] as m`.watch();
        assert.deepEqual(first.data, [{ m: ["happy"] }]);
        await sql`create type compat_after_live as enum ('x')`;
        const query = () => c`select array['x']::compat_after_live[] as v`;
        assert.deepEqual([...(await query())], [{ v: "{x}" }]);
        await using second = await query().watch();
        assert.deepEqual(second.data, [{ v: "{x}" }]);
      } finally {
        await c.end();
        await sql`drop type if exists compat_after_live`;
      }
    });

    test("a bytea reads in either bytea_output, live as postgres.js reads one awaited once its statement is prepared", async () => {
      const bytes = Buffer.from("00ff5c41", "hex");
      for (const bytea_output of ["hex", "escape"]) {
        const c = postgres(db, { connection: { bytea_output }, max: 1 });
        try {
          const query = () => c`select '\\x00ff5c41'::bytea as b`;
          await query();
          // From its second run postgres.js reads a bytea in binary, whatever bytea_output says.
          const [awaited] = await query();
          assert.deepEqual(awaited!.b, bytes);
          await using live = await query().watch();
          assert.deepEqual((live.initialData[0] as { b: Buffer }).b, bytes);
        } finally {
          await c.end();
        }
      }
    });
  });

  test("prepareWrites: false parses a write with parameters afresh, in a transaction and on a reserved connection too", async () => {
    await sql`drop table if exists compat_prepared`;
    await sql`create table compat_prepared (id int primary key, v text)`;
    try {
      for (const [prepareWrites, named] of [[true, 4], [false, 1]] as const) {
        await sql`truncate compat_prepared`;
        // One connection, so that every statement's prepared name is on the session counted.
        const c = postgres(db, { max: 1, prepareWrites, onnotice: () => {} });
        try {
          await c`insert into compat_prepared values (${1}, ${"a"})`;
          await c.begin((tx) => tx`update compat_prepared set v = ${"b"} where id = ${1}`);
          await c`select v from compat_prepared where id = ${1}`;
          const r = await c.reserve();
          try {
            await r`insert into compat_prepared (id, v) values (${2}, ${"r"})`;
            const { n } = (await r<{ n: number }[]>`select count(*)::int as n from pg_prepared_statements where statement like ${"%compat_prepared%"} and statement not like ${"%pg_prepared_statements%"}`)[0]!;
            assert.equal(n, named, `prepareWrites: ${prepareWrites}`);
          } finally {
            r.release();
          }
        } finally {
          await c.end();
        }
      }
    } finally {
      await sql`drop table compat_prepared`;
    }
  });

  test("isolateCancels: true runs a statement with a signal on a connection of its own, closed once the signal aborts it", async () => {
    for (const isolateCancels of [false, true]) {
      const c = postgres(db, { max: 1, isolateCancels, onnotice: () => {} });
      try {
        const pid = async () => (await c`select pg_backend_pid() as pid`)[0]!.pid as number;
        const before = await pid();
        const ctl = new AbortController();
        const slow = c`select pg_sleep(5)`.signal(ctl.signal);
        setTimeout(() => ctl.abort(), 100);
        await assert.rejects(slow, { code: "57014" });
        assert.equal((await pid()) !== before, isolateCancels, `isolateCancels: ${isolateCancels}`);
        // Not aborted, the connection goes back as it is.
        const kept = await pid();
        await c`select 1`.signal(new AbortController().signal);
        assert.equal(await pid(), kept);
      } finally {
        await c.end();
      }
    }
  });

  test("a typed Standard Query is read as the class reads it, and refused once its table's columns change", async () => {
    const c = postgres(db, { max: 2, transform: postgres.camel, onnotice: () => {} });
    try {
      await c`drop table if exists compat_typed`;
      await c`create table compat_typed (id int primary key, first_name text, last_name text)`;
      await c`insert into compat_typed values (1, 'Ada', 'Lovelace')`;
      const names = ["id", "first_name", "last_name"];
      const typed = {
        "~standard": {
          version: 1,
          vendor: "kybersql-test",
          query: {
            dialect: "postgres",
            text: "select * from compat_typed order by id",
            encode: () => [],
            // By position, as a live query reads it; awaited, by its columns' decoders and its output.
            decode: (rows: readonly (readonly string[])[]) => rows.map(([id, first, last]) => ({ id: Number(id), first_name: first!.toUpperCase(), last_name: last!.toUpperCase() })),
            columns: names.map((name) => ({ name, decode: (v: string) => (name === "id" ? Number(v) : v.toUpperCase()) })),
            output: (rows: readonly Record<string, unknown>[]) => rows,
            key: ["id"],
            ordered: true,
          },
        },
      } as never;
      // Its own names, not the transform's: a Standard Query's rows are its own.
      assert.deepEqual(await c.query(typed, undefined as never), [{ id: 1, first_name: "ADA", last_name: "LOVELACE" }]);
      const live = noLive ? undefined : await c.watch(typed, undefined as never);
      assert.deepEqual(live?.data ?? [{ id: 1, first_name: "ADA", last_name: "LOVELACE" }], [{ id: 1, first_name: "ADA", last_name: "LOVELACE" }]);
      const reading = live ? later(live[Symbol.asyncIterator]().next()) : undefined;
      await c`alter table compat_typed drop column first_name`;
      const reason = /returned the columns .* where its query was typed for id, first_name, last_name: the database has changed/;
      await assert.rejects(c.query(typed, undefined as never), reason);
      if (live) {
        await assert.rejects(reading!, (e: Error) => e.name === "LiveError" && reason.test(e.message));
        assert.deepEqual(live.data, [{ id: 1, first_name: "ADA", last_name: "LOVELACE" }], "what it delivered last stands");
      }
    } finally {
      await c.end();
    }
  });

  test("a Standard Query runs and goes live on the compatible sql, in a transaction and as an identity too", async () => {
    const count = {
      "~standard": {
        version: 1,
        vendor: "kybersql-test",
        query: { dialect: "postgres", text: "select count(*)::text from compat_todos where owner = $1", encode: (i: { owner: string }) => [i.owner], decode: (rows: string[][]) => Number(rows[0]![0]), cardinality: "one" },
      },
    } as const;
    const all = await sql.query(count as never, { owner: "ada" } as never);
    // postgres.js hands a raw row to transform.row too, which would rewrite the server's text the query decodes.
    const rowed = postgres(db, { max: 1, transform: { row: (r: object) => ({ ...r, tagged: true }) }, onnotice: () => {} });
    try {
      await assert.rejects(rowed.query(count as never, { owner: "ada" } as never), /transform\.row/);
    } finally {
      await rowed.end();
    }
    assert.ok(typeof all === "number" && all >= 1);
    assert.equal(await sql.begin((tx) => (tx as unknown as typeof sql).query(count as never, { owner: "ada" } as never)), all);
    // As ada, the policy shows only ada's rows; as another owner, none of them.
    assert.equal(await sql.as({ role: "kyber_compat_user", settings: { "app.who": "grace" } }).query(count as never, { owner: "ada" } as never), 0);
    if (noLive) return;
    await using live = await sql.watch(count as never, { owner: "ada" } as never);
    assert.equal(live.initialData, all);
    // Standard Watch: a query library's query.watch(sql, input, options) subscribes through the hook, as sql.watch does.
    assert.deepEqual({ ...sql["~standard"], watch: undefined }, { version: 1, vendor: "kybersql", watch: undefined });
    assert.equal(sql["~standard"].watch.dialect, "postgres");
    await using hooked = (await sql["~standard"].watch.subscribe(count as never, { owner: "ada" }, undefined)) as typeof live;
    assert.equal(hooked.initialData, all);
    await using hookedAs = (await sql.as({ role: "kyber_compat_user", settings: { "app.who": "grace" } })["~standard"].watch.subscribe(count as never, { owner: "ada" }, undefined)) as typeof live;
    assert.equal(hookedAs.initialData, 0);
  });
});
