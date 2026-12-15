// kybersql/effect: live queries on Effect SQL's client (@effect/sql-pg), held to what the same
// statement returns awaited through Effect, value for value and type for type.
import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";
import { PgClient, PgTypes } from "@effect/sql-pg";
import { Cause, Effect, Exit, Fiber, ManagedRuntime, Queue, Redacted, Stream } from "effect";
import { SqlClient, SqlError, Statement } from "effect/sql";
import { watch } from "../src/effect.ts";
import { Postgres } from "./reference/index.ts";
import type { StandardQueryV1 } from "../src/standard.ts";
import { dropWithWorker, liveSkip } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await liveSkip(url);
const DB = "kyber_test_effect";
const db = url ? Object.assign(new URL(url), { pathname: `/${DB}` }).href : "";

/** A client of Effect's on the test's database, with these options. */
function runtime(options: Omit<PgClient.PgPoolConfig, "url"> = {}) {
  return ManagedRuntime.make(PgClient.layer({ url: Redacted.make(db), ...options }));
}

/** A value as the tests compare it: an Invalid Date, which no Date equals, as a word. */
function comparable(value: unknown): unknown {
  if (value instanceof Date) return Number.isNaN(value.getTime()) ? "Invalid Date" : value;
  if (Array.isArray(value)) return value.map(comparable);
  if (value === null || typeof value !== "object" || ArrayBuffer.isView(value)) return value;
  const out: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(value)) Object.defineProperty(out, k, { value: comparable(v), enumerable: true, writable: true, configurable: true });
  return Object.setPrototypeOf(out, Object.getPrototypeOf(value));
}

/** The first `n` results of a statement's live query. */
const first = <A>(stream: Stream.Stream<A, SqlError.SqlError, SqlClient.SqlClient>, n = 1) => Stream.runCollect(Stream.take(stream, n));

/** A live query read as it goes: the next result, after whatever `write` does. */
function reader<A>(stream: Stream.Stream<A, SqlError.SqlError, SqlClient.SqlClient>) {
  return Effect.gen(function* () {
    const results = yield* Queue.unbounded<A, SqlError.SqlError>();
    const fiber = yield* Stream.runForEach(stream, (a) => Queue.offer(results, a)).pipe(
      Effect.catch((e) => Queue.fail(results, e)),
      Effect.forkChild,
    );
    return { next: Queue.take(results), stop: Fiber.interrupt(fiber) };
  });
}

/** Expressions of every type Effect has a codec for, each at the values its text is hardest to read at. */
const EXPRESSIONS = [
  "true", "false", "1::int2", "'-32768'::int2", "7::int4", "'-2147483648'::int4", "7::int8", "9223372036854775807::int8", "'-9223372036854775808'::int8", "4294967295::oid",
  "1.5::float4", "0.1::float4", "'NaN'::float4", "'-0'::float4", "'Infinity'::float4", "3.4028235e38::float4", "'-Infinity'::float8", "0.1::float8", "5e-324::float8", "'-0'::float8", "1.7976931348623157e308::float8",
  "1.50::numeric", "'NaN'::numeric", "'Infinity'::numeric", "'-Infinity'::numeric", "-0.00001::numeric", "1e30::numeric", "0.000::numeric",
  "'ab'::text", "'ab  '::char(5)", "'ab'::varchar", "'ab'::name", "'a'::\"char\"", "E'\\u00e9 \\u2603 ''q'' \"d\" \\\\'::text", "''::text",
  "'{\"a\":1.00,\"b\":[1,2],\"c\":null}'::json", "'\"s\"'::json", "'null'::json", "'{\"a\": 1.00}'::jsonb", "'123456789012345678901'::jsonb", "'[]'::jsonb",
  "'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::uuid", "'192.168.0.1/24'::inet", "'::ffff:1.2.3.4'::inet", "'2001:db8:0:0:1:0:0:1'::inet", "'::'::inet", "'fe80::1/64'::inet", "'10.0.0.0/8'::cidr",
  "'2026-12-15'::date", "'infinity'::date", "'-infinity'::date", "'0001-01-01 BC'::date", "'0002-01-01 BC'::date", "'4713-01-01 BC'::date", "'5874897-12-31'::date", "'0099-01-01'::date", "'10000-01-01'::date",
  "'10:00:00.123456'::time", "'24:00'::time", "'00:00'::time", "'23:59:59.999999'::time",
  "'10:00:00.5+02'::timetz", "'10:00:00+05:30'::timetz", "'10:00:00.123-00:00:30'::timetz", "'00:00:00+15:59'::timetz", "'12:00:00.010-12'::timetz",
  "'2026-12-15 10:00:00.123456'::timestamp", "'infinity'::timestamp", "'-infinity'::timestamp", "'0001-01-01 BC'::timestamp", "'0002-01-01 10:00 BC'::timestamp",
  "'1999-12-31 23:59:59.9995'::timestamp", "'2000-01-01 00:00:00.0005'::timestamp", "'1969-12-31 23:59:59.9995'::timestamp", "'2026-01-01 00:00:00.9999'::timestamp", "'10000-01-01'::timestamp", "'294276-12-31 23:59:59'::timestamp",
  "'2026-12-15 10:00:00.123456+02'::timestamptz", "'-infinity'::timestamptz", "'1800-01-01 00:00'::timestamptz", "'0001-01-01 00:00:00+00 BC'::timestamptz", "'1999-12-31 23:59:59.9995+00'::timestamptz",
  "'1 year 2 mons 3 days 04:05:06.789'::interval", "'-1 day'::interval", "'1 microsecond'::interval", "'-1 years -2 mons +3 days -04:05:06.5'::interval",
  "'2000000000:00:54.775807'::interval", "'-178000000 years'::interval", "'1 day -00:00:01'::interval", "'0'::interval",
  "'\\x00ff'::bytea", "'\\x'::bytea", "decode('5c2700ff22', 'hex')",
  "'{1,NULL,3}'::int4[]", "'{\"a b\",\"c\\\\\\\"d\",NULL,\"NULL\",\"\"}'::text[]", "'{}'::int4[]", "'{7,-9223372036854775808}'::int8[]", "'{2026-12-15,infinity}'::date[]",
  "array['2026-12-15 10:00+00'::timestamptz, 'infinity']", "'{1.50,NaN}'::numeric[]", "'{t,f,NULL}'::bool[]", "'{\"{\\\"a\\\":1}\"}'::json[]", "'{\\\\x00ff}'::bytea[]",
  "'{\"1 day\",NULL}'::interval[]", "'{10:00}'::time[]", "'{\"(1,5]\",empty}'::int4range[]", "'{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}'::uuid[]", "'{\" x \",\"{y}\"}'::varchar[]",
  "'{1.5,NaN}'::float4[]", "'{NaN,-Infinity,-0}'::float8[]", "'{4294967295}'::oid[]", "'{abc}'::name[]", "'{\"10:00+02\"}'::timetz[]", "'{1.2.3.4,::1}'::inet[]", "'{\"{\\\"k\\\": [1]}\"}'::jsonb[]",
  "'{1,2}'::int2[]", "'{10.0.0.0/8}'::cidr[]", "'{\"2026-12-15 10:00\",-infinity}'::timestamp[]", "'{ab}'::char(3)[]",
  "'[1,5)'::int4range", "'empty'::int4range", "'(,5)'::int4range", "'[1,)'::int4range", "'(,)'::int4range", "'[2026-01-01,infinity)'::daterange",
  "'[\"2026-01-01 10:00+00\",)'::tstzrange", "'[1.5,2.5]'::numrange", "'[1,10)'::int8range", "'[\"2026-01-01 10:00\",\"2026-01-02 10:00.5\")'::tsrange",
  "'{[1,3),[5,7)}'::int4multirange", "'{}'::int4multirange", "'{[\"2026-01-01 10:00\",\"2026-01-02 10:00\")}'::tsmultirange", "'{[1.5,2)}'::nummultirange",
  "'{[2026-01-01,2026-02-01)}'::datemultirange", "'{[1,3)}'::int8multirange", "'{[\"2026-01-01 10:00+00\",)}'::tstzmultirange",
  "'happy'::mood", "array['happy']::mood[] = array['happy']::mood[]", "3::posint", "'<a/>'::xml",
];

/** One row of every expression above, from the test's table, so that it is a query a commit can change. */
const allTypes = (sql: SqlClient.SqlClient) => sql.unsafe<Record<string, unknown>>(`select ${EXPRESSIONS.map((e, i) => `${e} as c${i}`).join(", ")} from effect_one where id = 1`);

describe("kybersql/effect", { skip }, () => {
  const admin = new Postgres(url!, { max: 1 });
  let other: Postgres;
  let effect: ReturnType<typeof runtime>;
  before(async () => {
    await dropWithWorker(admin, DB);
    await admin.query(`create database ${DB} template template0`);
    other = new Postgres(db, { max: 2 });
    await other.query("create extension kyber");
    await other.query("create type mood as enum ('happy', 'sad')");
    await other.query("create domain posint as int4 check (value > 0)");
    await other.query("create table effect_one (id int primary key)");
    await other.query("insert into effect_one values (1)");
    await other.query("create table effect_todos (id int primary key, owner text not null, title text not null)");
    await other.query(
      "create table effect_typed (id int primary key, big int8, at timestamptz, day date, span interval, doc jsonb, raw bytea, f float4, ints int4[], tm time, during tstzrange)",
    );
    effect = runtime();
  });
  after(async () => {
    await effect?.dispose();
    await other?.end();
    await dropWithWorker(admin, DB);
    await admin.end();
  });

  const run = <A, E>(program: Effect.Effect<A, E, SqlClient.SqlClient>, on = effect) => on.runPromise(program.pipe(Effect.timeout("30 seconds")));

  test("a statement's result, then its result after each commit that changes it, from writes through Effect and through another client", async () => {
    await run(
      Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        yield* sql`insert into effect_todos values (1, 'ada', 'Write the docs')`;
        const live = yield* reader(watch(sql<{ id: number; title: string }>`select id, title from effect_todos where owner = ${"ada"} order by id`));
        assert.deepStrictEqual(yield* live.next, [{ id: 1, title: "Write the docs" }]);
        yield* sql`insert into effect_todos values (2, 'ada', 'Ship it')`;
        assert.deepStrictEqual(yield* live.next, [{ id: 1, title: "Write the docs" }, { id: 2, title: "Ship it" }]);
        yield* Effect.promise(() => other.query("update effect_todos set title = 'Write the quickstart' where id = 1"));
        assert.deepStrictEqual(yield* live.next, [{ id: 1, title: "Write the quickstart" }, { id: 2, title: "Ship it" }]);
        yield* sql`insert into effect_todos values (3, 'bob', 'Not ada''s')`;
        yield* sql`delete from effect_todos where id = 2`;
        assert.deepStrictEqual(yield* live.next, [{ id: 1, title: "Write the quickstart" }]);
        yield* live.stop;
        yield* sql`delete from effect_todos`;
      }),
    );
  });

  test("every type Effect has a codec for reads live as Effect reads it awaited", async () => {
    await run(
      Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        const awaited = yield* allTypes(sql);
        const [live] = yield* first(watch(allTypes(sql)));
        for (let i = 0; i < EXPRESSIONS.length; i++) assert.deepStrictEqual(comparable(live![0]![`c${i}`]), comparable(awaited[0]![`c${i}`]), EXPRESSIONS[i]!);
        assert.deepStrictEqual(comparable(live), comparable(awaited));
      }),
    );
  });

  test("a row changed by a commit reads as Effect reads it, through the edits the worker sends", async () => {
    await run(
      Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        const all = sql`select * from effect_typed order by id`;
        const live = yield* reader(watch(all));
        assert.deepStrictEqual(yield* live.next, []);
        const writes = [
          sql`insert into effect_typed values (1, 9007199254740993, '2026-12-15 10:00:00.123456+05:30', '0010-03-01 BC', '1 mon -2 days 03:00:00.000001', '{"a": [1, {"b": null}]}', '\\x00ff', 0.1, '{1,NULL}', '13:14:15.5', '["2026-01-01 00:00+00",infinity)')`,
          sql`insert into effect_typed (id) values (2)`,
          sql`update effect_typed set big = -1, at = 'infinity', day = 'infinity', span = '-178000000 years', doc = '"x"', raw = '\\x', f = 'NaN', ints = '{}', during = 'empty' where id = 1`,
          sql`update effect_typed set at = '1999-12-31 23:59:59.9995+00', raw = decode('5c00', 'hex') where id = 2`,
          sql`delete from effect_typed where id = 1`,
        ];
        for (const write of writes) {
          yield* write;
          const awaited = yield* all;
          assert.deepStrictEqual(comparable(yield* live.next), comparable(awaited));
        }
        yield* live.stop;
      }),
    );
  });

  test("a parameter Effect binds as a type is that type in the live query, and a string is untyped, as Effect sends it", async () => {
    await run(
      Effect.gen(function* () {
        const sql = (yield* SqlClient.SqlClient) as SqlClient.SqlClient & { json(value: unknown): unknown };
        const at = new Date("2026-12-15T10:00:00.123Z");
        const statement = sql`select ${7} as i, ${2 ** 40} as big, ${1.5} as f, ${10n} as n, ${true} as b, ${at} as at, ${new Uint8Array([0, 255])} as raw,
          ${null}::text as nothing, ${"7"} as s, ${["a", "b \"c\""]} as strings, ${[1, 2]} as ints, ${sql.json({ k: [1, "x"] }) as never} as doc,
          ${{ months: 1, days: 2, microseconds: 3n } as never} as span, id = any(${[1, 2]}) as anyid from effect_one where id = ${1} and ${"x"} = 'x'`;
        const awaited = yield* statement;
        const [live] = yield* first(watch(statement));
        assert.deepStrictEqual(comparable(live), comparable(awaited));
      }),
    );
  });

  test("rows go through the client's transforms, as an awaited query's do, and a CurrentTransformer rewrites the statement first", async () => {
    const camel = runtime({ transformResultNames: (s) => s.replace(/_(\w)/g, (_, c: string) => c.toUpperCase()), transformJson: true });
    try {
      await run(
        Effect.gen(function* () {
          const sql = yield* SqlClient.SqlClient;
          const statement = sql`select id as some_id, '{"inner_key": {"deep_key": 1}}'::jsonb as json_col from effect_one`;
          const awaited = yield* statement;
          assert.deepStrictEqual(awaited, [{ someId: 1, jsonCol: { innerKey: { deepKey: 1 } } }]);
          assert.deepStrictEqual(yield* first(watch(statement)), [awaited]);
          const plain = sql.withoutTransforms()`select id as some_id from effect_one`;
          assert.deepStrictEqual(yield* first(watch(plain)), [[{ some_id: 1 }]]);
        }),
        camel,
      );
    } finally {
      await camel.dispose();
    }
    await run(
      Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        const rewritten = Effect.provideService(first(watch(sql`select 1 as n from effect_one`)), Statement.CurrentTransformer, (_self, sql) => Effect.succeed(sql`select 2 as n from effect_one`));
        assert.deepStrictEqual(yield* rewritten, [[{ n: 2 }]]);
      }),
    );
  });

  test("a session's zone, DateStyle order, bytea_output and float digits leave the values as Effect reads them", async () => {
    const session = runtime({ startupParameters: { timezone: "Asia/Kolkata", datestyle: "ISO, DMY", bytea_output: "escape", extra_float_digits: "0" } });
    try {
      await run(
        Effect.gen(function* () {
          const sql = yield* SqlClient.SqlClient;
          const awaited = yield* allTypes(sql);
          const [live] = yield* first(watch(allTypes(sql)));
          assert.deepStrictEqual(comparable(live), comparable(awaited));
          // The session's zone is the live query's: a date made from a time is its own day there.
          const day = sql`select ('2026-12-15 20:00+00'::timestamptz)::date::text as d from effect_one`;
          assert.deepStrictEqual(yield* first(watch(day)), [[{ d: "2026-12-16" }]]);
        }),
        session,
      );
    } finally {
      await session.dispose();
    }
  });

  test("a value whose text says less than Effect reads, or a style the text cannot be read in, fails the stream with the reason", async () => {
    const failure = (program: Effect.Effect<unknown, SqlError.SqlError, SqlClient.SqlClient>) =>
      Effect.map(Effect.exit(program), (exit) => {
        assert.ok(Exit.isFailure(exit));
        return Cause.squash(exit.cause) as SqlError.SqlError;
      });
    await run(
      Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        assert.match((yield* failure(first(watch(sql`select 'pg_class'::regclass as r from effect_one`)))).message, /regclass, which Effect reads as its oid/);
        assert.match((yield* failure(first(watch(sql`select row(1, 'a') as r from effect_one`)))).message, /record/);
        assert.match((yield* failure(first(watch(sql`select '{{1,2},{3,4}}'::int4[] as a from effect_one`)))).message, /one-dimensional/);
      }),
    );
    const styled = runtime({ startupParameters: { intervalstyle: "iso_8601", datestyle: "SQL, MDY" } });
    try {
      await run(
        Effect.gen(function* () {
          const sql = yield* SqlClient.SqlClient;
          assert.match((yield* failure(first(watch(sql`select '1 day'::interval as i from effect_one`)))).message, /IntervalStyle/);
          assert.match((yield* failure(first(watch(sql`select '2026-12-15'::date as d from effect_one`)))).message, /DateStyle/);
          assert.deepStrictEqual(yield* first(watch(sql`select 1 as n from effect_one`)), [[{ n: 1 }]]);
        }),
        styled,
      );
    } finally {
      await styled.dispose();
    }
  });

  test("an error is Effect's SqlError, of the class Effect gives the server's code, with the server's message", async () => {
    await run(
      Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        const live = yield* Effect.flip(first(watch(sql`select * from effect_nowhere`)));
        assert.ok(SqlError.isSqlError(live));
        assert.equal(live.reason._tag, "SqlSyntaxError");
        assert.match(live.message, /relation "effect_nowhere" does not exist/);
        // 0A000, which @effect/sql-pg classes as unknown too.
        const refused = yield* Effect.flip(first(watch(sql`select now() as t from effect_one`)));
        assert.equal(refused.reason._tag, "UnknownError");
        assert.equal((refused.reason.cause as { code?: unknown }).code, "0A000");
        assert.match(refused.message, /now\(\)/);
        // The worker ends a live query whose table is dropped, with the server's 42P01.
        yield* sql`create table effect_gone (id int primary key)`;
        const gone = yield* reader(watch(sql<{ id: number }>`select id from effect_gone`));
        assert.deepStrictEqual(yield* gone.next, []);
        yield* sql`drop table effect_gone`;
        const ended = yield* Effect.flip(gone.next);
        assert.equal(ended.reason._tag, "SqlSyntaxError");
        assert.match(ended.message, /does not exist/);
      }),
    );
  });

  test("a live query is refused inside a transaction, on another driver's client, and on a client with codecs of its own", async () => {
    const defect = (program: Effect.Effect<unknown, unknown, SqlClient.SqlClient>) =>
      Effect.map(Effect.exit(program), (exit) => {
        assert.ok(Exit.isFailure(exit) && Cause.hasDies(exit.cause));
        return String(Cause.squash(exit.cause));
      });
    await run(
      Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        assert.match(yield* defect(sql.withTransaction(first(watch(sql`select 1 as n from effect_one`)))), /outside sql.withTransaction/);
        const other = Object.assign(Object.create(sql), { driver: "mysql2" }) as SqlClient.SqlClient;
        assert.match(yield* defect(Effect.provideService(first(watch(sql`select 1`)), SqlClient.SqlClient, other)), /"mysql2"/);
      }),
    );
    const typed = runtime({ types: PgTypes.makeRegistry() });
    try {
      await run(Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        assert.match(yield* defect(first(watch(sql`select 1 as n from effect_one`))), /`types`/);
      }), typed);
    } finally {
      await typed.dispose();
    }
  });

  test("on a client that multiplexes its connections, statements run while the listener waits, and a pool of one connection is refused", async () => {
    const multiplexed = runtime({ multiplex: true, maxConnections: 2 });
    try {
      await run(
        Effect.gen(function* () {
          const sql = yield* SqlClient.SqlClient;
          const live = yield* reader(watch(sql<{ id: number }>`select id from effect_todos where owner = 'mx' order by id`));
          assert.deepStrictEqual(yield* live.next, []);
          // The listener now waits in kyber.next for up to five seconds, on a connection of its own.
          const started = Date.now();
          for (let i = 0; i < 20; i++) yield* sql`select ${i} as n`;
          assert.ok(Date.now() - started < 1000, `20 statements took ${Date.now() - started} ms beside the listener`);
          yield* sql`insert into effect_todos values (20, 'mx', 'Multiplexed')`;
          assert.deepStrictEqual(yield* live.next, [{ id: 20 }]);
          yield* live.stop;
          yield* sql`delete from effect_todos`;
        }),
        multiplexed,
      );
    } finally {
      await multiplexed.dispose();
    }
    const single = runtime({ maxConnections: 1 });
    try {
      const exit = await single.runPromise(Effect.exit(Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        return yield* first(watch(sql`select 1 as n from effect_one`));
      })));
      assert.ok(Exit.isFailure(exit) && Cause.hasDies(exit.cause));
      assert.match(String(Cause.squash(exit.cause)), /maxConnections of 2 or more/);
    } finally {
      await single.dispose();
    }
  });

  test("a Standard Query, such as a Reylo import, is live with its own decoding", async () => {
    const listFor = {
      "~standard": {
        version: 1,
        vendor: "test",
        query: {
          dialect: "postgres",
          text: "select id::text, title from effect_todos where owner = $1 order by id",
          encode: (i: { owner: string }) => [i.owner],
          decode: (rows: readonly (readonly (string | null)[])[]) => rows.map(([id, title]) => ({ id: Number(id), title })),
          key: ["id"],
          ordered: true,
        },
      },
    } as unknown as StandardQueryV1<{ owner: string }, { id: number; title: string | null }[], "postgres">;
    await run(
      Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        yield* sql`insert into effect_todos values (10, 'cy', 'One')`;
        const live = yield* reader(watch(listFor, { owner: "cy" }));
        assert.deepStrictEqual(yield* live.next, [{ id: 10, title: "One" }]);
        yield* sql`insert into effect_todos values (11, 'cy', 'Two')`;
        assert.deepStrictEqual(yield* live.next, [{ id: 10, title: "One" }, { id: 11, title: "Two" }]);
        yield* live.stop;
        yield* sql`delete from effect_todos`;
      }),
    );
  });

  test("a stream that ends unsubscribes, and its client's connection to the worker is given back", async () => {
    const subscriptions = async () => JSON.parse((await other.query<{ s: string }>("select kyber.server() as s"))[0]!.s).subscriptions as number;
    await run(
      Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        const live = yield* reader(watch(sql`select id from effect_one`));
        yield* live.next;
        assert.equal(yield* Effect.promise(subscriptions), 1);
        yield* live.stop;
      }),
    );
    const listening = async () =>
      (await other.query("select 1 from pg_stat_activity where datname = $1 and query like '%kyber.next(%' and state = 'active' and pid <> pg_backend_pid()", [DB])).length;
    for (let t = 0; t < 100 && ((await subscriptions()) !== 0 || (await listening()) !== 0); t++) await new Promise((r) => setTimeout(r, 50));
    assert.equal(await subscriptions(), 0);
    assert.equal(await listening(), 0);
  });
});
