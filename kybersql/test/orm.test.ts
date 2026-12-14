// Drizzle and Kysely queries, watched: a live query's data is what the ORM returns for the same query
// awaited, after every change, whichever way the client reads values; its events carry rows the ORM
// mapped; and what watch refuses, shares and types for them. A database of its own, kyber_test_orm.
import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";
import { and, asc, desc, eq, fillPlaceholders, gt, inArray, relations, sql as d } from "drizzle-orm";
import { drizzle } from "drizzle-orm/postgres-js";
import {
  alias, bigint, bigserial, boolean, char, cidr, customType, date, doublePrecision, inet, integer, interval, json, jsonb,
  line, macaddr, macaddr8, numeric, pgEnum, pgTable, point, real, serial, smallint, text, time, timestamp, union, uuid, varchar,
} from "drizzle-orm/pg-core";
import * as drizzleUtils from "drizzle-orm/utils";
import {
  CamelCasePlugin, DeduplicateJoinsPlugin, HandleEmptyInListsPlugin, Kysely, ParseJSONResultsPlugin, PostgresAdapter,
  replaceWithNoncontingentExpression, sql as k, SqliteAdapter, WithSchemaPlugin,
} from "kysely";
import { jsonArrayFrom, jsonObjectFrom } from "kysely/helpers/postgres";
import { PostgresJSDialect } from "kysely-postgres-js";
import postgres, { exact, type LiveFeed, type LiveQuery, Postgres } from "../src/index.ts";
import { liveQueries } from "../src/kysely.ts";
import { fill, mapRow, ownOrderBy } from "../src/orm.ts";
import { dropWithWorker, liveSkip, sleep } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await liveSkip(url);
const db = url ? Object.assign(new URL(url), { pathname: "/kyber_test_orm" }).href : "";
const rounds = Number(process.env.KYBER_ORACLE ?? 5);

test("ownOrderBy finds a statement's own ORDER BY: not a subquery's, a window's or an aggregate's, nor one in a string, a quoted name or a comment", () => {
  for (const yes of [
    "select 1 order by 1",
    'select "a" from "t" ORDER\n\tBY "a" limit $1',
    "select 1 order /* ( */ by 1",
    "select 1 order -- (\n by 1",
    "select a from t union select b from u order by 1",
    "select $$ ) $$ as x from t order by x",
    "select $tag$ ( $tag$ as x order by x",
    "select E'\\' (' as x order by x",
    "select '\\' as x order by x",
    "select 'it''s (' as x order by x",
    'select 1 as "(" order by 1',
    'select 1 as "a""(" order by 1',
    "select $1::int as x order by x",
  ]) assert.equal(ownOrderBy(yes), true, yes);
  for (const no of [
    "select 1",
    "select * from (select 1 order by 1) s",
    "select row_number() over (order by a) from t",
    "select array_agg(a order by a) from t",
    "with x as (select 1 order by 1) select * from x",
    "select 'order by' from t",
    'select "order by" from t',
    "select 1 -- order by 1",
    "select 1 /* order by /* nested */ 1 */",
    "select $$ order by $$",
    "select $x$ order by $x$",
    "select E'\\' order by 1'",
    "select a as order_by from t",
    "select border, by from t",
  ]) assert.equal(ownOrderBy(no), false, no);
});

// The tables the tests watch, as Drizzle declares them.
const mood = pgEnum("orm_mood", ["sad", "ok", "happy"]);
const label = customType<{ data: string; driverData: string }>({
  dataType: () => "text",
  toDriver: (s) => s.toLowerCase(),
  fromDriver: (s) => s.toUpperCase(),
});
const bytea = customType<{ data: Buffer; driverData: Buffer }>({ dataType: () => "bytea" });
const items = pgTable("orm_items", {
  id: integer().primaryKey(), parent: integer(), name: label().notNull(), note: text(), mood: mood(),
  i: smallint(), big: bigint({ mode: "bigint" }), small: bigint({ mode: "number" }), n: numeric(), n2: numeric({ precision: 12, scale: 3 }),
  float: real(), dbl: doublePrecision(), ok: boolean(), uuid: uuid(), obj: jsonb().$type<{ a: (number | null)[] }>(), arr: integer().array(),
  tags: text().array(), days: date().array(), stamps: timestamp().array(), nums: numeric().array(), js: json(), bytes: bytea(),
  day: date(), dt: date({ mode: "date" }), ts: timestamp(), ts3: timestamp({ precision: 3 }), tz: timestamp({ withTimezone: true }),
  str: timestamp({ mode: "string" }), tzstr: timestamp({ mode: "string", withTimezone: true }), tm: time(), tmtz: time({ withTimezone: true }),
  iv: interval(), addr: inet(), net: cidr(), mac: macaddr(), mac8: macaddr8(), pt: point(), ptxy: point({ mode: "xy" }),
  ln: line(), lnabc: line({ mode: "abc" }), ch: char({ length: 3 }), vc: varchar({ length: 20 }), ns: numeric({ mode: "number" }),
  nb: numeric({ mode: "bigint" }), seq: serial(), bigseq: bigserial({ mode: "number" }),
});
const users = pgTable("orm_users", { id: integer().primaryKey(), name: text().notNull(), payload: text() });
const posts = pgTable("orm_posts", { id: integer().primaryKey(), authorId: integer("author_id").notNull(), title: text().notNull(), at: timestamp().notNull() });
const usersRelations = relations(users, ({ many }) => ({ posts: many(posts) }));
const postsRelations = relations(posts, ({ one }) => ({ author: one(users, { fields: [posts.authorId], references: [users.id] }) }));
const schema = { users, posts, usersRelations, postsRelations };
const parentOf = alias(items, "p");

/** The tables, as Kysely's types read them through the default parsers. */
interface Tables {
  orm_items: { id: number; parent: number | null; name: string; note: string | null };
  orm_users: { id: number; name: string; payload: string | null };
  orm_posts: { id: number; author_id: number; title: string; at: Date };
}
interface CamelTables {
  ormUsers: { id: number; name: string; payload: string | null };
  ormPosts: { id: number; authorId: number; title: string; at: Date };
}

test("mapRow maps a row as Drizzle's mapResultRow does, joined tables' nulls included", () => {
  const mock = drizzle.mock();
  const other = alias(users, "other");
  const prepared = mock.select({
    id: users.id, user: users, post: { id: posts.id, title: posts.title }, other: { id: other.id, name: other.name },
    twice: d<number>`${users.id} * 2`.mapWith(Number), upper: d<string>`upper(${users.name})`.as("upper"),
  }).from(users).leftJoin(posts, eq(posts.authorId, users.id)).fullJoin(other, eq(other.id, users.id)).prepare("x") as unknown as {
    fields: { path: string[]; field: unknown }[];
    joinsNotNullableMap: Record<string, boolean>;
  };
  const values = prepared.fields.map((_, i) => (i % 3 === 0 ? i : i % 3 === 1 ? `v${i}` : String(i)));
  // Every pattern of nulls over the columns, which decides which joined object is null.
  for (let mask = 0; mask < 1 << values.length; mask += mask < 64 ? 1 : 97) {
    const row = values.map((v, i) => (mask & (1 << i) ? null : v));
    assert.deepEqual(mapRow(prepared.fields, row, prepared.joinsNotNullableMap), (drizzleUtils as unknown as { mapResultRow(fields: unknown, row: unknown[], joins: unknown): unknown }).mapResultRow(prepared.fields, row, prepared.joinsNotNullableMap), String(mask));
  }
  const params = mock.select().from(users).where(and(eq(users.id, d.placeholder("id")), eq(users.name, d.param(d.placeholder("name"), items.name)), eq(users.payload, "x")))
    .prepare("y").getQuery().params;
  assert.deepEqual(fill(params, { id: 1, name: "n" }), fillPlaceholders(params, { id: 1, name: "n" }));
  assert.throws(() => fill(params, { id: 1 }), /No value for placeholder "name" was provided/);
});

describe("ORM live queries", { skip }, () => {
  const admin = new Postgres(url!, { max: 1 });
  let owner: Postgres;
  const server = async () => JSON.parse((await owner.query<{ s: string }>("select kyber.server() as s"))[0]!.s) as { subscriptions: number; queries: number; deltas: number; delta_queries: number; reruns: number; probation_passes: number; probation_failures: number };
  /** Waits for the worker to hold this many subscriptions: an unsubscribe reaches it between the records it decodes. */
  const subscriptions = async (n: number) => {
    for (let t = 0; t < 500 && (await server()).subscriptions !== n; t++) await sleep(10);
    assert.equal((await server()).subscriptions, n);
  };

  before(async () => {
    await dropWithWorker(admin, "kyber_test_orm");
    await admin.query("create database kyber_test_orm");
    owner = new Postgres(db, { max: 2 });
    await owner.query("create extension kyber");
    for (const statement of [
      `create type orm_mood as enum ('sad', 'ok', 'happy')`,
      `create table orm_items ( id int primary key, parent int, name text not null, note text, mood orm_mood, i smallint, big bigint, small bigint, n numeric, n2 numeric(12,3), float real, dbl double precision, ok bool, uuid uuid, obj jsonb, arr int[], tags text[], days date[], stamps timestamp[], nums numeric[], js json, bytes bytea, day date, dt date, ts timestamp, ts3 timestamp(3), tz timestamptz, str timestamp, tzstr timestamptz, tm time, tmtz timetz, iv interval, addr inet, net cidr, mac macaddr, mac8 macaddr8, pt point, ptxy point, ln line, lnabc line, ch char(3), vc varchar(20), ns numeric, nb numeric, seq serial, bigseq bigserial )`,
      `create table orm_users (id int primary key, name text not null, payload text)`,
      `create table orm_posts (id int primary key, author_id int not null, title text not null, at timestamp not null)`,
      `create index on orm_posts (author_id)`,
    ]) await owner.query(statement);
  });
  after(async () => {
    try {
      await owner.end();
      await dropWithWorker(admin, "kyber_test_orm");
    } finally {
      await admin.end();
    }
  });

  const seed = async (sql: ReturnType<typeof postgres>) => {
    await sql.unsafe(`
      truncate orm_items, orm_users, orm_posts;
      insert into orm_items values (1,null,'ada',null,'happy',3,9007199254740993,8,12345678901234567890.123,1.5,1.5,-0.25,true,
        '123e4567-e89b-12d3-a456-426614174000','{"a":[1,null]}','{1,NULL,3}','{"x","y z",NULL}','{2025-01-01,NULL}',
        '{"2025-01-01 01:02:03.5"}','{1.50,NULL}','{"a":1}','\\x00ff','2025-01-01','2025-01-02','2025-01-01 01:02:03.123456',
        '2025-01-01 01:02:03.123456','2025-01-01 01:02:03+02','2025-01-02 03:04:05.6','2025-01-02 03:04:05.6+05:30','01:02',
        '01:02+02','1 day 02:03:04','192.0.2.1','192.0.2.0/24','08:00:2b:01:02:03','08:00:2b:ff:fe:01:02:03','(1,2)','(3.5,-4)',
        '{1,2,3}','{4,5,6}','a','varying',12.5,9007199254740993);
      insert into orm_items(id,parent,name) values (2,1,'bob'),(3,1,'cat'),(4,null,'dan');
      insert into orm_users values (1,'ada','{"plan":"pro","seats":[1,2]}'),(2,'bob',null),(3,'cat','[1,"two"]');
      insert into orm_posts values (1,1,'tea','2025-01-01 10:00'),(2,1,'cake','2025-01-02 10:00'),(3,2,'jam','2025-01-03 10:00'),(4,9,'orphan','2025-01-04 10:00');
    `);
  };

  type Pair = { label: string; live: LiveQuery<unknown, boolean>; now: () => Promise<unknown> };
  /** Brings every live query up to date, then compares each with its query awaited now. */
  const compare = async (pairs: Pair[]) => {
    await Promise.all(pairs.map((p) => p.live.sync()));
    for (const p of pairs) assert.deepEqual(p.live.data, await p.now(), p.label);
  };
  /** Changes every table a little, by a seeded walk. */
  const writes = async (sql: ReturnType<typeof postgres>, rounds: number, check: () => Promise<void>) => {
    let seed = Number(process.env.KYBER_ORACLE_SEED ?? 42);
    const next = (n: number) => ((seed = (seed * 1664525 + 1013904223) >>> 0), seed % n);
    for (let i = 0; i < rounds; i++) {
      const id = next(12);
      switch (next(6)) {
        case 0:
          await sql`insert into orm_items(id,parent,name,note,ts,obj) values (${id},${next(3) || null},${["ada", "bob", "eve"][next(3)]!},${next(2) ? String(i) : null},${new Date(Date.UTC(2025, 0, 1 + i)).toISOString()},${sql.json({ a: [i] })})
            on conflict(id) do update set name = excluded.name, note = excluded.note, parent = excluded.parent, ts = excluded.ts, obj = excluded.obj`;
          break;
        case 1:
          await sql`delete from orm_items where id = ${id}`;
          break;
        case 2:
          await sql`insert into orm_users values (${id},${["ada", "bob", "eve"][next(3)]!},${next(2) ? `{"n":${i}}` : null}) on conflict(id) do update set name = excluded.name, payload = excluded.payload`;
          break;
        case 3:
          await sql`delete from orm_users where id = ${id}`;
          break;
        case 4:
          await sql`insert into orm_posts values (${id},${next(5)},${`post ${i}`},${new Date(Date.UTC(2025, 1, 1 + i)).toISOString()}) on conflict(id) do update set author_id = excluded.author_id, title = excluded.title`;
          break;
        default:
          await sql`delete from orm_posts where id = ${id}`;
      }
      await check();
    }
  };

  for (const types of [undefined, exact]) {
    test(`Drizzle selects, relational queries and counts match the awaited query (${types ? "exact" : "default"} values)`, async () => {
      await using sql = postgres(db, types ? { types } : {});
      await seed(sql);
      const orm = drizzle(sql, { schema });
      const full = orm.select().from(items).orderBy(items.id);
      const nested = orm.select({
        key: items.id, display: items.name, mood: items.mood, relative: { id: parentOf.id, name: parentOf.name, note: parentOf.note },
        doubled: d<number>`${items.id} * 2`.mapWith(Number).as("twice"), when: d<Date | null>`${items.ts}`.mapWith(items.ts),
        stamp: d<string>`${items.tz}::text`, upper: d<string>`upper(${items.name})`.mapWith((s: string) => s.toLowerCase()),
      }).from(items).leftJoin(parentOf, eq(items.parent, parentOf.id)).orderBy(desc(items.id)).limit(3);
      const joined = orm.select({ post: posts.id, title: posts.title, by: users.name, at: posts.at }).from(posts)
        .innerJoin(users, eq(users.id, posts.authorId)).where(gt(posts.id, 0)).orderBy(asc(posts.id)).limit(5).offset(0);
      const outer = orm.select({ user: users, post: posts }).from(users).fullJoin(posts, eq(posts.authorId, users.id)).orderBy(users.id, posts.id);
      const right = orm.select({ name: users.name, title: posts.title, id: posts.id }).from(users).rightJoin(posts, eq(posts.authorId, users.id)).orderBy(posts.id);
      const distinct = orm.selectDistinct({ name: items.name }).from(items).orderBy(items.name);
      const distinctOn = orm.selectDistinctOn([items.parent], { parent: items.parent, id: items.id }).from(items).orderBy(items.parent, items.id);
      const both = union(orm.select({ id: users.id, label: users.name }).from(users), orm.select({ id: posts.id, label: posts.title }).from(posts))
        .orderBy(d`1`, d`2`);
      const cte = orm.$with("recent").as(orm.select({ id: posts.id, title: posts.title, authorId: posts.authorId }).from(posts).where(gt(posts.id, 1)));
      const withCte = orm.with(cte).select({ id: cte.id, title: cte.title }).from(cte).orderBy(cte.id);
      const dynamic = orm.select().from(posts).$dynamic();
      const filtered = dynamic.where(inArray(posts.authorId, [1, 2])).orderBy(posts.id);
      const prepared = orm.select({ key: items.id, label: items.name }).from(items)
        .where(eq(items.name, d.param(d.placeholder("name"), items.name))).orderBy(items.id).prepare("orm_prepared");
      const parent = orm.select({ id: items.id, name: items.name }).from(items).where(eq(items.name, "ADA")).as("visible");
      const page = orm.select({ display: parent.name }).from(parent).where(eq(parent.id, d.placeholder("id"))).orderBy(parent.id);
      const many = orm.query.users.findMany({
        columns: { id: true, name: true },
        with: { posts: { columns: { id: true, title: true, at: true }, orderBy: [asc(posts.id)] } },
        extras: { shout: d<string>`upper(${users.name})`.as("shout") },
        orderBy: [asc(users.id)],
      });
      const first = orm.query.posts.findFirst({ where: eq(posts.id, 2), with: { author: true } });
      const count = orm.$count(posts);
      const counted = orm.$count(posts, eq(posts.authorId, 1));
      const events: unknown[] = [];
      const pairs: Pair[] = [];
      const add = <T,>(label: string, live: LiveQuery<T, boolean>, now: () => Promise<unknown>) => (pairs.push({ label, live: live as LiveQuery<unknown, boolean>, now }), live);
      await using a = add("full", await sql.watch(full, {
        ordered: true, key: (r) => r.id,
        onAdded: ({ row }) => events.push(["added", row]), onChanged: ({ row, previous }) => events.push(["changed", previous, row]), onRemoved: ({ row }) => events.push(["removed", row]),
      }), () => full);
      await using b = add("nested", await sql.watch(nested, { ordered: true, key: (r) => r.key }), () => nested);
      await using c = add("joined", await sql.watch(joined, { ordered: true }), () => joined);
      await using e = add("outer", await sql.watch(outer, { ordered: true }), () => outer);
      await using f = add("right", await sql.watch(right, { ordered: true }), () => right);
      await using g = add("distinct", await sql.watch(distinct, { ordered: true }), () => distinct);
      await using h = add("distinct on", await sql.watch(distinctOn, { ordered: true }), () => distinctOn);
      await using i = add("union", await sql.watch(both, { ordered: true }), () => both);
      await using j = add("with", await sql.watch(withCte, { ordered: true }), () => withCte);
      await using l = add("dynamic", await sql.watch(filtered, { ordered: true }), () => filtered);
      await using m = add("prepared", await sql.watch(prepared, { ordered: true, placeholders: { name: "ADA" } }), () => prepared.execute({ name: "ADA" }));
      await using n = add("subquery", await sql.watch(page, { ordered: true, placeholders: { id: 1 } }), () => page.execute({ id: 1 }));
      await using o = add("findMany", await sql.watch(many, { ordered: true }), () => many);
      await using p = add("findFirst", await sql.watch(first), () => first);
      await using q = add("count", await sql.watch(count), () => count);
      await using r = add("count where", await sql.watch(counted), () => counted);
      assert.equal(m.data[0]!.label, "ADA", "a custom column decodes, and its placeholder encodes");
      assert.equal(b.data[0]!.relative, null, "a left-joined table with no row is null");
      assert.equal(b.data[1]!.relative!.name, "ADA", "a joined object reads its own columns");
      assert.equal(typeof q.data, "number");
      assert.equal(p.data?.author?.name, "ada");
      await compare(pairs);
      await writes(sql, rounds, () => compare(pairs));
      // Every event of the list carries rows as Drizzle maps them: replayed on the first result, they give the last.
      const rows: { id: number }[] = [...a.initialData];
      for (const [kind, x, y] of events as [string, { id: number }, { id: number } | undefined][]) {
        if (kind === "added") rows.push(x);
        else if (kind === "removed") rows.splice(rows.findIndex((row) => row.id === x.id), 1);
        else rows.splice(rows.findIndex((row) => row.id === x.id), 1, y!);
      }
      assert.deepEqual(rows.sort((x, y) => x.id - y.id), await full);
      await sql`delete from orm_posts where id = 2`;
      await compare(pairs);
      assert.equal(p.data, undefined, "findFirst finds nothing");
      void [c, e, f, g, h, i, j, l, n, o, r];
    });

    test(`Kysely selects match the awaited query, the client's transforms and the database's plugins applied (${types ? "exact" : "default"} values)`, async () => {
      await using sql = postgres(db, types ? { types } : {});
      await using camel = postgres(db, { ...(types ? { types } : {}), transform: postgres.camel });
      await seed(sql);
      const ky = liveQueries(new Kysely<Tables>({ dialect: new PostgresJSDialect({ postgres: sql }) }));
      const all = ky.selectFrom("orm_items").selectAll().orderBy("id");
      const params = ky.selectFrom("orm_items").select([
        "id",
        k<string>`${"quotes ' and $1"}::text`.as("title"),
        k<Date>`${new Date("2026-09-11T12:34:56.789Z")}::timestamptz`.as("at"),
        k<string>`${9007199254740993n}::bigint`.as("big"),
        k<Buffer>`${Buffer.from([0, 255])}::bytea`.as("bytes"),
        k<number[]>`${k.val([1, 2])}::int[]`.as("ids"),
        k<unknown>`${{ nested: [1, null] }}::jsonb`.as("metadata"),
      ]).orderBy("id").limit(2);
      const joined = ky.selectFrom("orm_items as i").leftJoin("orm_items as p", "p.id", "i.parent")
        .select(["i.id as key", "p.name as relative", k<number>`i.id + ${1}`.as("next")]).where("i.id", ">=", 1).orderBy("i.id").limit(3);
      const nested = ky.selectFrom("orm_users").select((eb) => [
        "id", "name",
        jsonArrayFrom(eb.selectFrom("orm_posts").select(["orm_posts.id", "orm_posts.title", "orm_posts.at"]).whereRef("orm_posts.author_id", "=", "orm_users.id").orderBy("orm_posts.id")).as("posts"),
      ]).orderBy("id");
      const authored = ky.selectFrom("orm_posts").select((eb) => [
        "id",
        jsonObjectFrom(eb.selectFrom("orm_users").select(["orm_users.id", "orm_users.name"]).whereRef("orm_users.id", "=", "orm_posts.author_id")).as("author"),
      ]).orderBy("id");
      const cte = ky.with("recent", (q) => q.selectFrom("orm_posts").select(["id", "title"]).where("id", ">", 1)).selectFrom("recent").selectAll().orderBy("id");
      const both = ky.selectFrom("orm_users").select(["id", "name as label"]).union(ky.selectFrom("orm_posts").select(["id", "title as label"])).orderBy("id").orderBy("label");
      const parent = ky.selectFrom("orm_items").select(["id", "name"]).where("name", "=", "ada").as("visible");
      const page = ky.selectFrom(parent).selectAll().where("id", "=", 1).orderBy("id");
      const transformed = liveQueries(new Kysely<{ orm_users: { id: number; name: string; payload: string | null } }>({ dialect: new PostgresJSDialect({ postgres: camel }) }))
        .selectFrom("orm_users").selectAll().orderBy("id");
      const pairs: Pair[] = [];
      const add = <T,>(label: string, live: LiveQuery<T, boolean>, now: () => Promise<unknown>) => (pairs.push({ label, live: live as LiveQuery<unknown, boolean>, now }), live);
      await using a = add("all", await sql.watch(all, { ordered: true, key: (r) => r.id }), () => all.execute());
      add("params", await sql.watch(params, { ordered: true }), () => params.execute());
      add("joined", await sql.watch(joined, { ordered: true }), () => joined.execute());
      add("jsonArrayFrom", await sql.watch(nested, { ordered: true }), () => nested.execute());
      add("jsonObjectFrom", await sql.watch(authored, { ordered: true }), () => authored.execute());
      add("with", await sql.watch(cte, { ordered: true }), () => cte.execute());
      add("union", await sql.watch(both, { ordered: true }), () => both.execute());
      add("subquery", await sql.watch(page, { ordered: true }), () => page.execute());
      add("column transform", await camel.watch(transformed, { ordered: true }), () => transformed.execute());
      assert.ok(Object.keys(pairs.at(-1)!.live.data as object[]).length && "id" in (a.data[0] as object));
      await compare(pairs);
      await writes(sql, rounds, () => compare(pairs));
      for (const p of pairs) await p.live.close();
    });
  }

  test("Kysely result plugins map the first result, every row now and both sides of every event, and a plugin that is not row by row is refused", async () => {
    await using sql = postgres(db);
    await seed(sql);
    const dialect = new PostgresJSDialect({ postgres: sql });
    const camel = new Kysely<CamelTables>({ dialect, plugins: [new CamelCasePlugin(), new DeduplicateJoinsPlugin(), new HandleEmptyInListsPlugin({ strategy: replaceWithNoncontingentExpression })] });
    const base = liveQueries(camel);
    const users = base.selectFrom("ormUsers").selectAll().where("id", "not in", []).orderBy("id");
    // A plugin of the select's own, and a nested object, whose keys CamelCasePlugin maps too.
    const local = liveQueries(camel.withoutPlugins()).withPlugin(new WithSchemaPlugin("public")).selectFrom("ormPosts").select((eb) => [
      "id", "authorId", jsonObjectFrom(eb.selectFrom("ormUsers").select(["ormUsers.id", "ormUsers.name"]).whereRef("ormUsers.id", "=", "ormPosts.authorId")).as("writtenBy"),
    ]).orderBy("id").withPlugin(new CamelCasePlugin());
    const json = liveQueries(new Kysely<Tables>({ dialect, plugins: [new ParseJSONResultsPlugin()] })).selectFrom("orm_users").select(["id", "payload"]).orderBy("id");
    type User = CamelTables["ormUsers"];
    const events: User[] = [];
    await using a = await sql.watch(users, {
      ordered: true, key: (row) => row.id,
      onAdded: ({ row }) => events.push(row), onChanged: ({ previous, row }) => events.push(previous, row), onRemoved: ({ row }) => events.push(row),
    });
    await using b = await sql.watch(local, { ordered: true });
    await using c = await sql.watch(json, { ordered: true });
    const first = await users.execute();
    assert.deepEqual(a.initialData, first);
    assert.ok("authorId" in b.data[0]! && "writtenBy" in b.data[0]!);
    assert.deepEqual((c.data[0] as { payload: unknown }).payload, { plan: "pro", seats: [1, 2] }, "a text column of JSON is parsed");
    const check = async () => {
      await Promise.all([a.sync(), b.sync(), c.sync()]);
      assert.deepEqual(a.data, await users.execute());
      assert.deepEqual(b.data, await local.execute());
      assert.deepEqual(c.data, await json.execute());
    };
    await check();
    await sql`update orm_users set name = 'grace', payload = '{"x":[{"y":1}]}' where id = 1`;
    await check();
    const changed = await users.execute();
    await sql`delete from orm_users where id = 2`;
    await check();
    await sql`insert into orm_users values (7, 'lin', '[not json')`;
    await check();
    const expected = [first[0]!, changed[0]!, first[1]!, changed.at(-1)!];
    assert.deepEqual(events, [expected[0], expected[1], expected[2], (await users.execute()).at(-1)]);
    assert.deepEqual(a.initialData, first, "the first result is frozen as it was");
    // A plugin that maps the whole result, or one Kysely 0.29's ParseJSONResultsPlugin calls with each value's path.
    const reverse = users.withPlugin({ transformQuery: ({ node }) => node, transformResult: async ({ result }) => ({ ...result, rows: [...result.rows].reverse() }) });
    await assert.rejects(sql.watch(reverse, { ordered: true }), /cannot apply Object\.transformResult: a live query maps the rows a commit changes/);
    const paths = liveQueries(new Kysely<Tables>({ dialect, plugins: [new ParseJSONResultsPlugin({ shouldParse: () => true } as never)] })).selectFrom("orm_users").selectAll().orderBy("id");
    // Kysely 0.29 gave the plugin a shouldParse option.
    if ("options" in new ParseJSONResultsPlugin()) await assert.rejects(sql.watch(paths, { ordered: true }), /with its own shouldParse/);
    const sqlite = liveQueries(new Kysely<Tables>({
      dialect: { createAdapter: () => new SqliteAdapter(), createDriver: () => dialect.createDriver(), createIntrospector: (db) => dialect.createIntrospector(db), createQueryCompiler: () => dialect.createQueryCompiler() },
    }));
    await assert.rejects(sql.watch(sqlite.selectFrom("orm_users").selectAll().orderBy("id"), { ordered: true }), /another database's/);
    assert.ok(new PostgresAdapter());
  });

  /** A client's watch with its types off, for what its types already refuse. */
  const untyped = (sql: ReturnType<typeof postgres>) => sql.watch as unknown as (query: unknown, options?: unknown) => Promise<unknown>;

  test("watch refuses an ORM query it cannot follow, with the reason", async () => {
    await using sql = postgres(db);
    await using other = postgres(db);
    await seed(sql);
    const orm = drizzle(sql, { schema });
    const ky = new Kysely<Tables>({ dialect: new PostgresJSDialect({ postgres: other }) });
    const live = liveQueries(ky);
    const list = orm.select().from(users).orderBy(users.id);
    await assert.rejects(sql.watch(orm.select().from(users), { ordered: true }), /no ORDER BY of its own/);
    await assert.rejects(untyped(sql)(orm.select().from(users).orderBy(d`${users.id} desc`).limit(1).as("x"), { ordered: true }), /A subquery \(\.as\(\)\) is part of another select/);
    await assert.rejects(sql.watch(orm.query.users.findMany(), { ordered: true }), /no ORDER BY of its own/);
    await assert.rejects(other.watch(list, { ordered: true }), /on the client that watches it/);
    await assert.rejects(other.watch(orm.$count(users)), /on the client that watches it/);
    await assert.rejects(untyped(sql)(orm.delete(users).returning(), { ordered: true }), /not an insert, update or delete/);
    await assert.rejects(untyped(sql)(orm.delete(users).returning().prepare("del"), { ordered: true }), /not an insert, update or delete/);
    await assert.rejects(untyped(sql)(orm.execute(d`select 1`), { ordered: true }), /db\.execute\(\) runs SQL Drizzle does not map/);
    await assert.rejects(sql.watch(orm.select().from(users).where(eq(users.id, d.placeholder("id"))).orderBy(users.id), { ordered: true }), /No value for placeholder "id"/);
    await assert.rejects(other.watch(live.selectFrom("orm_users").selectAll().orderBy("id"), { ordered: true, placeholders: {} } as never), /has no placeholders/);
    await assert.rejects(other.watch(ky.selectFrom("orm_users").selectAll().orderBy("id"), { ordered: true }), /liveQueries\(db\), from kybersql\/kysely/);
    await assert.rejects(untyped(other)(live.deleteFrom("orm_users"), { ordered: true }), /not an insert, update or delete/);
    await assert.rejects(other.watch(live.selectFrom("orm_users").selectAll(), { ordered: true }), /no ORDER BY of its own/);
    // An ORDER BY of a subquery's own is not the statement's.
    await assert.rejects(other.watch(live.selectFrom(live.selectFrom("orm_users").selectAll().orderBy("id").as("u")).selectAll(), { ordered: true }), /no ORDER BY of its own/);
    // The server's own refusal of what no commit can report, as for handwritten SQL.
    await assert.rejects(sql.watch(orm.select({ t: d<Date>`now()` }).from(users).orderBy(users.id), { ordered: true }), /now|volatile|stable|time/i);
  });

  test("an ORM list that says nothing of its order is watched as SQL written by hand is: with no ORDER BY, a multiset", async () => {
    await using sql = postgres(db);
    await seed(sql);
    const orm = drizzle(sql, { schema });
    const ky = liveQueries(new Kysely<Tables>({ dialect: new PostgresJSDialect({ postgres: sql }) }));
    const joined = orm.select({ id: posts.id, title: posts.title, author: users.name }).from(posts).leftJoin(users, eq(users.id, posts.authorId));
    const many = orm.query.users.findMany({ columns: { id: true, name: true } });
    const rows = ky.selectFrom("orm_posts").select(["id", "author_id", "title"]);
    // Each list's events, applied at their indexes to its first result, give its rows in the order data holds them.
    type Row = { id: number };
    const shadows = new Map<string, Row[]>();
    const follow = (label: string) => ({
      onAdded: ({ row, newIndex }: { row: Row; newIndex: number }) => void shadows.get(label)!.splice(newIndex, 0, row),
      onRemoved: ({ oldIndex }: { oldIndex: number }) => void shadows.get(label)!.splice(oldIndex, 1),
      onChanged: ({ row, oldIndex, newIndex }: { row: Row; oldIndex: number; newIndex: number }) => {
        shadows.get(label)!.splice(oldIndex, 1);
        shadows.get(label)!.splice(newIndex, 0, row);
      },
    });
    await using a = await sql.watch(joined, follow("select"));
    shadows.set("select", [...a.initialData]);
    await using b = await sql.watch(many, { key: (row) => row.id, ...follow("findMany") });
    shadows.set("findMany", [...b.initialData]);
    await using c = await sql.watch(rows, follow("kysely"));
    shadows.set("kysely", [...c.initialData]);
    const byId = (list: readonly unknown[]) => [...(list as Row[])].sort((x, y) => x.id - y.id);
    const lists = [
      { label: "select", live: a as LiveQuery<unknown, true>, now: () => joined },
      { label: "findMany", live: b as LiveQuery<unknown, true>, now: () => many },
      { label: "kysely", live: c as LiveQuery<unknown, true>, now: () => rows.execute() },
    ];
    const check = async () => {
      await Promise.all(lists.map((l) => l.live.sync()));
      for (const l of lists) {
        assert.deepEqual(byId(l.live.data as unknown[]), byId((await l.now()) as unknown[]), `${l.label}: the rows the query returns, in some order`);
        assert.deepEqual(shadows.get(l.label), l.live.data, `${l.label}: its events lead to its data`);
      }
    };
    await check();
    await writes(sql, rounds, check);
  });

  test("an ORM's list is a live feed of the rows it maps, in its ORDER BY, held to the awaited query through every change", async () => {
    await using sql = postgres(db);
    await seed(sql);
    const orm = drizzle(sql, { schema });
    const ky = liveQueries(new Kysely<Tables>({ dialect: new PostgresJSDialect({ postgres: sql }) }));
    // name is a custom type that reads upper case: the feed's rows are mapped as the ORM maps them.
    const named = orm.select({ id: items.id, name: items.name, note: items.note }).from(items).orderBy(desc(items.name), desc(items.id));
    const many = orm.query.users.findMany({ columns: { id: true, name: true }, orderBy: (u, { asc }) => [asc(u.id)] });
    const rows = ky.selectFrom("orm_posts").select(["id", "author_id", "title"]).orderBy("id");
    await using a = await sql.feed(named, { pageSize: 2 });
    await using b = await sql.feed(many, { pageSize: 2 });
    await using c = await sql.feed(rows, { pageSize: 2 });
    const first: { id: number; name: string; note: string | null } | undefined = a.data[0];
    assert.equal(first?.name, "DAN");
    const feeds = [
      { label: "select", feed: a as LiveFeed<unknown>, now: () => named },
      { label: "findMany", feed: b as LiveFeed<unknown>, now: () => many },
      { label: "kysely", feed: c as LiveFeed<unknown>, now: () => rows.execute() },
    ];
    for (const f of feeds) await f.feed.loadAll();
    const check = async () => {
      for (const f of feeds) {
        await f.feed.sync();
        assert.deepEqual(f.feed.data, await f.now(), f.label);
      }
    };
    await check();
    await writes(sql, rounds, check);
    await assert.rejects(sql.feed(orm.query.users.findFirst() as never), /one value/);
    await assert.rejects(sql.feed(orm.$count(items) as never), /one value/);
  });

  test("ORM live queries share a subscription where they read rows alike, and only there", async () => {
    await using sql = postgres(db);
    await using other = postgres(db);
    await seed(sql);
    const orm = drizzle(sql, { schema });
    const ky = liveQueries(new Kysely<CamelTables>({ dialect: new PostgresJSDialect({ postgres: other }), plugins: [new CamelCasePlugin()] }));
    const plain = liveQueries(new Kysely<Tables>({ dialect: new PostgresJSDialect({ postgres: other }) }));
    await subscriptions(0);
    const select = (author: number) => orm.select({ id: posts.id, title: posts.title, n: d<number>`${posts.id} + 1`.mapWith(Number) }).from(posts).where(eq(posts.authorId, author)).orderBy(posts.id);
    const lives: LiveQuery<unknown, boolean>[] = [];
    const watch = async (q: Promise<unknown>) => (lives.push((await q) as LiveQuery<unknown, boolean>), lives.at(-1)!);
    // Built twice, one select: one subscription.
    await watch(sql.watch(select(1), { ordered: true }));
    await watch(sql.watch(select(1), { ordered: true }));
    await subscriptions(1);
    await watch(sql.watch(select(2), { ordered: true }));
    await subscriptions(2);
    // The same statement mapped to other keys: one subscription each.
    const left = orm.select({ left: users.id }).from(users).orderBy(users.id);
    const right = orm.select({ right: users.id }).from(users).orderBy(users.id);
    assert.deepEqual(left.toSQL(), right.toSQL());
    const l = await watch(sql.watch(left, { ordered: true }));
    const r = await watch(sql.watch(right, { ordered: true }));
    await subscriptions(4);
    assert.deepEqual(l.data, await left);
    assert.deepEqual(r.data, await right);
    const many = () => orm.query.users.findMany({ with: { posts: { orderBy: [asc(posts.id)] } }, orderBy: [asc(users.id)] });
    await watch(sql.watch(many(), { ordered: true }));
    await watch(sql.watch(many(), { ordered: true }));
    await watch(sql.watch(orm.$count(posts)));
    await watch(sql.watch(orm.$count(posts)));
    await subscriptions(6);
    await watch(other.watch(ky.selectFrom("ormPosts").selectAll().orderBy("id"), { ordered: true }));
    await watch(other.watch(ky.selectFrom("ormPosts").selectAll().orderBy("id"), { ordered: true }));
    await subscriptions(7);
    // A select no plugin maps reads rows as handwritten SQL on the client does.
    const q = plain.selectFrom("orm_posts").select(["id", "title"]).orderBy("id");
    await watch(other.watch(q, { ordered: true }));
    await watch(other.watch(q.compile().sql, [...q.compile().parameters] as never));
    await subscriptions(8);
    await sql`insert into orm_posts values (10, 1, 'new', now())`;
    await Promise.all(lives.map((x) => x.sync()));
    assert.deepEqual(lives[0]!.data, await select(1));
    assert.deepEqual(lives[1]!.data, await select(1));
    for (const x of lives) await x.close();
    await subscriptions(0);
  });

  test("the watching client's identity runs the query, under row-level security", async () => {
    await using sql = postgres(db);
    await seed(sql);
    await sql`create role kyber_orm_reader`;
    try {
      await sql`alter table orm_posts enable row level security`;
      await sql`create policy own on orm_posts using (author_id = current_setting('app.who')::int)`;
      await sql`grant select on orm_posts, orm_users to kyber_orm_reader`;
      const reader = sql.as({ role: "kyber_orm_reader", settings: { "app.who": "1" } });
      const other = sql.as({ role: "kyber_orm_reader", settings: { "app.who": "2" } });
      const orm = drizzle(reader);
      const mine = orm.select({ id: posts.id, title: posts.title }).from(posts).orderBy(posts.id);
      const ky = liveQueries(new Kysely<Tables>({ dialect: new PostgresJSDialect({ postgres: reader }) }));
      const k1 = ky.selectFrom("orm_posts").select(["id", "title"]).orderBy("id");
      await using a = await reader.watch(mine, { ordered: true });
      await using b = await other.watch(mine, { ordered: true });
      await using c = await reader.watch(k1, { ordered: true });
      assert.deepEqual(a.data.map((x) => x.id), [1, 2]);
      assert.deepEqual(b.data.map((x) => x.id), [3]);
      assert.deepEqual(c.data, await k1.execute());
      await sql`update orm_posts set author_id = 1 where id = 3`;
      await Promise.all([a.sync(), b.sync(), c.sync()]);
      assert.deepEqual(a.data, await mine);
      assert.deepEqual(b.data, []);
      assert.deepEqual(c.data, await k1.execute());
    } finally {
      await sql`drop policy own on orm_posts`;
      await sql`alter table orm_posts disable row level security`;
      await sql`drop owned by kyber_orm_reader`;
      await sql`drop role kyber_orm_reader`;
    }
  });

  test("an ORM's ORDER BY and LIMIT, with the limit a parameter, stay on the delta path, and so does a select with no ORDER BY", async () => {
    await using sql = postgres(db);
    await using other = postgres(db);
    await seed(sql);
    await sql`insert into orm_posts select g, g % 7, 't' || g, '2025-01-01' from generate_series(100, 2100) g`;
    await sql`analyze orm_posts`;
    const orm = drizzle(sql);
    const ky = liveQueries(new Kysely<Tables>({ dialect: new PostgresJSDialect({ postgres: other }) }));
    const drizzled = orm.select({ id: posts.id, title: posts.title }).from(posts).where(eq(posts.authorId, 3)).orderBy(posts.id).limit(4);
    const kyselied = ky.selectFrom("orm_posts").select(["id", "title"]).where("author_id", "=", 3).orderBy("id").limit(4);
    const unordered = orm.select({ id: posts.id, title: posts.title }).from(posts).where(eq(posts.authorId, 3));
    const unorderedKysely = ky.selectFrom("orm_posts").select(["id", "title"]).where("author_id", "=", 3);
    assert.match(drizzled.toSQL().sql, /limit \$2/);
    assert.match(kyselied.compile().sql, /limit \$2/);
    // A list with no ORDER BY is a multiset: compared as one.
    const byId = (rows: readonly { id: number }[]) => [...rows].sort((x, y) => x.id - y.id);
    for (const [label, watch, now] of [
      ["Drizzle", () => sql.watch(drizzled, { ordered: true }), () => drizzled],
      ["Kysely", () => other.watch(kyselied, { ordered: true }), () => kyselied.execute()],
      ["Drizzle, no ORDER BY", () => sql.watch(unordered), async () => byId(await unordered)],
      ["Kysely, no ORDER BY", () => other.watch(unorderedKysely), async () => byId(await unorderedKysely.execute())],
    ] as const) {
      const ordered = !label.includes("no ORDER BY");
      // The worker drops a statement no subscription holds on its next pass: this one is counted alone.
      for (let t = 0; t < 500 && (await server()).queries > 0; t++) await sleep(10);
      await using live = await watch();
      const before = await server();
      // A new classification's first 64 changes are probed and run both, on probation; the rest are built from probes alone.
      for (let i = 0; i < 70; i++) {
        await sql`update orm_posts set title = ${`changed ${i}`} where id = ${101 + 7 * (i % 4)}`;
        if (i % 10 === 0) await sql`insert into orm_posts values (${3000 + i}, 3, 'late', '2025-01-01')`;
        await live.sync();
        assert.deepEqual(ordered ? live.data : byId(live.data), await now(), label);
      }
      const state = await server();
      assert.equal(state.delta_queries, 1, `${label}: on the path`);
      assert.ok(state.probation_passes > before.probation_passes, `${label}: its probes matched its runs on probation`);
      assert.equal(state.probation_failures, before.probation_failures, label);
      assert.ok(state.deltas > before.deltas, `${label}: then changes built from probes`);
      await sql`delete from orm_posts where id >= 3000`;
    }
  });

  // The types a live query of each ORM has, checked by the type checker, never run.
  async function types(sql: ReturnType<typeof postgres>) {
    type Equal<A, B> = (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2 ? true : false;
    const orm = drizzle(sql, { schema });
    const ky = liveQueries(new Kysely<Tables>({ dialect: new PostgresJSDialect({ postgres: sql }) }));
    const select = orm.select({ id: posts.id, at: posts.at, by: { name: users.name } }).from(posts).leftJoin(users, eq(users.id, posts.authorId)).orderBy(posts.id);
    const a = await sql.watch(select, { ordered: true, key: (row) => row.id });
    const ok1: Equal<typeof a, LiveQuery<{ id: number; at: Date; by: { name: string } | null }[], true>> = true;
    const b = await sql.watch(orm.select({ big: items.big }).from(items).orderBy(items.id).prepare("p"), { ordered: true, placeholders: {} });
    const ok2: Equal<typeof b.data, { big: bigint | null }[]> = true;
    const c = await sql.watch(orm.query.users.findFirst({ with: { posts: true } }));
    const ok3: Equal<typeof c.data, { id: number; name: string; payload: string | null; posts: { id: number; authorId: number; title: string; at: Date }[] } | undefined> = true;
    const e = await sql.watch(orm.$count(posts));
    const ok4: Equal<typeof e, LiveQuery<number, false>> = true;
    const f = await sql.watch(ky.selectFrom("orm_items as i").leftJoin("orm_items as p", "p.id", "i.parent").select(["i.id", "p.name as relative"]).orderBy("i.id"), { ordered: true });
    const ok5: Equal<typeof f.data, { id: number; relative: string | null }[]> = true;
    const g = await sql.watch(orm.query.users.findMany({ orderBy: [asc(users.id)] }), { ordered: true });
    const ok6: Equal<typeof g, LiveQuery<{ id: number; name: string; payload: string | null }[], true>> = true;
    // A list that says nothing of its order, watched as SQL written by hand is.
    const h = await sql.watch(orm.select({ id: users.id }).from(users));
    const ok7: Equal<typeof h, LiveQuery<{ id: number }[], true>> = true;
    const i = await sql.watch(ky.selectFrom("orm_users").select("id"), {});
    const ok8: Equal<typeof i.data, { id: number }[]> = true;
    const j = await sql.watch(orm.query.users.findMany({ columns: { id: true } }), { key: (row) => row.id });
    const ok9: Equal<typeof j.data, { id: number }[]> = true;
    void [ok1, ok2, ok3, ok4, ok5, ok6, ok7, ok8, ok9];
    // @ts-expect-error A list's order is total, or it says nothing.
    await sql.watch(select, { ordered: false });
    // @ts-expect-error The key is a function of the ORM's row.
    await sql.watch(select, { ordered: true, key: (row) => row.title });
    // @ts-expect-error Kysely has no placeholders.
    await sql.watch(ky.selectFrom("orm_users").selectAll().orderBy("id"), { ordered: true, placeholders: {} });
    // @ts-expect-error A count is one value, with no key.
    await sql.watch(orm.$count(posts), { key: () => 1 });
    // @ts-expect-error Drizzle's mutations are not selects.
    await sql.watch(orm.delete(posts).returning(), { ordered: true });
    // @ts-expect-error Nor its raw SQL.
    await sql.watch(orm.execute(d`select 1`), { ordered: true });
    // @ts-expect-error Nor Kysely's.
    await sql.watch(ky.deleteFrom("orm_users"), { ordered: true });
    // @ts-expect-error An unselected field.
    a.data[0]!.title;
    // @ts-expect-error A left join's object may be null.
    a.data[0]!.by.name;
  }
  void types;
});
