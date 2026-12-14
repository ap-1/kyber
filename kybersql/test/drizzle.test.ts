// Drizzle queries, watched through kybersql/drizzle: a live query's data is what Drizzle returns for the
// same query awaited, after every change, whichever client watches it and however it reads values; its
// events carry rows Drizzle mapped; and what live refuses, shares and types. A database of its own,
// kyber_test_drizzle.
import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";
import { and, asc, count, desc, eq, gt, inArray, relations, sql as d } from "drizzle-orm";
import { drizzle } from "drizzle-orm/postgres-js";
import {
  alias, bigint, bigserial, boolean, char, cidr, customType, date, doublePrecision, inet, integer, interval, json, jsonb,
  line, macaddr, macaddr8, numeric, pgEnum, pgTable, point, real, serial, smallint, text, time, timestamp, union, uuid, varchar,
} from "drizzle-orm/pg-core";
import postgres, { exact, type LiveQuery } from "../src/index.ts";
import { Postgres } from "./reference/index.ts";
import { dropWithWorker, liveSkip, sleep } from "./helpers.ts";
import { live } from "../src/drizzle.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await liveSkip(url);
const db = url ? Object.assign(new URL(url), { pathname: "/kyber_test_drizzle" }).href : "";
const rounds = Number(process.env.KYBER_ORACLE ?? 5);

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

describe("Drizzle live queries", { skip }, () => {
  const admin = new Postgres(url!, { max: 1 });
  let owner: Postgres;
  const server = async () => JSON.parse((await owner.query<{ s: string }>("select kyber.server() as s"))[0]!.s) as { subscriptions: number; queries: number; deltas: number; delta_queries: number; delta_mismatches: number };
  /** Waits for the worker to hold this many subscriptions: an unsubscribe reaches it between the records it decodes. */
  const subscriptions = async (n: number) => {
    for (let t = 0; t < 500 && (await server()).subscriptions !== n; t++) await sleep(10);
    assert.equal((await server()).subscriptions, n);
  };

  before(async () => {
    await dropWithWorker(admin, "kyber_test_drizzle");
    await admin.query("create database kyber_test_drizzle");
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
      await dropWithWorker(admin, "kyber_test_drizzle");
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
    test(`selects and relational queries match the awaited query, on Drizzle's client and on another (${types ? "exact" : "default"} values)`, async () => {
      await using sql = postgres(db, types ? { types } : {});
      // A client Drizzle never saw, whose parsers and serializers are kybersql's own.
      await using other = postgres(db, types ? { types } : {});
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
      // Parameters the client's serializers would send otherwise: JSON Drizzle made text, and a timestamp string read in no time zone.
      const encoded = orm.select({ id: items.id, str: items.str }).from(items)
        .where(and(eq(items.obj, { a: [1, null] }), eq(items.str, "2025-01-02 03:04:05.6"), gt(items.ts, new Date("2024-06-01T00:00:00Z")))).orderBy(items.id);
      const placeheld = orm.select({ key: items.id, label: items.name }).from(items).where(eq(items.name, d.param(d.placeholder("name"), items.name))).orderBy(items.id);
      const parent = orm.select({ id: items.id, name: items.name }).from(items).where(eq(items.name, "ADA")).as("visible");
      const page = orm.select({ display: parent.name }).from(parent).where(eq(parent.id, d.placeholder("id"))).orderBy(parent.id);
      const counted = orm.select({ n: count() }).from(posts).where(eq(posts.authorId, 1));
      const many = orm.query.users.findMany({
        columns: { id: true, name: true },
        with: { posts: { columns: { id: true, title: true, at: true }, orderBy: [asc(posts.id)] } },
        extras: { shout: d<string>`upper(${users.name})`.as("shout") },
        orderBy: [asc(users.id)],
      });
      const first = orm.query.posts.findFirst({ where: eq(posts.id, 2), with: { author: true } });
      const events: unknown[] = [];
      const pairs: Pair[] = [];
      const add = <T,>(label: string, live: LiveQuery<T, boolean>, now: () => Promise<unknown>) => (pairs.push({ label, live: live as LiveQuery<unknown, boolean>, now }), live);
      await using a = add("full", await sql.watch(live(full), {
        key: (r) => r.id,
        onAdded: ({ row }) => events.push(["added", row]), onChanged: ({ row, previous }) => events.push(["changed", previous, row]), onRemoved: ({ row }) => events.push(["removed", row]),
      }), () => full);
      const each: [string, () => Promise<LiveQuery<unknown, boolean>>, () => Promise<unknown>][] = [];
      for (const client of [sql, other]) {
        const on = client === sql ? "" : " on another client";
        each.push(
          [`full${on}`, () => client.watch(live(full)), () => full],
          [`nested${on}`, () => client.watch(live(nested)), () => nested],
          [`joined${on}`, () => client.watch(live(joined)), () => joined],
          [`outer${on}`, () => client.watch(live(outer)), () => outer],
          [`right${on}`, () => client.watch(live(right)), () => right],
          [`distinct${on}`, () => client.watch(live(distinct)), () => distinct],
          [`distinct on${on}`, () => client.watch(live(distinctOn)), () => distinctOn],
          [`union${on}`, () => client.watch(live(both)), () => both],
          [`with${on}`, () => client.watch(live(withCte)), () => withCte],
          [`dynamic${on}`, () => client.watch(live(filtered)), () => filtered],
          [`encoded parameters${on}`, () => client.watch(live(encoded)), () => encoded],
          [`placeholder${on}`, () => client.watch(live(placeheld, { placeholders: { name: "ADA" } })), () => placeheld.prepare("p1").execute({ name: "ADA" })],
          [`subquery${on}`, () => client.watch(live(page, { placeholders: { id: 1 } })), () => page.prepare("p2").execute({ id: 1 })],
          [`count${on}`, () => client.watch(live(counted)), () => counted],
          [`findMany${on}`, () => client.watch(live(many)), () => many],
          [`findFirst${on}`, () => client.watch(live(first)), () => first],
        );
      }
      const lives: LiveQuery<unknown, boolean>[] = [];
      for (const [label, watch, now] of each) lives.push(add(label, await watch(), now));
      const byLabel = (label: string) => pairs.find((p) => p.label === label)!.live.data as any;
      assert.equal(byLabel("placeholder")[0].label, "ADA", "a custom column decodes, and its placeholder encodes");
      assert.equal(byLabel("nested")[0].relative, null, "a left-joined table with no row is null");
      assert.equal(byLabel("nested")[1].relative.name, "ADA", "a joined object reads its own columns");
      assert.equal(byLabel("encoded parameters").length, 1, "JSON and a timestamp string reach the server as Drizzle encoded them");
      assert.equal(byLabel("findFirst on another client")?.author?.name, "ada");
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
      assert.equal(byLabel("findFirst"), undefined, "findFirst finds nothing");
      for (const l of lives) await l.close();
    });
  }

  test("live refuses a Drizzle query it cannot map, with the reason", async () => {
    await using sql = postgres(db);
    await seed(sql);
    const orm = drizzle(sql, { schema });
    const any = live as (query: unknown, options?: unknown) => unknown;
    assert.throws(() => any(orm.select().from(users).orderBy(users.id).limit(1).as("x")), /A subquery \(\.as\(\)\) is part of another select/);
    assert.throws(() => any(orm.$count(users)), /db\.\$count\(\) is not a query kybersql\/drizzle maps/);
    assert.throws(() => any(orm.delete(users).returning()), /not an insert, update or delete/);
    assert.throws(() => any(orm.execute(d`select 1`)), /db\.execute\(\) runs SQL Drizzle does not map/);
    assert.throws(() => any(orm.select().from(users).orderBy(users.id).prepare("q")), /A prepared query has no select to read/);
    assert.throws(() => live(orm.select().from(users).where(eq(users.id, d.placeholder("id"))).orderBy(users.id)), /No value for placeholder "id"/);
    // The server's own refusal of what no commit can report, as for handwritten SQL.
    await assert.rejects(sql.watch(live(orm.select({ t: d<Date>`now()` }).from(users).orderBy(users.id))), /now|volatile|stable|time/i);
  });

  test("a Drizzle list with no ORDER BY is a multiset, as SQL written by hand is", async () => {
    await using sql = postgres(db);
    await seed(sql);
    const orm = drizzle(sql, { schema });
    const joined = orm.select({ id: posts.id, title: posts.title, author: users.name }).from(posts).leftJoin(users, eq(users.id, posts.authorId));
    const many = orm.query.users.findMany({ columns: { id: true, name: true } });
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
    await using a = await sql.watch(live(joined), follow("select"));
    shadows.set("select", [...a.initialData]);
    await using b = await sql.watch(live(many), { key: (row) => row.id, ...follow("findMany") });
    shadows.set("findMany", [...b.initialData]);
    const byId = (list: readonly unknown[]) => [...(list as Row[])].sort((x, y) => x.id - y.id);
    const lists = [
      { label: "select", live: a as LiveQuery<unknown, true>, now: () => joined },
      { label: "findMany", live: b as LiveQuery<unknown, true>, now: () => many },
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

  test("a Drizzle list with an ORDER BY is in that order, each row as Drizzle maps it, held to the awaited query through every change", async () => {
    await using sql = postgres(db);
    await seed(sql);
    const orm = drizzle(sql, { schema });
    // name is a custom type that reads upper case: the rows are mapped as Drizzle maps them.
    const named = orm.select({ id: items.id, name: items.name, note: items.note }).from(items).orderBy(desc(items.name), desc(items.id));
    const many = orm.query.users.findMany({ columns: { id: true, name: true }, orderBy: (u, { asc }) => [asc(u.id)] });
    await using a = await sql.watch(live(named));
    await using b = await sql.watch(live(many));
    const first: { id: number; name: string; note: string | null } | undefined = a.data[0];
    assert.equal(first?.name, "DAN");
    const lists = [
      { label: "select", live: a as LiveQuery<unknown[], true>, now: () => named },
      { label: "findMany", live: b as LiveQuery<unknown[], true>, now: () => many },
    ];
    const check = async () => {
      for (const l of lists) {
        await l.live.sync();
        assert.deepEqual(l.live.data, await l.now(), l.label);
      }
    };
    await check();
    await writes(sql, rounds, check);
  });

  test("Drizzle live queries share a subscription where Drizzle maps their rows alike, and only there", async () => {
    await using sql = postgres(db);
    await seed(sql);
    const orm = drizzle(sql, { schema });
    await subscriptions(0);
    const select = (author: number) => orm.select({ id: posts.id, title: posts.title }).from(posts).where(eq(posts.authorId, author)).orderBy(posts.id);
    const lives: LiveQuery<unknown, boolean>[] = [];
    const watch = async (q: Promise<unknown>) => (lives.push((await q) as LiveQuery<unknown, boolean>), lives.at(-1)!);
    // Built twice, one select of a table's columns: one subscription.
    await watch(sql.watch(live(select(1))));
    await watch(sql.watch(live(select(1))));
    await subscriptions(1);
    await watch(sql.watch(live(select(2))));
    await subscriptions(2);
    // The same statement mapped to other keys: one subscription each.
    const left = orm.select({ left: users.id }).from(users).orderBy(users.id);
    const right = orm.select({ right: users.id }).from(users).orderBy(users.id);
    assert.deepEqual(left.toSQL(), right.toSQL());
    const l = await watch(sql.watch(live(left)));
    const r = await watch(sql.watch(live(right)));
    await subscriptions(4);
    assert.deepEqual(l.data, await left);
    assert.deepEqual(r.data, await right);
    // A sql field, and a relational query, are new objects each time they are built: each shares only with itself.
    const computed = () => orm.select({ n: d<number>`${posts.id} + 1`.mapWith(Number) }).from(posts).orderBy(posts.id);
    await watch(sql.watch(live(computed())));
    await watch(sql.watch(live(computed())));
    const kept = live(computed());
    await watch(sql.watch(kept));
    await watch(sql.watch(kept));
    await subscriptions(7);
    const many = () => orm.query.users.findMany({ orderBy: [asc(users.id)] });
    await watch(sql.watch(live(many())));
    await watch(sql.watch(live(many())));
    await subscriptions(9);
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
    await sql`create role kyber_drizzle_reader`;
    try {
      await sql`alter table orm_posts enable row level security`;
      await sql`create policy own on orm_posts using (author_id = current_setting('app.who')::int)`;
      await sql`grant select on orm_posts, orm_users to kyber_drizzle_reader`;
      const reader = sql.as({ role: "kyber_drizzle_reader", settings: { "app.who": "1" } });
      const other = sql.as({ role: "kyber_drizzle_reader", settings: { "app.who": "2" } });
      const orm = drizzle(reader);
      const mine = orm.select({ id: posts.id, title: posts.title }).from(posts).orderBy(posts.id);
      await using a = await reader.watch(live(mine));
      await using b = await other.watch(live(mine));
      assert.deepEqual(a.data.map((x) => x.id), [1, 2]);
      assert.deepEqual(b.data.map((x) => x.id), [3]);
      await sql`update orm_posts set author_id = 1 where id = 3`;
      await Promise.all([a.sync(), b.sync()]);
      assert.deepEqual(a.data, await mine);
      assert.deepEqual(b.data, []);
    } finally {
      await sql`drop policy own on orm_posts`;
      await sql`alter table orm_posts disable row level security`;
      await sql`drop owned by kyber_drizzle_reader`;
      await sql`drop role kyber_drizzle_reader`;
    }
  });

  test("a Drizzle ORDER BY and LIMIT, the limit a parameter, stay on the delta path, and so does a select with no ORDER BY", async () => {
    await using sql = postgres(db);
    await seed(sql);
    await sql`insert into orm_posts select g, g % 7, 't' || g, '2025-01-01' from generate_series(100, 2100) g`;
    await sql`analyze orm_posts`;
    const orm = drizzle(sql);
    const limited = orm.select({ id: posts.id, title: posts.title }).from(posts).where(eq(posts.authorId, 3)).orderBy(posts.id).limit(4);
    const unordered = orm.select({ id: posts.id, title: posts.title }).from(posts).where(eq(posts.authorId, 3));
    assert.match(limited.toSQL().sql, /limit \$2/);
    const byId = (rows: readonly { id: number }[]) => [...rows].sort((x, y) => x.id - y.id);
    for (const [label, watch, now] of [
      ["ORDER BY and LIMIT", () => sql.watch(live(limited)), () => limited],
      ["no ORDER BY", () => sql.watch(live(unordered)), async () => byId(await unordered)],
    ] as const) {
      const ordered = label !== "no ORDER BY";
      // The worker drops a statement no subscription holds on its next pass: this one is counted alone.
      for (let t = 0; t < 500 && (await server()).queries > 0; t++) await sleep(10);
      await using watched = await watch();
      const before = await server();
      // Each change is built from probes on the delta path, and each state held to a fresh run of the select.
      for (let i = 0; i < 70; i++) {
        await sql`update orm_posts set title = ${`changed ${i}`} where id = ${101 + 7 * (i % 4)}`;
        if (i % 10 === 0) await sql`insert into orm_posts values (${3000 + i}, 3, 'late', '2025-01-01')`;
        await watched.sync();
        assert.deepEqual(ordered ? watched.data : byId(watched.data), await now(), label);
      }
      const state = await server();
      assert.equal(state.delta_queries, 1, `${label}: on the path`);
      assert.ok(state.deltas > before.deltas, `${label}: its changes built from probes`);
      assert.equal(state.delta_mismatches, before.delta_mismatches, `${label}: no check found a built result wrong`);
      await sql`delete from orm_posts where id >= 3000`;
    }
  });

  // The types a Drizzle live query has, checked by the type checker, never run.
  async function types(sql: ReturnType<typeof postgres>) {
    type Equal<A, B> = (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2 ? true : false;
    const orm = drizzle(sql, { schema });
    const select = orm.select({ id: posts.id, at: posts.at, by: { name: users.name } }).from(posts).leftJoin(users, eq(users.id, posts.authorId)).orderBy(posts.id);
    const a = await sql.watch(live(select), { key: (row) => row.id });
    const ok1: Equal<typeof a, LiveQuery<{ id: number; at: Date; by: { name: string } | null }[], true>> = true;
    const b = await sql.watch(live(orm.select({ big: items.big }).from(items).orderBy(items.id)));
    const ok2: Equal<typeof b.data, { big: bigint | null }[]> = true;
    const c = await sql.watch(live(orm.query.users.findFirst({ with: { posts: true } })));
    const ok3: Equal<typeof c.data, { id: number; name: string; payload: string | null; posts: { id: number; authorId: number; title: string; at: Date }[] } | undefined> = true;
    const e = await sql.watch(live(orm.select({ n: count() }).from(posts)));
    const ok4: Equal<typeof e, LiveQuery<{ n: number }[], true>> = true;
    const g = await sql.watch(live(orm.query.users.findMany({ orderBy: [asc(users.id)] })));
    const ok5: Equal<typeof g, LiveQuery<{ id: number; name: string; payload: string | null }[], true>> = true;
    void [ok1, ok2, ok3, ok4, ok5];
    // @ts-expect-error The key is a function of Drizzle's row.
    await sql.watch(live(select), { key: (row) => row.title });
    // @ts-expect-error A findFirst is one value, with no key.
    await sql.watch(live(orm.query.users.findFirst()), { key: () => 1 });
    // @ts-expect-error Drizzle's mutations are not selects.
    live(orm.delete(posts).returning());
    // @ts-expect-error Nor its raw SQL.
    live(orm.execute(d`select 1`));
    // @ts-expect-error An unselected field.
    a.data[0]!.title;
    // @ts-expect-error A left join's object may be null.
    a.data[0]!.by.name;
  }
  void types;
});
