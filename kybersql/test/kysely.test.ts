// Kysely selects, watched through kybersql/kysely: a live query's data is what Kysely returns for the
// same select executed, after every change, the client's transforms and the database's plugins
// applied; and what live refuses, shares and types. A database of its own, kyber_test_kysely.
import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";
import {
  CamelCasePlugin, DeduplicateJoinsPlugin, HandleEmptyInListsPlugin, Kysely, ParseJSONResultsPlugin, PostgresAdapter,
  replaceWithNoncontingentExpression, sql as k, SqliteAdapter, WithSchemaPlugin,
} from "kysely";
import { jsonArrayFrom, jsonObjectFrom } from "kysely/helpers/postgres";
import { PostgresJSDialect } from "kysely-postgres-js";
import postgres, { exact, type LiveQuery } from "../src/index.ts";
import { Postgres } from "./reference/index.ts";
import { dropWithWorker, liveSkip, sleep } from "./helpers.ts";
import { live, liveQueries } from "../src/kysely.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await liveSkip(url);
const db = url ? Object.assign(new URL(url), { pathname: "/kyber_test_kysely" }).href : "";
const rounds = Number(process.env.KYBER_ORACLE ?? 5);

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

describe("Kysely live queries", { skip }, () => {
  const admin = new Postgres(url!, { max: 1 });
  let owner: Postgres;
  const server = async () => JSON.parse((await owner.query<{ s: string }>("select kyber.server() as s"))[0]!.s) as { subscriptions: number; queries: number; deltas: number; delta_queries: number; delta_mismatches: number };
  const subscriptions = async (n: number) => {
    for (let t = 0; t < 500 && (await server()).subscriptions !== n; t++) await sleep(10);
    assert.equal((await server()).subscriptions, n);
  };

  before(async () => {
    await dropWithWorker(admin, "kyber_test_kysely");
    await admin.query("create database kyber_test_kysely");
    owner = new Postgres(db, { max: 2 });
    await owner.query("create extension kyber");
    for (const statement of [
      `create table orm_items (id int primary key, parent int, name text not null, note text)`,
      `create table orm_users (id int primary key, name text not null, payload text)`,
      `create table orm_posts (id int primary key, author_id int not null, title text not null, at timestamp not null)`,
      `create index on orm_posts (author_id)`,
    ]) await owner.query(statement);
  });
  after(async () => {
    try {
      await owner.end();
      await dropWithWorker(admin, "kyber_test_kysely");
    } finally {
      await admin.end();
    }
  });

  const seed = async (sql: ReturnType<typeof postgres>) => {
    await sql.unsafe(`
      truncate orm_items, orm_users, orm_posts;
      insert into orm_items values (1,null,'ada',null),(2,1,'bob',null),(3,1,'cat','x'),(4,null,'dan',null);
      insert into orm_users values (1,'ada','{"plan":"pro","seats":[1,2]}'),(2,'bob',null),(3,'cat','[1,"two"]');
      insert into orm_posts values (1,1,'tea','2025-01-01 10:00'),(2,1,'cake','2025-01-02 10:00'),(3,2,'jam','2025-01-03 10:00'),(4,9,'orphan','2025-01-04 10:00');
    `);
  };

  type Pair = { label: string; live: LiveQuery<unknown, boolean>; now: () => Promise<unknown> };
  const compare = async (pairs: Pair[]) => {
    await Promise.all(pairs.map((p) => p.live.sync()));
    for (const p of pairs) assert.deepEqual(p.live.data, await p.now(), p.label);
  };
  const writes = async (sql: ReturnType<typeof postgres>, rounds: number, check: () => Promise<void>) => {
    let seed = Number(process.env.KYBER_ORACLE_SEED ?? 42);
    const next = (n: number) => ((seed = (seed * 1664525 + 1013904223) >>> 0), seed % n);
    for (let i = 0; i < rounds; i++) {
      const id = next(12);
      switch (next(6)) {
        case 0:
          await sql`insert into orm_items values (${id},${next(3) || null},${["ada", "bob", "eve"][next(3)]!},${next(2) ? String(i) : null}) on conflict(id) do update set name = excluded.name, note = excluded.note, parent = excluded.parent`;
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
    test(`selects match the executed select, the client's transforms applied (${types ? "exact" : "default"} values)`, async () => {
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
      await using a = add("all", await sql.watch(live(all), { key: (r) => r.id }), () => all.execute());
      add("params", await sql.watch(live(params)), () => params.execute());
      add("joined", await sql.watch(live(joined)), () => joined.execute());
      add("jsonArrayFrom", await sql.watch(live(nested)), () => nested.execute());
      add("jsonObjectFrom", await sql.watch(live(authored)), () => authored.execute());
      add("with", await sql.watch(live(cte)), () => cte.execute());
      add("union", await sql.watch(live(both)), () => both.execute());
      add("subquery", await sql.watch(live(page)), () => page.execute());
      add("column transform", await camel.watch(live(transformed)), () => transformed.execute());
      assert.ok(Object.keys(pairs.at(-1)!.live.data as object[]).length && "id" in (a.data[0] as object));
      await compare(pairs);
      await writes(sql, rounds, () => compare(pairs));
      for (const p of pairs) await p.live.close();
    });
  }

  test("result plugins map the first result, every row now and both sides of every event, and a plugin that is not row by row is refused", async () => {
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
    await using a = await sql.watch(live(users), {
      key: (row) => row.id,
      onAdded: ({ row }) => events.push(row), onChanged: ({ previous, row }) => events.push(previous, row), onRemoved: ({ row }) => events.push(row),
    });
    await using b = await sql.watch(live(local));
    await using c = await sql.watch(live(json));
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
    assert.deepEqual(events, [first[0]!, changed[0]!, first[1]!, (await users.execute()).at(-1)]);
    assert.deepEqual(a.initialData, first, "the first result is frozen as it was");
    // A plugin that maps the whole result, or one Kysely 0.29's ParseJSONResultsPlugin calls with each value's path.
    const reverse = users.withPlugin({ transformQuery: ({ node }) => node, transformResult: async ({ result }) => ({ ...result, rows: [...result.rows].reverse() }) });
    assert.throws(() => live(reverse), /cannot apply Object\.transformResult: it maps the rows a commit changes/);
    const paths = liveQueries(new Kysely<Tables>({ dialect, plugins: [new ParseJSONResultsPlugin({ shouldParse: () => true } as never)] })).selectFrom("orm_users").selectAll().orderBy("id");
    // Kysely 0.29 gave the plugin a shouldParse option.
    if ("options" in new ParseJSONResultsPlugin()) assert.throws(() => live(paths), /with its own shouldParse/);
    const sqlite = liveQueries(new Kysely<Tables>({
      dialect: { createAdapter: () => new SqliteAdapter(), createDriver: () => dialect.createDriver(), createIntrospector: (db) => dialect.createIntrospector(db), createQueryCompiler: () => dialect.createQueryCompiler() },
    }));
    assert.throws(() => live(sqlite.selectFrom("orm_users").selectAll().orderBy("id")), /another database's/);
    assert.ok(new PostgresAdapter());
  });

  test("live refuses a Kysely query it cannot map, with the reason", async () => {
    await using sql = postgres(db);
    await seed(sql);
    const ky = new Kysely<Tables>({ dialect: new PostgresJSDialect({ postgres: sql }) });
    const tracked = liveQueries(ky);
    const any = live as (query: unknown, options?: unknown) => unknown;
    assert.throws(() => live(ky.selectFrom("orm_users").selectAll().orderBy("id")), /liveQueries\(db\), from kybersql\/kysely/);
    assert.throws(() => any(tracked.deleteFrom("orm_users")), /not an insert, update or delete/);
  });

  test("a Kysely list with no ORDER BY is a multiset, and one with an ORDER BY is in that order", async () => {
    await using sql = postgres(db);
    await seed(sql);
    const ky = liveQueries(new Kysely<Tables>({ dialect: new PostgresJSDialect({ postgres: sql }) }));
    const unordered = ky.selectFrom("orm_posts").select(["id", "author_id", "title"]);
    const ordered = ky.selectFrom("orm_posts").select(["id", "author_id", "title"]).orderBy("id");
    type Row = { id: number };
    const shadow: Row[] = [];
    await using a = await sql.watch(live(unordered), {
      onAdded: ({ row, newIndex }) => void shadow.splice(newIndex, 0, row),
      onRemoved: ({ oldIndex }) => void shadow.splice(oldIndex, 1),
      onChanged: ({ row, oldIndex, newIndex }) => {
        shadow.splice(oldIndex, 1);
        shadow.splice(newIndex, 0, row);
      },
    });
    shadow.push(...a.initialData);
    await using b = await sql.watch(live(ordered));
    const byId = (list: readonly Row[]) => [...list].sort((x, y) => x.id - y.id);
    const check = async () => {
      await Promise.all([a.sync(), b.sync()]);
      assert.deepEqual(byId(a.data), byId(await unordered.execute()), "the rows the select returns, in some order");
      assert.deepEqual(shadow, a.data, "its events lead to its data");
      assert.deepEqual(b.data, await ordered.execute(), "the ordered list");
    };
    await check();
    await writes(sql, rounds, check);
  });

  test("Kysely live queries share a subscription where their plugins map rows alike, and only there", async () => {
    await using sql = postgres(db);
    await seed(sql);
    const camel = liveQueries(new Kysely<CamelTables>({ dialect: new PostgresJSDialect({ postgres: sql }), plugins: [new CamelCasePlugin()] }));
    const plain = liveQueries(new Kysely<Tables>({ dialect: new PostgresJSDialect({ postgres: sql }) }));
    await subscriptions(0);
    const lives: LiveQuery<unknown, boolean>[] = [];
    const watch = async (q: Promise<unknown>) => (lives.push((await q) as LiveQuery<unknown, boolean>), lives.at(-1)!);
    await watch(sql.watch(live(camel.selectFrom("ormPosts").selectAll().orderBy("id"))));
    await watch(sql.watch(live(camel.selectFrom("ormPosts").selectAll().orderBy("id"))));
    await subscriptions(1);
    await watch(sql.watch(live(plain.selectFrom("orm_posts").select(["id", "title"]).orderBy("id"))));
    await watch(sql.watch(live(plain.selectFrom("orm_posts").select(["id", "title"]).orderBy("id"))));
    await subscriptions(2);
    for (const x of lives) await x.close();
    await subscriptions(0);
  });

  test("the watching client's identity runs the select, under row-level security, and an ORDER BY with a LIMIT stays on the delta path", async () => {
    await using sql = postgres(db);
    await seed(sql);
    await sql`create role kyber_kysely_reader`;
    try {
      await sql`alter table orm_posts enable row level security`;
      await sql`create policy own on orm_posts using (author_id = current_setting('app.who')::int)`;
      await sql`grant select on orm_posts to kyber_kysely_reader`;
      const reader = sql.as({ role: "kyber_kysely_reader", settings: { "app.who": "1" } });
      const ky = liveQueries(new Kysely<Tables>({ dialect: new PostgresJSDialect({ postgres: reader }) }));
      const mine = ky.selectFrom("orm_posts").select(["id", "title"]).orderBy("id");
      await using a = await reader.watch(live(mine));
      assert.deepEqual(a.data, await mine.execute());
      await sql`update orm_posts set author_id = 1 where id = 3`;
      await a.sync();
      assert.deepEqual(a.data, await mine.execute());
    } finally {
      await sql`drop policy own on orm_posts`;
      await sql`alter table orm_posts disable row level security`;
      await sql`drop owned by kyber_kysely_reader`;
      await sql`drop role kyber_kysely_reader`;
    }
    await sql`insert into orm_posts select g, g % 7, 't' || g, '2025-01-01' from generate_series(100, 2100) g`;
    await sql`analyze orm_posts`;
    const ky = liveQueries(new Kysely<Tables>({ dialect: new PostgresJSDialect({ postgres: sql }) }));
    const limited = ky.selectFrom("orm_posts").select(["id", "title"]).where("author_id", "=", 3).orderBy("id").limit(4);
    assert.match(limited.compile().sql, /limit \$2/);
    for (let t = 0; t < 500 && (await server()).queries > 0; t++) await sleep(10);
    await using watched = await sql.watch(live(limited));
    const before = await server();
    for (let i = 0; i < 70; i++) {
      await sql`update orm_posts set title = ${`changed ${i}`} where id = ${101 + 7 * (i % 4)}`;
      if (i % 10 === 0) await sql`insert into orm_posts values (${3000 + i}, 3, 'late', '2025-01-01')`;
      await watched.sync();
      assert.deepEqual(watched.data, await limited.execute());
    }
    const state = await server();
    assert.equal(state.delta_queries, 1, "on the path");
    assert.ok(state.deltas > before.deltas, "its changes built from probes");
    assert.equal(state.delta_mismatches, before.delta_mismatches, "no check found a built result wrong");
  });

  // The types a Kysely live query has, checked by the type checker, never run.
  async function types(sql: ReturnType<typeof postgres>) {
    type Equal<A, B> = (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2 ? true : false;
    const ky = liveQueries(new Kysely<Tables>({ dialect: new PostgresJSDialect({ postgres: sql }) }));
    const f = await sql.watch(live(ky.selectFrom("orm_items as i").leftJoin("orm_items as p", "p.id", "i.parent").select(["i.id", "p.name as relative"]).orderBy("i.id")), { key: (row) => row.id });
    const ok1: Equal<typeof f, LiveQuery<{ id: number; relative: string | null }[], true>> = true;
    void [ok1];
    // @ts-expect-error The key is a function of Kysely's row.
    await sql.watch(live(ky.selectFrom("orm_users").select("id")), { key: (row) => row.name });
    // @ts-expect-error Kysely's mutations are not selects.
    live(ky.deleteFrom("orm_users"));
  }
  void types;
});
