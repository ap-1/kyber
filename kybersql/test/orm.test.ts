import assert from "node:assert/strict";
import { test } from "node:test";
import { eq, sql as d } from "drizzle-orm";
import { drizzle } from "drizzle-orm/postgres-js";
import {
  alias, bigint, boolean, char, cidr, customType, date, doublePrecision, inet, integer, interval, json, jsonb,
  line, macaddr, macaddr8, numeric, pgTable, point, real, smallint, text, time, timestamp, uuid, varchar,
} from "drizzle-orm/pg-core";
import { CamelCasePlugin, Kysely, sql as k } from "kysely";
import { liveQueries } from "../src/kysely.ts";
import { PostgresJSDialect } from "kysely-postgres-js";
import postgres, { exact, type LiveQuery } from "../src/index.ts";
import { drizzleParsers } from "../src/drizzle-client.ts";
import { liveSkip } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await liveSkip(url);
test("Drizzle's browser defaults keep dates and read timestamps in UTC", () => {
  assert.equal(drizzleParsers[1082]("2024-02-29"), "2024-02-29");
  assert.equal(drizzleParsers[1114]("0099-01-01 00:00:00.123456").toISOString(), "0099-01-01T00:00:00.123Z");
  assert.equal(drizzleParsers[1114]("2024-02-29T12:00:00").toISOString(), "2024-02-29T12:00:00.000Z");
  for (const bad of ["2025-02-29 00:00:00", "2024-01-01 24:00:00", "infinity"]) assert.throws(() => drizzleParsers[1114](bad));
});
const label = customType<{ data: string; driverData: string }>({
  dataType: () => "text",
  toDriver: (s) => s.toLowerCase(),
  fromDriver: (s) => s.toUpperCase(),
});
const items = pgTable("orm_items", {
  id: integer().primaryKey(), parent: integer(), name: label().notNull(), note: text(),
  i: smallint(), big: bigint({ mode: "bigint" }), small: bigint({ mode: "number" }),
  n: numeric(), float: real(), dbl: doublePrecision(), ok: boolean(), uuid: uuid(),
  obj: jsonb(), arr: integer().array(), js: json(), bytes: customType<{ data: Uint8Array }>({ dataType: () => "bytea" })(),
  day: date(), dt: date({ mode: "date" }), ts: timestamp(), tz: timestamp({ withTimezone: true }),
  str: timestamp({ mode: "string" }), tm: time(), tmtz: time({ withTimezone: true }), iv: interval(),
  addr: inet(), net: cidr(), mac: macaddr(), mac8: macaddr8(), pt: point(), ln: line(),
  ch: char({ length: 3 }), vc: varchar(), ns: numeric({ mode: "number" }), nb: numeric({ mode: "bigint" }),
});
const parent = alias(items, "p");
const setup = `
  create table orm_items (
    id int primary key, parent int, name text not null, note text, i smallint, big bigint, small bigint, n numeric,
    float real, dbl double precision, ok bool, uuid uuid, obj jsonb, arr int[], js json, bytes bytea,
    day date, dt date, ts timestamp, tz timestamptz, str timestamp, tm time, tmtz timetz, iv interval,
    addr inet, net cidr, mac macaddr, mac8 macaddr8, pt point, ln line, ch char(3), vc varchar, ns numeric, nb numeric
  );
  insert into orm_items values (1,null,'ada',null,3,9007199254740993,8,12345678901234567890.123,1.5,-0.25,true,
    '123e4567-e89b-12d3-a456-426614174000','{"a":[1,null]}','{1,NULL,3}','{"a":1}','\\x00ff',
    '2025-01-01','2025-01-02','2025-01-01 01:02:03.123456','2025-01-01 01:02:03+02','2025-01-02',
    '01:02','01:02+02','1 day','192.0.2.1','192.0.2.0/24','08:00:2b:01:02:03','08:00:2b:ff:fe:01:02:03',
    '(1,2)','{1,2,3}','a','b',12.5,9007199254740993);
  insert into orm_items(id,parent,name) values (2,1,'bob'),(3,1,'cat');
`;

for (const types of [undefined, exact]) {
  test(`live ORM selects match execute (${types ? "exact" : "default"})`, { skip }, async () => {
    await using sql = postgres(url!, types ? { types } : {});
    await using other = postgres(url!, types ? { types } : {});
    await sql.unsafe(setup);
    try {
      const db = drizzle(sql);
      const ky = liveQueries(new Kysely<{ orm_items: { id: number; name: string; parent: number | null; note: string | null } }>({
        dialect: new PostgresJSDialect({ postgres: other }),
      }));
      const full = db.select().from(items).orderBy(items.id);
      const join = db.select({
        key: items.id, display: items.name, relative: { id: parent.id, name: parent.name },
        doubled: d<number>`${items.id} * 2`.mapWith(Number).as("twice"),
      }).from(items).leftJoin(parent, eq(items.parent, parent.id)).orderBy(items.id).limit(2);
      const prepared = db.select({ key: items.id, label: items.name }).from(items)
        .where(eq(items.name, d.param(d.placeholder("name"), items.name))).orderBy(items.id).prepare("orm");
      const plain = ky.selectFrom("orm_items").selectAll().orderBy("id");
      const params = ky.selectFrom("orm_items").select([
        k<string>`${"quotes ' and $1"}::text`.as("title"),
        k<unknown>`${new Date("2026-09-11T12:34:56.789Z")}::timestamptz`.as("at"),
        k<unknown>`${9007199254740993n}::bigint`.as("big"),
        k<unknown>`${Buffer.from([0, 255])}::bytea`.as("bytes"),
        k<unknown>`${k.val([1, 2])}::int[]`.as("ids"),
        k<unknown>`${{ nested: [1, null] }}::jsonb`.as("metadata"),
      ]).orderBy("id").limit(1);
      await using bound = await other.watch(params, { ordered: true });
      assert.deepEqual(bound.data, await params.execute());
      const partial = ky.selectFrom("orm_items as i").leftJoin("orm_items as p", "p.id", "i.parent")
        .select(["i.id as key", "p.name as relative", k<number>`i.id + ${1}`.as("next")])
        .where("i.id", ">=", 1).orderBy("i.id").limit(2);
      const placeholders = { name: "ADA" };
      const source = db.select({ id: items.id, name: items.name }).from(items).where(eq(items.name, "ADA")).as("visible");
      const subset = db.select({ display: source.name }).from(source).where(eq(source.id, d.placeholder("id"))).orderBy(source.id);
      const rel = ky.selectFrom("orm_items").select(["id", "name"]).where("name", "=", "ada").as("visible");
      const limited = ky.selectFrom(rel).selectAll().where("id", "=", 1).orderBy("id");
      await using sub = await sql.watch(subset, { ordered: true, placeholders: { id: 1 } });
      await using lim = await other.watch(limited, { ordered: true });
      await using a = await sql.watch(full, { ordered: true, key: (r) => r.id });
      await using b = await sql.watch(join, { ordered: true, key: (r) => r.key });
      await using c = await sql.watch(prepared, { ordered: true, placeholders });
      await using x = await other.watch(plain, { ordered: true });
      await using y = await other.watch(partial, { ordered: true, key: (r) => r.key });
      if (false) {
        const j: LiveQuery<Awaited<typeof join>> = b;
        const p: LiveQuery<Awaited<ReturnType<typeof prepared.execute>>> = c;
        const q: LiveQuery<Awaited<ReturnType<typeof partial.execute>>> = y;
        // @ts-expect-error No declaration that the order is total.
        await sql.watch(full);
        // @ts-expect-error A watched list must declare ordered: true.
        await sql.watch(plain, { ordered: false });
        // @ts-expect-error Unselected field.
        b.data[0]!.note;
        // @ts-expect-error Prepared selections preserve their aliases.
        c.data[0]!.name;
        // @ts-expect-error Left join is nullable.
        y.data[0]!.relative.toLowerCase();
        // @ts-expect-error Kysely mutations aren't selects.
        await sql.watch(ky.deleteFrom("orm_items"), { ordered: true });
        // @ts-expect-error Drizzle mutations aren't selects.
        await sql.watch(db.delete(items).returning(), { ordered: true });
      }
      await assert.rejects(sql.watch(full, {} as never), /total order/);
      await assert.rejects(other.watch(plain, {} as never), /total order/);
      await assert.rejects(sql.watch(prepared, { ordered: true }), /placeholder/);
      await assert.rejects(other.watch(full, { ordered: true }), /same kybersql/);
      await assert.rejects(sql.watch(db.delete(items).returning().prepare("del"), { ordered: true }), /select/);
      assert.equal(b.data[0]!.relative, null);
      assert.equal(c.data[0]!.label, "ADA");
      const check = async () => {
        await Promise.all([a, b, c, x, y, sub, lim].map((live) => live.sync()));
        assert.deepEqual(sub.data, await subset.execute({ id: 1 }));
        assert.deepEqual(lim.data, await limited.execute());
        assert.deepEqual(a.data, await full);
        assert.deepEqual(b.data, await join);
        assert.deepEqual(c.data, await prepared.execute(placeholders));
        assert.deepEqual(x.data, await plain.execute());
        assert.deepEqual(y.data, await partial.execute());
      };
      await check();
      await sql`delete from orm_items where id = 1`;
      await check();
      let seed = Number(process.env.KYBER_ORACLE_SEED ?? 42);
      for (let i = 0; i < Number(process.env.KYBER_ORACLE ?? 3); i++) {
        seed = (seed * 1664525 + 1013904223) >>> 0;
        const id = seed % 11;
        await sql`insert into orm_items(id,parent,name,note) values (${id},1,${i % 2 ? "ada" : "bob"},${i % 3 ? String(i) : null})
          on conflict(id) do update set name = excluded.name, note = excluded.note`;
        await check();
      }
    } finally {
      await sql`drop table orm_items`;
    }
  });
}

test("the watching identity applies RLS, and identical SQL does not share different Drizzle mappings", { skip }, async () => {
  await using sql = postgres(url!);
  await sql.unsafe(setup);
  await sql`create role kyber_orm_reader`;
  try {
    await sql`alter table orm_items enable row level security`;
    await sql`create policy own on orm_items using (name = current_setting('app.who'))`;
    await sql`grant select on orm_items to kyber_orm_reader`;
    const reader = sql.as({ role: "kyber_orm_reader", settings: { "app.who": "ada" } });
    const db = drizzle(reader);
    const left = db.select({ left: items.id }).from(items).orderBy(items.id);
    const right = db.select({ right: items.id }).from(items).orderBy(items.id);
    assert.deepEqual(left.toSQL(), right.toSQL());
    await using a = await reader.watch(left, { ordered: true });
    await using b = await reader.watch(right, { ordered: true });
    assert.deepEqual(a.data, [{ left: 1 }]);
    assert.deepEqual(b.data, [{ right: 1 }]);
    await sql`update orm_items set name = case when id = 2 then 'ada' else 'bob' end`;
    await Promise.all([a.sync(), b.sync()]);
    assert.deepEqual(a.data, await left);
    assert.deepEqual(b.data, [{ right: 2 }]);
  } finally {
    await sql`drop table orm_items`;
    await sql`drop role kyber_orm_reader`;
  }
});

test("Kysely result plugins map the initial snapshot, current rows and both sides of every edit", { skip }, async () => {
  await using sql = postgres(url!);
  await sql`create table orm_names (user_id int primary key, user_data jsonb not null)`;
  try {
    await sql`insert into orm_names values (1, '{"display_name":"Ada"}')`;
    type User = { userId: number; userData: { displayName: string } };
    const db = new Kysely<{ ormNames: User }>({
      dialect: new PostgresJSDialect({ postgres: sql }),
      plugins: [new CamelCasePlugin()],
    });
    const base = liveQueries(db);
    const select = base.selectFrom("ormNames").selectAll().orderBy("userId");
    const local = base.withoutPlugins().selectFrom("ormNames").selectAll().orderBy("userId").withPlugin(new CamelCasePlugin());
    const events: User[] = [];
    await using a = await sql.watch(select, {
      ordered: true,
      key: (row) => row.userId,
      onAdded: ({ row }) => events.push(row),
      onChanged: ({ previous, row }) => events.push(previous, row),
      onRemoved: ({ row }) => events.push(row),
    });
    await using b = await sql.watch(local, { ordered: true });
    const first = await select.execute();
    assert.deepEqual(a.initialData, first);
    assert.deepEqual(b.initialData, first);
    const check = async () => {
      await Promise.all([a.sync(), b.sync()]);
      assert.deepEqual(a.data, await select.execute());
      assert.deepEqual(b.data, await local.execute());
    };
    await sql`update orm_names set user_data = '{"display_name":"Grace"}'`;
    await check();
    const changed = await select.execute();
    await sql`delete from orm_names`;
    await check();
    await sql`insert into orm_names values (2, '{"display_name":"Lin"}')`;
    await check();
    assert.deepEqual(events, [...first, ...changed, ...changed, ...await select.execute()]);
    assert.deepEqual(a.initialData, first);
    await assert.rejects(sql.watch(db.selectFrom("ormNames").selectAll().orderBy("userId"), { ordered: true }), /hides its result plugins/);
    const reverse = select.withPlugin({
      transformQuery: ({ node }) => node,
      transformResult: async ({ result }) => ({ ...result, rows: [...result.rows].reverse() }),
    });
    await assert.rejects(sql.watch(reverse, { ordered: true }), /row-by-row/);
  } finally {
    await sql`drop table orm_names`;
  }
});
