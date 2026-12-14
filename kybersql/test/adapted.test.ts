// Adapted queries, the one way another library's query reaches watch: its SQL and the
// mapping of its rows, read as SQL written by hand is, with no library involved. A database of its own,
// kyber_test_adapted.
import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";
import type { AdaptedQuery } from "../src/adapted.ts";
import postgres, { type LiveQuery } from "../src/index.ts";
import { Postgres } from "./reference/index.ts";
import { dropWithWorker, liveSkip, sleep } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await liveSkip(url);
const db = url ? Object.assign(new URL(url), { pathname: "/kyber_test_adapted" }).href : "";

/** An adapted query, as an adapter would make one. */
const adapted = <R,>(props: Omit<AdaptedQuery.Props<R>, "version">): AdaptedQuery<R> => ({ "~kybersql": { version: 1, ...props } });

describe("adapted queries", { skip }, () => {
  const admin = new Postgres(url!, { max: 1 });
  let owner: Postgres;
  const subscriptions = async (n: number) => {
    const count = async () => (JSON.parse((await owner.query<{ s: string }>("select kyber.server() as s"))[0]!.s) as { subscriptions: number }).subscriptions;
    for (let t = 0; t < 500 && (await count()) !== n; t++) await sleep(10);
    assert.equal(await count(), n);
  };

  before(async () => {
    await dropWithWorker(admin, "kyber_test_adapted");
    await admin.query("create database kyber_test_adapted");
    owner = new Postgres(db, { max: 2 });
    await owner.query("create extension kyber");
    await owner.query("create table a_items (id int primary key, name text not null, at timestamptz not null, doc jsonb not null)");
    await owner.query("create table a_tags (id int primary key, item int not null, name text not null)");
  });
  after(async () => {
    try {
      await owner.end();
      await dropWithWorker(admin, "kyber_test_adapted");
    } finally {
      await admin.end();
    }
  });

  const seed = async (sql: ReturnType<typeof postgres>) => {
    await sql.unsafe(`
      truncate a_items, a_tags;
      insert into a_items values (1, 'ada', '2025-01-01 01:02:03.123456+00', '{"n":1}'), (2, 'bob', '2025-01-02 00:00:00+00', '{"n":2}');
      insert into a_tags values (1, 1, 'x'), (2, 1, 'y'), (3, 2, 'z');
    `);
  };

  test("rows by position reach the mapping, two columns of one name apart; a list's events carry mapped rows; a value's mapping reads every row", async () => {
    await using sql = postgres(db);
    await seed(sql);
    type Pair = { item: { id: number; name: string }; tag: { id: number; name: string } | null };
    const pairs = adapted<Pair[]>({
      text: "select i.id, i.name, t.id, t.name from a_items i left join a_tags t on t.item = i.id where i.id <= $1 order by i.id, t.id",
      params: [9],
      rows: "array",
      row: ([id, name, tag, tagName]: [number, string, number | null, string | null]) => ({ item: { id, name }, tag: tag === null ? null : { id: tag, name: tagName! } }),
    });
    const count = adapted<number>({ text: "select id from a_items", params: [], result: (rows: { id: number }[]) => rows.length });
    const events: unknown[] = [];
    await using list = await sql.watch(pairs, { onAdded: ({ row }) => events.push(["added", row]), onRemoved: ({ row }) => events.push(["removed", row]) });
    await using value = await sql.watch(count);
    const ok1: LiveQuery<Pair[], true> = list;
    const ok2: LiveQuery<number, false> = value;
    void [ok1, ok2];
    assert.deepEqual(list.data, [
      { item: { id: 1, name: "ada" }, tag: { id: 1, name: "x" } },
      { item: { id: 1, name: "ada" }, tag: { id: 2, name: "y" } },
      { item: { id: 2, name: "bob" }, tag: { id: 3, name: "z" } },
    ]);
    assert.equal(value.data, 2);
    await sql`insert into a_items values (3, 'cat', now(), '{}')`;
    await Promise.all([list.sync(), value.sync()]);
    assert.deepEqual(list.data.at(-1), { item: { id: 3, name: "cat" }, tag: null });
    assert.equal(value.data, 3);
    assert.deepEqual(events, [["added", { item: { id: 3, name: "cat" }, tag: null }]]);
    await sql`delete from a_tags where id = 2`;
    await list.sync();
    assert.deepEqual(events.at(-1), ["removed", { item: { id: 1, name: "ada" }, tag: { id: 2, name: "y" } }]);
  });

  test("raw.read hands a type's text to the mapping, and raw.bind sends a parameter as given, whatever the client's parsers and serializers", async () => {
    await using sql = postgres(db);
    await seed(sql);
    const text = "select id, at, doc from a_items where doc = $1 and at = $2 order by id";
    // The client's json serializer would encode this text again, and its timestamp serializer would round it to milliseconds through a Date.
    const params = ['{"n":1}', "2025-01-01 01:02:03.123456+00"];
    assert.deepEqual([...(await sql.unsafe(text, params))], [], "the client's serializers miss the row");
    const raw = adapted<{ id: number; at: string; doc: { n: number } }[]>({ text, params, raw: { read: [1184], bind: [3802, 1184] } });
    await using live = await sql.watch(raw);
    const at = (await sql<{ at: string }[]>`select at::text as at from a_items where id = 1`)[0]!.at;
    assert.match(at, /\.123456/);
    assert.deepEqual(live.data, [{ id: 1, at, doc: { n: 1 } }]);
    // Without raw, the client's own reading: a Date.
    await using parsed = await sql.watch(adapted<{ at: Date }[]>({ text: "select at from a_items where id = $1", params: [1] }));
    assert.ok(parsed.data[0]!.at instanceof Date);
  });

  test("a share object shares a subscription between queries of one text and parameters, and none shares without it", async () => {
    await using sql = postgres(db);
    await seed(sql);
    await subscriptions(0);
    const share = {};
    const q = (s?: object) => adapted<{ id: number }[]>({ text: "select id from a_items where id < $1", params: [10], ...(s ? { share: s } : {}) });
    const a = await sql.watch(q(share));
    const b = await sql.watch(q(share));
    await subscriptions(1);
    const c = await sql.watch(q());
    const d = await sql.watch(q());
    await subscriptions(3);
    for (const x of [a, b, c, d]) await x.close();
    await subscriptions(0);
  });

  test("what an adapted query cannot be is refused with the reason", async () => {
    await using sql = postgres(db);
    await seed(sql);
    await assert.rejects(sql.watch({ "~kybersql": { version: 2 } } as never), /version 2, from another copy of kybersql: this one reads version 1/);
    await assert.rejects(sql.watch({ "~kybersql": { version: 1, text: "select 1" } } as never), /names its statement as text and its parameters as an array/);
  });

  test("the watching client's identity runs an adapted query", async () => {
    await using sql = postgres(db);
    await seed(sql);
    const q = adapted<{ who: string }>({ text: "select current_setting('app.who') as who from a_items limit 1", params: [], result: (rows: { who: string }[]) => rows[0]! });
    await using live = await sql.as({ settings: { "app.who": "ada" } }).watch(q);
    assert.deepEqual(live.data, { who: "ada" });
  });
});
