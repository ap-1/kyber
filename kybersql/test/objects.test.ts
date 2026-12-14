// What a live query promises about its values' objects, on both of the driver's paths: SQL written by
// hand, which takes each delivery as the worker's edits and decodes only the rows they place, and a
// Standard Query, whose decode maps a whole result that is compared with the last. A database of its
// own, whose worker the test restarts.
import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";
import postgres, { type LiveQuery, type StandardQueryV1 } from "../src/index.ts";
import { dropWithWorker, liveSkip, sleep } from "./helpers.ts";
import { Postgres } from "./reference/index.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await liveSkip(url);
const dbUrl = (name: string) => Object.assign(new URL(url!), { pathname: `/${name}` }).href;

type Item = { id: number; label: string };
type Raw = readonly (readonly (string | null)[])[];
const item = ([id, label]: readonly (string | null)[]): Item => ({ id: Number(id), label: label! });
/** A Standard Query, as a query library would make one, of one parameter. */
const standard = <Q>(text: string, cardinality: "many" | "maybeOne" | "one", decode: (rows: Raw) => unknown, extra: object = {}) =>
  ({ "~standard": { version: 1, vendor: "test", query: { dialect: "postgres", text, encode: (input: unknown) => [String(Object.values(input as object)[0])], decode, cardinality, ...extra } } }) as unknown as Q;

const text = "select id, label from items where room = $1 order by pos, id";
type ListQuery = StandardQueryV1<{ room: number }, Item[], "postgres"> & { readonly "~standard": { readonly query: { readonly cardinality: "many"; readonly ordered: true } } };
const listQuery = standard<ListQuery>(text, "many", (rows) => rows.map(item), { key: ["id"], ordered: true });
const oneQuery = standard<StandardQueryV1<{ id: number }, Item | null, "postgres">>("select id, label from items where id = $1", "maybeOne", (rows) => (rows[0] ? item(rows[0]) : null));
const countQuery = standard<StandardQueryV1<{ room: number }, number, "postgres">>("select count(*) from items where room = $1", "one", (rows) => Number(rows[0]![0]));

describe("the objects a live query's values are", { skip }, () => {
  const admin = new Postgres(url!, { max: 1 });
  let sql: ReturnType<typeof postgres>;

  before(async () => {
    await dropWithWorker(admin, "kyber_test_objects");
    await admin.query("create database kyber_test_objects");
    sql = postgres(dbUrl("kyber_test_objects"), { max: 4 });
    await sql`create extension kyber`;
    await sql`create table items (id int primary key, room int not null, label text not null, pos int not null)`;
    await sql`insert into items values (1, 1, 'a', 1), (2, 1, 'b', 2), (3, 1, 'c', 3), (4, 1, 'd', 4), (5, 2, 'e', 5)`;
  });
  after(async () => {
    await sql.end();
    await dropWithWorker(admin, "kyber_test_objects");
    await admin.end();
  });

  test("a list is one array edited in place, a row is a new object only where a commit changed its values or the result was read again, and initialData never changes", async () => {
    const values = new Map<string, Item[][]>([["by hand", []], ["Standard Query", []]]);
    const lists: [string, LiveQuery<Item[]>][] = [
      ["by hand", (await sql.watch(text, [1], { onValue: (v: Item[]) => values.get("by hand")!.push(v) })) as unknown as LiveQuery<Item[]>],
      ["Standard Query", (await sql.watch(listQuery, { room: 1 }, { onValue: (v: Item[]) => values.get("Standard Query")!.push(v) })) as unknown as LiveQuery<Item[]>],
    ];
    const one = (await sql.watch(oneQuery, { id: 3 })) as unknown as LiveQuery<Item | null>;
    const count = (await sql.watch(countQuery, { room: 1 })) as unknown as LiveQuery<number>;
    const all = [...lists.map(([, l]) => l), one, count] as LiveQuery<unknown>[];
    const arrays = new Map(lists.map(([name, l]) => [name, l.data]));
    const initial = new Map(lists.map(([name, l]) => [name, l.initialData]));
    const first = lists[0]![1].initialData.map((r) => ({ ...r }));
    for (const [name, l] of lists) {
      assert.ok(Object.isFrozen(l.initialData) && l.initialData.every((r) => Object.isFrozen(r)), `${name}: initialData is frozen, rows and all`);
      assert.notEqual(l.data, l.initialData, `${name}: data is not initialData`);
    }
    const commit = async (statement: string) => {
      await sql.unsafe(statement);
      await Promise.all(all.map((l) => l.sync({ timeout: 30_000 })));
      // onValue runs after the delivery that sync() waits for.
      await sleep(50);
    };
    /** Checks each list against the rows it held before the commit: the same array, and the same object for every row but those `changed` names by id. */
    const check = (before: Map<string, Item[]>, changed: number[], ids: number[], what: string) => {
      for (const [name, l] of lists) {
        assert.equal(l.data, arrays.get(name), `${name}, ${what}: data is the same array`);
        assert.deepEqual(l.data.map((r) => r.id), ids, `${name}, ${what}: the rows`);
        const held = new Map(before.get(name)!.map((r) => [r.id, r]));
        for (const row of l.data) {
          if (changed.includes(row.id) || !held.has(row.id)) assert.notEqual(row, held.get(row.id), `${name}, ${what}: row ${row.id} is a new object`);
          else assert.equal(row, held.get(row.id), `${name}, ${what}: row ${row.id} keeps its object`);
        }
      }
    };
    const snapshot = () => new Map(lists.map(([name, l]) => [name, [...l.data]]));

    // A row's label changes in place.
    let before = snapshot();
    let oneBefore = one.data;
    await commit("update items set label = 'c2' where id = 3");
    check(before, [3], [1, 2, 3, 4], "a label changed");
    assert.notEqual(one.data, oneBefore, "a one-row result a commit changed is a new object");
    assert.deepEqual(one.data, { id: 3, label: "c2" });
    assert.equal(count.data, 4);

    // A row moves and its columns stay as they were: it keeps its object, and so does every row it moved past.
    before = snapshot();
    oneBefore = one.data;
    await commit("update items set pos = 10 where id = 2");
    check(before, [], [1, 3, 4, 2], "a row moved");
    assert.equal(one.data, oneBefore, "a one-row result no commit changed keeps its object");

    // A row is added, another removed, and the count changes.
    before = snapshot();
    await commit("insert into items values (6, 1, 'f', 6)");
    check(before, [6], [1, 3, 4, 6, 2], "a row added");
    assert.equal(count.data, 5, "a count is replaced by the new count");
    before = snapshot();
    await commit("delete from items where id = 3");
    check(before, [], [1, 4, 6, 2], "a row removed");
    assert.equal(one.data, null, "a one-row result whose row went is null");
    assert.equal(count.data, 4);
    await commit("insert into items values (3, 1, 'c3', 3)");
    assert.deepEqual(one.data, { id: 3, label: "c3" }, "a one-row result is an object again");
    assert.equal(count.data, 5);

    // onValue gets a fresh array on every delivery, never data itself.
    for (const [name, l] of lists) {
      const got = values.get(name)!;
      assert.equal(got.length, 5, `${name}: onValue once a delivery`);
      assert.equal(new Set(got).size, got.length, `${name}: each onValue array is its own`);
      assert.ok(got.every((v) => v !== l.data), `${name}: onValue never gets data`);
      assert.deepEqual(got.at(-1), l.data, `${name}: onValue's last array is the result`);
    }

    // initialData is the first result, as it was.
    for (const [name, l] of lists) {
      assert.equal(l.initialData, initial.get(name), `${name}: initialData is one object`);
      assert.deepEqual(l.initialData, first, `${name}: initialData is the first result`);
    }

    // A result read again, here after the worker restarts, keeps its array, and every row is a new object.
    before = snapshot();
    oneBefore = one.data;
    const batches = lists.map(([, l]) => l.batches()[Symbol.asyncIterator]().next());
    const [{ server }] = (await sql`select kyber.server() as server`) as unknown as [{ server: string }];
    await sql`select pg_terminate_backend(${JSON.parse(server).worker})`;
    await Promise.all(all.map((l) => l.sync({ timeout: 30_000 })));
    for (const b of await Promise.all(batches)) assert.equal(b.value!.resynced, true, "delivered as a resync");
    check(before, [1, 2, 3, 4, 6], [1, 3, 4, 6, 2], "a resync");
    assert.notEqual(one.data, oneBefore, "a resync gives a one-row result a new object");
    assert.deepEqual(one.data, oneBefore);
    assert.equal(count.data, 5);

    await Promise.all(all.map((l) => l.close()));
  });
});
