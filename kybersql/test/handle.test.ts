// What a live query's handle promises, whatever the query's decode does and whatever becomes of its connection. A database of its own, whose worker these tests restart.
import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";
import { Postgres, type StandardQueryV1 } from "../src/index.ts";
import { dropWithWorker, liveSkip, Reader } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await liveSkip(url);
const dbUrl = (name: string) => Object.assign(new URL(url!), { pathname: `/${name}` }).href;

describe("a live query's handle", { skip }, () => {
  const admin = new Postgres(url!, { max: 1 });
  let db: Postgres;
  before(async () => {
    await dropWithWorker(admin, "kyber_test_handle");
    await admin.query("create database kyber_test_handle");
    await admin.query("alter database kyber_test_handle set kyber.max_result_rows = 0");
    await admin.query("alter database kyber_test_handle set kyber.max_result_bytes = 0");
    await admin.query("alter database kyber_test_handle set kyber.rerun_timeout = 0");
    db = new Postgres(dbUrl("kyber_test_handle"), { max: 6 });
    await db.query("create extension kyber");
  });
  after(async () => {
    await db.end();
    await dropWithWorker(admin, "kyber_test_handle");
    await admin.end();
  });

  test("a resync of more rows and events than a call takes as arguments", { timeout: 120_000 }, async () => {
    await db.query("create table big (id int primary key, v int not null)");
    await db.query("insert into big select g, 0 from generate_series(1, 200000) g");
    const live = await db.watch<{ id: number; v: number }>("select id, v from big order by id", [], { key: (r) => r.id });
    const events = live[Symbol.asyncIterator]();
    // The worker restarts, and every row changes while none runs: the result made again is the whole, and every row is an event.
    await db.query("select pg_terminate_backend((kyber.server()::json->>'worker')::int)");
    await db.query("update big set v = 1");
    await live.sync({ timeout: 100_000 });
    assert.equal(live.status, "live");
    assert.equal(live.data.length, 200000);
    assert.deepEqual(live.data[199999], { id: 200000, v: 1 });
    const first = (await events.next()).value;
    assert.equal(first.kind, "changed");
    await live.close();
    await db.query("drop table big");
  });

  describe("a Standard Query's decode may return what it was given, or anything frozen", () => {
    const standard = (text: string, decode: (rows: readonly (readonly (string | null)[])[]) => unknown) =>
      ({ "~standard": { version: 1, vendor: "test", query: { dialect: "postgres", text, encode: () => [], decode, ordered: true } } }) as unknown as StandardQueryV1<{}, (string | null)[][], "postgres"> & { readonly "~standard": { readonly query: { readonly ordered: true } } };
    before(async () => {
      await db.query("create table raw (id int primary key, v text not null)");
    });

    for (const [name, decode] of [
      ["its rows as they are", (rows) => rows],
      ["a new list of the same rows", (rows) => rows.map((r) => r)],
      ["a frozen list", (rows) => Object.freeze(rows.map((r) => [...r]))],
    ] as [string, (rows: readonly (readonly (string | null)[])[]) => unknown][])
      test(name, async () => {
        await db.query("truncate raw");
        await db.query("insert into raw values (1, 'a'), (2, 'b')");
        const live = await db.watch(standard("select id::text, v from raw order by id", decode));
        const first = [["1", "a"], ["2", "b"]];
        assert.deepEqual(live.data, first);
        assert.ok(Object.isFrozen(live.initialData));
        // An edit, a row added and one removed, and each reaches data, and never the first result.
        await db.query("update raw set v = 'x' where id = 2");
        await live.sync();
        assert.deepEqual(live.data, [["1", "a"], ["2", "x"]]);
        await db.query("insert into raw values (3, 'c')");
        await db.query("delete from raw where id = 1");
        await live.sync();
        assert.deepEqual(live.data, [["2", "x"], ["3", "c"]]);
        assert.equal(live.status, "live");
        assert.deepEqual(live.initialData, first);
        assert.equal(live.repairs, 0);
        await live.close();
      });
  });
});
