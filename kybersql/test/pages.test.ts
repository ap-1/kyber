import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";
import postgres, { watchPages, type PageRequest, type StandardQueryV1 } from "../src/index.ts";
import { liveSkip } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
type Row = { id: number };

describe("live keyset windows", { skip: await liveSkip(url) }, () => {
  const sql = postgres(url!);
  before(async () => {
    await sql`drop table if exists page_items`;
    await sql`create table page_items(id int primary key)`;
    await sql`insert into page_items select generate_series(1,10001)`;
  });
  after(() => sql.end());
  const open = ({ after, limit, watch }: PageRequest<Row>) =>
    sql<Row[]>`select id from page_items where id > ${after?.id ?? 0} order by id limit ${limit}`.watch(watch);

  test("delivery does not depend on forwarding the cancellation signal", async () => {
    let changedTo!: (rows: readonly Row[]) => void;
    const changed = new Promise<readonly Row[]>((resolve) => (changedTo = resolve));
    await using pages = await watchPages<Row>(2, () =>
      sql<Row[]>`select id from page_items where id > 10001 order by id limit 2`.watch(),
      { onValue: changedTo });
    assert.equal(await pages.nextPage(), false);
    await sql`insert into page_items values (10002), (10003)`;
    try {
      assert.deepEqual(await changed, [{ id: 10002 }, { id: 10003 }]);
      assert.deepEqual(pages.data, [{ id: 10002 }, { id: 10003 }]);
    } finally {
      await sql`delete from page_items where id > 10001`;
    }
  });

  test("10,001 rows through a 1,000-row window", async () => {
    await using pages = await watchPages<Row>(1000, open);
    for (let i = 0; i < 10; i++) {
      assert.deepEqual(pages.data.map(r => r.id), Array.from({ length: 1000 }, (_, j) => 1000*i+j+1));
      const next = pages.nextPage();
      assert.equal(next, pages.nextPage());
      await assert.rejects(pages.loadMore(), /in progress/);
      assert.equal(await next, true);
    }
    assert.deepEqual(pages.data, [{ id: 10001 }]);
    assert.equal(await pages.nextPage(), false);
  });

  test("the original boundary survives a delete and refill; growth replaces, not appends", async () => {
    await using pages = await watchPages<Row>(2, open);
    const deleted = await sql<{ xid: string }[]>`delete from page_items where id=2 returning pg_current_xact_id()::text xid`;
    await pages.awaitTxId(deleted[0]!.xid);
    assert.deepEqual(pages.data, [{id:1},{id:3}]);
    await pages.nextPage();
    assert.deepEqual(pages.data, [{id:3},{id:4}]);
    await pages.loadMore();
    assert.deepEqual(pages.data, [{id:3},{id:4},{id:5},{id:6}]);
    await sql`insert into page_items values(2)`;
  });

  test("a failed page keeps the previous window and its concurrent changes", async () => {
    let refuse = true;
    await using pages = await watchPages<Row>(2, async req => {
      if (req.after && refuse) {
        refuse = false;
        await sql`insert into page_items values(-1)`;
        throw Error("page refused");
      }
      return sql<Row[]>`select id from page_items where id > ${req.after?.id ?? -2} order by id limit ${req.limit}`.watch(req.watch);
    });
    await assert.rejects(pages.nextPage(), /page refused/);
    await pages.sync();
    assert.deepEqual(pages.data, [{id:-1},{id:1}]);
    await pages.nextPage();
    assert.deepEqual(pages.data, [{id:3},{id:4}]);
  });

  test("a Standard Query supplies both the cursor and the ordering", async () => {
    type Input = { cursor: number; n: number };
    const query = { "~standard": { version: 1, vendor: "test", query: {
      dialect: "postgres", ordered: true, text: "select id from page_items where id < $1 order by id desc limit $2",
      encode: (x: Input) => [String(x.cursor), String(x.n)],
      decode: (rows: readonly (readonly string[])[]) => rows.map(([id]) => ({ id: Number(id) })),
    } } } as unknown as StandardQueryV1<Input, Row[], "postgres"> & { "~standard": { query: { ordered: true } } };
    const abort = new AbortController();
    await using pages = await watchPages<Row>(2, ({after,limit,watch}) =>
      sql.watch(query, {cursor: after?.id ?? 10002, n: limit}, watch), { signal: abort.signal });
    await pages.nextPage();
    assert.deepEqual(pages.data, [{id:9999},{id:9998}]);
    const next = pages.nextPage();
    abort.abort();
    await assert.rejects(next, /closed/);
    assert.equal(pages.status, "closed");
  });
});
