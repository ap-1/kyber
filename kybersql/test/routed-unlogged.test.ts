// A live query on an unlogged table, through a host that routes live queries to a standby (a Kyberbase box): a standby has
// none of an unlogged table's rows, since the table writes no WAL, so the client runs that one on main, with
// kyber.live = main. KYBER_TEST_ROUTED is the URL of a database on such a host, which the test may write to.
import assert from "node:assert/strict";
import { after, before, test } from "node:test";
import postgres from "../src/index.ts";

const url = process.env.KYBER_TEST_ROUTED;
const skip = url ? false : "KYBER_TEST_ROUTED is not set";
const table = `routed_unlogged_${process.pid}`;

before(async () => {
  if (skip) return;
  const sql = postgres(url!, { onnotice: () => {} });
  await sql.unsafe(`create unlogged table ${table} (id int primary key, v text); select kyber.track('${table}')`);
  await sql.end();
});

after(async () => {
  if (skip) return;
  const sql = postgres(url!, { onnotice: () => {} });
  await sql.unsafe(`drop table if exists ${table}`);
  await sql.end();
});

test("a live query on a tracked unlogged table runs on main, and follows each write", { skip }, async () => {
  const sql = postgres(url!, { onnotice: () => {} });
  try {
    const query = () => sql.unsafe<{ id: number; v: string }[]>(`select id, v from ${table} order by id`);
    const live = await query().watch({ key: (r) => r.id });
    assert.equal(live.data.length, 0);
    await sql`insert into ${sql(table)} values (1, 'a')`;
    await live.sync();
    assert.deepEqual(live.data.map((r) => r.v), ["a"]);

    // The same statement again goes to main at once, beside the first.
    const again = await query().watch({ key: (r) => r.id });
    assert.deepEqual(again.data.map((r) => r.v), ["a"]);
    await sql`update ${sql(table)} set v = 'b' where id = 1`;
    await live.sync();
    await again.sync();
    assert.deepEqual([live.data[0]!.v, again.data[0]!.v], ["b", "b"]);
    await live.close();
    await again.close();
  } finally {
    await sql.end();
  }
});

test("a live query on an ordinary table still works beside one on main", { skip }, async () => {
  const sql = postgres(url!, { onnotice: () => {} });
  const logged = `${table}_logged`;
  try {
    await sql.unsafe(`create table ${logged} (id int primary key)`);
    const unlogged = await sql.unsafe<{ id: number }[]>(`select id from ${table} order by id`).watch({ key: (r) => r.id });
    const ordinary = await sql.unsafe<{ id: number }[]>(`select id from ${logged} order by id`).watch({ key: (r) => r.id });
    await sql.unsafe(`insert into ${logged} values (7); insert into ${table} values (8, 'c')`);
    await ordinary.sync();
    await unlogged.sync();
    assert.deepEqual(ordinary.data.map((r) => r.id), [7]);
    assert.ok(unlogged.data.some((r) => r.id === 8));
    await ordinary.close();
    await unlogged.close();
  } finally {
    await sql.unsafe(`drop table if exists ${logged}`);
    await sql.end();
  }
});
