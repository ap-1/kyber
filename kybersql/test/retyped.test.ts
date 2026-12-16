// Changes decoded after ALTER TABLE gave a column its own type again, and read by plans made before it: the worker lives through them, and every result is a run's. In a database of its own.
import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";
import { type LiveQuery } from "../src/index.ts";
import { Postgres } from "./reference/index.ts";
import { decodeLogically, dropWithWorker, liveSkip, sameAsRun, sleep } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await liveSkip(url);
const name = "kyber_test_retyped";

describe("changes read across a column's change to its own type", { skip }, () => {
  const db = url ? Object.assign(new URL(url), { pathname: `/${name}` }).href : "";
  const admin = new Postgres(url!, { max: 1 });
  const sql = new Postgres(db, { max: 4 });
  const worker = async () => (JSON.parse(((await sql.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s) as { worker: number }).worker;
  const drop = async () => {
    await admin.query(`select pg_terminate_backend(pid) from pg_stat_activity where datname = '${name}' and backend_type = 'kyber worker'`);
    for (let i = 0; i < 100 && (await admin.query(`select 1 from pg_replication_slots where database = '${name}' and active`)).length > 0; i++) await sleep(50);
    await dropWithWorker(admin, name);
  };
  before(async () => {
    await drop();
    await admin.query(`create database ${name} template template0`);
    await sql.query("create extension kyber");
    await decodeLogically(sql, admin, name);
  });
  after(async () => {
    try {
      await sql.end();
      await drop();
    } finally {
      await admin.end();
    }
  });

  test("a row whose long value came with its change is read by the plan made before the ALTER TABLE", async () => {
    await sql.query("create table retyped (id int primary key, a int, b int, d text, grp int)");
    await sql.query("alter table retyped alter d set storage external");
    await sql.query("insert into retyped select i, i % 4, i % 6, 'short', i % 3 from generate_series(1, 60) i");
    await sql.query("analyze retyped");
    const texts: [string, number[]][] = [
      ["select grp, sum(a)::int as a, count(*)::int as n from retyped group by grp order by grp", []],
      ["select id, a, b from retyped where grp = $1 order by id", [1]],
      ["select count(*)::int as n from retyped where grp = $1", [1]],
      ["select t.id, (select count(*)::int from retyped o where o.grp = t.grp and o.a > 1) as n from retyped t where t.id < $1 order by t.id", [9]],
    ];
    const lives: LiveQuery<Record<string, unknown>[]>[] = [];
    for (const [text, params] of texts) lives.push(await sql.watch(text, params));
    const compare = async (when: string) => {
      for (const [i, live] of lives.entries()) {
        await live.sync();
        await sameAsRun(live.data, sql, texts[i]![0], texts[i]![1], when);
      }
    };
    // Each query's first changes, so that it holds what the path keeps of its rows and knows what a probe costs.
    for (const id of [1, 4, 7, 11, 14, 17, 21, 24, 27]) {
      await sql.query(`update retyped set a = (a + 1) % 4, grp = (grp + 1) % 3 where id = ${id}`);
      await compare(`row ${id} changed`);
    }
    const first = await worker();
    const long = (n: number) => `(select string_agg(md5(k::text || '${n}'), '') from generate_series(1, 120) k)`;
    for (let round = 0; round < 6; round++) {
      const retype = "alter table retyped alter b type int using (b + 1) % 6";
      const write = `update retyped set d = ${long(round)}, a = (a + 1) % 4, grp = (grp + 1) % 3 where id in (1, 4, 7)`;
      // Alone, in one commit with a write, and in two the worker may decode together.
      if (round % 3 === 0) await sql.query(retype);
      else if (round % 3 === 1) await sql.query(`do $do$ begin ${retype}; ${write}; end $do$`);
      else await Promise.all([sql.query(retype).then(() => sql.query(write)), sql.query(`update retyped set d = ${long(round + 10)}, a = (a + 3) % 4 where id = 10`)]);
      await compare(`round ${round}`);
      // Then a commit of more rows than a query probes for without counting their keys first, and commits of one row: each is answered from its changes, by a plan made before the ALTER TABLE.
      await sql.query(`do $do$ begin update retyped set a = (a + 1) % 4 where grp = ${round % 3}; update retyped set d = ${long(round + 40)} where id = 3; end $do$`);
      await compare(`round ${round}, then a group's rows`);
      for (const id of [2, 5]) {
        await sql.query(`update retyped set d = ${long(round + 20 + id)}, a = (a + 1) % 4, grp = (grp + 1) % 3 where id = ${id}`);
        await compare(`round ${round}, then row ${id}`);
      }
    }
    assert.equal(await worker(), first, "the worker lived through it");
    await Promise.all(lives.map((live) => live.close()));
  });
});
