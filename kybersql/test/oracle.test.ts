// The live oracle, heavier: many statement shapes, live at once, under concurrent transactions
// with savepoints and rollbacks. After every round of writes, each live result must come to equal
// a fresh run of its statement, and every batch's events must rebuild its value from the one
// before. Runs with KYBER_ORACLE set (rounds), in every place the database lets live queries rerun.
import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";
import { Postgres } from "../src/index.ts";
import { apply, liveModes, Reader, replacer, sleep } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const rounds = Number(process.env.KYBER_ORACLE ?? 0);
const { modes, skip: noLive } = rounds ? await liveModes(url) : { modes: [], skip: "KYBER_ORACLE is not set" };
const skip = !url ? "KYBER_TEST_PG names no test database" : noLive;

if (skip) describe("the live oracle", { skip }, () => {});

for (const mode of modes) {
  describe(`the live oracle, ${mode}`, () => {
    // Nested loops, so that inner scans probe an index once per outer row.
    const sql = new Postgres(url!, { max: 8, live: { mode }, connection: { enable_hashjoin: "off", enable_mergejoin: "off" } });
    const p = `oracle_${mode}`;
    before(async () => {
      await sql.unsafe(`drop table if exists ${p}_tasks, ${p}_members, ${p}_projects cascade`);
      await sql.unsafe(`create table ${p}_projects (id int primary key, name text not null, archived bool not null default false)`);
      await sql.unsafe(`create table ${p}_members (project int not null, member int not null, primary key (project, member))`);
      await sql.unsafe(`create table ${p}_tasks (id int primary key, project int not null, title text not null, done bool not null, due date)`);
      await sql.unsafe(`create index on ${p}_tasks (project, due)`);
      await sql.unsafe(`create index on ${p}_members (member)`);
      await sql.unsafe(`create or replace function ${p}_open(project int) returns bigint language plpgsql stable as $$
        begin return (select count(*) from ${p}_tasks t where t.project = $1 and not t.done); end $$`);
      await sql.unsafe(`insert into ${p}_projects select g, 'p' || g, false from generate_series(1, 8) g`);
      await sql.unsafe(`insert into ${p}_members select g % 8 + 1, g % 5 from generate_series(1, 20) g on conflict do nothing`);
      await sql.unsafe(`insert into ${p}_tasks select g, g % 8 + 1, 't' || g, g % 3 = 0, date '2026-01-01' + g from generate_series(1, 60) g`);
      await sql.unsafe(`analyze ${p}_projects, ${p}_members, ${p}_tasks`);
    });
    after(() => sql.end());

    test(`${rounds} rounds of concurrent writes`, async () => {
      const statements: { text: string; params?: unknown[]; key?: (r: Record<string, unknown>) => unknown }[] = [
        { text: `select id, title, done from ${p}_tasks where project = 3 order by id`, key: (r) => r.id },
        { text: `select id, due from ${p}_tasks where project = 2 and due between '2026-01-10' and '2026-02-10' order by due, id` },
        { text: `select t.id, t.title from ${p}_members m join ${p}_tasks t on t.project = m.project where m.member = 1 and not t.done order by t.id`, key: (r) => r.id },
        { text: `select p.id, p.name from ${p}_projects p where not p.archived and exists (select 1 from ${p}_members m where m.project = p.id and m.member = 2) order by p.id`, key: (r) => r.id },
        { text: `select project, count(*)::int4 as n, count(*) filter (where done)::int4 as finished from ${p}_tasks group by project order by project` },
        { text: `select id, title from ${p}_tasks where not done order by due desc, id limit 5`, key: (r) => r.id },
        { text: `select p.id, ${p}_open(p.id) as open from ${p}_projects p where p.id in (1, 4) order by p.id` },
        { text: `select count(*)::int4 as n from ${p}_tasks where project = 5 and due is null` },
      ];
      // The same statements with other parameters: inside the server these rerun as families, one executor state run again for each, so each node of each shape has to start over.
      const family = (text: string, ...each: unknown[][]) => each.map((params) => ({ text, params }));
      statements.push(
        ...family(`select id, title, done from ${p}_tasks where project = $1 order by id`, [1], [4], [6]),
        ...family(`select id, title from ${p}_tasks where not done and project = $1 order by due desc nulls last, id limit $2`, [2, 1], [3, 3], [5, 7]),
        ...family(`select t.id, t.title from ${p}_members m join ${p}_tasks t on t.project = m.project where m.member = $1 and not t.done order by t.id`, [0], [3], [4]),
        ...family(`select p.id, p.name from ${p}_projects p where not p.archived and exists (select 1 from ${p}_members m where m.project = p.id and m.member = $1) order by p.id`, [1], [3]),
        ...family(`select project, count(*)::int4 as n from ${p}_tasks where due >= $1::date group by project order by project`, ["2026-01-20"], ["2026-02-10"]),
        ...family(`select id, (select count(*)::int4 from ${p}_projects where archived) as archived from ${p}_tasks where project = $1 order by id`, [2], [7]),
        ...family(`select id, row_number() over (order by due, id)::int4 as r from ${p}_tasks where project = $1 order by id`, [3], [8]),
        ...family(`with x as materialized (select id, project from ${p}_tasks where project = $1) select x.id, m.member from x left join ${p}_members m on m.project = x.project order by 1, 2`, [1], [5]),
        ...family(`select t.id, g from ${p}_tasks t, generate_series(1, $1::int) g where t.project = 2 order by t.id, g`, [1], [2]),
        ...family(`select id from ${p}_tasks where project = $1 union select id from ${p}_tasks where project = $2 order by 1`, [1, 2], [3, 4]),
        ...family(`select p.id, (select count(*)::int4 from ${p}_tasks t where t.project = p.id and t.done = $1) as n from ${p}_projects p order by p.id`, [true], [false]),
        ...family(`with recursive r(n) as (select $1::int union all select n + 1 from r where n < $1::int + 2) select r.n, (select count(*)::int4 from ${p}_tasks t where t.project = r.n) as c from r order by r.n`, [1], [4]),
        ...family(`select distinct on (project) project, id from ${p}_tasks where id > $1 order by project, id`, [5], [40]),
        ...family(`select t.id, p.name from ${p}_tasks t join ${p}_projects p on p.id = t.project where t.id > $1 order by t.id`, [10], [50]),
        ...family(`select id from ${p}_tasks where project = any($1::int[]) order by id`, ["{1,2}"], ["{3,4,5}"]),
      );
      const lives = await Promise.all(statements.map((s) => sql.unsafe<Record<string, unknown>[]>(s.text, s.params as never).watch(s.key ? { key: s.key } : {})));
      const readers = lives.map((l) => new Reader(l));
      const states: Record<string, unknown>[][] = [];
      for (const r of readers) states.push((await r.next(10_000)).value);

      let seed = 12345;
      const rand = (n: number) => ((seed = (seed * 1103515245 + 12345) % 2 ** 31), seed % n);
      const write = (): string => {
        switch (rand(9)) {
          case 0:
            return `insert into ${p}_tasks values (${100 + rand(200)}, ${1 + rand(8)}, 'n${rand(50)}', ${rand(2) === 1}, ${rand(4) === 0 ? "null" : `date '2026-01-01' + ${rand(90)}`}) on conflict (id) do update set title = excluded.title, due = excluded.due`;
          case 1:
            return `update ${p}_tasks set project = ${1 + rand(8)} where id = ${1 + rand(80)}`;
          case 2:
            return `update ${p}_tasks set done = not done where id = ${1 + rand(80)}`;
          case 3:
            return `update ${p}_tasks set due = ${rand(3) === 0 ? "null" : `date '2026-01-01' + ${rand(90)}`} where id = ${1 + rand(80)}`;
          case 4:
            return `delete from ${p}_tasks where id = ${1 + rand(300)}`;
          case 5:
            return `insert into ${p}_members values (${1 + rand(8)}, ${rand(5)}) on conflict do nothing`;
          case 6:
            return `delete from ${p}_members where project = ${1 + rand(8)} and member = ${rand(5)}`;
          case 7:
            return `update ${p}_projects set archived = not archived where id = ${1 + rand(8)}`;
          default:
            return `update ${p}_tasks set title = title || '.' where project = ${1 + rand(8)} and id % 7 = ${rand(7)}`;
        }
      };
      // A transaction of a few writes, with a savepoint rolled back half the time, and the whole
      // transaction rolled back one time in five.
      const writer = async () => {
        for (let i = 0; i < 15; i++) {
          await sql
            .transaction(async (tx) => {
              await tx.unsafe(write());
              await tx.unsafe("savepoint s");
              await tx.unsafe(write());
              if (rand(2) === 0) await tx.unsafe("rollback to savepoint s");
              await tx.unsafe(write());
              if (rand(5) === 0) throw new Error("rolled back");
            })
            .catch((e: Error) => {
              if (e.message !== "rolled back" && !/deadlock|could not serialize/.test(e.message)) throw e;
            });
        }
      };

      // Every live result must come to equal a fresh run of its statement, each batch's events
      // rebuilding its value from the one before.
      const settle = async (when: string) => {
        for (let i = 0; i < statements.length; i++) {
          const fresh = await sql.unsafe<Record<string, unknown>[]>(statements[i]!.text, statements[i]!.params as never);
          const deadline = Date.now() + 3_000;
          for (;;) {
            for (const b of readers[i]!.drain()) {
              const rebuilt = apply(states[i]!, b.events as never);
              assert.equal(JSON.stringify(rebuilt, replacer), JSON.stringify(b.value, replacer), `${when}: a batch's events rebuild its value (${statements[i]!.text})`);
              states[i] = b.value;
            }
            if (readers[i]!.error) throw readers[i]!.error;
            if (JSON.stringify(states[i], replacer) === JSON.stringify(fresh, replacer)) break;
            if (Date.now() > deadline) assert.deepEqual(states[i], fresh, `${when}: ${statements[i]!.text}`);
            await sleep(20);
          }
        }
      };

      for (let round = 0; round < rounds; round++) {
        // Concurrent transactions, for the races; a change one of them misses can hide behind a
        // later commit that reruns the query anyway, so then single writes, each checked alone.
        await Promise.all([writer(), writer(), writer(), writer()]);
        await settle(`round ${round}`);
        for (let step = 0; step < 6; step++) {
          const w = write();
          await sql.unsafe(w);
          await settle(`round ${round}, after ${w}`);
        }
      }
      // A clean stream: no result was found to differ from the worker's.
      assert.deepEqual(lives.map((l) => l.repairs), lives.map(() => 0));
      if (mode === "server") {
        const [{ s }] = (await sql.unsafe<{ s: string }[]>("select kyber.server() as s")) as [{ s: string }];
        assert.ok(JSON.parse(s).families > 0, "the statements with other parameters ran as families");
      }
      await Promise.all(lives.map((l) => l.close()));
    });
  });
}
