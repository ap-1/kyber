// Live queries against a real server, where kyber is created in the test database.
import assert from "node:assert/strict";
import { getEventListeners } from "node:events";
import { after, before, describe, test } from "node:test";
import { LiveError, type LiveQuery, type StandardQueryV1 } from "../src/index.ts";
import { Postgres } from "./reference/index.ts";
import { apply, dropWithWorker, liveSkip, onRing, Reader, replacer, restartWorker, sameAsRun, sleep } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await liveSkip(url);

describe("live queries without kyber", { skip: url ? false : "KYBER_TEST_PG names no test database" }, () => {
  // A database of its own, without the extension.
  const bare = url ? Object.assign(new URL(url), { pathname: "/kyber_test_bare" }).href : "";
  const admin = new Postgres(url!, { max: 1 });
  before(async () => {
    await dropWithWorker(admin, "kyber_test_bare");
    await admin.query("create database kyber_test_bare template template0");
  });
  after(async () => {
    await dropWithWorker(admin, "kyber_test_bare");
    await admin.end();
  });

  test("refuse to start, saying what to install, while queries run", async () => {
    const sql = new Postgres(bare, { max: 2 });
    try {
      assert.deepEqual(await sql.query("select 1::int4 as one"), [{ one: 1 }]);
      await assert.rejects(sql.watch("select 1::int4 as one"), (e) => e instanceof LiveError && /CREATE EXTENSION kyber/.test(e.message));
    } finally {
      await sql.end();
    }
  });
});

describe("live queries", { skip }, () => {
  const sql = new Postgres(url!, { max: 6 });
  const t = "live";
  type Todo = { id: number; owner: number; title: string; done: boolean };

  before(async () => {
    await sql.query(`drop table if exists ${t}_todos, ${t}_other, ${t}_members cascade`);
    await sql.query(`create table ${t}_todos (id int primary key, owner int not null, title text not null, done bool not null default false)`);
    await sql.query(`create index on ${t}_todos (owner)`);
    await sql.query(`create table ${t}_other (id int primary key, v text)`);
    await sql.query(`create table ${t}_members (team int, member int, primary key (team, member))`);
    await sql.query(`insert into ${t}_todos select g, g % 3, 'todo ' || g, false from generate_series(1, 30) g`);
  });
  after(() => sql.end());

  test("a list: its first result, then added, changed and removed, keyed, to the handlers, the iterator and data", async () => {
    const handled: string[] = [];
    const values: number[] = [];
    const live = await sql.watch<Todo>(`select id, owner, title, done from ${t}_todos where owner = $1 order by id`, [1], {
      key: (r) => r.id,
      onAdded: (e) => handled.push(`added ${e.row.id} at ${e.newIndex}`),
      onChanged: (e) => handled.push(`changed ${e.row.id} from ${e.oldIndex} to ${e.newIndex}`),
      onRemoved: (e) => handled.push(`removed ${e.row.id} at ${e.oldIndex}`),
      onValue: (v) => values.push(v.length),
    });
    const events = live[Symbol.asyncIterator]();
    const reader = new Reader(live);
    const first = await reader.next();
    assert.deepEqual(first.events, []);
    assert.ok(Object.isFrozen(live.initialData) && Object.isFrozen(live.initialData[0]));
    assert.deepEqual(live.data, live.initialData);
    let rows = first.value;
    assert.deepEqual(
      rows.map((r) => r.id),
      [1, 4, 7, 10, 13, 16, 19, 22, 25, 28],
    );

    await sql.query(`insert into ${t}_todos values (100, 1, 'new', false)`);
    let b = await reader.next();
    assert.deepEqual(b.events.map((e) => e.kind), ["added"]);
    rows = apply(rows, b.events);
    assert.deepEqual(rows, b.value);

    await sql.query(`update ${t}_todos set done = true where id = 4`);
    b = await reader.next();
    assert.deepEqual(b.events, [{ kind: "changed", oldIndex: 1, newIndex: 1, row: { id: 4, owner: 1, title: "todo 4", done: true }, previous: { id: 4, owner: 1, title: "todo 4", done: false }, key: 4, txids: b.txids }]);

    await sql.query(`update ${t}_todos set owner = 2 where id = 7`); // leaves the result
    b = await reader.next();
    assert.deepEqual(b.events.map((e) => e.kind), ["removed"]);

    await sql.query(`delete from ${t}_todos where id = 100`);
    b = await reader.next();
    assert.deepEqual(b.events.map((e) => [e.kind, (e as { oldIndex: number }).oldIndex]), [["removed", 9]]);
    assert.deepEqual(handled, ["added 100 at 10", "changed 4 from 1 to 1", "removed 7 at 2", "removed 100 at 9"]);
    assert.deepEqual(values, [11, 11, 10, 9]);
    // data is the result now, changed in place; initialData is still the first.
    assert.deepEqual(live.data, b.value);
    assert.deepEqual(
      live.initialData.map((r) => r.id),
      [1, 4, 7, 10, 13, 16, 19, 22, 25, 28],
    );
    assert.deepEqual(
      [(await events.next()).value, (await events.next()).value].map((e) => [e.kind, e.key]),
      [["added", 100], ["changed", 4]],
    );
    await live.close();
    await reader.done;
    // What was delivered before close() is still read, then the iteration ends.
    const rest: string[] = [];
    for (let e = await events.next(); !e.done; e = await events.next()) rest.push(e.value.kind);
    assert.deepEqual(rest, ["removed", "removed"]);
  });

  test("a write that changes nothing in the result delivers nothing", async () => {
    const live = await sql.watch<Todo>(`select id, title from ${t}_todos where owner = 0 order by id`);
    const reader = new Reader(live);
    await reader.next();
    await sql.query(`insert into ${t}_other values (1, 'x')`); // another table
    await sql.query(`update ${t}_todos set done = true where id = 3`); // a column the query does not select
    await reader.none(400);
    await sql.query(`update ${t}_todos set title = 'renamed' where id = 3`);
    const b = await reader.next();
    // Unkeyed, a row whose content changed is removed and added.
    assert.deepEqual(b.events.map((e) => e.kind), ["removed", "added"]);
    await live.close();
  });

  test("a rolled-back write delivers nothing", async () => {
    const live = await sql.watch(`select count(*)::int4 as n from ${t}_todos`);
    const reader = new Reader(live);
    await reader.next();
    await sql
      .transaction(async (tx) => {
        await tx.query(`insert into ${t}_todos values (200, 1, 'x', false)`);
        throw new Error("rollback");
      })
      .catch(() => {});
    await reader.none(400);
    await live.close();
  });

  test("a value: a Standard Query whose output is one object", async () => {
    const countFor = {
      "~standard": {
        version: 1,
        vendor: "test",
        query: {
          dialect: "postgres",
          text: `select count(*)::text as n, coalesce(max(id), 0)::text as top from ${t}_todos where owner = $1`,
          encode: (i: unknown) => [String((i as { owner: number }).owner)],
          decode: (rows: readonly (readonly (string | null)[])[]) => ({ n: Number(rows[0]![0]), top: Number(rows[0]![1]) }),
        },
      },
    } as unknown as StandardQueryV1<{ owner: number }, { n: number; top: number }, "postgres">;
    const live = await sql.watch(countFor, { owner: 2 });
    const reader = new Reader(live);
    await reader.next(); // the first result
    const n0 = live.initialData.n;
    const [{ txid }] = (await sql.query<{ txid: string }>(`insert into ${t}_todos values (300, 2, 'v', false) returning pg_current_xact_id()::text as txid`)) as [{ txid: string }];
    const b = await reader.next();
    assert.deepEqual(b.events, [{ kind: "changed", value: { n: n0 + 1, top: 300 }, previous: live.initialData, txids: b.txids }]);
    assert.deepEqual(live.data, { n: n0 + 1, top: 300 });
    assert.ok(b.txids.includes(txid!), `the batch names the writer's transaction ${txid}: ${b.txids}`);
    await live.close();
  });

  test("a list whose Standard Query has a key: a row edited in place is changed, not removed and added", async () => {
    const listFor = {
      "~standard": {
        version: 1,
        vendor: "test",
        query: {
          dialect: "postgres",
          text: `select id::text, title from ${t}_todos where owner = $1 and id between 700 and 799 order by id`,
          encode: (i: unknown) => [String((i as { owner: number }).owner)],
          decode: (rows: readonly (readonly (string | null)[])[]) => rows.map(([id, title]) => ({ id: Number(id), title })),
          key: ["id"],
          ordered: true,
        },
      },
    } as unknown as StandardQueryV1<{ owner: number }, { id: number; title: string | null }[], "postgres"> & { "~standard": { query: { ordered: true } } };
    await sql.query(`insert into ${t}_todos values (700, 9, 'a', false), (701, 9, 'b', false)`);
    const live = await sql.watch(listFor, { owner: 9 });
    const reader = new Reader(live);
    await reader.next();
    await sql.query(`update ${t}_todos set title = 'a2' where id = 700`);
    const b = await reader.next();
    assert.deepEqual(
      b.events.map((e) => [e.kind, e.row.id, e.key]),
      [["changed", 700, { id: 700 }]],
    );
    await live.close();
    await sql.query(`delete from ${t}_todos where owner = 9`);
  });

  test("a Standard Query list in any order is watched as the same SQL by hand is: no ORDER BY a multiset, ties in the server's order, a total order exactly; a key that is not unique pairs rows by occurrence", async () => {
    // As Reylo writes one: its columns and output, its cardinality and key, and nothing about its order.
    type Row = { id: number; title: string; done: boolean };
    type Rows = StandardQueryV1<{ owner: number }, Row[], "postgres"> & { readonly "~standard": { readonly query: { readonly cardinality: "many" } } };
    const reylo = (order: string, key = ["id"]) =>
      ({
        "~standard": {
          version: 1,
          vendor: "reylo",
          query: {
            dialect: "postgres",
            text: `select id, title, done from ${t}_todos where owner = $1 ${order}`,
            encode: (input: { owner: number }) => [String(input.owner)],
            decode: (rows: readonly (readonly (string | null)[])[]) => rows.map(([id, title, done]) => ({ id: Number(id), title: title!, done: done === "t" })),
            columns: [
              { name: "id", decode: (v: string) => Number(v) },
              { name: "title", decode: (v: string) => v },
              { name: "done", decode: (v: string) => v === "t" },
            ],
            output: (rows: readonly Record<string, unknown>[]) => rows.map((r) => ({ id: r.id, title: r.title, done: r.done })),
            cardinality: "many",
            key,
          },
        },
      }) as unknown as Rows;
    await sql.query(`insert into ${t}_todos select g, 20, 'todo ' || g, g % 2 = 0 from generate_series(2000, 2011) g`);
    const byId = (rows: readonly Row[]) => [...rows].sort((a, b) => a.id - b.id);
    const cases = [
      { label: "no ORDER BY", q: reylo(""), same: (data: readonly Row[], fresh: readonly Row[]) => assert.deepEqual(byId(data), byId(fresh)) },
      {
        label: "ties on done",
        q: reylo("order by done"),
        same: (data: readonly Row[], fresh: readonly Row[]) => {
          assert.deepEqual(byId(data), byId(fresh));
          assert.deepEqual(data.map((r) => r.done), fresh.map((r) => r.done), "in the ORDER BY's order, ties anywhere among themselves");
        },
      },
      { label: "a total order", q: reylo("order by done, id"), same: (data: readonly Row[], fresh: readonly Row[]) => assert.deepEqual(data, fresh) },
      // The key only says which old row a new one continues: its events still bring the data to the result.
      { label: "a key that is not unique", q: reylo("order by id", ["done"]), same: (data: readonly Row[], fresh: readonly Row[]) => assert.deepEqual(data, fresh) },
    ];
    const watched: ((typeof cases)[number] & { live: LiveQuery<Row[], true>; shadow: Row[] })[] = [];
    for (const c of cases) {
      const shadow: Row[] = [];
      // The query's own key identifies its rows, as a Reylo import's does.
      const live = await sql.watch(c.q, { owner: 20 }, {
        onAdded: ({ row, newIndex }) => void shadow.splice(newIndex, 0, row),
        onRemoved: ({ oldIndex }) => void shadow.splice(oldIndex, 1),
        onChanged: ({ row, oldIndex, newIndex }) => {
          shadow.splice(oldIndex, 1);
          shadow.splice(newIndex, 0, row);
        },
      });
      shadow.push(...live.initialData);
      watched.push({ ...c, live, shadow });
    }
    const check = async (step: string) => {
      for (const w of watched) {
        await w.live.sync();
        w.same(w.live.data, await sql.query(w.q, { owner: 20 }));
        assert.deepEqual(w.shadow, w.live.data, `${w.label}, ${step}: its events lead to its data`);
      }
    };
    await check("the first result");
    for (let i = 0; i < 12; i++) {
      const id = 2000 + ((i * 5) % 12);
      await sql.query(`update ${t}_todos set done = not done where id = $1`, [id]);
      await check(`${id} toggled`);
      await sql.query(`update ${t}_todos set title = $1 where id = $2`, [`renamed ${i}`, 2000 + ((i * 7) % 12)]);
      await check(`a title changed`);
      await sql.query(`insert into ${t}_todos values ($1, 20, $2, $3)`, [2100 + i, `new ${i}`, i % 2 === 0]);
      await check(`${2100 + i} added`);
      if (i % 3 === 2) {
        await sql.query(`delete from ${t}_todos where id = $1`, [2100 + i - 1]);
        await check(`${2100 + i - 1} removed`);
      }
    }
    for (const w of watched) await w.live.close();
    await sql.query(`delete from ${t}_todos where owner = 20`);
  });

  // A Standard Query as a producer writes one, whose cardinality says how many rows it returns: each row's one column, as text, through `decode`.
  const standardQuery = <Q>(text: string, decode: (rows: readonly (readonly (string | null)[])[]) => unknown, members: object = {}) =>
    ({ "~standard": { version: 1, vendor: "test", query: { dialect: "postgres", text, encode: () => [], decode, ...members } } }) as unknown as Q;

  test("one row whose value is an array: not refused for its order, and a change is a value, not row events", async () => {
    type Ids = StandardQueryV1<{}, number[], "postgres"> & { readonly "~standard": { readonly query: { readonly cardinality: "one" } } };
    const q = standardQuery<Ids>(`select coalesce(array_agg(id order by id), '{}')::text from ${t}_todos where owner = 11`, (rows) => JSON.parse(rows[0]![0]!.replace("{", "[").replace("}", "]")), { cardinality: "one" });
    const handled: string[] = [];
    const live = await sql.watch(q, undefined, { onChanged: (e) => handled.push(`changed to ${e.value}`), onValue: (v) => handled.push(`value ${v}`) });
    const reader = new Reader(live);
    await reader.next(); // the first result
    assert.deepEqual(live.initialData, []);
    await sql.query(`insert into ${t}_todos values (1100, 11, 'a', false), (1101, 11, 'b', false)`);
    const b = await reader.next();
    assert.deepEqual(b.events, [{ kind: "changed", value: [1100, 1101], previous: [], txids: b.txids }]);
    assert.deepEqual(live.data, [1100, 1101]);
    await sql.query(`delete from ${t}_todos where id = 1100`);
    const c = await reader.next();
    assert.deepEqual(c.events, [{ kind: "changed", value: [1101], previous: [1100, 1101], txids: c.txids }]);
    assert.deepEqual(live.data, [1101]);
    assert.deepEqual(live.initialData, []);
    assert.deepEqual(handled, ["changed to 1100,1101", "value 1100,1101", "changed to 1101", "value 1101"]);
    await live.close();
    await sql.query(`delete from ${t}_todos where owner = 11`);
  });

  test("at most one row, whose value is an array or null: a value at both", async () => {
    type Ids = StandardQueryV1<{}, number[] | null, "postgres"> & { readonly "~standard": { readonly query: { readonly cardinality: "maybeOne" } } };
    const q = standardQuery<Ids>(`select array_agg(id)::text from ${t}_todos where owner = 12 group by owner`, (rows) => (rows[0] ? JSON.parse(rows[0][0]!.replace("{", "[").replace("}", "]")) : null), { cardinality: "maybeOne" });
    const live = await sql.watch(q);
    const reader = new Reader(live);
    await reader.next(); // the first result
    assert.equal(live.data, null);
    await sql.query(`insert into ${t}_todos values (1200, 12, 'a', false)`);
    const b = await reader.next();
    assert.deepEqual(b.events, [{ kind: "changed", value: [1200], previous: null, txids: b.txids }]);
    await sql.query(`delete from ${t}_todos where owner = 12`);
    const c = await reader.next();
    assert.deepEqual(c.events, [{ kind: "changed", value: null, previous: [1200], txids: c.txids }]);
    assert.equal(live.data, null);
    await live.close();
  });

  test("a list of bare values, whose cardinality is many: row events", async () => {
    type Names = StandardQueryV1<{}, string[], "postgres"> & { readonly "~standard": { readonly query: { readonly cardinality: "many"; readonly ordered: true } } };
    const text = `select title from ${t}_todos where owner = 13 order by id`;
    const decode = (rows: readonly (readonly (string | null)[])[]) => rows.map(([title]) => title!);
    const live = await sql.watch(standardQuery<Names>(text, decode, { cardinality: "many", ordered: true }));
    const reader = new Reader(live);
    await reader.next(); // the first result
    await sql.query(`insert into ${t}_todos values (1300, 13, 'a', false), (1301, 13, 'b', false)`);
    const b = await reader.next();
    assert.deepEqual(b.events, [
      { kind: "added", row: "a", newIndex: 0, txids: b.txids },
      { kind: "added", row: "b", newIndex: 1, txids: b.txids },
    ]);
    assert.deepEqual(live.data, ["a", "b"]);
    await sql.query(`delete from ${t}_todos where id = 1300`);
    const c = await reader.next();
    assert.deepEqual(c.events, [{ kind: "removed", row: "a", oldIndex: 0, txids: c.txids }]);
    assert.deepEqual(live.data, ["b"]);
    await live.close();
    await sql.query(`delete from ${t}_todos where owner = 13`);
  });

  test("a query that says no cardinality: an array is a list, and anything else a value", async () => {
    type Names = StandardQueryV1<{}, string[], "postgres"> & { readonly "~standard": { readonly query: { readonly ordered: true } } };
    const live = await sql.watch(standardQuery<Names>(`select title from ${t}_todos where owner = 14 order by id`, (rows) => rows.map(([title]) => title!), { ordered: true }));
    const count = await sql.watch(standardQuery<StandardQueryV1<{}, number, "postgres">>(`select count(*)::text from ${t}_todos where owner = 14`, (rows) => Number(rows[0]![0])));
    const reader = new Reader(live);
    const counts = new Reader(count);
    await reader.next(); // the first result
    await counts.next();
    await sql.query(`insert into ${t}_todos values (1400, 14, 'a', false)`);
    const b = await reader.next();
    assert.deepEqual(b.events, [{ kind: "added", row: "a", newIndex: 0, txids: b.txids }]);
    const c = await counts.next();
    assert.deepEqual(c.events, [{ kind: "changed", value: 1, previous: 0, txids: c.txids }]);
    await live.close();
    await count.close();
    await sql.query(`delete from ${t}_todos where owner = 14`);
  });

  test("a query that says many and decodes to no list fails, saying so", async () => {
    const q = standardQuery<StandardQueryV1<{}, number, "postgres">>(`select count(*)::text from ${t}_todos where owner = 15`, (rows) => Number(rows[0]![0]), { cardinality: "many", ordered: true });
    await assert.rejects(sql.watch(q), (e) => e instanceof LiveError && /cardinality is many/.test(e.message));
  });

  test("an aborted signal ends the live query, and close() before the first result rejects watch()", async () => {
    const controller = new AbortController();
    const live = await sql.watch(`select count(*)::int4 as n from ${t}_todos`, [], { signal: controller.signal });
    controller.abort();
    await sleep(20);
    assert.equal(live.status, "closed");
    await assert.rejects(live.sync(), LiveError);
    const aborted = AbortSignal.abort(new Error("gone"));
    await assert.rejects(sql.watch(`select count(*)::int4 as n from ${t}_todos`, [], { signal: aborted }), /gone/);
    {
      await using scoped = await sql.watch(`select count(*)::int4 as n from ${t}_todos`);
      assert.equal(scoped.status, "live");
    }
  });

  test("a live query takes its listener off a signal that outlives it, when it closes or fails", async () => {
    const { signal } = new AbortController();
    const live = await sql.watch(`select count(*)::int4 as n from ${t}_todos`, [], { signal });
    assert.equal(getEventListeners(signal, "abort").length, 1);
    await live.close();
    assert.equal(getEventListeners(signal, "abort").length, 0);
    await assert.rejects(sql.watch(`select * from ${t}_missing`, [], { signal }), /does not exist/);
    assert.equal(getEventListeners(signal, "abort").length, 0);
  });

  test("a client's end closes its live queries", async () => {
    const c = new Postgres(url!, { max: 2 });
    const live = await c.watch(`select count(*)::int4 as n from ${t}_todos`);
    assert.equal(live.status, "live");
    await c.end();
    assert.equal(live.status, "closed");
    await assert.rejects(live.sync(), /The client ended/);
  });

  test("reads inside a function body are tracked", async () => {
    await sql.query(`create or replace function ${t}_is_member(team int, who int) returns bool language plpgsql stable as $$
      begin return exists (select 1 from ${t}_members m where m.team = $1 and m.member = $2); end $$`);
    const live = await sql.watch<{ id: number }>(`select id from ${t}_todos where owner = 0 and ${t}_is_member(0, 42) order by id`);
    const reader = new Reader(live);
    const first = await reader.next();
    assert.deepEqual(first.value, []);
    await sql.query(`insert into ${t}_members values (0, 42)`);
    const b = await reader.next();
    assert.ok(b.value.length > 0);
    await live.close();
  });

  test("a statement that fails ends the live query with its error", async () => {
    await assert.rejects(sql.watch(`select * from ${t}_missing`), /does not exist/);
  });

  test("an unlogged table cannot be live", async () => {
    await sql.query(`create unlogged table if not exists ${t}_unlogged (id int)`);
    if (await onRing(sql)) {
      // A patched Postgres's commit ring records each committed row from the heap, logged or not, so there the table needs no kyber.track: it is live, and follows a write.
      const live = await sql.watch<{ n: number }>(`select count(*)::int4 as n from ${t}_unlogged`);
      const [{ n }] = (await sql.query<{ n: number }>(`select count(*)::int4 as n from ${t}_unlogged`)) as [{ n: number }];
      await sql.query(`insert into ${t}_unlogged values (1)`);
      await live.sync();
      assert.deepEqual(live.data, [{ n: n + 1 }]);
      await live.close();
      return;
    }
    // The reason itself, not the capture's JSON around it.
    await assert.rejects(sql.watch(`select * from ${t}_unlogged`), (e) => e instanceof LiveError && /unlogged/.test(e.message) && !e.message.trimStart().startsWith("{"));
  });

  test("the clock, a catalog and a sequence are refused, with the reason", async () => {
    await sql.query(`create sequence if not exists ${t}_seq`);
    for (const [text, reason] of [
      [`select id from ${t}_todos where title <> now()::text`, /now\(\)/],
      [`select id from ${t}_todos where current_date > '2020-01-01'`, /CURRENT_DATE/],
      [`select count(*) from pg_class`, /system catalog/],
      [`select last_value from ${t}_seq`, /sequence/],
      [`select id from ${t}_todos where has_table_privilege(current_user, '${t}_other', 'select')`, /has_table_privilege/],
      [`select id, to_regclass('${t}_other') is null as gone from ${t}_todos`, /to_regclass/],
    ] as const) {
      await assert.rejects(sql.watch(text), (e) => e instanceof LiveError && reason.test(e.message) && !e.message.trimStart().startsWith("{"), text);
    }
  });

  test("a query that writes, inside a function or through nextval(), fails, and writes nothing", async () => {
    await sql.query(`drop table if exists ${t}_log cascade`);
    await sql.query(`create table ${t}_log (id int primary key, note text not null)`);
    await sql.query(`insert into ${t}_log values (0, 'seed')`);
    await sql.query(`drop sequence if exists ${t}_wseq`);
    await sql.query(`create sequence ${t}_wseq`);
    // SQL functions of two statements, which the planner does not inline, and PL/pgSQL, whose
    // simple expressions (nextval() among them) run without the executor the observer watches.
    const fns = {
      sql_insert: `language sql as $$ insert into ${t}_log values (1, 'sql'); select 1 $$`,
      sql_update: `language sql as $$ update ${t}_log set note = 'sql' where id = 0; select 1 $$`,
      sql_nextval: `language sql as $$ select 1; select nextval('${t}_wseq')::int $$`,
      plpgsql_insert: `language plpgsql as $$ begin insert into ${t}_log values (2, 'plpgsql'); return 1; end $$`,
      plpgsql_update: `language plpgsql as $$ begin update ${t}_log set note = 'plpgsql' where id = 0; return 1; end $$`,
      plpgsql_nextval: `language plpgsql as $$ declare v int; begin v := nextval('${t}_wseq'); return v; end $$`,
      plpgsql_message: `language plpgsql as $$ declare v pg_lsn; begin v := pg_logical_emit_message(false, 'kyber_test', 'x'); return 1; end $$`,
      plpgsql_inlined_message: `language plpgsql as $$ declare v pg_lsn; begin v := ${t}_message(); return 1; end $$`,
    };
    // A message is written whatever becomes of the transaction, so no rollback takes it back.
    await sql.query(`create or replace function ${t}_message() returns pg_lsn language sql as $$ select pg_logical_emit_message(false, 'kyber_test', 'x') $$`);
    for (const [name, body] of Object.entries(fns)) await sql.query(`create or replace function ${t}_${name}() returns int ${body}`);
    const writes = [
      ...Object.keys(fns).map((name) => `select ${t}_${name}() as v from ${t}_log where id = 0`),
      `insert into ${t}_log values (4, 'top') returning id`,
      `with w as (insert into ${t}_log values (5, 'cte') returning id) select id from w`,
      `select id from ${t}_log where id = 0 for update`,
    ];
    for (const text of writes) {
      await assert.rejects(sql.watch(text), (e) => e instanceof LiveError && /^A live query cannot write: cannot execute .* in a read-only transaction$/.test(e.message), text);
    }
    assert.deepEqual(await sql.query(`select id, note from ${t}_log order by id`), [{ id: 0, note: "seed" }]);
    assert.deepEqual(await sql.query(`select last_value::int as last, is_called from ${t}_wseq`), [{ last: 1, is_called: false }]);

    // A function that only reads runs as before, and its query goes on delivering.
    await sql.query(`create or replace function ${t}_reads() returns int language plpgsql as $$ begin return (select count(*) from ${t}_log); end $$`);
    const live = await sql.watch<{ n: number }>(`select ${t}_reads() as n`);
    const reader = new Reader(live);
    assert.deepEqual((await reader.next()).value, [{ n: 1 }]);
    await sql.query(`insert into ${t}_log values (3, 'written')`);
    assert.deepEqual((await reader.next()).value, [{ n: 2 }]);
    assert.equal(Number((await sql.query<{ n: string }>(`select nextval('${t}_wseq') as n`))[0]!.n), 1);
    await live.close();
  });

  test("a text of anything but one SELECT is refused before any of it runs, and the worker goes on", { timeout: 60_000 }, async () => {
    await sql.query(`drop table if exists ${t}_one, ${t}_made`);
    await sql.query(`create table ${t}_one (id int primary key)`);
    await sql.query(`insert into ${t}_one values (1), (2)`);
    const state = async () => (await sql.query<{ worker: number; started: string }>(`select (kyber.server()::json->>'worker')::int as worker, pg_postmaster_start_time()::text as started`))[0]!;
    const keep = await sql.watch<{ id: number }>(`select id from ${t}_one order by id`);
    const before = await state();
    for (const text of [
      // The first statement's output functions on the second's values: a number read as a pointer, a pointer read as a number, a row under another's column.
      `select 'x'::text as a; select 1234567::bigint as b`,
      `select 1::bigint as a; select 'hello'::text as b`,
      `select 1 as a; select 42 as b`,
      `select id from ${t}_one; select id::text as v from ${t}_one`,
      ``,
      `;`,
      `-- nothing`,
      `select 1 as a; create table ${t}_made (id int)`,
      `create table ${t}_made (id int); select 1 as a`,
      `select 1 as a; delete from ${t}_one`,
      `delete from ${t}_one; select 1 as a`,
      `select 1 as a; set work_mem = '1GB'`,
      `show work_mem`,
      `explain select 1`,
      `create table ${t}_made (id int)`,
    ]) {
      await assert.rejects(sql.watch(text), (e) => e instanceof LiveError && /^a live query is one SELECT$/.test(e.message), JSON.stringify(text));
    }
    // A semicolon or two after it leave one statement, as the parser reads it.
    for (const text of [`select 1 as a;`, `select 1 as a;;`, `;select 1 as a`]) {
      const one = await sql.watch<{ a: number }>(text);
      assert.deepEqual(one.data, [{ a: 1 }], text);
      await one.close();
    }
    assert.deepEqual(await state(), before);
    assert.deepEqual(await sql.query(`select to_regclass('${t}_made') is null as gone, (select count(*)::int from ${t}_one) as n`), [{ gone: true, n: 2 }]);
    await sql.query(`insert into ${t}_one values (3)`);
    await keep.sync();
    assert.equal(keep.data.length, 3);
    await keep.close();
    await sql.query(`drop table ${t}_one`);
  });

  test("as a subscriber: row-level security filters the query as that role's own, with its settings", async () => {
    await sql.query(`do $$ begin
      if not exists (select from pg_roles where rolname = 'kyber_alice') then create role kyber_alice; end if;
      if not exists (select from pg_roles where rolname = 'kyber_bob') then create role kyber_bob; end if;
    end $$`);
    await sql.query(`drop table if exists ${t}_notes`);
    await sql.query(`create table ${t}_notes (id int primary key, owner text not null, team text, body text)`);
    await sql.query(`alter table ${t}_notes enable row level security`);
    await sql.query(`create policy mine on ${t}_notes using (owner = current_user or team = current_setting('app.team', true))`);
    await sql.query(`grant select on ${t}_notes to kyber_alice, kyber_bob`);
    await sql.query(`insert into ${t}_notes values (1, 'kyber_alice', null, 'a1'), (2, 'kyber_bob', null, 'b1'), (3, 'kyber_carol', 'red', 'r1')`);
    const text = `select id, body from ${t}_notes order by id`;
    const alice = new Reader(await sql.as({ role: "kyber_alice" }).watch<{ id: number; body: string }>(text, [], { key: (r) => r.id }));
    const bob = new Reader(await sql.as({ role: "kyber_bob", settings: { "app.team": "red" } }).watch<{ id: number; body: string }>(text, [], { key: (r) => r.id }));
    assert.deepEqual((await alice.next()).value, [{ id: 1, body: "a1" }]);
    assert.deepEqual((await bob.next()).value, [{ id: 2, body: "b1" }, { id: 3, body: "r1" }]);
    await sql.query(`insert into ${t}_notes values (4, 'kyber_bob', null, 'b2')`);
    assert.deepEqual((await bob.next()).events.map((e) => [e.kind, (e as { row: { id: number } }).row.id]), [["added", 4]]);
    await alice.none(400);
    await sql.query(`insert into ${t}_notes values (5, 'kyber_alice', 'blue', 'a2')`);
    assert.deepEqual((await alice.next()).events.map((e) => [e.kind, (e as { row: { id: number } }).row.id]), [["added", 5]]);
    await bob.none(400);
  });

  test("sync: the result reflects every write committed before it, read or not", async () => {
    const live = await sql.watch<{ id: number; title: string }>(`select id, title from ${t}_todos where owner = 2 and id > 400 order by id`);
    await live.sync();
    assert.deepEqual(live.data, []);
    await sql.query(`insert into ${t}_todos values (401, 2, 'synced', false)`);
    await live.sync();
    assert.deepEqual(live.data, [{ id: 401, title: "synced" }]);
    // An asynchronous commit is visible before its record is flushed, and sync waits for it all the same.
    await sql.transaction(async (tx) => {
      await tx.query("set local synchronous_commit = off");
      await tx.query(`insert into ${t}_todos values (402, 2, 'async', false)`);
    });
    await live.sync();
    assert.deepEqual(live.data, [{ id: 401, title: "synced" }, { id: 402, title: "async" }]);
    // A write it never read: nothing to wait for, so it resolves at once.
    await sql.query(`insert into ${t}_other values (401, 'elsewhere') on conflict (id) do nothing`);
    const started = Date.now();
    await live.sync();
    assert.ok(Date.now() - started < 1000, `sync waited ${Date.now() - started} ms for a write the query never read`);
    // At the start of a WAL segment the insert position is past the segment's header, where no flush reaches.
    await sql.query("select pg_switch_wal()");
    await live.sync();
    await live.close();
    await assert.rejects(live.sync(), (e) => e instanceof LiveError);
  });

  test("awaitTxId: a write that changed the result, one that changed nothing, one it never read, and a rollback", async () => {
    const live = await sql.watch<{ id: number; done: boolean }>(`select id, done from ${t}_todos where owner = 2 and id between 500 and 599 order by id`);
    const reader = new Reader(live);
    await reader.next();
    const txid = async (q: string) => ((await sql.query<{ txid: string }>(`${q} returning pg_current_xact_id()::text as txid`)) as [{ txid: string }])[0].txid;
    const added = await txid(`insert into ${t}_todos values (500, 2, 'a', false)`);
    await live.awaitTxId(added);
    assert.deepEqual(live.data, [{ id: 500, done: false }]);
    const same = await txid(`update ${t}_todos set title = 'b' where id = 500`); // a column it does not select
    await live.awaitTxId(same);
    const elsewhere = await txid(`insert into ${t}_other values (502, 'x') on conflict (id) do update set v = excluded.v`);
    await live.awaitTxId(elsewhere);
    let rolledBack = "";
    await sql
      .transaction(async (tx) => {
        rolledBack = ((await tx.query<{ txid: string }>(`insert into ${t}_todos values (501, 2, 'c', false) returning pg_current_xact_id()::text as txid`)) as [{ txid: string }])[0].txid;
        throw new Error("rollback");
      })
      .catch(() => {});
    await assert.rejects(live.awaitTxId(rolledBack), (e) => e instanceof LiveError && /rolled back/.test(e.message));
    assert.deepEqual(live.data, [{ id: 500, done: false }]);
    await live.close();
  });

  test("a column retyped under a live query delivers its new type, beside a cached statement that reads the same", async () => {
      await sql.query(`drop table if exists ${t}_retype`);
      await sql.query(`create table ${t}_retype (id int primary key, v int)`);
      await sql.query(`insert into ${t}_retype values (1, 7)`);
      const text = `select * from ${t}_retype order by id`;
      for (let i = 0; i < 3; i++) await sql.query(text);
      const live = await sql.watch<{ id: number; v: unknown }>(text, [], { key: (r) => r.id });
      assert.deepEqual(live.data, [{ id: 1, v: 7 }]);
      await sql.query(`alter table ${t}_retype alter v type int8`);
      await live.sync();
      assert.deepEqual(live.data, [{ id: 1, v: 7n }]);
      assert.deepEqual(await sql.query(text), [{ id: 1, v: 7n }]);
      await sql.query(`alter table ${t}_retype alter v type text`);
      await live.sync();
      assert.deepEqual(live.data, [{ id: 1, v: "7" }]);
      assert.equal(live.repairCount, 0);
      await live.close();
    });

  test("a result past kyber.max_result_rows ends the live query, saying so", async () => {
      const capped = new Postgres(url!, { max: 2, connection: { "kyber.max_result_rows": "5" } });
      try {
        const small = await capped.watch<{ id: number }>(`select id from ${t}_todos order by id limit 5`);
        await small.sync();
        assert.equal(small.data.length, 5);
        await assert.rejects(capped.watch(`select id from ${t}_todos order by id`), (e) => e instanceof LiveError && /max_result_rows/.test(e.message));
        await small.close();
      } finally {
        await capped.end();
      }
    });

  test("the oracle: under concurrent writes, every delivered state is the query's result, and the events reach it", async () => {
    await sql.query(`truncate ${t}_todos`);
    const statements = [
      { text: `select id, owner, title, done from ${t}_todos where owner = 1 order by id`, key: true },
      { text: `select id, title from ${t}_todos where not done order by title, id limit 5`, key: true },
      { text: `select owner, count(*)::int4 as n from ${t}_todos group by owner order by owner`, key: false },
      { text: `select a.id, b.id as other from ${t}_todos a join ${t}_todos b on b.owner = a.owner and b.id > a.id where a.id < 10 order by 1, 2`, key: false },
    ];
    const lives = await Promise.all(statements.map((s) => sql.watch<Record<string, unknown>>(s.text, [], s.key ? { key: (r) => r.id } : {})));
    const readers = lives.map((l) => new Reader(l));
    const states: Record<string, unknown>[][] = [];
    for (const r of readers) states.push((await r.next()).value);

    // Random writes from four writers at once: inserts, updates of every column, deletes, and
    // transactions that roll back.
    let seed = 7;
    const rand = (n: number) => ((seed = (seed * 1103515245 + 12345) % 2 ** 31), seed % n);
    const writer = async () => {
      for (let i = 0; i < 40; i++) {
        const id = rand(25);
        const op = rand(5);
        const q =
          op === 0
            ? `insert into ${t}_todos values (${id}, ${rand(3)}, 't${rand(9)}', ${rand(2) === 1}) on conflict (id) do update set title = excluded.title`
            : op === 1
              ? `update ${t}_todos set owner = ${rand(3)} where id = ${id}`
              : op === 2
                ? `update ${t}_todos set done = not done, title = 't${rand(9)}' where id = ${id}`
                : op === 3
                  ? `delete from ${t}_todos where id = ${id}`
                  : null;
        if (q) await sql.query(q);
        else await sql.transaction(async (tx) => {
          await tx.query(`delete from ${t}_todos`);
          throw new Error("rolled back");
        }).catch(() => {});
      }
    };
    await Promise.all([writer(), writer(), writer(), writer()]);

    // Quiescence: each live result must come to equal a fresh run of its statement, and the
    // events delivered on the way must apply to it.
    for (let i = 0; i < statements.length; i++) {
      const fresh = await sql.query<Record<string, unknown>>(statements[i]!.text);
      const deadline = Date.now() + 5000;
      for (;;) {
        const r = readers[i]!;
        for (const b of r.drain()) {
          const applied = apply(states[i]!, b.events as never);
          assert.deepEqual(JSON.stringify(applied, replacer), JSON.stringify(b.value, replacer), `the events of a batch rebuild its value (${statements[i]!.text})`);
          states[i] = b.value;
        }
        if (JSON.stringify(states[i], replacer) === JSON.stringify(fresh, replacer)) break;
        if (Date.now() > deadline) assert.deepEqual(states[i], fresh, statements[i]!.text);
        await sleep(25);
      }
    }
    // A clean stream: no result was found to differ from the worker's.
    assert.deepEqual(lives.map((l) => l.repairCount), lives.map(() => 0));
    await Promise.all(lives.map((l) => l.close()));
  });
});

describe("one rerun per shared query", { skip }, () => {
  // A database of its own, so that its worker counts only these queries.
  const db = url ? Object.assign(new URL(url), { pathname: "/kyber_test_shared" }).href : "";
  const admin = new Postgres(url!, { max: 1 });
  const sql = new Postgres(db, { max: 4 });
  const server = async () => JSON.parse(((await sql.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s) as { queries: number; subscriptions: number; reruns: number; deltas: number; batches: number; scrubs: number; pass_gap_ms: number; gap_waits: number };
  const drop = () => dropWithWorker(admin, "kyber_test_shared");
  before(async () => {
    await drop();
    await admin.query("create database kyber_test_shared template template0");
    await sql.query("create extension kyber");
    await sql.query("create table messages (id int primary key, room int not null, body text not null)");
    await sql.query("create index on messages (room)");
    // Enough rooms that each query reads its own by the index, so a message reaches only its room's.
    await sql.query("insert into messages select g, g % 97 + 3, 'filler' from generate_series(10, 3000) g");
    await sql.query("insert into messages values (1, 1, 'hello'), (2, 2, 'other room')");
    await sql.query("analyze messages");
  });
  after(async () => {
    try {
      await sql.end();
      await drop();
    } finally {
      await admin.end();
    }
  });

  test("subscriptions to the same query share its reruns, and one that joins gets the current result", async () => {
    // Subscriptions of their own, which the worker shares: the client's own sharing is test/share.test.ts's.
    const room = (n: number) => sql.watch<{ id: number; body: string }>("select id, body from messages where room = $1 order by id", [n], { key: (r) => r.id, share: false });
    const lives = await Promise.all([room(1), room(1), room(1), room(2)]);
    const readers = lives.map((l) => new Reader(l));
    for (const r of readers) await r.next();
    // The worker publishes its counts at the end of a pass, after it has delivered that pass's first results: a sync is answered by a later one.
    await lives[0]!.sync();
    let state = await server();
    assert.equal(state.subscriptions, 4);
    assert.equal(state.queries, 2);
    const before = await server();
    await sql.query("insert into messages values (3, 1, 'hi all')");
    for (const r of readers.slice(0, 3)) assert.deepEqual((await r.next()).events.map((e) => [e.kind, (e as { row: { id: number } }).row.id]), [["added", 3]]);
    await readers[3]!.none(300);
    await lives[0]!.sync();
    const after = await server();
    assert.equal(after.reruns + after.deltas - before.reruns - before.deltas, 1, "one run or delta for the three subscriptions to room 1");

    const late = await room(1);
    const lateReader = new Reader(late);
    assert.deepEqual((await lateReader.next()).value.map((r) => r.id), [1, 3]);
    await lives[1]!.close();
    await sql.query("insert into messages values (4, 1, 'still here')");
    for (const r of [readers[0]!, readers[2]!, lateReader]) assert.deepEqual((await r.next()).events.map((e) => e.kind), ["added"]);
    await Promise.all([...lives, late].map((l) => l.close()));
    const deadline = Date.now() + 5000;
    while ((state = await server()).subscriptions > 0 && Date.now() < deadline) await sleep(50);
    assert.deepEqual([state.subscriptions, state.queries], [0, 0]);
  });

  test("commits faster than the pass gap share batches, and a commit alone waits for nothing", { timeout: 60_000 }, async () => {
    const restart = () => restartWorker(admin, "kyber_test_shared");
    // A gap no batch could miss: what it gathers is plain, and so is a commit it holds.
    await admin.query("alter database kyber_test_shared set kyber.pass_gap_ms = 200");
    await restart();
    // Closed whatever happens: a live query left open would start the worker again the moment a later test ends it.
    let opened: { close(): Promise<unknown> } | undefined;
    try {
      const text = "select id, body from messages where room = 2 order by id";
      const live = (opened = await sql.watch<{ id: number }>(text, [], { key: (r) => r.id }));
      await live.sync();
      const txid = async (id: number, body: string) => ((await sql.query<{ x: string }>("insert into messages values ($1, 2, $2) returning pg_current_xact_id()::text as x", [id, body])) as [{ x: string }])[0].x;
      // Counted, not timed: how long a commit takes to be reflected is the runner's as much as the worker's (kybersql/bench/pass-gap.ts measures it).
      const alone = await server();
      for (let i = 0; i < 4; i++) {
        await sleep(500);
        await live.awaitTxId(await txid(10100 + i, "alone"));
      }
      const a = await server();
      assert.equal(a.pass_gap_ms, 200);
      assert.equal(a.gap_waits, alone.gap_waits, "a commit every half second waits for no gap");
      for (let i = 0; i < 300; i++) await txid(10200 + i, "burst");
      await live.sync();
      const b = await server();
      assert.ok(b.gap_waits > a.gap_waits, "the burst's passes waited for more");
      // The batches that took the commits in: a scrub, a batch of its own, checks what the path built in the worker's spare time, which the gap does not
      // govern, and a slower runner leaves more of. 17 to 19 of about 35 here with the gap, and 180 of about 340 without it.
      const took = b.batches - b.scrubs - (a.batches - a.scrubs);
      assert.ok(took < 40, `300 commits in ${took} batches, besides ${b.scrubs - a.scrubs} scrubs`);
      await sameAsRun(live.data, sql, text);
    } finally {
      await opened?.close();
      await sql.query("delete from messages where id >= 10100 and id < 10500");
      await admin.query("alter database kyber_test_shared reset kyber.pass_gap_ms");
      await restart();
    }
  });

  test("by default a worker with little to do waits for no gap", async () => {
    const text = "select id, body from messages where room = 2 order by id";
    const live = await sql.watch<{ id: number }>(text, [], { key: (r) => r.id });
    try {
      await live.sync();
      const before = await server();
      for (let i = 0; i < 20; i++) {
        const [{ x }] = (await sql.query<{ x: string }>("insert into messages values ($1, 2, 'quiet') returning pg_current_xact_id()::text as x", [10600 + i])) as [{ x: string }];
        await live.awaitTxId(x);
      }
      const after = await server();
      assert.equal(after.pass_gap_ms, 0);
      assert.equal(after.gap_waits, before.gap_waits, "no pass waited");
    } finally {
      await live.close();
      await sql.query("delete from messages where id >= 10600 and id < 10620");
    }
  });

  test("by default a gap waits only where it gathers: a writer that waits for each result gets none, however busy it keeps the worker, and writers that do not wait get one", { timeout: 60_000 }, async () => {
    const restart = () => restartWorker(admin, "kyber_test_shared");
    // Each write reruns a count of 20,000 rows, a few milliseconds of the worker's time that nothing puts off, so that it spends more than a fifth of its core. Kept aggregates are off: on the commit ring, which holds each old row whole, they would take each write for next to nothing.
    await sql.query("create table busy (id int primary key, n int not null) with (autovacuum_enabled = false)");
    await sql.query("insert into busy select g, 0 from generate_series(1, 20000) g");
    await admin.query("alter database kyber_test_shared set kyber.rerun_max_share = 100");
    await admin.query("alter database kyber_test_shared set kyber.delta_aggregates = off");
    await restart();
    const writers = new Postgres(db, { max: 4 });
    try {
      const text = "select count(*)::int4 as rows, sum(n)::int4 as total from busy";
      const live = await sql.watch<{ rows: number; total: number }>(text, []);
      await live.sync();
      const write = async (id: number) => ((await writers.query<{ x: string }>("update busy set n = n + 1 where id = $1 returning pg_current_xact_id()::text as x", [id])) as [{ x: string }])[0].x;
      for (const until = Date.now() + 2500; Date.now() < until; ) await live.awaitTxId(await write(1));
      assert.equal((await server()).pass_gap_ms, 0, "one writer that waits for each commit's result");
      // Read while they write: the share is a mean over about a second, so a stall once they stop would let the gap go before a read after them.
      let writing = true;
      const writes = Promise.all([2, 3, 4, 5].map(async (id) => {
        while (writing) await write(id);
      }));
      let gap = 0;
      try {
        for (const until = Date.now() + 10_000; gap !== 5 && Date.now() < until; await sleep(100)) gap = (await server()).pass_gap_ms;
      } finally {
        writing = false;
        await writes;
      }
      assert.equal(gap, 5, "four writers that do not wait");
      await live.sync();
      await sameAsRun(live.data, sql, text);
      await live.close();
    } finally {
      await writers.end();
      await sql.query("drop table busy");
      await admin.query("alter database kyber_test_shared reset kyber.rerun_max_share");
      await admin.query("alter database kyber_test_shared reset kyber.delta_aggregates");
      await restart();
    }
  });

  test("after the worker restarts, a live query is made again, and sync waits for its new result", async () => {
    const live = await sql.watch<{ id: number }>("select id from messages where room = 1 order by id", [], { key: (r) => r.id });
    await live.sync();
    const ids = live.data.map((r) => r.id);
    await admin.query("select pg_terminate_backend(pid) from pg_stat_activity where datname = 'kyber_test_shared' and backend_type = 'kyber worker'");
    // Written while no worker runs: only the result made again after the restart can show it.
    await sql.query("insert into messages values (5, 1, 'while it was down')");
    await live.sync({ timeout: 20_000 });
    assert.deepEqual(live.data.map((r) => r.id), [...ids, 5]);
    await sql.query("insert into messages values (6, 1, 'after')");
    await live.sync();
    assert.deepEqual(live.data.map((r) => r.id), [...ids, 5, 6]);
    await live.close();
  });

  test("a worker ended before it says it runs is no failure of the subscription waiting on it: another starts", { timeout: 60_000 }, async (t) => {
    // Before 18 a backend is not in pg_stat_activity until it has connected, so nothing can find the worker waiting on the lock.
    const [{ v }] = (await admin.query<{ v: number }>("select current_setting('server_version_num')::int4 as v")) as [{ v: number }];
    if (v < 180000) return t.skip("needs server_version_num 180000");
    const workers = () => admin.query<{ pid: number }>("select pid from pg_stat_activity where datname = 'kyber_test_shared' and backend_type = 'kyber worker'");
    await admin.query("select pg_terminate_backend(pid) from pg_stat_activity where datname = 'kyber_test_shared' and backend_type = 'kyber worker'");
    for (const deadline = Date.now() + 10_000; (await workers()).length > 0 && Date.now() < deadline; await sleep(50));
    // A live query an earlier test left open would start another at once, and the subscription below would need none.
    assert.deepEqual(await workers(), [], "the worker ended, and nothing started another");
    // Connected first: a backend reads pg_db_role_setting as it starts, as the worker does, and this holds it.
    const subscriber = new Postgres(db, { max: 1 });
    const holder = new Postgres(url!, { max: 1 });
    await subscriber.query("select 1");
    await holder.query("select 1");
    let release!: () => void;
    const released = new Promise<void>((r) => (release = r));
    let locked!: () => void;
    const isLocked = new Promise<void>((r) => (locked = r));
    const holding = holder.transaction(async (tx) => {
      await tx.query("lock table pg_db_role_setting in access exclusive mode");
      locked();
      await released;
    });
    try {
      await isLocked;
      const subscribing = subscriber.query<{ id: string }>("select id::text from kyber.subscribe(7700000099, 'select 1 as x')");
      // A refusal ends the waits below and is the failure they report, rather than a worker that never came.
      let refused: Error | undefined;
      subscribing.catch((e: Error) => (refused = e));
      // What waits on the lock as a worker starts. Before Postgres 18 a backend is not in pg_stat_activity until it has finished starting, so it is the one with no row there; from 18 its row says what it is, with no database yet, which a running worker has.
      const startingWorker = async (other?: number) =>
        (await admin.query<{ pid: number }>("select l.pid from pg_locks l left join pg_stat_activity a using (pid) where l.relation = 'pg_db_role_setting'::regclass and not l.granted and (a.pid is null or (a.backend_type = 'kyber worker' and a.datname is null))")).map((w) => w.pid).find((pid) => pid !== other);
      const appears = async (other?: number) => {
        for (const deadline = Date.now() + 20_000; Date.now() < deadline && !refused; await sleep(25)) {
          const pid = await startingWorker(other);
          if (pid !== undefined) return pid;
        }
        return undefined;
      };
      // The worker it starts waits on the lock before it says it runs; this ends it there, as a recovery conflict or the end of the backend that started it would.
      const first = await appears();
      assert.ifError(refused);
      assert.ok(first !== undefined, "a worker waited on the lock");
      assert.equal((await admin.query<{ ok: boolean }>("select pg_terminate_backend($1) as ok", [first]))[0]!.ok, true);
      const second = await appears(first);
      assert.ifError(refused);
      assert.ok(second !== undefined, "another worker started");
      release();
      await holding;
      const [row] = await subscribing;
      assert.ok(Number(row!.id) > 0, "the subscription was taken");
      await subscriber.query("select kyber.unsubscribe($1::bigint)", [row!.id]);
    } finally {
      release();
      await holding.catch(() => {});
      await subscriber.end();
      await holder.end();
    }
  });

  test("a query's client_encoding changes nothing, and cannot end the worker for everyone", async () => {
    await sql.query("create index on messages (body)");
    // The driver refuses it in an identity, so a subscription is made by hand, as any client of the extension may.
    assert.throws(() => sql.as({ settings: { client_encoding: "LATIN1" } }), /client_encoding/);
    const live = await sql.watch<{ id: number }>("select id from messages where body = 'é' order by id");
    const [{ sub }] = (await sql.query<{ sub: string }>("select id::text as sub from kyber.subscribe(4242424, 'select id from messages where body = ''é'' order by id', null, '{client_encoding,LATIN1}')")) as [{ sub: string }];
    await live.sync();
    const { worker } = (await server()) as unknown as { worker: number };
    await sql.query("insert into messages values (9000, 90, 'é')");
    await live.sync();
    assert.deepEqual(live.data, [{ id: 9000 }]);
    assert.equal(((await server()) as unknown as { worker: number }).worker, worker);
    await sql.query("select kyber.unsubscribe($1)", [sub]);
    await live.close();
    // Nor can a function's own SET clause, around the scan the observer records.
    await sql.query("create function latin(text) returns setof messages language sql stable set client_encoding = 'LATIN1' as $$ select * from messages where body = $1 $$");
    const inside = await sql.watch<{ id: number }>("select id from latin('ü') order by id");
    await inside.sync();
    await sql.query("insert into messages values (9001, 90, 'ü')");
    await inside.sync();
    assert.deepEqual(inside.data, [{ id: 9001 }]);
    assert.equal(((await server()) as unknown as { worker: number }).worker, worker);
    await inside.close();
  });

  test("kyber.subscribe and kyber.next refuse a missing argument", async () => {
    await assert.rejects(async () => await sql.query("select * from kyber.subscribe(1, null)"), /takes a channel and a query/);
    await assert.rejects(async () => await sql.query("select * from kyber.subscribe(null, 'select 1')"), /takes a channel and a query/);
    await assert.rejects(async () => await sql.query("select * from kyber.next(1, null, 10, 1)"), /takes a channel, a seq, a wait and an epoch/);
  });

  test("on a primary, kyber.subscribe_after waits for nothing", async () => {
    const channel = "4242424243";
    const [{ id, epoch }] = (await sql.query<{ id: string; epoch: string }>(
      "with ready as materialized (select pg_catalog.set_config('kyber.subscribe_after', 'FFFFFFFF/0', true) as after) select id::text, epoch::text from ready, lateral kyber.subscribe($1, 'select 1 as one')",
      [channel],
    )) as [{ id: string; epoch: string }];
    const t0 = Date.now();
    let first: { sub: string; body: string } | undefined;
    for (let after = "0"; !first && Date.now() - t0 < 5000; ) {
      const rows = await sql.query<{ seq: string; sub: string; body: string }>("select seq::text, sub::text, body from kyber.next($1, $2, 1000, $3)", [channel, after, epoch]);
      if (rows.length) after = rows.at(-1)!.seq;
      first = rows.find((r) => r.sub === id);
    }
    assert.ok(first, "a first result within 5 s");
    assert.equal((JSON.parse(first.body) as { error?: string }).error, undefined);
    await sql.query("select kyber.unsubscribe($1)", [id]);
  });

  test("a channel whose lease lapsed is told so, once, to make its subscriptions again", async () => {
    const live = await sql.watch("select id from messages where room = 2");
    await live.sync();
    const { epoch } = (await server()) as unknown as { epoch: number };
    // A channel no client has called on stands for one whose lease lapsed: the worker drops what was on it.
    const lapsed = "4242424242424";
    const next = () => sql.query<{ sub: string; body: string }>("select sub::text, body from kyber.next($1, 7, 10, $2)", [lapsed, String(epoch)]);
    assert.deepEqual((await next()).map((r) => [r.sub, { ...JSON.parse(r.body), told: undefined }]), [["0", { expired: true, epoch, told: undefined }]]);
    assert.deepEqual(await next(), [], "the lease is renewed by the first call, so a second is not told again");
    await live.close();
  });

  test("more databases over a server's life than kyber has slots for: one whose worker ended gives its slot up", { timeout: 300_000 }, async () => {
    // kyber holds a slot for each database it has run a worker for (32); a dropped database, or
    // one whose worker ended, must not keep its slot from the next.
    for (let i = 0; i < 34; i++) {
      const name = `kyber_test_slot_${i}`;
      const one = Object.assign(new URL(url!), { pathname: `/${name}` }).href;
      await dropWithWorker(admin, name);
      await admin.query(`create database ${name} template template0`);
      const there = new Postgres(one, { max: 1 });
      try {
        await there.query("create extension kyber");
        await there.query("select * from kyber.subscribe(1, 'select 1')");
      } finally {
        await there.end();
      }
      // Half with the worker still running, half with it ended: neither leaves a slot behind.
      if (i % 2 === 0) {
        await admin.query(`select pg_terminate_backend(pid) from pg_stat_activity where datname = '${name}' and backend_type = 'kyber worker'`);
        for (let t = 0; t < 100 && (await admin.query(`select 1 from pg_replication_slots where database = '${name}' and active`)).length > 0; t++) await sleep(50);
      }
      await dropWithWorker(admin, name);
      assert.equal((await admin.query(`select 1 from pg_replication_slots where slot_name like 'kyber_worker_%' and database = '${name}'`)).length, 0);
    }
    assert.equal((await admin.query("select 1 from pg_replication_slots where database is null and slot_name like 'kyber_worker_%'")).length, 0);
  });
});
