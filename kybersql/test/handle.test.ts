// What a live query's handle promises, whatever the query's decode does and whatever becomes of its connection. A database of its own, whose worker these tests restart.
import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";
import { Postgres, type StandardQueryV1 } from "../src/index.ts";
import { faults } from "../src/live.ts";
import { dropWithWorker, liveSkip, Reader, sleep } from "./helpers.ts";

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

  // Past what a call takes as arguments (about 125,000 on Node 26), and no more, since the client diffs every row: 40 s of CPU for 200,000 under a loaded machine.
  test("a resync of more rows and events than a call takes as arguments", { timeout: 400_000 }, async () => {
    await db.query("create table big (id int primary key, v int not null)");
    await db.query("insert into big select g, 0 from generate_series(1, 150000) g");
    const live = await db.watch<{ id: number; v: number }>("select id, v from big order by id", [], { key: (r) => r.id });
    const events = live[Symbol.asyncIterator]();
    // The worker restarts, and every row changes while none runs: the result made again is the whole, and every row is an event. The change is open as the worker ends, and a new worker's slot waits for it, so no run comes before it, however fast the client subscribes again: a run first would send it as edits, a splice each over 200,000 rows.
    await db.transaction(async (tx) => {
      await tx.query("update big set v = 1");
      await db.query("select pg_terminate_backend((kyber.server()::json->>'worker')::int)");
    });
    await live.sync({ timeout: 380_000 });
    assert.equal(live.status, "live");
    assert.equal(live.data.length, 150000);
    assert.deepEqual(live.data[149999], { id: 150000, v: 1 });
    const first = (await events.next()).value;
    assert.equal(first.kind, "changed");
    await live.close();
    await db.query("drop table big");
  });

  describe("a change that arrives with the first result waits for the handle", () => {
    before(async () => {
      await db.query("create table early (id int primary key, v text not null)");
    });
    /** Holds the listener back until `write` has come after the worker's first run of what `watch` makes, so that its first read brings the first result and a change after it. */
    const heldBack = async <T, W>(watch: () => Promise<T>, write: () => PromiseLike<W>) => {
      const runs = async () => JSON.parse((await db.query<{ s: string }>("select kyber.server() as s"))[0]!.s) as { reruns: number; worker: number };
      const before = await runs();
      let open!: () => void;
      const gate = new Promise<void>((r) => (open = r));
      faults.listen = () => gate;
      try {
        const watching = watch();
        // A worker that was ended counts its runs from none.
        for (let state = await runs(); state.worker === 0 || (state.worker === before.worker && state.reruns <= before.reruns) || (state.worker !== before.worker && state.reruns === 0); state = await runs()) await sleep(10);
        const wrote = await write();
        open();
        return { live: await watching, wrote };
      } finally {
        faults.listen = undefined;
        open();
      }
    };
    const late = async <T>(watch: () => Promise<T>, write: string, then: (live: T) => void | Promise<void>) => {
      const { live } = await heldBack(watch, () => db.query(write));
      await then(live);
      return live;
    };

    test("no handler runs before watch() has resolved, and one can use the handle", async () => {
      await db.query("truncate early");
      await db.query("insert into early values (1, 'a')");
      const seen: string[] = [];
      let resolved = false;
      let handle: { data: unknown[] } | undefined;
      const live = await late(
        async () => {
          const l = await db.watch<{ id: number; v: string }>("select id, v from early order by id", [], {
            key: (r) => r.id,
            onAdded: (e) => seen.push(`added ${e.row.id}, resolved ${resolved}, rows ${handle?.data.length}`),
            onValue: (v) => seen.push(`value ${v.length}, resolved ${resolved}`),
          });
          resolved = true;
          handle = l;
          return l;
        },
        "insert into early values (2, 'b')",
        (l) => {
          // As the handle comes out: the first result, and no change yet, in data as in the handlers.
          assert.deepEqual(l.data, [{ id: 1, v: "a" }]);
          assert.deepEqual(l.initialData, [{ id: 1, v: "a" }]);
          assert.deepEqual(seen, []);
        },
      );
      await live.sync();
      assert.deepEqual(seen, ["added 2, resolved true, rows 2", "value 2, resolved true"]);
      assert.deepEqual(live.data, [{ id: 1, v: "a" }, { id: 2, v: "b" }]);
      await live.close();
    });

    test("a reader started on the handle reads that change", async () => {
      await db.query("truncate early");
      await db.query("insert into early values (1, 'a')");
      let reader: Reader<{ id: number; v: string }[]> | undefined;
      const live = await late(() => db.watch<{ id: number; v: string }>("select id, v from early order by id"), "insert into early values (2, 'b')", (l) => {
        reader = new Reader(l);
      });
      await reader!.next();
      assert.deepEqual((await reader!.next()).events.map((e) => e.kind), ["added"]);
      await live.close();
    });

    test("awaitTxId, on a transaction a held delivery names, resolves with it in data", async () => {
      await db.query("truncate early");
      await db.query("insert into early values (1, 'a')");
      const { live, wrote } = await heldBack(
        () => db.watch<{ id: number; v: string }>("select id, v from early order by id"),
        () => db.query<{ t: string }>("insert into early values (2, 'b') returning pg_current_xact_id()::text as t"),
      );
      await live.awaitTxId(wrote[0]!.t);
      assert.deepEqual(live.data, [{ id: 1, v: "a" }, { id: 2, v: "b" }]);
      await live.close();
    });

    test("closed as it comes out, nothing held reaches its handlers", async () => {
      await db.query("truncate early");
      await db.query("insert into early values (1, 'a')");
      let called = 0;
      await late(
        () => db.watch<{ id: number; v: string }>("select id, v from early order by id", [], { onAdded: () => called++ }),
        "insert into early values (2, 'b')",
        (l) => void l.close(),
      );
      await sleep(50);
      assert.equal(called, 0);
    });
  });

  test("a watch() right after an un-awaited close() of the last one, its columns' type to be learned", async () => {
    // Each its own type, so that each result has one to learn, on the connection its results came on, which that close() is ending.
    const failed: string[] = [];
    for (let i = 0; i < 100; i++) {
      await db.query(`create type close_race_${i} as enum ('x')`);
      await db.query("select 1");
      const live = await db.watch(`select array['x']::close_race_${i}[] as v`).catch((e: Error) => void failed.push(e.message));
      if (live) {
        assert.deepEqual(live.data, [{ v: ["x"] }]);
        void live.close();
      }
    }
    assert.deepEqual(failed, []);
  });

  describe("a live query that ends says so", () => {
    /** A database of a test's own, with a table, and a client on it that a test ends. */
    const own = async (name: string, user?: string) => {
      await dropWithWorker(admin, name);
      await admin.query(`create database ${name}`);
      const owner = new Postgres(dbUrl(name), { max: 2 });
      await owner.query("create extension kyber");
      await owner.query("create table t (id int primary key, v text not null)");
      await owner.query("insert into t values (1, 'a')");
      const client = user ? new Postgres(Object.assign(new URL(dbUrl(name)), { username: user }).href, { max: 3 }) : owner;
      return { owner, client, done: async () => {
        if (user) await client.end();
        await owner.end();
        await dropWithWorker(admin, name);
      } };
    };
    /** Watches `t`, with a reader of its events and its errors. */
    const watched = async (client: Postgres) => {
      const errors: unknown[] = [];
      const live = await client.watch<{ id: number; v: string }>("select id, v from t order by id", [], { key: (r) => r.id, onError: (e) => errors.push(e) });
      const reading = live[Symbol.asyncIterator]().next();
      reading.catch(() => {});
      return { live, errors, reading };
    };
    const ended = async ({ live, errors, reading }: Awaited<ReturnType<typeof watched>>, reason: RegExp) => {
      await assert.rejects(reading, (e: Error) => e.name === "LiveError" && reason.test(e.message));
      assert.equal(live.status, "error");
      assert.equal(errors.length, 1);
      assert.ok(errors[0] instanceof Error && reason.test(errors[0].message), String(errors[0]));
      await assert.rejects(live.sync({ timeout: 1000 }), reason);
    };

    test("the listener's role loses the right to read: status, the handler and the iterator", async () => {
      await admin.query("do $$ begin if not exists (select from pg_roles where rolname = 'kyber_listener') then create role kyber_listener login; end if; end $$");
      const { owner, client, done } = await own("kyber_test_revoked", "kyber_listener");
      try {
        await owner.query("grant select on t to kyber_listener");
        const w = await watched(client);
        await owner.query("revoke execute on function kyber.next from public");
        await owner.query("select pg_terminate_backend(pid) from pg_stat_activity where application_name = 'kybersql live' and usename = 'kyber_listener'");
        await ended(w, /permission denied for kyber\.next\(\)/);
      } finally {
        await done();
      }
    });

    test("the extension is dropped under it, past the wait in flight", async () => {
      const { client, done } = await own("kyber_test_dropped");
      try {
        const w = await watched(client);
        await client.query("drop extension kyber cascade");
        await ended(w, /kyber|next/);
      } finally {
        await done();
      }
    });

    test("a statement_timeout shorter than the listener's wait ends nothing", async () => {
      const { owner, done } = await own("kyber_test_timeout");
      const client = new Postgres(dbUrl("kyber_test_timeout"), { max: 3, connection: { statement_timeout: "100" } });
      try {
        const w = await watched(client);
        await sleep(600);
        assert.equal(w.live.status, "live");
        await owner.query("insert into t values (2, 'b')");
        assert.equal((await w.reading).value.kind, "added");
        await w.live.sync();
        assert.equal(w.live.data.length, 2);
        assert.deepEqual(w.errors, []);
      } finally {
        await client.end();
        await done();
      }
    });

    test("any other failure after the first result reaches the handler, and a query nobody reads warns", async () => {
      const { client, done } = await own("kyber_test_failed");
      try {
        const w = await watched(client);
        const warned = new Promise<Error>((resolve) => process.once("warning", resolve));
        await client.watch("select id, v from t order by id");
        await client.query("drop table t");
        await ended(w, /does not exist/);
        assert.match((await warned).message, /A live query ended: .*does not exist/);
      } finally {
        await done();
      }
    });

    test("the handler is for a failure alone: not a refused watch(), a close or the client's end", async () => {
      const { client, done } = await own("kyber_test_quiet");
      const other = new Postgres(dbUrl("kyber_test_quiet"), { max: 2 });
      try {
        const errors: unknown[] = [];
        const onError = (e: unknown) => errors.push(e);
        const warnings: Error[] = [];
        const warn = (w: Error) => warnings.push(w);
        process.on("warning", warn);
        await assert.rejects(client.watch("select * from missing", [], { onError }), /does not exist/);
        const live = await client.watch("select id from t order by id", [], { onError });
        await live.close();
        const unread = await client.watch("select id from t order by id");
        await unread.close();
        const ending = await other.watch("select id from t order by id", [], { onError });
        const unreadEnding = await other.watch("select id from t order by id");
        await other.end();
        assert.equal(ending.status, "closed");
        assert.equal(unreadEnding.status, "closed");
        await sleep(20);
        process.off("warning", warn);
        assert.deepEqual(errors, []);
        assert.deepEqual(warnings.filter((w) => /live query ended/.test(w.message)), []);
      } finally {
        await done();
      }
    });
  });

  test("a domain's column reads as a query reads it", async () => {
    await db.query("create domain dom_ints as int[]");
    await db.query("create domain dom_big as int8");
    await db.query("create domain dom_json as jsonb");
    await db.query("create type dom_mood as enum ('up')");
    await db.query("create domain dom_moods as dom_mood[]");
    await db.query("create table doms (id int primary key, a dom_ints, b dom_big, j dom_json, m dom_moods)");
    await db.query(`insert into doms values (1, '{5,6}', 7, '{"x": 1}', '{up}')`);
    const text = "select id, a, b, j, m from doms order by id";
    const live = await db.watch(text, [], { key: (r) => r.id });
    assert.deepEqual(live.data, await db.query(text));
    assert.deepEqual(live.data, [{ id: 1, a: [5, 6], b: 7n, j: { x: 1 }, m: ["up"] }]);
    await db.query(`insert into doms values (2, '{8}', 9, '[]', '{}')`);
    await live.sync();
    assert.deepEqual(live.data, await db.query(text));
    await live.close();
  });

  describe("a database in another encoding", () => {
    /** A database of an encoding, and a table; the worker's digests must be of what the client reads, UTF-8. */
    const encoded = async (name: string, encoding: string, run: (c: Postgres) => Promise<void>) => {
      await dropWithWorker(admin, name);
      await admin.query(`create database ${name} encoding '${encoding}' locale 'C' template template0`);
      const c = new Postgres(dbUrl(name), { max: 3 });
      try {
        await c.query("create extension kyber");
        await c.query("create table t (id int primary key, owner int not null, s text not null)");
        await c.query("create index on t (owner)");
        await run(c);
      } finally {
        await c.end();
        await dropWithWorker(admin, name);
      }
    };
    const text = "select id, s from t where owner = 1 order by id";
    /** Every way a result reaches the client: whole, and as edits from a rerun and from the delta path. */
    const delivers = async (c: Postgres, values: string[]) => {
      await c.query("insert into t values (1, 1, $1)", [values[0]]);
      const live = await c.watch<{ id: number; s: string }>(text, [], { key: (r) => r.id });
      assert.deepEqual(live.data, await c.query(text));
      assert.equal(live.data[0]!.s, values[0]);
      for (let i = 0; i < 3; i++) {
        await c.query("insert into t values ($1, 1, $2)", [10 + i, values[(i + 1) % values.length]]);
        await c.query("update t set s = $1 where id = 1", [values[i % values.length]]);
        await live.sync();
        assert.deepEqual(live.data, await c.query(text));
      }
      // A rerun, off the delta path.
      const count = await c.watch<{ n: string; m: string }>("select count(*)::text as n, max(s) as m from t where owner = 1");
      await c.query("update t set s = $1 where id = 10", [`${values[0]}!`]);
      await count.sync();
      assert.deepEqual(count.data, await c.query("select count(*)::text as n, max(s) as m from t where owner = 1"));
      assert.equal(live.status, "live");
      assert.equal(live.repairCount, 0);
      assert.equal(count.repairCount, 0);
      await live.close();
      await count.close();
    };

    test("LATIN1: every result reaches the client, none repaired", { timeout: 30_000 }, () => encoded("kyber_test_latin1", "LATIN1", (c) => delivers(c, ["é", "plain", "Ünï çødé ñ"])));

    test("EUC_JP, whose characters are several bytes, and others in UTF-8", { timeout: 30_000 }, () => encoded("kyber_test_eucjp", "EUC_JP", (c) => delivers(c, ["日本語", "plain", "カナ"])));

    test("SQL_ASCII: what is UTF-8 is read as itself, and what is not is refused, since a client would read another value", { timeout: 30_000 }, () =>
      encoded("kyber_test_sqlascii", "SQL_ASCII", async (c) => {
        await delivers(c, ["é", "plain", "日本語"]);
        const live = await c.watch<{ id: number; s: string }>(text, [], { key: (r) => r.id });
        const reading = live[Symbol.asyncIterator]().next();
        await c.query(`update t set s = E'\\xE9' where id = 1`);
        await assert.rejects(reading, /invalid byte sequence for encoding "UTF8"/);
        assert.equal(live.status, "error");
        await assert.rejects(c.watch(text), /invalid byte sequence for encoding "UTF8"/);
      }),
    );
  });

  describe("a typed Standard Query, as query() does, refuses a result whose columns are not its own", () => {
    const typed = (names: string[]) =>
      ({
        "~standard": {
          version: 1,
          vendor: "test",
          query: {
            dialect: "postgres",
            text: "select * from typed order by id",
            encode: () => [],
            decode: (rows: readonly (readonly (string | null)[])[]) => rows.map((r) => Object.fromEntries(names.map((n, i) => [n, r[i]]))),
            columns: names.map((name) => ({ name, decode: (v: string) => v })),
            output: (rows: readonly Record<string, unknown>[]) => rows,
            key: ["id"],
            ordered: true,
          },
        },
      }) as unknown as StandardQueryV1<{}, Record<string, unknown>[], "postgres"> & { readonly "~standard": { readonly query: { readonly ordered: true } } };
    const changes: [string, string][] = [
      ["a column dropped", "alter table typed drop column a"],
      ["a column added", "alter table typed add column c text default 'C'"],
      ["a column renamed", "alter table typed rename column a to z"],
    ];
    for (const [name, ddl] of changes)
      test(name, async () => {
        await db.query("drop table if exists typed");
        await db.query("create table typed (id int primary key, a text, b text)");
        await db.query("insert into typed values (1, 'A', 'B')");
        const q = typed(["id", "a", "b"]);
        const live = await db.watch(q);
        assert.deepEqual(live.data, [{ id: "1", a: "A", b: "B" }]);
        const reading = live[Symbol.asyncIterator]().next();
        await db.query(ddl);
        const reason = /returned the columns .* where its query was typed for id, a, b: the database has changed/;
        await assert.rejects(reading, (e: Error) => e.name === "LiveError" && reason.test(e.message));
        assert.equal(live.status, "error");
        assert.deepEqual(live.data, [{ id: "1", a: "A", b: "B" }], "what it delivered last stands, and nothing misaligned followed");
        await assert.rejects(live.sync(), reason);
        await assert.rejects(db.query(q), reason);
        // Started on the changed table, it never resolves.
        await assert.rejects(db.watch(q), reason);
      });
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
        assert.equal(live.repairCount, 0);
        await live.close();
      });
  });
});
