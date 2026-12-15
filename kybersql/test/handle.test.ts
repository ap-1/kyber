// What a live query's handle promises, whatever the query's decode does and whatever becomes of its connection. A database of its own, whose worker these tests restart.
import assert from "node:assert/strict";
import { once } from "node:events";
import { type AddressInfo, connect, createServer, type Socket } from "node:net";
import { after, before, describe, test } from "node:test";
import { type StandardQueryV1 } from "../src/index.ts";
import { Postgres } from "./reference/index.ts";
import { faults } from "../src/live.ts";
import { dropWithWorker, later, liveSkip, onRing, Reader, sameAsRun, sleep } from "./helpers.ts";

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

  test("status is live only while the result follows every commit: connecting from the worker's end until its result is made again", { timeout: 90_000 }, async () => {
    await db.query("create table st (id int primary key, v int not null)");
    await db.query("insert into st values (1, 0)");
    const live = await db.watch<{ id: number; v: number }>("select id, v from st order by id");
    assert.equal(live.status, "live");
    const ring = await onRing(db);
    const worker = async () => JSON.parse(((await db.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s).worker as number;
    const ended = await worker();
    // A transaction with an xid, open in another database, as the worker ends: the worker that takes its place has no slot until that transaction ends, however long it stays open, and runs nothing until then.
    let release!: () => void;
    let exited!: () => void;
    const held = new Promise<void>((resolve) => (release = resolve));
    const gone = new Promise<void>((resolve) => (exited = resolve));
    const open = admin.transaction(async (tx) => {
      await tx.query("select pg_current_xact_id()");
      // Waits for the worker to exit: an update sent before that would reach the worker that ends, and pass for its successor's.
      await db.query("select pg_terminate_backend((kyber.server()::json->>'worker')::int, 20000)");
      exited();
      await held;
    });
    await Promise.race([gone, open]);
    try {
      if (ring) {
        // On the commit ring a worker needs no slot, so the open transaction holds its successor back from nothing: it takes the live query, and the update reaches it while that transaction is still open.
        await db.query("update st set v = 1 where id = 1");
        await live.sync({ timeout: 20_000 });
        assert.deepEqual(live.data, [{ id: 1, v: 1 }]);
        assert.notEqual(await worker(), ended, "another worker made it");
        for (const until = Date.now() + 10_000; live.status !== "live" && Date.now() < until; ) await sleep(50);
        assert.equal(live.status, "live");
      } else {
        // The listener's wait in flight lasts five seconds at most, and its answer says the worker is another.
        for (const until = Date.now() + 20_000; live.status === "live" && Date.now() < until; ) await sleep(50);
        assert.equal(live.status, "connecting");
        await db.query("update st set v = 1 where id = 1");
        await sleep(1500);
        assert.deepEqual(live.data, [{ id: 1, v: 0 }], "no worker has run the query since");
        assert.equal(live.status, "connecting", "and its status says so");
      }
    } finally {
      release();
      await open;
    }
    await live.sync({ timeout: 60_000 });
    assert.equal(live.status, "live");
    assert.deepEqual(live.data, [{ id: 1, v: 1 }]);
    await live.close();
    await db.query("drop table st");
  });

  test("status is connecting while the listener has lost its connection, and live again once it reads", { timeout: 60_000 }, async () => {
    await db.query("create table sl (id int primary key)");
    const live = await db.watch<{ id: number }>("select id from sl order by id");
    let open!: () => void;
    const gate = new Promise<void>((resolve) => (open = resolve));
    const listener = "from pg_stat_activity where application_name = 'kybersql live' and datname = current_database()";
    try {
      // Its connection ends under a read, as a lost one does: only while a kyber.next runs there, in the one statement that looks for it. The listener also asks there once whether the server reads ahead, and a read can return between a look and an end: either would leave it nothing to fail. From then the listener stops before its next read, which it sends 200 ms after a read fails, so the time it has no connection lasts as long as the test holds it.
      for (const until = Date.now() + 10_000; (await db.query(`select pg_terminate_backend(pid) ${listener} and state = 'active' and query like '%kyber.next(%'`)).length === 0 && Date.now() < until; ) await sleep(20);
      faults.listen = () => gate;
      for (const until = Date.now() + 20_000; live.status === "live" && Date.now() < until; ) await sleep(20);
      assert.equal(live.status, "connecting");
    } finally {
      faults.listen = undefined;
      open();
    }
    await db.query("insert into sl values (1)");
    await live.sync();
    assert.deepEqual(live.data, [{ id: 1 }]);
    // sync() reads on a connection of its own: the listener's next answer, a moment later, is what says it follows again.
    const status = (): string => live.status;
    for (const until = Date.now() + 10_000; status() !== "live" && Date.now() < until; ) await sleep(20);
    assert.equal(status(), "live");
    await live.close();
    await db.query("drop table sl");
  });

  test("sync() and awaitTxId() wait out a server that refuses connections, as one in crash recovery does, within their timeout", { timeout: 60_000 }, async (t) => {
    // A proxy in front of the server: while it refuses, it has cut every connection it carried, and answers each new one as a server still in crash recovery does.
    const server = new URL(url!);
    const sockets = new Set<Socket>();
    let refusing = false;
    const recovering = (s: Socket) =>
      s.on("data", (b: Buffer) => {
        // An SSLRequest, declined: the startup message follows.
        if (b.length === 8 && b.readInt32BE(4) === 80877103) return void s.write("N");
        const fields = Buffer.from("SFATAL\0VFATAL\0C57P03\0Mthe database system is not yet accepting connections\0\0");
        const head = Buffer.alloc(5);
        head.write("E");
        head.writeInt32BE(fields.length + 4, 1);
        s.end(Buffer.concat([head, fields]));
      });
    const proxy = createServer({ noDelay: true }, (s) => {
      s.on("error", () => {});
      if (refusing) return void recovering(s);
      const up = connect({ port: Number(server.port || 5432), host: server.hostname || "127.0.0.1", noDelay: true });
      up.on("error", () => s.destroy());
      s.pipe(up).pipe(s);
      for (const x of [s, up]) {
        sockets.add(x);
        x.on("close", () => sockets.delete(x));
      }
    });
    proxy.listen(0, "127.0.0.1");
    await once(proxy, "listening");
    const via = new Postgres(Object.assign(new URL(dbUrl("kyber_test_handle")), { hostname: "127.0.0.1", port: String((proxy.address() as AddressInfo).port) }).href, { max: 4 });
    await db.query("create table sw (id int primary key)");
    const errors: unknown[] = [];
    const live = await via.watch<{ id: number }>("select id from sw order by id", [], { onError: (e) => errors.push(e) });
    try {
      refusing = true;
      for (const s of sockets) s.destroy();
      const [{ x }] = (await db.query<{ x: string }>("with i as (insert into sw values (1)) select pg_current_xact_id()::text as x")) as [{ x: string }];
      const outcome = (p: Promise<void>) => p.then(() => "resolved", (e: Error) => `rejected: ${e.message}`);
      const synced = outcome(live.sync({ timeout: 30_000 }));
      const awaited = outcome(live.awaitTxId(x, { timeout: 30_000 }));
      assert.equal(await Promise.race([synced, awaited, sleep(1500).then(() => "waiting")]), "waiting", "neither gives up while its timeout lasts");
      refusing = false;
      assert.equal(await synced, "resolved");
      assert.equal(await awaited, "resolved");
      assert.deepEqual(live.data, [{ id: 1 }]);
      assert.deepEqual(errors, []);
      // Past its timeout, the wait ends with the reason.
      refusing = true;
      for (const s of sockets) s.destroy();
      await db.query("insert into sw values (2)");
      await assert.rejects(live.sync({ timeout: 1000 }), /did not catch up within 1000 ms.*not yet accepting connections/);
      // The deadline passes after a refusal's retry was admitted but before it can ask again.
      let refusal: unknown;
      const now = Date.now;
      const clock = t.mock.method(Date, "now", now);
      try {
        faults.retry = (cause, timeout) => {
          if (timeout !== 10_000 || (cause as { code?: string }).code !== "57P03") return;
          refusal = cause;
          clock.mock.mockImplementation(() => now() + timeout);
        };
        await assert.rejects(live.sync({ timeout: 10_000 }), (e: Error) => {
          assert.ok(refusal);
          assert.equal(e.cause, refusal);
          assert.match(e.message, /did not catch up within 10000 ms.*not yet accepting connections/);
          return true;
        });
      } finally {
        faults.retry = undefined;
        clock.mock.restore();
      }
      refusing = false;
      await live.sync();
      assert.deepEqual(live.data, [{ id: 1 }, { id: 2 }]);
    } finally {
      refusing = false;
      await live.close();
      await via.end();
      proxy.close();
      await db.query("drop table sw");
    }
  });

  test("an identity's role is the same role for a live query as for a query: its exact name", { timeout: 60_000 }, async () => {
    const roles = ["kyber_as_case", '"Kyber_As_Case"', '"kyber.as"'];
    const clean = async () => {
      // The role named for a number is another each run: found as the one of that kind this test's login is a member of.
      const numbered = await admin.query<{ rolname: string }>("select r.rolname from pg_auth_members m join pg_roles r on r.oid = m.roleid join pg_roles g on g.oid = m.member where g.rolname = 'kyber_as_login' and r.rolname ~ '^[0-9]+$'");
      for (const r of [...roles, ...numbered.map((n) => `"${n.rolname}"`), "kyber_as_login"]) await admin.query(`drop role if exists ${r}`);
    };
    await clean();
    await admin.query("create role kyber_as_login login");
    for (const r of roles) {
      await admin.query(`create role ${r}`);
      await admin.query(`grant ${r} to kyber_as_login`);
    }
    // A role whose name is another role's number: regrole reads a number as the role of that number.
    const [{ oid }] = (await admin.query<{ oid: string }>("select oid::text from pg_roles where rolname = 'kyber_as_case'")) as [{ oid: string }];
    await admin.query(`create role "${oid}"`);
    await admin.query(`grant "${oid}" to kyber_as_login`);
    const [{ oid: other }] = (await admin.query<{ oid: string }>("select oid::text from pg_roles where rolname = 'Kyber_As_Case'")) as [{ oid: string }];
    await db.query("create table who (id int primary key)");
    await db.query("insert into who values (1)");
    await db.query("grant select on who to public");
    const client = new Postgres(Object.assign(new URL(dbUrl("kyber_test_handle")), { username: "kyber_as_login" }).href, { max: 3 });
    const text = "select id, current_user::text as ran_as from who order by id";
    type Ran = { ran_as?: string; refused?: true };
    const ran = (rows: Promise<readonly { ran_as: string }[]>): Promise<Ran> => rows.then((r) => ({ ran_as: r[0]!.ran_as }), () => ({ refused: true as const }));
    try {
      // Each name, and whom both must run as; undefined where both must refuse it.
      const names: [string, string | undefined][] = [
        ["kyber_as_case", "kyber_as_case"],
        ["Kyber_As_Case", "Kyber_As_Case"],
        ["KYBER_AS_CASE", undefined],
        ["kyber_as_case ", undefined],
        ['"Kyber_As_Case"', undefined],
        ["kyber.as", "kyber.as"],
        [oid, oid],
        [other, undefined],
        ["-", undefined],
        ["none", "kyber_as_login"],
      ];
      for (const [role, want] of names) {
        const as = client.as({ role });
        const queried = await ran(as.query<{ ran_as: string }>(text));
        const watched = await ran(as.watch<{ ran_as: string }>(text).then(async (live) => {
          const rows = [...live.data];
          await live.close();
          return rows;
        }));
        assert.deepEqual(watched, queried, `as ${JSON.stringify(role)}, a live query and a query`);
        assert.deepEqual(queried, want === undefined ? { refused: true } : { ran_as: want }, `as ${JSON.stringify(role)}`);
      }
    } finally {
      await client.end();
      await db.query("drop table who");
      await clean();
    }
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
      const reading = later(live[Symbol.asyncIterator]().next());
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
        assert.equal((w.errors[0] as { code?: unknown }).code, "42P01");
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
    await sameAsRun(live.data, db, text);
    assert.deepEqual(live.data, [{ id: 1, a: [5, 6], b: 7n, j: { x: 1 }, m: ["up"] }]);
    await db.query(`insert into doms values (2, '{8}', 9, '[]', '{}')`);
    await live.sync();
    await sameAsRun(live.data, db, text);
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
      await sameAsRun(live.data, c, text);
      assert.equal(live.data[0]!.s, values[0]);
      for (let i = 0; i < 3; i++) {
        await c.query("insert into t values ($1, 1, $2)", [10 + i, values[(i + 1) % values.length]]);
        await c.query("update t set s = $1 where id = 1", [values[i % values.length]]);
        await live.sync();
        await sameAsRun(live.data, c, text);
      }
      // A rerun, off the delta path.
      const count = await c.watch<{ n: string; m: string }>("select count(*)::text as n, max(s) as m from t where owner = 1");
      await c.query("update t set s = $1 where id = 10", [`${values[0]}!`]);
      await count.sync();
      await sameAsRun(count.data, c, "select count(*)::text as n, max(s) as m from t where owner = 1");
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
        const reading = later(live[Symbol.asyncIterator]().next());
        await c.query(`update t set s = E'\\xE9' where id = 1`);
        // The order that flaked in CI, every time: the live query ends before its reader is awaited.
        for (const until = Date.now() + 10_000; live.status !== "error" && Date.now() < until; ) await sleep(5);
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
        const reading = later(live[Symbol.asyncIterator]().next());
        await db.query(ddl);
        // As above: ended before its reader is awaited.
        for (const until = Date.now() + 10_000; live.status !== "error" && Date.now() < until; ) await sleep(5);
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

  describe("a handler of the caller's that throws", () => {
    before(async () => {
      await db.query("create table thrown (id int primary key, v int not null)");
    });
    // An uncaught exception or an unhandled rejection ends a Node process: with either, this file would not finish.
    const rows = async (sql: string) => (await db.query<{ id: number }>(sql)).map((r) => r.id);
    const bug = new Error("a bug in the caller's handler");

    for (const [name, handler] of [
      ["throws", () => { throw bug; }],
      ["returns a promise that rejects", async () => { throw bug; }],
    ] as [string, () => unknown][])
      test(`a handler that ${name} ends the live query with it: onError and a reader hear of it, and the process goes on`, async () => {
        await db.query("truncate thrown");
        const errors: unknown[] = [];
        const added: number[] = [];
        const live = await db.watch<{ id: number; v: number }>("select id, v from thrown order by id", [], {
          key: (r) => r.id,
          onAdded: (e) => {
            added.push(e.row.id);
            return handler() as void;
          },
          onError: (e) => errors.push(e),
        });
        const reader = live[Symbol.asyncIterator]();
        await db.query("insert into thrown values (1, 0), (2, 0)");
        await assert.rejects(live.sync(), (e) => e === bug);
        // A reader has the batch whose handler threw, and then what it threw.
        assert.deepEqual([(await reader.next()).value?.kind, (await reader.next()).value?.kind], ["added", "added"]);
        await assert.rejects(reader.next(), (e) => e === bug);
        assert.equal(live.status, "error");
        assert.deepEqual(errors, [bug]);
        // The handler that throws is not called for the rest of its batch; a promise rejects after the batch is out.
        assert.deepEqual(added, name === "throws" ? [1] : [1, 2]);
        assert.deepEqual(await rows("select id from thrown order by id"), [1, 2]);
        // The client's other live queries go on.
        const other = await db.watch<{ id: number }>("select id from thrown order by id");
        await db.query("insert into thrown values (3, 0)");
        await other.sync();
        assert.deepEqual(other.data.map((r) => r.id), [1, 2, 3]);
        await other.close();
      });

    test("with no onError and no reader, what a handler throws is a process warning", async () => {
      await db.query("truncate thrown");
      const warnings: Error[] = [];
      const warned = (w: Error) => warnings.push(w);
      process.on("warning", warned);
      try {
        const live = await db.watch<{ id: number }>("select id from thrown order by id", [], { onValue: () => { throw bug; } });
        await db.query("insert into thrown values (1, 0)");
        await assert.rejects(live.sync(), (e) => e === bug);
        for (let i = 0; i < 50 && warnings.length === 0; i++) await sleep(20);
        assert.deepEqual(warnings.map((w) => [w.name, w.message]), [["KyberWarning", "A live query ended: a bug in the caller's handler"]]);
      } finally {
        process.off("warning", warned);
      }
    });

    test("what onError itself throws is a process warning", async () => {
      await db.query("truncate thrown");
      const warnings: Error[] = [];
      const warned = (w: Error) => warnings.push(w);
      process.on("warning", warned);
      try {
        const live = await db.watch<{ id: number }>("select id from thrown order by id", [], {
          onValue: () => { throw bug; },
          onError: () => { throw new Error("and one in onError"); },
        });
        await db.query("insert into thrown values (1, 0)");
        await assert.rejects(live.sync(), (e) => e === bug);
        for (let i = 0; i < 50 && warnings.length === 0; i++) await sleep(20);
        assert.deepEqual(warnings.map((w) => [w.name, w.message]), [["KyberWarning", "A live query's onError threw: and one in onError"]]);
      } finally {
        process.off("warning", warned);
      }
    });

    test("a handler that closes the live query gets nothing more of its batch, and the handle says closed", async () => {
      await db.query("truncate thrown");
      const added: number[] = [];
      const live = await db.watch<{ id: number }>("select id from thrown order by id", [], {
        key: (r) => r.id,
        onAdded: (e) => {
          added.push(e.row.id);
          void live.close();
        },
      });
      await db.query("insert into thrown values (1, 0), (2, 0), (3, 0)");
      for (let i = 0; i < 100 && added.length === 0; i++) await sleep(20);
      await sleep(100);
      assert.deepEqual(added, [1]);
      assert.equal(live.status, "closed");
    });
  });

  test("a row that moves in a keyed list is one changed event, however many rows it passes", async () => {
    await db.query("create table moved (id int primary key, pos int not null)");
    await db.query("insert into moved select g, g from generate_series(1, 500) g");
    const live = await db.watch<{ id: number; pos: number }>("select id, pos from moved order by pos, id", [], { key: (r) => r.id });
    const reader = new Reader(live);
    await reader.next(); // the first result
    await db.query("update moved set pos = 1000 where id = 1");
    const toEnd = await reader.next();
    assert.deepEqual(toEnd.events.map((e) => [e.kind, (e as { oldIndex: number }).oldIndex, (e as { newIndex: number }).newIndex, (e as { row: { id: number } }).row.id]), [["changed", 0, 499, 1]]);
    await db.query("update moved set pos = 0 where id = 500");
    const toFront = await reader.next();
    assert.deepEqual(toFront.events.map((e) => [e.kind, (e as { oldIndex: number }).oldIndex, (e as { newIndex: number }).newIndex, (e as { row: { id: number } }).row.id]), [["changed", 498, 0, 500]]);
    await live.sync();
    await sameAsRun(live.data, db, "select id, pos from moved order by pos, id");
    await live.close();
  });
});
