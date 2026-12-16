// The statements kybersql sends again and again (the listener's kyber.next at every delivery, an
// await's kyber.next and kyber.position): named on their connections where the client prepares, and a
// live query that goes on when a named one stops fitting its connection. The first tests need no server;
// the rest make and drop a database of their own on the server KYBER_TEST_PG names, kyber_test_internal,
// and skip unless kyber is created in the test database.
import assert from "node:assert/strict";
import { after, afterEach, before, describe, test } from "node:test";
import postgres from "../src/index.ts";
import { execute, type PgHandle, type PgQuery } from "../src/client.ts";
import { faults, type LiveQuery } from "../src/live.ts";
import { Postgres } from "./reference/index.ts";
import { dropWithWorker, liveSkip, type Message, wire } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await liveSkip(url);
const db = url ? Object.assign(new URL(url), { pathname: "/kyber_test_internal" }).href : "";

/** A handle that answers each statement as `answer` says, and records the text and options of each. */
function fake(answer: (text: string, prepare: boolean) => unknown) {
  const sent: { text: string; prepare: boolean }[] = [];
  const h: PgHandle = {
    typed: (value) => value,
    batch: () => Promise.resolve(),
    unsafe(text, _args, options) {
      const prepare = options?.prepare === true;
      sent.push({ text, prepare });
      const r = answer(text, prepare);
      const p = (r instanceof Error ? Promise.reject(r) : Promise.resolve(Object.assign([["1"]], { columns: [], command: "SELECT", count: 1 }))) as PgQuery;
      return Object.assign(p, { values: () => p, parsers: () => p, cancel: () => Promise.resolve() });
    },
  };
  return { h, sent };
}

/** An error as the server reports it, with the fields postgres.js gives it. */
const refusal = (code: string, routine: string, where?: string) => Object.assign(new Error(`refused (${code})`), { code, routine, ...(where ? { where } : {}) });
const MISSING = () => refusal("26000", "FetchPreparedStatement");
const REFUSED = () => refusal("0A000", "RevalidateCachedQuery");

/** An internal statement run as `execute` runs one it names. */
const named = (h: PgHandle, statement: string) => execute(h, statement, [], false, true);

describe("execute, naming a statement", () => {
  test("names the statement it is asked to, and no other", async () => {
    const { h, sent } = fake(() => undefined);
    await named(h, "select 'named'");
    await execute(h, "select 'unnamed'", []);
    assert.deepEqual(sent, [
      { text: "select 'named'", prepare: true },
      { text: "select 'unnamed'", prepare: false },
    ]);
  });

  test("a statement the server no longer has runs again unnamed, and is named under its text at the next run", async () => {
    let missing = true;
    const { h, sent } = fake((_, prepare) => (prepare && missing ? ((missing = false), MISSING()) : undefined));
    const r = await named(h, "select 'missing'");
    assert.deepEqual(r.rows, [["1"]]);
    await named(h, "select 'missing'");
    assert.deepEqual(sent, [
      { text: "select 'missing'", prepare: true },
      { text: "select 'missing'", prepare: false },
      { text: "select 'missing'", prepare: true },
    ]);
  });

  test("a refused plan runs again unnamed, and its text is named afresh from then on, once for each text refused", async () => {
    // The plan of the text named first is refused at every run, as on a connection where postgres.js kept it.
    const { h, sent } = fake((text, prepare) => (prepare && text === "select 'refused'" ? REFUSED() : undefined));
    // Two runs in flight under the refused text count one refusal.
    const runs = await Promise.all([named(h, "select 'refused'"), named(h, "select 'refused'")]);
    assert.deepEqual(runs.map((r) => r.rows), [[["1"]], [["1"]]]);
    await named(h, "select 'refused'");
    assert.deepEqual(sent, [
      { text: "select 'refused'", prepare: true },
      { text: "select 'refused'", prepare: true },
      { text: "select 'refused'", prepare: false },
      { text: "select 'refused'", prepare: false },
      { text: "select 'refused'\n-- 1", prepare: true },
    ]);
  });

  test("any other error stands, and so does one from a statement nested in it", async () => {
    for (const e of [refusal("42883", "ParseFuncOrColumn"), refusal("0A000", "transformSelectStmt"), refusal("26000", "FetchPreparedStatement", "PL/pgSQL function f() line 1 at EXECUTE"), refusal("0A000", "RevalidateCachedQuery", "SQL statement \"select 1\"")]) {
      const { h, sent } = fake(() => e);
      await assert.rejects(named(h, "select 'stands'"), (x: Error) => x.message === e.message);
      assert.deepEqual(sent, [{ text: "select 'stands'", prepare: true }]);
    }
  });
});

/** The listener's own statement, as it sends it. */
const LISTEN = "select seq::text, sub::text, body from kyber.next($1, $2, $3, $4, null, $5::int8)";
/** kyber.next as the extension makes it, and the same with another row type: `body` as varchar. */
const NEXT = "kyber.next(bigint, bigint, integer, bigint, pg_lsn, bigint)";
const OTHER_ROW = `do $$ begin
  alter function ${NEXT} rename to next_original;
  create function kyber.next(channel bigint, after bigint, wait_ms integer, epoch bigint, until_lsn pg_lsn default null, for_sub bigint default null, out seq bigint, out sub bigint, out body varchar)
    returns setof record language sql
    as 'select seq, sub, body::varchar from kyber.next_original(channel, after, wait_ms, epoch, until_lsn, for_sub)';
end $$`;
/** Puts kyber.next back, where OTHER_ROW replaced it. */
const OWN_ROW = `do $$ begin
  if exists (select from pg_proc where proname = 'next_original') then
    drop function ${NEXT};
    alter function kyber.next_original(bigint, bigint, integer, bigint, pg_lsn, bigint) rename to next;
  end if;
end $$`;

/** The listener's connection, as a test sends statements on it: postgres.js sends one when it is awaited. */
type Conn = { unsafe(text: string, args?: unknown[], options?: { prepare?: boolean }): PromiseLike<unknown> };

interface Prepared {
  statement: string;
  generic_plans: number;
  custom_plans: number;
}

describe("the statements a live query repeats", { skip }, () => {
  const admin = new Postgres(url!, { max: 1 });
  const owner = new Postgres(db, { max: 1 });
  before(async () => {
    await dropWithWorker(admin, "kyber_test_internal");
    await admin.query("create database kyber_test_internal template template0");
    // Start with the first release so the live query spans the full update chain.
    await owner.query("create extension kyber version '0.1.0'");
    await owner.query("create table t (id int primary key, v int not null)");
    await owner.query("insert into t values (1, 0)");
  });
  after(async () => {
    faults.listener = undefined;
    await owner.end();
    await dropWithWorker(admin, "kyber_test_internal");
    await admin.end();
  });
  afterEach(() => {
    faults.listener = undefined;
    faults.proofWaitMs = undefined;
    faults.status = undefined;
  });

  /**
   * Runs `action` on the listener's own session, between two of its reads: the listener reads again once a
   * write reaches the live query, and the hook runs just before that read.
   */
  async function onListener<T>(live: LiveQuery<{ v: number }[]>, action: (conn: Conn) => Promise<T>): Promise<T> {
    let ran!: Promise<T>;
    const reached = new Promise<void>((resolve) => {
      faults.listener = async (conn) => {
        faults.listener = undefined;
        ran = action(conn as never);
        resolve();
        await ran.catch(() => {});
      };
    });
    await write(live);
    await reached;
    return ran;
  }

  /** A statement sent on the listener's connection behind the read just sent there, which postgres.js then does not rerun on a refusal. */
  const sendBehind = (conn: Conn) => conn.unsafe("select pg_sleep(0.01)", [], { prepare: false }).then(() => {});

  /** The listener's statements prepared on its session, read there unnamed. */
  const preparedOn = (live: LiveQuery<{ v: number }[]>) =>
    onListener(live, async (conn) =>
      [...((await conn.unsafe("select statement, generic_plans::int, custom_plans::int from pg_prepared_statements where not from_sql and starts_with(statement, $1) order by prepare_time", [LISTEN], { prepare: false })) as Prepared[])],
    );

  /**
   * The listener's statements prepared on its session, once the newest was prepared after the live query's first ten reads: a
   * read run again unnamed is followed by one named. One refused, left behind on the session, comes first.
   */
  async function namedAgain(live: LiveQuery<{ v: number }[]>): Promise<Prepared[]> {
    for (let i = 0; ; i++) {
      const prepared = await preparedOn(live);
      const newest = prepared.at(-1);
      if ((newest && newest.generic_plans + newest.custom_plans <= 6) || i === 3) return prepared;
    }
  }

  /** One write the live query reads, and its result once it has. */
  async function write(live: LiveQuery<{ v: number }[]>): Promise<void> {
    await owner.query("update t set v = v + 1 where id = 1");
    await live.sync({ timeout: 15_000 });
    const [{ v }] = (await owner.query<{ v: number }>("select v from t where id = 1")) as [{ v: number }];
    assert.deepEqual(live.data, [{ v }]);
  }

  /** A client and its live query on t's one row, read through `n` writes. */
  async function watched(options: Parameters<typeof postgres>[1] = {}, n = 10) {
    const sql = postgres(db, { max: 2, onnotice: () => {}, ...options });
    const live = (await sql`select v from t where id = 1`.watch()) as unknown as LiveQuery<{ v: number }[]>;
    for (let i = 0; i < n; i++) await write(live);
    return { sql, live, [Symbol.asyncDispose]: async () => (await live.close(), await sql.end()) };
  }

  test("the listener's kyber.next is prepared once on its connection, and planned generic after five runs", async () => {
    await using w = await watched();
    const prepared = await preparedOn(w.live);
    assert.equal(prepared.length, 1, JSON.stringify(prepared));
    const [{ statement, generic_plans, custom_plans }] = prepared as [Prepared];
    assert.equal(statement, LISTEN);
    // Postgres plans a prepared statement for its values five times, then keeps a generic plan where that costs no more: the listener's reads after the fifth are planned once.
    assert.equal(custom_plans, 5);
    assert.ok(generic_plans >= 5, `${generic_plans} generic plans`);
  });

  test("prepare: false, for a pooler, keeps it unnamed; prepareWrites: false does not", async () => {
    const cases = [
      { options: { prepare: false }, named: 0 },
      // The option is for a write whose parameters a migration retypes: kyber.next's are kyber's own, as a function's call is a read to it.
      { options: { prepareWrites: false }, named: 1 },
    ];
    for (const { options, named } of cases) {
      await using w = await watched(options, 3);
      assert.equal((await preparedOn(w.live)).length, named, JSON.stringify(options));
    }
  });

  test("an await's statements are described once on the connection they run on, then only bound and executed", async () => {
    // Every message the server sends, by connection: a statement named there is described at its first run alone.
    const capture = await wire(db);
    const sql = new Postgres(capture.url, { max: 1 });
    try {
      await using live = await sql.watch<{ v: number }>("select v from t where id = 1");
      let trips = 0;
      // An await asks the server at once, rather than waiting for the listener to bring a proof.
      faults.proofWaitMs = 0;
      faults.status = () => trips++;
      for (let i = 0; i < 6; i++) {
        await owner.query("update t set v = v + 1 where id = 1");
        // sync() waits for its subscription's position, at least once each.
        await live.sync();
        const [{ txid }] = (await owner.query<{ txid: string }>("insert into t values (100 + $1::int, 0) returning pg_current_xact_id()::text as txid", [i])) as [{ txid: string }];
        await live.awaitTxId(txid);
      }
      const described = (columns: string) => capture.sockets.flat().filter((m: Message) => m.type === "T" && m.cols!.join() === columns).length;
      assert.equal(described("seq,sub,body,goal"), 1, "sync()'s wait is described once");
      // awaitTxId() asks for the transaction's status and waits in one trip.
      assert.ok(trips > 0);
      assert.equal(described("status,seq,sub,body,goal"), 1, "awaitTxId()'s trip is described once");
    } finally {
      await owner.query("delete from t where id <> 1");
      await sql.end();
      await capture.close();
    }
  });

  for (const discard of ["discard all", "deallocate all"]) {
    test(`${discard} on the listener's session: the live query goes on, and the statement is prepared again`, async () => {
      await using w = await watched();
      await onListener(w.live, async (conn) => void (await conn.unsafe(discard, [], { prepare: false })));
      for (let i = 0; i < 3; i++) await write(w.live);
      const prepared = await preparedOn(w.live);
      assert.equal(prepared.length, 1, JSON.stringify(prepared));
      // Prepared anew after the discard: fewer runs than the live query's reads in all.
      assert.ok(prepared[0]!.generic_plans + prepared[0]!.custom_plans <= 6, JSON.stringify(prepared));
      assert.equal(w.live.status, "live");
    });
  }

  test("with a statement sent behind the read, which postgres.js does not rerun: the read runs again unnamed", async () => {
    await using w = await watched();
    // The listener's next read is sent just after the hook, and the statement behind it right after.
    let behind: PromiseLike<unknown> | undefined;
    await onListener(w.live, async (conn) => {
      await conn.unsafe("discard all", [], { prepare: false });
      setImmediate(() => (behind = sendBehind(conn)));
    });
    for (let i = 0; i < 3; i++) await write(w.live);
    await behind;
    assert.equal(w.live.status, "live");
    // The read after the one run again unnamed is named again, under its text.
    assert.deepEqual((await namedAgain(w.live)).map((p) => p.statement), [LISTEN]);
  });

  test("ALTER EXTENSION kyber UPDATE under a live query: it goes on, on the statement prepared before", async () => {
    await using w = await watched();
    await owner.query("alter extension kyber update");
    for (let i = 0; i < 3; i++) await write(w.live);
    const prepared = await preparedOn(w.live);
    assert.equal(prepared.length, 1);
    // The update leaves kyber.next in place, so every read used the same prepared statement.
    assert.ok(prepared[0]!.generic_plans + prepared[0]!.custom_plans >= 14, JSON.stringify(prepared));
    assert.equal(w.live.status, "live");
  });

  test("DROP and CREATE EXTENSION in one transaction under a live query: it goes on", async () => {
    await using w = await watched();
    await owner.transaction(async (tx) => {
      await tx.query("drop extension kyber");
      await tx.query("create extension kyber version '0.1.0'");
    });
    for (let i = 0; i < 3; i++) await write(w.live);
    assert.equal(w.live.status, "live");
    assert.equal((await preparedOn(w.live)).length, 1);
  });

  for (const pipelined of [false, true]) {
    test(`kyber.next dropped and made again with another row type${pipelined ? ", with a statement behind the read" : ""}: the live query goes on`, async () => {
      await using w = await watched();
      try {
        await owner.query(OTHER_ROW);
        if (pipelined) await onListener(w.live, async (conn) => void setImmediate(() => sendBehind(conn)));
        for (let i = 0; i < 3; i++) await write(w.live);
        assert.equal(w.live.status, "live");
        // Prepared again: under its text where postgres.js reran it, and named afresh, under a text that counts the refusal, where it could not.
        const prepared = await namedAgain(w.live);
        const newest = prepared.at(-1)!;
        assert.ok(newest.custom_plans + newest.generic_plans <= 6, JSON.stringify(prepared));
        if (pipelined) assert.match(newest.statement, /\n-- \d+$/);
        else assert.equal(newest.statement, LISTEN);
        await owner.query(OWN_ROW);
        for (let i = 0; i < 3; i++) await write(w.live);
        assert.equal(w.live.status, "live");
      } finally {
        await owner.query(OWN_ROW);
      }
    });
  }
});
