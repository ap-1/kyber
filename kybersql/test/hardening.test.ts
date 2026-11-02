// What established Postgres clients test that a hand-written client tends to get wrong, each
// pinned through kybersql's own API: connecting, TLS, authentication, transactions on a shared
// pool, COPY, ending, large values, server errors, parameters and URLs. Some run against a server
// that misbehaves on purpose (fake-server.ts); the rest against KYBER_TEST_PG.
import assert from "node:assert/strict";
import { chmodSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import net from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { after, before, describe, test } from "node:test";
import { ConnectionError, Postgres, PostgresError } from "../src/index.ts";
import { auth, certificates, error, fakeServer, ready } from "./fake-server.ts";

const url = process.env.KYBER_TEST_PG;
const skip = url ? false : "KYBER_TEST_PG names no test database";
const port = url ? Number(new URL(url).port) : 0;

/** How long `p` takes to settle, and how. */
async function timed(p: PromiseLike<unknown>): Promise<{ ms: number; error: unknown }> {
  const t = performance.now();
  try {
    await p;
    return { ms: performance.now() - t, error: undefined };
  } catch (e) {
    return { ms: performance.now() - t, error: e };
  }
}

/** A port nothing listens on. */
async function deadPort(): Promise<number> {
  const s = net.createServer();
  await new Promise<void>((r) => s.listen(0, "127.0.0.1", r));
  const p = (s.address() as net.AddressInfo).port;
  await new Promise((r) => s.close(r));
  return p;
}

describe("connecting has a deadline", () => {
  test("a server that accepts the socket and never answers times out (sslmode disable, and prefer's SSL request)", async () => {
    const server = await fakeServer(() => new Promise(() => {}));
    try {
      for (const ssl of ["disable", "prefer"] as const) {
        const sql = new Postgres({ host: "127.0.0.1", port: server.port, user: "u", database: "d", ssl, connectTimeoutMs: 300, max: 1 });
        const { ms, error: e } = await timed(sql`select 1`);
        assert.ok(e instanceof ConnectionError && e.code === "CONNECT_TIMEOUT", `${ssl}: ${e}`);
        assert.ok(ms < 2000, `${ssl}: took ${ms} ms`);
        await sql.end();
      }
    } finally {
      await server.close();
    }
  });

  test("a TLS handshake that stalls times out", async () => {
    const server = await fakeServer(async (peer) => {
      await peer.next(); // the SSL request
      peer.write(Buffer.from("S")); // and then nothing
      await new Promise(() => {});
    });
    try {
      const sql = new Postgres({ host: "127.0.0.1", port: server.port, user: "u", database: "d", ssl: "require", connectTimeoutMs: 300, max: 1 });
      const { ms, error: e } = await timed(sql`select 1`);
      assert.ok(e instanceof ConnectionError && e.code === "CONNECT_TIMEOUT", String(e));
      assert.ok(ms < 2000);
      await sql.end();
    } finally {
      await server.close();
    }
  });
});

describe("TLS", () => {
  const certs = certificates();
  after(() => certs.cleanup());

  /** A server whose certificate is `which`, that refuses every login once TLS is up: reaching it means the handshake passed. */
  const tlsServer = (which: { key: Buffer; cert: Buffer }) =>
    fakeServer(async (peer) => {
      await peer.next();
      await peer.startTls(which.key, which.cert);
      await peer.next(); // the startup message, over TLS
      peer.write(error("FATAL", "28000", "reached over TLS"));
      peer.end();
    });
  const reached = (e: unknown) => e instanceof PostgresError && e.message === "reached over TLS";

  test("verify-full checks an IP address against the certificate's IP addresses, and sslrootcert in the URL is the CA", async () => {
    const good = await tlsServer(certs.ip);
    const wrong = await tlsServer(certs.name);
    try {
      const at = (p: number, mode: string) => new Postgres(`postgres://u@127.0.0.1:${p}/d?sslmode=${mode}&sslrootcert=${encodeURIComponent(certs.caPath)}`, { max: 1 });
      let sql = at(good.port, "verify-full");
      assert.ok(reached((await timed(sql`select 1`)).error));
      await sql.end();
      // A certificate for localhost alone does not pass for 127.0.0.1.
      sql = at(wrong.port, "verify-full");
      const e = (await timed(sql`select 1`)).error as { code?: string; cause?: { code?: string } };
      assert.ok(!reached(e) && /ALTNAME|IP/.test(`${e?.code} ${e?.cause?.code} ${e}`), String(e));
      await sql.end();
      // verify-ca checks the chain, not the name.
      sql = at(wrong.port, "verify-ca");
      assert.ok(reached((await timed(sql`select 1`)).error));
      await sql.end();
    } finally {
      await good.close();
      await wrong.close();
    }
  });

  test("verify-full refuses a certificate from an unknown CA, and require takes it unverified", async () => {
    const server = await tlsServer(certs.ip);
    try {
      let sql = new Postgres({ host: "127.0.0.1", port: server.port, user: "u", database: "d", ssl: "verify-full", max: 1 });
      const e = (await timed(sql`select 1`)).error;
      assert.ok(!reached(e) && /certificate/i.test(String(e)), String(e));
      await sql.end();
      sql = new Postgres({ host: "127.0.0.1", port: server.port, user: "u", database: "d", ssl: "require", max: 1 });
      assert.ok(reached((await timed(sql`select 1`)).error));
      await sql.end();
    } finally {
      await server.close();
    }
  });
});

describe("authentication can not be skipped", () => {
  test("a server that ends SCRAM without proving it knows the password is refused", async () => {
    const server = await fakeServer(async (peer) => {
      await peer.next();
      peer.write(auth(10, Buffer.from("SCRAM-SHA-256\0\0")));
      await peer.next(); // the client's first message
      peer.write(Buffer.concat([auth(0), ready()]));
      await peer.next();
    });
    try {
      const sql = new Postgres({ host: "127.0.0.1", port: server.port, user: "u", password: "secret", database: "d", ssl: "disable", max: 1 });
      const e = (await timed(sql`select 1`)).error as { code?: string };
      assert.equal(e?.code, "SASL_SIGNATURE_MISMATCH", String(e));
      await sql.end();
    } finally {
      await server.close();
    }
  });

  test("ReadyForQuery before any authentication is refused", async () => {
    const server = await fakeServer(async (peer) => {
      await peer.next();
      peer.write(ready());
      await peer.next();
    });
    try {
      const sql = new Postgres({ host: "127.0.0.1", port: server.port, user: "u", database: "d", ssl: "disable", max: 1 });
      const e = (await timed(sql`select 1`)).error as { code?: string };
      assert.equal(e?.code, "AUTHENTICATION_INCOMPLETE", String(e));
      await sql.end();
    } finally {
      await server.close();
    }
  });

  test("with channel_binding=require, a switch to a cleartext request gets no password", async () => {
    let sent = "";
    const server = await fakeServer(async (peer) => {
      await peer.next();
      peer.write(auth(3));
      const m = await peer.next();
      sent = m.body.toString();
    });
    try {
      const sql = new Postgres(`postgres://u:secret@127.0.0.1:${server.port}/d?sslmode=disable&channel_binding=require`, { max: 1 });
      const e = (await timed(sql`select 1`)).error as { code?: string };
      assert.equal(e?.code, "CHANNEL_BINDING_REQUIRED", String(e));
      assert.ok(!sent.includes("secret"));
      await sql.end();
    } finally {
      await server.close();
    }
  });
});

describe("the client against a server", { skip }, () => {
  const sql = new Postgres(url!, { max: 4 });
  const admin = new Postgres(url!, { max: 1 });
  before(async () => {
    await sql`drop table if exists hard_t`;
    await sql`create table hard_t (id int primary key, v text)`;
  });
  after(async () => {
    await sql`drop table if exists hard_t`;
    await sql.end();
    await admin.end();
  });

  test("channel_binding=require is refused on a connection without TLS, before the password is used", async () => {
    const c = new Postgres(`postgres://kyber_scram:secret@127.0.0.1:${port}/postgres?sslmode=disable&channel_binding=require`, { max: 1 });
    const e = (await timed(c`select 1`)).error as { code?: string };
    assert.equal(e?.code, "CHANNEL_BINDING_REQUIRED", String(e));
    await c.end();
  });

  test("a NUL in a startup parameter is refused, never a second parameter", async () => {
    for (const o of [{ database: "postgres\0user\0kyber_md5" }, { applicationName: "app\0user\0kyber_md5" }, { connection: { search_path: "public\0user\0kyber_md5" } }]) {
      const c = new Postgres(url!, { max: 1, ...o });
      const e = (await timed(c`select current_user`)).error as { code?: string };
      assert.equal(e?.code, "NUL_CHARACTER", `${JSON.stringify(o)}: ${e}`);
      await c.end();
    }
  });

  test("BEGIN on the shared pool is rolled back and refused, and the statements behind it get their own answers", async () => {
    const begin = sql`begin`;
    const insert = sql`insert into hard_t values (1, 'after begin')`;
    const e = (await timed(begin)).error as { code?: string };
    assert.equal(e?.code, "UNSAFE_TRANSACTION", String(e));
    await insert.catch(() => {});
    // Committed on its own, whichever connection it took: another client sees it.
    assert.deepEqual(await admin`select v from hard_t where id = 1`, [{ v: "after begin" }]);
    // No connection of the pool is left in a transaction.
    const pids = await Promise.all(Array.from({ length: 8 }, () => sql<{ pid: number }[]>`select pg_backend_pid() as pid`.then((r) => r[0]!.pid)));
    assert.deepEqual(await admin`select count(*)::int4 as n from pg_stat_activity where pid = any(${[...new Set(pids)]}::int4[]) and state like 'idle in transaction%'`, [{ n: 0 }]);
  });

  test("a transaction's handle refuses statements once its transaction has ended", async () => {
    let saved: ((s: TemplateStringsArray, ...v: unknown[]) => PromiseLike<unknown>) | undefined;
    await sql.transaction(async (tx) => {
      saved = tx;
      await tx`select 1`;
    });
    const e = (await timed(saved!`select 1`)).error as { code?: string };
    assert.equal(e?.code, "UNSAFE_TRANSACTION", String(e));
  });

  test("a serialization failure at COMMIT rejects the transaction with the server's error", async () => {
    await sql`insert into hard_t values (50, 'a') on conflict (id) do update set v = 'a'`;
    const other = new Postgres(url!, { max: 1 });
    try {
      const outcome = await timed(
        sql.transaction(
          async (tx) => {
            await tx`select v from hard_t where id = 50`;
            await other`update hard_t set v = 'b' where id = 50`;
            await tx`update hard_t set v = 'c' where id = 50`;
          },
          { isolationLevel: "Serializable" },
        ),
      );
      assert.ok(outcome.error instanceof PostgresError && outcome.error.code === "40001", String(outcome.error));
    } finally {
      await other.end();
    }
  });

  test("COPY through a statement is refused cleanly, and the connection goes on", async () => {
    const c = new Postgres(url!, { max: 1 });
    try {
      const into = c`copy hard_t from stdin`;
      const queued = c`select 41 + 1 as n`;
      assert.ok((await timed(into)).error instanceof TypeError);
      assert.deepEqual(await queued, [{ n: 42 }]);
      assert.ok((await timed(c`copy (select 1) to stdout`)).error instanceof TypeError);
      assert.deepEqual(await c`select 2 as n`, [{ n: 2 }]);
      // Inside a transaction it fails the transaction, which rolls back.
      await assert.rejects(
        c.transaction(async (tx) => {
          await tx`insert into hard_t values (60, 'copy')`;
          await tx`copy hard_t from stdin`;
        }),
      );
      assert.deepEqual(await c`select v from hard_t where id = 60`, []);
    } finally {
      await c.end();
    }
  });

  test("end() lets the statements and the transaction already sent finish", async () => {
    const c = new Postgres(url!, { max: 2 });
    // A statement written by hand is sent when it is awaited: then() sends it now.
    const slow = c`select pg_sleep(0.3)::text as slept, 1 as one`.then((rows) => rows);
    const tx = c.transaction(async (t) => {
      await t`insert into hard_t values (70, 'during end')`;
      await new Promise((r) => setTimeout(r, 100));
      await t`update hard_t set v = 'committed' where id = 70`;
      return "done";
    });
    await new Promise((r) => setTimeout(r, 20));
    await c.end();
    assert.deepEqual(await slow, [{ slept: "", one: 1 }]);
    assert.equal(await tx, "done");
    assert.deepEqual(await sql`select v from hard_t where id = 70`, [{ v: "committed" }]);
    await assert.rejects(async () => await c`select 1`, ConnectionError);
  });

  test("a 64 MiB value arrives whole, in linear time", async () => {
    const { ms } = await timed(
      (async () => {
        const [row] = await sql<{ n: number; big: string }[]>`select repeat('x', 64 * 1024 * 1024) as big`;
        assert.equal(row!.big.length, 64 * 1024 * 1024);
      })(),
    );
    assert.ok(ms < 5000, `took ${ms} ms`);
  });

  test("statement_timeout as a connection setting cancels a statement, and the connection goes on", async () => {
    const c = new Postgres(url!, { max: 1, connection: { statement_timeout: "100" } });
    try {
      const e = (await timed(c`select pg_sleep(2)`)).error;
      assert.ok(e instanceof PostgresError && e.code === "57014", String(e));
      assert.deepEqual(await c`select 1 as one`, [{ one: 1 }]);
    } finally {
      await c.end();
    }
  });

  test("a backend terminated in the middle of a statement rejects with the server's FATAL, and the client connects again", async () => {
    const c = new Postgres(url!, { max: 1 });
    try {
      const [{ pid }] = (await c<{ pid: number }[]>`select pg_backend_pid() as pid`) as [{ pid: number }];
      const running = c`select pg_sleep(5)`;
      await new Promise((r) => setTimeout(r, 100));
      await admin`select pg_terminate_backend(${pid})`;
      const e = (await timed(running)).error;
      assert.ok(e instanceof PostgresError && e.code === "57P01", String(e));
      assert.deepEqual(await c`select 1 as one`, [{ one: 1 }]);
    } finally {
      await c.end();
    }
  });

  test("a quick statement does not wait behind a slow one on a busy pool", async () => {
    const c = new Postgres(url!, { max: 2 });
    try {
      await Promise.all([c`select pg_sleep(0.3)`, c`select 1`]); // both connections open, the slow statement's cost learned
      const slow = c`select pg_sleep(0.3)`;
      const { ms } = await timed(c`select 1`);
      assert.ok(ms < 200, `the quick statement took ${ms} ms`);
      await slow;
    } finally {
      await c.end();
    }
  });

  test("a server error's stack runs through the caller", async () => {
    async function callerOfTheFailingStatement() {
      await sql`select 1/0`;
    }
    const e = (await timed(callerOfTheFailingStatement())).error as Error;
    assert.ok(e instanceof PostgresError);
    assert.match(e.stack ?? "", /callerOfTheFailingStatement/);
  });

  test("a value that cannot be bound rejects, rather than throwing where it is written", async () => {
    const pending = sql`select ${{ big: 1n }}::jsonb`;
    await assert.rejects(async () => await pending, TypeError);
    await assert.rejects(async () => await sql`select ${new Date("nope")}::timestamptz`, TypeError);
    await assert.rejects(async () => await sql`select ${new Int32Array([1, 2])}::bytea`, TypeError);
    const [row] = await sql<{ b: Uint8Array }[]>`select ${new Uint8Array([7, 8]).buffer}::bytea as b`;
    assert.deepEqual(row!.b, new Uint8Array([7, 8]));
  });

  test("past 65,534 parameters a statement is refused before it is sent, and the client goes on", async () => {
    const values = Array.from({ length: 65535 }, (_, i) => i);
    const e = (await timed(sql.query(`select ${values.map((_, i) => `$${i + 1}::int4`).join(" + ")} as n`, values))).error as { code?: string };
    assert.equal(e?.code, "MAX_PARAMETERS_EXCEEDED", String(e));
    assert.deepEqual(await sql`select 3 as n`, [{ n: 3 }]);
  });

  test("a statement prepared before its table changed runs again with the table's new columns", async () => {
    await sql`drop table if exists hard_plan`;
    await sql`create table hard_plan (a int)`;
    await sql`insert into hard_plan values (1)`;
    for (let i = 0; i < 3; i++) assert.deepEqual(await sql`select * from hard_plan`, [{ a: 1 }]);
    await sql`alter table hard_plan add column b text default 'new'`;
    assert.deepEqual(await sql`select * from hard_plan`, [{ a: 1, b: "new" }]);
    await sql`drop table hard_plan`;
  });

  test("several statements in one text are refused with the server's error, and the client goes on", async () => {
    const e = (await timed(sql.unsafe("select 1; select 2"))).error;
    assert.ok(e instanceof PostgresError && e.code === "42601", String(e));
    assert.deepEqual(await sql`select 4 as n`, [{ n: 4 }]);
  });

  test("a notice reaches onnotice with its fields by their codes", async () => {
    const notices: Record<string, string>[] = [];
    const c = new Postgres(url!, { max: 1, onnotice: (n) => notices.push(n) });
    try {
      await c`do $$ begin raise notice 'hello %', 'there'; end $$`;
      assert.equal(notices[0]?.M, "hello there");
      assert.equal(notices[0]?.C, "00000");
    } finally {
      await c.end();
    }
  });

  test("a URL with several hosts tries them in order", async () => {
    const dead = await deadPort();
    const c = new Postgres(`postgres://postgres@127.0.0.1:${dead},127.0.0.1:${port}/postgres?sslmode=disable`, { max: 1 });
    try {
      assert.deepEqual(await c`select 1 as one`, [{ one: 1 }]);
    } finally {
      await c.end();
    }
  });

  test("target_session_attrs picks the kind of server, and refuses when none fits", async () => {
    let c = new Postgres(`postgres://postgres@127.0.0.1:${port}/postgres?target_session_attrs=read-write`, { max: 1 });
    assert.deepEqual(await c`select 1 as one`, [{ one: 1 }]);
    await c.end();
    c = new Postgres(`postgres://postgres@127.0.0.1:${port}/postgres?target_session_attrs=standby&connect_timeout=2`, { max: 1 });
    assert.ok((await timed(c`select 1`)).error instanceof ConnectionError);
    await c.end();
  });

  test("libpq's client-side keywords in a URL are not sent to the server", async () => {
    const c = new Postgres(`postgres://postgres@127.0.0.1:${port}/postgres?fallback_application_name=x&keepalives=1&keepalives_idle=30&gssencmode=disable&sslmode=disable`, { max: 1 });
    try {
      assert.deepEqual(await c`select 1 as one`, [{ one: 1 }]);
    } finally {
      await c.end();
    }
  });

  test("an invalid URL's error does not carry its password", () => {
    assert.throws(
      () => new Postgres("postgres://u:hunter2@[bad/d"),
      (e: Error) => !String(e.message).includes("hunter2") && !JSON.stringify(e).includes("hunter2") && !("input" in e),
    );
  });

  test("the password file is read when no password is given", async () => {
    const dir = mkdtempSync(join(tmpdir(), "kybersql-pgpass-"));
    const file = join(dir, "pgpass");
    writeFileSync(file, `127.0.0.1:${port}:*:kyber_scram:secret\n`);
    chmodSync(file, 0o600);
    const saved = process.env.PGPASSFILE;
    process.env.PGPASSFILE = file;
    try {
      const c = new Postgres(`postgres://kyber_scram@127.0.0.1:${port}/postgres`, { max: 1 });
      assert.deepEqual(await c`select current_user as u`, [{ u: "kyber_scram" }]);
      await c.end();
    } finally {
      if (saved === undefined) delete process.env.PGPASSFILE;
      else process.env.PGPASSFILE = saved;
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("a DateStyle set inside a transaction leaves a timestamp its text, never a wrong instant", async () => {
    const [row] = await sql.transaction(async (tx) => {
      await tx`set local datestyle = 'SQL, DMY'`;
      return tx<{ at: string }[]>`select timestamptz '2026-10-22 14:46:00+00' as at`;
    });
    assert.ok(!/Z$/.test(row!.at) || row!.at === "2026-10-22T14:46:00Z", row!.at);
  });
});

describe("types a database creates", { skip }, () => {
  const db = url ? Object.assign(new URL(url), { pathname: "/kyber_test_types" }).href : "";
  const admin = new Postgres(url!, { max: 1 });
  let sql: Postgres;
  let vector = false;
  before(async () => {
    await admin.unsafe("drop database if exists kyber_test_types with (force)");
    await admin.unsafe("create database kyber_test_types");
    sql = new Postgres(db, { max: 2 });
    await sql`create extension hstore`;
    vector = (await sql`select 1 from pg_available_extensions where name = 'vector'`).length > 0;
    if (vector) await sql`create extension vector`;
    await sql`create type mood as enum ('happy', 'sad')`;
    await sql`create domain big as int8`;
    await sql`create domain positive as int4 check (value > 0)`;
  });
  after(async () => {
    await sql?.end();
    await admin.unsafe("drop database if exists kyber_test_types with (force)");
    await admin.end();
  });

  test("an enum's and a domain's arrays are arrays, hstore an object, a domain its base type's value", async () => {
    const [row] = await sql<Record<string, unknown>[]>`
      select array['happy', 'sad']::mood[] as moods, 'happy'::mood as mood, array[1, 2]::big[] as bigs, 7::big as one_big,
             3::positive as pos, array[3]::positive[] as poss, 'a=>1, "b c"=>NULL'::hstore as h, array['a=>1']::hstore[] as hs`;
    assert.deepEqual(row, {
      moods: ["happy", "sad"],
      mood: "happy",
      bigs: [1n, 2n],
      one_big: 7n,
      pos: 3,
      poss: [3],
      h: { a: "1", "b c": null },
      hs: [{ a: "1" }],
    });
  });

  test("pgvector's vector and halfvec are arrays of numbers, where pgvector is installed", async () => {
    if (!vector) return;
    const [row] = await sql<Record<string, unknown>[]>`select '[1,2.5,-3]'::vector as v, '[0.5,1]'::halfvec as h, array['[1,2]'::vector] as vs`;
    assert.deepEqual(row, { v: [1, 2.5, -3], h: [0.5, 1], vs: [[1, 2]] });
  });

  test("a created type is learned inside a transaction on a client of one connection", async () => {
    const one = new Postgres(db, { max: 1 });
    try {
      const rows = await one.transaction(async (tx) => tx`select array['sad']::mood[] as m`);
      assert.deepEqual(rows, [{ m: ["sad"] }]);
    } finally {
      await one.end();
    }
  });

  test("a live query decodes them too", async () => {
    const installed = (await sql`select 1 from pg_available_extensions where name = 'kyber'`).length > 0;
    if (!installed) return;
    await sql`create extension if not exists kyber`;
    await sql`create table moods (id int primary key, m mood[] not null, h hstore)`;
    await sql`insert into moods values (1, '{happy}', 'k=>v')`;
    const fresh = new Postgres(db, { max: 2, live: { mode: "client" } });
    try {
      const live = fresh`select id, m, h from moods order by id`.watch({ key: (r: Record<string, unknown>) => r.id });
      await live.sync();
      assert.deepEqual(live.value, [{ id: 1, m: ["happy"], h: { k: "v" } }]);
      await live.close();
    } finally {
      await fresh.end();
    }
  });
});
