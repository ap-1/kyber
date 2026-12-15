// What established Postgres clients test that a hand-written client tends to get wrong, each
// checked through the reference client and postgres(): connecting, TLS, authentication, transactions on a shared
// pool, COPY, ending, large values, server errors, parameters and URLs. Some run against a server
// that misbehaves on purpose (fake-server.ts); the rest against KYBER_TEST_PG.
import assert from "node:assert/strict";
import { chmodSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import net from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { after, before, describe, test } from "node:test";
import tls from "node:tls";
import postgres, { ConnectionError, PostgresError, type StandardQueryV1 } from "../src/index.ts";
import { Postgres, type Transaction } from "./reference/index.ts";
import { resolve } from "./reference/options.ts";
import { Types } from "./reference/types.ts";
import { dropWithWorker, liveSkip } from "./helpers.ts";
import { auth, certificates, error, fakeServer, ready } from "./fake-server.ts";

const url = process.env.KYBER_TEST_PG;
const skip = url ? false : "KYBER_TEST_PG names no test database";
const port = url ? Number(new URL(url).port) : 0;
const live = await liveSkip(url);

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
        const { ms, error: e } = await timed(sql.query("select 1"));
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
      const { ms, error: e } = await timed(sql.query("select 1"));
      assert.ok(e instanceof ConnectionError && e.code === "CONNECT_TIMEOUT", String(e));
      assert.ok(ms < 2000);
      await sql.end();
    } finally {
      await server.close();
    }
  });
});

describe("a cancel a server never answers", () => {
  test("ends the statement within postgres.js's cancel_timeout, as a lost connection whose statement's fate is unknown", { timeout: 20_000 }, async () => {
    // A server that takes the statement and says nothing more.
    const server = await fakeServer(async (peer) => {
      const first = await peer.next();
      if (first.body.length === 12 || first.body.length === 8) return; // a cancel request, or an SSL request it would not get
      peer.write(Buffer.concat([auth(0), ready()]));
      await new Promise(() => {});
    });
    const c = new Postgres({ host: "127.0.0.1", port: server.port, user: "u", database: "d", ssl: "disable", max: 1 });
    try {
      const controller = new AbortController();
      const { ms, error: e } = await timed(
        (async () => {
          const running = c.query("select pg_sleep(100)", [], { signal: controller.signal });
          setTimeout(() => controller.abort(new Error("enough")), 100);
          await running;
        })(),
      );
      assert.ok(e instanceof ConnectionError && e.code === "CANCEL_UNANSWERED", String(e));
      assert.ok(/whether the statement ran is unknown/.test((e as Error).message));
      assert.ok(ms < 15_000, `took ${ms} ms`);
    } finally {
      await c.end();
      await server.close();
    }
  });
});

describe("TLS", () => {
  const certs = certificates();
  after(() => certs.cleanup());

  /** A server whose certificate is `which`, that refuses every login once TLS is up: reaching it means the handshake passed. */
  const tlsServer = (which: { key: Buffer; cert: Buffer }, options?: tls.SecureContextOptions) =>
    fakeServer(async (peer) => {
      await peer.next();
      await peer.startTls(which.key, which.cert, options);
      await peer.next(); // the startup message, over TLS
      peer.write(error("FATAL", "28000", "reached over TLS"));
      peer.end();
    });
  // The class's PostgresError, or postgres.js's from postgres().
  const reached = (e: unknown) => (e instanceof PostgresError || e instanceof postgres.PostgresError) && e.message === "reached over TLS";

  test("verify-full checks an IP address against the certificate's IP addresses, and sslrootcert in the URL is the CA", async () => {
    const good = await tlsServer(certs.ip);
    const wrong = await tlsServer(certs.name);
    try {
      const at = (p: number, mode: string) => new Postgres(`postgres://u@127.0.0.1:${p}/d?sslmode=${mode}&sslrootcert=${encodeURIComponent(certs.caPath)}`, { max: 1 });
      let sql = at(good.port, "verify-full");
      assert.ok(reached((await timed(sql.query("select 1"))).error));
      await sql.end();
      // A certificate for localhost alone does not pass for 127.0.0.1.
      sql = at(wrong.port, "verify-full");
      const e = (await timed(sql.query("select 1"))).error as { code?: string; cause?: { code?: string } };
      assert.ok(!reached(e) && /ALTNAME|IP/.test(`${e?.code} ${e?.cause?.code} ${e}`), String(e));
      await sql.end();
      // verify-ca checks the chain, not the name.
      sql = at(wrong.port, "verify-ca");
      assert.ok(reached((await timed(sql.query("select 1"))).error));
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
      const e = (await timed(sql.query("select 1"))).error;
      assert.ok(!reached(e) && /certificate/i.test(String(e)), String(e));
      await sql.end();
      sql = new Postgres({ host: "127.0.0.1", port: server.port, user: "u", database: "d", ssl: "require", max: 1 });
      assert.ok(reached((await timed(sql.query("select 1"))).error));
      await sql.end();
    } finally {
      await server.close();
    }
  });

  /** Why this Node cannot agree keys with ML-KEM, if it cannot: OpenSSL 3.5 brought it, in Node 22.20 and 24.5. */
  const noMlKem = (() => {
    try {
      tls.createSecureContext({ ecdhCurve: "X25519MLKEM768" });
      return false;
    } catch {
      return `Node ${process.version}'s OpenSSL ${process.versions.openssl} has no ML-KEM`;
    }
  })();

  test("keys are agreed with ML-KEM where the server offers it, in each mode, and an ecdhCurve of it refuses a server without it", { skip: noMlKem }, async () => {
    // A server that agrees keys with the hybrid X25519MLKEM768 alone is reached only by a client that offers it.
    const pq = await tlsServer(certs.ip, { ecdhCurve: "X25519MLKEM768" });
    const classical = await tlsServer(certs.ip, { ecdhCurve: "X25519:prime256v1" });
    try {
      for (const ssl of ["prefer", "require", { ca: certs.ca }] as const) {
        const sql = postgres(`postgres://u@127.0.0.1:${pq.port}/d`, { ssl, max: 1 });
        assert.ok(reached((await timed(sql`select 1`)).error), `ssl: ${JSON.stringify(ssl)}`);
        await sql.end();
      }
      const db = new Postgres(`postgres://u@127.0.0.1:${pq.port}/d`, { max: 1 });
      assert.ok(reached((await timed(db.query("select 1"))).error), "the class, at its default sslmode");
      await db.end();
      const required = { ca: certs.ca, ecdhCurve: "X25519MLKEM768" };
      let sql = postgres(`postgres://u@127.0.0.1:${pq.port}/d`, { ssl: required, max: 1 });
      assert.ok(reached((await timed(sql`select 1`)).error));
      await sql.end();
      sql = postgres(`postgres://u@127.0.0.1:${classical.port}/d`, { ssl: required, max: 1 });
      const e = (await timed(sql`select 1`)).error as { code?: string };
      // ERR_SSL_TLS_ALERT_HANDSHAKE_FAILURE from OpenSSL 4, ERR_SSL_SSL/TLS_ALERT_HANDSHAKE_FAILURE before.
      assert.ok(!reached(e) && /^ERR_SSL_(SSL\/)?TLS_ALERT_HANDSHAKE_FAILURE$/.test(String(e?.code)), String(e));
      await sql.end();
    } finally {
      await pq.close();
      await classical.close();
    }
  });

  /** A CA and certificates with ML-DSA-65 keys, where both openssl and Node have ML-DSA. */
  const pqCerts = (() => {
    if (noMlKem) return noMlKem;
    try {
      return certificates("ML-DSA-65");
    } catch {
      return "the openssl command makes no ML-DSA keys before 3.5";
    }
  })();
  after(() => typeof pqCerts === "object" && pqCerts.cleanup());

  test("an ML-DSA certificate is verified, and SCRAM leaves the channel binding out for it, or refuses under channel_binding=require", { skip: typeof pqCerts === "string" && pqCerts }, async () => {
    const mlDsa = pqCerts as Exclude<typeof pqCerts, string>;
    const verified = await tlsServer(mlDsa.ip, { ecdhCurve: "X25519MLKEM768" });
    try {
      const sql = postgres(`postgres://u@127.0.0.1:${verified.port}/d`, { ssl: { ca: mlDsa.ca, ecdhCurve: "X25519MLKEM768" }, max: 1 });
      assert.ok(reached((await timed(sql`select 1`)).error), "an ML-DSA chain, verified, and ML-KEM keys");
      await sql.end();
    } finally {
      await verified.close();
    }
    // tls-server-end-point hashes the certificate with its signature's hash, and ML-DSA names none, for which RFC 5929 §4.1 defines
    // no binding: Postgres 19 can bind no login to it, and libpq fails the login with "could not find digest for NID UNDEF".
    const offer = (which: { key: Buffer; cert: Buffer }, first: { mechanism?: string; message?: string }) =>
      fakeServer(async (peer) => {
        await peer.next();
        await peer.startTls(which.key, which.cert);
        await peer.next(); // the startup message
        peer.write(auth(10, Buffer.from("SCRAM-SHA-256-PLUS\0SCRAM-SHA-256\0\0")));
        const { body } = await peer.next();
        const nul = body.indexOf(0);
        first.mechanism = body.subarray(0, nul).toString();
        first.message = body.subarray(nul + 5).toString();
        peer.write(error("FATAL", "28000", "reached over TLS"));
        peer.end();
      });
    // An RSA certificate is bound, with its SHA-256; an ML-DSA one is left out under channel_binding=prefer, the default.
    for (const [chain, mechanism, header] of [[certs, "SCRAM-SHA-256-PLUS", "p=tls-server-end-point,,"], [mlDsa, "SCRAM-SHA-256", "n,,"]] as const) {
      const first: { mechanism?: string; message?: string } = {};
      const server = await offer(chain.ip, first);
      try {
        const sql = postgres(`postgres://u:secret@127.0.0.1:${server.port}/d`, { ssl: { ca: chain.ca }, max: 1 });
        assert.ok(reached((await timed(sql`select 1`)).error));
        assert.equal(first.mechanism, mechanism);
        assert.ok(first.message?.startsWith(`${header}n=`), String(first.message));
        await sql.end();
      } finally {
        await server.close();
      }
    }
    const first: { mechanism?: string } = {};
    const server = await offer(mlDsa.ip, first);
    try {
      const sql = postgres(`postgres://u:secret@127.0.0.1:${server.port}/d`, { ssl: { ca: mlDsa.ca }, channel_binding: "require", max: 1 });
      const e = (await timed(sql`select 1`)).error as { code?: string; message?: string };
      assert.equal(e?.code, "CHANNEL_BINDING_REQUIRED", String(e));
      assert.match(String(e?.message), /could not be hashed/);
      assert.equal(first.mechanism, undefined, "nothing of the password was sent");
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
      const e = (await timed(sql.query("select 1"))).error as { code?: string };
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
      const e = (await timed(sql.query("select 1"))).error as { code?: string };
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
      const e = (await timed(sql.query("select 1"))).error as { code?: string };
      assert.equal(e?.code, "CHANNEL_BINDING_REQUIRED", String(e));
      assert.ok(!sent.includes("secret"));
      await sql.end();
    } finally {
      await server.close();
    }
  });
});

test("URL host and port lists pair by position in either order, with options winning", () => {
  for (const query of ["host=a,b&port=1111,2222", "port=1111,2222&host=a,b"]) {
    const uri = `postgres://other:3333/db?${query}`;
    const { host, port, hosts } = resolve(uri, {});
    assert.deepEqual(hosts, [{ host: "a", port: 1111 }, { host: "b", port: 2222 }], query);
    assert.deepEqual({ host, port }, { host: "a", port: 1111 });
    assert.deepEqual(resolve(uri, { port: 4444 }).hosts, [{ host: "a", port: 4444 }, { host: "b", port: 4444 }]);
    const single = resolve(uri, { host: "c" });
    assert.deepEqual([single.host, single.port, single.hosts], ["c", 1111, undefined]);
  }
});

test("ambiguous URL lists keep their previous fallback", () => {
  for (const query of ["port=1111,2222,3333&host=a,b", "port=1111,&host=a,b", "port=1111,65536&host=a,b",
    "port=1111,2222&host=c,d&host=a,b", "port=1111,2222&port=1111&host=a,b"]) {
    assert.deepEqual(resolve(`postgres:///db?${query}`, {}).hosts, [{ host: "a", port: 1111 }, { host: "b", port: 1111 }], query);
  }
});

test("one port applies to all query hosts, including the default when omitted", () => {
  for (const query of ["host=a,b&port=1111", "port=1111&host=a,b", "host=a,b"]) {
    const port = query.includes("port=") ? 1111 : Number(process.env.PGPORT || 5432);
    assert.deepEqual(resolve(`postgres:///db?${query}`, {}).hosts, [{ host: "a", port }, { host: "b", port }]);
  }
});

describe("the client against a server", { skip }, () => {
  const sql = new Postgres(url!, { max: 4 });
  const admin = new Postgres(url!, { max: 1 });
  before(async () => {
    await sql.query("drop table if exists hard_t");
    await sql.query("create table hard_t (id int primary key, v text)");
  });
  after(async () => {
    await sql.query("drop table if exists hard_t");
    await sql.end();
    await admin.end();
  });

  test("channel_binding=require is refused on a connection without TLS, before the password is used", async () => {
    const c = new Postgres(`postgres://kyber_scram:secret@127.0.0.1:${port}/postgres?sslmode=disable&channel_binding=require`, { max: 1 });
    const e = (await timed(c.query("select 1"))).error as { code?: string };
    assert.equal(e?.code, "CHANNEL_BINDING_REQUIRED", String(e));
    await c.end();
  });

  test("a NUL in a startup parameter is refused, never a second parameter", async () => {
    for (const o of [{ database: "postgres\0user\0kyber_md5" }, { applicationName: "app\0user\0kyber_md5" }, { connection: { search_path: "public\0user\0kyber_md5" } }]) {
      const c = new Postgres(url!, { max: 1, ...o });
      const e = (await timed(c.query("select current_user"))).error as { code?: string };
      assert.equal(e?.code, "NUL_CHARACTER", `${JSON.stringify(o)}: ${e}`);
      await c.end();
    }
  });

  test("BEGIN on the shared pool is rolled back and refused, and the statements behind it get their own answers", async () => {
    const begin = sql.query("begin");
    const insert = sql.query("insert into hard_t values (1, 'after begin')");
    const e = (await timed(begin)).error as { code?: string };
    assert.equal(e?.code, "UNSAFE_TRANSACTION", String(e));
    await insert.catch(() => {});
    // Committed on its own, whichever connection it took: another client sees it.
    assert.deepEqual(await admin.query("select v from hard_t where id = 1"), [{ v: "after begin" }]);
    // No connection of the pool is left in a transaction.
    const pids = await Promise.all(Array.from({ length: 8 }, () => sql.query<{ pid: number }>("select pg_backend_pid() as pid").then((r) => r[0]!.pid)));
    assert.deepEqual(await admin.query("select count(*)::int4 as n from pg_stat_activity where pid = any($1::int4[]) and state like 'idle in transaction%'", [[...new Set(pids)]]), [{ n: 0 }]);
  });

  test("a transaction's handle refuses statements once its transaction has ended", async () => {
    let saved: Transaction | undefined;
    await sql.transaction(async (tx) => {
      saved = tx;
      await tx.query("select 1");
    });
    const e = (await timed(saved!.query("select 1"))).error as { code?: string };
    assert.equal(e?.code, "UNSAFE_TRANSACTION", String(e));
  });

  test("an error raised by COMMIT itself rejects the transaction with the server's error", async () => {
    await sql.query("drop table if exists hard_deferred");
    await sql.query("create table hard_deferred (id int unique deferrable initially deferred)");
    let reachedCommit = false;
    const outcome = await timed(
      sql.transaction(async (tx) => {
        await tx.query("insert into hard_deferred values (1), (1)"); // checked only at COMMIT
        reachedCommit = true;
      }),
    );
    assert.ok(reachedCommit);
    assert.ok(outcome.error instanceof PostgresError && outcome.error.code === "23505", String(outcome.error));
    assert.deepEqual(await sql.query("select count(*)::int4 as n from hard_deferred"), [{ n: 0 }]);
    await sql.query("drop table hard_deferred");
  });

  test("a caught error recovered with a savepoint leaves the transaction to commit", async () => {
    await sql.query("delete from hard_t where id in (80, 81)");
    const value = await sql.transaction(async (tx) => {
      await tx.query("insert into hard_t values (80, 'a')");
      await tx.query("savepoint s1");
      await assert.rejects(async () => await tx.query("insert into hard_t values (80, 'duplicate')"), PostgresError);
      await tx.query("rollback to savepoint s1");
      await tx.query("insert into hard_t values (81, 'b')");
      return "committed";
    });
    assert.equal(value, "committed");
    assert.deepEqual(await sql.query("select id from hard_t where id in (80, 81) order by id"), [{ id: 80 }, { id: 81 }]);
  });

  test("a statement that would end the transaction is refused in it, and it goes on", async () => {
    await sql.query("delete from hard_t where id = 90");
    const value = await sql.transaction(async (tx) => {
      await tx.query("insert into hard_t values (90, 'kept')");
      for (const text of ["rollback", "commit", "end", "abort", "; rollback work", "/* a comment */ ROLLBACK", "rollback and chain", "prepare /* a comment */ transaction 'x'"])
        await assert.rejects(tx.query(text), /ends with its function/, text);
      await tx.query("savepoint s");
      await tx.query("rollback to savepoint s");
      await tx.query("rollback work to s");
      await tx.query("release s");
      return "committed";
    });
    assert.equal(value, "committed");
    assert.deepEqual(await sql.query("select v from hard_t where id = 90"), [{ v: "kept" }]);
  });

  test("a transaction the server ends rejects with the server's error, not a lost connection", async () => {
    const c = new Postgres(url!, { max: 1 });
    try {
      await assert.rejects(
        c.transaction(async (tx) => {
          await tx.query("set local idle_in_transaction_session_timeout = 50");
          await new Promise((r) => setTimeout(r, 300));
          await tx.query("select 1");
        }),
        (e: unknown) => e instanceof PostgresError && e.code === "25P03",
      );
      assert.deepEqual(await c.query("select 1 as one"), [{ one: 1 }]);
    } finally {
      await c.end();
    }
  });

  test("a caught error a transaction does not recover from fails at COMMIT", async () => {
    await assert.rejects(
      sql.transaction(async (tx) => {
        await tx.query("select 1/0").then(undefined, () => {});
      }),
      /did not commit/,
    );
  });

  test("BEGIN is refused however it is written, on a pool of one connection too", async () => {
    const c = new Postgres(url!, { max: 1 });
    try {
      for (const text of ["; begin", ";;\n begin", "/* a /* nested */ comment */ begin", "-- a line\nbegin", "start /* a comment */ transaction", "; START\nTRANSACTION read only"]) {
        const e = (await timed(c.query(text))).error as { code?: string };
        assert.equal(e?.code, "UNSAFE_TRANSACTION", `${text}: ${e}`);
      }
      const [{ pid }] = (await c.query<{ pid: number }>("select pg_backend_pid() as pid")) as [{ pid: number }];
      assert.deepEqual(await admin.query("select state from pg_stat_activity where pid = $1", [pid]), [{ state: "idle" }]);
    } finally {
      await c.end();
    }
  });

  test("BEGIN is refused on a pool of one connection too", async () => {
    const c = new Postgres(url!, { max: 1 });
    try {
      const e = (await timed(c.query("begin"))).error as { code?: string };
      assert.equal(e?.code, "UNSAFE_TRANSACTION", String(e));
      const [{ pid }] = (await c.query<{ pid: number }>("select pg_backend_pid() as pid")) as [{ pid: number }];
      assert.deepEqual(await admin.query("select state from pg_stat_activity where pid = $1", [pid]), [{ state: "idle" }]);
    } finally {
      await c.end();
    }
  });

  test("PGTARGETSESSIONATTRS=any, libpq's default, is accepted", async () => {
    const saved = process.env.PGTARGETSESSIONATTRS;
    process.env.PGTARGETSESSIONATTRS = "any";
    try {
      const c = new Postgres(url!, { max: 1 });
      assert.deepEqual(await c.query("select 1 as one"), [{ one: 1 }]);
      await c.end();
    } finally {
      if (saved === undefined) delete process.env.PGTARGETSESSIONATTRS;
      else process.env.PGTARGETSESSIONATTRS = saved;
    }
  });

  test("COPY through a statement is refused cleanly, and the connection goes on", async () => {
    const c = new Postgres(url!, { max: 1 });
    try {
      const into = c.query("copy hard_t from stdin");
      const queued = c.query("select 41 + 1 as n");
      assert.ok((await timed(into)).error instanceof TypeError);
      assert.deepEqual(await queued, [{ n: 42 }]);
      assert.ok((await timed(c.query("copy (select 1) to stdout"))).error instanceof TypeError);
      assert.deepEqual(await c.query("select 2 as n"), [{ n: 2 }]);
      // Inside a transaction it fails the transaction, which rolls back.
      await assert.rejects(
        c.transaction(async (tx) => {
          await tx.query("insert into hard_t values (60, 'copy')");
          await tx.query("copy hard_t from stdin");
        }),
      );
      assert.deepEqual(await c.query("select v from hard_t where id = 60"), []);
    } finally {
      await c.end();
    }
  });

  test("COPY FROM STDIN is refused however it is written, and the connection goes on", async () => {
    const c = new Postgres(url!, { max: 1 });
    try {
      for (const text of ["copy hard_t from /* a comment */ stdin", "copy hard_t from -- a line\n stdin", "; copy hard_t from stdin", "/* a /* nested */ one */ copy hard_t FROM\n  STDIN", "copy hard_t (id, v) from/**/stdin with (format csv)"]) {
        const started = performance.now();
        const e = (await timed(Promise.race([c.query(text), new Promise((_, reject) => setTimeout(() => reject(new Error("the client hung")), 2000))]))).error;
        assert.ok(e instanceof TypeError, `${text}: ${e}`);
        assert.ok(performance.now() - started < 1000);
        assert.deepEqual(await c.query("select 1 as one"), [{ one: 1 }]);
      }
    } finally {
      await c.end();
    }
  });

  test("a word in a string is no COPY FROM STDIN", async () => {
    const dir = mkdtempSync(join(tmpdir(), "kybersql-copy-"));
    chmodSync(dir, 0o777);
    const file = join(dir, "from stdin");
    try {
      await sql.query(`copy (select 1) to '${file}'`);
      await sql.query("drop table if exists hard_copy");
      await sql.query("create table hard_copy (n int)");
      await sql.query(`copy hard_copy from '${file}'`);
      assert.deepEqual(await sql.query("select n from hard_copy"), [{ n: 1 }]);
      await sql.query("drop table hard_copy");
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("end() lets the statements and the transaction already sent finish", async () => {
    const c = new Postgres(url!, { max: 2 });
    const slow = c.query("select pg_sleep(0.3)::text as slept, 1 as one").then((rows) => rows);
    const tx = c.transaction(async (t) => {
      await t.query("insert into hard_t values (70, 'during end')");
      await new Promise((r) => setTimeout(r, 100));
      await t.query("update hard_t set v = 'committed' where id = 70");
      return "done";
    });
    await new Promise((r) => setTimeout(r, 20));
    await c.end();
    assert.deepEqual(await slow, [{ slept: "", one: 1 }]);
    assert.equal(await tx, "done");
    assert.deepEqual(await sql.query("select v from hard_t where id = 70"), [{ v: "committed" }]);
    await assert.rejects(async () => await c.query("select 1"), ConnectionError);
  });

  test("a 64 MiB value arrives whole, in linear time", async () => {
    const take = async (mib: number) => {
      const { ms } = await timed(
        (async () => {
          const [row] = await sql.query<{ n: number; big: string }>(`select repeat('x', ${mib} * 1024 * 1024) as big`);
          assert.equal(row!.big.length, mib * 1024 * 1024);
        })(),
      );
      return ms;
    };
    // Against the same work at an eighth of the size, since a loaded machine moves any time by more than a factor: quadratic would be 64 times, and twice that for noise still falls short of it. The best of several, taken in turns, since a spell of other work moved one sample of either by more than 30 times.
    let small = Infinity;
    let large = Infinity;
    for (let i = 0; i < 7; i++) {
      small = Math.min(small, await take(8));
      large = Math.min(large, await take(64));
    }
    small = Math.max(small, 1);
    // Linear is about 16 times, not 8: past 16 MiB each MiB costs V8 about twice as much (1 ms a MiB below, 2 above, on x86-64 Linux and arm64 macOS alike). Quadratic would be 128.
    assert.ok(large / small < 48, `64 MiB took ${large} ms, and 8 MiB ${small} ms`);
  });

  test("statement_timeout as a connection setting cancels a statement, and the connection goes on", async () => {
    const c = new Postgres(url!, { max: 1, connection: { statement_timeout: "100" } });
    try {
      const e = (await timed(c.query("select pg_sleep(2)"))).error;
      assert.ok(e instanceof PostgresError && e.code === "57014", String(e));
      assert.deepEqual(await c.query("select 1 as one"), [{ one: 1 }]);
    } finally {
      await c.end();
    }
  });

  test("a backend terminated in the middle of a statement rejects with the server's FATAL, and the client connects again", async () => {
    const c = new Postgres(url!, { max: 1 });
    try {
      const [{ pid }] = (await c.query<{ pid: number }>("select pg_backend_pid() as pid")) as [{ pid: number }];
      // Watched from the start: the backend can be gone before the reply to the statement that ended it comes.
      const running = timed(c.query("select pg_sleep(5)"));
      // Terminated once it runs, not while it is still on its way.
      for (let i = 0; i < 100; i++) {
        const [{ n }] = (await admin.query<{ n: number }>("select count(*)::int4 as n from pg_stat_activity where pid = $1 and state = 'active'", [pid])) as [{ n: number }];
        if (n > 0) break;
        await new Promise((r) => setTimeout(r, 20));
      }
      await admin.query("select pg_terminate_backend($1)", [pid]);
      const e = (await running).error;
      assert.ok(e instanceof PostgresError && e.code === "57P01", String(e));
      assert.deepEqual(await c.query("select 1 as one"), [{ one: 1 }]);
    } finally {
      await c.end();
    }
  });

  test("a quick statement does not wait behind a slow one on a busy pool", async () => {
    const c = new Postgres(url!, { max: 2 });
    try {
      await Promise.all([c.query("select pg_sleep(1)"), c.query("select 1")]); // both connections open, the slow statement's cost learned
      const slow = c.query("select pg_sleep(1)");
      // Done while the slow one runs: an order, not a time, which a loaded runner's stall would stretch.
      const first = await Promise.race([c.query("select 1").then(() => "the quick statement"), slow.then(() => "the slow statement")]);
      assert.equal(first, "the quick statement");
      await slow;
    } finally {
      await c.end();
    }
  });

  test("a server error's stack runs through the caller", async () => {
    async function callerOfTheFailingStatement() {
      await sql.query("select 1/0");
    }
    const e = (await timed(callerOfTheFailingStatement())).error as Error;
    assert.ok(e instanceof PostgresError);
    assert.match(e.stack ?? "", /callerOfTheFailingStatement/);
  });

  test("a value that cannot be bound rejects, rather than throwing where it is written", async () => {
    const pending = sql.query("select $1::jsonb", [{ big: 1n }]);
    await assert.rejects(async () => await pending, TypeError);
    await assert.rejects(async () => await sql.query("select $1::timestamptz", [new Date("nope")]), TypeError);
    await assert.rejects(async () => await sql.query("select $1::bytea", [new Int32Array([1, 2])]), TypeError);
    const [row] = await sql.query<{ b: Uint8Array }>("select $1::bytea as b", [new Uint8Array([7, 8]).buffer]);
    assert.deepEqual(row!.b, new Uint8Array([7, 8]));
  });

  test("past 65,534 parameters a statement is refused before it is sent, and the client goes on", async () => {
    const values = Array.from({ length: 65535 }, (_, i) => i);
    const e = (await timed(sql.query(`select ${values.map((_, i) => `$${i + 1}::int4`).join(" + ")} as n`, values))).error as { code?: string };
    assert.equal(e?.code, "MAX_PARAMETERS_EXCEEDED", String(e));
    assert.deepEqual(await sql.query("select 3 as n"), [{ n: 3 }]);
  });

  describe("statements are named and cached on each connection", () => {
    // A database of its own, with no logical slot: these tests' DDL reaches nothing else's decoding.
    const dbUrl = url ? Object.assign(new URL(url), { pathname: "/kyber_test_prepared" }).href : "";
    const sql = new Postgres(dbUrl, { max: 4 });
    before(async () => {
      await dropWithWorker(admin, "kyber_test_prepared");
      await admin.query("create database kyber_test_prepared template template0");
    });
    after(async () => {
      await sql.end();
      await dropWithWorker(admin, "kyber_test_prepared");
    });
    const named = (c: Postgres, text: string) => c.query<{ n: number }>("select count(*)::int4 as n from pg_prepared_statements where statement = $1", [text]).then((r) => r[0]!.n);
    /** A Standard Query that gives its columns' decoders, each tagging its value, so a cached statement's slots show whose decoders read it. */
    const typed = (text: string, tag: string, names: string[]) =>
      ({
        "~standard": {
          version: 1,
          vendor: "test",
          query: {
            dialect: "postgres",
            text,
            encode: () => [],
            decode: (rows: readonly (readonly (string | null)[])[]) => rows.map((r) => Object.fromEntries(names.map((n, i) => [n, `${tag}:text:${r[i]}`]))),
            columns: names.map((name) => ({ name, decode: (v: string) => `${tag}:${v}` })),
            output: (rows: readonly Record<string, unknown>[]) => rows,
          },
        },
      }) as unknown as StandardQueryV1<{}, Record<string, unknown>[], "postgres">;
    const textOnly = (text: string) =>
      ({ "~standard": { version: 1, vendor: "test", query: { dialect: "postgres", text, encode: () => [], decode: (rows: unknown) => rows } } }) as unknown as StandardQueryV1<{}, (string | null)[][], "postgres">;

    test("by default each statement is named on its connection, once; prepare: false names none", async () => {
      const text = "select 'cached by its text'::text as t";
      const on = new Postgres(dbUrl, { max: 1 });
      const off = new Postgres(dbUrl, { max: 1, prepare: false });
      try {
        for (let i = 0; i < 3; i++) await on.query(text);
        assert.equal(await named(on, text), 1);
        for (let i = 0; i < 3; i++) await off.query(text);
        assert.equal(await named(off, text), 0);
      } finally {
        await on.end();
        await off.end();
      }
    });

    test("?prepare=false in the URL names none, and the option wins", async () => {
      const text = "select 'named by the url'::text as t";
      const off = new Postgres(`${dbUrl}?prepare=false`, { max: 1 });
      const on = new Postgres(`${dbUrl}?prepare=false`, { max: 1, prepare: true });
      try {
        await off.query(text);
        assert.equal(await named(off, text), 0);
        await on.query(text);
        assert.equal(await named(on, text), 1);
      } finally {
        await off.end();
        await on.end();
      }
      assert.throws(() => new Postgres(`${dbUrl}?prepare=maybe`), /prepare "maybe"/);
    });

    test("a cached statement's one RowDescription serves every way of reading its rows, pipelined, in order", async () => {
      const text = "select g::int4 as a, (g * 2)::int8 as b from generate_series(1, 40) g";
      const c = new Postgres(dbUrl, { max: 1 });
      try {
        // The first run describes it; every later one on this connection is Bind and Execute alone.
        await c.query(text);
        const q1 = typed(text, "one", ["a", "b"]);
        const q2 = typed(text, "two", ["a", "b"]);
        const raw = textOnly(text);
        for (let round = 0; round < 3; round++) {
          const [hand, one, two, plain, again] = await Promise.all([c.query(text), c.query(q1), c.query(q2), c.query(raw), c.query(q1)]);
          assert.deepEqual(hand[1], { a: 2, b: 4n });
          assert.deepEqual(one[1], { a: "one:2", b: "one:4" });
          assert.deepEqual(two[1], { a: "two:2", b: "two:4" });
          assert.deepEqual(plain[1], ["2", "4"]);
          assert.deepEqual(again[39], { a: "one:40", b: "one:80" });
        }
        assert.equal(await named(c, text), 1);
      } finally {
        await c.end();
      }
    });

    test("outside a transaction, a statement whose table changed runs again with the table's new columns", async () => {
      await sql.query("drop table if exists hard_plan");
      await sql.query("create table hard_plan (a int)");
      await sql.query("insert into hard_plan values (1)");
      for (let i = 0; i < 3; i++) assert.deepEqual(await sql.query("select * from hard_plan"), [{ a: 1 }]);
      await sql.query("alter table hard_plan add column b text default 'new'");
      assert.deepEqual(await sql.query("select * from hard_plan"), [{ a: 1, b: "new" }]);
      await sql.query("drop table hard_plan");
    });

    test("inside a transaction, it fails once on each connection with 0A000, and the next transaction reads the new columns", async () => {
      await sql.query("drop table if exists hard_plan");
      await sql.query("create table hard_plan (a int)");
      await sql.query("insert into hard_plan values (1)");
      const one = new Postgres(dbUrl, { max: 1 });
      try {
        for (let i = 0; i < 3; i++) await one.transaction(async (tx) => tx.query("select * from hard_plan"));
        await sql.query("alter table hard_plan add column c int default 3");
        await assert.rejects(
          one.transaction(async (tx) => tx.query("select * from hard_plan")),
          (e) => e instanceof PostgresError && e.code === "0A000" && /cached plan must not change result type/.test(e.message),
        );
        assert.deepEqual(await one.transaction(async (tx) => tx.query("select * from hard_plan")), [{ a: 1, c: 3 }]);
      } finally {
        await one.end();
      }
      await sql.query("drop table hard_plan");
    });

    test("a transaction with prepare: false never meets it", async () => {
      await sql.query("drop table if exists hard_plan");
      await sql.query("create table hard_plan (a int)");
      await sql.query("insert into hard_plan values (1)");
      const off = new Postgres(dbUrl, { max: 1, prepare: false });
      try {
        for (let i = 0; i < 3; i++) await off.transaction(async (tx) => tx.query("select * from hard_plan"));
        await sql.query("alter table hard_plan add column c int default 3");
        assert.deepEqual(await off.transaction(async (tx) => tx.query("select * from hard_plan")), [{ a: 1, c: 3 }]);
      } finally {
        await off.end();
      }
      await sql.query("drop table hard_plan");
    });

    test("a column whose type or name changed is read by its new type and name, whichever way its rows are read", async () => {
      const text = "select * from hard_retype";
      await sql.query("drop table if exists hard_retype");
      await sql.query("create table hard_retype (a int, b int)");
      await sql.query("insert into hard_retype values (1, 2)");
      const c = new Postgres(dbUrl, { max: 2 });
      const q = typed(text, "t", ["a", "b"]);
      const raw = textOnly(text);
      try {
        for (let i = 0; i < 3; i++) {
          assert.deepEqual(await c.query(text), [{ a: 1, b: 2 }]);
          assert.deepEqual(await c.query(q), [{ a: "t:1", b: "t:2" }]);
          assert.deepEqual(await c.query(raw), [["1", "2"]]);
        }
        await sql.query("alter table hard_retype alter a type int8");
        assert.deepEqual(await c.query(text), [{ a: 1n, b: 2 }]);
        await sql.query("alter table hard_retype alter a type text");
        assert.deepEqual(await c.query(q), [{ a: "t:1", b: "t:2" }]);
        assert.deepEqual(await c.query(text), [{ a: "1", b: 2 }]);
        assert.deepEqual(await c.query(raw), [["1", "2"]]);
        await sql.query("alter table hard_retype rename b to renamed");
        assert.deepEqual(await c.query(text), [{ a: "1", renamed: 2 }]);
        // A typed query's columns are no longer the result's: refused, as it was unnamed.
        await assert.rejects(c.query(q), /has changed since the query was typed/);
        assert.deepEqual(await c.query(raw), [["1", "2"]]);
      } finally {
        await c.end();
      }
      await sql.query("drop table hard_retype");
    });

    describe("a statement whose plan was refused runs again once, and only if nothing can have executed", () => {
      const count = async (c: Postgres, table: string) => (await c.query<{ n: number }>(`select count(*)::int4 as n from ${table}`))[0]!.n;
      before(async () => {
        await sql.query("drop table if exists again_t, again_log");
        await sql.query("create table again_t (a int, b int)");
        await sql.query("create table again_log (n serial)");
      });
      /** A client of one connection holding a session's PREPARE of `select * from again_t`, whose result a rename then changes. */
      const prepared = async (name: string, column: string) => {
        const c = new Postgres(dbUrl, { max: 1 });
        await c.query(`prepare ${name} as select * from again_t`);
        await sql.query(`alter table again_t rename column ${column} to ${column}_`);
        return c;
      };
      const settled = (p: Promise<unknown>) => Promise.race([p.then(() => "resolved", (e: { code?: string }) => e.code ?? "rejected"), new Promise((r) => setTimeout(() => r("never settled"), 2000))]);

      test("EXECUTE stands, with no loop", async () => {
        const c = await prepared("again_p1", "b");
        assert.equal(await settled(c.query("execute again_p1")), "0A000");
        await c.end();
      });

      test("a procedure that commits and then meets a refused plan writes once, and its error stands", async () => {
        await sql.query(`create or replace procedure again_proc() language plpgsql as $$ begin insert into again_log default values; commit; execute 'execute again_p2'; end $$`);
        const c = await prepared("again_p2", "a");
        const before = await count(sql, "again_log");
        assert.equal(await settled(c.query("call again_proc()")), "0A000");
        assert.equal((await count(sql, "again_log")) - before, 1);
        await c.end();
      });

      test("DO, after a comment, stands too", async () => {
        const c = new Postgres(dbUrl, { max: 1 });
        await c.query("prepare again_p3 as select * from again_t");
        await sql.query("alter table again_t rename column a_ to a2");
        const before = await count(sql, "again_log");
        const text = `/* a /* nested */ comment */ do $$ begin insert into again_log default values; commit; execute 'execute again_p3'; end $$`;
        assert.equal(await settled(c.query(text)), "0A000");
        assert.equal((await count(sql, "again_log")) - before, 1);
        await c.end();
      });

      test("a function that meets a refused plan inside a statement stands, by the error's context", async () => {
        await sql.query("create sequence if not exists again_seq");
        await sql.query(`create or replace function again_fn() returns int language plpgsql as $$ begin perform nextval('again_seq'); execute 'execute again_p4'; return 1; end $$`);
        const c = new Postgres(dbUrl, { max: 1 });
        await c.query("prepare again_p4 as select * from again_t");
        await sql.query("alter table again_t rename column b_ to b2");
        const last = async () => Number((await sql.query<{ n: string }>("select last_value::text as n from again_seq"))[0]!.n);
        await sql.query("select nextval('again_seq')");
        const before = await last();
        assert.equal(await settled(c.query("select again_fn()")), "0A000");
        assert.equal((await last()) - before, 1);
        await c.end();
      });
    });

    test("a column renamed under load: outside a transaction no statement sees it, on any number of connections", async () => {
      await sql.query("drop table if exists rename_load");
      await sql.query("create table rename_load (a int, b int)");
      await sql.query("insert into rename_load values (1, 2)");
      for (const max of [2, 3, 10]) {
        const c = new Postgres(dbUrl, { max });
        try {
          const text = "select * from rename_load";
          await Promise.all(Array.from({ length: max * 4 }, () => c.query(text)));
          const names = (await c.query<Record<string, unknown>>(text))[0]!;
          const column = Object.keys(names)[1]!;
          await sql.query(`alter table rename_load rename column ${column} to b${max}`);
          const runs = await Promise.allSettled(Array.from({ length: max * 4 }, () => c.query(text)));
          assert.deepEqual(runs.filter((r) => r.status === "rejected").map((r) => String((r as PromiseRejectedResult).reason)), [], `max ${max}`);
          for (const r of runs) assert.deepEqual((r as PromiseFulfilledResult<unknown>).value, [{ a: 1, [`b${max}`]: 2 }]);
        } finally {
          await c.end();
        }
      }
      await sql.query("drop table rename_load");
    });

    test("a statement retried after its table changed binds a json parameter as the text it was given", async () => {
      await sql.query("drop table if exists retried_json");
      await sql.query("create table retried_json (a int)");
      await sql.query("insert into retried_json values (1)");
      const text = "select $1::jsonb as j, $2::json as k, r.* from retried_json r";
      const c = new Postgres(dbUrl, { max: 2 });
      try {
        const args = ['{"x":1}', '{"y":2}'];
        for (let i = 0; i < 3; i++) assert.deepEqual(await c.query(text, args), [{ j: { x: 1 }, k: { y: 2 }, a: 1 }]);
        await sql.query("alter table retried_json add column b int default 5");
        // Here postgres.js learns the parameters' types from the server, and writes each for its type.
        assert.deepEqual(await c.query(text, args), [{ j: { x: 1 }, k: { y: 2 }, a: 1, b: 5 }]);
      } finally {
        await c.end();
      }
      await sql.query("drop table retried_json");
    });

    test("a column renamed: every later run works, on a statement the client no longer names", async () => {
      await sql.query("drop table if exists renamed_once");
      await sql.query("create table renamed_once (a int, b int)");
      await sql.query("insert into renamed_once values (1, 2)");
      const text = "select * from renamed_once";
      for (const max of [2, 1]) {
        const c = new Postgres(dbUrl, { max });
        const b = max === 2 ? "b" : "c2";
        try {
          for (let i = 0; i < 3; i++) await c.query(text);
          await sql.query(`alter table renamed_once rename column ${b} to c${max}`);
          // A pool of one connection reports it once, since statements behind it may have run.
          if (max === 1) await assert.rejects(c.query(text), (e: { code?: string }) => e.code === "0A000");
          for (let i = 0; i < 5; i++) assert.deepEqual(await c.query(text), [{ a: 1, [`c${max}`]: 2 }]);
          // In a transaction too, which the statement still named would fail for that connection's life.
          assert.deepEqual(await c.transaction((tx) => tx.query(text)), [{ a: 1, [`c${max}`]: 2 }]);
        } finally {
          await c.end();
        }
      }
      await sql.query("drop table renamed_once");
    });

    test("a write with parameters is parsed afresh: a column retyped under it stores what a new connection would", async () => {
      const c = new Postgres(dbUrl, { max: 1, connection: { TimeZone: "UTC" } });
      try {
        await sql.query("drop table if exists fresh_zip");
        await sql.query("create table fresh_zip (id serial primary key, zip int, at timestamp)");
        const ins = "insert into fresh_zip (zip) values ($1)";
        const at = "with w as (insert into fresh_zip (at) values ($1) returning id) select id from w";
        const up = "update fresh_zip set zip = $1 where id = $2";
        for (let i = 0; i < 3; i++) {
          await c.query(ins, ["1234"]);
          await c.query(at, ["2026-01-01 00:00:00"]);
          await c.query(up, ["1", "1"]);
        }
        await sql.query("alter table fresh_zip alter zip type text, alter at type timestamptz");
        const [{ id }] = (await c.query<{ id: number }>("insert into fresh_zip (zip) values ($1) returning id", ["01234"])) as [{ id: number }];
        await c.query(ins, ["01234"]);
        const [{ id: atId }] = (await c.query<{ id: number }>(at, ["2026-06-01 12:00:00+05"])) as [{ id: number }];
        await c.query(up, ["00042", String(id)]);
        assert.deepEqual(await sql.query("select zip from fresh_zip where zip like '0%' order by id"), [{ zip: "00042" }, { zip: "01234" }]);
        assert.deepEqual(await c.query("select at::text as at from fresh_zip where id = $1", [atId]), [{ at: "2026-06-01 07:00:00+00" }]);
        // Reads stay named and cached, as do writes with no parameters, whose text has no type to keep.
        const read = "select count(*)::int4 as n from fresh_zip where zip = $1";
        for (let i = 0; i < 2; i++) await c.query(read, ["01234"]);
        await c.query("update fresh_zip set at = null where id = 0");
        const prepared = (await c.query<{ statement: string }>("select statement from pg_prepared_statements order by statement")).map((r) => r.statement);
        assert.ok(prepared.includes(read) && prepared.includes("update fresh_zip set at = null where id = 0"), String(prepared));
        for (const w of [ins, at, up]) assert.ok(!prepared.includes(w), w);
      } finally {
        await c.end();
      }
      await sql.query("drop table fresh_zip");
    });

    test("a client of one connection cannot retry behind statements already sent, and fails once", async () => {
      await sql.query("drop table if exists hard_plan");
      await sql.query("create table hard_plan (a int)");
      const one = new Postgres(dbUrl, { max: 1 });
      try {
        await one.query("select * from hard_plan");
        await sql.query("alter table hard_plan add column c int");
        const [first, second] = await Promise.allSettled([one.query("select * from hard_plan"), one.query("select 1 as one")]);
        assert.ok(first.status === "rejected" && (first.reason as PostgresError).code === "0A000", String((first as PromiseRejectedResult).reason));
        assert.deepEqual((second as PromiseFulfilledResult<unknown>).value, [{ one: 1 }]);
        assert.deepEqual(await one.query("select * from hard_plan"), []);
      } finally {
        await one.end();
      }
      await sql.query("drop table hard_plan");
    });

    test("past the thousand a connection caches, the oldest are closed, and each statement still runs", async () => {
      const one = new Postgres(dbUrl, { max: 1 });
      try {
        for (let i = 0; i < 1100; i++) assert.deepEqual(await one.query(`select ${i}::int4 as n`), [{ n: i }]);
        const [{ n }] = (await one.query<{ n: number }>("select count(*)::int4 as n from pg_prepared_statements")) as [{ n: number }];
        assert.ok(n <= 1001, `${n} statements cached`);
        assert.deepEqual(await one.query("select 0::int4 as n"), [{ n: 0 }]);
      } finally {
        await one.end();
      }
    });
  });

  test("an error shows nothing of postgres.js, nor the values a statement was bound with", async () => {
    const shown = (e: unknown, seen = new Set<unknown>()): string[] => {
      if (typeof e !== "object" || e === null || seen.has(e)) return [];
      seen.add(e);
      return [...Object.getOwnPropertyNames(e), ...Object.getOwnPropertyNames(e).flatMap((k) => shown((e as Record<string, unknown>)[k], seen))];
    };
    const server = (await timed(sql.query("select $1::int4 / 0 as secret", ["42"]))).error as PostgresError;
    assert.ok(server instanceof PostgresError && server.code === "22012");
    assert.equal(server.cause, undefined);
    for (const key of ["query", "parameters", "args", "types"]) assert.ok(!shown(server).includes(key), key);
    const values = Array.from({ length: 65535 }, (_, i) => i);
    const local = (await timed(sql.query(`select ${values.map((_, i) => `$${i + 1}::int4`).join(" + ")} as n`, values))).error as Error & { code?: string };
    assert.equal(local.code, "MAX_PARAMETERS_EXCEEDED");
    assert.ok(!local.message.startsWith("MAX_PARAMETERS_EXCEEDED"), local.message);
    for (const key of ["query", "parameters", "args", "types"]) assert.ok(!shown(local).includes(key), key);
  });

  test("several statements in one text are refused with the server's error, and the client goes on", async () => {
    const e = (await timed(sql.query("select 1; select 2"))).error;
    assert.ok(e instanceof PostgresError && e.code === "42601", String(e));
    assert.deepEqual(await sql.query("select 4 as n"), [{ n: 4 }]);
  });

  test("a notice reaches onnotice with its fields by their codes", async () => {
    const notices: Record<string, string>[] = [];
    const c = new Postgres(url!, { max: 1, onnotice: (n) => notices.push(n) });
    try {
      await c.query("do $$ begin raise notice 'hello %', 'there'; end $$");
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
      assert.deepEqual(await c.query("select 1 as one"), [{ one: 1 }]);
    } finally {
      await c.end();
    }
  });

  test("URL query parameters in either order reach the second host's port when the first is down", async () => {
    const hosts = "host=127.0.0.1,127.0.0.1";
    const ports = `port=${await deadPort()},${port}`;
    for (const query of [`${hosts}&${ports}`, `${ports}&${hosts}`]) {
      const c = new Postgres(`postgres://postgres@localhost/postgres?${query}&sslmode=disable`, { max: 1 });
      try {
        assert.deepEqual(await c.query("select inet_server_port() as port"), [{ port }]);
      } finally {
        await c.end();
      }
    }
  });

  test("target_session_attrs picks the kind of server, and refuses when none fits", async () => {
    let c = new Postgres(`postgres://postgres@127.0.0.1:${port}/postgres?target_session_attrs=read-write`, { max: 1 });
    assert.deepEqual(await c.query("select 1 as one"), [{ one: 1 }]);
    await c.end();
    c = new Postgres(`postgres://postgres@127.0.0.1:${port}/postgres?target_session_attrs=standby&connect_timeout=2`, { max: 1 });
    assert.ok((await timed(c.query("select 1"))).error instanceof ConnectionError);
    await c.end();
  });

  test("libpq's client-side keywords in a URL are not sent to the server", async () => {
    const c = new Postgres(`postgres://postgres@127.0.0.1:${port}/postgres?fallback_application_name=x&keepalives=1&keepalives_idle=30&gssencmode=disable&sslmode=disable`, { max: 1 });
    try {
      assert.deepEqual(await c.query("select 1 as one"), [{ one: 1 }]);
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
      assert.deepEqual(await c.query("select current_user as u"), [{ u: "kyber_scram" }]);
      await c.end();
    } finally {
      if (saved === undefined) delete process.env.PGPASSFILE;
      else process.env.PGPASSFILE = saved;
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("a DateStyle other than ISO leaves a date and a timestamp their text, never a wrong instant", async () => {
    const [row] = await sql.transaction(async (tx) => {
      await tx.query("set local datestyle = 'SQL, DMY'");
      return tx.query<Record<string, string>>(`select timestamptz '2026-10-22 14:46:00+00' as at, timestamptz '2026-10-22 14:46:00+00'::text as at_text,
        date '2026-10-22' as d, date '2026-10-22'::text as d_text`);
    });
    assert.equal(row!.at, row!.at_text);
    assert.equal(row!.d, row!.d_text);
    assert.match(row!.d!, /^22\/10\/2026$/);
    // Set for the session, on a connection of a client's own: the same.
    const c = new Postgres(url!, { max: 1 });
    try {
      await c.query("set datestyle = 'German'");
      const [r] = await c.query<Record<string, string>>("select timestamp '2026-10-22 14:46:00' as ts, timestamp '2026-10-22 14:46:00'::text as ts_text");
      assert.equal(r!.ts, r!.ts_text);
      assert.match(r!.ts!, /^22\.10\.2026 14:46:00$/);
    } finally {
      await c.end();
    }
  });
});

describe("types a database creates", { skip }, () => {
  const db = url ? Object.assign(new URL(url), { pathname: "/kyber_test_types" }).href : "";
  const admin = new Postgres(url!, { max: 1 });
  let sql: Postgres;
  let vector = false;
  before(async () => {
    await dropWithWorker(admin, "kyber_test_types");
    await admin.query("create database kyber_test_types template template0");
    sql = new Postgres(db, { max: 2 });
    await sql.query("create extension hstore");
    vector = (await sql.query("select 1 from pg_available_extensions where name = 'vector'")).length > 0;
    if (vector) await sql.query("create extension vector");
    await sql.query("create type mood as enum ('happy', 'sad')");
    await sql.query("create domain big as int8");
    await sql.query("create domain positive as int4 check (value > 0)");
  });
  after(async () => {
    await sql?.end();
    await dropWithWorker(admin, "kyber_test_types");
    await admin.end();
  });

  test("an enum's and a domain's arrays are arrays, hstore an object, a domain its base type's value", async () => {
    const [row] = await sql.query<Record<string, unknown>>(`
      select array['happy', 'sad']::mood[] as moods, 'happy'::mood as mood, array[1, 2]::big[] as bigs, 7::big as one_big,
             3::positive as pos, array[3]::positive[] as poss, 'a=>1, "b c"=>NULL'::hstore as h, array['a=>1']::hstore[] as hs`);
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
    const [row] = await sql.query<Record<string, unknown>>("select '[1,2.5,-3]'::vector as v, '[0.5,1]'::halfvec as h, array['[1,2]'::vector] as vs");
    assert.deepEqual(row, { v: [1, 2.5, -3], h: [0.5, 1], vs: [[1, 2]] });
  });

  test("a created type is learned inside a transaction on a client of one connection", async () => {
    const one = new Postgres(db, { max: 1 });
    try {
      const rows = await one.transaction(async (tx) => tx.query("select array['sad']::mood[] as m"));
      assert.deepEqual(rows, [{ m: ["sad"] }]);
    } finally {
      await one.end();
    }
  });

  test("a created type is learned under contention for a pool of one, without a deadlock", async () => {
    await sql.query("create type mood2 as enum ('up', 'down')");
    const one = new Postgres(db, { max: 1 });
    try {
      await one.query("select 1");
      // The pool's statement finishes while the transaction holds the only connection: its lookup
      // must not hold up the transaction's own.
      const pooled = one.query("select pg_sleep(0.2)::text as s, array['up']::mood2[] as m");
      await new Promise((r) => setTimeout(r, 50));
      const inTx = one.transaction(async (tx) => tx.query("select array['down']::mood2[] as m"));
      const both = Promise.all([pooled, inTx]);
      const outcome = await Promise.race([both, new Promise((r) => setTimeout(() => r("deadlock"), 5000))]);
      assert.deepEqual(outcome, [[{ s: "", m: ["up"] }], [{ m: ["down"] }]]);
      // Many at once, on the pool and in transactions, each type learned once whatever the order.
      await sql.query("create type mood3 as enum ('x', 'y')");
      const many = await Promise.all(
        Array.from({ length: 6 }, (_, i) => (i % 2 ? one.transaction(async (tx) => tx.query("select array['x']::mood3[] as m")) : one.query("select array['y']::mood3[] as m"))),
      );
      assert.deepEqual(
        many.map((r) => (r as { m: string[] }[])[0]!.m),
        [["y"], ["x"], ["y"], ["x"], ["y"], ["x"]],
      );
    } finally {
      await one.end();
    }
  });

  test("a lookup that fails is not kept, and is asked again", async () => {
    const types = new Types();
    const oid = Number((await sql.query<{ oid: string }>("select 'mood[]'::regtype::oid::text as oid"))[0]!.oid);
    await assert.rejects(types.learn([oid], async () => Promise.reject(new Error("lost")), false), /lost/);
    assert.deepEqual(types.missing([oid]), [oid]);
    await types.learn([oid], async (q) => (await sql.query(q)).map((r) => Object.values(r) as (string | null)[]), true);
    assert.deepEqual(types.missing([oid]), []);
    assert.deepEqual(types.decoder(oid)("{happy,sad}"), ["happy", "sad"]);
  });

  test("a live query decodes them too", { skip: live }, async () => {
    await sql.query("create extension if not exists kyber");
    await sql.query("create table moods (id int primary key, m mood[] not null, h hstore)");
    await sql.query("insert into moods values (1, '{happy}', 'k=>v')");
    const fresh = new Postgres(db, { max: 2 });
    try {
      const live = await fresh.watch("select id, m, h from moods order by id", [], { key: (r) => r.id });
      assert.deepEqual(live.initialData, [{ id: 1, m: ["happy"], h: { k: "v" } }]);
      await fresh.query("insert into moods values (2, '{sad}', null)");
      await live.sync();
      assert.deepEqual(live.data, [{ id: 1, m: ["happy"], h: { k: "v" } }, { id: 2, m: ["sad"], h: null }]);
      await live.close();
    } finally {
      await fresh.end();
    }
  });
});
