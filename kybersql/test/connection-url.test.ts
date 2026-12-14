import assert from "node:assert/strict";
import { after, describe, test } from "node:test";
import type { SecureVersion } from "node:tls";
import postgres from "../src/index.ts";
import { certificates, error, fakeServer } from "./fake-server.ts";
import { liveSkip } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;

describe("TLS requirements in a connection URL", () => {
  const certs = certificates();
  after(() => certs.cleanup());

  // A fatal reply after the first encrypted message distinguishes a completed handshake from a TLS refusal.
  async function attempt(version: SecureVersion, query: string, options: postgres.Options<{}> = {}, cert = certs.ip) {
    let startup: string | undefined;
    const server = await fakeServer(async (peer) => {
      const request = await peer.next();
      if (request.body.length !== 4 || request.body.readInt32BE() !== 80877103) return peer.end();
      await peer.startTls(cert.key, cert.cert, { minVersion: version, maxVersion: version });
      startup = (await peer.next()).body.toString();
      peer.write(error("FATAL", "28000", "reached over TLS"));
      peer.end();
    });
    try {
      const sql = postgres(`postgres://u@127.0.0.1:${server.port}/d?${query}`, { ...options, max: 1, connect_timeout: 3 });
      try {
        const e = await sql`select 1`.then(() => assert.fail("expected a refusal"), (e: Error) => e);
        if (startup !== undefined) {
          assert.equal(e.message, "reached over TLS");
          assert.doesNotMatch(startup, /ssl_(min|max)_protocol_version|requiressl|gssencmode/);
        }
        return { startup, error: e };
      } finally {
        await sql.end();
      }
    } finally {
      await server.close();
    }
  }

  for (const [key, match, mismatch] of [
    ["ssl_min_protocol_version", "TLSv1.3", "TLSv1.2"],
    ["ssl_max_protocol_version", "TLSv1.2", "TLSv1.3"],
  ] as const) {
    test(`${key} constrains the handshake, not the server's startup settings`, async () => {
      const query = `sslmode=require&${key}=${match}&application_name=hello%20world`;
      assert.match((await attempt(match, query)).startup!, /application_name\0hello world\0/);
      const blocked = await attempt(mismatch, query);
      assert.equal(blocked.startup, undefined);
      assert.match(blocked.error.message, /protocol version|unsupported protocol/i);
    });
  }

  test("a limit retains CA verification and the caller's tighter minimum", async () => {
    const query = "sslmode=verify-full&ssl_min_protocol_version=TLSv1.2";
    const denied = await attempt("TLSv1.3", query);
    assert.equal(denied.startup, undefined);
    assert.match(denied.error.message, /certificat|issuer/i);
    const trusted = query + "&sslrootcert=" + encodeURIComponent(certs.caPath);
    assert.ok((await attempt("TLSv1.3", trusted)).startup);
    const wrongName = await attempt("TLSv1.3", trusted, {}, certs.name);
    assert.equal(wrongName.startup, undefined);
    assert.match(wrongName.error.message, /not in|does not match/i);
    assert.ok((await attempt("TLSv1.3", trusted.replace("verify-full", "require"), {}, certs.name)).startup);
    const ssl = { ca: certs.ca, minVersion: "TLSv1.3" as const };
    assert.equal((await attempt("TLSv1.2", query, { ssl })).startup, undefined);
    assert.ok((await attempt("TLSv1.3", query, { ssl })).startup);
  });

  test("requiressl=1 requests TLS and never falls back", async () => {
    assert.ok((await attempt("TLSv1.3", "requiressl=1")).startup);
    const server = await fakeServer(async (peer) => {
      await peer.next();
      peer.write(Buffer.from("N"));
      await peer.next();
      peer.write(error("FATAL", "28000", "connected in plaintext"));
    });
    const sql = postgres(`postgres://u@127.0.0.1:${server.port}/d?requiressl=1`, { connect_timeout: 3 });
    try {
      await assert.rejects(sql`select 1`, { code: "SSL_NOT_SUPPORTED" });
    } finally {
      await sql.end();
      await server.close();
    }
  });

  test("a TLS requirement on any pool cannot be satisfied by plaintext or a conflicting range", () => {
    const base = "postgres://u@localhost/d";
    const requires = base + "?ssl_min_protocol_version=TLSv1.3";
    assert.throws(() => postgres(requires + "&sslmode=prefer"), /sslmode=require/);
    assert.throws(() => postgres(base, { watchUrl: requires, ssl: false }), /sslmode=require/);
    assert.throws(() => postgres(base, { replicas: [requires + "&ssl_max_protocol_version=TLSv1.2"] }), /minimum TLS version exceeds/);
    assert.throws(() => postgres(requires, { ssl: { maxVersion: "TLSv1.2" } }), /minimum TLS version exceeds/);
    assert.throws(() => postgres(requires, { ssl: { secureProtocol: "TLS_method" } }), /TLS context/);
    assert.throws(() => postgres(requires, { socket: () => assert.fail("must not connect") }), /custom connection/);
    assert.throws(() => postgres(base + "?ssl_min_protocol_version=invalid"), /ssl_min_protocol_version must be/);
  });

  test("a bound alone requires verified TLS and repeated bounds intersect, including encoded keys", async () => {
    const query = "ssl%5Fmin_protocol_version=TLSv1.3&ssl_min_protocol_version=TLSv1.2";
    assert.match((await attempt("TLSv1.3", query)).error.message, /certificat|issuer/i);
    const options = { ssl: { ca: certs.ca } };
    assert.equal((await attempt("TLSv1.2", query, options)).startup, undefined);
    assert.ok((await attempt("TLSv1.3", query, options)).startup);
    assert.deepEqual(Object.keys(options.ssl), ["ca"]);
  });

  test("the authority, startup settings and unrelated URLs stay postgres.js's", async () => {
    const base = "postgres://u@a:1111,b:2222/d?application_name=one%26two%3F&sslmode=prefer";
    const plain = postgres(base);
    const nonGss = postgres(base + "&gssencmode=disable");
    try {
      assert.deepEqual(nonGss.options.host, ["a", "b"]);
      assert.deepEqual(nonGss.options.port, [1111, 2222]);
      assert.equal(nonGss.options.connection.application_name, "one&two?");
      assert.equal(nonGss.options.ssl, "prefer");
      assert.deepEqual(nonGss.options.connection, plain.options.connection);
    } finally {
      await Promise.all([plain.end(), nonGss.end()]);
    }
  });
});

function nonGssUrl() {
  const target = new URL(url!);
  target.searchParams.set("gssencmode", "disable");
  target.searchParams.set("application_name", "non-gss");
  return target.href;
}

test("gssencmode=disable is a non-GSS connection, not a startup parameter", { skip: !url }, async () => {
  const sql = postgres(nonGssUrl());
  try {
    assert.equal((await sql`select current_setting('application_name') as name`)[0]!.name, "non-gss");
  } finally {
    await sql.end();
  }
});

test("a live subscription uses its own URL's client settings", { skip: await liveSkip(url) }, async () => {
  const sql = postgres(url, { watchUrl: nonGssUrl() });
  try {
    await using live = await sql`select 1 as n`.watch();
    assert.equal(live.data[0]!.n, 1);
  } finally {
    await sql.end();
  }
});
