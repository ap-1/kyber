// KyberAPI's authenticators, end to end: JWTs from a secret and from a JWKS, sessions in a
// table behind a signed cookie, kept live so a sign-out ends the live calls they opened, an
// introspection service, the cross-site check on cookies, and the configs refused at start.
import assert from "node:assert/strict";
import { createHash, createHmac, generateKeyPairSync, type KeyObject, sign as signWith } from "node:crypto";
import http from "node:http";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { after, before, describe, test } from "node:test";
import { ApiError, connect, type LiveStatus } from "../src/browser.ts";
import postgres, { type Sql } from "../src/index.ts";
import { Postgres } from "./reference/index.ts";
import { type FunctionServer, type ServeOptions, serve } from "../src/serve.ts";
import { dropWithWorker, liveSkip, sleep } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await liveSkip(url);
const DB = "kyber_test_serve_auth";
const SECRET = "a secret of the test's own, long enough for HS256";
const BETTER_AUTH_SECRET = "the secret Better Auth signs its cookie with";
const COOKIE = "better-auth.session_token";

type Todo = { id: string; owner: string; title: string };
type Api = {
  whoami: { args: {}; result: string | null; live: true };
  claims: { args: {}; result: Record<string, unknown> | null; live: true };
  role: { args: {}; result: string | null; live: true };
  my_todos: { args: {}; result: Todo[]; live: true };
  add_todo: { args: { title: string }; result: Todo | null; live: false };
};

const now = () => Math.floor(Date.now() / 1000);
const part = (o: object) => Buffer.from(JSON.stringify(o)).toString("base64url");
function hs256(claims: Record<string, unknown>): string {
  const body = `${part({ alg: "HS256", typ: "JWT" })}.${part(claims)}`;
  return `${body}.${createHmac("sha256", SECRET).update(body).digest("base64url")}`;
}
const bearer = (sub: string, extra: Record<string, unknown> = {}) => hs256({ sub, exp: now() + 3600, ...extra });

/** A key pair of each family a JWKS carries, and tokens signed with them. */
const keys = {
  rs: { alg: "RS256", pair: generateKeyPairSync("rsa", { modulusLength: 2048 }), sign: (d: Buffer, k: KeyObject) => signWith("sha256", d, k) },
  es: { alg: "ES256", pair: generateKeyPairSync("ec", { namedCurve: "P-256" }), sign: (d: Buffer, k: KeyObject) => signWith("sha256", d, { key: k, dsaEncoding: "ieee-p1363" }) },
  ed: { alg: "EdDSA", pair: generateKeyPairSync("ed25519"), sign: (d: Buffer, k: KeyObject) => signWith(null, d, k) },
};
function signed(kid: keyof typeof keys, claims: Record<string, unknown>, alg = keys[kid].alg): string {
  const body = `${part({ alg, kid, typ: "JWT" })}.${part(claims)}`;
  return `${body}.${keys[kid].sign(Buffer.from(body), keys[kid].pair.privateKey).toString("base64url")}`;
}
const idToken = (kid: keyof typeof keys, claims: Record<string, unknown> = {}) => signed(kid, { uid: "ivy", email: "ivy@example.test", iss: "https://idp.test", aud: "kyber", exp: now() + 3600, ...claims });

/** Better Auth's cookie: the session's token, a dot, and its HMAC-SHA256 in base64, percent-encoded. */
const betterAuthCookie = (token: string, secret = BETTER_AUTH_SECRET) => `${COOKIE}=${encodeURIComponent(`${token}.${createHmac("sha256", secret).update(token).digest("base64")}`)}`;

async function until(what: string, ok: () => boolean, ms = 10_000): Promise<void> {
  const deadline = Date.now() + ms;
  while (!ok()) {
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}`);
    await sleep(20);
  }
}

describe("KyberAPI's authenticators", { skip, concurrency: false }, () => {
  let admin: Postgres;
  let db: Sql;
  let dbUrl: string;
  let server: FunctionServer;
  let base: string;
  let idp: http.Server;
  let idpBase: string;
  let uploads: string;
  /** The introspection service's answers, by API key, and how often it was asked. */
  const answers = new Map<string, { status: number; body?: object }>();
  let introspections = 0;
  const warnings: string[] = [];
  const onWarning = (w: Error) => warnings.push(w.message);

  const post = (name: string, headers: Record<string, string> = {}, body: unknown = {}) =>
    fetch(`${base}/rpc/${name}`, { method: "POST", headers: { "content-type": "application/json", ...headers }, body: JSON.stringify(body) });
  const call = async (name: string, headers: Record<string, string> = {}) => {
    const res = await post(name, headers);
    return { status: res.status, body: (await res.json()) as unknown, headers: res.headers };
  };
  /** A session in Better Auth's own table, and the cookie a browser holds for it. */
  async function signIn(user: string, expires = "now() + interval '1 hour'"): Promise<{ token: string; cookie: string }> {
    const token = createHash("sha256").update(`${user}-${Math.random()}`).digest("hex").slice(0, 32);
    await db.unsafe(`insert into session (id, token, "userId", "expiresAt") values ($1, $2, $3, ${expires})`, [`s-${token}`, token, user]);
    return { token, cookie: betterAuthCookie(token) };
  }
  const start = (o: Partial<ServeOptions>) => serve({ url: dbUrl, schema: "api", ...o });

  before(async () => {
    process.on("warning", onWarning);
    admin = new Postgres(url!, { max: 2 });
    await dropWithWorker(admin, DB);
    await admin.query(`create database ${DB}`);
    await admin.query(`
      do $$ begin
        if not exists (select from pg_roles where rolname = 'kyber_serve_anon') then create role kyber_serve_anon; end if;
        if not exists (select from pg_roles where rolname = 'kyber_serve_user') then create role kyber_serve_user; end if;
        if not exists (select from pg_roles where rolname = 'kyber_serve_service') then create role kyber_serve_service; end if;
      end $$`);
    dbUrl = Object.assign(new URL(url!), { pathname: `/${DB}` }).href;
    db = postgres(dbUrl, { max: 2, onnotice: () => {} });
    await db.unsafe(`
      create extension kyber;
      create schema api;
      create schema auth;
      grant usage on schema api, auth to kyber_serve_anon, kyber_serve_user, kyber_serve_service;
      alter default privileges in schema api revoke execute on functions from public;
      create function auth.uid() returns text language sql stable
        return nullif(current_setting('request.jwt.claims', true), '')::jsonb ->> 'sub';

      -- Better Auth's session table, as its CLI makes it.
      create table session (
        id text primary key, "expiresAt" timestamptz not null, token text not null unique,
        "createdAt" timestamptz not null default now(), "updatedAt" timestamptz not null default now(),
        "ipAddress" text, "userAgent" text, "userId" text not null);
      -- A table of sessions of its own, keeping digests of its tokens.
      create table digests (token_hash text primary key, user_id text not null, expires_at timestamptz not null);

      create table todos (id bigint generated always as identity primary key, owner text not null default auth.uid(), title text not null);
      grant select, insert on todos to kyber_serve_user;
      create function api.whoami() returns text language sql stable return auth.uid();
      create function api.claims() returns jsonb language sql stable return nullif(current_setting('request.jwt.claims', true), '')::jsonb;
      create function api.role() returns text language sql stable return current_user;
      create function api.my_todos() returns setof todos language sql stable begin atomic select * from todos where owner = auth.uid() order by id; end;
      create function api.add_todo(title text) returns todos language sql begin atomic insert into todos (title) values (add_todo.title) returning *; end;
      grant execute on function api.whoami(), api.claims(), api.role() to kyber_serve_anon, kyber_serve_user, kyber_serve_service;
      grant execute on function api.my_todos(), api.add_todo(text) to kyber_serve_user;
    `);
    // An identity provider: its JWKS, and an introspection endpoint for API keys.
    idp = http.createServer((req, res) => {
      if (req.url === "/jwks.json") {
        const jwks = { keys: Object.entries(keys).map(([kid, k]) => ({ ...k.pair.publicKey.export({ format: "jwk" }), kid, use: "sig" })) };
        return void res.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify(jwks));
      }
      let body = "";
      req.on("data", (c) => (body += c));
      req.on("end", () => {
        introspections++;
        const key = new URLSearchParams(body).get("token") ?? "";
        assert.equal(req.headers.authorization, `Bearer ${key}`, "the key is sent both ways");
        const a = answers.get(key) ?? { status: 200, body: { active: false } };
        res.writeHead(a.status, { "content-type": "application/json" }).end(JSON.stringify(a.body ?? {}));
      });
    });
    await new Promise<void>((r) => idp.listen(0, "127.0.0.1", r));
    idpBase = `http://127.0.0.1:${(idp.address() as { port: number }).port}`;
    uploads = mkdtempSync(join(tmpdir(), "kyber-serve-auth-"));
    server = await start({
      auth: {
        bearer: { jwt: { secret: SECRET, role: "kyber_serve_user" } },
        idp: { jwt: { from: { header: "x-id-token" }, jwks: `${idpBase}/jwks.json`, issuer: "https://idp.test", audience: "kyber", role: "kyber_serve_user", map: { sub: { from: "uid", required: true }, email: "email" } } },
        session: { sql: { from: { cookie: COOKIE, unsign: BETTER_AUTH_SECRET }, query: `select "userId" as sub, "expiresAt" as exp from session where token = $1`, role: "kyber_serve_user" } },
        digest: { sql: { from: { cookie: "sid", hash: "sha256" }, query: "select user_id as sub, expires_at as exp from digests where token_hash = $1 and expires_at > now()", role: "kyber_serve_user" } },
        service: { http: { from: { header: "x-api-key" }, url: `${idpBase}/introspect`, expect: { active: true }, map: { sub: { from: "sub", required: true } }, cache: 1, role: "kyber_serve_service" } },
      },
      anon: "kyber_serve_anon",
      cors: ["https://app.test"],
      uploads: { dir: uploads },
    });
    base = await server.listen(0);
  });

  after(async () => {
    process.off("warning", onWarning);
    await server?.close();
    await new Promise((r) => idp?.close(r));
    await db?.end();
    if (admin) {
      await dropWithWorker(admin, DB);
      await admin.end();
    }
    if (uploads) rmSync(uploads, { recursive: true, force: true });
  });

  test("a request runs as its authenticator's role, whatever role its token claims", async () => {
    const token = bearer("ada", { role: "postgres", iat: now() });
    assert.deepEqual((await call("role", { authorization: `Bearer ${token}` })).body, "kyber_serve_user");
    assert.deepEqual((await call("claims", { authorization: `Bearer ${token}` })).body, { role: "postgres", sub: "ada" }, "every claim but exp, iat and nbf");
    assert.deepEqual((await call("role")).body, "kyber_serve_anon");
    assert.deepEqual((await call("claims")).body, {});
  });

  test("a JWT from a JWKS is verified with the key it names, which must sign its algorithm", async () => {
    for (const kid of ["rs", "es", "ed"] as const) {
      const r = await call("claims", { "x-id-token": idToken(kid) });
      assert.deepEqual(r.body, { email: "ivy@example.test", sub: "ivy" }, `${kid}: the claims as mapped`);
    }
    const refused = async (token: string, why: RegExp) => {
      const r = await call("whoami", { "x-id-token": token });
      assert.equal(r.status, 401, String(why));
      assert.match((r.body as { message: string }).message, why);
      assert.equal(r.headers.get("www-authenticate"), "Bearer, x-id-token, Cookie, x-api-key");
    };
    await refused(signed("rs", { uid: "ivy", iss: "https://idp.test", aud: "kyber", exp: now() + 60 }, "ES256"), /does not sign ES256/);
    await refused(idToken("es", { iss: "https://elsewhere.test" }), /issuer/);
    await refused(idToken("es", { aud: "another" }), /audience/);
    await refused(idToken("ed", { exp: undefined }), /needs an exp/);
    await refused(idToken("ed", { uid: undefined }), /has no uid/);
    await refused(`${idToken("rs").slice(0, -8)}AAAAAAAA`, /signature/);
    const noExp = await call("whoami", { authorization: `Bearer ${hs256({ sub: "ada" })}` });
    assert.equal(noExp.status, 401);
  });

  test("a JWKS that cannot be read is 503, not 401", async () => {
    const closed = http.createServer();
    await new Promise<void>((r) => closed.listen(0, "127.0.0.1", r));
    const port = (closed.address() as { port: number }).port;
    await new Promise((r) => closed.close(r));
    const other = await start({ auth: { idp: { jwt: { jwks: `http://127.0.0.1:${port}/jwks.json` } } } });
    try {
      const at = await other.listen(0);
      const res = await fetch(`${at}/rpc/whoami`, { method: "POST", headers: { authorization: `Bearer ${idToken("rs")}` }, body: "{}" });
      assert.equal(res.status, 503);
      assert.equal(((await res.json()) as { code: string }).code, "KY503");
    } finally {
      await other.close();
    }
  });

  test("the first credential a request carries decides who it is", async () => {
    const { cookie } = await signIn("bo");
    assert.equal((await call("whoami", { authorization: `Bearer ${bearer("ada")}`, cookie, origin: base })).body, "ada");
    assert.equal((await call("whoami", { "x-id-token": idToken("es"), cookie, origin: base })).body, "ivy");
    assert.equal((await call("whoami", { cookie, origin: base })).body, "bo");
  });

  test("a cookie's session is the row its query finds, and a cookie that is no good is no credential", async () => {
    const { token, cookie } = await signIn("cy");
    const h = { cookie, origin: base };
    assert.equal((await call("whoami", h)).body, "cy");
    assert.deepEqual((await call("claims", h)).body, { sub: "cy" }, "the row's columns but exp");
    const forged = { cookie: betterAuthCookie(token, "a secret the server does not have"), origin: base };
    const unknown = { cookie: betterAuthCookie("no-such-token"), origin: base };
    const expired = { cookie: (await signIn("cy", "now() - interval '1 minute'")).cookie, origin: base };
    for (const [what, headers] of [["forged", forged], ["unknown", unknown], ["expired", expired]] as const) {
      assert.equal((await call("whoami", headers)).body, null, `${what}: anonymous, so a page anyone may read still works`);
      assert.equal((await call("my_todos", headers)).status, 401, `${what}: and one only a signed-in caller may call says to sign in`);
    }
    const stale = await call("whoami", { authorization: `Bearer ${bearer("ada").slice(0, -4)}AAAA` });
    assert.equal(stale.status, 401, "a bearer token that is no good is 401, so the client fetches a fresh one");
  });

  test("a request that writes with a cookie must come from this site", async () => {
    const { cookie } = await signIn("dee");
    const status = async (headers: Record<string, string>) => (await post("whoami", { cookie, ...headers })).status;
    assert.equal(await status({ origin: base }), 200, "this origin");
    assert.equal(await status({ origin: "https://evil.example" }), 403, "another origin");
    assert.equal(await status({ "sec-fetch-site": "same-origin" }), 200);
    assert.equal(await status({ "sec-fetch-site": "same-site" }), 403, "a sibling subdomain is another site");
    assert.equal(await status({}), 403, "a request that names no page");
    const listed = await post("whoami", { cookie, origin: "https://app.test" });
    assert.equal(listed.status, 200, "an origin cors lists");
    assert.equal(listed.headers.get("access-control-allow-credentials"), "true");
    assert.equal((await post("whoami", { authorization: `Bearer ${bearer("ada")}`, origin: "https://evil.example" })).status, 200, "a bearer token is not sent by itself");
    const preflight = await fetch(`${base}/rpc/whoami`, { method: "OPTIONS", headers: { origin: "https://app.test" } });
    assert.match(preflight.headers.get("access-control-allow-headers") ?? "", /x-id-token.*x-api-key/);
  });

  test("a sign-out ends the live calls its session opened, at the commit that deletes it", async () => {
    const { token, cookie } = await signIn("eve");
    const api = connect<Api>(base, { headers: { cookie, origin: base } });
    await api.add_todo({ title: "eve's" });
    const errors: ApiError[] = [];
    const live = await api.my_todos.watch({}, { onError: (e) => errors.push(e) });
    assert.deepEqual(
      live.data.map((t) => t.title),
      ["eve's"],
    );
    await db.unsafe("delete from session where token = $1", [token]);
    const deleted = Date.now();
    await until("the live call's end", () => errors.length > 0);
    assert.ok(Date.now() - deleted < 3000, `ended ${Date.now() - deleted} ms after the commit`);
    assert.equal(errors[0]!.status, 401, "its reconnect, as nobody, may not call my_todos");
    assert.equal(live.status, "error");
    assert.equal((await call("whoami", { cookie, origin: base })).body, null, "and the cookie is no credential now");
  });

  test("a session renewed keeps its live calls, and one changed reopens them as its new caller", async () => {
    const { token, cookie } = await signIn("fay");
    const api = connect<Api>(base, { headers: { cookie, origin: base } });
    await api.add_todo({ title: "fay's" });
    const statuses: LiveStatus[] = [];
    await using live = await api.my_todos.watch({}, { onStatus: (s) => statuses.push(s) });
    statuses.length = 0;
    await db.unsafe(`update session set "expiresAt" = "expiresAt" + interval '1 day', "updatedAt" = now() where token = $1`, [token]);
    await sleep(500);
    await db.unsafe("insert into todos (owner, title) values ('fay', 'after the renewal')");
    await until("the change after the renewal", () => live.data.length === 2);
    assert.equal(statuses.length, 0, "a renewal is not a new caller");
    await db.unsafe(`update session set "userId" = 'gus' where token = $1`, [token]);
    await until("the reopened call", () => statuses.includes("connecting") && live.status === "live" && live.data.length === 0);
    assert.equal(await api.whoami(), "gus");
  });

  test("a credential good for longer than a timer can wait keeps its live calls", async () => {
    // Node fires a timer of more than 2^31 - 1 ms (24.8 days) at once.
    const api = connect<Api>(base, { token: () => bearer("ada", { exp: now() + 365 * 86400 }) });
    const statuses: LiveStatus[] = [];
    await using live = await api.whoami.watch({}, { onStatus: (s) => statuses.push(s) });
    statuses.length = 0;
    await sleep(300);
    assert.equal(live.status, "live");
    assert.equal(statuses.length, 0);
  });

  test("a session query that reads the clock is read once a request, not live", async () => {
    const sid = "a session id of the digest table's";
    await db.unsafe("insert into digests values ($1, 'hal', now() + interval '1 hour')", [createHash("sha256").update(sid).digest("hex")]);
    const h = { cookie: `sid=${sid}`, origin: base };
    assert.equal((await call("whoami", h)).body, "hal");
    assert.ok(
      warnings.some((w) => w.includes("auth.digest") && w.includes("read once a request")),
      warnings.join("\n"),
    );
    assert.equal((await call("whoami", h)).body, "hal");
    await db.unsafe("delete from digests");
    assert.equal((await call("whoami", h)).body, null);
  });

  test("an introspection service decides an API key, and its answer is kept for the cache's seconds", async () => {
    answers.set("k1", { status: 200, body: { active: true, sub: "svc", scope: "read" } });
    answers.set("k2", { status: 401 });
    answers.set("k3", { status: 500 });
    introspections = 0;
    const r = await call("claims", { "x-api-key": "k1" });
    assert.deepEqual(r.body, { sub: "svc" });
    assert.equal((await call("role", { "x-api-key": "k1" })).body, "kyber_serve_service");
    assert.equal(introspections, 1, "the second request read the cache");
    answers.set("k1", { status: 200, body: { active: false } });
    assert.equal((await call("whoami", { "x-api-key": "k1" })).body, "svc", "a revocation waits out the cache");
    await sleep(1100);
    assert.equal((await call("whoami", { "x-api-key": "k1" })).status, 401);
    assert.equal((await call("whoami", { "x-api-key": "k2" })).status, 401, "a key the service refuses");
    assert.equal((await call("whoami", { "x-api-key": "k3" })).status, 503, "a service that cannot answer");
  });

  test("an upload is kept under the sub of a cookie's session", async () => {
    const { cookie } = await signIn("ian");
    const api = connect<Api>(base, { headers: { cookie, origin: base } });
    const file = await api.$upload(new Blob(["hi"], { type: "text/plain" }), "a.txt");
    assert.match(file.key, /^ian\/[0-9a-f-]{36}$/);
  });

  test("a bearer token sent to a server that reads none is refused, not run as nobody", async () => {
    const other = await start({ auth: { session: { sql: { from: { cookie: COOKIE, unsign: BETTER_AUTH_SECRET }, query: "select 1 as sub where $1 = ''" } } } });
    try {
      const at = await other.listen(0);
      const res = await fetch(`${at}/rpc/whoami`, { method: "POST", headers: { authorization: `Bearer ${bearer("ada")}` }, body: "{}" });
      assert.equal(res.status, 401);
      assert.match(((await res.json()) as { message: string }).message, /No authenticator reads an Authorization header/);
    } finally {
      await other.close();
    }
  });

  test("an authenticator written wrong stops the server from starting, and says why", async () => {
    const jwt = { secret: SECRET };
    const cases: [NonNullable<ServeOptions["auth"]>, RegExp][] = [
      [{ a: { jwt }, b: { jwt } }, /auth\.b reads the credential auth\.a does/],
      [{ a: { jwt: { ...jwt, audiences: "x" } as never } }, /jwt has no key audiences/],
      [{ a: { jwt, sql: { query: "$1" } } as never }, /one of \{ jwt/],
      [{ a: { toString: {} } as never }, /one of \{ jwt/],
      [{ a: { jwt: { secret: SECRET, jwks: "https://x.test/jwks.json" } } }, /a secret or a jwks, one of them/],
      [{ a: { jwt: { secret: "short" } } }, /at least 32 characters/],
      [{ a: { sql: { query: "select 1" } } }, /given the credential as \$1/],
      [{ a: { sql: { query: "select $1", from: { header: "x-a", cookie: "a" } } } }, /a header or a cookie, one of them/],
      [{ a: { jwt: { ...jwt, from: { header: "x-a", hash: "sha256" } } } }, /from\.hash is for sql and http/],
      [{ "a-b": { jwt } }, /a name is a letter/],
      [{ a: { http: { url: "ftp://x.test" } } }, /url is an http or https URL/],
      [{ a: { jwt: { ...jwt, map: { sub: { form: "uid" } as never } } } }, /map\.sub is the name/],
    ];
    for (const [auth, why] of cases) await assert.rejects(start({ auth }), why, String(why));
  });
});
