// KyberAPI's `jwt` authenticator against real identity providers, each with a token the
// provider itself issued. Each provider runs where its variables are set and skips where they are not:
//
//   Supabase Auth   SUPABASE_URL, SUPABASE_TOKEN (a user's access token)
//   Neon Auth       NEON_AUTH_URL (the branch's auth base URL), NEON_AUTH_TOKEN (from its /token)
//   Google          GOOGLE_ID_TOKEN (`gcloud auth print-identity-token --audiences=…`), GOOGLE_AUDIENCE
//   Firebase        FIREBASE_PROJECT_ID, FIREBASE_ID_TOKEN
//   Clerk           CLERK_JWKS_URL, CLERK_ISSUER, CLERK_TOKEN
//   Keycloak        KEYCLOAK_ISSUER (the realm's URL), KEYCLOAK_TOKEN
//
// Tokens expire (Neon's in 15 minutes, Supabase's in an hour), so mint them just before the run.
import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";
import postgres from "../src/index.ts";
import { Postgres } from "./reference/index.ts";
import type { JwtAuthenticator } from "../src/auth.ts";
import { serve } from "../src/serve.ts";

const url = process.env.KYBER_TEST_PG;
const DB = "kyber_test_serve_providers";

const providers: { name: string; env: string[]; token: string; jwt: (e: Record<string, string>) => JwtAuthenticator }[] = [
  { name: "Supabase Auth", env: ["SUPABASE_URL", "SUPABASE_TOKEN"], token: "SUPABASE_TOKEN", jwt: (e) => ({ jwks: `${e.SUPABASE_URL}/auth/v1/.well-known/jwks.json`, issuer: `${e.SUPABASE_URL}/auth/v1`, audience: "authenticated" }) },
  { name: "Neon Auth", env: ["NEON_AUTH_URL", "NEON_AUTH_TOKEN"], token: "NEON_AUTH_TOKEN", jwt: (e) => ({ jwks: `${e.NEON_AUTH_URL}/.well-known/jwks.json`, issuer: new URL(e.NEON_AUTH_URL!).origin, audience: new URL(e.NEON_AUTH_URL!).origin }) },
  { name: "Google", env: ["GOOGLE_ID_TOKEN", "GOOGLE_AUDIENCE"], token: "GOOGLE_ID_TOKEN", jwt: (e) => ({ jwks: "https://www.googleapis.com/oauth2/v3/certs", issuer: "https://accounts.google.com", audience: e.GOOGLE_AUDIENCE! }) },
  {
    name: "Firebase",
    env: ["FIREBASE_PROJECT_ID", "FIREBASE_ID_TOKEN"],
    token: "FIREBASE_ID_TOKEN",
    jwt: (e) => ({ jwks: "https://www.googleapis.com/service_accounts/v1/jwk/securetoken@system.gserviceaccount.com", issuer: `https://securetoken.google.com/${e.FIREBASE_PROJECT_ID}`, audience: e.FIREBASE_PROJECT_ID! }),
  },
  { name: "Clerk", env: ["CLERK_JWKS_URL", "CLERK_ISSUER", "CLERK_TOKEN"], token: "CLERK_TOKEN", jwt: (e) => ({ jwks: e.CLERK_JWKS_URL!, issuer: e.CLERK_ISSUER! }) },
  { name: "Keycloak", env: ["KEYCLOAK_ISSUER", "KEYCLOAK_TOKEN"], token: "KEYCLOAK_TOKEN", jwt: (e) => ({ jwks: `${e.KEYCLOAK_ISSUER}/protocol/openid-connect/certs`, issuer: e.KEYCLOAK_ISSUER! }) },
];

const ready = providers.filter((p) => p.env.every((k) => process.env[k]));
const skip = !url ? "KYBER_TEST_PG names no test database" : ready.length ? false : `no provider's variables are set (${providers.map((p) => p.env.join(" and ")).join("; ")})`;

describe("the jwt authenticator, with each provider's own tokens", { skip, concurrency: false }, () => {
  let admin: Postgres;
  let dbUrl: string;

  before(async () => {
    admin = new Postgres(url!, { max: 1 });
    await admin.query(`drop database if exists ${DB} with (force)`);
    await admin.query(`create database ${DB}`);
    await admin.query("do $$ begin if not exists (select from pg_roles where rolname = 'kyber_serve_user') then create role kyber_serve_user; end if; end $$");
    dbUrl = Object.assign(new URL(url!), { pathname: `/${DB}` }).href;
    const db = postgres(dbUrl, { max: 1, onnotice: () => {} });
    try {
      await db.unsafe(`
        create schema api;
        grant usage on schema api to kyber_serve_user;
        create function api.claims() returns jsonb language sql stable return nullif(current_setting('request.jwt.claims', true), '')::jsonb;
        create function api.role() returns text language sql stable return current_user;
        grant execute on all functions in schema api to kyber_serve_user;`);
    } finally {
      await db.end();
    }
  });

  after(async () => {
    if (!admin) return;
    await admin.query(`drop database if exists ${DB} with (force)`);
    await admin.end();
  });

  for (const p of providers) {
    const missing = p.env.filter((k) => !process.env[k]);
    test(p.name, { skip: missing.length ? `${missing.join(" and ")} not set` : false }, async () => {
      const e = process.env as Record<string, string>;
      const token = e[p.token]!;
      const issued = JSON.parse(Buffer.from(token.split(".")[1]!, "base64url").toString()) as { sub: string; exp: number };
      assert.ok(issued.exp * 1000 > Date.now(), `${p.token} expired at ${new Date(issued.exp * 1000).toISOString()}: mint a fresh one`);
      const config = p.jwt(e);
      const server = await serve({ url: dbUrl, schema: "api", auth: { idp: { jwt: { ...config, role: "kyber_serve_user", map: { sub: { from: "sub", required: true }, email: "email" } } } }, anon: null });
      try {
        const base = await server.listen(0);
        const call = async (name: string, bearer: string) => {
          const res = await fetch(`${base}/rpc/${name}`, { method: "POST", headers: { authorization: `Bearer ${bearer}` }, body: "{}" });
          return { status: res.status, body: (await res.json()) as unknown };
        };
        const claims = await call("claims", token);
        assert.equal(claims.status, 200, JSON.stringify(claims.body));
        assert.equal((claims.body as { sub: string }).sub, issued.sub, "the provider's sub");
        assert.deepEqual((await call("role", token)).body, "kyber_serve_user", "the authenticator's role, not one the token claims");
        const [h, b, s] = token.split(".") as [string, string, string];
        const tampered = `${h}.${Buffer.from(JSON.stringify({ ...JSON.parse(Buffer.from(b, "base64url").toString()), sub: "someone-else" })).toString("base64url")}.${s}`;
        assert.equal((await call("claims", tampered)).status, 401, "a payload changed after signing");
        if (config.audience !== undefined) {
          const other = await serve({ url: dbUrl, schema: "api", auth: { idp: { jwt: { ...config, audience: "another-audience" } } }, anon: null });
          try {
            const at = await other.listen(0);
            const res = await fetch(`${at}/rpc/claims`, { method: "POST", headers: { authorization: `Bearer ${token}` }, body: "{}" });
            assert.equal(res.status, 401, "the same token, for another audience");
          } finally {
            await other.close();
          }
        }
      } finally {
        await server.close();
      }
    });
  }
});
