// Who a request is, for the function server. Each authenticator has a name of your choosing and reads
// one credential, from a header or a cookie: a JWT it verifies (`jwt`), a session it looks up in a
// table (`sql`), or a token an introspection service vouches for (`http`). They are tried in the order
// written, and the first whose credential a request carries decides who it is.
//
//   auth: {
//     clerk: { jwt: { jwks: "https://clerk.example.com/.well-known/jwks.json", issuer: "https://clerk.example.com" } },
//     session: { sql: { from: { cookie: "better-auth.session_token", unsign: process.env.BETTER_AUTH_SECRET },
//                       query: `select "userId" as sub, "expiresAt" as exp from session where token = $1` } },
//   }
//
// What it verified becomes the claims Postgres sees in `request.jwt.claims`, and the request runs as the
// authenticator's role, never one the credential names. A `sql` lookup is a live query, so a session
// deleted at sign-out ends the live calls it opened at that commit.
import { createHash, createHmac, timingSafeEqual } from "node:crypto";
import type http from "node:http";
import type { Sql } from "./compat.ts";
import { type Claims, type JwtOptions, KeysUnavailable, TokenError, verifier } from "./jwt.ts";

/** Where a credential is read from: `Authorization: Bearer <credential>` by default. */
export interface From {
  /** A header's name. */
  header?: string;
  /** The scheme its value starts with, which is taken off: `Bearer`. */
  scheme?: string;
  /** Or a cookie's name. */
  cookie?: string;
  /** The secret of a value signed as `<value>.<base64 HMAC-SHA256 of value>`, as Better Auth signs its cookie: the value is checked, and taken without its signature. */
  unsign?: string;
  /** `sha256`: the value's SHA-256 in hex, for a table that keeps digests of its tokens. Not for a `jwt`. */
  hash?: "sha256";
}

/**
 * The claims Postgres sees, each by name from a claim of the JWT, a column of the session's row or a
 * key of the introspection's answer. Without it, all of them but `exp`, `iat` and `nbf`.
 */
export type ClaimMap = Record<string, string | { from: string; required?: boolean }>;

interface Common {
  from?: From;
  /** The role its requests run as: `authenticated` by default. */
  role?: string;
  map?: ClaimMap;
}

export interface JwtAuthenticator extends Common, JwtOptions {}

export interface SqlAuthenticator extends Common {
  /**
   * One statement, given the credential as `$1`, run as the server's own role. No row is a credential
   * that is no good, and one row's columns are its claims, with `exp`, a time, when it stops being
   * good. It is kept live while it is in use, so it reads no clock: compare `exp` here, not `now()`.
   */
  query: string;
}

export interface HttpAuthenticator extends Common {
  /** Sent the credential as `Authorization: Bearer` and as the form field `token`, as RFC 7662 introspection takes it; its answer is a JSON object. */
  url: string;
  /** Keys its answer must have, with these values: `{ "active": true }`. */
  expect?: Record<string, unknown>;
  /** Seconds to wait for its answer: 5 by default. */
  timeout?: number;
  /** Seconds its answer is kept: none by default. A token revoked there is still good here for as long. */
  cache?: number;
}

export type Authenticator = { jwt: JwtAuthenticator } | { sql: SqlAuthenticator } | { http: HttpAuthenticator };

/** Who a request runs as. */
export interface Caller {
  role: string;
  /** What Postgres sees in `request.jwt.claims`. */
  claims: Claims;
  /** Whether a credential was verified. */
  signedIn: boolean;
  /** When the credential stops being good, in seconds since the epoch. */
  exp: number | null;
  /** Whether it came from a cookie, which a browser sends on a request another site makes. */
  cookie: boolean;
  /** Calls back when the session a `sql` lookup found changes, ends or can no longer be followed. */
  follow?: (listener: SessionListener) => () => void;
}

export type SessionEvent = { kind: "changed"; claims: Claims; exp: number | null } | { kind: "ended" } | { kind: "lost"; error: unknown };
export type SessionListener = (event: SessionEvent) => void;

/** A credential that is no good: 401, or an anonymous request where it came from a cookie. */
export class Invalid extends Error {
  override name = "Invalid";
}

/** What decides whether a credential is good could not answer: 503. */
export class Unavailable extends Error {
  override name = "Unavailable";
}

export interface Authenticators {
  /** The request's caller, or `Invalid` or `Unavailable`. A cookie that is no good is no credential. */
  identify(req: http.IncomingMessage): Promise<Caller>;
  /** The `WWW-Authenticate` of a 401: each scheme a credential is read with. */
  readonly challenge: string;
  /** The headers credentials are read from, which a browser on another origin must be let send. */
  readonly headers: string[];
  close(): Promise<void>;
}

/** Claims no identity is made of: two tokens of one session are one caller, with one live query. */
const SKIPPED = new Set(["exp", "iat", "nbf"]);
/** How long a session no live call follows stays live after it was last used. */
const IDLE_MS = 60_000;
/** How long after a session could not be followed live, for a reason other than its query, sessions are read once a request. */
const RETRY_MS = 30_000;
const NAME = /^[A-Za-z_][A-Za-z0-9_]*$/;
const TOKEN = /^[!#$%&'*+.^_`|~0-9A-Za-z-]+$/;

interface Verified {
  claims: Claims;
  exp: number | null;
  follow?: (listener: SessionListener) => () => void;
}

interface Verifier {
  name: string;
  source: Source;
  role: string;
  map: ClaimMap | undefined;
  verify(value: string): Promise<Verified>;
  close?(): Promise<void>;
}

/** The authenticators of `auth`, checked, or an error naming what is wrong with them. */
export function authenticators(auth: Record<string, Authenticator> | undefined, anon: string | null, sql: Sql): Authenticators {
  const verifiers = Object.entries(auth ?? {}).map(([name, a]) => build(name, a, sql));
  for (const [i, v] of verifiers.entries()) {
    const earlier = verifiers.slice(0, i).find((w) => w.source.place === v.source.place);
    if (earlier) throw new Error(`auth.${v.name} reads the credential auth.${earlier.name} does (${v.source.place}), and the first whose credential a request carries decides, so auth.${v.name} would never run`);
  }
  const readsBearer = verifiers.some((v) => v.source.header === "authorization");
  const challenge = [...new Set(verifiers.map((v) => v.source.scheme))].join(", ") || "Bearer";
  const anonymous = (): Caller => {
    if (anon === null) throw new Invalid("A credential is required");
    return { role: anon, claims: {}, signedIn: false, exp: null, cookie: false };
  };
  return {
    challenge,
    headers: verifiers.flatMap((v) => (v.source.header ? [v.source.header] : [])),
    async identify(req) {
      for (const v of verifiers) {
        const value = v.source.read(req);
        if (value === undefined) continue;
        let verified: Verified;
        try {
          if (value === null) throw new Invalid(`auth.${v.name}: its signature does not verify`);
          verified = await v.verify(value);
          if (verified.exp !== null && verified.exp * 1000 <= Date.now()) throw new Invalid(`auth.${v.name}: the credential has expired`);
          verified = { ...verified, claims: mapped(v, verified.claims) };
        } catch (e) {
          if (e instanceof TokenError) e = new Invalid(`auth.${v.name}: ${e.message}`);
          if (e instanceof KeysUnavailable) e = new Unavailable(`auth.${v.name}: ${e.message}`);
          // A stale cookie is no credential, so a page anyone may read still works for a browser holding one.
          if (e instanceof Invalid && v.source.cookie) return anonymous();
          throw e;
        }
        const caller: Caller = { role: v.role, claims: verified.claims, signedIn: true, exp: verified.exp, cookie: v.source.cookie };
        const follow = verified.follow;
        // What a live call compares is the claims as mapped, so the session's row is mapped as it changes.
        if (follow)
          caller.follow = (listener) =>
            follow((e) => {
              if (e.kind !== "changed") return listener(e);
              let claims: Claims;
              try {
                claims = mapped(v, e.claims);
              } catch {
                return listener({ kind: "ended" });
              }
              listener({ kind: "changed", claims, exp: e.exp });
            });
        return caller;
      }
      // A token sent to a server that reads none would otherwise run, quietly, as nobody.
      if (!readsBearer && /^bearer\s/i.test(req.headers.authorization ?? "")) throw new Invalid("No authenticator reads an Authorization header");
      return anonymous();
    },
    async close() {
      await Promise.all(verifiers.map((v) => v.close?.()));
    },
  };
}

function mapped(v: Verifier, claims: Claims): Claims {
  if (!v.map) return Object.fromEntries(Object.entries(claims).filter(([k]) => !SKIPPED.has(k)));
  const out: Claims = {};
  for (const [name, spec] of Object.entries(v.map)) {
    const from = typeof spec === "string" ? spec : spec.from;
    const value = claims[from] ?? null;
    if (value === null && typeof spec === "object" && spec.required) throw new Invalid(`auth.${v.name}: the credential has no ${from}`);
    out[name] = value;
  }
  return out;
}

// ---------------------------------------------------------------------------------------------

const KEYS = {
  jwt: ["from", "role", "map", "secret", "jwks", "issuer", "audience"],
  sql: ["from", "role", "map", "query"],
  http: ["from", "role", "map", "url", "expect", "timeout", "cache"],
} as const;

function build(name: string, a: Authenticator, sql: Sql): Verifier {
  const fail = (message: string): never => {
    throw new Error(`auth.${name}: ${message}`);
  };
  if (!NAME.test(name)) fail("a name is a letter or _, then letters, digits and _");
  if (typeof a !== "object" || a === null || Object.keys(a).length !== 1 || !Object.hasOwn(KEYS, Object.keys(a)[0]!))
    fail(`an authenticator is one of { jwt: {…} }, { sql: {…} } and { http: {…} }`);
  const kind = Object.keys(a)[0] as keyof typeof KEYS;
  const spec = (a as unknown as Record<string, Common & Record<string, unknown>>)[kind]!;
  if (typeof spec !== "object" || spec === null) fail(`${kind} takes an object`);
  for (const k of Object.keys(spec)) if (!(KEYS[kind] as readonly string[]).includes(k)) fail(`${kind} has no key ${k}; its keys are ${KEYS[kind].join(", ")}`);
  if (spec.role !== undefined && (typeof spec.role !== "string" || !spec.role)) fail("role is a role's name");
  const map = spec.map;
  if (map !== undefined) {
    if (typeof map !== "object" || map === null || !Object.keys(map).length) fail("map names at least one claim");
    for (const [k, v] of Object.entries(map))
      if (!(typeof v === "string" && v) && !(typeof v === "object" && v !== null && typeof v.from === "string" && Object.keys(v).every((x) => x === "from" || x === "required")))
        fail(`map.${k} is the name it is read from, or { from, required }`);
  }
  const source = new Source(name, spec.from);
  const base = { name, source, role: spec.role ?? "authenticated", map };
  if (kind === "jwt") {
    const j = spec as JwtAuthenticator;
    if ((j.secret === undefined) === (j.jwks === undefined)) fail("a jwt takes a secret or a jwks, one of them");
    if (j.from?.hash) fail("a jwt is verified as it is sent, so from.hash is for sql and http");
    let verify: ReturnType<typeof verifier>;
    try {
      verify = verifier(j);
    } catch (e) {
      return fail((e as Error).message);
    }
    return {
      ...base,
      async verify(token) {
        const claims = await verify(token);
        return { claims, exp: seconds(name, claims.exp) };
      },
    };
  }
  if (kind === "sql") {
    const s = spec as unknown as SqlAuthenticator;
    if (typeof s.query !== "string" || !s.query.includes("$1")) fail("query is one statement, given the credential as $1");
    const sessions = new Sessions(name, s.query, sql);
    return { ...base, verify: (value) => sessions.verify(value), close: () => sessions.close() };
  }
  const h = spec as unknown as HttpAuthenticator;
  if (typeof h.url !== "string" || !/^https?:\/\//.test(h.url)) fail("url is an http or https URL");
  if (h.expect !== undefined && (typeof h.expect !== "object" || h.expect === null)) fail("expect is an object");
  for (const k of ["timeout", "cache"] as const) if (h[k] !== undefined && !(typeof h[k] === "number" && h[k] > 0)) fail(`${k} is a number of seconds`);
  return { ...base, ...introspection(name, h) };
}

/** The `exp` of what a verifier vouched for, as seconds since the epoch. */
function seconds(name: string, v: unknown): number | null {
  if (v === null || v === undefined || v === "infinity") return null;
  if (v === "-infinity") return 0;
  const s = typeof v === "number" ? v : v instanceof Date ? v.getTime() / 1000 : typeof v === "string" ? Date.parse(v) / 1000 : NaN;
  if (!Number.isFinite(s)) throw new Invalid(`auth.${name}: its exp is not a time`);
  return s;
}

// ---------------------------------------------------------------------------------------------

/** Where one authenticator's credential is, and how it is read: undefined when absent, null when its signature fails. */
class Source {
  readonly header: string | undefined;
  readonly cookie: boolean;
  /** One per place a credential is read from, to find two authenticators reading the same one. */
  readonly place: string;
  /** How a 401 names it in `WWW-Authenticate`. */
  readonly scheme: string;
  readonly #name: string;
  readonly #prefix: string | undefined;
  readonly #unsign: string | undefined;
  readonly #hash: boolean;

  constructor(name: string, from: From | undefined) {
    const fail = (message: string): never => {
      throw new Error(`auth.${name}: from: ${message}`);
    };
    const f = from ?? { header: "authorization", scheme: "Bearer" };
    if (typeof f !== "object" || f === null) fail("from is an object");
    for (const k of Object.keys(f)) if (!["header", "scheme", "cookie", "unsign", "hash"].includes(k)) fail(`it has no key ${k}`);
    if ((f.header === undefined) === (f.cookie === undefined)) fail("a credential is in a header or a cookie, one of them");
    if (f.header !== undefined && (typeof f.header !== "string" || !TOKEN.test(f.header))) fail(`${String(f.header)} is not a header's name`);
    if (f.cookie !== undefined && (typeof f.cookie !== "string" || !TOKEN.test(f.cookie))) fail(`${String(f.cookie)} is not a cookie's name`);
    if (f.scheme !== undefined && (f.cookie !== undefined || typeof f.scheme !== "string" || !TOKEN.test(f.scheme))) fail("a scheme is a word a header's value starts with");
    if (f.unsign !== undefined && (typeof f.unsign !== "string" || !f.unsign)) fail("unsign is the secret the value is signed with");
    if (f.hash !== undefined && f.hash !== "sha256") fail("hash is sha256");
    this.#name = f.cookie ?? f.header!.toLowerCase();
    this.header = f.header?.toLowerCase();
    this.cookie = f.cookie !== undefined;
    this.#prefix = f.scheme;
    this.#unsign = f.unsign;
    this.#hash = f.hash === "sha256";
    this.place = this.cookie ? `the cookie ${f.cookie}` : `the header ${this.header}${f.scheme ? ` after ${f.scheme.toLowerCase()}` : ""}`;
    this.scheme = this.cookie ? "Cookie" : (f.scheme ?? f.header!);
  }

  read(req: http.IncomingMessage): string | null | undefined {
    let value: string | undefined;
    if (this.cookie) value = cookie(req.headers.cookie, this.#name);
    else {
      const raw = req.headers[this.#name];
      value = (Array.isArray(raw) ? raw[0] : raw)?.trim();
      if (value !== undefined && this.#prefix !== undefined) {
        const space = value.search(/\s/);
        // Another scheme in the same header is not this credential.
        value = space > 0 && value.slice(0, space).toLowerCase() === this.#prefix.toLowerCase() ? value.slice(space).trim() : undefined;
      }
    }
    if (!value) return undefined;
    if (this.#unsign !== undefined) {
      const v = unsign(value, this.#unsign);
      if (v === null) return null;
      value = v;
    }
    return this.#hash ? createHash("sha256").update(value).digest("hex") : value;
  }
}

/** A cookie's value from a `Cookie` header, percent-decoded: a signed one's `=` often arrives as `%3D`. */
function cookie(header: string | undefined, name: string): string | undefined {
  for (const pair of (header ?? "").split(";")) {
    const eq = pair.indexOf("=");
    if (eq < 0 || pair.slice(0, eq).trim() !== name) continue;
    const raw = pair.slice(eq + 1).trim().replace(/^"(.*)"$/, "$1");
    try {
      return decodeURIComponent(raw);
    } catch {
      return raw;
    }
  }
  return undefined;
}

/** `<value>.<signature>`, where the signature is the HMAC-SHA256 of the value in base64 of either alphabet: the value, or null. */
function unsign(signed: string, secret: string): string | null {
  const dot = signed.lastIndexOf(".");
  if (dot <= 0) return null;
  const value = signed.slice(0, dot);
  const given = Buffer.from(signed.slice(dot + 1), "base64");
  const expected = createHmac("sha256", secret).update(value).digest();
  return given.length === expected.length && timingSafeEqual(given, expected) ? value : null;
}

// ---------------------------------------------------------------------------------------------

interface Session {
  current: Verified;
  listeners: Set<SessionListener>;
  idle: NodeJS.Timeout | undefined;
  /** Its row went, or it was let go: a request reads the credential again. */
  gone: boolean;
  close(): void;
}

interface Entry {
  ready: Promise<Session | null>;
}

/**
 * A `sql` authenticator. A session found is followed live while it is used, so a request for it reads
 * memory, and the live calls it opened end at the commit that deletes its row. Where the query cannot
 * be live (the database has no kyber, or the query reads the clock), it is read once a request.
 */
class Sessions {
  readonly #name: string;
  readonly #query: string;
  readonly #sql: Sql;
  readonly #sessions = new Map<string, Entry>();
  /** Whether the query can be live: not when kyber refused it, or the database has no kyber. */
  #live = true;
  /** Until when a live query that failed for another reason is not tried again. */
  #retryAt = 0;

  constructor(name: string, query: string, sql: Sql) {
    this.#name = name;
    this.#query = query;
    this.#sql = sql;
  }

  async verify(value: string): Promise<Verified> {
    const key = createHash("sha256").update(value).digest("hex");
    for (;;) {
      let entry = this.#sessions.get(key);
      if (!entry) {
        const created: Entry = { ready: undefined as never };
        created.ready = this.#open(key, created, value);
        this.#sessions.set(key, created);
        entry = created;
      }
      let session: Session | null;
      try {
        session = await entry.ready;
      } catch (e) {
        this.#forget(key, entry);
        throw e;
      }
      if (session === null) {
        this.#forget(key, entry);
        return this.#verified(await this.#read(value));
      }
      if (session.gone) {
        this.#forget(key, entry);
        continue;
      }
      this.#touch(key, entry, session);
      const followed = session;
      return { ...session.current, follow: (listener) => this.#follow(key, entry, followed, listener) };
    }
  }

  async close(): Promise<void> {
    const entries = [...this.#sessions.values()];
    this.#sessions.clear();
    for (const s of await Promise.allSettled(entries.map((e) => e.ready))) if (s.status === "fulfilled" && s.value) this.#end(s.value);
  }

  #forget(key: string, entry: Entry): void {
    if (this.#sessions.get(key) === entry) this.#sessions.delete(key);
  }

  #end(session: Session): void {
    session.gone = true;
    clearTimeout(session.idle);
    session.close();
  }

  /** The row for a credential: no row is no good, two are a fault in the query. */
  #verified(rows: readonly Record<string, unknown>[]): Verified {
    if (rows.length === 0) throw new Invalid(`auth.${this.#name}: no session has this credential`);
    if (rows.length > 1) throw new Error(`auth.${this.#name}: the query found ${rows.length} sessions for one credential`);
    const row = rows[0]!;
    return { claims: row, exp: seconds(this.#name, row.exp) };
  }

  async #read(value: string): Promise<readonly Record<string, unknown>[]> {
    try {
      return (await this.#sql.unsafe(this.#query, [value])) as unknown as Record<string, unknown>[];
    } catch (e) {
      throw new Unavailable(`auth.${this.#name}: its query failed: ${(e as Error).message}`);
    }
  }

  /** Follows the session a credential names, or null where the query cannot be live. */
  async #open(key: string, entry: Entry, value: string): Promise<Session | null> {
    if (!this.#live || Date.now() < this.#retryAt) return null;
    // Read once first, so a credential no session has costs a query, and opens no live query.
    this.#verified(await this.#read(value));
    let handle;
    try {
      handle = await this.#sql.unsafe(this.#query, [value]).watch();
    } catch (e) {
      const message = (e as Error).message;
      if ((e as { code?: string }).code === "0A000" || message.startsWith("Live queries need")) {
        this.#live = false;
        process.emitWarning(`kyber serve: auth.${this.#name}: its query is read once a request, not live, so a session it no longer finds ends the live calls it opened only when they reconnect: ${message}`);
      } else {
        this.#retryAt = Date.now() + RETRY_MS;
        process.emitWarning(`kyber serve: auth.${this.#name}: sessions are read once a request for the next ${RETRY_MS / 1000} s, since following one live failed: ${message}`);
      }
      return null;
    }
    let current: Verified;
    try {
      current = this.#verified(handle.data as Record<string, unknown>[]);
    } catch (e) {
      void handle.close();
      throw e;
    }
    const session: Session = { current, listeners: new Set(), idle: undefined, gone: false, close: () => void handle.close() };
    const batches = handle.batches()[Symbol.asyncIterator]();
    void (async () => {
      let event: SessionEvent | null = null;
      try {
        for (let b = await batches.next(); !b.done; b = await batches.next()) {
          let next: Verified;
          try {
            next = this.#verified(handle.data as Record<string, unknown>[]);
          } catch {
            event = { kind: "ended" };
            break;
          }
          session.current = next;
          for (const l of session.listeners) l({ kind: "changed", claims: next.claims, exp: next.exp });
        }
      } catch (error) {
        event = { kind: "lost", error };
      }
      this.#forget(key, entry);
      const listeners = [...session.listeners];
      session.listeners.clear();
      this.#end(session);
      if (event) for (const l of listeners) l(event);
    })();
    return session;
  }

  #follow(key: string, entry: Entry, session: Session, listener: SessionListener): () => void {
    if (session.gone) {
      queueMicrotask(() => listener({ kind: "ended" }));
      return () => {};
    }
    session.listeners.add(listener);
    clearTimeout(session.idle);
    // It may have changed since the request read it: the follower checks it is still the one it opened with.
    queueMicrotask(() => session.listeners.has(listener) && listener({ kind: "changed", claims: session.current.claims, exp: session.current.exp }));
    return () => {
      session.listeners.delete(listener);
      this.#touch(key, entry, session);
    };
  }

  /** A session no live call follows is let go a while after it was last used. */
  #touch(key: string, entry: Entry, session: Session): void {
    clearTimeout(session.idle);
    if (session.listeners.size || session.gone) return;
    session.idle = setTimeout(() => {
      if (session.listeners.size) return;
      this.#forget(key, entry);
      this.#end(session);
    }, IDLE_MS);
    session.idle.unref();
  }
}

// ---------------------------------------------------------------------------------------------

/** An `http` authenticator: RFC 7662 introspection, or any endpoint that answers a token with JSON about it. */
function introspection(name: string, h: HttpAuthenticator): Pick<Verifier, "verify"> {
  const cache = new Map<string, { until: number; verified: Verified }>();
  const timeout = (h.timeout ?? 5) * 1000;
  return {
    async verify(token) {
      const key = createHash("sha256").update(token).digest("hex");
      const hit = cache.get(key);
      if (hit && hit.until > Date.now()) return hit.verified;
      let res: Response;
      try {
        res = await fetch(h.url, {
          method: "POST",
          headers: { authorization: `Bearer ${token}`, accept: "application/json", "content-type": "application/x-www-form-urlencoded" },
          body: new URLSearchParams({ token }),
          signal: AbortSignal.timeout(timeout),
        });
      } catch (e) {
        throw new Unavailable(`auth.${name}: ${h.url} did not answer: ${(e as Error).message}`);
      }
      // A userinfo endpoint answers a token it does not know with 401.
      if (res.status === 401 || res.status === 403) throw new Invalid(`auth.${name}: ${h.url} refused the credential`);
      if (!res.ok) throw new Unavailable(`auth.${name}: ${h.url} answered ${res.status}`);
      let body: unknown;
      try {
        body = await res.json();
      } catch {
        throw new Unavailable(`auth.${name}: ${h.url} answered with no JSON`);
      }
      if (typeof body !== "object" || body === null || Array.isArray(body)) throw new Unavailable(`auth.${name}: ${h.url} answered with no JSON object`);
      const answer = body as Claims;
      for (const [k, want] of Object.entries(h.expect ?? {})) if (JSON.stringify(answer[k]) !== JSON.stringify(want)) throw new Invalid(`auth.${name}: its answer's ${k} is not ${JSON.stringify(want)}`);
      const verified = { claims: answer, exp: seconds(name, answer.exp) };
      if (h.cache) {
        if (cache.size >= 4096) for (const [k, v] of cache) if (v.until <= Date.now()) cache.delete(k);
        cache.set(key, { until: Math.min(Date.now() + h.cache * 1000, verified.exp === null ? Infinity : verified.exp * 1000), verified });
      }
      return verified;
    },
  };
}
