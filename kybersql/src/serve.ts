// A function server: every function in one schema of the database is an HTTP endpoint, called with
// its arguments by name as JSON, as the caller's role with the caller's verified claims. A function
// that only reads (STABLE or IMMUTABLE) can also be called live: its result now, then the changes to
// it after every commit that changes it, over one streamed response.
//
//   const api = await serve({ url, schema: "api", auth: { secret }, uploads: { dir: "./uploads" } });
//   await api.listen(3000);
//
//   POST /rpc/list_todos  {"org": 1}                              → 200 [{ "id": 1, … }]
//   POST /rpc/list_todos  {"org": 1}  Accept: text/event-stream   → value, then changes, after each commit
//   POST /upload          <the file's bytes>                      → 201 { "key": "<sub>/<uuid>", … }
//   GET  /api.d.ts                                                → the functions' types, for connect<Api>()
//
// Authorization is the function's own. The claims are the setting `request.jwt.claims`, as PostgREST
// and Supabase pass them, and a function refuses with `raise exception … using errcode = 'PT403'`,
// which the server answers with 403: PostgREST's convention, with its mapping of SQLSTATEs beside it.
import { randomUUID } from "node:crypto";
import { createReadStream, createWriteStream } from "node:fs";
import { mkdir, readFile, rm, writeFile } from "node:fs/promises";
import http from "node:http";
import { join } from "node:path";
import { pipeline } from "node:stream/promises";
import { type Catalog, declarations, type Fn, type PgType, readCatalog } from "./catalog.ts";
import { exact, postgres, type Sql } from "./compat.ts";
import { type Claims, type JwtOptions, TokenError, verifier } from "./jwt.ts";

export interface ServeOptions {
  /** The database's URL. Its role must be granted the roles requests run as. */
  url: string;
  /** The schema whose functions are the API: `api` by default. */
  schema?: string;
  auth?: AuthOptions;
  /** Where `POST /upload` keeps files; without it, there is no upload endpoint. */
  uploads?: { dir: string; maxBytes?: number };
  /** The origins a browser may call from, or `*`. */
  cors?: "*" | string[];
}

export interface AuthOptions extends JwtOptions {
  /** The role a request with a valid token runs as, unless its `role` claim names another: `authenticated` by default. */
  role?: string;
  /** The role a request with no token runs as: `anon` by default. `null` answers it with 401. */
  anon?: string | null;
  /**
   * The claims the database sees. All but `exp`, `iat` and `nbf` by default, so that two tokens of
   * one user, and the same call from two of their tabs, are one identity, with one live query.
   */
  claims?: string[];
}

export interface FunctionServer {
  readonly server: http.Server;
  readonly catalog: Catalog;
  /** Listens, and resolves with the URL. */
  listen(port: number, host?: string): Promise<string>;
  /** Reads the schema's functions again, as `NOTIFY kyber_serve, 'reload'` does. */
  reload(): Promise<void>;
  /** The TypeScript the server serves at `/api.d.ts`. */
  declarations(): string;
  close(): Promise<void>;
}

/** Who a request runs as. */
interface Caller {
  role: string;
  settings: Record<string, string>;
  sub: string | null;
  /** When its token expires, in seconds since the epoch. */
  exp: number | null;
}

class HttpError extends Error {
  readonly status: number;
  readonly code: string;
  constructor(status: number, code: string, message: string) {
    super(message);
    this.status = status;
    this.code = code;
  }
}

const SKIPPED_CLAIMS = new Set(["exp", "iat", "nbf"]);
const MAX_BODY = 1 << 20;
const HEARTBEAT_MS = 15_000;
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;

export async function serve(options: ServeOptions): Promise<FunctionServer> {
  const schema = options.schema ?? "api";
  const auth = options.auth ?? {};
  const anon = auth.anon === undefined ? "anon" : auth.anon;
  const verify = auth.secret || auth.jwks ? verifier(auth) : null;
  // Values as the server writes them in JSON: dates in ISO 8601 to the microsecond, and int8, numeric and bytea as their text.
  const sql = postgres(options.url, {
    types: { ...exact, int8: { ...exact.int8, parse: (x: string) => x }, bytea: { ...exact.bytea, parse: (x: string) => x } },
    onnotice: () => {},
  }) as unknown as Sql;
  let catalog = await readCatalog(sql, schema);
  let types = declarations(catalog);
  const reload = async () => {
    catalog = await readCatalog(sql, schema);
    types = declarations(catalog);
  };
  const listening = await sql.listen("kyber_serve", (payload) => {
    if (payload === "reload") void reload().catch((e) => process.emitWarning(`kyber serve: reading ${schema} again failed: ${e}`));
  });
  const streams = new Set<() => void>();
  const callers = new WeakMap<http.IncomingMessage, Caller>();

  async function identify(req: http.IncomingMessage): Promise<Caller> {
    const header = req.headers.authorization;
    if (!header) {
      if (anon === null) throw new HttpError(401, "KY401", "A token is required");
      return { role: anon, settings: { "request.jwt.claims": "{}" }, sub: null, exp: null };
    }
    const token = /^Bearer (.+)$/i.exec(header)?.[1];
    if (!token) throw new HttpError(401, "KY401", "Authorization takes a bearer token");
    if (!verify) throw new HttpError(401, "KY401", "The server takes no tokens: it has no secret or JWKS");
    let claims: Claims;
    try {
      claims = await verify(token);
    } catch (e) {
      if (e instanceof TokenError) throw new HttpError(401, "KY401", e.message);
      throw e;
    }
    const kept = Object.keys(claims)
      .filter((k) => (auth.claims ? auth.claims.includes(k) : !SKIPPED_CLAIMS.has(k)))
      .sort();
    return {
      role: typeof claims.role === "string" ? claims.role : (auth.role ?? "authenticated"),
      settings: { "request.jwt.claims": JSON.stringify(Object.fromEntries(kept.map((k) => [k, claims[k]]))) },
      sub: typeof claims.sub === "string" ? claims.sub : null,
      exp: typeof claims.exp === "number" ? claims.exp : null,
    };
  }

  async function handle(req: http.IncomingMessage, res: http.ServerResponse): Promise<void> {
    const url = new URL(req.url ?? "/", "http://localhost");
    cors(req, res);
    if (req.method === "OPTIONS") return void res.writeHead(204).end();
    const rpc = /^\/rpc\/([^/]+)$/.exec(url.pathname);
    if (rpc && req.method === "POST") {
      const name = decodeURIComponent(rpc[1]!);
      const fn = catalog.functions.get(name);
      if (!fn) throw new HttpError(404, "42883", `${schema} has no function ${name}${catalog.refused.some((r) => r.startsWith(`${name}:`)) ? ` the server can call (${catalog.refused.find((r) => r.startsWith(`${name}:`))})` : ""}`);
      const caller = await identify(req);
      callers.set(req, caller);
      const { text, values } = statement(catalog, fn, await json(req));
      const as = sql.as({ role: caller.role, settings: caller.settings });
      if ((req.headers.accept ?? "").includes("text/event-stream")) return live(fn, as, text, values, caller, req, res);
      const rows = await as.unsafe(text, values);
      return send(res, 200, shape(fn, rows));
    }
    if (url.pathname === "/api.d.ts" && req.method === "GET") return void res.writeHead(200, { "content-type": "text/plain; charset=utf-8" }).end(types);
    if (url.pathname === "/upload" && req.method === "POST" && options.uploads) return upload(req, res, options.uploads, await identify(req));
    const file = /^\/files\/([^/]+)\/([^/]+)$/.exec(url.pathname);
    if (file && req.method === "GET" && options.uploads) return download(res, options.uploads.dir, file[1]!, file[2]!);
    throw new HttpError(404, "KY404", `No ${req.method} ${url.pathname}`);
  }

  async function live(fn: Fn, as: Sql, text: string, values: (string | null)[], caller: Caller, req: http.IncomingMessage, res: http.ServerResponse) {
    if (!fn.live) throw new HttpError(405, "KY405", `${schema}.${fn.name} is VOLATILE: a live call reruns a function, so it takes one that is STABLE or IMMUTABLE`);
    const handle = await as.unsafe(text, values).watch();
    // The reader starts before anything is awaited, so that it misses no change.
    const batches = handle.batches()[Symbol.asyncIterator]();
    res.writeHead(200, { "content-type": "text/event-stream", "cache-control": "no-cache", "x-accel-buffering": "no" });
    const event = (name: string, data: unknown) => res.write(`event: ${name}\ndata: ${JSON.stringify(data)}\n\n`);
    event("value", shape(fn, handle.data as unknown[]));
    let ended = false;
    const end = (error?: unknown) => {
      if (ended) return;
      ended = true;
      clearInterval(heartbeat);
      clearTimeout(expiry);
      streams.delete(end);
      if (error !== undefined) {
        const f = failure(error, caller);
        event("error", { status: f.status, ...f.body });
      }
      res.end();
      void handle.close();
    };
    streams.add(end);
    const heartbeat = setInterval(() => res.write(": ping\n\n"), HEARTBEAT_MS);
    // A stream ends when its token does, so a revoked session stops reading within a token's life.
    const expiry = caller.exp === null ? undefined : setTimeout(() => end(new HttpError(401, "KY401", "The token has expired")), Math.max(0, caller.exp * 1000 - Date.now()));
    // The response's close, which is the client leaving: the request's fired once its body was read.
    res.on("close", () => end());
    const list = fn.kind === "rows" || fn.kind === "values";
    try {
      for (let b = await batches.next(); !b.done && !ended; b = await batches.next()) {
        const batch = b.value;
        if (!list || batch.resynced) event("value", shape(fn, batch.value as unknown[]));
        else
          event("changes", {
            events: (batch.events as { kind: string; row: Record<string, unknown>; oldIndex?: number; newIndex?: number }[]).map((e) => ({
              kind: e.kind,
              row: fn.kind === "values" ? e.row.v : e.row,
              oldIndex: e.oldIndex,
              newIndex: e.newIndex,
            })),
          });
      }
      end();
    } catch (e) {
      end(e);
    }
  }

  function cors(req: http.IncomingMessage, res: http.ServerResponse) {
    const origin = req.headers.origin;
    if (!options.cors || !origin) return;
    if (options.cors !== "*" && !options.cors.includes(origin)) return;
    res.setHeader("access-control-allow-origin", options.cors === "*" ? "*" : origin);
    res.setHeader("access-control-allow-headers", "authorization, content-type, accept, x-filename");
    res.setHeader("access-control-allow-methods", "GET, POST, OPTIONS");
    res.setHeader("access-control-max-age", "600");
    if (options.cors !== "*") res.setHeader("vary", "origin");
  }

  const server = http.createServer((req, res) => {
    handle(req, res).catch((e) => {
      const { status, body } = failure(e, callers.get(req) ?? null);
      if (status >= 500 && !(e instanceof HttpError)) process.emitWarning(`kyber serve: ${req.method} ${req.url}: ${e?.stack ?? e}`);
      if (res.headersSent) return void res.end();
      send(res, status, body);
    });
  });

  return {
    server,
    get catalog() {
      return catalog;
    },
    listen: (port, host = "127.0.0.1") =>
      new Promise((resolve, reject) => {
        server.once("error", reject);
        server.listen(port, host, () => {
          const a = server.address() as { port: number };
          resolve(`http://${host.includes(":") ? `[${host}]` : host}:${a.port}`);
        });
      }),
    reload,
    declarations: () => types,
    close: async () => {
      for (const end of [...streams]) end();
      await new Promise<void>((resolve) => server.close(() => resolve()));
      await listening.unlisten();
      await sql.end();
    },
  };
}

// ---------------------------------------------------------------------------------------------

/**
 * The call: the function's arguments by name, each a parameter cast to its type, so the statement
 * names the function as written and Postgres can inline a SQL function's body into it.
 */
function statement(c: Catalog, fn: Fn, args: Record<string, unknown>): { text: string; values: (string | null)[] } {
  for (const k of Object.keys(args)) if (!fn.args.some((a) => a.name === k)) throw new HttpError(400, "KY400", `${c.schema}.${fn.name} has no argument ${k}`);
  const parts: string[] = [];
  const values: (string | null)[] = [];
  for (const a of fn.args) {
    if (!(a.name in args)) {
      if (a.optional) continue;
      throw new HttpError(400, "KY400", `${c.schema}.${fn.name} needs its argument ${a.name}`);
    }
    values.push(encode(c.types, a.type, args[a.name], a.name));
    parts.push(`${ident(a.name)} => $${values.length}::${c.types.get(a.type)!.name}`);
  }
  const call = `${ident(c.schema)}.${ident(fn.name)}(${parts.join(", ")})`;
  const text = { rows: `select * from ${call}`, row: `select * from ${call}`, values: `select v from ${call} as f(v)`, value: `select ${call} as v` }[fn.kind];
  return { text, values };
}

/** A JSON value as the text of a parameter of that type. */
function encode(types: Map<number, PgType>, oid: number, v: unknown, name: string): string | null {
  if (v === null || v === undefined) return null;
  let t = types.get(oid);
  while (t?.typtype === "d") t = types.get(t.base);
  if (t?.oid === 114 || t?.oid === 3802) return JSON.stringify(v);
  if (t?.category === "A") {
    if (!Array.isArray(v)) throw new HttpError(400, "KY400", `${name} is an array`);
    return `{${v.map((x) => (x === null ? "NULL" : quote(encode(types, t!.elem, x, name)!))).join(",")}}`;
  }
  if (t?.typtype === "c") {
    if (typeof v !== "object" || Array.isArray(v)) throw new HttpError(400, "KY400", `${name} is an object`);
    const o = v as Record<string, unknown>;
    return `(${t.columns!.map((col) => (o[col.name] === null || o[col.name] === undefined ? "" : quote(encode(types, col.type, o[col.name], name)!))).join(",")})`;
  }
  if (typeof v === "object") throw new HttpError(400, "KY400", `${name} is a ${t?.name ?? "value"}, not ${Array.isArray(v) ? "an array" : "an object"}`);
  return String(v);
}

function quote(s: string): string {
  return `"${s.replace(/[\\"]/g, "\\$&")}"`;
}

function ident(name: string): string {
  return `"${name.replace(/"/g, '""')}"`;
}

/** Rows as the function's result is written: a list, an object or one value. */
function shape(fn: Fn, rows: unknown[]): unknown {
  const r = rows as Record<string, unknown>[];
  switch (fn.kind) {
    case "rows":
      return r;
    case "values":
      return r.map((x) => x.v);
    case "row":
      return r[0] ?? null;
    case "value":
      return r[0]?.v ?? null;
  }
}

/**
 * An error's status and body. A function chooses its status with an SQLSTATE of `PT` and the
 * status (`PT403`); the rest follow PostgREST's mapping, where it has one.
 */
function failure(e: unknown, caller: Caller | null): { status: number; body: { code: string; message: string; detail?: string; hint?: string } } {
  if (e instanceof HttpError) return { status: e.status, body: { code: e.code, message: e.message } };
  const err = e as { code?: string; message?: string; detail?: string; hint?: string; cause?: { code?: string; detail?: string; hint?: string } };
  const code = err?.code && /^[0-9A-Z]{5}$/.test(err.code) ? err.code : err?.cause?.code && /^[0-9A-Z]{5}$/.test(err.cause.code) ? err.cause.code : "";
  const body = { code: code || "KY500", message: err?.message ?? String(e), ...(err?.detail ? { detail: err.detail } : {}), ...(err?.hint ? { hint: err.hint } : {}) };
  return { status: statusOf(code, caller ? caller.sub !== null : false), body };
}

function statusOf(code: string, signedIn: boolean): number {
  if (/^PT\d\d\d$/.test(code)) return Number(code.slice(2));
  if (code === "42501") return signedIn ? 403 : 401;
  if (code === "23503" || code === "23505") return 409;
  if (code === "42883" || code === "42P01" || code === "P0002") return 404;
  if (code === "P0001" || code.startsWith("22") || code.startsWith("23")) return 400;
  if (code.startsWith("28")) return 403;
  if (code.startsWith("08") || code.startsWith("53")) return 503;
  return 500;
}

function send(res: http.ServerResponse, status: number, body: unknown) {
  res.writeHead(status, { "content-type": "application/json" }).end(JSON.stringify(body));
}

async function json(req: http.IncomingMessage): Promise<Record<string, unknown>> {
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const c of req as AsyncIterable<Buffer>) {
    size += c.length;
    if (size > MAX_BODY) throw new HttpError(413, "KY413", `A call's arguments are at most ${MAX_BODY} bytes`);
    chunks.push(c);
  }
  const text = Buffer.concat(chunks).toString();
  if (!text.trim()) return {};
  let body: unknown;
  try {
    body = JSON.parse(text);
  } catch {
    throw new HttpError(400, "KY400", "A call's body is a JSON object of its arguments");
  }
  if (typeof body !== "object" || body === null || Array.isArray(body)) throw new HttpError(400, "KY400", "A call's body is a JSON object of its arguments");
  return body as Record<string, unknown>;
}

// ---------------------------------------------------------------------------------------------

/**
 * A file, kept under its uploader's `sub` with a name no one can guess, whose key a function then
 * takes as an argument. The function decides what the key may be used for: `split_part(key, '/', 1)`
 * is the uploader.
 */
async function upload(req: http.IncomingMessage, res: http.ServerResponse, o: { dir: string; maxBytes?: number }, caller: Caller) {
  if (caller.sub === null) throw new HttpError(401, "KY401", "An upload needs a token with a sub");
  const max = o.maxBytes ?? 10 << 20;
  if (Number(req.headers["content-length"] ?? 0) > max) throw new HttpError(413, "KY413", `An upload is at most ${max} bytes`);
  const id = randomUUID();
  // Encoded with its dots too, so that no sub names a directory above the uploads'.
  const owner = encodeURIComponent(caller.sub).replace(/\./g, "%2E");
  const dir = join(o.dir, owner);
  await mkdir(dir, { recursive: true });
  const path = join(dir, id);
  let size = 0;
  try {
    await pipeline(
      req,
      async function* (source: AsyncIterable<Buffer>) {
        for await (const c of source) {
          size += c.length;
          if (size > max) throw new HttpError(413, "KY413", `An upload is at most ${max} bytes`);
          yield c;
        }
      },
      createWriteStream(path),
    );
  } catch (e) {
    await rm(path, { force: true });
    throw e;
  }
  const meta = { type: req.headers["content-type"] ?? "application/octet-stream", name: (req.headers["x-filename"] as string | undefined) ?? null, size };
  await writeFile(`${path}.json`, JSON.stringify(meta));
  const key = `${owner}/${id}`;
  send(res, 201, { key, url: `/files/${key}`, ...meta });
}

async function download(res: http.ServerResponse, dir: string, owner: string, id: string) {
  if (!UUID.test(id) || !/^[A-Za-z0-9\-_!~*'()%]+$/.test(owner)) throw new HttpError(404, "KY404", "No such file");
  const path = join(dir, owner, id);
  let meta: { type: string; name: string | null; size: number };
  try {
    meta = JSON.parse(await readFile(`${path}.json`, "utf8"));
  } catch {
    throw new HttpError(404, "KY404", "No such file");
  }
  res.writeHead(200, {
    "content-type": meta.type,
    "content-length": meta.size,
    "cache-control": "private, max-age=31536000, immutable",
    "x-content-type-options": "nosniff",
    ...(meta.name ? { "content-disposition": `inline; filename*=UTF-8''${encodeURIComponent(meta.name)}` } : {}),
  });
  await pipeline(createReadStream(path), res);
}
