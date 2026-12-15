// KyberAPI: every function in one schema of the database is an HTTP endpoint, called with
// its arguments by name as JSON, as the caller's role with the caller's verified claims. A function
// that only reads (STABLE or IMMUTABLE) can also be called live: its result now, then the changes to
// it after every commit that changes it, over one streamed response.
//
//   const api = await serve({ url, schema: "api", auth: { app: { jwt: { secret } } }, uploads: { dir: "./uploads" } });
//   await api.listen(3000);
//
//   POST /rpc/list_todos  {"org": 1}                              → 200 [{ "id": 1, … }]
//   POST /rpc/list_todos  {"org": 1}  Accept: text/event-stream   → value, then changes, after each commit
//   POST /live            {"calls": [{"ref": "a", "fn": "list_todos", "args": {"org": 1}}, …]}
//                                                                 → the same for each call, on one response
//   POST /upload          <the file's bytes>                      → 201 { "key": "<sub>/<uuid>", … }
//   GET  /api.d.ts                                                → the functions' types, for connect<Api>()
//
// Who the caller is comes from the authenticators in `auth` (auth.ts): a JWT, a session in a table or a
// token an introspection service vouches for. Authorization is the function's own. The claims are the
// setting `request.jwt.claims`, as PostgREST and Supabase pass them, and a function refuses with
// `raise exception … using errcode = 'PT403'`, which the server answers with 403: PostgREST's
// convention, with its mapping of SQLSTATEs beside it.
import { createHash, randomUUID } from "node:crypto";
import { createReadStream, createWriteStream } from "node:fs";
import { mkdir, readFile, rm, writeFile } from "node:fs/promises";
import http from "node:http";
import { join } from "node:path";
import { pipeline } from "node:stream/promises";
import { type Catalog, declarations, type Fn, type PgType, readCatalog } from "./catalog.ts";
import { exact, postgres, type Sql } from "./compat.ts";
import { type Authenticator, authenticators, type Caller, Invalid, type SessionEvent, Unavailable } from "./auth.ts";

export interface ServeOptions {
  /** The database's URL. Its role must be granted the roles requests run as. */
  url: string;
  /** The schema whose functions are the API: `api` by default. */
  schema?: string;
  /** Who a request is: authenticators by a name of your choosing, tried in order (auth.ts). */
  auth?: Record<string, Authenticator>;
  /** The role a request with no credential runs as: `anon` by default. `null` answers it with 401. */
  anon?: string | null;
  /** Where `POST /upload` keeps files; without it, there is no upload endpoint. */
  uploads?: { dir: string; maxBytes?: number };
  /** The origins a browser may call from, or `*`. A listed origin may send cookies; `*` may not. */
  cors?: "*" | string[];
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

class HttpError extends Error {
  readonly status: number;
  readonly code: string;
  readonly headers: Record<string, string>;
  constructor(status: number, code: string, message: string, headers: Record<string, string> = {}) {
    super(message);
    this.status = status;
    this.code = code;
    this.headers = headers;
  }
}

const MAX_BODY = 1 << 20;
/** The most live calls one `POST /live` carries. */
const MAX_CALLS = 256;
const HEARTBEAT_MS = 15_000;
const MAX_TIMER = 2 ** 31 - 1;
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;

export async function serve(options: ServeOptions): Promise<FunctionServer> {
  const schema = options.schema ?? "api";
  // Values as the server writes them in JSON: dates in ISO 8601 to the microsecond, and int8, numeric and bytea as their text.
  const sql = postgres(options.url, {
    types: { ...exact, int8: { ...exact.int8, parse: (x: string) => x }, bytea: { ...exact.bytea, parse: (x: string) => x } },
    onnotice: () => {},
  }) as unknown as Sql;
  let auth: ReturnType<typeof authenticators> | undefined;
  let catalog: Catalog;
  try {
    auth = authenticators(options.auth, options.anon === undefined ? "anon" : options.anon, sql);
    catalog = await readCatalog(sql, schema);
  } catch (e) {
    await auth?.close();
    await sql.end();
    throw e;
  }
  const authenticated = auth;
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
    let caller: Caller;
    try {
      caller = await authenticated.identify(req);
    } catch (e) {
      if (e instanceof Invalid) throw new HttpError(401, "KY401", e.message, { "www-authenticate": authenticated.challenge });
      if (e instanceof Unavailable) {
        process.emitWarning(`kyber serve: ${e.message}`);
        throw new HttpError(503, "KY503", "The credential could not be checked");
      }
      throw e;
    }
    // A browser sends a cookie on a request any site makes, so one that writes in its name must come from this site.
    if (caller.cookie && req.method === "POST") sameSite(req);
    return caller;
  }

  function sameSite(req: http.IncomingMessage) {
    const origin = req.headers.origin;
    const site = req.headers["sec-fetch-site"];
    let ok: boolean;
    if (origin) {
      let host: string | null = null;
      try {
        host = new URL(origin).host;
      } catch {}
      ok = host === req.headers.host || (Array.isArray(options.cors) && options.cors.includes(origin));
    } else ok = site === "same-origin" || site === "none";
    if (!ok) throw new HttpError(403, "KY403", `Refused as cross-site: the request carries a cookie and came from ${origin ?? (site ? `a ${site} page` : "no page a browser names")}`);
  }

  const requestHeaders = [...new Set(["authorization", "content-type", "accept", "x-filename", "kyber-have", ...authenticated.headers])].join(", ");
  const settings = (caller: Caller) => ({ "request.jwt.claims": JSON.stringify(Object.fromEntries(Object.keys(caller.claims).sort().map((k) => [k, caller.claims[k]]))) });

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
      const as = sql.as({ role: caller.role, settings: settings(caller) });
      if ((req.headers.accept ?? "").includes("text/event-stream")) {
        const have = req.headers["kyber-have"];
        return void (await live(fn, as, text, values, caller, typeof have === "string" ? have : undefined, direct(res)));
      }
      const rows = await as.unsafe(text, values);
      return send(res, 200, shape(fn, rows));
    }
    if (url.pathname === "/live" && req.method === "POST") return lives(req, res);
    if (url.pathname === "/api.d.ts" && req.method === "GET") return void res.writeHead(200, { "content-type": "text/plain; charset=utf-8" }).end(types);
    if (url.pathname === "/upload" && req.method === "POST" && options.uploads) return upload(req, res, options.uploads, await identify(req));
    const file = /^\/files\/([^/]+)\/([^/]+)$/.exec(url.pathname);
    if (file && req.method === "GET" && options.uploads) return download(res, options.uploads.dir, file[1]!, file[2]!);
    throw new HttpError(404, "KY404", `No ${req.method} ${url.pathname}`);
  }

  /** Where a live call writes: a response of its own, or its part of one that carries several. */
  interface Out {
    /** Called once the first result is in, before anything is written. */
    open(): void;
    write(name: string, json: string): void;
    /** Ends this call's part: its response, or its place in a shared one. */
    close(): void;
    onClose(cb: () => void): void;
  }

  function direct(res: http.ServerResponse): Out {
    let heartbeat: NodeJS.Timeout | undefined;
    return {
      open() {
        res.writeHead(200, { "content-type": "text/event-stream", "cache-control": "no-cache", "x-accel-buffering": "no" });
        heartbeat = setInterval(() => res.write(": ping\n\n"), HEARTBEAT_MS);
      },
      write: (name, json) => void res.write(`event: ${name}\ndata: ${json}\n\n`),
      close() {
        clearInterval(heartbeat);
        res.end();
      },
      // The response's close, which is the client leaving: the request's fired once its body was read.
      onClose: (cb) => void res.on("close", cb),
    };
  }

  /**
   * A live call: its first result, then its changes after each commit, until it ends. A client that
   * held its result before names it by `have`, the SHA-256 of the JSON it was sent as, and is told
   * `ok` instead of being sent it again when the result is still that. Resolves once the first result
   * is written, with the function that ends the call.
   */
  async function live(fn: Fn, as: Sql, text: string, values: (string | null)[], caller: Caller, have: string | undefined, out: Out): Promise<(error?: unknown) => void> {
    if (!fn.live) throw new HttpError(405, "KY405", `${schema}.${fn.name} is VOLATILE: a live call reruns a function, so it takes one that is STABLE or IMMUTABLE`);
    const handle = await as.unsafe(text, values).watch();
    // The reader starts before anything is awaited, so that it misses no change.
    const batches = handle.batches()[Symbol.asyncIterator]();
    out.open();
    const event = (name: string, data: unknown) => out.write(name, JSON.stringify(data));
    const first = JSON.stringify(shape(fn, handle.data as unknown[]));
    if (have !== undefined && have === hashOf(first)) event("ok", {});
    else out.write("value", first);
    let ended = false;
    let unfollow: (() => void) | undefined;
    const end = (error?: unknown) => {
      if (ended) return;
      ended = true;
      clearTimeout(expiry);
      unfollow?.();
      streams.delete(end);
      if (error !== undefined) {
        const f = failure(error, caller);
        event("error", { status: f.status, ...f.body });
      }
      out.close();
      void handle.close();
    };
    streams.add(end);
    // A stream ends when its credential does: a token at its exp, a session at its exp or at the commit that deletes it.
    let expiry: NodeJS.Timeout | undefined;
    const expire = (exp: number | null) => {
      clearTimeout(expiry);
      if (exp === null) return;
      // A timer waits at most 2^31 - 1 ms, and Node fires a longer one at once: a 30-day session waits in steps.
      const wait = exp * 1000 - Date.now();
      expiry = setTimeout(() => (wait > MAX_TIMER ? expire(exp) : end(new HttpError(401, "KY401", "The credential has expired"))), Math.min(MAX_TIMER, Math.max(0, wait)));
    };
    expire(caller.exp);
    const identity = JSON.stringify(settings(caller));
    unfollow = caller.follow?.((e: SessionEvent) => {
      if (e.kind === "ended") end(new HttpError(401, "KY401", "The session has ended"));
      else if (e.kind === "lost") end(new HttpError(503, "KY503", "The session can no longer be followed"));
      else if (JSON.stringify(settings({ ...caller, claims: e.claims })) !== identity) end(new HttpError(401, "KY401", "The session has changed"));
      else expire(e.exp);
    });
    out.onClose(() => end());
    const list = fn.kind === "rows" || fn.kind === "values";
    void (async () => {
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
    })();
    return end;
  }

  /**
   * Several live calls of one caller on one response, each event's data `{"ref": …, "body": …}` with
   * the `ref` the client gave the call. A browser keeps at most six connections to a server over
   * HTTP/1.1, and a live call with a response of its own holds one for as long as it lives, so a
   * page's live calls share this one; the client sends it again with the new list when the list
   * changes, and the calls it held results for are answered `ok`. A call that fails ends alone with an
   * `error` event; `ready` follows once every call has its first result or has failed. The response
   * ends when its credential does, every call with it.
   */
  async function lives(req: http.IncomingMessage, res: http.ServerResponse) {
    const caller = await identify(req);
    callers.set(req, caller);
    const body = await json(req);
    const calls = body.calls;
    if (!Array.isArray(calls) || calls.length > MAX_CALLS) throw new HttpError(400, "KY400", `A live request's body is {"calls": [{"ref", "fn", "args", "have"}, …]}, at most ${MAX_CALLS} of them`);
    const refs = new Set<string>();
    for (const c of calls as { ref?: unknown }[]) {
      if (typeof c?.ref !== "string" || !c.ref || refs.has(c.ref)) throw new HttpError(400, "KY400", "Each live call names a ref of its own, a string");
      refs.add(c.ref);
    }
    res.writeHead(200, { "content-type": "text/event-stream", "cache-control": "no-cache", "x-accel-buffering": "no" });
    let closed = false;
    const ends = new Map<string, (error?: unknown) => void>();
    const leaving: (() => void)[] = [];
    const heartbeat = setInterval(() => res.write(": ping\n\n"), HEARTBEAT_MS);
    const close = () => {
      if (closed) return;
      closed = true;
      clearInterval(heartbeat);
      clearTimeout(expiry);
      for (const cb of leaving.splice(0)) cb();
      res.end();
    };
    // The response lasts as long as its credential, as each of its calls does.
    const wait = caller.exp === null ? null : Math.min(MAX_TIMER, Math.max(0, caller.exp * 1000 - Date.now()));
    const expiry = wait === null ? undefined : setTimeout(() => {
      for (const end of [...ends.values()]) end(new HttpError(401, "KY401", "The credential has expired"));
      close();
    }, wait);
    res.on("close", close);
    streams.add(close);
    leaving.push(() => streams.delete(close));
    const as = sql.as({ role: caller.role, settings: settings(caller) });
    await Promise.all(
      (calls as { ref: string; fn?: unknown; args?: unknown; have?: unknown }[]).map(async (c) => {
        const tag = JSON.stringify(c.ref);
        const write = (name: string, json: string) => void (closed || res.write(`event: ${name}\ndata: {"ref":${tag},"body":${json}}\n\n`));
        try {
          const fn = catalog.functions.get(String(c.fn ?? ""));
          if (!fn) throw new HttpError(404, "42883", `${schema} has no function ${c.fn}`);
          const args = c.args ?? {};
          if (typeof args !== "object" || args === null || Array.isArray(args)) throw new HttpError(400, "KY400", "A call's args are a JSON object of its arguments");
          const { text, values } = statement(catalog, fn, args as Record<string, unknown>);
          if (closed) return;
          const end = await live(fn, as, text, values, caller, typeof c.have === "string" ? c.have : undefined, {
            open: () => {},
            write,
            close: () => void ends.delete(c.ref),
            onClose: (cb) => void leaving.push(cb),
          });
          if (closed) end();
          else ends.set(c.ref, end);
        } catch (e) {
          const f = failure(e, caller);
          if (f.status >= 500 && !(e instanceof HttpError)) process.emitWarning(`kyber serve: live call ${String(c.fn)}: ${(e as Error)?.stack ?? e}`);
          write("error", JSON.stringify({ status: f.status, ...f.body }));
        }
      }),
    );
    if (!closed) res.write("event: ready\ndata: {}\n\n");
  }

  function cors(req: http.IncomingMessage, res: http.ServerResponse) {
    const origin = req.headers.origin;
    if (!options.cors || !origin) return;
    if (options.cors !== "*" && !options.cors.includes(origin)) return;
    res.setHeader("access-control-allow-origin", options.cors === "*" ? "*" : origin);
    // A listed origin may send cookies, and read what they answered.
    if (options.cors !== "*") res.setHeader("access-control-allow-credentials", "true");
    res.setHeader("access-control-allow-headers", requestHeaders);
    res.setHeader("access-control-allow-methods", "GET, POST, OPTIONS");
    res.setHeader("access-control-max-age", "600");
    if (options.cors !== "*") res.setHeader("vary", "origin");
  }

  const server = http.createServer((req, res) => {
    handle(req, res).catch((e) => {
      const { status, body } = failure(e, callers.get(req) ?? null);
      if (status >= 500 && !(e instanceof HttpError)) process.emitWarning(`kyber serve: ${req.method} ${req.url}: ${e?.stack ?? e}`);
      if (res.headersSent) return void res.end();
      send(res, status, body, e instanceof HttpError ? e.headers : {});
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
      await authenticated.close();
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

/** A result's name for `ok`: the SHA-256 of the JSON it is written as. */
function hashOf(json: string): string {
  return `sha256:${createHash("sha256").update(json).digest("hex")}`;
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
  return { status: statusOf(code, caller?.signedIn ?? false), body };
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

function send(res: http.ServerResponse, status: number, body: unknown, headers: Record<string, string> = {}) {
  res.writeHead(status, { ...headers, "content-type": "application/json" }).end(JSON.stringify(body));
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
  const sub = caller.claims.sub;
  if (typeof sub !== "string" || !sub) throw new HttpError(401, "KY401", "An upload needs a credential whose claims have a sub");
  const max = o.maxBytes ?? 10 << 20;
  if (Number(req.headers["content-length"] ?? 0) > max) throw new HttpError(413, "KY413", `An upload is at most ${max} bytes`);
  const id = randomUUID();
  // Encoded with its dots too, so that no sub names a directory above the uploads'.
  const owner = encodeURIComponent(sub).replace(/\./g, "%2E");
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
