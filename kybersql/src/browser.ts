// The browser's client for KyberAPI (serve.ts): each function of its schema a method,
// called with its arguments by name, and each function that only reads also live, its result kept
// current. A client's live calls share one streamed response, which reconnects by itself. It
// imports nothing of Node's.
//
//   import { connect } from "kybersql/browser";
//   import type { Api } from "./api.ts";                         // the server's /api.d.ts
//
//   const api = connect<Api>("https://api.example.com", { token: () => session?.access_token });
//   const todos = await api.list_todos({ org: 1 });
//   await using live = await api.list_todos.watch({ org: 1 }, { onValue: render });

/** One function, as `/api.d.ts` declares it. */
export interface Signature {
  args: object;
  result: unknown;
  live: boolean;
}

type Args<F extends Signature> = {} extends F["args"] ? [args?: F["args"]] : [args: F["args"]];

export interface Call<F extends Signature> {
  (...args: Args<F>): Promise<F["result"]>;
  /** The call, live: resolves once its first result is in, then keeps `data` current after every commit that changes it. */
  watch: F["live"] extends true ? (...args: [...Args<F>, handlers?: LiveHandlers<F["result"]>]) => Promise<Live<F["result"]>> : never;
}

export type Client<A> = { readonly [K in keyof A]: A[K] extends Signature ? Call<A[K]> : never } & {
  /** Uploads a file, for a function that takes its key. */
  $upload(file: Blob, name?: string): Promise<Upload>;
};

export interface Upload {
  /** What a function takes: `<the uploader's sub>/<a UUID>`. */
  key: string;
  /** Where the file is read from, relative to the server. */
  url: string;
  size: number;
  type: string;
  name: string | null;
}

export interface ConnectOptions {
  /** The bearer token, asked for before every request and every reconnect, so a refreshed one is used. */
  token?: () => string | null | undefined | Promise<string | null | undefined>;
  headers?: Record<string, string>;
  /** `include` sends the browser's cookies to a server on another origin, for a session in a cookie; it is `same-origin` by default. */
  credentials?: "include" | "same-origin" | "omit";
  fetch?: typeof fetch;
}

export type LiveStatus = "connecting" | "live" | "closed" | "error";

export interface LiveHandlers<T> {
  /** The whole result after each change, never for the first. A list is a new array, its unchanged rows the same objects. */
  onValue?(value: T): void;
  onStatus?(status: LiveStatus): void;
  /** The live call ended with an error after it resolved: the function failed or refused, or the token could not be renewed. */
  onError?(error: ApiError): void;
}

export interface Live<T> extends AsyncDisposable {
  readonly data: T;
  readonly status: LiveStatus;
  close(): void;
}

/** What the server answered: its HTTP status, and the SQLSTATE or server code with Postgres's message. */
export class ApiError extends Error {
  override name = "ApiError";
  readonly status: number;
  readonly code: string;
  readonly detail: string | undefined;
  readonly hint: string | undefined;
  constructor(status: number, body: { code?: string; message?: string; detail?: string; hint?: string }) {
    super(body.message ?? `HTTP ${status}`);
    this.status = status;
    this.code = body.code ?? "";
    this.detail = body.detail;
    this.hint = body.hint;
  }
}

type RowEvent = { kind: "added" | "changed" | "removed"; row: unknown; oldIndex?: number; newIndex?: number };

export function connect<A>(url: string, options: ConnectOptions = {}): Client<A> {
  const base = url.replace(/\/+$/, "");
  const fetcher = options.fetch ?? globalThis.fetch.bind(globalThis);
  const credentials = options.credentials ? { credentials: options.credentials } : {};

  async function headers(extra: Record<string, string>): Promise<Record<string, string>> {
    const token = await options.token?.();
    return { ...options.headers, ...extra, ...(token ? { authorization: `Bearer ${token}` } : {}) };
  }

  async function call(name: string, args: object | undefined): Promise<unknown> {
    const res = await fetcher(`${base}/rpc/${encodeURIComponent(name)}`, { method: "POST", headers: await headers({ "content-type": "application/json" }), body: JSON.stringify(args ?? {}), ...credentials });
    if (!res.ok) throw await failure(res);
    return res.json();
  }

  // Every live call of this client rides one response, `POST /live`, sent again with the new list
  // whenever the list changes: a browser keeps at most six connections to a server over HTTP/1.1, and
  // a call with a response of its own would hold one for as long as it lives. A call that held a
  // result names it by its hash, and is answered `ok` when it is still the result, so sending the
  // list again costs a few bytes a call. One request carries the whole list, so a server of several
  // processes behind a balancer needs nothing sticky.
  interface Call {
    ref: string;
    name: string;
    args: object;
    /** The result it holds, once it has one. */
    held(): { value: unknown } | undefined;
    event(event: string, body: unknown): void;
    /** The call failed, or its response ended: it ends, or waits for the next response. */
    failed(error: unknown): void;
  }
  /** The live calls of this client, by the ref each response names them by. */
  const live = new Map<string, Call>();
  /** The response the calls' events are read from; any other is about to be closed, and its events are dropped. */
  let current: { controller: AbortController } | null = null;
  let timer: ReturnType<typeof setTimeout> | null = null;
  let due = Infinity;
  let attempt = 0;
  /** Sends the list again in `ms`, or sooner if already due sooner. */
  const reopen = (ms: number) => {
    if (Date.now() + ms >= due) return;
    if (timer !== null) clearTimeout(timer);
    due = Date.now() + ms;
    timer = setTimeout(() => {
      timer = null;
      due = Infinity;
      void open();
    }, ms);
  };
  const hashes = new WeakMap<Call, { of: unknown; hash: string }>();
  const haveOf = async (c: Call): Promise<string | undefined> => {
    const held = c.held();
    if (held === undefined) return undefined;
    const cached = hashes.get(c);
    if (cached && cached.of === held.value && typeof held.value === "object" && held.value !== null) return cached.hash;
    const hash = await hashOf(held.value);
    hashes.set(c, { of: held.value, hash });
    return hash;
  };

  async function open(): Promise<void> {
    const old = current;
    if (live.size === 0) {
      old?.controller.abort();
      current = null;
      return;
    }
    const mine = { controller: new AbortController() };
    // From here the old response's events are dropped: each call's result stays as it was when its hash was taken.
    current = mine;
    const list = [...live.values()];
    const sent = new Set(list.map((c) => c.ref));
    const lost = (error: unknown) => {
      if (current !== mine) return;
      current = null;
      for (const ref of sent) live.get(ref)?.failed(error);
      if (live.size > 0) reopen(Math.min(10_000, 250 * 2 ** ++attempt));
    };
    try {
      const body = JSON.stringify({ calls: await Promise.all(list.map(async (c) => ({ ref: c.ref, fn: c.name, args: c.args, have: await haveOf(c) }))) });
      if (current !== mine) return;
      const res = await fetcher(`${base}/live`, {
        method: "POST",
        headers: await headers({ "content-type": "application/json", accept: "text/event-stream" }),
        body,
        signal: mine.controller.signal,
        ...credentials,
      });
      if (!res.ok) throw await failure(res);
      for await (const { event, payload } of events(res.body!)) {
        if (current !== mine) break;
        if (event === "ready") {
          old?.controller.abort();
          continue;
        }
        const { ref, body: data } = payload as { ref: string; body: unknown };
        const c = live.get(ref);
        if (!c || !sent.has(ref)) continue;
        if (event === "value" || event === "ok") attempt = 0;
        if (event === "error") {
          // The server ended this call alone; the others go on.
          sent.delete(ref);
          c.failed(new ApiError((data as { status?: number }).status ?? statusOf(data), data as object));
          if (live.has(ref)) reopen(Math.min(10_000, 250 * 2 ** ++attempt));
        } else c.event(event, data);
      }
      lost(new Error("The stream ended"));
    } catch (e) {
      lost(e);
    } finally {
      old?.controller.abort();
      if (current !== mine) mine.controller.abort();
    }
  }

  function watch(name: string, args: object | undefined, handlers: LiveHandlers<unknown> = {}): Promise<Live<unknown>> {
    let data: unknown;
    let status: LiveStatus = "connecting";
    let wasLive = false;
    /** 401s since the last result: the first is a token that ran out, which a fresh one fixes; the second is not. */
    let denied = 0;
    const setStatus = (s: LiveStatus) => {
      if (s === status) return;
      status = s;
      handlers.onStatus?.(s);
    };
    const ref = globalThis.crypto.randomUUID();
    const leave = () => {
      live.delete(ref);
      // A call that leaves is dropped from the next response, which need not come at once: its events are already ignored.
      if (live.size === 0) void open();
      else reopen(1000);
    };
    const close = () => {
      if (status === "closed" || status === "error") return;
      setStatus("closed");
      leave();
    };
    const handle: Live<unknown> = {
      get data() {
        return data;
      },
      get status() {
        return status;
      },
      close,
      [Symbol.asyncDispose]: async () => close(),
    };
    return new Promise((resolve, reject) => {
      live.set(ref, {
        ref,
        name,
        args: args ?? {},
        held: () => (wasLive ? { value: data } : undefined),
        event(event, payload) {
          if (event === "value" || event === "ok") {
            if (event === "value") data = payload;
            denied = 0;
            setStatus("live");
            if (!wasLive) {
              wasLive = true;
              resolve(handle);
            } else if (event === "value") handlers.onValue?.(data);
          } else if (event === "changes") {
            data = apply(data as unknown[], (payload as { events: RowEvent[] }).events);
            handlers.onValue?.(data);
          }
        },
        failed(e) {
          if (status === "closed" || status === "error") return;
          // Before the first result, every failure is the caller's; after it, only one the server gave, other than a token that ran out.
          if (e instanceof ApiError && e.status === 401) denied++;
          const final = !wasLive || (e instanceof ApiError && (e.status === 401 ? denied > 1 : e.status < 500));
          if (!final) return setStatus("connecting");
          const error = e instanceof ApiError ? e : new ApiError(0, { code: "KY000", message: String((e as Error)?.message ?? e) });
          setStatus("error");
          leave();
          if (!wasLive) return reject(error);
          handlers.onError?.(error);
        },
      });
      reopen(0);
    });
  }

  async function upload(file: Blob, name?: string): Promise<Upload> {
    const filename = name ?? (file as Blob & { name?: string }).name;
    const res = await fetcher(`${base}/upload`, {
      method: "POST",
      headers: await headers({ "content-type": file.type || "application/octet-stream", ...(filename ? { "x-filename": filename } : {}) }),
      body: file,
      ...credentials,
    });
    if (!res.ok) throw await failure(res);
    return res.json() as Promise<Upload>;
  }

  const calls = new Map<string, unknown>();
  return new Proxy({} as Client<A>, {
    get(_, name) {
      if (name === "$upload") return upload;
      // Not a thenable: `await connect(…)` resolves to the client.
      if (typeof name !== "string" || name === "then") return undefined;
      let fn = calls.get(name);
      if (!fn) {
        fn = Object.assign((args?: object) => call(name, args), { watch: (args?: object, handlers?: LiveHandlers<unknown>) => watch(name, args, handlers) });
        calls.set(name, fn);
      }
      return fn;
    },
  });
}

/** A list with a batch's events applied in order, each index as the events before it left the list. */
function apply(rows: unknown[], events: RowEvent[]): unknown[] {
  const next = [...rows];
  for (const e of events) {
    if (e.kind !== "added") next.splice(e.oldIndex!, 1);
    if (e.kind !== "removed") next.splice(e.newIndex!, 0, e.row);
  }
  return next;
}

/** A server-sent event stream's events, their data parsed as JSON. */
async function* events(body: ReadableStream<Uint8Array>): AsyncGenerator<{ event: string; payload: unknown }> {
  const reader = body.getReader();
  const decoder = new TextDecoder();
  let buffer = "";
  try {
    for (;;) {
      const { value, done } = await reader.read();
      if (done) return;
      buffer += decoder.decode(value, { stream: true });
      let end: number;
      while ((end = buffer.indexOf("\n\n")) >= 0) {
        const block = buffer.slice(0, end);
        buffer = buffer.slice(end + 2);
        let event = "message";
        const data: string[] = [];
        for (const line of block.split("\n")) {
          if (line.startsWith("event:")) event = line.slice(6).trim();
          else if (line.startsWith("data:")) data.push(line.slice(5).replace(/^ /, ""));
        }
        if (data.length) yield { event, payload: JSON.parse(data.join("\n")) };
      }
    }
  } finally {
    reader.releaseLock();
  }
}

async function failure(res: Response): Promise<ApiError> {
  let body: { code?: string; message?: string } = {};
  try {
    body = (await res.json()) as typeof body;
  } catch {}
  return new ApiError(res.status, body);
}

/** An error event's status, from its code where it carries none. */
function statusOf(payload: unknown): number {
  const code = (payload as { code?: string })?.code ?? "";
  return /^PT\d\d\d$/.test(code) ? Number(code.slice(2)) : code === "KY401" ? 401 : 500;
}

/** A result's hash, over the JSON the server sent it as: what the server compares its own first result's with. */
async function hashOf(value: unknown): Promise<string> {
  const bytes = await globalThis.crypto.subtle.digest("SHA-256", new TextEncoder().encode(JSON.stringify(value)));
  return `sha256:${[...new Uint8Array(bytes)].map((b) => b.toString(16).padStart(2, "0")).join("")}`;
}
