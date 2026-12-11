// The browser's client for a function server (serve.ts): each function of its schema a method,
// called with its arguments by name, and each function that only reads also live, its result kept
// current over one streamed response that reconnects by itself. It imports nothing of Node's.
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

  function watch(name: string, args: object | undefined, handlers: LiveHandlers<unknown> = {}): Promise<Live<unknown>> {
    let data: unknown;
    let status: LiveStatus = "connecting";
    let controller: AbortController | null = null;
    let attempt = 0;
    let wasLive = false;
    /** 401s since the last result: the first is a token that ran out, which a fresh one fixes; the second is not. */
    let denied = 0;
    const setStatus = (s: LiveStatus) => {
      if (s === status) return;
      status = s;
      handlers.onStatus?.(s);
    };
    const close = () => {
      if (status === "closed" || status === "error") return;
      setStatus("closed");
      controller?.abort();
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
      const run = async () => {
        controller = new AbortController();
        try {
          const res = await fetcher(`${base}/rpc/${encodeURIComponent(name)}`, {
            method: "POST",
            headers: await headers({ "content-type": "application/json", accept: "text/event-stream" }),
            body: JSON.stringify(args ?? {}),
            signal: controller.signal,
            ...credentials,
          });
          if (!res.ok) throw await failure(res);
          for await (const { event, payload } of events(res.body!)) {
            if (event === "value") {
              data = payload;
              attempt = 0;
              denied = 0;
              setStatus("live");
              if (!wasLive) {
                wasLive = true;
                resolve(handle);
              } else handlers.onValue?.(data);
            } else if (event === "changes") {
              data = apply(data as unknown[], (payload as { events: RowEvent[] }).events);
              handlers.onValue?.(data);
            } else if (event === "error") throw new ApiError((payload as { status?: number }).status ?? statusOf(payload), payload as object);
          }
          throw new Error("The stream ended");
        } catch (e) {
          if (status === "closed") return;
          // Before the first result, every failure is the caller's; after it, only one the server gave, other than a token that ran out.
          if (e instanceof ApiError && e.status === 401) denied++;
          const final = !wasLive || (e instanceof ApiError && (e.status === 401 ? denied > 1 : e.status < 500));
          if (final) {
            const error = e instanceof ApiError ? e : new ApiError(0, { code: "KY000", message: String((e as Error)?.message ?? e) });
            setStatus("error");
            if (!wasLive) return reject(error);
            return handlers.onError?.(error);
          }
          setStatus("connecting");
          attempt++;
          setTimeout(run, Math.min(10_000, 250 * 2 ** attempt));
        }
      };
      void run();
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
