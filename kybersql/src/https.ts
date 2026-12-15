// One duplex POST for the listener. Only a verified TLS connection may carry a password.
// No redirects, no auth negotiation and no replay (including TLS early data).
import { Agent, request } from "node:https";
import type { ClientRequest, IncomingMessage } from "node:http";
import { once } from "node:events";

// Never share a connection or a TLS session with clients that disable verification.
const agent = new Agent({ keepAlive: true });

export const HTTPS_ROUTE = "-c kyber.live=routed -c kyber.https=on";

export interface Options {
  host: string[];
  port: number[];
  path?: string;
  socket?: unknown;
  open?: unknown;
  target_session_attrs?: unknown;
  database: string;
  user: unknown;
  pass: unknown;
  connection: Record<string, string>;
  ssl: unknown;
  connect_timeout: number;
}

export interface Opening {
  channel: string;
  query: string;
  params: string | null;
  settings: [string, string][];
  identity: [string, string][];
  role: string | null;
  /** Where the primary is, read while the request connects: on a standby the first result waits for replay to reach it. */
  after?: Promise<string> | undefined;
}

export interface Batch {
  rows: [string, string, string][];
}

export interface First extends Batch {
  subscription: [string, string, string];
  TimeZone: string;
  DateStyle: string;
}

export type Endpoint = (opening: Opening, signal: AbortSignal) => Promise<Stream>;

export function endpoint(o: Options): Endpoint | undefined {
  const { user, pass, database, host, port } = o;
  if (o.path || o.socket || o.open || o.target_session_attrs || host.length !== 1 || !host[0] || !port[0] ||
      typeof user !== "string" || typeof pass !== "string" || !pass || !database || (o.ssl !== "require" && o.ssl !== "verify-full")) return;
  if (o.connection.client_encoding && !/^utf-?8$/i.test(o.connection.client_encoding)) return;
  const connection = { client_encoding: "UTF8", ...o.connection, application_name: "kybersql live" };
  const startup = Object.entries(connection).filter(([, value]) => value).map(([key, value]) => [key, String(value)]);
  return async (opening, signal) => {
    const req = request({
      agent, hostname: host[0]!, port: port[0]!, method: "POST", path: "/watch", signal, rejectUnauthorized: true,
      headers: {
        "content-type": "application/x-ndjson",
        "neon-connection-string": "postgres://" + encodeURIComponent(user) + ":" + encodeURIComponent(pass) + "@" + host[0] + "/" + encodeURIComponent(database),
      },
    });
    const timer = setTimeout(() => req.destroy(new Error("Live connection timed out")), (o.connect_timeout || 30) * 1000);
    try {
      const response = once(req, "response");
      req.on("error", () => {});
      req.flushHeaders();
      // A setting of the session, since the endpoint calls kyber.subscribe itself.
      const { after, ...rest } = opening;
      const position = await after;
      req.write(JSON.stringify({ ...rest, startup: position === undefined ? startup : [...startup, ["kyber.subscribe_after", position]] }) + "\n");
      const [res] = await response as [IncomingMessage];
      if (res.statusCode !== 200 || res.headers["content-type"] !== "application/x-ndjson") throw new Error("No live endpoint");
      const stream = new Stream(req, res);
      await stream.start();
      return stream;
    } catch (e) {
      req.destroy();
      throw e;
    } finally {
      clearTimeout(timer);
    }
  };
}

// Split only on the protocol delimiter, not on Unicode line breaks in a Postgres value.
async function* lines(res: IncomingMessage): AsyncGenerator<string> {
  let pending = "";
  res.setEncoding("utf8");
  for await (const chunk of res) {
    let start = 0;
    let end;
    while ((end = chunk.indexOf("\n", start)) >= 0) {
      const line = pending + chunk.slice(start, end);
      pending = "";
      start = end + 1;
      yield line;
    }
    pending += chunk.slice(start);
    if (pending.length > 256 * 1024 * 1024) throw new Error("Live batch too large");
  }
}

export class Stream {
  readonly #request: ClientRequest;
  readonly #lines: AsyncIterator<string>;
  readonly #waiting: ((alive: boolean) => void)[] = [];
  first!: First;

  constructor(req: ClientRequest, res: IncomingMessage) {
    this.#request = req;
    req.on("error", () => res.destroy());
    res.on("error", () => res.destroy());
    res.setTimeout(30_000, () => req.destroy());
    this.#lines = lines(res);
  }

  async start(): Promise<void> {
    this.first = await this.#read() as First;
    const { subscription, TimeZone, DateStyle } = this.first;
    if (!Array.isArray(subscription) || subscription.length !== 3 || !subscription.every((v) => typeof v === "string" && /^\d+$/.test(v)) ||
        typeof TimeZone !== "string" || typeof DateStyle !== "string") throw new Error("Missing subscription");
  }

  async #read(): Promise<Batch> {
    for (;;) {
      const line = await this.#lines.next();
      if (line.done) throw new Error("The live stream ended");
      if (line.value === "?") this.#waiting.shift()?.(true);
      else {
        const batch = JSON.parse(line.value) as Batch;
        if (!Array.isArray(batch.rows)) throw new Error("Missing live batch");
        return batch;
      }
    }
  }

  // A watermark read on another connection could postdate the gateway dropping its
  // subscription. Confirm it still held the subscription after that read.
  confirm(ms: number): Promise<boolean> {
    if (this.#request.destroyed) return Promise.resolve(false);
    return new Promise((resolve) => {
      const timer = setTimeout(() => resolve(false), Math.max(1, ms));
      this.#waiting.push((alive) => {
        clearTimeout(timer);
        resolve(alive);
      });
      this.#request.write("?");
    });
  }

  next(): Promise<Batch> {
    this.#request.write("+");
    return this.#read();
  }

  close(): void {
    this.#request.destroy();
    for (const done of this.#waiting.splice(0)) done(false);
  }
}
