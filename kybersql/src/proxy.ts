// Binary push client for kyber-proxy (Gear 2 out-of-postmaster multiplexed coordinator).
// Multiplexes any number of live queries over one TCP socket with zero idle Postgres backends.
import net from "node:net";

const MSG_SUBSCRIBE = 0x01;
const MSG_UNSUBSCRIBE = 0x02;
const MSG_SYNC = 0x03;
const MSG_STATS = 0x04;
const MSG_WATCH_SQL = 0x05;
const MSG_HELLO = 0x06;

const MSG_SUBSCRIBED = 0x81;
const MSG_DELTA = 0x82;
const MSG_SYNCED = 0x83;
const MSG_STATS_REPLY = 0x84;
const MSG_ERROR = 0x85;
const MSG_WELCOME = 0x86;

/** The Postgres user a connection signs in as. Postgres checks the password, and watches run as this user. */
export interface ProxySignIn {
  user: string;
  password?: string;
}

export interface ProxyColumn {
  name: string;
  type: number;
}

export type ProxyEdit =
  | ["r", number]
  | ["a", number, (string | null)[]]
  | ["m", number, number];

export interface ProxyWatchHandlers {
  onDelta?: (e: { csn: number; txids: string[]; edits?: ProxyEdit[]; rows: (string | null)[][] }) => void;
  onError?: (err: Error) => void;
}

export interface ProxyWatchHandle {
  readonly subId: number;
  readonly queryId: number;
  readonly locks: number;
  readonly cols: ProxyColumn[];
  readonly rows: (string | null)[][];
  readonly csn: number;
  close(): Promise<void>;
}

export interface ProxyStats {
  mode?: string;
  clients: number;
  queries: number;
  subscriptions: number;
  reruns: number;
  recycles: number;
  latest_csn: number;
  processed_csn: number;
  ring_polls: number;
  hits_processed: number;
}

function encodeFrame(opcode: number, payload: Buffer | Uint8Array): Buffer {
  const len = 1 + payload.length;
  const buf = Buffer.allocUnsafe(4 + len);
  buf.writeUInt32BE(len, 0);
  buf[4] = opcode;
  if (payload.length > 0) buf.set(payload, 5);
  return buf;
}

function applyEdits(rows: (string | null)[][], edits: ProxyEdit[]): void {
  for (const e of edits) {
    if (e[0] === "r") rows.splice(e[1], 1);
    else if (e[0] === "a") rows.splice(e[1], 0, e[2]);
    else if (e[0] === "m") {
      const [moved] = rows.splice(e[1], 1);
      if (moved !== undefined) rows.splice(e[2], 0, moved);
    }
  }
}

interface Snapshot {
  sub_id: number;
  query_id: number;
  locks?: number;
  csn: number;
  cols: [string, number][];
  rows: (string | null)[][];
}

export class KyberProxyClient {
  readonly #socket: net.Socket;
  #buf: Buffer = Buffer.alloc(0);
  #nextReq = 1;
  #rawQueue: { sql: string; resolve: (reply: Snapshot) => void; reject: (err: Error) => void }[] = [];
  #pending = new Map<number, { resolve: (v: any) => void; reject: (e: Error) => void }>();
  #statsQueue: { resolve: (v: ProxyStats) => void; reject: (e: Error) => void }[] = [];
  #hello: { resolve: () => void; reject: (e: Error) => void } | null = null;
  #subs = new Map<
    number,
    {
      rows: (string | null)[][];
      cols: ProxyColumn[];
      csn: number;
      handlers: ProxyWatchHandlers;
    }
  >();
  #closed = false;

  private constructor(socket: net.Socket) {
    this.#socket = socket;
    socket.setNoDelay(true);
    socket.on("data", (chunk: Buffer) => this.#onData(chunk));
    socket.on("error", (err) => this.#failAll(err));
    socket.on("close", () => this.#failAll(new Error("kyber-proxy connection closed")));
  }

  static async connect(host: string, port: number, signIn: ProxySignIn): Promise<KyberProxyClient> {
    const client = await new Promise<KyberProxyClient>((resolve, reject) => {
      const sock = net.createConnection({ host, port }, () => {
        sock.off("error", reject);
        resolve(new KyberProxyClient(sock));
      });
      sock.once("error", reject);
    });
    try {
      await new Promise<void>((resolve, reject) => {
        client.#hello = { resolve, reject };
        client.#send(MSG_HELLO, { user: signIn.user, password: signIn.password ?? null });
      });
    } catch (err) {
      client.close();
      throw err;
    }
    return client;
  }

  #send(opcode: number, obj?: unknown): void {
    const payload = obj === undefined ? Buffer.alloc(0) : Buffer.from(JSON.stringify(obj), "utf8");
    this.#socket.write(encodeFrame(opcode, payload));
  }

  #onData(chunk: Buffer): void {
    this.#buf = this.#buf.length === 0 ? chunk : Buffer.concat([this.#buf, chunk]);
    this.#drain();
  }

  #drain(): void {
    while (this.#buf.length >= 4) {
      const len = this.#buf.readUInt32BE(0);
      if (this.#buf.length < 4 + len) break;
      const opcode = this.#buf[4]!;
      const payload = this.#buf.subarray(5, 4 + len);
      this.#buf = this.#buf.subarray(4 + len);
      this.#dispatch(opcode, payload);
      // Let the caller of watch() receive its handle before the next frame
      // changes its rows or calls a handler that uses it.
      if (opcode === MSG_SUBSCRIBED && this.#buf.length > 0) {
        queueMicrotask(() => this.#drain());
        return;
      }
    }
  }

  #dispatch(opcode: number, payload: Buffer): void {
    const msg = payload.length > 0 ? JSON.parse(payload.toString("utf8")) : {};
    if (this.#hello) {
      const hello = this.#hello;
      this.#hello = null;
      if (opcode === MSG_WELCOME) hello.resolve();
      else hello.reject(new Error(opcode === MSG_ERROR ? (msg.message ?? "kyber-proxy refused the sign-in") : "kyber-proxy did not answer the sign-in"));
      return;
    }
    if (opcode === MSG_SUBSCRIBED) {
      const p = this.#pending.get(msg.req_id);
      if (p) {
        this.#pending.delete(msg.req_id);
        p.resolve(msg);
        if (msg.req_id === 0) this.#sendRaw();
      }
    } else if (opcode === MSG_SYNCED) {
      const p = this.#pending.get(msg.req_id);
      if (p) {
        this.#pending.delete(msg.req_id);
        p.resolve(msg.csn as number);
      }
    } else if (opcode === MSG_STATS_REPLY) {
      const p = this.#statsQueue.shift();
      p?.resolve(msg as ProxyStats);
    } else if (opcode === MSG_DELTA) {
      const st = this.#subs.get(msg.sub_id);
      if (!st) return;
      st.csn = msg.csn;
      if (Array.isArray(msg.rows)) {
        st.rows.splice(0, st.rows.length, ...(msg.rows as (string | null)[][]));
        if (Array.isArray(msg.cols)) {
          st.cols.splice(
            0,
            st.cols.length,
            ...(msg.cols as [string, number][]).map(([name, type]) => ({ name, type })),
          );
        }
      } else if (Array.isArray(msg.edits)) {
        applyEdits(st.rows, msg.edits as ProxyEdit[]);
      }
      st.handlers.onDelta?.({
        csn: msg.csn,
        txids: msg.txids ?? [],
        edits: msg.edits,
        rows: st.rows,
      });
    } else if (opcode === MSG_ERROR) {
      const err = new Error(msg.message ?? "kyber-proxy error");
      if (msg.req_id != null && this.#pending.has(msg.req_id)) {
        const p = this.#pending.get(msg.req_id)!;
        this.#pending.delete(msg.req_id);
        p.reject(err);
        if (msg.req_id === 0) this.#sendRaw();
      } else if (msg.sub_id != null) {
        const st = this.#subs.get(msg.sub_id);
        this.#unsubscribe(msg.sub_id);
        st?.handlers.onError?.(err);
      }
    }
  }

  #failAll(err: Error, notify = true): void {
    if (this.#closed) return;
    this.#closed = true;
    this.#buf = Buffer.alloc(0);
    this.#hello?.reject(err);
    this.#hello = null;
    for (const p of this.#pending.values()) p.reject(err);
    this.#pending.clear();
    for (const p of this.#rawQueue) p.reject(err);
    this.#rawQueue = [];
    for (const p of this.#statsQueue) p.reject(err);
    this.#statsQueue = [];
    if (notify) {
      for (const st of this.#subs.values()) st.handlers.onError?.(err);
    }
    this.#subs.clear();
  }

  #request<T>(send: (resolve: (value: T) => void, reject: (err: Error) => void) => void): Promise<T> {
    if (this.#closed) return Promise.reject(new Error("kyber-proxy connection closed"));
    return new Promise(send);
  }

  watch(
    sql: string,
    params: (string | null)[] = [],
    options: { settings?: string[]; asRole?: string | null } & ProxyWatchHandlers = {},
  ): Promise<ProxyWatchHandle> {
    const reqId = this.#nextReq++;
    return this.#request((resolve, reject) => {
      this.#pending.set(reqId, { resolve: (reply) => resolve(this.#attach(reply, options)), reject });
      this.#send(MSG_SUBSCRIBE, {
        req_id: reqId,
        sql,
        params,
        settings: options.settings ?? [],
        as_role: options.asRole ?? null,
      });
    });
  }

  watchSql(rawWatchSql: string, handlers: ProxyWatchHandlers = {}): Promise<ProxyWatchHandle> {
    // Raw WATCH has no request ID. The proxy runs requests concurrently, so
    // even a FIFO of resolvers couldn't tell which reply belonged to which SQL.
    return this.#request((resolve, reject) => {
      this.#rawQueue.push({ sql: rawWatchSql, resolve: (reply) => resolve(this.#attach(reply, handlers)), reject });
      if (!this.#pending.has(0)) this.#sendRaw();
    });
  }

  #sendRaw(): void {
    const next = this.#rawQueue.shift();
    if (!next) return;
    this.#pending.set(0, next);
    this.#socket.write(encodeFrame(MSG_WATCH_SQL, Buffer.from(next.sql, "utf8")));
  }

  #unsubscribe(subId: number): void {
    if (this.#subs.delete(subId) && !this.#closed) this.#send(MSG_UNSUBSCRIBE, { sub_id: subId });
  }

  #attach(reply: Snapshot, handlers: ProxyWatchHandlers): ProxyWatchHandle {
    const cols = reply.cols.map(([name, type]) => ({ name, type }));
    const { rows, sub_id: subId, csn } = reply;
    const st = { rows, cols, csn, handlers };
    this.#subs.set(subId, st);
    return {
      subId,
      queryId: reply.query_id,
      locks: reply.locks ?? 0,
      cols,
      rows,
      get csn() {
        return st.csn;
      },
      close: async () => this.#unsubscribe(subId),
    };
  }

  sync(targetCsn: number | null = null): Promise<number> {
    const reqId = this.#nextReq++;
    return this.#request((resolve, reject) => {
      this.#pending.set(reqId, { resolve, reject });
      this.#send(MSG_SYNC, { req_id: reqId, target_csn: targetCsn });
    });
  }

  stats(): Promise<ProxyStats> {
    return this.#request((resolve, reject) => {
      this.#statsQueue.push({ resolve, reject });
      this.#send(MSG_STATS);
    });
  }

  close(): void {
    if (this.#closed) return;
    this.#failAll(new Error("kyber-proxy connection closed"), false);
    this.#socket.destroy();
  }
}
