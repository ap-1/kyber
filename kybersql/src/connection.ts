// One connection to Postgres: the socket, TLS, startup and authentication, then statements written
// as soon as they are asked for and answered in order (pipelining), and the copy mode a
// replication stream runs in.
import net from "node:net";
import tls from "node:tls";
import { md5Password, Scram } from "./auth.ts";
import {
  BodyReader,
  dataRow,
  extendedQuery,
  type Field,
  type Message,
  noticeFields,
  PostgresError,
  Reader,
  rowDescription,
  simpleQuery,
  sslRequest,
  startup,
  Writer,
} from "./protocol.ts";

export type SslMode = "disable" | "prefer" | "require" | "verify-ca" | "verify-full";

export interface ConnectionOptions {
  host: string;
  port: number;
  user: string;
  password?: string | (() => string | Promise<string>) | undefined;
  database: string;
  ssl: SslMode;
  /** Passed to `tls.connect`, beside the server name and whether to verify. */
  tls?: tls.ConnectionOptions | undefined;
  /** More startup parameters: `application_name`, `options`, `replication`. */
  params?: Record<string, string> | undefined;
  connectTimeoutMs?: number | undefined;
  onnotice?: ((notice: Record<string, string>) => void) | undefined;
}

/** What a statement returned: its columns, its rows as text, and its command tag. */
export interface Result {
  fields: Field[];
  rows: (string | null)[][];
  command: string;
}

interface Pending {
  simple: boolean;
  fields: Field[];
  rows: (string | null)[][];
  results: Result[];
  error: PostgresError | undefined;
  resolve: (r: Result[]) => void;
  reject: (e: Error) => void;
}

/** A connection that failed or closed: every statement still waiting fails with this. */
export class ConnectionError extends Error {
  override name = "ConnectionError";
}

export class Connection {
  readonly options: ConnectionOptions;
  #socket: net.Socket | tls.TLSSocket | undefined;
  #reader = new Reader();
  #writer = new Writer();
  #flushQueued = false;
  #queue: Pending[] = [];
  #closed: Error | undefined;
  #onCopy: ((data: Uint8Array) => void) | undefined;
  #copyStarted: ((e?: Error) => void) | undefined;
  #closeListeners: ((e: Error | undefined) => void)[] = [];
  /** The transaction status from the last ReadyForQuery: I idle, T in a transaction, E failed. */
  status = "I";
  /** Bytes read from the server so far. */
  bytesReceived = 0;
  /** Server parameters the server reported: server_version, TimeZone, integer_datetimes. */
  readonly parameters: Record<string, string> = {};
  processId = 0;
  secretKey: Uint8Array = new Uint8Array(0);

  constructor(options: ConnectionOptions) {
    this.options = options;
  }

  /** Statements written and not yet answered. */
  get pending(): number {
    return this.#queue.length;
  }
  get closed(): boolean {
    return this.#closed !== undefined;
  }

  onClose(listener: (e: Error | undefined) => void): void {
    this.#closeListeners.push(listener);
  }

  async connect(): Promise<this> {
    const o = this.options;
    const socket = await openSocket(o);
    this.#socket = socket;
    try {
      if (o.ssl !== "disable" && !o.host.startsWith("/")) this.#socket = await this.#negotiateTls(socket);
    } catch (e) {
      socket.destroy();
      throw e;
    }
    await this.#startup();
    return this;
  }

  async #negotiateTls(socket: net.Socket): Promise<net.Socket | tls.TLSSocket> {
    const o = this.options;
    socket.write(sslRequest());
    const answer = await new Promise<number>((resolve, reject) => {
      socket.once("data", (d: Buffer) => resolve(d[0]!));
      socket.once("error", reject);
    });
    if (answer !== 0x53 /* S */) {
      if (o.ssl === "prefer") return socket;
      throw new ConnectionError(`The server at ${o.host}:${o.port} does not accept TLS, and sslmode is ${o.ssl}`);
    }
    const verify = o.ssl === "verify-ca" || o.ssl === "verify-full";
    const secure = tls.connect({
      socket,
      servername: net.isIP(o.host) ? undefined : o.host,
      rejectUnauthorized: verify,
      ...(o.ssl === "verify-ca" ? { checkServerIdentity: () => undefined } : {}),
      ...o.tls,
    });
    await new Promise<void>((resolve, reject) => {
      secure.once("secureConnect", resolve);
      secure.once("error", reject);
    });
    return secure;
  }

  async #startup(): Promise<void> {
    const o = this.options;
    const socket = this.#socket!;
    const params: Record<string, string> = {
      user: o.user,
      database: o.database,
      client_encoding: "UTF8",
      DateStyle: "ISO",
      ...o.params,
    };
    let done!: () => void;
    let fail!: (e: Error) => void;
    const ready = new Promise<void>((res, rej) => ((done = res), (fail = rej)));
    let scram: Scram | undefined;
    const password = async (): Promise<string> => {
      const p = typeof o.password === "function" ? await o.password() : o.password;
      if (p === undefined) throw new ConnectionError(`The server asks a password of "${o.user}", and none was given`);
      return p;
    };
    const send = (bytes: Uint8Array) => socket.write(bytes);
    let authenticating = true;
    const onStartup = async (m: Message) => {
      switch (m.type) {
        case "R": {
          const r = new BodyReader(m.body);
          const code = r.int32();
          if (code === 0) return; // AuthenticationOk
          if (code === 3) return send(new Writer().begin("p").cstring(await password()).end().flush());
          if (code === 5) return send(new Writer().begin("p").cstring(md5Password(o.user, await password(), r.bytes(4))).end().flush());
          if (code === 10) {
            const mechanisms: string[] = [];
            for (let s = r.cstring(); s !== ""; s = r.cstring()) mechanisms.push(s);
            if (!mechanisms.includes("SCRAM-SHA-256"))
              throw new ConnectionError(`The server offers only ${mechanisms.join(", ")}, and kybersql speaks SCRAM-SHA-256`);
            scram = new Scram(await password());
            const first = new TextEncoder().encode(scram.first());
            return send(new Writer().begin("p").cstring("SCRAM-SHA-256").int32(first.length).bytes(first).end().flush());
          }
          if (code === 11) {
            const final = await scram!.final(new TextDecoder().decode(r.rest()));
            return send(new Writer().begin("p").bytes(new TextEncoder().encode(final)).end().flush());
          }
          if (code === 12) return scram!.verify(new TextDecoder().decode(r.rest()));
          throw new ConnectionError(`The server asks for authentication method ${code}, which kybersql does not speak`);
        }
        case "E":
          throw new PostgresError(noticeFields(m.body));
        case "Z":
          authenticating = false;
          this.status = String.fromCharCode(m.body[0]!);
          return done();
        default:
          this.#common(m);
      }
    };
    // Startup messages are handled one at a time, since SCRAM's key derivation is asynchronous;
    // once they and everything queued behind them are handled, messages are dispatched at once.
    let chain = Promise.resolve();
    let backlog = 0;
    const onData = (chunk: Uint8Array) => {
      this.bytesReceived += chunk.length;
      for (const m of this.#reader.push(chunk)) {
        if (!authenticating && backlog === 0) {
          this.#dispatch(m);
          continue;
        }
        backlog++;
        chain = chain
          .then(async () => {
            if (authenticating) await onStartup(m);
            else this.#dispatch(m);
          })
          .catch(fail)
          .finally(() => backlog--);
      }
    };
    socket.on("data", onData);
    socket.on("error", (e) => this.#fail(new ConnectionError(e.message, { cause: e })));
    socket.on("close", () => this.#fail(new ConnectionError("The connection closed")));
    const failStartup = (e: Error) => fail(e);
    this.#closeListeners.push((e) => e && failStartup(e));
    send(startup(params));
    const timeout = o.connectTimeoutMs ?? 30_000;
    const timer = setTimeout(() => fail(new ConnectionError(`Connecting to ${o.host}:${o.port} timed out after ${timeout} ms`)), timeout);
    try {
      await ready;
    } catch (e) {
      socket.destroy();
      throw e;
    } finally {
      clearTimeout(timer);
    }
  }

  /** Messages that may arrive at any time. */
  #common(m: Message): void {
    switch (m.type) {
      case "S": {
        const r = new BodyReader(m.body);
        this.parameters[r.cstring()] = r.cstring();
        return;
      }
      case "K": {
        const r = new BodyReader(m.body);
        this.processId = r.int32();
        this.secretKey = r.rest().slice();
        return;
      }
      case "N":
        this.options.onnotice?.(noticeFields(m.body));
        return;
      case "A": // NotificationResponse: LISTEN is not offered yet
      case "v": // NegotiateProtocolVersion
        return;
    }
  }

  #dispatch(m: Message): void {
    const head = this.#queue[0];
    switch (m.type) {
      case "D":
        head?.rows.push(dataRow(m.body));
        return;
      case "T":
        if (head) head.fields = rowDescription(m.body);
        return;
      case "1": // ParseComplete
      case "2": // BindComplete
      case "3": // CloseComplete
      case "n": // NoData
      case "t": // ParameterDescription
        return;
      case "C":
      case "I": {
        if (!head) return;
        const command = m.type === "C" ? new TextDecoder().decode(m.body.subarray(0, m.body.length - 1)) : "";
        head.results.push({ fields: head.fields, rows: head.rows, command });
        head.fields = [];
        head.rows = [];
        return;
      }
      case "E":
        if (head) head.error ??= new PostgresError(noticeFields(m.body));
        else if (this.#copyStarted) this.#copyStarted(new PostgresError(noticeFields(m.body)));
        else this.#fail(new PostgresError(noticeFields(m.body)));
        return;
      case "Z": {
        this.status = String.fromCharCode(m.body[0]!);
        const done = this.#queue.shift();
        if (!done) return;
        if (done.error) done.reject(done.error);
        else done.resolve(done.results);
        return;
      }
      case "W": // CopyBothResponse: the replication stream has started
        this.#queue.shift()?.resolve([]);
        this.#copyStarted?.();
        this.#copyStarted = undefined;
        return;
      case "d":
        this.#onCopy?.(m.body);
        return;
      case "c": // CopyDone
        return;
      default:
        this.#common(m);
    }
  }

  #write(): void {
    if (this.#flushQueued) return;
    this.#flushQueued = true;
    queueMicrotask(() => {
      this.#flushQueued = false;
      if (this.#writer.length && this.#socket && !this.#closed) this.#socket.write(this.#writer.flush());
    });
  }

  #enqueue(simple: boolean): Promise<Result[]> {
    return new Promise<Result[]>((resolve, reject) => {
      this.#queue.push({ simple, fields: [], rows: [], results: [], error: undefined, resolve, reject });
    });
  }

  /** One statement over the extended protocol, its parameters and results as text. */
  query(text: string, params: readonly (string | null)[] = []): Promise<Result> {
    if (this.#closed) return Promise.reject(this.#closed);
    extendedQuery(this.#writer, text, params);
    const p = this.#enqueue(false);
    this.#write();
    return p.then((r) => r[0] ?? { fields: [], rows: [], command: "" });
  }

  /** A simple Query: one or more statements without parameters, each with its own result. */
  simple(text: string): Promise<Result[]> {
    if (this.#closed) return Promise.reject(this.#closed);
    simpleQuery(this.#writer, text);
    const p = this.#enqueue(true);
    this.#write();
    return p;
  }

  /**
   * Starts a replication stream with `command` (`START_REPLICATION SLOT …`): from then on every
   * CopyData message's body goes to `onData`, and `copyData` sends one back.
   */
  async startCopyBoth(command: string, onData: (data: Uint8Array) => void): Promise<void> {
    if (this.#closed) throw this.#closed;
    this.#onCopy = onData;
    const started = new Promise<void>((resolve, reject) => {
      this.#copyStarted = (e) => (e ? reject(e) : resolve());
    });
    simpleQuery(this.#writer, command);
    this.#write();
    await started;
  }

  copyData(data: Uint8Array): void {
    if (this.#closed || !this.#socket) return;
    this.#socket.write(new Writer().begin("d").bytes(data).end().flush());
  }

  #fail(e: Error): void {
    if (this.#closed) return;
    this.#closed = e;
    for (const p of this.#queue.splice(0)) p.reject(e);
    this.#copyStarted?.(e);
    for (const l of this.#closeListeners) l(e);
    this.#socket?.destroy();
  }

  /** Sends Terminate and closes the socket once the statements already written are answered. */
  async close(): Promise<void> {
    if (this.#closed) return;
    const socket = this.#socket;
    this.#closed = new ConnectionError("The connection was closed");
    // A statement still waiting gets no answer once Terminate is sent: it fails now.
    for (const p of this.#queue.splice(0)) p.reject(this.#closed);
    for (const l of this.#closeListeners) l(undefined);
    if (!socket) return;
    await new Promise<void>((resolve) => {
      socket.once("close", () => resolve());
      socket.end(new Writer().begin("X").end().flush());
      setTimeout(() => (socket.destroy(), resolve()), 1000).unref();
    });
  }

  /** Asks the server to cancel what this connection is running, over a connection of its own. */
  async cancel(): Promise<void> {
    const socket = await openSocket(this.options);
    const w = new Writer().begin().int32(80877102).int32(this.processId).bytes(this.secretKey).end();
    await new Promise<void>((resolve) => socket.end(w.flush(), () => resolve()));
  }
}

function openSocket(o: ConnectionOptions): Promise<net.Socket> {
  return new Promise((resolve, reject) => {
    const socket = o.host.startsWith("/")
      ? net.connect({ path: `${o.host}/.s.PGSQL.${o.port}` })
      : net.connect({ host: o.host, port: o.port });
    socket.setNoDelay(true);
    socket.setKeepAlive(true, 60_000);
    socket.once("connect", () => {
      socket.removeListener("error", reject);
      resolve(socket);
    });
    socket.once("error", (e) => reject(new ConnectionError(`Cannot reach ${o.host}:${o.port}: ${e.message}`, { cause: e })));
  });
}
