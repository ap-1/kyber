// Connections as rows (extension/src/sweep.c), from the client's side. A client's first connection
// opens its proxy, kyber.open_proxy, which it renews every third of its lapse and closes as it ends;
// a process that dies stops renewing it, and the server deletes it once it lapses. A connection is a
// row under the proxy, one for each of the app's own clients (a browser's socket, say). A session
// writes for one by naming its token in the setting kyber.connection, and a row whose column
// defaults to kyber.connection_id() is written for it and ends with it.
//
//   const conn = await sql.openConnection();
//   await sql.as({ settings: conn.settings })`insert into cursors (x, y) values (${x}, ${y})`;
//   await conn.close();                                   // its cursor rows go too
import { execute, type PgClient } from "./client.ts";

/** One of the app's clients, as a row of kyber.connections. */
export interface Connection {
  /** Its row's id, which the rows written for it hold. */
  readonly id: string;
  /** What a session sets kyber.connection to. A secret: the server keeps only its hash. */
  readonly token: string;
  /** The settings that write for it, as an identity's: `sql.as({ settings: conn.settings })`. */
  readonly settings: { readonly "kyber.connection": string };
  /** How it ended: closed, by `close()` or the client's `end()`, or lapsed, its proxy unrenewed past its lapse. */
  readonly ended: Promise<"closed" | "lapsed">;
  /** Closes it, and every row that references it ON DELETE CASCADE. */
  close(): Promise<void>;
}

/** The proxy token kyber.open_connection did not find: closed, or lapsed. */
const NO_PROXY = /the proxy token names no open proxy/;

/** A client's proxy and the connections under it. */
export class Connections {
  readonly #db: PgClient;
  readonly #lapse: number;
  #proxy: Promise<string> | undefined;
  #timer: ReturnType<typeof setInterval> | undefined;
  /** Each open connection's token, and what settles its `ended`. */
  readonly #open = new Map<string, (how: "closed" | "lapsed") => void>();
  #opening = 0;
  #drained: (() => void) | undefined;
  #ending: Promise<void> | undefined;

  /** `lapse` in seconds, from 1 to 86,400. */
  constructor(db: PgClient, lapse: number) {
    this.#db = db;
    this.#lapse = lapse;
  }

  async open(): Promise<Connection> {
    if (this.#ending) throw new Error("The client has ended: it opens no connection");
    this.#opening++;
    try {
      return await this.#connect();
    } finally {
      if (--this.#opening === 0) this.#drained?.();
    }
  }

  async #connect(): Promise<Connection> {
    const proxy = this.#proxyToken();
    let row: (string | null)[];
    try {
      row = await this.#openUnder(await proxy);
    } catch (e) {
      // Lapsed since its last renewal: every connection under it has ended, and a new proxy takes this one.
      if (!(e instanceof Error) || !NO_PROXY.test(e.message)) throw e;
      if (this.#proxy === proxy) this.#lapsed();
      row = await this.#openUnder(await this.#proxyToken());
    }
    const [id, token] = row as [string, string];
    let settle!: (how: "closed" | "lapsed") => void;
    const ended = new Promise<"closed" | "lapsed">((resolve) => (settle = resolve));
    this.#open.set(token, settle);
    return {
      id,
      token,
      settings: Object.freeze({ "kyber.connection": token }),
      ended,
      close: async () => {
        const settled = this.#open.get(token);
        if (!settled) return;
        await execute(this.#db, "select kyber.close_connection($1)", [token]);
        this.#open.delete(token);
        settled("closed");
      },
    };
  }

  /** Closes the proxy, and with it every connection, before the client's pool ends. */
  end(): Promise<void> {
    return this.#ending ??= this.#end();
  }

  async #end(): Promise<void> {
    // A renewal in flight that the proxy's close beats comes back refused: unmarked, it would settle every connection as lapsed.
    clearInterval(this.#timer);
    this.#timer = undefined;
    // An open already admitted may still register its connection or replace a lapsed proxy.
    // Closing the proxy first could itself trigger that retry after we had closed everything.
    if (this.#opening) {
      await new Promise<void>((resolve) => (this.#drained = resolve));
      this.#drained = undefined;
    }
    const proxy = this.#proxy;
    this.#proxy = undefined;
    if (proxy) await proxy.then((token) => execute(this.#db, "select kyber.close_proxy($1)", [token])).catch(() => {});
    for (const settle of this.#open.values()) settle("closed");
    this.#open.clear();
  }

  #openUnder(proxy: string): Promise<(string | null)[]> {
    return execute(this.#db, "select id::text, token from kyber.open_connection($1)", [proxy]).then((r) => r.rows[0]!);
  }

  #proxyToken(): Promise<string> {
    if (!this.#proxy) {
      const opening = execute(this.#db, "select kyber.open_proxy(make_interval(secs => $1)) as token", [String(this.#lapse)]).then((r) => r.rows[0]![0]!);
      this.#proxy = opening;
      opening.then(
        (token) => {
          if (!this.#ending && this.#proxy === opening) this.#renewing(token);
        },
        () => {
          if (this.#proxy === opening) this.#proxy = undefined;
        },
      );
    }
    return this.#proxy;
  }

  /** Renews the proxy every third of its lapse. A renewal that fails is tried again at the next; one the server refuses means it lapsed. */
  #renewing(token: string): void {
    clearInterval(this.#timer);
    const timer = setInterval(() => {
      execute(this.#db, "select kyber.renew_proxy($1)", [token]).then(
        (r) => {
          if (r.rows[0]![0] === "f" && this.#timer === timer) this.#lapsed();
        },
        () => {},
      );
    }, (this.#lapse * 1000) / 3);
    // The proxy does not keep the process alive: a process that ends without end() lets it lapse.
    timer.unref();
    this.#timer = timer;
  }

  #lapsed(): void {
    clearInterval(this.#timer);
    this.#timer = undefined;
    this.#proxy = undefined;
    for (const settle of this.#open.values()) settle("lapsed");
    this.#open.clear();
  }
}
