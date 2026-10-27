// The write half of a live query: a logical replication stream on a connection of its own, over a
// temporary slot that lives as long as the connection. Two output plugins are read:
//
// - pgoutput, Postgres's own, through a publication: kyberpg reads which tables each committed
//   transaction wrote and ignores the rows.
// - pgkyber, the extension's: it matches every change inside the server against the read sets the
//   driver registered, and sends only which subscriptions a committed transaction reached.
//
// Either way the stream's unit is a committed transaction, in commit order, with its xid.
import { randomBytes } from "node:crypto";
import { Connection, type ConnectionOptions } from "./connection.ts";
import { BodyReader, formatLsn, parseLsn, Writer } from "./protocol.ts";

/** One committed transaction, as the stream reports it. */
export interface Commit {
  /** The transaction's 32-bit xid. */
  xid: number;
  /** Where its commit record ends: the stream is past it once this commit is reported. */
  lsn: bigint;
  /** pgoutput: the tables it wrote (their oids). */
  relids?: Set<number>;
  /** pgkyber: the subscriptions it reached. */
  subs?: number[];
}

export interface FeedEvents {
  commit(c: Commit): void;
  /** The stream ended: every subscription must be read again. */
  lost(e: Error): void;
  /** pgkyber refused a subscription's read set. */
  refused(sub: number, reason: string): void;
}

/** Microseconds between the Unix epoch and Postgres's, 2000-01-01. */
const PG_EPOCH_US = 946_684_800_000_000n;

export class Feed {
  readonly plugin: "pgoutput" | "pgkyber";
  readonly slot = `kyber_${randomBytes(6).toString("hex")}`;
  #conn: Connection | undefined;
  #events: FeedEvents;
  #options: ConnectionOptions;
  #publication: string;
  #received = 0n; // the end of the last message read
  #flushed = 0n; // the end of the last commit handled
  #timer: NodeJS.Timeout | undefined;
  #reported = 0n; // the position the last status update confirmed
  #replying = false;
  #stopped = false;
  // pgoutput: the transaction being read
  #xid = 0;
  #relids = new Set<number>();

  constructor(plugin: "pgoutput" | "pgkyber", options: ConnectionOptions, publication: string, events: FeedEvents) {
    this.plugin = plugin;
    this.#options = options;
    this.#publication = publication;
    this.#events = events;
  }

  /** The bytes of the stream's messages read so far: what the server sent this client. */
  bytes = 0;
  /** The role the stream signs in as. */
  role = "";

  /** How far the stream has been read. */
  get position(): bigint {
    return this.#received;
  }

  /** Opens the replication connection, creates the slot and starts streaming. */
  async start(): Promise<void> {
    const conn = new Connection({ ...this.#options, params: { ...this.#options.params, replication: "database" } });
    await conn.connect();
    try {
      await this.#begin(conn);
    } catch (e) {
      this.#stopped = true;
      await conn.close();
      throw e;
    }
  }

  async #begin(conn: Connection): Promise<void> {
    this.#conn = conn;
    const [who] = await conn.simple("SELECT current_user");
    this.role = who!.rows[0]![0]!;
    conn.onClose((e) => {
      if (this.#timer) clearInterval(this.#timer);
      if (!this.#stopped) this.#events.lost(e ?? new Error("The replication connection closed"));
    });
    // A temporary slot is dropped when the connection ends, so it never retains WAL for a
    // consumer that is gone.
    const [created] = await conn.simple(`CREATE_REPLICATION_SLOT ${this.slot} TEMPORARY LOGICAL ${this.plugin} NOEXPORT_SNAPSHOT`);
    const start = parseLsn(created!.rows[0]![1]!);
    this.#received = this.#flushed = start;
    const options =
      this.plugin === "pgoutput" ? `(proto_version '1', publication_names '${this.#publication.replace(/'/g, "''")}')` : "";
    await conn.startCopyBoth(`START_REPLICATION SLOT ${this.slot} LOGICAL ${formatLsn(start)} ${options}`, (d) => this.#onCopy(d));
    this.#timer = setInterval(() => this.#status(false), 10_000);
    this.#timer.unref();
  }

  #onCopy(data: Uint8Array): void {
    this.bytes += data.length + 5;
    const r = new BodyReader(data);
    const kind = r.byte();
    if (kind === 0x6b /* k: keepalive */) {
      const end = r.uint64();
      r.int64(); // the server's clock
      const reply = r.byte();
      // Nothing is pending at a keepalive, so everything up to its position is handled.
      if (end > this.#received) this.#received = end;
      if (this.#flushed < end && this.#idle) this.#flushed = end;
      // The server pings until it hears how far the client got, at every pause in the WAL: one
      // reply, soon, after a burst of them, stops the pinging.
      if (reply) this.#status(false);
      else if (this.#flushed > this.#reported && !this.#replying) {
        this.#replying = true;
        setTimeout(() => {
          this.#replying = false;
          this.#status(false);
        }, 10).unref();
      }
      return;
    }
    if (kind !== 0x77 /* w: XLogData */) return;
    r.uint64(); // where the message starts
    const end = r.uint64();
    r.int64();
    if (end > this.#received) this.#received = end;
    const payload = r.rest();
    if (this.plugin === "pgoutput") this.#pgoutput(payload);
    else this.#pgkyber(payload);
  }

  get #idle(): boolean {
    return this.#xid === 0;
  }

  /** pgoutput, protocol 1: only the transaction boundaries and the relation of each change. */
  #pgoutput(payload: Uint8Array): void {
    const r = new BodyReader(payload);
    switch (String.fromCharCode(r.byte())) {
      case "B":
        r.uint64(); // the commit's LSN
        r.int64(); // its time
        this.#xid = r.uint32();
        this.#relids = new Set();
        return;
      case "I":
      case "U":
      case "D":
        this.#relids.add(r.uint32());
        return;
      case "T": {
        const n = r.int32();
        r.byte();
        for (let i = 0; i < n; i++) this.#relids.add(r.uint32());
        return;
      }
      case "C": {
        r.byte();
        r.uint64(); // the commit record
        const end = r.uint64();
        const commit: Commit = { xid: this.#xid, lsn: end, relids: this.#relids };
        this.#xid = 0;
        this.#relids = new Set();
        this.#flushed = end;
        this.#events.commit(commit);
        return;
      }
    }
  }

  /**
   * pgkyber's output, one line per committed transaction that reached a subscription:
   * `H <xid> <end lsn> <sub>,<sub>…`; and `X <sub> <reason>` for a read set it refused.
   */
  #pgkyber(payload: Uint8Array): void {
    const line = new TextDecoder().decode(payload);
    if (line.startsWith("X ")) {
      const space = line.indexOf(" ", 2);
      this.#events.refused(Number(line.slice(2, space)), line.slice(space + 1));
      return;
    }
    if (!line.startsWith("H ")) return;
    const [, xid, lsn, subs] = line.split(" ");
    const end = parseLsn(lsn!);
    this.#flushed = end;
    this.#events.commit({ xid: Number(xid), lsn: end, subs: subs ? subs.split(",").map(Number) : [] });
  }

  /** A standby status update: what has been read and handled, so the slot can release WAL. */
  #status(reply: boolean): void {
    const now = BigInt(Date.now()) * 1000n - PG_EPOCH_US;
    const w = new Writer();
    w.byte(0x72).int64(this.#received).int64(this.#flushed).int64(this.#flushed).int64(now).byte(reply ? 1 : 0);
    this.#reported = this.#flushed;
    this.#conn?.copyData(w.flush());
  }

  async stop(): Promise<void> {
    this.#stopped = true;
    if (this.#timer) clearInterval(this.#timer);
    await this.#conn?.close();
  }
}
