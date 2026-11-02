// The write half of a live query rerun in the client: a logical replication stream on a connection
// of its own, over a temporary slot that lives as long as the connection, decoded by kyber's
// output plugin. The plugin matches every change inside the server against the read sets the
// driver registered, and sends one line per committed transaction that reached a subscription, in
// commit order, with its xid. The connection is a postgres.js client of one (`replication:
// 'database'`), whose START_REPLICATION is a duplex stream of CopyData messages, as postgres.js's
// own `subscribe` reads one.
import { randomBytes } from "node:crypto";
import type { Duplex } from "node:stream";
import type { PgClient } from "./client.ts";
import { translate } from "./errors.ts";

/** One committed transaction, as the stream reports it. */
export interface Commit {
  /** The transaction's 32-bit xid. */
  xid: number;
  /** Where its commit record ends: the stream is past it once this commit is reported. */
  lsn: bigint;
  /** The subscriptions it reached. */
  subs: number[];
}

export interface FeedEvents {
  commit(c: Commit): void;
  /** The stream got further: `position` moved. */
  progress?(): void;
  /** The stream ended: every subscription must be read again. */
  lost(e: Error): void;
  /** kyber refused a subscription's read set. */
  refused(sub: number, reason: string): void;
}

/** An LSN, 64 bits, as Postgres prints it: two hexadecimal halves. */
export function formatLsn(lsn: bigint): string {
  return `${(lsn >> 32n).toString(16).toUpperCase()}/${(lsn & 0xffffffffn).toString(16).toUpperCase()}`;
}

export function parseLsn(text: string): bigint {
  const [hi, lo] = text.split("/");
  return (BigInt(`0x${hi}`) << 32n) | BigInt(`0x${lo}`);
}

/** Microseconds between the Unix epoch and Postgres's, 2000-01-01. */
const PG_EPOCH_US = 946_684_800_000_000n;

/** A replication command, which a replication connection takes only in the simple protocol. */
type Simple = { unsafe(text: string, args: [], options: { simple: true }): Promise<unknown> & { values(): Promise<string[][]>; writable(): Promise<Duplex> } };

export class Feed {
  readonly slot = `kyber_${randomBytes(6).toString("hex")}`;
  #sql: PgClient | undefined;
  #stream: Duplex | undefined;
  #events: FeedEvents;
  #open: (params: Record<string, string>) => PgClient;
  #received = 0n; // the end of the last message read
  #flushed = 0n; // the end of the last commit handled
  #timer: NodeJS.Timeout | undefined;
  #reported = 0n; // the position the last status update confirmed
  #replying = false;
  #stopped = false;

  /** `open` makes a client of one connection of its own, with the startup parameters given. */
  constructor(open: (params: Record<string, string>) => PgClient, events: FeedEvents) {
    this.#open = open;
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
    const sql = (this.#sql = this.#open({ replication: "database" }));
    try {
      await this.#begin(sql as unknown as Simple);
    } catch (e) {
      this.#stopped = true;
      await sql.end({ timeout: 0 });
      throw translate(e);
    }
  }

  async #begin(sql: Simple): Promise<void> {
    const simple = (text: string) => sql.unsafe(text, [], { simple: true }).values();
    this.role = (await simple("SELECT current_user"))[0]![0]!;
    // A temporary slot is dropped when the connection ends, so it never retains WAL for a
    // consumer that is gone.
    const [created] = await simple(`CREATE_REPLICATION_SLOT ${this.slot} TEMPORARY LOGICAL kyber NOEXPORT_SNAPSHOT`);
    const start = parseLsn(created![1]!);
    this.#received = this.#flushed = start;
    const query = sql.unsafe(`START_REPLICATION SLOT ${this.slot} LOGICAL ${formatLsn(start)}`, [], { simple: true });
    // The statement settles only when the stream ends, which the stream itself reports.
    query.catch(() => {});
    const stream = (this.#stream = await query.writable());
    stream.on("data", (d: Buffer) => {
      // A message this client cannot read ends the stream, as a lost one: thrown into postgres.js's
      // reader, it would fail the statement by writing a Sync into the copy stream.
      try {
        this.#onCopy(d);
      } catch (e) {
        stream.destroy(e as Error);
      }
    });
    const lost = (e?: Error) => {
      if (this.#timer) clearInterval(this.#timer);
      if (this.#stopped) return;
      this.#stopped = true;
      void this.#sql?.end({ timeout: 0 });
      this.#events.lost(e ?? new Error("The replication connection closed"));
    };
    stream.on("error", (e: Error) => lost(e));
    stream.on("close", () => lost());
    // The server ended the copy (CopyDone), which leaves no close to come.
    stream.on("end", () => lost(new Error("The server ended the replication stream")));
    this.#timer = setInterval(() => this.#status(false), 10_000);
    this.#timer.unref();
  }

  #onCopy(data: Buffer): void {
    this.bytes += data.length + 5;
    const kind = data[0];
    if (kind === 0x6b /* k: keepalive: the end of the WAL, the server's clock, whether to reply */) {
      const end = data.readBigUInt64BE(1);
      const reply = data[17];
      // The plugin writes only at a commit, so at a keepalive everything up to its position is handled.
      if (end > this.#received) this.#received = end;
      if (this.#flushed < end) this.#flushed = end;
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
      this.#events.progress?.();
      return;
    }
    if (kind !== 0x77 /* w: XLogData: where it starts, where it ends, the server's clock, the data */) return;
    const end = data.readBigUInt64BE(9);
    if (end > this.#received) this.#received = end;
    this.#line(data.toString("utf8", 25));
    this.#events.progress?.();
  }

  /** Asks the server for a keepalive now, which says how far it has decoded. */
  requestPosition(): void {
    this.#status(true);
  }

  /**
   * kyber's output, one line per committed transaction that reached a subscription:
   * `H <xid> <end lsn> <sub>,<sub>…`; and `X <sub> <reason>` for a read set it refused.
   */
  #line(line: string): void {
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
    const stream = this.#stream;
    if (!stream || this.#stopped || stream.destroyed) return;
    const now = BigInt(Date.now()) * 1000n - PG_EPOCH_US;
    const b = Buffer.alloc(34);
    b[0] = 0x72; // r
    b.writeBigUInt64BE(this.#received, 1);
    b.writeBigUInt64BE(this.#flushed, 9);
    b.writeBigUInt64BE(this.#flushed, 17);
    b.writeBigInt64BE(now, 25);
    b[33] = reply ? 1 : 0;
    this.#reported = this.#flushed;
    stream.write(b);
  }

  async stop(): Promise<void> {
    this.#stopped = true;
    if (this.#timer) clearInterval(this.#timer);
    // The stream never ends on its own: the connection is closed under it, and its slot with it.
    await this.#sql?.end({ timeout: 0 });
  }
}
