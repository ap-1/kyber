// Reads on read replicas, with read-your-writes (`replicas` in the options). A read goes to a
// replica only once that replica has replayed every commit the primary had made visible when the
// read was issued, by any client: the read asks the primary for its position, then sends the
// replica, in one round trip on a connection of its own, a wait for that position, a check of the
// replica's timeline, and the statement. A replica that has not got there within a moment, or that
// cannot answer, leaves the read to the primary, which is only slower.
//
// What goes where is decided by the statement's text alone (`readOnly`): a statement that may
// write, or leave something on its session, goes to the primary. One that writes anyway (through
// a function) is refused by the replica as read-only, before it has done anything, and runs on the
// primary instead, once.
import { bare, execute, leadingWord, type Link, type PgHandle, writes } from "./client.ts";
import { ConnectionError } from "./errors.ts";

/** How long a replica may take to replay the primary's position before the read runs on the primary instead, in whole milliseconds: at least 1, since `WAIT`'s TIMEOUT rounds half a millisecond or less to 0, which waits for ever. */
const WAIT_MS = 50;
/** How long a replica that could not be reached is passed over. */
const SKIP_MS = 5000;
/** How long a read waits for a connection of a replica's before it runs on the primary, and the replica is passed over as one not reached. */
const RESERVE_MS = 1000;
/** From this `server_version_num`, a replica waits for a position with `WAIT FOR LSN`; before it, a loop polls the replica's replay position. */
const WAITS_FROM = 190000;

/** The words a statement that only reads starts with. */
const READS = new Set(["select", "with", "values", "table", "show"]);
/**
 * What a reading statement can do beyond reading, which a replica would do on its own session or
 * refuse with an error that is not the replica's fault: take an advisory lock, set a setting, notify,
 * use a sequence, lock rows, or create a table (SELECT INTO).
 */
const BEYOND_READING = /pg_(?:try_)?advisory|set_config|pg_notify|nextval|setval|currval|lastval|\binto\b|\bfor\s+(?:update|share|no\s+key\s+update|key\s+share)\b/i;

/**
 * Whether a statement's text says it only reads: it starts with SELECT, WITH, VALUES, TABLE or SHOW,
 * and nothing in it outside comments and string literals may write or leave something on the
 * session. Errs toward the primary.
 */
export function readOnly(text: string): boolean {
  if (!READS.has(leadingWord(text))) return false;
  if (writes(text)) return false;
  return !BEYOND_READING.test(bare(text));
}

/** A WAL position, `X/XXXXXXXX` as Postgres prints it, as a number; undefined where the text is not one. */
export function parseLsn(text: string): bigint | undefined {
  const m = /^([0-9A-Fa-f]{1,8})\/([0-9A-Fa-f]{1,8})$/.exec(text);
  return m ? (BigInt(`0x${m[1]}`) << 32n) | BigInt(`0x${m[2]}`) : undefined;
}

/** A WAL position as Postgres reads it: made from a number alone, so that it can go into a statement's text. */
export function formatLsn(lsn: bigint): string {
  return `${(lsn >> 32n).toString(16).toUpperCase()}/${(lsn & 0xffffffffn).toString(16).toUpperCase().padStart(8, "0")}`;
}

/** The size of a WAL page's short header, and of the long one that starts each segment. */
const SHORT_HEADER = 24n;
const LONG_HEADER = 40n;

/**
 * The end of the last record inserted, from `pg_current_wal_insert_lsn()`, which is where the next
 * one goes. Where that is the start of a page, it is past the page's header, and replay stops short
 * of it until another record arrives, which on a quiet primary may be never: the header is taken off.
 */
export function lastRecordEnd(insert: bigint, segmentSize: bigint, blockSize: bigint): bigint {
  const inSegment = insert % segmentSize;
  // A segment's first page has the long header.
  if (inSegment < blockSize) return inSegment === LONG_HEADER ? insert - LONG_HEADER : insert;
  return insert % blockSize === SHORT_HEADER ? insert - SHORT_HEADER : insert;
}

/** Where the primary was: the end of its last record inserted, and its timeline. */
export interface Position {
  readonly lsn: bigint;
  readonly timeline: number;
}

/** A replica's pool, its version once known, and until when it is passed over. */
export interface Replica {
  readonly link: Link;
  version?: number;
  skipUntil: number;
}

/** Whether a replica's error is the replica's and not the statement's, so that the statement runs on the primary instead: refused as read-only, a recovery conflict, the server shutting down or starting, or a connection lost. */
export function replicaFault(e: unknown): boolean {
  if (e instanceof ConnectionError) return true;
  const code = (e as { code?: unknown }).code;
  return code === "25006" || code === "40001" || code === "57P01" || code === "57P03" || code === "57P04";
}

/** The replicas of a primary: which to read on next, and the primary's position for a read. */
export class Replicas {
  readonly #primary: Link;
  readonly replicas: readonly Replica[];
  #next = 0;
  /** The ask for the primary's position on its way, and the one reads issued since then wait for. */
  #asking: Promise<Position | undefined> | undefined;
  #queued: Promise<Position | undefined> | undefined;
  /** The primary's WAL segment and page sizes, read with its first position. */
  #sizes: { segment: bigint; block: bigint } | undefined;

  constructor(primary: Link, replicas: readonly Link[]) {
    this.#primary = primary;
    this.replicas = replicas.map((link) => ({ link, skipUntil: 0 }));
  }

  /** The next replica in turn not being passed over; none where every one is. */
  pick(): Replica | undefined {
    const now = performance.now();
    for (let i = 0; i < this.replicas.length; i++) {
      const r = this.replicas[this.#next++ % this.replicas.length]!;
      if (r.skipUntil <= now) return r;
    }
    return undefined;
  }

  /** Passes over a replica that could not be reached, for a few seconds. */
  skip(r: Replica): void {
    r.skipUntil = performance.now() + SKIP_MS;
  }

  /**
   * The primary's position for a read issued now: from an ask that starts after this call, never one
   * already on its way, which may have been answered before a commit this read must see. Reads issued
   * while one is on its way share the next ask, which starts once that one is back. Undefined where
   * the primary did not say, and the read runs there.
   */
  position(): Promise<Position | undefined> {
    if (this.#asking === undefined) return this.#start();
    return (this.#queued ??= this.#asking.then(() => {
      this.#queued = undefined;
      return this.#start();
    }));
  }

  #start(): Promise<Position | undefined> {
    const p = this.#ask();
    this.#asking = p;
    const clear = () => {
      if (this.#asking === p) this.#asking = undefined;
    };
    p.then(clear, clear);
    return p;
  }

  async #ask(): Promise<Position | undefined> {
    const sizes = this.#sizes;
    // pg_current_wal_lsn() and the flush position are where WAL has been written, which under synchronous_commit = off can be behind a commit already visible: the insert position is past every one.
    const text = sizes
      ? "select pg_current_wal_insert_lsn()::text, pg_walfile_name(pg_current_wal_insert_lsn())"
      : "select pg_current_wal_insert_lsn()::text, pg_walfile_name(pg_current_wal_insert_lsn()), (select setting from pg_settings where name = 'wal_segment_size'), current_setting('wal_block_size')";
    try {
      const { rows } = await execute(this.#primary.sql, text, [], true);
      const row = rows[0];
      const lsn = row?.[0] ? parseLsn(row[0]) : undefined;
      // A WAL file's name starts with its timeline, eight hex digits.
      const timeline = row?.[1] && /^[0-9A-F]{24}$/.test(row[1]) ? Number.parseInt(row[1].slice(0, 8), 16) : undefined;
      if (lsn === undefined || timeline === undefined) return undefined;
      const known = sizes ?? sizesOf(row![2], row![3]);
      if (!known) return undefined;
      this.#sizes = known;
      return { lsn: lastRecordEnd(lsn, known.segment, known.block), timeline };
    } catch {
      // The read on the primary meets whatever this was.
      return undefined;
    }
  }

  end(): Promise<unknown> {
    return Promise.all(this.replicas.map((r) => r.link.end()));
  }
}

function sizesOf(segment: string | null | undefined, block: string | null | undefined): { segment: bigint; block: bigint } | undefined {
  if (!segment || !block || !/^\d+$/.test(segment) || !/^\d+$/.test(block)) return undefined;
  const s = BigInt(segment);
  const b = BigInt(block);
  return s > 0n && b > 0n ? { segment: s, block: b } : undefined;
}

/**
 * Reserves a connection of a replica's, within RESERVE_MS: rejects where the replica cannot be
 * reached, or the signal aborts, and resolves undefined where it took too long. A connection that
 * comes after that goes back at once.
 */
export function reserveReplica(r: Replica, signal: AbortSignal | undefined): Promise<(PgHandle & { release(): void }) | undefined> {
  return new Promise((resolve, reject) => {
    let done = false;
    const finish = () => {
      done = true;
      clearTimeout(timer);
      signal?.removeEventListener("abort", abort);
    };
    const abort = () => {
      if (done) return;
      finish();
      reject(signal!.reason);
    };
    const timer = setTimeout(() => {
      if (done) return;
      finish();
      resolve(undefined);
    }, RESERVE_MS);
    signal?.addEventListener("abort", abort, { once: true });
    r.link.sql.reserve().then(
      (h) => {
        if (done) return h.release();
        finish();
        resolve(h);
      },
      (e) => {
        if (done) return;
        finish();
        reject(e);
      },
    );
  });
}

/**
 * Sends, on a replica's reserved connection, what says whether a statement sent right behind it may
 * be answered there: on Postgres 19 and later a wait of up to WAIT_MS for the position, then a check
 * that the replica is on the primary's timeline or a later one; before 19, a loop polling the replay
 * position for as long, then both checks in one statement. Each goes outside any transaction, in its
 * own Sync, ahead of the statement, in the same round trip. The version is learned once per replica, on its first read.
 * Resolves once they are sent, with whether they passed, which never rejects.
 */
export async function checkReplica(r: Replica, h: PgHandle, position: Position): Promise<{ readonly ok: Promise<boolean> }> {
  if (r.version === undefined) {
    const v = Number((await execute(h, "show server_version_num", [])).rows[0]?.[0]);
    if (!Number.isInteger(v)) throw new TypeError("The replica did not say its version");
    r.version = v;
  }
  const lsn = formatLsn(position.lsn);
  // The timeline of a replica's last restartpoint, which any role may read: after a switch it may still be the old one for a while, which only sends reads to the primary.
  const timeline = `select timeline_id >= ${position.timeline} from pg_control_checkpoint()`;
  if (r.version >= WAITS_FROM) {
    const wait = execute(h, `WAIT FOR LSN '${lsn}' WITH (TIMEOUT '${WAIT_MS}ms', NO_THROW)`, []);
    const tl = execute(h, timeline, []);
    return { ok: Promise.all([wait, tl]).then(([w, t]) => w.rows[0]?.[0] === "success" && t.rows[0]?.[0] === "t", no) };
  }
  // Before 19 the wait is a loop in the replica's own backend, polling its replay position every millisecond for up to WAIT_MS.
  const poll = execute(h, `do $$ declare until timestamptz := clock_timestamp() + interval '${WAIT_MS} milliseconds'; begin while pg_last_wal_replay_lsn() < '${lsn}'::pg_lsn and clock_timestamp() < until loop perform pg_sleep(0.001); end loop; end $$`, []);
  const reached = execute(h, `select pg_last_wal_replay_lsn() >= '${lsn}'::pg_lsn and timeline_id >= ${position.timeline} from pg_control_checkpoint()`, []);
  return { ok: Promise.all([poll, reached]).then(([, x]) => x.rows[0]?.[0] === "t", no) };
}

/** A check that failed: the statement behind it fails or is answered too, and whatever it was, the primary answers instead. */
const no = () => false;
