// Reads on read replicas, with read-your-writes (`replicas` in the options). A read goes to a
// replica only once that replica has replayed every commit the primary had made visible when the
// read was issued, by any client: the read asks the primary for its position, then sends the
// replica, in one round trip on a connection of its own, a wait for that position, a check of the
// replica's timeline, and the statement. A replica that has not got there within a moment, or that
// cannot answer, leaves the read to the primary, which is only slower.
//
// What goes where is decided by the statement's text alone (`readOnly`): a statement that may
// write, leave something on its session, or act on or describe the server it runs on, goes to the
// primary. One that writes anyway (through a function) is refused by the replica as read-only,
// before it has done anything, and runs on the primary instead, once.
//
// A replica is read on only while it is proven a standby of this primary (the same system identifier, which its role must be able to read), in
// recovery, on the primary's timeline: each URL must reach one such server per connection, not a
// pooler that hands one connection's transactions to several.
import { bare, execute, leadingWord, type Link, type PgHandle, statementsIn, writes } from "./client.ts";
import { ConnectionError } from "./errors.ts";

/** How long a replica may take to replay the primary's position before the read runs on the primary instead, in whole milliseconds: at least 1, since `WAIT`'s TIMEOUT rounds half a millisecond or less to 0, which waits for ever. */
const WAIT_MS = 50;
/** How long a replica that could not be reached, or is not following the primary, is passed over. */
const SKIP_MS = 5000;
/** How long past WAIT_MS a replica's checks may take to answer before the read runs on the primary and the replica is passed over. */
const ANSWER_MS = 1000;
/** How long a read waits for a connection of a replica's before it runs on the primary: a replica busy with as many reads as its pool holds, which is not passed over for it. */
const RESERVE_MS = 1000;
/** From this `server_version_num`, a replica waits for a position with `WAIT FOR LSN`; before it, a loop polls the replica's replay position. */
const WAITS_FROM = 190000;

/** The words a statement that only reads starts with. SHOW is not among them: it reads the settings of the server it runs on. */
const READS = new Set(["select", "with", "values", "table"]);
/**
 * What a reading statement can do beyond reading the database's data, which a replica would do on
 * itself or its own session, answer for itself, or refuse with an error that is not the replica's
 * fault:
 * - anything named `pg_`: the server's functions and views, which act on the server (advisory locks,
 *   `pg_terminate_backend`, `pg_reload_conf`, replication slots, `pg_notify`) or describe it
 *   (`pg_is_in_recovery`, `pg_stat_activity`, `pg_current_wal_lsn`);
 * - a setting set, or `random()`'s seed: `set_config`, `setseed`;
 * - a sequence used, or its `last_value` read, which a standby shows up to 32 ahead;
 * - dblink, which acts on another server;
 * - rows locked, or a table created (SELECT INTO).
 *
 * A setting that says which kind of server a session is on (`in_hot_standby`, a transaction's read
 * only state) is named in a literal, which `bare` takes out, so the text itself is searched for it.
 */
const BEYOND_READING = /\bpg_\w|\bset_config\b|\bsetseed\b|\bnextval\b|\bsetval\b|\bcurrval\b|\blastval\b|\blast_value\b(?!\s*\()|\bdblink|\binto\b|\bfor\s+(?:update|share|no\s+key\s+update|key\s+share)\b/i;
const SERVER_KIND = /\b(?:in_hot_standby|transaction_read_only|default_transaction_read_only)\b/i;

/**
 * Whether a statement's text says it only reads: it is one statement, it starts with SELECT, WITH,
 * VALUES or TABLE, and nothing in it outside comments and string literals may write, leave something
 * on the session, or act on or describe the server. Errs toward the primary. A text of several
 * statements, which the simple protocol runs (`sql.unsafe`), goes to the primary whatever the first
 * one is.
 */
export function readOnly(text: string): boolean {
  if (!READS.has(leadingWord(text))) return false;
  if (writes(text) || SERVER_KIND.test(text)) return false;
  if (statementsIn(text).length > 1) return false;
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

/** Where the primary was: the end of its last record inserted, its timeline, and its system identifier, null where its role may not read it. */
export interface Position {
  readonly lsn: bigint;
  readonly timeline: number;
  readonly system: string | null;
}

/** A replica's pool, which of its connections, its version and system identifier once known, and until when it is passed over. */
export interface Replica {
  readonly link: Link;
  /** Its place in the client's `replicas`. */
  readonly index: number;
  version?: number | undefined;
  /** Its `system_identifier`, or null where its role may not read it. */
  system?: string | null | undefined;
  skipUntil: number;
}

/** Errors a replica gives a statement the primary would run: refused as read-only, a recovery conflict, a table it may not read in recovery (unlogged) or does not have (a temporary one, which lives on a primary's session), a function that needs a primary. */
const REPLICA_ERRORS = new Set(["25006", "40001", "0A000", "55000", "42P01"]);
/** Errors that say a replica is going away or not there yet: shutting down, starting up, or a connection lost. */
const REPLICA_GONE = new Set(["57P01", "57P02", "57P03", "57P04"]);

/**
 * Whether a replica's error is the replica's and not the statement's, so that the statement runs on the primary instead.
 * A deadlock (40P01) is the replica's only where recovery raised it: a statement that waits for a lock while it holds a
 * buffer pin replay is waiting for. Its routine says so, which unlike its message is the same in every language.
 */
export function replicaFault(e: unknown): boolean {
  const { code, routine } = e as { code?: unknown; routine?: unknown };
  return replicaGone(e) || REPLICA_ERRORS.has(code as string) || (code === "40P01" && routine === "CheckRecoveryConflictDeadlock");
}

/**
 * A function the checks call that this server will not run, for good: refused to the role (42501), not supported on
 * this host (0A000: Aurora's `pg_last_wal_replay_lsn()`), or not in this configuration (55000: Aurora's
 * `pg_current_wal_insert_lsn()` without logical replication). No read can go to a replica until that changes.
 */
const refused = (e: unknown) => ["42501", "0A000", "55000"].includes((e as { code?: unknown }).code as string);
const grant = (e: unknown, functions: string) => ((e as { code?: unknown }).code === "42501" ? ` The role needs EXECUTE on ${functions}` : "");

/** Whether a replica's error says the replica cannot be read on for now, so that it is passed over. */
export function replicaGone(e: unknown): boolean {
  return e instanceof ConnectionError || REPLICA_GONE.has((e as { code?: unknown }).code as string);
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

  /** The primary's system identifier, read with its first position. */
  #system: string | null | undefined;
  /** What has been warned of already, so that each is said once: a replica by its place, the primary as -1. */
  readonly #warned = new Set<string>();

  constructor(primary: Link, replicas: readonly Link[]) {
    this.#primary = primary;
    this.replicas = replicas.map((link, index) => ({ link, index, skipUntil: 0 }));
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

  /** Passes over a replica that could not be reached, or is not following the primary, for a few seconds; what it is is learned again after. */
  skip(r: Replica): void {
    r.skipUntil = performance.now() + SKIP_MS;
    r.version = undefined;
    r.system = undefined;
  }

  /** Passes over, for good, a replica that is not proven a standby of this primary, and says why once. */
  disown(r: Replica, why: string): void {
    r.skipUntil = Number.POSITIVE_INFINITY;
    this.warn(`disown ${r.index}`, `replicas[${r.index}] ${why}: no read goes to it`);
  }

  /** A warning, once for each key. */
  warn(key: string, message: string): void {
    if (this.#warned.has(key)) return;
    this.#warned.add(key);
    process.emitWarning(message, "KyberWarning");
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
    if (this.#system === undefined) this.#system = await systemOf(this.#primary.sql);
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
      return { lsn: lastRecordEnd(lsn, known.segment, known.block), timeline, system: this.#system ?? null };
    } catch (e) {
      // The read on the primary meets whatever this was. A role refused the position reads only there, and is told so.
      if (refused(e)) this.warn("position", `the primary refused its WAL position (${(e as Error).message}): every read runs on the primary.${grant(e, "pg_current_wal_insert_lsn() and pg_walfile_name()")}`);
      return undefined;
    }
  }

  end(): Promise<unknown> {
    return Promise.all(this.replicas.map((r) => r.link.end()));
  }
}

/** A server's system identifier: null where the role may not read it (`pg_control_system()` is granted to `PUBLIC` unless revoked), undefined where it could not be read now. */
async function systemOf(h: PgHandle): Promise<string | null | undefined> {
  try {
    return (await execute(h, "select system_identifier::text from pg_control_system()", [], true)).rows[0]?.[0] ?? null;
  } catch (e) {
    return (e as { code?: unknown }).code === "42501" ? null : undefined;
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

/** What a replica's checks said: it has the position; it has not, within WAIT_MS; or it is not following the primary (another timeline, out of recovery, another system), or the role may not run them, and is passed over. */
export type Verdict = "ok" | "behind" | "off";

/**
 * Learns, once per replica and again after it was passed over, its version and system identifier,
 * within ANSWER_MS: undefined where it did not answer in time. "off" where it is not proven a
 * standby of this primary: another cluster's, or one whose system identifier, or the primary's,
 * the role may not read.
 */
export async function learnReplica(replicas: Replicas, r: Replica, h: PgHandle, position: Position): Promise<"ok" | "off" | undefined> {
  if (r.version === undefined) {
    const v = await within(execute(h, "show server_version_num", []));
    if (!v) return undefined;
    const n = Number(v.rows[0]?.[0]);
    if (!Number.isInteger(n)) throw new TypeError("The replica did not say its version");
    r.version = n;
  }
  if (r.system === undefined) {
    const system = await within(systemOf(h));
    if (system === undefined) return undefined;
    r.system = system;
  }
  // A server whose cluster cannot be proven is never read on: a standby of another cluster passes every other check once it is further along.
  if (position.system === null || r.system === null) {
    const whose = position.system === null ? "the primary's" : "its";
    replicas.disown(r, `cannot be proven a standby of the primary, since ${whose} system identifier cannot be read. The role needs EXECUTE on pg_control_system() on the primary and the replica`);
    return "off";
  }
  if (r.system !== position.system) {
    replicas.disown(r, `is not a standby of the primary (its system identifier is ${r.system}, the primary's ${position.system})`);
    return "off";
  }
  return "ok";
}

/** A promise's value, or undefined where it takes longer than `ms`. */
function within<T>(p: Promise<T>, ms = ANSWER_MS): Promise<T | undefined> {
  let timer: ReturnType<typeof setTimeout>;
  const late = new Promise<undefined>((resolve) => (timer = setTimeout(() => resolve(undefined), ms)));
  return Promise.race([p.finally(() => clearTimeout(timer)), late]);
}

/**
 * Sends, on a replica's reserved connection, what says whether a statement sent right behind it may
 * be answered there: on Postgres 19 and later a wait of up to WAIT_MS for the position, which answers
 * that a server out of recovery is not in recovery; before 19, a loop polling the replay position for
 * as long, then a check that the server is in recovery and has replayed it. Then a check that the
 * replica is on the primary's timeline. Each goes outside any transaction, in its own Sync, ahead of
 * the statement, in the same round trip. Its verdict is what they said, or "off" where they did not
 * answer within WAIT_MS and ANSWER_MS, and never rejects. The version must be known (learnReplica).
 *
 * Before 19 the loop holds a snapshot while it polls, which can hold back the replay of a cleanup
 * record that conflicts with it, for WAIT_MS at most; WAIT FOR LSN holds none.
 */
export function checkReplica(replicas: Replicas, r: Replica, h: PgHandle, position: Position): { readonly verdict: Promise<Verdict> } {
  const lsn = formatLsn(position.lsn);
  // The timeline of a replica's last restartpoint, which PUBLIC may read unless it is revoked, and the one its WAL receiver is on, which only a role with pg_read_all_stats may (null for any other, and with no receiver).
  // After a switch, the restartpoint's may still be the old one for a while, which only sends reads to the primary. Where the replica follows the new timeline of a standby promoted while this primary
  // still runs, the receiver's is the new one: without it, such a replica passes, replaying past this primary's position on another history.
  const timeline = execute(h, `select timeline_id = ${position.timeline} and coalesce((select received_tli from pg_stat_wal_receiver), ${position.timeline}) = ${position.timeline} from pg_control_checkpoint()`, []).then(
    (x) => x.rows[0]?.[0] === "t",
  );
  let reached: Promise<boolean>;
  if (r.version! >= WAITS_FROM) {
    reached = execute(h, `WAIT FOR LSN '${lsn}' WITH (TIMEOUT '${WAIT_MS}ms', NO_THROW)`, []).then((w) => {
      const status = w.rows[0]?.[0];
      if (status === "not in recovery") throw new Error(status);
      return status === "success";
    });
  } else {
    const poll = execute(h, `do $$ declare until timestamptz := clock_timestamp() + interval '${WAIT_MS} milliseconds'; begin while pg_last_wal_replay_lsn() < '${lsn}'::pg_lsn and clock_timestamp() < until loop perform pg_sleep(0.001); end loop; end $$`, []);
    const check = execute(h, `select pg_is_in_recovery(), pg_last_wal_replay_lsn() >= '${lsn}'::pg_lsn`, []);
    reached = Promise.all([poll, check]).then(([, x]) => {
      if (x.rows[0]?.[0] !== "t") throw new Error("not in recovery");
      return x.rows[0]?.[1] === "t";
    });
  }
  const verdict = Promise.all([reached, timeline]).then(
    ([at, same]): Verdict => (!same ? "off" : at ? "ok" : "behind"),
    (e: unknown): Verdict => {
      // A role refused a function the checks call: passed over, and told so once.
      if (refused(e)) replicas.warn(`refused ${r.index}`, `replicas[${r.index}] refused its checks (${(e as Error).message}): its reads run on the primary.${grant(e, "pg_control_checkpoint(), and before Postgres 19 on pg_last_wal_replay_lsn() and pg_is_in_recovery()")}`);
      return (e instanceof Error && e.message === "not in recovery") || replicaGone(e) || refused(e) ? "off" : "behind";
    },
  );
  return { verdict: within(verdict, WAIT_MS + ANSWER_MS).then((v) => v ?? "off") };
}
