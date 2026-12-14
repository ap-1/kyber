import { type As, asText, type Cancel, type Field, leadingWord, type Parsers, type PgHandle, type PgQuery, refuse, type Result, result, rethrow, type Typed, UNKNOWN, UNNAMED } from "../../src/client.ts";
import { translate } from "../../src/errors.ts";
import { decoderFor } from "../../src/values.ts";

/**
 * Runs one statement on a postgres.js handle: every parameter text (or null) the server reads as
 * the parameter's type, every value back as text. Given `naming`, it is a caller's statement, named
 * and cached on each connection by its text unless the client says `prepare: false`; without it
 * (the catalog's, and every live query's call) it is unnamed, as libpq's PQexecParams sends one:
 * Parse, Bind, Describe, Execute and Sync in one round trip, never cached on the connection.
 *
 * `shared` says `h` is the pool, shared by every caller: a statement that begins a transaction
 * there is refused before it is sent, whatever the pool's size, since the statements behind it on
 * that connection would run inside it.
 */
export function execute(h: PgHandle, statement: string, params: readonly (string | null)[], shared = false, cancel?: Cancel, naming?: Naming, as?: As): Promise<Result> {
  const refusal = refuse(statement, shared);
  if (refusal) return Promise.reject(refusal);
  const args = new Array<unknown>(params.length);
  for (let i = 0; i < params.length; i++) args[i] = h.typed(params[i], UNKNOWN);
  let q: PgQuery;
  try {
    q = h.unsafe(statement, args, naming ? NAMED : UNNAMED).values().parsers(asText);
    if (as) behind(h, as, q);
  } catch (e) {
    return Promise.reject(translate(e));
  }
  // postgres.js's query is a Promise subclass, which `await` would resolve through one more job: then() is one hop.
  const failed = cancel ? cancelled(q, cancel) : rethrow;
  return q.then(result<(string | null)[]>, naming ? (e) => (runsAgain(e, statement, naming) ? (cancel?.signal.aborted ? Promise.reject(cancel.signal.reason) : execute(h, statement, params, shared, cancel, undefined, as)) : failed(e)) : failed);
}

/**
 * Runs one statement as `execute` does, its rows as postgres.js builds them: objects whose values
 * kybersql's parsers decoded. A column named `__proto__` is an own property there (postgres.js
 * defines it), and of two columns with one name the last wins. A column of a type the database
 * created is its text, for the caller to decode. Given `typed`, each column of a name it knows is
 * read by that column's decoder instead, and any other is its text.
 */
export function executeRows<T>(h: PgHandle, statement: string, params: readonly (string | null)[], shared: boolean, done: (r: Rows) => T | PromiseLike<T>, typed?: Typed, cancel?: Cancel, naming?: Naming, as?: As): Promise<T> {
  const refusal = refuse(statement, shared);
  if (refusal) return Promise.reject(refusal);
  const args = new Array<unknown>(params.length);
  for (let i = 0; i < params.length; i++) args[i] = h.typed(params[i], UNKNOWN);
  let q: PgQuery;
  try {
    q = h.unsafe(statement, args, naming ? NAMED : UNNAMED).parsers(typed ? typed.parsers : asValues);
    if (as) behind(h, as, q);
  } catch (e) {
    return Promise.reject(translate(e));
  }
  // `done` takes the rows in the same job that reads them: one hop fewer than a then() of its own.
  const failed = cancel ? cancelled(q, cancel) : rethrow;
  return q.then(
    (r) => done(result<Record<string, unknown>>(r)),
    naming ? (e) => (runsAgain(e, statement, naming) ? (cancel?.signal.aborted ? Promise.reject(cancel.signal.reason) : executeRows(h, statement, params, shared, done, typed, cancel, undefined, as)) : failed(e)) : failed,
  );
}

/**
 * Sends `q` behind the identity's role and settings, in one batch: outside a transaction one implicit
 * transaction, whose end ends them. A role refused fails the statement with the refusal, and it does
 * not run. What the statement leaves on the session is taken back by SESSION_RESET, which its caller
 * sends on the same connection right behind it.
 */
function behind(h: PgHandle, as: As, q: PgQuery): void {
  const set = h.unsafe(as.text, as.params.map((p) => h.typed(p, UNKNOWN)), NAMED).values().parsers(asText);
  // The batch rejects as its queries do, each with its own error.
  h.batch([set, q]).catch(() => {});
  as.sent?.(set);
}

/** Where a named statement runs, which says whether it can run again, and the texts its client no longer names. */
export interface Naming {
  readonly where: "pool" | "alone" | "transaction";
  /** How many connections the client may open. */
  readonly max: number;
  readonly unnamed: Set<string>;
}

/** The most texts a client remembers it no longer names. */
const UNNAMED_TEXTS = 1000;

/**
 * Whether a named statement whose plan the server refused can run again, unnamed. The server refuses
 * the cached plan (0A000, from RevalidateCachedQuery) before the statement executes, and postgres.js
 * reports the error in the cases it does not retry: it describes the statement again and compares
 * the columns' types alone, so a column renamed is no change to it; and every statement pipelined
 * behind the first to fail finds the entry stale.
 *
 * It runs again once, unnamed, which no cached plan can refuse, so nothing with effects can run twice:
 * - an error with a `where` came from a statement nested in the one sent, which may have run for a
 *   while, committing in a procedure or calling out of the database, and stands;
 * - a statement that begins CALL, DO or EXECUTE can run others of its own, and stands, whatever the error says;
 * - in a transaction the error stands, since the server has aborted it;
 * - on a pool of one connection the error stands, since statements behind this one may have run,
 *   and running it after them would change their order.
 *
 * postgres.js keeps the entry a rename left, whose every run the server would refuse on that
 * connection, and gives no way to drop one: so the client names that text no more, on any of its
 * connections, until it has forgotten a thousand others.
 */
function runsAgain(e: unknown, statement: string, naming: Naming): boolean {
  const { routine, where } = e as { routine?: string; where?: string };
  if (routine !== "RevalidateCachedQuery" || where || naming.where === "transaction") return false;
  const word = leadingWord(statement);
  if (word === "call" || word === "do" || word === "execute") return false;
  if (naming.unnamed.size >= UNNAMED_TEXTS) naming.unnamed.clear();
  naming.unnamed.add(statement);
  return naming.where === "alone" || naming.max > 1;
}

/**
 * Cancels a query when its signal aborts: on its way, it is never sent; running, the server is asked
 * to stop it. A cancel request names a backend, not a statement, so whoever sends one must hold the
 * connection for it alone (`Postgres.query` does; in a transaction the statements are the caller's).
 * Returns what its rejection goes through: the signal's reason in place of the error cancelling it
 * gives, so that the caller sees what it asked for, once the statement has stopped.
 */
function cancelled(q: PgQuery, cancel: Cancel): (e: unknown) => never {
  const { signal } = cancel;
  const abort = () => void (cancel.request = q.cancel().catch(() => {}));
  signal.addEventListener("abort", abort, { once: true });
  const done = () => signal.removeEventListener("abort", abort);
  q.then(done, done);
  return (e) => {
    if (signal.aborted && (e as { code?: string }).code === "57014") throw signal.reason;
    throw translate(e);
  };
}

/** A statement's rows as `executeRows` gives them to `done`. */
export interface Rows {
  fields: Field[];
  rows: Record<string, unknown>[];
  command: string;
  count: number | null;
}

/**
 * A statement in the extended protocol, named where the client prepares (postgres.js names one only
 * where its pool's option and the statement's both say so), and one never named; postgres.js copies
 * the options it is given.
 */
const NAMED = { prepare: true, simple: false };

/**
 * kybersql's value for each column's type (values.ts). `bool`, `int2`, `int4` and `oid` keep the
 * client's parser, whose value is kybersql's, since postgres.js reads those from the bytes, without
 * making the text. A column of a type with no decoder of its own is its text.
 */
const asValues: Parsers = (c) => {
  if (c.type === 16 || c.type === 21 || c.type === 23 || c.type === 26) return c.parser;
  const d = decoderFor(c.type);
  return (d as { identity?: boolean }).identity ? null : d;
};
