// Identities (`as()`), and putting a session back after one: what the `Postgres` class and the
// postgres.js-compatible `sql` (compat.ts) share.
import { type As, as as identityAs, control, type PgHandle, SESSION_RESET } from "./client.ts";

/**
 * Whom statements run as: a role the client's own may `SET ROLE` to, and settings for it
 * (`{ "request.jwt.claims": … }`), so that row-level security filters each as that user's own.
 */
export interface Identity {
  role?: string;
  settings?: Record<string, string>;
}

/**
 * The settings that change the text of a value this client decodes (values.ts), so that a value
 * would read as another, or as its text: DateStyle (dates and timestamps), IntervalStyle
 * (intervals), extra_float_digits (a float's digits, below 1 fewer than it holds), and
 * client_encoding (every value, read as UTF-8). bytea_output is not among them: both of its forms
 * are read. TimeZone is not either: a timestamptz is read as the instant its offset says.
 */
const DECODING = new Set(["datestyle", "intervalstyle", "extra_float_digits", "client_encoding"]);

/** An identity as set_config's names and values, refused where it is not one; undefined where it sets nothing. */
export function identityOf(identity: unknown): As | undefined {
  if (identity === null || typeof identity !== "object") throw new TypeError("as() takes an identity: { role, settings }");
  const { role, settings, ...rest } = identity as Identity;
  const extra = Object.keys(rest);
  if (extra.length) throw new TypeError(`An identity has a role and settings, not ${extra.join(", ")}`);
  if (role !== undefined && (typeof role !== "string" || role === "")) throw new TypeError("An identity's role is a role's name");
  const names: string[] = [];
  const values: string[] = [];
  if (role !== undefined) names.push("role"), values.push(role);
  for (const [name, value] of Object.entries(settings ?? {})) {
    if (typeof value !== "string") throw new TypeError(`An identity's setting ${name} is text, not ${typeof value}`);
    if (name.toLowerCase() === "role" || name.toLowerCase() === "session_authorization") throw new TypeError(`An identity's role is its role, not the setting ${name}`);
    if (DECODING.has(name.toLowerCase())) throw new TypeError(`An identity cannot set ${name}, which changes the text this client reads a value from`);
    names.push(name);
    values.push(value);
  }
  return names.length ? identityAs(names, values) : undefined;
}

/**
 * Gives a reserved connection back closed: left in a transaction, postgres.js closes it on release.
 * `cancels` is how many cancel requests may still reach it, each of which can stop one BEGIN.
 */
export async function close(h: PgHandle & { release(): void }, cancels = 0): Promise<void> {
  for (let i = 0; i <= cancels; i++) if (await control(h, "begin").then(() => true, () => false)) break;
  h.release();
}

/** A promise's outcome, and when it came: rejecting never. */
export function settled(p: Promise<unknown>): Promise<{ ok: boolean; at: number }> {
  return p.then(
    () => ({ ok: true, at: performance.now() }),
    () => ({ ok: false, at: performance.now() }),
  );
}

/**
 * Waits for a reset sent behind a statement as an identity, and sends it again where it did not
 * take: it failed (a cancel can land on it, since a cancel names the backend), or something of the
 * statement's ran on the connection after it (a refused plan's rerun). A connection whose session
 * could not be put back is not given back to the pool as it is: it is left in a transaction, which
 * postgres.js closes on release.
 */
export async function putBack(h: PgHandle, reset: Promise<{ ok: boolean; at: number }>, after: number): Promise<void> {
  const first = await reset;
  if (first.ok && first.at >= after) return;
  for (let i = 0; i < 2; i++) if ((await settled(control(h, SESSION_RESET))).ok) return;
  await control(h, "begin").catch(() => {});
}
