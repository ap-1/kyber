// The connections an identity's statements run on (Postgres.as), when they carry no signal. Each statement goes out in one batch behind the statement that sets its role and settings, and the session is put back right behind it, whatever its outcome (LANE_RESET): the batch is one implicit transaction, so what its COMMIT runs still runs as the identity, and the reset comes once it has ended. A lane is a connection reserved from the pool, whose statements go to it alone and in the order they are sent, so many of these pairs are pipelined on it, one caller's behind another's, where a connection of its own for each statement would wait out the reset's round trip before the next could start.
//
// Pipelined, a statement is on its way before the reset in front of it has answered. So a reset that took marks its session last (MARK), and the statement that sets an identity (As.marked) takes the mark first, refusing to run where it is not held: behind a reset that failed part way, every statement already sent fails before anything of its own has run, and goes again on another lane. A lane whose reset failed is closed, not given back to the pool.
//
// Lanes share the pool's connections with every other statement: at most half of them, opened as statements wait on the ones open; one with nothing to do goes back after a moment; and while anything else waits for a connection, every lane takes no new statement and goes back once its own are done, so that what waits gets its turn in the pool's queue before the next lane does.
import { type As, control, LANE_RESET, MARK, notReset, type PgClient, type PgHandle, UNMARK } from "./client.ts";
import { translate } from "./errors.ts";

type Reserved = PgHandle & { release(): void };

/** How long a lane with nothing to do waits for the next statement before it goes back to the pool. */
const IDLE_MS = 5;
/** How many more lanes a statement refused for a session that was not put back is sent on, before one of its own. */
const RETRIES = 3;

interface Lane {
  readonly h: Reserved;
  /** Its callers' statements not yet done, and the resets sent behind them not yet answered. */
  busy: number;
  /** Takes no new statement, and goes back once nothing is busy on it. */
  leaving: boolean;
  /** Its session may not be as a reset left it: it is closed rather than given back. */
  broken: boolean;
  /** Given back, or being. */
  gone: boolean;
  idle: ReturnType<typeof setTimeout> | undefined;
}

export class Lanes {
  readonly #sql: PgClient;
  readonly #cap: number;
  readonly #open: Lane[] = [];
  readonly #opening = new Set<Promise<Lane>>();
  /** Lanes reserved or being reserved, and not yet given back. */
  #held = 0;
  #ending = false;
  #ended?: () => void;

  constructor(sql: PgClient, max: number) {
    this.#sql = sql;
    this.#cap = Math.max(1, Math.floor(max / 2));
  }

  /** Runs `go` on a lane, with `as` setting the identity there: the statement sets it once the session's mark is taken, and the reset follows it. Refused on lane after lane, it runs through `alone`, on a connection of its own. */
  async run<T>(as: As, go: (h: PgHandle, as: As) => Promise<T>, alone: () => Promise<T>): Promise<T> {
    for (let tries = 0; ; tries++) {
      if (tries > RETRIES) return alone();
      const lane = await this.#pick();
      let refused = false;
      const sent = (set: Promise<unknown>) => {
        // Settles ahead of the statement it was sent with, in the same batch: the flag is set before the caller hears.
        set.catch((e) => {
          if (!notReset(e)) return;
          refused = true;
          this.#break(lane);
        });
        this.#reset(lane);
      };
      try {
        return await go(lane.h, { ...as, text: as.marked, sent });
      } catch (e) {
        // Refused for the session it was sent on, it never ran: it goes again.
        if (!refused) throw e;
      } finally {
        this.#done(lane);
      }
    }
  }

  /** Gives every lane back once its statements are done. */
  end(): Promise<void> {
    this.#ending = true;
    for (const lane of [...this.#open]) this.#leave(lane);
    return this.#held ? new Promise((resolve) => (this.#ended = resolve)) : Promise.resolve();
  }

  /** The open lane with the least to do, or a new one while every open one is busy and there is room for one; busy with the caller's statement. */
  #pick(): Lane | Promise<Lane> {
    if (this.#crowded()) for (const lane of [...this.#open]) this.#leave(lane);
    let best: Lane | undefined;
    for (const lane of this.#open) if (!best || lane.busy < best.busy) best = lane;
    if ((!best || best.busy > 0) && this.#open.length + this.#opening.size < this.#cap) return this.#lease();
    if (best) {
      best.busy++;
      if (best.idle) clearTimeout(best.idle), (best.idle = undefined);
      return best;
    }
    // Every lane there is room for is being opened.
    const again = () => this.#pick();
    return Promise.race(this.#opening).then(again, again);
  }

  /** Whether anything else waits for one of the pool's connections. */
  #crowded(): boolean {
    return this.#sql.stats.waiting > this.#opening.size;
  }

  #lease(): Promise<Lane> {
    this.#held++;
    const opening = this.#sql.reserve().then(
      (h) => {
        const lane: Lane = { h, busy: 1, leaving: false, broken: false, gone: false, idle: undefined };
        this.#open.push(lane);
        // Unmarked, the statements sent behind it are refused, and go again.
        control(h, MARK).catch(() => this.#break(lane));
        return lane;
      },
      (e) => {
        this.#gone();
        throw translate(e);
      },
    );
    this.#opening.add(opening);
    const opened = () => void this.#opening.delete(opening);
    opening.then(opened, opened);
    return opening;
  }

  #reset(lane: Lane): void {
    lane.busy++;
    control(lane.h, LANE_RESET).then(
      () => this.#done(lane),
      () => {
        this.#break(lane);
        this.#done(lane);
      },
    );
  }

  #done(lane: Lane): void {
    if (--lane.busy > 0) return;
    if (lane.leaving || this.#ending || this.#crowded()) return this.#leave(lane);
    lane.idle = setTimeout(() => {
      lane.idle = undefined;
      if (lane.busy === 0) this.#leave(lane);
    }, IDLE_MS);
    lane.idle.unref?.();
  }

  #break(lane: Lane): void {
    lane.broken = true;
    this.#leave(lane);
  }

  #leave(lane: Lane): void {
    if (!lane.leaving) {
      lane.leaving = true;
      const i = this.#open.indexOf(lane);
      if (i >= 0) this.#open.splice(i, 1);
      if (lane.idle) clearTimeout(lane.idle), (lane.idle = undefined);
    }
    if (lane.busy === 0 && !lane.gone) {
      lane.gone = true;
      void this.#giveBack(lane);
    }
  }

  /** Gives a lane's connection back to the pool without its mark, or, where its session may not be as a reset left it, closes it: left in a transaction, postgres.js closes it on release. */
  async #giveBack(lane: Lane): Promise<void> {
    const clean = !lane.broken && (await control(lane.h, UNMARK).then(() => true, () => false));
    if (!clean) await control(lane.h, "begin").catch(() => {});
    lane.h.release();
    this.#gone();
  }

  #gone(): void {
    if (--this.#held === 0 && this.#ended) this.#ended();
  }
}
