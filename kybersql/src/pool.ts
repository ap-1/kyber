// The connections behind one `sql`: opened as statements need them, up to `max`. A statement goes
// to an idle connection, or a new one while there are fewer than `max`, or else is pipelined onto
// the connection with the fewest statements waiting. A transaction reserves a connection for
// itself until it ends.
import { Connection, type ConnectionOptions } from "./connection.ts";

export class Pool {
  readonly options: ConnectionOptions;
  readonly max: number;
  #all: Connection[] = [];
  #opening = 0;
  #reserved = new Set<Connection>();
  #waiters: (() => void)[] = [];
  #ended = false;

  constructor(options: ConnectionOptions, max: number) {
    this.options = options;
    this.max = Math.max(1, max);
  }

  get size(): number {
    return this.#all.length;
  }

  async #open(): Promise<Connection> {
    this.#opening++;
    try {
      const c = await new Connection(this.options).connect();
      if (this.#ended) {
        await c.close();
        throw new Error("The pool has ended");
      }
      this.#all.push(c);
      c.onClose(() => {
        this.#all = this.#all.filter((x) => x !== c);
        this.#reserved.delete(c);
        this.#wake();
      });
      return c;
    } finally {
      this.#opening--;
    }
  }

  #wake(): void {
    for (const w of this.#waiters.splice(0)) w();
  }

  /** A connection to send one statement on, shared with other statements. */
  async shared(): Promise<Connection> {
    for (;;) {
      if (this.#ended) throw new Error("The pool has ended");
      let best: Connection | undefined;
      for (const c of this.#all) {
        if (this.#reserved.has(c) || c.closed) continue;
        if (!best || c.pending < best.pending) best = c;
      }
      if (best && best.pending === 0) return best;
      if (this.#all.length + this.#opening < this.max) return this.#open();
      if (best) return best;
      await new Promise<void>((r) => this.#waiters.push(r));
    }
  }

  /** A connection for this caller alone, until `release`. */
  async reserve(): Promise<Connection> {
    for (;;) {
      if (this.#ended) throw new Error("The pool has ended");
      const idle = this.#all.find((c) => !this.#reserved.has(c) && !c.closed && c.pending === 0);
      if (idle) {
        this.#reserved.add(idle);
        return idle;
      }
      if (this.#all.length + this.#opening < this.max) {
        const c = await this.#open();
        this.#reserved.add(c);
        return c;
      }
      // Wait for a statement to finish or a reservation to end, then look again.
      await new Promise<void>((r) => {
        this.#waiters.push(r);
        setTimeout(r, 5).unref();
      });
    }
  }

  release(c: Connection): void {
    this.#reserved.delete(c);
    this.#wake();
  }

  async end(): Promise<void> {
    this.#ended = true;
    this.#wake();
    await Promise.all(this.#all.map((c) => c.close()));
  }
}
