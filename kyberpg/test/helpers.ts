import type { LiveBatch, LiveEvent, LiveQuery } from "../src/index.ts";

/** Reads a live query's batches in the background, for a test to await one at a time. */
export class Reader<T> {
  readonly batches: LiveBatch<T>[] = [];
  #taken = 0;
  #wake: (() => void) | undefined;
  #error: unknown;
  readonly done: Promise<void>;

  constructor(live: LiveQuery<T>) {
    this.done = (async () => {
      try {
        for await (const b of live.batches()) {
          this.batches.push(b);
          this.#wake?.();
        }
      } catch (e) {
        this.#error = e;
        this.#wake?.();
      }
    })();
  }

  /** The next batch not yet taken, within `ms`. */
  async next(ms = 5000): Promise<LiveBatch<T>> {
    const deadline = Date.now() + ms;
    while (this.batches.length <= this.#taken) {
      if (this.#error !== undefined) throw this.#error;
      const left = deadline - Date.now();
      if (left <= 0) throw new Error(`No batch within ${ms} ms`);
      await new Promise<void>((r) => {
        this.#wake = r;
        setTimeout(r, Math.min(left, 50));
      });
    }
    return this.batches[this.#taken++]!;
  }

  /** Asserts no batch arrives within `ms`. */
  async none(ms = 300): Promise<void> {
    await new Promise((r) => setTimeout(r, ms));
    if (this.batches.length > this.#taken) throw new Error(`Unexpected batch: ${JSON.stringify(this.batches[this.#taken], replacer)}`);
  }

  /** Every batch not yet taken. */
  drain(): LiveBatch<T>[] {
    const out = this.batches.slice(this.#taken);
    this.#taken = this.batches.length;
    return out;
  }

  get error(): unknown {
    return this.#error;
  }
}

export const replacer = (_: string, v: unknown) => (typeof v === "bigint" ? `${v}n` : v);

/** Applies a list's events in order, as a consumer would. */
export function apply<R>(rows: R[], events: LiveEvent<R[]>[]): R[] {
  const out = [...rows];
  for (const e of events) {
    switch (e.kind) {
      case "snapshot":
        out.splice(0, out.length, ...e.rows);
        break;
      case "added":
        out.splice(e.index, 0, e.row);
        break;
      case "removed":
        out.splice(e.index, 1);
        break;
      case "changed":
        out.splice(e.from, 1);
        out.splice(e.index, 0, e.row);
        break;
    }
  }
  return out;
}

export const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
