import { Postgres, type LiveBatch, type LiveEvent, type LiveQuery } from "../src/index.ts";

/** Why the live tests skip on the test database: unless kyber is created in it and preloaded on its server. */
export async function liveSkip(url: string | undefined): Promise<string | false> {
  if (!url) return "KYBER_TEST_PG names no test database";
  const sql = new Postgres(url, { max: 1 });
  try {
    const installed = (await sql.query("select 1 from pg_extension where extname = 'kyber'")).length > 0;
    if (!installed) return "kyber is not created in the test database (CREATE EXTENSION kyber)";
    const [{ server }] = (await sql.query<{ server: string | null }>("select kyber.server() as server")) as [{ server: string | null }];
    return server === null ? "kyber is not preloaded on the test server (shared_preload_libraries = 'kyber')" : false;
  } finally {
    await sql.end();
  }
}

/** Drops a database with a kyber worker: its logical slot keeps DROP DATABASE out even WITH (FORCE). */
export async function dropWithWorker(admin: Postgres, name: string): Promise<void> {
  await admin.query("select pg_terminate_backend(pid) from pg_stat_activity where datname = $1 and backend_type = 'kyber worker'", [name]);
  for (let i = 0; i < 100 && (await admin.query("select 1 from pg_replication_slots where database = $1 and active", [name])).length > 0; i++) await sleep(50);
  await admin.query(`drop database if exists ${name} with (force)`);
}

/** Reads a live query's batches in the background, for a test to await one at a time. */
export class Reader<T> {
  readonly batches: LiveBatch<T>[] = [];
  #taken = 0;
  #wake: (() => void) | undefined;
  #error: unknown;
  readonly done: Promise<void>;

  /** Its first batch is the live query's first result, `initialData`, with no events; then a batch per delivery. */
  constructor(live: LiveQuery<T>) {
    this.batches.push({ events: [], value: live.initialData as T, txids: [], resynced: false });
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
export function apply<R>(rows: readonly R[], events: LiveEvent<R[]>[]): R[] {
  const out = [...rows];
  for (const e of events) {
    switch (e.kind) {
      case "added":
        out.splice(e.newIndex, 0, e.row);
        break;
      case "removed":
        out.splice(e.oldIndex, 1);
        break;
      case "changed":
        out.splice(e.oldIndex, 1);
        out.splice(e.newIndex, 0, e.row);
        break;
    }
  }
  return out;
}

export const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
