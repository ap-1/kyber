import { Postgres, type LiveBatch, type LiveEvent, type LiveQuery } from "../src/index.ts";

/**
 * Where live queries can rerun on the test database: in the client where kyber is created in it,
 * and inside the server too where it is also preloaded. With neither, why the live tests skip.
 */
export async function liveModes(url: string | undefined): Promise<{ modes: ("client" | "server")[]; skip: string | false }> {
  if (!url) return { modes: [], skip: "KYBER_TEST_PG names no test database" };
  const sql = new Postgres(url, { max: 1 });
  try {
    const installed = (await sql.unsafe("select 1 from pg_extension where extname = 'kyber'")).length > 0;
    if (!installed) return { modes: [], skip: "kyber is not created in the test database (CREATE EXTENSION kyber)" };
    const [{ server }] = (await sql.unsafe<{ server: string | null }[]>("select kyber.server() as server")) as [{ server: string | null }];
    await allowClientPlugin(sql);
    return { modes: server === null ? ["client"] : ["client", "server"], skip: false };
  } finally {
    await sql.end();
  }
}

/**
 * In the client, a replication connection loads the plugin, which output_plugin_libraries must list
 * where it exists. Set for this database alone: the worker's tests in databases of their own run on
 * a default install's value.
 */
export async function allowClientPlugin(sql: Postgres): Promise<void> {
  const [row] = (await sql.unsafe<{ list: string | null; db: string }[]>("select current_setting('output_plugin_libraries', true) as list, current_database() as db")) as [{ list: string | null; db: string }];
  if (row.list === null || /\bkyber\b/.test(row.list)) return;
  await sql.unsafe(`alter database "${row.db}" set output_plugin_libraries = 'pgoutput', 'test_decoding', 'kyber'`);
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
