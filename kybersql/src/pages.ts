import { LiveError, type LiveQuery, type LiveStatus, type SyncOptions } from "./live.ts";

export interface PageRequest<R> {
  /** The last row of the original window, before live edits. Undefined at the start. */
  after: R | undefined;
  limit: number;
  /** Pass to watch() so close() can cancel a page still opening. */
  watch: { signal: AbortSignal };
}

export interface LivePages<R> extends AsyncDisposable {
  readonly data: readonly R[];
  readonly limit: number;
  readonly status: LiveStatus;
  /** Replace this window with the next one. False when the current window is short. */
  nextPage(): Promise<boolean>;
  /** Widen this window by one page, subject to the server's ordinary result limits. */
  loadMore(): Promise<boolean>;
  sync(options?: SyncOptions): Promise<void>;
  awaitTxId(txid: string | bigint, options?: SyncOptions): Promise<void>;
  close(): Promise<void>;
}

/**
 * One live window at a time. Open a fresh watch of the same totally ordered statement,
 * strictly after the supplied row, with the requested limit. Never concatenate watches:
 * even adjacent pages of one plan can reflect different commits.
 */
export async function watchPages<R extends object>(
  pageSize: number,
  open: (request: PageRequest<R>) => Promise<LiveQuery<R[], true>>,
  options: { signal?: AbortSignal; onValue?(rows: readonly R[]): void; onError?(error: unknown): void } = {},
): Promise<LivePages<R>> {
  if (!Number.isSafeInteger(pageSize) || pageSize <= 0) throw new RangeError("pageSize must be a positive safe integer");
  const controller = new AbortController();
  let current: LiveQuery<R[], true> | undefined;
  let data: readonly R[] = [];
  let after: R | undefined;
  let boundary: R | undefined;
  let limit = pageSize;
  let pending: Promise<boolean> | undefined;
  let moving: "grow" | "advance" | undefined;
  let failure: unknown;
  let closing: Promise<void> | undefined;

  function close(): Promise<void> {
    if (!closing) {
      options.signal?.removeEventListener("abort", abort);
      closing = Promise.allSettled([pending, current?.close()]).then(() => {});
      controller.abort();
    }
    return closing;
  }
  function abort() { void close(); }
  function fail(error: unknown) {
    if (closing) return;
    failure = error;
    void close();
    if (!options.onError) process.emitWarning(String(error));
    else void Promise.resolve().then(() => options.onError!(error)).catch(e => process.emitWarning(String(e)));
  }
  function check() {
    if (failure !== undefined) throw failure;
    if (closing || current?.status === "closed") throw new LiveError("The live pages are closed");
  }
  function publish(rows: readonly R[], replaced = false) {
    if (rows.length > limit) return fail(new LiveError("The page query returned more rows than its limit"));
    if (!replaced && data.length === rows.length && data.every((row, i) => row === rows[i])) return;
    data = rows.slice();
    // A short first result has no continuation yet. Remember the first full one.
    if (!boundary && rows.length === limit) boundary = rows[limit - 1];
    try {
      const result = options.onValue?.(data);
      if (result !== undefined) void Promise.resolve(result).catch(fail);
    } catch (error) {
      fail(error);
    }
  }
  // sync() or a failed switch may already have published a newer value than a queued
  // batch. Read the watch itself, never replay that batch over a later snapshot.
  async function follow(page: LiveQuery<R[], true>) {
    try {
      for await (const _ of page.batches()) {
        if (closing || current !== page) return;
        if (!moving) publish(page.data);
      }
    } catch (error) {
      if (!closing && current === page) fail(error);
    }
  }
  async function install(cursor: R | undefined, n: number) {
    check();
    if (!Number.isSafeInteger(n)) throw new RangeError("The window limit is too large");
    const previous = current;
    let next: LiveQuery<R[], true> | undefined;
    try {
      next = await open({ after: cursor, limit: n, watch: { signal: controller.signal } });
      check();
      if (next === previous) throw new LiveError("Each page needs a new watch");
      // Freeze the old window BEFORE asking for this barrier. Even when joining a shared
      // subscription on a standby, the new window must cover all commits already shown.
      if (previous) await next.sync();
      check();
      if (next.data.length > n) throw new LiveError("The page query returned more rows than its limit");
    } catch (error) {
      if (next !== previous) await next?.close();
      moving = undefined;
      if (previous && !closing) publish(previous.data);
      throw error;
    }
    current = next;
    after = cursor;
    limit = n;
    boundary = next.initialData[n - 1] ?? next.data[n - 1];
    moving = undefined;
    void follow(next);
    if (previous) {
      publish(next.data, true);
      await previous.close();
      check();
    } else data = next.data.slice();
    return true;
  }
  function move(kind: "grow" | "advance"): Promise<boolean> {
    try { check(); } catch (error) { return Promise.reject(error); }
    if (pending) return kind === moving ? pending : Promise.reject(new LiveError("A page change is in progress"));
    if (kind === "advance" && !boundary) return Promise.resolve(false);
    moving = kind;
    pending = Promise.resolve().then(() => kind === "advance" ? install(boundary, pageSize) : install(after, limit + pageSize))
      .finally(() => { pending = undefined; moving = undefined; });
    return pending;
  }
  async function wait(action: (page: LiveQuery<R[], true>) => Promise<void>): Promise<void> {
    for (;;) {
      check();
      if (pending) {
        await pending;
        continue;
      }
      const page = current!;
      try {
        await action(page);
      } catch (error) {
        if (page === current) throw error;
      }
      check();
      if (current === page && !pending) {
        publish(page.data);
        check();
        return;
      }
    }
  }

  if (options.signal?.aborted) throw options.signal.reason;
  options.signal?.addEventListener("abort", abort, { once: true });
  try {
    await install(undefined, pageSize);
  } catch (error) {
    await close();
    throw error;
  }
  return {
    get data() { return data; },
    get limit() { return limit; },
    get status() { return failure !== undefined ? "error" : closing ? "closed" : moving ? "connecting" : current!.status; },
    nextPage: () => move("advance"),
    loadMore: () => move("grow"),
    sync: options => wait(page => page.sync(options)),
    awaitTxId: (id, options) => wait(page => page.awaitTxId(id, options)),
    close,
    [Symbol.asyncDispose]: close,
  };
}
