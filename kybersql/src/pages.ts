import { LiveError, type LiveQuery, type LiveStatus, type SyncOptions } from "./live.ts";

export interface PageRequest<R> {
  /** The last row of the original window, before live edits. Undefined at the start. */
  after: R | undefined;
  limit: number;
  /** Pass these to watch(), including when watching a Standard Query. */
  watch: { signal: AbortSignal; onValue(rows: readonly R[]): void; onError(error: unknown): void };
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
    if (options.onError) options.onError(error);
    else process.emitWarning(String(error));
  }
  function check() {
    if (failure !== undefined) throw failure;
    if (closing || current?.status === "closed") throw new LiveError("The live pages are closed");
  }
  function publish(rows: readonly R[]) {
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
  async function install(cursor: R | undefined, n: number) {
    check();
    if (!Number.isSafeInteger(n)) throw new RangeError("The window limit is too large");
    const previous = current;
    let next: LiveQuery<R[], true> | undefined;
    try {
      next = await open({
        after: cursor, limit: n,
        watch: {
          signal: controller.signal,
          onValue(rows) {
            if (next && current === next && !moving && !closing) publish(rows);
          },
          onError(error) {
            if (next && current === next) fail(error);
          },
        },
      });
      check();
      // Freeze the old window BEFORE asking for this barrier. Even when joining a shared
      // subscription on a standby, the new window must cover all commits already shown.
      if (previous) await next.sync();
      check();
      if (next.data.length > n) throw new LiveError("The page query returned more rows than its limit");
    } catch (error) {
      await next?.close();
      moving = undefined;
      if (previous && !closing) publish(previous.data);
      throw error;
    }
    current = next;
    after = cursor;
    limit = n;
    boundary = next.initialData[n - 1];
    moving = undefined;
    if (previous) {
      publish(next.data);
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
      if (current === page && !pending) return;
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
