// Live queries in Effect SQL (`effect/sql`, Effect 4), on the `SqlClient` the Effect's context
// provides: `watch(sql\`…\`)` is a Stream of the statement's result, then of its result again after
// every commit that changes it. It is the one module of the package that imports `effect`, an
// optional peer dependency, so an app without Effect loads none of it.
//
// The live queries run as kybersql's own do (live.ts), through a `Link` made of Effect's client:
// every call of the protocol is a statement on Effect's pool, and the listener that waits in
// kyber.next holds one connection Effect reserves for it, so that a client that multiplexes its
// connections never queues a statement behind that wait. Those statements run with none of the
// caller's context: outside its transaction, and with no `CurrentTransformer` rewriting them.
//
// A live row is the row the statement returns awaited through Effect. Its values arrive as the
// server's text, and effect-values.ts makes each into what Effect's binary codec makes of it; its
// row then goes through the statement's own row transform (`transformResultNames`, `transformJson`).
// A parameter is the value Effect would bind: one Effect sends as a type (a number, a Date, a
// `sql.json()`) is made text by the server as Effect binds it, and cast to its type in the live
// query's text, where a string is the untyped literal Effect sends.
import { Cause, Effect, Exit, Fiber, Option, Scope, Stream } from "effect";
import { SqlClient, SqlError, Statement as SqlStatement } from "effect/sql";
import { castParameters, type Link, type PgClient, type PgHandle } from "./client.ts";
import { decoderFor } from "./effect-values.ts";
import { ConnectionError, PostgresError } from "./errors.ts";
import { type LiveBatch, LiveError, LiveManager, type LiveQuery, type Statement } from "./live.ts";
import { sessionSettings } from "./options.ts";
import type { PostgresQuery, StandardQueryV1, StandardTypedV1 } from "./standard.ts";
import { fromStandard, type Watchable } from "./statement.ts";

/**
 * A statement's result, then its result again after every commit that changes it, from any process:
 * a list of rows read as the same statement awaited through Effect reads them. It runs on the
 * `SqlClient` in the Effect's context, which must be @effect/sql-pg's, and ends, unsubscribing, when
 * the stream does. A query no commit can report (one that reads the clock) fails it with the reason.
 */
export function watch<A extends object>(statement: SqlStatement.Statement<A>): Stream.Stream<ReadonlyArray<A>, SqlError.SqlError, SqlClient.SqlClient>;
/** A Standard Query, such as a Reylo import, live: its output, then its output after every commit that changes it. */
export function watch<Q extends PostgresQuery>(query: Watchable<Q>, ...input: StandardQueryV1.InferArgs<Q>): Stream.Stream<StandardTypedV1.InferOutput<Q>, SqlError.SqlError, SqlClient.SqlClient>;
export function watch(statement: unknown, input?: unknown): Stream.Stream<unknown, SqlError.SqlError, SqlClient.SqlClient> {
  return Stream.unwrap(
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const client = pgClient(sql);
      if (Option.isSome(yield* Effect.serviceOption(sql.transactionService)))
        return yield* Effect.die(new TypeError("A live query follows what transactions commit, so it is watched outside sql.withTransaction, where nothing waits for it to end"));
      // The listener holds one of the pool's connections while the client has a live query, and every other statement needs another.
      const max = client.poolStats ? (yield* client.poolStats).max : Number.POSITIVE_INFINITY;
      if (max < 2) return yield* Effect.die(new TypeError(`A live query holds one of its client's connections while it runs, and this client has ${max}: give it maxConnections of 2 or more`));
      const live = isStatement(statement) ? yield* fromEffect(client, statement) : fromStandard(statement, input, undefined);
      const manager = managerOf(client);
      const opened = yield* Effect.acquireRelease(
        Effect.tryPromise({ try: (signal) => manager.subscribe(live, { signal }).then(open), catch: sqlError }),
        ({ handle }) => Effect.promise(() => handle.close()),
        { interruptible: true },
      );
      const changes = Stream.fromAsyncIterable({ [Symbol.asyncIterator]: () => opened.batches }, sqlError);
      return Stream.concat(
        Stream.succeed(opened.first),
        Stream.map(changes, (batch) => batch.value),
      );
    }),
  );
}

/** @effect/sql-pg's client, as this module reads it; Effect's `SqlClient` is assigned one by its layer. */
type Pg = SqlClient.SqlClient & {
  readonly config?: { readonly types?: unknown; readonly startupParameters?: Readonly<Record<string, string>>; readonly startupOptions?: string };
  readonly poolStats?: Effect.Effect<{ readonly max: number }>;
};

/** The SqlClient, where it is @effect/sql-pg's and its values are Effect's own; a defect otherwise, as a client the module cannot run on. */
function pgClient(sql: SqlClient.SqlClient): Pg {
  if (sql.driver !== "pg") throw new TypeError(`kybersql/effect runs live queries on @effect/sql-pg's client, and this SqlClient is ${JSON.stringify(sql.driver)}'s`);
  if ((sql as Pg).config?.types !== undefined)
    throw new TypeError("kybersql/effect reads a live query's values from the server's text, and a codec in this client's `types` reads the binary format: watch on a client made without `types`");
  return sql as Pg;
}

/** Whether a value is one of Effect's statements: compiled, run and transformed by its client. */
function isStatement(value: unknown): value is SqlStatement.Statement<object> {
  return typeof value === "object" && value !== null && typeof (value as { compile?: unknown }).compile === "function" && Effect.isEffect(value);
}

/**
 * An effect of Effect's statements, run with none of the caller's context: no transaction, no
 * transformer. Its fiber is in `running` until it ends, for whoever must stop it.
 */
function run<A>(effect: Effect.Effect<A, SqlError.SqlError, Scope.Scope> | Effect.Effect<A, SqlError.SqlError>, scope?: Scope.Scope, running?: Set<Fiber.Fiber<unknown, unknown>>): Promise<A> {
  const provided = scope ? Effect.provideService(effect as Effect.Effect<A, SqlError.SqlError, Scope.Scope>, Scope.Scope, scope) : (effect as Effect.Effect<A, SqlError.SqlError>);
  const fiber = Effect.runFork(provided);
  running?.add(fiber);
  return new Promise((resolve, reject) =>
    fiber.addObserver((exit) => {
      running?.delete(fiber);
      if (Exit.isSuccess(exit)) resolve(exit.value);
      else reject(toEngine(Cause.squash(exit.cause)));
    }),
  );
}

/** Effect's SqlError as the live queries' code reads one: a lost connection, or the server's error by its fields. */
function toEngine(e: unknown): unknown {
  if (!SqlError.isSqlError(e)) return e;
  const reason = e.reason;
  if (reason instanceof SqlError.ConnectionError) return new ConnectionError(reason.message, { cause: e, code: "CONNECTION_CLOSED" });
  const fields = reason.cause as { code?: unknown; message?: unknown; severity?: unknown; severityUnlocalized?: unknown; detail?: unknown; hint?: unknown } | undefined;
  if (typeof fields?.code !== "string") return Object.assign(new Error(reason.message, { cause: e }));
  const text = (v: unknown) => (typeof v === "string" ? v : undefined);
  const named = { C: fields.code, M: text(fields.message) ?? reason.message, S: text(fields.severity), V: text(fields.severityUnlocalized), D: text(fields.detail), H: text(fields.hint) };
  return new PostgresError(Object.fromEntries(Object.entries(named).filter(([, v]) => v !== undefined)) as Record<string, string>, { cause: e });
}

/** A value of the protocol's columns, every one of them text or a number, as its text. */
const asText = (v: unknown): string | null => (v === null || v === undefined ? null : typeof v === "string" ? v : typeof v === "object" ? JSON.stringify(v) : String(v));

/** postgres.js's query, as kybersql's `execute` takes one: a promise of its rows, as text. */
type PgQuery = ReturnType<PgHandle["unsafe"]>;

function query(rows: Promise<readonly (readonly unknown[])[]>): PgQuery {
  const result = rows.then((r) => Object.assign(r.map((row) => row.map(asText)), { columns: [], command: "", count: r.length }));
  const q = Object.assign(result, { values: () => q, parsers: () => q, cancel: async () => {} });
  return q as unknown as PgQuery;
}

const unsupported = (): never => {
  throw new Error("kybersql/effect runs one statement at a time");
};

/** A connection Effect reserved, and the scope that gives it back. */
interface Held {
  conn: { executeValues(sql: string, params: readonly unknown[]): Effect.Effect<readonly (readonly unknown[])[], SqlError.SqlError> };
  scope: Scope.Closeable;
}

async function reserve(sql: Pg): Promise<Held> {
  const scope = Effect.runSync(Scope.make());
  try {
    return { conn: (await run(sql.reserve, scope)) as unknown as Held["conn"], scope };
  } catch (e) {
    await Effect.runPromise(Scope.close(scope, Exit.void));
    throw e;
  }
}

function release(held: Held): Promise<void> {
  return Effect.runPromise(Scope.close(held.scope, Exit.void));
}

/** A handle whose statements run on `held`. */
function on(held: () => Promise<Held>, failed: (held: Held) => void = () => {}, running?: Set<Fiber.Fiber<unknown, unknown>>): PgHandle {
  return {
    unsafe: (text, args) =>
      query(
        held().then(async (h) => {
          try {
            return await run(h.conn.executeValues(text, args ?? []), undefined, running);
          } catch (e) {
            failed(h);
            throw e;
          }
        }),
      ),
    typed: (value) => value,
    batch: unsupported,
  };
}

/**
 * The listener's client: one connection Effect reserves, held from its first statement until `end`,
 * and reserved again after a statement on it fails, as postgres.js opens a client's one connection
 * again after it is lost. Its `parameters` are its session's zone and DateStyle, which a live query
 * runs under. Ended, it interrupts the kyber.next in flight, which Effect cancels on the server, as
 * postgres.js's client of one connection closes the connection under it, rather than holding the
 * connection through the rest of its wait.
 */
function listener(sql: Pg): PgClient {
  let held: Promise<Held> | undefined;
  let parameters: Record<string, string> = {};
  const running = new Set<Fiber.Fiber<unknown, unknown>>();
  const hold = () =>
    (held ??= (async () => {
      const h = await reserve(sql);
      try {
        const [row] = await run(h.conn.executeValues("select current_setting('TimeZone'), current_setting('DateStyle')", []));
        parameters = { TimeZone: String(row![0]), DateStyle: String(row![1]) };
        return h;
      } catch (e) {
        await release(h);
        throw e;
      }
    })().catch((e) => {
      held = undefined;
      throw e;
    }));
  const drop = (h: Held) => {
    void held?.then((current) => {
      if (current !== h) return;
      held = undefined;
      void release(h);
    });
  };
  const handle = on(hold, drop, running);
  return {
    ...handle,
    reserve: async () => {
      await hold();
      return { ...handle, release() {} };
    },
    begin: unsupported,
    end: async () => {
      const h = held;
      held = undefined;
      await Effect.runPromise(Effect.forEach([...running], Fiber.interrupt, { discard: true }));
      if (h) await h.then(release, () => {}).catch(() => {});
    },
    get parameters() {
      return parameters;
    },
    stats: { waiting: 0 },
  };
}

/** Effect's client as a kybersql `Link`: its pool, a connection reserved for a wait, and the listener. */
function linkOf(sql: Pg): Link {
  const pool: PgClient = {
    unsafe: (text, args) => query(run(sql.unsafe(text, args ?? []).values)),
    typed: (value) => value,
    batch: unsupported,
    reserve: async () => {
      const h = await reserve(sql);
      let done = false;
      return {
        ...on(async () => h),
        release() {
          if (!done) void release(h).catch(() => {});
          done = true;
        },
      };
    },
    begin: unsupported,
    end: async () => {},
    parameters: {},
    stats: { waiting: 0 },
  };
  const config = sql.config;
  const settings = { ...sessionSettings({ ...config?.startupParameters, ...(config?.startupOptions ? { options: config.startupOptions } : {}) }, {}), ...EXACT_FLOATS };
  return {
    sql: pool,
    session: () => settings,
    open: () => listener(sql),
    end: async () => {},
  };
}

/** A float's text that reads back as the same float, as Effect reads each from its bytes. */
const EXACT_FLOATS: Readonly<Record<string, string>> = { extra_float_digits: "1" };

/** One manager of live queries for each client, so that its live queries share a listener, and one subscription each per statement. */
const managers = new WeakMap<object, LiveManager>();

function managerOf(sql: Pg): LiveManager {
  // A client's copies (`withoutTransforms()`, `safe`) share its pool, and so its `reserve`.
  const key = sql.reserve;
  let manager = managers.get(key);
  if (!manager) managers.set(key, (manager = new LiveManager(linkOf(sql))));
  return manager;
}

/** A live query's first result and its reader of changes, both taken in one turn, so that no change falls between them. */
function open<T>(handle: LiveQuery<T>): { handle: LiveQuery<T>; first: T; batches: AsyncIterator<LiveBatch<T>> } {
  const data = handle.data;
  return { handle, first: (Array.isArray(data) ? [...data] : data) as T, batches: handle.batches()[Symbol.asyncIterator]() };
}

/**
 * Whether Effect binds a parameter as a type: all but a string, a null, and an array of those alone,
 * which it sends untyped, as text, for the server to type by where it stands.
 */
function typed(value: unknown): boolean {
  if (isParameter(value)) return value.oid !== 0;
  if (Array.isArray(value)) return value.some(typed);
  return !(value === null || value === undefined || typeof value === "string");
}

/** @effect/sql-pg's mark of a value it binds as the type it names, such as `sql.json()`'s. */
const PARAMETER = "~@effect/sql-pg/PgTypes/Parameter";

function isParameter(value: unknown): value is { readonly oid: number; readonly value: unknown } {
  return typeof value === "object" && value !== null && (value as Record<string, unknown>)[PARAMETER] === PARAMETER;
}

/** Effect's array of strings and nulls as it binds one, untyped: every element quoted. */
function arrayLiteral(values: readonly unknown[]): string {
  return `{${values.map((v) => (v === null || v === undefined ? "NULL" : `"${String(v).replace(/[\\"]/g, "\\$&")}"`)).join(",")}}`;
}

/**
 * One of Effect's statements as a live query: its text as Effect would send it, after any
 * `CurrentTransformer`, each parameter as text, and its rows decoded as Effect decodes them.
 */
function fromEffect(sql: Pg, given: SqlStatement.Statement<object>): Effect.Effect<Statement<object[]>, SqlError.SqlError> {
  return Effect.gen(function* () {
    const transform = yield* SqlStatement.CurrentTransformer;
    const statement = transform
      ? ((yield* Effect.withFiber((fiber) => Effect.useSpan("kybersql.watch", (span) => transform(given as SqlStatement.Statement<unknown>, sql, fiber, span)))) as SqlStatement.Statement<object>)
      : given;
    const [text, params] = statement.compile();
    const texts = params.map((p) => (typed(p) ? null : Array.isArray(p) ? arrayLiteral(p) : asText(isParameter(p) ? p.value : p)));
    const types: (string | undefined)[] = params.map(() => undefined);
    const bound = params.flatMap((p, i) => (typed(p) ? [i] : []));
    if (bound.length > 0) {
      // The server makes each typed parameter's text from what Effect binds, under the session's settings, and names the type Effect bound it as.
      const columns = bound.flatMap((_, j) => [`$${j + 1}::text`, `pg_catalog.pg_typeof($${j + 1})::text`]);
      const [row] = yield* Effect.provideService(sql.unsafe(`select ${columns.join(", ")}`, bound.map((i) => params[i])).values, SqlStatement.CurrentTransformer, undefined);
      bound.forEach((i, j) => {
        texts[i] = asText(row![2 * j]);
        types[i] = asText(row![2 * j + 1])!;
      });
    }
    const transformRows = (statement as { transformRows?: (rows: readonly object[]) => readonly object[] }).transformRows;
    return {
      text: castParameters(text, types),
      params: texts,
      decode: (rows, fields) => {
        const decoders = fields.map((f) => {
          const d = decoderFor(f.type);
          if (typeof d === "function") return d;
          throw new LiveError(`The live query's column ${JSON.stringify(f.name)} is of type ${d.refused}`);
        });
        const out = rows.map((row) => {
          const o: Record<string, unknown> = {};
          for (let i = 0; i < fields.length; i++) {
            const text = row[i];
            const value = text === null || text === undefined ? null : decoders[i]!(text);
            if (fields[i]!.name === "__proto__") Object.defineProperty(o, "__proto__", { value, enumerable: true, writable: true, configurable: true });
            else o[fields[i]!.name] = value;
          }
          return o;
        });
        return (transformRows ? [...transformRows(out)] : out) as object[];
      },
      rowwise: true,
      source: transformRows ?? decoderFor,
    };
  });
}

/** Why a live query failed, as Effect's SqlError: Effect's own where it came from Effect's client, else by the server's SQLSTATE as @effect/sql-pg classifies it. */
function sqlError(e: unknown): SqlError.SqlError {
  for (let x = e; x instanceof Error; x = x.cause) if (SqlError.isSqlError(x)) return x;
  const code = (e as { code?: unknown }).code;
  const message = e instanceof Error ? e.message : String(e);
  const props = { cause: e, message, operation: "watch" };
  return new SqlError.SqlError({ reason: typeof code === "string" && (e instanceof PostgresError || e instanceof LiveError) ? classify(code, (e as { constraint?: string }).constraint, props) : new SqlError.UnknownError(props) });
}

/** A SQLSTATE's class of error, as @effect/sql-pg classifies the server's errors. */
function classify(code: string, constraint: string | undefined, props: { cause: unknown; message: string; operation: string }): SqlError.SqlErrorReason {
  if (code.startsWith("08")) return new SqlError.ConnectionError(props);
  if (code.startsWith("28")) return new SqlError.AuthenticationError(props);
  if (code === "42501") return new SqlError.AuthorizationError(props);
  if (code.startsWith("42")) return new SqlError.SqlSyntaxError(props);
  if (code === "23505") return new SqlError.UniqueViolation({ ...props, constraint: constraint?.trim() || "unknown" });
  if (code.startsWith("23")) return new SqlError.ConstraintError(props);
  if (code === "40P01") return new SqlError.DeadlockError(props);
  if (code === "40001") return new SqlError.SerializationError(props);
  if (code === "55P03") return new SqlError.LockTimeoutError(props);
  if (code === "57014") return new SqlError.StatementTimeoutError(props);
  return new SqlError.UnknownError(props);
}
