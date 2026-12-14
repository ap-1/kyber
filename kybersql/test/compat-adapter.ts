// kybersql's tests with every live query sent through the postgres.js-compatible `sql`:
//
//   KYBER_TEST_PG=<url> node --import ./test/compat-adapter.ts --test --test-force-exit --test-concurrency=1 'test/**/*.test.ts'
//
// A test file's import of reference/index.ts gets this module instead, whose `Postgres` is the class with
// `watch()`, its identities' included, made by `postgres(url, { types: exact })` beside it. Every
// other statement, the ones a test checks a live query's rows against among them, runs on the class.
// Its import of node:test gets compat-departures.ts, which runs as a todo each test that expects the
// class's own reading of a value, where the compatible `sql` reads it otherwise on purpose.
import { registerHooks } from "node:module";
import { exact, type Identity, type LiveQuery, postgres } from "../src/index.ts";
import { Postgres as Base, type PostgresOptions as Options, type Queryable } from "./reference/index.ts";
import { DECODED } from "./reference/options.ts";

export * from "./reference/index.ts";

const SELF = import.meta.url;
const INDEX = new URL("./reference/index.ts", SELF).href;
const TESTS = new URL("./", SELF).href;
const DEPARTURES = new URL("./compat-departures.ts", SELF).href;

registerHooks({
  resolve(specifier, context, next) {
    const from = context.parentURL;
    const test = !!from && from !== SELF && from !== DEPARTURES && from.startsWith(TESTS);
    if (test && specifier === "node:test") return next(DEPARTURES, context);
    const r = next(specifier, context);
    return r.url === INDEX && test ? { ...r, url: SELF } : r;
  },
});

type Compat = ReturnType<typeof postgres>;

/** The class's options as the factory takes them. */
function compatOptions(o: Options): Parameters<typeof postgres>[1] {
  // What the class pins on every connection for its decoders, so that a session of the compatible `sql` is the session a test's statements on the class run in: a live query takes the session's.
  const connection = { ...DECODED, ...o.connection, ...(o.applicationName ? { application_name: o.applicationName } : {}) };
  const out: Record<string, unknown> = { types: exact, onnotice: () => {}, connection };
  if (o.host !== undefined) out.host = o.host;
  if (o.port !== undefined) out.port = o.port;
  if (o.user !== undefined) out.user = o.user;
  if (o.password !== undefined) out.password = o.password;
  if (o.database !== undefined) out.database = o.database;
  if (o.ssl !== undefined) out.ssl = o.ssl === "disable" ? false : o.ssl;
  if (o.max !== undefined) out.max = o.max;
  if (o.watchUrl !== undefined) out.watchUrl = o.watchUrl;
  if (o.replicas !== undefined) out.replicas = o.replicas;
  if (o.prepare !== undefined) out.prepare = o.prepare;
  return out as Parameters<typeof postgres>[1];
}

/** A live query of the class's, through the compatible `sql`: SQL text with its parameters, or a Standard Query. */
function watchThrough(sql: Compat, q: unknown, input: unknown, options: unknown): Promise<LiveQuery<unknown>> {
  if (typeof q === "string") return sql.unsafe(q, (input ?? []) as never).watch(options as never) as Promise<LiveQuery<unknown>>;
  return (sql.watch as (...a: unknown[]) => Promise<LiveQuery<unknown>>)(q, input, options);
}

/** What only the class takes, which it refuses or reads in its own way: left to it. */
const theClass = (q: unknown, input: unknown, options: unknown) =>
  (typeof q !== "string" && (q === null || typeof q !== "object" || !("~standard" in q))) ||
  (typeof q === "string" && input !== undefined && !Array.isArray(input)) ||
  (options !== null && typeof options === "object" && "as" in options);

/** The class, its live queries made by the compatible `sql`, which is made at the first. */
export class Postgres extends Base {
  readonly #make: () => Compat;
  #sql: Compat | undefined;
  constructor(url?: string | Options, options: Options = {}) {
    super(url as string, options);
    if (typeof url === "object") [url, options] = [undefined, url];
    const at = url;
    const o = compatOptions(options);
    this.#make = () => (this.#sql ??= at === undefined ? postgres(o) : postgres(at, o));
  }
  override query(q: unknown, input?: unknown, options?: any): Promise<any> {
    return super.query(q as string, input as never, options);
  }
  override watch(q: unknown, input?: unknown, options?: any): Promise<any> {
    if (theClass(q, input, options)) return super.watch(q as string, input as never, options);
    return watchThrough(this.#make(), q, input, options);
  }
  override transaction<T>(fn: Parameters<Base["transaction"]>[0], options?: Parameters<Base["transaction"]>[1]): Promise<T> {
    return super.transaction(fn as never, options) as Promise<T>;
  }
  override as(identity: Identity): Queryable {
    const scope = super.as(identity);
    const make = this.#make;
    return new Proxy(scope, {
      get(target, key) {
        if (key === "watch")
          return (q: unknown, input?: unknown, options?: any) => (theClass(q, input, options) ? target.watch(q as string, input as never, options) : watchThrough(make().as(identity), q, input, options));
        const v = Reflect.get(target, key, target);
        return typeof v === "function" ? v.bind(target) : v;
      },
    });
  }
  override async end(): Promise<void> {
    await this.#sql?.end();
    await super.end();
  }
}
