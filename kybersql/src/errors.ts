// The errors kybersql rejects with: what the server reported (`PostgresError`), and a connection
// that could not be opened or was lost (`ConnectionError`). postgres.js, which kybersql sends its
// statements through, reports both in shapes of its own; `translate` gives each kybersql's.
import postgres from "postgres";

/** A connection that failed or closed: every statement still waiting on it fails with this. */
export class ConnectionError extends Error {
  override name = "ConnectionError";
  /** postgres.js's code for it, such as `CONNECT_TIMEOUT` or `CONNECTION_CLOSED`, or the system's (`ECONNREFUSED`). */
  readonly code: string | undefined;
  constructor(message: string, options?: { cause?: unknown; code?: string | undefined }) {
    super(message, options?.cause === undefined ? undefined : { cause: options.cause });
    this.code = options?.code;
  }
}

/**
 * An error the server reported, with its SQLSTATE `code` and the rest of its fields under
 * postgres.js's names (`table_name`, `constraint_name`). It is postgres.js's `PostgresError`, which
 * the compatible `sql` rejects with, extended with shorter names for four of them, and `instanceof`
 * holds both ways: a `PostgresError` of either is an instance of each. Unlike postgres.js's, it never
 * carries the statement's values (`query`, `parameters`).
 */
export class PostgresError extends postgres.PostgresError {
  /** Made here, rather than by postgres.js: `translate` gives postgres.js's errors this shape. */
  readonly #ours = true;
  /** The fields by their one-letter codes in the protocol (`M` the message, `C` the code). */
  constructor(fields: Record<string, string>, options?: { cause?: unknown }) {
    const named: Record<string, string> = {};
    for (const [code, value] of Object.entries(fields)) if (FIELDS[code] && code !== "M") named[FIELDS[code]] = value;
    super({ ...named, message: fields.M ?? "unknown error", code: fields.C ?? "", severity: fields.V ?? fields.S ?? "ERROR" } as never);
    if (options?.cause !== undefined) Object.defineProperty(this, "cause", { value: options.cause, writable: true, configurable: true });
  }
  /** A `PostgresError` of postgres.js's is one of this too, so code written for either catches both. */
  static override [Symbol.hasInstance](x: unknown): boolean {
    return x instanceof postgres.PostgresError;
  }
  /** Whether `e` was made here rather than by postgres.js. */
  static ours(e: unknown): boolean {
    return typeof e === "object" && e !== null && #ours in e;
  }
  get schema(): string | undefined {
    return this.schema_name;
  }
  get table(): string | undefined {
    return this.table_name;
  }
  get column(): string | undefined {
    return this.column_name;
  }
  get constraint(): string | undefined {
    return this.constraint_name;
  }
}

/** postgres.js's name for each field of an ErrorResponse or NoticeResponse, by its one-letter code. */
const FIELDS: Readonly<Record<string, string>> = {
  S: "severity_local",
  V: "severity",
  C: "code",
  M: "message",
  D: "detail",
  H: "hint",
  P: "position",
  p: "internal_position",
  q: "internal_query",
  W: "where",
  s: "schema_name",
  t: "table_name",
  c: "column_name",
  d: "data_type_name",
  n: "constraint_name",
  F: "file",
  L: "line",
  R: "routine",
};

/** A notice or error's fields as postgres.js names them, by their one-letter codes again. */
export function fieldsByCode(named: Record<string, unknown>): Record<string, string> {
  const out: Record<string, string> = {};
  for (const [code, name] of Object.entries(FIELDS)) {
    const v = named[name];
    if (typeof v === "string") out[code] = v;
  }
  return out;
}

/** postgres.js's codes for a connection that could not be opened, or was lost or ended. */
const CONNECTION = /^(CONNECTION_|CONNECT_TIMEOUT$|CANCEL_UNANSWERED$|SSL_NOT_SUPPORTED$|E[A-Z]+$)/;

/** What postgres.js adds to a statement's error, the values it was bound with among them. */
const STATEMENT = ["query", "parameters", "args", "types"];

/**
 * An error from postgres.js as kybersql reports it: a server's error as a `PostgresError`, with the
 * server's fields alone; a lost or refused connection as a `ConnectionError`, with what failed as its
 * `cause`; postgres.js's own codes as an Error with that code and its message; anything else (a
 * statement refused before it was sent) as it is. None carries the statement's values. Made where the
 * statement was awaited, so its stack runs through the caller. `system` false leaves an error with a
 * system's code (`ECONNRESET`) as it is, for an error that may be the caller's own.
 */
export function translate(e: unknown, system = true): unknown {
  if (!(e instanceof Error) || PostgresError.ours(e) || e instanceof ConnectionError) return e;
  if (e instanceof postgres.PostgresError) {
    const fields = fieldsByCode(e as unknown as Record<string, unknown>);
    fields.M ??= e.message;
    return new PostgresError(fields);
  }
  for (const key of STATEMENT) delete (e as unknown as Record<string, unknown>)[key];
  const code = (e as { code?: unknown }).code;
  if (typeof code !== "string") return e;
  // A connection that closed says why as its cause: the server's FATAL, which ended a transaction (a timeout, a termination), is the error; and a cancel the server never answered is its own.
  const { cause } = e as { cause?: { code?: unknown; severity?: unknown } };
  if (code.startsWith("CONNECTION_") && cause instanceof postgres.PostgresError && cause.severity === "FATAL") return translate(cause, system);
  if (code.startsWith("CONNECTION_") && cause?.code === "CANCEL_UNANSWERED") return translate(cause, system);
  if (CONNECTION.test(code) && (system || !code.startsWith("E"))) return new ConnectionError(connectionMessage(e, code), { cause: e, code });
  // postgres.js writes its own code in front of its message.
  if (e.message.startsWith(`${code}: `)) return Object.assign(new Error(e.message.slice(code.length + 2)), { code });
  return e;
}

function connectionMessage(e: Error, code: string): string {
  const where = (e as { address?: string }).address;
  const port = (e as { port?: number }).port;
  const at = where ? ` (${where}${port ? `:${port}` : ""})` : "";
  switch (code) {
    case "CONNECT_TIMEOUT":
      return `Connecting timed out${at}`;
    case "CONNECTION_CLOSED":
      return `The connection closed${at}`;
    case "CONNECTION_DESTROYED":
      return `The connection was closed${at}`;
    case "CONNECTION_ENDED":
      return `The client has ended${at}`;
    case "SSL_NOT_SUPPORTED":
      return "The server does not accept TLS, and the sslmode requires it";
    case "CANCEL_UNANSWERED":
      return "The server did not answer after a statement was cancelled, so the connection was closed, and whether the statement ran is unknown";
    default:
      return e.message;
  }
}
