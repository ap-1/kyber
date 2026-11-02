// A connection URL and the options beside it, filled in from libpq's environment variables where
// neither names a value.
import type tls from "node:tls";

export type SslMode = "disable" | "prefer" | "require" | "verify-ca" | "verify-full";

/** Where and how to connect, resolved from a URL, the options and libpq's environment. */
export interface ConnectionOptions {
  host: string;
  port: number;
  user: string;
  password?: string | (() => string | Promise<string>) | undefined;
  database: string;
  ssl: SslMode;
  /** Passed to `tls.connect`, beside the server name and whether to verify. */
  tls?: tls.ConnectionOptions | undefined;
  /** More startup parameters: `application_name`, `options`, `search_path`. */
  params?: Record<string, string> | undefined;
  connectTimeoutMs?: number | undefined;
  onnotice?: ((notice: Record<string, string>) => void) | undefined;
  /** libpq's `channel_binding`: whether SCRAM binds the login to the server's certificate. */
  channelBinding?: "disable" | "prefer" | "require" | undefined;
  /** libpq's `target_session_attrs`: which kind of server to settle on. */
  targetSessionAttrs?: "any" | "read-write" | "read-only" | "primary" | "standby" | "prefer-standby" | undefined;
  /** libpq's `sslnegotiation`: `direct` starts TLS at once (Postgres 17 and later). */
  sslNegotiation?: "postgres" | "direct" | undefined;
}

export interface Options {
  host?: string;
  port?: number;
  user?: string;
  password?: string | (() => string | Promise<string>);
  database?: string;
  /** libpq's sslmode; `prefer` by default, as libpq's. */
  ssl?: SslMode;
  tls?: tls.ConnectionOptions;
  /** The most connections the pool opens; 10 by default. */
  max?: number;
  /** `application_name`; `kybersql` by default. */
  applicationName?: string;
  /** Run-time settings for every connection, sent as startup parameters: `{ search_path: "app" }`. */
  connection?: Record<string, string>;
  connectTimeoutMs?: number;
  onnotice?: (notice: Record<string, string>) => void;
  /** Where live queries rerun. */
  live?: LiveSettings;
}

/** Live queries need the kyber extension in the database; without it, one refuses to start. */
export interface LiveSettings {
  /**
   * `server`: reruns inside Postgres, by kyber's worker; the extension must be preloaded
   * (shared_preload_libraries), and the client opens no replication stream.
   * `client`: reruns in this client, when a commit reaches what a query read, which a replication
   * stream filtered by kyber's output plugin reports.
   * `auto`, the default: `server` where the extension is preloaded, else `client`.
   */
  mode?: "auto" | "server" | "client";
  /** In `client` mode, where the replication connection goes, when not where the queries go: a direct, unpooled URL. */
  url?: string;
}

const SSL_MODES = new Set(["disable", "allow", "prefer", "require", "verify-ca", "verify-full"]);

/** The connection options for a URL and options, the options winning. */
export function resolve(url: string | undefined, o: Options): ConnectionOptions {
  const env = process.env;
  let fromUrl: Partial<ConnectionOptions> & { params?: Record<string, string> } = {};
  if (url) fromUrl = parseUrl(url);
  const ssl = (o.ssl ?? fromUrl.ssl ?? (env.PGSSLMODE as SslMode | undefined) ?? "prefer") as SslMode | "allow";
  if (!SSL_MODES.has(ssl)) throw new TypeError(`sslmode "${ssl}" is not one of ${[...SSL_MODES].join(", ")}`);
  const host = o.host ?? fromUrl.host ?? env.PGHOST ?? "localhost";
  const user = o.user ?? fromUrl.user ?? env.PGUSER ?? env.USER ?? "postgres";
  return {
    host,
    port: o.port ?? fromUrl.port ?? (env.PGPORT ? Number(env.PGPORT) : 5432),
    user,
    password: o.password ?? fromUrl.password ?? env.PGPASSWORD,
    database: o.database ?? fromUrl.database ?? env.PGDATABASE ?? user,
    ssl: ssl === "allow" ? "prefer" : ssl,
    tls: o.tls,
    params: {
      application_name: o.applicationName ?? fromUrl.params?.application_name ?? env.PGAPPNAME ?? "kybersql",
      ...(env.PGOPTIONS ? { options: env.PGOPTIONS } : {}),
      ...fromUrl.params,
      ...o.connection,
    },
    connectTimeoutMs: o.connectTimeoutMs ?? fromUrl.connectTimeoutMs ?? (env.PGCONNECT_TIMEOUT ? Number(env.PGCONNECT_TIMEOUT) * 1000 : undefined),
    onnotice: o.onnotice,
    channelBinding: oneOf("channel_binding", fromUrl.channelBinding ?? env.PGCHANNELBINDING, ["disable", "prefer", "require"]),
    targetSessionAttrs: oneOf("target_session_attrs", fromUrl.targetSessionAttrs ?? env.PGTARGETSESSIONATTRS, ["any", "read-write", "read-only", "primary", "standby", "prefer-standby"]),
    sslNegotiation: oneOf("sslnegotiation", fromUrl.sslNegotiation ?? env.PGSSLNEGOTIATION, ["postgres", "direct"]),
  };
}

/** A libpq setting that takes one of `values`, refused when it names another. */
function oneOf<T extends string>(name: string, value: string | undefined, values: readonly T[]): T | undefined {
  if (value === undefined || value === "") return undefined;
  if (!(values as readonly string[]).includes(value)) throw new TypeError(`${name} "${value}" is not one of ${values.join(", ")}`);
  return value as T;
}

function parseUrl(text: string): Partial<ConnectionOptions> & { params?: Record<string, string> } {
  let url: URL;
  try {
    url = new URL(text);
  } catch {
    // Node's error carries the input, and with it any password in the URL.
    throw new TypeError("The connection URL is not a valid URL");
  }
  if (url.protocol !== "postgres:" && url.protocol !== "postgresql:")
    throw new TypeError(`A Postgres URL starts with postgres:// or postgresql://, not ${url.protocol}//`);
  const out: Partial<ConnectionOptions> & { params?: Record<string, string> } = {};
  if (url.hostname) out.host = decodeURIComponent(url.hostname.replace(/^\[|\]$/g, ""));
  if (url.port) out.port = Number(url.port);
  if (url.username) out.user = decodeURIComponent(url.username);
  if (url.password) out.password = decodeURIComponent(url.password);
  const db = decodeURIComponent(url.pathname.slice(1));
  if (db) out.database = db;
  const params: Record<string, string> = {};
  for (const [k, v] of url.searchParams) {
    switch (k) {
      case "host":
        out.host = v;
        break;
      case "port":
        out.port = Number(v);
        break;
      case "user":
        out.user = v;
        break;
      case "password":
        out.password = v;
        break;
      case "dbname":
        out.database = v;
        break;
      case "sslmode":
        out.ssl = v as SslMode;
        break;
      case "connect_timeout":
        out.connectTimeoutMs = Number(v) * 1000;
        break;
      case "channel_binding":
        out.channelBinding = v as ConnectionOptions["channelBinding"];
        break;
      case "target_session_attrs":
        out.targetSessionAttrs = v as ConnectionOptions["targetSessionAttrs"];
        break;
      case "sslnegotiation":
        out.sslNegotiation = v as ConnectionOptions["sslNegotiation"];
        break;
      // libpq's other client-side settings, which are not startup parameters: the server would
      // refuse an unknown name in the startup packet.
      case "sslrootcert":
      case "sslcert":
      case "sslkey":
      case "sslpassword":
      case "sslcrl":
      case "sslcrldir":
      case "sslsni":
      case "sslcompression":
      case "sslcertmode":
      case "ssl_min_protocol_version":
      case "ssl_max_protocol_version":
      case "requiressl":
      case "require_auth":
      case "gssencmode":
      case "gsslib":
      case "gssdelegation":
      case "krbsrvname":
      case "hostaddr":
      case "passfile":
      case "service":
      case "fallback_application_name":
      case "keepalives":
      case "keepalives_idle":
      case "keepalives_interval":
      case "keepalives_count":
      case "tcp_user_timeout":
      case "load_balance_hosts":
      case "replication":
        break;
      default:
        params[k] = v;
    }
  }
  out.params = params;
  return out;
}
