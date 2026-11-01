// A connection URL and the options beside it, filled in from libpq's environment variables where
// neither names a value.
import type tls from "node:tls";
import type { ConnectionOptions, SslMode } from "./connection.ts";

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

/** Live queries need the pgkyber extension in the database; without it, one refuses to start. */
export interface LiveSettings {
  /**
   * `server`: reruns inside Postgres, by pgkyber's worker; the extension must be preloaded
   * (shared_preload_libraries), and the client opens no replication stream.
   * `client`: reruns in this client, when a commit reaches what a query read, which a replication
   * stream filtered by pgkyber's output plugin reports.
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
    params: { application_name: o.applicationName ?? fromUrl.params?.application_name ?? "kybersql", ...fromUrl.params, ...o.connection },
    connectTimeoutMs: o.connectTimeoutMs ?? fromUrl.connectTimeoutMs,
    onnotice: o.onnotice,
  };
}

function parseUrl(text: string): Partial<ConnectionOptions> & { params?: Record<string, string> } {
  const url = new URL(text);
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
      // libpq's client-side settings, which are not startup parameters
      case "channel_binding":
      case "sslrootcert":
      case "sslcert":
      case "sslkey":
      case "sslnegotiation":
      case "target_session_attrs":
        break;
      default:
        params[k] = v;
    }
  }
  out.params = params;
  return out;
}
