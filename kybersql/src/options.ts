// A connection URL and the options beside it, filled in from libpq's environment variables where
// neither names a value.
import { readFileSync } from "node:fs";
import type tls from "node:tls";

export type SslMode = "disable" | "prefer" | "require" | "verify-ca" | "verify-full";

/** Where and how to connect, resolved from a URL, the options and libpq's environment. */
export interface ConnectionOptions {
  host: string;
  port: number;
  /** Several hosts, from a URL that names them (`postgres://a:5432,b:5433/db`): tried in order, `host` and `port` the first. */
  hosts?: { host: string; port: number }[] | undefined;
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
  /** Whether a caller's statements are named and cached on each connection. */
  prepare?: boolean | undefined;
  /** libpq's `channel_binding`: whether SCRAM binds the login to the server's certificate. */
  channelBinding?: "disable" | "prefer" | "require" | undefined;
  /** libpq's `target_session_attrs`: which kind of server to settle on. */
  targetSessionAttrs?: "any" | "read-write" | "read-only" | "primary" | "standby" | "prefer-standby" | undefined;
  /** libpq's `sslnegotiation`: `direct` starts TLS at once (Postgres 17 and later). */
  sslNegotiation?: "postgres" | "direct" | undefined;
}

/** libpq's certificate files, by their URL keywords: read into `tls`'s `ca`, `cert` and `key`. */
interface SslFiles {
  sslrootcert?: string | undefined;
  sslcert?: string | undefined;
  sslkey?: string | undefined;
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
  /**
   * A URL to run live queries on, a physical standby with kyber installed: every other statement
   * stays on this client's connection, and `sync()` and `awaitTxId()` take their position from it,
   * then wait for the standby to get there. Live queries run where the client connects by default,
   * unless the server there announces `kyber.live = routed`: then they go to the same URL with the
   * startup setting `kyber.live = on`, for whatever is in front of Postgres to route.
   */
  watchUrl?: string;
  /**
   * URLs of read replicas, physical standbys of this client's server, each resolved as `watchUrl` is.
   * A `query()` outside a transaction whose statement only reads (SELECT, WITH, VALUES or TABLE,
   * writing nothing, taking no lock and naming none of the server's `pg_` functions or views) goes to
   * one of them in turn, once that replica has
   * replayed every commit the primary had made visible when the query was issued, from any client;
   * where it has not within 50 ms, or cannot answer, the query runs on the primary. Everything else,
   * transactions included, runs on the primary. Each replica has a pool of `max` connections.
   */
  replicas?: string[];
  /**
   * `false` sends every statement unnamed, planned for its own values and cached nowhere: for a
   * pooler that hands each transaction another backend, and to rule out a statement failing once in
   * a transaction after a migration changed what it returns. Named and cached per connection by default.
   */
  prepare?: boolean;
}

const SSL_MODES = new Set(["disable", "allow", "prefer", "require", "verify-ca", "verify-full"]);

/**
 * What the decoders read (values.ts), pinned on every connection of the class and for each live query: a date's text in ISO, and a float's with every digit it holds. IntervalStyle is not pinned, since it also decides how an interval the app writes is read: under another style an interval reads as its text.
 */
export const DECODED: Readonly<Record<string, string>> = { DateStyle: "ISO", extra_float_digits: "1" };

/** Startup parameters that are not a session's settings, or that the worker takes care of itself: a role a subscription already runs as, the server's own encoding. */
const NOT_SETTINGS = new Set(["application_name", "client_encoding", "database", "options", "replication", "role", "session_authorization", "user"]);
/** Kyber's own settings are read where a subscription is made, on the client's connection, and limit the worker, not a run. */
const notSetting = (name: string) => NOT_SETTINGS.has(name.toLowerCase()) || name.toLowerCase().startsWith("kyber.");

/**
 * The settings startup parameters give a session, for a live query, which runs under the worker's: what `options` sets, as `-c name=value` or `--name=value` with a backslash before a space, then the other parameters, which a server applies after it. A word that is no switch is passed over: it is for something in front of the server. A switch that sets something else cannot be sent, and is refused rather than dropped. What a client pins on each connection goes between the two, as a startup parameter does: the class's `DECODED`.
 */
export function sessionSettings(params: Record<string, string> | undefined, pinned: Readonly<Record<string, string>> = DECODED): Record<string, string> {
  const out: Record<string, string> = {};
  const words: string[] = [];
  let word: string | undefined;
  const line = params?.options ?? "";
  for (let i = 0; i < line.length; i++) {
    if (/\s/.test(line[i]!)) {
      if (word !== undefined) words.push(word);
      word = undefined;
    } else {
      if (line[i] === "\\" && i + 1 < line.length) i++;
      word = (word ?? "") + line[i];
    }
  }
  if (word !== undefined) words.push(word);
  for (let i = 0; i < words.length; i++) {
    let w = words[i]!;
    // A word that isn't a switch sets nothing in Postgres, which refuses it; it is for something in front of the server, such as Neon's proxy, which reads `endpoint=<id>` from it, so a session has nothing to take from it.
    if (!w.startsWith("-")) continue;
    if (w === "-c") w = `--${words[++i] ?? ""}`;
    else if (w.startsWith("-c")) w = `--${w.slice(2)}`;
    const eq = w.indexOf("=");
    if (!w.startsWith("--") || eq < 0) throw new TypeError(`A live query cannot take the connection's option "${words[i]}", which is not -c name=value`);
    const name = w.slice(2, eq).replaceAll("-", "_");
    if (!notSetting(name)) out[name] = w.slice(eq + 1);
  }
  Object.assign(out, pinned);
  for (const [k, v] of Object.entries(params ?? {})) if (!notSetting(k)) out[k] = v;
  return out;
}

/** The connection options for a URL and options, the options winning. */
export function resolve(url: string | undefined, o: Options): ConnectionOptions {
  const env = process.env;
  let fromUrl: Parsed = {};
  if (url) fromUrl = parseUrl(url);
  const files: SslFiles = {
    sslrootcert: fromUrl.files?.sslrootcert ?? env.PGSSLROOTCERT,
    sslcert: fromUrl.files?.sslcert ?? env.PGSSLCERT,
    sslkey: fromUrl.files?.sslkey ?? env.PGSSLKEY,
  };
  // As libpq's: `sslrootcert=system` verifies against the system's CAs, and makes verify-full the default.
  const system = files.sslrootcert === "system";
  const ssl = (o.ssl ?? fromUrl.ssl ?? (env.PGSSLMODE as SslMode | undefined) ?? (system ? "verify-full" : "prefer")) as SslMode | "allow";
  if (!SSL_MODES.has(ssl)) throw new TypeError(`sslmode "${ssl}" is not one of ${[...SSL_MODES].join(", ")}`);
  const host = o.host ?? fromUrl.host ?? env.PGHOST ?? "localhost";
  const user = o.user ?? fromUrl.user ?? env.PGUSER ?? env.USER ?? "postgres";
  const port = o.port ?? fromUrl.port ?? (env.PGPORT ? Number(env.PGPORT) : 5432);
  return {
    host,
    port,
    hosts: o.host === undefined && fromUrl.hosts ? fromUrl.hosts.map((h) => ({ host: h.host, port: o.port ?? h.port ?? port })) : undefined,
    user,
    password: o.password ?? fromUrl.password ?? env.PGPASSWORD,
    database: o.database ?? fromUrl.database ?? env.PGDATABASE ?? user,
    ssl: ssl === "allow" ? "prefer" : ssl,
    tls: tlsFiles(files, system, o.tls),
    params: {
      application_name: o.applicationName ?? fromUrl.params?.application_name ?? env.PGAPPNAME ?? "kybersql",
      ...(env.PGOPTIONS ? { options: env.PGOPTIONS } : {}),
      ...fromUrl.params,
      ...o.connection,
    },
    connectTimeoutMs: o.connectTimeoutMs ?? fromUrl.connectTimeoutMs ?? (env.PGCONNECT_TIMEOUT ? Number(env.PGCONNECT_TIMEOUT) * 1000 : undefined),
    onnotice: o.onnotice,
    prepare: o.prepare ?? fromUrl.prepare,
    channelBinding: oneOf("channel_binding", fromUrl.channelBinding ?? env.PGCHANNELBINDING, ["disable", "prefer", "require"]),
    targetSessionAttrs: oneOf("target_session_attrs", fromUrl.targetSessionAttrs ?? env.PGTARGETSESSIONATTRS, ["any", "read-write", "read-only", "primary", "standby", "prefer-standby"]),
    sslNegotiation: oneOf("sslnegotiation", fromUrl.sslNegotiation ?? env.PGSSLNEGOTIATION, ["postgres", "direct"]),
  };
}

/** The certificate files libpq would read, read into `tls.connect`'s options, the options given winning. */
function tlsFiles(files: SslFiles, system: boolean, given: tls.ConnectionOptions | undefined): tls.ConnectionOptions | undefined {
  const read = (path: string | undefined) => (path ? readFileSync(path) : undefined);
  const out: tls.ConnectionOptions = {};
  const ca = system ? undefined : read(files.sslrootcert);
  const cert = read(files.sslcert);
  const key = read(files.sslkey);
  if (ca) out.ca = ca;
  if (cert) out.cert = cert;
  if (key) out.key = key;
  return Object.keys(out).length || given ? { ...out, ...given } : undefined;
}

type Parsed = Partial<Omit<ConnectionOptions, "hosts">> & { params?: Record<string, string>; files?: SslFiles; hosts?: { host: string; port: number | undefined }[] };

/** `host[:port]`, an IPv6 address in brackets. */
function hostPort(x: string): { host: string; port: number | undefined } {
  const m = /^\[([^\]]*)\](?::(\d*))?$/.exec(x) ?? /^([^:]*)(?::(\d*))?$/.exec(x);
  return { host: decodeURIComponent(m ? m[1]! : x), port: m?.[2] ? Number(m[2]) : undefined };
}

/** A libpq setting that takes one of `values`, refused when it names another. */
function oneOf<T extends string>(name: string, value: string | undefined, values: readonly T[]): T | undefined {
  if (value === undefined || value === "") return undefined;
  if (!(values as readonly string[]).includes(value)) throw new TypeError(`${name} "${value}" is not one of ${values.join(", ")}`);
  return value as T;
}

/** Only pair a preceding port list with new hosts when the two lists are unambiguous.
 * Repeated keys and incomplete lists keep the class's existing fallback. */
function matchingLists(query: URLSearchParams, hosts: string[], ports: string[]): boolean {
  return hosts.length === ports.length && !hosts.includes("") &&
    ports.every((p) => /^\d+$/.test(p) && Number(p) > 0 && Number(p) <= 65535) &&
    query.getAll("host").length === 1 && query.getAll("port").length === 1;
}

function parseUrl(text: string): Parsed {
  // Several hosts (`a:5432,b:5433`), which a WHATWG URL does not take: the first stands in for the parse.
  let hosts: Parsed["hosts"];
  const authority = /^([a-z]+:\/\/)([^/?#]*)(.*)$/is.exec(text);
  if (authority) {
    const at = authority[2]!.lastIndexOf("@");
    const list = authority[2]!.slice(at + 1);
    if (list.includes(",")) {
      hosts = list.split(",").filter(Boolean).map(hostPort);
      text = `${authority[1]}${authority[2]!.slice(0, at + 1)}${list.split(",")[0]}${authority[3]}`;
    }
  }
  let url: URL;
  try {
    url = new URL(text);
  } catch {
    // Node's error carries the input, and with it any password in the URL.
    throw new TypeError("The connection URL is not a valid URL");
  }
  if (url.protocol !== "postgres:" && url.protocol !== "postgresql:")
    throw new TypeError(`A Postgres URL starts with postgres:// or postgresql://, not ${url.protocol}//`);
  const out: Parsed = hosts ? { hosts } : {};
  const files: SslFiles = {};
  if (url.hostname) out.host = decodeURIComponent(url.hostname.replace(/^\[|\]$/g, ""));
  if (url.port) out.port = Number(url.port);
  if (url.username) out.user = decodeURIComponent(url.username);
  if (url.password) out.password = decodeURIComponent(url.password);
  const db = decodeURIComponent(url.pathname.slice(1));
  if (db) out.database = db;
  const params: Record<string, string> = {};
  let ports: string[] | undefined;
  for (const [k, v] of url.searchParams) {
    switch (k) {
      case "host": {
        const names = v.split(",");
        if (names.length > 1) {
          if (ports && !matchingLists(url.searchParams, names, ports)) ports = undefined;
          out.hosts = names.map((host) => ({ host, port: undefined }));
        }
        out.host = names[0]!;
        break;
      }
      case "port":
        if (v.includes(",")) {
          ports = v.split(",");
          out.hosts ??= [{ host: out.host ?? "localhost", port: undefined }];
        }
        out.port = Number(v.split(",", 1)[0]);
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
      case "prepare":
        if (v !== "true" && v !== "false") throw new TypeError(`prepare "${v}" is not one of true, false`);
        out.prepare = v === "true";
        break;
      case "sslrootcert":
      case "sslcert":
      case "sslkey":
        files[k] = v;
        break;
      // libpq's other client-side settings, which are not startup parameters: the server would
      // refuse an unknown name in the startup packet.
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
  out.files = files;
  if (out.hosts) {
    if (ports) for (const [i, h] of out.hosts.entries()) h.port = Number(ports[i] ?? ports[0]);
    out.host = out.hosts[0]!.host;
    if (out.hosts[0]!.port !== undefined) out.port = out.hosts[0]!.port;
  }
  return out;
}
