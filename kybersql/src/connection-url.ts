import { DEFAULT_MAX_VERSION, DEFAULT_MIN_VERSION, type ConnectionOptions, type SecureVersion } from "node:tls";

type Options = Record<string, unknown>;
const versions: readonly SecureVersion[] = ["TLSv1", "TLSv1.1", "TLSv1.2", "TLSv1.3"];

/** Client-side URL settings postgres.js would otherwise send to the server as startup parameters. */
export function connectionUrl(url: string, options: Options): [string, Options] {
  const at = url.indexOf("?");
  if (at < 0 || url.slice(0, at).includes("#")) return [url, options];
  // The authority can name several servers. Leave it to postgres.js, including its escaping.
  const query = new URLSearchParams(url.slice(at).split("#", 1)[0]);
  const requireTls = query.has("requiressl") && query.getAll("requiressl").every((value) => value === "1");
  const limits = query.has("ssl_min_protocol_version") || query.has("ssl_max_protocol_version");
  const noGss = query.has("gssencmode") && query.getAll("gssencmode").every((value) => value === "disable");
  if (!requireTls && !limits && !noGss) return [url, options];

  if (noGss) query.delete("gssencmode"); // postgres.js has no GSS transport.
  if (requireTls || limits) {
    const ssl = requiredSsl(options, query, requireTls, limits);
    options = { ...options, ssl };
    if (requireTls) query.delete("requiressl");
    query.delete("ssl_min_protocol_version");
    query.delete("ssl_max_protocol_version");
  }
  const tail = query.toString();
  return [url.slice(0, at) + (tail ? "?" + tail : ""), options];
}

/** A TLS version is a constraint, never permission to downgrade a client's TLS defaults. */
function requiredSsl(options: Options, query: URLSearchParams, required: boolean, limits: boolean): ConnectionOptions | true | string {
  const last = (key: string) => query.getAll(key).at(-1);
  const root = last("sslrootcert");
  const urlMode = root === "system" ? "verify-full" : last("sslmode") || last("ssl");
  const mode = options.ssl ?? (urlMode || process.env.PGSSLMODE || process.env.PGSSL || (required ? "require" : "verify-full"));
  if (options.socket || options.open) throw new TypeError("A custom connection must enforce its own TLS requirements");
  if (typeof mode !== "object" && mode !== true && mode !== "true" && mode !== "require" && mode !== "verify-full")
    throw new TypeError("A TLS requirement in the URL needs sslmode=require or sslmode=verify-full");
  if (!limits) return mode;

  const ssl: ConnectionOptions = typeof mode === "object" ? { ...mode } : {};
  // postgres.js checks the CA but not the hostname for require with a root certificate.
  if (mode === "require" && root !== "system") {
    if (root) ssl.checkServerIdentity = () => undefined;
    else ssl.rejectUnauthorized = false;
  }
  if (ssl.secureContext || ssl.secureProtocol)
    throw new TypeError("Set TLS version limits on the TLS context instead of the URL");

  function bound(name: string, current: SecureVersion, combine: (a: number, b: number) => number): SecureVersion {
    let index = versions.indexOf(current);
    if (index < 0) throw new TypeError("The ssl option must name a TLS protocol version");
    for (const value of query.getAll(name)) {
      const requested = versions.indexOf(value as SecureVersion);
      if (requested < 0) throw new TypeError(`${name} must be a TLS protocol version`);
      index = combine(index, requested);
    }
    return versions[index]!;
  }
  ssl.minVersion = bound("ssl_min_protocol_version", ssl.minVersion ?? DEFAULT_MIN_VERSION, Math.max);
  ssl.maxVersion = bound("ssl_max_protocol_version", ssl.maxVersion ?? DEFAULT_MAX_VERSION, Math.min);
  if (versions.indexOf(ssl.minVersion) > versions.indexOf(ssl.maxVersion))
    throw new TypeError("The minimum TLS version exceeds the maximum");
  return ssl;
}
