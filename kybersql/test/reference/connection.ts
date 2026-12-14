import tls from "node:tls";
import postgres from "postgres";
import { type Link, type PgClient } from "../../src/client.ts";
import type { Naming } from "./execute.ts";
import { fieldsByCode } from "../../src/errors.ts";
import { sessionSettings } from "../../src/options.ts";
import { type ConnectionOptions, DECODED } from "./options.ts";

const asIs = (x: string) => x;

/** postgres.js's options for kybersql's connection options. */
function pgOptions(o: ConnectionOptions, max: number): postgres.Options<Record<string, postgres.PostgresType>> {
  const socket = o.host.startsWith("/");
  return {
    ...(socket ? { path: `${o.host}/.s.PGSQL.${o.port}` } : { host: o.hosts ? o.hosts.map((h) => h.host) : o.host }),
    port: o.hosts && !socket ? o.hosts.map((h) => h.port) : o.port,
    user: o.user,
    ...(o.password !== undefined ? { password: o.password } : {}),
    database: o.database,
    ssl: ssl(o),
    ...(o.sslNegotiation ? { sslnegotiation: o.sslNegotiation } : {}),
    ...(o.channelBinding ? { channel_binding: o.channelBinding } : {}),
    ...(o.targetSessionAttrs && o.targetSessionAttrs !== "any" ? { target_session_attrs: o.targetSessionAttrs } : {}),
    max,
    connect_timeout: (o.connectTimeoutMs ?? 30_000) / 1000,
    // Named statements unless the client says otherwise: see `execute`.
    prepare: o.prepare !== false,
    fetch_types: false,
    // Parameters go as the text they are. Where postgres.js learns a parameter's type from the server, as a retry does, it writes each for that type, and of its types only `json` would write a string again, as a JSON string.
    types: { json: { to: 114, from: [114, 3802], serialize: asIs, parse: asIs } },
    // What the decoders read is pinned (options.ts): a role's or a database's default could otherwise change a date's text, or a float's to fewer digits than it holds.
    connection: { ...DECODED, ...o.params },
    onnotice: o.onnotice ? (n) => o.onnotice!(fieldsByCode(n as unknown as Record<string, unknown>)) : false,
  };
}

/**
 * TLS as libpq's sslmode: `prefer` tries it and goes on without, `require` insists without
 * verifying, `verify-ca` verifies the chain, and `verify-full` the chain and the host, an IP
 * address against the certificate's IP addresses.
 */
function ssl(o: ConnectionOptions): postgres.Options<{}>["ssl"] {
  switch (o.ssl) {
    case "disable":
      return false;
    case "prefer":
      return "prefer";
    case "require":
      return o.tls ? { rejectUnauthorized: false, ...o.tls } : "require";
    case "verify-ca":
      return { rejectUnauthorized: true, checkServerIdentity: () => undefined, ...o.tls };
    case "verify-full":
      // postgres.js leaves the server name out for an IP address; the identity is checked against the host connected to.
      return { rejectUnauthorized: true, checkServerIdentity: (host: string, cert: tls.PeerCertificate) => tls.checkServerIdentity(o.hosts ? host : o.host, cert), ...o.tls };
  }
}

/**
 * A client of one connection, kybersql's own, from connection options: the live queries' listener,
 * which lives as long as it is used.
 */
export function single(o: ConnectionOptions, params: Record<string, string>): PgClient {
  const options = pgOptions(o, 1);
  return create({ ...options, idle_timeout: null, max_lifetime: null, connection: { ...options.connection, ...params } });
}

/**
 * A postgres.js client. postgres.js reads PGTARGETSESSIONATTRS itself where no option names it, and
 * refuses libpq's default, `any`, which kybersql has read and passes as no option: the variable is
 * left out while the client reads its options.
 */
function create(options: postgres.Options<Record<string, postgres.PostgresType>>): PgClient {
  const env = process.env;
  if (env.PGTARGETSESSIONATTRS !== "any") return postgres(options) as unknown as PgClient;
  delete env.PGTARGETSESSIONATTRS;
  try {
    return postgres(options) as unknown as PgClient;
  } finally {
    env.PGTARGETSESSIONATTRS = "any";
  }
}

const names = new WeakMap<Link, { [W in Naming["where"]]: Naming }>();

export function namingOf(link: Link, where: Naming["where"]): Naming {
  return names.get(link)![where];
}

/** A Link to a client kybersql makes, from its connection options; `max` connections at most. */
export function connect(o: ConnectionOptions, max: number): Link {
  const sql = create(pgOptions(o, max));
  const unnamed = new Set<string>();
  const naming = (where: Naming["where"]): Naming => ({ where, max, unnamed });
  const link: Link = { sql, session: () => sessionSettings(o.params, DECODED), open: (params) => single(o, params), with: (params) => connect({ ...o, params: { ...o.params, ...params } }, max), end: () => sql.end() };
  names.set(link, { pool: naming("pool"), alone: naming("alone"), transaction: naming("transaction") });
  return link;
}
