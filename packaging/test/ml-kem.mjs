// A connection from the packed kybersql that agrees TLS keys with ML-KEM or not at all: the image's check from Postgres 18, whose ssl_groups the image sets. Its certificate is not verified, being the check's own.
//
//   DATABASE_URL=postgres://… node ml-kem.mjs
import postgres from "kybersql";

const url = process.env.DATABASE_URL;
if (!url) throw new Error("DATABASE_URL names the server");
const sql = postgres(url, { ssl: { rejectUnauthorized: false, ecdhCurve: "X25519MLKEM768" }, max: 1 });
try {
  const [{ ssl, version }] = await sql`select ssl, version from pg_stat_ssl where pid = pg_backend_pid()`;
  if (!ssl) throw new Error("the connection is not over TLS");
  console.log(`ok: ${version}, keys agreed with X25519MLKEM768, node ${process.version} (OpenSSL ${process.versions.openssl})`);
} finally {
  await sql.end();
}
