// The function server's command line.
//
//   node src/cli.ts serve [kyber.json]                  # serves the schema's functions
//   node src/cli.ts gen [kyber.json | <server URL>]     # prints their TypeScript, from the database or a running server
//
// kyber.json, each string that is `$NAME` read from the environment:
//
//   { "database": "$DATABASE_URL", "schema": "api", "port": 3000,
//     "auth": { "app": { "jwt": { "secret": "$JWT_SECRET" } } }, "uploads": { "dir": "./uploads" }, "cors": "*" }
import { readFileSync } from "node:fs";
import { declarations, readCatalog } from "./catalog.ts";
import { postgres, type Sql } from "./compat.ts";
import { type ServeOptions, serve } from "./serve.ts";

interface Config extends Omit<ServeOptions, "url"> {
  database: string;
  port?: number;
  host?: string;
}

function config(path: string): Config {
  const expand = (v: unknown): unknown => {
    if (typeof v === "string" && /^\$[A-Z_][A-Z0-9_]*$/.test(v)) {
      const x = process.env[v.slice(1)];
      if (x === undefined) throw new Error(`${path} reads ${v}, which is not set`);
      return x;
    }
    if (Array.isArray(v)) return v.map(expand);
    if (v && typeof v === "object") return Object.fromEntries(Object.entries(v).map(([k, x]) => [k, expand(x)]));
    return v;
  };
  return expand(JSON.parse(readFileSync(path, "utf8"))) as Config;
}

const [command, target] = process.argv.slice(2);
if (command === "serve") {
  const { database, port = 3000, host, ...rest } = config(target ?? "kyber.json");
  const server = await serve({ url: database, ...rest });
  for (const r of server.catalog.refused) console.warn(`not served: ${r}`);
  const url = await server.listen(port, host);
  console.log(`${server.catalog.functions.size} functions of ${rest.schema ?? "api"} at ${url}/rpc/<name>, their types at ${url}/api.d.ts`);
  for (const signal of ["SIGINT", "SIGTERM"] as const) process.once(signal, () => void server.close().then(() => process.exit(0)));
} else if (command === "gen") {
  if (target && /^https?:\/\//.test(target)) {
    const res = await fetch(`${target.replace(/\/+$/, "")}/api.d.ts`);
    if (!res.ok) throw new Error(`${target}/api.d.ts answered ${res.status}`);
    process.stdout.write(await res.text());
  } else {
    const c = config(target ?? "kyber.json");
    const sql = postgres(c.database, { max: 1, onnotice: () => {} }) as unknown as Sql;
    try {
      process.stdout.write(declarations(await readCatalog(sql, c.schema ?? "api")));
    } finally {
      await sql.end();
    }
  }
} else {
  console.error("usage: cli.ts serve [kyber.json] | gen [kyber.json | <server URL>]");
  process.exit(2);
}
