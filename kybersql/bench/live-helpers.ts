// Benches' shared pieces: a database dropped past its worker's slot, a token, percentiles.
import { createHmac } from "node:crypto";
import type { Sql } from "../src/index.ts";

export const SECRET = "a secret of the bench's own, long enough for HS256";

export function sign(sub: string, seconds = 3600): string {
  const part = (o: object) => Buffer.from(JSON.stringify(o)).toString("base64url");
  const body = `${part({ alg: "HS256", typ: "JWT" })}.${part({ sub, exp: Math.floor(Date.now() / 1000) + seconds })}`;
  return `${body}.${createHmac("sha256", SECRET).update(body).digest("base64url")}`;
}

/** Drops a database, waiting out a worker's slot where the extension is not preloaded. */
export async function drop(admin: Sql, name: string): Promise<void> {
  const exists = (await admin.unsafe(`select 1 from pg_database where datname = '${name}'`)).length > 0;
  if (!exists) return;
  await admin.unsafe(`alter database ${name} allow_connections false`);
  for (let t = 0; t < 600; t++) {
    try {
      await admin.unsafe(`drop database ${name} with (force)`);
      return;
    } catch (e) {
      if ((e as { code?: string }).code !== "55006") throw e;
      await new Promise((r) => setTimeout(r, 50));
    }
  }
  throw new Error(`could not drop ${name}`);
}

export const pct = (xs: number[], p: number): number => {
  const s = [...xs].sort((a, b) => a - b);
  return s.length ? s[Math.min(s.length - 1, Math.floor((p / 100) * s.length))]! : NaN;
};
export const ms = (x: number): string => `${x.toFixed(1)} ms`;
