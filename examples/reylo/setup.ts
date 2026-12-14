// Creates the todos table: node --env-file-if-exists=.env setup.ts
import { readFileSync } from "node:fs";
import { postgres } from "kybersql";

const sql = postgres(process.env.DATABASE_URL, { onnotice: () => {} });
const script = readFileSync(new URL("setup.sql", import.meta.url), "utf8");
await sql.unsafe(script);
await sql.end();
console.log("created todos");
