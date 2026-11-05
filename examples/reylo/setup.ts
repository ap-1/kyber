// Creates the todos table: node --env-file-if-exists=.env setup.ts
import { readFileSync } from "node:fs";
import { Postgres } from "kybersql";

const db = new Postgres(process.env.DATABASE_URL);
const script = readFileSync(new URL("setup.sql", import.meta.url), "utf8");
for (const statement of script.split(";").map((s) => s.trim()).filter(Boolean)) await db.query(statement);
await db.end();
console.log("created todos");
