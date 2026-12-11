// Clears the canvas on every page: a `canvas_cleared` row, which the server turns into a clear on every page and a
// delete of every row before it. Visitors can't send one; this takes the database's own URL.
import postgres from "kybersql";

const sql = postgres(process.env.DATABASE_URL);
await sql`insert into events (type, data, client) values ('canvas_cleared', '{}', 'admin')`;
await sql.end();
