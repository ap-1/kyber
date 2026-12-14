// Clears the canvas on every page: deletes every stroke, and drops the strokes visitors are drawing. The server sees
// the deletes in its live query and clears every page. This takes the database's own URL.
import { postgres } from "kybersql";

const sql = postgres(process.env.DATABASE_URL);
await sql`with gone as (delete from strokes) update cursors set stroke = null where stroke is not null`;
await sql.end();
