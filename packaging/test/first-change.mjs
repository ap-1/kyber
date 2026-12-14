// One live query, from the packed kybersql, to its first change: the install check every artifact runs. Plain JavaScript, so that any Node the package supports runs it as it is.
//
//   DATABASE_URL=postgres://… node first-change.mjs
import postgres, * as kybersql from "kybersql";

if (postgres !== kybersql.postgres || "Postgres" in kybersql) throw new Error("kybersql must export one client, postgres");

const url = process.env.DATABASE_URL;
if (!url) throw new Error("DATABASE_URL names the server");
const deadline = setTimeout(() => {
  console.error("no first change within 60 s");
  process.exit(1);
}, 60_000);
deadline.unref();

const sql = postgres(url, { max: 4, onnotice: () => {} }); // no NOTICE from the drop below
try {
  const [{ version, wal_level, kyber }] = await sql`select current_setting('server_version') as version, current_setting('wal_level') as wal_level, (select extversion from pg_extension where extname = 'kyber') as kyber`;
  await sql`drop table if exists kyber_install_check`;
  await sql`create table kyber_install_check (id int primary key, title text not null)`;
  await sql`insert into kyber_install_check values (1, 'first')`;
  /** @type {(row: { id: number, title: string }) => void} */
  let added = () => {};
  /** @type {Promise<{ id: number, title: string }>} */
  const first = new Promise((resolve) => (added = resolve));
  const live = await sql`select id, title from kyber_install_check order by id`.watch({ key: (r) => r.id, onAdded: (e) => added(/** @type {any} */ (e.row)) });
  const initial = live.initialData.map((r) => r.title).join(",");
  await sql`insert into kyber_install_check values (2, 'second')`;
  const row = await first;
  const now = live.data.map((r) => r.title).join(",");
  await live.close();
  await sql`drop table kyber_install_check`;
  if (initial !== "first" || row.title !== "second" || now !== "first,second") throw new Error(`unexpected: initial ${initial}, added ${row.title}, now ${now}`);
  console.log(`ok: Postgres ${version}, wal_level ${wal_level}, kyber ${kyber}, node ${process.version}: first result [${initial}], first change added ${row.title}, result now [${now}]`);
} finally {
  await sql.end();
}
