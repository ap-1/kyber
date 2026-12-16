import { postgres } from "kybersql";

const url = process.env.DATABASE_URL;
if (!url) throw new Error("Set DATABASE_URL to a Postgres database with kyber installed");

await using sql = postgres(url, { proxyLapse: 5 });

type Member = { connection_id: string; name: string; status: string };

await using live = await sql.watch(
  sql<Member[]>`
    select connection_id, name, status
    from presence
    where room = ${"lobby"}
    order by name, connection_id
  `,
  {
    key: (row) => row.connection_id,
    onAdded: (e) => console.log(`joined: ${e.row.name} (${e.row.status})`),
    onChanged: (e) => console.log(`status: ${e.row.name} ${e.previous.status} → ${e.row.status}`),
    onRemoved: (e) => console.log(`left: ${e.row.name}`),
  },
);

// Each client socket gets a connection row under this process's proxy lease.
const ada = await sql.openConnection();
const bob = await sql.openConnection();

// connection_id defaults to kyber.connection_id() from conn.settings.
await sql.as({ settings: ada.settings })`
  insert into presence (room, name) values ('lobby', 'Ada')
`;
await sql.as({ settings: bob.settings })`
  insert into presence (room, name) values ('lobby', 'Bob')
`;
await live.sync();

await sql`update presence set status = 'typing' where connection_id = ${ada.id}`;
await live.sync();

// Closing a single socket cascades to its presence row immediately.
await bob.close();
await live.sync();

// Closing a second client (like an app server exiting) closes its proxy and cascades all its rows.
{
  await using peer = postgres(url, { proxyLapse: 5 });
  const lin = await peer.openConnection();
  await peer.as({ settings: lin.settings })`
    insert into presence (room, name) values ('lobby', 'Lin')
  `;
  await live.sync();
}
await live.sync();

await ada.close();
await live.sync();
