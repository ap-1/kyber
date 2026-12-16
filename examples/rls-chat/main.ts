import { postgres } from "kybersql";

const url = process.env.DATABASE_URL;
if (!url) throw new Error("Set DATABASE_URL to a Postgres database with kyber installed");

await using sql = postgres(url);

// Reset demo state so repeated runs print the same sequence.
await sql`truncate messages, room_members restart identity`;
await sql`insert into room_members (room, user_id) values ('general', 'ada'), ('secret', 'ada'), ('general', 'bob')`;

const asUser = (sub: string) =>
  sql.as({
    role: "authenticated",
    settings: { "request.jwt.claims": JSON.stringify({ sub }) },
  });

const ada = asUser("ada");
const bob = asUser("bob");

type Message = { id: string; room: string; author: string; body: string };

const watchFor = (label: string, client: ReturnType<typeof asUser>) =>
  client.watch(
    client<Message[]>`select id, room, author, body from messages order by id`,
    {
      key: (row) => row.id,
      onAdded: (e) => console.log(`[${label}] + #${e.row.room} ${e.row.author}: ${e.row.body}`),
      onRemoved: (e) => console.log(`[${label}] - #${e.row.room} ${e.row.author}: ${e.row.body}`),
    },
  );

await using adaFeed = await watchFor("ada", ada);
await using bobFeed = await watchFor("bob", bob);
const sync = () => Promise.all([adaFeed.sync(), bobFeed.sync()]);

// 1. Ada posts in #general: both Ada and Bob see it.
await ada`insert into messages (room, author, body) values ('general', 'ada', 'Hello everyone')`;
await sync();

// 2. Ada posts in #secret: RLS hides it from Bob.
await ada`insert into messages (room, author, body) values ('secret', 'ada', 'Launch plans')`;
await sync();

// 3. Adding Bob to #secret delivers the existing secret message live.
console.log("--- adding bob to #secret ---");
await sql`insert into room_members (room, user_id) values ('secret', 'bob')`;
await sync();

// 4. Removing Bob from #secret removes it from Bob's feed live.
console.log("--- removing bob from #secret ---");
await sql`delete from room_members where room = 'secret' and user_id = 'bob'`;
await sync();
