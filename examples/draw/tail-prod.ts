import postgres from "kybersql"; // augmented postgres.js

interface Event {
  type: string;
  data: any;
}

const sql = postgres(process.env.DATABASE_URL); // driver


const events = sql<Event[]>`select type, data from events order by id`

console.log("Waiting for events…");
for await (const e of await events.watch()) { // live change stream!
  console.log(e.row.type, e.row.data);
}
