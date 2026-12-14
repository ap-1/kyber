# Many subscribers and games

A live query that many clients watch costs one rerun per commit, whatever the number of clients. The app carries each change on to its sockets.

## One watch per query

Watch each distinct query once per app process, and send each change to every socket that wants it. A `watch()` per socket does the first for you: the `watch()`es of one client with the same query, parameters and identity share one subscription.

```ts
import { postgres } from "kybersql";

const sql = postgres(process.env.DATABASE_URL);

wss.on("connection", async (socket, request) => {
  const room = Number(new URL(request.url!, "http://app").searchParams.get("room"));
  // one subscription for the room, however many sockets watch it
  const live = await sql<{ id: number; body: string }[]>`select id, body from messages where room = ${room} order by id desc limit 50`.watch({
    key: (m) => m.id,
    onAdded: (e) => socket.send(JSON.stringify(e.row)),
  });
  socket.send(JSON.stringify(live.data));
  socket.on("close", () => live.close()); // the last close() unsubscribes
});
```

Each handle has its own `data` and events, so each socket's change is serialized on its own. One watch per room, fanned out by the app, serializes each change once:

```ts
const sockets = new Set<WebSocket>(); // the room's sockets, added as they join
await sql<{ id: number; body: string }[]>`select id, body from messages where room = ${room} order by id desc limit 50`.watch({
  onAdded: (e) => {
    const message = JSON.stringify(e.row); // once per change
    for (const socket of sockets) socket.send(message);
  },
});
```

One room's last 20 messages watched by 10,000 subscribers in one process, then one insert at a time (`kybersql/bench/fanout.ts`, Postgres 18.6 on an M1 Max at load averages of 13 to 16):

| How the app watches | Last subscriber saw it, median | App CPU per message |
| --- | --- | --- |
| A `watch()` per subscriber, each with `share: false` | 220 ms | 263 ms |
| A `watch()` per subscriber | 15 ms | 19 ms |
| One `watch()`, sent on by the app | 0.6 ms | 1.2 ms |

## A room on one app process

Route a room's clients to one app process, for example by hashing the room's id at the load balancer. Then one room is one subscription. Without it, each app process that holds a client of the room holds a subscription of its own, which costs the worker one more delivery per change.

## Access at join

Check that a client may read a room when it joins, then watch the room once as a role that may read all of it:

```ts
const [member] = await sql`select 1 from members where room = ${room} and user_id = ${userId}`;
if (!member) return socket.close(4403, "not a member");
const live = await sql`select id, body from messages where room = ${room} order by id desc limit 50`.watch();
```

Row-level security per viewer, through `sql.as()`, makes one query per viewer. Each identity's rerun costs about 18 µs of worker CPU per message ([measured](design.md#matching-at-scale)), so a room of 100,000 viewers would take about 1.8 s of the worker's time for every message.

## Per-tick state

Positions, cursors, presence and typing status can be rows that a live query carries, written as one commit per tick:

```ts
// every 50 ms: every player's position in one statement
await sql`update players p set x = u.x, y = u.y from unnest(${ids}::int[], ${xs}::real[], ${ys}::real[]) u(id, x, y) where p.id = u.id`;
```

One transaction per tick moving every player, one live query per zone (`kybersql/bench/ticks.ts`, the same machine):

| Players, zones | Ticks a second, aiming at 20 | Commit per tick | Commit to event, median | Worker |
| --- | --- | --- | --- | --- |
| 1,000, 50 | 20.1 | 3.2 ms | 5.0 ms | 6% of a core |
| 10,000, 500 | 20.0 | 46 ms | 34 ms | 54% of a core |
| 50,000, 500 | 3.1 | 328 ms | 162 ms | 54% of a core |

Past ten thousand players at 20 Hz the write gives out before Kyber does. At that size, keep positions in the room process's memory, send them on its own channel at its tick, and write Postgres at checkpoints: every few seconds, and on the events that matter. Live queries carry the checkpoints to scoreboards, lobbies and everything else that reads them.

Events stay outside Kyber: reactions, pings, per-frame input and anything that must arrive faster than a tick go through the app's room process or a pub/sub of its own, such as Redis or NATS. Kyber carries no message that is not a commit.

## Queues and `LISTEN`/`NOTIFY`

Fan-out needs no queue. A work queue such as [pgmq](https://github.com/pgmq/pgmq) gives each message to one reader, and `LISTEN`/`NOTIFY` serializes every notifying commit in the cluster on one lock ([`async.c`](https://github.com/postgres/postgres/blob/REL_19_STABLE/src/backend/commands/async.c#L1295)). A live query's change already reaches every subscriber, through shared memory to the app process.

## Where the milliseconds go

| Step | Time |
| --- | --- |
| Commit to the event in the app process | 0.3 ms at the median, on the machine above |
| App process to a player | Half the player's round trip |
| The browser draws it | Up to a frame, 16.7 ms at 60 Hz |

The worker is one process per database, which reruns every live query of that database in turn. A bigger server speeds up writes, not live-query work.
