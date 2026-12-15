# Many subscribers and games

A live query watched by thousands of clients still costs one rerun per commit, and calling `watch()` per socket shares one subscription whenever the query, parameters, and identity match:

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

Each handle still keeps its own `data` and callbacks, so each socket serializes the change separately. Holding one watch per room and fanning out in your app serializes each change once:

```ts
const sockets = new Set<WebSocket>(); // the room's sockets, added as they join
await sql<{ id: number; body: string }[]>`select id, body from messages where room = ${room} order by id desc limit 50`.watch({
  onAdded: (e) => {
    const message = JSON.stringify(e.row); // once per change
    for (const socket of sockets) socket.send(message);
  },
});
```

Measured with 10,000 subscribers watching one room's last 20 messages in one process, inserting one row at a time (`kybersql/bench/fanout.ts`, Postgres 18.6 on an M1 Max at load averages of 13 to 16):

| How the app watches | Last subscriber saw it, median | App CPU per message |
| --- | --- | --- |
| A `watch()` per subscriber, each with `share: false` | 220 ms | 263 ms |
| A `watch()` per subscriber | 15 ms | 19 ms |
| One `watch()`, sent on by the app | 0.6 ms | 1.2 ms |

## A room on one app process

Route all clients of a room to the same app process, for example by hashing the room ID at the load balancer. That keeps one room to one subscription. Without sticky routing, every app process with a client in that room holds its own subscription, adding one extra worker delivery per change.

## Access at join

Check room membership once when a client connects, then watch the room under a shared role that can read all messages:

```ts
const [member] = await sql`select 1 from members where room = ${room} and user_id = ${userId}`;
if (!member) return socket.close(4403, "not a member");
const live = await sql`select id, body from messages where room = ${room} order by id desc limit 50`.watch();
```

Using `sql.as()` for per-viewer row-level security creates a separate live query per viewer. Each identity's rerun takes about 18 µs of worker CPU per message ([measured](design.md#matching-at-scale)), so 100,000 viewers in one room would burn ~1.8 s of worker time on every message.

## Per-tick state

Positions, cursors, presence, and typing status can live in tables watched by live queries, written as one commit per tick:

```ts
// every 50 ms: every player's position in one statement
await sql`update players p set x = u.x, y = u.y from unnest(${ids}::int[], ${xs}::real[], ${ys}::real[]) u(id, x, y) where p.id = u.id`;
```

Measured with one transaction per tick moving every player and one live query per zone (`kybersql/bench/ticks.ts`, same machine):

| Players, zones | Ticks a second, aiming at 20 | Commit per tick | Commit to event, median | Worker |
| --- | --- | --- | --- | --- |
| 1,000, 50 | 20.1 | 3.2 ms | 5.0 ms | 6% of a core |
| 10,000, 500 | 20.0 | 46 ms | 34 ms | 54% of a core |
| 50,000, 500 | 3.1 | 328 ms | 162 ms | 54% of a core |

When to keep high-frequency state outside Postgres:

- **Past ~10,000 players at 20 Hz:** The write saturates Postgres before Kyber does. Keep positions in the room process's memory, broadcast them directly on its tick, and flush checkpoints to Postgres every few seconds (plus on important game events). Live queries then feed scoreboards, lobbies, and dashboards from those checkpoints.
- **Transient fire-and-forget events:** Reactions, pings, and per-frame input that need sub-tick latency belong in the room process or a dedicated pub/sub like Redis or NATS. Kyber only delivers committed transactions.

## Queues and `LISTEN`/`NOTIFY`

Fan-out does not need a queue. Work queues like [pgmq](https://github.com/pgmq/pgmq) deliver each message to a single consumer, and `LISTEN`/`NOTIFY` serializes every notifying commit in the cluster on one lock ([`async.c`](https://github.com/postgres/postgres/blob/REL_19_STABLE/src/backend/commands/async.c#L1295)). A live query already delivers changes to every subscriber via shared memory into your app process.

## Where the milliseconds go

| Step | Time |
| --- | --- |
| Commit to the event in the app process | 0.3 ms at the median, on the machine above |
| App process to a player | Half the player's round trip |
| The browser draws it | Up to a frame, 16.7 ms at 60 Hz |

Each database has one worker process that reruns its live queries sequentially. Adding cores speeds up database writes, not a single worker's live-query loop.
