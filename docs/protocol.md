# The client protocol

A Kyber client speaks plain SQL over an ordinary Postgres connection, with no broker or sidecar. One dedicated connection loops on `kyber.next()`, blocking on a Postgres condition variable with `xmin` released until diffs arrive rather than polling on a timer:

```js
import { randomBytes } from "node:crypto";
import { Client } from "pg";

const QUERY = "select id, title from todos where owner = $1 order by id";
const PARAMS = ["ada"];

function applyBody(rows, msg) {
  if (msg.error) throw new Error(`${msg.code ?? ""}: ${msg.error}`);
  if (msg.warning) return rows; // non-fatal slow/delayed warning
  if (msg.rows) return msg.rows; // initial snapshot or column change
  for (const op of msg.edits ?? []) {
    if (op[0] === "r") rows.splice(op[1], 1);
    else if (op[0] === "a") rows.splice(op[1], 0, op[2]);
    else if (op[0] === "m") rows.splice(op[2], 0, rows.splice(op[1], 1)[0]);
  }
  return rows;
}

const db = new Client({ connectionString: process.env.DATABASE_URL });
await db.connect();

// one 64-bit channel per client process; one listener connection multiplexes all its queries
const channel = ((randomBytes(8).readBigUInt64BE() % (2n ** 63n - 1n)) + 1n).toString();
const subscribe = async () => {
  const { rows: [sub] } = await db.query(
    "select id, epoch, lease from kyber.subscribe($1, $2, $3)",
    [channel, QUERY, PARAMS],
  );
  return { id: sub.id, epoch: sub.epoch, lease: BigInt(sub.lease) };
};

let running = true;
process.on("SIGINT", () => { running = false; });

let { id: subId, epoch, lease: told } = await subscribe();
let after = 0n;
let rows = [];
let pending = [];

const resubscribe = async (resetEpoch = false) => {
  rows = [];
  pending = [];
  const next = await subscribe();
  if (resetEpoch || next.epoch !== epoch) {
    after = 0n;
    told = next.lease;
  } else if (next.lease > told) {
    told = next.lease;
  }
  subId = next.id;
  epoch = next.epoch;
};

try {
  while (running) {
    // blocks inside Postgres on a condition variable until diffs arrive (or 5s idle timeout),
    // releasing its xmin while waiting and acknowledging every delivery up to `after`
    const res = await db.query(
      "select seq, sub, body from kyber.next($1, $2, 5000, $3)",
      [channel, after.toString(), epoch],
    );

    for (const row of res.rows) {
      const msg = JSON.parse(row.body);

      if (row.sub === "0") {
        if (msg.failed) throw new Error(msg.failed);
        if (msg.expired && String(msg.epoch) === epoch && BigInt(msg.told) > told) {
          told = BigInt(msg.told);
          await resubscribe();
          break;
        }
        if (!msg.waiting && msg.epoch !== undefined && String(msg.epoch) !== epoch) {
          await resubscribe(true);
          break;
        }
        continue;
      }

      const seq = BigInt(row.seq);
      if (seq <= after) continue;
      after = seq;

      if (row.sub === subId) pending.push(msg);
      if (msg.continues) continue; // wait for the final body of this publication

      if (pending.length > 0) {
        for (const body of pending) rows = applyBody(rows, body);
        pending = [];
        console.log(JSON.stringify(rows));
      }
    }
  }
} finally {
  await db.query("select kyber.unsubscribe($1)", [subId]).catch(() => {});
  await db.end();
}
```

One listener connection multiplexes every subscription on the channel by `row.sub`, and passing `after` on each call acknowledges earlier deliveries so Postgres frees shared memory.

## Wire session in `psql`

This spec targets Kyber `0.2.0`. Here is a full session in `psql` — initial result plus edits from two commits:

```sql
create table todos (id int primary key, owner text, title text);
insert into todos values (1, 'ada', 'Write the docs');

select * from kyber.subscribe(42, 'select id, title from todos where owner = $1 order by id', array['ada']);
```

```
 id |      epoch      | lease
----+-----------------+-------
  2 | 850540149151332 |     1
```

Read results through `kyber.next` on channel `42`, starting after sequence `0` and waiting up to 2 seconds:

```sql
select * from kyber.next(42, 0, 2000, 850540149151332);
```

```
 seq | sub |                                                                        body
-----+-----+----------------------------------------------------------------------------------------------------------------------------------------------------
   4 |   2 | {"cols":[["id",23],["title",25]],"rows":[["1","Write the docs"]],"txids":[],"n":1,"digest":"1:2b0949cfb3d91156:2b0949cfb3d91156:2b0949cfb3d91156"}
```

After an insert and an update, pass `after = 4` to acknowledge sequence `4` and read the next edits:

```sql
insert into todos values (2, 'ada', 'Ship it');
update todos set title = 'Write the quickstart' where id = 1;
select * from kyber.next(42, 4, 2000, 850540149151332);
```

```
 seq | sub |                                                                        body
-----+-----+----------------------------------------------------------------------------------------------------------------------------------------------------
   5 |   2 | {"edits":[["a",1,["2","Ship it"]]],"txids":["756"],"n":2,"digest":"2:6b9f45d7f5c99a2e:2b0949cfb3d91156:40960c1846108b78"}
   6 |   2 | {"edits":[["r",0],["a",0,["1","Write the quickstart"]]],"txids":["757"],"n":3,"digest":"2:a794340e8a3844c6:e7023816cc28cfbe:40960c1846108b78"}
```

An untrackable query is refused in its first body:

```
  10 |   8 | {"error":"The query calls now(), whose value changes with no write, so no commit can say when its result changes","code":"0A000","n":1}
```

## Functions

`kybersql` is the reference client (`kybersql/src/live.ts`), and [design.md](design.md) explains the server behavior. A client calls six functions (plus `kyber.version()` to check the server version); all other functions in schema `kyber` sit outside this protocol:

| Function | Returns | What a client uses it for |
| --- | --- | --- |
| `kyber.subscribe(channel bigint, query text, params text[], settings text[], as_role regrole)` | `id`, `epoch`, `lease` | Starting one live query |
| `kyber.next(channel bigint, after bigint, wait_ms int, epoch bigint, until_lsn pg_lsn, for_sub bigint)` | rows of `seq`, `sub`, `body` | Reading results and acknowledging prior reads |
| `kyber.unsubscribe(id bigint)` | nothing | Ending a subscription |
| `kyber.position()` | `pg_lsn` | A flushed WAL position past every visible commit, for catching up |
| `kyber.server()` | JSON text | Worker state, including `waiting` while creating its slot |
| `kyber.log_standby_snapshot()` | `pg_lsn` | Primary helper called while a standby's worker waits for a snapshot |

## Channels, leases and epochs

Each client process picks a random channel ID from `1` to `2⁶³ − 1` and runs all its live queries on it. Channels are scoped to `(database, calling role)` and may be called from any connection in a pool.

**Lease.** A channel loses its subscriptions when:

- the client acknowledges nothing for 60 seconds while bodies are queued;
- the channel falls too far behind or gets evicted under memory pressure.

Each loss increments the lease number. `kyber.subscribe` returns the active lease, and `kyber.next` reports a loss on sub `0` as `{"expired":true,"told":<lease>,"epoch":<epoch>}`. Track `told` (the newest lease seen):

- If a reply or notice reports a lease newer than `told`, all existing subscriptions are gone: unsubscribe them and resubscribe everything.
- If a `kyber.subscribe` reply reports a lease older than `told`, it joined a dead lease: unsubscribe and resubscribe it.

**Epoch.** Subscriptions live in worker memory and are scoped to the worker's `epoch`. `kyber.subscribe` returns the epoch and `kyber.next` checks against it. A changed epoch means the worker restarted:

- `kyber.next` reports `{"epoch":<epoch>}` on sub `0`.
- Adopt the new epoch, reset `after = 0` and `told = 0`, and resubscribe every query.
- Resubscribe any `kyber.subscribe` reply whose epoch is older than the client's current epoch.

## Starting a live query

Pass a single `SELECT` in `query` and Postgres text-syntax parameters in `params` (`{1,2}` for arrays, `t` for booleans, `\x00ff` for `bytea`). Postgres infers parameter types from the query just like untyped literals.

Drivers that only bind binary parameters can let Postgres format them to text under the session's settings:

```sql
select * from kyber.subscribe($3, $4, array[$1::text, $2::text], $5, $6)
```

Pass `settings` as a flat key/value array (`array['TimeZone', 'UTC', 'DateStyle', 'ISO, MDY']`). Because the worker runs outside any client session, send:

1. `TimeZone` and `DateStyle` reported by the server on this connection;
2. every startup parameter (`options` or startup packet), excluding `application_name`, `client_encoding`, `database`, `options`, `replication`, `role`, `session_authorization`, `user`, and `kyber.*`;
3. per-identity settings (highest precedence).

Optional per-subscription `kyber.*` settings in that array:

- `'kyber.deliver_together', 'off'` — deliver this query's results immediately rather than grouped with sibling queries on the same channel ([design](design.md#delivery)).
- `'kyber.throttle', '100'` — deliver at most once per 100 ms tick, up to 60000 ([design](design.md#throttled-queries)); each body carries the net edits since the last one, `txids` lists every transaction covered, and values outside that range fail `kyber.subscribe` with SQLSTATE `22023`.

Older workers ignore `kyber.throttle` and deliver every commit. To tell them apart, load the library, then look for the setting (`false` means the client must throttle for itself):

```sql
with v as materialized (select kyber.version())
select current_setting('kyber.throttle', true) is not null from v;
```

Pass `as_role` (or `NULL` for the calling role) to run under another role the caller may `SET ROLE` to, preserving exact identifier case:

```sql
quote_ident(name)::regrole
```

Retry failed `kyber.subscribe` calls after a short pause on SQLSTATE `53200` (request queue full) or connection loss. Any other error terminates the live query (missing extension surfaces as undefined function).

## Reading

Dedicate one connection per client to call `kyber.next` in a loop (`wait_ms = 5000`) via one prepared statement. When nothing is queued, the backend drops its `xmin` (outside an explicit transaction block at `READ COMMITTED`) and sleeps on a Postgres condition variable until the worker queues diffs or `wait_ms` expires. Each call acknowledges everything up to `after` and returns subsequent rows:

| `sub` | What `body` is |
| --- | --- |
| Subscription ID | Initial result, edits, error, or warning |
| `0` | Channel notice: `expired`, `epoch`, `waiting`, `failed`, or `ahead` |
| `-1` | Worker progress / commit proof after preceding bodies ([Catching up](#catching-up)) |
| `-2` | Aliases reusing an earlier body across multiple subscriptions |

Pass the highest applied `seq` as `after` and deduplicate by `seq` (reads may overlap). If a body arrives for a subscription whose `kyber.subscribe` reply is still in flight, buffer it until in-flight subscribes resolve before discarding.

### Reading ahead

Sequential reads cap throughput at one batch per network round trip. Pipeline reads on the same connection by negating `wait_ms`:

```sql
select * from kyber.next(42, 6, 5000, 850540149151332);
select * from kyber.next(42, 6, -5000, 850540149151332);
```

Because Postgres executes pipelined statements sequentially, the next read begins waiting the instant the previous one returns. Its behavior depends on the immediately preceding statement on that connection:

| Previous read on connection | Read-ahead behavior |
| --- | --- |
| Returned bodies for the same channel, lease, and worker in a committed transaction | Continues after the last body/proof returned and waits up to `-wait_ms`. Its `after` still acknowledges. |
| Returned empty, returned a notice, errored, rolled back, or targeted another channel | Returns immediately with one row on sub `0`: `{"ahead":false}`. Resume normal reads. |

Read-ahead rules and pacing:

- **Crowded channels:** If nothing is ready and the channel is crowded (holding back a first result, or read bodies exceed half its budget), a read-ahead returns empty immediately rather than waiting — letting trailing acknowledgements free space and turning subsequent read-aheads into `{"ahead":false}`.
- **Feature detection and poolers:** Only read ahead when `pg_settings` reports `kyber.read_ahead = on` after loading the library (older builds omit the setting). Behind a transaction pooler that splits statements across backends, read-aheads return `{"ahead":false}` even after bodies arrive; fall back to one read at a time.
- **How `kybersql` paces reads:** Measures RTT as the fastest read/check and counts publications over the last 4 RTTs (min 100 ms). Above 1 publication/RTT, it pipelines `publications_per_rtt + 1` reads (capped at 16, each waiting ≤1 s); otherwise it reads one at a time.

### Publications

All bodies from one worker pass form a single publication; every body except the last carries `"continues":true` and may span multiple `kyber.next` calls. Acknowledge every read, buffer until the final body arrives (no `"continues":true`), and apply the whole publication atomically.

### Aliases

When multiple subscriptions on a channel receive the exact same body, the worker writes it once and emits an alias list on sub `-2`:

```json
{"same":"<seq> <sub>:<n> <sub>:<n>;<seq> <sub>:<n>"}
```

Each `<sub>:<n>` receives a copy of the earlier body at `<seq>` (always within the same publication) with `n` set to its own delivery number. Example for two subscriptions watching one query:

```
 seq | sub |                                                                  body
-----+-----+-----------------------------------------------------------------------------------------------------------------------------------------
   7 |   2 | {"edits":[["a",1,["2","Two"]]],"txids":["776"],"n":2,"digest":"2:b0ca4d25e1a47345:1b4a4d1436ef7210:ab800031d74b0155","continues":true}
   9 |  -2 | {"same":"7 5:2"}
```

If the referenced body is missing, treat it as lost and repair that subscription ([Repair](#repair)).

## Bodies

**Whole result** (initial result, or whenever column metadata changes):

```json
{"cols":[["id",23],["title",25]],"rows":[["1","Write the docs"]],"txids":[],"n":1,"digest":"1:…"}
```

`cols` lists `[column_name, type_oid]` pairs; row values are Postgres text output under the subscription's settings, or `null`. Look up custom database types (enums, domains, composites) lazily before decoding.

**Edits** (subsequent updates applied sequentially; each index reflects prior edits in the same array):

| Edit | Meaning |
| --- | --- |
| `["r", i]` | Remove row at index `i` |
| `["a", i, row]` | Insert `row` at index `i` (`0 <= i <= length`) |
| `["m", from, to]` | Remove row at `from`, then insert it at `to` |

Server edits match rows by full content, so updates arrive as a remove plus an add. Empty `edits` arrays indicate commits touched the query without changing output (or carry late-decoded `txids` already reflected earlier). `txids` lists committed `pg_current_xact_id()::text` IDs first named by this result.

**Errors and warnings:**

| Body | Meaning |
| --- | --- |
| `{"error":<message>,"code":<SQLSTATE>,"n":…}` | Subscription terminated |
| `{"warning":{"kind":"slow"\|"delayed","ms":…,"message":…}}` | Non-fatal warning (no `n`); log it and ignore unknown kinds |

**Channel notices** (sub `0`):

| Body | Client action |
| --- | --- |
| `{"epoch":<epoch>}` | Adopt new epoch and resubscribe all queries |
| `{"expired":true,"told":<lease>,"epoch":<epoch>}` | Resubscribe all queries if `epoch` matches and `told` is newer |
| `{"waiting":{"for":"transactions"\|"logical_wal"\|"primary","seconds":…,"blockers":[…]},"epoch":<epoch>}` | Report slot startup blockers to the caller ([design](design.md#the-slot)) |
| `{"failed":<message>}` | Terminate every live query on the channel with this message |

### Turning edits into row events

The wire protocol transmits whole-row edits. Keyed Firestore-style events (`added`, `changed`, `removed`) are computed client-side by diffing previous vs. next rows (`kybersql/src/diff.ts`). A `changed` edit flagged `same` marks a moved row whose content is unchanged so the client can preserve object identity.

## Checking each result

Verify two fields on every result body and repair on any mismatch:

- **`n` (delivery counter):** Starts at `1` on the first whole result and increments by `1` per body. Any gap on an `edits` body triggers repair; a whole result resets state regardless of `n`.
- **`digest`:** `<rows>:<xor>:<first>:<last>` — row count plus three 16-char lowercase hex 64-bit hashes (XOR of all row hashes, first row hash, last row hash; `0000000000000000` when empty).

Each row's hash is FNV-1a 64 over its column values in order:

```text
hash = 0xcbf29ce484222325
for each value in the row:
  bytes = 0xffffffff as 4 bytes, little-endian            if the value is null
        = its UTF-8 length as 4 bytes, little-endian, then its UTF-8 bytes
  for each byte b: hash = (hash xor b) × 0x100000001b3 mod 2⁶⁴
```

Maintain the XOR incrementally by XORing in added rows and XORing out removed rows.

### Repair

| Condition | Client action |
| --- | --- |
| Gap in `n`, out-of-range edit index, digest mismatch, or missing alias | Unsubscribe, resubscribe, and emit the new whole result as a resync diff |
| Whole-result digest fails 3 times in a row | Terminate the live query (client/server encoding mismatch) |
| Newer lease or changed epoch | Resubscribe all queries |
| Dropped connection | Reconnect and resume reading; `epoch` tells whether state was lost |

## Catching up

**`sync()`:** Read `kyber.position()`, then call `kyber.next` with `until_lsn = position` and `for_sub = sub_id`. The worker emits a trailing row on sub `-1` once caught up (or after `wait_ms`):

```json
{"processed":"0/186F6F8","told":1}
```

Sync succeeds when `processed >= position`, `epoch` is unchanged, and `told` matches your lease; otherwise loop until your deadline.

**`awaitTxId(txid)`:** Resolves immediately if a delivered `txids` array (or a [proof](#proofs)) includes `txid`. Otherwise check `pg_xact_status(txid::xid8)`:

- `committed` — run `sync()` from a position taken afterward;
- `in progress` — retry;
- `aborted` or `null` — reject.

## On a standby

From Postgres 16, a physical standby can run the worker ([design](design.md#on-a-standby)). Split calls across both servers:

| On the standby | On the primary |
| --- | --- |
| `kyber.subscribe`, `kyber.unsubscribe`, `kyber.next` | `kyber.position()`, `pg_xact_status` |
| `kyber.server()` (while `waiting` on primary) | `kyber.log_standby_snapshot()` every few seconds until first result |

A routing proxy can expose a single URL instead: it sends ParameterStatus `kyber.live = routed` on primary connections, and the client opens its `kyber.next` connection with startup setting `kyber.live = on` for the proxy to route to the standby.

Before each `kyber.subscribe`, read `kyber.position()` on the primary and pass it via `kyber.subscribe_after` in the same statement:

```sql
with ready as materialized (
  select pg_catalog.set_config('kyber.subscribe_after', '0/3000060', true)
)
select id, epoch, lease from ready, lateral kyber.subscribe(42, 'select id, title from todos order by id')
```

The standby holds the subscription until replay reaches that LSN (failing with SQLSTATE `55000` after 10 seconds if stalled). Primaries ignore the setting, so clients seeing `in_hot_standby = off` on their `kyber.next` connection can skip reading `kyber.position()`.

## Proofs

Proofs are optional: clients can skip them completely, though enabling them lets `awaitTxId()` resolve in zero round trips. Request proofs by passing `for_sub = -1 - (serial << 1 | wake)` with no `until_lsn` (`serial` = newest proof held; `wake = 1` returns as soon as a newer proof exists). Proofs arrive on sub `-1`:

```json
{"serial":"…","newest":"…","mask":"…","epoch":"…","told":…,"except":["<sub>",…]}
```

How proof matching works:

- **Bitmask semantics:** Bit `i` of `mask` confirms that transaction `newest − i` is reflected in every subscription on the channel except those listed in `except`.
- **Subscription placement:** A proof applies to a subscription only after the first proof newer than the one held when that subscription's first result arrived (or, if the first result came without requesting proofs, strictly newer than the first proof received afterward). See [Catching up](design.md#catching-up).
- **On-demand polling:** To avoid sending proofs unnecessarily, `kybersql` passes the sentinel `-1 - ((2^62 - 1) << 1)` until an `awaitTxId()` actually waits (and briefly after a first result to place it).
