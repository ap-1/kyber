# The client protocol

A live query is a few SQL function calls over an ordinary Postgres connection, so any driver in any language can run one. This page, for kyber 0.1.1, is what a client implements. A live query in psql, its first result, and the edits two commits made:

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

Its results arrive through `kyber.next`, on channel 42, after the last body read (0), waiting up to 2 seconds:

```sql
select * from kyber.next(42, 0, 2000, 850540149151332);
```

```
 seq | sub |                                                                        body
-----+-----+----------------------------------------------------------------------------------------------------------------------------------------------------
   4 |   2 | {"cols":[["id",23],["title",25]],"rows":[["1","Write the docs"]],"txids":[],"n":1,"digest":"1:2b0949cfb3d91156:2b0949cfb3d91156:2b0949cfb3d91156"}
```

After an insert and an update, the next read starts from seq 4, which it acknowledges:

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

A query no commit can track is refused in its first body:

```
  10 |   8 | {"error":"The query calls now(), whose value changes with no write, so no commit can say when its result changes","code":"0A000","n":1}
```

## Functions

`kybersql` is the reference client (`kybersql/src/live.ts`), and the [design notes](design.md) say why the server behaves as it does. A client calls six functions. Every other function in the `kyber` schema is outside this protocol.

| Function | Returns | What a client uses it for |
| --- | --- | --- |
| `kyber.subscribe(channel bigint, query text, params text[], settings text[], as_role regrole)` | `id`, `epoch`, `lease` | Starting one live query |
| `kyber.next(channel bigint, after bigint, wait_ms int, epoch bigint, until_lsn pg_lsn, for_sub bigint)` | rows of `seq`, `sub`, `body` | Reading results, and acknowledging those read |
| `kyber.unsubscribe(id bigint)` | nothing | Ending one |
| `kyber.position()` | `pg_lsn` | A position past every commit visible now, for catching up |
| `kyber.server()` | JSON text | The worker's state; `waiting` while it waits for its slot |
| `kyber.log_standby_snapshot()` | `pg_lsn` | Called on a primary while a standby's worker waits for it |

`kyber.version()` returns the version a server runs.

## Channels, leases and epochs

A client process picks a random channel number, from 1 to 2⁶³ − 1, and starts all its live queries on it. A channel belongs to the database and the role that call it. Any connection of a pool can call these functions for it.

**Lease.** A channel loses its subscriptions when:

- its client makes no progress for 60 seconds, acknowledging nothing while bodies wait for it;
- it falls too far behind, or loses its place in a full table.

Each loss starts a new lease, numbered upward. `kyber.subscribe` returns the lease the subscription joined, and `kyber.next` reports a loss on sub 0 as `{"expired":true,"told":<lease>,"epoch":<epoch>}`. The client keeps `told`, the newest lease it has heard of:

- a reply or notice naming a lease newer than `told` means every subscription the client holds is gone: it calls `kyber.unsubscribe` on each, then subscribes each again;
- a `kyber.subscribe` reply naming a lease older than `told` was made under a lost lease: the client unsubscribes it and subscribes again.

**Epoch.** Every subscription lives in the worker's memory, and the worker's epoch names it. `kyber.subscribe` returns the epoch, and `kyber.next` takes the one the client knows. A different epoch means the worker restarted:

- `kyber.next` says so on sub 0, as `{"epoch":<epoch>}`;
- the client takes the new epoch, resets `after` to 0 and `told` to 0, and subscribes every query again;
- a `kyber.subscribe` reply with an older epoch than the client's came from a worker since replaced, and is subscribed again.

## Starting a live query

`query` is one `SELECT`. `params` are its parameters as text literals, in Postgres's input syntax: `{1,2}` for an array, `t` for a boolean, `\x00ff` for bytea. Postgres infers each parameter's type from the query, as it would for an untyped literal.

A driver that only sends parameters as binary can bind them in their own types and let Postgres make the text, in the session whose settings the worker will read it under:

```sql
select * from kyber.subscribe($3, $4, array[$1::text, $2::text], $5, $6)
```

`settings` is a flat list of names and values, applied over the role's own settings as a login's are: `array['TimeZone', 'UTC', 'DateStyle', 'ISO, MDY']`. The worker runs the query with no client's session, so it reads text, and writes each row's values, under these settings. A client sends:

1. `TimeZone` and `DateStyle`, as the server reported them on its connection;
2. every setting its connection set at startup, through `options` or as a startup parameter, except `application_name`, `client_encoding`, `database`, `options`, `replication`, `role`, `session_authorization`, `user` and `kyber.*`;
3. the settings of the identity the query runs as, which outrank the two above.

A live query whose results should go out as soon as it has them, rather than with the other queries a commit reached on the channel, adds `kyber.deliver_together` set to `off` ([design](design.md#delivery)).

`as_role` runs the query as another role, one the calling role may `SET ROLE` to, under that role's privileges and row-level security. Null runs it as the calling role. A client passes a name as written:

```sql
quote_ident(name)::regrole
```

A failed `kyber.subscribe` is retried after a pause when its SQLSTATE is `53200` (no room for the request yet) or the connection was lost. Any other error ends the live query. Without the extension in the database, the call fails with an undefined function.

## Reading

One connection per client calls `kyber.next` in a loop, with `wait_ms` at 5000, through one prepared statement, so no read is parsed or described again. Each call acknowledges every body up to `after`, and returns those after it, each read once:

| `sub` | What `body` is |
| --- | --- |
| A subscription's id | Its result, its edits, an error or a warning |
| `0` | A notice for the channel: `expired`, `epoch`, `waiting` or `failed`, or to a read sent ahead, `ahead` |
| `-1` | Where the worker got to, after the bodies before it ([Catching up](#catching-up)) |
| `-2` | Aliases: bodies the worker sent once for several subscriptions |

The client passes the highest `seq` it has applied as `after`. A read can return bodies an earlier read already returned, so a client applies each `seq` once. A body may name a subscription whose `kyber.subscribe` reply the client has not read yet: it waits for the subscribe calls in flight before dropping it.

### Reading ahead

One read at a time brings at most one reply a round trip. Results that come faster wait for the next read to arrive, up to a round trip. A client can send its next reads before the last one's reply comes, on the same connection, with `wait_ms` negated:

```sql
select * from kyber.next(42, 6, 5000, 850540149151332);
select * from kyber.next(42, 6, -5000, 850540149151332);
```

Postgres runs a connection's statements in turn, so when one read returns, the next already waits. A read sent ahead depends on the read before it on that connection:

| The read before it | What the read sent ahead does |
| --- | --- |
| Returned bodies of the same channel and lease, from the same worker, in a transaction that committed | Takes up after the last body that read returned, and after the proof it returned, then waits up to `-wait_ms` as any read does. Its `after` still acknowledges |
| Returned none, returned a notice, raised, failed with its statement or savepoint, or was of another channel | Returns at once, one row on sub `0`: `{"ahead":false}`. It reads nothing, and the client reads again as usual |

A read sent ahead with nothing to return doesn't wait on a crowded channel. A channel is crowded while the worker holds a first result back for room there, or while bodies already read take more than half its budget. Only the acknowledgements in the reads behind it make room there. So it returns no rows at once, and each read behind it returns `{"ahead":false}`.

A client reads ahead only where `kyber.read_ahead` is `on` in `pg_settings` on that connection, after a read there has loaded the library. A library before this one doesn't define it, and `pg_settings` leaves out a value a connection set for a setting no library defines. Behind a pooler that hands one client connection's statements to several server connections, a read sent ahead after a reply that brought bodies can still get `{"ahead":false}`. A client then reads one at a time on that connection.

kybersql takes the round trip as the shortest of that query and its reads, and counts the rate of publications over the last four round trips, or 100 ms where those are shorter. While more than one arrives a round trip at that rate, it keeps one read in flight per publication plus one, up to 16, and each read it sends ahead waits at most a second. Otherwise it reads one at a time, as it does on a local connection and after a reply that brings nothing.

### Publications

The bodies one batch of reruns wrote for a channel form one publication. All but the last carry `"continues":true`, and a publication can span several reads. A client acknowledges each read but applies nothing until the last body of the publication arrives, then applies them all at once. Every live query a commit changed then changes together.

### Aliases

When subscriptions on a channel would get the same body word for word, the worker writes it once. A body on sub `-2` lists who else gets it:

```json
{"same":"<seq> <sub>:<n> <sub>:<n>;<seq> <sub>:<n>"}
```

Each `<sub>:<n>` gets a copy of the body at `<seq>`, with `n` replaced by its own. The named body is earlier in the same publication. Two subscriptions to one query, after an insert:

```
 seq | sub |                                                                  body
-----+-----+-----------------------------------------------------------------------------------------------------------------------------------------
   7 |   2 | {"edits":[["a",1,["2","Two"]]],"txids":["776"],"n":2,"digest":"2:b0ca4d25e1a47345:1b4a4d1436ef7210:ab800031d74b0155","continues":true}
   9 |  -2 | {"same":"7 5:2"}
```
 An alias whose body the client no longer has is a lost body: that subscription repairs ([below](#repair)).

## Bodies

**Whole result.** A first result, and any result after its columns changed:

```json
{"cols":[["id",23],["title",25]],"rows":[["1","Write the docs"]],"txids":[],"n":1,"digest":"1:…"}
```

`cols` names each column and its type's OID. Each value is that type's text output under the subscription's settings, or `null`. A column of a type the database created (an enum, a domain, a composite) is decoded once the client has looked it up.

**Edits.** Every later result, as edits to the rows the client holds, applied in order. Each index is into the list as the edits before it left it:

| Edit | Meaning |
| --- | --- |
| `["r", i]` | Remove the row at `i` |
| `["a", i, row]` | Insert `row` at `i`, where `i` is at most the length |
| `["m", from, to]` | Remove the row at `from`, then insert it at `to` |

Rows match by their whole content, so an update arrives as a removal and an addition. Edits empty of changes mean commits reached the query and changed nothing, or that the result before them already showed the commits they name, which the worker decoded only after it ran. `txids` names the committed transactions this result is the first to name, as `pg_current_xact_id()::text` prints them, and the result shows each of them.

**Errors and warnings.** Neither carries a result:

| Body | Meaning |
| --- | --- |
| `{"error":<message>,"code":<SQLSTATE>,"n":…}` | The subscription is gone |
| `{"warning":{"kind":"slow"\|"delayed","ms":…,"message":…}}` | The query goes on. It has no `n`. A client logs it, and skips a kind it does not know |

**Channel notices** arrive on sub 0:

| Body | What the client does |
| --- | --- |
| `{"epoch":<epoch>}` | Takes the epoch and subscribes everything again |
| `{"expired":true,"told":<lease>,"epoch":<epoch>}` | Subscribes everything again, if `epoch` is its own and `told` is newer |
| `{"waiting":{"for":"transactions"\|"logical_wal"\|"primary","seconds":…,"blockers":[…]},"epoch":<epoch>}` | Tells the user what the first result waits for ([design](design.md#the-slot)) |
| `{"failed":<message>}` | Ends every live query on the channel with the message |

### Turning edits into row events

The protocol carries edits on whole rows. Events keyed by the user's own identity, `added`, `changed` and `removed` with Firestore's index counting, are the client's to compute, from the last rows and the new ones (`kybersql/src/diff.ts`). A `changed` edit marked `same` moves a row whose content is as it was, so kybersql keeps the object that row was.

## Checking each result

Every result body carries two checks, and a client that fails either repairs:

- **`n`**, the delivery number: 1 for the first whole result, and one more for each body after it. Edits whose `n` is not the last one plus one were not meant for the rows the client holds. A whole result replaces whatever came before, whatever its `n`.
- **`digest`**, the result as the worker holds it after this run: `<rows>:<xor>:<first>:<last>`. That is the row count, then three 64-bit hashes in 16 lowercase hexadecimal digits: the XOR of every row's hash, the first row's, and the last row's, each `0000000000000000` for an empty result.

A row's hash is FNV-1a 64 over its values in order:

```text
hash = 0xcbf29ce484222325
for each value in the row:
  bytes = 0xffffffff as 4 bytes, little-endian            if the value is null
        = its UTF-8 length as 4 bytes, little-endian, then its UTF-8 bytes
  for each byte b: hash = (hash xor b) × 0x100000001b3 mod 2⁶⁴
```

Edits can keep the XOR up to date row by row: XOR in each row added, and each row removed.

### Repair

| What the client finds | What it does |
| --- | --- |
| A gap in `n`, an edit's index out of range, a digest that differs, or a lost alias | Unsubscribes, subscribes again, and delivers the new whole result as a resync, as events from what it delivered last |
| The digest of a whole result differs 3 times in a row | Ends the live query: the client does not read the values as the worker wrote them |
| A newer lease, or a new epoch | Subscribes every query again, as above |
| A lost connection | Reads again; the epoch says whether anything was lost |

## Catching up

**`sync()`**: a result that reflects every transaction committed before the call. The client takes `kyber.position()`, then calls `kyber.next` with it as `until_lsn` and the subscription's id as `for_sub`. The call returns once the worker has written that subscription's results up to that position, or once `wait_ms` passes. It ends with a row on sub `-1`:

```json
{"processed":"0/186F6F8","told":1}
```

The client has caught up when `processed` reaches the position, its epoch has not changed, and `told` is the lease it knows. Otherwise it calls again, within its own deadline.

**`awaitTxId(txid)`**: a result that reflects one transaction. A result whose `txids` names it answers at once. Otherwise the client reads `pg_xact_status(txid::xid8)`:

- `committed`: catches up to a position taken after that;
- `in progress`: asks again;
- `aborted`, or null where Postgres has forgotten the transaction: rejects.

Proofs ([below](#proofs)) answer most awaits with no statement at all.

## On a standby

From Postgres 16, a standby can run the worker ([design](design.md#on-a-standby)). The client splits its calls:

| On the standby | On the primary |
| --- | --- |
| `kyber.subscribe`, `kyber.unsubscribe`, `kyber.next` | `kyber.position()`, `pg_xact_status` |
| `kyber.server()`, while it reports `waiting` for the primary | `kyber.log_standby_snapshot()` every few seconds meanwhile, until the first result |

A server in front of Postgres can route instead, with one URL. It adds the ParameterStatus `kyber.live = routed` to each connection to the primary. A client that sees it opens its `kyber.next` connection with the startup setting `kyber.live = on`, which that server sends to the standby.

Before each `kyber.subscribe`, the client reads `kyber.position()` on the primary. It sets that position as `kyber.subscribe_after` in the statement that subscribes:

```sql
with ready as materialized (
  select pg_catalog.set_config('kyber.subscribe_after', '0/3000060', true)
)
select id, epoch, lease from ready, lateral kyber.subscribe(42, 'select id, title from todos order by id')
```

The worker holds the new live query until the standby has replayed that far, so its first result shows every commit made before the client asked. One the standby doesn't reach within 10 seconds is refused, in a first body with SQLSTATE `55000` that says how far replay got. A primary ignores the setting, so a client whose `kyber.next` connection reports `in_hot_standby = off` skips the read.

## Proofs

Proofs are optional: a client can leave them out and still deliver every result correctly. A proof rides on every reply that asks for one, so kybersql asks only once an await has waited. Until then it passes the largest serial, `-1 - ((2^62 - 1) << 1)`: no proof is newer, and an await's nudge still returns the read. It also asks, woken, after a first result that came with no proof, until a proof places that live query.

A proof says which recent commits every result on the channel shows, so an `awaitTxId()` costs no trip. A client asks for proofs by passing `-1 - (serial << 1 | wake)` as `for_sub`, with no `until_lsn`. `serial` is the newest proof it holds, and with `wake` set the call returns for the next one. A proof arrives on sub `-1`, after the read's bodies:

```json
{"serial":"…","newest":"…","mask":"…","epoch":"…","told":…,"except":["<sub>",…]}
```

Bit `i` of `mask` says the commit of transaction `newest − i` is shown in every subscription's results but those in `except`. It counts for a subscription only from the first proof newer than the one the client held when that subscription's first result arrived, on a read that asked for proofs. A first result that came on a read that asked for none places its subscription at the first proof a later read brings, and only proofs newer than that one count. [Catching up](design.md#catching-up) has the rules.
