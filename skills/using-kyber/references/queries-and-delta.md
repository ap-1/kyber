# Live queries, pagination, aggregates, and refusals

Query shapes that stay incremental on Kyber's delta path, plus rewrites for refused constructs.

## Contents

- [Feeds, chat, and activity logs](#feeds-chat-and-activity-logs)
- [Dashboards, counters, and leaderboards](#dashboards-counters-and-leaderboards)
- [Delta-path rules](#delta-path-rules)
- [Window functions and DISTINCT](#window-functions-and-distinct)
- [Refused constructs and rewrites](#refused-constructs-and-rewrites)
- [Silent-staleness blind spots](#silent-staleness-blind-spots)

## Feeds, chat, and activity logs

Kyber has no dedicated pagination helper because an ordered `SELECT ... LIMIT` with a keyset predicate is already incremental and selective. A page read in index order stops at its last row and records a bounded interval in Kyber's priority search tree, so new writes appended past older pages check zero read sets.

### Live head of a feed or chat room

Create a composite index matching the filter and sort order, and end `ORDER BY` with a unique column:

```sql
CREATE TABLE messages (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  room text NOT NULL,
  author text NOT NULL,
  body text NOT NULL,
  sent_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX ON messages (room, sent_at DESC, id DESC);
```

Configure `types: { timestamptz: exact.timestamptz }` so `sent_at` keeps microsecond precision while `bigint` stays a JSON-safe string. Default `Date` decoding truncates to milliseconds and can skip same-millisecond rows during keyset paging:

```ts
import { postgres, exact } from "kybersql";

const sql = postgres(process.env.DATABASE_URL!, {
  types: { timestamptz: exact.timestamptz },
});

type Message = { id: string; author: string; body: string; sent_at: string };

const watchNewest = (room: string, limit: number) =>
  sql<Message[]>`
    select id, author, body, sent_at
    from messages
    where room = ${room}
    order by sent_at desc, id desc
    limit ${limit}
  `.watch({ key: (m) => m.id });

let head = await watchNewest("general", 50);
```

Each insert into the top 50 probes only the changed key and pushes the 51st row out without rerunning the query. A full rerun happens only when a delete or update shrinks the full 50-row window and needs the next row back in.

### Loading more and keyset windows

To expand a live head without a gap or flicker, open the wider watch first and close the old one once the new initial snapshot arrives:

```ts
const wider = await watchNewest("general", 100);
await head.close();
head = wider;
```

To watch an older page independently, anchor on the last row of the previous page with a row-value comparison:

```ts
function watchOlder(room: string, last: Message) {
  return sql<Message[]>`
    select id, author, body, sent_at
    from messages
    where room = ${room} and (sent_at, id) < (${last.sent_at}::timestamptz, ${last.id})
    order by sent_at desc, id desc
    limit 50
  `.watch({ key: (m) => m.id });
}

const last = head.data.at(-1);
const older = last ? await watchOlder("general", last) : null;
```

Avoid `OFFSET` in live feeds, because `OFFSET` disables the delta path and forces a full rerun on every matching commit.

### Following the tail of an append-only log

A live query holds its whole result, capped at `kyber.max_result_rows = 100,000` and `kyber.max_result_bytes = 8 MB` by default. Keep a sliding window instead of selecting an unbounded table:

```sql
SELECT id, kind, payload
FROM events
ORDER BY id DESC
LIMIT 100;
```

## Dashboards, counters, and leaderboards

Kyber keeps grouped aggregates incremental (`kyber.delta_aggregates = maintain` by default) using Postgres's own transition and inverse functions (`aggmtransfn`, `aggminvtransfn`, `aggfinalfn`), so arithmetic, scale, and overflow match Postgres.

### Incremental leaderboard

Create a table with an index on the grouping column:

```sql
CREATE TABLE scores (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  player text NOT NULL,
  points int NOT NULL
);

CREATE INDEX ON scores (player);
```

Watch the top ten players by total score (leave `sum(points)` uncast as `bigint` text if totals can exceed 2.1B):

```ts
type Score = { player: string; total: number };

const board = await sql<Score[]>`
  select player, sum(points)::int as total
  from scores
  group by player
  order by total desc, player
  limit 10
`.watch({ key: (row) => row.player });
```

For single-row ungrouped KPI queries (such as `select count(*)::int as n, coalesce(sum(points), 0)::bigint as total from scores`), plain SQL still returns a 1-element array: pass `key: () => 0` so count updates emit `changed` instead of `removed` plus `added`. Ungrouped aggregates stay maintained on 1 table or 2–5 inner-joined tables without RLS, and fall back to full reruns when combined with outer joins, RLS, or `DISTINCT`.

### Aggregate paths

| Pattern | Worker path | Notes |
| --- | --- | --- |
| `count`, `sum`, `avg` (integers and numerics), `bool_and`, `bool_or`, variances on 1 table or 2–5 inner-joined tables (no RLS) | **Maintained in memory** via Postgres transition and inverse functions | Only changed groups update; no group scan on writes |
| `min`, `max` on byte-equal types (`int`, `text`, `uuid`, `timestamptz`, `numeric(p,s)`) | **Maintained** while extremum stays; re-reads group only when current extremum leaves | Fast for monotonic appends |
| Aggregates over outer joins, RLS policies, or with `count(DISTINCT ...)` / `DISTINCT` on byte-equal types | **Probed by group** (re-reads only groups the commit touched) | Up to 4 secondary joined tables (5 tables total) |
| `string_agg`, `array_agg`, `json_agg`, or float `sum` with `ORDER BY <unique not-null cols>` on a single table | **Probed by group** | Requires a single table and a validated `NOT NULL`, non-deferrable unique index on the ordering columns |
| Aggregates over views, unordered float `sum`, unordered `string_agg`/`array_agg`/`json_agg`, `DISTINCT` on non-byte-equal types (except `count`), unscaled `numeric` in `GROUP BY`/`min`/`max`, grouping by expression, or `GROUPING SETS` | **Full rerun** | Avoid views on grouped watches; declare scale (`numeric(12,2)`) or add a unique `ORDER BY` to keep it incremental |

### Replica identity and `kyber.delta_members`

On `INSERT`, Kyber always knows the row's group. On `UPDATE` or `DELETE` under Postgres's default replica identity (primary key only), WAL omits old values of non-PK grouping columns, so Kyber remembers the group of each row the query has read, up to `kyber.delta_members` (`100,000` rows by default, 45–90 bytes/row).

For queries that read over 100,000 rows of a table whose updates or deletes touch non-PK grouping, partition, or sublink columns, set `REPLICA IDENTITY FULL`:

```sql
ALTER TABLE scores REPLICA IDENTITY FULL;
```

With `REPLICA IDENTITY FULL`, WAL carries the full old row, so updates and deletes move kept aggregate states directly, and the query remembers no rows.

## Delta-path rules

Beyond aggregates, Kyber probes only changed keys instead of rerunning the query whole when a statement satisfies these rules:

- **Single driving table:** One `SELECT` whose driving table appears once (outside the nullable side of an outer join) with a valid unique replica identity index (or `REPLICA IDENTITY FULL`). For a direct table scan, Kyber appends missing key columns internally; only a subquery, CTE, or view in `FROM` must expose the driving table's key columns.
- **Batching and fan-out:** Turns naming 4+ single-column keys batch into one `= ANY($1)` probe. Commits hitting 4+ queries of the same statement differing only in parameters run one shared `LATERAL unnest(...)` family probe.
- **Joins, sublinks, and unions:** Up to 4 secondary joined tables (5 tables total), strict-equality sublinks (`EXISTS`, `IN`, `ANY`, `ALL`, scalar, `ARRAY`), `UNION`, and `UNION ALL` (with a matching single-column key across arms) stay on the delta path.
- **Continuous verification:** Kyber checks changed delta results against full runs every `kyber.delta_check_seconds` (`60 s`) and sooner during idle worker time for runs under 50 ms (`kyber.delta_scrub_share = 2%`). Any mismatch logs a `WARNING`, repairs subscribers with a full run, increments `delta_mismatches` and `off_path` in `kyber.server()`, and disables the delta path for that statement until restart.

Type eligibility differs between WAL hash indexing and delta-path grouping:

| Path | Eligible types | Falls back to |
| --- | --- | --- |
| WAL matcher O(1) hash index (equality filters) | `bool`, `int2`, `int4`, `int8`, `oid`, `date`, `timestamp`, `timestamptz`, `uuid`, `bytea`, and `text`/`varchar` under deterministic collations | Linear scan list for enums, domains, `numeric(p,s)`, `citext`, `char(n)`, floats, and `interval` |
| Delta-path `GROUP BY`, `DISTINCT`, `min`, and `max` | All hash-indexed types above, plus enums, `numeric(p,s)` with declared scale, `time`, `bit`, `varbit`, `macaddr`, `pg_lsn`, and `money` | Full rerun for unscaled `numeric`, floats, `char(n)`, `citext`, `interval`, and nondeterministic collations |

## Window functions and `DISTINCT`

Window functions probe per partition when every window uses `PARTITION BY` over plain columns of the driving table. Top-N per partition inside a subquery or CTE stays on the delta path:

```sql
SELECT room, id, body
FROM (
  SELECT room, id, body,
         row_number() OVER (PARTITION BY room ORDER BY sent_at DESC, id DESC) AS rn
  FROM messages
) ranked
WHERE rn <= 3
ORDER BY room, rn;
```

How window functions and `DISTINCT` classify on the delta path:

| Shape | Worker path | Requirement |
| --- | --- | --- |
| `rank`, `dense_rank`, `percent_rank`, `cume_dist` | **Probed by partition** | `PARTITION BY` over plain columns of the driving table |
| `row_number`, `ntile`, `lag`, `lead`, `first_value`, `ROWS` frames, float `sum`, `string_agg` | **Probed by partition** | Single table; `PARTITION BY` and `ORDER BY` cover a unique index on validated `NOT NULL` columns |
| Any window without `PARTITION BY` | **Full rerun** | Add a partition column or keep the result small |
| `SELECT DISTINCT` over driving-table columns | **Same as `GROUP BY`** | Follows the same maintenance and probing rules as `GROUP BY` over those columns |
| `SELECT DISTINCT ON` | **Probed by group** | Single table (no joins, `GROUP BY`/`HAVING`, aggregates, or `LIMIT`); `ON` and `ORDER BY` cover a non-deferrable, non-partial unique index on validated `NOT NULL` byte-equal columns |

## Refused constructs and rewrites

Server-side refusals raise `LiveError` naming the cause instead of serving stale data; driver-side `.watch()` misuse throws `TypeError`:

| Construct | Refusal reason | Rewrite |
| --- | --- | --- |
| `now()`, `clock_timestamp()`, `CURRENT_TIMESTAMP`, `CURRENT_DATE`, `'now'`/`'today'`/`'tomorrow'`/`'yesterday'` casts | Clock moves with no commit | For disposable TTL rows, use `kyber.expiry()`; for rolling windows ("last 24 h") where rows stay durable, pass a fixed cutoff parameter and swap to a fresh watch periodically |
| `random()`, `random_normal()`, `setseed()`, `gen_random_uuid()`, `uuidv4()`, `uuidv7()`, `TABLESAMPLE` | Non-deterministic without a write | Persist generated values in columns on insert |
| `nextval()`, `currval()`, `setval()`, `age(xmin)`, `mxid_age()` | Sequence or XID age changes outside row WAL | Read stored columns instead |
| Unlogged table (not tracked) | Writes no row WAL | Run `SELECT kyber.track('table_name')` |
| Temporary table, foreign table, system catalog (`pg_*`) | Not reported by logical decoding | Mirror needed rows in a logged table, tracked unlogged table, or materialized view (wakes on `REFRESH MATERIALIZED VIEW`, including `CONCURRENTLY`; underlying table writes wait for refresh) |
| `inet_client_addr()`, `inet_server_addr()`, `session_user`, `pg_settings`, `pg_my_temp_schema()`, `current_setting('role'\|'application_name'\|'lock_timeout'\|computed)` | Worker runs outside client sessions | Pass custom GUCs via `sql.as({ settings: { "app.user_id": id } })` |
| Worker and connection functions (`kyber.connection_id()`, `kyber.subscribe()`, `kyber.next()`, `kyber.server()`) | Reads outside query plan or deadlocks worker | Store `connection_id` on write (`DEFAULT kyber.connection_id()`), query the stored column |
| Volatile C functions (`pg_relation_size()`, `lo_get()`), `pg_stat_*`, `dblink`, `pg_logical_emit_message()` | Reads outside executor or writes WAL | Run as ordinary one-shot `` sql`...` `` queries |
| `has_*_privilege()`, `to_regclass()`, `to_regtype()`, `to_regtypemod()` | Catalog or privilege changes bypass read sets | Check privileges or object existence in app code |
| Writes (`INSERT`/`UPDATE`/`DELETE`) or multi-statement SQL (`LiveError`) | Live query must be one read-only `SELECT` | Run writes normally; watch a plain `SELECT` |
| `sql.begin()`, `sql.batch()`, `.values()`, `.raw()`, cursors, `forEach()`, streams, `describe()` (`TypeError`) | Unsupported driver-side watch modifier | Open watches on the pool returning row objects |
| > 256 distinct composite types across the query, plan, and parameters | Read-set type dependency cap | Flatten composite types or split the query |
| Result > `kyber.max_result_rows` (`100,000`) or `kyber.max_result_bytes` (`8 MB`) | Bounds worker and wire memory | Add `ORDER BY ... LIMIT` or raise limits as superuser |

## Silent-staleness blind spots

Postgres cannot inspect a few dynamic constructs statically, so Kyber cannot refuse them. Avoid these in watched queries and any function they call:

- Clock calls inside untrusted or external procedural languages (such as PL/Python `time.time()`) or non-volatile C functions.
- Reading `'now'` or `'today'` from a table column or PL/pgSQL variable cast to `timestamptz` at runtime (`label::timestamptz`), or assembling the word dynamically (`concat('n', 'ow')::timestamptz`).
- Refused helpers inside a PL/pgSQL simple expression (rather than a planned query), such as `to_regclass()`, `txid_current()`, `pg_backend_pid()`, or `set_config()`.
- Stable catalog-reading helpers (`pg_get_indexdef()`, `pg_table_is_visible()`, `format_type()`, `pg_get_userbyid()`, `regclass`/`regtype` text output), which do not trigger reruns when definitions change without touching a read table.
