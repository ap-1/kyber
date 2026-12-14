# kybersql for Python

Live Postgres queries on psycopg 3. A query's result arrives once, then again as row events after every commit that changes it.

> [!IMPORTANT]
> This is a preview, and it needs the `kyber` extension in the database. It speaks [Kyber's client protocol](https://github.com/reylosql/kyber/blob/main/docs/protocol.md), as the TypeScript `kybersql` does.

It isn't on PyPI yet, so install it from GitHub:

```sh
pip install "kybersql @ git+https://github.com/reylosql/kyber#subdirectory=python"
```

Then watch a query:

```python
import asyncio
import os

import kybersql
from psycopg_pool import AsyncConnectionPool


async def main():
    async with AsyncConnectionPool(os.environ["DATABASE_URL"]) as pool, kybersql.AsyncLive(pool) as live:
        todos = await live.watch(
            "select id, title from todos where owner = %s order by id",
            ["ada"],
            key="id",  # what identifies a row, so an update reads as a change
            row_factory=kybersql.dict_row,
        )
        print("first result", todos.rows)
        async for delivery in todos:
            for event in delivery.events:
                print(event)


asyncio.run(main())
```

These writes in `psql` print the lines below. Bob's row is outside the result, so it prints nothing:

```sql
insert into todos values (2, 'ada', 'Ship it');
update todos set title = 'Write the quickstart' where id = 1;
insert into todos values (3, 'bob', 'Not for ada');
delete from todos where id = 2;
```

```
first result [{'id': 1, 'title': 'Write the docs'}]
Added(row={'id': 2, 'title': 'Ship it'}, new_index=1)
Changed(row={'id': 1, 'title': 'Write the quickstart'}, previous={'id': 1, 'title': 'Write the docs'}, old_index=0, new_index=0)
Removed(row={'id': 2, 'title': 'Ship it'}, old_index=1)
```

## Queries

A live query is any `SELECT`, with psycopg's placeholders:

```python
await live.watch("select * from todos where owner = %(owner)s order by id", {"owner": "ada"}, key="id")
```

A Django QuerySet or a SQLAlchemy statement works too:

```python
await live.watch(Todo.objects.filter(owner="ada").order_by("id").values_list("id", "title"), key="id")
await live.watch(select(todos.c.id, todos.c.title).where(todos.c.owner == "ada").order_by(todos.c.id), key="id")
```

Values decode with the pool's own psycopg adapters, so a row reads as the same query run once would read it. `key` takes a column, a tuple of columns, or a function of the row.

## Deliveries

Each `Delivery` holds the events that turn the last result into `rows`, each index counted as if the events before it had been applied:

| Event | Fields |
| --- | --- |
| `Added` | `row`, `new_index` |
| `Changed` | `row`, `previous`, `old_index`, `new_index` |
| `Removed` | `row`, `old_index` |

`txids` names the transactions the delivery is the first to show. `resynced` says the result was made again, after a worker restart, a lost lease or a body gone astray, and its events start from what was delivered last.

## Read your writes

`await_txid()` returns once the result shows one transaction:

```python
async with pool.connection() as conn:
    await conn.execute("insert into todos values (4, 'ada', 'Four')")
    txid = (await (await conn.execute("select pg_current_xact_id()::text")).fetchone())[0]
await todos.await_txid(txid)
```

`sync()` returns once it shows every transaction committed before the call.

## Roles and row-level security

`as_role` runs a live query as a role the connection's role may `SET ROLE` to, under its privileges and policies, with `settings` over its own:

```python
await live.watch("select id, body from notes order by id", as_role="reader", settings={"app.user": "ada"}, key="id")
```

## Synchronous code

`kybersql.Live` takes a `ConnectionPool` or a conninfo string, and blocks where `AsyncLive` awaits:

```python
with kybersql.Live(os.environ["DATABASE_URL"]) as live:
    todos = live.watch("select id, title from todos order by id", key="id")
    for delivery in todos:
        print(delivery.events)
```

## Not yet

Live feeds, standbys and proofs, which the TypeScript client has, are still to come.
