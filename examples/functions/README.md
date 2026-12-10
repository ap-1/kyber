# Kyber example: functions as an API

Every function in the `api` schema is an endpoint. One that only reads can also be called live:

```sql
create function api.my_todos() returns setof todos language sql stable
  begin atomic select * from todos where owner = auth.uid() order by id; end;
```

```ts
const api = connect<Api>("http://127.0.0.1:3000", { token: () => session.access_token });

const todos = await api.my_todos();
await using live = await api.my_todos.watch({}, { onValue: render });   // the result again after each commit that changes it
```

A function does its own authorization. It reads the caller's claims and raises with the HTTP status as its SQLSTATE:

```sql
raise exception 'Not a member of org %', o using errcode = 'PT403';   -- 403
```

Other SQLSTATEs follow [PostgREST's mapping](https://docs.postgrest.org/en/stable/references/errors.html): a unique violation is 409, a bad value 400, a missing `EXECUTE` 401 or 403.

## Endpoints

| Request | Response |
| --- | --- |
| `POST /rpc/<function>` with its arguments by name, `{"org": 1}` | The result, as JSON |
| The same, with `Accept: text/event-stream` | The result, then its changes after each commit, until the token expires |
| `POST /upload` with a file's bytes | `{"key": "<sub>/<uuid>", "url": "/files/…"}`, the key for a function to take |
| `GET /api.d.ts` | The functions' types, for `connect<Api>()` |

## Run it

```sh
make -C ../../extension install                                # the extension, for the pg_config on PATH
(cd ../../kybersql && nub install)
../../scripts/cluster.sh start "$(pg_config --bindir)" 56410   # a throwaway Postgres with logical decoding on
createdb -h 127.0.0.1 -p 56410 -U postgres kyber_example_functions
psql -h 127.0.0.1 -p 56410 -U postgres -d kyber_example_functions -c "create extension kyber" -f schema.sql
export DATABASE_URL=postgres://postgres@127.0.0.1:56410/kyber_example_functions JWT_SECRET=$(openssl rand -hex 32)
node ../../kybersql/src/cli.ts gen > api.ts                    # or from a running server: gen http://127.0.0.1:3000
node ../../kybersql/src/cli.ts serve                           # then, in another terminal with the same JWT_SECRET:
node demo.ts
```

```text
first result: 0 rows
ada's org: Ship the server
uploaded: ada/<uuid>
ada's org: Ship the server, Read the notes
bo: 403 Not a member of org 1
bo: 403 Not your file
```
