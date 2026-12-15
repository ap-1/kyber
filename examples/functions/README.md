# Kyber example: KyberAPI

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

## Auth

`auth` names the authenticators, tried in order. The first whose credential a request carries decides who the caller is.

```json
"auth": {
  "clerk": { "jwt": { "jwks": "https://clerk.example.com/.well-known/jwks.json", "issuer": "https://clerk.example.com" } }
}
```

A function reads what was verified in `request.jwt.claims`. A request runs as its authenticator's `role`, `authenticated` by default, and never one a token claims. With no credential it runs as `anon`.

### A provider that signs JWTs

| Provider | `jwt` |
| --- | --- |
| Supabase Auth | `"jwks": "https://<ref>.supabase.co/auth/v1/.well-known/jwks.json"`, `"issuer": "https://<ref>.supabase.co/auth/v1"`, `"audience": "authenticated"` |
| Neon Auth | `"jwks": "<auth URL>/.well-known/jwks.json"`, and its origin as `"issuer"` and `"audience"` |
| Google | `"jwks": "https://www.googleapis.com/oauth2/v3/certs"`, `"issuer": "https://accounts.google.com"`, `"audience": "<client ID>"` |
| Firebase | `"jwks": "https://www.googleapis.com/service_accounts/v1/jwk/securetoken@system.gserviceaccount.com"`, `"issuer": "https://securetoken.google.com/<project>"`, `"audience": "<project>"` |
| Clerk, Auth0, WorkOS, Cognito, Keycloak | Their JWKS URL and issuer |
| A secret of your own | `"secret": "$JWT_SECRET"`, for HS256 |

The client sends the token, a fresh one before every call and reconnect:

```ts
const api = connect<Api>(url, { token: () => clerk.session?.getToken() });
```

### A session in your database

Better Auth keeps sessions in a table, behind a signed cookie:

```json
"session": {
  "sql": {
    "from": { "cookie": "better-auth.session_token", "unsign": "$BETTER_AUTH_SECRET" },
    "query": "select \"userId\" as sub, \"expiresAt\" as exp from session where token = $1"
  }
}
```

- The row is the claims, and `exp` is when the session ends.
- Each session in use is a live query, so a sign-out ends the live calls it opened at its commit. A query that reads `now()` can't be live, and is read on every request instead.
- On HTTPS, Better Auth names the cookie `__Secure-better-auth.session_token`.
- A call carrying a cookie must come from the server's own origin, or one `cors` lists. A cookie that doesn't verify counts as no cookie.

### An API key

An `http` authenticator asks an introspection endpoint ([RFC 7662](https://www.rfc-editor.org/rfc/rfc7662)):

```json
"keys": { "http": { "from": { "header": "x-api-key" }, "url": "https://auth.example.com/introspect", "expect": { "active": true }, "cache": 30, "role": "service" } }
```

### Every authenticator

| Key | |
| --- | --- |
| `from` | `{ "header": "x-api-key" }`, or `{ "cookie": "sid" }`; `Authorization: Bearer` by default. `unsign` checks a signed value, and `"hash": "sha256"` hands the query its digest |
| `role` | The role its requests run as: `authenticated` by default |
| `map` | The claims Postgres sees: `{ "sub": { "from": "uid", "required": true }, "email": "email" }`. All but `exp`, `iat` and `nbf` by default |

## Endpoints

| Request | Response |
| --- | --- |
| `POST /rpc/<function>` with its arguments by name, `{"org": 1}` | The result, as JSON |
| The same, with `Accept: text/event-stream` | The result, then its changes after each commit, until the credential expires or its session ends |
| `POST /live` with a list of calls, `{"calls": [{"ref": "a", "fn": "my_todos", "args": {}}]}` | The same for each call, on one response, each event tagged with its `ref` |
| `POST /upload` with a file's bytes | `{"key": "<sub>/<uuid>", "url": "/files/…"}`, the key for a function to take |
| `GET /api.d.ts` | The functions' types, for `connect<Api>()` |

The browser client puts a page's live calls on one `POST /live`, since a browser keeps at most six connections to a server over HTTP/1.1, and sends the list again when it changes. A call that holds a result sends its hash, and is answered `ok` instead of the result while it hasn't changed:

```json
{"calls": [{"ref": "a", "fn": "my_todos", "args": {}, "have": "sha256:2c26b46b68ffc68f…"}]}
```

On `/rpc/<function>`, the hash goes in a `kyber-have` header.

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
uploaded: ada/<uuid>
bo: 403 Not a member of org 1
bo: 403 Not your file
ada's org: Ship the server, Read the notes
```
