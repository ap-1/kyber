# Drizzle and Kysely

Run [the example](main.ts) against a throwaway database with the kyber extension:

```sh
(cd ../../kybersql && nub install && nub run build)
nub install
nub run typecheck
KYBER_TEST_PG=postgres://postgres@127.0.0.1:56400/postgres nub run start
```
