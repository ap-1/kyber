#!/usr/bin/env bash
# test/drizzle.test.ts and test/kysely.test.ts against the ORM versions kybersql/drizzle and
# kybersql/kysely support: the oldest and newest in each peer range, and Kysely's next.
#
#   KYBER_TEST_PG=<url> kybersql/test/orm-versions.sh <dir>
#
# Each version gets a copy of kybersql's src/ and those tests in <dir>, with drizzle-orm, kysely and
# kysely-postgres-js installed by npm, which it typechecks and then tests, printing a line with the
# result and keeping the log beside the copy. The adapters read members of Drizzle's and Kysely's
# queries that a release can change: run it on any change to src/drizzle.ts, src/kysely.ts or
# src/adapted.ts, and before widening a peer range in package.json. Needs npm, and `nub install` in
# kybersql/.
set -euo pipefail
here="$(cd "$(dirname "$0")/.." && pwd)"
dir="${1:?usage: $0 <dir>}"
: "${KYBER_TEST_PG:?KYBER_TEST_PG names the test server}"
mkdir -p "$dir"
dir="$(cd "$dir" && pwd)"
ts="$(node -p 'require(process.argv[1]).version' "$here/node_modules/typescript/package.json")"
pg="$(node -p 'require(process.argv[1]).dependencies.postgres' "$here/package.json")"
# src/effect.ts is in the copy too, and type-checks against the Effect kybersql develops on.
effect="$(node -p 'require(process.argv[1]).devDependencies.effect' "$here/package.json")"
effect_pg="$(node -p 'require(process.argv[1]).devDependencies["@effect/sql-pg"]' "$here/package.json")"
fail=0
while read -r drizzle kysely dialect; do
  name="drizzle-$drizzle-kysely-$kysely"
  copy="$dir/$name"
  rm -rf "$copy"
  mkdir -p "$copy/test"
  cp -R "$here/src" "$here/tsconfig.json" "$copy/"
  cp -R "$here/test/helpers.ts" "$here/test/reference" "$here/test/drizzle.test.ts" "$here/test/kysely.test.ts" "$copy/test/"
  printf '{ "type": "module", "private": true }\n' > "$copy/package.json"
  (cd "$copy" && npm install --silent --no-audit --no-fund --legacy-peer-deps "drizzle-orm@$drizzle" "kysely@$kysely" "kysely-postgres-js@$dialect" "postgres@$pg" "effect@$effect" "@effect/sql-pg@$effect_pg" "typescript@$ts" "@types/node")
  if (cd "$copy" && node node_modules/typescript/bin/tsc --noEmit -p . && node --test --test-force-exit --test-concurrency=1 test/drizzle.test.ts test/kysely.test.ts) > "$copy.log" 2>&1; then
    echo "$name: passed"
  else
    echo "$name: failed, $copy.log"
    fail=1
  fi
done <<'EOF'
0.45.2 0.28.17 3.0.0
0.45.4 0.29.9 5.1.0
0.45.4 0.30.0-beta.3 5.1.0
EOF
exit "$fail"
