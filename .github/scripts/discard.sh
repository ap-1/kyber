#!/usr/bin/env bash
# The worker with every catalog cache discarded at every chance (debug_discard_caches = 1) on an assertion build: a pointer kept across an invalidation is read after it is freed, and CLOBBER_FREED_MEMORY has wiped it. Very slow, so it runs on dispatch only, a part to a job, each under GitHub's six hours.
#
#   .github/scripts/discard.sh <bin of an assertion build> <results directory> <part> [seeds] [first seed]
#
# <part> is fuzz-ddl, fuzz-chaos or delta, run by extension/test/hunt/discard.sh (the fuzzer with DDL or with chaos from the first seed, or the delta path's types, each result held to a fresh run); or suite, the driver's tests of the catalog, the delta path and the settings on the one server with every process discarding: what fails there fails mostly by its clock, since everything runs some fifty times slower, so those failures are reported and only a crash or a failed assertion fails the job. Each part first reads the setting back through a live query, and fails if the worker does not discard.
set -uo pipefail
bin="${1:?the bin directory of an assertion build}"
results="${2:?a results directory}"
part="${3:?fuzz-ddl, fuzz-chaos, delta or suite}"
seeds="${4:-3}"
first="${5:-1}"
cd "$(dirname "$0")/../.." || exit 2
mkdir -p "$results"
fail=0
port=15900
log=/tmp/kyber-cluster-$port.log
summary="${GITHUB_STEP_SUMMARY:-/dev/null}"

make -C extension clean PG_CONFIG="$bin/pg_config" with_llvm=no > /dev/null 2>&1
make -C extension -j"$(nproc)" PG_CONFIG="$bin/pg_config" with_llvm=no > /dev/null 2>&1 && make -C extension install PG_CONFIG="$bin/pg_config" with_llvm=no > /dev/null 2>&1 || { echo "the extension did not build"; exit 2; }

if [ "$part" != suite ]; then
  echo "::group::$part, the worker discarding"
  if DISCARD_ONLY="^$part\$" DISCARD_SEED="$first" extension/test/hunt/discard.sh "$bin" "$port" "$results/hunt" "$seeds"; then echo "| $part | passed |" >> "$summary"; else fail=1; echo "::error title=$part::the fuzzer, the delta path, the check that the worker discards or the server's log found something: see $results/hunt"; echo "| $part | FAILED |" >> "$summary"; fi
  echo "::endgroup::"
  exit "$fail"
fi

echo "::group::The driver's tests on the one server, the worker discarding"
KYBER_PRELOAD=1 scripts/cluster.sh start "$bin" "$port" > /dev/null
psql_() { "$bin/psql" -h /tmp -p "$port" -U postgres -d postgres -X -q "$@"; }
psql_ -c "create extension kyber" -c "alter system set debug_discard_caches = 1" -c "select pg_reload_conf()"
# That the worker discards: a live query reads the setting where it runs. Without this a run tests nothing and says so with a pass, as hunt's discard.sh did while the setting was its role's.
sleep 2
sub="$(psql_ -At -F ' ' -c "select id, epoch from kyber.subscribe(7, \$\$select current_setting('debug_discard_caches') as d\$\$)" 2>&1)"
seen="$(psql_ -At -c "select body from kyber.next(7, 0, 600000, ${sub#* }) where sub > 0 limit 1" 2>&1)"
psql_ -c "select kyber.unsubscribe(${sub%% *})" > /dev/null 2>&1
echo "the worker's debug_discard_caches: $seen" | cut -c1-300
case "$seen" in *'"1"'*) ;; *) echo "::error title=discard::the worker does not discard its caches, or ran no live query: $(echo "$sub / $seen" | cut -c1-300)"; cp "$log" "$results/server.log"; exit 1 ;; esac
# The files whose subject is the catalog, the delta path and settings, about a tenth of the suite's time, which discarding makes some hours.
files=(test/catalog.test.ts test/delta.test.ts test/family.test.ts test/hazards.test.ts test/live.test.ts test/settings.test.ts test/precision.test.ts test/matcher.test.ts test/integrity.test.ts)
(cd kybersql && KYBER_TEST_PG="postgres://postgres@127.0.0.1:$port/postgres" KYBER_TEST_PG_LOG="$log" timeout --kill-after=30 18000 node --test --test-reporter=spec --test-concurrency=1 --test-timeout=3600000 "${files[@]}" > "$results/suite.log" 2>&1)
grep -E '^ℹ (tests|pass|fail|cancelled|skipped) ' "$results/suite.log" | tr '\n' ' '
echo
failed="$(sed -n '/^✖ failing tests/,$p' "$results/suite.log" | grep -cE '^✖ [^f]')"
echo "| the driver's tests, the worker discarding | $failed failed, reported only: $(grep -E '^ℹ (tests|pass) ' "$results/suite.log" | tr '\n' ' ') |" >> "$summary"
cp "$log" "$results/server.log"
traps="$(grep -E 'TRAP:|terminated by signal (6|7|8|10|11)|PANIC' "$log" | cut -c1-220 | head -10)"
if [ -n "$traps" ]; then
  fail=1
  echo "$traps"
  echo "::error title=discard::a failed assertion or a crash while the worker discarded its caches: $(echo "$traps" | head -1)"
  echo "| crash or assertion in the suite's run | FAILED |" >> "$summary"
fi
scripts/cluster.sh stop "$port" > /dev/null 2>&1
echo "::endgroup::"
exit "$fail"
