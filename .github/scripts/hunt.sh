#!/usr/bin/env bash
# The crash hunt on a GitHub-hosted runner: one version of Postgres, built with AddressSanitizer and UBSan, and extension/test/hunt/hunt.sh's parts against it.
#
#   .github/scripts/hunt.sh <exact version, as 18.6 or 19.0> <work directory> <results directory>
#
# HUNT_ONLY names the parts, HUNT_FUZZ_SEEDS how many seeds a fuzzer runs. The job's own cache restores what build-postgres.sh makes into the work directory, and hunt.sh then finds it built.
# Each minute it notes free disk, available memory, swap in use and each kyber worker's memory, in the job's log as it streams and in
# resources.txt beside the results: a runner lost mid-hunt uploads nothing, and its log so far is all that says how it stood.
set -uo pipefail
version="${1:?a Postgres version}"
work="${2:?a work directory}"
results="${3:?a results directory}"
cd "$(dirname "$0")/../.." || exit 2
# The runtime of an older clang reads a shadow map that a 32-bit mmap ASLR range overlaps: every sanitized process dies at start.
sudo sysctl -q -w vm.mmap_rnd_bits=28
# Postgres's own stack check runs under a sanitizer, whose frames are larger.
ulimit -s 16384
mkdir -p "$results"
sample() {
  local line
  while sleep 60; do
    line="$(date -u +%H:%M) disk free $(df -m --output=avail / | tail -1 | tr -d ' ') MB, memory available $(free -m | awk '/^Mem:/ {print $7}') MB, swap used $(free -m | awk '/^Swap:/ {print $3}') MB, kyber workers $(ps -eo rss=,args= | awk '/kyber worker/ && !/awk/ {printf "%s%d MB", n++ ? ", " : "", $1 / 1024} END {if (!n) printf "none"}')"
    echo "resources: $line"
    echo "$line" >> "$results/resources.txt"
  done
}
sample &
sampler=$!
# A port below Linux's ephemeral range (32768 on), which a client's own end of a connection can take: the standby part's server once found its port in use.
extension/test/hunt/hunt.sh "$version" "$work" 15800 "$results"
code=$?
kill "$sampler" 2> /dev/null
exit "$code"
