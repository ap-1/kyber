#!/usr/bin/env bash
# The crash hunt on a GitHub-hosted runner: one version of Postgres, built with AddressSanitizer and UBSan, and extension/test/hunt/hunt.sh's parts against it.
#
#   .github/scripts/hunt.sh <exact version, as 18.6 or 19rc2> <work directory> <results directory>
#
# HUNT_ONLY names the parts, HUNT_FUZZ_SEEDS how many seeds a fuzzer runs. The job's own cache restores what build-postgres.sh makes into the work directory, and hunt.sh then finds it built.
set -uo pipefail
version="${1:?a Postgres version}"
work="${2:?a work directory}"
results="${3:?a results directory}"
cd "$(dirname "$0")/../.." || exit 2
# The runtime of an older clang reads a shadow map that a 32-bit mmap ASLR range overlaps: every sanitized process dies at start.
sudo sysctl -q -w vm.mmap_rnd_bits=28
# Postgres's own stack check runs under a sanitizer, whose frames are larger.
ulimit -s 16384
# A port below Linux's ephemeral range (32768 on), which a client's own end of a connection can take: the standby part's server once found its port in use.
exec extension/test/hunt/hunt.sh "$version" "$work" 15800 "$results"
