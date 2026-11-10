#!/usr/bin/env bash
# Postgres's test module xid_wraparound, which the test of a live query across 2^31 transactions takes: built from src/test/modules of the server's own release, through its PGXS, and installed for it. Postgres has it from 17.
#
#   .github/scripts/xid-wraparound.sh <bin directory>
set -euo pipefail
bin="${1:?a Postgres bin directory}"
version="$("$bin/pg_config" --version | awk '{ print $2 }')"
module="postgresql-$version/src/test/modules/xid_wraparound"
work="$(mktemp -d)"
cd "$work"
curl -fsSL --retry 5 --retry-all-errors --connect-timeout 30 -o "postgresql-$version.tar.bz2" "https://ftp.postgresql.org/pub/source/v$version/postgresql-$version.tar.bz2"
curl -fsSL --retry 5 --retry-all-errors --connect-timeout 30 -o "postgresql-$version.tar.bz2.sha256" "https://ftp.postgresql.org/pub/source/v$version/postgresql-$version.tar.bz2.sha256"
sha256sum -c "postgresql-$version.tar.bz2.sha256"
tar xjf "postgresql-$version.tar.bz2" "$module"
make -C "$module" USE_PGXS=1 PG_CONFIG="$bin/pg_config" with_llvm=no
sudo make -C "$module" install USE_PGXS=1 PG_CONFIG="$bin/pg_config" with_llvm=no
rm -rf "$work"
