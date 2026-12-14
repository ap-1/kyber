#!/usr/bin/env bash
# Postgres from its release tarball, checksum checked, with assertions, for the jobs that run the suite on an assertion build, and with a patch applied for the jobs on the commit ring, whose heapam.c hooks scripts/check-core-hooks.py checks.
#
#   .github/scripts/build-postgres.sh <version, as 18.6> <prefix> [patch]      # prints the bin directory
#
# `--enable-cassert` turns on Postgres's own checks (Assert, the memory context checks, CLOBBER_FREED_MEMORY's wipe of what is freed) and makes debug_discard_caches settable. ICU and libxml as servers are built. A prefix that already holds a server, as a restored cache does, is used as it is.
set -euo pipefail
version="${1:?a Postgres version, as 18.6}"
prefix="${2:?a prefix}"
patch="${3:+$(cd "$(dirname "$3")" && pwd)/$(basename "$3")}"
hooks="$(cd "$(dirname "$0")/../.." && pwd)/scripts/check-core-hooks.py"
if [ -x "$prefix/bin/postgres" ]; then echo "$prefix/bin"; exit 0; fi
work="$(mktemp -d)"
cd "$work"
curl -fsSL -o "postgresql-$version.tar.bz2" "https://ftp.postgresql.org/pub/source/v$version/postgresql-$version.tar.bz2"
curl -fsSL -o "postgresql-$version.tar.bz2.sha256" "https://ftp.postgresql.org/pub/source/v$version/postgresql-$version.tar.bz2.sha256"
sha256sum -c "postgresql-$version.tar.bz2.sha256" >&2
tar xjf "postgresql-$version.tar.bz2"
cd "postgresql-$version"
[ -z "$patch" ] || { patch -p1 -s < "$patch" >&2 && python3 "$hooks" . >&2; }
./configure --prefix="$prefix" --enable-cassert --enable-debug --with-icu --with-libxml --without-readline > "$work/configure.log" 2>&1 || { tail -30 "$work/configure.log" >&2; exit 1; }
make -j"$(nproc)" -s > "$work/make.log" 2>&1 || { tail -30 "$work/make.log" >&2; exit 1; }
make -j"$(nproc)" -s -C contrib >> "$work/make.log" 2>&1
make -s install > /dev/null 2>&1
make -s -C contrib install > /dev/null 2>&1
rm -rf "$work"
echo "$prefix/bin"
