#!/usr/bin/env bash
# A Postgres that catches bugs in Kyber: assertions on, every allocation checked, the whole server under
# AddressSanitizer and UBSan, as Postgres's own CI builds it, from the release tarball with its checksum.
#
#   extension/test/hunt/build-postgres.sh <version> <directory>      # prints the bin directory
#
# The source is unpacked and built under <directory>; nothing else is touched. Runs on macOS and Linux.
set -euo pipefail
version="${1:?a Postgres version, as 18.6}"
root="${2:?a directory for the source and the install}"
here="$(cd "$(dirname "$0")" && pwd)"
mkdir -p "$root/src"
root="$(cd "$root" && pwd)"
prefix="$root/pg-$version"
if [ -x "$prefix/bin/postgres" ]; then echo "$prefix/bin"; exit 0; fi
tarball="$root/src/postgresql-$version.tar.bz2"
if [ ! -f "$tarball" ]; then
  curl -fsSL -o "$tarball" "https://ftp.postgresql.org/pub/source/v$version/postgresql-$version.tar.bz2"
  curl -fsSL -o "$tarball.sha256" "https://ftp.postgresql.org/pub/source/v$version/postgresql-$version.tar.bz2.sha256"
fi
(cd "$root/src" && { command -v sha256sum > /dev/null && sha256sum -c "postgresql-$version.tar.bz2.sha256" >&2 || shasum -a 256 -c "postgresql-$version.tar.bz2.sha256" >&2; })
[ -d "$root/src/postgresql-$version" ] || tar xjf "$tarball" -C "$root/src"
build="$root/build-$version"
rm -rf "$build" && mkdir -p "$build"
# -DUSE_VALGRIND with the memcheck.h beside this script: AddressSanitizer learns each palloc chunk's bounds and life.
# -DDEBUG_LIST_MEMORY_USAGE: a List moves on every change, so a pointer kept into one across a change is a use after free.
flags="-O1 -g -fno-omit-frame-pointer -fsanitize=address,undefined -fno-sanitize=alignment,function,vptr -DUSE_VALGRIND -DDEBUG_LIST_MEMORY_USAGE -I$here"
cd "$build"
# KYBER_HUNT_CONFIGURE adds to this, as --with-llvm where LLVM is installed, for JIT.
"$root/src/postgresql-$version/configure" --prefix="$prefix" --enable-cassert --enable-debug --without-icu --without-readline --without-zlib ${KYBER_HUNT_CONFIGURE:-} \
  CC="${CC:-clang}" CFLAGS="$flags" LDFLAGS="-fsanitize=address,undefined" > configure.log 2>&1
jobs="$(getconf _NPROCESSORS_ONLN)"
make -j"$jobs" -s > make.log 2>&1
make -j"$jobs" -s -C contrib >> make.log 2>&1
make -s install > install.log 2>&1
make -s -C contrib install >> install.log 2>&1
# The regression suite's test library, which the corpus's files load.
make -s -C src/test/regress all >> install.log 2>&1
echo "$prefix/bin"
