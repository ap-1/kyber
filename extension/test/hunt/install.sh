#!/usr/bin/env bash
# Builds and installs this checkout's extension into a Postgres, from a copy so that the checkout keeps no objects of that version.
#   extension/test/hunt/install.sh <bin directory> [<directory for the copy>]
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
bin="$1"
copy="${2:-$(mktemp -d)}"
rm -rf "$copy" && mkdir -p "$copy"
cp -R "$here"/../../Makefile "$here"/../../kyber.control "$here"/../../sql "$here"/../../src "$here"/../../test "$copy"/
# Objects a build for another server left in the checkout must not be linked into this one.
make -s -C "$copy" clean PG_CONFIG="$bin/pg_config" > /dev/null 2>&1
make -s -C "$copy" -j"$(getconf _NPROCESSORS_ONLN)" PG_CONFIG="$bin/pg_config" ${KYBER_HUNT_MAKE:-} > "$copy/make.log" 2>&1 || { tail -5 "$copy/make.log" >&2; exit 1; }
grep -E "warning:" "$copy/make.log" >&2 || true
make -s -C "$copy" install PG_CONFIG="$bin/pg_config" ${KYBER_HUNT_MAKE:-} > /dev/null
# The check that matters: a sanitized server needs a sanitized extension, or nothing watches Kyber's own code.
case "$("$bin/pg_config" --cflags)" in
  *fsanitize=address*)
    lib="$("$bin/pg_config" --pkglibdir)"
    # A count rather than grep -q, which would end nm early and fail this pipeline.
    [ "$(nm -u "$lib"/kyber.* 2>/dev/null | grep -c __asan_)" -gt 0 ] || { echo "the installed extension is not built with AddressSanitizer" >&2; exit 1; }
    ;;
esac
echo "$copy"
