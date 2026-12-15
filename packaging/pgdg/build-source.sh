#!/usr/bin/env bash
# Builds a standard PGDG/Debian source package for kyber (and optionally binary .debs,
# pg_buildext installcheck, and lintian checks) from extension/ (excluding test/hunt).
#
#   packaging/pgdg/build-source.sh [out dir, dist/pgdg by default] [--binary] [--lintian]
#
# Needs dpkg-dev, debhelper, postgresql-server-dev-all (and postgresql-all for --binary tests,
# lintian for --lintian) on Debian or Ubuntu.
set -euo pipefail
root="$(cd "$(dirname "$0")/../.." && pwd)"
out=""
do_binary=0
do_lintian=0

for arg in "$@"; do
  case "$arg" in
    --binary) do_binary=1 ;;
    --lintian) do_lintian=1 ;;
    -*) echo "unknown flag: $arg" >&2; exit 2 ;;
    *) out="$arg" ;;
  esac
done

out="$(mkdir -p "${out:-$root/dist/pgdg}" && cd "${out:-$root/dist/pgdg}" && pwd)"
version="$(sed -n "s/^default_version = '\(.*\)'/\1/p" "$root/extension/kyber.control")"
changelog_version="$(dpkg-parsechangelog -l "$root/packaging/pgdg/debian/changelog" -S Version)"
if [ "${changelog_version%%-*}" != "$version" ]; then
  echo "version mismatch: kyber.control has $version, debian/changelog has $changelog_version" >&2
  exit 1
fi

stage="$(mktemp -d)"
chmod 755 "$stage"
trap 'rm -rf "$stage"' EXIT

# Clean upstream extension tarball (same contents as PGXN's kyber-<version>.zip, without test/hunt).
orig="$stage/kyber_${version}.orig.tar.gz"
if git -C "$root/extension" rev-parse --is-inside-work-tree > /dev/null 2>&1; then
  git -C "$root/extension" archive --format=tar.gz --prefix="kyber-${version}/" -o "$orig" HEAD -- . ':!test/hunt'
else
  mkdir -p "$stage/orig/kyber-${version}"
  tar -C "$root/extension" --exclude='test/hunt' --exclude='*.o' --exclude='*.so' --exclude='*.dylib' --exclude='*.bc' --exclude='*.zip' -cf - . \
    | tar -C "$stage/orig/kyber-${version}" -xf -
  tar -C "$stage/orig" -czf "$orig" "kyber-${version}"
  rm -rf "$stage/orig"
fi

srcdir="$stage/kyber-${version}"
tar -xzf "$orig" -C "$stage"
cp -a "$root/packaging/pgdg/debian" "$srcdir/debian"
chmod 755 "$srcdir/debian/rules" "$srcdir/debian/tests/installcheck"

(
  cd "$srcdir"
  pg_buildext updatecontrol
  if [ "$do_binary" = 1 ]; then
    dpkg-buildpackage -us -uc
  else
    dpkg-buildpackage -S -us -uc -d
  fi
)

cp "$stage"/kyber_"${version}"* "$out/"
if [ "$do_binary" = 1 ]; then
  cp "$stage"/postgresql-*-kyber*.deb "$out/" 2>/dev/null || true
  cp "$stage"/postgresql-*-kyber*.ddeb "$out/" 2>/dev/null || true
fi

if [ "$do_lintian" = 1 ]; then
  changes=("$out"/kyber_"${version}"-*.changes)
  lintian --info --display-info --pedantic --fail-on error "${changes[0]}"
fi

ls -lh "$out"
