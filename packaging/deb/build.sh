#!/usr/bin/env bash
# Builds kyber's .deb for one Postgres major, against PGDG's postgresql-server-dev-<major> (packaging/pgdg.sh build <major>), for this machine's architecture.
#
#   packaging/deb/build.sh <major> [out dir, dist/ by default]
#
# Writes postgresql-<major>-kyber_<version>-1_<arch>.deb, which installs into PGDG's postgresql-<major>: the library into its lib directory, the control and SQL files into its extension directory. Built on the oldest C library the packages are for (Ubuntu 22.04's), it installs on Debian 12 and 13 and Ubuntu 22.04 and 24.04.
set -euo pipefail
major="${1:?a Postgres major version}"
root="$(cd "$(dirname "$0")/../.." && pwd)"
out="$(mkdir -p "${2:-$root/dist}" && cd "${2:-$root/dist}" && pwd)"
pg_config="/usr/lib/postgresql/$major/bin/pg_config"
[ -x "$pg_config" ] || { echo "no $pg_config: run packaging/pgdg.sh build $major" >&2; exit 1; }
version="$(sed -n "s/^default_version = '\(.*\)'/\1/p" "$root/extension/kyber.control")"
arch="$(dpkg --print-architecture)"
package="postgresql-$major-kyber"
stage="$(mktemp -d)"
trap 'rm -rf "$stage"' EXIT

make -s -C "$root/extension" clean PG_CONFIG="$pg_config" with_llvm=no > /dev/null
make -s -C "$root/extension" -j"$(nproc)" PG_CONFIG="$pg_config" with_llvm=no
make -s -C "$root/extension" install PG_CONFIG="$pg_config" with_llvm=no DESTDIR="$stage" > /dev/null
make -s -C "$root/extension" clean PG_CONFIG="$pg_config" with_llvm=no > /dev/null
lib="$stage$("$pg_config" --pkglibdir)/kyber.so"
[ -f "$lib" ] || { echo "the build installed no $lib" >&2; exit 1; }
strip --strip-unneeded "$lib"

# The newest C library version the library calls into, which the package then asks for.
glibc="$(objdump -T "$lib" | grep -o 'GLIBC_[0-9.]*' | sed 's/GLIBC_//' | sort -V | tail -1)"
install -d "$stage/usr/share/doc/$package" "$stage/DEBIAN"
cp "$root/packaging/pgdg/debian/copyright" "$stage/usr/share/doc/$package/copyright"
cp "$root/extension/README.md" "$stage/usr/share/doc/$package/README.md"
cat > "$stage/DEBIAN/control" <<EOF
Package: $package
Version: $version-1
Architecture: $arch
Maintainer: Colin McDonnell <3084745+colinhacks@users.noreply.github.com>
Depends: postgresql-$major, libc6 (>= $glibc)
Section: database
Priority: optional
Installed-Size: $(du -sk "$stage/usr" | cut -f1)
Description: live queries for PostgreSQL $major (preview)
 kyber records what each live query read, matches every committed change
 against it inside the server, and reruns the queries a change reaches inside
 Postgres, as each subscriber's role. The kybersql driver reads them.
 .
 A preview, for self-hosted PostgreSQL 14 to 19. After installing, run
 CREATE EXTENSION kyber in each database, with wal_level = logical before
 PostgreSQL 19.
EOF
file="$out/${package}_$version-1_$arch.deb"
dpkg-deb --root-owner-group -Zxz --build "$stage" "$file" > /dev/null
dpkg-deb --info "$file" | sed -n '/Package:/,/Description:/p'
dpkg-deb --contents "$file" | awk '{print $6}'
echo "$file"
