#!/usr/bin/env bash
# The .deb's install check, as root on a clean Debian or Ubuntu (a container): for each major, PGDG's postgresql-<major>, then the .deb, then a cluster of the package's own tools started as a reader's would be, CREATE EXTENSION kyber, and one live query from the packed kybersql to its first change. Before 19 the cluster gets wal_level = logical; 19 keeps the default.
#
#   packaging/test/deb-install.sh <dir with the .debs> <kybersql .tgz> <node version> <major>...
set -euo pipefail
debs="$(cd "${1:?the directory with the .debs}" && pwd)"
tgz="$(cd "$(dirname "${2:?the packed kybersql}")" && pwd)/$(basename "$2")"
node_version="${3:?a Node version}"
shift 3
here="$(cd "$(dirname "$0")" && pwd)"
arch="$(dpkg --print-architecture)"
. /etc/os-release
echo "== $PRETTY_NAME, $arch"

"$here/../pgdg.sh" server "$@"

# Node, from nodejs.org, and the packed kybersql with its one dependency from npm.
case "$arch" in amd64) node_arch=x64 ;; arm64) node_arch=arm64 ;; *) echo "no Node for $arch" >&2; exit 1 ;; esac
# A major alone means its newest release.
[[ "$node_version" == *.* ]] || node_version="$(curl -fsSL "https://nodejs.org/dist/latest-v$node_version.x/SHASUMS256.txt" | grep -o "node-v[0-9.]*-linux-$node_arch.tar.gz" | head -1 | sed 's/^node-v//; s/-linux.*//')"
curl -fsSL "https://nodejs.org/dist/v$node_version/node-v$node_version-linux-$node_arch.tar.gz" | tar xz -C /opt
export PATH="/opt/node-v$node_version-linux-$node_arch/bin:$PATH"
check="$(mktemp -d)"
cp "$here/first-change.mjs" "$check/"
(cd "$check" && echo '{ "private": true, "type": "module" }' > package.json && npm install --no-audit --no-fund --loglevel=error "$tgz" > /dev/null)

port=55400
failed=0
for major in "$@"; do
  port=$((port + 1))
  deb=("$debs"/postgresql-"$major"-kyber_*_"$arch".deb)
  apt-get install -y -qq "${deb[0]}" > /dev/null
  dpkg -s "postgresql-$major-kyber" | sed -n 's/^\(Package\|Version\|Depends\): /  \1: /p'
  pg_createcluster -q "$major" check -p "$port" -- --auth=trust > /dev/null
  [ "$major" -lt 19 ] && echo "wal_level = logical" > "/etc/postgresql/$major/check/conf.d/kyber.conf"
  pg_ctlcluster "$major" check start
  if su postgres -c "psql -p $port -qAtX -v ON_ERROR_STOP=1 -c 'CREATE EXTENSION kyber'" \
    && (cd "$check" && DATABASE_URL="postgres://postgres@127.0.0.1:$port/postgres" node first-change.mjs); then
    echo "PASS $ID $VERSION_ID $arch Postgres $major"
  else
    echo "FAIL $ID $VERSION_ID $arch Postgres $major"
    tail -30 "/var/log/postgresql/postgresql-$major-check.log" || true
    failed=1
  fi
  pg_ctlcluster "$major" check stop
  pg_dropcluster "$major" check
  # The package goes again as it came: nothing of it is left behind.
  apt-get purge -y -qq "postgresql-$major-kyber" > /dev/null
  [ ! -e "/usr/lib/postgresql/$major/lib/kyber.so" ] || { echo "FAIL: purging left kyber.so"; failed=1; }
done
exit "$failed"
