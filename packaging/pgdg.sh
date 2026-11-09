#!/usr/bin/env bash
# PGDG's apt repository (apt.postgresql.org) on Debian or Ubuntu, as root, as in a container: Postgres servers to install kyber into, or what building kyber against one takes.
#
#   packaging/pgdg.sh server <major>...   # postgresql-<major>, with no cluster made by the package
#   packaging/pgdg.sh build <major>...    # pg_config (from postgresql-client-<major>), the headers and PGXS, and a C compiler
#
# A major still in testing (19, until its release) comes from PGDG's component of its own, which apt takes as it would a release. The build leaves out the clang and LLVM postgresql-server-dev asks for, which only build bitcode, and the build turns that off (with_llvm=no).
set -euo pipefail
what="${1:?server or build}"
shift
[ "$#" -gt 0 ] || { echo "usage: $0 server|build <major>..." >&2; exit 2; }
export DEBIAN_FRONTEND=noninteractive
. /etc/os-release

command -v curl > /dev/null || { apt-get update -qq && apt-get install -y -qq --no-install-recommends ca-certificates curl > /dev/null; }
install -d /usr/share/postgresql-common/pgdg /etc/postgresql-common
curl -fsSL -o /usr/share/postgresql-common/pgdg/apt.postgresql.org.asc https://www.postgresql.org/media/keys/ACCC4CF8.asc
rm -f /etc/apt/sources.list.d/pgdg*.list /etc/apt/sources.list.d/pgdg*.sources
echo "deb [signed-by=/usr/share/postgresql-common/pgdg/apt.postgresql.org.asc] https://apt.postgresql.org/pub/repos/apt $VERSION_CODENAME-pgdg main $*" > /etc/apt/sources.list.d/pgdg.list
# Clusters are made by whoever installs: the package would start one of its own.
grep -qx "create_main_cluster = false" /etc/postgresql-common/createcluster.conf 2> /dev/null || echo "create_main_cluster = false" >> /etc/postgresql-common/createcluster.conf
apt-get update -qq

case "$what" in
  server)
    for major in "$@"; do
      apt-get install -y -qq --no-install-recommends "postgresql-$major" > /dev/null
      echo "postgresql-$major $(dpkg-query -W -f '${Version}' "postgresql-$major")"
    done
    ;;
  build)
    # pg_config for each major comes with its client.
    clients=()
    for major in "$@"; do clients+=("postgresql-client-$major"); done
    apt-get install -y -qq --no-install-recommends build-essential libpq-dev libssl-dev libkrb5-dev git postgresql-common "${clients[@]}" > /dev/null
    dir="$(mktemp -d)"
    for major in "$@"; do (cd "$dir" && apt-get download -qq "postgresql-server-dev-$major"); done
    # Last, since apt takes nothing more once a package is in with dependencies missing.
    dpkg -i --force-depends "$dir"/*.deb > /dev/null
    for major in "$@"; do echo "postgresql-server-dev-$major $(dpkg-query -W -f '${Version}' "postgresql-server-dev-$major")"; done
    ;;
  *)
    echo "usage: $0 server|build <major>..." >&2
    exit 2
    ;;
esac
