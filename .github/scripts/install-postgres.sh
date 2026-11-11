#!/usr/bin/env bash
# Postgres from PGDG's apt repository, on a GitHub-hosted Ubuntu runner, with what building an extension against it takes.
#
#   .github/scripts/install-postgres.sh <major>
#
# Each major takes the newest minor release of its line, so a new minor release is tested the day it reaches PGDG. 19 is pinned to its release candidate, which PGDG keeps in a component of its own.
set -euo pipefail
major="${1:?a Postgres major version}"
. /etc/os-release
pin=""
# A try that was stopped part way can leave dpkg mid-install, which apt refuses to go on from.
sudo dpkg --configure -a > /dev/null 2>&1 || true
[ "$major" = 19 ] && pin="=19~rc1-1.pgdg$VERSION_ID+1"

sudo install -d /usr/share/postgresql-common/pgdg
sudo curl -fsSL --retry 5 --retry-all-errors --connect-timeout 30 -o /usr/share/postgresql-common/pgdg/apt.postgresql.org.asc https://www.postgresql.org/media/keys/ACCC4CF8.asc
echo "deb [signed-by=/usr/share/postgresql-common/pgdg/apt.postgresql.org.asc] https://apt.postgresql.org/pub/repos/apt $VERSION_CODENAME-pgdg main $major" | sudo tee /etc/apt/sources.list.d/pgdg.list > /dev/null
# Only the clusters the tests make: the package would start one of its own.
sudo install -d /etc/postgresql-common
echo "create_main_cluster = false" | sudo tee -a /etc/postgresql-common/createcluster.conf > /dev/null
sudo apt-get update -qq -o Acquire::Retries=5
sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq -o Acquire::Retries=5 --no-install-recommends "postgresql-$major$pin" "postgresql-client-$major$pin" libpq-dev gdb > /dev/null
# The headers and PGXS, without the clang and LLVM the package asks for to build bitcode, which the build turns off (with_llvm=no): they are a minute of every job.
cd "$(mktemp -d)"
apt-get download -qq -o Acquire::Retries=5 "postgresql-server-dev-$major$pin"
sudo dpkg -i --force-depends ./postgresql-server-dev-"$major"_*.deb > /dev/null
"/usr/lib/postgresql/$major/bin/postgres" --version
