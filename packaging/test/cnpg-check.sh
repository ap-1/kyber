#!/usr/bin/env bash
# Verifies a CloudNativePG ImageVolume OCI image against a clean stock Postgres container:
# checks the FROM scratch image layout, mounts its contents read-only at /extensions/kyber,
# configures extension_control_path and dynamic_library_path as CloudNativePG does, and runs
# CREATE EXTENSION kyber + one live query through packed kybersql (both without preload and
# with shared_preload_libraries=kyber).
#
#   packaging/test/cnpg-check.sh <cnpg image> <base postgres image> <kybersql .tgz>
set -euo pipefail
ext_image="${1:?a CNPG extension image}"
pg_image="${2:?a base postgres image (e.g. postgres:18)}"
tgz="$(cd "$(dirname "${3:?the packed kybersql}")" && pwd)/$(basename "$3")"
here="$(cd "$(dirname "$0")" && pwd)"
port=55519

work="$(mktemp -d)"
ext_dir="$work/ext"
check="$work/check"
mkdir -p "$ext_dir" "$check"
vol="kyber-cnpg-vol-$$"
cname=""
cleanup() {
  [ -n "$cname" ] && docker rm -f "$cname" > /dev/null 2>&1 || true
  docker volume rm -f "$vol" > /dev/null 2>&1 || true
  rm -rf "$work"
}
trap cleanup EXIT

# Export the FROM scratch image, verify its CNPG layout, and copy into an ephemeral Docker volume
# mounted read-only (avoids host bind-mount path/permission quirks across Linux and macOS VMs).
cid="$(docker create "$ext_image" /nonexistent)"
docker export "$cid" | tar -xf - -C "$ext_dir"
docker rm -f "$cid" > /dev/null

test -f "$ext_dir/lib/kyber.so"
test -f "$ext_dir/share/extension/kyber.control"
test -f "$ext_dir/licenses/kyber/copyright"
ls "$ext_dir/share/extension"/kyber--*.sql > /dev/null
echo "layout ok ($ext_image):"
(cd "$ext_dir" && find lib share licenses -type f | sort | sed 's/^/  /')

docker volume create "$vol" > /dev/null
# Populate volume via tar over stdin so it works regardless of host filesystem sharing.
COPYFILE_DISABLE=1 tar -C "$ext_dir" -cf - lib share licenses \
  | docker run --rm -i --user root -v "$vol:/dst" --entrypoint sh "$pg_image" -c 'tar -xf - -C /dst && chmod -R a+rX /dst'

cp "$here/first-change.mjs" "$check/"
(cd "$check" && echo '{ "private": true, "type": "module" }' > package.json && npm install --no-audit --no-fund --loglevel=error "$tgz" > /dev/null)

run_mode() {
  local mode="$1"
  local preload="$2"
  cname="kyber-cnpg-check-${mode}-$$"
  local args=(
    -c "extension_control_path=/extensions/kyber/share:\$system"
    -c "dynamic_library_path=/extensions/kyber/lib:\$libdir"
  )
  # Postgres 19 switches logical WAL on at the first live query; Postgres 18 needs wal_level=logical.
  case "$pg_image" in
    *:18* | *postgresql:18*) args+=(-c "wal_level=logical") ;;
  esac
  if [ "$preload" = 1 ]; then
    args+=(-c "shared_preload_libraries=kyber")
  fi

  docker run -d --name "$cname" -p "127.0.0.1:$port:5432" \
    -e POSTGRES_PASSWORD=postgres \
    -v "$vol:/extensions/kyber:ro" \
    "$pg_image" "${args[@]}" > /dev/null

  ready=0
  for _ in $(seq 120); do
    if [ "$(docker inspect -f '{{.State.Running}}' "$cname" 2> /dev/null || echo false)" != "true" ]; then
      echo "FAIL ($mode): container $cname exited before Postgres became ready" >&2
      docker logs "$cname" 2>&1 | tail -40
      exit 1
    fi
    if docker exec "$cname" pg_isready -q -h 127.0.0.1 -U postgres; then
      ready=1
      break
    fi
    sleep 1
  done
  if [ "$ready" != 1 ]; then
    echo "FAIL ($mode): Postgres did not become ready within 120s" >&2
    docker logs "$cname" 2>&1 | tail -40
    exit 1
  fi

  # Confirm kyber is mounted at /extensions/kyber and not baked into the base Postgres image.
  docker exec "$cname" test -f /extensions/kyber/lib/kyber.so
  docker exec "$cname" test -f /extensions/kyber/share/extension/kyber.control
  if docker exec "$cname" sh -c 'test -e "/usr/lib/postgresql/${PG_MAJOR}/lib/kyber.so"'; then
    echo "FAIL: base image $pg_image already contains kyber.so" >&2
    exit 1
  fi

  local url="postgres://postgres:postgres@127.0.0.1:$port/postgres"
  if ! docker exec -u postgres "$cname" psql -qXAt -v ON_ERROR_STOP=1 -c "CREATE EXTENSION kyber"; then
    echo "FAIL ($mode): CREATE EXTENSION kyber" >&2
    docker logs "$cname" 2>&1 | tail -40
    exit 1
  fi
  if [ "$preload" = 1 ]; then
    got="$(docker exec -u postgres "$cname" psql -qXAt -v ON_ERROR_STOP=1 -c "SELECT (kyber.server()::jsonb)->>'preloaded'")"
    [ "$got" = "true" ] || { echo "FAIL ($mode): expected preloaded=true, got $got" >&2; exit 1; }
  fi
  if ! (cd "$check" && DATABASE_URL="$url" node first-change.mjs); then
    echo "FAIL ($mode): first-change.mjs" >&2
    docker logs "$cname" 2>&1 | tail -40
    exit 1
  fi

  docker rm -f "$cname" > /dev/null
  cname=""
  echo "PASS $ext_image on $pg_image ($mode)"
}

run_mode "default" 0
run_mode "preloaded" 1
