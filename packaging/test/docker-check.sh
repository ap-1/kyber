#!/usr/bin/env bash
# The image's install check, on a machine with Docker and Node: the image started as the quickstart starts it, then one live query from the packed kybersql to its first change, and from Postgres 18 a connection over TLS with ML-KEM keys. CREATE EXTENSION kyber has run already, and wal_level and ssl_groups are the image's own.
#
#   packaging/test/docker-check.sh <image> <kybersql .tgz>
set -euo pipefail
image="${1:?an image}"
tgz="$(cd "$(dirname "${2:?the packed kybersql}")" && pwd)/$(basename "$2")"
here="$(cd "$(dirname "$0")" && pwd)"
name="kyber-check-$$"
port=55499

check="$(mktemp -d)"
cp "$here/first-change.mjs" "$here/ml-kem.mjs" "$check/"
(cd "$check" && echo '{ "private": true, "type": "module" }' > package.json && npm install --no-audit --no-fund --loglevel=error "$tgz" > /dev/null)

docker run -d --name "$name" -p "127.0.0.1:$port:5432" -e POSTGRES_PASSWORD=postgres "$image" > /dev/null
trap 'docker rm -f "$name" > /dev/null 2>&1 || true' EXIT
# Ready once the server the entrypoint starts after making the cluster takes connections over TCP.
for _ in $(seq 120); do
  docker exec "$name" pg_isready -q -h 127.0.0.1 -U postgres && break
  sleep 1
done
url="postgres://postgres:postgres@127.0.0.1:$port/postgres"
# TLS turned on as a user would, with a certificate of the check's own; the keys must then be agreed with ML-KEM.
tls() {
  [ "$(docker exec "$name" sh -c 'echo "$PG_MAJOR"')" -ge 18 ] || return 0
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -keyout "$check/server.key" -out "$check/server.crt" -days 1 -subj /CN=localhost 2> /dev/null
  docker cp -q "$check/server.crt" "$name:/var/lib/postgresql/server.crt"
  docker cp -q "$check/server.key" "$name:/var/lib/postgresql/server.key"
  docker exec "$name" sh -c 'chown postgres:postgres /var/lib/postgresql/server.* && chmod 600 /var/lib/postgresql/server.key'
  docker exec -u postgres "$name" psql -qXAt -c "alter system set ssl_cert_file = '/var/lib/postgresql/server.crt'" -c "alter system set ssl_key_file = '/var/lib/postgresql/server.key'" -c "alter system set ssl = on" -c "select pg_reload_conf()" > /dev/null
  (cd "$check" && DATABASE_URL="$url" node ml-kem.mjs)
}
if (cd "$check" && DATABASE_URL="$url" node first-change.mjs) && tls; then
  echo "PASS $image"
else
  echo "FAIL $image"
  docker logs "$name" 2>&1 | tail -40
  exit 1
fi
