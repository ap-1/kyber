#!/usr/bin/env bash
# The image's install check, on a machine with Docker and Node: the image started as the quickstart starts it, then one live query from the packed kybersql to its first change. CREATE EXTENSION kyber has run already, and wal_level is the image's own.
#
#   packaging/test/docker-check.sh <image> <kybersql .tgz>
set -euo pipefail
image="${1:?an image}"
tgz="$(cd "$(dirname "${2:?the packed kybersql}")" && pwd)/$(basename "$2")"
here="$(cd "$(dirname "$0")" && pwd)"
name="kyber-check-$$"
port=55499

check="$(mktemp -d)"
cp "$here/first-change.mjs" "$check/"
(cd "$check" && echo '{ "private": true, "type": "module" }' > package.json && npm install --no-audit --no-fund --loglevel=error "$tgz" > /dev/null)

docker run -d --name "$name" -p "127.0.0.1:$port:5432" -e POSTGRES_PASSWORD=postgres "$image" > /dev/null
trap 'docker rm -f "$name" > /dev/null 2>&1 || true' EXIT
# Ready once the server the entrypoint starts after making the cluster takes connections over TCP.
for _ in $(seq 120); do
  docker exec "$name" pg_isready -q -h 127.0.0.1 -U postgres && break
  sleep 1
done
if (cd "$check" && DATABASE_URL="postgres://postgres:postgres@127.0.0.1:$port/postgres" node first-change.mjs); then
  echo "PASS $image"
else
  echo "FAIL $image"
  docker logs "$name" 2>&1 | tail -40
  exit 1
fi
