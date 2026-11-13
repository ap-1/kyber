#!/usr/bin/env bash
# Uploads the PGXN zip to PGXN Manager, as pgxn/docker-pgxn-tools' pgxn-release does, under the maintainer's PGXN account.
#
#   .github/scripts/release-pgxn.sh publish|dry-run <kyber zip> <version>
#
# Needs PGXN_USERNAME and PGXN_PASSWORD to publish. A version PGXN already lists is skipped. The dry run checks the zip and the version and contacts PGXN only to read what it lists.
set -euo pipefail
mode="${1:?publish or dry-run}"
zip="${2:?the PGXN zip}"
version="${3:?the version}"

meta="$(unzip -p "$zip" "kyber-$version/META.json" | jq -r '"\(.name) \(.version)"')"
[ "$meta" = "kyber $version" ] || { echo "::error::$zip's META.json says $meta, not kyber $version"; exit 1; }

# PGXN's API lists a distribution's releases once it has any; a 404 means kyber has none yet.
listed="$(curl -sf https://api.pgxn.org/dist/kyber.json || true)"
if [ -n "$listed" ] && jq -e --arg v "$version" '[.releases[][]?.version] | index($v)' <<< "$listed" > /dev/null; then
  echo "kyber $version is already on PGXN"
  exit 0
fi
if [ -n "$listed" ]; then echo "PGXN lists kyber $(jq -c '[.releases[][]?.version]' <<< "$listed")"; else echo "PGXN lists no kyber release"; fi

if [ "$mode" = dry-run ]; then
  echo "a release would upload $(basename "$zip") ($(stat -c %s "$zip") bytes) to https://manager.pgxn.org/upload"
  exit 0
fi

[ -n "${PGXN_USERNAME:-}" ] && [ -n "${PGXN_PASSWORD:-}" ] || { echo "::error::PGXN_USERNAME and PGXN_PASSWORD are not set on the release environment"; exit 1; }
# the credentials go to curl through a file, never on its command line
netrc="$(mktemp)"
trap 'rm -f "$netrc"' EXIT
printf 'machine manager.pgxn.org login %s password %s\n' "$PGXN_USERNAME" "$PGXN_PASSWORD" > "$netrc"
status="$(curl --netrc-file "$netrc" -F 'submit=Release It!' -F "archive=@$zip" -H 'X-Requested-With: XMLHttpRequest' --silent --output "$RUNNER_TEMP/pgxn-response.txt" --write-out '%{http_code}' https://manager.pgxn.org/upload)"
cat "$RUNNER_TEMP/pgxn-response.txt"; echo
[ "$status" = 200 ] || { echo "::error::PGXN refused the upload (HTTP $status)"; exit 1; }
echo "kyber $version uploaded to PGXN"
