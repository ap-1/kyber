#!/usr/bin/env bash
# The GitHub Release's assets, from packages.yml's artifacts: each major's .deb for amd64 and arm64, the PGXN zip, the packed kybersql, and SHA256SUMS over them all.
#
#   .github/scripts/release-assets.sh <artifacts directory> <out directory> <version>
#
# Refuses a set with anything missing, extra, or of another version.
set -euo pipefail
from="${1:?the downloaded artifacts}"
out="${2:?an out directory}"
version="${3:?the version}"
majors="${MAJORS:-14 15 16 17 18 19}"
mkdir -p "$out"

want=()
for arch in amd64 arm64; do
  for major in $majors; do want+=("debs-$arch/postgresql-$major-kyber_$version-1_$arch.deb"); done
done
want+=("pgxn/kyber-$version.zip" "kybersql/kybersql-$version.tgz")
for file in "${want[@]}"; do
  [ -f "$from/$file" ] || { echo "::error::no $file among the artifacts"; ls -R "$from"; exit 1; }
  cp "$from/$file" "$out/"
done
found="$(find "$from"/debs-* "$from"/pgxn "$from"/kybersql -type f | wc -l)"
[ "$found" -eq "${#want[@]}" ] || { echo "::error::the artifacts hold $found files, not ${#want[@]}"; find "$from" -type f; exit 1; }
(cd "$out" && sha256sum -- *.deb *.zip *.tgz > SHA256SUMS && cat SHA256SUMS)
