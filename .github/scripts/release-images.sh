#!/usr/bin/env bash
# Pushes packages.yml's images to a registry as one multi-arch image per Postgres major: <image>:<major> and <image>:<major>-<version>, each a manifest list over amd64 and arm64.
#
#   .github/scripts/release-images.sh <artifacts directory> <image> <version>
#
# <image> is the repository the images go to, as ghcr.io/colinhacks/kyber-postgres, pgkyber/kyber-postgres on Docker Hub, or localhost:5000/kyber-postgres for a dry run; the caller has logged in to its registry. Each architecture's image is pushed first under <major>-<version>-<arch>, which the manifest lists name.
set -euo pipefail
from="${1:?the downloaded artifacts}"
image="${2:?the image repository}"
version="${3:?the version}"
majors="${MAJORS:-14 15 16 17 18 19}"

for major in $majors; do
  sources=()
  for arch in amd64 arm64; do
    archive="$from/images-$arch/kyber-postgres-$major-$arch.tar.gz"
    [ -f "$archive" ] || { echo "::error::no $archive"; exit 1; }
    docker load -q -i "$archive" > /dev/null
    got="$(docker image inspect -f '{{.Architecture}} {{index .Config.Labels "org.opencontainers.image.version"}}' "kyber-postgres:$major")"
    [ "$got" = "$arch $version" ] || { echo "::error::kyber-postgres:$major from $archive is $got, not $arch $version"; exit 1; }
    docker tag "kyber-postgres:$major" "$image:$major-$version-$arch"
    docker push -q "$image:$major-$version-$arch"
    docker rmi -f "kyber-postgres:$major" > /dev/null
    sources+=("$image:$major-$version-$arch")
  done
  docker buildx imagetools create -t "$image:$major" -t "$image:$major-$version" "${sources[@]}"
  platforms="$(docker buildx imagetools inspect --raw "$image:$major-$version" | jq -r '[.manifests[].platform | "\(.os)/\(.architecture)"] | sort | join(" ")')"
  [ "$platforms" = "linux/amd64 linux/arm64" ] || { echo "::error::$image:$major-$version holds $platforms"; exit 1; }
  echo "$image:$major and $image:$major-$version: $platforms"
done
