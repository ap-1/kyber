#!/usr/bin/env bash
# Pushes packages.yml's images to a registry as one multi-arch image per Postgres major: <image>:<major> and <image>:<major>-<version>, each a manifest list over amd64 and arm64.
#
#   RELEASE_SHA=<commit> .github/scripts/release-images.sh <artifacts directory> <image> <version>
#
# <image> is the repository the images go to, as ghcr.io/reylosql/kyber, pgkyber/kyber-postgres on Docker Hub, or localhost:5000/kyber-postgres for a dry run; the caller has logged in to its registry. Each architecture's image is pushed first under <tag>-<version>-<arch>, which the manifest lists name. A major built on a Postgres release candidate (PG19_TAG in packages.yml, as 19rc2) is tagged by that candidate instead of its major, so that <image>:19 is only ever Postgres 19's release.
set -euo pipefail
from="${1:?the downloaded artifacts}"
image="${2:?the image repository}"
version="${3:?the version}"
majors="${MAJORS:-14 15 16 17 18 19}"
cnpg_majors="${CNPG_MAJORS:-18 19}"
pg19="$(sed -n 's/^  PG19_TAG: //p' "$(dirname "$0")/../workflows/packages.yml")"

push_multiarch() {
  local artifact_prefix="$1" local_repo="$2" target_image="$3" major_list="$4"
  for major in $major_list; do
    local tag="$major"
    if [ "$major" = 19 ]; then case "$pg19" in *rc* | *beta*) tag="$pg19" ;; esac; fi
    local sources=()
    for arch in amd64 arm64; do
      local archive="$from/${artifact_prefix}-${arch}/${local_repo}-${major}-${arch}.tar.gz"
      [ -f "$archive" ] || { echo "::error::no $archive"; exit 1; }
      docker load -q -i "$archive" > /dev/null
      local got
      got="$(docker image inspect -f '{{.Architecture}} {{index .Config.Labels "org.opencontainers.image.version"}} {{index .Config.Labels "org.opencontainers.image.revision"}}' "${local_repo}:${major}")"
      [ "$got" = "$arch $version $RELEASE_SHA" ] || { echo "::error::${local_repo}:${major} from $archive is $got, not $arch $version $RELEASE_SHA"; exit 1; }
      docker tag "${local_repo}:${major}" "${target_image}:${tag}-${version}-${arch}"
      docker push -q "${target_image}:${tag}-${version}-${arch}"
      docker rmi -f "${local_repo}:${major}" > /dev/null
      sources+=("${target_image}:${tag}-${version}-${arch}")
    done
    docker buildx imagetools create -t "${target_image}:${tag}" -t "${target_image}:${tag}-${version}" "${sources[@]}"
    local platforms
    platforms="$(docker buildx imagetools inspect --raw "${target_image}:${tag}-${version}" | jq -r '[.manifests[].platform | "\(.os)/\(.architecture)"] | sort | join(" ")')"
    [ "$platforms" = "linux/amd64 linux/arm64" ] || { echo "::error::${target_image}:${tag}-${version} holds $platforms"; exit 1; }
    echo "${target_image}:${tag} and ${target_image}:${tag}-${version}: $platforms"
  done
}

push_multiarch "images" "kyber-postgres" "$image" "$majors"
push_multiarch "cnpg-images" "kyber-cnpg" "${image}-cnpg" "$cnpg_majors"
