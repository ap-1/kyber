#!/usr/bin/env bash
# The hunt in a Linux container, where most servers run. Two kinds of run, since LLVM's JIT and AddressSanitizer will not load in one process ("incompatible ASan runtimes"):
#
#   extension/test/hunt/linux.sh sanitized <version> <work directory> [canary suites corpus hostile fuzz]
#       the sanitized server built from source, JIT off
#   extension/test/hunt/linux.sh jit <major version> <work directory> [suites corpus hostile fuzz]
#       the Docker image's own server, with no sanitizer and every statement JIT-compiled: a crash shows as a signal
#
# HUNT_NO_PRELOAD=1 runs either on a server that does not preload kyber. Needs Docker. Removes its container when it ends; what it builds stays in the work directory. <work directory>/src must hold, or will fetch, the source of the regression suite.
set -euo pipefail
kind="${1:?sanitized or jit}"
version="${2:?a Postgres version}"
work="${3:?a work directory}"
what="${4:-all}"
here="$(cd "$(dirname "$0")" && pwd)"
root="$(cd "$here/../../.." && pwd)"
mkdir -p "$work"
work="$(cd "$work" && pwd)"
# kybersql's node_modules link into nub's store, by absolute path.
store=()
[ -d "$HOME/.cache/nub" ] && store=(-v "$HOME/.cache/nub:$HOME/.cache/nub:ro")
if [ "$kind" = sanitized ]; then
  docker build -q -t kyber-hunt -f - "$here" > /dev/null <<'DOCKER'
FROM node:24-bookworm
RUN apt-get update -qq && apt-get install -y -qq clang binutils bison flex make perl pkg-config > /dev/null
RUN useradd -m hunt && printf '#!/bin/sh\nexec node --experimental-strip-types --no-warnings "$@"\n' > /usr/local/bin/nub && chmod +x /usr/local/bin/nub
DOCKER
  exec docker run --rm --name "kyber-hunt-$$" --user hunt --shm-size=512m --security-opt seccomp=unconfined "${store[@]}" \
    -v "$root":/kyber:ro -v "$work":/work -e HUNT_KIND=sanitized -e HUNT_WHAT="$what" -e HUNT_VERSION="$version" -e HUNT_FUZZ_SEEDS="${HUNT_FUZZ_SEEDS:-8}" -e HUNT_NO_PRELOAD="${HUNT_NO_PRELOAD:-}" \
    kyber-hunt bash /kyber/extension/test/hunt/linux-inside.sh
fi
docker build -q -t "kyber-hunt-jit-$version" --build-arg "PG=$version" -f - "$here" > /dev/null <<'DOCKER'
ARG PG
FROM postgres:${PG}
ARG PG
COPY --from=node:24-bookworm /usr/local/bin/node /usr/local/bin/node
RUN apt-get update -qq && apt-get install -y -qq postgresql-server-dev-${PG} gcc libc6-dev make binutils > /dev/null && printf '#!/bin/sh\nexec node --experimental-strip-types --no-warnings "$@"\n' > /usr/local/bin/nub && chmod +x /usr/local/bin/nub
DOCKER
exec docker run --rm --name "kyber-hunt-jit-$$" --shm-size=512m "${store[@]}" \
  -v "$root":/kyber:ro -v "$work":/work -e HUNT_KIND=jit -e HUNT_WHAT="$what" -e HUNT_VERSION="$version" -e HUNT_FUZZ_SEEDS="${HUNT_FUZZ_SEEDS:-8}" -e HUNT_NO_PRELOAD="${HUNT_NO_PRELOAD:-}" \
  "kyber-hunt-jit-$version" bash /kyber/extension/test/hunt/linux-inside.sh
