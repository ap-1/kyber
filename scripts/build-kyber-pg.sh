#!/usr/bin/env bash
# Build and install a patched PostgreSQL 18.7 with Kyber's core SSI WatchLock
# and Commit Ring hooks (`patches/postgres-18-kyber-core.patch`).
#
# Usage:
#   scripts/build-kyber-pg.sh [pg_src_dir] [install_prefix]
#
# Defaults:
#   pg_src_dir     = /Users/colin/Documents/repos/postgres-REL_18_7
#   install_prefix = /tmp/kyber-pg18-inst
#
# Prints the installed `pg_config` path to stdout (build logs go to stderr).
set -euo pipefail

PG_SRC_DIR="${1:-/Users/colin/Documents/repos/postgres-REL_18_7}"
INSTALL_PREFIX="${2:-/tmp/kyber-pg18-inst}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
PATCH_FILE="$REPO_ROOT/patches/postgres-18-kyber-core.patch"
BUILD_DIR="${KYBER_PG_BUILD_DIR:-/tmp/kyber-pg18-build}"

if [ ! -d "$PG_SRC_DIR" ]; then
  echo "error: PostgreSQL source directory not found: $PG_SRC_DIR" >&2
  exit 1
fi

if [ ! -f "$PATCH_FILE" ]; then
  echo "error: Kyber core patch not found: $PATCH_FILE" >&2
  exit 1
fi

NCPU="$(sysctl -n hw.ncpu 2>/dev/null || nproc 2>/dev/null || echo 4)"

echo "[build-kyber-pg] Source:  $PG_SRC_DIR" >&2
echo "[build-kyber-pg] Build:   $BUILD_DIR" >&2
echo "[build-kyber-pg] Prefix:  $INSTALL_PREFIX" >&2
echo "[build-kyber-pg] Patch:   $PATCH_FILE" >&2
echo "[build-kyber-pg] Jobs:    $NCPU" >&2

rm -rf "$BUILD_DIR"
mkdir -p "$(dirname "$BUILD_DIR")"

if [ -d "$PG_SRC_DIR/.git" ] || [ -f "$PG_SRC_DIR/.git" ]; then
  echo "[build-kyber-pg] Cloning clean PostgreSQL source into $BUILD_DIR..." >&2
  git clone --local --no-hardlinks "$PG_SRC_DIR" "$BUILD_DIR" >&2
else
  echo "[build-kyber-pg] Copying PostgreSQL source into $BUILD_DIR..." >&2
  cp -a "$PG_SRC_DIR" "$BUILD_DIR"
fi

echo "[build-kyber-pg] Applying Kyber core patch..." >&2
if [ -d "$BUILD_DIR/.git" ]; then
  git -C "$BUILD_DIR" apply --whitespace=nowarn "$PATCH_FILE" >&2
else
  patch -p1 -d "$BUILD_DIR" < "$PATCH_FILE" >&2
fi

cd "$BUILD_DIR"

python3 "$SCRIPT_DIR/check-core-hooks.py" "$BUILD_DIR" >&2

echo "[build-kyber-pg] Configuring PostgreSQL..." >&2
./configure --prefix="$INSTALL_PREFIX" --without-icu --without-readline >&2

echo "[build-kyber-pg] Building PostgreSQL with $NCPU parallel jobs..." >&2
make -j"$NCPU" >&2

echo "[build-kyber-pg] Installing PostgreSQL to $INSTALL_PREFIX..." >&2
make install >&2

PG_CONFIG="$INSTALL_PREFIX/bin/pg_config"
if [ ! -x "$PG_CONFIG" ]; then
  echo "error: expected pg_config at $PG_CONFIG after install" >&2
  exit 1
fi

echo "[build-kyber-pg] Done." >&2
echo "$PG_CONFIG"
