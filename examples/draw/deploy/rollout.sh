#!/bin/bash
# Builds this checkout's Draw, tests it, and puts it live on the host with cutover.sh. Nothing here
# names the host: DRAW_SSH is a command that runs its one argument as a shell command there, with stdin passed through
# (a wrapper around ssh, kept with the host's other details outside the repository). DRAW_CHECKOUT builds another
# checkout of this repository with this one's tools.
#
#   DRAW_SSH=<command> KYBER_TEST_BIN=<Postgres bin dir with kyber> KYBER_TEST_PORT=<first of three free ports> \
#     examples/draw/deploy/rollout.sh [--static-only] [--allow-dirty] [--dry-run]
#   DRAW_SSH=<command> examples/draw/deploy/rollout.sh adopt | rollback | status
#
# The second form sends this cutover.sh and runs that command of it on the host. Otherwise:
#
# 1. Builds from a clean checkout: `nub install --frozen-lockfile` in kybersql/ and examples/draw/, then
#    `nub run build`, whose exit status counts (a failed build can leave a partial server.js behind). The bundle
#    must import nothing but Node's builtins.
# 2. Packs dist/ and dist-server/ as a release, with a manifest naming the commit and the hashes of both.
# 3. Asks the host for the live server.js's hash. If this one differs, runs Draw's own tests (`nub run test`), which
#    build the bundle again from the same source and start it on a primary, a standby and a proxy that routes live
#    queries to it, as the host's database does; none may fail or skip. `--static-only` skips this: the host keeps
#    its live server.js.
# 4. Sends the release and runs cutover.sh deploy on it there. `--dry-run` stops before this.
set -euo pipefail

TOOLS=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
REPO=$(cd "${DRAW_CHECKOUT:-$TOOLS/../../..}" && pwd)
DRAW=$REPO/examples/draw
ROOT=${DRAW_ROOT:-/opt/kyber-canvas}
static_only=0
allow_dirty=0
dry_run=0
command=deploy
for arg in "$@"; do
  case $arg in
    --static-only) static_only=1 ;;
    --allow-dirty) allow_dirty=1 ;;
    --dry-run) dry_run=1 ;;
    adopt | rollback | status) command=$arg ;;
    *) echo "unknown option $arg" >&2 && exit 2 ;;
  esac
done
say() { printf '%s %s\n' "$(date -u +%H:%M:%S)" "$*" >&2; }
die() {
  say "stopped: $*"
  exit 1
}
: "${DRAW_SSH:?names no command that reaches the host}"
remote() { $DRAW_SSH "$1"; }

if [ "$command" != deploy ]; then
  COPYFILE_DISABLE=1 tar --no-xattrs -C "$TOOLS" -cz cutover.sh probe.ts \
    | remote "d=\$(mktemp -d) && tar -xz -C \$d --warning=no-unknown-keyword && sudo bash \$d/cutover.sh $command; rc=\$?; rm -rf \$d; exit \$rc"
  exit
fi

commit=$(git -C "$REPO" rev-parse HEAD)
# The tools here aren't in the bundle.
dirty=$(git -C "$REPO" status --porcelain -- kybersql examples/draw ':!examples/draw/deploy')
if [ -n "$dirty" ]; then
  [ "$allow_dirty" = 1 ] || die "kybersql/ or examples/draw/ has uncommitted changes, so the bundle would be no commit's:
$dirty"
  say "building with uncommitted changes (--allow-dirty)"
fi

say "building $commit"
(cd "$REPO/kybersql" && env -u NODE_COMPAT nub install --frozen-lockfile > /dev/null) || die "nub install failed in kybersql/"
(cd "$DRAW" && env -u NODE_COMPAT nub install --frozen-lockfile > /dev/null) || die "nub install failed in examples/draw/"
rm -rf "$DRAW/dist" "$DRAW/dist-server"
(cd "$DRAW" && env -u NODE_COMPAT nub run build > /dev/null) || die "the build failed"
foreign=$(cd "$TOOLS" && node -e 'console.log((await import("./release.ts")).foreignImports(process.argv[1]).join(", "))' "$DRAW")
[ -z "$foreign" ] || die "server.js imports $foreign, which the host does not have"

work=$(mktemp -d "${TMPDIR:-/tmp}/draw-rollout.XXXXXX")
trap 'rm -rf "$work"' EXIT
stage=$work/release
mkdir -p "$stage/dist-server" "$stage/deploy"
cp -R "$DRAW/dist" "$stage/dist"
cp "$DRAW/dist-server/server.js" "$stage/dist-server/server.js"
cp "$TOOLS/cutover.sh" "$TOOLS/probe.ts" "$stage/deploy/"
hashes=$(cd "$TOOLS" && node release.ts "$stage")
server=$(node -e 'console.log(JSON.parse(process.argv[1]).server)' "$hashes")
static=$(node -e 'console.log(JSON.parse(process.argv[1]).static)' "$hashes")
id=$(date -u +%Y%m%dT%H%M%SZ)-${commit:0:8}-${server:0:8}
printf '{"id":"%s","commit":"%s","dirty":%s,"server":"%s","static":"%s","built":"%s"}\n' \
  "$id" "$commit" "$([ -n "$dirty" ] && echo true || echo false)" "$server" "$static" "$(date -u +%FT%TZ)" > "$stage/manifest.json"
say "release $id: server $(echo "$server" | cut -c1-12), page $(echo "$static" | cut -c1-12)"

if [ "$static_only" = 0 ]; then
  live_server=$(remote "sudo sha256sum $ROOT/current/dist-server/server.js" | cut -d' ' -f1) \
    || die "could not read $ROOT/current on the host (has rollout.sh adopt run there?)"
  if [ "$live_server" = "$server" ]; then
    say "server.js is the live one's: only the page changes, and the host checks it"
  else
    say "server.js changes: $(echo "$live_server" | cut -c1-12) -> $(echo "$server" | cut -c1-12); running Draw's tests"
    : "${KYBER_TEST_BIN:?names no Postgres bin directory with kyber installed, for the bundle test}"
    : "${KYBER_TEST_PORT:?names no free ports for the bundle test}"
    # Under a test runner's NODE_TEST_CONTEXT, node --test runs no file at all.
    out=$(cd "$DRAW" && env -u NODE_COMPAT -u NODE_TEST_CONTEXT nub run test 2>&1) || die "Draw's tests failed:
$(echo "$out" | tail -n 30)"
    # A test that skipped, or a run with none, proved nothing about the routed host.
    { echo "$out" | grep -Eq '^(# pass|ℹ pass) [1-9]' && echo "$out" | grep -Eq '^(# skip|ℹ skipped) 0$'; } \
      || die "Draw's tests did not all run:
$(echo "$out" | tail -n 30)"
    say "Draw's tests passed"
  fi
fi

COPYFILE_DISABLE=1 tar --no-xattrs -C "$stage" -czf "$work/release.tgz" .
if [ "$dry_run" = 1 ]; then
  cp "$work/release.tgz" "$TOOLS/$id.tgz"
  say "dry run: the release is $TOOLS/$id.tgz; nothing was sent"
  exit 0
fi
say "sending $id to the host"
remote "cat > /tmp/draw-$id.tgz" < "$work/release.tgz"
remote "d=\$(mktemp -d) && tar -xzf /tmp/draw-$id.tgz -C \$d ./deploy/cutover.sh ./deploy/probe.ts && sudo bash \$d/deploy/cutover.sh deploy $([ "$static_only" = 1 ] && echo --static-only) /tmp/draw-$id.tgz; rc=\$?; rm -rf \$d /tmp/draw-$id.tgz; exit \$rc" < /dev/null
