#!/bin/bash
# Puts a Draw release live on its host, as root, so that a broken one never takes the site down and a bad cutover
# rolls itself back. Each release is a directory of its own under $ROOT/releases, `current` names the live one and
# `previous` the one before it, and the service runs `current`:
#
#   cutover.sh adopt                       once: the files the service runs in place become the first release
#   cutover.sh deploy [--static-only] <release.tgz>
#   cutover.sh rollback                    to `previous`, with the same checks
#   cutover.sh status
#
# A release whose server.js is the live one's changes only the page: `current` moves and the running server serves it
# at once, with no restart. `--static-only` makes any release one of those, with the live server.js carried over, so a
# page change can't replace the backend. A new server.js must first have passed standin.ts, rehearsed against the
# release live now (its standin.json). It then starts beside the live server on another port, as the service's own
# user, with the service's environment and limits: if it isn't ready, it stops there and the site never notices.
# Only then does `current` move and the service restart. Ready means probe.ts's answer (health, the stream held open,
# `/` and its assets the release's own bytes) and the same process still running $SETTLE seconds later. Anything
# less, a restart loop included, moves `current` back and restarts the release that was live, checked the same way.
#
# It runs as a transient systemd unit ($SERVICE-rollout), so a dropped SSH connection can't stop it halfway, and holds
# a lock so two rollouts never overlap. DRAW_ROOT, DRAW_SERVICE, DRAW_NODE, DRAW_ENV_FILE, DRAW_DARK_PORT,
# DRAW_SETTLE, DRAW_DEADLINE and DRAW_KEEP override the defaults below.
set -euo pipefail

ROOT=${DRAW_ROOT:-/opt/kyber-canvas}
SERVICE=${DRAW_SERVICE:-kyber-canvas}
NODE=${DRAW_NODE:-/opt/node/bin/node}
ENV_FILE=${DRAW_ENV_FILE:-/etc/$SERVICE.env}
DARK_PORT=${DRAW_DARK_PORT:-3416}
SETTLE=${DRAW_SETTLE:-15}
DEADLINE=${DRAW_DEADLINE:-30}
KEEP=${DRAW_KEEP:-5}
UNIT=/etc/systemd/system/$SERVICE.service
HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)

say() { printf '%s %s\n' "$(date -u +%H:%M:%S)" "$*"; }
die() {
  say "refused: $*" >&2
  exit 1
}

[ "$(id -u)" = 0 ] || die "run it as root"
[ $# -ge 1 ] || die "usage: cutover.sh adopt | deploy [--static-only] <release.tgz> | rollback | status"

# Under its own unit, so that the rollout outlives the connection that started it; `status` needs none. What it says
# goes to the journal, tagged $SERVICE-rollout, and is followed here: a dropped connection loses the reader, not the
# rollout, and `journalctl -t $SERVICE-rollout` has it all afterwards.
if [ -z "${DRAW_ROLLOUT_UNIT:-}" ] && [ "$1" != status ]; then
  pass=(--setenv=DRAW_ROLLOUT_UNIT=1)
  for name in ${!DRAW_*}; do pass+=("--setenv=$name=${!name}"); done
  systemctl is-active --quiet "$SERVICE-rollout" && die "another rollout is running: journalctl -t $SERVICE-rollout"
  systemctl reset-failed "$SERVICE-rollout" 2>/dev/null || true
  cursor=$(journalctl -n 0 -q --show-cursor | sed -n 's/^-- cursor: //p')
  journalctl -f -q -o cat -t "$SERVICE-rollout" --after-cursor="$cursor" &
  follow=$!
  status=0
  systemd-run --quiet --wait --collect --unit="$SERVICE-rollout" -p KillMode=process -p "SyslogIdentifier=$SERVICE-rollout" \
    "${pass[@]}" /bin/bash "$HERE/cutover.sh" "$@" || status=$?
  sleep 1
  kill "$follow" 2> /dev/null || true
  wait "$follow" 2> /dev/null || true
  exit "$status"
fi

env_value() { [ ! -f "$ENV_FILE" ] || sed -n "s/^$1=['\"]*\([^'\"]*\)['\"]*\$/\1/p" "$ENV_FILE" | tail -1; }
PORT=$(env_value PORT)
PORT=${PORT:-3415}
# Where the server listens, which the checks ask; a wildcard is asked on the loopback.
LISTEN=$(env_value HOST)
case ${LISTEN:-0.0.0.0} in 0.0.0.0 | :: | '[::]') LISTEN=127.0.0.1 ;; esac
[[ $LISTEN == *:* && $LISTEN != \[* ]] && LISTEN="[$LISTEN]"

server_hash() { sha256sum "$1/dist-server/server.js" | cut -d' ' -f1; }
# As standin.ts's staticHash: every file under dist/, AppleDouble files left out, in byte order.
static_hash() { (cd "$1/dist" && find . -type f ! -name '._*' -print0 | LC_ALL=C sort -z | xargs -0 sha256sum | sha256sum | cut -d' ' -f1); }
release_of() {
  local link
  link=$(readlink "$ROOT/$1" 2> /dev/null) || return 0
  echo "${link#releases/}"
}
# A value from a JSON file, by its dotted path; nothing for a file that's missing or isn't JSON.
json() { "$NODE" -e 'try { const v = JSON.parse(require("fs").readFileSync(process.argv[1], "utf8")); console.log(process.argv[2].split(".").reduce((o, k) => o?.[k], v) ?? "") } catch { console.log("") }' "$1" "$2"; }
point() { # <link> <release id>: moves the link in one rename
  ln -sfn "releases/$2" "$ROOT/.$1.next"
  mv -Tf "$ROOT/.$1.next" "$ROOT/$1"
}
prop() { systemctl show "$1" -p "$2" --value; }

# Ready on <port>, serving <release>, and the same process up through the settle, with no restart: probe.ts in the
# background, and the unit watched beside it, so a loop fails at its first exit rather than at the deadline.
gate() { # <unit> <port> <release dir>
  local unit=$1 port=$2 rel=$3 pid restarts out
  out=$(mktemp)
  restarts=$(prop "$unit" NRestarts)
  "$NODE" "$HERE/probe.ts" --url "http://$LISTEN:$port" --release "$rel" --deadline "$DEADLINE" --settle "$SETTLE" > "$out" 2>&1 &
  local probe=$!
  pid=$(prop "$unit" MainPID)
  while kill -0 "$probe" 2>/dev/null; do
    local now state
    now=$(prop "$unit" MainPID)
    state=$(prop "$unit" ActiveState)/$(prop "$unit" SubState)
    if [ "$state" != active/running ] || [ "$now" != "$pid" ] || [ "$(prop "$unit" NRestarts)" != "$restarts" ]; then
      kill "$probe" 2>/dev/null || true
      wait "$probe" 2>/dev/null || true
      say "not ready: $unit is $state, process $pid then $now, restarts $restarts then $(prop "$unit" NRestarts)"
      rm -f "$out"
      return 1
    fi
    sleep 0.5
  done
  if wait "$probe" && [ "$(prop "$unit" MainPID)" = "$pid" ] && [ "$(prop "$unit" NRestarts)" = "$restarts" ]; then
    say "ready: $(cat "$out")"
    rm -f "$out"
    return 0
  fi
  say "not ready: $(cat "$out"), process $pid then $(prop "$unit" MainPID)"
  rm -f "$out"
  return 1
}

journal_since() { journalctl -u "$1" --since "@$2" --no-pager -o cat 2>/dev/null | tail -n 20 | sed 's/^/    /'; }

# The service restarted onto <release id>, and checked; if it fails, back onto the other, checked the same way.
restart_onto() { # <release id> <release id to fall back to>
  local to=$1 back=$2 since
  ROLLBACK_TO=$back
  point current "$to"
  since=$(date +%s)
  say "restarting $SERVICE onto $to"
  systemctl restart "$SERVICE"
  if gate "$SERVICE" "$PORT" "$ROOT/releases/$to"; then
    ROLLBACK_TO=
    return 0
  fi
  say "$to failed after the restart; what it printed:"
  journal_since "$SERVICE" "$since"
  rollback_now
  return 1
}

# Back onto $ROLLBACK_TO, from a failed restart or from this script dying in the middle of one.
ROLLBACK_TO=
rollback_now() {
  local to=$ROLLBACK_TO
  [ -n "$to" ] || return 0
  ROLLBACK_TO=
  say "rolling back to $to"
  point current "$to"
  systemctl restart "$SERVICE"
  if gate "$SERVICE" "$PORT" "$ROOT/releases/$to"; then
    say "rolled back: $to is live"
  else
    say "ROLLBACK FAILED: $to did not come back either; see journalctl -u $SERVICE"
    exit 3
  fi
}
trap 'rollback_now' EXIT

# The candidate beside the live server: its own transient unit, the service's user, environment file and limits, on
# DARK_PORT. The live server keeps every visitor throughout.
dark_start() { # <release id>
  local id=$1 rel=$ROOT/releases/$1 unit=$SERVICE-candidate since ok=0
  (exec 3<> "/dev/tcp/${LISTEN//[\[\]]/}/$DARK_PORT") 2>/dev/null && die "port $DARK_PORT, for the dark start, is in use"
  systemctl stop "$unit" 2>/dev/null || true
  systemctl reset-failed "$unit" 2>/dev/null || true
  since=$(date +%s)
  say "dark start: $id on port $DARK_PORT, beside the live server"
  local user
  user=$(prop "$SERVICE" User)
  systemd-run --quiet --unit="$unit" -p Restart=no -p DynamicUser=yes ${user:+-p "User=$user"} \
    -p "EnvironmentFile=$ENV_FILE" -p "MemoryMax=$(prop "$SERVICE" MemoryMax)" -p "LimitNOFILE=$(prop "$SERVICE" LimitNOFILE)" \
    /usr/bin/env "PORT=$DARK_PORT" "STATIC=$rel/dist" "$NODE" "$rel/dist-server/server.js"
  gate "$unit" "$DARK_PORT" "$rel" && ok=1
  [ "$ok" = 1 ] || {
    say "what it printed:"
    journal_since "$unit" "$since"
  }
  systemctl stop "$unit" 2>/dev/null || true
  systemctl reset-failed "$unit" 2>/dev/null || true
  [ "$ok" = 1 ]
}

adopted() { [ -L "$ROOT/current" ] && grep -q "^ExecStart=.*$ROOT/current/dist-server/server.js" "$UNIT"; }
fix_modes() { chown -R root:root "$1" && chmod -R u=rwX,go=rX "$1"; }

prune() {
  local cur prev
  cur=$(release_of current)
  prev=$(release_of previous)
  # Newest first; keep KEEP of them, and never current or previous.
  local old
  for old in $(find "$ROOT/releases" -mindepth 1 -maxdepth 1 -type d ! -name '.*' -printf '%T@ %f\n' | sort -rn | tail -n "+$((KEEP + 1))" | cut -d' ' -f2); do
    [ "$old" = "$cur" ] || [ "$old" = "$prev" ] || { rm -rf "${ROOT:?}/releases/$old" && say "pruned $old"; }
  done
}

cmd_status() {
  local cur prev
  cur=$(release_of current)
  prev=$(release_of previous)
  echo "current:  ${cur:-none}${cur:+ (server $(server_hash "$ROOT/releases/$cur" | cut -c1-12))}"
  echo "previous: ${prev:-none}${prev:+ (server $(server_hash "$ROOT/releases/$prev" | cut -c1-12))}"
  echo "service:  $(prop "$SERVICE" ActiveState)/$(prop "$SERVICE" SubState), pid $(prop "$SERVICE" MainPID), $(prop "$SERVICE" NRestarts) restarts"
  adopted || echo "layout:   not adopted; run cutover.sh adopt"
}

cmd_adopt() {
  if adopted; then
    say "already adopted: $(release_of current) is live"
    return 0
  fi
  [ -f "$ROOT/dist-server/server.js" ] && [ -f "$ROOT/dist/index.html" ] || die "no $ROOT/dist-server/server.js and $ROOT/dist/index.html to adopt"
  grep -q '^ExecStart=' "$UNIT" || die "no ExecStart in $UNIT"
  local server id rel
  server=$(sha256sum "$ROOT/dist-server/server.js" | cut -d' ' -f1)
  id=adopted-${server:0:12}
  rel=$ROOT/releases/$id
  mkdir -p "$ROOT/releases"
  rm -rf "$rel"
  mkdir -p "$rel/dist-server"
  # The page, without macOS's AppleDouble files or hand-made backups; the server, as it is.
  (cd "$ROOT" && tar -c --exclude='._*' --exclude='*.bak' dist) | tar -x -C "$rel"
  cp "$ROOT/dist-server/server.js" "$rel/dist-server/server.js"
  printf '{"id":"%s","server":"%s","static":"%s","adopted":"%s"}\n' "$id" "$server" "$(static_hash "$rel")" "$(date -u +%FT%TZ)" > "$rel/manifest.json"
  fix_modes "$rel"
  point current "$id"
  cp -p "$UNIT" "$UNIT.pre-rollout"
  # STATIC goes on the command line: the environment file's would win over Environment=, and Node resolves the
  # server's own path through the link, so only an explicit $ROOT/current/dist follows `current` without a restart.
  sed -i "s#^ExecStart=.*#ExecStart=/usr/bin/env STATIC=$ROOT/current/dist $NODE $ROOT/current/dist-server/server.js#" "$UNIT"
  systemctl daemon-reload
  local since
  since=$(date +%s)
  say "restarting $SERVICE onto $id, the same server.js from its new place"
  systemctl restart "$SERVICE"
  if gate "$SERVICE" "$PORT" "$rel"; then
    say "adopted: $id is live. $ROOT/dist, $ROOT/dist-server and $UNIT.pre-rollout are no longer used"
    return 0
  fi
  say "$id failed from its new place; what it printed:"
  journal_since "$SERVICE" "$since"
  say "putting the unit back"
  mv -f "$UNIT.pre-rollout" "$UNIT"
  rm -f "$ROOT/current"
  systemctl daemon-reload
  systemctl restart "$SERVICE"
  gate "$SERVICE" "$PORT" "$ROOT" || say "THE OLD LAYOUT DID NOT COME BACK EITHER; see journalctl -u $SERVICE"
  exit 1
}

cmd_deploy() {
  local static_only=0
  [ "${1:-}" = --static-only ] && { static_only=1; shift; }
  local tgz=${1:-}
  [ -f "$tgz" ] || die "usage: cutover.sh deploy [--static-only] <release.tgz>"
  adopted || die "$ROOT is not in the release layout yet: run cutover.sh adopt first"
  local cur incoming id rel server
  cur=$(release_of current)
  incoming=$(mktemp -d "$ROOT/releases/.incoming.XXXXXX")
  # Its message is made before the release it reads from goes.
  refuse() {
    rm -rf "$incoming"
    die "$1"
  }
  tar -xzf "$tgz" -C "$incoming" --no-same-owner --exclude='._*' --warning=no-unknown-keyword || refuse "could not unpack $tgz"
  [ -f "$incoming/manifest.json" ] && [ -f "$incoming/dist/index.html" ] || { refuse "$tgz holds no manifest.json and dist/"; }
  [ "$static_only" = 1 ] || [ -f "$incoming/dist-server/server.js" ] || refuse "$tgz holds no dist-server/server.js"
  [ "$(static_hash "$incoming")" = "$(json "$incoming/manifest.json" static)" ] || { refuse "dist/ is not the page its manifest names"; }
  if [ "$static_only" = 1 ]; then
    rm -rf "$incoming/dist-server" "$incoming/standin.json"
    cp -a "$ROOT/releases/$cur/dist-server" "$incoming/dist-server"
    "$NODE" -e 'const fs = require("fs"); const m = JSON.parse(fs.readFileSync(process.argv[1], "utf8")); m.server = process.argv[2]; m.staticOnly = true; fs.writeFileSync(process.argv[1], JSON.stringify(m) + "\n")' \
      "$incoming/manifest.json" "$(server_hash "$incoming")"
    say "static only: the live server.js is carried over"
  fi
  server=$(server_hash "$incoming")
  local live_server
  live_server=$(server_hash "$ROOT/releases/$cur")
  if [ "$server" != "$live_server" ]; then
    # A new backend: only one standin.ts passed, rehearsed against the release live now.
    [ -f "$incoming/standin.json" ] || { refuse "server.js changes and there is no standin.json: run standin.ts on it (rollout.sh does)"; }
    [ "$(json "$incoming/standin.json" passed)" = true ] || { refuse "standin.ts failed it: $(json "$incoming/standin.json" failed.reason)"; }
    [ "$(json "$incoming/standin.json" server)" = "$server" ] || { refuse "standin.json is for another server.js"; }
    [ "$(json "$incoming/standin.json" previous.server)" = "$live_server" ] || { refuse "standin.ts rehearsed against server $(json "$incoming/standin.json" previous.server | cut -c1-12), but $(echo "$live_server" | cut -c1-12) is live: run it again"; }
  fi
  id=$(json "$incoming/manifest.json" id)
  [ "$static_only" = 1 ] && id=$id-on-${live_server:0:8}
  [ -n "$id" ] && [[ $id != */* ]] || { refuse "the manifest names no id"; }
  [ "$id" != "$cur" ] || { rm -rf "$incoming"; say "$id is already live"; return 0; }
  rel=$ROOT/releases/$id
  rm -rf "$rel"
  mv "$incoming" "$rel"
  # A page loaded before the switch still asks for the hashed assets the live index.html names, and only those.
  local asset
  for asset in $({ grep -o '/assets/[^"]*' "$ROOT/releases/$cur/dist/index.html" || true; } | sort -u); do
    if [ -f "$ROOT/releases/$cur/dist$asset" ] && [ ! -e "$rel/dist$asset" ]; then cp "$ROOT/releases/$cur/dist$asset" "$rel/dist$asset"; fi
  done
  fix_modes "$rel"
  touch "$rel"

  if [ "$server" = "$live_server" ]; then
    local pid
    pid=$(prop "$SERVICE" MainPID)
    say "page only: $cur -> $id, no restart"
    ROLLBACK_TO=
    point current "$id"
    if SETTLE=1 gate "$SERVICE" "$PORT" "$rel" && [ "$(prop "$SERVICE" MainPID)" = "$pid" ]; then
      point previous "$cur"
      prune
      say "live: $id"
      return 0
    fi
    point current "$cur"
    die "the server did not serve $id's page; $cur's is back"
  fi

  say "server.js changes: $(echo "$live_server" | cut -c1-12) -> $(echo "$server" | cut -c1-12)"
  dark_start "$id" || die "$id did not start beside the live server; $cur stays live, untouched"
  restart_onto "$id" "$cur" || die "$id failed after the cutover and was rolled back; $cur is live"
  point previous "$cur"
  prune
  say "live: $id"
}

cmd_rollback() {
  adopted || die "$ROOT is not in the release layout"
  local cur prev
  cur=$(release_of current)
  prev=$(release_of previous)
  [ -n "$prev" ] && [ -d "$ROOT/releases/$prev" ] || die "no previous release"
  if [ "$(server_hash "$ROOT/releases/$prev")" = "$(server_hash "$ROOT/releases/$cur")" ]; then
    point current "$prev"
    SETTLE=1 gate "$SERVICE" "$PORT" "$ROOT/releases/$prev" || { point current "$cur"; die "the server did not serve $prev's page; $cur's is back"; }
    point previous "$cur"
    say "rolled back: $prev is live"
    return 0
  fi
  restart_onto "$prev" "$cur" || die "$prev failed; $cur is live again"
  point previous "$cur"
  say "rolled back: $prev is live"
}

# Reading needs no lock, so `status` answers while a rollout runs.
[ "$1" = status ] && { cmd_status; exit 0; }
exec 9> "/run/$SERVICE-rollout.lock"
flock -n 9 || die "another rollout holds /run/$SERVICE-rollout.lock"
case $1 in
  adopt) cmd_adopt ;;
  deploy) shift && cmd_deploy "$@" ;;
  rollback) cmd_rollback ;;
  *) die "unknown command $1" ;;
esac
