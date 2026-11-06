#!/usr/bin/env bash
# A throwaway Postgres cluster for Kyber's tests: under /tmp, on a port of its own, with logical
# decoding on, never a shared server.
#
#   scripts/cluster.sh start /opt/homebrew/opt/postgresql@18/bin 56410   # prints the URL
#   scripts/cluster.sh stop 56410                                        # stops it and deletes it
#
# With KYBER_PRELOAD=1 the cluster preloads kyber (shared_preload_libraries), which live queries
# need: install the extension for that Postgres first.
#
# The superuser `postgres` connects without a password. Two more roles test the driver's
# authentication over TCP: `kyber_scram` (SCRAM-SHA-256) and `kyber_md5` (MD5), each with the
# password `secret`.
set -euo pipefail
case "${1:-}" in
  start)
    BIN="${2:?the bin directory of a Postgres install}"
    PORT="${3:?a free port}"
    DIR="/tmp/kyber-cluster-$PORT"
    if [ ! -d "$DIR" ]; then
      LANG=en_US.UTF-8 "$BIN/initdb" -D "$DIR" -U postgres --auth=trust -E UTF8 --locale=C > "$DIR.initdb.log" 2>&1
      echo "$BIN" > "$DIR/kyber-bin"
      cat >> "$DIR/postgresql.conf" <<EOF
wal_level = logical
max_replication_slots = 40
max_wal_senders = 40
max_connections = 200
password_encryption = 'scram-sha-256'
# A rerun's limit is wall-clock time, and on a loaded machine a process waits for a core: the tests of the limit set it themselves.
kyber.rerun_timeout = 0
EOF
      # Live queries need kyber preloaded; it must be installed first.
      if [ -n "${KYBER_PRELOAD:-}" ]; then echo "shared_preload_libraries = 'kyber'" >> "$DIR/postgresql.conf"; fi
      # The specific roles first: pg_hba.conf takes the first line that matches.
      { echo "host all kyber_scram 127.0.0.1/32 scram-sha-256"
        echo "host all kyber_md5 127.0.0.1/32 md5"
        cat "$DIR/pg_hba.conf"; } > "$DIR/pg_hba.conf.new" && mv "$DIR/pg_hba.conf.new" "$DIR/pg_hba.conf"
    fi
    LANG=en_US.UTF-8 "$BIN/pg_ctl" -D "$DIR" -o "-p $PORT -k /tmp" -l "$DIR.log" -w start > /dev/null
    "$BIN/psql" -q -h 127.0.0.1 -p "$PORT" -U postgres -d postgres -v ON_ERROR_STOP=1 > /dev/null <<'EOF'
DO $$ BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'kyber_scram') THEN
    SET password_encryption = 'scram-sha-256'; CREATE ROLE kyber_scram LOGIN PASSWORD 'secret';
  END IF;
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'kyber_md5') THEN
    SET password_encryption = 'md5'; CREATE ROLE kyber_md5 LOGIN PASSWORD 'secret';
  END IF;
END $$;
EOF
    echo "postgres://postgres@127.0.0.1:$PORT/postgres"
    ;;
  stop)
    PORT="${2:?the port the cluster runs on}"
    DIR="/tmp/kyber-cluster-$PORT"
    [ -d "$DIR" ] || { echo "no cluster at $DIR"; exit 0; }
    "$(cat "$DIR/kyber-bin")/pg_ctl" -D "$DIR" -m fast stop > /dev/null || true
    rm -rf "$DIR" "$DIR.log" "$DIR.initdb.log"
    ;;
  *)
    echo "usage: $0 start <postgres bin dir> <port> | stop <port>" >&2
    exit 2
    ;;
esac
