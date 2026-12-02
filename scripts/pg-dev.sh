#!/bin/bash
# Start a throwaway local PostgreSQL 16 for Conveyor development and tests.
#
# Idempotent: safe to run any number of times, including after the machine
# (or sandbox) was restarted and the old server process is gone. It
#   1. initialises a data directory under /tmp if there isn't a valid one,
#   2. starts the server unless it is already accepting connections,
#   3. creates the conveyor_test database if it doesn't exist,
#   4. prints the connection URL as the only line on stdout.
#
# Everything else goes to stderr, so this works:
#   export CONVEYOR_DATABASE_URL="$(/workspace/conveyor/scripts/pg-dev.sh)"
#
# DEV/TEST ONLY: it uses trust auth on 127.0.0.1 and fsync=off.
set -euo pipefail

PGBIN=/usr/lib/postgresql/16/bin          # absolute: PATH is not relied on
BASE=/tmp/conveyor-pg
PGDATA_DIR="$BASE/data"
SOCK_DIR="$BASE/sock"                      # /var/run/postgresql is not writable
LOG_FILE="$BASE/server.log"
LOCK_FILE="$BASE/.pg-dev.lock"
PORT="${CONVEYOR_PG_PORT:-55432}"          # not 5432, to avoid clashing with a system server
PGUSER_NAME=postgres
DB_NAME=conveyor_test

log() { printf 'pg-dev: %s\n' "$*" >&2; }

/bin/mkdir -p "$BASE" "$SOCK_DIR"
/bin/chmod 700 "$BASE"

# Serialise concurrent runs (e.g. two terminals, or parallel test setup).
exec 9>"$LOCK_FILE"
/usr/bin/flock -w 60 9 || { log "timed out waiting for $LOCK_FILE"; exit 1; }

# Ignore inherited libpq settings so they can't redirect our commands.
unset PGHOST PGHOSTADDR PGPORT PGDATABASE PGUSER PGPASSWORD PGSERVICE PGOPTIONS

is_ready() {
  "$PGBIN/pg_isready" -q -h "$SOCK_DIR" -p "$PORT" -U "$PGUSER_NAME" -d postgres
}

# ---- 1. initialise -----------------------------------------------------------
if [[ ! -f "$PGDATA_DIR/PG_VERSION" ]]; then
  if [[ -e "$PGDATA_DIR" ]]; then
    # An interrupted initdb leaves a non-empty dir that initdb refuses to reuse.
    log "removing incomplete data directory $PGDATA_DIR"
    /bin/rm -rf -- "$PGDATA_DIR"
  fi
  log "initialising $PGDATA_DIR"
  # C collation gives byte-order text sorting, the same as SQLite's BINARY.
  "$PGBIN/initdb" -D "$PGDATA_DIR" -U "$PGUSER_NAME" --auth=trust \
    -E UTF8 --locale=C >"$BASE/initdb.log" 2>&1 9>&- \
    || { log "initdb failed, see $BASE/initdb.log"; /bin/cat "$BASE/initdb.log" >&2; exit 1; }
fi

# ---- 2. start ----------------------------------------------------------------
if is_ready; then
  log "server already running on port $PORT"
else
  # After a sandbox restart the old postmaster is gone but postmaster.pid
  # remains. If its PID now belongs to an unrelated process, postgres refuses
  # to start, so remove the pid file and socket lock when no postgres owns it.
  PID_FILE="$PGDATA_DIR/postmaster.pid"
  if [[ -f "$PID_FILE" ]]; then
    OLD_PID="$(/usr/bin/head -n1 "$PID_FILE" || true)"
    if [[ -n "$OLD_PID" && -r "/proc/$OLD_PID/cmdline" ]] \
       && /usr/bin/tr '\0' ' ' <"/proc/$OLD_PID/cmdline" | /bin/grep -q "postgres"; then
      log "postgres (pid $OLD_PID) exists but is not ready; waiting for it"
    else
      log "removing stale $PID_FILE (pid ${OLD_PID:-?} is not a postgres process)"
      /bin/rm -f -- "$PID_FILE" "$SOCK_DIR/.s.PGSQL.$PORT.lock"
    fi
  fi

  if ! is_ready; then
    log "starting server on 127.0.0.1:$PORT (log: $LOG_FILE)"
    # Settings are passed on every start, so they apply to an existing data dir too.
    # 9>&- : the postmaster must not inherit the lock fd, or it holds the lock forever.
    "$PGBIN/pg_ctl" -D "$PGDATA_DIR" -l "$LOG_FILE" -w -t 60 start -o "\
-c listen_addresses=127.0.0.1 -c port=$PORT -c unix_socket_directories=$SOCK_DIR \
-c max_connections=200 -c timezone=UTC \
-c fsync=off -c synchronous_commit=off -c full_page_writes=off" >&2 9>&- \
      || { log "pg_ctl start failed; last log lines:"; /usr/bin/tail -n 30 "$LOG_FILE" >&2; exit 1; }
  fi

  for _ in $(/usr/bin/seq 1 60); do is_ready && break; /bin/sleep 0.5; done
  is_ready || { log "server did not become ready"; /usr/bin/tail -n 30 "$LOG_FILE" >&2; exit 1; }
fi

# ---- 3. database -------------------------------------------------------------
PSQL=("$PGBIN/psql" -X -q -v ON_ERROR_STOP=1 -h "$SOCK_DIR" -p "$PORT" -U "$PGUSER_NAME")
EXISTS="$("${PSQL[@]}" -d postgres -tAc "SELECT 1 FROM pg_database WHERE datname = '$DB_NAME'")"
if [[ "$EXISTS" != "1" ]]; then
  log "creating database $DB_NAME"
  "$PGBIN/createdb" -h "$SOCK_DIR" -p "$PORT" -U "$PGUSER_NAME" "$DB_NAME"
else
  log "database $DB_NAME exists"
fi

# ---- 4. URL ------------------------------------------------------------------
echo "postgres://$PGUSER_NAME@127.0.0.1:$PORT/$DB_NAME"
