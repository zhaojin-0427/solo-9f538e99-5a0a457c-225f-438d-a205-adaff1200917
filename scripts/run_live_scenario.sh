#!/usr/bin/env bash
# Start one Clark server on a fresh SQLite file, run one live verification
# scenario against it, then stop the server. Used for the before/after
# concurrency evidence (Docker is not required; the same uvicorn CMD as the
# image is used).
#
# usage: run_live_scenario.sh <scenario> <port> <db_path> <app_dir> [python]
set -u

SCENARIO="${1:?scenario name}"
PORT="${2:?port}"
DB_PATH="${3:?db path}"
APP_DIR="${4:?app dir}"
PYTHON="${5:-/workspace/.venv/bin/python}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

mkdir -p "$(dirname "$DB_PATH")"
rm -f "$DB_PATH" "$DB_PATH-wal" "$DB_PATH-shm"
LOG="$DB_PATH.server.log"

SYNC_DB_PATH="$DB_PATH" \
  "$PYTHON" -m uvicorn app.main:app --host 127.0.0.1 --port "$PORT" \
  --app-dir "$APP_DIR" >"$LOG" 2>&1 &
SERVER_PID=$!

cleanup() {
  kill "$SERVER_PID" 2>/dev/null || true
  wait "$SERVER_PID" 2>/dev/null || true
}
trap cleanup EXIT

# Wait for /health (curl retries instead of foreground sleep).
if ! curl -sS --retry 40 --retry-connrefused --retry-delay 1 \
     --max-time 60 "http://127.0.0.1:$PORT/health" -o /dev/null; then
  echo "server did not become healthy; log tail:"
  tail -30 "$LOG"
  exit 3
fi

CLARK_DB_PATH="$DB_PATH" \
CLARK_APP_ROOT="$APP_DIR" \
"$PYTHON" "$SCRIPT_DIR/verify_scenarios.py" "http://127.0.0.1:$PORT" "$SCENARIO"
RC=$?

echo "---- server log tail ($LOG) ----"
tail -5 "$LOG" || true
exit "$RC"
