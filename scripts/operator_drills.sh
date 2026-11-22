#!/usr/bin/env bash
# Reproducible operator drills for a single-node debug server.
#
# The drill writes one row through the HTTP API, drains the process with
# SIGTERM, restarts it on the same data directory, and reads the row back.
# It never uses a release build and always cleans up its temporary directory.

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="$ROOT/target/debug/sonic-server"
DATA="$(mktemp -d)"
CONFIG="$DATA/server.json"
LOG="$DATA/server.log"
TOKEN="operator-drill-token"
HTTP_PID=""

cleanup() {
    if [[ -n "$HTTP_PID" ]] && kill -0 "$HTTP_PID" 2>/dev/null; then
        kill -TERM "$HTTP_PID" 2>/dev/null || true
        wait "$HTTP_PID" 2>/dev/null || true
    fi
    rm -rf "$DATA"
}
trap cleanup EXIT

read -r PORT METRICS HTTP <<<"$(python3 - <<'PY'
import socket
sockets = []
for _ in range(3):
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    sockets.append(sock)
print(*(sock.getsockname()[1] for sock in sockets))
for sock in sockets:
    sock.close()
PY
)"

cat >"$CONFIG" <<EOF
{
  "data_dir": "$DATA/data",
  "bind_address": "127.0.0.1",
  "port": $PORT,
  "metrics_bind": "127.0.0.1:$METRICS",
  "http_bind": "127.0.0.1:$HTTP",
  "wal_archive_dir": "$DATA/wal-archive",
  "wal_archive_interval_secs": 1,
  "tokens": [
    {
      "token": "$TOKEN",
      "user": "operator",
      "roles": ["admin"]
    }
  ],
  "bootstrap_role": "admin"
}
EOF

if [[ ! -x "$BIN" ]]; then
    cargo build -p sonic-server --bin sonic-server
fi

start_server() {
    "$BIN" --config "$CONFIG" >>"$LOG" 2>&1 &
    HTTP_PID=$!
    local started
    started=$(date +%s%3N)
    for _ in $(seq 1 300); do
        if curl -fsS -H 'Connection: close' "http://127.0.0.1:$METRICS/healthz" >/dev/null 2>&1; then
            echo "healthz ready after $(( $(date +%s%3N) - started )) ms"
            return 0
        fi
        if ! kill -0 "$HTTP_PID" 2>/dev/null; then
            echo "server exited before readiness" >&2
            tail -50 "$LOG" >&2
            return 1
        fi
        sleep 0.1
    done
    echo "server did not become ready" >&2
    tail -50 "$LOG" >&2
    return 1
}

query() {
    curl -fsS -X POST "http://127.0.0.1:$HTTP/v1/query" \
        -H "Authorization: Bearer $TOKEN" \
        -H "Content-Type: application/json" \
        -H "Connection: close" \
        -d "$1"
}

echo "starting drill server"
start_server
echo "readiness status: $(curl -fsS -H 'Connection: close' -o /dev/null -w '%{http_code}' "http://127.0.0.1:$METRICS/readyz")"
echo "liveness status: $(curl -fsS -H 'Connection: close' -o /dev/null -w '%{http_code}' "http://127.0.0.1:$METRICS/healthz")"
query '{"sql":"create collection drill_rows { id: u64 primary, value: text }"}' >/dev/null
query '{"sql":"drill_rows | insert { id: 1, value: \"survives\" }"}' >/dev/null
echo "write acknowledged"

echo "sending SIGTERM"
started=$(date +%s%3N)
kill -TERM "$HTTP_PID"
wait "$HTTP_PID"
HTTP_PID=""
echo "drain and exit took $(( $(date +%s%3N) - started )) ms"

echo "restarting on the same data"
start_server
result=$(query '{"sql":"drill_rows | get id=1 | pick value"}')
echo "restart result: $result"
if [[ "$result" != *'"survives"'* ]]; then
    echo "restart did not preserve the acknowledged row" >&2
    exit 1
fi

echo "operator drill passed"
