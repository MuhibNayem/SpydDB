#!/usr/bin/env bash
# The P8-09 long-running soak harness.
#
#   scripts/p8_09_soak.sh --duration 72h --workers 8 --checkpoint-every 30m
#   scripts/p8_09_soak.sh --duration 30s --workers 2 --readers 1 \
#       --checkpoint-every 5s --max-checkpoints 2            # smoke test
#
# The wrapper builds the debug server when it is missing, points the harness at
# the workspace TMPDIR (`target/tmp`), forwards SIGINT/SIGTERM to the driver,
# and refuses to leave a server or relay process behind. Everything after the
# wrapper's own options goes to scripts/p8_09_soak.py; run
# `scripts/p8_09_soak.sh --help` for the full flag list.
#
# The soak is unbounded in principle: pass `--keep-workdir always` when you want
# the metrics and state of a multi-day run to survive a clean finish.

set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
export TMPDIR="$ROOT/target/tmp"
mkdir -p "$TMPDIR"

BIN="$ROOT/target/debug/sonic-server"
PYTHON="${PYTHON:-python3}"
DRIVER="$ROOT/scripts/p8_09_soak.py"

for tool in cargo "$PYTHON"; do
    command -v "$tool" >/dev/null 2>&1 || {
        echo "p8-09 soak: $tool is required" >&2
        exit 2
    }
done

if [[ ! -x "$BIN" ]]; then
    echo "p8-09 soak: building $BIN"
    cargo build -p sonic-server --bin sonic-server || {
        echo "p8-09 soak: the server binary could not be built" >&2
        exit 2
    }
fi

child=""
stopping=0

kill_tree() {
    # Walk the descendants of $1 and signal them from the leaves up.
    local parent="$1" signal_name="$2" depth="${3:-0}"
    [[ "$depth" -gt 12 ]] && return
    local kids
    kids=$(pgrep -P "$parent" 2>/dev/null || true)
    for kid in $kids; do
        kill_tree "$kid" "$signal_name" $((depth + 1))
    done
    kill -"$signal_name" "$parent" 2>/dev/null || true
}

cleanup() {
    [[ -n "$child" ]] || return 0
    if kill -0 "$child" 2>/dev/null; then
        kill -TERM "$child" 2>/dev/null || true
        for _ in $(seq 1 200); do
            kill -0 "$child" 2>/dev/null || break
            sleep 0.1
        done
    fi
    if kill -0 "$child" 2>/dev/null; then
        echo "p8-09 soak: the driver ignored SIGTERM; killing it" >&2
        kill_tree "$child" KILL
        wait "$child" 2>/dev/null || true
    fi
    child=""
}

on_signal() {
    local signal_name="$1"
    stopping=1
    echo "p8-09 soak: received SIG$signal_name; asking the driver to checkpoint" >&2
    # Signal the driver only. The driver owns the server and stops it in its
    # own order; killing the whole tree here would pull the server out from
    # under a final verification.
    if [[ -n "$child" ]] && kill -0 "$child" 2>/dev/null; then
        kill -TERM "$child" 2>/dev/null || true
    fi
}

trap cleanup EXIT
trap 'on_signal INT' INT
trap 'on_signal TERM' TERM

"$PYTHON" "$DRIVER" --binary "$BIN" "$@" &
child=$!

status=0
while :; do
    if wait "$child"; then
        status=0
    else
        status=$?
    fi
    # A trap interrupts `wait` with status 128+signal; only re-wait while the
    # driver is still alive, otherwise accept the final status.
    if ! kill -0 "$child" 2>/dev/null; then
        break
    fi
    [[ "$stopping" -eq 1 ]] && continue
    break
done

leftovers=$(pgrep -P "$child" 2>/dev/null || true)
cleanup
if [[ -n "$leftovers" ]]; then
    echo "p8-09 soak: child processes remain after the driver exited: $leftovers" >&2
    status=1
fi

exit "$status"
