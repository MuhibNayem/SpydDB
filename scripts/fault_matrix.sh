#!/usr/bin/env bash
# Run the deterministic crash, corruption, cancellation, and bounded-soak
# scenarios that make up the P8-09 fault matrix.
#
# This script uses debug builds only. Each case is a normal test, so a failure
# stops the matrix with the test log printed and a non-zero exit status.

set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
export TMPDIR="$ROOT/target/tmp"
mkdir -p "$TMPDIR"
LOGS="$(mktemp -d)"
trap 'rm -rf "$LOGS"' EXIT
failures=0
index=0

# package|test-target|test-name|ignored
cases=(
    "sonic-query|transactions|a_process_killed_before_commit_leaves_no_uncommitted_row|"
    "sonic-query|transactions|a_transaction_commit_is_all_or_nothing_after_a_process_kill|"
    "sonic-query|transactions|a_transactional_ddl_killed_before_commit_leaves_no_catalog_or_rows|"
    "sonic-query|transactions|a_transactional_ddl_killed_after_commit_keeps_catalog_and_rows|"
    "sonic-query|enterprise|a_killed_query_process_keeps_every_acknowledged_row|"
    "sonic-query|enterprise|a_killed_flash_sale_process_keeps_the_stock_invariant|"
    "sonic-query|enterprise|a_deadline_cancels_a_query_without_corrupting_the_store|"
    "sonic-query|database|a_crash_before_a_materialized_view_reclaim_is_finished_on_open|"
    "sonic-query|database|a_crash_between_a_catalog_drop_and_the_reclaim_is_finished_on_open|"
    "sonic-storage|batch|a_torn_batch_is_dropped_whole|"
    "sonic-storage|security|a_log_that_was_cut_short_never_crashes_the_engine|"
    "sonic-query|enterprise|a_heavy_soak_keeps_every_row_visible|ignored"
)

printf '%-46s %-8s %s\n' "case" "result" "elapsed"

now_ms() {
    python3 -c 'import time; print(time.monotonic_ns() // 1_000_000)'
}

declare -A built=()
for entry in "${cases[@]}"; do
    IFS='|' read -r package target _ <<<"$entry"
    key="$package/$target"
    if [[ -z "${built[$key]:-}" ]]; then
        cargo test -p "$package" --test "$target" --no-run >/dev/null 2>&1 || exit 1
        built[$key]=1
    fi
done

for entry in "${cases[@]}"; do
    IFS='|' read -r package target name ignored <<<"$entry"
    index=$((index + 1))
    log="$LOGS/$index.log"
    started=$(now_ms)
    args=(test -p "$package" --test "$target" "$name" -- --exact --nocapture)
    if [[ "$ignored" == "ignored" ]]; then
        args=(test -p "$package" --test "$target" "$name" -- --exact --ignored --nocapture)
    fi
    if cargo "${args[@]}" >"$log" 2>&1; then
        result="passed"
    else
        result="FAILED"
        failures=$((failures + 1))
        printf '\n%s failed; log follows:\n' "$name"
        cat "$log"
    fi
    printf '%-46s %-8s %s ms\n' "$name" "$result" "$(( $(now_ms) - started ))"
done

index=$((index + 1))
log="$LOGS/$index.log"
started=$(now_ms)
if cargo test -p sonic-query --features failpoints --test failpoints -- --nocapture >"$log" 2>&1; then
    result="passed"
else
    result="FAILED"
    failures=$((failures + 1))
    printf '\n%s failed; log follows:\n' "a_failpoint_crashes_at_each_commit_boundary_and_recovers"
    cat "$log"
fi
printf '%-46s %-8s %s ms\n' "commit-boundary failpoints" "$result" "$(( $(now_ms) - started ))"

if (( failures > 0 )); then
    echo "$failures fault-matrix case(s) failed" >&2
    exit 1
fi
echo "fault matrix passed"
