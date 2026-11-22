#!/usr/bin/env bash
# Phase 1 enterprise acceptance gate.
#
# This is the reproducible evidence command for the storage foundation. It
# fails on any formatting, lint, test, restore, or latency regression.
set -euo pipefail

cd "$(dirname "$0")/.."

echo "== formatting =="
cargo fmt --all -- --check

echo "== clippy =="
cargo clippy --workspace --all-targets -- -D warnings

echo "== workspace tests =="
cargo test --workspace --all-targets

echo "== isolated-host restore =="
cargo test -p sonic-query --test transactions \
  a_backup_restores_on_an_isolated_host_copy_with_its_rows -- --nocapture

echo "== replication spine =="
cargo test -p sonic-query --test replication -- --nocapture

echo "== point-read acceptance (1M records, 200k reads) =="
cargo bench -p sonic-bench --bench acceptance -- \
  --records 1000000 --reads 200000

echo "phase 1 acceptance: PASS"
