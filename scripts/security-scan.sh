#!/bin/sh
# Developer-first penetration preflight. This is not an independent audit.
set -eu
root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$root"

cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
cargo test -p sonic-server --test security --locked
cargo audit

if command -v cargo-deny >/dev/null 2>&1; then
  cargo deny check
else
  printf 'cargo-deny is not installed; policy file is deny.toml\n'
fi

if command -v cargo-fuzz >/dev/null 2>&1; then
  printf 'cargo-fuzz is installed; run: cd fuzz && cargo fuzz run parser\n'
else
  printf 'cargo-fuzz is not installed; fuzz targets live in fuzz/\n'
fi

printf 'security preflight complete\n'
