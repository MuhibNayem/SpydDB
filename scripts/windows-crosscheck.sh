#!/usr/bin/env bash
#
# P8-11: build and run the workspace's tests for Windows from a Linux host.
#
# The CI matrix already names `windows-latest`, and that is the run that
# really qualifies the platform. This script is how the same claim is checked
# on a machine that has no Windows runner: it cross-compiles every crate and
# every test binary with `x86_64-w64-mingw32-gcc`, then executes the resulting
# PE binaries under Wine.
#
# Usage:
#   scripts/windows-crosscheck.sh          # build and run everything
#   scripts/windows-crosscheck.sh --build  # build only, do not run
#
# Requirements, all of which the script reports by name when missing:
#   rustup target add x86_64-pc-windows-gnu
#   a mingw-w64 GCC (x86_64-w64-mingw32-gcc) and its headers
#   wine, with the wine data files reachable at /usr/share/wine
#
# The environment variables below are the whole configuration. They are
# exported rather than passed on each `cargo` invocation so that build scripts
# such as `ring`'s and `zstd-sys`'s find the C compiler through the same
# `CC_<target>` convention that `cc-rs` reads.

set -euo pipefail

TARGET=x86_64-pc-windows-gnu
REPO_ROOT=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
cd "$REPO_ROOT"

RUN_TESTS=1
if [ "${1:-}" = "--build" ]; then
    RUN_TESTS=0
fi

fail() {
    printf 'windows-crosscheck: %s\n' "$1" >&2
    exit 1
}

# ---------------------------------------------------------------- toolchain

MINGW="${MINGW_PREFIX:-/home/amnayem/.mingw/root}"
CC="$MINGW/bin/x86_64-w64-mingw32-gcc-posix"
[ -x "$CC" ] || fail "no mingw gcc at $CC; set MINGW_PREFIX to the extracted tree"

if ! rustup target list --installed | grep -qx "$TARGET"; then
    fail "the $TARGET target is not installed; run: rustup target add $TARGET"
fi

export PATH="$MINGW/bin:$PATH"
export CC_x86_64_pc_windows_gnu="x86_64-w64-mingw32-gcc-posix"
export CARGO_TARGET_X86_64_PC_WINDOWS_GNU_LINKER="x86_64-w64-mingw32-gcc-posix"
# Debug information is what makes the Windows tree enormous: a full test build
# with it is tens of gigabytes, and none of it is read by a test run.
export CARGO_PROFILE_DEV_DEBUG=0
export CARGO_PROFILE_TEST_DEBUG=0

printf '== checking %s\n' "$TARGET"
cargo check --workspace --target "$TARGET"

printf '== building every test binary for %s\n' "$TARGET"
# Cargo emits no artifact message for a build that is already fresh, so asking
# it which binaries it produced is unreliable exactly when the tree is warm.
# Removing the executables first makes the directory the authority: every one
# that exists afterwards was linked by this run. Without this, a binary left by
# an earlier build of a source file that has since changed is also present, and
# running it would report a result for code that is no longer in the tree.
rm -f "target/$TARGET/debug/deps/"*.exe
cargo test --workspace --no-run --target "$TARGET"

if [ "$RUN_TESTS" -eq 0 ]; then
    printf '\nBuilt. Re-run without --build to execute the binaries.\n'
    exit 0
fi

# --------------------------------------------------------------------- wine

WINE="${WINE:-/home/amnayem/.wine-pkgs/root/lib/x86_64-linux-gnu/wine/wine}"
WINEDIR="$(dirname "$(dirname "$WINE")")"
[ -x "$WINE" ] || fail "no wine at $WINE; set WINE to the wine binary"

if [ "$(id -u)" -eq 0 ]; then
    fail "run as an unprivileged user; the bind mount below is unshared"
fi

# Wine resolves its data files from /usr/share/wine, which a distribution
# install provides and an extracted tarball does not. The namespace mounts the
# extracted tree at the path wine expects, for the length of the run only.
printf '== running the test binaries under wine\n'
unshare -rm bash -c '
set -uo pipefail
mkdir -p /usr/share 2>/dev/null || true
mount -t tmpfs tmpfs /usr/share 2>/dev/null || true
mkdir -p /usr/share/wine
mount --bind "$1/share/wine" /usr/share/wine

export WINEPREFIX="$HOME/.wpfx-crosscheck"
export WINEDEBUG=-all
# user32.dll imports zlib1.dll, which the Wine packages ship separately
# (`libz-mingw-w64`). A prefix without it fails to create, and once one exists
# the failure moves: anything that loads the shell DLLs — the CLI, and every
# test that spawns it — reports a module-not-found that looks like a test
# failure. Copying it in is what makes the run describe the code rather than
# the environment.
if [ -f "$1/lib/x86_64-linux-gnu/wine/x86_64-windows/zlib1.dll" ]; then
    mkdir -p "$WINEPREFIX/drive_c/windows/system32"
    cp -n "$1/lib/x86_64-linux-gnu/wine/x86_64-windows/zlib1.dll" \
        "$WINEPREFIX/drive_c/windows/system32/" 2>/dev/null || true
fi

cd "$2"
passed_total=0
failed_total=0
failed_names=""
for binary in "target/$4/debug/deps/"*.exe; do
    [ -x "$binary" ] || continue
    listed=$("$3" "$binary" --list 2>/dev/null | grep -c ": test" || true)
    [ "${listed:-0}" -eq 0 ] && continue
    output=$("$3" "$binary" --test-threads=1 2>/dev/null | tail -3 || true)
    passed=$(printf "%s" "$output" | grep -oE "[0-9]+ passed" | head -1 | cut -d" " -f1)
    failed=$(printf "%s" "$output" | grep -oE "[0-9]+ failed" | head -1 | cut -d" " -f1)
    passed=${passed:-0}
    failed=${failed:-0}
    passed_total=$((passed_total + passed))
    failed_total=$((failed_total + failed))
    [ "$failed" -gt 0 ] && failed_names="$failed_names $(basename "$binary")($failed)"
    printf "%-50s %4s passed %4s failed\n" "$(basename "$binary")" "$passed" "$failed"
done

printf "==========================================================\n"
printf "WINDOWS: %s passed, %s failed\n" "$passed_total" "$failed_total"
if [ -n "$failed_names" ]; then
    printf "FAILING:%s\n" "$failed_names"
    exit 1
fi
' -- "$WINEDIR" "$REPO_ROOT" "$WINE" "$TARGET"
