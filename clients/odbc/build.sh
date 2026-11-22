#!/bin/sh
# Build the SonicDB ODBC driver and its test.
#
# The driver needs unixODBC's headers. They are usually installed with
# `unixodbc-dev`; where that is not available the same package can be unpacked
# without root, and ODBC_INCLUDE names where its headers landed:
#
#   apt-get download unixodbc-dev && dpkg-deb -x unixodbc-dev_*.deb /tmp/odbc
#   ODBC_INCLUDE=/tmp/odbc/usr/include ./build.sh
#
# The result is `libsonicodbc.so`, which a driver manager loads through a DSN:
#
#   [SonicDB]
#   Driver=/path/to/libsonicodbc.so
#   Servername=127.0.0.1:5433
#
# and the test, which runs against a listening server:
#
#   SONICDB_ODBC="SERVER=127.0.0.1:5433;UID=bench;PWD=token" ./odbc_test
set -eu

here=$(cd "$(dirname "$0")" && pwd)
out=${OUT:-$here/../target/odbc}
mkdir -p "$out"

include=${ODBC_INCLUDE:-}
if [ -z "$include" ]; then
    # The two places a package manager puts them.
    for candidate in /usr/include /usr/local/include; do
        if [ -f "$candidate/sql.h" ]; then
            include=$candidate
            break
        fi
    done
fi
if [ -z "$include" ] || [ ! -f "$include/sql.h" ]; then
    echo "error: sql.h was not found. Install unixodbc-dev, or unpack it and set" >&2
    echo "       ODBC_INCLUDE to the directory holding sql.h (see the comment above)." >&2
    exit 1
fi

# `unixodbc.h` lives in a target-specific subdirectory on a multiarch host.
extra=""
if [ -d "$include/x86_64-linux-gnu" ]; then
    extra="$include/x86_64-linux-gnu"
elif [ -d "$include/aarch64-linux-gnu" ]; then
    extra="$include/aarch64-linux-gnu"
fi

# -Werror because a driver is loaded into somebody else's process: a warning
# here is a defect there.
gcc -shared -fPIC -O2 -Wall -Wextra -Werror \
    ${extra:+-I$extra} -I"$include" \
    -o "$out/libsonicodbc.so" "$here/src/sonic_odbc.c" -lpthread

gcc -O2 -Wall -Wextra -Werror ${extra:+-I$extra} -I"$include" \
    -o "$out/odbc_test" "$here/tests/odbc_test.c" \
    -L"$out" -lsonicodbc -Wl,-rpath,"$out"

echo "built $out/libsonicodbc.so and $out/odbc_test"
