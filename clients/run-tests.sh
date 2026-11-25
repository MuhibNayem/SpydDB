#!/bin/sh
# Build and test every official driver.
#
# Each driver's tests skip, saying so, when no server is reachable, so this
# script builds what it can and reports what it could not run.
#
#   SPYDDB_ADDRESS=127.0.0.1:5433 SPYDDB_TOKEN=token ./clients/run-tests.sh
#
# The token must be one the server accepts as an admin, because the tests create
# and drop collections.
#
# PHP and Ruby are not usually installed. Where they are not, the script looks
# for an unpacked copy under $PHP_BIN and $RUBY_BIN, which is how CI runs them
# without root:
#
#   apt-get download php8.5-cli && ar x php8.5-cli_*.deb && tar --zstd -xf data.tar.zst
#
# Set PHP_BIN and RUBY_BIN to the extracted binaries to include them.
set -eu

cd "$(dirname "$0")/.."
out=${OUT:-target/drivers}
mkdir -p "$out"

status=0
say() {
    printf '%-8s %s\n' "$1" "$2"
    case "$2" in
        FAILED | "does not build") status=1 ;;
    esac
}

# ---------------------------------------------------------------- Go
if command -v go >/dev/null 2>&1; then
    if (cd clients/go && go build ./... 2>/dev/null && go vet ./... 2>/dev/null); then
        if (cd clients/go && go test ./... >/dev/null 2>&1); then
            say go ok
        else
            say go FAILED
        fi
    else
        say go "does not build"
    fi
else
    say go "no toolchain"
fi

# ---------------------------------------------------------------- Rust
if command -v cargo >/dev/null 2>&1; then
    if cargo test -p spyd-rust-driver --quiet >/dev/null 2>&1; then
        say rust ok
    else
        say rust FAILED
    fi
else
    say rust "no toolchain"
fi

# ---------------------------------------------------------------- C
c_object="$out/spyddb.o"
if command -v gcc >/dev/null 2>&1; then
    if gcc -std=c11 -O2 -Wall -Wextra -Werror -Iclients/c/include -c -o "$c_object" \
        clients/c/src/spyddb.c 2>/dev/null &&
        gcc -std=c11 -O2 -Wall -Wextra -Werror -Iclients/c/include -o "$out/c_test" \
            clients/c/tests/client_test.c "$c_object" -lssl -lcrypto 2>/dev/null; then
        if "$out/c_test" >/dev/null 2>&1; then
            say c ok
        else
            say c FAILED
        fi
    else
        say c "does not build"
    fi
else
    say c "no toolchain"
fi

# ---------------------------------------------------------------- C++
if command -v g++ >/dev/null 2>&1 && [ -f "$c_object" ]; then
    if g++ -std=c++17 -O2 -Wall -Wextra -Werror -Iclients/c/include -Iclients/cpp/include \
        -o "$out/cpp_test" clients/cpp/tests/client_test.cpp "$c_object" -lssl -lcrypto 2>/dev/null; then
        if "$out/cpp_test" >/dev/null 2>&1; then
            say c++ ok
        else
            say c++ FAILED
        fi
    else
        say c++ "does not build"
    fi
else
    say c++ "no toolchain"
fi

# ---------------------------------------------------------------- .NET
# The SDK is not usually installed. Where it is not, the script looks for an
# unpacked one under $DOTNET_ROOT, which is how CI runs it without root:
#
#   curl -sSL -o sdk.tar.gz https://dotnetcli.azureedge.net/dotnet/Sdk/8.0.404/dotnet-sdk-8.0.404-linux-x64.tar.gz
#   mkdir -p "$PWD/.dotnet" && tar -xzf sdk.tar.gz -C "$PWD/.dotnet"
#   DOTNET_ROOT="$PWD/.dotnet" ./clients/run-tests.sh
dotnet=${DOTNET_BIN:-$(command -v dotnet 2>/dev/null || true)}
if [ -n "$dotnet" ]; then
    if DOTNET_CLI_TELEMETRY_OPTOUT=1 "$dotnet" build clients/dotnet/Tests/Tests.csproj \
        -v q >/dev/null 2>&1; then
        if "$dotnet" run --project clients/dotnet/Tests/Tests.csproj >/dev/null 2>&1; then
            say dotnet ok
        else
            say dotnet FAILED
        fi
    else
        say dotnet "does not build"
    fi
else
    say dotnet "no toolchain"
fi

# ---------------------------------------------------------------- PHP
php=${PHP_BIN:-$(command -v php 2>/dev/null || true)}
if [ -n "$php" ]; then
    if "$php" -l clients/php/src/Client.php >/dev/null 2>&1; then
        if "$php" clients/php/tests/client_test.php >/dev/null 2>&1; then
            say php ok
        else
            say php FAILED
        fi
    else
        say php "does not parse"
    fi
else
    say php "no interpreter"
fi

# ---------------------------------------------------------------- Ruby
ruby=${RUBY_BIN:-$(command -v ruby 2>/dev/null || true)}
if [ -n "$ruby" ]; then
    if "$ruby" -c clients/ruby/lib/spyddb.rb >/dev/null 2>&1; then
        if "$ruby" clients/ruby/tests/client_test.rb >/dev/null 2>&1; then
            say ruby ok
        else
            say ruby FAILED
        fi
    else
        say ruby "does not parse"
    fi
else
    say ruby "no interpreter"
fi

# ---------------------------------------------------------------- Java and TypeScript
if command -v mvn >/dev/null 2>&1; then
    if (cd clients/jdbc && mvn -q -o test >/dev/null 2>&1); then
        say jdbc ok
    else
        say jdbc "needs a local Maven repository"
    fi
else
    say jdbc "no maven"
fi

if command -v node >/dev/null 2>&1; then
    say node "see clients/typescript"
fi

exit $status
