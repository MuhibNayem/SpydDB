# Official drivers

Ten languages, one protocol. Each speaks SonicWire directly — a 12-byte
header of magic, body length and CRC32C, then a JSON body — so no driver links a
C library and none of them can drift from the server's messages without a test
failing.

| language   | package                              | verified against a live server |
|------------|--------------------------------------|--------------------------------|
| Java       | `clients/jdbc` — `dev.sonicdb:sonicdb-jdbc` | 12 tests                |
| Python     | `clients/python`                     | yes                            |
| TypeScript | `clients/typescript` — `@sonicdb/client` | yes                        |
| Go         | `clients/go` — `github.com/sonicdb/sonicdb-go` | 6 tests              |
| Rust       | `crates/sonic-rust-driver` — `sonic-rust-driver` | 7 tests          |
| C          | `clients/c` — one object file and a header | 28 checks                |
| C++        | `clients/cpp` — header-only over the C driver | 21 checks            |
| PHP        | `clients/php` — `sonicdb/sonicdb`    | 30 checks                      |
| Ruby       | `clients/ruby` — `sonicdb`           | 31 checks                      |
| .NET       | `clients/dotnet` — `SonicDb.Client` (net8.0) | 35 checks             |
| ODBC       | `clients/odbc` — a unixODBC driver   | 72 checks                      |

## What every driver promises

- **The engine's type, kept.** A value carries the kind the server reported, and
  the *digits* of a number rather than a float. A `u64` above 2^53 survives in
  every driver — Go, Rust, C, C++, PHP, Ruby and .NET — and each driver's tests
  check it.
- **NULL is not the empty string.** A null answers as a null, and reading it as
  a string fails rather than answering `""`.
- **A failure is a failure.** A statement the server refused raises or returns
  an error; it does not answer an empty result.
- **A connection string**, `sonicdb://user:password@host:port/database`, where a
  password holding an `@` still parses because the split is at the last one.
- **A pool** for a caller that runs statements concurrently.

## Running the driver tests

    docker compose -f tests/stack/docker-compose.yml up -d   # not needed for the drivers
    ./target/release/sonic-server --config <a config with an admin token>

    SONICDB_ADDRESS=127.0.0.1:5433 SONICDB_TOKEN=<token> ./clients/run-tests.sh

Every driver's tests skip, saying so, when `SONICDB_ADDRESS` is unset.

PHP and Ruby are not usually installed. Both can be unpacked without root:

    apt-get download php8.5-cli && ar x php8.5-cli_*.deb && tar --zstd -xf data.tar.zst
    PHP_BIN=$PWD/usr/bin/php8.5 ./clients/run-tests.sh
