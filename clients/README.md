# Official drivers

Ten languages, one protocol. Each driver speaks **SpydWire v2 (`SPD2`)** — a
12-byte big-endian header (`"SPD2"` magic, body length, CRC32C) over TCP/TLS
with `TCP_NODELAY`, coalesced frame writes, 64 KiB read buffering, server-side
prepared statements, database selection (`use_database`), and interactive
transactions (`begin`/`commit`/`rollback`) — while keeping transparent
`SPD1` JSON frame compatibility.

| language        | package                                            | verification status |
|-----------------|----------------------------------------------------|---------------------|
| Java (Native)   | `clients/java` — `dev.spyddb:spyddb-client` (`SpydWireClient` `SPD2` + HTTPS `SpydClient`) | verified live TLS (`36` tests: 24 unit + 12 live) |
| Java (JDBC)     | `clients/jdbc` — `dev.spyddb:spyddb-jdbc` (`pgwire` over TLS) | verified live TLS (`15` tests: 3 unit + 12 live) |
| Python          | `clients/python` (ORM + raw `SPD2` driver)         | verified (`33` unit tests + live TLS `SPD2` check) |
| TypeScript      | `clients/typescript` — `@spyddb/client` (ORM + `SPD2` driver) | verified (`22` unit tests, `1` skipped without local binary + live TLS `SPD2` + `examples/spyd-tasks-app`) |
| Go              | `clients/go` — `github.com/spyddb/spyddb-go` (`SPD2` driver) | verified live TLS (`10` tests: 3 offline + 7 live) |
| Rust            | `crates/spyd-rust-driver` (`SPD2` driver)          | verified live TLS (`2` lib + `10` live tests with `--test-threads=1`) |
| C               | `clients/c` — object file + header (`SPD2` + OpenSSL TLS) | verified live TLS (`39 checks, 0 failed`) |
| C++             | `clients/cpp` — header-only RAII over C driver     | verified live TLS (`27 checks, 0 failed`) |
| PHP             | `clients/php` — `spyddb/spyddb` (`SPD2` + TLS)     | not runtime-tested locally (`php` not installed) |
| Ruby            | `clients/ruby` — `spyddb` (`SPD2` + TLS)           | not runtime-tested locally (`ruby` not installed) |
| .NET            | `clients/dotnet` — `SpydDb.Client` (net8.0, `SPD2` + TLS) | not runtime-tested locally (`dotnet` not installed) |
| ODBC            | `clients/odbc` — unixODBC driver                   | unchanged (`pgwire` / ODBC) |

## What every driver promises

- **Binary `SPD2` fast path.** Typed values, rows, prepared statement handles,
  database selection, and interactive transactions travel in canonical big-endian
  binary payloads with strict bounds, recursion-depth (`32`), decimal-scale (`38`),
  boolean (`0|1`), and trailing-byte validation before decoding.
- **The engine's type, kept.** Values retain their reported kind and exact
  integer/decimal precision (`u64` above 2^53 and exact `Decimal` digits).
- **NULL is not the empty string.** Nulls stay null across `SPD2` and ORM layers.
- **TLS with full verification.** Supports `tls=1`, CA certificates (`ca`),
  hostname/IP SAN validation, and SNI (`server_name`).
- **A connection string** (`spyddb://` or `spydwire://`) and **connection pool**
  reusing authenticated TLS/TCP connections safely across concurrent callers.

## Running the driver tests

    docker compose -f tests/stack/docker-compose.yml up -d   # or examples/spyd-tasks-app
    SPYDDB_ADDRESS=127.0.0.1:5433 SPYDDB_USER=app SPYDDB_TOKEN=<token> \
      SPYDDB_TLS=1 SPYDDB_CA=<ca.crt> SPYDDB_SERVER_NAME=localhost ./clients/run-tests.sh

Every driver's live tests skip cleanly when `SPYDDB_ADDRESS` is unset.
