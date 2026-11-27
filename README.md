# SpydDB

SpydDB is a multi-protocol database engine written in Rust for mixed operational and analytical workloads. It pairs a durable write-ahead log and B+ tree row store with immutable columnar segments, MVCC/Serializable Snapshot Isolation (SSI) transactions, point-in-time recovery (PITR), and defense-in-depth security across SpydWire (`SPD2`), PostgreSQL wire (`pgwire`), HTTP/1.1, and gRPC.

## Quick Start

### Docker

Pull the server image from [Docker Hub (`nayem7663/spyddb`)](https://hub.docker.com/r/nayem7663/spyddb):

```sh
docker pull nayem7663/spyddb:1.0.0-rc.1

docker run -d --name spyddb \
  --cap-drop ALL --cap-add IPC_LOCK \
  -p 5433:5433 -p 5432:5432 -p 8080:8080 \
  -v spyd-data:/var/lib/spyd \
  -v $(pwd)/server.json:/etc/spyd/server.json:ro \
  -v $(pwd)/tls:/etc/spyd/tls:ro \
  nayem7663/spyddb:1.0.0-rc.1 --config /etc/spyd/server.json
```

See [`docker/`](docker) for the Compose stack and local development setup.

### Embedded CLI

Open a local data directory directly without running a server:

```sh
cargo run -p spyd-cli --bin spyd-cli -- \
  --embedded --data ./spyd-data \
  --query 'create collection demo { id: u64 primary, name: string(40) }'

cargo run -p spyd-cli --bin spyd-cli -- \
  --embedded --data ./spyd-data \
  --query 'demo | insert [{ id: 1, name: "Ada" }, { id: 2, name: "Grace" }]'

cargo run -p spyd-cli --bin spyd-cli -- \
  --embedded --data ./spyd-data \
  --query 'demo | sort id | pick id, name'
```

### Standalone Server

```sh
cargo build --release -p spyd-server --bin spyd-server
./target/release/spyd-server --config examples/server.json --check
./target/release/spyd-server --config examples/server.json
```

Generate a stored SCRAM-SHA-256 verifier for configuration:

```sh
printf '%s\n' "$SPYD_PASSWORD" | \
  ./target/release/spyd-server --hash-password alice --iterations 600000
```

Query the HTTP/1.1 API:

```sh
curl --cacert docker/tls/ca.crt https://localhost:8080/v1/health

curl --cacert docker/tls/ca.crt https://localhost:8080/v1/query \
  -H 'Authorization: Bearer <token>' \
  -H 'Content-Type: application/json' \
  -d '{"sql":"system | stats wal"}'
```

## Ports & Health Endpoints

| Port | Protocol / Surface | Details |
| --- | --- | --- |
| `5433/tcp` | SpydWire | Binary `SPD2` fast path and JSON `SPD1` over TCP/TLS |
| `5432/tcp` | PostgreSQL wire (`pgwire`) | `pgwire` v3 compatibility listener over TCP/TLS |
| `8080/tcp` | HTTP/1.1 API | `/v1/query`, `/v1/prepare`, `/v1/execute`, `/v1/catalog`, `/v1/health` |
| `9090/tcp` | Observability | Loopback health, readiness, and Prometheus metrics (`/healthz`, `/readyz`, `/metrics`) |

## Official Client Drivers & ORMs

Published SDKs connect over TLS SpydWire (`SPD2`) with synchronous and asynchronous APIs plus type-safe ORMs:

| Language | Package | Registry | Version | Highlights |
| --- | --- | --- | --- | --- |
| **Python** | [`spyddb`](https://pypi.org/project/spyddb/) | PyPI | `0.1.2` | Sync client, native `asyncio` `AsyncClient` / `AsyncPool`, and ORM |
| **Rust** | [`spyd-rust-driver`](https://crates.io/crates/spyd-rust-driver) | crates.io | `0.1.0` | Sync driver, opt-in Tokio `async` feature, and ORM (`spyd-wire`, `spyd-core`) |
| **Node.js / TypeScript** | [`spyddb`](https://www.npmjs.com/package/spyddb) | npm | `0.1.0` | Native async `SPD2` driver, pooling, and TypeScript ORM |
| **Java 21+** | [`io.github.muhibnayem:spyddb-client`](https://central.sonatype.com/artifact/io.github.muhibnayem/spyddb-client/0.1.0) | Maven Central | `0.1.0` | Virtual-thread sync & `CompletableFuture` async (`SpydAsyncClient`), HTTP client, and ORM |

Additional language clients (C, C++, Go, .NET, JDBC, ODBC, PHP, and Ruby) are documented in [`clients/README.md`](clients/README.md). A full-stack sample application using the TypeScript SDK and ORM is available in [`examples/spyd-tasks-app`](examples/spyd-tasks-app).

```sh
# Python
pip install spyddb==0.1.2

# Node.js / TypeScript
npm install spyddb

# Rust
cargo add spyd-rust-driver --features async
```

```xml
<!-- Java 21+ (Maven) -->
<dependency>
  <groupId>io.github.muhibnayem</groupId>
  <artifactId>spyddb-client</artifactId>
  <version>0.1.0</version>
</dependency>
```

```kotlin
// Java 21+ (Gradle Kotlin DSL)
implementation("io.github.muhibnayem:spyddb-client:0.1.0")
```

## Core Capabilities

- **Protocols & Query Engine:** SpydQL compiler and executor with window functions, subqueries, joins, full-text/geospatial/vector indexes, prepared statements with owner-scoped plan caching, SpydWire (`SPD2`/`SPD1`), `pgwire` v3, HTTP/1.1, and gRPC (`spyddb.v1.Spyddb`).
- **Storage & Transactions:** Group-committed WAL, B+ tree row store with CRC32C checksums, immutable columnar segments with vectorized scans, MVCC snapshots and Serializable Snapshot Isolation (SSI), transactional DDL, live backups, LSN/timestamp PITR, and logical replication.
- **Security & Multi-Tenancy:** TLS 1.3 / mTLS, bearer token and RFC 5802 SCRAM-SHA-256 authentication, JWT/OIDC/SAML/LDAP/Kerberos identity federation, deny-by-default RBAC, row-level security and column masking, AES-256-GCM-SIV column encryption with blind indexes, encrypted storage with key rotation, SHA-256 hash-chained audit logs, per-tenant quotas, and a production startup security gate (`environment: "production"`).
- **Operations & Observability:** Prometheus `/metrics`, `/healthz` and `/readyz` probes, Grafana dashboards in [`dashboards/`](dashboards), a Kubernetes Helm chart in [`deploy/kubernetes/helm/spyddb`](deploy/kubernetes/helm/spyddb), and graceful drain on `SIGINT`/`SIGTERM`.

## Repository Layout

| Path | Description |
| --- | --- |
| [`crates/spyd-core`](crates/spyd-core) | Core types, values, schemas, configuration, and errors |
| [`crates/spyd-storage`](crates/spyd-storage) | Write-ahead log, memtable, B+ tree row store, buffer pool, encryption, and storage engine |
| [`crates/spyd-query`](crates/spyd-query) | SpydQL compiler, optimizer, executor, columnar segments, indexes, and transactions |
| [`crates/spyd-wire`](crates/spyd-wire) | SpydWire `SPD2` binary and `SPD1` JSON frame codec |
| [`crates/spyd-server`](crates/spyd-server) | Standalone server daemon, TLS/auth listeners, gRPC, `pgwire`, HTTP API, and operator binary |
| [`crates/spyd-cli`](crates/spyd-cli) | Interactive and embedded CLI (`spyd-cli`) |
| [`crates/spyd-rust-driver`](crates/spyd-rust-driver) | Official Rust SpydWire sync/async driver and ORM |
| [`crates/spyd-raft`](crates/spyd-raft) | Raft consensus and cluster state replication |
| [`crates/spyd-connect`](crates/spyd-connect) | External connectors (Kafka, S3, Parquet, CSV/JSON) |
| [`crates/spyd-studio`](crates/spyd-studio) | Desktop query and inspection workbench |
| [`clients/`](clients) | Official multi-language drivers, ORMs, JDBC, and ODBC bindings |
| [`deploy/`](deploy) | Kubernetes StatefulSet and Helm deployment chart |
| [`docker/`](docker) | Container configuration, Compose stack, and TLS helper scripts |
| [`examples/`](examples) | Sample server configs ([`server.json`](examples/server.json)) and applications ([`spyd-tasks-app`](examples/spyd-tasks-app)) |
| [`benches/`](benches) | Microbenchmarks and acceptance benchmark suite (`cargo bench`) |
| [`docs/`](docs) | Protocol specifications, operations runbooks, and architecture reference |

## Building & Testing

```sh
cargo build --workspace
cargo test --workspace
cargo clippy --workspace --all-targets
```

## Documentation

- **Wire & APIs:** [SpydWire Protocol](docs/PROTOCOL.md), [HTTP API](docs/HTTP_API.md), [PostgreSQL Wire](docs/PGWIRE.md)
- **Operations & HA:** [Operations Guide](docs/OPERATIONS.md), [Logical Replication](docs/LOGICAL_REPLICATION.md)
- **Security & Architecture:** [Architecture & Security Model](docs/SPYDDB_ARCHITECTURE.md), [Storage Encryption](docs/STORAGE_ENCRYPTION.md), [Identity Federation](docs/IDENTITY.md), [Security Policy](SECURITY.md)

## License

Apache-2.0. See [LICENSE](LICENSE).
