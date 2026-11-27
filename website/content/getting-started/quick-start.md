# Quick Start

**SpydDB** (`1.0.0-rc.1`) is a single-binary, Rust-native multi-model database engine. Row storage (B+ tree OLTP), columnar analytics, JSON documents, transactional BM25 full-text search, HNSW vector similarity, R-Tree geospatial queries, OpenTelemetry APM & alerting, and an embedded Web Studio all run inside one process under one ACID/MVCC + SSI snapshot boundary.

## 1. Run with Docker

Pull the release image (`nayem7663/spyddb:1.0.0-rc.1`) and start SpydDB with TLS enabled across **SpydWire** (`5433`), **PostgreSQL Wire v3** (`5432`), and **HTTPS / gRPC / Web Studio** (`8080`):

```sh
docker pull nayem7663/spyddb:1.0.0-rc.1

docker run -d --name spyddb \
  --cap-drop ALL --cap-add IPC_LOCK \
  --ulimit memlock=-1:-1 \
  -p 5433:5433 -p 5432:5432 -p 8080:8080 \
  -v spyd-data:/var/lib/spyd \
  -v $(pwd)/server.json:/etc/spyd/server.json:ro \
  -v $(pwd)/tls:/etc/spyd/tls:ro \
  nayem7663/spyddb:1.0.0-rc.1 --config /etc/spyd/server.json
```

### One-Command Local TLS Stack

From the repository root, use the development helper to generate local TLS certificates, bootstrap a random dev token, and start the container:

```sh
./docker/dev-up.sh
```

Custom ports or log filtering:

```sh
SPYD_PG_PORT=15432 SPYD_LOG=debug ./docker/dev-up.sh
```

Verify readiness:

```sh
curl --cacert docker/tls/ca.crt https://localhost:8080/v1/health
```

```json
{"status":"ok","draining":false,"storage":"ok","version":"1.0.0-rc.1"}
```

## 2. Create Your First Collection & Query

Connect using **HTTP JSON API**, **psql**, or any official SDK.

### Via HTTP (`/v1/query`)

```sh
export SPYD_TOKEN="your-bearer-token"

# 1. Create a typed collection with a BM25 full-text index
curl -sS --cacert docker/tls/ca.crt https://localhost:8080/v1/query \
  -H "Authorization: Bearer $SPYD_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "sql": "create collection orders { id: u64 primary auto_increment, customer: string(120), status: string(32), total: decimal(12, 2), notes: text }; create index idx_orders_notes on orders (notes) using fulltext;"
  }'

# 2. Insert records
curl -sS --cacert docker/tls/ca.crt https://localhost:8080/v1/query \
  -H "Authorization: Bearer $SPYD_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "sql": "orders | insert [{ customer: \"Ada Lovelace\", status: \"paid\", total: cast(\"249.50\" as decimal(12, 2)), notes: \"Express hardware delivery\" }]"
  }'

# 3. Run a SpydQL pipeline query combining predicate filtering and BM25 search
curl -sS --cacert docker/tls/ca.crt https://localhost:8080/v1/query \
  -H "Authorization: Bearer $SPYD_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "sql": "orders | where status == \"paid\" and match(notes, \"hardware\") | pick id, customer, total | sort total desc | take 10"
  }'
```

### Via PostgreSQL CLI (`psql`)

```sh
PGPASSWORD="$SPYD_TOKEN" psql \
  "host=127.0.0.1 port=5432 user=admin sslmode=verify-ca sslrootcert=docker/tls/ca.crt"
```

```sql
SELECT id, customer, total
FROM orders
WHERE status = 'paid'
ORDER BY total DESC
LIMIT 10;
```

### Via Embedded CLI (`spyd-cli`)

Query a local data directory directly in-process without starting a network daemon, or connect remotely over TLS:

```sh
# Local embedded mode
spyd-cli --data-dir ./spyd-data \
  --query 'orders | where status == "paid" | take 10'

# Remote SpydWire TLS mode
SPYD_TOKEN="$SPYD_TOKEN" spyd-cli \
  --address 127.0.0.1:5433 \
  --ca docker/tls/ca.crt \
  --server-name localhost \
  --query 'system | stats all'
```

## 3. Connect an Official SDK

SpydDB provides official **SpydWire v2 (`SPD2`)** TLS drivers for **Rust, Python, TypeScript, Java, Go, C, C++, .NET, PHP, Ruby**, plus **JDBC** and **ODBC**.

```python
from spyddb import Client

with Client.connect(
    "spydwire://127.0.0.1:5433?token_env=SPYD_TOKEN&tls=1&ca=docker/tls/ca.crt&server_name=localhost"
) as client:
    res = client.execute(
        "orders | where status == $1 | pick id, customer, total | take 10",
        ["paid"],
    )
    for row in res.dicts:
        print(row)
```

Browse all 12 official SDK guides in [SDKs & Drivers Overview](/docs/sdks/overview).

## 4. Open Embedded Web Studio

SpydDB compiles its full Svelte 5 operations console directly inside `spyd-server` at `/studio`:

- Open `https://localhost:8080/studio` in your browser (or `http://127.0.0.1:8080/studio` for loopback local development).
- Sign in with your Bearer Token or Username + Password (SCRAM-SHA-256).
- Browse collections, author SpydQL queries, run BM25 full-text search, inspect RBAC policies and hash-chained audit logs, and explore OpenTelemetry traces and SLO alerts.

See the [Embedded Web Studio Manual](/docs/studio) for a full walkthrough.
