# Installation & Server Configuration

Deploy **SpydDB** (`1.0.0-rc.1`) via Docker, prebuilt release binaries, or source compilation. Every protocol listener — SpydWire (`5433`), PostgreSQL wire (`5432`), HTTP/1.1 & Web Studio (`8080`), gRPC (`grpc_bind`), and Prometheus operational metrics (`metrics_bind`) — is configured in a single JSON configuration file (`server.json`).

## Option 1: Docker & Docker Compose (Recommended)

### Single Container Run

```sh
docker run -d --name spyddb \
  --cap-drop ALL --cap-add IPC_LOCK \
  --ulimit memlock=-1:-1 \
  -p 5433:5433 -p 5432:5432 -p 8080:8080 \
  -v spyd-data:/var/lib/spyd \
  -v $(pwd)/server.json:/etc/spyd/server.json:ro \
  -v $(pwd)/tls:/etc/spyd/tls:ro \
  nayem7663/spyddb:1.0.0-rc.1 --config /etc/spyd/server.json
```

> Dropping all capabilities and keeping only `IPC_LOCK` with unlimited `memlock` allows `spyd-server` to pin sensitive buffers with `mlockall` before relinquishing `CAP_IPC_LOCK` at startup.

### Production-Style `docker-compose.yml`

```yaml
services:
  spyddb:
    image: nayem7663/spyddb:1.0.0-rc.1
    command: ["--config", "/etc/spyd/server.json"]
    ports:
      - "127.0.0.1:5433:5433"
      - "127.0.0.1:5432:5432"
      - "127.0.0.1:8080:8080"
    volumes:
      - spyd-data:/var/lib/spyd
      - ./server.json:/etc/spyd/server.json:ro
      - ./tls:/etc/spyd/tls:ro
    cap_drop:
      - ALL
    cap_add:
      - IPC_LOCK
    ulimits:
      memlock:
        soft: -1
        hard: -1
    healthcheck:
      test: ["CMD", "curl", "-fsS", "--cacert", "/etc/spyd/tls/ca.crt", "https://127.0.0.1:8080/v1/health"]
      interval: 10s
      timeout: 3s
      retries: 5

volumes:
  spyd-data:
```

## Option 2: Prebuilt Native Binaries

SpydDB ships native archives for **Linux (`x86_64` / `aarch64`)**, **macOS (`arm64` / `x86_64`)**, and **Windows (`x86_64`)** containing `spyd-server` and `spyd-cli`:

```sh
# Start the server with an explicit config file
./spyd-server --config /etc/spyd/server.json

# Or run local embedded queries directly without a network listener
./spyd-cli --data-dir ./spyd-data --query 'system | stats catalog'
```

## Option 3: Local Docker Dev Stack (Auto TLS)

Use the included bootstrap script for local development with self-signed TLS certs (`ca.crt`, `server.crt`, `server.key`) and a generated bearer token:

```sh
./docker/dev-up.sh
```

| Environment Variable | Default | Purpose |
|---|---|---|
| `SPYD_WIRE_PORT` | `5433` | Host port mapped to SpydWire (`SPD2` + TLS) |
| `SPYD_PG_PORT` | `5432` | Host port mapped to PostgreSQL wire v3 |
| `SPYD_HTTP_PORT` | `8080` | Host port mapped to HTTPS JSON API & `/studio` |
| `SPYD_CONFIG` | `./docker/server.json` | Host configuration JSON file mounted read-only |
| `SPYD_TLS_DIR` | `./docker/tls` | Directory containing TLS certificates |
| `SPYD_LOG` | `info` | `RUST_LOG` verbosity level |

## Generating TLS Certificates (OpenSSL)

Non-loopback listeners and `"environment": "production"` refuse to start without TLS:

```sh
mkdir -p tls && umask 077
openssl genrsa -out tls/ca.key 4096
openssl req -x509 -new -nodes -key tls/ca.key -sha256 -days 3650 \
  -subj "/CN=SpydDB Local CA" -out tls/ca.crt

openssl genrsa -out tls/server.key 2048
openssl req -new -key tls/server.key -subj "/CN=localhost" -out tls/server.csr
cat > tls/san.ext <<'EOF'
subjectAltName=DNS:localhost,IP:127.0.0.1
keyUsage=digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth
EOF
openssl x509 -req -in tls/server.csr -CA tls/ca.crt -CAkey tls/ca.key -CAcreateserial \
  -out tls/server.crt -days 825 -sha256 -extfile tls/san.ext
chmod 600 tls/*.key
```

## Complete `server.json` Reference

```json
{
  "environment": "production",
  "data_dir": "/var/lib/spyd/data",
  "bind_address": "0.0.0.0",
  "port": 5433,
  "pgwire_bind": "0.0.0.0:5432",
  "http_bind": "0.0.0.0:8080",
  "grpc_bind": "0.0.0.0:4317",
  "metrics_bind": "127.0.0.1:9090",
  "tls": {
    "certificate": "/etc/spyd/tls/server.crt",
    "private_key": "/etc/spyd/tls/server.key",
    "client_ca": "/etc/spyd/tls/ca.crt",
    "mtls": false
  },
  "lock_memory": true,
  "max_connections": 512,
  "copy_directory": "/var/lib/spyd/copy",
  "backup_root": "/var/lib/spyd/backups",
  "key_root": "/etc/spyd/keys",
  "wal_archive_dir": "/var/lib/spyd/wal-archive",
  "wal_archive_interval_secs": 5,
  "tiering_interval_secs": 30,
  "hot_cold_threshold_secs": 86400,
  "tiering_batch_rows": 128,
  "materialized_refresh_interval_secs": 60,
  "version_gc_interval_secs": 60,
  "version_retention_secs": 604800,
  "audit_segment_bytes": 67108864,
  "audit_retention_secs": 220752000,
  "audit_min_sealed_segments": 1,
  "columnar_zone_maps": true,
  "columnar_vectorized": true,
  "http_max_body_bytes": 8388608,
  "http_max_response_bytes": 67108864,
  "http_request_timeout_secs": 30,
  "http_cors_origins": ["https://studio.example.com"],
  "alert_eval_interval_secs": 15,
  "tail_sampling": {
    "enabled": true,
    "keep_errors": true,
    "min_latency_ms": 250,
    "baseline_rate": 0.1,
    "max_buffered_traces": 4096
  },
  "storage": {
    "encryption_key_path": "env:SPYDDB_STORAGE_KEY"
  },
  "security": {
    "column_encryption_enabled": true,
    "master_key_path": "env:SPYDDB_COLUMN_KEYRING",
    "multi_tenant_enabled": true
  },
  "tokens": [
    {
      "token": "env:SPYD_ADMIN_TOKEN",
      "user": "admin",
      "roles": ["admin"]
    }
  ]
}
```

### Key Configuration Fields

| Section / Key | Purpose |
|---|---|
| `bind_address` / `port` | SpydWire listener (default `5433`) |
| `pgwire_bind` | PostgreSQL wire v3 listener (typically `5432`) |
| `http_bind` | HTTP/1.1 REST API, OTLP HTTP & Embedded Studio `/studio` (typically `8080`) |
| `grpc_bind` | OTLP/gRPC (`TraceService`, `MetricsService`, `LogsService`) & gRPC query listener |
| `metrics_bind` | Operational listener serving `/metrics` (Prometheus) and `/readyz` |
| `backup_root` / `key_root` / `copy_directory` | Confined directory roots required before online backup, key rotation, or `COPY` file routes become active |
| `http_cors_origins` | Allowed CORS origins for browser clients calling HTTP endpoints |
| `tiering_interval_secs` / `hot_cold_threshold_secs` | Enables automatic age-based hot-row to cold-column migration |
| `tail_sampling` | Controls tail-based trace retention for slow and failing OTLP spans |
