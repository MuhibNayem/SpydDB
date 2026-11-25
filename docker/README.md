# Docker development stack

The Compose stack runs one SpydDB server with TLS across all three client
protocols — **SpydWire** (`5433`), **PostgreSQL wire** (`5432`), and **HTTPS
JSON API** (`8080`) — because SpydDB refuses non-loopback listeners in
plaintext.

## One-command Quick Start

```sh
./docker/dev-up.sh
```

What `dev-up.sh` does automatically:
1. Generates local development TLS certificates in `docker/tls/` (if missing).
2. Creates a gitignored `docker/server.json` with a fresh random dev token (so
   editing local settings never dirties git).
3. Starts the container with `docker compose up -d`, waits for `/readyz`, and
   prints ready-to-paste `curl`, `psql`, and `spyd-cli` commands.

To rebuild the image on first run or after code changes:

```sh
./docker/dev-up.sh --build
```

## Avoiding Port Conflicts & Customizing

All host ports, config paths, and log levels can be overridden via environment
variables or a root `.env` file (see [docker/.env.example](./.env.example)):

```sh
# Avoid collision with a local PostgreSQL instance on 5432 and enable debug logs
SPYD_PG_PORT=15432 SPYD_LOG=debug ./docker/dev-up.sh
```

| Variable | Default | Purpose |
|---|---|---|
| `SPYD_WIRE_PORT` | `5433` | Host port for SpydWire (TLS) |
| `SPYD_PG_PORT` | `5432` | Host port for PostgreSQL wire (`psql`, TLS) |
| `SPYD_HTTP_PORT` | `8080` | Host port for HTTPS JSON query API |
| `SPYD_CONFIG` | `./docker/server.json.example` (or `./docker/server.json` via `dev-up.sh`) | Server JSON config mounted read-only |
| `SPYD_TLS_DIR` | `./docker/tls` | Directory holding `server.crt` and `server.key` |
| `SPYD_LOG` | `info` | `RUST_LOG` filter inside the container |

## Connecting Clients

### HTTPS Query API (`curl`)

```sh
curl --cacert docker/tls/ca.crt https://localhost:8080/v1/health

curl --cacert docker/tls/ca.crt https://localhost:8080/v1/query \
  -H "Authorization: Bearer $SPYD_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"sql":"system | stats wal"}'
```

### PostgreSQL Wire (`psql`)

```sh
PGPASSWORD="$SPYD_TOKEN" psql \
  "host=127.0.0.1 port=5432 user=admin sslmode=verify-ca sslrootcert=docker/tls/ca.crt"
```

### SpydWire CLI (`spyd-cli`)

```sh
SPYD_TOKEN="$SPYD_TOKEN" \
  cargo run -p spyd-cli --bin spyd-cli -- \
  --address 127.0.0.1:5433 \
  --ca docker/tls/ca.crt \
  --server-name localhost \
  --query 'system | stats all'
```

### SpydStudio Desktop Workbench

Open **Connections → + SpydWire** in `spyd-studio`:
- **Host / Port:** `127.0.0.1` / `5433`
- **Auth:** Bearer Token (`$SPYD_TOKEN` or paste from `docker/server.json`)
- **TLS CA Certificate:** `docker/tls/ca.crt`
- **TLS Server Name (SNI):** `localhost`

## Operations, Memory Locking & Metrics

- `docker-compose.yml` drops all Linux capabilities except `IPC_LOCK` and sets
  `ulimits.memlock: -1`, so setting `"lock_memory": true` in your config pins
  memory cleanly via `mlockall` before `spyd-server` drops `CAP_IPC_LOCK` on
  startup.
- The operational/metrics listener stays bound to loopback inside the container
  (`127.0.0.1:9090`); inspect it with:
  ```sh
  docker compose exec spyd curl -fsS http://127.0.0.1:9090/metrics
  ```
- The example configuration enables 64 MiB audit segments, 7-year audit
  retention, and 7-day version/PITR retention (`version_gc_interval_secs: 60`);
  set retention to `0` to disable the collector. See
  [`docs/OPERATIONS.md`](../docs/OPERATIONS.md) and
  [`docs/PGWIRE.md`](../docs/PGWIRE.md).

This stack is for single-node local development. In production, manage tokens
and TLS private keys with a secret manager and rotate certificates regularly.
