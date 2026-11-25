# SpydTasks — End-User Demo App on SpydDB

A complete TypeScript/Node.js task management and analytics web application using
**SpydDB** (`spyddb/server:0.1.0` via Docker Compose) as its primary database
over TLS SpydWire (`@spyddb/client`).

It demonstrates how an end user provisions SpydDB for a real application:
- Pre-built container (`docker-compose.yml` using `spyddb/server:0.1.0`) with
  `CAP_IPC_LOCK` + unlimited `memlock`, named persistence volume, and TLS
- Parameterized SpydQL CRUD across relational collections (`projects`, `tasks`)
  with secondary B-Tree indexes and `auto_increment` primary keys
- Native **columnar storage** (`store column for (...)`) on `activity_events`
  for fast analytical aggregations (`group by` + `avg()`)
- TLS-verified connection pooling (`@spyddb/client` `Pool`)

## Prerequisites

- Docker & Docker Compose
- Node.js `>= 22.18` (runs `.ts` files natively with zero `npm install`)
- `openssl` & `curl`

*(If using this outside the SpydDB monorepo, run `npm install @spyddb/client`
and import from `"@spyddb/client"`.)*

## 1. Set Up the Database (End-User Bootstrap)

From `examples/spyd-tasks-app/`:

```sh
./scripts/setup-db.sh
```

This one command automatically:
1. Generates local TLS certificates in `spyd/tls/`.
2. Creates a gitignored `spyd/server.json` and matching `.env` with a fresh random token.
3. Starts SpydDB via `docker compose up -d` and waits for `/readyz`.
4. Runs `node src/migrate.ts` and `node src/seed.ts`.

## 2. Run the App & Tests

```sh
# Run the live integration suite against the Dockerized SpydDB
npm test

# Start the web app & REST API on http://127.0.0.1:3000
npm start
```

## 3. Direct SQL / CLI Inspection

```sh
# Load your generated .env credentials
set -a && . ./.env && set +a

# Query via HTTPS API
curl --cacert spyd/tls/ca.crt https://localhost:${SPYD_HTTP_PORT}/v1/query \
  -H "Authorization: Bearer $SPYD_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"sql":"tasks | pick id, title, status | sort id"}'

# Connect via PostgreSQL wire (psql)
PGPASSWORD="$SPYD_TOKEN" psql \
  "host=127.0.0.1 port=${SPYD_PG_PORT} user=app sslmode=verify-ca sslrootcert=spyd/tls/ca.crt"
```

## 4. Stop / Clean Up

```sh
docker compose down        # Stop container, keep spyd-tasks-data volume
docker compose down -v     # Stop container and wipe database volume
```
