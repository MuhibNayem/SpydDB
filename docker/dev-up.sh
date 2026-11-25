#!/bin/sh
# One-command local development bootstrap for SpydDB on Docker Compose.
#
# 1. Generates local dev TLS certificates in docker/tls/ if missing.
# 2. Creates a gitignored docker/server.json with a fresh random dev token if missing.
# 3. Starts the Compose stack and waits until /readyz reports healthy.
# 4. Prints copy-paste connection snippets for curl, psql, spyd-cli, and SpydStudio.
set -eu

here=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
root=$(CDPATH= cd -- "$here/.." && pwd)

"$here/generate-dev-cert.sh" --if-missing

config_file="${SPYD_CONFIG:-$here/server.json}"
if [ ! -f "$config_file" ]; then
  token=$(openssl rand -hex 24)
  sed "s/replace-this-token-from-a-secret-manager/$token/" \
    "$here/server.json.example" > "$config_file"
  chmod 644 "$config_file"
  printf 'Created local config %s with a fresh random dev token.\n' "$config_file"
fi

# Extract the first token for ready-to-paste client examples.
dev_token=$(sed -n 's/.*"token"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' "$config_file" | head -n 1)

wire_port="${SPYD_WIRE_PORT:-5433}"
pg_port="${SPYD_PG_PORT:-5432}"
http_port="${SPYD_HTTP_PORT:-8080}"

cd "$root"
SPYD_CONFIG="$config_file" \
SPYD_WIRE_PORT="$wire_port" \
SPYD_PG_PORT="$pg_port" \
SPYD_HTTP_PORT="$http_port" \
  docker compose up -d "$@"

printf 'Waiting for SpydDB to become healthy...\n'
attempts=0
until docker compose exec -T spyd curl -fsS http://127.0.0.1:9090/readyz >/dev/null 2>&1; do
  attempts=$((attempts + 1))
  if [ "$attempts" -ge 30 ]; then
    printf 'SpydDB did not become ready in time. Recent logs:\n' >&2
    docker compose logs --tail=40 spyd >&2
    exit 1
  fi
  sleep 1
done

cat <<EOF

SpydDB is ready!

  SpydWire (TLS):   127.0.0.1:${wire_port}
  PostgreSQL (TLS):  127.0.0.1:${pg_port}
  HTTP API (HTTPS):  https://localhost:${http_port}
  CA Certificate:    docker/tls/ca.crt
  Config File:       ${config_file}

Quick checks:

  # 1. HTTPS health + query
  curl --cacert docker/tls/ca.crt https://localhost:${http_port}/v1/health
  curl --cacert docker/tls/ca.crt https://localhost:${http_port}/v1/query \\
    -H 'Authorization: Bearer ${dev_token}' \\
    -H 'Content-Type: application/json' \\
    -d '{"sql":"system | stats wal"}'

  # 2. PostgreSQL wire (psql)
  PGPASSWORD='${dev_token}' psql "host=127.0.0.1 port=${pg_port} user=admin sslmode=verify-ca sslrootcert=docker/tls/ca.crt"

  # 3. SpydWire CLI
  SPYD_TOKEN='${dev_token}' cargo run -p spyd-cli --bin spyd-cli -- \\
    --address 127.0.0.1:${wire_port} --ca docker/tls/ca.crt --server-name localhost \\
    --query 'system | stats all'

  # 4. Stop stack
  docker compose down
EOF
