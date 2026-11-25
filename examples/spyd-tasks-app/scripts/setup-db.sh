#!/bin/sh
# End-user setup script for spyd-tasks-app:
#   1. Generates local TLS certificates for SpydDB (if missing).
#   2. Generates spyd/server.json and .env with a fresh random token (if missing).
#   3. Starts SpydDB via Docker Compose and waits until /readyz reports ready.
#   4. Runs database migrations (collections + secondary & columnar indexes) and seeds starter data.
set -eu

here=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
app_root=$(CDPATH= cd -- "$here/.." && pwd)
cd "$app_root"

mkdir -p spyd/tls

if [ ! -s spyd/tls/ca.crt ] || [ ! -s spyd/tls/server.crt ] || [ ! -s spyd/tls/server.key ]; then
  printf 'Generating TLS certificates in spyd/tls/...\n'
  openssl req -x509 -newkey rsa:4096 -nodes \
    -keyout spyd/tls/ca.key \
    -out spyd/tls/ca.crt \
    -days 365 \
    -subj "/CN=SpydTasks Local CA" \
    -addext "basicConstraints=critical,CA:TRUE" \
    -addext "keyUsage=critical,keyCertSign,cRLSign" >/dev/null 2>&1

  openssl req -newkey rsa:2048 -nodes \
    -keyout spyd/tls/server.key \
    -out spyd/tls/server.csr \
    -subj "/CN=localhost" >/dev/null 2>&1

  ext=$(mktemp)
  trap 'rm -f "$ext" spyd/tls/server.csr spyd/tls/ca.srl' EXIT
  cat > "$ext" <<'EOF'
subjectAltName=DNS:localhost,IP:127.0.0.1
basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth
EOF

  openssl x509 -req \
    -in spyd/tls/server.csr \
    -CA spyd/tls/ca.crt \
    -CAkey spyd/tls/ca.key \
    -CAcreateserial \
    -out spyd/tls/server.crt \
    -days 365 \
    -extfile "$ext" >/dev/null 2>&1

  chmod 600 spyd/tls/ca.key
  chmod 644 spyd/tls/server.key
fi

if [ ! -f spyd/server.json ] || [ ! -f .env ]; then
  token=$(openssl rand -hex 24)
  if [ ! -f spyd/server.json ]; then
    sed "s/replace-with-generated-token/$token/" spyd/server.json.example > spyd/server.json
    chmod 644 spyd/server.json
    printf 'Created spyd/server.json with fresh random token.\n'
  else
    token=$(sed -n 's/.*"token"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' spyd/server.json | head -n 1)
  fi
  if [ ! -f .env ]; then
    sed "s/replace-with-generated-token/$token/" .env.example > .env
    chmod 600 .env
    printf 'Created .env matching spyd/server.json.\n'
  fi
fi

# Source .env so port/image overrides apply cleanly to docker compose too.
set -a
. ./.env
set +a

printf 'Starting SpydDB (%s)...\n' "${SPYD_IMAGE:-spyddb/server:0.1.0}"
docker compose up -d

printf 'Waiting for SpydDB readiness...\n'
attempts=0
until docker compose exec -T spyd curl -fsS http://127.0.0.1:9090/readyz >/dev/null 2>&1; do
  attempts=$((attempts + 1))
  if [ "$attempts" -ge 30 ]; then
    printf 'SpydDB failed to become ready in time. Recent logs:\n' >&2
    docker compose logs --tail=40 spyd >&2
    exit 1
  fi
  sleep 1
done

printf 'Running SpydQL migrations and initial seed...\n'
node src/migrate.ts
node src/seed.ts

cat <<EOF

SpydDB is ready for spyd-tasks-app!

  SpydWire (TLS):   ${SPYD_HOST:-127.0.0.1}:${SPYD_WIRE_PORT:-5433}
  PostgreSQL (TLS):  ${SPYD_HOST:-127.0.0.1}:${SPYD_PG_PORT:-5432}
  HTTPS API:         https://localhost:${SPYD_HTTP_PORT:-8080}

Next steps:
  npm start          # Launch web app on http://127.0.0.1:${APP_PORT:-3000}
  npm test           # Run integration tests against live SpydDB
  docker compose down
EOF
