# Docker development stack

The Compose file runs one SonicDB process with TLS because a non-loopback
listener is refused in plaintext. Generate a local certificate first:

```sh
./docker/generate-dev-cert.sh
```

Replace the placeholder token in `docker/server.json.example` with a secret
from your local secret store, then start the stack. The example sets a 64 MiB
audit segment target, seven-year audit retention, and a seven-day version/PITR
retention with a 60-second GC interval; a retention of `0` disables the
respective collector. The audit manifest and its segments are verified on every
start; see [`docs/OPERATIONS.md`](../docs/OPERATIONS.md#audit-log),
[`docs/OPERATIONS.md`](../docs/OPERATIONS.md#version-history-and-large-values),
and [`docs/PGWIRE.md`](../docs/PGWIRE.md) for the PostgreSQL-wire listener on
port 5432.

```sh
docker compose up --build
```

The server listens on `localhost:5433`; the health endpoint is available
inside the container at `127.0.0.1:9090`. Query it with:

```sh
SONIC_TOKEN='the-token-from-the-config' \
  cargo run -p sonic-cli --bin sonic-cli -- \
  --address 127.0.0.1:5433 \
  --ca docker/tls/ca.crt \
  --server-name localhost \
  --query 'system | stats wal'
```

The same database is reachable over HTTP on `localhost:8080`:

```sh
curl --cacert docker/tls/ca.crt https://localhost:8080/v1/health

curl --cacert docker/tls/ca.crt https://localhost:8080/v1/query \
  -H "Authorization: Bearer $SONIC_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"sql":"system | stats wal"}'
```

The metrics endpoint stays bound to loopback inside the container; scrape it
with `docker compose exec sonic curl -s http://127.0.0.1:9090/metrics` or a
sidecar on the same network namespace.

The example configuration is for a single-node development deployment. It is
not a production secret-management or certificate-rotation story.
