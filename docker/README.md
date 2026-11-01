# Docker development stack

The Compose file runs one SonicDB process with TLS because a non-loopback
listener is refused in plaintext. Generate a local certificate first:

```sh
./docker/generate-dev-cert.sh
```

Replace the placeholder token in `docker/server.json.example` with a secret
from your local secret store, then start the stack:

```sh
docker compose up --build
```

The server listens on `localhost:5433`; the health endpoint is available
inside the container at `127.0.0.1:9090`. Query it with:

```sh
SONIC_TOKEN='the-token-from-the-config' \
  cargo run -p sonic-cli --bin sonic-cli -- \
  --address 127.0.0.1:5433 \
  --ca docker/tls/server.crt \
  --server-name localhost \
  --query 'system | stats wal'
```

The example configuration is for a single-node development deployment. It is
not a production secret-management or certificate-rotation story.
