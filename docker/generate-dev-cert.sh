#!/bin/sh
# Generate a local TLS certificate for the Docker Compose development stack.
# Do not use this certificate outside a development machine.
set -eu
here=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
mkdir -p "$here/tls"
openssl req -x509 -newkey rsa:4096 -nodes \
  -keyout "$here/tls/server.key" \
  -out "$here/tls/server.crt" \
  -days 365 \
  -subj "/CN=localhost" \
  -addext "subjectAltName=DNS:localhost,IP:127.0.0.1"
chmod 600 "$here/tls/server.key"
printf 'Generated %s/tls/server.crt and server.key\n' "$here"
