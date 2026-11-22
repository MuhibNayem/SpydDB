#!/bin/sh
# Generate a local TLS chain for the Docker Compose development stack.
# Do not use this certificate outside a development machine.
#
# The chain is a development CA and a server leaf signed by it. The leaf is
# not a CA: a TLS library that follows the Web PKI rules (rustls, for one)
# refuses a certificate that is both the trust anchor and the end entity.
set -eu
here=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
mkdir -p "$here/tls"
cd "$here/tls"

openssl req -x509 -newkey rsa:4096 -nodes \
  -keyout ca.key \
  -out ca.crt \
  -days 365 \
  -subj "/CN=SonicDB Development CA" \
  -addext "basicConstraints=critical,CA:TRUE" \
  -addext "keyUsage=critical,keyCertSign,cRLSign"

openssl req -newkey rsa:2048 -nodes \
  -keyout server.key \
  -out server.csr \
  -subj "/CN=localhost"

extensions=$(mktemp)
trap 'rm -f "$extensions" server.csr ca.srl' EXIT
cat > "$extensions" <<'EOF'
subjectAltName=DNS:localhost,IP:127.0.0.1
basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth
EOF

openssl x509 -req \
  -in server.csr \
  -CA ca.crt \
  -CAkey ca.key \
  -CAcreateserial \
  -out server.crt \
  -days 365 \
  -extfile "$extensions"

chmod 600 ca.key server.key
printf 'Generated %s/tls/ca.crt, server.crt, and server.key\n' "$here"
