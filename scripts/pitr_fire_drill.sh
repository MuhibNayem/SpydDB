#!/usr/bin/env bash
# Live Backup and PITR Fire Drill on actual disk with second-host verification.
#
# 1. Host 1: runs concurrent writes (4 threads) while taking a live `backup_to`
#    and archiving WAL segments (`archive_wal_to`). Captures exact row counts
#    and SHA-256 content checksums at both a mid-stream PITR LSN and final LSN.
# 2. Transfers the base backup + WAL archive as a tar bundle to an isolated
#    Host 2 workspace.
# 3. Host 2: verifies corrupted-backup rejection (`backup.sha256`), performs
#    PITR `restore_to_lsn` to both the PITR LSN and final LSN.
# 4. Boots real `spyddb/server:local` Docker containers on Host 2 serving the
#    restored directories over HTTPS, queries every row over `/v1/query`, and
#    independently verifies exact row counts and SHA-256 checksums.

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
IMAGE="${SPYDDB_IMAGE:-spyddb/server:local}"
WORKDIR="$(mktemp -d "${TMPDIR:-/tmp}/spyddb-pitr-drill.XXXXXX")"
CONTAINERS=()

cleanup() {
    for name in "${CONTAINERS[@]}"; do
        docker rm -f "$name" >/dev/null 2>&1 || true
    done
    rm -rf "$WORKDIR"
}
trap cleanup EXIT

echo "=== Building pitr_fire_drill example (debug) ==="
cargo build -p spyd-server --example pitr_fire_drill
BIN="$ROOT/target/debug/examples/pitr_fire_drill"

echo "=== Phase 1 (Host 1): Live backup under concurrent write load ==="
mkdir -p "$WORKDIR/host1" "$WORKDIR/host2"
"$BIN" backup \
    --data-dir "$WORKDIR/host1/data" \
    --backup-dir "$WORKDIR/host1/base_backup" \
    --wal-archive-dir "$WORKDIR/host1/wal_archive" \
    --manifest "$WORKDIR/host1/manifest.json"

BASE_LSN="$(jq -r '.base_lsn' "$WORKDIR/host1/manifest.json")"
PITR_LSN="$(jq -r '.pitr_lsn' "$WORKDIR/host1/manifest.json")"
FINAL_LSN="$(jq -r '.final_lsn' "$WORKDIR/host1/manifest.json")"
PITR_ROWS="$(jq -r '.pitr_row_count' "$WORKDIR/host1/manifest.json")"
PITR_SHA="$(jq -r '.pitr_sha256' "$WORKDIR/host1/manifest.json")"
FINAL_ROWS="$(jq -r '.final_row_count' "$WORKDIR/host1/manifest.json")"
FINAL_SHA="$(jq -r '.final_sha256' "$WORKDIR/host1/manifest.json")"

echo "Host 1 manifest: base_lsn=$BASE_LSN pitr_lsn=$PITR_LSN final_lsn=$FINAL_LSN"
echo "Expected PITR:   rows=$PITR_ROWS sha256=$PITR_SHA"
echo "Expected Final:  rows=$FINAL_ROWS sha256=$FINAL_SHA"

echo "=== Phase 2: Package and transfer backup + WAL archive to Host 2 ==="
tar -czf "$WORKDIR/backup-bundle.tar.gz" -C "$WORKDIR/host1" base_backup wal_archive
ls -lh "$WORKDIR/backup-bundle.tar.gz"
tar -xzf "$WORKDIR/backup-bundle.tar.gz" -C "$WORKDIR/host2"

echo "=== Phase 3 (Host 2): Tamper check + PITR restore (LSN $PITR_LSN) + Latest restore (LSN $FINAL_LSN) ==="
"$BIN" restore \
    --backup-dir "$WORKDIR/host2/base_backup" \
    --wal-archive-dir "$WORKDIR/host2/wal_archive" \
    --restore-dir "$WORKDIR/host2/restored_pitr" \
    --target-lsn "$PITR_LSN" \
    --verify-tamper > "$WORKDIR/host2/restore_pitr.json"
cat "$WORKDIR/host2/restore_pitr.json"

"$BIN" restore \
    --backup-dir "$WORKDIR/host2/base_backup" \
    --wal-archive-dir "$WORKDIR/host2/wal_archive" \
    --restore-dir "$WORKDIR/host2/restored_latest" \
    --target-lsn "$FINAL_LSN" > "$WORKDIR/host2/restore_latest.json"
cat "$WORKDIR/host2/restore_latest.json"

echo "=== Phase 4 (Host 2 Containers): Serve restored stores in Docker and verify via HTTPS ==="
mkdir -p "$WORKDIR/tls"
openssl req -x509 -newkey rsa:2048 -nodes \
    -keyout "$WORKDIR/tls/ca.key" -out "$WORKDIR/tls/ca.crt" -days 30 \
    -subj "/CN=SpydDB PITR Drill CA" \
    -addext "basicConstraints=critical,CA:TRUE" \
    -addext "keyUsage=critical,keyCertSign,cRLSign" 2>/dev/null
openssl req -newkey rsa:2048 -nodes \
    -keyout "$WORKDIR/tls/server.key" -out "$WORKDIR/tls/server.csr" \
    -subj "/CN=localhost" 2>/dev/null
cat > "$WORKDIR/tls/server.ext" <<EOF
subjectAltName=DNS:localhost,IP:127.0.0.1
basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth
EOF
openssl x509 -req -in "$WORKDIR/tls/server.csr" \
    -CA "$WORKDIR/tls/ca.crt" -CAkey "$WORKDIR/tls/ca.key" -CAcreateserial \
    -out "$WORKDIR/tls/server.crt" -days 30 \
    -extfile "$WORKDIR/tls/server.ext" 2>/dev/null
chmod 644 "$WORKDIR/tls/server.key" "$WORKDIR/tls/server.crt" "$WORKDIR/tls/ca.crt"

verify_in_container() {
    local label="$1"
    local data_dir="$2"
    local expected_rows="$3"
    local expected_sha="$4"
    local cname="spyddb-pitr-host2-${label}-$$"
    local cfg="$WORKDIR/host2/server-${label}.json"
    local host_port
    host_port="$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()')"

    cat > "$cfg" <<EOF
{
  "data_dir": "/var/lib/spyd/data",
  "bind_address": "0.0.0.0",
  "port": 5433,
  "metrics_bind": "127.0.0.1:9090",
  "http_bind": "0.0.0.0:8080",
  "tls": {
    "certificate": "/etc/spyd/tls/server.crt",
    "private_key": "/etc/spyd/tls/server.key"
  },
  "tokens": [
    {
      "token": "pitr-fire-drill-verify-token-01",
      "user": "admin",
      "roles": ["admin"]
    }
  ],
  "bootstrap_role": "admin"
}
EOF
    chmod 644 "$cfg"

    CONTAINERS+=("$cname")
    docker run -d --name "$cname" \
        --user "$(id -u):$(id -g)" \
        -p "127.0.0.1:${host_port}:8080" \
        -v "${data_dir}:/var/lib/spyd/data" \
        -v "$WORKDIR/tls:/etc/spyd/tls:ro" \
        -v "${cfg}:/etc/spyd/server.json:ro" \
        "$IMAGE" --config /etc/spyd/server.json >/dev/null

    local ready=0
    for _ in $(seq 1 30); do
        if docker exec "$cname" curl -fsS http://127.0.0.1:9090/readyz >/dev/null 2>&1; then
            ready=1
            break
        fi
        sleep 0.5
    done
    if [[ "$ready" -ne 1 ]]; then
        echo "Host 2 container [$label] did not become ready" >&2
        docker logs "$cname" --tail=40 >&2 || true
        return 1
    fi

    local actual_json="$WORKDIR/host2/http-${label}.json"
    curl -fsS --cacert "$WORKDIR/tls/ca.crt" \
        -H "Authorization: Bearer pitr-fire-drill-verify-token-01" \
        -H "Content-Type: application/json" \
        -d '{"sql":"ledger | pick id, account, amount, wave | sort id"}' \
        "https://127.0.0.1:${host_port}/v1/query" > "$actual_json"

    python3 - "$actual_json" "$expected_rows" "$expected_sha" "$label" <<'PY'
import hashlib, json, sys

path, expected_rows, expected_sha, label = sys.argv[1], int(sys.argv[2]), sys.argv[3], sys.argv[4]
data = json.load(open(path))
rows = data["rows"]
h = hashlib.sha256()
for r in rows:
    line = f"{r[0]}|{r[1]}|{r[2]}|{r[3]}\n"
    h.update(line.encode("utf-8"))
actual_sha = h.hexdigest()
actual_rows = len(rows)
print(f"Host 2 container [{label}]: rows={actual_rows} sha256={actual_sha}")
assert actual_rows == expected_rows, f"{label}: row count mismatch {actual_rows} != {expected_rows}"
assert actual_sha == expected_sha, f"{label}: sha256 mismatch {actual_sha} != {expected_sha}"
PY
    docker rm -f "$cname" >/dev/null 2>&1 || true
}

verify_in_container "pitr" "$WORKDIR/host2/restored_pitr" "$PITR_ROWS" "$PITR_SHA"
verify_in_container "latest" "$WORKDIR/host2/restored_latest" "$FINAL_ROWS" "$FINAL_SHA"

echo "PITR_FIRE_DRILL_PASSED"
