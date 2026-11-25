#!/usr/bin/env bash
# 3-host Raft HA Chaos Drill with real iptables blackholes, tc blackholes,
# and hard SIGKILL (kill -9) leader failover.
#
# Runs three isolated SpydDB Docker containers on a dedicated bridge network
# with pinned mTLS peer certificates. Uses a NET_ADMIN sidecar sharing each
# target container's Linux network namespace (--net=container:...) so spyd-server
# stays non-root and hardened while kernel iptables and tc rules blackhole
# traffic directly on the target container's network stack.

set -euo pipefail

IMAGE="${SPYDDB_IMAGE:-spyddb/server:local}"
CHAOS_IMAGE="spyddb/netchaos:local"
NET_NAME="spyddb-raft-chaos-$$"
SUBNET="172.29.42.0/24"
TOKEN="raft-chaos-drill-admin-token-01"
CLUSTER_ID="3b3b3b3b3b3b3b3b3b3b3b3b3b3b3b3b"
WORKDIR="$(mktemp -d "${TMPDIR:-/tmp}/spyddb-raft-chaos.XXXXXX")"

declare -A NODE_IP=( [1]="172.29.42.11" [2]="172.29.42.12" [3]="172.29.42.13" )
declare -A NODE_PORT=()

cleanup() {
    for i in 1 2 3; do
        docker rm -f "spyddb-raft-node-${i}-$$" >/dev/null 2>&1 || true
        docker volume rm -f "spyddb-raft-vol-${i}-$$" >/dev/null 2>&1 || true
    done
    docker volume rm -f "spyddb-raft-seed-$$" >/dev/null 2>&1 || true
    docker network rm "$NET_NAME" >/dev/null 2>&1 || true
    rm -rf "$WORKDIR"
}
trap cleanup EXIT

echo "=== 0. Build tiny NET_ADMIN helper image (iptables + iproute2/tc) ==="
if ! docker image inspect "$CHAOS_IMAGE" >/dev/null 2>&1; then
    docker build -q -t "$CHAOS_IMAGE" - <<'EOF'
FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install --no-install-recommends -y iptables iproute2 \
    && rm -rf /var/lib/apt/lists/*
EOF
fi

echo "=== 1. Generate CA and per-node pinned mTLS certificates ==="
mkdir -p "$WORKDIR/tls"
openssl req -x509 -newkey rsa:2048 -nodes \
    -keyout "$WORKDIR/tls/ca.key" -out "$WORKDIR/tls/ca.crt" -days 30 \
    -subj "/CN=SpydDB Raft Chaos CA" \
    -addext "basicConstraints=critical,CA:TRUE" \
    -addext "keyUsage=critical,keyCertSign,cRLSign" 2>/dev/null

declare -A NODE_PIN=()
for i in 1 2 3; do
    ip="${NODE_IP[$i]}"
    openssl req -newkey rsa:2048 -nodes \
        -keyout "$WORKDIR/tls/node-${i}.key" -out "$WORKDIR/tls/node-${i}.csr" \
        -subj "/CN=node-${i}" 2>/dev/null
    cat > "$WORKDIR/tls/node-${i}.ext" <<EOF
subjectAltName=DNS:node-${i},DNS:localhost,IP:${ip},IP:127.0.0.1
basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth,clientAuth
EOF
    openssl x509 -req -in "$WORKDIR/tls/node-${i}.csr" \
        -CA "$WORKDIR/tls/ca.crt" -CAkey "$WORKDIR/tls/ca.key" -CAcreateserial \
        -out "$WORKDIR/tls/node-${i}.crt" -days 30 \
        -extfile "$WORKDIR/tls/node-${i}.ext" 2>/dev/null
    chmod 644 "$WORKDIR/tls/node-${i}.key" "$WORKDIR/tls/node-${i}.crt" "$WORKDIR/tls/ca.crt"
    NODE_PIN[$i]="$(openssl x509 -in "$WORKDIR/tls/node-${i}.crt" -outform DER | sha256sum | awk '{print $1}')"
    echo "  node-${i} (${ip}) pin=${NODE_PIN[$i]:0:16}..."
done

echo "=== 2. Seed deterministic bootstrap image and compute bootstrap_digest ==="
cat > "$WORKDIR/seed.json" <<EOF
{
  "data_dir": "/var/lib/spyd/data",
  "bind_address": "127.0.0.1",
  "port": 5433,
  "tokens": [
    {
      "token": "${TOKEN}",
      "user": "admin",
      "roles": ["admin"]
    }
  ],
  "bootstrap_role": "admin"
}
EOF
chmod 644 "$WORKDIR/seed.json"
docker volume create "spyddb-raft-seed-$$" >/dev/null
BOOTSTRAP_DIGEST="$(docker run --rm \
    -v "spyddb-raft-seed-$$:/var/lib/spyd" \
    -v "$WORKDIR/seed.json:/etc/spyd/seed.json:ro" \
    "$IMAGE" --config /etc/spyd/seed.json --print-bootstrap-digest | tail -n1 | tr -d '\r\n')"
echo "  bootstrap_digest=${BOOTSTRAP_DIGEST}"

for i in 1 2 3; do
    docker volume create "spyddb-raft-vol-${i}-$$" >/dev/null
    docker run --rm --user 0:0 \
        -v "spyddb-raft-seed-$$:/src:ro" \
        -v "spyddb-raft-vol-${i}-$$:/dst" \
        "$CHAOS_IMAGE" sh -c "cp -a /src/. /dst/"
done

echo "=== 3. Allocate host HTTPS ports and write server configs ==="
read -r P1 P2 P3 <<<"$(python3 - <<'PY'
import socket
socks = []
for _ in range(3):
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    socks.append(s)
print(*(s.getsockname()[1] for s in socks))
for s in socks:
    s.close()
PY
)"
NODE_PORT[1]="$P1"
NODE_PORT[2]="$P2"
NODE_PORT[3]="$P3"

for i in 1 2 3; do
    peers_json="["
    first=1
    for j in 1 2 3; do
        if [[ "$j" == "$i" ]]; then continue; fi
        if [[ "$first" -eq 0 ]]; then peers_json+=","; fi
        first=0
        peers_json+="{\"id\":${j},\"address\":\"${NODE_IP[$j]}:7000\",\"server_name\":\"node-${j}\",\"certificate_pin\":\"${NODE_PIN[$j]}\"}"
    done
    peers_json+="]"

    cat > "$WORKDIR/server-${i}.json" <<EOF
{
  "data_dir": "/var/lib/spyd/data",
  "bind_address": "0.0.0.0",
  "port": 5433,
  "metrics_bind": "127.0.0.1:9090",
  "http_bind": "0.0.0.0:8080",
  "tls": {
    "certificate": "/etc/spyd/tls/node-${i}.crt",
    "private_key": "/etc/spyd/tls/node-${i}.key"
  },
  "tokens": [
    {
      "token": "${TOKEN}",
      "user": "admin",
      "roles": ["admin"]
    }
  ],
  "bootstrap_role": "admin",
  "raft": {
    "id": ${i},
    "cluster_id": "${CLUSTER_ID}",
    "voters": [1, 2, 3],
    "peer_bind": "0.0.0.0:7000",
    "peers": ${peers_json},
    "certificate": "/etc/spyd/tls/node-${i}.crt",
    "private_key": "/etc/spyd/tls/node-${i}.key",
    "client_ca": "/etc/spyd/tls/ca.crt",
    "bootstrap_digest": "${BOOTSTRAP_DIGEST}",
    "request_timeout_millis": 2000,
    "tick_millis": 50
  }
}
EOF
    chmod 644 "$WORKDIR/server-${i}.json"
done

echo "=== 4. Start 3-host Raft cluster on isolated bridge network ==="
docker network create --subnet "$SUBNET" "$NET_NAME" >/dev/null
for i in 1 2 3; do
    docker run -d --name "spyddb-raft-node-${i}-$$" \
        --network "$NET_NAME" --ip "${NODE_IP[$i]}" \
        -p "127.0.0.1:${NODE_PORT[$i]}:8080" \
        -v "spyddb-raft-vol-${i}-$$:/var/lib/spyd" \
        -v "$WORKDIR/tls:/etc/spyd/tls:ro" \
        -v "$WORKDIR/server-${i}.json:/etc/spyd/server.json:ro" \
        "$IMAGE" --config /etc/spyd/server.json >/dev/null
done

wait_ready() {
    local node="$1"
    for _ in $(seq 1 40); do
        if docker exec "spyddb-raft-node-${node}-$$" curl -fsS http://127.0.0.1:9090/readyz >/dev/null 2>&1; then
            return 0
        fi
        sleep 0.5
    done
    echo "node-${node} did not become ready" >&2
    docker logs "spyddb-raft-node-${node}-$$" --tail=30 >&2
    return 1
}

for i in 1 2 3; do
    wait_ready "$i"
done
echo "All 3 nodes ready."

http_query() {
    local node="$1"
    local sql="$2"
    local timeout="${3:-5}"
    curl -sS --max-time "$timeout" --cacert "$WORKDIR/tls/ca.crt" \
        -H "Authorization: Bearer ${TOKEN}" \
        -H "Content-Type: application/json" \
        -d "$(jq -nc --arg sql "$sql" '{sql:$sql}')" \
        -w "\n%{http_code}" \
        "https://127.0.0.1:${NODE_PORT[$node]}/v1/query" 2>&1 || echo -e "\n000"
}

find_leader() {
    local exclude="${1:-0}"
    local probe_id="$2"
    local deadline=$(( $(date +%s) + 30 ))
    while [[ $(date +%s) -lt $deadline ]]; do
        for i in 1 2 3; do
            if [[ "$i" == "$exclude" ]]; then continue; fi
            local resp code body
            resp="$(http_query "$i" "ha_probe | insert { id: ${probe_id}, owner: ${i} }" 4)"
            code="$(printf '%s\n' "$resp" | tail -n1)"
            if [[ "$code" == "200" ]]; then
                echo "$i"
                return 0
            fi
        done
        sleep 0.5
    done
    return 1
}

init_schema_and_find_leader() {
    local deadline=$(( $(date +%s) + 30 ))
    while [[ $(date +%s) -lt $deadline ]]; do
        for i in 1 2 3; do
            local resp code
            resp="$(http_query "$i" "create collection ha_probe { id: u64 primary, owner: u64 }" 4)"
            code="$(printf '%s\n' "$resp" | tail -n1)"
            if [[ "$code" == "200" ]]; then
                http_query "$i" "create collection ha_ledger { id: u64 primary, phase: text, val: u64 }" 5 >/dev/null
                echo "$i"
                return 0
            fi
        done
        sleep 0.5
    done
    return 1
}

write_batch() {
    local leader="$1"
    local start_id="$2"
    local end_id="$3"
    local phase="$4"
    for id in $(seq "$start_id" "$end_id"); do
        local resp code
        resp="$(http_query "$leader" "ha_ledger | insert { id: ${id}, phase: \"${phase}\", val: $((id * 10)) }" 8)"
        code="$(printf '%s\n' "$resp" | tail -n1)"
        if [[ "$code" != "200" ]]; then
            echo "write id=${id} on leader node-${leader} failed (HTTP ${code}): ${resp}" >&2
            return 1
        fi
    done
}

verify_leader_state() {
    local leader="$1"
    local expected_rows="$2"
    local label="$3"
    local deadline=$(( $(date +%s) + 30 ))
    while [[ $(date +%s) -lt $deadline ]]; do
        local resp code body
        resp="$(http_query "$leader" "ha_ledger | pick id, phase, val | sort id" 5)"
        code="$(printf '%s\n' "$resp" | tail -n1)"
        body="$(printf '%s\n' "$resp" | sed '$d')"
        if [[ "$code" == "200" ]]; then
            local out cnt sha
            out="$(python3 -c '
import hashlib, json, sys
data = json.loads(sys.stdin.read())
rows = data.get("rows", [])
h = hashlib.sha256()
for r in rows:
    h.update(f"{r[0]}|{r[1]}|{r[2]}\n".encode())
print(len(rows), h.hexdigest())
' <<<"$body" 2>/dev/null || echo "0 err")"
            cnt="$(awk '{print $1}' <<<"$out")"
            sha="$(awk '{print $2}' <<<"$out")"
            if [[ "$cnt" == "$expected_rows" ]]; then
                echo "VERIFIED LEADER node-${leader} [${label}]: rows=${expected_rows} sha256=${sha}"
                return 0
            fi
        fi
        sleep 0.5
    done
    echo "FAILED leader state check on node-${leader} [${label}]: expected ${expected_rows} rows" >&2
    return 1
}

verify_follower_fenced() {
    local leader="$1"
    for i in 1 2 3; do
        if [[ "$i" == "$leader" ]]; then continue; fi
        local resp code
        resp="$(http_query "$i" "ha_ledger | count" 4)"
        code="$(printf '%s\n' "$resp" | tail -n1)"
        if [[ "$code" == "200" ]]; then
            echo "STALE READ FAILURE: follower node-${i} answered linearizable read!" >&2
            return 1
        fi
    done
    echo "VERIFIED FOLLOWERS FENCED: non-leader nodes refused stale linearizable reads."
}

net_exec() {
    local node="$1"
    shift
    docker run --rm --net="container:spyddb-raft-node-${node}-$$" --cap-add=NET_ADMIN "$CHAOS_IMAGE" sh -c "$*"
}

echo "=== Phase 1: Automatic Raft leader election & baseline writes (50 rows) ==="
L1="$(init_schema_and_find_leader)"
echo "Initial elected leader: node-${L1}"
write_batch "$L1" 1 50 "baseline"
verify_leader_state "$L1" 50 "baseline"
verify_follower_fenced "$L1"

echo "=== Phase 2: Real iptables DROP blackhole on leader node-${L1} ==="
net_exec "$L1" "iptables -I INPUT -p tcp --dport 7000 -j DROP && iptables -I INPUT -p tcp --sport 7000 -j DROP && iptables -I OUTPUT -p tcp --dport 7000 -j DROP && iptables -I OUTPUT -p tcp --sport 7000 -j DROP && iptables -L -n"
echo "Applied iptables DROP blackhole on node-${L1} Raft port 7000."

# Verify isolated old leader CANNOT commit writes (split-brain fencing).
FENCE_RESP="$(http_query "$L1" 'ha_ledger | insert { id: 999001, phase: "fenced", val: 0 }' 5)"
FENCE_CODE="$(printf '%s\n' "$FENCE_RESP" | tail -n1)"
echo "Isolated old leader node-${L1} write attempt HTTP code: ${FENCE_CODE}"
if [[ "$FENCE_CODE" == "200" ]]; then
    echo "SPLIT-BRAIN FAILURE: isolated old leader accepted a write!" >&2
    exit 1
fi

L2="$(find_leader "$L1" 1001)"
echo "New leader elected during iptables blackhole: node-${L2}"
verify_leader_state "$L2" 50 "post-iptables-failover-pre-write"
write_batch "$L2" 51 100 "iptables-blackhole"
verify_leader_state "$L2" 100 "during-iptables-blackhole"

echo "Healing iptables blackhole on node-${L1}..."
net_exec "$L1" "iptables -F INPUT && iptables -F OUTPUT"
sleep 3

echo "=== Phase 3: Real tc netem 100% blackhole on leader node-${L2} ==="
TC_MODE="netem"
if ! net_exec "$L2" "tc qdisc replace dev eth0 root netem loss 100% && tc qdisc show dev eth0" 2>/dev/null; then
    echo "sch_netem unavailable in host kernel; falling back to iptables"
    TC_MODE="iptables-fallback"
    net_exec "$L2" "iptables -I INPUT -p tcp --dport 7000 -j DROP && iptables -I INPUT -p tcp --sport 7000 -j DROP && iptables -I OUTPUT -p tcp --dport 7000 -j DROP && iptables -I OUTPUT -p tcp --sport 7000 -j DROP"
fi
echo "Blackhole active on node-${L2} (mode=${TC_MODE})."

L3="$(find_leader "$L2" 1002)"
echo "New leader elected during tc blackhole: node-${L3}"
verify_leader_state "$L3" 100 "post-tc-failover-pre-write"
write_batch "$L3" 101 150 "tc-blackhole"
verify_leader_state "$L3" 150 "during-tc-blackhole"

echo "Healing tc blackhole on node-${L2}..."
if [[ "$TC_MODE" == "netem" ]]; then
    net_exec "$L2" "tc qdisc del dev eth0 root"
else
    net_exec "$L2" "iptables -F INPUT && iptables -F OUTPUT"
fi
sleep 3

echo "=== Phase 4: Hard kill -9 (SIGKILL) leader failover on node-${L3} ==="
docker kill --signal=SIGKILL "spyddb-raft-node-${L3}-$$" >/dev/null
echo "Sent SIGKILL to leader node-${L3}."

L4="$(find_leader "$L3" 1003)"
echo "New leader elected after SIGKILL: node-${L4}"
verify_leader_state "$L4" 150 "post-sigkill-failover-pre-write"
write_batch "$L4" 151 200 "after-sigkill"
verify_leader_state "$L4" 200 "after-sigkill"

echo "Restarting killed node-${L3}..."
docker start "spyddb-raft-node-${L3}-$$" >/dev/null
wait_ready "$L3"

# Deterministically prove the restarted node caught up all missed Raft entries:
# blackhole the third node so quorum {L4, L3} can only commit row 201 after L3
# finishes reconnecting and replaying entries 151..200.
OTHER=""
for i in 1 2 3; do
    if [[ "$i" != "$L4" && "$i" != "$L3" ]]; then
        OTHER="$i"
    fi
done
echo "Verifying rejoined node-${L3} quorum catch-up (temporarily isolating node-${OTHER})..."
net_exec "$OTHER" "iptables -I INPUT -p tcp --dport 7000 -j DROP && iptables -I INPUT -p tcp --sport 7000 -j DROP && iptables -I OUTPUT -p tcp --dport 7000 -j DROP && iptables -I OUTPUT -p tcp --sport 7000 -j DROP"
CATCHUP_OK=0
CATCHUP_DEADLINE=$(( $(date +%s) + 30 ))
while [[ $(date +%s) -lt $CATCHUP_DEADLINE ]]; do
    resp="$(http_query "$L4" 'ha_ledger | insert { id: 201, phase: "rejoin-quorum", val: 2010 }' 5)"
    code="$(printf '%s\n' "$resp" | tail -n1)"
    if [[ "$code" == "200" ]]; then
        CATCHUP_OK=1
        break
    fi
    sleep 0.5
done
net_exec "$OTHER" "iptables -F INPUT && iptables -F OUTPUT"
if [[ "$CATCHUP_OK" -ne 1 ]]; then
    echo "FAILED: restarted node-${L3} did not catch up and form quorum with node-${L4} within 30s" >&2
    exit 1
fi
verify_leader_state "$L4" 201 "post-rejoin-quorum"
# Allow node-${OTHER} to replicate the single catch-up entry (id=201) past any 2s io_timeout.
sleep 6

echo "=== Phase 5: Bit-for-bit durable state_digest verification across all 3 hosts ==="
for i in 1 2 3; do
    docker stop "spyddb-raft-node-${i}-$$" >/dev/null
done
declare -A FINAL_DIGEST=()
for i in 1 2 3; do
    FINAL_DIGEST[$i]="$(docker run --rm \
        -v "spyddb-raft-vol-${i}-$$:/var/lib/spyd" \
        -v "$WORKDIR/seed.json:/etc/spyd/seed.json:ro" \
        "$IMAGE" --config /etc/spyd/seed.json --print-bootstrap-digest | tail -n1 | tr -d '\r\n')"
    echo "  node-${i} durable state_digest=${FINAL_DIGEST[$i]}"
done
if [[ "${FINAL_DIGEST[1]}" != "${FINAL_DIGEST[2]}" || "${FINAL_DIGEST[2]}" != "${FINAL_DIGEST[3]}" ]]; then
    echo "DIVERGENCE FAILURE: 3 hosts have different durable state digests!" >&2
    for i in 1 2 3; do
        echo "--- logs node-${i} ---" >&2
        docker logs "spyddb-raft-node-${i}-$$" --tail=40 >&2 || true
    done
    exit 1
fi
echo "ALL 3 HOSTS BIT-FOR-BIT CONVERGED: state_digest=${FINAL_DIGEST[1]}"

echo "RAFT_HA_CHAOS_DRILL_PASSED"
