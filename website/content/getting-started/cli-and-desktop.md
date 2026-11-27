# `spyd` CLI & SpydStudio Desktop App

In addition to the [Embedded Web Studio](/docs/studio) built directly into `spyd-server` at `/studio`, SpydDB provides two standalone client tools: **`spyd`** (a full-featured terminal CLI and interactive REPL) and **`spyd-studio`** (a native desktop workbench).

---

## 1. The `spyd` Command-Line Interface

`spyd` speaks all SpydDB protocols transparently—`spydwire://`, `spydwires://` (TLS), `http(s)://`, `grpc(s)://`, and local `embedded:<dir>` directories—with persistent connection profiles, SCRAM/password/token authentication, mTLS, and scriptable output formats.

### Global Targets, Profiles & Formats

```bash
# Run an interactive SpydQL / SQL shell against default profile or URL
spyd --url spydwire://127.0.0.1:5433 --token "$SPYD_TOKEN" shell

# Execute one statement and render as NDJSON / CSV / YAML / Table / Expanded / JSON
spyd --url https://db.internal:8080 --ca tls/ca.crt \
  sql "orders | sort created_at desc | take 20" -o ndjson

# Open an offline embedded database directory directly without a running server
spyd --url embedded:/var/lib/spyddb/data sql "orders | count"
```

| Flag / Env Var | Purpose |
| --- | --- |
| `-P`, `--profile` / `SPYD_PROFILE` | Select saved connection profile (`spyd config list/set/use/delete`) |
| `--url` / `SPYD_URL` | Target endpoint (`spydwire://`, `spydwires://`, `http(s)://`, `grpc(s)://`, `embedded:<dir>`) |
| `--http` / `SPYD_HTTP_URL` | HTTP API endpoint used for admin, search, cancel, backup, and APM subcommands |
| `-d`, `--database` / `SPYD_DATABASE` | Target database name |
| `--token` / `SPYD_TOKEN`, `-U`/`--user`, `--auth` | Bearer token or SCRAM/password authentication (`spyd login --password-env VAR` caches HTTP sessions; `spyd logout` revokes) |
| `--ca`, `--server-name`, `--cert`, `--key` | TLS CA verification and mutual TLS (mTLS) client credentials (`SPYD_CA`, `SPYD_CERT`, `SPYD_KEY`) |
| `-o`, `--output` / `SPYD_OUTPUT` | Output format: `table` (default), `expanded`, `json`, `ndjson`, `csv`, `tsv`, `yaml` (`--no-header`) |

### Scripting, Exports & Operational Subcommands

`spyd sql` executes inline queries, parameterized `-p <JSON>` bindings (`$1`, `$2`, ...), `--file <script.spydql>`, `--continue-on-error`, `--single-transaction`, and `--timing`:

```bash
# Parameterized query from file + CSV gzipped stream export
spyd sql -f report.spydql -p '"acme"' -p '100' --timing
spyd export "events | where created_at >= now() - 7d" --to weekly.ndjson.gz --gzip --overwrite
```

Every server REST API maps directly to typed subcommands (and `spyd api <METHOD> <PATH>` reaches any route raw):

| Subcommand Group | Capabilities Covered |
| --- | --- |
| `spyd health` / `whoami` / `stats` / `catalog [name]` | Health check, identity inspection, WAL/buffer-pool/storage stats, catalog browser |
| `spyd query active` / `cancel <query_id>` | List running queries and cancel a query ID online |
| `spyd search` / `suggest` | Cross-collection BM25 search and prefix autocomplete |
| `spyd db list \| create \| drop` | Logical database lifecycle management |
| `spyd backup list \| create \| verify \| archive-wal \| restore` | Online base backups, verification, WAL archiving, and PITR restore (`--into <db>`) |
| `spyd keys rotate-column \| retire-column \| rotate-storage <file> \| retire-storage` | Zero-downtime online encryption key rotation |
| `spyd audit verify` | Verify cryptographic SHA-256 hash chain integrity of the audit log |
| `spyd cluster ...` | `topology`, `node add/remove`, `shard create/split`, `insert`, `query`, `raft list/add-voter/remove-voter`, `tx`, `link`, `ccr`, `dr`, `catalog` |
| `spyd replication ...` | Primary/standby streaming status, member registration, and fencing |
| `spyd alerts ...` & `spyd slo ...` | Notification channels (webhook, Slack, PagerDuty), threshold/burn-rate rules, evaluate/events, SLO management |
| `spyd apm ...` & `spyd otlp ...` | Inspect APM services/traces, configure sampling/synthetics, or push OTLP JSON/protobuf payloads (`traces`, `metrics`, `logs`, `profiles`, `rum`) |
| `spyd config ...` & `spyd completions <shell>` | Connection profile manager (never persists secrets) and shell completions |

### CLI Exit Codes

| Code | Meaning | Code | Meaning |
| --- | --- | --- | --- |
| `0` | Success | `4` | Resource or profile not found |
| `1` | Server or query execution error | `5` | Connection or TLS failure |
| `2` | CLI usage / invalid flag syntax | `130` | Interrupted (`SIGINT`) |
| `3` | Authentication failure | | |

---

## 2. Native Desktop Workbench (`spyd-studio`)

For local development and air-gapped administration without a browser, `spyd-studio` delivers a fast native GUI desktop client connecting both to **remote `spyd-server` instances** and **local embedded sandbox directories**.

### Launching & Flags

```bash
# Standard launch
spyd-studio

# Boot immediately into a seeded Local Sandbox demo environment
spyd-studio --demo

# Open straight to the Live Telemetry Dashboard
spyd-studio --telemetry

# Automated screenshot capture after initialization
spyd-studio --demo --screenshot /tmp/studio.png
```

### Workspaces & Capabilities

1. **Multi-Tab Query Workbench:** Run SpydQL or SQL with live execution timings, cost/plan inspection (`EXPLAIN` & `EXPLAIN ANALYZE`), cancellation of active statements, command history, and one-click export (`CSV`, `JSON`, `NDJSON`).
2. **Collection Wizard & Schema Browser:** Visually scaffold typed collections, constraints, partitions, and indexes alongside saved sample snippets (`Alt`/`Ctrl` command palette).
3. **Live Engine Telemetry Dashboard (6 sub-tabs):** Real-time sparklines for buffer-pool hit ratio, MemTable fill, WAL LSN progression, and active query volume across `Overview`, `ActiveQueries`, `PageAccess` (hot/cold page heat), `Streaming`, `Collations`, and `StorageOps` (one-click checkpoint & online backup prompts).
4. **Connection Profiles:** Save dev/staging/prod profiles locally and switch between Light and Dark themes cleanly.
