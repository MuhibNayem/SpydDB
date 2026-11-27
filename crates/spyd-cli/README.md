# spyd — the SpydDB command line

`spyd` (also installed as `spyd-cli`) runs statements, opens an interactive
shell, and reaches every server API: databases, the catalog, search, backups
and point-in-time restore, the audit chain, key rotation, sharding and Raft
groups, distributed transactions, cross-cluster replication and disaster
recovery, primary/standby replication, alerts and SLOs, APM, and OTLP ingest.

```sh
cargo build -p spyd-cli          # builds target/debug/spyd and target/debug/spyd-cli
spyd --help                      # every command
spyd completions bash > /etc/bash_completion.d/spyd   # also zsh, fish, powershell, elvish
```

## Connecting

A **target** is where statements run; the **HTTP API** serves everything else.

| Target | URL |
|---|---|
| SpydWire | `spydwire://host:5433`, or `spydwires://host:5433` with TLS |
| HTTP | `http://host:8080`, `https://host:8443` |
| gRPC | `grpc://host:50051`, `grpcs://host:50051` (needs `--ca`) |
| Embedded | `embedded:/path/to/data` (opens the directory in-process as the system session) |

| Setting | Flag | Environment |
|---|---|---|
| Target | `--url` | `SPYD_URL` |
| HTTP API | `--http` | `SPYD_HTTP_URL` |
| Database | `-d`, `--database` | `SPYD_DATABASE` |
| Token or JWT | `--token` | `SPYD_TOKEN` (preferred: arguments are visible to other users) |
| User | `-U`, `--user` | `SPYD_USER` |
| Password | prompt | `SPYD_PASSWORD` |
| Authentication | `--auth token\|scram\|password\|session` | `SPYD_AUTH` |
| TLS CA | `--ca` (system trust store when absent) | `SPYD_CA` |
| Certificate name | `--server-name` | `SPYD_SERVER_NAME` |
| Mutual TLS | `--cert`, `--key` | `SPYD_CERT`, `SPYD_KEY` |
| Output | `-o table\|expanded\|json\|ndjson\|csv\|tsv\|yaml` | `SPYD_OUTPUT` |

Authentication:

- **Token / JWT** — a configured token, a minted session token, or a federated JWT.
- **SCRAM-SHA-256** (SpydWire) — `--user alice --auth scram`; the password never
  crosses the wire, and the server's final signature is checked, so a server
  that does not hold the verifier is detected.
- **Password** (SpydWire) — checked by the server (local, LDAP/AD); use it over TLS.
- **Session** — `spyd login --user alice` exchanges a password for a session
  token at `/v1/auth/login` and caches it (0600) for its lifetime; later
  commands, over any target, use it. `spyd logout` revokes and forgets it.

TLS always verifies the server; there is no option to skip verification.

### Profiles

Named contexts live in `~/.config/spyddb/config.toml` (or `$SPYD_CONFIG`). A
flag wins over its environment variable, which wins over the profile. A
profile never stores a secret: it names the environment variable that holds
one.

```toml
current = "prod"

[profiles.prod]
url = "spydwires://db.internal:5433"
http = "https://db.internal:8443"
database = "orders"
auth = "scram"
user = "alice"
password_env = "PROD_DB_PASSWORD"
ca = "/etc/spyddb/ca.pem"
server_name = "db.internal"
cert = "/etc/spyddb/alice.crt"
key = "/etc/spyddb/alice.key"
output = "table"
```

```sh
spyd --url spydwire://localhost:5433 --http http://localhost:8080 config set dev
spyd config list            # * marks the current profile
spyd config use prod
spyd -P dev sql "items | count"
```

## Statements

```sh
spyd sql "orders | where total > \$1 | sort total desc | take 10" -p 100
spyd sql -f migrate.spyd --single-transaction
spyd sql "select count(*) from orders" -o json
echo "orders | count;" | spyd -o tsv --no-header
```

Statements are separated by `;`. A `;` inside quotes, comments, `$$` bodies,
or brackets does not split a statement. Parameters are JSON (`-p 42`,
`-p '"text"'`, `-p null`). `--continue-on-error` runs past a failure;
`--single-transaction` wraps everything in one SpydWire transaction.

## The shell

`spyd shell` (or `spyd` with no command on a terminal) offers line editing,
persistent history (`~/.local/state/spyddb/history`, private; lines that
mention a password, secret, or token are not kept), completion of keywords,
meta-commands, collection, field, role, and stream names, and statements that
continue over lines until they are complete.

| Command | Does |
|---|---|
| `\dt`, `\dv`, `\di`, `\du`, `\ds` | collections, views, indexes, roles, streams |
| `\d NAME` | describe a collection (fields, then indexes), view, or role |
| `\l`, `\c NAME` | list databases, switch database |
| `\x [on\|off]`, `\format FORMAT` | expanded output, output format |
| `\timing [on\|off]` | execution time per statement |
| `\o [FILE]`, `\i FILE` | send results to a file, run a file |
| `\begin`, `\commit`, `\rollback` | an explicit transaction (SpydWire) |
| `\conninfo`, `\refresh`, `\history`, `\?`, `\q` | connection, reload names, history file, help, quit |

The catalog commands (`\dt`, `\d`, `\du`, ...) and name completion read the
catalog over the session's own connection: SpydWire's `Catalog` message,
gRPC's `Catalog` call, the HTTP API's `/v1/catalog`, or the embedded store.
`\l` (list databases) uses the HTTP API.

Long results go through `$PAGER` (default `less -FRX`); `--no-pager` turns it
off. **Ctrl-C** cancels the running statement on every server target; at the
prompt it clears the line. Each statement runs under a random request id. On
HTTP and gRPC the shell then calls `/v1/cancel/{id}` or `Cancel`; on SpydWire
it opens a second connection with the same credential and sends `Cancel`
there. The server stops a statement only for the user and tenant that started
it. An embedded target runs in-process, and Ctrl-C stops it there too.

## Administration

Every command below uses the HTTP API (`--http`, or a profile's `http`).

```sh
spyd health | whoami | stats
spyd db list | create NAME | drop NAME --yes
spyd catalog [NAME]
spyd query active | cancel QUERY_ID
spyd search "raft consensus" -c notes --boost title=2 --take 10
spyd suggest ras -c notes
spyd export "orders | where year == 2026" --to orders.csv.gz --gzip
spyd backup list | create NAME | verify NAME | archive-wal NAME
spyd backup restore base-1 --wal wal-1 --lsn 4182 --into orders_restored
spyd audit verify
spyd keys rotate-column | retire-column | rotate-storage KEY_FILE | retire-storage
spyd cluster topology | catalog | schema COLLECTION
spyd cluster node add NODE URL [--member URL ...] [--token-env VAR] | node remove NODE
spyd cluster shard create orders --key tenant_id --count 4 --node a --node b
spyd cluster shard split orders 0 --at 1000 --to b | shard rebalance orders 1 --to a
spyd cluster raft list | add-voter G N | remove-voter G N | transfer G N | campaign G
spyd cluster insert orders --rows @rows.json [--atomic] | query "orders | count"
spyd cluster tx run --body @tx.json | tx recover
spyd cluster link add east --seed https://east:8443 --token-env EAST_TOKEN
spyd cluster ccr list | create NAME --link east --remote orders --local orders | sync | conflicts
spyd cluster dr drill --link east | failover --link east | failback --link east
spyd replication status | follow URL | fence EPOCH | promote | renew-lease --lease-ttl-ms 10000
spyd alerts channel list | create NAME --kind slack --url URL | test ID | delete ID
spyd alerts rule list | create NAME --kind spydql_threshold --query Q --threshold 5 | silence ID --secs 600
spyd alerts evaluate | events
spyd slo list | create NAME --service api --sli availability --objective 99.9 | delete ID
spyd apm services | traces [TRACE_ID] | service-map | errors | error-status GROUP resolved
spyd apm profiles | rum | sampling show | sampling set --body @policy.json | bootstrap
spyd apm synthetics list | create NAME --target https://... | run [ID] | delete ID
spyd otlp traces spans.json [--protobuf]       # also metrics, logs, profiles, rum
spyd api GET /v1/stats                         # any endpoint, with --body for a request
```

Create commands take typed flags for the common fields and `--body` (inline
JSON, `@file`, or `-`) for the whole request.

## Exit codes

| Code | Meaning |
|---|---|
| 0 | success |
| 1 | the server refused or failed the request |
| 2 | usage: a bad flag, argument, or input |
| 3 | authentication failed or a privilege is missing |
| 4 | the named object does not exist |
| 5 | the server could not be reached, or TLS failed |
| 130 | interrupted |

## The original flags

The flag interface still works unchanged, for existing scripts:
`spyd-cli --query ...`, `--embedded --data DIR`, `--dump/--restore`,
`--dump-sql/--restore-sql`, `--export ...`, `--rotate-keyring`,
`--retire-old-keys`, `--rotate-storage`, `--retire-storage-keys`,
`--rebuild-to`, and `-i`. It is used whenever the arguments are only those
flags; `spyd-cli --help` without a subcommand shows the new interface.
