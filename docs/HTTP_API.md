# HTTP query API

`spyd-server` exposes an authenticated HTTP/1.1 query surface in addition to
SpydWire. It exists so that every language, browser, and shell can run a
statement without a SpydWire client, and so that operational tooling can
correlate a request with a query identifier and a cancellation token.

The endpoint is **not** a SQL compatibility layer: the body carries SpydQL,
and the values are the same tagged JSON values documented in
[PROTOCOL.md](./PROTOCOL.md#values). The machine-readable contract is
[openapi.yaml](./openapi.yaml).

## Listener

The listener is configured with `http_bind`:

```json
{
  "http_bind": "0.0.0.0:8080"
}
```

- It is separate from the SpydWire listener (`bind_address`/`port`) and from
  the operational listener (`metrics_bind`).
- It reuses the server's TLS certificate, private key, and optional mTLS
  client CA.
- A non-loopback `http_bind` without TLS is refused, at configuration load
  and again at bind time.
- `environment: "production"` applies the engine's full security gate; the
  HTTP listener is never a way to bypass it.

## Authentication

Every request except `GET /v1/health` needs a bearer token from the server's
`tokens` table:

```http
Authorization: Bearer <token>
```

The token selects the user, roles, tenant, and ABAC attributes; those are the
same session identity that SpydWire uses. A bearer token is compared in
constant time and is never logged. Authentication failures are counted per
peer address and throttled by `auth_failure_limit` within
`auth_failure_window`; a successful authentication does not clear a live
failure window.

The tenant of the credential is authoritative. A request cannot select or
override a tenant with a header.

## Database selection

Every authenticated request may select a database with:

```http
X-Spyd-Database: analytics
```

When the header is absent, the server's default database is used. An unknown
name returns `404` with the error code `database_not_found`. The selected
database supplies the catalog, roles, row policies, masks, search path, and
`current_database()`; the credential's tenant still comes only from the token.

A prepared statement is bound to the database that prepared it. Executing or
closing it with a different `X-Spyd-Database` value reports that the statement
does not exist. Database DDL (`CREATE DATABASE`/`DROP DATABASE`) is available
through the PostgreSQL wire listener, not this HTTP query surface.

## Endpoints

### `GET /v1/health`

Unauthenticated. Returns `200` while the server is serving and `503` while it
drains or when the storage engine has failed. It exposes liveness, readiness,
storage state, and the server version only.

```json
{"status":"ok","draining":false,"storage":"ok","version":"0.1.0"}
```

### `POST /v1/query`

Runs one statement for the authenticated session.

```http
POST /v1/query
Authorization: Bearer <token>
Content-Type: application/json

{"sql":"items | where id == $1 | pick id, value","parameters":[{"U64":2}]}
```

`sql` is required. `parameters` is a positional array of tagged values and
may be omitted. `query_id` may also be omitted; when set, it must be positive
and must not collide with a running statement, and it is the identifier that
`POST /v1/cancel/{query_id}` uses. A client that chooses the identifier can
cancel a statement it started while the response is still pending. Unknown
members are refused, so a typo cannot be silently ignored.

Success is `200`:

```json
{
  "query_id": 17,
  "columns": [{"name":"id","data_type":"U64"},{"name":"value","data_type":"I64"}],
  "rows": [[{"U64":2},{"I64":20}]],
  "affected": 0,
  "message": null,
  "elapsed_ms": 1
}
```

The response headers include `X-Spyd-Query-Id` and `X-Request-Id`. A client
may supply `X-Request-Id`; it is echoed only when it is 1–64 characters of
`A-Z`, `a-z`, `0-9`, `.`, `_`, or `-`. Otherwise the server generates one.

A write with `returning` returns its rows and the columns of those rows. The
statement is committed before the response is encoded; if
the response exceeds `http_max_response_bytes`, the error reports that the
result could not be returned, not that the write was rolled back.

### `POST /v1/prepare`

Parses and analyzes one SpydQL statement for the authenticated session and
returns a handle for repeated execution.

```http
POST /v1/prepare
Authorization: Bearer <token>
Content-Type: application/json

{"sql":"items | where id == $1 | pick id, value"}
```

```json
{
  "statement_id": 7823465193028471291,
  "read_only": true,
  "parameters": {"positional":1,"named":[],"types":[null]},
  "columns": [{"name":"id","data_type":"U64"},{"name":"value","data_type":"I64"}]
}
```

`statement_id` is a positive 63-bit number. A `read_only` statement keeps its
analyzed plan. A write or DDL statement keeps its parsed syntax and is
re-analyzed at execution, so a schema change cannot leave a write using a
stale collection.

A prepared plan embeds the row policies, masks, and ABAC values compiled for
one security context. It is valid only while:

- the catalog generation is unchanged (any committed schema, role, grant, or
  policy change bumps it), and
- the session security fingerprint is unchanged (user, user id, roles, tenant,
  and ABAC attributes).

Every execution authorizes again against the current catalog. A plan is never
shared across tenants or sessions. This matters: a stale cached plan that
keeps an older row policy is a data-leak class of bug.

The cache is in memory, bounded to 2,048 statements and an estimated 64 MiB
overall (8 MiB per owner), evicted least-recently-used, and expires entries
after 30 minutes. It does not survive a restart. An evicted, restarted,
expired, or catalog-stale identifier returns `404 statement_not_found` or
`409 statement_expired`; the client should prepare the text again.

### `POST /v1/execute`

Runs a prepared statement; the response is exactly the `/v1/query` response.

```json
{"statement_id":7823465193028471291,"parameters":[{"U64":2}]}
```

`query_id` is optional and has the same client-chosen cancellation semantics
as `/v1/query`. A prepared read may be retried after a transport failure with
a fresh `query_id`; a prepared write must not be retried unless it is
idempotent. When the statement expires, prepare it again.

### `DELETE /v1/prepared/{statement_id}`

Closes a prepared statement owned by the same user and tenant.

```json
{"closed":true}
```

A missing statement, or one owned by another credential, returns `404`; this
does not reveal whether the identifier exists.

### `POST /v1/cancel/{query_id}`

Requests cancellation of a running statement. The query must belong to the
same credential (user and tenant); another credential receives `404`, which
also avoids revealing whether the identifier exists.

```json
{"query_id":17,"cancelled":true}
```

Cancellation is cooperative: it takes effect at the next cancellation point
of the executor, and a statement that has already finished returns `404`.
Operator-side `ServerHandle::cancel` remains available for both transports.

### `OPTIONS`

CORS preflight, only when `http_cors_origins` is non-empty. Allowed origins
are exact matches such as `https://app.example` or `*`. The preflight returns
`204` with:

- `Access-Control-Allow-Origin`
- `Access-Control-Allow-Methods: GET, POST, DELETE, OPTIONS`
- `Access-Control-Allow-Headers: authorization, content-type, x-request-id`
- `Access-Control-Max-Age: 600`

An origin that is not allowed receives `403`. Responses to allowed origins
carry `Access-Control-Allow-Origin` and `Vary: Origin`. Bearer tokens are
used, not cookies, so no credentials mode is required.

## Online administration

These endpoints run against the live server. Each needs the manage privilege
on the database it targets (select it with `x-spyd-database`). No request
names a filesystem path: backups and WAL archives are entries of the
configured `backup_root`, and storage key files are entries of `key_root`,
each named by one file-name component (letters, digits, `.`, `_`, `-`, not
starting with `.`). An endpoint whose root is not configured answers
`409 not_configured`.

| Method and path | Body | Does |
|---|---|---|
| `GET /v1/admin/databases` | | Lists the databases the server serves, marking the default. |
| `POST /v1/admin/databases` | `{"name"}` | Creates a database; its roles are copied from the database the request runs against. |
| `DELETE /v1/admin/databases/{name}` | | Drops a database and its files. The default database and a database in use are refused. |
| `GET /v1/admin/backups` | | Lists base backups (with their `backup.json`) and WAL archives (with their `wal.json`) in `backup_root`. |
| `POST /v1/admin/backups` | `{"name"}` | Takes an online base backup into `backup_root/<name>`. An existing name is `409`. |
| `POST /v1/admin/backups/verify` | `{"name"}` | Opens a temporary copy read-only and decodes every row and segment; answers the sequence, time and row count. |
| `POST /v1/admin/wal/archive` | `{"name"}` | Copies a consistent prefix of the live log into a new `backup_root/<name>` and returns `last_lsn`. An existing name returns `409`, including an empty directory. |
| `POST /v1/admin/restore` | `{"backup", "wal_archive"?, "lsn"? , "time_us"?, "database"}` | Restores into a **new** database and serves it under `database`. With `wal_archive`, rolls the backup forward to exactly `lsn`; without, restores the backup's history to `lsn` or `time_us`. A name that exists is `409`; it never overwrites a live database. |
| `GET /v1/admin/audit/verify` | | Verifies the hash-chained audit log read-only: the manifest, every sealed segment, every join, and the active segment. `200 {"verified": true, "chain": {...}}`, or `409 {"verified": false}` with the break. |
| `POST /v1/admin/keys/column/rotate` | | A new column-encryption key; every encrypted value is re-encrypted under it online. |
| `POST /v1/admin/keys/column/retire` | | Drops column keys after proving no stored value needs them. |
| `POST /v1/admin/keys/storage/rotate` | `{"key_file"}` | Re-encrypts every page under `key_root/<key_file>` online. Before the next restart, set `storage.encryption_key_path` to the new key and keep the old one in `storage.encryption_old_key_paths`. |
| `POST /v1/admin/keys/storage/retire` | | Checkpoints, then drops old storage keys after proving no page or log record needs them. It is refused while the active log segment still holds records written under the old key; retry after the log rolls over. |

Backup and key entry names cannot be symbolic links. A restore reserves its
destination name until completion. Other databases remain available while the
restore copies files and replays the WAL. If the process dies mid-restore,
the leftover destination stays unavailable. Its sibling `.<name>.restoring`
marker prevents the server from opening it until the partial directory and
marker are reviewed and removed. Backup and WAL archive requests
reserve new directories atomically and remove their partial output on failure.

A base backup of a Raft-replicated database runs on the group leader; a
follower refuses it. The leader passes a quorum read barrier, which proves
every acknowledged write is applied there. It then copies the application
state at one Raft index, while committed entries wait to apply. The node's
Raft log, hard state and cluster binding are left out, so the backup restores
as a standalone database. `backup.json` records the index as
`consensus_index`. A group member refuses to archive its WAL: that log holds
the node's Raft entries, and its positions don't match a cluster backup. So
point-in-time restore past a base backup is for standalone databases.

## Errors

Every error is JSON with a stable code:

```json
{
  "error": {"code":"permission_denied","message":"permission denied"},
  "request_id": "req-...",
  "query_id": 17
}
```

| Status | Code | Meaning |
|---|---|---|
| 400 | `invalid_json` / `invalid_request` / `query_error` | The body or the statement is invalid. |
| 401 | `authentication_failed` | Missing or wrong bearer token. |
| 403 | `permission_denied` | The session lacks the privilege or the row policy denies it. |
| 404 | `not_found` / `statement_not_found` | No route, no running query, or no prepared statement owned by this credential. |
| 405 | `method_not_allowed` | The route exists with another method; `Allow` is set. |
| 408 | `cancelled` | The statement was cancelled. |
| 409 | `serialization_conflict` / `transaction_conflict` / `statement_expired` | Retry or reprepare. |
| 413 | `body_too_large` / `statement_too_large` / `response_too_large` | A configured bound was exceeded. |
| 415 | `unsupported_media_type` | The body is not `application/json`. |
| 417 | `unsupported_expectation` | Only `Expect: 100-continue` is supported. |
| 429 | `resource_limited` / `tenant_query_limit` / `too_many_attempts` | Retry after backoff. |
| 431 | `headers_too_large` | The header block exceeds its bound. |
| 500 | `internal_error` | The statement failed for a reason the server does not expose. |
| 501 | `unsupported_transfer_encoding` | Send `Content-Length`; chunked requests are refused. |
| 503 | `draining` / `store_locked` | The server is not accepting work. |
| 505 | `unsupported_version` | `HTTP/1.0` and `HTTP/1.1` only. |
| 507 | `insufficient_storage` | The store or the filesystem is full. |

5xx responses deliberately do not echo the internal error text; the full
error is logged with the request and query identifiers.

## Limits

| Setting or constant | Default | Bound |
|---|---|---|
| `http_max_body_bytes` | 8 MiB | 64 MiB |
| `http_max_response_bytes` | 32 MiB | 256 MiB |
| `http_request_timeout_secs` | 15 s | 1–3600 s |
| one statement | — | 1 MiB |
| request line | — | 8 KiB |
| header block | — | 16 KiB, at most 100 headers |
| requests per connection | — | 65,536 |
| prepared statements | — | 2,048 total; 128 per owner; 64 MiB total / 8 MiB per owner (estimated); 30-minute TTL |
| prepared identifier | — | positive 63-bit number |
| query execution | engine limits | per-tenant memory, time, and rows |
| concurrent connections | `max_connections` | shared with SpydWire |

`http_request_timeout_secs` is a **total** budget for reading one request and
writing its response. The socket poll interval is 250 ms, and the parser
retries within the budget, so an incomplete or slow request cannot hold a
connection thread past the deadline. An idle keep-alive connection is closed
when the same budget expires.

The HTTP listener shares `max_connections`, the tenant active-query quota,
the engine's per-tenant limits, the audit log, and the query latency histogram
with SpydWire. The prepared-plan cache belongs to the HTTP listener;
SpydWire has no prepare message yet.

The HTTP prepare/execute surface binds positional `$1`, `$2`, … values. Named
SpydQL parameters are available to the embedded Rust API; they are not
exposed by this HTTP contract.

## Framing rules

The parser is strict on purpose:

- CRLF line endings only.
- `HTTP/1.0` and `HTTP/1.1` only.
- `Host` is required for `HTTP/1.1`.
- `Transfer-Encoding` is refused (`501`); a body needs `Content-Length`.
- A duplicate `Content-Length` is refused.
- `Content-Length` must be decimal digits only.
- Folded headers are refused.
- `GET`, `HEAD`, `DELETE`, and `OPTIONS` must not carry a body.
- `Expect: 100-continue` is answered with `100 Continue` before the body is
  read.
- Responses are `Connection: keep-alive` unless the client asked to close or
  the connection reached its request cap.

## Metrics

The operational listener exposes the existing counters plus:

- `spyd_http_requests_total`
- `spyd_http_requests_failed_total`
- `spyd_prepared_created_total`
- `spyd_prepared_hits_total`
- `spyd_prepared_expired_total`
- `spyd_prepared_missed_total`

HTTP statements also advance `spyd_queries_total`,
`spyd_queries_failed_total`, `spyd_queries_cancelled_total`, and
`spyd_query_latency_seconds`.

## Operational notes

- **No streaming yet.** A result is materialized by the executor before it is
  encoded, so a large result is bounded by `max_result_rows` and
  `http_max_response_bytes`, not by a stream.
- **Drain stops the listener first.** In-flight requests finish; new
  connections are refused. A keep-alive connection is closed after its
  current response while draining.
- **Audit is the engine's.** Statements run through `Database::execute_as`, so
  the hash-chained audit log applies exactly as it does to SpydWire. Write
  and DDL records are synchronized before the response; read records are
  appended asynchronously and synchronized at least once per second. See
  [OPERATIONS.md](./OPERATIONS.md#audit-log).
- **Client retries.** A client may retry a read after a transport failure, a
  truncated body, `429`/`503`, or a retryable engine error; use a fresh
  `query_id` for each attempt, because the lost attempt may still be running.
  Never retry a write unless it is idempotent: a lost response does not prove
  the write rolled back. The listener closes a keep-alive connection after
  65,536 requests and marks that final response `Connection: close`.
- **TLS terminates in the server.** The listener speaks HTTP directly over
  the same rustls configuration as SpydWire; a TLS-terminating proxy is
  optional, not required.

## Examples

```sh
# Health, no credentials.
curl --cacert docker/tls/ca.crt https://localhost:8080/v1/health

# One statement with a bound parameter.
curl --cacert docker/tls/ca.crt https://localhost:8080/v1/query \
  -H 'Authorization: Bearer replace-this-token-from-a-secret-manager' \
  -H 'Content-Type: application/json' \
  -d '{"sql":"system | stats wal"}'

# Insert and return the written rows.
curl --cacert docker/tls/ca.crt https://localhost:8080/v1/query \
  -H 'Authorization: Bearer replace-this-token-from-a-secret-manager' \
  -H 'Content-Type: application/json' \
  -d '{"sql":"items | insert { id: 1, value: 10 } | returning id, value"}'
```
