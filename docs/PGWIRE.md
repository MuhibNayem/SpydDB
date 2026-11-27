# PostgreSQL wire compatibility

SpydDB exposes a PostgreSQL wire v3 listener for standard clients. This is a
compatibility layer over the SpydQL engine, not a claim that SpydDB is a
drop-in PostgreSQL replacement.

## Start it

Set `pgwire_bind` in the server JSON:

```json
{
  "pgwire_bind": "127.0.0.1:5432",
  "copy_directory": "/var/lib/spyd/copy",
  "tls": { "certificate": "/etc/spyd/tls/server.crt", "private_key": "/etc/spyd/tls/server.key" }
}
```

The PostgreSQL password is a configured token, or the password for a configured
SCRAM credential. The engine session is selected from the matching identity,
so roles, tenant, row policies, masks, audit, quotas, and prepared statements
are enforced by the engine.

Non-loopback plaintext is refused. Use TLS; `SSLRequest` is answered with `S`
and the existing server certificate. SCRAM-SHA-256 is advertised when a SCRAM
credential exists for the user, with cleartext token auth as the token fallback.

## Supported in this slice

- startup, `SSLRequest`, parameter status, backend key data, ready state;
- the startup `database` parameter selects a configured database; an unknown
  name returns SQLSTATE `3D000`, and `current_database()` reports the selection;
- `CREATE DATABASE name` and `DROP DATABASE [IF EXISTS] name` create and remove
  a database directory; a new database inherits the creating database's roles,
  the default database cannot be dropped, and a database with a live connection
  cannot be dropped;
- cleartext password and SCRAM-SHA-256 authentication;
- simple query and extended Parse/Bind/Describe/Execute/Sync/Close/Flush;
- text parameter and result formats, common binary integer/boolean/float/date/
  timestamp parameters;
- `SELECT` with projection, `WHERE`, `GROUP BY`, `HAVING`, `ORDER BY`, `LIMIT`,
  `OFFSET`, `DISTINCT`, and `JOIN` translation;
- `INSERT`, `UPDATE`, `DELETE`, `RETURNING`, `CREATE/DROP TABLE`,
  `CREATE [UNIQUE] INDEX`, `ALTER TABLE ADD COLUMN`;
- simple-query `COPY table [(columns)] TO STDOUT`,
  `COPY (query) TO STDOUT`, `COPY table [(columns)] TO 'relative-file'`,
  `COPY table [(columns)] FROM STDIN`, and
  `COPY table [(columns)] FROM 'relative-file'` with `FORMAT csv` or
  `FORMAT json`, optional CSV `HEADER`; file targets are confined to
  `copy_directory`, and absolute paths, `.`/`..`, and symlinks are refused;
- simple-query and extended-query result streaming outside an explicit
  transaction: rows are written as the executor produces them instead of being
  collected first, with text and binary result formats supported;
- extended-query `Execute` row limits: an autocommit portal returns
  `PortalSuspended` and resumes on the next `Execute`;
- transaction-scoped SQL cursors: `DECLARE name CURSOR FOR SELECT ...`,
  forward `FETCH [count | NEXT | ALL] FROM name`, and `CLOSE name | ALL`;
  backward and absolute fetches are refused;
- simple-query `LISTEN channel`, `UNLISTEN channel | *`, and
  `NOTIFY channel [, 'payload']`; notifications are delivered to listening
  connections before their next command response, and idle listeners are woken
  by a short poll without waiting for a command; `NOTIFY` inside a transaction
  waits for commit;
- real engine `BEGIN`/`COMMIT`/`ROLLBACK` transactions across wire messages;
- serialization conflicts in an explicit transaction return SQLSTATE `40001`;
  autocommit statements retry their bounded conflict budget internally;
- explicit isolation levels through `BEGIN`/`START TRANSACTION`,
  `SET TRANSACTION`, and `SET SESSION CHARACTERISTICS`, with `SHOW` and
  `current_setting` reporting; the engine backs every requested level with its
  snapshot plus SSI guarantee, and read-only transactions are refused;
- `SET`, `SHOW`, `SAVEPOINT`/`RELEASE`/`ROLLBACK TO`, `CREATE SCHEMA`, and
  common extension probes;
- parameter-aware virtual `pg_class`, `pg_namespace`, `pg_attribute`,
  `pg_constraint`, `pg_index`, and `pg_type` results used by SQLAlchemy and
  psycopg introspection.

## Not yet compatible

This is a working compatibility slice, not full PostgreSQL parity:

- no `COPY (query) FROM`, arrays, full-text/JSON operators, CTEs, window
  frames, `MERGE`, or most PostgreSQL functions;
- `COPY` file targets require a configured `copy_directory`; absolute paths,
  traversal, symbolic links, and paths outside it are refused;
- catalog coverage is the SQLAlchemy/psycopg reflection surface, not the full
  PostgreSQL catalog or DBeaver/Prisma/Superset introspection workload;
- only common binary parameter types are decoded; arbitrary binary result types
  are refused;
- no logical replication or protocol-level `CopyIn`/`CopyOut`;
- no independent Grafana, Superset, DBeaver, or Prisma qualification yet.

Every unsupported construct returns a PostgreSQL SQLSTATE instead of silently
changing semantics.

## Proof

The client conformance harness is:

```sh
SPYD_PG_HOST=127.0.0.1 SPYD_PG_PORT=5432 \
SPYD_PG_USER=admin SPYD_PG_PASSWORD=secret SPYD_PG_SSLMODE=disable \
python3 scripts/pgwire_conformance.py
```

It uses real psycopg and SQLAlchemy clients and currently covers authentication,
DDL, parameterized batch insert, extended queries, aggregates, range filters,
transaction rollback/commit, text framing, and SQLAlchemy table/column/primary
key reflection.

The load harness is:

```sh
python3 scripts/pgwire_bench.py --rows 20000 --threads 8 --seconds 3
```

On the development host, after enabling `TCP_NODELAY`, the point-read path
measured **20.5k queries/s, p50 0.361 ms, p95 0.676 ms** at 8 client threads.
The 20k-row aggregate and range scans measured ~336 queries/s, p50 ~23.6 ms;
those are scan-bound and are not a cross-engine comparison. No independent
PostgreSQL benchmark was run on this host, so this is evidence of a working,
low-latency wire path, not evidence of market leadership.

## Operational limits

- one statement per extended Parse;
- portal suspension materializes the result for autocommit portals;
- query cancellation applies to autocommit and explicit-transaction statements
  through `CancelRequest`; simple and unlimited extended `SELECT` results in
  explicit transactions stream from the transaction overlay;
- bounded explicit-transaction portals fetch bounded `skip`/`take` chunks and
  keep only the next position, so a large result does not materialize in the
  connection or transaction worker; each chunk re-executes the read query
  against the same transaction snapshot;
- a bounded explicit portal therefore observes the statement's stable rows and
  order only when the query's ordering is deterministic; add `sort` for a
  deterministic page sequence;
- each bounded chunk is a fresh read execution, so `now()` and other
  statement-time expressions are evaluated again for that chunk;
- credentials are reloadable through the existing server handle, but existing
  PostgreSQL connections keep their authenticated session.


### Locking reads

Standalone servers support `SELECT ... FOR UPDATE`, `FOR NO KEY UPDATE`,
`FOR SHARE`, and `FOR KEY SHARE`, including `OF table_name [, ...]` targets,
multiple locking clauses on joined queries (for example
`FOR UPDATE OF o FOR SHARE OF c`), `NOWAIT`, and `SKIP LOCKED`.
Run the locking read and any follow-up update in the same transaction.
Locks release on commit or rollback. Rolling back to a savepoint releases
locks taken after it and downgrades locks upgraded after it back to shared.

Shared locks (`FOR SHARE`, `FOR KEY SHARE`) coexist with other shared locks
and block concurrent exclusive locks and writes. Exclusive locks (`FOR UPDATE`,
`FOR NO KEY UPDATE`) block concurrent readers taking row locks and writers.
`FOR NO KEY UPDATE` maps to exclusive row locks and `FOR KEY SHARE` maps to
shared row locks.

`NOWAIT` returns SQLSTATE `55P03` when a candidate is locked.
`SKIP LOCKED` scans past busy rows before applying the result limit, which
lets queue workers claim different rows. On joined queries, skipping a
candidate row atomically releases any locks already taken for earlier tables
in that same joined row. A skipped candidate does not enter the transaction's
read set. Regular locking reads retain snapshot semantics and can return
`40001` if a selected row changed after the snapshot. A lock wait cycle
returns `40P01`.

`FOR SHARE` / `FOR KEY SHARE` requires `SELECT` access on each locked table.
`FOR UPDATE` / `FOR NO KEY UPDATE` requires `SELECT` access and `UPDATE`
access on at least one field of each locked table. Rows still pass row
policies before locking. Locking the nullable side of an outer join (`LEFT`,
`RIGHT`, or `FULL` outer join), referencing an unknown table in `OF`
(`42P01`), or locking queries with masked primary keys, `DISTINCT`,
`HAVING`, aggregation, or non-table sources is refused.


In a point update, `balance_delta(balance, minimum, maximum, delta, ...)`
computes one new signed 64-bit balance. It checks the starting value and each
intermediate balance for overflow and range violations. The update writes one
version when it commits, and a failed check leaves the row unchanged. The
function is also available in SpydQL.

```sql
UPDATE accounts
SET balance = balance_delta(balance, 0, 10000, -25, 10)
WHERE id = 42;
```
