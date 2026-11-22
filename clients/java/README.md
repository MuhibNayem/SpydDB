# SonicDB Java SDK

A native **SonicQL** client for SonicDB over the authenticated HTTP query API.
It is deliberately not JDBC and not a SQL layer: there is no `java.sql`, no
`Statement`, no `?` placeholder, no `SQLException`, and no dialect translation.
You send SonicQL; typed `$1`, `$2`, … values are bound on the server.

```java
try (SonicClient client = SonicClient.builder()
        .endpoint("https://db.internal:8080")
        .tokenFromEnv("SONIC_TOKEN")
        .ca(Path.of("/etc/sonic/ca.crt"))
        .build()) {

    SonicResult result = client.query(
            "demo | where id == $1 | pick id, name",
            SonicValue.u64(1));

    for (SonicRow row : result.rows()) {
        System.out.println(row.getLong("id") + " " + row.getString("name"));
    }
}
```

## Requirements

- Java 21 or newer (the client shuts the JDK HTTP client down deterministically;
  Java 17 has no `HttpClient.shutdownNow`).
- Maven 3.9+ to build.

## Build and test

```sh
cd clients/java
mvn test                       # unit tests, live tests skipped without SONIC_URL
mvn package                    # target/sonicdb-client-0.1.0.jar
```

Live tests run against a server when these are set:

```sh
export SONIC_URL=https://localhost:8080
export SONIC_TOKEN='<token>'
export SONIC_CA=../../docker/tls/ca.crt
mvn test
```

The suite covers the value codec, the `data_type` parser, the streaming JSON
parser, the builder's TLS/plaintext guard, parameter binding, writes and
`returning`, prepared reads and writes, catalog expiry and automatic
reprepare, client-chosen query ids and cancellation, error codes, streaming,
600 sequential queries, and a benchmark.

## Surface

```java
SonicClient client = SonicClient.builder()
        .endpoint("https://db.internal:8080")   // or endpoint(URI)
        .token(() -> secrets.read())             // rotating token supplier
        .ca(Path.of("ca.crt"))                   // explicit trust anchor
        .requestTimeout(Duration.ofSeconds(30))
        .maxConcurrency(32)                      // in-flight statements
        .retries(2)                              // read-only transport retries
        .maxResponseBytes(64L * 1024 * 1024)
        .build();
```

| Call | Purpose |
| --- | --- |
| `query(String, SonicValue...)` | Read; rows materialized. Retries transient failures. |
| `query(String, List<SonicValue>)` | Same, with a dynamic parameter list. |
| `execute(String, SonicValue...)` | Write/DDL; returns `SonicSummary`. **Never retried.** |
| `prepare(String)` | Analyze once; returns a `SonicPreparedStatement`. |
| `prepared.execute(SonicValue...)` | Run a prepared handle; reprepare once on expiry. |
| `prepared.close()` | Close the server-side handle; idempotent. |
| `submit(...)` | Start a statement and get a `SonicQuery`; never retried. |
| `stream(sql, row -> …, params...)` | Consume rows as they are decoded; no row list. |
| `stream(queryId, sql, consumer, params...)` | Stream under an id chosen by the caller. |
| `cancel(long queryId)` | Stop a running statement; `false` if it was not running. |
| `catalog()` | Collections, fields, indexes, data types the session may see. |
| `health()` | `/v1/health`, including readiness and draining state. |
| `rawQuery(sql, params...)` | The raw JSON response for advanced callers. |
| `metrics()` | Requests, failures, retries, in-flight, latency histogram. |

`SonicQuery` is a `CompletableFuture<SonicResult>` handle with the client-chosen
id known immediately, so `query.cancel()` can interrupt a long statement.

## Prepared statements

```java
try (SonicPreparedStatement prepared = client.prepare(
        "demo | where id == $1 | pick id, name")) {
    SonicResult ada = prepared.execute(SonicValue.u64(1));
    SonicResult grace = prepared.execute(SonicValue.u64(2));
}
```

A read keeps its parsed, analyzed plan on the server. A write keeps its parsed
syntax and is re-analyzed at execution, so a schema change cannot leave a write
using a stale collection. There is no JDBC here: the text is SonicQL and the
parameters are typed `$n` values.

The server scopes a handle to one user and tenant. The plan is invalidated when
the catalog generation changes (schema, role, grant, or policy DDL) or when the
session security fingerprint changes (user, user id, roles, tenant, ABAC
attributes). The handle then prepares the same text again and retries once.
The cache is bounded to 2,048 statements, an estimated 64 MiB overall and
8 MiB per owner, with a 30-minute TTL; an evicted handle is reprepared the same
way. A prepared read may retry a transport failure; a prepared write is never
retried.

## Values

`SonicValue` mirrors the server's tagged encoding exactly. There are no silent
string coercions.

| Factory | JSON tag |
| --- | --- |
| `u8/u16/u32/u64` | `{"U8":…}` … `{"U64":…}` (a `u64` above `Long.MAX_VALUE` stays a `BigInteger`) |
| `i8/i16/i32/i64` | `{"I8":…}` … `{"I64":…}` |
| `f32/f64` | `{"F32":…}` / `{"F64":…}` |
| `bool` | `{"Bool":…}` |
| `string` | `{"String":…}` |
| `decimal` | `{"Decimal":{"mantissa":…,"scale":…}}` |
| `bytes` | `{"Bytes":[…]}` |
| `timestamp` | `{"Timestamp":micros}` |
| `date` | `{"Date":days}` |
| `time` | `{"Time":micros}` |
| `json` | `{"Json":…}` |
| `vector` | `{"Vector":[…]}` |
| `geoPoint` | `{"GeoPoint":{"lat":…,"lng":…}}` |
| `enumValue` | `{"Enum":ordinal}` |
| `nullValue()` | `"Null"` |

Rows expose typed getters (`getLong`, `getString`, `getDecimal`, …) plus
`values()` and `columns()`. A wrong type is a `SonicException`, never a cast
surprise.

## Security

- **TLS is the default.** A non-loopback `http://` endpoint is refused unless
  `allowPlaintext(true)` is explicit. Loopback plaintext is accepted for local
  development only.
- **Explicit trust.** `ca(Path)` builds a trust store from exactly that CA.
  `sslContext(SSLContext)` is the full-control path for mTLS, custom key
  managers, or a corporate PKI. Redirects are never followed. The JDK's default
  hostname verification stays on.
- **Tokens come from a supplier**, so a rotating secret is picked up per
  request without rebuilding the client. The token is never logged, included in
  `toString`, or put in an exception message.
- **Bounded everything:** in-flight statements, request timeout, response size,
  statement size, query-id validation, and a hard cap on retry attempts.
- **Prepared plans never cross a security context.** A plan embeds the row
  policies and masks compiled for the session; the server re-authorizes on
  every execution and expires the handle when the catalog or security
  fingerprint changes.
- **Rows are not cached or logged.** `SonicValue.toString` redacts bulk values;
  the parser streams the response instead of materializing a JSON tree.

## Concurrency and retries

One `SonicClient` is thread-safe and owns one HTTP connection pool, one
semaphore, and one query-id space. `maxConcurrency` bounds in-flight
statements; permits are held across a retry, so a retry cannot exceed the
bound.

Reads through `query` retry a transport failure, a truncated response, `429`,
`503`, and a retryable engine error with exponential backoff and jitter, up to
`retries` attempts (default 2). `submit`, `execute`, and `stream` do not retry.
**Each query attempt uses a fresh query id**, because an attempt whose response
was lost may still be running on the server; `SonicQuery.id()` is the current
attempt and `SonicResult.queryId()` is the authoritative final one.

Writes are never retried: a lost response does not mean the write rolled back.
Use an idempotent key in the data model if a caller must retry a write.

## Measured performance

One native server and one Java client on the same 22-core Linux host, TLS 1.3,
`bench | count` over a two-row collection, 20,000 measured queries per level,
500+ warm-up queries per worker. The server ran natively (no container). The
table predates audit segmentation:

| In-flight | Throughput | p50 | p99 |
| ---: | ---: | ---: | ---: |
| 8 | 10,823/s | 0.45 ms | 5.74 ms |
| 16 | 10,929/s | 0.84 ms | 9.51 ms |
| 32 | 16,708/s | 1.18 ms | 11.28 ms |
| 64 | 20,213/s | 2.15 ms | 15.95 ms |

Four independent client JVMs at 8 in-flight each sustained 9,928/s aggregate
with zero failures (retries handled the occasional keep-alive close). A run
through Docker Desktop's published port is limited by its virtual machine and
port forwarder, not by this client: the same container measured roughly
3.2k/s in the VM while the native server measured 10.8k/s at the same
concurrency.

The audit path was the original bottleneck. Before the group-commit fix, every
read did two `fsync` calls; the same Docker workload measured 81/s. Group
commit plus asynchronous read-audit records raised it to 3.2k/s in that
environment (39×). The native numbers above are the steady-state server/client
path.

These are one-host, one-query-shape numbers, not a leader-parity claim.

Audit segmentation adds no per-record work; it writes and synchronises the
manifest once per sealed segment (64 MiB by default), not per request. A later
run while Docker Desktop's virtual machine held roughly 950% CPU measured
about 5–11k/s, so re-run `SonicBenchmark` on a quiet host before publishing a
capacity ceiling.

Prepared reads remove the parse and analysis work on the hot path. On the
final image (20,000 queries, 8 in flight) a prepared read measured p50 1.75 ms
versus 1.86 ms for text and 2.37k/s versus 2.26k/s; earlier runs on the same
noisy host ranged 1.46–1.84 ms prepared versus 2.09–2.14 ms text. The gain
grows with statement complexity; treat this simple query as a direction, not a
ceiling. `BENCH_PREPARED=true` switches `SonicBenchmark` to the prepared path.

## Server limits this client inherits

- **Text statements are re-lexed, re-parsed, and re-planned per call.** Use
  `prepare` for repeated reads; the analyzed plan is cached. Writes reuse the
  parsed syntax but are re-analyzed, and the optimizer still runs per
  execution. There is no server-side result streaming yet.
- **The HTTP endpoint materializes the full result before writing it.** The
  client streams the decode, but the server still builds the response body.
  Page large reads with `take`/`skip`.
- **No HTTP/2, gzip, or server push.** The client uses HTTP/1.1 keep-alive.
- **No POJO/codec registry, bulk/batch API, reactive-streams adapter, or
  multi-endpoint failover yet.** `metrics()` is pull-based; there is no
  OpenTelemetry exporter.
- **No transaction messages over HTTP.** Each statement is autocommit; the
  engine's transaction API is available to embedded Rust callers and SonicWire,
  not this HTTP surface.
- **Audit retention is server-side and local.** Sealed segments are
  hash-chained and pruned by age, but there is no WORM/object-storage
  integration or externally anchored checkpoint yet; see
  `docs/OPERATIONS.md#audit-log`.

## License

Apache-2.0, matching the repository.
