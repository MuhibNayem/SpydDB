# SpydDB Java SDK & ORM

The official **Java 21+** SDK and type-safe ORM for SpydDB, speaking **SpydWire v2 (`SPD2`)** binary framing over TCP/TLS (`TCP_NODELAY`, coalesced writes, unpinned `ReentrantLock` virtual-thread safety, semaphore-bounded pooling, prepared statements with DDL auto-reprepare, and interactive transactions) plus the HTTP query client (`SpydClient`).

## Server Docker image

Run SpydDB from Docker Hub ([`nayem7663/spyddb`](https://hub.docker.com/r/nayem7663/spyddb)):

```sh
docker pull nayem7663/spyddb:0.1.0
```

## Installation (Maven)

```xml
<dependency>
  <groupId>io.github.muhibnayem</groupId>
  <artifactId>spyddb-client</artifactId>
  <version>0.1.0</version>
</dependency>
```

## Sync & Async Driver (`SpydWireClient` / `SpydAsyncClient`)

```java
// Sync binary SPD2 client (thread-safe & virtual-thread unpinned)
try (SpydWireClient wire = SpydWireClient.connect(
        "spydwire://YOUR_TOKEN@127.0.0.1:5433?tls=true&ca=/path/ca.crt&server_name=localhost")) {
    SpydResult res = wire.query("users | where id == $1 | pick id, email", SpydValue.u64(1));
}

// Native Java 21 virtual-thread Async client
try (SpydAsyncClient async = SpydAsyncClient.connect(
        "spydwire://YOUR_TOKEN@127.0.0.1:5433?tls=true&ca=/path/ca.crt&server_name=localhost")) {
    async.query("users | where active == $1", SpydValue.bool(true))
         .thenAccept(r -> System.out.println("count=" + r.size()))
         .join();
}
```

## Sync & Async Java ORM (`dev.spyddb.orm`)

Works natively with both immutable **Java `record`s** and **POJOs**:

```java
import dev.spyddb.orm.*;
import java.math.BigDecimal;

@SpydCollection("users")
public record User(
    @SpydField(primary = true, autoIncrement = true) Long id,
    @SpydField(notNull = true, unique = true, maxLength = 160) String email,
    @SpydField(notNull = true, maxLength = 80) String name,
    @SpydField(precision = 12, scale = 2, defaultValue = "0.00") BigDecimal balance,
    @SpydField(notNull = true, defaultValue = "true") Boolean active
) {}

// Synchronous ORM
try (SpydDatabase db = SpydDatabase.connect("spydwire://YOUR_TOKEN@127.0.0.1:5433?tls=true&ca=ca.crt&server_name=localhost")) {
    db.createAll(User.class);
    User ada = db.create(new User(null, "ada@example.test", "Ada", new BigDecimal("12.50"), true));
    List<User> active = db.query(User.class)
        .filter(Col.of("active").eq(true))
        .orderBy(Col.of("id").asc())
        .limit(20)
        .all();

    db.transaction(tx -> {
        return tx.save(new User(ada.id(), ada.email(), "Ada Lovelace", new BigDecimal("25.00"), true));
    });
}

// Asynchronous ORM (CompletableFuture)
try (SpydAsyncDatabase asyncDb = SpydAsyncDatabase.connect("spydwire://YOUR_TOKEN@127.0.0.1:5433?tls=true&ca=ca.crt&server_name=localhost")) {
    asyncDb.createAll(User.class).join();
    List<User> active = asyncDb.query(User.class)
        .filter(Col.of("balance").gte(new BigDecimal("10.00")))
        .all()
        .join();
}
```

## HTTP Query Client (`SpydClient`)
It is deliberately not JDBC and not a SQL layer: there is no `java.sql`, no
`Statement`, no `?` placeholder, no `SQLException`, and no dialect translation.
You send SpydQL; typed `$1`, `$2`, … values are bound on the server.

```java
try (SpydClient client = SpydClient.builder()
        .endpoint("https://db.internal:8080")
        .tokenFromEnv("SPYD_TOKEN")
        .ca(Path.of("/etc/spyd/ca.crt"))
        .build()) {

    SpydResult result = client.query(
            "demo | where id == $1 | pick id, name",
            SpydValue.u64(1));

    for (SpydRow row : result.rows()) {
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
mvn test                       # unit tests, live tests skipped without SPYD_URL
mvn package                    # target/spyddb-client-0.1.0.jar
```

Live tests run against a server when these are set:

```sh
export SPYD_URL=https://localhost:8080
export SPYD_TOKEN='<token>'
export SPYD_CA=../../docker/tls/ca.crt
mvn test
```

The suite covers the value codec, the `data_type` parser, the streaming JSON
parser, the builder's TLS/plaintext guard, parameter binding, writes and
`returning`, prepared reads and writes, catalog expiry and automatic
reprepare, client-chosen query ids and cancellation, error codes, streaming,
600 sequential queries, and a benchmark.

## Surface

```java
SpydClient client = SpydClient.builder()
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
| `query(String, SpydValue...)` | Read; rows materialized. Retries transient failures. |
| `query(String, List<SpydValue>)` | Same, with a dynamic parameter list. |
| `execute(String, SpydValue...)` | Write/DDL; returns `SpydSummary`. **Never retried.** |
| `prepare(String)` | Analyze once; returns a `SpydPreparedStatement`. |
| `prepared.execute(SpydValue...)` | Run a prepared handle; reprepare once on expiry. |
| `prepared.close()` | Close the server-side handle; idempotent. |
| `submit(...)` | Start a statement and get a `SpydQuery`; never retried. |
| `stream(sql, row -> …, params...)` | Consume rows as they are decoded; no row list. |
| `stream(queryId, sql, consumer, params...)` | Stream under an id chosen by the caller. |
| `cancel(long queryId)` | Stop a running statement; `false` if it was not running. |
| `catalog()` | Collections, fields, indexes, data types the session may see. |
| `health()` | `/v1/health`, including readiness and draining state. |
| `rawQuery(sql, params...)` | The raw JSON response for advanced callers. |
| `metrics()` | Requests, failures, retries, in-flight, latency histogram. |

`SpydQuery` is a `CompletableFuture<SpydResult>` handle with the client-chosen
id known immediately, so `query.cancel()` can interrupt a long statement.

## Prepared statements

```java
try (SpydPreparedStatement prepared = client.prepare(
        "demo | where id == $1 | pick id, name")) {
    SpydResult ada = prepared.execute(SpydValue.u64(1));
    SpydResult grace = prepared.execute(SpydValue.u64(2));
}
```

A read keeps its parsed, analyzed plan on the server. A write keeps its parsed
syntax and is re-analyzed at execution, so a schema change cannot leave a write
using a stale collection. There is no JDBC here: the text is SpydQL and the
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

`SpydValue` mirrors the server's tagged encoding exactly. There are no silent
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
`values()` and `columns()`. A wrong type is a `SpydException`, never a cast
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
- **Rows are not cached or logged.** `SpydValue.toString` redacts bulk values;
  the parser streams the response instead of materializing a JSON tree.

## Concurrency and retries

One `SpydClient` is thread-safe and owns one HTTP connection pool, one
semaphore, and one query-id space. `maxConcurrency` bounds in-flight
statements; permits are held across a retry, so a retry cannot exceed the
bound.

Reads through `query` retry a transport failure, a truncated response, `429`,
`503`, and a retryable engine error with exponential backoff and jitter, up to
`retries` attempts (default 2). `submit`, `execute`, and `stream` do not retry.
**Each query attempt uses a fresh query id**, because an attempt whose response
was lost may still be running on the server; `SpydQuery.id()` is the current
attempt and `SpydResult.queryId()` is the authoritative final one.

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
about 5–11k/s, so re-run `SpydBenchmark` on a quiet host before publishing a
capacity ceiling.

Prepared reads remove the parse and analysis work on the hot path. On the
final image (20,000 queries, 8 in flight) a prepared read measured p50 1.75 ms
versus 1.86 ms for text and 2.37k/s versus 2.26k/s; earlier runs on the same
noisy host ranged 1.46–1.84 ms prepared versus 2.09–2.14 ms text. The gain
grows with statement complexity; treat this simple query as a direction, not a
ceiling. `BENCH_PREPARED=true` switches `SpydBenchmark` to the prepared path.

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
  engine's transaction API is available to embedded Rust callers and SpydWire,
  not this HTTP surface.
- **Audit retention is server-side and local.** Sealed segments are
  hash-chained and pruned by age, but there is no WORM/object-storage
  integration or externally anchored checkpoint yet; see
  `docs/OPERATIONS.md#audit-log`.

## License

Apache-2.0, matching the repository.
