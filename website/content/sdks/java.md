# Java 21+ Native SDK & ORM (`spyddb-client`)

The official Java 21+ SDK delivers three integrated layers in one dependency:
1. **`SpydWireClient` / `SpydAsyncClient`**: Unpinned Java 21 virtual-thread-safe `SPD2` binary TCP/TLS clients (`ReentrantLock`, 64 KiB buffered reads, prepared statement caching, transactions).
2. **`dev.spyddb.orm` (`SpydDatabase` / `SpydAsyncDatabase`)**: Zero-reflection-overhead ORM supporting immutable **Java `record`s**, **POJOs**, fluent type-safe `Col` expressions, aggregates, and checksummed migrations.
3. **`SpydClient`**: Enterprise HTTPS query client with rotating token supplier, explicit trust anchor (`ca`), custom `SSLContext` for mTLS, `maxConcurrency` gating, automatic read retries, streaming row decoding, and query cancellation.

## 1. Installation (Maven & Gradle)

```xml
<dependency>
  <groupId>io.github.muhibnayem</groupId>
  <artifactId>spyddb-client</artifactId>
  <version>0.1.0</version>
</dependency>
```

```kotlin
implementation("io.github.muhibnayem:spyddb-client:0.1.0")
```

Requires **Java 21+** (`HttpClient.shutdownNow()`, virtual threads, and Java records).

## 2. Sync & Async SpydWire (`SpydWireClient` / `SpydAsyncClient`)

```java
import dev.spyddb.*;

// Synchronous binary SPD2 client
try (SpydWireClient wire = SpydWireClient.connect(
        "spydwire://YOUR_TOKEN@127.0.0.1:5433/default?tls=true&ca=docker/tls/ca.crt&server_name=localhost")) {

    SpydResult res = wire.query(
            "orders | where status == $1 | pick id, customer, total | take 10",
            SpydValue.string("paid"));

    for (SpydRow row : res.rows()) {
        System.out.println(row.getLong("id") + ": " + row.getDecimal("total"));
    }
}

// Asynchronous client returning CompletableFuture
try (SpydAsyncClient async = SpydAsyncClient.connect(
        "spydwire://YOUR_TOKEN@127.0.0.1:5433/default?tls=true&ca=docker/tls/ca.crt&server_name=localhost")) {

    async.query("orders | where active == $1", SpydValue.bool(true))
         .thenAccept(r -> System.out.println("Matched rows: " + r.size()))
         .join();
}
```

## 3. Enterprise HTTPS Query Client (`SpydClient`)

```java
import dev.spyddb.*;
import java.nio.file.Path;
import java.time.Duration;

try (SpydClient client = SpydClient.builder()
        .endpoint("https://localhost:8080")
        .token(() -> System.getenv("SPYD_TOKEN")) // rotating token supplier
        .ca(Path.of("docker/tls/ca.crt"))
        .requestTimeout(Duration.ofSeconds(30))
        .maxConcurrency(32)
        .retries(2)
        .maxResponseBytes(64L * 1024 * 1024)
        .build()) {

    // 1. Parameterized read with automatic read retry
    SpydResult result = client.query(
            "users | where id == $1 | pick id, email",
            SpydValue.u64(1));

    // 2. Prepared statement with automatic DDL invalidation reprepare
    try (SpydPreparedStatement prepared = client.prepare(
            "orders | where status == $1 | pick id, total")) {
        SpydResult paid = prepared.execute(SpydValue.string("paid"));
        System.out.println("Prepared rows: " + paid.size());
    }

    // 3. Streaming decode for large result sets without full materialization
    client.stream("orders | pick id, customer", row -> {
        System.out.println(row.getString("customer"));
    });

    // 4. Async submit with caller-chosen query ID & cooperative cancel
    SpydQuery inFlight = client.submit(9001L, "events | agg count() as n");
    boolean cancelled = client.cancel(9001L);

    // 5. Health, schema catalog, and client-side latency metrics
    SpydHealth health = client.health();
    SpydCatalog catalog = client.catalog();
    SpydMetrics metrics = client.metrics();
    System.out.println(health + " inflight=" + metrics);
}
```

## 4. Sync & Async Java ORM (`dev.spyddb.orm`)

Works identically with Java immutable **records** and mutable POJOs:

```java
import dev.spyddb.orm.*;
import java.math.BigDecimal;
import java.util.List;

@SpydCollection("users")
public record User(
    @SpydField(primary = true, autoIncrement = true) Long id,
    @SpydField(notNull = true, unique = true, maxLength = 160) String email,
    @SpydField(notNull = true, maxLength = 80) String name,
    @SpydField(precision = 12, scale = 2, defaultValue = "0.00") BigDecimal balance,
    @SpydField(notNull = true, defaultValue = "true") Boolean active
) {}

// Synchronous ORM + Transaction
try (SpydDatabase db = SpydDatabase.connect(
        "spydwire://YOUR_TOKEN@127.0.0.1:5433?tls=true&ca=docker/tls/ca.crt&server_name=localhost")) {

    db.createAll(User.class);
    User ada = db.create(new User(null, "ada@example.test", "Ada", new BigDecimal("12.50"), true));

    List<User> active = db.query(User.class)
        .filter(Col.of("active").eq(true).and(Col.of("balance").gte(new BigDecimal("10.00"))))
        .orderBy(Col.of("id").asc())
        .limit(20)
        .all();

    db.transaction(tx ->
        tx.save(new User(ada.id(), ada.email(), "Ada Lovelace", new BigDecimal("25.00"), true))
    );
}

// Asynchronous ORM
try (SpydAsyncDatabase asyncDb = SpydAsyncDatabase.connect(
        "spydwire://YOUR_TOKEN@127.0.0.1:5433?tls=true&ca=docker/tls/ca.crt&server_name=localhost")) {

    asyncDb.createAll(User.class).join();
    List<User> active = asyncDb.query(User.class)
        .filter(Col.of("balance").gte(new BigDecimal("10.00")))
        .all()
        .join();
}
```

## 5. Exact Typed Values (`SpydValue` Factories)

`SpydValue` prevents silent loss across unsigned 64-bit values, fixed-point decimals, vectors, and nulls:

- **Integers & Floats:** `SpydValue.u8`, `u16`, `u32`, `u64`, `i8`, `i16`, `i32`, `i64`, `f32`, `f64`
- **Decimals & Booleans:** `SpydValue.decimal(BigDecimal)`, `SpydValue.bool(boolean)`
- **Text & Binary:** `SpydValue.string(String)`, `SpydValue.bytes(byte[])`, `SpydValue.json(...)`
- **Temporal:** `SpydValue.timestamp(Instant)`, `SpydValue.date(LocalDate)`, `SpydValue.time(...)`
- **Multi-Model & Null:** `SpydValue.vector(float[])`, `SpydValue.geoPoint(lat, lng)`, `SpydValue.enumValue(ordinal)`, `SpydValue.nullValue()`

Calling `row.getLong`, `row.getString`, or `row.getDecimal` on a mismatched column throws `SpydException` immediately.
