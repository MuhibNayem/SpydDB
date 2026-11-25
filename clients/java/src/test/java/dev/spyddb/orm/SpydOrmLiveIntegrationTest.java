package dev.spyddb.orm;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.spyddb.SpydAsyncClient;
import dev.spyddb.SpydException;
import dev.spyddb.SpydResult;
import dev.spyddb.SpydValue;
import dev.spyddb.SpydWireClient;
import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

@EnabledIfEnvironmentVariable(named = "SPYD_WIRE_URL", matches = ".+")
class SpydOrmLiveIntegrationTest {
    @SpydCollection("java_orm_users")
    @SpydIndex(name = "idx_java_orm_users_name_active", fields = {"name", "active"})
    record SyncUserV1(
            @SpydField(primary = true, autoIncrement = true) Long id,
            @SpydField(notNull = true, unique = true, maxLength = 160) String email,
            @SpydField(notNull = true, maxLength = 80) String name,
            @SpydField(precision = 12, scale = 2, defaultValue = "0.00") BigDecimal balance,
            @SpydField(notNull = true, defaultValue = "true") Boolean active) {}

    @SpydCollection("java_orm_users")
    @SpydIndex(name = "idx_java_orm_users_name_active", fields = {"name", "active"})
    record SyncUserV2(
            @SpydField(primary = true, autoIncrement = true) Long id,
            @SpydField(notNull = true, unique = true, maxLength = 160) String email,
            @SpydField(notNull = true, maxLength = 80) String name,
            @SpydField(precision = 12, scale = 2, defaultValue = "0.00") BigDecimal balance,
            @SpydField(notNull = true, defaultValue = "true") Boolean active,
            @SpydField(maxLength = 40, defaultValue = "\"free\"") String tier) {}

    @SpydCollection("java_async_orm_users")
    @SpydIndex(name = "idx_java_async_orm_users_name_active", fields = {"name", "active"})
    static class AsyncUserV1 {
        @SpydField(primary = true, autoIncrement = true)
        Long id;

        @SpydField(notNull = true, unique = true, maxLength = 160)
        String email;

        @SpydField(notNull = true, maxLength = 80)
        String name;

        @SpydField(precision = 12, scale = 2, defaultValue = "0.00")
        BigDecimal balance;

        @SpydField(notNull = true, defaultValue = "true")
        Boolean active;

        AsyncUserV1() {}

        AsyncUserV1(Long id, String email, String name, BigDecimal balance, Boolean active) {
            this.id = id;
            this.email = email;
            this.name = name;
            this.balance = balance;
            this.active = active;
        }
    }

    @SpydCollection("java_async_orm_users")
    @SpydIndex(name = "idx_java_async_orm_users_name_active", fields = {"name", "active"})
    record AsyncUserV2(
            @SpydField(primary = true, autoIncrement = true) Long id,
            @SpydField(notNull = true, unique = true, maxLength = 160) String email,
            @SpydField(notNull = true, maxLength = 80) String name,
            @SpydField(precision = 12, scale = 2, defaultValue = "0.00") BigDecimal balance,
            @SpydField(notNull = true, defaultValue = "true") Boolean active,
            @SpydField(maxLength = 40, defaultValue = "\"free\"") String tier) {}

    private static SpydWireClient.Builder buildWireBuilder() {
        String rawUrl = System.getenv("SPYD_WIRE_URL");
        String normalized = rawUrl.trim();
        java.net.URI uri = java.net.URI.create(normalized);
        SpydWireClient.Builder b =
                SpydWireClient.builder()
                        .host(uri.getHost() != null ? uri.getHost() : "127.0.0.1")
                        .port(uri.getPort() > 0 ? uri.getPort() : 5433)
                        .requestTimeout(Duration.ofSeconds(20))
                        .maxPoolSize(16)
                        .maxIdleSize(8);
        String token = System.getenv("SPYD_TOKEN");
        if (token != null && !token.isBlank()) {
            b.token(token);
        }
        String ca = System.getenv("SPYD_CA");
        if (ca != null && !ca.isBlank()) {
            b.ca(Path.of(ca));
        }
        String serverName = System.getenv("SPYD_SERVER_NAME");
        if (serverName != null && !serverName.isBlank()) {
            b.serverName(serverName);
        }
        return b;
    }

    @Test
    void syncAndAsyncOrmEndToEndOverTls() {
        try (SpydWireClient rawWire = buildWireBuilder().build();
                SpydDatabase db = SpydDatabase.wrap(rawWire);
                SpydAsyncClient asyncClient = SpydAsyncClient.wrap(rawWire);
                SpydAsyncDatabase asyncDb = SpydAsyncDatabase.wrap(asyncClient)) {

            cleanup(rawWire);
            try {
                // 1. Sync ORM (Java records): createAll idempotent, CRUD, query, aggregates, prepared DDL reprepare, tx, migrations
                db.ping();
                db.createAll(SyncUserV1.class);
                db.createAll(SyncUserV1.class);

                SyncUserV1 ada =
                        db.create(
                                new SyncUserV1(
                                        null,
                                        "ada-java@example.test",
                                        "Ada",
                                        new BigDecimal("12.50"),
                                        true));
                SyncUserV1 grace =
                        db.create(
                                new SyncUserV1(
                                        null,
                                        "grace-java@example.test",
                                        "Grace",
                                        new BigDecimal("25.00"),
                                        true));
                assertNotNull(ada.id());
                assertNotNull(grace.id());

                List<SyncUserV1> gte15 =
                        db.query(SyncUserV1.class)
                                .filter(
                                        Col.of("active")
                                                .eq(true)
                                                .and(Col.of("balance").gte(new BigDecimal("15.00"))))
                                .orderBy(Col.of("id").desc())
                                .all();
                assertEquals(1, gte15.size());
                assertEquals("Grace", gte15.get(0).name());

                List<Map<String, Object>> aggRows =
                        db.query(SyncUserV1.class)
                                .groupBy("active")
                                .aggregate(
                                        Aggregate.count().as("n"),
                                        Aggregate.sum("balance").as("total"))
                                .rows();
                assertEquals(1, aggRows.size());
                assertEquals(2L, ((Number) aggRows.get(0).get("n")).longValue());

                try (PreparedEntityQuery<SyncUserV1> prep =
                        db.prepareFiltered(SyncUserV1.class, "`email` == $1")) {
                    List<SchemaChange> changes = db.sync(SyncUserV2.class);
                    assertFalse(changes.isEmpty());

                    List<SyncUserV1> refreshed = prep.query("ada-java@example.test");
                    assertEquals(1, refreshed.size());
                    assertEquals("Ada", refreshed.get(0).name());
                }

                SyncUserV2 upserted =
                        db.upsert(
                                new SyncUserV2(
                                        null,
                                        "ada-java@example.test",
                                        "Ada Lovelace",
                                        new BigDecimal("45.00"),
                                        true,
                                        "pro"),
                                "email");
                assertEquals("Ada Lovelace", upserted.name());

                assertThrows(
                        IllegalStateException.class,
                        () ->
                                db.transaction(
                                        tx -> {
                                            tx.create(
                                                    new SyncUserV2(
                                                            null,
                                                            "rb-java@example.test",
                                                            "RB",
                                                            new BigDecimal("1.00"),
                                                            false,
                                                            null));
                                            throw new IllegalStateException("abort tx");
                                        }));
                assertTrue(
                        db.query(SyncUserV2.class)
                                .filter(Col.of("email").eq("rb-java@example.test"))
                                .first()
                                .isEmpty());

                SyncUserV2 committed =
                        db.transaction(
                                tx ->
                                        tx.create(
                                                new SyncUserV2(
                                                        null,
                                                        "ok-java@example.test",
                                                        "Committed",
                                                        new BigDecimal("9.99"),
                                                        true,
                                                        "team")));
                assertEquals(3L, db.query(SyncUserV2.class).count());
                assertEquals(1L, db.delete(committed));

                List<Migration> syncMigs =
                        List.of(
                                Migration.of(
                                        "0001_java_sync_notes",
                                        List.of("create collection java_orm_mig_notes { id: u64 primary, body: text }"),
                                        List.of("drop collection if exists java_orm_mig_notes")));
                assertEquals(List.of("0001_java_sync_notes"), db.migrator().up(syncMigs));
                List<Migration> tampered =
                        List.of(
                                Migration.of(
                                        "0001_java_sync_notes",
                                        List.of("create collection java_orm_mig_notes { id: u64 primary, body: string(20) }"),
                                        List.of("drop collection if exists java_orm_mig_notes")));
                assertThrows(SpydException.class, () -> db.migrator().up(tampered));
                assertEquals(List.of("0001_java_sync_notes"), db.migrator().down(syncMigs, 1));

                // 2. Async Driver + Async ORM (POJO -> V2 record, 8 concurrent CompletableFuture queries, tx, migrations)
                asyncDb.ping().join();
                asyncDb.createAll(AsyncUserV1.class).join();

                AsyncUserV1 a1 =
                        asyncDb.create(
                                        new AsyncUserV1(
                                                null,
                                                "async-ada@example.test",
                                                "Ada",
                                                new BigDecimal("12.50"),
                                                true))
                                .join();
                asyncDb.create(
                                new AsyncUserV1(
                                        null,
                                        "async-grace@example.test",
                                        "Grace",
                                        new BigDecimal("25.00"),
                                        true))
                                .join();

                List<CompletableFuture<Void>> concurrentTasks = new ArrayList<>();
                for (int i = 0; i < 8; i++) {
                    concurrentTasks.add(
                            asyncDb.require(AsyncUserV1.class, a1.id)
                                    .thenCompose(
                                            got -> {
                                                assertEquals("async-ada@example.test", got.email);
                                                return asyncDb.query(AsyncUserV1.class)
                                                        .filter(Col.of("active").eq(true))
                                                        .count();
                                            })
                                    .thenAccept(cnt -> assertEquals(2L, cnt)));
                }
                CompletableFuture.allOf(concurrentTasks.toArray(CompletableFuture[]::new)).join();

                try (AsyncPreparedEntityQuery<AsyncUserV1> asyncPrep =
                        asyncDb.prepareFiltered(AsyncUserV1.class, "`email` == $1").join()) {
                    List<SchemaChange> asyncChanges = asyncDb.sync(AsyncUserV2.class).join();
                    assertFalse(asyncChanges.isEmpty());

                    List<AsyncUserV1> rePrepared =
                            asyncPrep.query("async-ada@example.test").join();
                    assertEquals(1, rePrepared.size());
                    assertEquals("Ada", rePrepared.get(0).name);
                }

                assertThrows(
                        RuntimeException.class,
                        () ->
                                asyncDb.transaction(
                                                tx ->
                                                        tx.create(
                                                                        new AsyncUserV2(
                                                                                null,
                                                                                "rb-async-java@example.test",
                                                                                "RB",
                                                                                new BigDecimal("1.00"),
                                                                                false,
                                                                                null))
                                                                .thenCompose(
                                                                        u ->
                                                                                CompletableFuture
                                                                                        .failedFuture(
                                                                                                new IllegalStateException(
                                                                                                        "abort async"))))
                                        .join());
                assertTrue(
                        asyncDb.query(AsyncUserV2.class)
                                .filter(Col.of("email").eq("rb-async-java@example.test"))
                                .first()
                                .join()
                                .isEmpty());

                AsyncUserV2 committedAsync =
                        asyncDb.transaction(
                                        tx ->
                                                tx.create(
                                                        new AsyncUserV2(
                                                                null,
                                                                "ok-async-java@example.test",
                                                                "AsyncCommitted",
                                                                new BigDecimal("9.99"),
                                                                true,
                                                                "team")))
                                .join();
                assertEquals(3L, asyncDb.query(AsyncUserV2.class).count().join());
                assertEquals(1L, asyncDb.delete(committedAsync).join());

                List<Migration> asyncMigs =
                        List.of(
                                Migration.of(
                                        "0002_java_async_notes",
                                        List.of("create collection java_async_mig_notes { id: u64 primary, body: text }"),
                                        List.of("drop collection if exists java_async_mig_notes")));
                assertEquals(List.of("0002_java_async_notes"), asyncDb.migrator().up(asyncMigs).join());
                assertEquals(List.of("0002_java_async_notes"), asyncDb.migrator().down(asyncMigs, 1).join());

                // Check raw async concurrent query directly via SpydAsyncClient
                SpydResult raw =
                        asyncClient
                                .query("java_async_orm_users | where id == $1 | pick id", SpydValue.u64(a1.id))
                                .join();
                assertEquals(1, raw.size());
            } finally {
                cleanup(rawWire);
            }
        }
    }

    private static void cleanup(SpydWireClient wire) {
        for (String col :
                List.of(
                        "java_orm_users",
                        "java_orm_mig_notes",
                        "java_async_orm_users",
                        "java_async_mig_notes",
                        SchemaDiffer.SCHEMA_COLLECTION,
                        SchemaDiffer.MIGRATIONS_COLLECTION)) {
            try {
                wire.execute("drop collection if exists " + OrmSyntax.quoteIdentifier(col));
            } catch (RuntimeException ignored) {
                // Best effort teardown.
            }
        }
    }
}
