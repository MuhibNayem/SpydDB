package dev.spyddb.orm;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.spyddb.SpydAsyncClient;
import dev.spyddb.SpydException;
import dev.spyddb.SpydResult;
import dev.spyddb.SpydValue;
import dev.spyddb.SpydWireClient;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.math.BigDecimal;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.zip.CRC32C;
import org.junit.jupiter.api.Test;

class SpydOrmUnitTest {
    @SpydCollection("orm_unit_users")
    @SpydIndex(name = "idx_users_name_active", fields = {"name", "active"})
    record UnitUser(
            @SpydField(primary = true, autoIncrement = true) Long id,
            @SpydField(notNull = true, unique = true, maxLength = 160) String email,
            @SpydField(notNull = true, maxLength = 80) String name,
            @SpydField(precision = 12, scale = 2, defaultValue = "0.00") BigDecimal balance,
            @SpydField(notNull = true, defaultValue = "true") Boolean active,
            @SpydField(defaultValue = "now()") Instant createdAt) {}

    @SpydCollection("orm_unit_users")
    @SpydIndex(name = "idx_users_name_active", fields = {"name", "active"})
    record UnitUserV2(
            @SpydField(primary = true, autoIncrement = true) Long id,
            @SpydField(notNull = true, unique = true, maxLength = 160) String email,
            @SpydField(notNull = true, maxLength = 80) String name,
            @SpydField(precision = 12, scale = 2, defaultValue = "0.00") BigDecimal balance,
            @SpydField(notNull = true, defaultValue = "true") Boolean active,
            @SpydField(defaultValue = "now()") Instant createdAt,
            @SpydField(maxLength = 40, defaultValue = "\"free\"") String tier) {}

    @SpydCollection(value = "orm_metrics", columnar = true)
    static class MetricPojo {
        @SpydField(primary = true, autoIncrement = true)
        Long id;

        @SpydField(notNull = true, maxLength = 64)
        String key;

        double val;

        MetricPojo() {}
    }

    @Test
    void recordAndPojoMetadataAndDdlGeneration() {
        EntityMetadata<UnitUser> meta = EntityMetadata.of(UnitUser.class);
        assertEquals("orm_unit_users", meta.collection());
        assertFalse(meta.isColumnar());
        assertEquals(1, meta.primaryKeys().size());
        assertEquals("id", meta.primaryKeys().get(0).name());

        List<SchemaChange> create = meta.createStatements();
        assertEquals(3, create.size());
        assertTrue(create.get(0).statement().contains("auto_increment"));
        assertTrue(create.get(0).statement().contains("`balance`: decimal(12, 2) default 0.00"));
        assertEquals(
                "create index `idx_users_name_active` on `orm_unit_users` (`name`, `active`)",
                create.get(1).statement());
        assertEquals(
                "create unique index `email_unique` on `orm_unit_users` (`email`)",
                create.get(2).statement());

        EntityMetadata<MetricPojo> colMeta = EntityMetadata.of(MetricPojo.class);
        assertTrue(colMeta.isColumnar());
        assertTrue(colMeta.createStatements().get(0).statement().contains("store column for"));
    }

    @Test
    void identifierQuotingFailsClosedOnInjection() {
        assertEquals("`users`", OrmSyntax.quoteIdentifier("users"));
        assertThrows(SpydException.class, () -> OrmSyntax.quoteIdentifier("users; drop"));
        assertThrows(SpydException.class, () -> OrmSyntax.quoteIdentifier("bad`name"));
        assertThrows(SpydException.class, () -> OrmSyntax.quoteIdentifier(""));
        assertEquals("\"a\\\"b\\nc\"", OrmSyntax.quoteString("a\"b\nc"));
    }

    @Test
    void querySpecCompilesExpressionsCastsAndAggregates() {
        QuerySpec.CompiledQuery q =
                QuerySpec.of(UnitUser.class)
                        .filter(
                                Col.of("name")
                                        .like("Ada%")
                                        .and(Col.of("balance").gte(new BigDecimal("12.50")))
                                        .and(Col.of("active").eq(true))
                                        .and(Col.of("id").in(1L, 2L)))
                        .orderBy(Col.of("id").desc().nullsLast())
                        .offset(5)
                        .limit(10)
                        .toSpydql();

        assertEquals(
                "`orm_unit_users` | where (((`name` like $1) and (`balance` >= cast($2 as decimal(12, 2)))) and (`active` == $3)) and (`id` in [$4, $5])"
                        + " | pick `id`, `email`, `name`, `balance`, `active`, `createdAt`"
                        + " | sort `id` desc nulls last | skip 5 | take 10",
                q.spydql());
        assertEquals(5, q.parameters().size());

        // Decimal validation fails closed on excess scale
        assertThrows(
                SpydException.class,
                () ->
                        QuerySpec.of(UnitUser.class)
                                .filter(Col.of("balance").eq(new BigDecimal("1.234")))
                                .toSpydql());
    }

    @Test
    void schemaDiffAndMigrationChecksumMatchCrossLanguageSpec() {
        EntityMetadata<UnitUser> v1 = EntityMetadata.of(UnitUser.class);
        EntityMetadata<UnitUserV2> v2 = EntityMetadata.of(UnitUserV2.class);
        SchemaDiff diff = SchemaDiffer.diff(v2, v1.toDefinitionJson());
        assertTrue(diff.destructive().isEmpty());
        assertEquals(1, diff.safe().size());
        assertEquals("add field", diff.safe().get(0).action());
        assertTrue(
                diff.safe().get(0).statement().contains("alter collection `orm_unit_users` { add `tier`: string(40) default \"free\" }"));

        // Reverse v2 -> v1 detects destructive drop field
        SchemaDiff dropDiff = SchemaDiffer.diff(v1, v2.toDefinitionJson());
        assertEquals(1, dropDiff.destructive().size());
        assertEquals("drop field", dropDiff.destructive().get(0).action());

        // Layout change refused fail-closed
        EntityMetadata<MetricPojo> columnar = EntityMetadata.of(MetricPojo.class);
        String rowFake = columnar.toDefinitionJson().replace("\"column\"", "\"row\"");
        assertThrows(SpydException.class, () -> SchemaDiffer.diff(columnar, rowFake));

        // Migration checksum determinism and duplicate rejection
        Migration m =
                Migration.of(
                        "0001_init",
                        List.of("create collection demo { id: u64 primary }"),
                        List.of("drop collection if exists demo"));
        assertEquals(64, m.checksum().length());
        assertEquals(m.checksum(), m.checksum());
        assertThrows(SpydException.class, () -> Migration.checkDuplicates(List.of(m, m)));
    }

    @Test
    void asyncClientConcurrentFuturesPoolBackpressureAndTransactions() throws Exception {
        AtomicInteger maxConcurrent = new AtomicInteger();
        AtomicInteger active = new AtomicInteger();
        List<String> txEvents = new ArrayList<>();

        try (ServerSocket listener = new ServerSocket(0)) {
            Thread serverThread =
                    Thread.ofVirtual()
                            .start(() -> runMockSpd2Server(listener, active, maxConcurrent, txEvents));

            String uri =
                    "spydwire://secret@127.0.0.1:"
                            + listener.getLocalPort()
                            + "?max_pool_size=2&max_idle_size=2";
            try (SpydAsyncClient async = SpydAsyncClient.connect(uri);
                    SpydAsyncDatabase db = SpydAsyncDatabase.wrap(async)) {
                async.ping().join();

                // 6 concurrent CompletableFutures over max_pool_size=2 prove Semaphore backpressure works
                List<CompletableFuture<SpydResult>> calls = new ArrayList<>();
                for (int i = 1; i <= 6; i++) {
                    calls.add(async.query("items | where id == $1", SpydValue.u64(i)));
                }
                CompletableFuture.allOf(calls.toArray(CompletableFuture[]::new)).join();
                assertTrue(maxConcurrent.get() <= 2);

                // DDL expired prepared statement auto-reprepares seamlessly over async
                try (SpydAsyncClient.AsyncPreparedHandle prep =
                        async.prepare("items | where id == $1").join()) {
                    SpydResult r = prep.query(SpydValue.u64(7)).join();
                    assertEquals(7L, r.row(0).getLong(0));
                }

                // AsyncDatabase CRUD + Transaction commit & rollback
                UnitUser inserted =
                        db.create(
                                        new UnitUser(
                                                null,
                                                "ada@example.test",
                                                "Ada",
                                                new BigDecimal("10.00"),
                                                true,
                                                Instant.EPOCH))
                                .join();
                assertEquals(10L, inserted.id());

                String ok =
                        db.transaction(tx -> tx.execute("write_in_tx", List.of()).thenApply(x -> "committed"))
                                .join();
                assertEquals("committed", ok);

                assertThrows(
                        RuntimeException.class,
                        () ->
                                db.transaction(
                                                tx ->
                                                        CompletableFuture.failedFuture(
                                                                new IllegalStateException("abort")))
                                        .join());
            } finally {
                listener.close();
                serverThread.join(2000);
            }
        }
        assertEquals(List.of("begin", "commit", "begin", "rollback"), txEvents);
    }

    private static void runMockSpd2Server(
            ServerSocket listener,
            AtomicInteger active,
            AtomicInteger maxConcurrent,
            List<String> txEvents) {
        while (!listener.isClosed()) {
            Socket sock;
            try {
                sock = listener.accept();
            } catch (IOException e) {
                break;
            }
            Thread.ofVirtual()
                    .start(
                            () -> {
                                int cur = active.incrementAndGet();
                                maxConcurrent.accumulateAndGet(cur, Math::max);
                                try (sock;
                                        DataInputStream in = new DataInputStream(sock.getInputStream());
                                        DataOutputStream out = new DataOutputStream(sock.getOutputStream())) {
                                    int preparedVer = 1;
                                    while (true) {
                                        byte[] hdr = new byte[12];
                                        try {
                                            in.readFully(hdr);
                                        } catch (EOFException eof) {
                                            break;
                                        }
                                        int len =
                                                ((hdr[4] & 0xFF) << 24)
                                                        | ((hdr[5] & 0xFF) << 16)
                                                        | ((hdr[6] & 0xFF) << 8)
                                                        | (hdr[7] & 0xFF);
                                        byte[] body = new byte[len];
                                        in.readFully(body);
                                        int opcode = body[0] & 0xFF;
                                        String jsonResp;
                                        if (opcode == 0x01) { // Authenticate
                                            jsonResp = "{\"type\":\"authenticated\",\"user\":\"app\"}";
                                        } else if (opcode == 0x10) { // Ping
                                            jsonResp = "{\"type\":\"pong\"}";
                                        } else if (opcode == 0x13) { // PrepareStatement
                                            long qid = readLongBE(body, 1);
                                            preparedVer++;
                                            jsonResp =
                                                    "{\"type\":\"statement_prepared\",\"id\":"
                                                            + qid
                                                            + ",\"statement_id\":"
                                                            + preparedVer
                                                            + ",\"read_only\":true,\"columns\":[{\"name\":\"id\",\"data_type\":\"U64\"}]}";
                                        } else if (opcode == 0x14) { // ExecutePrepared
                                            long qid = readLongBE(body, 1);
                                            long sid = readLongBE(body, 9);
                                            if (sid == 2) {
                                                jsonResp =
                                                        "{\"type\":\"error\",\"id\":"
                                                                + qid
                                                                + ",\"code\":\"statement_expired\",\"message\":\"prepared statement has expired\"}";
                                            } else {
                                                jsonResp =
                                                        "{\"type\":\"result\",\"id\":"
                                                                + qid
                                                                + ",\"columns\":[{\"name\":\"id\",\"data_type\":\"U64\"}],\"rows\":[[{\"U64\":7}]],\"affected\":0}";
                                            }
                                        } else if (opcode == 0x15) { // ClosePrepared
                                            long qid = readLongBE(body, 1);
                                            jsonResp =
                                                    "{\"type\":\"statement_closed\",\"id\":"
                                                            + qid
                                                            + ",\"closed\":true}";
                                        } else if (opcode == 0x17) { // BeginTransaction
                                            long qid = readLongBE(body, 1);
                                            synchronized (txEvents) {
                                                txEvents.add("begin");
                                            }
                                            jsonResp =
                                                    "{\"type\":\"transaction_state\",\"id\":"
                                                            + qid
                                                            + ",\"state\":\"begun\"}";
                                        } else if (opcode == 0x18) { // CommitTransaction
                                            long qid = readLongBE(body, 1);
                                            synchronized (txEvents) {
                                                txEvents.add("commit");
                                            }
                                            jsonResp =
                                                    "{\"type\":\"transaction_state\",\"id\":"
                                                            + qid
                                                            + ",\"state\":\"committed\"}";
                                        } else if (opcode == 0x19) { // RollbackTransaction
                                            long qid = readLongBE(body, 1);
                                            synchronized (txEvents) {
                                                txEvents.add("rollback");
                                            }
                                            jsonResp =
                                                    "{\"type\":\"transaction_state\",\"id\":"
                                                            + qid
                                                            + ",\"state\":\"rolled_back\"}";
                                        } else if (opcode == 0x12) { // Query
                                            long qid = readLongBE(body, 1);
                                            String rawBody = new String(body, StandardCharsets.UTF_8);
                                            if (rawBody.contains("| insert")) {
                                                jsonResp =
                                                        "{\"type\":\"result\",\"id\":"
                                                                + qid
                                                                + ",\"columns\":[],\"rows\":[[{\"U64\":10},{\"String\":\"ada@example.test\"},{\"String\":\"Ada\"},{\"Decimal\":{\"mantissa\":1000,\"scale\":2}},{\"Bool\":true},{\"Timestamp\":0}]],\"affected\":1}";
                                            } else {
                                                try {
                                                    Thread.sleep(15);
                                                } catch (InterruptedException ignored) {
                                                    Thread.currentThread().interrupt();
                                                }
                                                jsonResp =
                                                        "{\"type\":\"result\",\"id\":"
                                                                + qid
                                                                + ",\"columns\":[{\"name\":\"id\",\"data_type\":\"U64\"}],\"rows\":[[{\"U64\":1}]],\"affected\":0}";
                                            }
                                        } else {
                                            jsonResp = "{\"type\":\"error\",\"message\":\"unsupported\"}";
                                        }
                                        byte[] payload = jsonResp.getBytes(StandardCharsets.UTF_8);
                                        CRC32C crc = new CRC32C();
                                        crc.update(payload);
                                        out.writeByte('S');
                                        out.writeByte('P');
                                        out.writeByte('D');
                                        out.writeByte('1');
                                        out.writeInt(payload.length);
                                        out.writeInt((int) crc.getValue());
                                        out.write(payload);
                                        out.flush();
                                    }
                                } catch (IOException ignored) {
                                    // Peer disconnected.
                                } finally {
                                    active.decrementAndGet();
                                }
                            });
        }
    }

    private static long readLongBE(byte[] buf, int off) {
        return ((long) (buf[off] & 0xFF) << 56)
                | ((long) (buf[off + 1] & 0xFF) << 48)
                | ((long) (buf[off + 2] & 0xFF) << 40)
                | ((long) (buf[off + 3] & 0xFF) << 32)
                | ((long) (buf[off + 4] & 0xFF) << 24)
                | ((long) (buf[off + 5] & 0xFF) << 16)
                | ((long) (buf[off + 6] & 0xFF) << 8)
                | ((long) (buf[off + 7] & 0xFF));
    }
}
