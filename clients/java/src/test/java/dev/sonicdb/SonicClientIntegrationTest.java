package dev.sonicdb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

@EnabledIfEnvironmentVariable(named = "SONIC_URL", matches = ".+")
class SonicClientIntegrationTest {
    private static SonicClient client() {
        SonicClient.Builder builder = SonicClient.builder()
                .endpoint(System.getenv("SONIC_URL"))
                .tokenFromEnv("SONIC_TOKEN")
                .requestTimeout(java.time.Duration.ofSeconds(20));
        String ca = System.getenv("SONIC_CA");
        if (ca != null && !ca.isBlank()) {
            builder.ca(Path.of(ca));
        }
        return builder.build();
    }

    private static String unique(String prefix) {
        return prefix + Math.abs(System.nanoTime() % 1_000_000_000L);
    }

    @Test
    void healthAndCatalogComeFromTheServer() {
        try (SonicClient client = client()) {
            SonicHealth health = client.health();
            assertTrue(health.healthy(), health.toString());
            assertTrue(health.serviceable(), health.toString());
            SonicCatalog catalog = client.catalog();
            assertNotNull(catalog.table("demo"), "the demo collection is in the container");
        }
    }

    @Test
    void queriesAndBoundParametersUseSonicQL() {
        try (SonicClient client = client()) {
            SonicResult all = client.query("demo | sort id | pick id, name");
            assertEquals(2, all.size());
            assertEquals(1L, all.row(0).getLong("id"));
            assertEquals("Ada", all.row(0).getString("name"));
            assertEquals(2L, all.rows().get(1).getLong("id"));

            SonicResult one = client.query(
                    "demo | where id == $1 | pick id, name", SonicValue.u64(2));
            assertEquals(1, one.size());
            assertEquals("Grace", one.row(0).getString("name"));
            assertEquals(2L, one.rows().get(0).getLong("id"));

            List<Long> ids = new ArrayList<>();
            SonicSummary summary = client.stream(
                    "demo | sort id | pick id", row -> ids.add(row.getLong("id")));
            assertEquals(List.of(1L, 2L), ids);
            assertEquals(0, summary.affected());
            assertTrue(client.metrics().requests() > 0);
            assertTrue(client.metrics().completed() > 0);
        }
    }

    @Test
    void writesReturnColumnsAndRows() {
        try (SonicClient client = client()) {
            String collection = unique("sdk_");
            try {
                client.execute("create collection " + collection
                        + " { id: u64 primary, name: string(40) }");
                SonicSummary inserted = client.execute(collection
                        + " | insert [{ id: 1, name: \"Ada\" }, { id: 2, name: \"Grace\" }]");
                assertEquals(2, inserted.affected());
                assertTrue(inserted.queryId() > 0);

                SonicResult returned = client.query(collection
                        + " | insert { id: 3, name: \"Linus\" } | returning id, name");
                assertEquals(1, returned.size());
                assertEquals("id", returned.columns().get(0).name());
                assertEquals(SonicType.Kind.U64, returned.columns().get(0).type().kind());
                assertEquals(3L, returned.row(0).getLong("id"));

                SonicResult read = client.query(
                        collection + " | sort id | pick id, name");
                assertEquals(3, read.size());
                assertEquals("Linus", read.rows().get(2).getString("name"));
            } finally {
                client.execute("drop collection " + collection);
            }
        }
    }

    @Test
    void aClientChosenIdIsEchoedAndCancellable() {
        try (SonicClient client = client()) {
            SonicQuery query = client.submit("demo | count");
            assertTrue(query.id() > 0);
            SonicResult result = query.get();
            assertEquals(query.id(), result.queryId());
            assertNotNull(result.requestId());
            assertFalse(client.cancel(999_999_999L), "an unknown query id is not running");
        }
    }

    @Test
    void preparedReadsReuseThePlanAndRecoverFromDdl() {
        try (SonicClient client = client();
                SonicPreparedStatement prepared = client.prepare(
                        "demo | where id == $1 | pick id, name")) {
            assertTrue(prepared.readOnly());
            assertEquals(1, prepared.execute(SonicValue.u64(1)).size());
            assertEquals("Grace", prepared.execute(SonicValue.u64(2)).row(0).getString("name"));

            String collection = unique("prep_");
            client.execute("create collection " + collection
                    + " { id: u64 primary, name: string(40) }");
            try {
                // The DDL bumps the catalog generation. The handle reprepares
                // the same SonicQL text and retries once.
                SonicResult after = prepared.execute(SonicValue.u64(1));
                assertEquals(1, after.size());
                assertEquals("Ada", after.row(0).getString("name"));
            } finally {
                client.execute("drop collection " + collection);
            }
        }
    }

    @Test
    void aPreparedWriteIsExecuted() {
        try (SonicClient client = client()) {
            String collection = unique("prepw_");
            try {
                client.execute("create collection " + collection
                        + " { id: u64 primary, name: string(40) }");
                try (SonicPreparedStatement prepared = client.prepare(collection
                        + " | insert { id: 1, name: \"Ada\" }")) {
                    assertFalse(prepared.readOnly());
                    SonicResult written = prepared.execute();
                    assertEquals(1, written.affected());
                    SonicResult counted = client.query(collection + " | count");
                    assertEquals(1L, counted.row(0).getLong("count"));
                }
            } finally {
                client.execute("drop collection " + collection);
            }
        }
    }

    @Test
    void columnarFilterAndAggregateRoundTrip() {
        try (SonicClient client = client()) {
            String collection = unique("columnar_");
            try {
                client.execute("create collection " + collection
                        + " { id: u64 primary, grp: u64, value: i64, note: text,"
                        + " store column for (id, grp, value, note) }");
                StringBuilder insert = new StringBuilder(collection).append(" | insert [");
                for (int id = 1; id <= 200; id++) {
                    if (id > 1) {
                        insert.append(',');
                    }
                    insert.append("{ id: ").append(id)
                            .append(", grp: ").append(id % 5)
                            .append(", value: ").append(id * 2)
                            .append(", note: \"n").append(id % 11).append("\" }");
                }
                insert.append(']');
                client.execute(insert.toString());
                assertEquals(200L, client.query(collection + " | count")
                        .row(0).getLong("count"));
                SonicResult selected = client.query(collection
                        + " | where value >= 300 | agg count() as n, sum(value) as total");
                assertEquals(51L, selected.row(0).getLong("n"));
                assertEquals(17_850L, selected.row(0).getLong("total"));
                assertEquals(18L, client.query(collection
                        + " | where note == \"n5\" | count").row(0).getLong("count"));
            } finally {
                client.execute("drop collection " + collection);
            }
        }
    }

    @Test
    void aValueLargerThanOneStorageEntryRoundTrips() {
        try (SonicClient client = client()) {
            String collection = unique("large_");
            try {
                client.execute("create collection " + collection
                        + " { id: u64 primary, body: string(40000) }");
                String body = "a".repeat(20_000);
                client.execute(collection + " | insert { id: 1, body: $1 }",
                        SonicValue.string(body));
                SonicResult result = client.query(
                        collection + " | get id=1 | pick body");
                assertEquals(body.length(), result.row(0).getString("body").length());
                assertEquals(body, result.row(0).getString("body"));
            } finally {
                client.execute("drop collection " + collection);
            }
        }
    }

    @Test
    void keepAliveRotationIsTransparent() {
        try (SonicClient client = client()) {
            for (int index = 0; index < 600; index++) {
                SonicResult result = client.query("demo | count");
                assertEquals(2L, result.row(0).getLong("count"));
            }
            assertTrue(client.metrics().completed() >= 600);
        }
    }

    @Test
    void errorsCarryAStableCodeAndRequestId() {
        try (SonicClient client = client()) {
            SonicException error = assertThrows(
                    SonicException.class, () -> client.query("demo | nonsense"));
            assertEquals("query_error", error.code());
            assertNotNull(error.requestId());
            assertNotNull(error.queryId());
        }
    }

    @Test
    void theRawJsonIsAvailableForAdvancedCallers() {
        try (SonicClient client = client()) {
            String raw = client.rawQuery("demo | count");
            assertTrue(raw.contains("\"query_id\""), raw);
            assertTrue(raw.contains("\"U64\":2"), raw);
        }
    }
}
