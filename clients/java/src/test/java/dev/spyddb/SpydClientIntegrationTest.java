package dev.spyddb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

@EnabledIfEnvironmentVariable(named = "SPYD_URL", matches = ".+")
class SpydClientIntegrationTest {
    private static boolean createdDemo;

    @BeforeAll
    static void ensureDemoFixture() {
        try (SpydClient client = client()) {
            if (client.catalog().table("demo") == null) {
                client.execute("create collection demo { id: u64 primary, name: string(40) }");
                client.execute(
                        "demo | insert [{ id: 1, name: \"Ada\" }, { id: 2, name: \"Grace\" }]");
                createdDemo = true;
            }
        }
    }

    @AfterAll
    static void removeDemoFixture() {
        if (createdDemo) {
            try (SpydClient client = client()) {
                client.execute("drop collection if exists demo");
            }
        }
    }

    private static SpydClient client() {
        SpydClient.Builder builder = SpydClient.builder()
                .endpoint(System.getenv("SPYD_URL"))
                .tokenFromEnv("SPYD_TOKEN")
                .requestTimeout(java.time.Duration.ofSeconds(20));
        String ca = System.getenv("SPYD_CA");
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
        try (SpydClient client = client()) {
            SpydHealth health = client.health();
            assertTrue(health.healthy(), health.toString());
            assertTrue(health.serviceable(), health.toString());
            SpydCatalog catalog = client.catalog();
            assertNotNull(catalog.table("demo"), "the demo collection is in the container");
        }
    }

    @Test
    void queriesAndBoundParametersUseSpydQL() {
        try (SpydClient client = client()) {
            SpydResult all = client.query("demo | sort id | pick id, name");
            assertEquals(2, all.size());
            assertEquals(1L, all.row(0).getLong("id"));
            assertEquals("Ada", all.row(0).getString("name"));
            assertEquals(2L, all.rows().get(1).getLong("id"));

            SpydResult one = client.query(
                    "demo | where id == $1 | pick id, name", SpydValue.u64(2));
            assertEquals(1, one.size());
            assertEquals("Grace", one.row(0).getString("name"));
            assertEquals(2L, one.rows().get(0).getLong("id"));

            List<Long> ids = new ArrayList<>();
            SpydSummary summary = client.stream(
                    "demo | sort id | pick id", row -> ids.add(row.getLong("id")));
            assertEquals(List.of(1L, 2L), ids);
            assertEquals(0, summary.affected());
            assertTrue(client.metrics().requests() > 0);
            assertTrue(client.metrics().completed() > 0);
        }
    }

    @Test
    void writesReturnColumnsAndRows() {
        try (SpydClient client = client()) {
            String collection = unique("sdk_");
            try {
                client.execute("create collection " + collection
                        + " { id: u64 primary, name: string(40) }");
                SpydSummary inserted = client.execute(collection
                        + " | insert [{ id: 1, name: \"Ada\" }, { id: 2, name: \"Grace\" }]");
                assertEquals(2, inserted.affected());
                assertTrue(inserted.queryId() > 0);

                SpydResult returned = client.query(collection
                        + " | insert { id: 3, name: \"Linus\" } | returning id, name");
                assertEquals(1, returned.size());
                assertEquals("id", returned.columns().get(0).name());
                assertEquals(SpydType.Kind.U64, returned.columns().get(0).type().kind());
                assertEquals(3L, returned.row(0).getLong("id"));

                SpydResult read = client.query(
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
        try (SpydClient client = client()) {
            SpydQuery query = client.submit("demo | count");
            assertTrue(query.id() > 0);
            SpydResult result = query.get();
            assertEquals(query.id(), result.queryId());
            assertNotNull(result.requestId());
            assertFalse(client.cancel(999_999_999L), "an unknown query id is not running");
        }
    }

    @Test
    void preparedReadsReuseThePlanAndRecoverFromDdl() {
        try (SpydClient client = client();
                SpydPreparedStatement prepared = client.prepare(
                        "demo | where id == $1 | pick id, name")) {
            assertTrue(prepared.readOnly());
            assertEquals(1, prepared.execute(SpydValue.u64(1)).size());
            assertEquals("Grace", prepared.execute(SpydValue.u64(2)).row(0).getString("name"));

            String collection = unique("prep_");
            client.execute("create collection " + collection
                    + " { id: u64 primary, name: string(40) }");
            try {
                // The DDL bumps the catalog generation. The handle reprepares
                // the same SpydQL text and retries once.
                SpydResult after = prepared.execute(SpydValue.u64(1));
                assertEquals(1, after.size());
                assertEquals("Ada", after.row(0).getString("name"));
            } finally {
                client.execute("drop collection " + collection);
            }
        }
    }

    @Test
    void aPreparedWriteIsExecuted() {
        try (SpydClient client = client()) {
            String collection = unique("prepw_");
            try {
                client.execute("create collection " + collection
                        + " { id: u64 primary, name: string(40) }");
                try (SpydPreparedStatement prepared = client.prepare(collection
                        + " | insert { id: 1, name: \"Ada\" }")) {
                    assertFalse(prepared.readOnly());
                    SpydResult written = prepared.execute();
                    assertEquals(1, written.affected());
                    SpydResult counted = client.query(collection + " | count");
                    assertEquals(1L, counted.row(0).getLong("count"));
                }
            } finally {
                client.execute("drop collection " + collection);
            }
        }
    }

    @Test
    void columnarFilterAndAggregateRoundTrip() {
        try (SpydClient client = client()) {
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
                SpydResult selected = client.query(collection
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
        try (SpydClient client = client()) {
            String collection = unique("large_");
            try {
                client.execute("create collection " + collection
                        + " { id: u64 primary, body: string(40000) }");
                String body = "a".repeat(20_000);
                client.execute(collection + " | insert { id: 1, body: $1 }",
                        SpydValue.string(body));
                SpydResult result = client.query(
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
        try (SpydClient client = client()) {
            for (int index = 0; index < 600; index++) {
                SpydResult result = client.query("demo | count");
                assertEquals(2L, result.row(0).getLong("count"));
            }
            assertTrue(client.metrics().completed() >= 600);
        }
    }

    @Test
    void errorsCarryAStableCodeAndRequestId() {
        try (SpydClient client = client()) {
            SpydException error = assertThrows(
                    SpydException.class, () -> client.query("demo | nonsense"));
            assertEquals("query_error", error.code());
            assertNotNull(error.requestId());
            assertNotNull(error.queryId());
        }
    }

    @Test
    void theRawJsonIsAvailableForAdvancedCallers() {
        try (SpydClient client = client()) {
            String raw = client.rawQuery("demo | count");
            assertTrue(raw.contains("\"query_id\""), raw);
            assertTrue(raw.contains("\"rows\":[[2]]") || raw.contains("\"U64\":2"), raw);
        }
    }
}
