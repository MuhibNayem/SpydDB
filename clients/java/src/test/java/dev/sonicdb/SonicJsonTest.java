package dev.sonicdb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class SonicJsonTest {
    private static final String RESULT = "{\"query_id\":7,"
            + "\"columns\":[{\"name\":\"id\",\"data_type\":\"U64\"},"
            + "{\"name\":\"name\",\"data_type\":\"String { max_len: Some(40) }\"}],"
            + "\"rows\":[[{\"U64\":1},{\"String\":\"Ada\"}],[{\"U64\":2},{\"String\":\"Grace\"}]],"
            + "\"affected\":0,\"message\":null,\"elapsed_ms\":3}";

    @Test
    void parsesAResultWithoutAnIntermediateTree() throws Exception {
        SonicJson.Parsed parsed = SonicJson.parse(
                new ByteArrayInputStream(RESULT.getBytes(StandardCharsets.UTF_8)), 1 << 20, null);
        assertEquals(7, parsed.queryId());
        assertEquals(2, parsed.columns().size());
        assertEquals("U64", parsed.columns().get(0).type().raw());
        assertEquals(2, parsed.rows().size());
        assertEquals(1, parsed.rows().get(0).getLong("id"));
        assertEquals("Grace", parsed.rows().get(1).getString("name"));
        assertEquals(3, parsed.elapsedMillis());
    }

    @Test
    void streamsRowsToTheConsumer() throws Exception {
        List<Long> ids = new ArrayList<>();
        SonicJson.Parsed parsed = SonicJson.parse(
                new ByteArrayInputStream(RESULT.getBytes(StandardCharsets.UTF_8)),
                1 << 20,
                row -> ids.add(row.getLong("id")));
        assertEquals(List.of(1L, 2L), ids);
        assertTrue(parsed.rows().isEmpty());
        assertEquals(7, parsed.queryId());
    }

    @Test
    void refusesAResponsePastTheLimit() {
        assertThrows(
                SonicJson.TooLargeException.class,
                () -> SonicJson.parse(
                        new ByteArrayInputStream(RESULT.getBytes(StandardCharsets.UTF_8)), 16, null));
    }

    @Test
    void parsesACatalog() throws Exception {
        String json = "{\"collections\":[{\"name\":\"demo\","
                + "\"fields\":[{\"name\":\"id\",\"data_type\":\"U64\",\"nullable\":false,"
                + "\"primary_key\":true,\"auto_increment\":true,\"encrypted\":false}],"
                + "\"indexes\":[{\"name\":\"by_name\",\"fields\":[\"name\"],"
                + "\"unique\":true,\"kind\":\"btree\",\"building\":false}]}]}";
        SonicCatalog catalog = SonicJson.catalog(
                new ByteArrayInputStream(json.getBytes(StandardCharsets.UTF_8)), 1 << 20);
        assertEquals(1, catalog.size());
        SonicCatalog.Table table = catalog.table("demo");
        assertEquals(SonicType.Kind.U64, table.field("id").type().kind());
        assertTrue(table.field("id").primaryKey());
        assertTrue(table.indexes().get(0).unique());
        assertEquals(List.of("name"), table.indexes().get(0).fields());
    }

    @Test
    void parsesHealthAndErrors() throws Exception {
        SonicHealth health = SonicJson.health(
                new ByteArrayInputStream(
                        "{\"status\":\"ok\",\"draining\":false,\"storage\":\"ok\",\"version\":\"0.1.0\"}"
                                .getBytes(StandardCharsets.UTF_8)),
                1 << 20);
        assertTrue(health.healthy());
        assertTrue(health.serviceable());
        assertEquals("0.1.0", health.version());

        SonicJson.ErrorInfo error = SonicJson.error(
                new ByteArrayInputStream(
                        ("{\"error\":{\"code\":\"permission_denied\",\"message\":\"no\"},"
                                        + "\"request_id\":\"req-1\",\"query_id\":9}")
                                .getBytes(StandardCharsets.UTF_8)),
                1 << 20,
                "fallback");
        assertEquals("permission_denied", error.code());
        assertEquals("no", error.message());
        assertEquals("req-1", error.requestId());
        assertEquals(9L, error.queryId());
    }
}
