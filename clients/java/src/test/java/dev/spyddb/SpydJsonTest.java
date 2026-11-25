package dev.spyddb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class SpydJsonTest {
    private static final String RESULT = "{\"query_id\":7,"
            + "\"columns\":[{\"name\":\"id\",\"data_type\":\"U64\"},"
            + "{\"name\":\"name\",\"data_type\":\"String { max_len: Some(40) }\"}],"
            + "\"rows\":[[{\"U64\":1},{\"String\":\"Ada\"}],[{\"U64\":2},{\"String\":\"Grace\"}]],"
            + "\"affected\":0,\"message\":null,\"elapsed_ms\":3}";

    @Test
    void parsesAResultWithoutAnIntermediateTree() throws Exception {
        SpydJson.Parsed parsed = SpydJson.parse(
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
        SpydJson.Parsed parsed = SpydJson.parse(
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
                SpydJson.TooLargeException.class,
                () -> SpydJson.parse(
                        new ByteArrayInputStream(RESULT.getBytes(StandardCharsets.UTF_8)), 16, null));
    }

    @Test
    void parsesACatalog() throws Exception {
        String json = "{\"collections\":[{\"name\":\"demo\","
                + "\"fields\":[{\"name\":\"id\",\"data_type\":\"U64\",\"nullable\":false,"
                + "\"primary_key\":true,\"auto_increment\":true,\"encrypted\":false}],"
                + "\"indexes\":[{\"name\":\"by_name\",\"fields\":[\"name\"],"
                + "\"unique\":true,\"kind\":\"btree\",\"building\":false}]}]}";
        SpydCatalog catalog = SpydJson.catalog(
                new ByteArrayInputStream(json.getBytes(StandardCharsets.UTF_8)), 1 << 20);
        assertEquals(1, catalog.size());
        SpydCatalog.Table table = catalog.table("demo");
        assertEquals(SpydType.Kind.U64, table.field("id").type().kind());
        assertTrue(table.field("id").primaryKey());
        assertTrue(table.indexes().get(0).unique());
        assertEquals(List.of("name"), table.indexes().get(0).fields());
    }

    @Test
    void parsesHealthAndErrors() throws Exception {
        SpydHealth health = SpydJson.health(
                new ByteArrayInputStream(
                        "{\"status\":\"ok\",\"draining\":false,\"storage\":\"ok\",\"version\":\"0.1.0\"}"
                                .getBytes(StandardCharsets.UTF_8)),
                1 << 20);
        assertTrue(health.healthy());
        assertTrue(health.serviceable());
        assertEquals("0.1.0", health.version());

        SpydJson.ErrorInfo error = SpydJson.error(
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

    @Test
    void parsesCompactHttpScalarAndMixedComplexRows() throws Exception {
        String compact = "{\"query_id\":12,"
                + "\"columns\":["
                + "{\"name\":\"id\",\"data_type\":\"U64\"},"
                + "{\"name\":\"count_delta\",\"data_type\":\"I64\"},"
                + "{\"name\":\"ratio\",\"data_type\":\"F64\"},"
                + "{\"name\":\"active\",\"data_type\":\"Bool\"},"
                + "{\"name\":\"name\",\"data_type\":\"String { max_len: Some(40) }\"},"
                + "{\"name\":\"note\",\"data_type\":\"Text\"},"
                + "{\"name\":\"created_at\",\"data_type\":\"Timestamp\"},"
                + "{\"name\":\"amount\",\"data_type\":\"Decimal { precision: 12, scale: 2 }\"}"
                + "],"
                + "\"rows\":["
                + "[18446744073709551000,-42,1.5,true,\"Ada\",\"Null\",{\"Timestamp\":1767323045000000},{\"Decimal\":{\"mantissa\":12345,\"scale\":2}}],"
                + "[2,10,0.0,false,\"Null\",null,null,null]"
                + "],"
                + "\"affected\":0,\"message\":null,\"elapsed_ms\":1}";
        SpydJson.Parsed parsed = SpydJson.parse(
                new ByteArrayInputStream(compact.getBytes(StandardCharsets.UTF_8)), 1 << 20, null);
        assertEquals(12, parsed.queryId());
        assertEquals(2, parsed.rows().size());

        SpydRow first = parsed.rows().get(0);
        assertEquals(SpydValue.Kind.U64, first.value("id").kind());
        assertEquals(new BigInteger("18446744073709551000"), first.value("id").raw());
        assertEquals(-42L, first.getLong("count_delta"));
        assertEquals(1.5, first.getDouble("ratio"), 1e-9);
        assertTrue(first.getBoolean("active"));
        assertEquals("Ada", first.getString("name"));
        assertEquals("Null", first.getString("note"));
        assertEquals(Instant.ofEpochSecond(1767323045L), first.getInstant("created_at"));
        assertEquals(new BigDecimal("123.45"), first.getBigDecimal("amount"));

        SpydRow second = parsed.rows().get(1);
        assertEquals(2L, second.getLong("id"));
        assertEquals("Null", second.getString("name"));
        assertTrue(second.isNull("note"));
        assertTrue(second.isNull("created_at"));
        assertTrue(second.isNull("amount"));
    }
}
