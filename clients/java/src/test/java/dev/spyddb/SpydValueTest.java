package dev.spyddb;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonParser;
import java.io.StringWriter;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.time.LocalDate;
import org.junit.jupiter.api.Test;

class SpydValueTest {
    private static SpydValue roundTrip(SpydValue value) throws Exception {
        StringWriter out = new StringWriter();
        try (JsonGenerator generator = SpydJson.FACTORY.createGenerator(out)) {
            generator.writeStartArray();
            value.encode(generator);
            generator.writeEndArray();
        }
        String json = out.toString();
        try (JsonParser parser = SpydJson.FACTORY.createParser(json)) {
            assertEquals(com.fasterxml.jackson.core.JsonToken.START_ARRAY, parser.nextToken());
            parser.nextToken();
            return SpydValue.decode(parser);
        }
    }

    @Test
    void everyTagRoundTrips() throws Exception {
        assertEquals(SpydValue.NULL, roundTrip(SpydValue.NULL));
        assertEquals(SpydValue.bool(true), roundTrip(SpydValue.bool(true)));
        assertEquals(SpydValue.u8(200), roundTrip(SpydValue.u8(200)));
        assertEquals(SpydValue.u16(60000), roundTrip(SpydValue.u16(60000)));
        assertEquals(SpydValue.u32(4_000_000_000L), roundTrip(SpydValue.u32(4_000_000_000L)));
        assertEquals(SpydValue.u64(Long.MAX_VALUE), roundTrip(SpydValue.u64(Long.MAX_VALUE)));
        assertEquals(SpydValue.i8((byte) -5), roundTrip(SpydValue.i8((byte) -5)));
        assertEquals(SpydValue.i16((short) -300), roundTrip(SpydValue.i16((short) -300)));
        assertEquals(SpydValue.i32(-7), roundTrip(SpydValue.i32(-7)));
        assertEquals(SpydValue.i64(-9_000_000_000L), roundTrip(SpydValue.i64(-9_000_000_000L)));
        assertEquals(SpydValue.f32(1.5f), roundTrip(SpydValue.f32(1.5f)));
        assertEquals(SpydValue.f64(2.25), roundTrip(SpydValue.f64(2.25)));
        assertEquals(
                SpydValue.decimal(new BigDecimal("123.45")),
                roundTrip(SpydValue.decimal(new BigDecimal("123.45"))));
        assertEquals(SpydValue.string("Ada"), roundTrip(SpydValue.string("Ada")));
        assertEquals(SpydValue.text("Grace"), roundTrip(SpydValue.text("Grace")));
        assertArrayEquals(
                new byte[] {0, 1, (byte) 255},
                roundTrip(SpydValue.bytes(new byte[] {0, 1, (byte) 255})).asBytes());
        assertEquals(
                SpydValue.timestamp(Instant.parse("2026-11-01T09:00:00.123456Z")),
                roundTrip(SpydValue.timestamp(Instant.parse("2026-11-01T09:00:00.123456Z"))));
        assertEquals(
                SpydValue.date(LocalDate.of(2026, 11, 1)),
                roundTrip(SpydValue.date(LocalDate.of(2026, 11, 1))));
        assertEquals(
                SpydValue.enumValue(2), roundTrip(SpydValue.enumValue(2)));
        assertTrue(roundTrip(SpydValue.json("{\"a\":1}")).asJson().contains("\"a\""));
        assertArrayEquals(
                new float[] {0.5f, 1.5f},
                roundTrip(SpydValue.vector(new float[] {0.5f, 1.5f})).asVector());
        assertEquals(
                new SpydGeo(51.5, -0.12), roundTrip(SpydValue.geo(51.5, -0.12)).asGeo());
    }

    @Test
    void aU64BeyondLongIsKeptAsBigInteger() throws Exception {
        SpydValue value = roundTrip(SpydValue.u64(new BigInteger("18446744073709551615")));
        assertEquals(SpydValue.Kind.U64, value.kind());
        assertEquals(new BigInteger("18446744073709551615"), value.raw());
        assertEquals(new BigInteger("18446744073709551615"), value.asBigDecimal().toBigInteger());
    }

    @Test
    void nullConvertsToEveryDefault() {
        assertNull(SpydValue.NULL.asString());
        assertEquals(0L, SpydValue.NULL.asLong());
        assertEquals(0, SpydValue.NULL.asInt());
        assertEquals(0.0, SpydValue.NULL.asDouble());
        assertEquals(false, SpydValue.NULL.asBoolean());
        assertNull(SpydValue.NULL.asBytes());
        assertNull(SpydValue.NULL.asInstant());
    }

    @Test
    void debugOutputRedactsBulkPayloads() {
        assertTrue(SpydValue.string("secret").toString().contains("redacted") == false);
        assertTrue(SpydValue.string("secret").toString().contains("6 chars"));
        assertTrue(SpydValue.bytes(new byte[10]).toString().contains("10"));
        assertTrue(SpydValue.json("{\"secret\":true}").toString().contains("chars"));
    }
}
