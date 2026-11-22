package dev.sonicdb;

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

class SonicValueTest {
    private static SonicValue roundTrip(SonicValue value) throws Exception {
        StringWriter out = new StringWriter();
        try (JsonGenerator generator = SonicJson.FACTORY.createGenerator(out)) {
            generator.writeStartArray();
            value.encode(generator);
            generator.writeEndArray();
        }
        String json = out.toString();
        try (JsonParser parser = SonicJson.FACTORY.createParser(json)) {
            assertEquals(com.fasterxml.jackson.core.JsonToken.START_ARRAY, parser.nextToken());
            parser.nextToken();
            return SonicValue.decode(parser);
        }
    }

    @Test
    void everyTagRoundTrips() throws Exception {
        assertEquals(SonicValue.NULL, roundTrip(SonicValue.NULL));
        assertEquals(SonicValue.bool(true), roundTrip(SonicValue.bool(true)));
        assertEquals(SonicValue.u8(200), roundTrip(SonicValue.u8(200)));
        assertEquals(SonicValue.u16(60000), roundTrip(SonicValue.u16(60000)));
        assertEquals(SonicValue.u32(4_000_000_000L), roundTrip(SonicValue.u32(4_000_000_000L)));
        assertEquals(SonicValue.u64(Long.MAX_VALUE), roundTrip(SonicValue.u64(Long.MAX_VALUE)));
        assertEquals(SonicValue.i8((byte) -5), roundTrip(SonicValue.i8((byte) -5)));
        assertEquals(SonicValue.i16((short) -300), roundTrip(SonicValue.i16((short) -300)));
        assertEquals(SonicValue.i32(-7), roundTrip(SonicValue.i32(-7)));
        assertEquals(SonicValue.i64(-9_000_000_000L), roundTrip(SonicValue.i64(-9_000_000_000L)));
        assertEquals(SonicValue.f32(1.5f), roundTrip(SonicValue.f32(1.5f)));
        assertEquals(SonicValue.f64(2.25), roundTrip(SonicValue.f64(2.25)));
        assertEquals(
                SonicValue.decimal(new BigDecimal("123.45")),
                roundTrip(SonicValue.decimal(new BigDecimal("123.45"))));
        assertEquals(SonicValue.string("Ada"), roundTrip(SonicValue.string("Ada")));
        assertEquals(SonicValue.text("Grace"), roundTrip(SonicValue.text("Grace")));
        assertArrayEquals(
                new byte[] {0, 1, (byte) 255},
                roundTrip(SonicValue.bytes(new byte[] {0, 1, (byte) 255})).asBytes());
        assertEquals(
                SonicValue.timestamp(Instant.parse("2026-11-01T09:00:00.123456Z")),
                roundTrip(SonicValue.timestamp(Instant.parse("2026-11-01T09:00:00.123456Z"))));
        assertEquals(
                SonicValue.date(LocalDate.of(2026, 11, 1)),
                roundTrip(SonicValue.date(LocalDate.of(2026, 11, 1))));
        assertEquals(
                SonicValue.enumValue(2), roundTrip(SonicValue.enumValue(2)));
        assertTrue(roundTrip(SonicValue.json("{\"a\":1}")).asJson().contains("\"a\""));
        assertArrayEquals(
                new float[] {0.5f, 1.5f},
                roundTrip(SonicValue.vector(new float[] {0.5f, 1.5f})).asVector());
        assertEquals(
                new SonicGeo(51.5, -0.12), roundTrip(SonicValue.geo(51.5, -0.12)).asGeo());
    }

    @Test
    void aU64BeyondLongIsKeptAsBigInteger() throws Exception {
        SonicValue value = roundTrip(SonicValue.u64(new BigInteger("18446744073709551615")));
        assertEquals(SonicValue.Kind.U64, value.kind());
        assertEquals(new BigInteger("18446744073709551615"), value.raw());
        assertEquals(new BigInteger("18446744073709551615"), value.asBigDecimal().toBigInteger());
    }

    @Test
    void nullConvertsToEveryDefault() {
        assertNull(SonicValue.NULL.asString());
        assertEquals(0L, SonicValue.NULL.asLong());
        assertEquals(0, SonicValue.NULL.asInt());
        assertEquals(0.0, SonicValue.NULL.asDouble());
        assertEquals(false, SonicValue.NULL.asBoolean());
        assertNull(SonicValue.NULL.asBytes());
        assertNull(SonicValue.NULL.asInstant());
    }

    @Test
    void debugOutputRedactsBulkPayloads() {
        assertTrue(SonicValue.string("secret").toString().contains("redacted") == false);
        assertTrue(SonicValue.string("secret").toString().contains("6 chars"));
        assertTrue(SonicValue.bytes(new byte[10]).toString().contains("10"));
        assertTrue(SonicValue.json("{\"secret\":true}").toString().contains("chars"));
    }
}
