package dev.spyddb;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.List;
import java.util.zip.CRC32C;
import org.junit.jupiter.api.Test;

class SpydWireCodecTest {
    @Test
    void requestFramingWritesMagicLengthAndHardwareCrc32c() {
        SpydWireCodec.FrameWriter w = new SpydWireCodec.FrameWriter();
        int total =
                SpydWireCodec.encodeQuery(
                        w,
                        42L,
                        "tasks | where id == $1",
                        List.of(SpydValue.u64(99L), SpydValue.text("hi")));
        byte[] frame = Arrays.copyOf(w.buffer(), total);
        assertEquals('S', frame[0]);
        assertEquals('P', frame[1]);
        assertEquals('D', frame[2]);
        assertEquals('2', frame[3]);
        int bodyLen = SpydWireCodec.readIntBE(frame, 4);
        assertEquals(total - SpydWireCodec.HEADER_BYTES, bodyLen);

        CRC32C crc = new CRC32C();
        crc.update(frame, SpydWireCodec.HEADER_BYTES, bodyLen);
        assertEquals((int) crc.getValue(), SpydWireCodec.readIntBE(frame, 8));

        SpydWireCodec.Reader r =
                new SpydWireCodec.Reader(frame, SpydWireCodec.HEADER_BYTES, bodyLen);
        assertEquals(SpydWireCodec.REQ_QUERY, r.u8());
        assertEquals(42L, r.i64());
        assertEquals("tasks | where id == $1", r.str());
        assertEquals(2L, r.u32());
        assertEquals(SpydValue.u64(99L), r.value(0));
        assertEquals(SpydValue.text("hi"), r.value(0));
        r.ensureEof();
    }

    @Test
    void binaryValuesRoundTripThroughWriterAndReader() {
        List<SpydValue> values =
                List.of(
                        SpydValue.NULL,
                        SpydValue.bool(true),
                        SpydValue.bool(false),
                        SpydValue.u8(200),
                        SpydValue.u16(60000),
                        SpydValue.u32(4_000_000_000L),
                        SpydValue.u64(new BigInteger("18446744073709551615")),
                        SpydValue.i8((byte) -7),
                        SpydValue.i16((short) -1234),
                        SpydValue.i32(-999_999),
                        SpydValue.i64(-9_000_000_000_000L),
                        SpydValue.f32(1.25f),
                        SpydValue.f64(3.141592653589793),
                        SpydValue.decimal(new BigDecimal("-123456789012345.67")),
                        SpydValue.string("Ada"),
                        SpydValue.text("Hello, SpydWire!"),
                        SpydValue.bytes(new byte[] {0, 1, (byte) 0xFE, (byte) 0xFF}),
                        SpydValue.timestamp(Instant.parse("2026-11-25T12:34:56.789123Z")),
                        SpydValue.date(LocalDate.of(2026, 11, 25)),
                        SpydValue.json("{\"ok\":true}"),
                        SpydValue.vector(new float[] {0.5f, -1.5f}),
                        SpydValue.geo(23.8103, 90.4125),
                        SpydValue.enumValue(3));
        SpydWireCodec.FrameWriter w = new SpydWireCodec.FrameWriter();
        w.reset();
        for (SpydValue v : values) {
            w.value(v);
        }
        int total = w.finishFrame();
        SpydWireCodec.Reader r =
                new SpydWireCodec.Reader(
                        w.buffer(), SpydWireCodec.HEADER_BYTES, total - SpydWireCodec.HEADER_BYTES);
        for (SpydValue expected : values) {
            assertEquals(expected, r.value(0));
        }
        r.ensureEof();
    }

    @Test
    void decodeResultAndControlResponses() throws Exception {
        SpydWireCodec.FrameWriter w = new SpydWireCodec.FrameWriter();
        w.reset();
        w.u8(SpydWireCodec.RESP_RESULT);
        w.u64(7L);
        w.u64(1L);
        w.bool(true);
        w.str("1 row");
        w.u32(2);
        w.str("id");
        w.str("U64");
        w.str("tags");
        w.str("String { max_len: None }");
        w.u32(1);
        w.u32(2);
        w.u8(SpydWireCodec.VAL_U64);
        w.u64(-1L); // u64::MAX
        w.u8(SpydWireCodec.VAL_UUID);
        byte[] uuid = new byte[16];
        uuid[0] = 0x12;
        uuid[15] = 0x34;
        for (byte b : uuid) {
            w.u8(b & 0xFF);
        }
        int total = w.finishFrame();
        byte[] header = Arrays.copyOf(w.buffer(), SpydWireCodec.HEADER_BYTES);
        SpydWireCodec.WireMessage decoded =
                SpydWireCodec.verifyAndDecodeFrame(
                        header,
                        w.buffer(),
                        SpydWireCodec.HEADER_BYTES,
                        total - SpydWireCodec.HEADER_BYTES,
                        1024 * 1024,
                        2L,
                        new CRC32C());
        assertTrue(decoded instanceof SpydWireCodec.ResultMessage);
        SpydResult res = ((SpydWireCodec.ResultMessage) decoded).result();
        assertEquals(7L, res.queryId());
        assertEquals(1L, res.affected());
        assertEquals("1 row", res.message());
        assertEquals(1, res.size());
        assertEquals(
                new BigInteger("18446744073709551615"), res.row(0).value("id").raw());
        assertEquals("12000000-0000-0000-0000-000000000034", res.row(0).getString("tags"));

        // Prepared statement response.
        w.reset();
        w.u8(SpydWireCodec.RESP_STATEMENT_PREPARED);
        w.u64(8L);
        w.u64(99L);
        w.bool(true);
        w.u32(1);
        w.str("c");
        w.str("I64");
        int prepLen = w.finishFrame();
        SpydWireCodec.WireMessage prep =
                SpydWireCodec.decodeResponseBinary(
                        w.buffer(),
                        SpydWireCodec.HEADER_BYTES,
                        prepLen - SpydWireCodec.HEADER_BYTES,
                        0L);
        assertTrue(prep instanceof SpydWireCodec.StatementPrepared);
        SpydWireCodec.StatementPrepared sp = (SpydWireCodec.StatementPrepared) prep;
        assertEquals(99L, sp.statementId());
        assertTrue(sp.readOnly());
        assertEquals(1, sp.columns().size());
    }

    @Test
    void rejectsTamperedCrcOversizedBadBoolDepthAndTrailingBytes() {
        SpydWireCodec.FrameWriter w = new SpydWireCodec.FrameWriter();
        int total = SpydWireCodec.encodePing(w);
        byte[] frame = Arrays.copyOf(w.buffer(), total);
        byte[] header = Arrays.copyOf(frame, SpydWireCodec.HEADER_BYTES);
        byte[] body = Arrays.copyOfRange(frame, SpydWireCodec.HEADER_BYTES, total);

        // Oversized rejected before read.
        assertThrows(
                SpydException.class,
                () ->
                        SpydWireCodec.verifyAndDecodeFrame(
                                header, body, 0, body.length, 0, 0L, new CRC32C()));

        // Corrupted payload rejected by CRC32C.
        byte[] damaged = body.clone();
        damaged[0] ^= 0x01;
        assertThrows(
                SpydException.class,
                () ->
                        SpydWireCodec.verifyAndDecodeFrame(
                                header, damaged, 0, damaged.length, 1024, 0L, new CRC32C()));

        // Invalid boolean byte rejected.
        w.reset();
        w.u8(SpydWireCodec.VAL_BOOL);
        w.u8(2);
        int badBool = w.finishFrame();
        SpydWireCodec.Reader rBool =
                new SpydWireCodec.Reader(
                        w.buffer(), SpydWireCodec.HEADER_BYTES, badBool - SpydWireCodec.HEADER_BYTES);
        assertThrows(SpydException.class, () -> rBool.value(0));

        // Excessive array nesting rejected.
        w.reset();
        for (int i = 0; i <= SpydWireCodec.MAX_BINARY_DEPTH + 1; i++) {
            w.u8(SpydWireCodec.VAL_ARRAY);
            w.u32(1);
        }
        w.u8(SpydWireCodec.VAL_NULL);
        int deepLen = w.finishFrame();
        SpydWireCodec.Reader rDeep =
                new SpydWireCodec.Reader(
                        w.buffer(), SpydWireCodec.HEADER_BYTES, deepLen - SpydWireCodec.HEADER_BYTES);
        assertThrows(SpydException.class, () -> rDeep.value(0));

        // Trailing bytes rejected.
        w.reset();
        w.u8(SpydWireCodec.RESP_PONG);
        w.u8(0xAA);
        int tailLen = w.finishFrame();
        assertThrows(
                SpydException.class,
                () ->
                        SpydWireCodec.decodeResponseBinary(
                                w.buffer(),
                                SpydWireCodec.HEADER_BYTES,
                                tailLen - SpydWireCodec.HEADER_BYTES,
                                0L));

        // Decimal scale > 38 rejected.
        w.reset();
        w.u8(SpydWireCodec.VAL_DECIMAL);
        w.i128(BigInteger.TEN);
        w.u8(39);
        int badScale = w.finishFrame();
        SpydWireCodec.Reader rScale =
                new SpydWireCodec.Reader(
                        w.buffer(), SpydWireCodec.HEADER_BYTES, badScale - SpydWireCodec.HEADER_BYTES);
        assertThrows(SpydException.class, () -> rScale.value(0));
    }

    @Test
    void uriParserHandlesSchemesAndQueryOptions() {
        SpydWireClient c =
                SpydWireClient.connect(
                        "spydwire://secret-tok@localhost:5433?tls=true&server_name=localhost&max_pool_size=16");
        assertEquals(0, c.openConnectionCount());
        c.close();
        assertNull(SpydValue.NULL.asString());
        assertFalse(SpydValue.bool(false).asBoolean());
        assertThrows(IllegalArgumentException.class, () -> SpydWireClient.connect("http://localhost:5433"));
    }
}
