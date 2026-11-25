package dev.spyddb;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.zip.CRC32C;

/**
 * Canonical SpydWire v2 ({@code SPD2}) binary encoder and decoder.
 *
 * <p>All integers and IEEE floats are network byte order (big-endian). Length prefixes and
 * collection counts are checked against remaining buffer bounds before allocation, nested arrays
 * are bounded by {@link #MAX_BINARY_DEPTH}, and trailing bytes after a frame payload are refused.
 */
final class SpydWireCodec {
    static final int HEADER_BYTES = 12;
    static final int DEFAULT_MAX_FRAME_BYTES = 64 * 1024 * 1024;
    static final int MAX_BINARY_DEPTH = 32;
    static final int MAX_DECIMAL_SCALE = 38;

    static final byte[] MAGIC_V1 = {'S', 'P', 'D', '1'};
    static final byte[] MAGIC_V2 = {'S', 'P', 'D', '2'};

    // Request opcodes.
    static final int REQ_AUTHENTICATE = 0x01;
    static final int REQ_AUTHENTICATE_PASSWORD = 0x02;
    static final int REQ_AUTHENTICATE_KERBEROS = 0x03;
    static final int REQ_START_SCRAM = 0x04;
    static final int REQ_SCRAM_PROOF = 0x05;
    static final int REQ_PING = 0x10;
    static final int REQ_CANCEL = 0x11;
    static final int REQ_QUERY = 0x12;
    static final int REQ_PREPARE_STATEMENT = 0x13;
    static final int REQ_EXECUTE_PREPARED = 0x14;
    static final int REQ_CLOSE_PREPARED = 0x15;
    static final int REQ_USE_DATABASE = 0x16;
    static final int REQ_BEGIN_TRANSACTION = 0x17;
    static final int REQ_COMMIT_TRANSACTION = 0x18;
    static final int REQ_ROLLBACK_TRANSACTION = 0x19;

    // Response opcodes.
    static final int RESP_AUTHENTICATED = 0x81;
    static final int RESP_SCRAM_CHALLENGE = 0x82;
    static final int RESP_SCRAM_AUTHENTICATED = 0x83;
    static final int RESP_PONG = 0x84;
    static final int RESP_CANCELLED = 0x85;
    static final int RESP_ERROR = 0x86;
    static final int RESP_RESULT = 0x87;
    static final int RESP_STATEMENT_PREPARED = 0x88;
    static final int RESP_STATEMENT_CLOSED = 0x89;
    static final int RESP_DATABASE_SELECTED = 0x8A;
    static final int RESP_TRANSACTION_STATE = 0x8B;
    static final int RESP_PREPARED_2PC = 0x90;
    static final int RESP_DECIDED_2PC = 0x91;
    static final int RESP_APPLIED_2PC = 0x92;

    // Value tags.
    static final int VAL_NULL = 0x00;
    static final int VAL_BOOL = 0x01;
    static final int VAL_U8 = 0x02;
    static final int VAL_U16 = 0x03;
    static final int VAL_U32 = 0x04;
    static final int VAL_U64 = 0x05;
    static final int VAL_I8 = 0x06;
    static final int VAL_I16 = 0x07;
    static final int VAL_I32 = 0x08;
    static final int VAL_I64 = 0x09;
    static final int VAL_F32 = 0x0A;
    static final int VAL_F64 = 0x0B;
    static final int VAL_DECIMAL = 0x0C;
    static final int VAL_STRING = 0x0D;
    static final int VAL_TEXT = 0x0E;
    static final int VAL_BYTES = 0x0F;
    static final int VAL_TIMESTAMP = 0x10;
    static final int VAL_DATE = 0x11;
    static final int VAL_UUID = 0x12;
    static final int VAL_JSON = 0x13;
    static final int VAL_VECTOR = 0x14;
    static final int VAL_GEO_POINT = 0x15;
    static final int VAL_ENUM = 0x16;
    static final int VAL_ARRAY = 0x17;
    static final int VAL_JSON_FALLBACK = 0x18;

    private static final BigInteger UNSIGNED_64_MASK = new BigInteger("FFFFFFFFFFFFFFFF", 16);
    private static final BigInteger MIN_I128 = BigInteger.ONE.shiftLeft(127).negate();
    private static final BigInteger MAX_I128 = BigInteger.ONE.shiftLeft(127).subtract(BigInteger.ONE);

    enum TransactionState {
        BEGUN,
        COMMITTED,
        ROLLED_BACK
    }

    sealed interface WireMessage
            permits Authenticated,
                    ScramChallenge,
                    ScramAuthenticated,
                    Pong,
                    Cancelled,
                    ErrorMessage,
                    ResultMessage,
                    StatementPrepared,
                    StatementClosed,
                    DatabaseSelected,
                    TransactionStateMessage {}

    record Authenticated(String user) implements WireMessage {}

    record ScramChallenge(String serverFirst) implements WireMessage {}

    record ScramAuthenticated(String user, String serverFinal) implements WireMessage {}

    record Pong() implements WireMessage {}

    record Cancelled(long id, boolean found) implements WireMessage {}

    record ErrorMessage(Long id, String code, String message) implements WireMessage {}

    record ResultMessage(SpydResult result) implements WireMessage {}

    record StatementPrepared(long id, long statementId, boolean readOnly, List<SpydColumn> columns)
            implements WireMessage {}

    record StatementClosed(long id, boolean closed) implements WireMessage {}

    record DatabaseSelected(long id, String database) implements WireMessage {}

    record TransactionStateMessage(long id, TransactionState state) implements WireMessage {}

    /** Reusable single-buffer frame encoder that reserves the 12-byte SPD2 header up front. */
    static final class FrameWriter {
        private byte[] buf;
        private int pos;
        private final CRC32C crc = new CRC32C();

        FrameWriter() {
            this(512);
        }

        FrameWriter(int initialCapacity) {
            this.buf = new byte[Math.max(HEADER_BYTES + 64, initialCapacity)];
            this.pos = HEADER_BYTES;
        }

        void reset() {
            pos = HEADER_BYTES;
        }

        byte[] buffer() {
            return buf;
        }

        private void ensure(int extra) {
            int needed = pos + extra;
            if (needed <= buf.length) {
                return;
            }
            int next = buf.length;
            while (next < needed) {
                if (next > Integer.MAX_VALUE / 2) {
                    next = needed;
                    break;
                }
                next <<= 1;
            }
            buf = Arrays.copyOf(buf, next);
        }

        void u8(int value) {
            ensure(1);
            buf[pos++] = (byte) value;
        }

        void bool(boolean value) {
            u8(value ? 1 : 0);
        }

        void u16(int value) {
            ensure(2);
            buf[pos++] = (byte) (value >>> 8);
            buf[pos++] = (byte) value;
        }

        void i16(short value) {
            u16(value);
        }

        void u32(long value) {
            i32((int) value);
        }

        void i32(int value) {
            ensure(4);
            putIntBE(buf, pos, value);
            pos += 4;
        }

        void u64(long value) {
            i64(value);
        }

        void i64(long value) {
            ensure(8);
            putLongBE(buf, pos, value);
            pos += 8;
        }

        void f32(float value) {
            i32(Float.floatToRawIntBits(value));
        }

        void f64(double value) {
            i64(Double.doubleToRawLongBits(value));
        }

        void bytes(byte[] data) {
            u32(data.length);
            ensure(data.length);
            System.arraycopy(data, 0, buf, pos, data.length);
            pos += data.length;
        }

        void str(String value) {
            byte[] encoded = value.getBytes(StandardCharsets.UTF_8);
            u32(encoded.length);
            ensure(encoded.length);
            System.arraycopy(encoded, 0, buf, pos, encoded.length);
            pos += encoded.length;
        }

        void i128(BigInteger value) {
            if (value.compareTo(MIN_I128) < 0 || value.compareTo(MAX_I128) > 0) {
                throw protocolError("decimal mantissa exceeds 128-bit signed range");
            }
            byte[] raw = value.toByteArray();
            ensure(16);
            byte signPad = (byte) (value.signum() < 0 ? 0xFF : 0x00);
            int padCount = 16 - raw.length;
            if (padCount >= 0) {
                Arrays.fill(buf, pos, pos + padCount, signPad);
                System.arraycopy(raw, 0, buf, pos + padCount, raw.length);
            } else {
                // BigInteger may prepend a sign byte if positive with bit 127 pattern; raw is <= 17 bytes.
                System.arraycopy(raw, raw.length - 16, buf, pos, 16);
            }
            pos += 16;
        }

        void value(SpydValue value) {
            if (value == null || value.kind() == SpydValue.Kind.NULL) {
                u8(VAL_NULL);
                return;
            }
            switch (value.kind()) {
                case NULL -> u8(VAL_NULL);
                case BOOL -> {
                    u8(VAL_BOOL);
                    bool((Boolean) value.raw());
                }
                case U8 -> {
                    u8(VAL_U8);
                    u8(((Number) value.raw()).intValue());
                }
                case U16 -> {
                    u8(VAL_U16);
                    u16(((Number) value.raw()).intValue());
                }
                case U32 -> {
                    u8(VAL_U32);
                    u32(((Number) value.raw()).longValue());
                }
                case U64 -> {
                    u8(VAL_U64);
                    Object raw = value.raw();
                    if (raw instanceof BigInteger big) {
                        if (big.signum() < 0 || big.bitLength() > 64) {
                            throw typeError("U64 parameter out of unsigned 64-bit bounds");
                        }
                        u64(big.longValue());
                    } else {
                        long v = ((Number) raw).longValue();
                        if (v < 0) {
                            throw typeError("U64 parameter cannot be negative");
                        }
                        u64(v);
                    }
                }
                case I8 -> {
                    u8(VAL_I8);
                    u8(((Number) value.raw()).byteValue());
                }
                case I16 -> {
                    u8(VAL_I16);
                    i16(((Number) value.raw()).shortValue());
                }
                case I32 -> {
                    u8(VAL_I32);
                    i32(((Number) value.raw()).intValue());
                }
                case I64 -> {
                    u8(VAL_I64);
                    i64(((Number) value.raw()).longValue());
                }
                case F32 -> {
                    u8(VAL_F32);
                    f32(((Number) value.raw()).floatValue());
                }
                case F64 -> {
                    u8(VAL_F64);
                    f64(((Number) value.raw()).doubleValue());
                }
                case DECIMAL -> {
                    BigDecimal bd = (BigDecimal) value.raw();
                    int scale = bd.scale();
                    if (scale < 0) {
                        bd = bd.setScale(0);
                        scale = 0;
                    }
                    if (scale > MAX_DECIMAL_SCALE) {
                        throw typeError("decimal scale " + scale + " exceeds " + MAX_DECIMAL_SCALE);
                    }
                    u8(VAL_DECIMAL);
                    i128(bd.unscaledValue());
                    u8(scale);
                }
                case STRING -> {
                    u8(VAL_STRING);
                    str((String) value.raw());
                }
                case TEXT -> {
                    u8(VAL_TEXT);
                    str((String) value.raw());
                }
                case BYTES -> {
                    u8(VAL_BYTES);
                    bytes((byte[]) value.raw());
                }
                case TIMESTAMP -> {
                    u8(VAL_TIMESTAMP);
                    Instant instant = (Instant) value.raw();
                    long micros = Math.addExact(
                            Math.multiplyExact(instant.getEpochSecond(), 1_000_000L),
                            instant.getNano() / 1_000L);
                    i64(micros);
                }
                case DATE -> {
                    u8(VAL_DATE);
                    LocalDate date = (LocalDate) value.raw();
                    long days = date.toEpochDay();
                    if (days < Integer.MIN_VALUE || days > Integer.MAX_VALUE) {
                        throw typeError("date exceeds 32-bit epoch day range");
                    }
                    i32((int) days);
                }
                case JSON -> {
                    u8(VAL_JSON);
                    str((String) value.raw());
                }
                case VECTOR -> {
                    float[] vec = (float[]) value.raw();
                    u8(VAL_VECTOR);
                    u32(vec.length);
                    ensure(vec.length * 4);
                    for (float v : vec) {
                        putIntBE(buf, pos, Float.floatToRawIntBits(v));
                        pos += 4;
                    }
                }
                case GEO_POINT -> {
                    SpydGeo point = (SpydGeo) value.raw();
                    u8(VAL_GEO_POINT);
                    f64(point.lat());
                    f64(point.lng());
                }
                case ENUM -> {
                    int idx = (Integer) value.raw();
                    if (idx < 0 || idx > 0xFFFF) {
                        throw typeError("enum index out of u16 range: " + idx);
                    }
                    u8(VAL_ENUM);
                    u16(idx);
                }
            }
        }

        int finishFrame() {
            int bodyLen = pos - HEADER_BYTES;
            buf[0] = 'S';
            buf[1] = 'P';
            buf[2] = 'D';
            buf[3] = '2';
            putIntBE(buf, 4, bodyLen);
            crc.reset();
            crc.update(buf, HEADER_BYTES, bodyLen);
            putIntBE(buf, 8, (int) crc.getValue());
            return pos;
        }
    }

    static int encodeAuthenticate(FrameWriter w, String token) {
        w.reset();
        w.u8(REQ_AUTHENTICATE);
        w.str(token);
        return w.finishFrame();
    }

    static int encodeAuthenticatePassword(FrameWriter w, String user, String password) {
        w.reset();
        w.u8(REQ_AUTHENTICATE_PASSWORD);
        w.str(user);
        w.str(password);
        return w.finishFrame();
    }

    static int encodeStartScram(FrameWriter w, String user, String clientFirst) {
        w.reset();
        w.u8(REQ_START_SCRAM);
        w.str(user);
        w.str(clientFirst);
        return w.finishFrame();
    }

    static int encodeScramProof(FrameWriter w, String proof, String clientFinal) {
        w.reset();
        w.u8(REQ_SCRAM_PROOF);
        w.str(proof);
        w.str(clientFinal);
        return w.finishFrame();
    }

    static int encodePing(FrameWriter w) {
        w.reset();
        w.u8(REQ_PING);
        return w.finishFrame();
    }

    static int encodeCancel(FrameWriter w, long id) {
        w.reset();
        w.u8(REQ_CANCEL);
        w.u64(id);
        return w.finishFrame();
    }

    static int encodeQuery(FrameWriter w, long id, String sql, List<SpydValue> parameters) {
        w.reset();
        w.u8(REQ_QUERY);
        w.u64(id);
        w.str(sql);
        if (parameters == null || parameters.isEmpty()) {
            w.u32(0);
        } else {
            w.u32(parameters.size());
            for (SpydValue parameter : parameters) {
                w.value(parameter);
            }
        }
        return w.finishFrame();
    }

    static int encodePrepareStatement(FrameWriter w, long id, String sql) {
        w.reset();
        w.u8(REQ_PREPARE_STATEMENT);
        w.u64(id);
        w.str(sql);
        return w.finishFrame();
    }

    static int encodeExecutePrepared(
            FrameWriter w, long id, long statementId, List<SpydValue> parameters) {
        w.reset();
        w.u8(REQ_EXECUTE_PREPARED);
        w.u64(id);
        w.u64(statementId);
        if (parameters == null || parameters.isEmpty()) {
            w.u32(0);
        } else {
            w.u32(parameters.size());
            for (SpydValue parameter : parameters) {
                w.value(parameter);
            }
        }
        return w.finishFrame();
    }

    static int encodeClosePrepared(FrameWriter w, long id, long statementId) {
        w.reset();
        w.u8(REQ_CLOSE_PREPARED);
        w.u64(id);
        w.u64(statementId);
        return w.finishFrame();
    }

    static int encodeUseDatabase(FrameWriter w, long id, String database) {
        w.reset();
        w.u8(REQ_USE_DATABASE);
        w.u64(id);
        w.str(database);
        return w.finishFrame();
    }

    static int encodeBeginTransaction(FrameWriter w, long id) {
        w.reset();
        w.u8(REQ_BEGIN_TRANSACTION);
        w.u64(id);
        return w.finishFrame();
    }

    static int encodeCommitTransaction(FrameWriter w, long id) {
        w.reset();
        w.u8(REQ_COMMIT_TRANSACTION);
        w.u64(id);
        return w.finishFrame();
    }

    static int encodeRollbackTransaction(FrameWriter w, long id) {
        w.reset();
        w.u8(REQ_ROLLBACK_TRANSACTION);
        w.u64(id);
        return w.finishFrame();
    }

    static WireMessage verifyAndDecodeFrame(
            byte[] header,
            byte[] body,
            int bodyOffset,
            int bodyLen,
            int maxFrameBytes,
            long elapsedMillis,
            CRC32C crc)
            throws IOException {
        boolean isV2 = header[0] == 'S' && header[1] == 'P' && header[2] == 'D' && header[3] == '2';
        boolean isV1 = !isV2
                && header[0] == 'S'
                && header[1] == 'P'
                && header[2] == 'D'
                && header[3] == '1';
        if (!isV2 && !isV1) {
            throw protocolError("frame does not begin with SPD1 or SPD2 magic");
        }
        long declaredLen = readIntBE(header, 4) & 0xFFFFFFFFL;
        if (declaredLen > maxFrameBytes || declaredLen != bodyLen) {
            throw protocolError(
                    "invalid frame length " + declaredLen + " (max " + maxFrameBytes + ")");
        }
        int expectedCrc = readIntBE(header, 8);
        crc.reset();
        crc.update(body, bodyOffset, bodyLen);
        int actualCrc = (int) crc.getValue();
        if (actualCrc != expectedCrc) {
            throw protocolError(
                    String.format(
                            "frame CRC32C mismatch: header=%08x actual=%08x",
                            expectedCrc, actualCrc));
        }
        return isV2
                ? decodeResponseBinary(body, bodyOffset, bodyLen, elapsedMillis)
                : decodeResponseJson(body, bodyOffset, bodyLen, elapsedMillis);
    }

    static WireMessage decodeResponseBinary(byte[] data, int offset, int length, long elapsedMillis) {
        Reader r = new Reader(data, offset, length);
        int opcode = r.u8();
        WireMessage message =
                switch (opcode) {
                    case RESP_AUTHENTICATED -> new Authenticated(r.str());
                    case RESP_SCRAM_CHALLENGE -> new ScramChallenge(r.str());
                    case RESP_SCRAM_AUTHENTICATED -> new ScramAuthenticated(r.str(), r.str());
                    case RESP_PONG -> new Pong();
                    case RESP_CANCELLED -> new Cancelled(r.i64(), r.bool());
                    case RESP_ERROR -> {
                        boolean hasId = r.bool();
                        Long errId = hasId ? r.i64() : null;
                        String code = r.str();
                        String msg = r.str();
                        yield new ErrorMessage(errId, code.isEmpty() ? null : code, msg);
                    }
                    case RESP_RESULT -> new ResultMessage(readResult(r, elapsedMillis));
                    case RESP_STATEMENT_PREPARED -> {
                        long id = r.i64();
                        long statementId = r.i64();
                        boolean readOnly = r.bool();
                        List<SpydColumn> columns = readColumns(r);
                        yield new StatementPrepared(id, statementId, readOnly, columns);
                    }
                    case RESP_STATEMENT_CLOSED -> new StatementClosed(r.i64(), r.bool());
                    case RESP_DATABASE_SELECTED -> new DatabaseSelected(r.i64(), r.str());
                    case RESP_TRANSACTION_STATE -> {
                        long id = r.i64();
                        int rawState = r.u8();
                        TransactionState state =
                                switch (rawState) {
                                    case 1 -> TransactionState.BEGUN;
                                    case 2 -> TransactionState.COMMITTED;
                                    case 3 -> TransactionState.ROLLED_BACK;
                                    default -> throw protocolError(
                                            "unknown transaction state: " + rawState);
                                };
                        yield new TransactionStateMessage(id, state);
                    }
                    default -> throw protocolError(
                            "unknown SpydWire v2 response opcode: 0x" + Integer.toHexString(opcode));
                };
        r.ensureEof();
        return message;
    }

    /** Fallback decoder for a server still answering in SPD1 JSON. */
    static WireMessage decodeResponseJson(byte[] data, int offset, int length, long elapsedMillis)
            throws IOException {
        try (JsonParser parser = SpydJson.FACTORY.createParser(data, offset, length)) {
            if (parser.nextToken() != JsonToken.START_OBJECT) {
                throw new IOException("SPD1 response is not a JSON object");
            }
            String type = null;
            String user = null;
            String serverFirst = null;
            String serverFinal = null;
            Long id = null;
            Boolean found = null;
            String code = null;
            String message = null;
            long affected = 0;
            List<SpydColumn> columns = List.of();
            List<List<SpydValue>> rawRows = List.of();
            Long statementId = null;
            Boolean readOnly = null;
            Boolean closed = null;
            String database = null;
            String txState = null;

            while (parser.nextToken() == JsonToken.FIELD_NAME) {
                String field = parser.getCurrentName();
                parser.nextToken();
                switch (field) {
                    case "type" -> type = parser.getText();
                    case "user" -> user = parser.getText();
                    case "server_first" -> serverFirst = parser.getText();
                    case "server_final" -> serverFinal = parser.getText();
                    case "id" -> id =
                            parser.currentToken() == JsonToken.VALUE_NULL
                                    ? null
                                    : parser.getLongValue();
                    case "found" -> found = parser.getBooleanValue();
                    case "code" -> code =
                            parser.currentToken() == JsonToken.VALUE_NULL ? null : parser.getText();
                    case "message" -> message =
                            parser.currentToken() == JsonToken.VALUE_NULL ? null : parser.getText();
                    case "affected" -> affected = parser.getLongValue();
                    case "columns" -> columns = readJsonColumns(parser);
                    case "rows" -> rawRows = readJsonRows(parser);
                    case "statement_id" -> statementId = parser.getLongValue();
                    case "read_only" -> readOnly = parser.getBooleanValue();
                    case "closed" -> closed = parser.getBooleanValue();
                    case "database" -> database = parser.getText();
                    case "state" -> txState = parser.getText();
                    default -> parser.skipChildren();
                }
            }
            if (type == null) {
                throw protocolError("SPD1 response missing `type`");
            }
            return switch (type) {
                case "authenticated" -> new Authenticated(user == null ? "" : user);
                case "scram_challenge" -> new ScramChallenge(
                        serverFirst == null ? "" : serverFirst);
                case "scram_authenticated" -> new ScramAuthenticated(
                        user == null ? "" : user, serverFinal == null ? "" : serverFinal);
                case "pong" -> new Pong();
                case "cancelled" -> new Cancelled(
                        id == null ? 0L : id, found != null && found);
                case "error" -> new ErrorMessage(
                        id, code, message == null ? "server error" : message);
                case "result" -> {
                    ColumnIndex index = new ColumnIndex(columns);
                    List<SpydRow> rows = new ArrayList<>(rawRows.size());
                    for (List<SpydValue> cells : rawRows) {
                        rows.add(new SpydRow(cells, index));
                    }
                    yield new ResultMessage(
                            new SpydResult(
                                    id == null ? 0L : id,
                                    columns,
                                    rows,
                                    affected,
                                    message,
                                    elapsedMillis,
                                    null));
                }
                case "statement_prepared" -> new StatementPrepared(
                        id == null ? 0L : id,
                        statementId == null ? 0L : statementId,
                        readOnly != null && readOnly,
                        columns);
                case "statement_closed" -> new StatementClosed(
                        id == null ? 0L : id, closed != null && closed);
                case "database_selected" -> new DatabaseSelected(
                        id == null ? 0L : id, database == null ? "" : database);
                case "transaction_state" -> new TransactionStateMessage(
                        id == null ? 0L : id,
                        switch (txState == null ? "" : txState) {
                            case "begun" -> TransactionState.BEGUN;
                            case "committed" -> TransactionState.COMMITTED;
                            case "rolled_back" -> TransactionState.ROLLED_BACK;
                            default -> throw protocolError("unknown tx state " + txState);
                        });
                default -> throw protocolError("unknown SPD1 response type " + type);
            };
        }
    }

    private static List<SpydColumn> readJsonColumns(JsonParser parser) throws IOException {
        if (parser.currentToken() != JsonToken.START_ARRAY) {
            throw protocolError("columns is not an array");
        }
        List<SpydColumn> columns = new ArrayList<>();
        while (parser.nextToken() == JsonToken.START_OBJECT) {
            String name = "";
            String dataType = "";
            while (parser.nextToken() == JsonToken.FIELD_NAME) {
                String field = parser.getCurrentName();
                parser.nextToken();
                switch (field) {
                    case "name" -> name = parser.getText();
                    case "data_type" -> dataType = parser.getText();
                    default -> parser.skipChildren();
                }
            }
            columns.add(new SpydColumn(name, SpydType.parse(dataType)));
        }
        return columns;
    }

    private static List<List<SpydValue>> readJsonRows(JsonParser parser) throws IOException {
        if (parser.currentToken() != JsonToken.START_ARRAY) {
            throw protocolError("rows is not an array");
        }
        List<List<SpydValue>> rows = new ArrayList<>();
        while (parser.nextToken() == JsonToken.START_ARRAY) {
            List<SpydValue> cells = new ArrayList<>();
            while (parser.nextToken() != JsonToken.END_ARRAY) {
                cells.add(SpydValue.decode(parser));
            }
            rows.add(cells);
        }
        return rows;
    }

    private static List<SpydColumn> readColumns(Reader r) {
        int colCount = r.readCount(8);
        List<SpydColumn> columns = new ArrayList<>(colCount);
        for (int i = 0; i < colCount; i++) {
            String name = r.str();
            String dataType = r.str();
            columns.add(new SpydColumn(name, SpydType.parse(dataType)));
        }
        return columns;
    }

    private static SpydResult readResult(Reader r, long elapsedMillis) {
        long id = r.i64();
        long affected = r.i64();
        boolean hasMsg = r.bool();
        String msg = hasMsg ? r.str() : null;
        List<SpydColumn> columns = readColumns(r);
        ColumnIndex index = new ColumnIndex(columns);
        int rowCount = r.readCount(4);
        List<SpydRow> rows = new ArrayList<>(rowCount);
        for (int row = 0; row < rowCount; row++) {
            int cellCount = r.readCount(1);
            List<SpydValue> cells = new ArrayList<>(cellCount);
            for (int col = 0; col < cellCount; col++) {
                cells.add(r.value(0));
            }
            rows.add(new SpydRow(cells, index));
        }
        return new SpydResult(id, columns, rows, affected, msg, elapsedMillis, null);
    }

    static final class Reader {
        private final byte[] buf;
        private final int end;
        private int pos;

        Reader(byte[] buf, int offset, int length) {
            this.buf = buf;
            this.pos = offset;
            this.end = offset + length;
            if (offset < 0 || length < 0 || this.end > buf.length) {
                throw protocolError("invalid binary slice bounds");
            }
        }

        int remaining() {
            return end - pos;
        }

        private void require(int n) {
            if (n < 0 || remaining() < n) {
                throw protocolError(
                        "truncated SPD2 frame: need " + n + " bytes, have " + remaining());
            }
        }

        int u8() {
            require(1);
            return buf[pos++] & 0xFF;
        }

        byte i8() {
            require(1);
            return buf[pos++];
        }

        boolean bool() {
            int v = u8();
            if (v == 0) {
                return false;
            }
            if (v == 1) {
                return true;
            }
            throw protocolError("invalid boolean byte: " + v);
        }

        int u16() {
            require(2);
            int v = ((buf[pos] & 0xFF) << 8) | (buf[pos + 1] & 0xFF);
            pos += 2;
            return v;
        }

        short i16() {
            return (short) u16();
        }

        int i32() {
            require(4);
            int v = ((buf[pos] & 0xFF) << 24)
                    | ((buf[pos + 1] & 0xFF) << 16)
                    | ((buf[pos + 2] & 0xFF) << 8)
                    | (buf[pos + 3] & 0xFF);
            pos += 4;
            return v;
        }

        long u32() {
            return i32() & 0xFFFFFFFFL;
        }

        long i64() {
            require(8);
            long v = ((buf[pos] & 0xFFL) << 56)
                    | ((buf[pos + 1] & 0xFFL) << 48)
                    | ((buf[pos + 2] & 0xFFL) << 40)
                    | ((buf[pos + 3] & 0xFFL) << 32)
                    | ((buf[pos + 4] & 0xFFL) << 24)
                    | ((buf[pos + 5] & 0xFFL) << 16)
                    | ((buf[pos + 6] & 0xFFL) << 8)
                    | (buf[pos + 7] & 0xFFL);
            pos += 8;
            return v;
        }

        BigInteger i128() {
            require(16);
            byte[] slice = Arrays.copyOfRange(buf, pos, pos + 16);
            pos += 16;
            return new BigInteger(slice);
        }

        float f32() {
            return Float.intBitsToFloat(i32());
        }

        double f64() {
            return Double.longBitsToDouble(i64());
        }

        int readCount(int minBytesPerItem) {
            long rawCount = u32();
            long required = rawCount * (long) minBytesPerItem;
            if (rawCount > Integer.MAX_VALUE || required > remaining()) {
                throw protocolError(
                        "declared count "
                                + rawCount
                                + " exceeds remaining "
                                + remaining()
                                + " bytes");
            }
            return (int) rawCount;
        }

        String str() {
            int len = readCount(1);
            String value = new String(buf, pos, len, StandardCharsets.UTF_8);
            pos += len;
            return value;
        }

        byte[] bytes() {
            int len = readCount(1);
            byte[] copy = Arrays.copyOfRange(buf, pos, pos + len);
            pos += len;
            return copy;
        }

        SpydValue value(int depth) {
            if (depth > MAX_BINARY_DEPTH) {
                throw protocolError("binary value nesting exceeds depth " + MAX_BINARY_DEPTH);
            }
            int tag = u8();
            return switch (tag) {
                case VAL_NULL -> SpydValue.NULL;
                case VAL_BOOL -> SpydValue.bool(bool());
                case VAL_U8 -> SpydValue.u8(u8());
                case VAL_U16 -> SpydValue.u16(u16());
                case VAL_U32 -> SpydValue.u32(u32());
                case VAL_U64 -> {
                    long raw = i64();
                    if (raw >= 0) {
                        yield SpydValue.u64(raw);
                    }
                    yield SpydValue.u64(BigInteger.valueOf(raw).and(UNSIGNED_64_MASK));
                }
                case VAL_I8 -> SpydValue.i8(i8());
                case VAL_I16 -> SpydValue.i16(i16());
                case VAL_I32 -> SpydValue.i32(i32());
                case VAL_I64 -> SpydValue.i64(i64());
                case VAL_F32 -> SpydValue.f32(f32());
                case VAL_F64 -> SpydValue.f64(f64());
                case VAL_DECIMAL -> {
                    BigInteger mantissa = i128();
                    int scale = u8();
                    if (scale > MAX_DECIMAL_SCALE) {
                        throw protocolError(
                                "decimal scale " + scale + " exceeds " + MAX_DECIMAL_SCALE);
                    }
                    yield SpydValue.decimal(new BigDecimal(mantissa, scale));
                }
                case VAL_STRING -> SpydValue.string(str());
                case VAL_TEXT -> SpydValue.text(str());
                case VAL_BYTES -> SpydValue.bytes(bytes());
                case VAL_TIMESTAMP -> {
                    long micros = i64();
                    long seconds = Math.floorDiv(micros, 1_000_000L);
                    long nanoAdjustment = Math.floorMod(micros, 1_000_000L) * 1_000L;
                    yield SpydValue.timestamp(Instant.ofEpochSecond(seconds, nanoAdjustment));
                }
                case VAL_DATE -> SpydValue.date(LocalDate.ofEpochDay(i32()));
                case VAL_UUID -> {
                    require(16);
                    StringBuilder hex = new StringBuilder(36);
                    for (int i = 0; i < 16; i++) {
                        if (i == 4 || i == 6 || i == 8 || i == 10) {
                            hex.append('-');
                        }
                        int b = buf[pos + i] & 0xFF;
                        hex.append(Character.forDigit(b >>> 4, 16));
                        hex.append(Character.forDigit(b & 0x0F, 16));
                    }
                    pos += 16;
                    yield SpydValue.string(hex.toString());
                }
                case VAL_JSON -> SpydValue.json(str());
                case VAL_VECTOR -> {
                    int dims = readCount(4);
                    float[] vec = new float[dims];
                    for (int i = 0; i < dims; i++) {
                        vec[i] = f32();
                    }
                    yield SpydValue.vector(vec);
                }
                case VAL_GEO_POINT -> SpydValue.geo(f64(), f64());
                case VAL_ENUM -> SpydValue.enumValue(u16());
                case VAL_ARRAY -> {
                    int count = readCount(1);
                    StringBuilder arrJson = new StringBuilder("[");
                    for (int i = 0; i < count; i++) {
                        if (i > 0) {
                            arrJson.append(',');
                        }
                        SpydValue item = value(depth + 1);
                        appendJsonElement(arrJson, item);
                    }
                    arrJson.append(']');
                    yield SpydValue.json(arrJson.toString());
                }
                case VAL_JSON_FALLBACK -> SpydValue.json(str());
                default -> throw protocolError("unknown SPD2 value tag: 0x" + Integer.toHexString(tag));
            };
        }

        void ensureEof() {
            if (pos != end) {
                throw protocolError(
                        "trailing " + (end - pos) + " unexpected bytes at end of SPD2 frame");
            }
        }
    }

    private static void appendJsonElement(StringBuilder sb, SpydValue v) {
        if (v == null || v.isNull()) {
            sb.append("null");
            return;
        }
        switch (v.kind()) {
            case BOOL -> sb.append((Boolean) v.raw() ? "true" : "false");
            case U8, U16, U32, U64, I8, I16, I32, I64 -> sb.append(v.raw());
            case F32 -> sb.append(v.raw());
            case F64 -> sb.append(v.raw());
            case DECIMAL -> sb.append(((BigDecimal) v.raw()).toPlainString());
            case JSON -> sb.append((String) v.raw());
            default -> {
                String text = v.asString();
                if (text == null) {
                    sb.append("null");
                } else {
                    sb.append('"');
                    for (int i = 0; i < text.length(); i++) {
                        char c = text.charAt(i);
                        switch (c) {
                            case '"' -> sb.append("\\\"");
                            case '\\' -> sb.append("\\\\");
                            case '\b' -> sb.append("\\b");
                            case '\f' -> sb.append("\\f");
                            case '\n' -> sb.append("\\n");
                            case '\r' -> sb.append("\\r");
                            case '\t' -> sb.append("\\t");
                            default -> {
                                if (c < 0x20) {
                                    sb.append(String.format("\\u%04x", (int) c));
                                } else {
                                    sb.append(c);
                                }
                            }
                        }
                    }
                    sb.append('"');
                }
            }
        }
    }

    static void putIntBE(byte[] out, int offset, int value) {
        out[offset] = (byte) (value >>> 24);
        out[offset + 1] = (byte) (value >>> 16);
        out[offset + 2] = (byte) (value >>> 8);
        out[offset + 3] = (byte) value;
    }

    static void putLongBE(byte[] out, int offset, long value) {
        out[offset] = (byte) (value >>> 56);
        out[offset + 1] = (byte) (value >>> 48);
        out[offset + 2] = (byte) (value >>> 40);
        out[offset + 3] = (byte) (value >>> 32);
        out[offset + 4] = (byte) (value >>> 24);
        out[offset + 5] = (byte) (value >>> 16);
        out[offset + 6] = (byte) (value >>> 8);
        out[offset + 7] = (byte) value;
    }

    static int readIntBE(byte[] in, int offset) {
        return ((in[offset] & 0xFF) << 24)
                | ((in[offset + 1] & 0xFF) << 16)
                | ((in[offset + 2] & 0xFF) << 8)
                | (in[offset + 3] & 0xFF);
    }

    private static SpydException protocolError(String message) {
        return new SpydException(message, "client_protocol_error", 0, null, null, null);
    }

    private static SpydException typeError(String message) {
        return new SpydException(message, "client_type", 0, null, null, null);
    }
}
