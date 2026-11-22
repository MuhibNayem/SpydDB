package dev.sonicdb;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;

import java.io.IOException;
import java.io.StringWriter;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;

/**
 * One SonicQL value. The wire form is the tagged JSON documented in
 * {@code docs/PROTOCOL.md}; this class encodes and decodes it without an
 * intermediate JSON tree.
 */
public final class SonicValue {
    public enum Kind {
        NULL,
        BOOL,
        U8,
        U16,
        U32,
        U64,
        I8,
        I16,
        I32,
        I64,
        F32,
        F64,
        DECIMAL,
        STRING,
        TEXT,
        BYTES,
        TIMESTAMP,
        DATE,
        JSON,
        VECTOR,
        GEO_POINT,
        ENUM
    }

    public static final SonicValue NULL = new SonicValue(Kind.NULL, null);

    private final Kind kind;
    private final Object value;

    private SonicValue(Kind kind, Object value) {
        this.kind = kind;
        this.value = value;
    }

    public static SonicValue bool(boolean value) {
        return new SonicValue(Kind.BOOL, value);
    }

    public static SonicValue i8(byte value) {
        return new SonicValue(Kind.I8, (int) value);
    }

    public static SonicValue i16(short value) {
        return new SonicValue(Kind.I16, (int) value);
    }

    public static SonicValue i32(int value) {
        return new SonicValue(Kind.I32, value);
    }

    public static SonicValue i64(long value) {
        return new SonicValue(Kind.I64, value);
    }

    public static SonicValue u8(int value) {
        return new SonicValue(Kind.U8, value);
    }

    public static SonicValue u16(int value) {
        return new SonicValue(Kind.U16, value);
    }

    public static SonicValue u32(long value) {
        return new SonicValue(Kind.U32, value);
    }

    public static SonicValue u64(long value) {
        if (value < 0) {
            throw new SonicException(
                    "a u64 value cannot be negative", "client_type", 0, null, null, null);
        }
        return new SonicValue(Kind.U64, value);
    }

    public static SonicValue u64(BigInteger value) {
        if (value.signum() < 0 || value.bitLength() > 64) {
            throw new SonicException(
                    "the value does not fit in a u64", "client_type", 0, null, null, null);
        }
        return new SonicValue(
                Kind.U64, value.bitLength() <= 63 ? (Object) value.longValue() : value);
    }

    public static SonicValue f32(float value) {
        return new SonicValue(Kind.F32, value);
    }

    public static SonicValue f64(double value) {
        return new SonicValue(Kind.F64, value);
    }

    public static SonicValue decimal(BigDecimal value) {
        return new SonicValue(Kind.DECIMAL, value);
    }

    public static SonicValue string(String value) {
        return value == null ? NULL : new SonicValue(Kind.STRING, value);
    }

    public static SonicValue text(String value) {
        return value == null ? NULL : new SonicValue(Kind.TEXT, value);
    }

    public static SonicValue bytes(byte[] value) {
        return value == null ? NULL : new SonicValue(Kind.BYTES, value.clone());
    }

    public static SonicValue timestamp(Instant value) {
        return value == null ? NULL : new SonicValue(Kind.TIMESTAMP, value);
    }

    public static SonicValue date(LocalDate value) {
        return value == null ? NULL : new SonicValue(Kind.DATE, value);
    }

    /** A raw JSON document, already valid, embedded as the {@code Json} value. */
    public static SonicValue json(String rawJson) {
        return rawJson == null ? NULL : new SonicValue(Kind.JSON, rawJson);
    }

    public static SonicValue vector(float[] value) {
        return value == null ? NULL : new SonicValue(Kind.VECTOR, value.clone());
    }

    public static SonicValue geo(double lat, double lng) {
        return new SonicValue(Kind.GEO_POINT, new SonicGeo(lat, lng));
    }

    public static SonicValue enumValue(int index) {
        return new SonicValue(Kind.ENUM, index);
    }

    /** Infer a value from a Java object. Raw JSON must use {@link #json(String)}. */
    public static SonicValue of(Object value) {
        if (value == null) {
            return NULL;
        }
        if (value instanceof SonicValue sonic) {
            return sonic;
        }
        if (value instanceof Boolean flag) {
            return bool(flag);
        }
        if (value instanceof Byte number) {
            return i8(number);
        }
        if (value instanceof Short number) {
            return i16(number);
        }
        if (value instanceof Integer number) {
            return i32(number);
        }
        if (value instanceof Long number) {
            return i64(number);
        }
        if (value instanceof BigInteger number) {
            if (number.signum() >= 0 && number.bitLength() <= 64) {
                return u64(number);
            }
            return i64(number.longValueExact());
        }
        if (value instanceof Float number) {
            return f32(number);
        }
        if (value instanceof Double number) {
            return f64(number);
        }
        if (value instanceof BigDecimal number) {
            return decimal(number);
        }
        if (value instanceof String text) {
            return string(text);
        }
        if (value instanceof byte[] raw) {
            return bytes(raw);
        }
        if (value instanceof Instant instant) {
            return timestamp(instant);
        }
        if (value instanceof LocalDate localDate) {
            return date(localDate);
        }
        if (value instanceof float[] items) {
            return vector(items);
        }
        if (value instanceof SonicGeo point) {
            return geo(point.lat(), point.lng());
        }
        throw new SonicException(
                "bind the value as a scalar, byte[], Instant, LocalDate, float[], or SonicValue; "
                        + "for a JSON document use SonicValue.json(raw)",
                "client_type",
                0,
                null,
                null,
                null);
    }

    public Kind kind() {
        return kind;
    }

    public boolean isNull() {
        return kind == Kind.NULL;
    }

    public Object raw() {
        return value;
    }

    public String asString() {
        return switch (kind) {
            case NULL -> null;
            case STRING, TEXT, JSON -> (String) value;
            case BYTES -> HexFormat.of().formatHex((byte[]) value);
            case BOOL -> ((Boolean) value) ? "true" : "false";
            case DECIMAL -> ((BigDecimal) value).toPlainString();
            case TIMESTAMP -> ((Instant) value).toString();
            case DATE -> ((LocalDate) value).toString();
            case VECTOR -> Arrays.toString((float[]) value);
            case GEO_POINT -> {
                SonicGeo point = (SonicGeo) value;
                yield "(" + point.lat() + ", " + point.lng() + ")";
            }
            default -> String.valueOf(value);
        };
    }

    public long asLong() {
        return switch (kind) {
            case NULL -> 0L;
            case BOOL -> ((Boolean) value) ? 1L : 0L;
            case U8, U16, U32, I8, I16, I32, ENUM -> ((Number) value).longValue();
            case U64, I64 -> {
                if (value instanceof BigInteger integer) {
                    try {
                        yield integer.longValueExact();
                    } catch (ArithmeticException error) {
                        throw typeError("the u64 value does not fit in a long");
                    }
                }
                yield ((Number) value).longValue();
            }
            case F32, F64 -> ((Number) value).longValue();
            case DECIMAL -> {
                try {
                    yield ((BigDecimal) value).longValueExact();
                } catch (ArithmeticException error) {
                    throw typeError("the decimal does not fit in a long");
                }
            }
            case STRING, TEXT -> {
                try {
                    yield Long.parseLong((String) value);
                } catch (NumberFormatException error) {
                    throw typeError("the string is not a long");
                }
            }
            default -> throw typeError("the " + kind + " value is not a long");
        };
    }

    public int asInt() {
        long number = asLong();
        if (number < Integer.MIN_VALUE || number > Integer.MAX_VALUE) {
            throw typeError("the value does not fit in an int");
        }
        return (int) number;
    }

    public double asDouble() {
        return switch (kind) {
            case NULL -> 0.0;
            case BOOL -> ((Boolean) value) ? 1.0 : 0.0;
            case U8, U16, U32, I8, I16, I32, I64, ENUM -> ((Number) value).doubleValue();
            case U64 -> value instanceof BigInteger integer
                    ? integer.doubleValue()
                    : ((Number) value).doubleValue();
            case F32, F64 -> ((Number) value).doubleValue();
            case DECIMAL -> ((BigDecimal) value).doubleValue();
            case STRING, TEXT -> {
                try {
                    yield Double.parseDouble((String) value);
                } catch (NumberFormatException error) {
                    throw typeError("the string is not a double");
                }
            }
            default -> throw typeError("the " + kind + " value is not a double");
        };
    }

    public boolean asBoolean() {
        return switch (kind) {
            case NULL -> false;
            case BOOL -> (Boolean) value;
            case U8, U16, U32, I8, I16, I32, I64, ENUM -> ((Number) value).longValue() != 0;
            case U64 -> value instanceof BigInteger integer
                    ? integer.signum() != 0
                    : ((Number) value).longValue() != 0;
            case F32, F64 -> ((Number) value).doubleValue() != 0.0;
            case DECIMAL -> ((BigDecimal) value).signum() != 0;
            case STRING, TEXT -> Boolean.parseBoolean((String) value);
            default -> throw typeError("the " + kind + " value is not a boolean");
        };
    }

    public BigDecimal asBigDecimal() {
        return switch (kind) {
            case NULL -> null;
            case DECIMAL -> (BigDecimal) value;
            case U8, U16, U32, I8, I16, I32, I64, ENUM -> BigDecimal.valueOf(((Number) value).longValue());
            case U64 -> value instanceof BigInteger integer
                    ? new BigDecimal(integer)
                    : BigDecimal.valueOf(((Number) value).longValue());
            case F32, F64 -> BigDecimal.valueOf(((Number) value).doubleValue());
            case STRING, TEXT -> {
                try {
                    yield new BigDecimal((String) value);
                } catch (NumberFormatException error) {
                    throw typeError("the string is not a decimal");
                }
            }
            default -> throw typeError("the " + kind + " value is not a decimal");
        };
    }

    public byte[] asBytes() {
        if (kind == Kind.NULL) {
            return null;
        }
        if (kind == Kind.BYTES) {
            return ((byte[]) value).clone();
        }
        if (kind == Kind.STRING || kind == Kind.TEXT) {
            return ((String) value).getBytes(java.nio.charset.StandardCharsets.UTF_8);
        }
        throw typeError("the " + kind + " value is not binary");
    }

    public Instant asInstant() {
        if (kind == Kind.NULL) {
            return null;
        }
        if (kind == Kind.TIMESTAMP) {
            return (Instant) value;
        }
        throw typeError("the " + kind + " value is not a timestamp");
    }

    public LocalDate asLocalDate() {
        if (kind == Kind.NULL) {
            return null;
        }
        if (kind == Kind.DATE) {
            return (LocalDate) value;
        }
        if (kind == Kind.TIMESTAMP) {
            return ((Instant) value).atZone(java.time.ZoneOffset.UTC).toLocalDate();
        }
        throw typeError("the " + kind + " value is not a date");
    }

    public String asJson() {
        if (kind == Kind.NULL) {
            return null;
        }
        if (kind == Kind.JSON) {
            return (String) value;
        }
        throw typeError("the " + kind + " value is not JSON");
    }

    public float[] asVector() {
        if (kind == Kind.NULL) {
            return null;
        }
        if (kind == Kind.VECTOR) {
            return ((float[]) value).clone();
        }
        throw typeError("the " + kind + " value is not a vector");
    }

    public SonicGeo asGeo() {
        if (kind == Kind.NULL) {
            return null;
        }
        if (kind == Kind.GEO_POINT) {
            return (SonicGeo) value;
        }
        throw typeError("the " + kind + " value is not a point");
    }

    public int asEnum() {
        if (kind == Kind.ENUM) {
            return (Integer) value;
        }
        throw typeError("the " + kind + " value is not an enum");
    }

    void encode(JsonGenerator generator) throws IOException {
        switch (kind) {
            case NULL -> generator.writeString("Null");
            case BOOL -> tagged(generator, "Bool", () -> generator.writeBoolean((Boolean) value));
            case U8 -> tagged(generator, "U8", () -> generator.writeNumber(((Number) value).intValue()));
            case U16 -> tagged(generator, "U16", () -> generator.writeNumber(((Number) value).intValue()));
            case U32 -> tagged(generator, "U32", () -> generator.writeNumber(((Number) value).longValue()));
            case U64 -> tagged(generator, "U64", () -> {
                if (value instanceof BigInteger integer) {
                    generator.writeNumber(integer);
                } else {
                    generator.writeNumber(((Number) value).longValue());
                }
            });
            case I8 -> tagged(generator, "I8", () -> generator.writeNumber(((Number) value).intValue()));
            case I16 -> tagged(generator, "I16", () -> generator.writeNumber(((Number) value).intValue()));
            case I32 -> tagged(generator, "I32", () -> generator.writeNumber(((Number) value).intValue()));
            case I64 -> tagged(generator, "I64", () -> generator.writeNumber(((Number) value).longValue()));
            case F32 -> tagged(generator, "F32", () -> generator.writeNumber(((Number) value).floatValue()));
            case F64 -> tagged(generator, "F64", () -> generator.writeNumber(((Number) value).doubleValue()));
            case DECIMAL -> tagged(generator, "Decimal", () -> {
                BigDecimal decimal = (BigDecimal) value;
                generator.writeStartObject();
                generator.writeFieldName("mantissa");
                generator.writeNumber(decimal.unscaledValue());
                generator.writeNumberField("scale", decimal.scale());
                generator.writeEndObject();
            });
            case STRING -> tagged(generator, "String", () -> generator.writeString((String) value));
            case TEXT -> tagged(generator, "Text", () -> generator.writeString((String) value));
            case BYTES -> tagged(generator, "Bytes", () -> {
                generator.writeStartArray();
                for (byte item : (byte[]) value) {
                    generator.writeNumber(item & 0xff);
                }
                generator.writeEndArray();
            });
            case TIMESTAMP -> tagged(generator, "Timestamp", () -> generator.writeNumber(micros((Instant) value)));
            case DATE -> tagged(generator, "Date", () -> generator.writeNumber(((LocalDate) value).toEpochDay()));
            case JSON -> tagged(generator, "Json", () -> {
                try (JsonParser parser = SonicJson.FACTORY.createParser((String) value)) {
                    if (parser.nextToken() == null) {
                        throw new IOException("a Json value is empty");
                    }
                    generator.copyCurrentStructure(parser);
                }
            });
            case VECTOR -> tagged(generator, "Vector", () -> {
                generator.writeStartArray();
                for (float item : (float[]) value) {
                    generator.writeNumber(item);
                }
                generator.writeEndArray();
            });
            case GEO_POINT -> tagged(generator, "GeoPoint", () -> {
                SonicGeo point = (SonicGeo) value;
                generator.writeStartObject();
                generator.writeNumberField("lat", point.lat());
                generator.writeNumberField("lng", point.lng());
                generator.writeEndObject();
            });
            case ENUM -> tagged(generator, "Enum", () -> generator.writeNumber((Integer) value));
        }
    }

    static SonicValue decode(JsonParser parser) throws IOException {
        JsonToken token = parser.currentToken();
        if (token == JsonToken.VALUE_STRING) {
            if ("Null".equals(parser.getText())) {
                return NULL;
            }
            throw new IOException("a tagged string value must be Null");
        }
        if (token != JsonToken.START_OBJECT) {
            throw new IOException("a tagged value must be an object, not " + token);
        }
        if (parser.nextToken() != JsonToken.FIELD_NAME) {
            throw new IOException("a tagged value has no tag");
        }
        String tag = parser.getCurrentName();
        if (parser.nextToken() == null) {
            throw new IOException("a tagged value ends after its tag");
        }
        SonicValue value = switch (tag) {
            case "Bool" -> bool(parser.getBooleanValue());
            case "U8" -> u8(parser.getIntValue());
            case "U16" -> u16(parser.getIntValue());
            case "U32" -> u32(parser.getLongValue());
            case "U64" -> {
                BigInteger integer = parser.getBigIntegerValue();
                yield u64(integer);
            }
            case "I8" -> i8((byte) parser.getIntValue());
            case "I16" -> i16((short) parser.getIntValue());
            case "I32" -> i32(parser.getIntValue());
            case "I64" -> i64(parser.getLongValue());
            case "F32" -> f32((float) parser.getDoubleValue());
            case "F64" -> f64(parser.getDoubleValue());
            case "Decimal" -> decimal(readDecimal(parser));
            case "String" -> string(parser.getText());
            case "Text" -> text(parser.getText());
            case "Bytes" -> bytes(readBytes(parser));
            case "Timestamp" -> timestamp(
                    instant(parser.getLongValue()));
            case "Date" -> date(LocalDate.ofEpochDay(parser.getLongValue()));
            case "Json" -> json(readJson(parser));
            case "Vector" -> vector(readVector(parser));
            case "GeoPoint" -> {
                SonicGeo point = readGeo(parser);
                yield geo(point.lat(), point.lng());
            }
            case "Enum" -> enumValue(parser.getIntValue());
            default -> throw new IOException("unknown SonicDB value tag `" + tag + "`");
        };
        if (parser.nextToken() != JsonToken.END_OBJECT) {
            throw new IOException("a tagged value holds more than one member");
        }
        return value;
    }

    private static BigDecimal readDecimal(JsonParser parser) throws IOException {
        if (parser.currentToken() != JsonToken.START_OBJECT) {
            throw new IOException("a decimal must be an object");
        }
        BigInteger mantissa = null;
        int scale = 0;
        while (parser.nextToken() == JsonToken.FIELD_NAME) {
            String field = parser.getCurrentName();
            parser.nextToken();
            if ("mantissa".equals(field)) {
                mantissa = parser.getBigIntegerValue();
            } else if ("scale".equals(field)) {
                scale = parser.getIntValue();
            } else {
                parser.skipChildren();
            }
        }
        if (mantissa == null) {
            throw new IOException("a decimal has no mantissa");
        }
        return new BigDecimal(mantissa, scale);
    }

    private static byte[] readBytes(JsonParser parser) throws IOException {
        if (parser.currentToken() != JsonToken.START_ARRAY) {
            throw new IOException("bytes must be an array");
        }
        java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
        while (parser.nextToken() != JsonToken.END_ARRAY) {
            out.write(parser.getIntValue() & 0xff);
        }
        return out.toByteArray();
    }

    private static float[] readVector(JsonParser parser) throws IOException {
        if (parser.currentToken() != JsonToken.START_ARRAY) {
            throw new IOException("a vector must be an array");
        }
        java.util.ArrayList<Float> values = new java.util.ArrayList<>();
        while (parser.nextToken() != JsonToken.END_ARRAY) {
            values.add((float) parser.getDoubleValue());
        }
        float[] vector = new float[values.size()];
        for (int index = 0; index < vector.length; index++) {
            vector[index] = values.get(index);
        }
        return vector;
    }

    private static SonicGeo readGeo(JsonParser parser) throws IOException {
        if (parser.currentToken() != JsonToken.START_OBJECT) {
            throw new IOException("a point must be an object");
        }
        double lat = 0;
        double lng = 0;
        while (parser.nextToken() == JsonToken.FIELD_NAME) {
            String field = parser.getCurrentName();
            parser.nextToken();
            if ("lat".equals(field)) {
                lat = parser.getDoubleValue();
            } else if ("lng".equals(field)) {
                lng = parser.getDoubleValue();
            } else {
                parser.skipChildren();
            }
        }
        return new SonicGeo(lat, lng);
    }

    private static String readJson(JsonParser parser) throws IOException {
        StringWriter out = new StringWriter();
        try (JsonGenerator generator = SonicJson.FACTORY.createGenerator(out)) {
            generator.copyCurrentStructure(parser);
        }
        return out.toString();
    }

    private static Instant instant(long micros) {
        long seconds = Math.floorDiv(micros, 1_000_000L);
        long remainder = Math.floorMod(micros, 1_000_000L);
        return Instant.ofEpochSecond(seconds, remainder * 1_000L);
    }

    private static long micros(Instant instant) {
        try {
            return Math.addExact(
                    Math.multiplyExact(instant.getEpochSecond(), 1_000_000L),
                    instant.getNano() / 1_000L);
        } catch (ArithmeticException error) {
            throw new SonicException(
                    "the timestamp is out of range", "client_type", 0, null, null, error);
        }
    }

    private static SonicException typeError(String message) {
        return new SonicException(message, "client_type", 0, null, null, null);
    }

    private interface IoWriter {
        void write() throws IOException;
    }

    private static void tagged(JsonGenerator generator, String tag, IoWriter body) throws IOException {
        generator.writeStartObject();
        generator.writeFieldName(tag);
        body.write();
        generator.writeEndObject();
    }

    @Override
    public String toString() {
        return switch (kind) {
            case NULL -> "Null";
            case STRING -> "String(" + ((String) value).length() + " chars)";
            case TEXT -> "Text(" + ((String) value).length() + " chars)";
            case BYTES -> "Bytes(" + ((byte[]) value).length + ")";
            case JSON -> "Json(" + ((String) value).length() + " chars)";
            case VECTOR -> "Vector(" + ((float[]) value).length + ")";
            case GEO_POINT -> "GeoPoint(" + value + ")";
            default -> kind + "(" + value + ")";
        };
    }

    @Override
    public boolean equals(Object other) {
        if (!(other instanceof SonicValue sonic) || sonic.kind != kind) {
            return false;
        }
        if (value instanceof byte[] left && sonic.value instanceof byte[] right) {
            return Arrays.equals(left, right);
        }
        if (value instanceof float[] left && sonic.value instanceof float[] right) {
            return Arrays.equals(left, right);
        }
        return java.util.Objects.equals(value, sonic.value);
    }

    @Override
    public int hashCode() {
        int hash = kind.hashCode();
        if (value instanceof byte[] bytes) {
            return 31 * hash + Arrays.hashCode(bytes);
        }
        if (value instanceof float[] floats) {
            return 31 * hash + Arrays.hashCode(floats);
        }
        return 31 * hash + java.util.Objects.hashCode(value);
    }

    /** All values of a list, for tests and tooling. */
    static List<SonicValue> copyOf(List<SonicValue> values) {
        return List.copyOf(values);
    }
}
