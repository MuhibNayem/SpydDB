package dev.spyddb.orm;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import dev.spyddb.SpydException;
import dev.spyddb.SpydValue;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/** Shared SpydQL identifier quoting, literal rendering, type coercion, and JSON helpers. */
public final class OrmSyntax {
    static final JsonFactory JSON_FACTORY = new JsonFactory();

    private OrmSyntax() {}

    /** Fail-closed backtick quoting for SpydQL collection, field, and index identifiers. */
    public static String quoteIdentifier(String ident) {
        if (ident == null || ident.isEmpty()) {
            throw schemaError("identifier cannot be empty");
        }
        for (int i = 0; i < ident.length(); i++) {
            char c = ident.charAt(i);
            if (c == '`' || c == '\0' || Character.isISOControl(c) || Character.isWhitespace(c)) {
                throw schemaError("invalid character in SpydQL identifier: `" + ident + "`");
            }
        }
        return "`" + ident + "`";
    }

    /** Quote a string literal for SpydQL DDL statements. */
    public static String quoteString(String value) {
        if (value == null) {
            return "null";
        }
        StringBuilder out = new StringBuilder(value.length() + 4);
        out.append('"');
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '\\' -> out.append("\\\\");
                case '"' -> out.append("\\\"");
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                case '\t' -> out.append("\\t");
                case '\0' -> throw schemaError("string literal cannot contain NUL bytes");
                default -> out.append(c);
            }
        }
        out.append('"');
        return out.toString();
    }

    static boolean isIdempotentIndexError(SchemaChange change, SpydException error) {
        if (!"create index".equals(change.action())) {
            return false;
        }
        String msg = error.getMessage();
        if (msg == null) {
            return false;
        }
        String lower = msg.toLowerCase(Locale.ROOT);
        return lower.contains("exist") || lower.contains("defined twice");
    }

    static boolean isPreparedExpired(SpydException error) {
        String code = error.code();
        if ("statement_expired".equals(code) || "statement_not_found".equals(code)) {
            return true;
        }
        String msg = error.getMessage();
        return msg != null && msg.contains("prepared statement has expired");
    }

    static SpydException schemaError(String message) {
        return new SpydException(message, "orm_schema_error", 0, null, null, null);
    }

    static SpydException schemaError(String message, Throwable cause) {
        return new SpydException(message, "orm_schema_error", 0, null, null, cause);
    }

    static SpydValue toSpydValue(Object value, String fieldTypeDdl) {
        if (value == null) {
            return SpydValue.NULL;
        }
        if (value instanceof SpydValue spyd) {
            return spyd;
        }
        String norm = fieldTypeDdl == null ? "" : fieldTypeDdl.trim().toLowerCase(Locale.ROOT);
        if ("u64".equals(norm)) {
            return switch (value) {
                case Long l -> SpydValue.u64(l);
                case Integer i -> SpydValue.u64(i.longValue());
                case BigInteger bi -> SpydValue.u64(bi);
                default -> SpydValue.of(value);
            };
        }
        if ("u32".equals(norm) && value instanceof Number n) {
            long v = n.longValue();
            if (v < 0 || v > 0xFFFF_FFFFL) {
                throw schemaError("value " + v + " out of u32 range");
            }
            return SpydValue.u32(v);
        }
        if ("u16".equals(norm) && value instanceof Number n) {
            int v = n.intValue();
            if (v < 0 || v > 0xFFFF) {
                throw schemaError("value " + v + " out of u16 range");
            }
            return SpydValue.u16(v);
        }
        if ("u8".equals(norm) && value instanceof Number n) {
            int v = n.intValue();
            if (v < 0 || v > 0xFF) {
                throw schemaError("value " + v + " out of u8 range");
            }
            return SpydValue.u8(v);
        }
        if ("text".equals(norm) && value instanceof String s) {
            return SpydValue.text(s);
        }
        if (value instanceof Enum<?> e) {
            if (norm.startsWith("enum(")) {
                return SpydValue.string(e.name());
            }
            return SpydValue.u16(e.ordinal());
        }
        return SpydValue.of(value);
    }

    static Object fromSpydValue(SpydValue cell, Class<?> targetType, String fieldTypeDdl) {
        if (cell == null || cell.isNull()) {
            if (targetType.isPrimitive()) {
                throw schemaError("null cell returned for primitive Java field `" + targetType.getSimpleName() + "`");
            }
            return null;
        }
        if (targetType == SpydValue.class) {
            return cell;
        }
        if (targetType == boolean.class || targetType == Boolean.class) {
            return cell.asBoolean();
        }
        if (targetType == byte.class || targetType == Byte.class) {
            return (byte) cell.asInt();
        }
        if (targetType == short.class || targetType == Short.class) {
            return (short) cell.asInt();
        }
        if (targetType == int.class || targetType == Integer.class) {
            return cell.asInt();
        }
        if (targetType == long.class || targetType == Long.class) {
            return cell.asLong();
        }
        if (targetType == BigInteger.class) {
            return cell.raw() instanceof BigInteger bi ? bi : BigInteger.valueOf(cell.asLong());
        }
        if (targetType == float.class || targetType == Float.class) {
            return (float) cell.asDouble();
        }
        if (targetType == double.class || targetType == Double.class) {
            return cell.asDouble();
        }
        if (targetType == BigDecimal.class) {
            return cell.asBigDecimal();
        }
        if (targetType == String.class) {
            if (cell.kind() == SpydValue.Kind.ENUM) {
                return String.valueOf(cell.asEnum());
            }
            return cell.asString();
        }
        if (targetType == byte[].class) {
            return cell.asBytes();
        }
        if (targetType == Instant.class) {
            return cell.asInstant();
        }
        if (targetType == LocalDate.class) {
            return cell.asLocalDate();
        }
        if (targetType == float[].class) {
            return cell.asVector();
        }
        if (targetType == dev.spyddb.SpydGeo.class) {
            return cell.asGeo();
        }
        if (targetType.isEnum()) {
            Object[] constants = targetType.getEnumConstants();
            if (cell.kind() == SpydValue.Kind.STRING || cell.kind() == SpydValue.Kind.TEXT) {
                String name = cell.asString();
                for (Object constant : constants) {
                    if (((Enum<?>) constant).name().equals(name)) {
                        return constant;
                    }
                }
                throw schemaError("unknown enum variant `" + name + "` for " + targetType.getSimpleName());
            }
            int ordinal = cell.kind() == SpydValue.Kind.ENUM ? cell.asEnum() : cell.asInt();
            if (ordinal < 0 || ordinal >= constants.length) {
                throw schemaError("enum ordinal " + ordinal + " out of range for " + targetType.getSimpleName());
            }
            return constants[ordinal];
        }
        throw schemaError("unsupported target Java field type: " + targetType.getName());
    }

    static Map<String, Object> parseJsonObject(String json) {
        if (json == null || json.isBlank()) {
            return Map.of();
        }
        try (JsonParser parser = JSON_FACTORY.createParser(json)) {
            if (parser.nextToken() != JsonToken.START_OBJECT) {
                throw schemaError("expected JSON object in _spyd_orm_schema");
            }
            return readObject(parser);
        } catch (IOException error) {
            throw schemaError("failed to parse schema JSON: " + error.getMessage(), error);
        }
    }

    private static Map<String, Object> readObject(JsonParser parser) throws IOException {
        Map<String, Object> map = new LinkedHashMap<>();
        while (parser.nextToken() == JsonToken.FIELD_NAME) {
            String key = parser.getCurrentName();
            parser.nextToken();
            map.put(key, readAny(parser));
        }
        return map;
    }

    private static List<Object> readArray(JsonParser parser) throws IOException {
        List<Object> list = new ArrayList<>();
        while (parser.nextToken() != JsonToken.END_ARRAY) {
            list.add(readAny(parser));
        }
        return list;
    }

    private static Object readAny(JsonParser parser) throws IOException {
        return switch (parser.currentToken()) {
            case START_OBJECT -> readObject(parser);
            case START_ARRAY -> readArray(parser);
            case VALUE_STRING -> parser.getText();
            case VALUE_NUMBER_INT -> parser.getLongValue();
            case VALUE_NUMBER_FLOAT -> parser.getDoubleValue();
            case VALUE_TRUE -> Boolean.TRUE;
            case VALUE_FALSE -> Boolean.FALSE;
            case VALUE_NULL -> null;
            default -> throw schemaError("unexpected JSON token: " + parser.currentToken());
        };
    }
}
