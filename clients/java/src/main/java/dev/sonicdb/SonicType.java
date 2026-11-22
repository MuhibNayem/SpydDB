package dev.sonicdb;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The type of a SonicQL column, parsed from the server's Rust {@code Debug}
 * rendering. It intentionally has no {@code java.sql.Types}: this is not a SQL
 * client.
 */
public final class SonicType {
    public enum Kind {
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
        ENUM,
        GEO_POINT,
        UNKNOWN
    }

    private static final Pattern STRING =
            Pattern.compile("String\\s*\\{\\s*max_len:\\s*(?:Some\\((\\d+)\\)|None)\\s*\\}");
    private static final Pattern DECIMAL =
            Pattern.compile("Decimal\\s*\\{\\s*precision:\\s*(\\d+),\\s*scale:\\s*(\\d+)\\s*\\}");
    private static final Pattern VECTOR =
            Pattern.compile("Vector\\s*\\{\\s*dimensions:\\s*(\\d+)\\s*\\}");
    private static final Pattern QUOTED = Pattern.compile("\"((?:[^\"\\\\]|\\\\.)*)\"");

    private final Kind kind;
    private final int precision;
    private final int scale;
    private final int length;
    private final int dimensions;
    private final List<String> variants;
    private final String raw;

    private SonicType(
            Kind kind,
            int precision,
            int scale,
            int length,
            int dimensions,
            List<String> variants,
            String raw) {
        this.kind = kind;
        this.precision = precision;
        this.scale = scale;
        this.length = length;
        this.dimensions = dimensions;
        this.variants = variants;
        this.raw = raw;
    }

    public static SonicType parse(String text) {
        String value = text == null ? "" : text.trim();
        Kind kind = switch (value) {
            case "Bool" -> Kind.BOOL;
            case "U8" -> Kind.U8;
            case "U16" -> Kind.U16;
            case "U32" -> Kind.U32;
            case "U64" -> Kind.U64;
            case "I8" -> Kind.I8;
            case "I16" -> Kind.I16;
            case "I32" -> Kind.I32;
            case "I64" -> Kind.I64;
            case "F32" -> Kind.F32;
            case "F64" -> Kind.F64;
            case "Text" -> Kind.TEXT;
            case "Bytes" -> Kind.BYTES;
            case "Timestamp" -> Kind.TIMESTAMP;
            case "Date" -> Kind.DATE;
            case "Json" -> Kind.JSON;
            case "GeoPoint" -> Kind.GEO_POINT;
            case "String" -> Kind.STRING;
            default -> null;
        };
        if (kind != null) {
            return new SonicType(kind, 0, 0, 0, 0, List.of(), value);
        }
        Matcher string = STRING.matcher(value);
        if (string.matches()) {
            int length = string.group(1) == null ? 0 : Integer.parseInt(string.group(1));
            return new SonicType(Kind.STRING, 0, 0, length, 0, List.of(), value);
        }
        Matcher decimal = DECIMAL.matcher(value);
        if (decimal.matches()) {
            return new SonicType(
                    Kind.DECIMAL,
                    Integer.parseInt(decimal.group(1)),
                    Integer.parseInt(decimal.group(2)),
                    0,
                    0,
                    List.of(),
                    value);
        }
        Matcher vector = VECTOR.matcher(value);
        if (vector.matches()) {
            return new SonicType(
                    Kind.VECTOR, 0, 0, 0, Integer.parseInt(vector.group(1)), List.of(), value);
        }
        if (value.startsWith("Enum")) {
            List<String> variants = new ArrayList<>();
            Matcher quoted = QUOTED.matcher(value);
            while (quoted.find()) {
                variants.add(unescape(quoted.group(1)));
            }
            return new SonicType(Kind.ENUM, 0, 0, 0, 0, List.copyOf(variants), value);
        }
        return new SonicType(Kind.UNKNOWN, 0, 0, 0, 0, List.of(), value);
    }

    private static String unescape(String text) {
        StringBuilder out = new StringBuilder(text.length());
        for (int index = 0; index < text.length(); index++) {
            char current = text.charAt(index);
            if (current == '\\' && index + 1 < text.length()) {
                out.append(text.charAt(++index));
            } else {
                out.append(current);
            }
        }
        return out.toString();
    }

    public Kind kind() {
        return kind;
    }

    public int precision() {
        return precision;
    }

    public int scale() {
        return scale;
    }

    public int length() {
        return length;
    }

    public int dimensions() {
        return dimensions;
    }

    public List<String> variants() {
        return variants;
    }

    public String raw() {
        return raw;
    }

    public boolean isText() {
        return kind == Kind.STRING || kind == Kind.TEXT || kind == Kind.ENUM;
    }

    public boolean isInteger() {
        return switch (kind) {
            case U8, U16, U32, U64, I8, I16, I32, I64, ENUM -> true;
            default -> false;
        };
    }

    public boolean isFloating() {
        return kind == Kind.F32 || kind == Kind.F64;
    }

    @Override
    public String toString() {
        return raw;
    }
}
