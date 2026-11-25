package dev.spyddb.orm;

import dev.spyddb.SpydValue;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;

/** Assigns positional {@code $1, $2, ...} parameters and decimal casts for one SpydQL statement. */
public final class Binder {
    private final List<SpydValue> params = new ArrayList<>();

    public String bindRaw(SpydValue value) {
        params.add(value == null ? SpydValue.NULL : value);
        return "$" + params.size();
    }

    public String bindCast(SpydValue value, String castType) {
        params.add(value == null ? SpydValue.NULL : value);
        return "cast($" + params.size() + " as " + castType + ")";
    }

    public String bindFieldValue(Object value, EntityMetadata.FieldDef field) {
        if (value == null) {
            return bindRaw(SpydValue.NULL);
        }
        if (field != null && field.isDecimal()) {
            BigDecimal dec = switch (value) {
                case BigDecimal bd -> bd;
                case String s -> parseDecimalStrict(s);
                case Integer i -> BigDecimal.valueOf(i.longValue());
                case Long l -> BigDecimal.valueOf(l);
                case Double d -> BigDecimal.valueOf(d);
                case Float f -> BigDecimal.valueOf(f.doubleValue());
                case SpydValue sv when !sv.isNull() -> sv.asBigDecimal();
                default -> throw OrmSyntax.schemaError(
                        "cannot convert `" + value + "` to decimal for `" + field.name() + "`");
            };
            validateDecimalBounds(dec, field.decimalPrecision(), field.decimalScale(), field.name());
            return bindCast(
                    SpydValue.string(dec.toPlainString()),
                    "decimal(" + field.decimalPrecision() + ", " + field.decimalScale() + ")");
        }
        SpydValue spyd =
                field != null
                        ? OrmSyntax.toSpydValue(value, field.typeDdl())
                        : SpydValue.of(value);
        return bindRaw(spyd);
    }

    String bindColumnValue(EntityMetadata<?> meta, String colName, Object value) {
        EntityMetadata.FieldDef field = meta != null && colName != null ? meta.field(colName) : null;
        return bindFieldValue(value, field);
    }

    public List<SpydValue> parameters() {
        return List.copyOf(params);
    }

    private static BigDecimal parseDecimalStrict(String raw) {
        try {
            return new BigDecimal(raw.trim());
        } catch (NumberFormatException error) {
            throw OrmSyntax.schemaError("invalid decimal value `" + raw + "`", error);
        }
    }

    private static void validateDecimalBounds(
            BigDecimal dec, int precision, int scale, String fieldName) {
        BigDecimal normalized = dec.stripTrailingZeros();
        int effScale = Math.max(0, normalized.scale());
        int effPrecision = normalized.unscaledValue().abs().toString().length();
        int intDigits = Math.max(1, effPrecision - normalized.scale());
        int maxIntDigits = precision - scale;
        if (effScale > scale || intDigits > maxIntDigits) {
            throw OrmSyntax.schemaError(
                    "decimal `" + dec.toPlainString() + "` exceeds decimal(" + precision + ", " + scale
                            + ") on `" + fieldName + "`");
        }
    }
}
