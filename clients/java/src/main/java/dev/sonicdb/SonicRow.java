package dev.sonicdb;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;

/** One row of a SonicQL result. Indexes are zero-based, like Java. */
public final class SonicRow {
    private final List<SonicValue> values;
    private final ColumnIndex index;

    SonicRow(List<SonicValue> values, ColumnIndex index) {
        this.values = values;
        this.index = index;
    }

    public int size() {
        return values.size();
    }

    public List<SonicColumn> columns() {
        return index.columns();
    }

    public SonicValue value(int column) {
        if (column < 0 || column >= values.size()) {
            throw new SonicException(
                    "column " + column + " is out of range", "client_no_column", 0, null, null, null);
        }
        return values.get(column);
    }

    public SonicValue value(String column) {
        return values.get(index.find(column));
    }

    public boolean isNull(int column) {
        return value(column).isNull();
    }

    public boolean isNull(String column) {
        return value(column).isNull();
    }

    public String getString(String column) {
        return value(column).asString();
    }

    public String getString(int column) {
        return value(column).asString();
    }

    public long getLong(String column) {
        return value(column).asLong();
    }

    public long getLong(int column) {
        return value(column).asLong();
    }

    public int getInt(String column) {
        return value(column).asInt();
    }

    public int getInt(int column) {
        return value(column).asInt();
    }

    public double getDouble(String column) {
        return value(column).asDouble();
    }

    public double getDouble(int column) {
        return value(column).asDouble();
    }

    public boolean getBoolean(String column) {
        return value(column).asBoolean();
    }

    public boolean getBoolean(int column) {
        return value(column).asBoolean();
    }

    public BigDecimal getBigDecimal(String column) {
        return value(column).asBigDecimal();
    }

    public BigDecimal getBigDecimal(int column) {
        return value(column).asBigDecimal();
    }

    public byte[] getBytes(String column) {
        return value(column).asBytes();
    }

    public byte[] getBytes(int column) {
        return value(column).asBytes();
    }

    public Instant getInstant(String column) {
        return value(column).asInstant();
    }

    public Instant getInstant(int column) {
        return value(column).asInstant();
    }

    public LocalDate getLocalDate(String column) {
        return value(column).asLocalDate();
    }

    public LocalDate getLocalDate(int column) {
        return value(column).asLocalDate();
    }

    public String getJson(String column) {
        return value(column).asJson();
    }

    public String getJson(int column) {
        return value(column).asJson();
    }

    public float[] getVector(String column) {
        return value(column).asVector();
    }

    public float[] getVector(int column) {
        return value(column).asVector();
    }

    public SonicGeo getGeo(String column) {
        return value(column).asGeo();
    }

    public SonicGeo getGeo(int column) {
        return value(column).asGeo();
    }

    public int getEnum(String column) {
        return value(column).asEnum();
    }

    public int getEnum(int column) {
        return value(column).asEnum();
    }

    public List<SonicValue> values() {
        return List.copyOf(values);
    }

    @Override
    public String toString() {
        List<String> kinds = new ArrayList<>(values.size());
        for (SonicValue value : values) {
            kinds.add(value.kind().name());
        }
        return "SonicRow(" + String.join(", ", kinds) + ")";
    }
}
