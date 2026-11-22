package dev.sonicdb.jdbc;

import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Types;
import java.util.List;

/**
 * What a result's columns are.
 *
 * <p>An ORM asks this to build a mapper and a BI tool asks it to build a table,
 * so each column reports the JDBC type that its Postgres OID maps to — the
 * mapping a Postgres driver makes, because the server uses Postgres's own type
 * identifiers.
 */
final class SonicResultSetMetaData implements ResultSetMetaData {
    private final List<Wire.Column> columns;

    SonicResultSetMetaData(List<Wire.Column> columns) {
        this.columns = columns;
    }

    @Override
    public int getColumnCount() {
        return columns.size();
    }

    @Override
    public String getColumnLabel(int column) throws SQLException {
        return column(column).name();
    }

    @Override
    public String getColumnName(int column) throws SQLException {
        // SonicDB sends the column's name as its label; there is no separate
        // `AS` name because the server has already applied it.
        return column(column).name();
    }

    @Override
    public int getColumnType(int column) throws SQLException {
        return jdbcType(column(column).typeOid());
    }

    @Override
    public String getColumnTypeName(int column) throws SQLException {
        return typeName(column(column).typeOid());
    }

    @Override
    public String getColumnClassName(int column) throws SQLException {
        return switch (jdbcType(column(column).typeOid())) {
            case Types.BOOLEAN -> Boolean.class.getName();
            case Types.BIGINT, Types.INTEGER, Types.SMALLINT, Types.TINYINT -> Long.class.getName();
            case Types.DOUBLE, Types.REAL -> Double.class.getName();
            case Types.NUMERIC, Types.DECIMAL -> java.math.BigDecimal.class.getName();
            case Types.DATE -> java.sql.Date.class.getName();
            case Types.TIME -> java.sql.Time.class.getName();
            case Types.TIMESTAMP -> java.sql.Timestamp.class.getName();
            case Types.BINARY, Types.VARBINARY, Types.LONGVARBINARY -> byte[].class.getName();
            default -> String.class.getName();
        };
    }

    /** The JDBC type an OID maps to, as the Postgres driver maps it. */
    static int jdbcType(int oid) {
        return switch (oid) {
            case 16 -> Types.BOOLEAN;
            case 17 -> Types.BINARY;
            case 20 -> Types.BIGINT;
            case 21 -> Types.SMALLINT;
            case 23 -> Types.INTEGER;
            case 700 -> Types.REAL;
            case 701 -> Types.DOUBLE;
            case 1700 -> Types.NUMERIC;
            case 1043 -> Types.VARCHAR;
            case 25, 1042, 19 -> Types.VARCHAR;
            case 1082 -> Types.DATE;
            case 1083 -> Types.TIME;
            case 1114 -> Types.TIMESTAMP;
            case 1184 -> Types.TIMESTAMP;
            case 2950 -> Types.OTHER;
            case 3802, 114 -> Types.OTHER;
            case 869, 650, 829 -> Types.OTHER;
            case 1560, 1562 -> Types.OTHER;
            case 142 -> Types.OTHER;
            default -> Types.OTHER;
        };
    }

    /** The SQL name of an OID. */
    static String typeName(int oid) {
        return switch (oid) {
            case 16 -> "bool";
            case 17 -> "bytea";
            case 20 -> "int8";
            case 21 -> "int2";
            case 23 -> "int4";
            case 700 -> "float4";
            case 701 -> "float8";
            case 1700 -> "numeric";
            case 1043 -> "varchar";
            case 25 -> "text";
            case 1042 -> "bpchar";
            case 19 -> "name";
            case 1082 -> "date";
            case 1083 -> "time";
            case 1114 -> "timestamp";
            case 1184 -> "timestamptz";
            case 2950 -> "uuid";
            case 3802 -> "jsonb";
            case 114 -> "json";
            case 869 -> "inet";
            case 650 -> "cidr";
            case 829 -> "macaddr";
            case 1560 -> "bit";
            case 1562 -> "varbit";
            case 142 -> "xml";
            default -> "unknown";
        };
    }

    private Wire.Column column(int column) throws SQLException {
        if (column < 1 || column > columns.size()) {
            throw new SQLException("there is no column " + column, "42P02");
        }
        return columns.get(column - 1);
    }

    @Override
    public boolean isAutoIncrement(int column) {
        // A SonicDB key is a column the caller supplies; no column is generated.
        return false;
    }

    @Override
    public boolean isCaseSensitive(int column) throws SQLException {
        int type = jdbcType(column(column).typeOid());
        return type == Types.VARCHAR || type == Types.OTHER;
    }

    @Override
    public boolean isSearchable(int column) {
        return true;
    }

    @Override
    public boolean isCurrency(int column) {
        return false;
    }

    @Override
    public int isNullable(int column) {
        return columnNullableUnknown;
    }

    @Override
    public boolean isSigned(int column) throws SQLException {
        int type = jdbcType(column(column).typeOid());
        return type == Types.BIGINT
                || type == Types.INTEGER
                || type == Types.SMALLINT
                || type == Types.TINYINT
                || type == Types.DOUBLE
                || type == Types.REAL
                || type == Types.NUMERIC
                || type == Types.DECIMAL;
    }

    @Override
    public int getColumnDisplaySize(int column) {
        return 255;
    }

    @Override
    public int getPrecision(int column) {
        return 0;
    }

    @Override
    public int getScale(int column) {
        return 0;
    }

    @Override
    public String getSchemaName(int column) {
        return "";
    }

    @Override
    public String getTableName(int column) {
        return "";
    }

    @Override
    public String getCatalogName(int column) {
        return "";
    }

    @Override
    public boolean isReadOnly(int column) {
        return true;
    }

    @Override
    public boolean isWritable(int column) {
        return false;
    }

    @Override
    public boolean isDefinitelyWritable(int column) {
        return false;
    }

    @Override
    public <T> T unwrap(Class<T> type) throws SQLException {
        if (type.isInstance(this)) {
            return type.cast(this);
        }
        throw new SQLException("this metadata is not a " + type.getName());
    }

    @Override
    public boolean isWrapperFor(Class<?> type) {
        return type.isInstance(this);
    }
}
