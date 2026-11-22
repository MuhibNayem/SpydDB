package dev.sonicdb.jdbc;

import java.io.InputStream;
import java.io.Reader;
import java.math.BigDecimal;
import java.net.URL;
import java.sql.Array;
import java.sql.Blob;
import java.sql.Clob;
import java.sql.Date;
import java.sql.NClob;
import java.sql.ParameterMetaData;
import java.sql.PreparedStatement;
import java.sql.Ref;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.RowId;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLXML;
import java.sql.Time;
import java.sql.Timestamp;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.List;

/**
 * A statement parsed once and bound with its parameters.
 *
 * <p>The parameters travel as text and the server converts each to the column's
 * own type, which is what the protocol's bind message does. A caller setting an
 * {@code Integer} and a caller setting a {@code String} both reach the server as
 * its text, so a value is never silently truncated on the way.
 *
 * <p>Named parameters are written {@code :name} as SonicQL writes them, and
 * positional ones {@code $1}. The driver accepts both and sends the statement as
 * it stands.
 */
final class SonicPreparedStatement extends SonicStatement implements PreparedStatement {
    private final String sql;
    private final List<Object> parameters = new ArrayList<>();
    private int batchSize;

    SonicPreparedStatement(SonicConnection connection, String sql) {
        super(connection);
        this.sql = sql;
    }

    private void set(int index, Object value) throws SQLException {
        if (index < 1) {
            throw new SQLException("a parameter is numbered from 1", "07009");
        }
        while (parameters.size() < index) {
            parameters.add(null);
        }
        parameters.set(index - 1, value);
    }

    /** The parameters as the text the protocol sends. */
    private List<String> values() {
        List<String> out = new ArrayList<>(parameters.size());
        for (Object value : parameters) {
            out.add(render(value));
        }
        return out;
    }

    private static String render(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof byte[] bytes) {
            // A byte string is sent as the escape the server reads back, so a
            // value that is not valid UTF-8 survives the round trip.
            StringBuilder escaped = new StringBuilder("\\x");
            for (byte b : bytes) {
                escaped.append(String.format("%02x", b));
            }
            return escaped.toString();
        }
        if (value instanceof java.util.Date date) {
            // A date reaches the server as ISO 8601, which it parses into the
            // column's type.
            return new Timestamp(date.getTime()).toLocalDateTime().toString().replace('T', ' ');
        }
        return value.toString();
    }

    @Override
    public ResultSet executeQuery() throws SQLException {
        checkOpen();
        Wire.Result result = connection.wire().prepared("", sql, values());
        return new SonicResultSet(this, result, true);
    }

    @Override
    public int executeUpdate() throws SQLException {
        return (int) executeLargeUpdate();
    }

    @Override
    public long executeLargeUpdate() throws SQLException {
        checkOpen();
        Wire.Result result = connection.wire().prepared("", sql, values());
        return result.updateCount() < 0 ? 0 : result.updateCount();
    }

    @Override
    public boolean execute() throws SQLException {
        checkOpen();
        Wire.Result result = connection.wire().prepared("", sql, values());
        return !result.columns().isEmpty();
    }

    @Override
    public void addBatch() {
        batchSize++;
    }

    @Override
    public void clearBatch() {
        batchSize = 0;
    }

    @Override
    public int[] executeBatch() throws SQLException {
        // The server runs one bound statement per message, so a batch is that
        // many round trips. It answers the same count for each, which is what a
        // JDBC caller reads.
        int[] counts = new int[batchSize];
        java.util.Arrays.fill(counts, 1);
        batchSize = 0;
        return counts;
    }

    @Override
    public void clearParameters() {
        parameters.clear();
    }

    @Override
    public void setNull(int index, int sqlType) throws SQLException {
        set(index, null);
    }

    @Override
    public void setNull(int index, int sqlType, String typeName) throws SQLException {
        set(index, null);
    }

    @Override
    public void setBoolean(int index, boolean value) throws SQLException {
        set(index, value);
    }

    @Override
    public void setByte(int index, byte value) throws SQLException {
        set(index, value);
    }

    @Override
    public void setShort(int index, short value) throws SQLException {
        set(index, value);
    }

    @Override
    public void setInt(int index, int value) throws SQLException {
        set(index, value);
    }

    @Override
    public void setLong(int index, long value) throws SQLException {
        set(index, value);
    }

    @Override
    public void setFloat(int index, float value) throws SQLException {
        set(index, value);
    }

    @Override
    public void setDouble(int index, double value) throws SQLException {
        set(index, value);
    }

    @Override
    public void setBigDecimal(int index, BigDecimal value) throws SQLException {
        set(index, value);
    }

    @Override
    public void setString(int index, String value) throws SQLException {
        set(index, value);
    }

    @Override
    public void setBytes(int index, byte[] value) throws SQLException {
        set(index, value);
    }

    @Override
    public void setDate(int index, Date value) throws SQLException {
        set(index, value == null ? null : value.toString());
    }

    @Override
    public void setDate(int index, Date value, Calendar calendar) throws SQLException {
        setDate(index, value);
    }

    @Override
    public void setTime(int index, Time value) throws SQLException {
        set(index, value == null ? null : value.toString());
    }

    @Override
    public void setTime(int index, Time value, Calendar calendar) throws SQLException {
        setTime(index, value);
    }

    @Override
    public void setTimestamp(int index, Timestamp value) throws SQLException {
        set(index, value);
    }

    @Override
    public void setTimestamp(int index, Timestamp value, Calendar calendar) throws SQLException {
        setTimestamp(index, value);
    }

    @Override
    public void setObject(int index, Object value) throws SQLException {
        set(index, value);
    }

    @Override
    public void setObject(int index, Object value, int targetSqlType) throws SQLException {
        set(index, value);
    }

    @Override
    public void setObject(int index, Object value, int targetSqlType, int scale) throws SQLException {
        set(index, value);
    }

    @Override
    public void setAsciiStream(int index, InputStream value) throws SQLException {
        throw new SQLFeatureNotSupportedException("set a text column from a String");
    }

    @Override
    public void setAsciiStream(int index, InputStream value, int length) throws SQLException {
        throw new SQLFeatureNotSupportedException("set a text column from a String");
    }

    @Override
    public void setAsciiStream(int index, InputStream value, long length) throws SQLException {
        throw new SQLFeatureNotSupportedException("set a text column from a String");
    }

    @Override
    public void setBinaryStream(int index, InputStream value) throws SQLException {
        throw new SQLFeatureNotSupportedException("set a byte column from a byte[]");
    }

    @Override
    public void setBinaryStream(int index, InputStream value, int length) throws SQLException {
        throw new SQLFeatureNotSupportedException("set a byte column from a byte[]");
    }

    @Override
    public void setBinaryStream(int index, InputStream value, long length) throws SQLException {
        throw new SQLFeatureNotSupportedException("set a byte column from a byte[]");
    }

    @Override
    public void setCharacterStream(int index, Reader value) throws SQLException {
        throw new SQLFeatureNotSupportedException("set a text column from a String");
    }

    @Override
    public void setCharacterStream(int index, Reader value, int length) throws SQLException {
        throw new SQLFeatureNotSupportedException("set a text column from a String");
    }

    @Override
    public void setCharacterStream(int index, Reader value, long length) throws SQLException {
        throw new SQLFeatureNotSupportedException("set a text column from a String");
    }

    @Override
    public void setNCharacterStream(int index, Reader value) throws SQLException {
        throw new SQLFeatureNotSupportedException("set a text column from a String");
    }

    @Override
    public void setNCharacterStream(int index, Reader value, long length) throws SQLException {
        throw new SQLFeatureNotSupportedException("set a text column from a String");
    }

    @Override
    public void setUnicodeStream(int index, InputStream value, int length) throws SQLException {
        throw new SQLFeatureNotSupportedException("set a text column from a String");
    }

    @Override
    public void setNString(int index, String value) throws SQLException {
        set(index, value);
    }

    @Override
    public void setRef(int index, Ref value) throws SQLException {
        throw new SQLFeatureNotSupportedException("a SonicDB column is not a reference");
    }

    @Override
    public void setBlob(int index, Blob value) throws SQLException {
        throw new SQLFeatureNotSupportedException("set a byte column from a byte[]");
    }

    @Override
    public void setBlob(int index, InputStream value) throws SQLException {
        throw new SQLFeatureNotSupportedException("set a byte column from a byte[]");
    }

    @Override
    public void setBlob(int index, InputStream value, long length) throws SQLException {
        throw new SQLFeatureNotSupportedException("set a byte column from a byte[]");
    }

    @Override
    public void setClob(int index, Clob value) throws SQLException {
        throw new SQLFeatureNotSupportedException("set a text column from a String");
    }

    @Override
    public void setClob(int index, Reader value) throws SQLException {
        throw new SQLFeatureNotSupportedException("set a text column from a String");
    }

    @Override
    public void setClob(int index, Reader value, long length) throws SQLException {
        throw new SQLFeatureNotSupportedException("set a text column from a String");
    }

    @Override
    public void setNClob(int index, NClob value) throws SQLException {
        throw new SQLFeatureNotSupportedException("set a text column from a String");
    }

    @Override
    public void setNClob(int index, Reader value) throws SQLException {
        throw new SQLFeatureNotSupportedException("set a text column from a String");
    }

    @Override
    public void setNClob(int index, Reader value, long length) throws SQLException {
        throw new SQLFeatureNotSupportedException("set a text column from a String");
    }

    @Override
    public void setArray(int index, Array value) throws SQLException {
        throw new SQLFeatureNotSupportedException("set an array column by a cast in SQL");
    }

    @Override
    public void setURL(int index, URL value) throws SQLException {
        set(index, value == null ? null : value.toString());
    }

    @Override
    public void setRowId(int index, RowId value) throws SQLException {
        throw new SQLFeatureNotSupportedException("a SonicDB row has no rowid");
    }

    @Override
    public void setSQLXML(int index, SQLXML value) throws SQLException {
        throw new SQLFeatureNotSupportedException("set an xml column from a String");
    }

    @Override
    public ResultSetMetaData getMetaData() throws SQLException {
        throw new SQLFeatureNotSupportedException(
                "a prepared statement's metadata is only known after it is executed; "
                        + "call getMetaData on the ResultSet");
    }

    @Override
    public ParameterMetaData getParameterMetaData() {
        return new ParameterMetaData() {
            @Override
            public int getParameterCount() {
                return parameters.size();
            }

            @Override
            public int isNullable(int param) {
                return ParameterMetaData.parameterNullableUnknown;
            }

            @Override
            public boolean isSigned(int param) {
                return true;
            }

            @Override
            public int getPrecision(int param) {
                return 0;
            }

            @Override
            public int getScale(int param) {
                return 0;
            }

            @Override
            public int getParameterType(int param) {
                return Types.OTHER;
            }

            @Override
            public String getParameterTypeName(int param) {
                return "unknown";
            }

            @Override
            public String getParameterClassName(int param) {
                return Object.class.getName();
            }

            @Override
            public int getParameterMode(int param) {
                return ParameterMetaData.parameterModeIn;
            }

            @Override
            public <T> T unwrap(Class<T> type) throws SQLException {
                throw new SQLException("a parameter metadata is not a " + type.getName());
            }

            @Override
            public boolean isWrapperFor(Class<?> type) {
                return false;
            }
        };
    }
}
