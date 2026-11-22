package dev.sonicdb.jdbc;

import java.io.InputStream;
import java.io.Reader;
import java.math.BigDecimal;
import java.net.InetAddress;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.sql.Array;
import java.sql.Blob;
import java.sql.Clob;
import java.sql.Date;
import java.sql.NClob;
import java.sql.Ref;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.RowId;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLWarning;
import java.sql.SQLXML;
import java.sql.Statement;
import java.sql.Time;
import java.sql.Timestamp;
import java.util.Calendar;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * A result, read forward once.
 *
 * <p>The driver holds the whole answer, because the protocol's simple query
 * returns it as one: the server sends every row before it is ready for another
 * statement. That is the same trade psql makes, and it is what lets a
 * {@code ResultSet} outlive the call that produced it.
 */
final class SonicResultSet implements ResultSet {
    private final SonicStatement statement;
    private final Wire.Result result;
    private final Map<String, Integer> byLabel = new HashMap<>();
    private int row = -1;
    private boolean readOnly = true;
    private boolean closed;
    private int maxRows;
    private boolean wasNull;

    SonicResultSet(SonicStatement statement, Wire.Result result, boolean readOnly) {
        this.statement = statement;
        this.result = result;
        this.readOnly = readOnly;
        // A label resolves to its first column, which is what JDBC specifies
        // when two columns share a name.
        List<Wire.Column> columns = result.columns();
        for (int index = 0; index < columns.size(); index++) {
            byLabel.putIfAbsent(columns.get(index).name().toLowerCase(java.util.Locale.ROOT), index + 1);
        }
    }

    void setMaxRows(int maxRows) {
        this.maxRows = maxRows;
    }

    @Override
    public boolean next() {
        if (closed) {
            return false;
        }
        int next = row + 1;
        if (maxRows > 0 && next >= maxRows) {
            return false;
        }
        if (next >= result.rows().size()) {
            row = result.rows().size();
            return false;
        }
        row = next;
        return true;
    }

    @Override
    public void close() {
        closed = true;
    }

    @Override
    public boolean isClosed() {
        return closed;
    }

    @Override
    public boolean wasNull() {
        return wasNull;
    }

    @Override
    public Statement getStatement() {
        return statement;
    }

    @Override
    public ResultSetMetaData getMetaData() {
        return new SonicResultSetMetaData(result.columns());
    }

    // ------------------------------------------------------------------ access

    /** The raw bytes of a column, or null. */
    private byte[] bytes(int column) throws SQLException {
        if (closed) {
            throw new SQLException("the result set is closed", "24000");
        }
        if (row < 0 || row >= result.rows().size()) {
            throw new SQLException("the result set is not on a row", "24000");
        }
        if (column < 1 || column > result.columns().size()) {
            throw new SQLException("there is no column " + column, "42P02");
        }
        byte[] value = result.rows().get(row)[column - 1];
        wasNull = value == null;
        return value;
    }

    private int column(String label) throws SQLException {
        if (label == null) {
            throw new SQLException("a column label is null", "42P02");
        }
        Integer index = byLabel.get(label.toLowerCase(java.util.Locale.ROOT));
        if (index == null) {
            throw new SQLException("there is no column named " + label, "42P02");
        }
        return index;
    }

    private String text(int column) throws SQLException {
        byte[] value = bytes(column);
        return value == null ? null : new String(value, StandardCharsets.UTF_8);
    }

    @Override
    public String getString(int column) throws SQLException {
        return text(column);
    }

    @Override
    public String getString(String label) throws SQLException {
        return getString(column(label));
    }

    @Override
    public boolean getBoolean(int column) throws SQLException {
        String value = text(column);
        if (value == null) {
            return false;
        }
        // The wire carries the server's own text, so `t`/`f` and `true`/`false`
        // are both what a boolean arrives as, depending on the type it came
        // from.
        return value.equalsIgnoreCase("t")
                || value.equalsIgnoreCase("true")
                || value.equals("1")
                || value.equalsIgnoreCase("yes");
    }

    @Override
    public boolean getBoolean(String label) throws SQLException {
        return getBoolean(column(label));
    }

    @Override
    public byte getByte(int column) throws SQLException {
        String value = text(column);
        if (value == null) {
            return 0;
        }
        try {
            return (byte) Long.parseLong(value.trim());
        } catch (NumberFormatException notANumber) {
            throw new SQLException("column " + column + " is not a whole number: " + value, "22018");
        }
    }

    @Override
    public byte getByte(String label) throws SQLException {
        return getByte(column(label));
    }

    @Override
    public short getShort(int column) throws SQLException {
        String value = text(column);
        if (value == null) {
            return 0;
        }
        try {
            return (short) Long.parseLong(value.trim());
        } catch (NumberFormatException notANumber) {
            throw new SQLException("column " + column + " is not a whole number: " + value, "22018");
        }
    }

    @Override
    public short getShort(String label) throws SQLException {
        return getShort(column(label));
    }

    @Override
    public int getInt(int column) throws SQLException {
        String value = text(column);
        if (value == null) {
            return 0;
        }
        try {
            return Integer.parseInt(value.trim());
        } catch (NumberFormatException notANumber) {
            throw new SQLException("column " + column + " is not a whole number: " + value, "22018");
        }
    }

    @Override
    public int getInt(String label) throws SQLException {
        return getInt(column(label));
    }

    @Override
    public long getLong(int column) throws SQLException {
        String value = text(column);
        if (value == null) {
            return 0;
        }
        try {
            return Long.parseLong(value.trim());
        } catch (NumberFormatException notANumber) {
            throw new SQLException("column " + column + " is not a whole number: " + value, "22018");
        }
    }

    @Override
    public long getLong(String label) throws SQLException {
        return getLong(column(label));
    }

    @Override
    public float getFloat(int column) throws SQLException {
        String value = text(column);
        if (value == null) {
            return 0;
        }
        try {
            return Float.parseFloat(value.trim());
        } catch (NumberFormatException notANumber) {
            throw new SQLException("column " + column + " is not a number: " + value, "22018");
        }
    }

    @Override
    public float getFloat(String label) throws SQLException {
        return getFloat(column(label));
    }

    @Override
    public double getDouble(int column) throws SQLException {
        String value = text(column);
        if (value == null) {
            return 0;
        }
        try {
            return Double.parseDouble(value.trim());
        } catch (NumberFormatException notANumber) {
            throw new SQLException("column " + column + " is not a number: " + value, "22018");
        }
    }

    @Override
    public double getDouble(String label) throws SQLException {
        return getDouble(column(label));
    }

    @Override
    public BigDecimal getBigDecimal(int column) throws SQLException {
        String value = text(column);
        if (value == null) {
            return null;
        }
        try {
            return new BigDecimal(value.trim());
        } catch (NumberFormatException notANumber) {
            throw new SQLException("column " + column + " is not a number: " + value, "22018");
        }
    }

    @Override
    public BigDecimal getBigDecimal(String label) throws SQLException {
        return getBigDecimal(column(label));
    }

    @Override
    @Deprecated
    public BigDecimal getBigDecimal(int column, int scale) throws SQLException {
        BigDecimal value = getBigDecimal(column);
        return value == null ? null : value.setScale(scale, java.math.RoundingMode.HALF_UP);
    }

    @Override
    @Deprecated
    public BigDecimal getBigDecimal(String label, int scale) throws SQLException {
        return getBigDecimal(column(label), scale);
    }

    @Override
    public byte[] getBytes(int column) throws SQLException {
        return bytes(column);
    }

    @Override
    public byte[] getBytes(String label) throws SQLException {
        return getBytes(column(label));
    }

    @Override
    public Date getDate(int column) throws SQLException {
        String value = text(column);
        if (value == null) {
            return null;
        }
        try {
            return Date.valueOf(value.length() > 10 ? value.substring(0, 10) : value);
        } catch (IllegalArgumentException notADate) {
            throw new SQLException("column " + column + " is not a date: " + value, "22007");
        }
    }

    @Override
    public Date getDate(String label) throws SQLException {
        return getDate(column(label));
    }

    @Override
    public Date getDate(int column, Calendar calendar) throws SQLException {
        return getDate(column);
    }

    @Override
    public Date getDate(String label, Calendar calendar) throws SQLException {
        return getDate(column(label));
    }

    @Override
    public Time getTime(int column) throws SQLException {
        String value = text(column);
        if (value == null) {
            return null;
        }
        try {
            return Time.valueOf(value.contains("T")
                    ? value.substring(value.indexOf('T') + 1)
                    : value);
        } catch (IllegalArgumentException notATime) {
            throw new SQLException("column " + column + " is not a time: " + value, "22007");
        }
    }

    @Override
    public Time getTime(String label) throws SQLException {
        return getTime(column(label));
    }

    @Override
    public Time getTime(int column, Calendar calendar) throws SQLException {
        return getTime(column);
    }

    @Override
    public Time getTime(String label, Calendar calendar) throws SQLException {
        return getTime(column(label));
    }

    @Override
    public Timestamp getTimestamp(int column) throws SQLException {
        String value = text(column);
        if (value == null) {
            return null;
        }
        String normalised = value.trim().replace('T', ' ');
        if (normalised.endsWith("Z")) {
            normalised = normalised.substring(0, normalised.length() - 1);
        }
        try {
            return Timestamp.valueOf(normalised);
        } catch (IllegalArgumentException notATimestamp) {
            throw new SQLException(
                    "column " + column + " is not a timestamp: " + value, "22007");
        }
    }

    @Override
    public Timestamp getTimestamp(String label) throws SQLException {
        return getTimestamp(column(label));
    }

    @Override
    public Timestamp getTimestamp(int column, Calendar calendar) throws SQLException {
        return getTimestamp(column);
    }

    @Override
    public Timestamp getTimestamp(String label, Calendar calendar) throws SQLException {
        return getTimestamp(column(label));
    }

    /**
     * One value, as the Java type its column's SQL type maps to.
     *
     * <p>This is what an ORM calls for a mapper it generated, so the mapping is
     * the JDBC one rather than a private one: an {@code int8} is a
     * {@code Long}, a {@code text} is a {@code String}, an {@code bool} is a
     * {@code Boolean}, and a null is null.
     */
    @Override
    public Object getObject(int column) throws SQLException {
        byte[] raw = bytes(column);
        if (raw == null) {
            return null;
        }
        int oid = result.columns().get(column - 1).typeOid();
        return switch (oid) {
            case 16 -> getBoolean(column);
            case 17 -> raw;
            case 20, 21, 23 -> {
                try {
                    yield Long.parseLong(new String(raw, StandardCharsets.UTF_8).trim());
                } catch (NumberFormatException notANumber) {
                    throw new SQLException("column " + column + " is not a whole number", "22018");
                }
            }
            case 700, 701 -> {
                try {
                    yield Double.parseDouble(new String(raw, StandardCharsets.UTF_8).trim());
                } catch (NumberFormatException notANumber) {
                    throw new SQLException("column " + column + " is not a number", "22018");
                }
            }
            case 1700 -> new BigDecimal(new String(raw, StandardCharsets.UTF_8).trim());
            case 1082 -> getDate(column);
            case 1083, 1114, 1184 -> getTimestamp(column);
            case 2950 -> java.util.UUID.fromString(new String(raw, StandardCharsets.UTF_8));
            case 869, 650, 829 -> {
                try {
                    yield InetAddress.getByName(new String(raw, StandardCharsets.UTF_8));
                } catch (java.net.UnknownHostException notAnAddress) {
                    throw new SQLException(
                            "column " + column + " is not an address", "22P02");
                }
            }
            default -> new String(raw, StandardCharsets.UTF_8);
        };
    }

    @Override
    public Object getObject(String label) throws SQLException {
        return getObject(column(label));
    }

    @Override
    public Object getObject(int column, Map<String, Class<?>> map) throws SQLException {
        return getObject(column);
    }

    @Override
    public Object getObject(String label, Map<String, Class<?>> map) throws SQLException {
        return getObject(column(label));
    }

    @Override
    public <T> T getObject(int column, Class<T> type) throws SQLException {
        Object value = getObject(column);
        if (value == null) {
            return null;
        }
        if (type.isInstance(value)) {
            return type.cast(value);
        }
        // A caller asking for a type the value is not is a caller whose mapping
        // disagrees with the column, so say which.
        throw new SQLException(
                "column " + column + " is a " + value.getClass().getSimpleName()
                        + " and the caller asked for a " + type.getSimpleName(),
                "22018");
    }

    @Override
    public <T> T getObject(String label, Class<T> type) throws SQLException {
        return getObject(column(label), type);
    }

    @Override
    public int findColumn(String label) throws SQLException {
        return column(label);
    }

    @Override
    public Array getArray(int column) throws SQLException {
        throw new SQLFeatureNotSupportedException("a SonicDB array reads as its text");
    }

    @Override
    public Array getArray(String label) throws SQLException {
        return getArray(column(label));
    }

    @Override
    public int getHoldability() {
        return HOLD_CURSORS_OVER_COMMIT;
    }

    // ------------------------------------------------------------------ cursor

    @Override
    public void beforeFirst() throws SQLException {
        throw new SQLFeatureNotSupportedException("a SonicDB result is forward-only");
    }

    @Override
    public void afterLast() throws SQLException {
        throw new SQLFeatureNotSupportedException("a SonicDB result is forward-only");
    }

    @Override
    public boolean first() throws SQLException {
        throw new SQLFeatureNotSupportedException("a SonicDB result is forward-only");
    }

    @Override
    public boolean last() throws SQLException {
        throw new SQLFeatureNotSupportedException("a SonicDB result is forward-only");
    }

    @Override
    public boolean absolute(int row) throws SQLException {
        throw new SQLFeatureNotSupportedException("a SonicDB result is forward-only");
    }

    @Override
    public boolean relative(int rows) throws SQLException {
        throw new SQLFeatureNotSupportedException("a SonicDB result is forward-only");
    }

    @Override
    public boolean previous() throws SQLException {
        throw new SQLFeatureNotSupportedException("a SonicDB result is forward-only");
    }

    @Override
    public void setFetchDirection(int direction) throws SQLException {
        if (direction != FETCH_FORWARD) {
            throw new SQLFeatureNotSupportedException("a SonicDB result is read forward only");
        }
    }

    @Override
    public int getFetchDirection() {
        return FETCH_FORWARD;
    }

    @Override
    public void setFetchSize(int rows) throws SQLException {
        if (rows < 0) {
            throw new SQLException("a fetch size cannot be negative", "HY092");
        }
    }

    @Override
    public int getFetchSize() {
        return 0;
    }

    @Override
    public int getType() {
        return TYPE_FORWARD_ONLY;
    }

    @Override
    public int getConcurrency() {
        return CONCUR_READ_ONLY;
    }

    @Override
    public int getRow() {
        return row >= 0 && row < result.rows().size() ? row + 1 : 0;
    }

    @Override
    public boolean isBeforeFirst() {
        return row < 0 && !result.rows().isEmpty();
    }

    @Override
    public boolean isAfterLast() {
        return row >= result.rows().size() && !result.rows().isEmpty();
    }

    @Override
    public boolean isFirst() {
        return row == 0 && !result.rows().isEmpty();
    }

    @Override
    public boolean isLast() {
        return row == result.rows().size() - 1 && row >= 0;
    }

    @Override
    public SQLWarning getWarnings() {
        return null;
    }

    @Override
    public void clearWarnings() {
    }

    @Override
    public String getCursorName() throws SQLException {
        throw new SQLFeatureNotSupportedException("a SonicDB result has no cursor name");
    }

    @Override
    public <T> T unwrap(Class<T> type) throws SQLException {
        if (type.isInstance(this)) {
            return type.cast(this);
        }
        throw new SQLException("this result set is not a " + type.getName());
    }

    @Override
    public boolean isWrapperFor(Class<?> type) {
        return type.isInstance(this);
    }

    // ------------------------------------------------------- unsupported updates

    private static SQLException notUpdatable() {
        return new SQLFeatureNotSupportedException(
                "a SonicDB result is read-only; write through a statement");
    }

    @Override public boolean rowUpdated() { return false; }
    @Override public boolean rowInserted() { return false; }
    @Override public boolean rowDeleted() { return false; }
    @Override public void insertRow() throws SQLException { throw notUpdatable(); }
    @Override public void updateRow() throws SQLException { throw notUpdatable(); }
    @Override public void deleteRow() throws SQLException { throw notUpdatable(); }
    @Override public void refreshRow() throws SQLException { throw notUpdatable(); }
    @Override public void cancelRowUpdates() throws SQLException { throw notUpdatable(); }
    @Override public void moveToInsertRow() throws SQLException { throw notUpdatable(); }
    @Override public void moveToCurrentRow() throws SQLException { throw notUpdatable(); }
    @Override public void updateNull(int column) throws SQLException { throw notUpdatable(); }
    @Override public void updateNull(String label) throws SQLException { throw notUpdatable(); }
    @Override public void updateBoolean(int c, boolean v) throws SQLException { throw notUpdatable(); }
    @Override public void updateBoolean(String l, boolean v) throws SQLException { throw notUpdatable(); }
    @Override public void updateByte(int c, byte v) throws SQLException { throw notUpdatable(); }
    @Override public void updateByte(String l, byte v) throws SQLException { throw notUpdatable(); }
    @Override public void updateShort(int c, short v) throws SQLException { throw notUpdatable(); }
    @Override public void updateShort(String l, short v) throws SQLException { throw notUpdatable(); }
    @Override public void updateInt(int c, int v) throws SQLException { throw notUpdatable(); }
    @Override public void updateInt(String l, int v) throws SQLException { throw notUpdatable(); }
    @Override public void updateLong(int c, long v) throws SQLException { throw notUpdatable(); }
    @Override public void updateLong(String l, long v) throws SQLException { throw notUpdatable(); }
    @Override public void updateFloat(int c, float v) throws SQLException { throw notUpdatable(); }
    @Override public void updateFloat(String l, float v) throws SQLException { throw notUpdatable(); }
    @Override public void updateDouble(int c, double v) throws SQLException { throw notUpdatable(); }
    @Override public void updateDouble(String l, double v) throws SQLException { throw notUpdatable(); }
    @Override public void updateBigDecimal(int c, BigDecimal v) throws SQLException { throw notUpdatable(); }
    @Override public void updateBigDecimal(String l, BigDecimal v) throws SQLException { throw notUpdatable(); }
    @Override public void updateString(int c, String v) throws SQLException { throw notUpdatable(); }
    @Override public void updateString(String l, String v) throws SQLException { throw notUpdatable(); }
    @Override public void updateBytes(int c, byte[] v) throws SQLException { throw notUpdatable(); }
    @Override public void updateBytes(String l, byte[] v) throws SQLException { throw notUpdatable(); }
    @Override public void updateDate(int c, Date v) throws SQLException { throw notUpdatable(); }
    @Override public void updateDate(String l, Date v) throws SQLException { throw notUpdatable(); }
    @Override public void updateTime(int c, Time v) throws SQLException { throw notUpdatable(); }
    @Override public void updateTime(String l, Time v) throws SQLException { throw notUpdatable(); }
    @Override public void updateTimestamp(int c, Timestamp v) throws SQLException { throw notUpdatable(); }
    @Override public void updateTimestamp(String l, Timestamp v) throws SQLException { throw notUpdatable(); }
    @Override public void updateAsciiStream(int c, InputStream x) throws SQLException { throw notUpdatable(); }
    @Override public void updateAsciiStream(String l, InputStream x) throws SQLException { throw notUpdatable(); }
    @Override public void updateAsciiStream(int c, InputStream x, int n) throws SQLException { throw notUpdatable(); }
    @Override public void updateAsciiStream(String l, InputStream x, int n) throws SQLException { throw notUpdatable(); }
    @Override public void updateAsciiStream(int c, InputStream x, long n) throws SQLException { throw notUpdatable(); }
    @Override public void updateAsciiStream(String l, InputStream x, long n) throws SQLException { throw notUpdatable(); }
    @Override public void updateBinaryStream(int c, InputStream x) throws SQLException { throw notUpdatable(); }
    @Override public void updateBinaryStream(String l, InputStream x) throws SQLException { throw notUpdatable(); }
    @Override public void updateBinaryStream(int c, InputStream x, int n) throws SQLException { throw notUpdatable(); }
    @Override public void updateBinaryStream(String l, InputStream x, int n) throws SQLException { throw notUpdatable(); }
    @Override public void updateBinaryStream(int c, InputStream x, long n) throws SQLException { throw notUpdatable(); }
    @Override public void updateBinaryStream(String l, InputStream x, long n) throws SQLException { throw notUpdatable(); }
    @Override public void updateCharacterStream(int c, Reader x) throws SQLException { throw notUpdatable(); }
    @Override public void updateCharacterStream(String l, Reader x) throws SQLException { throw notUpdatable(); }
    @Override public void updateCharacterStream(int c, Reader x, int n) throws SQLException { throw notUpdatable(); }
    @Override public void updateCharacterStream(String l, Reader x, int n) throws SQLException { throw notUpdatable(); }
    @Override public void updateCharacterStream(int c, Reader x, long n) throws SQLException { throw notUpdatable(); }
    @Override public void updateCharacterStream(String l, Reader x, long n) throws SQLException { throw notUpdatable(); }
    @Override public void updateObject(int c, Object v) throws SQLException { throw notUpdatable(); }
    @Override public void updateObject(String l, Object v) throws SQLException { throw notUpdatable(); }
    @Override public void updateObject(int c, Object v, int s) throws SQLException { throw notUpdatable(); }
    @Override public void updateObject(String l, Object v, int s) throws SQLException { throw notUpdatable(); }
    @Override public void updateRef(int c, Ref v) throws SQLException { throw notUpdatable(); }
    @Override public void updateRef(String l, Ref v) throws SQLException { throw notUpdatable(); }
    @Override public void updateBlob(int c, Blob v) throws SQLException { throw notUpdatable(); }
    @Override public void updateBlob(String l, Blob v) throws SQLException { throw notUpdatable(); }
    @Override public void updateBlob(int c, InputStream v) throws SQLException { throw notUpdatable(); }
    @Override public void updateBlob(String l, InputStream v) throws SQLException { throw notUpdatable(); }
    @Override public void updateBlob(int c, InputStream v, long n) throws SQLException { throw notUpdatable(); }
    @Override public void updateBlob(String l, InputStream v, long n) throws SQLException { throw notUpdatable(); }
    @Override public void updateClob(int c, Clob v) throws SQLException { throw notUpdatable(); }
    @Override public void updateClob(String l, Clob v) throws SQLException { throw notUpdatable(); }
    @Override public void updateClob(int c, Reader v) throws SQLException { throw notUpdatable(); }
    @Override public void updateClob(String l, Reader v) throws SQLException { throw notUpdatable(); }
    @Override public void updateClob(int c, Reader v, long n) throws SQLException { throw notUpdatable(); }
    @Override public void updateClob(String l, Reader v, long n) throws SQLException { throw notUpdatable(); }
    @Override public void updateArray(int c, Array v) throws SQLException { throw notUpdatable(); }
    @Override public void updateArray(String l, Array v) throws SQLException { throw notUpdatable(); }
    @Override public void updateRowId(int c, RowId v) throws SQLException { throw notUpdatable(); }
    @Override public void updateRowId(String l, RowId v) throws SQLException { throw notUpdatable(); }
    @Override public void updateNString(int c, String v) throws SQLException { throw notUpdatable(); }
    @Override public void updateNString(String l, String v) throws SQLException { throw notUpdatable(); }
    @Override public void updateNClob(int c, NClob v) throws SQLException { throw notUpdatable(); }
    @Override public void updateNClob(String l, NClob v) throws SQLException { throw notUpdatable(); }
    @Override public void updateNClob(int c, Reader v) throws SQLException { throw notUpdatable(); }
    @Override public void updateNClob(String l, Reader v) throws SQLException { throw notUpdatable(); }
    @Override public void updateNClob(int c, Reader v, long n) throws SQLException { throw notUpdatable(); }
    @Override public void updateNClob(String l, Reader v, long n) throws SQLException { throw notUpdatable(); }
    @Override public void updateSQLXML(int c, SQLXML v) throws SQLException { throw notUpdatable(); }
    @Override public void updateSQLXML(String l, SQLXML v) throws SQLException { throw notUpdatable(); }
    @Override public void updateNCharacterStream(int c, Reader v) throws SQLException { throw notUpdatable(); }
    @Override public void updateNCharacterStream(String l, Reader v) throws SQLException { throw notUpdatable(); }
    @Override public void updateNCharacterStream(int c, Reader v, long n) throws SQLException { throw notUpdatable(); }
    @Override public void updateNCharacterStream(String l, Reader v, long n) throws SQLException { throw notUpdatable(); }

    // ------------------------------------------------------- unsupported readers

    @Override public InputStream getAsciiStream(int c) throws SQLException {
        throw new SQLFeatureNotSupportedException("read a text column as a String"); }
    @Override public InputStream getAsciiStream(String l) throws SQLException { return getAsciiStream(column(l)); }
    @Override public InputStream getUnicodeStream(int c) throws SQLException {
        throw new SQLFeatureNotSupportedException("read a text column as a String"); }
    @Override public InputStream getUnicodeStream(String l) throws SQLException { return getUnicodeStream(column(l)); }
    @Override public InputStream getBinaryStream(int c) throws SQLException {
        throw new SQLFeatureNotSupportedException("read a byte column as a byte[]"); }
    @Override public InputStream getBinaryStream(String l) throws SQLException { return getBinaryStream(column(l)); }
    @Override public Reader getCharacterStream(int c) throws SQLException {
        throw new SQLFeatureNotSupportedException("read a text column as a String"); }
    @Override public Reader getCharacterStream(String l) throws SQLException { return getCharacterStream(column(l)); }
    @Override public Reader getNCharacterStream(int c) throws SQLException {
        throw new SQLFeatureNotSupportedException("read a text column as a String"); }
    @Override public Reader getNCharacterStream(String l) throws SQLException { return getNCharacterStream(column(l)); }
    @Override public String getNString(int c) throws SQLException { return getString(c); }
    @Override public String getNString(String l) throws SQLException { return getString(l); }
    @Override public Ref getRef(int c) throws SQLException {
        throw new SQLFeatureNotSupportedException("a SonicDB column is not a reference"); }
    @Override public Ref getRef(String l) throws SQLException { return getRef(column(l)); }
    @Override public Blob getBlob(int c) throws SQLException {
        throw new SQLFeatureNotSupportedException("read a byte column as a byte[]"); }
    @Override public Blob getBlob(String l) throws SQLException { return getBlob(column(l)); }
    @Override public Clob getClob(int c) throws SQLException {
        throw new SQLFeatureNotSupportedException("read a text column as a String"); }
    @Override public Clob getClob(String l) throws SQLException { return getClob(column(l)); }
    @Override public NClob getNClob(int c) throws SQLException {
        throw new SQLFeatureNotSupportedException("read a text column as a String"); }
    @Override public NClob getNClob(String l) throws SQLException { return getNClob(column(l)); }
    @Override public SQLXML getSQLXML(int c) throws SQLException {
        throw new SQLFeatureNotSupportedException("read an xml column as a String"); }
    @Override public SQLXML getSQLXML(String l) throws SQLException { return getSQLXML(column(l)); }
    @Override public RowId getRowId(int c) throws SQLException {
        throw new SQLFeatureNotSupportedException("a SonicDB row has no rowid"); }
    @Override public RowId getRowId(String l) throws SQLException { return getRowId(column(l)); }
    @Override public URL getURL(int c) throws SQLException {
        throw new SQLFeatureNotSupportedException("read a url column as a String"); }
    @Override public URL getURL(String l) throws SQLException { return getURL(column(l)); }
}
