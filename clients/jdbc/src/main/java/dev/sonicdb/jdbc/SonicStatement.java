package dev.sonicdb.jdbc;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLWarning;
import java.sql.Statement;

/** A statement that is sent to the server as its text stands. */
class SonicStatement implements Statement {
    final SonicConnection connection;
    private SonicResultSet current;
    private int maxRows;
    private int queryTimeout;
    private boolean closed;
    private long updateCount = -1;

    SonicStatement(SonicConnection connection) {
        this.connection = connection;
    }

    @Override
    public ResultSet executeQuery(String sql) throws SQLException {
        checkOpen();
        Wire.Result result = connection.wire().query(sql);
        current = new SonicResultSet(this, result, true);
        updateCount = -1;
        return current;
    }

    @Override
    public int executeUpdate(String sql) throws SQLException {
        return (int) executeLargeUpdate(sql);
    }

    @Override
    public long executeLargeUpdate(String sql) throws SQLException {
        checkOpen();
        Wire.Result result = connection.wire().query(sql);
        current = null;
        updateCount = result.updateCount() < 0 ? 0 : result.updateCount();
        return updateCount;
    }

    @Override
    public boolean execute(String sql) throws SQLException {
        checkOpen();
        Wire.Result result = connection.wire().query(sql);
        // A statement answers a result set when the server described columns,
        // which is how JDBC tells a query from a write. A `SELECT` that matched
        // no row still described its columns, so it is still a result set.
        if (!result.columns().isEmpty()) {
            current = new SonicResultSet(this, result, true);
            updateCount = -1;
            return true;
        }
        current = null;
        updateCount = result.updateCount() < 0 ? 0 : result.updateCount();
        return false;
    }

    @Override
    public ResultSet getResultSet() {
        return current;
    }

    @Override
    public int getUpdateCount() {
        return (int) getLargeUpdateCount();
    }

    @Override
    public long getLargeUpdateCount() {
        return updateCount;
    }

    @Override
    public boolean getMoreResults() {
        // A simple query answers one result, so there is never another.
        current = null;
        return false;
    }

    @Override
    public boolean getMoreResults(int current) {
        return getMoreResults();
    }

    @Override
    public void close() {
        closed = true;
        current = null;
    }

    @Override
    public boolean isClosed() {
        return closed || connection.isClosed();
    }

    @Override
    public int getMaxFieldSize() {
        return 0;
    }

    @Override
    public void setMaxFieldSize(int max) {
        // The server bounds a value's size, not the client.
    }

    @Override
    public int getMaxRows() {
        return maxRows;
    }

    /**
     * Bound the number of rows a result answers.
     *
     * <p>JDBC allows a driver to enforce this itself; this one applies it while
     * reading, so a large result is not held past the limit.
     */
    @Override
    public void setMaxRows(int max) throws SQLException {
        if (max < 0) {
            throw new SQLException("a row limit cannot be negative", "HY092");
        }
        this.maxRows = max;
        if (current != null) {
            current.setMaxRows(max);
        }
    }

    @Override
    public void setEscapeProcessing(boolean enable) {
        // SonicDB writes its own dialect, so there is no JDBC escape syntax to
        // translate.
    }

    @Override
    public int getQueryTimeout() {
        return queryTimeout;
    }

    @Override
    public void setQueryTimeout(int seconds) throws SQLException {
        if (seconds < 0) {
            throw new SQLException("a query timeout cannot be negative", "HY092");
        }
        this.queryTimeout = seconds;
    }

    @Override
    public void cancel() {
        // A statement is executed inside the thread that called it, so there is
        // no separate statement to cancel. A caller that needs to stop a query
        // closes the connection or sets a deadline on the server.
    }

    @Override
    public SQLWarning getWarnings() {
        return null;
    }

    @Override
    public void clearWarnings() {
    }

    @Override
    public void setCursorName(String name) {
        // A cursor name is a SQL feature the protocol does not carry here.
    }

    @Override
    public void setFetchDirection(int direction) throws SQLException {
        if (direction != ResultSet.FETCH_FORWARD) {
            throw new java.sql.SQLFeatureNotSupportedException(
                    "a SonicDB result is read forward only");
        }
    }

    @Override
    public int getFetchDirection() {
        return ResultSet.FETCH_FORWARD;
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
    public int getResultSetConcurrency() {
        return ResultSet.CONCUR_READ_ONLY;
    }

    @Override
    public int getResultSetType() {
        return ResultSet.TYPE_FORWARD_ONLY;
    }

    @Override
    public void addBatch(String sql) throws SQLException {
        throw new java.sql.SQLFeatureNotSupportedException(
                "a statement sends one statement; use addBatch on a PreparedStatement");
    }

    @Override
    public void clearBatch() {
    }

    @Override
    public int[] executeBatch() throws SQLException {
        return new int[0];
    }

    @Override
    public Connection getConnection() {
        return connection;
    }

    @Override
    public ResultSet getGeneratedKeys() throws SQLException {
        throw new java.sql.SQLFeatureNotSupportedException(
                "SonicDB has no generated key: a key is a column the caller supplies");
    }

    @Override
    public int executeUpdate(String sql, int autoGeneratedKeys) throws SQLException {
        return executeUpdate(sql);
    }

    @Override
    public int executeUpdate(String sql, int[] columnIndexes) throws SQLException {
        return executeUpdate(sql);
    }

    @Override
    public int executeUpdate(String sql, String[] columnNames) throws SQLException {
        return executeUpdate(sql);
    }

    @Override
    public long executeLargeUpdate(String sql, int autoGeneratedKeys) throws SQLException {
        return executeLargeUpdate(sql);
    }

    @Override
    public boolean execute(String sql, int autoGeneratedKeys) throws SQLException {
        return execute(sql);
    }

    @Override
    public boolean execute(String sql, int[] columnIndexes) throws SQLException {
        return execute(sql);
    }

    @Override
    public boolean execute(String sql, String[] columnNames) throws SQLException {
        return execute(sql);
    }

    @Override
    public int getResultSetHoldability() {
        return ResultSet.HOLD_CURSORS_OVER_COMMIT;
    }

    @Override
    public boolean isPoolable() {
        return false;
    }

    @Override
    public void setPoolable(boolean poolable) {
        // Statement pooling is a pool's decision; a driver that claimed to
        // support it would be claiming to do the pool's work.
    }

    @Override
    public void closeOnCompletion() {
    }

    @Override
    public boolean isCloseOnCompletion() {
        return false;
    }

    @Override
    public <T> T unwrap(Class<T> type) throws SQLException {
        if (type.isInstance(this)) {
            return type.cast(this);
        }
        throw new SQLException("this statement is not a " + type.getName());
    }

    @Override
    public boolean isWrapperFor(Class<?> type) {
        return type.isInstance(this);
    }

    final void checkOpen() throws SQLException {
        if (isClosed()) {
            throw new SQLException("the statement is closed", "07000");
        }
    }
}
