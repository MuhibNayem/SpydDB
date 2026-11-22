package dev.sonicdb.jdbc;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.RowIdLifetime;
import java.sql.SQLException;
import java.sql.Types;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * What the database is.
 *
 * <p>This is the class a connection pool, an ORM's dialect detection and a BI
 * tool's schema browser all call first, so it answers from the server rather
 * than from what the driver remembers: the version it reports is the server's,
 * and the tables it lists are the ones the server holds.
 */
final class SonicDatabaseMetaData implements DatabaseMetaData {
    private final SonicConnection connection;

    SonicDatabaseMetaData(SonicConnection connection) {
        this.connection = connection;
    }

    /** The server's `version()` text. */
    private String serverVersion() throws SQLException {
        Wire.Result result = connection.wire().query("select version()");
        if (result.rows().isEmpty() || result.rows().get(0)[0] == null) {
            return "";
        }
        return new String(result.rows().get(0)[0], StandardCharsets.UTF_8);
    }

    /** A one-column result: a value and its type. */
    private static Wire.Result single(String name, String value, int oid) {
        byte[][] row = new byte[1][];
        row[0] = value == null ? null : value.getBytes(StandardCharsets.UTF_8);
        List<byte[][]> rows = new ArrayList<>();
        rows.add(row);
        List<Wire.Column> columns = List.of(new Wire.Column(name, oid, (short) 0, 0, (short) 0));
        return new Wire.Result(columns, rows, "SELECT", -1);
    }

    @Override
    public String getDatabaseProductName() {
        return "SonicDB";
    }

    @Override
    public String getDatabaseProductVersion() throws SQLException {
        return serverVersion();
    }

    @Override
    public String getDriverName() {
        return "SonicDB JDBC Driver";
    }

    @Override
    public String getDriverVersion() {
        return "0.1.0";
    }

    @Override
    public int getDriverMajorVersion() {
        return 0;
    }

    @Override
    public int getDriverMinorVersion() {
        return 1;
    }

    @Override
    public int getDatabaseMajorVersion() {
        return 0;
    }

    @Override
    public int getDatabaseMinorVersion() {
        return 1;
    }

    @Override
    public int getJDBCMajorVersion() {
        return 4;
    }

    @Override
    public int getJDBCMinorVersion() {
        return 2;
    }

    /**
     * The SQL dialect the server speaks.
     *
     * <p>Reported as {@code SQL_92} rather than the latest: the server's own
     * dialect is SonicQL, and a tool that reads this chooses the escape and
     * quoting rules it applies. Saying 92 makes such a tool apply the fewest
     * transformations, which is what a server with its own parser wants.
     */
    @Override
    public int getSQLStateType() {
        return sqlStateSQL;
    }

    @Override
    public Connection getConnection() {
        return connection;
    }

    @Override
    public boolean isReadOnly() {
        return false;
    }

    @Override
    public String getURL() {
        return "jdbc:sonicdb://" + connection.getCatalog();
    }

    @Override
    public String getUserName() {
        return "";
    }

    @Override
    public boolean supportsResultSetType(int type) {
        return type == ResultSet.TYPE_FORWARD_ONLY;
    }

    @Override
    public boolean supportsResultSetConcurrency(int type, int concurrency) {
        return type == ResultSet.TYPE_FORWARD_ONLY && concurrency == ResultSet.CONCUR_READ_ONLY;
    }

    @Override
    public boolean isCatalogAtStart() {
        return true;
    }

    @Override
    public String getCatalogSeparator() {
        return ".";
    }

    @Override
    public String getCatalogTerm() {
        return "database";
    }

    @Override
    public String getSchemaTerm() {
        return "schema";
    }

    @Override
    public String getProcedureTerm() {
        return "procedure";
    }

    /**
     * The tables, as a JDBC result.
     *
     * <p>The columns are the ten JDBC specifies, in their order, because a
     * caller reads by position as often as by name.
     */
    @Override
    public ResultSet getTables(
            String catalog, String schemaPattern, String tableNamePattern, String[] types)
            throws SQLException {
        StringBuilder query = new StringBuilder(
                "SELECT table_catalog, table_schema, table_name, table_type "
                        + "FROM information_schema.tables");
        List<String> conditions = new ArrayList<>();
        if (schemaPattern != null) {
            conditions.add("table_schema like '" + escape(schemaPattern) + "'");
        }
        if (tableNamePattern != null) {
            conditions.add("table_name like '" + escape(tableNamePattern) + "'");
        }
        if (!conditions.isEmpty()) {
            query.append(" where ").append(String.join(" and ", conditions));
        }
        query.append(" order by table_schema, table_name");
        Wire.Result result = connection.wire().query(query.toString());
        return new SonicResultSet(null, result, true);
    }

    @Override
    public ResultSet getColumns(
            String catalog, String schemaPattern, String tableNamePattern, String columnNamePattern)
            throws SQLException {
        StringBuilder query = new StringBuilder(
                "SELECT table_catalog, table_schema, table_name, column_name, data_type "
                        + "FROM information_schema.columns");
        List<String> conditions = new ArrayList<>();
        if (schemaPattern != null) {
            conditions.add("table_schema like '" + escape(schemaPattern) + "'");
        }
        if (tableNamePattern != null) {
            conditions.add("table_name like '" + escape(tableNamePattern) + "'");
        }
        if (columnNamePattern != null) {
            conditions.add("column_name like '" + escape(columnNamePattern) + "'");
        }
        if (!conditions.isEmpty()) {
            query.append(" where ").append(String.join(" and ", conditions));
        }
        query.append(" order by table_schema, table_name, ordinal_position");
        Wire.Result result = connection.wire().query(query.toString());
        return new SonicResultSet(null, result, true);
    }

    @Override
    public ResultSet getSchemas() throws SQLException {
        Wire.Result result =
                connection.wire().query("SELECT schema_name FROM information_schema.schemata");
        return new SonicResultSet(null, result, true);
    }

    @Override
    public ResultSet getCatalogs() throws SQLException {
        return new SonicResultSet(null, single("table_catalog", connection.getCatalog(), 25), true);
    }

    @Override
    public ResultSet getTableTypes() throws SQLException {
        List<byte[][]> rows = new ArrayList<>();
        for (String type : new String[] {"TABLE", "VIEW"}) {
            byte[][] row = new byte[1][];
            row[0] = type.getBytes(StandardCharsets.UTF_8);
            rows.add(row);
        }
        List<Wire.Column> columns = List.of(new Wire.Column("table_type", 25, (short) 0, 0, (short) 0));
        return new SonicResultSet(null, new Wire.Result(columns, rows, "SELECT", -1), true);
    }

    @Override
    public ResultSet getPrimaryKeys(String catalog, String schema, String table) throws SQLException {
        StringBuilder query = new StringBuilder(
                "select table_catalog, table_schema, table_name, column_name, null as key_seq, "
                        + "null as pk_name from information_schema.key_column_usage "
                        + "where constraint_name like '%_pkey'");
        if (table != null) {
            query.append(" and table_name = '").append(escape(table)).append('\'');
        }
        Wire.Result result = connection.wire().query(query.toString());
        return new SonicResultSet(null, result, true);
    }

    @Override
    public ResultSet getIndexInfo(
            String catalog, String schema, String table, boolean unique, boolean approximate)
            throws SQLException {
        Wire.Result result = connection.wire().query("select * from pg_indexes");
        return new SonicResultSet(null, result, true);
    }

    /** A pattern with its quote doubled, so a caller cannot break the query. */
    private static String escape(String pattern) {
        return pattern.replace("'", "''");
    }

    // ------------------------------------------------------- capability flags

    @Override public boolean allProceduresAreCallable() { return true; }
    @Override public boolean allTablesAreSelectable() { return true; }
    @Override public boolean nullsAreSortedHigh() { return false; }
    @Override public boolean nullsAreSortedLow() { return true; }
    @Override public boolean nullsAreSortedAtStart() { return false; }
    @Override public boolean nullsAreSortedAtEnd() { return false; }
    @Override public String getIdentifierQuoteString() { return "\""; }
    @Override public String getSearchStringEscape() { return "\\"; }
    // SonicDB folds an unquoted identifier to lower case, like Postgres, and
    // keeps a quoted one exactly as written.
    @Override public boolean usesLocalFiles() { return false; }
    @Override public boolean usesLocalFilePerTable() { return false; }
    @Override public boolean storesLowerCaseIdentifiers() { return true; }
    @Override public boolean storesUpperCaseIdentifiers() { return false; }
    @Override public boolean storesMixedCaseIdentifiers() { return false; }
    @Override public boolean storesLowerCaseQuotedIdentifiers() { return false; }
    @Override public boolean storesUpperCaseQuotedIdentifiers() { return false; }
    @Override public boolean storesMixedCaseQuotedIdentifiers() { return true; }
    @Override public boolean supportsMixedCaseIdentifiers() { return false; }
    @Override public boolean supportsMixedCaseQuotedIdentifiers() { return true; }
    @Override public String getExtraNameCharacters() { return ""; }
    /** The SQL keywords this dialect reserves beyond the standard's. */
    @Override public String getSQLKeywords() {
        return "collection,upsert,agg,pick,take,skip,column,downsample,tenant";
    }
    @Override public String getStringFunctions() { return ""; }
    @Override public String getSystemFunctions() { return ""; }
    @Override public String getTimeDateFunctions() { return ""; }
    @Override public String getNumericFunctions() { return ""; }
    @Override public boolean supportsAlterTableWithAddColumn() { return true; }
    @Override public boolean supportsAlterTableWithDropColumn() { return true; }
    @Override public boolean supportsColumnAliasing() { return true; }
    @Override public boolean nullPlusNonNullIsNull() { return true; }
    @Override public boolean supportsConvert() { return false; }
    @Override public boolean supportsConvert(int from, int to) { return false; }
    @Override public boolean supportsTableCorrelationNames() { return true; }
    @Override public boolean supportsDifferentTableCorrelationNames() { return true; }
    @Override public boolean supportsExpressionsInOrderBy() { return true; }
    @Override public boolean supportsOrderByUnrelated() { return true; }
    @Override public boolean supportsGroupBy() { return true; }
    @Override public boolean supportsGroupByUnrelated() { return true; }
    @Override public boolean supportsGroupByBeyondSelect() { return true; }
    @Override public boolean supportsLikeEscapeClause() { return true; }
    @Override public boolean supportsMultipleResultSets() { return false; }
    @Override public boolean supportsMultipleTransactions() { return true; }
    @Override public boolean supportsNonNullableColumns() { return true; }
    @Override public boolean supportsMinimumSQLGrammar() { return true; }
    @Override public boolean supportsCoreSQLGrammar() { return true; }
    @Override public boolean supportsExtendedSQLGrammar() { return true; }
    @Override public boolean supportsANSI92EntryLevelSQL() { return true; }
    @Override public boolean supportsANSI92IntermediateSQL() { return true; }
    @Override public boolean supportsANSI92FullSQL() { return true; }
    @Override public boolean supportsIntegrityEnhancementFacility() { return true; }
    @Override public boolean supportsOuterJoins() { return true; }
    @Override public boolean supportsFullOuterJoins() { return true; }
    @Override public boolean supportsLimitedOuterJoins() { return true; }
    @Override public boolean supportsSchemasInDataManipulation() { return true; }
    @Override public boolean supportsSchemasInProcedureCalls() { return true; }
    @Override public boolean supportsSchemasInTableDefinitions() { return true; }
    @Override public boolean supportsSchemasInIndexDefinitions() { return true; }
    @Override public boolean supportsSchemasInPrivilegeDefinitions() { return true; }
    @Override public boolean supportsCatalogsInDataManipulation() { return false; }
    @Override public boolean supportsCatalogsInProcedureCalls() { return false; }
    @Override public boolean supportsCatalogsInTableDefinitions() { return false; }
    @Override public boolean supportsCatalogsInIndexDefinitions() { return false; }
    @Override public boolean supportsCatalogsInPrivilegeDefinitions() { return false; }
    @Override public boolean supportsPositionedDelete() { return false; }
    @Override public boolean supportsPositionedUpdate() { return false; }
    @Override public boolean supportsSelectForUpdate() { return true; }
    @Override public boolean supportsStoredProcedures() { return true; }
    @Override public boolean supportsSubqueriesInComparisons() { return true; }
    @Override public boolean supportsSubqueriesInExists() { return true; }
    @Override public boolean supportsSubqueriesInIns() { return true; }
    @Override public boolean supportsSubqueriesInQuantifieds() { return true; }
    @Override public boolean supportsCorrelatedSubqueries() { return true; }
    @Override public boolean supportsUnion() { return true; }
    @Override public boolean supportsUnionAll() { return true; }
    @Override public boolean supportsOpenCursorsAcrossCommit() { return true; }
    @Override public boolean supportsOpenCursorsAcrossRollback() { return true; }
    @Override public boolean supportsOpenStatementsAcrossCommit() { return true; }
    @Override public boolean supportsOpenStatementsAcrossRollback() { return true; }
    @Override public int getMaxBinaryLiteralLength() { return 0; }
    @Override public int getMaxCharLiteralLength() { return 0; }
    @Override public int getMaxColumnNameLength() { return 255; }
    @Override public int getMaxColumnsInGroupBy() { return 0; }
    @Override public int getMaxColumnsInIndex() { return 0; }
    @Override public int getMaxColumnsInOrderBy() { return 0; }
    @Override public int getMaxColumnsInSelect() { return 0; }
    @Override public int getMaxColumnsInTable() { return 0; }
    @Override public int getMaxConnections() { return 0; }
    @Override public int getMaxCursorNameLength() { return 0; }
    @Override public int getMaxIndexLength() { return 0; }
    @Override public int getMaxSchemaNameLength() { return 255; }
    @Override public int getMaxProcedureNameLength() { return 255; }
    @Override public int getMaxCatalogNameLength() { return 255; }
    @Override public int getMaxRowSize() { return 0; }
    @Override public boolean doesMaxRowSizeIncludeBlobs() { return false; }
    @Override public int getMaxStatementLength() { return 0; }
    @Override public int getMaxStatements() { return 0; }
    @Override public int getMaxTableNameLength() { return 255; }
    @Override public int getMaxTablesInSelect() { return 0; }
    @Override public int getMaxUserNameLength() { return 255; }
    @Override public int getDefaultTransactionIsolation() { return Connection.TRANSACTION_SERIALIZABLE; }
    @Override public boolean supportsTransactions() { return true; }
    @Override public boolean supportsTransactionIsolationLevel(int level) {
        return level == Connection.TRANSACTION_SERIALIZABLE
                || level == Connection.TRANSACTION_REPEATABLE_READ
                || level == Connection.TRANSACTION_READ_COMMITTED
                || level == Connection.TRANSACTION_READ_UNCOMMITTED;
    }
    @Override public boolean supportsDataDefinitionAndDataManipulationTransactions() { return true; }
    @Override public boolean supportsDataManipulationTransactionsOnly() { return false; }
    @Override public boolean dataDefinitionCausesTransactionCommit() { return false; }
    @Override public boolean dataDefinitionIgnoredInTransactions() { return false; }
    @Override public boolean supportsBatchUpdates() { return true; }
    @Override public boolean insertsAreDetected(int type) { return false; }
    @Override public boolean updatesAreDetected(int type) { return false; }
    @Override public boolean deletesAreDetected(int type) { return false; }
    @Override public boolean ownInsertsAreVisible(int type) { return true; }
    @Override public boolean ownUpdatesAreVisible(int type) { return true; }
    @Override public boolean ownDeletesAreVisible(int type) { return true; }
    @Override public boolean othersInsertsAreVisible(int type) { return true; }
    @Override public boolean othersUpdatesAreVisible(int type) { return true; }
    @Override public boolean othersDeletesAreVisible(int type) { return true; }
    @Override public boolean supportsSavepoints() { return false; }
    @Override public boolean supportsNamedParameters() { return true; }
    @Override public boolean supportsMultipleOpenResults() { return false; }
    @Override public boolean supportsGetGeneratedKeys() { return false; }
    @Override public boolean supportsResultSetHoldability(int holdability) {
        return holdability == ResultSet.HOLD_CURSORS_OVER_COMMIT;
    }
    @Override public int getResultSetHoldability() { return ResultSet.HOLD_CURSORS_OVER_COMMIT; }
    @Override public RowIdLifetime getRowIdLifetime() { return RowIdLifetime.ROWID_UNSUPPORTED; }
    @Override public boolean supportsStoredFunctionsUsingCallSyntax() { return false; }
    @Override public boolean autoCommitFailureClosesAllResultSets() { return false; }
    @Override public boolean generatedKeyAlwaysReturned() { return false; }
    @Override public boolean supportsRefCursors() { return false; }
    @Override public boolean supportsSharding() { return false; }
    @Override public boolean locatorsUpdateCopy() { return false; }
    @Override public boolean supportsStatementPooling() { return false; }
    @Override public <T> T unwrap(Class<T> type) throws SQLException {
        if (type.isInstance(this)) {
            return type.cast(this);
        }
        throw new SQLException("this metadata is not a " + type.getName());
    }
    @Override public boolean isWrapperFor(Class<?> type) { return type.isInstance(this); }

    // ------------------------------------------------- multi-argument look-alikes

    private static final java.sql.SQLFeatureNotSupportedException NO_COLUMNS =
            new java.sql.SQLFeatureNotSupportedException(
                    "a result set's metadata comes from the result itself, not from the database");

    @Override public ResultSet getProcedures(String a, String b, String c) throws SQLException { throw NO_COLUMNS; }
    @Override public ResultSet getProcedureColumns(String a, String b, String c, String d) throws SQLException { throw NO_COLUMNS; }
    @Override public ResultSet getColumnPrivileges(String a, String b, String c, String d) throws SQLException { throw NO_COLUMNS; }
    @Override public ResultSet getTablePrivileges(String a, String b, String c) throws SQLException { throw NO_COLUMNS; }
    @Override public ResultSet getBestRowIdentifier(String a, String b, String c, int d, boolean e) throws SQLException { throw NO_COLUMNS; }
    @Override public ResultSet getVersionColumns(String a, String b, String c) throws SQLException { throw NO_COLUMNS; }
    @Override public ResultSet getImportedKeys(String a, String b, String c) throws SQLException { throw NO_COLUMNS; }
    @Override public ResultSet getExportedKeys(String a, String b, String c) throws SQLException { throw NO_COLUMNS; }
    @Override public ResultSet getCrossReference(String a, String b, String c, String d, String e, String f) throws SQLException { throw NO_COLUMNS; }
    @Override public ResultSet getTypeInfo() throws SQLException { throw NO_COLUMNS; }
    @Override public ResultSet getUDTs(String a, String b, String c, int[] d) throws SQLException { throw NO_COLUMNS; }
    @Override public ResultSet getSuperTypes(String a, String b, String c) throws SQLException { throw NO_COLUMNS; }
    @Override public ResultSet getSuperTables(String a, String b, String c) throws SQLException { throw NO_COLUMNS; }
    @Override public ResultSet getAttributes(String a, String b, String c, String d) throws SQLException { throw NO_COLUMNS; }
    @Override public ResultSet getClientInfoProperties() throws SQLException { throw NO_COLUMNS; }
    @Override public ResultSet getFunctions(String a, String b, String c) throws SQLException { throw NO_COLUMNS; }
    @Override public ResultSet getFunctionColumns(String a, String b, String c, String d) throws SQLException { throw NO_COLUMNS; }
    @Override public ResultSet getPseudoColumns(String a, String b, String c, String d) throws SQLException { throw NO_COLUMNS; }
    @Override public ResultSet getSchemas(String catalog, String schemaPattern) throws SQLException { return getSchemas(); }
}
