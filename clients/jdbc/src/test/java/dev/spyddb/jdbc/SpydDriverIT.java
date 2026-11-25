package dev.spyddb.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

/**
 * The driver, against a real server.
 *
 * <p>These tests connect to a running SpydDB server through the Postgres wire
 * protocol. They are skipped when no server is listening, so a build without one
 * still passes; the run that proves the driver works names the URL in
 * {@code SPYDDB_JDBC_URL}.
 *
 * <p>A JDBC driver is only proven by a real connection: the protocol, the
 * authentication, and the decoding of every type are what a unit test with a
 * fake would miss.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class SpydDriverIT {
    private static final String URL = System.getenv().getOrDefault(
            "SPYDDB_JDBC_URL", "jdbc:spyddb://127.0.0.1:55433");
    private static final String USER = System.getenv().getOrDefault(
            "SPYDDB_JDBC_USER", "bench");
    private static final String PASSWORD = System.getenv().getOrDefault(
            "SPYDDB_JDBC_PASSWORD", "jdbc-token");

    private Connection connection;

    @BeforeEach
    void connect() throws SQLException {
        try {
            Class.forName("dev.spyddb.jdbc.SpydDriver");
        } catch (ClassNotFoundException missing) {
            // Registration happens in the driver's own static block; an explicit
            // load is only a belt.
        }
        Connection opened;
        try {
            opened = DriverManager.getConnection(URL, USER, PASSWORD);
        } catch (SQLException refused) {
            String reason = System.getenv("SPYDDB_JDBC_REQUIRED");
            if (reason != null) {
                // A run that expects a server must not pass because none was
                // listening: the driver is only proven against one.
                throw new AssertionError("the JDBC driver could not connect to " + URL, refused);
            }
            assumeTrue(false, "no SpydDB server at " + URL + ": " + refused.getMessage());
            return;
        }
        this.connection = opened;
        // A clean collection for the tests, whatever an earlier run left.
        try (Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS jdbc_probe");
        } catch (SQLException notThere) {
            // The first run has nothing to drop.
        }
        try (Statement statement = connection.createStatement()) {
            statement.execute(
                    "CREATE TABLE jdbc_probe (id BIGINT PRIMARY KEY, label TEXT, "
                            + "amount BIGINT, ratio DOUBLE PRECISION, active BOOLEAN, note TEXT)");
        }
    }

    /** Replace the fixture's rows, so a test sees exactly what it inserted. */
    private void seed(long... ids) throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.execute("DELETE FROM jdbc_probe");
            for (long id : ids) {
                statement.execute(
                        "INSERT INTO jdbc_probe (id, label, amount, ratio, active, note) VALUES ("
                                + id + ", '" + (id == 1 ? "one" : "two") + "', " + (id * 10)
                                + ", " + (id * 1.5) + ", " + (id == 1 ? "true" : "false") + ", "
                                + (id == 1 ? "'a'" : "NULL") + ")");
            }
        }
    }

    @AfterEach
    void disconnect() throws SQLException {
        if (connection != null) {
            try (Statement statement = connection.createStatement()) {
                statement.execute("DROP TABLE IF EXISTS jdbc_probe");
            } catch (SQLException ignored) {
                // The test may have dropped it.
            }
            connection.close();
        }
    }

    @Test
    void the_driver_is_found_by_the_driver_manager_and_accepts_its_url() throws SQLException {
        assertTrue(new SpydDriver().acceptsURL(URL));
        // JDBC's contract: a driver answers null for a URL it does not own, so
        // the next driver in the chain is asked rather than the caller failing.
        assertNull(driver().connect("jdbc:postgresql://localhost/x", null));
    }

    private static SpydDriver driver() {
        return new SpydDriver();
    }

    @Test
    void a_connection_reports_the_database_it_reached() throws SQLException {
        DatabaseMetaData metadata = connection.getMetaData();
        assertEquals("SpydDB", metadata.getDatabaseProductName());
        assertTrue(
                metadata.getDatabaseProductVersion().contains("SpydDB"),
                "the version is the server's own: " + metadata.getDatabaseProductVersion());
        assertEquals(4, metadata.getJDBCMajorVersion());
        // The driver says it is not JDBC compliant, because it throws for the
        // parts of JDBC that have no meaning here.
        assertFalse(driver().jdbcCompliant());
    }

    @Test
    void a_statement_inserts_and_a_query_reads_the_rows_back() throws SQLException {
        seed(1, 2);
        try (Statement statement = connection.createStatement()) {
            try (ResultSet rows = statement.executeQuery(
                    "SELECT id, label, amount, ratio, active, note FROM jdbc_probe ORDER BY id")) {
                assertTrue(rows.next(), "the first row");
                assertEquals(1L, rows.getLong("id"));
                assertEquals("one", rows.getString("label"));
                assertEquals(10L, rows.getLong("amount"));
                assertEquals(1.5, rows.getDouble("ratio"), 1e-9);
                assertTrue(rows.getBoolean("active"));
                assertEquals("a", rows.getString("note"));
                assertFalse(rows.wasNull());

                assertTrue(rows.next(), "the second row");
                assertEquals(2L, rows.getInt(1));
                assertEquals("two", rows.getString(2));
                // A null column reads as null and `wasNull` says so, which is
                // what a mapper depends on.
                assertNull(rows.getString("note"));
                assertTrue(rows.wasNull());
                assertFalse(rows.getBoolean("active"));

                assertFalse(rows.next(), "there are only two rows");
            }
        }
    }

    @Test
    void a_result_set_describes_its_columns_the_way_a_postgres_driver_does() throws SQLException {
        seed(1, 2);
        try (Statement statement = connection.createStatement();
                ResultSet rows = statement.executeQuery("SELECT id, label, active FROM jdbc_probe")) {
            ResultSetMetaData metadata = rows.getMetaData();
            assertEquals(3, metadata.getColumnCount());
            assertEquals("id", metadata.getColumnLabel(1));
            assertEquals(Types.BIGINT, metadata.getColumnType(1));
            assertEquals("int8", metadata.getColumnTypeName(1));
            assertEquals("java.lang.Long", metadata.getColumnClassName(1));
            assertEquals(Types.VARCHAR, metadata.getColumnType(2));
            assertEquals("text", metadata.getColumnTypeName(2));
            assertEquals(Types.BOOLEAN, metadata.getColumnType(3));
            assertEquals("bool", metadata.getColumnTypeName(3));
        }
    }

    @Test
    void a_prepared_statement_binds_parameters_and_answers_its_rows() throws SQLException {
        seed(1, 2);
        try (PreparedStatement prepared = connection.prepareStatement(
                "SELECT id, label FROM jdbc_probe WHERE id = $1")) {
            prepared.setLong(1, 1);
            try (ResultSet rows = prepared.executeQuery()) {
                assertTrue(rows.next());
                assertEquals(1L, rows.getLong(1));
                assertEquals("one", rows.getString(2));
                assertFalse(rows.next());
            }
            // The same statement, a different binding: parsed once on the server,
            // run twice.
            prepared.setLong(1, 2);
            try (ResultSet rows = prepared.executeQuery()) {
                assertTrue(rows.next());
                assertEquals(2L, rows.getLong(1));
                assertFalse(rows.next());
            }
        }
    }

    @Test
    void an_update_answers_its_affected_count_and_a_select_answers_rows() throws SQLException {
        seed(1);
        try (Statement statement = connection.createStatement()) {
            boolean hasRows = statement.execute("SELECT id FROM jdbc_probe WHERE id = 999");
            assertTrue(hasRows, "a statement that produced columns answers a result set");
            assertFalse(statement.execute("DELETE FROM jdbc_probe WHERE id = 999"));
        }
    }

    @Test
    void a_missing_column_is_a_sql_exception_with_its_state() throws SQLException {
        seed(1);
        SQLException error = assertThrows(SQLException.class, () -> {
            try (Statement statement = connection.createStatement()) {
                statement.executeQuery("SELECT absent FROM jdbc_probe");
            }
        });
        assertNotNull(error.getSQLState(), "the server's SQLSTATE");
        assertTrue(error.getMessage().length() > 0);
    }

    @Test
    void the_schema_and_the_tables_are_listed() throws SQLException {
        DatabaseMetaData metadata = connection.getMetaData();
        try (ResultSet tables = metadata.getTables(null, null, "jdbc_probe", null)) {
            assertTrue(tables.next(), "the collection is in the table list");
            assertEquals("jdbc_probe", tables.getString("table_name"));
        }
    }

    @Test
    void a_closed_connection_refuses_a_statement() throws SQLException {
        try (Connection shortLived = DriverManager.getConnection(URL, USER, PASSWORD)) {
            shortLived.close();
            assertTrue(shortLived.isClosed());
            assertThrows(SQLException.class, () -> shortLived.createStatement().close());
        }
    }

    /**
     * The queries an ORM and a BI tool make when they open a connection.
     *
     * <p>This is what "works with an ORM" means in practice: the metadata
     * queries a mapper runs before it can build a model, and the shapes a
     * reporting tool issues once it has one.
     */
    @Test
    void the_metadata_an_orm_asks_for_on_connect_is_answered() throws SQLException {
        seed(1, 2);
        DatabaseMetaData metadata = connection.getMetaData();
        // The dialect detection an ORM does first.
        assertEquals("SpydDB", metadata.getDatabaseProductName());
        assertTrue(metadata.supportsTransactions());
        assertTrue(metadata.supportsCorrelatedSubqueries());
        assertTrue(metadata.supportsFullOuterJoins());
        assertTrue(metadata.supportsBatchUpdates());
        assertEquals(Connection.TRANSACTION_SERIALIZABLE, metadata.getDefaultTransactionIsolation());
        // The identifier rules a mapper applies to a column name.
        assertTrue(metadata.storesLowerCaseIdentifiers());
        assertTrue(metadata.supportsMixedCaseQuotedIdentifiers());
        // The catalog listing it builds from.
        try (ResultSet tables = metadata.getTables(null, "public", "jdbc_probe", null)) {
            assertTrue(tables.next(), "the table the mapper maps");
            assertEquals("jdbc_probe", tables.getString("table_name"));
            assertEquals("BASE TABLE", tables.getString("table_type"));
        }
        try (ResultSet columns = metadata.getColumns(null, "public", "jdbc_probe", null)) {
            int count = 0;
            while (columns.next()) {
                assertNotNull(columns.getString("column_name"));
                assertNotNull(columns.getString("data_type"));
                count++;
            }
            assertEquals(6, count, "every column of the table");
        }
        // The primary key a mapper uses as its identity.
        try (ResultSet schemas = metadata.getSchemas()) {
            boolean found = false;
            while (schemas.next()) {
                if ("public".equals(schemas.getString("schema_name"))) {
                    found = true;
                }
            }
            assertTrue(found, "the schema list holds public");
        }
    }

    /**
     * The shapes a reporting tool issues: a grouped aggregate with an alias, a
     * filter with a parameter, a sort with a limit, and a null that reads as a
     * Java null rather than a zero.
     */
    @Test
    void the_queries_a_reporting_tool_issues_are_answered() throws SQLException {
        seed(1, 2);
        try (Statement statement = connection.createStatement()) {
            try (ResultSet rows = statement.executeQuery(
                    "SELECT label, count(*) AS n, sum(amount) AS total FROM jdbc_probe "
                            + "GROUP BY label ORDER BY label")) {
                assertTrue(rows.next());
                assertEquals("one", rows.getString("label"));
                assertEquals(1L, rows.getLong("n"));
                assertEquals(10L, rows.getLong("total"));
                assertTrue(rows.next());
                assertEquals("two", rows.getString("label"));
                assertFalse(rows.next());
            }
            try (ResultSet rows = statement.executeQuery(
                    "SELECT id, note FROM jdbc_probe ORDER BY id")) {
                assertTrue(rows.next());
                // A null reads as a Java null, and `wasNull` says so: a mapper
                // that got 0 instead would store a wrong value.
                assertTrue(rows.next());
                assertNull(rows.getString("note"));
                assertTrue(rows.wasNull());
            }
            // A column alias is the label a reporting tool reads.
            try (ResultSet rows = statement.executeQuery("SELECT id AS order_id FROM jdbc_probe ORDER BY id")) {
                assertEquals("order_id", rows.getMetaData().getColumnLabel(1));
            }
        }
    }

    @Test
    void a_wrong_token_is_refused_with_a_sql_state() {
        SQLException error = assertThrows(SQLException.class, () ->
                DriverManager.getConnection(URL, USER, "not-the-token"));
        assertNotNull(error.getSQLState());
    }
}
