package dev.sonicdb.jdbc;

import java.sql.Connection;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.DriverPropertyInfo;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.util.Properties;
import java.util.logging.Logger;

/**
 * The JDBC driver for SonicDB.
 *
 * <p>A connection is named by a URL: {@code jdbc:sonicdb://host:port/database}.
 * The scheme is the only difference from {@code jdbc:postgresql:}, which is
 * deliberate: the server speaks the Postgres wire protocol, so a tool that is
 * pointed at this driver gets a Postgres connection and does not know the
 * difference.
 *
 * <p>The driver registers itself, so {@code DriverManager.getConnection} finds
 * it from a jar on the classpath without {@code Class.forName}, which is what
 * JDBC 4 requires and what every connection pool expects.
 */
public final class SonicDriver implements Driver {
    /** The URL prefix this driver answers. */
    public static final String PREFIX = "jdbc:sonicdb:";

    /** The port a server listens on when the URL names none. */
    public static final int DEFAULT_PORT = 5433;

    static {
        try {
            DriverManager.registerDriver(new SonicDriver());
        } catch (SQLException impossible) {
            // Registration does not touch a database, so a failure here is a
            // broken classloader rather than a condition a caller can act on.
            throw new ExceptionInInitializerError(impossible);
        }
    }

    @Override
    public Connection connect(String url, Properties info) throws SQLException {
        if (!acceptsURL(url)) {
            // JDBC's contract: a driver answers null for a URL it does not
            // recognise, rather than throwing, so the next driver is asked.
            return null;
        }
        Endpoint endpoint = Endpoint.parse(url);
        Properties properties = new Properties();
        if (info != null) {
            properties.putAll(info);
        }
        String user = properties.getProperty("user", endpoint.user());
        String password = properties.getProperty("password", "");
        String database = endpoint.database();
        int connectTimeout = intProperty(properties, "connectTimeout", 15_000);
        return SonicConnection.open(endpoint, user, password, database, connectTimeout);
    }

    private static int intProperty(Properties properties, String name, int fallback) {
        String value = properties.getProperty(name);
        if (value == null || value.isEmpty()) {
            return fallback;
        }
        try {
            return Integer.parseInt(value);
        } catch (NumberFormatException notANumber) {
            return fallback;
        }
    }

    @Override
    public boolean acceptsURL(String url) {
        return url != null && url.startsWith(PREFIX);
    }

    @Override
    public DriverPropertyInfo[] getPropertyInfo(String url, Properties info) {
        DriverPropertyInfo[] properties = new DriverPropertyInfo[3];
        properties[0] = new DriverPropertyInfo(
                "user", info == null ? null : info.getProperty("user"));
        properties[0].description = "The SonicDB user to connect as";
        properties[1] = new DriverPropertyInfo(
                "password", info == null ? null : info.getProperty("password"));
        properties[1].description = "The user's token, which is the PostgreSQL password";
        properties[2] = new DriverPropertyInfo(
                "connectTimeout", info == null ? null : info.getProperty("connectTimeout"));
        properties[2].description = "How long to wait for the connection, in milliseconds";
        return properties;
    }

    @Override
    public int getMajorVersion() {
        return 0;
    }

    @Override
    public int getMinorVersion() {
        return 1;
    }

    /**
     * Whether this driver is a genuine JDBC Compliant driver.
     *
     * <p>It says no, deliberately. JDBC's own documentation defines this flag as
     * whether every method is implemented, and this driver throws
     * {@code SQLFeatureNotSupportedException} for the parts of JDBC that have no
     * meaning here — scrollable cursors over a streamed result, savepoints in a
     * protocol the server does not offer them in, and statement pooling. Claiming
     * compliance would make a pool or an ORM take a path that fails at its first
     * use instead of choosing a supported one.
     */
    @Override
    public boolean jdbcCompliant() {
        return false;
    }

    @Override
    public Logger getParentLogger() throws SQLFeatureNotSupportedException {
        return Logger.getLogger("dev.sonicdb.jdbc");
    }

    /** A parsed connection URL. */
    record Endpoint(String host, int port, String database, String user) {
        static Endpoint parse(String url) throws SQLException {
            String rest = url.substring(PREFIX.length());
            if (!rest.startsWith("//")) {
                throw new SQLException(
                        "a SonicDB URL is jdbc:sonicdb://host:port/database, and this is " + url,
                        "08001");
            }
            rest = rest.substring(2);
            String hostPort;
            String database = "";
            int slash = rest.indexOf('/');
            if (slash >= 0) {
                hostPort = rest.substring(0, slash);
                String tail = rest.substring(slash + 1);
                int question = tail.indexOf('?');
                database = question >= 0 ? tail.substring(0, question) : tail;
            } else {
                hostPort = rest;
            }
            if (hostPort.isEmpty()) {
                throw new SQLException("a SonicDB URL names no host", "08001");
            }
            String host = hostPort;
            int port = DEFAULT_PORT;
            int colon = hostPort.lastIndexOf(':');
            if (colon > 0) {
                host = hostPort.substring(0, colon);
                try {
                    port = Integer.parseInt(hostPort.substring(colon + 1));
                } catch (NumberFormatException notAPort) {
                    throw new SQLException(
                            "the port in " + url + " is not a number", "08001");
                }
            }
            return new Endpoint(host, port, database, "");
        }
    }
}
