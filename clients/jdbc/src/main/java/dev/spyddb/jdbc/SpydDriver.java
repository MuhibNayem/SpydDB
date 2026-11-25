package dev.spyddb.jdbc;

import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.DriverPropertyInfo;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.logging.Logger;

/**
 * The JDBC driver for SpydDB.
 *
 * <p>A connection is named by a URL: {@code jdbc:spyddb://host:port/database}.
 * The scheme is the only difference from {@code jdbc:postgresql:}, which is
 * deliberate: the server speaks the Postgres wire protocol, so a tool that is
 * pointed at this driver gets a Postgres connection and does not know the
 * difference.
 *
 * <p>The driver registers itself, so {@code DriverManager.getConnection} finds
 * it from a jar on the classpath without {@code Class.forName}, which is what
 * JDBC 4 requires and what every connection pool expects.
 */
public final class SpydDriver implements Driver {
    /** The URL prefix this driver answers. */
    public static final String PREFIX = "jdbc:spyddb:";

    /** The port a server listens on when the URL names none. */
    public static final int DEFAULT_PORT = 5433;

    static {
        try {
            DriverManager.registerDriver(new SpydDriver());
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
        for (Map.Entry<String, String> entry : endpoint.queryParameters().entrySet()) {
            properties.put(entry.getKey(), entry.getValue());
        }
        if (info != null) {
            properties.putAll(info);
        }
        String user = properties.getProperty("user", endpoint.user());
        String password = properties.getProperty("password", "");
        String database = endpoint.database();
        int connectTimeout = intProperty(properties, "connectTimeout", 15_000);
        TlsConfig tls = TlsConfig.fromProperties(properties);
        return SpydConnection.open(endpoint, user, password, database, connectTimeout, tls);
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
        properties[0].description = "The SpydDB user to connect as";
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
        return Logger.getLogger("dev.spyddb.jdbc");
    }

    /** TLS configuration parsed from URL query parameters and driver {@link Properties}. */
    record TlsConfig(boolean enabled, boolean verifyHostname, Path rootCert, String serverName) {
        static TlsConfig disabled() {
            return new TlsConfig(false, false, null, null);
        }

        static TlsConfig fromProperties(Properties properties) throws SQLException {
            String rawSsl = trimToNull(properties.getProperty("ssl"));
            Boolean sslFlag = null;
            if (rawSsl != null) {
                sslFlag = parseBooleanFlag(rawSsl, "ssl");
            }
            String rawMode = trimToNull(properties.getProperty("sslmode"));
            String rawRootCert = trimToNull(properties.getProperty("sslrootcert"));
            String serverName = trimToNull(properties.getProperty("sslServerName"));
            if (serverName == null) {
                serverName = trimToNull(properties.getProperty("sslservername"));
            }

            String mode;
            if (rawMode != null) {
                mode = rawMode.toLowerCase(Locale.ROOT);
                switch (mode) {
                    case "disable", "require", "verify-ca", "verify-full" -> {}
                    default -> throw new SQLException("unsupported sslmode `" + rawMode + "`", "08001");
                }
            } else if (Boolean.TRUE.equals(sslFlag) || rawRootCert != null || serverName != null) {
                mode = "verify-full";
            } else {
                mode = "disable";
            }

            if ("disable".equals(mode)) {
                if (Boolean.TRUE.equals(sslFlag) || rawRootCert != null || serverName != null) {
                    throw new SQLException(
                            "sslmode=disable conflicts with ssl=true, sslrootcert, or sslServerName",
                            "08001");
                }
                return disabled();
            }

            if (Boolean.FALSE.equals(sslFlag)) {
                throw new SQLException(
                        "ssl=false conflicts with sslmode=" + mode, "08001");
            }

            Path certPath = null;
            if (rawRootCert != null) {
                certPath = Path.of(rawRootCert);
                if (!Files.isRegularFile(certPath) || !Files.isReadable(certPath)) {
                    throw new SQLException(
                            "the sslrootcert file is not readable: " + rawRootCert, "08001");
                }
            }
            boolean verifyHostname = "verify-full".equals(mode);
            return new TlsConfig(true, verifyHostname, certPath, serverName);
        }

        private static Boolean parseBooleanFlag(String raw, String key) throws SQLException {
            return switch (raw.toLowerCase(Locale.ROOT)) {
                case "true", "1", "yes" -> Boolean.TRUE;
                case "false", "0", "no" -> Boolean.FALSE;
                default -> throw new SQLException(
                        "invalid boolean value for `" + key + "`: " + raw, "08001");
            };
        }

        private static String trimToNull(String value) {
            if (value == null) {
                return null;
            }
            String trimmed = value.trim();
            return trimmed.isEmpty() ? null : trimmed;
        }
    }

    /** A parsed connection URL. */
    record Endpoint(
            String host,
            int port,
            String database,
            String user,
            Map<String, String> queryParameters) {
        Endpoint(String host, int port, String database, String user) {
            this(host, port, database, user, Map.of());
        }

        static Endpoint parse(String url) throws SQLException {
            String rest = url.substring(PREFIX.length());
            if (!rest.startsWith("//")) {
                throw new SQLException(
                        "a SpydDB URL is jdbc:spyddb://host:port/database, and this is " + url,
                        "08001");
            }
            rest = rest.substring(2);
            // Split off the query string before inspecting `/` so a file path
            // inside `sslrootcert=/path/to/ca.crt` is never mistaken for `/db`.
            String rawQuery = "";
            int question = rest.indexOf('?');
            if (question >= 0) {
                rawQuery = rest.substring(question + 1);
                rest = rest.substring(0, question);
            }
            String hostPort;
            String database = "";
            int slash = rest.indexOf('/');
            if (slash >= 0) {
                hostPort = rest.substring(0, slash);
                database = rest.substring(slash + 1);
            } else {
                hostPort = rest;
            }
            if (hostPort.isEmpty()) {
                throw new SQLException("a SpydDB URL names no host", "08001");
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
            Map<String, String> params = parseQuery(rawQuery);
            return new Endpoint(host, port, database, "", Map.copyOf(params));
        }

        private static Map<String, String> parseQuery(String rawQuery) throws SQLException {
            if (rawQuery.isEmpty()) {
                return Map.of();
            }
            Map<String, String> params = new LinkedHashMap<>();
            for (String pair : rawQuery.split("&")) {
                if (pair.isEmpty()) {
                    continue;
                }
                int equals = pair.indexOf('=');
                if (equals < 0) {
                    throw new SQLException(
                            "malformed query parameter `" + pair + "` in SpydDB JDBC URL", "08001");
                }
                String key = decodeUrlPart(pair.substring(0, equals));
                String value = decodeUrlPart(pair.substring(equals + 1));
                params.put(key, value);
            }
            return params;
        }

        private static String decodeUrlPart(String value) throws SQLException {
            try {
                return URLDecoder.decode(value, StandardCharsets.UTF_8);
            } catch (IllegalArgumentException badEscape) {
                throw new SQLException(
                        "invalid URL escape in SpydDB JDBC URL: " + value, "08001", badEscape);
            }
        }
    }
}
