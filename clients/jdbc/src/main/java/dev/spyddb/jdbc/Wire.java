package dev.spyddb.jdbc;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import javax.net.ssl.SNIHostName;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.TrustManagerFactory;

/**
 * The Postgres wire protocol, version 3, as much of it as a JDBC driver needs.
 *
 * <p>A SpydDB server speaks this protocol, so a driver written against it works
 * with every tool that already speaks Postgres — which is the point of the
 * protocol rather than of this driver.
 *
 * <p>The connection is deliberately synchronous: JDBC's own contract is that a
 * {@code Connection} is not shared between threads without the caller's
 * synchronisation, so a lock around every exchange is enough and a queue would
 * be machinery nothing needs.
 */
final class Wire implements Closeable {
    private static final int PROTOCOL_VERSION = 196608; // 3.0
    private static final int SSL_REQUEST_CODE = 80877103;

    private final Socket socket;
    private final InputStream in;
    private final OutputStream out;
    private final String user;
    private final String database;

    /** The transaction status the server last reported. */
    private byte transactionStatus = 'I';
    private boolean closed;

    Wire(String host, int port, String user, String password, String database, int connectTimeoutMs)
            throws IOException, SQLException {
        this(
                host,
                port,
                user,
                password,
                database,
                connectTimeoutMs,
                SpydDriver.TlsConfig.disabled());
    }

    Wire(
            String host,
            int port,
            String user,
            String password,
            String database,
            int connectTimeoutMs,
            SpydDriver.TlsConfig tls)
            throws IOException, SQLException {
        this.user = user == null ? "" : user;
        this.database = database == null ? this.user : database;
        Socket tcp = new Socket();
        Socket activeSocket = tcp;
        try {
            tcp.setTcpNoDelay(true);
            tcp.connect(new java.net.InetSocketAddress(host, port), connectTimeoutMs);
            if (connectTimeoutMs > 0) {
                tcp.setSoTimeout(connectTimeoutMs);
            }
            if (tls != null && tls.enabled()) {
                activeSocket = upgradeToTls(tcp, host, port, tls);
                if (connectTimeoutMs > 0) {
                    activeSocket.setSoTimeout(connectTimeoutMs);
                }
            }
            this.socket = activeSocket;
            this.in = new BufferedInputStream(activeSocket.getInputStream(), 65536);
            this.out = new BufferedOutputStream(activeSocket.getOutputStream(), 65536);
            startup(password);
            activeSocket.setSoTimeout(0);
        } catch (IOException | SQLException | RuntimeException failure) {
            try {
                activeSocket.close();
            } catch (IOException suppressed) {
                failure.addSuppressed(suppressed);
            }
            if (activeSocket != tcp) {
                try {
                    tcp.close();
                } catch (IOException suppressed) {
                    failure.addSuppressed(suppressed);
                }
            }
            throw failure;
        }
    }

    private static Socket upgradeToTls(
            Socket tcp, String host, int port, SpydDriver.TlsConfig tls)
            throws IOException, SQLException {
        OutputStream rawOut = tcp.getOutputStream();
        writeInt(rawOut, 8);
        writeInt(rawOut, SSL_REQUEST_CODE);
        rawOut.flush();

        int response = tcp.getInputStream().read();
        if (response < 0) {
            throw new EOFException("the server closed the connection during TLS negotiation");
        }
        if (response == 'N') {
            throw new SQLException("the server refused TLS (SSLRequest answered 'N')", "08001");
        }
        if (response != 'S') {
            throw new SQLException(
                    "unexpected response byte '" + (char) response + "' to SSLRequest", "08P01");
        }

        SSLContext context = buildSslContext(tls.rootCert());
        String peerHost =
                tls.serverName() != null && !tls.serverName().isEmpty() ? tls.serverName() : host;
        SSLSocket sslSocket =
                (SSLSocket) context.getSocketFactory().createSocket(tcp, peerHost, port, true);
        SSLParameters parameters = sslSocket.getSSLParameters();
        List<String> modernProtocols = new ArrayList<>();
        for (String supported : sslSocket.getSupportedProtocols()) {
            if ("TLSv1.3".equals(supported) || "TLSv1.2".equals(supported)) {
                modernProtocols.add(supported);
            }
        }
        if (!modernProtocols.isEmpty()) {
            parameters.setProtocols(modernProtocols.toArray(new String[0]));
        }
        if (!isIpLiteral(peerHost)) {
            parameters.setServerNames(List.of(new SNIHostName(peerHost)));
        }
        if (tls.verifyHostname()) {
            parameters.setEndpointIdentificationAlgorithm("HTTPS");
        }
        sslSocket.setSSLParameters(parameters);
        sslSocket.startHandshake();
        return sslSocket;
    }

    private static SSLContext buildSslContext(Path rootCert) throws IOException, SQLException {
        try {
            if (rootCert == null) {
                return SSLContext.getDefault();
            }
            KeyStore store = KeyStore.getInstance(KeyStore.getDefaultType());
            store.load(null, null);
            try (InputStream input = Files.newInputStream(rootCert)) {
                CertificateFactory factory = CertificateFactory.getInstance("X.509");
                Collection<? extends Certificate> certificates = factory.generateCertificates(input);
                if (certificates.isEmpty()) {
                    throw new SQLException(
                            "the sslrootcert file holds no certificate: " + rootCert, "08001");
                }
                int index = 0;
                for (Certificate certificate : certificates) {
                    store.setCertificateEntry("spyd-ca-" + index++, certificate);
                }
            }
            TrustManagerFactory managers =
                    TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            managers.init(store);
            SSLContext context = SSLContext.getInstance("TLS");
            context.init(null, managers.getTrustManagers(), null);
            return context;
        } catch (GeneralSecurityException error) {
            throw new SQLException(
                    "cannot configure TLS trust store: " + error.getMessage(), "08001", error);
        }
    }

    private static boolean isIpLiteral(String host) {
        if (host == null || host.isEmpty()) {
            return false;
        }
        if (host.indexOf(':') >= 0) {
            return true;
        }
        for (int index = 0; index < host.length(); index++) {
            char c = host.charAt(index);
            if ((c < '0' || c > '9') && c != '.') {
                return false;
            }
        }
        return true;
    }

    // ---------------------------------------------------------------- startup

    private void startup(String password) throws IOException, SQLException {
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        writeInt(body, PROTOCOL_VERSION);
        writeCString(body, "user");
        writeCString(body, user);
        if (!database.isEmpty()) {
            // A URL with no path connects to the server's default database. A
            // Postgres URL's path is a database name, but SpydDB's `public` is
            // a schema, so an empty path must stay empty rather than become
            // `public`.
            writeCString(body, "database");
            writeCString(body, database);
        }
        // A JDBC driver identifies itself the way a Postgres client does, so a
        // server log says what connected.
        writeCString(body, "application_name");
        writeCString(body, "spyddb-jdbc");
        writeCString(body, "client_encoding");
        writeCString(body, "UTF8");
        body.write(0);
        int length = body.size() + 4;
        writeInt(out, length);
        out.write(body.toByteArray());
        out.flush();

        // Until the server says it is ready, it may ask to authenticate.
        while (true) {
            Message message = read();
            switch (message.type) {
                case 'R' -> {
                    int code = readInt(message.body, 0);
                    if (code == 3) {
                        // Cleartext: the password is the token.
                        byte[] secret = (password == null ? "" : password).getBytes(StandardCharsets.UTF_8);
                        ByteArrayOutputStream password_body = new ByteArrayOutputStream();
                        // The body is the secret and one terminating null; the
                        // server strips the null, so a leading one would become
                        // part of the password.
                        password_body.write(secret);
                        password_body.write(0);
                        send('p', password_body.toByteArray());
                    } else if (code == 0) {
                        // AuthenticationOk: nothing to do.
                    } else if (code == 5) {
                        // An MD5 challenge, which this server does not use but a
                        // proxy in front of it might.
                        throw new SQLFeatureNotSupportedException(
                                "the server asked for MD5 authentication, which this driver does not implement");
                    } else if (code == 10) {
                        throw new SQLFeatureNotSupportedException(
                                "the server asked for SASL authentication, which this driver does not implement");
                    } else {
                        throw new SQLException("unsupported authentication request " + code, "08004");
                    }
                }
                case 'E' -> throw error(message.body);
                case 'Z' -> {
                    transactionStatus = message.body.length > 0 ? message.body[0] : (byte) 'I';
                    return;
                }
                case 'S', 'K', 'N' -> {
                    // A parameter status, a backend key, or a notice: none is
                    // needed by this driver and each is safe to ignore.
                }
                default -> {
                    // An unknown message during startup is a protocol the
                    // driver does not know, so it says so rather than guessing.
                    throw new SQLException("unexpected message '" + (char) message.type + "' during startup", "08P01");
                }
            }
        }
    }

    // ---------------------------------------------------------------- queries

    /** The result of one statement. */
    record Result(List<Column> columns, List<byte[][]> rows, String command, long updateCount) {
    }

    /** One column of a result. */
    record Column(String name, int typeOid, short typeSize, int typeModifier, short format) {
    }

    /**
     * Run a simple query: the statement text, then every result the server
     * answers.
     *
     * <p>A simple query may answer several results if the text holds several
     * statements; the driver returns the last one and counts the rest, which is
     * what a caller writing one statement expects.
     */
    Result query(String sql) throws SQLException {
        synchronized (this) {
            try {
                ByteArrayOutputStream body = new ByteArrayOutputStream();
                writeCString(body, sql);
                send('Q', body.toByteArray());
                return readResults();
            } catch (IOException error) {
                throw new SQLException("the connection to SpydDB failed: " + error.getMessage(), "08006", error);
            }
        }
    }

    /**
     * Run a statement through the extended protocol, with parameters.
     *
     * <p>A parse, then a bind of the values, then execute: the shape a
     * {@code PreparedStatement} uses, so a statement can be parsed once and run
     * many times.
     */
    Result prepared(String name, String sql, List<String> parameterValues) throws SQLException {
        synchronized (this) {
            try {
                // The whole exchange goes in one write, because a synchronous
                // client must present Parse, Bind, Describe, Execute and Sync as
                // one unit: sending them one at a time lets the server answer a
                // later message against state an earlier one has not established
                // yet, which is how "prepared statement does not exist" happens.
                ByteArrayOutputStream unit = new ByteArrayOutputStream();

                ByteArrayOutputStream parse = new ByteArrayOutputStream();
                writeCString(parse, name);
                writeCString(parse, sql);
                writeShort(parse, (short) 0);
                append(unit, 'P', parse.toByteArray());

                ByteArrayOutputStream describe = new ByteArrayOutputStream();
                describe.write('S');
                writeCString(describe, name);
                append(unit, 'D', describe.toByteArray());

                ByteArrayOutputStream bind = new ByteArrayOutputStream();
                writeCString(bind, "");
                writeCString(bind, name);
                writeShort(bind, (short) parameterValues.size());
                for (int index = 0; index < parameterValues.size(); index++) {
                    // 0 means "let the server infer the type from the parse".
                    writeShort(bind, (short) 0);
                }
                writeShort(bind, (short) parameterValues.size());
                for (String value : parameterValues) {
                    if (value == null) {
                        writeInt(bind, -1);
                    } else {
                        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
                        writeInt(bind, bytes.length);
                        bind.write(bytes);
                    }
                }
                writeShort(bind, (short) 0);
                append(unit, 'B', bind.toByteArray());

                ByteArrayOutputStream execute = new ByteArrayOutputStream();
                writeCString(execute, "");
                writeInt(execute, 0);
                append(unit, 'E', execute.toByteArray());

                // Sync ends the sequence; the server answers until it reaches it.
                append(unit, 'S', new byte[0]);
                out.write(unit.toByteArray());
                out.flush();
                return readResults();
            } catch (IOException error) {
                throw new SQLException("the connection to SpydDB failed: " + error.getMessage(), "08006", error);
            }
        }
    }

    /** Read results until the server is ready for another statement. */
    private Result readResults() throws IOException, SQLException {
        List<Column> columns = new ArrayList<>();
        List<byte[][]> rows = new ArrayList<>();
        String command = "";
        long updateCount = -1;
        Result last = null;
        while (true) {
            Message message = read();
            switch (message.type) {
                case 'T' -> columns = rowDescription(message.body);
                case 'D' -> rows.add(dataRow(message.body, columns.size()));
                case 'C' -> {
                    command = readCString(message.body, 0).value();
                    // "INSERT 0 3" and "UPDATE 2" carry a count.
                    updateCount = parseCount(command);
                    last = new Result(columns, rows, command, updateCount);
                    columns = new ArrayList<>();
                    rows = new ArrayList<>();
                }
                case 'I' -> {
                    command = "SELECT";
                    last = new Result(columns, rows, command, -1);
                    columns = new ArrayList<>();
                    rows = new ArrayList<>();
                }
                case 'E' -> throw error(message.body);
                case 'Z' -> {
                    transactionStatus = message.body.length > 0 ? message.body[0] : (byte) 'I';
                    if (last == null) {
                        last = new Result(columns, rows, command, updateCount);
                    }
                    return last;
                }
                case 'N', 'S', 'A' -> {
                    // A notice, a parameter status, or a notification.
                }
                case '1', '2', '3' -> {
                    // A parse, bind, or close completion from the extended
                    // protocol. Nothing to do.
                }
                case 'n', 's', 't' -> {
                    // A parameter description, or a portal suspended.
                }
                default -> throw new SQLException(
                        "unexpected message '" + (char) message.type + "' from the server", "08P01");
            }
        }
    }

    private static long parseCount(String command) {
        String[] parts = command.split(" ");
        if (parts.length == 0) {
            return -1;
        }
        try {
            return Long.parseLong(parts[parts.length - 1]);
        } catch (NumberFormatException notACount) {
            return -1;
        }
    }

    private static List<Column> rowDescription(byte[] body) {
        int offset = 0;
        int count = readShort(body, offset);
        offset += 2;
        List<Column> columns = new ArrayList<>(count);
        for (int index = 0; index < count; index++) {
            CString name = readCString(body, offset);
            offset = name.next();
            int tableOid = readInt(body, offset);
            offset += 4;
            short attribute = (short) readShort(body, offset);
            offset += 2;
            int typeOid = readInt(body, offset);
            offset += 4;
            short typeSize = (short) readShort(body, offset);
            offset += 2;
            int typeModifier = readInt(body, offset);
            offset += 4;
            short format = (short) readShort(body, offset);
            offset += 2;
            // The table oid and the attribute number are unused by this driver.
            assert tableOid >= 0 && attribute >= 0;
            columns.add(new Column(name.value(), typeOid, typeSize, typeModifier, format));
        }
        return columns;
    }

    private static byte[][] dataRow(byte[] body, int expected) throws SQLException {
        int count = readShort(body, 0);
        if (count != expected) {
            throw new SQLException(
                    "a row has " + count + " values and its description has " + expected, "08P01");
        }
        byte[][] values = new byte[count][];
        int offset = 2;
        for (int index = 0; index < count; index++) {
            int length = readInt(body, offset);
            offset += 4;
            if (length < 0) {
                values[index] = null;
            } else {
                values[index] = new byte[length];
                System.arraycopy(body, offset, values[index], 0, length);
                offset += length;
            }
        }
        return values;
    }

    // ---------------------------------------------------------------- framing

    private record Message(int type, byte[] body) {
    }

    private Message read() throws IOException {
        int type = in.read();
        if (type < 0) {
            throw new EOFException("the server closed the connection");
        }
        byte[] lengthBytes = in.readNBytes(4);
        if (lengthBytes.length < 4) {
            throw new EOFException("the server closed the connection inside a message");
        }
        int length = readInt(lengthBytes, 0) - 4;
        if (length < 0) {
            throw new IOException("a message length is " + length);
        }
        byte[] body = in.readNBytes(length);
        if (body.length < length) {
            throw new EOFException("the server closed the connection inside a message body");
        }
        return new Message(type, body);
    }

    private void send(int type, byte[] body) throws IOException {
        out.write(type);
        writeInt(out, body.length + 4);
        out.write(body);
        out.flush();
    }

    /** Append one framed message to a buffer that is sent as a unit. */
    private static void append(ByteArrayOutputStream unit, int type, byte[] body) {
        unit.write(type);
        writeInt(unit, body.length + 4);
        unit.write(body, 0, body.length);
    }

    /** Close the connection, politely when the socket is still open. */
    @Override
    public void close() {
        synchronized (this) {
            if (closed) {
                return;
            }
            closed = true;
            try {
                send('X', new byte[0]);
            } catch (IOException alreadyGone) {
                // The server may have closed first, which is not an error.
            }
            try {
                socket.close();
            } catch (IOException ignored) {
                // Closing a closed socket is not an error.
            }
        }
    }

    boolean isClosed() {
        return closed;
    }

    boolean inTransaction() {
        return transactionStatus == 'T' || transactionStatus == 'E';
    }

    byte transactionStatus() {
        return transactionStatus;
    }

    // ---------------------------------------------------------------- encoding

    private static void writeInt(ByteArrayOutputStream out, int value) {
        out.write((value >>> 24) & 0xff);
        out.write((value >>> 16) & 0xff);
        out.write((value >>> 8) & 0xff);
        out.write(value & 0xff);
    }

    private static void writeInt(OutputStream out, int value) throws IOException {
        out.write((value >>> 24) & 0xff);
        out.write((value >>> 16) & 0xff);
        out.write((value >>> 8) & 0xff);
        out.write(value & 0xff);
    }

    private static void writeShort(ByteArrayOutputStream out, short value) {
        out.write((value >>> 8) & 0xff);
        out.write(value & 0xff);
    }

    private static void writeCString(ByteArrayOutputStream out, String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        out.write(bytes, 0, bytes.length);
        out.write(0);
    }

    static int readInt(byte[] bytes, int offset) {
        return ((bytes[offset] & 0xff) << 24)
                | ((bytes[offset + 1] & 0xff) << 16)
                | ((bytes[offset + 2] & 0xff) << 8)
                | (bytes[offset + 3] & 0xff);
    }

    static int readShort(byte[] bytes, int offset) {
        return ((bytes[offset] & 0xff) << 8) | (bytes[offset + 1] & 0xff);
    }

    record CString(String value, int next) {
    }

    static CString readCString(byte[] bytes, int offset) {
        int end = offset;
        while (end < bytes.length && bytes[end] != 0) {
            end++;
        }
        return new CString(new String(bytes, offset, end - offset, StandardCharsets.UTF_8), end + 1);
    }

    /** An error response, as a {@code SQLException} with its SQLSTATE. */
    static SQLException error(byte[] body) {
        Map<Character, String> fields = new LinkedHashMap<>();
        int offset = 0;
        while (offset < body.length && body[offset] != 0) {
            char code = (char) (body[offset] & 0xff);
            CString value = readCString(body, offset + 1);
            fields.put(code, value.value());
            offset = value.next();
        }
        String message = fields.getOrDefault('M', "an error the server did not describe");
        String sqlState = fields.get('C');
        String severity = fields.getOrDefault('S', "ERROR");
        String detail = fields.get('D');
        String hint = fields.get('H');
        StringBuilder text = new StringBuilder(message);
        if (detail != null && !detail.isEmpty()) {
            text.append(" (").append(detail).append(')');
        }
        if (hint != null && !hint.isEmpty()) {
            text.append(" [").append(hint).append(']');
        }
        SQLException exception = new SQLException(
                severity + ": " + text, sqlState == null ? "XX000" : sqlState);
        String position = fields.get('P');
        if (position != null) {
            try {
                exception.setStackTrace(exception.getStackTrace());
                // The position is the server's, in the statement's own text.
                exception.addSuppressed(new SQLException("at position " + position));
            } catch (RuntimeException ignored) {
                // A suppressed exception is a courtesy.
            }
        }
        return exception;
    }
}
