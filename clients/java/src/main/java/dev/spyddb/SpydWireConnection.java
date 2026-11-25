package dev.spyddb;

import java.io.BufferedInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.locks.ReentrantLock;
import java.util.zip.CRC32C;
import javax.crypto.Mac;
import javax.crypto.SecretKeyFactory;
import javax.crypto.spec.PBEKeySpec;
import javax.crypto.spec.SecretKeySpec;
import javax.net.ssl.SNIHostName;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;

/**
 * Synchronous, binary-first ({@code SPD2}) SpydWire connection with {@code TCP_NODELAY}, TLS 1.2+,
 * coalesced single-buffer writes, and buffered reads.
 */
final class SpydWireConnection implements AutoCloseable {
    private static final int READ_BUFFER_BYTES = 64 * 1024;
    private static final SecureRandom RANDOM = new SecureRandom();

    private final Socket socket;
    private final BufferedInputStream in;
    private final OutputStream out;
    private final int maxFrameBytes;
    private final SpydWireCodec.FrameWriter writer = new SpydWireCodec.FrameWriter(512);
    private final byte[] headerBuf = new byte[SpydWireCodec.HEADER_BYTES];
    private final byte[] scratchReadBuf = new byte[READ_BUFFER_BYTES];
    private final CRC32C readCrc = new CRC32C();
    private final ReentrantLock ioLock = new ReentrantLock();

    private long nextId = 1L;
    private boolean broken;
    private boolean closed;
    private boolean inTransaction;

    SpydWireConnection(
            String host,
            int port,
            String token,
            String user,
            String password,
            String database,
            boolean useTls,
            Path caCert,
            String serverName,
            Duration connectTimeout,
            Duration requestTimeout,
            int maxFrameBytes) {
        this.maxFrameBytes = maxFrameBytes > 0 ? maxFrameBytes : SpydWireCodec.DEFAULT_MAX_FRAME_BYTES;
        Socket raw = null;
        Socket connected = null;
        try {
            raw = new Socket();
            raw.setTcpNoDelay(true);
            int connectMs = (int) Math.min(Integer.MAX_VALUE, Math.max(0L, connectTimeout.toMillis()));
            raw.connect(new InetSocketAddress(host, port), connectMs);
            int readMs = (int) Math.min(Integer.MAX_VALUE, Math.max(0L, requestTimeout.toMillis()));
            if (readMs > 0) {
                raw.setSoTimeout(readMs);
            }
            if (useTls || caCert != null) {
                SSLContext context = caCert != null ? Tls.fromCa(caCert) : SSLContext.getDefault();
                String targetName =
                        serverName != null && !serverName.isBlank() ? serverName : host;
                SSLSocket ssl =
                        (SSLSocket) context.getSocketFactory().createSocket(raw, targetName, port, true);
                ssl.setTcpNoDelay(true);
                SSLParameters params = ssl.getSSLParameters();
                params.setProtocols(new String[] {"TLSv1.3", "TLSv1.2"});
                params.setEndpointIdentificationAlgorithm("HTTPS");
                if (!isIpLiteral(targetName)) {
                    params.setServerNames(List.of(new SNIHostName(targetName)));
                }
                ssl.setSSLParameters(params);
                ssl.startHandshake();
                connected = ssl;
            } else {
                connected = raw;
            }
            this.socket = connected;
            this.in = new BufferedInputStream(this.socket.getInputStream(), READ_BUFFER_BYTES);
            this.out = this.socket.getOutputStream();
            authenticate(token, user, password);
            if (database != null && !database.isBlank()) {
                useDatabase(database);
            }
        } catch (RuntimeException error) {
            closeQuietly(connected);
            closeQuietly(raw);
            throw error;
        } catch (Exception error) {
            closeQuietly(connected);
            closeQuietly(raw);
            throw new SpydException(
                    "cannot connect to SpydWire server: " + error.getMessage(),
                    "client_transport",
                    0,
                    null,
                    null,
                    error);
        }
    }

    private void authenticate(String token, String user, String password) throws IOException {
        if (user != null && password != null) {
            authenticateScram(user, password);
            return;
        }
        if (token != null && !token.isEmpty()) {
            int len = SpydWireCodec.encodeAuthenticate(writer, token);
            SpydWireCodec.WireMessage resp = exchange(len, 0L);
            if (resp instanceof SpydWireCodec.Authenticated
                    || resp instanceof SpydWireCodec.ScramAuthenticated) {
                return;
            }
            if (resp instanceof SpydWireCodec.ErrorMessage err) {
                throw new SpydException(
                        err.message(),
                        err.code() == null ? "authentication_failed" : err.code(),
                        401,
                        null,
                        err.id(),
                        null);
            }
            throw new SpydException(
                    "unexpected response during token authentication: " + resp,
                    "client_protocol_error",
                    0,
                    null,
                    null,
                    null);
        }
        throw new SpydException(
                "SpydWire connection requires either a token or user/password",
                "authentication_failed",
                401,
                null,
                null,
                null);
    }

    private void authenticateScram(String user, String password) throws IOException {
        byte[] nonceRaw = new byte[18];
        RANDOM.nextBytes(nonceRaw);
        String clientNonce = Base64.getEncoder().encodeToString(nonceRaw);
        String clientFirstBare = "n=" + user + ",r=" + clientNonce;

        int startLen = SpydWireCodec.encodeStartScram(writer, user, clientFirstBare);
        SpydWireCodec.WireMessage challengeMsg = exchange(startLen, 0L);
        if (challengeMsg instanceof SpydWireCodec.ErrorMessage err) {
            throw new SpydException(
                    err.message(),
                    err.code() == null ? "authentication_failed" : err.code(),
                    401,
                    null,
                    err.id(),
                    null);
        }
        if (!(challengeMsg instanceof SpydWireCodec.ScramChallenge challenge)) {
            throw new SpydException(
                    "expected scram_challenge, got " + challengeMsg,
                    "client_protocol_error",
                    0,
                    null,
                    null,
                    null);
        }
        String serverFirst = challenge.serverFirst();
        String combinedNonce = scramAttr(serverFirst, "r");
        String saltB64 = scramAttr(serverFirst, "s");
        String iterStr = scramAttr(serverFirst, "i");
        if (combinedNonce == null || saltB64 == null || iterStr == null) {
            throw new SpydException(
                    "incomplete SCRAM challenge from server",
                    "client_protocol_error",
                    0,
                    null,
                    null,
                    null);
        }
        if (!combinedNonce.startsWith(clientNonce)) {
            throw new SpydException(
                    "server changed the SCRAM client nonce",
                    "client_protocol_error",
                    0,
                    null,
                    null,
                    null);
        }
        int iterations;
        try {
            iterations = Integer.parseInt(iterStr);
        } catch (NumberFormatException error) {
            throw new SpydException(
                    "invalid SCRAM iteration count",
                    "client_protocol_error",
                    0,
                    null,
                    null,
                    error);
        }
        if (iterations < 4096) {
            throw new SpydException(
                    "server offered weak SCRAM iteration count: " + iterations,
                    "client_protocol_error",
                    0,
                    null,
                    null,
                    null);
        }

        byte[] salt = Base64.getDecoder().decode(saltB64);
        String clientFinal = "c=biws,r=" + combinedNonce;
        String authMessage = clientFirstBare + "," + serverFirst + "," + clientFinal;

        try {
            SecretKeyFactory skf = SecretKeyFactory.getInstance("PBKDF2WithHmacSHA256");
            PBEKeySpec spec = new PBEKeySpec(password.toCharArray(), salt, iterations, 256);
            byte[] saltedPassword = skf.generateSecret(spec).getEncoded();
            byte[] clientKey = hmacSha256(saltedPassword, "Client Key".getBytes(StandardCharsets.UTF_8));
            byte[] storedKey = MessageDigest.getInstance("SHA-256").digest(clientKey);
            byte[] serverKey = hmacSha256(saltedPassword, "Server Key".getBytes(StandardCharsets.UTF_8));
            byte[] authBytes = authMessage.getBytes(StandardCharsets.UTF_8);
            byte[] signature = hmacSha256(storedKey, authBytes);
            byte[] proof = new byte[clientKey.length];
            for (int i = 0; i < proof.length; i++) {
                proof[i] = (byte) (clientKey[i] ^ signature[i]);
            }
            String proofB64 = Base64.getEncoder().encodeToString(proof);

            int proofLen = SpydWireCodec.encodeScramProof(writer, proofB64, clientFinal);
            SpydWireCodec.WireMessage authMsg = exchange(proofLen, 0L);
            if (authMsg instanceof SpydWireCodec.ErrorMessage err) {
                throw new SpydException(
                        err.message(),
                        err.code() == null ? "authentication_failed" : err.code(),
                        401,
                        null,
                        err.id(),
                        null);
            }
            if (!(authMsg instanceof SpydWireCodec.ScramAuthenticated authenticated)) {
                throw new SpydException(
                        "unexpected SCRAM completion message: " + authMsg,
                        "client_protocol_error",
                        0,
                        null,
                        null,
                        null);
            }
            String serverFinal = authenticated.serverFinal();
            if (!serverFinal.startsWith("v=")) {
                throw new SpydException(
                        "server missing SCRAM verification signature",
                        "client_protocol_error",
                        0,
                        null,
                        null,
                        null);
            }
            byte[] expectedServerSig = hmacSha256(serverKey, authBytes);
            byte[] actualServerSig = Base64.getDecoder().decode(serverFinal.substring(2));
            if (!MessageDigest.isEqual(expectedServerSig, actualServerSig)) {
                throw new SpydException(
                        "server SCRAM signature verification failed",
                        "authentication_failed",
                        401,
                        null,
                        null,
                        null);
            }
        } catch (GeneralSecurityException error) {
            throw new SpydException(
                    "SCRAM cryptographic failure: " + error.getMessage(),
                    "client_protocol_error",
                    0,
                    null,
                    null,
                    error);
        }
    }

    private static byte[] hmacSha256(byte[] key, byte[] data) throws GeneralSecurityException {
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(key, "HmacSHA256"));
        return mac.doFinal(data);
    }

    private static String scramAttr(String message, String key) {
        String prefix = key + "=";
        for (String part : message.split(",")) {
            if (part.startsWith(prefix)) {
                return part.substring(prefix.length());
            }
        }
        return null;
    }

    private static boolean isIpLiteral(String host) {
        if (host.indexOf(':') >= 0) {
            return true;
        }
        int dots = 0;
        for (int i = 0; i < host.length(); i++) {
            char c = host.charAt(i);
            if (c == '.') {
                dots++;
            } else if (c < '0' || c > '9') {
                return false;
            }
        }
        return dots == 3;
    }

    boolean isHealthy() {
        ioLock.lock();
        try {
            return !closed && !broken && !inTransaction && !socket.isClosed();
        } finally {
            ioLock.unlock();
        }
    }

    boolean isInTransaction() {
        ioLock.lock();
        try {
            return inTransaction;
        } finally {
            ioLock.unlock();
        }
    }

    void ping() {
        ioLock.lock();
        try {
            ensureOpen();
            int len = SpydWireCodec.encodePing(writer);
            SpydWireCodec.WireMessage resp = exchangeSafe(len, null);
            if (resp instanceof SpydWireCodec.Pong) {
                return;
            }
            throw toException(resp, null);
        } finally {
            ioLock.unlock();
        }
    }

    SpydResult query(String sql, List<SpydValue> parameters) {
        ioLock.lock();
        try {
            ensureOpen();
            long id = nextId++;
            int len = SpydWireCodec.encodeQuery(writer, id, sql, parameters);
            SpydWireCodec.WireMessage resp = exchangeSafe(len, id);
            if (resp instanceof SpydWireCodec.ResultMessage res) {
                return res.result();
            }
            throw toException(resp, id);
        } finally {
            ioLock.unlock();
        }
    }

    SpydWireCodec.StatementPrepared prepare(String sql) {
        ioLock.lock();
        try {
            ensureOpen();
            long id = nextId++;
            int len = SpydWireCodec.encodePrepareStatement(writer, id, sql);
            SpydWireCodec.WireMessage resp = exchangeSafe(len, id);
            if (resp instanceof SpydWireCodec.StatementPrepared prep) {
                return prep;
            }
            throw toException(resp, id);
        } finally {
            ioLock.unlock();
        }
    }

    SpydResult executePrepared(long statementId, List<SpydValue> parameters) {
        ioLock.lock();
        try {
            ensureOpen();
            long id = nextId++;
            int len = SpydWireCodec.encodeExecutePrepared(writer, id, statementId, parameters);
            SpydWireCodec.WireMessage resp = exchangeSafe(len, id);
            if (resp instanceof SpydWireCodec.ResultMessage res) {
                return res.result();
            }
            throw toException(resp, id);
        } finally {
            ioLock.unlock();
        }
    }

    boolean closePrepared(long statementId) {
        ioLock.lock();
        try {
            ensureOpen();
            long id = nextId++;
            int len = SpydWireCodec.encodeClosePrepared(writer, id, statementId);
            SpydWireCodec.WireMessage resp = exchangeSafe(len, id);
            if (resp instanceof SpydWireCodec.StatementClosed closedResp) {
                return closedResp.closed();
            }
            throw toException(resp, id);
        } finally {
            ioLock.unlock();
        }
    }

    boolean cancel(long queryId) {
        ioLock.lock();
        try {
            ensureOpen();
            int len = SpydWireCodec.encodeCancel(writer, queryId);
            SpydWireCodec.WireMessage resp = exchangeSafe(len, queryId);
            if (resp instanceof SpydWireCodec.Cancelled cancelled) {
                return cancelled.found();
            }
            throw toException(resp, queryId);
        } finally {
            ioLock.unlock();
        }
    }

    String useDatabase(String database) {
        ioLock.lock();
        try {
            ensureOpen();
            long id = nextId++;
            int len = SpydWireCodec.encodeUseDatabase(writer, id, database);
            SpydWireCodec.WireMessage resp = exchangeSafe(len, id);
            if (resp instanceof SpydWireCodec.DatabaseSelected selected) {
                return selected.database();
            }
            throw toException(resp, id);
        } finally {
            ioLock.unlock();
        }
    }

    void beginTransaction() {
        ioLock.lock();
        try {
            ensureOpen();
            long id = nextId++;
            int len = SpydWireCodec.encodeBeginTransaction(writer, id);
            SpydWireCodec.WireMessage resp = exchangeSafe(len, id);
            if (resp instanceof SpydWireCodec.TransactionStateMessage tx
                    && tx.state() == SpydWireCodec.TransactionState.BEGUN) {
                this.inTransaction = true;
                return;
            }
            throw toException(resp, id);
        } finally {
            ioLock.unlock();
        }
    }

    void commitTransaction() {
        ioLock.lock();
        try {
            ensureOpen();
            long id = nextId++;
            int len = SpydWireCodec.encodeCommitTransaction(writer, id);
            SpydWireCodec.WireMessage resp = exchangeSafe(len, id);
            if (resp instanceof SpydWireCodec.TransactionStateMessage tx
                    && tx.state() == SpydWireCodec.TransactionState.COMMITTED) {
                this.inTransaction = false;
                return;
            }
            throw toException(resp, id);
        } finally {
            ioLock.unlock();
        }
    }

    void rollbackTransaction() {
        ioLock.lock();
        try {
            ensureOpen();
            long id = nextId++;
            int len = SpydWireCodec.encodeRollbackTransaction(writer, id);
            SpydWireCodec.WireMessage resp = exchangeSafe(len, id);
            if (resp instanceof SpydWireCodec.TransactionStateMessage tx
                    && tx.state() == SpydWireCodec.TransactionState.ROLLED_BACK) {
                this.inTransaction = false;
                return;
            }
            throw toException(resp, id);
        } finally {
            ioLock.unlock();
        }
    }

    private SpydWireCodec.WireMessage exchangeSafe(int frameLen, Long queryId) {
        try {
            return exchange(frameLen, queryId == null ? 0L : queryId);
        } catch (SpydException error) {
            if ("client_transport".equals(error.code()) || "client_protocol_error".equals(error.code())) {
                broken = true;
            }
            throw error;
        } catch (IOException error) {
            broken = true;
            throw new SpydException(
                    "SpydWire transport error: " + error.getMessage(),
                    "client_transport",
                    0,
                    null,
                    queryId,
                    error);
        }
    }

    private SpydWireCodec.WireMessage exchange(int frameLen, long expectedId) throws IOException {
        long started = System.nanoTime();
        out.write(writer.buffer(), 0, frameLen);
        out.flush();

        readFully(headerBuf, 0, SpydWireCodec.HEADER_BYTES);
        long declared = SpydWireCodec.readIntBE(headerBuf, 4) & 0xFFFFFFFFL;
        if (declared > maxFrameBytes) {
            broken = true;
            throw new SpydException(
                    "frame of " + declared + " bytes exceeds " + maxFrameBytes + "-byte bound",
                    "client_protocol_error",
                    0,
                    null,
                    expectedId == 0L ? null : expectedId,
                    null);
        }
        int bodyLen = (int) declared;
        byte[] body = bodyLen <= scratchReadBuf.length ? scratchReadBuf : new byte[bodyLen];
        readFully(body, 0, bodyLen);
        long elapsedMs = Math.max(0L, (System.nanoTime() - started) / 1_000_000L);
        return SpydWireCodec.verifyAndDecodeFrame(
                headerBuf, body, 0, bodyLen, maxFrameBytes, elapsedMs, readCrc);
    }

    private void readFully(byte[] dst, int offset, int len) throws IOException {
        int remaining = len;
        int cursor = offset;
        while (remaining > 0) {
            int n = in.read(dst, cursor, remaining);
            if (n < 0) {
                throw new EOFException("connection closed while reading SpydWire frame");
            }
            cursor += n;
            remaining -= n;
        }
    }

    private static SpydException toException(SpydWireCodec.WireMessage msg, Long id) {
        if (msg instanceof SpydWireCodec.ErrorMessage err) {
            String code = err.code() == null ? "query_failed" : err.code();
            int status = "authentication_failed".equals(code)
                    ? 401
                    : "permission_denied".equals(code) ? 403 : 400;
            return new SpydException(
                    err.message(),
                    code,
                    status,
                    null,
                    err.id() != null ? err.id() : id,
                    null);
        }
        return new SpydException(
                "unexpected SpydWire response: " + Objects.toString(msg),
                "client_protocol_error",
                0,
                null,
                id,
                null);
    }

    private void ensureOpen() {
        if (closed || broken) {
            throw new SpydException(
                    "the SpydWire connection is closed",
                    "client_closed",
                    0,
                    null,
                    null,
                    null);
        }
    }

    @Override
    public void close() {
        ioLock.lock();
        try {
            if (closed) {
                return;
            }
            closed = true;
            closeQuietly(socket);
        } finally {
            ioLock.unlock();
        }
    }

    private static void closeQuietly(Socket socket) {
        if (socket != null) {
            try {
                socket.close();
            } catch (IOException ignored) {
                // Best effort close.
            }
        }
    }
}
