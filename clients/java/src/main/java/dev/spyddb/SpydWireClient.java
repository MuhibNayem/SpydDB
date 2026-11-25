package dev.spyddb;

import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

/**
 * High-speed binary ({@code SPD2}) SpydWire client and bounded connection pool.
 *
 * <p>Prefer this client for latency-sensitive workloads and server-side services: it speaks the
 * canonical big-endian {@code SPD2} binary protocol over TCP/TLS with {@code TCP_NODELAY},
 * coalesced single-buffer writes, prepared statement reuse, and interactive transactions.
 */
public final class SpydWireClient implements AutoCloseable {
    public static final int DEFAULT_PORT = 5433;

    private final String host;
    private final int port;
    private final String token;
    private final String user;
    private final String password;
    private final String database;
    private final boolean useTls;
    private final Path caCert;
    private final String serverName;
    private final Duration connectTimeout;
    private final Duration requestTimeout;
    private final Duration acquireTimeout;
    private final int maxFrameBytes;
    private final int maxPoolSize;
    private final int maxIdleSize;

    private final ReentrantLock poolLock = new ReentrantLock();
    private final Deque<SpydWireConnection> idle = new ArrayDeque<>();
    private final Semaphore permits;
    private final AtomicInteger openConnections = new AtomicInteger();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final SpydMetrics metrics = new SpydMetrics();

    private SpydWireClient(Builder builder) {
        this.host = builder.host;
        this.port = builder.port;
        this.token = builder.token;
        this.user = builder.user;
        this.password = builder.password;
        this.database = builder.database;
        this.useTls = builder.useTls;
        this.caCert = builder.caCert;
        this.serverName = builder.serverName;
        this.connectTimeout = builder.connectTimeout;
        this.requestTimeout = builder.requestTimeout;
        this.acquireTimeout = builder.acquireTimeout;
        this.maxFrameBytes = builder.maxFrameBytes;
        this.maxPoolSize = builder.maxPoolSize;
        this.maxIdleSize = builder.maxIdleSize;
        this.permits = builder.maxPoolSize > 0 ? new Semaphore(builder.maxPoolSize, true) : null;
    }

    public static Builder builder() {
        return new Builder();
    }

    /**
     * Create a pooled client from a {@code spydwire://} or {@code spyddb://} connection URI.
     *
     * <p>Example: {@code spydwire://token@localhost:5433?tls=true&ca=/path/ca.crt&server_name=localhost}
     */
    public static SpydWireClient connect(String uri) {
        return parseUri(uri).build();
    }

    static Builder parseUri(String rawUri) {
        if (rawUri == null || rawUri.isBlank()) {
            throw new IllegalArgumentException("SpydWire URI cannot be empty");
        }
        String normalized = rawUri.trim();
        if (!normalized.startsWith("spydwire://") && !normalized.startsWith("spyddb://")) {
            throw new IllegalArgumentException("SpydWire URI must start with spydwire:// or spyddb://");
        }
        URI uri = URI.create(normalized);
        Builder builder = builder();
        if (uri.getHost() != null && !uri.getHost().isBlank()) {
            builder.host(uri.getHost());
        }
        builder.port(uri.getPort() > 0 ? uri.getPort() : DEFAULT_PORT);

        String userInfo = uri.getRawUserInfo();
        if (userInfo != null && !userInfo.isEmpty()) {
            int colon = userInfo.indexOf(':');
            if (colon >= 0) {
                String u = decodePercent(userInfo.substring(0, colon));
                String p = decodePercent(userInfo.substring(colon + 1));
                if (!u.isEmpty()) {
                    builder.user(u).password(p);
                } else {
                    builder.token(p);
                }
            } else {
                builder.token(decodePercent(userInfo));
            }
        }

        String path = uri.getPath();
        if (path != null && path.length() > 1) {
            String db = path.substring(1);
            if (!db.isEmpty()) {
                builder.database(db);
            }
        }

        String rawQuery = uri.getRawQuery();
        Boolean explicitTls = null;
        if (rawQuery != null && !rawQuery.isEmpty()) {
            for (String pair : rawQuery.split("&")) {
                if (pair.isEmpty()) {
                    continue;
                }
                int eq = pair.indexOf('=');
                if (eq <= 0) {
                    throw new IllegalArgumentException("malformed query parameter: " + pair);
                }
                String key = decodePercent(pair.substring(0, eq));
                String value = decodePercent(pair.substring(eq + 1));
                switch (key) {
                    case "token" -> builder.token(value);
                    case "token_env" -> builder.tokenFromEnv(value);
                    case "user" -> builder.user(value);
                    case "password" -> builder.password(value);
                    case "password_env" -> {
                        String env = System.getenv(value);
                        if (env == null) {
                            throw new IllegalArgumentException("env var not set: " + value);
                        }
                        builder.password(env);
                    }
                    case "database" -> builder.database(value);
                    case "ca", "ca_cert" -> builder.ca(Path.of(value));
                    case "server_name" -> builder.serverName(value);
                    case "tls" -> {
                        String lower = value.toLowerCase(Locale.ROOT);
                        if (lower.equals("true") || lower.equals("1") || lower.equals("yes") || lower.equals("require")) {
                            explicitTls = true;
                        } else if (lower.equals("false") || lower.equals("0") || lower.equals("no")) {
                            explicitTls = false;
                        } else {
                            throw new IllegalArgumentException("invalid tls option: " + value);
                        }
                        builder.tls(explicitTls);
                    }
                    case "timeout" -> {
                        double seconds = Double.parseDouble(value);
                        builder.requestTimeout(Duration.ofMillis((long) (seconds * 1000.0)));
                    }
                    case "connect_timeout" -> {
                        double seconds = Double.parseDouble(value);
                        builder.connectTimeout(Duration.ofMillis((long) (seconds * 1000.0)));
                    }
                    case "max_frame_bytes" -> builder.maxFrameBytes(Integer.parseInt(value));
                    case "max_pool_size" -> builder.maxPoolSize(Integer.parseInt(value));
                    case "max_idle_size" -> builder.maxIdleSize(Integer.parseInt(value));
                    default -> throw new IllegalArgumentException("unknown connection parameter: " + key);
                }
            }
        }
        if (Boolean.FALSE.equals(explicitTls) && builder.caCert != null) {
            throw new IllegalArgumentException("cannot set ca when tls=false");
        }
        return builder;
    }

    private static String decodePercent(String input) {
        return URLDecoder.decode(input.replace("+", "%2B"), StandardCharsets.UTF_8);
    }

    public SpydMetrics.Snapshot metrics() {
        return metrics.snapshot();
    }

    public int openConnectionCount() {
        return openConnections.get();
    }

    public int idleConnectionCount() {
        poolLock.lock();
        try {
            return idle.size();
        } finally {
            poolLock.unlock();
        }
    }

    public boolean cancel(long queryId) {
        return withConnection(conn -> conn.cancel(queryId));
    }

    public void ping() {
        withConnection(
                conn -> {
                    conn.ping();
                    return null;
                });
    }

    public SpydResult query(String spydql, SpydValue... parameters) {
        List<SpydValue> params = parameters == null ? List.of() : List.of(parameters);
        return query(spydql, params);
    }

    public SpydResult query(String spydql, List<SpydValue> parameters) {
        requireSql(spydql);
        List<SpydValue> params = parameters == null ? List.of() : parameters;
        return withConnection(conn -> conn.query(spydql, params));
    }

    public SpydSummary execute(String spydql, SpydValue... parameters) {
        SpydResult res = query(spydql, parameters);
        return new SpydSummary(res.queryId(), res.affected(), res.message(), res.elapsedMillis(), null);
    }

    public SpydSummary execute(String spydql, List<SpydValue> parameters) {
        SpydResult res = query(spydql, parameters);
        return new SpydSummary(res.queryId(), res.affected(), res.message(), res.elapsedMillis(), null);
    }

    /**
     * Analyze a SpydQL statement once and return a reusable handle whose server statement ID can
     * be executed across pooled connections with automatic transparent re-prepare if evicted.
     */
    public PreparedHandle prepare(String spydql) {
        requireSql(spydql);
        SpydWireCodec.StatementPrepared prep = withConnection(conn -> conn.prepare(spydql));
        return new PreparedHandle(this, spydql, prep.statementId(), prep.readOnly(), prep.columns());
    }

    /**
     * Acquire a pinned connection and begin an interactive server transaction. Closing the returned
     * handle without committing rolls back the transaction automatically before returning the
     * connection to the pool.
     */
    public TransactionHandle beginTransaction() {
        SpydWireConnection conn = acquire();
        try {
            conn.beginTransaction();
            return new TransactionHandle(this, conn);
        } catch (RuntimeException error) {
            release(conn, false);
            throw error;
        }
    }

    private <T> T withConnection(ConnectionAction<T> action) {
        long started = metrics.started();
        boolean failed = false;
        SpydWireConnection conn = acquire();
        try {
            return action.run(conn);
        } catch (RuntimeException error) {
            failed = true;
            throw error;
        } finally {
            release(conn, conn.isHealthy());
            metrics.finished(started, failed);
        }
    }

    SpydWireConnection acquire() {
        if (closed.get()) {
            throw new SpydException("the SpydWire client is closed", "client_closed", 0, null, null, null);
        }
        acquirePermit();
        SpydWireConnection reused = null;
        poolLock.lock();
        try {
            if (closed.get()) {
                releasePermit();
                throw new SpydException("the SpydWire client is closed", "client_closed", 0, null, null, null);
            }
            while (!idle.isEmpty()) {
                SpydWireConnection candidate = idle.removeFirst();
                if (candidate.isHealthy()) {
                    reused = candidate;
                    break;
                }
                openConnections.decrementAndGet();
                candidate.close();
            }
            if (reused == null) {
                openConnections.incrementAndGet();
            }
        } catch (RuntimeException error) {
            releasePermit();
            throw error;
        } finally {
            poolLock.unlock();
        }
        if (reused != null) {
            return reused;
        }
        try {
            return new SpydWireConnection(
                    host,
                    port,
                    token,
                    user,
                    password,
                    database,
                    useTls,
                    caCert,
                    serverName,
                    connectTimeout,
                    requestTimeout,
                    maxFrameBytes);
        } catch (RuntimeException error) {
            openConnections.decrementAndGet();
            releasePermit();
            throw error;
        }
    }

    private void acquirePermit() {
        if (permits == null) {
            return;
        }
        try {
            long ms = acquireTimeout.toMillis();
            boolean acquired = ms <= 0L
                    ? acquireUnbounded()
                    : permits.tryAcquire(ms, TimeUnit.MILLISECONDS);
            if (!acquired) {
                throw new SpydException(
                        "timed out waiting for a SpydWire connection (maxPoolSize=" + maxPoolSize + ")",
                        "client_timeout",
                        0,
                        null,
                        null,
                        null);
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new SpydException(
                    "interrupted while waiting for a SpydWire connection",
                    "client_interrupted",
                    0,
                    null,
                    null,
                    interrupted);
        }
    }

    private boolean acquireUnbounded() throws InterruptedException {
        permits.acquire();
        return true;
    }

    private void releasePermit() {
        if (permits != null) {
            permits.release();
        }
    }

    void release(SpydWireConnection conn, boolean reusable) {
        if (conn == null) {
            return;
        }
        try {
            if (reusable && !closed.get() && conn.isHealthy()) {
                poolLock.lock();
                try {
                    if (!closed.get() && idle.size() < maxIdleSize) {
                        idle.addFirst(conn);
                        return;
                    }
                } finally {
                    poolLock.unlock();
                }
            }
            openConnections.decrementAndGet();
            conn.close();
        } finally {
            releasePermit();
        }
    }

    private static void requireSql(String spydql) {
        if (spydql == null || spydql.isBlank()) {
            throw new IllegalArgumentException("SpydQL statement cannot be blank");
        }
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        poolLock.lock();
        try {
            while (!idle.isEmpty()) {
                SpydWireConnection conn = idle.removeFirst();
                openConnections.decrementAndGet();
                conn.close();
            }
        } finally {
            poolLock.unlock();
        }
    }

    @FunctionalInterface
    private interface ConnectionAction<T> {
        T run(SpydWireConnection conn);
    }

    /** A prepared statement handle that auto-reprepares once on {@code statement_expired} / {@code statement_not_found}. */
    public static final class PreparedHandle implements AutoCloseable {
        private final SpydWireClient client;
        private final String sql;
        private final boolean readOnly;
        private final List<SpydColumn> columns;
        private volatile long statementId;
        private volatile boolean closed;
        private final ReentrantLock reprepareLock = new ReentrantLock();

        PreparedHandle(
                SpydWireClient client,
                String sql,
                long statementId,
                boolean readOnly,
                List<SpydColumn> columns) {
            this.client = client;
            this.sql = sql;
            this.statementId = statementId;
            this.readOnly = readOnly;
            this.columns = List.copyOf(columns);
        }

        public long id() {
            return statementId;
        }

        public boolean readOnly() {
            return readOnly;
        }

        public List<SpydColumn> columns() {
            return columns;
        }

        public String sql() {
            return sql;
        }

        public SpydResult query(SpydValue... parameters) {
            List<SpydValue> params = parameters == null ? List.of() : List.of(parameters);
            return query(params);
        }

        public SpydResult query(List<SpydValue> parameters) {
            if (closed) {
                throw new SpydException("prepared statement is closed", "client_closed", 0, null, null, null);
            }
            List<SpydValue> params = parameters == null ? List.of() : parameters;
            try {
                return client.withConnection(conn -> conn.executePrepared(statementId, params));
            } catch (SpydException error) {
                String code = error.code();
                String message = error.getMessage();
                boolean expired =
                        "statement_expired".equals(code)
                                || "statement_not_found".equals(code)
                                || (message != null && message.contains("prepared statement has expired"));
                if (expired) {
                    reprepareLock.lock();
                    try {
                        if (closed) {
                            throw error;
                        }
                        SpydWireCodec.StatementPrepared refreshed =
                                client.withConnection(conn -> conn.prepare(sql));
                        this.statementId = refreshed.statementId();
                    } finally {
                        reprepareLock.unlock();
                    }
                    return client.withConnection(conn -> conn.executePrepared(statementId, params));
                }
                throw error;
            }
        }

        public SpydSummary execute(SpydValue... parameters) {
            SpydResult res = query(parameters);
            return new SpydSummary(res.queryId(), res.affected(), res.message(), res.elapsedMillis(), null);
        }

        public SpydSummary execute(List<SpydValue> parameters) {
            SpydResult res = query(parameters);
            return new SpydSummary(res.queryId(), res.affected(), res.message(), res.elapsedMillis(), null);
        }

        @Override
        public void close() {
            reprepareLock.lock();
            try {
                if (closed) {
                    return;
                }
                closed = true;
            } finally {
                reprepareLock.unlock();
            }
            try {
                client.withConnection(conn -> conn.closePrepared(statementId));
            } catch (RuntimeException ignored) {
                // Best effort server cache release.
            }
        }
    }

    /** An interactive transaction bound to one pinned SpydWire connection. */
    public static final class TransactionHandle implements AutoCloseable {
        private final SpydWireClient client;
        private SpydWireConnection conn;
        private boolean finished;

        TransactionHandle(SpydWireClient client, SpydWireConnection conn) {
            this.client = client;
            this.conn = conn;
        }

        public boolean isActive() {
            return !finished && conn != null;
        }

        public SpydResult query(String spydql, SpydValue... parameters) {
            List<SpydValue> params = parameters == null ? List.of() : List.of(parameters);
            return query(spydql, params);
        }

        public SpydResult query(String spydql, List<SpydValue> parameters) {
            ensureActive();
            List<SpydValue> params = parameters == null ? List.of() : parameters;
            return conn.query(spydql, params);
        }

        public SpydSummary execute(String spydql, SpydValue... parameters) {
            SpydResult res = query(spydql, parameters);
            return new SpydSummary(res.queryId(), res.affected(), res.message(), res.elapsedMillis(), null);
        }

        public SpydSummary execute(String spydql, List<SpydValue> parameters) {
            SpydResult res = query(spydql, parameters);
            return new SpydSummary(res.queryId(), res.affected(), res.message(), res.elapsedMillis(), null);
        }

        public SpydWireCodec.StatementPrepared prepareStatement(String spydql) {
            ensureActive();
            return conn.prepare(spydql);
        }

        public long prepare(String spydql) {
            return prepareStatement(spydql).statementId();
        }

        public SpydResult executePrepared(long statementId, SpydValue... parameters) {
            List<SpydValue> params = parameters == null ? List.of() : List.of(parameters);
            return executePrepared(statementId, params);
        }

        public SpydResult executePrepared(long statementId, List<SpydValue> parameters) {
            ensureActive();
            List<SpydValue> params = parameters == null ? List.of() : parameters;
            return conn.executePrepared(statementId, params);
        }

        public boolean closePrepared(long statementId) {
            ensureActive();
            return conn.closePrepared(statementId);
        }

        public void commit() {
            ensureActive();
            try {
                conn.commitTransaction();
                finished = true;
                client.release(conn, conn.isHealthy());
                conn = null;
            } catch (RuntimeException error) {
                finished = true;
                client.release(conn, false);
                conn = null;
                throw error;
            }
        }

        public void rollback() {
            if (finished || conn == null) {
                return;
            }
            finished = true;
            try {
                conn.rollbackTransaction();
                client.release(conn, conn.isHealthy());
            } catch (RuntimeException error) {
                client.release(conn, false);
                throw error;
            } finally {
                conn = null;
            }
        }

        private void ensureActive() {
            if (finished || conn == null) {
                throw new SpydException(
                        "the transaction has already ended",
                        "client_closed",
                        0,
                        null,
                        null,
                        null);
            }
        }

        @Override
        public void close() {
            if (!finished && conn != null) {
                try {
                    rollback();
                } catch (RuntimeException ignored) {
                    // Best effort rollback on close.
                }
            }
        }
    }

    public static final class Builder {
        private String host = "127.0.0.1";
        private int port = DEFAULT_PORT;
        private String token;
        private String user;
        private String password;
        private String database;
        private boolean useTls;
        private Path caCert;
        private String serverName;
        private Duration connectTimeout = Duration.ofSeconds(10);
        private Duration requestTimeout = Duration.ofSeconds(30);
        private Duration acquireTimeout = Duration.ofSeconds(30);
        private int maxFrameBytes = SpydWireCodec.DEFAULT_MAX_FRAME_BYTES;
        private int maxPoolSize = 32;
        private int maxIdleSize = 16;

        public Builder host(String host) {
            this.host = Objects.requireNonNull(host, "host");
            return this;
        }

        public Builder port(int port) {
            if (port <= 0 || port > 65535) {
                throw new IllegalArgumentException("invalid port: " + port);
            }
            this.port = port;
            return this;
        }

        public Builder token(String token) {
            this.token = token;
            return this;
        }

        public Builder tokenFromEnv(String envName) {
            String value = System.getenv(Objects.requireNonNull(envName, "envName"));
            if (value == null || value.isBlank()) {
                throw new IllegalArgumentException("environment variable not set: " + envName);
            }
            this.token = value;
            return this;
        }

        public Builder user(String user) {
            this.user = user;
            return this;
        }

        public Builder password(String password) {
            this.password = password;
            return this;
        }

        public Builder database(String database) {
            this.database = database;
            return this;
        }

        public Builder tls(boolean useTls) {
            this.useTls = useTls;
            return this;
        }

        public Builder ca(Path caCert) {
            this.caCert = caCert;
            if (caCert != null) {
                this.useTls = true;
            }
            return this;
        }

        public Builder serverName(String serverName) {
            this.serverName = serverName;
            return this;
        }

        public Builder connectTimeout(Duration connectTimeout) {
            this.connectTimeout = Objects.requireNonNull(connectTimeout, "connectTimeout");
            return this;
        }

        public Builder requestTimeout(Duration requestTimeout) {
            this.requestTimeout = Objects.requireNonNull(requestTimeout, "requestTimeout");
            return this;
        }

        public Builder acquireTimeout(Duration acquireTimeout) {
            this.acquireTimeout = Objects.requireNonNull(acquireTimeout, "acquireTimeout");
            return this;
        }

        public Builder maxFrameBytes(int maxFrameBytes) {
            if (maxFrameBytes < 1024) {
                throw new IllegalArgumentException("maxFrameBytes too small: " + maxFrameBytes);
            }
            this.maxFrameBytes = maxFrameBytes;
            return this;
        }

        public Builder maxPoolSize(int maxPoolSize) {
            if (maxPoolSize < 1) {
                throw new IllegalArgumentException("maxPoolSize must be >= 1");
            }
            this.maxPoolSize = maxPoolSize;
            return this;
        }

        public Builder maxIdleSize(int maxIdleSize) {
            if (maxIdleSize < 0) {
                throw new IllegalArgumentException("maxIdleSize must be >= 0");
            }
            this.maxIdleSize = maxIdleSize;
            return this;
        }

        public SpydWireClient build() {
            return new SpydWireClient(this);
        }
    }
}
