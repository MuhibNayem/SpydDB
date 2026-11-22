package dev.sonicdb;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Supplier;
import javax.net.ssl.SSLContext;

/**
 * A native SonicQL client.
 *
 * <p>It speaks SonicQL and the tagged value encoding directly. It has no SQL
 * parser, no SQLState, and no JDBC compatibility layer. The client is
 * thread-safe: one instance owns one HTTP connection pool, a bounded number of
 * in-flight statements, and a query-id space that lets any thread cancel a
 * statement by the identifier chosen before the request was sent.
 */
public final class SonicClient implements AutoCloseable {
    private final URI endpoint;
    private final Supplier<String> token;
    private final HttpClient http;
    private final ExecutorService executor;
    private final Semaphore permits;
    private final AtomicLong nextQueryId;
    private final AtomicLong nextRequestId = new AtomicLong(1);
    private final Duration requestTimeout;
    private final long maxResponseBytes;
    private final String userAgent;
    private final int retries;
    private final SonicMetrics metrics = new SonicMetrics();
    private volatile boolean closed;

    private SonicClient(Builder builder) {
        if (builder.endpoint == null) {
            throw config("an endpoint is required");
        }
        URI raw = builder.endpoint;
        String scheme = raw.getScheme() == null ? "" : raw.getScheme().toLowerCase(Locale.ROOT);
        boolean https = "https".equals(scheme);
        if (!https && !"http".equals(scheme)) {
            throw config("the endpoint must use https, or http on a loopback host");
        }
        String host = raw.getHost();
        if (host == null || host.isBlank()) {
            throw config("the endpoint has no host");
        }
        if (raw.getUserInfo() != null || raw.getQuery() != null || raw.getFragment() != null) {
            throw config("the endpoint must not carry credentials, a query, or a fragment");
        }
        String path = raw.getPath();
        if (path != null && !path.isEmpty() && !"/".equals(path)) {
            throw config("the endpoint must not carry a path; the client appends /v1/...");
        }
        if (!https && !builder.allowPlaintext) {
            throw config("plaintext requires allowPlaintext(true) and a loopback host");
        }
        if (!https && !isLoopback(host)) {
            throw config("plaintext is only allowed on a loopback host");
        }
        int port = raw.getPort() == -1 ? 8080 : raw.getPort();
        if (port < 1 || port > 65535) {
            throw config("the endpoint port is out of range");
        }
        String bareHost = host.startsWith("[") && host.endsWith("]")
                ? host.substring(1, host.length() - 1)
                : host;
        try {
            this.endpoint = new URI(scheme, null, bareHost, port, null, null, null);
        } catch (URISyntaxException error) {
            throw config("the endpoint is not a valid URI");
        }
        if (builder.token == null) {
            throw config("a token or token supplier is required");
        }
        this.token = builder.token;
        if (builder.ca != null && builder.sslContext != null) {
            throw config("set ca or sslContext, not both");
        }
        if (builder.ca != null && !Files.isReadable(builder.ca)) {
            throw config("the CA file is not readable: " + builder.ca);
        }
        if (builder.maxConcurrency < 1 || builder.maxConcurrency > 1024) {
            throw config("maxConcurrency must be between 1 and 1024");
        }
        if (builder.maxResponseBytes < 1 || builder.maxResponseBytes > 1024L * 1024 * 1024) {
            throw config("maxResponseBytes must be between 1 and 1073741824");
        }
        if (builder.connectTimeout.isNegative() || builder.connectTimeout.isZero()) {
            throw config("connectTimeout must be positive");
        }
        if (builder.requestTimeout.isNegative() || builder.requestTimeout.isZero()) {
            throw config("requestTimeout must be positive");
        }
        if (builder.retries < 0 || builder.retries > 10) {
            throw config("retries must be between 0 and 10");
        }
        this.requestTimeout = builder.requestTimeout;
        this.maxResponseBytes = builder.maxResponseBytes;
        this.userAgent = builder.userAgent;
        this.retries = builder.retries;
        this.executor = Executors.newFixedThreadPool(builder.maxConcurrency, runnable -> {
            Thread thread = new Thread(runnable, "sonicdb-client");
            thread.setDaemon(true);
            return thread;
        });
        HttpClient.Builder clientBuilder = HttpClient.newBuilder()
                .connectTimeout(builder.connectTimeout)
                .followRedirects(HttpClient.Redirect.NEVER)
                .version(HttpClient.Version.HTTP_1_1)
                .executor(executor);
        if (builder.sslContext != null) {
            clientBuilder.sslContext(builder.sslContext);
        } else if (builder.ca != null) {
            try {
                clientBuilder.sslContext(Tls.fromCa(builder.ca));
            } catch (Exception error) {
                throw config("the CA file cannot be used: " + error.getMessage());
            }
        }
        this.http = clientBuilder.build();
        this.permits = new Semaphore(builder.maxConcurrency);
        long seed = new SecureRandom().nextLong() & Long.MAX_VALUE;
        this.nextQueryId = new AtomicLong(seed == 0 ? 1 : seed);
    }

    public static Builder builder() {
        return new Builder();
    }

    /** Run a read statement and materialize its rows. Transient transport failures are retried. */
    public SonicResult query(String sonicql, SonicValue... parameters) {
        return submit(sonicql, parameters == null ? List.of() : List.of(parameters), true).get();
    }

    public SonicResult query(String sonicql, List<SonicValue> parameters) {
        return submit(sonicql, parameters, true).get();
    }

    /**
     * Start a statement and return its handle. This path never retries, because
     * the statement may be a write; use {@link #query} for reads that may be
     * retried, and {@link #execute} for writes.
     */
    public SonicQuery submit(String sonicql, SonicValue... parameters) {
        return submit(sonicql, parameters == null ? List.of() : List.of(parameters), false);
    }

    public SonicQuery submit(String sonicql, List<SonicValue> parameters) {
        return submit(sonicql, parameters, false);
    }

    private SonicQuery submit(
            String sonicql, List<SonicValue> parameters, boolean retryTransport) {
        requireOpen();
        requireSql(sonicql);
        List<SonicValue> values = parameters == null ? List.of() : List.copyOf(parameters);
        return submitEncoded(
                "/v1/query",
                id -> SonicJson.request(sonicql, values, id),
                retryTransport);
    }

    private SonicQuery submitEncoded(
            String path, BodyEncoder encoder, boolean retryTransport) {
        requireOpen();
        String bearer = tokenValue();
        String requestId = nextRequestId();
        long firstId = nextId();
        acquire();
        long started = metrics.started();
        CompletableFuture<SonicResult> future = new CompletableFuture<>();
        SonicQuery handle = new SonicQuery(firstId, future, this);
        future.whenComplete((result, error) -> {
            metrics.finished(started, error != null);
            permits.release();
        });
        attempt(
                handle,
                path,
                encoder,
                requestId,
                bearer,
                retryTransport ? retries : 0,
                0);
        return handle;
    }

    private void attempt(
            SonicQuery handle,
            String path,
            BodyEncoder encoder,
            String requestId,
            String bearer,
            int remaining,
            int attempt) {
        long id = nextId();
        handle.setId(id);
        if (closed) {
            handle.future()
                    .completeExceptionally(new SonicException(
                            "the client is closed", "client_closed", 0, requestId, id, null));
            return;
        }
        HttpRequest request;
        try {
            byte[] body = encoder.encode(id);
            request = base(path, requestId, bearer)
                    .header("Content-Type", "application/json")
                    .timeout(requestTimeout)
                    .POST(HttpRequest.BodyPublishers.ofByteArray(body))
                    .build();
        } catch (IOException | RuntimeException error) {
            handle.future()
                    .completeExceptionally(new SonicException(
                            "the request cannot be encoded: " + error.getMessage(),
                            "client_request",
                            0,
                            requestId,
                            id,
                            error));
            return;
        }
        try {
            http.sendAsync(request, HttpResponse.BodyHandlers.ofInputStream())
                    .thenApply(response -> resultOf(response, id, requestId))
                    .whenComplete((result, error) -> {
                        if (error == null) {
                            handle.future().complete(result);
                            return;
                        }
                        Throwable cause = unwrap(error);
                        if (remaining > 0 && retryable(cause)) {
                            metrics.retry();
                            try {
                                CompletableFuture.delayedExecutor(
                                                retryDelay(attempt), TimeUnit.MILLISECONDS)
                                        .execute(() -> attempt(
                                                handle,
                                                path,
                                                encoder,
                                                requestId,
                                                bearer,
                                                remaining - 1,
                                                attempt + 1));
                            } catch (RuntimeException scheduling) {
                                handle.future()
                                        .completeExceptionally(
                                                asFailure(scheduling, id, requestId));
                            }
                            return;
                        }
                        handle.future().completeExceptionally(asFailure(cause, id, requestId));
                    });
        } catch (RuntimeException error) {
            handle.future().completeExceptionally(asFailure(error, id, requestId));
        }
    }

    @FunctionalInterface
    private interface BodyEncoder {
        byte[] encode(long queryId) throws IOException;
    }

    private static Throwable unwrap(Throwable error) {
        Throwable cause = error;
        while ((cause instanceof CompletionException || cause instanceof ExecutionException)
                && cause.getCause() != null) {
            cause = cause.getCause();
        }
        return cause;
    }

    private static boolean retryable(Throwable cause) {
        if (cause instanceof SonicException sonic) {
            return (sonic.isRetryable()
                            && !"statement_expired".equals(sonic.code())
                            && !"statement_not_found".equals(sonic.code()))
                    || "client_protocol_error".equals(sonic.code());
        }
        for (Throwable current = cause; current != null; current = current.getCause()) {
            if (current instanceof IOException) {
                return true;
            }
        }
        return false;
    }

    private static SonicException asFailure(Throwable cause, long id, String requestId) {
        if (cause instanceof SonicException sonic) {
            return sonic;
        }
        return new SonicException(
                cause.getMessage() == null ? "the request failed" : cause.getMessage(),
                "client_transport",
                0,
                requestId,
                id,
                cause);
    }

    private static long retryDelay(int attempt) {
        long base = Math.min(200L, 25L << Math.min(attempt, 3));
        return base + ThreadLocalRandom.current().nextLong(0, 26);
    }

    /** Run a write and return its outcome. Writes are never retried. */
    public SonicSummary execute(String sonicql, SonicValue... parameters) {
        SonicResult result = submit(
                        sonicql,
                        parameters == null ? List.of() : List.of(parameters),
                        false)
                .get();
        return new SonicSummary(
                result.queryId(),
                result.affected(),
                result.message(),
                result.elapsedMillis(),
                result.requestId());
    }

    /**
     * Analyze a SonicQL statement once and hold it in the server's bounded
     * prepared cache.
     */
    public SonicPreparedStatement prepare(String sonicql) {
        requireOpen();
        requireSql(sonicql);
        String bearer = tokenValue();
        String requestId = nextRequestId();
        long started = metrics.started();
        boolean ok = false;
        try {
            byte[] body = SonicJson.prepareRequest(sonicql);
            HttpRequest request = base("/v1/prepare", requestId, bearer)
                    .header("Content-Type", "application/json")
                    .timeout(requestTimeout)
                    .POST(HttpRequest.BodyPublishers.ofByteArray(body))
                    .build();
            HttpResponse<InputStream> response = send(request);
            if (response.statusCode() >= 400) {
                throw errorOf(response, null, requestId);
            }
            try (InputStream input = response.body()) {
                SonicJson.PreparedInfo info =
                        SonicJson.parsePrepared(input, maxResponseBytes);
                ok = true;
                return new SonicPreparedStatement(
                        this, info.statementId(), info.readOnly(), sonicql);
            }
        } catch (SonicException error) {
            throw error;
        } catch (IOException error) {
            throw new SonicException(
                    "the prepared statement cannot be created: " + error.getMessage(),
                    "client_protocol_error",
                    0,
                    requestId,
                    null,
                    error);
        } finally {
            metrics.finished(started, !ok);
        }
    }

    /** Execute a prepared statement. Read-only handles may retry transports. */
    SonicResult executePrepared(
            long statementId, List<SonicValue> parameters, boolean retryTransport) {
        List<SonicValue> values = parameters == null ? List.of() : List.copyOf(parameters);
        return submitEncoded(
                        "/v1/execute",
                        id -> SonicJson.executeRequest(statementId, values, id),
                        retryTransport)
                .get();
    }

    /** Close a prepared statement. A missing statement is already closed. */
    void closePrepared(long statementId) {
        if (closed) {
            return;
        }
        String bearer = tokenValue();
        String requestId = nextRequestId();
        long started = metrics.started();
        boolean ok = false;
        try {
            HttpRequest request = base(
                            "/v1/prepared/" + statementId, requestId, bearer)
                    .method("DELETE", HttpRequest.BodyPublishers.noBody())
                    .timeout(requestTimeout)
                    .build();
            HttpResponse<InputStream> response = send(request);
            if (response.statusCode() >= 400 && response.statusCode() != 404) {
                throw errorOf(response, null, requestId);
            }
            try (InputStream body = response.body()) {
                body.transferTo(OutputStream.nullOutputStream());
            }
            ok = true;
        } catch (IOException error) {
            throw new SonicException(
                    "the prepared statement cannot be closed: " + error.getMessage(),
                    "client_transport",
                    0,
                    requestId,
                    null,
                    error);
        } finally {
            metrics.finished(started, !ok);
        }
    }

    /** Stream rows to a consumer without storing them. The id is client-chosen. */
    public SonicSummary stream(
            String sonicql, Consumer<SonicRow> consumer, SonicValue... parameters) {
        return stream(nextId(), sonicql, consumer, parameters);
    }

    /**
     * Stream rows under a caller-chosen id, so another thread can cancel the
     * statement while this call consumes it.
     */
    public SonicSummary stream(
            long queryId, String sonicql, Consumer<SonicRow> consumer, SonicValue... parameters) {
        requireOpen();
        requireSql(sonicql);
        Objects.requireNonNull(consumer, "a row consumer is required");
        String bearer = tokenValue();
        String requestId = nextRequestId();
        if (queryId <= 0) {
            throw config("the query id must be positive");
        }
        acquire();
        long started = metrics.started();
        boolean ok = false;
        try {
            byte[] body = SonicJson.request(
                    sonicql, parameters == null ? List.of() : List.of(parameters), queryId);
            HttpRequest request = base("/v1/query", requestId, bearer)
                    .header("Content-Type", "application/json")
                    .timeout(requestTimeout)
                    .POST(HttpRequest.BodyPublishers.ofByteArray(body))
                    .build();
            HttpResponse<InputStream> response = send(request);
            if (response.statusCode() >= 400) {
                throw errorOf(response, queryId, requestId);
            }
            try (InputStream input = response.body()) {
                SonicJson.Parsed parsed =
                        SonicJson.parse(input, maxResponseBytes, consumer::accept);
                ok = true;
                return new SonicSummary(
                        parsed.queryId(),
                        parsed.affected(),
                        parsed.message(),
                        parsed.elapsedMillis(),
                        requestId);
            } catch (SonicJson.TooLargeException error) {
                throw new SonicException(
                        error.getMessage(), "client_response_too_large", 0, requestId, queryId, error);
            } catch (IOException error) {
                throw new SonicException(
                        "the response cannot be decoded: " + error.getMessage(),
                        "client_protocol_error",
                        response.statusCode(),
                        requestId,
                        queryId,
                        error);
            }
        } catch (IOException error) {
            throw new SonicException(
                    "the request cannot be encoded: " + error.getMessage(),
                    "client_request",
                    0,
                    requestId,
                    queryId,
                    error);
        } finally {
            metrics.finished(started, !ok);
            permits.release();
        }
    }

    public SonicCatalog catalog() {
        requireOpen();
        String bearer = tokenValue();
        String requestId = nextRequestId();
        acquire();
        try {
            HttpRequest request = base("/v1/catalog", requestId, bearer)
                    .timeout(requestTimeout)
                    .GET()
                    .build();
            HttpResponse<InputStream> response = send(request);
            if (response.statusCode() >= 400) {
                throw errorOf(response, null, requestId);
            }
            try (InputStream input = response.body()) {
                return SonicJson.catalog(input, maxResponseBytes);
            } catch (SonicJson.TooLargeException error) {
                throw new SonicException(
                        error.getMessage(), "client_response_too_large", 0, requestId, null, error);
            } catch (IOException error) {
                throw new SonicException(
                        "the catalog cannot be decoded: " + error.getMessage(),
                        "client_protocol_error",
                        response.statusCode(),
                        requestId,
                        null,
                        error);
            }
        } finally {
            permits.release();
        }
    }

    /** A point-in-time view of the client's requests, failures, and latency. */
    public SonicMetrics.Snapshot metrics() {
        return metrics.snapshot();
    }

    /** Health is not gated by the query semaphore, so a saturated client can still be checked. */
    public SonicHealth health() {
        requireOpen();
        String bearer = tokenValue();
        String requestId = nextRequestId();
        HttpRequest request = base("/v1/health", requestId, bearer)
                .timeout(Duration.ofSeconds(5))
                .GET()
                .build();
        HttpResponse<InputStream> response = send(request);
        int status = response.statusCode();
        if (status != 200 && status != 503) {
            throw errorOf(response, null, requestId);
        }
        try (InputStream input = response.body()) {
            return SonicJson.health(input, maxResponseBytes);
        } catch (IOException error) {
            throw new SonicException(
                    "health cannot be decoded: " + error.getMessage(),
                    "client_protocol_error",
                    status,
                    requestId,
                    null,
                    error);
        }
    }

    /** Ask the server to stop a statement. Returns whether it was still running. */
    public boolean cancel(long queryId) {
        requireOpen();
        String bearer = tokenValue();
        String requestId = nextRequestId();
        HttpRequest request = base("/v1/cancel/" + queryId, requestId, bearer)
                .timeout(Duration.ofSeconds(5))
                .POST(HttpRequest.BodyPublishers.noBody())
                .build();
        HttpResponse<InputStream> response = send(request);
        int status = response.statusCode();
        if (status == 404) {
            closeQuietly(response.body());
            return false;
        }
        if (status >= 400) {
            throw errorOf(response, queryId, requestId);
        }
        closeQuietly(response.body());
        return true;
    }

    /** The raw JSON response, for callers that want their own decoder. */
    public String rawQuery(String sonicql, SonicValue... parameters) {
        requireOpen();
        requireSql(sonicql);
        String bearer = tokenValue();
        long id = nextId();
        String requestId = nextRequestId();
        acquire();
        long started = metrics.started();
        boolean ok = false;
        try {
            byte[] body = SonicJson.request(
                    sonicql, parameters == null ? List.of() : List.of(parameters), id);
            HttpRequest request = base("/v1/query", requestId, bearer)
                    .header("Content-Type", "application/json")
                    .timeout(requestTimeout)
                    .POST(HttpRequest.BodyPublishers.ofByteArray(body))
                    .build();
            HttpResponse<InputStream> response = send(request);
            if (response.statusCode() >= 400) {
                throw errorOf(response, id, requestId);
            }
            try (InputStream input = response.body()) {
                String raw = SonicJson.readRaw(input, maxResponseBytes);
                ok = true;
                return raw;
            } catch (SonicJson.TooLargeException error) {
                throw new SonicException(
                        error.getMessage(), "client_response_too_large", 0, requestId, id, error);
            } catch (IOException error) {
                throw new SonicException(
                        "the response cannot be read: " + error.getMessage(),
                        "client_protocol_error",
                        response.statusCode(),
                        requestId,
                        id,
                        error);
            }
        } catch (IOException error) {
            throw new SonicException(
                    "the request cannot be encoded: " + error.getMessage(),
                    "client_request",
                    0,
                    requestId,
                    id,
                    error);
        } finally {
            metrics.finished(started, !ok);
            permits.release();
        }
    }

    private SonicResult resultOf(
            HttpResponse<InputStream> response, long expectedId, String requestId) {
        if (response.statusCode() >= 400) {
            throw errorOf(response, expectedId, requestId);
        }
        try (InputStream input = response.body()) {
            SonicJson.Parsed parsed = SonicJson.parse(input, maxResponseBytes, null);
            if (parsed.queryId() != expectedId) {
                throw new SonicException(
                        "the server returned a different query_id",
                        "client_protocol_error",
                        response.statusCode(),
                        requestId,
                        expectedId,
                        null);
            }
            return new SonicResult(
                    parsed.queryId(),
                    parsed.columns(),
                    parsed.rows(),
                    parsed.affected(),
                    parsed.message(),
                    parsed.elapsedMillis(),
                    requestId);
        } catch (SonicJson.TooLargeException error) {
            throw new SonicException(
                    error.getMessage(), "client_response_too_large", 0, requestId, expectedId, error);
        } catch (IOException error) {
            throw new SonicException(
                    "the response cannot be decoded: " + error.getMessage(),
                    "client_protocol_error",
                    response.statusCode(),
                    requestId,
                    expectedId,
                    error);
        }
    }

    private SonicException errorOf(
            HttpResponse<InputStream> response, Long queryId, String requestId) {
        int status = response.statusCode();
        try (InputStream input = response.body()) {
            SonicJson.ErrorInfo info =
                    SonicJson.error(input, Math.min(maxResponseBytes, 64 * 1024), requestId);
            return new SonicException(
                    info.message(),
                    info.code(),
                    status,
                    info.requestId() == null ? requestId : info.requestId(),
                    info.queryId() == null ? queryId : info.queryId(),
                    null);
        } catch (IOException error) {
            return new SonicException(
                    "the error body cannot be read", "client_protocol_error", status, requestId, queryId, error);
        }
    }

    private HttpResponse<InputStream> send(HttpRequest request) {
        try {
            return http.send(request, HttpResponse.BodyHandlers.ofInputStream());
        } catch (HttpTimeoutException error) {
            throw new SonicException(
                    "the request timed out", "client_timeout", 0, null, null, error);
        } catch (IOException error) {
            throw new SonicException(
                    "the request failed: " + error.getMessage(), "client_transport", 0, null, null, error);
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new SonicException(
                    "the request was interrupted", "client_interrupted", 0, null, null, error);
        }
    }

    private HttpRequest.Builder base(String path, String requestId, String bearer) {
        return HttpRequest.newBuilder(endpoint.resolve(path))
                .header("Authorization", "Bearer " + bearer)
                .header("Accept", "application/json")
                .header("User-Agent", userAgent)
                .header("X-Request-Id", requestId);
    }

    private void acquire() {
        try {
            permits.acquire();
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new SonicException(
                    "interrupted while waiting for a connection slot",
                    "client_interrupted",
                    0,
                    null,
                    null,
                    error);
        }
    }

    private long nextId() {
        long id = nextQueryId.getAndIncrement();
        if (id <= 0) {
            throw config("the query identifier space is exhausted");
        }
        return id;
    }

    private String nextRequestId() {
        return "req-" + Long.toHexString(nextRequestId.getAndIncrement());
    }

    private String tokenValue() {
        String value;
        try {
            value = token.get();
        } catch (RuntimeException error) {
            throw new SonicException(
                    "the token provider failed", "client_config", 0, null, null, error);
        }
        if (value == null || value.isEmpty()) {
            throw new SonicException(
                    "the token provider returned an empty token", "client_config", 0, null, null, null);
        }
        return value;
    }

    private void requireOpen() {
        if (closed) {
            throw new SonicException("the client is closed", "client_closed", 0, null, null, null);
        }
    }

    private static void requireSql(String sonicql) {
        if (sonicql == null || sonicql.isBlank()) {
            throw config("the SonicQL statement is empty");
        }
        if (sonicql.length() > 1024 * 1024) {
            throw config("the SonicQL statement exceeds one mebibyte");
        }
    }

    private static void closeQuietly(InputStream input) {
        try {
            input.close();
        } catch (IOException ignored) {
            // The socket is already closing.
        }
    }

    private static SonicException config(String message) {
        return new SonicException(message, "client_config", 0, null, null, null);
    }

    private static boolean isLoopback(String host) {
        return "localhost".equalsIgnoreCase(host)
                || "127.0.0.1".equals(host)
                || "::1".equals(host)
                || "[::1]".equals(host)
                || "0:0:0:0:0:0:0:1".equals(host);
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        http.shutdownNow();
        try {
            http.awaitTermination(Duration.ofSeconds(5));
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
        } finally {
            executor.shutdownNow();
        }
    }

    @Override
    public String toString() {
        return "SonicClient(endpoint=" + endpoint + ", closed=" + closed + ")";
    }

    /** Builder for {@link SonicClient}. */
    public static final class Builder {
        private URI endpoint;
        private Supplier<String> token;
        private Path ca;
        private SSLContext sslContext;
        private Duration connectTimeout = Duration.ofSeconds(5);
        private Duration requestTimeout = Duration.ofSeconds(30);
        private int maxConcurrency = 8;
        private int retries = 2;
        private long maxResponseBytes = 64L * 1024 * 1024;
        private boolean allowPlaintext;
        private String userAgent = "sonicdb-java/0.1.0";

        private Builder() {}

        public Builder endpoint(String url) {
            try {
                this.endpoint = URI.create(Objects.requireNonNull(url, "an endpoint is required"));
            } catch (IllegalArgumentException error) {
                throw config("the endpoint is not a valid URI: " + url);
            }
            return this;
        }

        public Builder endpoint(URI endpoint) {
            this.endpoint = Objects.requireNonNull(endpoint, "an endpoint is required");
            return this;
        }

        public Builder token(String token) {
            if (token == null || token.isEmpty()) {
                throw config("the token is empty");
            }
            this.token = () -> token;
            return this;
        }

        public Builder token(Supplier<String> token) {
            this.token = Objects.requireNonNull(token, "a token supplier is required");
            return this;
        }

        public Builder tokenFromEnv(String variable) {
            Objects.requireNonNull(variable, "an environment variable is required");
            this.token = () -> System.getenv(variable);
            return this;
        }

        public Builder ca(Path ca) {
            this.ca = ca;
            return this;
        }

        /** A caller-built context, for mutual TLS or a custom trust store. */
        public Builder sslContext(SSLContext sslContext) {
            this.sslContext = sslContext;
            return this;
        }

        public Builder connectTimeout(Duration timeout) {
            this.connectTimeout = Objects.requireNonNull(timeout, "a timeout is required");
            return this;
        }

        public Builder requestTimeout(Duration timeout) {
            this.requestTimeout = Objects.requireNonNull(timeout, "a timeout is required");
            return this;
        }

        public Builder maxConcurrency(int connections) {
            this.maxConcurrency = connections;
            return this;
        }

        /** Transport retries for reads; writes are never retried. */
        public Builder retries(int attempts) {
            this.retries = attempts;
            return this;
        }

        public Builder maxResponseBytes(long bytes) {
            this.maxResponseBytes = bytes;
            return this;
        }

        public Builder allowPlaintext(boolean allow) {
            this.allowPlaintext = allow;
            return this;
        }

        public Builder userAgent(String userAgent) {
            this.userAgent = Objects.requireNonNull(userAgent, "a user agent is required");
            return this;
        }

        public SonicClient build() {
            return new SonicClient(this);
        }
    }
}
