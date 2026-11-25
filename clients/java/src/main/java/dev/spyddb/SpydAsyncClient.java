package dev.spyddb;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Asynchronous SpydWire ({@code SPD2}) client backed by Java 21 virtual threads and unpinned
 * {@link SpydWireClient} pooling.
 */
public final class SpydAsyncClient implements AutoCloseable {
    private final SpydWireClient client;
    private final Executor executor;
    private final ExecutorService ownedExecutor;
    private final boolean ownsClient;
    private final AtomicBoolean closed = new AtomicBoolean();

    private SpydAsyncClient(
            SpydWireClient client,
            Executor customExecutor,
            boolean ownsClient) {
        this.client = Objects.requireNonNull(client, "client");
        this.ownsClient = ownsClient;
        if (customExecutor != null) {
            this.executor = customExecutor;
            this.ownedExecutor = null;
        } else {
            this.ownedExecutor =
                    Executors.newThreadPerTaskExecutor(
                            Thread.ofVirtual().name("spyddb-async-", 0).factory());
            this.executor = this.ownedExecutor;
        }
    }

    public static Builder builder() {
        return new Builder();
    }

    /** Create an async client from a {@code spydwire://} or {@code spyddb://} URI. */
    public static SpydAsyncClient connect(String uri) {
        return new Builder(SpydWireClient.parseUri(uri)).build();
    }

    /** Wrap an existing {@link SpydWireClient} without taking ownership of its lifecycle. */
    public static SpydAsyncClient wrap(SpydWireClient client) {
        return new SpydAsyncClient(client, null, false);
    }

    /** Wrap an existing {@link SpydWireClient} with a caller-supplied {@link Executor}. */
    public static SpydAsyncClient wrap(SpydWireClient client, Executor executor) {
        return new SpydAsyncClient(client, Objects.requireNonNull(executor, "executor"), false);
    }

    public SpydWireClient syncClient() {
        return client;
    }

    public SpydMetrics.Snapshot metrics() {
        return client.metrics();
    }

    public int openConnectionCount() {
        return client.openConnectionCount();
    }

    public int idleConnectionCount() {
        return client.idleConnectionCount();
    }

    public CompletableFuture<Void> ping() {
        return runAsync(client::ping);
    }

    public CompletableFuture<SpydResult> query(String spydql, SpydValue... parameters) {
        List<SpydValue> params = parameters == null ? List.of() : List.of(parameters);
        return query(spydql, params);
    }

    public CompletableFuture<SpydResult> query(String spydql, List<SpydValue> parameters) {
        return supplyAsync(() -> client.query(spydql, parameters));
    }

    public CompletableFuture<SpydSummary> execute(String spydql, SpydValue... parameters) {
        List<SpydValue> params = parameters == null ? List.of() : List.of(parameters);
        return execute(spydql, params);
    }

    public CompletableFuture<SpydSummary> execute(String spydql, List<SpydValue> parameters) {
        return supplyAsync(() -> client.execute(spydql, parameters));
    }

    public CompletableFuture<Boolean> cancel(long queryId) {
        return supplyAsync(() -> client.cancel(queryId));
    }

    public CompletableFuture<AsyncPreparedHandle> prepare(String spydql) {
        return supplyAsync(() -> new AsyncPreparedHandle(client.prepare(spydql), this));
    }

    public CompletableFuture<AsyncTransactionHandle> beginTransaction() {
        return supplyAsync(() -> new AsyncTransactionHandle(client.beginTransaction(), this));
    }

    /**
     * Execute an async block inside a dedicated server transaction, committing automatically when
     * the returned future succeeds or rolling back on failure or exception.
     */
    public <T> CompletableFuture<T> inTransaction(
            Function<AsyncTransactionHandle, CompletableFuture<T>> fn) {
        Objects.requireNonNull(fn, "fn");
        return beginTransaction().thenCompose(tx -> {
            CompletableFuture<T> body;
            try {
                body = Objects.requireNonNull(fn.apply(tx), "transaction future");
            } catch (Throwable error) {
                return tx.rollback()
                        .handle((ignored, rbErr) -> {
                            if (rbErr != null) {
                                error.addSuppressed(rbErr);
                            }
                            throw wrapCompletion(error);
                        });
            }
            return body.handle((value, err) -> new Outcome<>(value, err))
                    .thenCompose(outcome -> {
                        if (outcome.error == null) {
                            return tx.commit().thenApply(ignored -> outcome.value);
                        }
                        return tx.rollback()
                                .handle((ignored, rbErr) -> {
                                    if (rbErr != null) {
                                        outcome.error.addSuppressed(rbErr);
                                    }
                                    throw wrapCompletion(outcome.error);
                                });
                    });
        });
    }

    <T> CompletableFuture<T> supplyAsync(Supplier<T> supplier) {
        return CompletableFuture.supplyAsync(supplier, executor);
    }

    CompletableFuture<Void> runAsync(Runnable action) {
        return CompletableFuture.runAsync(action, executor);
    }

    private static CompletionException wrapCompletion(Throwable error) {
        return error instanceof CompletionException ce ? ce : new CompletionException(error);
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        try {
            if (ownsClient) {
                client.close();
            }
        } finally {
            if (ownedExecutor != null) {
                ownedExecutor.close();
            }
        }
    }

    private record Outcome<T>(T value, Throwable error) {}

    /** Async wrapper around {@link SpydWireClient.PreparedHandle}. */
    public static final class AsyncPreparedHandle implements AutoCloseable {
        private final SpydWireClient.PreparedHandle delegate;
        private final SpydAsyncClient async;

        AsyncPreparedHandle(SpydWireClient.PreparedHandle delegate, SpydAsyncClient async) {
            this.delegate = delegate;
            this.async = async;
        }

        public long id() {
            return delegate.id();
        }

        public boolean readOnly() {
            return delegate.readOnly();
        }

        public List<SpydColumn> columns() {
            return delegate.columns();
        }

        public String sql() {
            return delegate.sql();
        }

        public CompletableFuture<SpydResult> query(SpydValue... parameters) {
            List<SpydValue> params = parameters == null ? List.of() : List.of(parameters);
            return query(params);
        }

        public CompletableFuture<SpydResult> query(List<SpydValue> parameters) {
            return async.supplyAsync(() -> delegate.query(parameters));
        }

        public CompletableFuture<SpydSummary> execute(SpydValue... parameters) {
            List<SpydValue> params = parameters == null ? List.of() : List.of(parameters);
            return execute(params);
        }

        public CompletableFuture<SpydSummary> execute(List<SpydValue> parameters) {
            return async.supplyAsync(() -> delegate.execute(parameters));
        }

        public CompletableFuture<Void> closeAsync() {
            return async.runAsync(delegate::close);
        }

        @Override
        public void close() {
            delegate.close();
        }
    }

    /** Async wrapper around an active {@link SpydWireClient.TransactionHandle}. */
    public static final class AsyncTransactionHandle implements AutoCloseable {
        private final SpydWireClient.TransactionHandle delegate;
        private final SpydAsyncClient async;

        AsyncTransactionHandle(SpydWireClient.TransactionHandle delegate, SpydAsyncClient async) {
            this.delegate = delegate;
            this.async = async;
        }

        public SpydWireClient.TransactionHandle syncHandle() {
            return delegate;
        }

        public boolean isActive() {
            return delegate.isActive();
        }

        public CompletableFuture<SpydResult> query(String spydql, SpydValue... parameters) {
            List<SpydValue> params = parameters == null ? List.of() : List.of(parameters);
            return query(spydql, params);
        }

        public CompletableFuture<SpydResult> query(String spydql, List<SpydValue> parameters) {
            return async.supplyAsync(() -> delegate.query(spydql, parameters));
        }

        public CompletableFuture<SpydSummary> execute(String spydql, SpydValue... parameters) {
            List<SpydValue> params = parameters == null ? List.of() : List.of(parameters);
            return execute(spydql, params);
        }

        public CompletableFuture<SpydSummary> execute(String spydql, List<SpydValue> parameters) {
            return async.supplyAsync(() -> delegate.execute(spydql, parameters));
        }

        public CompletableFuture<Long> prepare(String spydql) {
            return async.supplyAsync(() -> delegate.prepare(spydql));
        }

        public CompletableFuture<SpydResult> executePrepared(
                long statementId, SpydValue... parameters) {
            List<SpydValue> params = parameters == null ? List.of() : List.of(parameters);
            return executePrepared(statementId, params);
        }

        public CompletableFuture<SpydResult> executePrepared(
                long statementId, List<SpydValue> parameters) {
            return async.supplyAsync(() -> delegate.executePrepared(statementId, parameters));
        }

        public CompletableFuture<Boolean> closePrepared(long statementId) {
            return async.supplyAsync(() -> delegate.closePrepared(statementId));
        }

        public CompletableFuture<Void> commit() {
            return async.runAsync(delegate::commit);
        }

        public CompletableFuture<Void> rollback() {
            return async.runAsync(delegate::rollback);
        }

        public CompletableFuture<Void> closeAsync() {
            return async.runAsync(delegate::close);
        }

        @Override
        public void close() {
            delegate.close();
        }
    }

    public static final class Builder {
        private final SpydWireClient.Builder wireBuilder;
        private Executor executor;

        public Builder() {
            this.wireBuilder = SpydWireClient.builder();
        }

        private Builder(SpydWireClient.Builder wireBuilder) {
            this.wireBuilder = wireBuilder;
        }

        public Builder host(String host) {
            wireBuilder.host(host);
            return this;
        }

        public Builder port(int port) {
            wireBuilder.port(port);
            return this;
        }

        public Builder token(String token) {
            wireBuilder.token(token);
            return this;
        }

        public Builder tokenFromEnv(String envName) {
            wireBuilder.tokenFromEnv(envName);
            return this;
        }

        public Builder user(String user) {
            wireBuilder.user(user);
            return this;
        }

        public Builder password(String password) {
            wireBuilder.password(password);
            return this;
        }

        public Builder database(String database) {
            wireBuilder.database(database);
            return this;
        }

        public Builder tls(boolean useTls) {
            wireBuilder.tls(useTls);
            return this;
        }

        public Builder ca(Path caCert) {
            wireBuilder.ca(caCert);
            return this;
        }

        public Builder serverName(String serverName) {
            wireBuilder.serverName(serverName);
            return this;
        }

        public Builder connectTimeout(Duration connectTimeout) {
            wireBuilder.connectTimeout(connectTimeout);
            return this;
        }

        public Builder requestTimeout(Duration requestTimeout) {
            wireBuilder.requestTimeout(requestTimeout);
            return this;
        }

        public Builder acquireTimeout(Duration acquireTimeout) {
            wireBuilder.acquireTimeout(acquireTimeout);
            return this;
        }

        public Builder maxFrameBytes(int maxFrameBytes) {
            wireBuilder.maxFrameBytes(maxFrameBytes);
            return this;
        }

        public Builder maxPoolSize(int maxPoolSize) {
            wireBuilder.maxPoolSize(maxPoolSize);
            return this;
        }

        public Builder maxIdleSize(int maxIdleSize) {
            wireBuilder.maxIdleSize(maxIdleSize);
            return this;
        }

        public Builder executor(Executor executor) {
            this.executor = Objects.requireNonNull(executor, "executor");
            return this;
        }

        public SpydAsyncClient build() {
            return new SpydAsyncClient(wireBuilder.build(), executor, true);
        }
    }
}
