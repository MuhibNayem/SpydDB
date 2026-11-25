package dev.spyddb.orm;

import dev.spyddb.SpydAsyncClient;
import dev.spyddb.SpydException;
import dev.spyddb.SpydResult;
import dev.spyddb.SpydRow;
import dev.spyddb.SpydValue;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Asynchronous typed prepared SpydWire {@code SPD2} query handle with transparent DDL auto-reprepare.
 */
public final class AsyncPreparedEntityQuery<T> implements AutoCloseable {
    private final EntityMetadata<T> metadata;
    private final String sql;
    private final SpydAsyncClient.AsyncPreparedHandle poolHandle;
    private final SpydAsyncClient.AsyncTransactionHandle txHandle;
    private volatile long txStatementId;
    private final AtomicBoolean closed = new AtomicBoolean();

    AsyncPreparedEntityQuery(
            EntityMetadata<T> metadata, SpydAsyncClient.AsyncPreparedHandle poolHandle) {
        this.metadata = Objects.requireNonNull(metadata, "metadata");
        this.poolHandle = Objects.requireNonNull(poolHandle, "poolHandle");
        this.sql = poolHandle.sql();
        this.txHandle = null;
    }

    AsyncPreparedEntityQuery(
            EntityMetadata<T> metadata,
            SpydAsyncClient.AsyncTransactionHandle txHandle,
            String sql,
            long statementId) {
        this.metadata = Objects.requireNonNull(metadata, "metadata");
        this.txHandle = Objects.requireNonNull(txHandle, "txHandle");
        this.sql = Objects.requireNonNull(sql, "sql");
        this.poolHandle = null;
        this.txStatementId = statementId;
    }

    public String sql() {
        return sql;
    }

    public long id() {
        return poolHandle != null ? poolHandle.id() : txStatementId;
    }

    public CompletableFuture<List<T>> query(Object... parameters) {
        List<SpydValue> encoded = new ArrayList<>(parameters == null ? 0 : parameters.length);
        if (parameters != null) {
            for (Object param : parameters) {
                encoded.add(SpydValue.of(param));
            }
        }
        return queryValues(encoded);
    }

    public CompletableFuture<List<T>> queryValues(List<SpydValue> parameters) {
        List<SpydValue> params = parameters == null ? List.of() : parameters;
        CompletableFuture<SpydResult> fut =
                poolHandle != null ? poolHandle.query(params) : executeOnTx(params);
        return fut.thenApply(res -> SpydQueryBuilder.mapModels(metadata, res));
    }

    private CompletableFuture<SpydResult> executeOnTx(List<SpydValue> params) {
        if (closed.get()) {
            return CompletableFuture.failedFuture(
                    new SpydException("prepared query is closed", "client_closed", 0, null, null, null));
        }
        return txHandle.executePrepared(txStatementId, params)
                .handle((res, err) -> new Outcome(res, err))
                .thenCompose(outcome -> {
                    if (outcome.err == null) {
                        return CompletableFuture.completedFuture(outcome.res);
                    }
                    Throwable root = unwrap(outcome.err);
                    if (root instanceof SpydException spyd && OrmSyntax.isPreparedExpired(spyd)) {
                        return txHandle.prepare(sql).thenCompose(newId -> {
                            this.txStatementId = newId;
                            return txHandle.executePrepared(newId, params);
                        });
                    }
                    return CompletableFuture.failedFuture(outcome.err);
                });
    }

    public CompletableFuture<Void> closeAsync() {
        if (poolHandle != null) {
            return poolHandle.closeAsync();
        }
        if (!closed.compareAndSet(false, true)) {
            return CompletableFuture.completedFuture(null);
        }
        if (txHandle != null && txHandle.isActive()) {
            return txHandle.closePrepared(txStatementId).thenApply(ignored -> null);
        }
        return CompletableFuture.completedFuture(null);
    }

    @Override
    public void close() {
        if (poolHandle != null) {
            poolHandle.close();
            return;
        }
        closeAsync().join();
    }

    private static Throwable unwrap(Throwable error) {
        Throwable cur = error;
        while (cur.getCause() != null
                && (cur instanceof CompletionException || cur instanceof ExecutionException)) {
            cur = cur.getCause();
        }
        return cur;
    }

    private record Outcome(SpydResult res, Throwable err) {}
}
