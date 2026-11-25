package dev.spyddb.orm;

import dev.spyddb.SpydResult;
import dev.spyddb.SpydValue;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/** Asynchronous execution target implemented by {@link SpydAsyncDatabase} and {@link SpydAsyncTransaction}. */
public interface AsyncOrmExecutor {
    CompletableFuture<SpydResult> query(String spydql, List<SpydValue> parameters);

    default CompletableFuture<SpydResult> query(String spydql, SpydValue... parameters) {
        return query(spydql, parameters == null ? List.of() : List.of(parameters));
    }

    default CompletableFuture<Long> execute(String spydql, List<SpydValue> parameters) {
        return query(spydql, parameters).thenApply(SpydResult::affected);
    }

    default CompletableFuture<Long> execute(String spydql, SpydValue... parameters) {
        return execute(spydql, parameters == null ? List.of() : List.of(parameters));
    }

    <T> CompletableFuture<AsyncPreparedEntityQuery<T>> prepare(Class<T> entityClass, String spydql);
}
