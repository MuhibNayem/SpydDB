package dev.spyddb.orm;

import dev.spyddb.SpydAsyncClient;
import dev.spyddb.SpydResult;
import dev.spyddb.SpydValue;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/** Asynchronous RAII interactive transaction bound to one pinned SpydWire connection. */
public final class SpydAsyncTransaction implements AsyncOrmExecutor, AutoCloseable {
    private final SpydAsyncClient.AsyncTransactionHandle handle;

    SpydAsyncTransaction(SpydAsyncClient.AsyncTransactionHandle handle) {
        this.handle = Objects.requireNonNull(handle, "handle");
    }

    @Override
    public CompletableFuture<SpydResult> query(String spydql, List<SpydValue> parameters) {
        return handle.query(spydql, parameters);
    }

    @Override
    public <T> CompletableFuture<AsyncPreparedEntityQuery<T>> prepare(
            Class<T> entityClass, String spydql) {
        EntityMetadata<T> meta = EntityMetadata.of(entityClass);
        return handle.prepare(spydql)
                .thenApply(stmtId -> new AsyncPreparedEntityQuery<>(meta, handle, spydql, stmtId));
    }

    public <T> CompletableFuture<AsyncPreparedEntityQuery<T>> prepareFiltered(
            Class<T> entityClass, String filterClause, Order... orders) {
        String sql =
                QuerySpec.compilePreparedFiltered(
                        EntityMetadata.of(entityClass),
                        filterClause,
                        orders == null ? List.of() : List.of(orders));
        return prepare(entityClass, sql);
    }

    public <T> AsyncQueryBuilder<T> query(Class<T> entityClass) {
        return new AsyncQueryBuilder<>(this, QuerySpec.of(entityClass));
    }

    public <T> CompletableFuture<T> create(T entity) {
        return AsyncQueryBuilder.create(this, entity);
    }

    public <T> CompletableFuture<List<T>> createMany(List<T> entities) {
        return AsyncQueryBuilder.createMany(this, entities);
    }

    public <T> CompletableFuture<Optional<T>> get(Class<T> entityClass, Object primaryKey) {
        return AsyncQueryBuilder.get(this, entityClass, primaryKey);
    }

    public <T> CompletableFuture<T> require(Class<T> entityClass, Object primaryKey) {
        return AsyncQueryBuilder.require(this, entityClass, primaryKey);
    }

    public <T> CompletableFuture<T> save(T entity) {
        return AsyncQueryBuilder.save(this, entity);
    }

    public <T> CompletableFuture<T> upsert(T entity, String... on) {
        return AsyncQueryBuilder.upsert(this, entity, on == null ? List.of() : List.of(on));
    }

    public <T> CompletableFuture<Long> delete(T entity) {
        return AsyncQueryBuilder.deleteEntity(this, entity);
    }

    public AsyncMigrator migrator() {
        return new AsyncMigrator(this);
    }

    public CompletableFuture<List<SchemaChange>> createAll(Class<?>... entityClasses) {
        return new AsyncSchemaManager(this)
                .createAll(entityClasses == null ? List.of() : List.of(entityClasses));
    }

    public CompletableFuture<Void> commit() {
        return handle.commit();
    }

    public CompletableFuture<Void> rollback() {
        return handle.rollback();
    }

    public CompletableFuture<Void> closeAsync() {
        return handle.closeAsync();
    }

    @Override
    public void close() {
        handle.close();
    }
}
