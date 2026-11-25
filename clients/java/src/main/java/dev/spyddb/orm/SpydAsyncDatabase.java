package dev.spyddb.orm;

import dev.spyddb.SpydAsyncClient;
import dev.spyddb.SpydResult;
import dev.spyddb.SpydValue;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;

/** Asynchronous SpydDB Java ORM entry point backed by {@link SpydAsyncClient}. */
public final class SpydAsyncDatabase implements AsyncOrmExecutor, AutoCloseable {
    private final SpydAsyncClient asyncClient;
    private final boolean ownsClient;

    private SpydAsyncDatabase(SpydAsyncClient asyncClient, boolean ownsClient) {
        this.asyncClient = Objects.requireNonNull(asyncClient, "asyncClient");
        this.ownsClient = ownsClient;
    }

    public static SpydAsyncDatabase connect(String uri) {
        return new SpydAsyncDatabase(SpydAsyncClient.connect(uri), true);
    }

    public static SpydAsyncDatabase wrap(SpydAsyncClient asyncClient) {
        return new SpydAsyncDatabase(asyncClient, false);
    }

    public static SpydAsyncDatabase own(SpydAsyncClient asyncClient) {
        return new SpydAsyncDatabase(asyncClient, true);
    }

    public SpydAsyncClient asyncClient() {
        return asyncClient;
    }

    public CompletableFuture<Void> ping() {
        return asyncClient.ping();
    }

    @Override
    public CompletableFuture<SpydResult> query(String spydql, List<SpydValue> parameters) {
        return asyncClient.query(spydql, parameters);
    }

    @Override
    public <T> CompletableFuture<AsyncPreparedEntityQuery<T>> prepare(
            Class<T> entityClass, String spydql) {
        EntityMetadata<T> meta = EntityMetadata.of(entityClass);
        return asyncClient.prepare(spydql).thenApply(h -> new AsyncPreparedEntityQuery<>(meta, h));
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

    public CompletableFuture<SpydAsyncTransaction> beginTransaction() {
        return asyncClient.beginTransaction().thenApply(SpydAsyncTransaction::new);
    }

    public <T> CompletableFuture<T> transaction(
            Function<SpydAsyncTransaction, CompletableFuture<T>> body) {
        Objects.requireNonNull(body, "body");
        return asyncClient.inTransaction(
                rawTx -> body.apply(new SpydAsyncTransaction(rawTx)));
    }

    public CompletableFuture<List<SchemaChange>> createAll(Class<?>... entityClasses) {
        return new AsyncSchemaManager(this)
                .createAll(entityClasses == null ? List.of() : List.of(entityClasses));
    }

    public CompletableFuture<SchemaDiff> diff(Class<?>... entityClasses) {
        return new AsyncSchemaManager(this)
                .diff(entityClasses == null ? List.of() : List.of(entityClasses));
    }

    public CompletableFuture<List<SchemaChange>> sync(
            SyncOptions options, Class<?>... entityClasses) {
        return new AsyncSchemaManager(this)
                .sync(entityClasses == null ? List.of() : List.of(entityClasses), options);
    }

    public CompletableFuture<List<SchemaChange>> sync(Class<?>... entityClasses) {
        return sync(SyncOptions.SAFE_ONLY, entityClasses);
    }

    public CompletableFuture<List<SchemaChange>> dropAll(Class<?>... entityClasses) {
        return new AsyncSchemaManager(this)
                .dropAll(entityClasses == null ? List.of() : List.of(entityClasses));
    }

    public AsyncMigrator migrator() {
        return new AsyncMigrator(this);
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

    @Override
    public void close() {
        if (ownsClient) {
            asyncClient.close();
        }
    }
}
