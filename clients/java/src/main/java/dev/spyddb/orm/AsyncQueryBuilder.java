package dev.spyddb.orm;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/** Asynchronous fluent SpydQL query builder for {@link EntityMetadata}. */
public final class AsyncQueryBuilder<T> {
    private final AsyncOrmExecutor executor;
    private QuerySpec<T> spec;

    AsyncQueryBuilder(AsyncOrmExecutor executor, QuerySpec<T> spec) {
        this.executor = Objects.requireNonNull(executor, "executor");
        this.spec = Objects.requireNonNull(spec, "spec");
    }

    public AsyncQueryBuilder<T> filter(Expr expr) {
        this.spec = this.spec.filter(expr);
        return this;
    }

    public AsyncQueryBuilder<T> orderBy(Order... orders) {
        this.spec = this.spec.orderBy(orders);
        return this;
    }

    public AsyncQueryBuilder<T> limit(long value) {
        this.spec = this.spec.limit(value);
        return this;
    }

    public AsyncQueryBuilder<T> offset(long value) {
        this.spec = this.spec.offset(value);
        return this;
    }

    public AsyncQueryBuilder<T> select(String... columns) {
        this.spec = this.spec.select(columns);
        return this;
    }

    public AsyncQueryBuilder<T> distinct() {
        this.spec = this.spec.distinct();
        return this;
    }

    public AsyncQueryBuilder<T> distinctOn(String... columns) {
        this.spec = this.spec.distinctOn(columns);
        return this;
    }

    public AsyncQueryBuilder<T> groupBy(String... columns) {
        this.spec = this.spec.groupBy(columns);
        return this;
    }

    public AsyncQueryBuilder<T> aggregate(Aggregate... aggregates) {
        this.spec = this.spec.aggregate(aggregates);
        return this;
    }

    public QuerySpec.CompiledQuery toSpydql() {
        return spec.toSpydql();
    }

    public CompletableFuture<List<T>> all() {
        if (spec.returnsRowsNotModels()) {
            return CompletableFuture.failedFuture(
                    OrmSyntax.schemaError("projected/aggregated queries return maps; call rows()"));
        }
        QuerySpec.CompiledQuery q = spec.toSpydql();
        EntityMetadata<T> meta = spec.metadata();
        return executor.query(q.spydql(), q.parameters())
                .thenApply(res -> SpydQueryBuilder.mapModels(meta, res));
    }

    public CompletableFuture<Optional<T>> first() {
        return limit(1).all().thenApply(rows -> rows.isEmpty() ? Optional.empty() : Optional.of(rows.get(0)));
    }

    public CompletableFuture<T> one() {
        return limit(2).all().thenApply(rows -> {
            if (rows.isEmpty()) {
                throw SpydQueryBuilder.noResultError();
            }
            if (rows.size() > 1) {
                throw SpydQueryBuilder.multipleResultsError(rows.size());
            }
            return rows.get(0);
        });
    }

    public CompletableFuture<List<Map<String, Object>>> rows() {
        QuerySpec.CompiledQuery q = spec.toSpydql();
        return executor.query(q.spydql(), q.parameters()).thenApply(SpydQueryBuilder::mapRowMaps);
    }

    public CompletableFuture<Long> count() {
        QuerySpec.CompiledQuery q = spec.toCountSql();
        return executor.query(q.spydql(), q.parameters()).thenApply(res -> {
            if (res.isEmpty()) {
                throw SpydQueryBuilder.noResultError();
            }
            return res.row(0).getLong(0);
        });
    }

    public CompletableFuture<Boolean> exists() {
        QuerySpec<T> one = spec.limit(1);
        if (spec.returnsRowsNotModels()) {
            QuerySpec.CompiledQuery q = one.toSpydql();
            return executor.query(q.spydql(), q.parameters()).thenApply(res -> !res.isEmpty());
        }
        QuerySpec.CompiledQuery q = one.toCountSql();
        return executor.query(q.spydql(), q.parameters())
                .thenApply(res -> !res.isEmpty() && res.row(0).getLong(0) > 0);
    }

    public CompletableFuture<List<String>> explain(boolean analyze) {
        QuerySpec.CompiledQuery q = spec.toExplainSql(analyze);
        return executor.query(q.spydql(), q.parameters()).thenApply(SpydQueryBuilder::mapExplain);
    }

    public CompletableFuture<Long> update(Assignment... assignments) {
        QuerySpec.CompiledQuery q =
                spec.toUpdateSql(assignments == null ? List.of() : Arrays.asList(assignments));
        return executor.execute(q.spydql(), q.parameters());
    }

    public CompletableFuture<Long> delete() {
        QuerySpec.CompiledQuery q = spec.toDeleteSql();
        return executor.execute(q.spydql(), q.parameters());
    }

    public CompletableFuture<AsyncPreparedEntityQuery<T>> prepare() {
        QuerySpec.CompiledQuery q = spec.toSpydql();
        return executor.prepare(spec.metadata().entityClass(), q.spydql());
    }

    // -- Async CRUD helpers shared by SpydAsyncDatabase & SpydAsyncTransaction --

    static <T> CompletableFuture<T> create(AsyncOrmExecutor exec, T entity) {
        Objects.requireNonNull(entity, "entity");
        return createMany(exec, List.of(entity)).thenApply(rows -> {
            if (rows.isEmpty()) {
                throw SpydQueryBuilder.noResultError();
            }
            return rows.get(0);
        });
    }

    @SuppressWarnings("unchecked")
    static <T> CompletableFuture<List<T>> createMany(AsyncOrmExecutor exec, List<T> entities) {
        if (entities == null || entities.isEmpty()) {
            return CompletableFuture.completedFuture(List.of());
        }
        EntityMetadata<T> meta = EntityMetadata.of((Class<T>) entities.get(0).getClass());
        List<QuerySpec.CompiledQuery> batches = QuerySpec.compileInsertChunks(meta, entities, 500);
        List<T> created = new ArrayList<>(entities.size());
        CompletableFuture<Void> chain = CompletableFuture.completedFuture(null);
        for (QuerySpec.CompiledQuery q : batches) {
            chain = chain.thenCompose(v -> exec.query(q.spydql(), q.parameters())
                    .thenAccept(res -> created.addAll(SpydQueryBuilder.mapModels(meta, res))));
        }
        return chain.thenApply(v -> List.copyOf(created));
    }

    static <T> CompletableFuture<Optional<T>> get(
            AsyncOrmExecutor exec, Class<T> entityClass, Object pk) {
        EntityMetadata<T> meta = EntityMetadata.of(entityClass);
        QuerySpec.CompiledQuery q = QuerySpec.compileGetByPk(meta, pk);
        return exec.query(q.spydql(), q.parameters())
                .thenApply(res -> SpydQueryBuilder.mapModels(meta, res))
                .thenApply(rows -> rows.isEmpty() ? Optional.empty() : Optional.of(rows.get(0)));
    }

    static <T> CompletableFuture<T> require(
            AsyncOrmExecutor exec, Class<T> entityClass, Object pk) {
        return get(exec, entityClass, pk)
                .thenApply(opt -> opt.orElseThrow(SpydQueryBuilder::noResultError));
    }

    @SuppressWarnings("unchecked")
    static <T> CompletableFuture<T> save(AsyncOrmExecutor exec, T entity) {
        Objects.requireNonNull(entity, "entity");
        EntityMetadata<T> meta = EntityMetadata.of((Class<T>) entity.getClass());
        if (!meta.hasPrimaryKeyValue(entity)) {
            return create(exec, entity);
        }
        QuerySpec.CompiledQuery q = QuerySpec.compileSaveUpdate(meta, entity);
        if (q == null) {
            Object pkVal = meta.readField(entity, meta.primaryKeys().get(0));
            return require(exec, meta.entityClass(), pkVal);
        }
        return exec.query(q.spydql(), q.parameters()).thenApply(res -> {
            List<T> rows = SpydQueryBuilder.mapModels(meta, res);
            if (rows.isEmpty()) {
                throw SpydQueryBuilder.noResultError();
            }
            return rows.get(0);
        });
    }

    @SuppressWarnings("unchecked")
    static <T> CompletableFuture<T> upsert(
            AsyncOrmExecutor exec, T entity, List<String> conflictCols) {
        Objects.requireNonNull(entity, "entity");
        EntityMetadata<T> meta = EntityMetadata.of((Class<T>) entity.getClass());
        QuerySpec.CompiledQuery q = QuerySpec.compileUpsert(meta, entity, conflictCols);
        return exec.query(q.spydql(), q.parameters()).thenApply(res -> {
            List<T> rows = SpydQueryBuilder.mapModels(meta, res);
            if (rows.isEmpty()) {
                throw SpydQueryBuilder.noResultError();
            }
            return rows.get(0);
        });
    }

    @SuppressWarnings("unchecked")
    static <T> CompletableFuture<Long> deleteEntity(AsyncOrmExecutor exec, T entity) {
        Objects.requireNonNull(entity, "entity");
        EntityMetadata<T> meta = EntityMetadata.of((Class<T>) entity.getClass());
        QuerySpec.CompiledQuery q = QuerySpec.compileDeleteEntity(meta, entity);
        return exec.execute(q.spydql(), q.parameters());
    }
}
