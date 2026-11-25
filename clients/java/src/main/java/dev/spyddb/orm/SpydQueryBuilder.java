package dev.spyddb.orm;

import dev.spyddb.SpydColumn;
import dev.spyddb.SpydException;
import dev.spyddb.SpydResult;
import dev.spyddb.SpydRow;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** Synchronous fluent SpydQL query builder for {@link EntityMetadata}. */
public final class SpydQueryBuilder<T> {
    private final OrmExecutor executor;
    private QuerySpec<T> spec;

    SpydQueryBuilder(OrmExecutor executor, QuerySpec<T> spec) {
        this.executor = Objects.requireNonNull(executor, "executor");
        this.spec = Objects.requireNonNull(spec, "spec");
    }

    public SpydQueryBuilder<T> filter(Expr expr) {
        this.spec = this.spec.filter(expr);
        return this;
    }

    public SpydQueryBuilder<T> orderBy(Order... orders) {
        this.spec = this.spec.orderBy(orders);
        return this;
    }

    public SpydQueryBuilder<T> limit(long value) {
        this.spec = this.spec.limit(value);
        return this;
    }

    public SpydQueryBuilder<T> offset(long value) {
        this.spec = this.spec.offset(value);
        return this;
    }

    public SpydQueryBuilder<T> select(String... columns) {
        this.spec = this.spec.select(columns);
        return this;
    }

    public SpydQueryBuilder<T> distinct() {
        this.spec = this.spec.distinct();
        return this;
    }

    public SpydQueryBuilder<T> distinctOn(String... columns) {
        this.spec = this.spec.distinctOn(columns);
        return this;
    }

    public SpydQueryBuilder<T> groupBy(String... columns) {
        this.spec = this.spec.groupBy(columns);
        return this;
    }

    public SpydQueryBuilder<T> aggregate(Aggregate... aggregates) {
        this.spec = this.spec.aggregate(aggregates);
        return this;
    }

    public QuerySpec.CompiledQuery toSpydql() {
        return spec.toSpydql();
    }

    public List<T> all() {
        if (spec.returnsRowsNotModels()) {
            throw OrmSyntax.schemaError("projected/aggregated queries return maps; call rows()");
        }
        QuerySpec.CompiledQuery q = spec.toSpydql();
        return mapModels(spec.metadata(), executor.query(q.spydql(), q.parameters()));
    }

    public Optional<T> first() {
        List<T> rows = limit(1).all();
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.get(0));
    }

    public T one() {
        List<T> rows = limit(2).all();
        if (rows.isEmpty()) {
            throw noResultError();
        }
        if (rows.size() > 1) {
            throw multipleResultsError(rows.size());
        }
        return rows.get(0);
    }

    public List<Map<String, Object>> rows() {
        QuerySpec.CompiledQuery q = spec.toSpydql();
        return mapRowMaps(executor.query(q.spydql(), q.parameters()));
    }

    public long count() {
        QuerySpec.CompiledQuery q = spec.toCountSql();
        SpydResult res = executor.query(q.spydql(), q.parameters());
        if (res.isEmpty()) {
            throw noResultError();
        }
        return res.row(0).getLong(0);
    }

    public boolean exists() {
        QuerySpec<T> one = spec.limit(1);
        if (spec.returnsRowsNotModels()) {
            QuerySpec.CompiledQuery q = one.toSpydql();
            return !executor.query(q.spydql(), q.parameters()).isEmpty();
        }
        QuerySpec.CompiledQuery q = one.toCountSql();
        SpydResult res = executor.query(q.spydql(), q.parameters());
        return !res.isEmpty() && res.row(0).getLong(0) > 0;
    }

    public List<String> explain(boolean analyze) {
        QuerySpec.CompiledQuery q = spec.toExplainSql(analyze);
        return mapExplain(executor.query(q.spydql(), q.parameters()));
    }

    public long update(Assignment... assignments) {
        QuerySpec.CompiledQuery q =
                spec.toUpdateSql(assignments == null ? List.of() : Arrays.asList(assignments));
        return executor.execute(q.spydql(), q.parameters());
    }

    public long delete() {
        QuerySpec.CompiledQuery q = spec.toDeleteSql();
        return executor.execute(q.spydql(), q.parameters());
    }

    public PreparedEntityQuery<T> prepare() {
        QuerySpec.CompiledQuery q = spec.toSpydql();
        return executor.prepare(spec.metadata().entityClass(), q.spydql());
    }

    // -- Shared static helpers used by sync + async ORM facades ------------

    static <T> List<T> mapModels(EntityMetadata<T> meta, SpydResult res) {
        List<T> out = new ArrayList<>(res.size());
        for (SpydRow row : res.rows()) {
            out.add(meta.fromRow(row));
        }
        return out;
    }

    static List<Map<String, Object>> mapRowMaps(SpydResult res) {
        List<SpydColumn> cols = res.columns();
        List<Map<String, Object>> out = new ArrayList<>(res.size());
        for (SpydRow row : res.rows()) {
            Map<String, Object> map = new LinkedHashMap<>(cols.size());
            for (int i = 0; i < cols.size() && i < row.size(); i++) {
                map.put(cols.get(i).name(), row.value(i).raw());
            }
            out.add(map);
        }
        return out;
    }

    static List<String> mapExplain(SpydResult res) {
        List<String> lines = new ArrayList<>(res.size());
        for (SpydRow row : res.rows()) {
            if (row.size() > 0) {
                lines.add(row.getString(0));
            }
        }
        return lines;
    }

    static SpydException noResultError() {
        return new SpydException("the query returned no rows", "orm_no_result", 0, null, null, null);
    }

    static SpydException multipleResultsError(int count) {
        return new SpydException(
                "expected one row, got " + count, "orm_multiple_results", 0, null, null, null);
    }

    static <T> T create(OrmExecutor exec, T entity) {
        Objects.requireNonNull(entity, "entity");
        List<T> created = createMany(exec, List.of(entity));
        if (created.isEmpty()) {
            throw noResultError();
        }
        return created.get(0);
    }

    @SuppressWarnings("unchecked")
    static <T> List<T> createMany(OrmExecutor exec, List<T> entities) {
        if (entities == null || entities.isEmpty()) {
            return List.of();
        }
        EntityMetadata<T> meta = EntityMetadata.of((Class<T>) entities.get(0).getClass());
        List<QuerySpec.CompiledQuery> batches = QuerySpec.compileInsertChunks(meta, entities, 500);
        List<T> created = new ArrayList<>(entities.size());
        for (QuerySpec.CompiledQuery q : batches) {
            created.addAll(mapModels(meta, exec.query(q.spydql(), q.parameters())));
        }
        return created;
    }

    static <T> Optional<T> get(OrmExecutor exec, Class<T> entityClass, Object pk) {
        EntityMetadata<T> meta = EntityMetadata.of(entityClass);
        QuerySpec.CompiledQuery q = QuerySpec.compileGetByPk(meta, pk);
        List<T> rows = mapModels(meta, exec.query(q.spydql(), q.parameters()));
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.get(0));
    }

    static <T> T require(OrmExecutor exec, Class<T> entityClass, Object pk) {
        return get(exec, entityClass, pk).orElseThrow(SpydQueryBuilder::noResultError);
    }

    @SuppressWarnings("unchecked")
    static <T> T save(OrmExecutor exec, T entity) {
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
        List<T> rows = mapModels(meta, exec.query(q.spydql(), q.parameters()));
        if (rows.isEmpty()) {
            throw noResultError();
        }
        return rows.get(0);
    }

    @SuppressWarnings("unchecked")
    static <T> T upsert(OrmExecutor exec, T entity, List<String> conflictCols) {
        Objects.requireNonNull(entity, "entity");
        EntityMetadata<T> meta = EntityMetadata.of((Class<T>) entity.getClass());
        QuerySpec.CompiledQuery q = QuerySpec.compileUpsert(meta, entity, conflictCols);
        List<T> rows = mapModels(meta, exec.query(q.spydql(), q.parameters()));
        if (rows.isEmpty()) {
            throw noResultError();
        }
        return rows.get(0);
    }

    @SuppressWarnings("unchecked")
    static <T> long deleteEntity(OrmExecutor exec, T entity) {
        Objects.requireNonNull(entity, "entity");
        EntityMetadata<T> meta = EntityMetadata.of((Class<T>) entity.getClass());
        QuerySpec.CompiledQuery q = QuerySpec.compileDeleteEntity(meta, entity);
        return exec.execute(q.spydql(), q.parameters());
    }
}
