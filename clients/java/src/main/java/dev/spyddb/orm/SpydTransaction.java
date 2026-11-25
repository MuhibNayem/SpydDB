package dev.spyddb.orm;

import dev.spyddb.SpydResult;
import dev.spyddb.SpydValue;
import dev.spyddb.SpydWireClient;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/** Synchronous RAII interactive transaction bound to one pinned SpydWire connection. */
public final class SpydTransaction implements OrmExecutor, AutoCloseable {
    private final SpydWireClient.TransactionHandle handle;

    SpydTransaction(SpydWireClient.TransactionHandle handle) {
        this.handle = Objects.requireNonNull(handle, "handle");
    }

    @Override
    public SpydResult query(String spydql, List<SpydValue> parameters) {
        return handle.query(spydql, parameters);
    }

    @Override
    public <T> PreparedEntityQuery<T> prepare(Class<T> entityClass, String spydql) {
        return new PreparedEntityQuery<>(EntityMetadata.of(entityClass), handle, spydql);
    }

    public <T> PreparedEntityQuery<T> prepareFiltered(
            Class<T> entityClass, String filterClause, Order... orders) {
        String sql =
                QuerySpec.compilePreparedFiltered(
                        EntityMetadata.of(entityClass),
                        filterClause,
                        orders == null ? List.of() : List.of(orders));
        return prepare(entityClass, sql);
    }

    public <T> SpydQueryBuilder<T> query(Class<T> entityClass) {
        return new SpydQueryBuilder<>(this, QuerySpec.of(entityClass));
    }

    public <T> T create(T entity) {
        return SpydQueryBuilder.create(this, entity);
    }

    public <T> List<T> createMany(List<T> entities) {
        return SpydQueryBuilder.createMany(this, entities);
    }

    public <T> Optional<T> get(Class<T> entityClass, Object primaryKey) {
        return SpydQueryBuilder.get(this, entityClass, primaryKey);
    }

    public <T> T require(Class<T> entityClass, Object primaryKey) {
        return SpydQueryBuilder.require(this, entityClass, primaryKey);
    }

    public <T> T save(T entity) {
        return SpydQueryBuilder.save(this, entity);
    }

    public <T> T upsert(T entity, String... on) {
        return SpydQueryBuilder.upsert(this, entity, on == null ? List.of() : List.of(on));
    }

    public <T> long delete(T entity) {
        return SpydQueryBuilder.deleteEntity(this, entity);
    }

    public Migrator migrator() {
        return new Migrator(this);
    }

    public List<SchemaChange> createAll(Class<?>... entityClasses) {
        return new SchemaManager(this)
                .createAll(entityClasses == null ? List.of() : List.of(entityClasses));
    }

    public void commit() {
        handle.commit();
    }

    public void rollback() {
        handle.rollback();
    }

    @Override
    public void close() {
        handle.close();
    }
}
