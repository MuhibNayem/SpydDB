package dev.spyddb.orm;

import dev.spyddb.SpydResult;
import dev.spyddb.SpydValue;
import dev.spyddb.SpydWireClient;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;

/** Synchronous SpydDB Java ORM entry point backed by a bounded {@link SpydWireClient} pool. */
public final class SpydDatabase implements OrmExecutor, AutoCloseable {
    private final SpydWireClient client;
    private final boolean ownsClient;

    private SpydDatabase(SpydWireClient client, boolean ownsClient) {
        this.client = Objects.requireNonNull(client, "client");
        this.ownsClient = ownsClient;
    }

    public static SpydDatabase connect(String uri) {
        return new SpydDatabase(SpydWireClient.connect(uri), true);
    }

    public static SpydDatabase wrap(SpydWireClient client) {
        return new SpydDatabase(client, false);
    }

    public static SpydDatabase own(SpydWireClient client) {
        return new SpydDatabase(client, true);
    }

    public SpydWireClient wireClient() {
        return client;
    }

    public void ping() {
        client.ping();
    }

    @Override
    public SpydResult query(String spydql, List<SpydValue> parameters) {
        return client.query(spydql, parameters);
    }

    @Override
    public <T> PreparedEntityQuery<T> prepare(Class<T> entityClass, String spydql) {
        return new PreparedEntityQuery<>(EntityMetadata.of(entityClass), client.prepare(spydql));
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

    public SpydTransaction beginTransaction() {
        return new SpydTransaction(client.beginTransaction());
    }

    public <T> T transaction(Function<SpydTransaction, T> body) {
        Objects.requireNonNull(body, "body");
        try (SpydTransaction tx = beginTransaction()) {
            T result = body.apply(tx);
            tx.commit();
            return result;
        }
    }

    public List<SchemaChange> createAll(Class<?>... entityClasses) {
        return new SchemaManager(this)
                .createAll(entityClasses == null ? List.of() : List.of(entityClasses));
    }

    public SchemaDiff diff(Class<?>... entityClasses) {
        return new SchemaManager(this)
                .diff(entityClasses == null ? List.of() : List.of(entityClasses));
    }

    public List<SchemaChange> sync(SyncOptions options, Class<?>... entityClasses) {
        return new SchemaManager(this)
                .sync(entityClasses == null ? List.of() : List.of(entityClasses), options);
    }

    public List<SchemaChange> sync(Class<?>... entityClasses) {
        return sync(SyncOptions.SAFE_ONLY, entityClasses);
    }

    public List<SchemaChange> dropAll(Class<?>... entityClasses) {
        return new SchemaManager(this)
                .dropAll(entityClasses == null ? List.of() : List.of(entityClasses));
    }

    public Migrator migrator() {
        return new Migrator(this);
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

    @Override
    public void close() {
        if (ownsClient) {
            client.close();
        }
    }
}
