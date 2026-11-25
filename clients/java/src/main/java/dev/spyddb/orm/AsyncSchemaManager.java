package dev.spyddb.orm;

import dev.spyddb.SpydException;
import dev.spyddb.SpydResult;
import dev.spyddb.SpydRow;
import dev.spyddb.SpydValue;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;

/** Asynchronous {@code _spyd_orm_schema} DDL, drift detection, and sync manager. */
public final class AsyncSchemaManager {
    private record SchemaRecord(long revision, String definitionJson) {}

    private final AsyncOrmExecutor executor;

    public AsyncSchemaManager(AsyncOrmExecutor executor) {
        this.executor = Objects.requireNonNull(executor, "executor");
    }

    public CompletableFuture<Void> ensureMetadata() {
        return executor.execute(SchemaDiffer.ensureSchemaMetadataSql(), List.of())
                .thenApply(ignored -> null);
    }

    private CompletableFuture<SchemaRecord> record(String collection) {
        return executor.query(
                        SchemaDiffer.getSchemaRecordSql(),
                        List.of(SpydValue.string(collection)))
                .thenApply(res -> {
                    if (res.isEmpty()) {
                        return null;
                    }
                    SpydRow row = res.row(0);
                    return new SchemaRecord(row.getLong(0), row.getJson(1));
                });
    }

    private CompletableFuture<Void> store(EntityMetadata<?> meta, String definitionJson) {
        return record(meta.collection())
                .thenCompose(prev -> {
                    long revision = prev == null ? 1L : prev.revision() + 1L;
                    return executor.execute(
                                    SchemaDiffer.upsertSchemaRecordSql(),
                                    List.of(
                                            SpydValue.string(meta.collection()),
                                            SpydValue.u64(revision),
                                            SpydValue.json(definitionJson),
                                            SpydValue.timestamp(Instant.now())))
                            .thenApply(ignored -> null);
                });
    }

    public CompletableFuture<List<SchemaChange>> createAll(List<Class<?>> entityClasses) {
        List<Class<?>> classes = List.copyOf(entityClasses);
        return ensureMetadata().thenCompose(ignored -> {
            List<SchemaChange> applied = new ArrayList<>();
            CompletableFuture<Void> chain = CompletableFuture.completedFuture(null);
            for (Class<?> cls : classes) {
                EntityMetadata<?> meta = EntityMetadata.of(cls);
                String defJson = meta.toDefinitionJson();
                for (SchemaChange change : meta.createStatements()) {
                    chain = chain.thenCompose(v -> executeIdempotent(change, applied));
                }
                chain = chain.thenCompose(v -> record(meta.collection())
                        .thenCompose(prev -> prev == null
                                ? store(meta, defJson)
                                : CompletableFuture.completedFuture(null)));
            }
            return chain.thenApply(v -> List.copyOf(applied));
        });
    }

    public CompletableFuture<SchemaDiff> diff(List<Class<?>> entityClasses) {
        List<Class<?>> classes = List.copyOf(entityClasses);
        return ensureMetadata().thenCompose(ignored -> {
            List<SchemaChange> safe = new ArrayList<>();
            List<SchemaChange> destructive = new ArrayList<>();
            CompletableFuture<Void> chain = CompletableFuture.completedFuture(null);
            for (Class<?> cls : classes) {
                EntityMetadata<?> meta = EntityMetadata.of(cls);
                chain = chain.thenCompose(v -> record(meta.collection()).thenAccept(prev -> {
                    if (prev == null) {
                        safe.addAll(meta.createStatements());
                    } else {
                        SchemaDiff d = SchemaDiffer.diff(meta, prev.definitionJson());
                        safe.addAll(d.safe());
                        destructive.addAll(d.destructive());
                    }
                }));
            }
            return chain.thenApply(v -> new SchemaDiff(safe, destructive));
        });
    }

    public CompletableFuture<List<SchemaChange>> sync(
            List<Class<?>> entityClasses, SyncOptions options) {
        List<Class<?>> classes = List.copyOf(entityClasses);
        SyncOptions opts = options == null ? SyncOptions.SAFE_ONLY : options;
        return diff(classes).thenCompose(d -> {
            if (!d.destructive().isEmpty() && !opts.allowDestructive()) {
                StringBuilder sb = new StringBuilder(
                        "sync requires destructive changes; pass SyncOptions.ALLOW_DESTRUCTIVE:\n");
                for (SchemaChange change : d.destructive()) {
                    sb.append("  ").append(change).append('\n');
                }
                throw OrmSyntax.schemaError(sb.toString());
            }
            List<SchemaChange> applied = new ArrayList<>();
            List<SchemaChange> all = new ArrayList<>(d.destructive().size() + d.safe().size());
            all.addAll(d.destructive());
            all.addAll(d.safe());
            CompletableFuture<Void> chain = CompletableFuture.completedFuture(null);
            for (SchemaChange change : all) {
                chain = chain.thenCompose(v -> executeIdempotent(change, applied));
            }
            for (Class<?> cls : classes) {
                EntityMetadata<?> meta = EntityMetadata.of(cls);
                chain = chain.thenCompose(v -> store(meta, meta.toDefinitionJson()));
            }
            return chain.thenApply(v -> List.copyOf(applied));
        });
    }

    public CompletableFuture<List<SchemaChange>> dropAll(List<Class<?>> entityClasses) {
        List<Class<?>> classes = List.copyOf(entityClasses);
        String delSql = SchemaDiffer.dropSchemaRecordSql();
        return ensureMetadata().thenCompose(ignored -> {
            List<SchemaChange> dropped = new ArrayList<>(classes.size());
            CompletableFuture<Void> chain = CompletableFuture.completedFuture(null);
            for (Class<?> cls : classes) {
                EntityMetadata<?> meta = EntityMetadata.of(cls);
                String stmt = "drop collection if exists " + OrmSyntax.quoteIdentifier(meta.collection());
                chain = chain.thenCompose(v -> executor.execute(stmt, List.of()))
                        .thenCompose(v -> executor.execute(delSql, List.of(SpydValue.string(meta.collection()))))
                        .thenAccept(v -> dropped.add(new SchemaChange(meta.collection(), "drop collection", stmt)));
            }
            return chain.thenApply(v -> List.copyOf(dropped));
        });
    }

    private CompletableFuture<Void> executeIdempotent(
            SchemaChange change, List<SchemaChange> applied) {
        CompletableFuture<Void> result = new CompletableFuture<>();
        executor.execute(change.statement(), List.of())
                .whenComplete((ignored, err) -> {
                    if (err == null) {
                        applied.add(change);
                        result.complete(null);
                        return;
                    }
                    Throwable root = unwrap(err);
                    if (root instanceof SpydException spyd && OrmSyntax.isIdempotentIndexError(change, spyd)) {
                        result.complete(null);
                    } else {
                        result.completeExceptionally(err);
                    }
                });
        return result;
    }

    private static Throwable unwrap(Throwable error) {
        Throwable cur = error;
        while (cur.getCause() != null
                && (cur instanceof java.util.concurrent.CompletionException
                        || cur instanceof java.util.concurrent.ExecutionException)) {
            cur = cur.getCause();
        }
        return cur;
    }
}
