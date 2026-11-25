package dev.spyddb.orm;

import dev.spyddb.SpydException;
import dev.spyddb.SpydResult;
import dev.spyddb.SpydRow;
import dev.spyddb.SpydValue;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/** Synchronous {@code _spyd_orm_schema} DDL, drift detection, and sync manager. */
public final class SchemaManager {
    private record SchemaRecord(long revision, String definitionJson) {}

    private final OrmExecutor executor;

    public SchemaManager(OrmExecutor executor) {
        this.executor = Objects.requireNonNull(executor, "executor");
    }

    public void ensureMetadata() {
        executor.execute(SchemaDiffer.ensureSchemaMetadataSql(), List.of());
    }

    private SchemaRecord record(String collection) {
        SpydResult res =
                executor.query(
                        SchemaDiffer.getSchemaRecordSql(),
                        List.of(SpydValue.string(collection)));
        if (res.isEmpty()) {
            return null;
        }
        SpydRow row = res.row(0);
        return new SchemaRecord(row.getLong(0), row.getJson(1));
    }

    private void store(EntityMetadata<?> meta, String definitionJson) {
        SchemaRecord prev = record(meta.collection());
        long revision = prev == null ? 1L : prev.revision() + 1L;
        executor.execute(
                SchemaDiffer.upsertSchemaRecordSql(),
                List.of(
                        SpydValue.string(meta.collection()),
                        SpydValue.u64(revision),
                        SpydValue.json(definitionJson),
                        SpydValue.timestamp(Instant.now())));
    }

    public List<SchemaChange> createAll(List<Class<?>> entityClasses) {
        ensureMetadata();
        List<SchemaChange> applied = new ArrayList<>();
        for (Class<?> cls : entityClasses) {
            EntityMetadata<?> meta = EntityMetadata.of(cls);
            String defJson = meta.toDefinitionJson();
            for (SchemaChange change : meta.createStatements()) {
                try {
                    executor.execute(change.statement(), List.of());
                    applied.add(change);
                } catch (SpydException error) {
                    if (!OrmSyntax.isIdempotentIndexError(change, error)) {
                        throw error;
                    }
                }
            }
            if (record(meta.collection()) == null) {
                store(meta, defJson);
            }
        }
        return applied;
    }

    public SchemaDiff diff(List<Class<?>> entityClasses) {
        ensureMetadata();
        List<SchemaChange> safe = new ArrayList<>();
        List<SchemaChange> destructive = new ArrayList<>();
        for (Class<?> cls : entityClasses) {
            EntityMetadata<?> meta = EntityMetadata.of(cls);
            SchemaRecord prev = record(meta.collection());
            if (prev == null) {
                safe.addAll(meta.createStatements());
            } else {
                SchemaDiff d = SchemaDiffer.diff(meta, prev.definitionJson());
                safe.addAll(d.safe());
                destructive.addAll(d.destructive());
            }
        }
        return new SchemaDiff(safe, destructive);
    }

    public List<SchemaChange> sync(List<Class<?>> entityClasses, SyncOptions options) {
        SyncOptions opts = options == null ? SyncOptions.SAFE_ONLY : options;
        SchemaDiff d = diff(entityClasses);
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
        for (SchemaChange change : all) {
            try {
                executor.execute(change.statement(), List.of());
                applied.add(change);
            } catch (SpydException error) {
                if (!OrmSyntax.isIdempotentIndexError(change, error)) {
                    throw error;
                }
            }
        }
        for (Class<?> cls : entityClasses) {
            EntityMetadata<?> meta = EntityMetadata.of(cls);
            store(meta, meta.toDefinitionJson());
        }
        return applied;
    }

    public List<SchemaChange> dropAll(List<Class<?>> entityClasses) {
        ensureMetadata();
        List<SchemaChange> dropped = new ArrayList<>(entityClasses.size());
        String delSql = SchemaDiffer.dropSchemaRecordSql();
        for (Class<?> cls : entityClasses) {
            EntityMetadata<?> meta = EntityMetadata.of(cls);
            String stmt = "drop collection if exists " + OrmSyntax.quoteIdentifier(meta.collection());
            executor.execute(stmt, List.of());
            executor.execute(delSql, List.of(SpydValue.string(meta.collection())));
            dropped.add(new SchemaChange(meta.collection(), "drop collection", stmt));
        }
        return dropped;
    }
}
