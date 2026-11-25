package dev.spyddb.orm;

import dev.spyddb.SpydRow;
import dev.spyddb.SpydValue;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;

/** Asynchronous SHA-256 checksummed migration runner ({@code _spyd_orm_migrations}). */
public final class AsyncMigrator {
    private final AsyncOrmExecutor executor;

    public AsyncMigrator(AsyncOrmExecutor executor) {
        this.executor = Objects.requireNonNull(executor, "executor");
    }

    public CompletableFuture<Void> ensure() {
        return executor.execute(SchemaDiffer.ensureMigrationsSql(), List.of())
                .thenApply(ignored -> null);
    }

    public CompletableFuture<Map<String, String>> applied() {
        return ensure()
                .thenCompose(v -> executor.query(SchemaDiffer.selectAppliedMigrationsSql(), List.of()))
                .thenApply(res -> {
                    Map<String, String> map = new LinkedHashMap<>();
                    for (SpydRow row : res.rows()) {
                        map.put(row.getString(0), row.getString(1));
                    }
                    return map;
                });
    }

    public CompletableFuture<List<MigrationStatus>> status(List<Migration> migrations) {
        Migration.checkDuplicates(migrations);
        List<Migration> copy = List.copyOf(migrations);
        return applied().thenApply(map -> {
            List<MigrationStatus> out = new ArrayList<>(copy.size());
            for (Migration m : copy) {
                out.add(new MigrationStatus(m.id(), map.containsKey(m.id())));
            }
            return out;
        });
    }

    public CompletableFuture<List<String>> up(List<Migration> migrations) {
        return up(migrations, null);
    }

    public CompletableFuture<List<String>> up(List<Migration> migrations, String targetId) {
        Migration.checkDuplicates(migrations);
        List<Migration> copy = List.copyOf(migrations);
        String insertSql = SchemaDiffer.insertMigrationSql();
        return applied().thenCompose(applied -> {
            List<String> ran = new ArrayList<>();
            CompletableFuture<Void> chain = CompletableFuture.completedFuture(null);
            for (Migration m : copy) {
                String sum = m.checksum();
                String recorded = applied.get(m.id());
                if (recorded != null) {
                    if (!recorded.equals(sum)) {
                        throw OrmSyntax.schemaError(
                                "migration `" + m.id() + "` was modified after application (recorded "
                                        + recorded.substring(0, Math.min(12, recorded.length()))
                                        + ", now "
                                        + sum.substring(0, Math.min(12, sum.length()))
                                        + ")");
                    }
                    if (m.id().equals(targetId)) {
                        break;
                    }
                    continue;
                }
                if (m.up().isEmpty()) {
                    throw OrmSyntax.schemaError("migration `" + m.id() + "` has no up statements");
                }
                for (String stmt : m.up()) {
                    chain = chain.thenCompose(v -> executor.execute(stmt, List.of()).thenApply(x -> null));
                }
                chain = chain.thenCompose(v -> executor.execute(
                                insertSql,
                                List.of(
                                        SpydValue.string(m.id()),
                                        SpydValue.string(sum),
                                        SpydValue.timestamp(Instant.now())))
                        .thenAccept(x -> ran.add(m.id())));
                if (m.id().equals(targetId)) {
                    break;
                }
            }
            return chain.thenApply(v -> List.copyOf(ran));
        });
    }

    public CompletableFuture<List<String>> down(List<Migration> migrations, int steps) {
        if (steps <= 0) {
            return CompletableFuture.completedFuture(List.of());
        }
        Migration.checkDuplicates(migrations);
        List<Migration> copy = List.copyOf(migrations);
        String deleteSql = SchemaDiffer.deleteMigrationSql();
        return applied().thenCompose(applied -> {
            List<String> rolledBack = new ArrayList<>();
            CompletableFuture<Void> chain = CompletableFuture.completedFuture(null);
            int remaining = steps;
            for (int i = copy.size() - 1; i >= 0 && remaining > 0; i--) {
                Migration m = copy.get(i);
                if (!applied.containsKey(m.id())) {
                    continue;
                }
                if (m.down().isEmpty()) {
                    throw OrmSyntax.schemaError("migration `" + m.id() + "` has no down statements");
                }
                remaining--;
                for (String stmt : m.down()) {
                    chain = chain.thenCompose(v -> executor.execute(stmt, List.of()).thenApply(x -> null));
                }
                chain = chain.thenCompose(v -> executor.execute(deleteSql, List.of(SpydValue.string(m.id())))
                        .thenAccept(x -> rolledBack.add(m.id())));
            }
            return chain.thenApply(v -> List.copyOf(rolledBack));
        });
    }
}
