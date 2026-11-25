package dev.spyddb.orm;

import dev.spyddb.SpydResult;
import dev.spyddb.SpydRow;
import dev.spyddb.SpydValue;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Synchronous SHA-256 checksummed migration runner ({@code _spyd_orm_migrations}). */
public final class Migrator {
    private final OrmExecutor executor;

    public Migrator(OrmExecutor executor) {
        this.executor = Objects.requireNonNull(executor, "executor");
    }

    public void ensure() {
        executor.execute(SchemaDiffer.ensureMigrationsSql(), List.of());
    }

    public Map<String, String> applied() {
        ensure();
        SpydResult res = executor.query(SchemaDiffer.selectAppliedMigrationsSql(), List.of());
        Map<String, String> map = new LinkedHashMap<>();
        for (SpydRow row : res.rows()) {
            map.put(row.getString(0), row.getString(1));
        }
        return map;
    }

    public List<MigrationStatus> status(List<Migration> migrations) {
        Migration.checkDuplicates(migrations);
        Map<String, String> applied = applied();
        List<MigrationStatus> out = new ArrayList<>(migrations.size());
        for (Migration m : migrations) {
            out.add(new MigrationStatus(m.id(), applied.containsKey(m.id())));
        }
        return out;
    }

    public List<String> up(List<Migration> migrations) {
        return up(migrations, null);
    }

    public List<String> up(List<Migration> migrations, String targetId) {
        Migration.checkDuplicates(migrations);
        Map<String, String> applied = applied();
        String insertSql = SchemaDiffer.insertMigrationSql();
        List<String> ran = new ArrayList<>();
        for (Migration m : migrations) {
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
                executor.execute(stmt, List.of());
            }
            executor.execute(
                    insertSql,
                    List.of(
                            SpydValue.string(m.id()),
                            SpydValue.string(sum),
                            SpydValue.timestamp(Instant.now())));
            ran.add(m.id());
            if (m.id().equals(targetId)) {
                break;
            }
        }
        return ran;
    }

    public List<String> down(List<Migration> migrations, int steps) {
        if (steps <= 0) {
            return List.of();
        }
        Migration.checkDuplicates(migrations);
        Map<String, String> applied = applied();
        String deleteSql = SchemaDiffer.deleteMigrationSql();
        List<String> rolledBack = new ArrayList<>();
        for (int i = migrations.size() - 1; i >= 0; i--) {
            Migration m = migrations.get(i);
            if (!applied.containsKey(m.id())) {
                continue;
            }
            if (m.down().isEmpty()) {
                throw OrmSyntax.schemaError("migration `" + m.id() + "` has no down statements");
            }
            for (String stmt : m.down()) {
                executor.execute(stmt, List.of());
            }
            executor.execute(deleteSql, List.of(SpydValue.string(m.id())));
            rolledBack.add(m.id());
            if (rolledBack.size() >= steps) {
                break;
            }
        }
        return rolledBack;
    }
}
