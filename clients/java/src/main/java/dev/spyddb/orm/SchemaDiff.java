package dev.spyddb.orm;

import java.util.List;

/** Safe (additive) and destructive schema changes computed against {@code _spyd_orm_schema}. */
public record SchemaDiff(List<SchemaChange> safe, List<SchemaChange> destructive) {
    public SchemaDiff {
        safe = List.copyOf(safe);
        destructive = List.copyOf(destructive);
    }

    public boolean isEmpty() {
        return safe.isEmpty() && destructive.isEmpty();
    }
}
