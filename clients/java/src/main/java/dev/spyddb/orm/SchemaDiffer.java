package dev.spyddb.orm;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** Pure schema comparison engine against {@code _spyd_orm_schema} JSON definitions. */
public final class SchemaDiffer {
    public static final String SCHEMA_COLLECTION = "_spyd_orm_schema";
    public static final String MIGRATIONS_COLLECTION = "_spyd_orm_migrations";

    private SchemaDiffer() {}

    @SuppressWarnings("unchecked")
    public static SchemaDiff diff(EntityMetadata<?> metadata, String existingJson) {
        Map<String, Object> existing = OrmSyntax.parseJsonObject(existingJson);
        Map<String, Object> desired = OrmSyntax.parseJsonObject(metadata.toDefinitionJson());
        String collection = metadata.collection();

        String existingLayout = strOrDefault(existing.get("layout"), "row");
        String desiredLayout = strOrDefault(desired.get("layout"), "row");
        if (!existingLayout.equals(desiredLayout)) {
            throw OrmSyntax.schemaError(
                    "`" + collection + "` uses " + existingLayout + " storage and `"
                            + metadata.modelName() + "` asks for " + desiredLayout
                            + "; layout changes require a new collection");
        }

        Map<String, Map<String, Object>> existingFields = byName((List<Object>) existing.get("fields"));
        Map<String, Map<String, Object>> desiredFields = byName((List<Object>) desired.get("fields"));

        List<String> existingPk = primaryKeyNames(existingFields);
        List<String> desiredPk = primaryKeyNames(desiredFields);
        if (!existingPk.equals(desiredPk)) {
            throw OrmSyntax.schemaError(
                    "the primary key of `" + collection + "` cannot change after creation ("
                            + existingPk + " -> " + desiredPk + ")");
        }

        Set<String> changedFields = new LinkedHashSet<>();
        for (Map.Entry<String, Map<String, Object>> entry : desiredFields.entrySet()) {
            Map<String, Object> prev = existingFields.get(entry.getKey());
            if (prev != null && !Objects.equals(prev, entry.getValue())) {
                changedFields.add(entry.getKey());
            }
        }
        Set<String> removedFields = new LinkedHashSet<>(existingFields.keySet());
        removedFields.removeAll(desiredFields.keySet());

        Set<String> rebuilt = new LinkedHashSet<>(changedFields);
        rebuilt.addAll(removedFields);
        for (String pk : desiredPk) {
            if (rebuilt.contains(pk)) {
                throw OrmSyntax.schemaError(
                        "primary-key field `" + collection + "." + pk + "` cannot be altered or dropped");
            }
        }

        Map<String, Map<String, Object>> existingIndexes =
                byName((List<Object>) existing.get("indexes"));
        Map<String, Map<String, Object>> desiredIndexes =
                byName((List<Object>) desired.get("indexes"));

        List<SchemaChange> safe = new ArrayList<>();
        List<SchemaChange> destructive = new ArrayList<>();
        Set<String> droppedIndexes = new LinkedHashSet<>();

        for (Map.Entry<String, Map<String, Object>> entry : existingIndexes.entrySet()) {
            String name = entry.getKey();
            List<Object> indexedColsObj = (List<Object>) entry.getValue().get("fields");
            boolean touchesRebuilt = false;
            if (indexedColsObj != null) {
                for (Object colObj : indexedColsObj) {
                    if (colObj instanceof String s && rebuilt.contains(s)) {
                        touchesRebuilt = true;
                        break;
                    }
                }
            }
            if (!desiredIndexes.containsKey(name) || touchesRebuilt) {
                droppedIndexes.add(name);
                destructive.add(
                        new SchemaChange(
                                collection,
                                "drop index",
                                "drop index "
                                        + OrmSyntax.quoteIdentifier(name)
                                        + " on "
                                        + OrmSyntax.quoteIdentifier(collection)));
            }
        }

        for (EntityMetadata.FieldDef field : metadata.fields()) {
            if (!existingFields.containsKey(field.name())) {
                if (!field.nullable()
                        && (field.defaultLiteral() == null || field.defaultLiteral().isEmpty())
                        && !field.autoIncrement()) {
                    throw OrmSyntax.schemaError(
                            "`" + collection + "." + field.name()
                                    + "` is not nullable and needs a default when added to an existing collection");
                }
                safe.add(
                        new SchemaChange(
                                collection,
                                "add field",
                                "alter collection "
                                        + OrmSyntax.quoteIdentifier(collection)
                                        + " { add "
                                        + field.ddl(false)
                                        + " }"));
            }
        }

        for (String removed : removedFields) {
            destructive.add(
                    new SchemaChange(
                            collection,
                            "drop field",
                            "alter collection "
                                    + OrmSyntax.quoteIdentifier(collection)
                                    + " { drop "
                                    + OrmSyntax.quoteIdentifier(removed)
                                    + " }"));
        }

        for (String changed : changedFields) {
            EntityMetadata.FieldDef field = metadata.field(changed);
            destructive.add(
                    new SchemaChange(
                            collection,
                            "drop changed field",
                            "alter collection "
                                    + OrmSyntax.quoteIdentifier(collection)
                                    + " { drop "
                                    + OrmSyntax.quoteIdentifier(changed)
                                    + " }"));
            destructive.add(
                    new SchemaChange(
                            collection,
                            "recreate changed field",
                            "alter collection "
                                    + OrmSyntax.quoteIdentifier(collection)
                                    + " { add "
                                    + field.ddl(false)
                                    + " }"));
        }

        for (EntityMetadata.IndexDef idx : metadata.indexes()) {
            Map<String, Object> prev = existingIndexes.get(idx.name());
            Map<String, Object> curr = desiredIndexes.get(idx.name());
            boolean unchanged = prev != null && Objects.equals(prev, curr);
            if (!unchanged || droppedIndexes.contains(idx.name())) {
                if (prev != null && !droppedIndexes.contains(idx.name())) {
                    destructive.add(
                            new SchemaChange(
                                    collection,
                                    "drop changed index",
                                    "drop index "
                                            + OrmSyntax.quoteIdentifier(idx.name())
                                            + " on "
                                            + OrmSyntax.quoteIdentifier(collection)));
                }
                safe.add(
                        new SchemaChange(collection, "create index", idx.ddl(collection)));
            }
        }

        return new SchemaDiff(safe, destructive);
    }

    static String ensureSchemaMetadataSql() {
        return "create collection if not exists "
                + OrmSyntax.quoteIdentifier(SCHEMA_COLLECTION)
                + " { model: string(255) primary, revision: u64 not_null,"
                + " definition: json not_null, updated: timestamp not_null }";
    }

    static String ensureMigrationsSql() {
        return "create collection if not exists "
                + OrmSyntax.quoteIdentifier(MIGRATIONS_COLLECTION)
                + " { migration: string(255) primary, checksum: string(64) not_null,"
                + " applied: timestamp not_null }";
    }

    static String getSchemaRecordSql() {
        return OrmSyntax.quoteIdentifier(SCHEMA_COLLECTION)
                + " | get model=$1 | pick revision, definition";
    }

    static String upsertSchemaRecordSql() {
        return OrmSyntax.quoteIdentifier(SCHEMA_COLLECTION)
                + " | upsert on model { model: $1, revision: $2, definition: $3, updated: $4 }";
    }

    static String dropSchemaRecordSql() {
        return OrmSyntax.quoteIdentifier(SCHEMA_COLLECTION) + " | get model=$1 | delete";
    }

    static String selectAppliedMigrationsSql() {
        return OrmSyntax.quoteIdentifier(MIGRATIONS_COLLECTION)
                + " | sort migration | pick migration, checksum";
    }

    static String insertMigrationSql() {
        return OrmSyntax.quoteIdentifier(MIGRATIONS_COLLECTION)
                + " | insert { migration: $1, checksum: $2, applied: $3 }";
    }

    static String deleteMigrationSql() {
        return OrmSyntax.quoteIdentifier(MIGRATIONS_COLLECTION)
                + " | get migration=$1 | delete";
    }

    private static String strOrDefault(Object v, String def) {
        return v instanceof String s ? s : def;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Map<String, Object>> byName(List<Object> arr) {
        Map<String, Map<String, Object>> map = new LinkedHashMap<>();
        if (arr == null) {
            return map;
        }
        for (Object item : arr) {
            if (item instanceof Map<?, ?> m && m.get("name") instanceof String name) {
                map.put(name, (Map<String, Object>) m);
            }
        }
        return map;
    }

    private static List<String> primaryKeyNames(Map<String, Map<String, Object>> fields) {
        List<String> pks = new ArrayList<>();
        for (Map.Entry<String, Map<String, Object>> entry : fields.entrySet()) {
            if (Boolean.TRUE.equals(entry.getValue().get("primary"))) {
                pks.add(entry.getKey());
            }
        }
        return pks;
    }
}
