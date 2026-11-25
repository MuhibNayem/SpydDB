package dev.spyddb.orm;

import com.fasterxml.jackson.core.JsonGenerator;
import dev.spyddb.SpydRow;
import dev.spyddb.SpydValue;
import java.io.IOException;
import java.io.StringWriter;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.lang.reflect.RecordComponent;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Cached reflection and DDL metadata for one Java {@code record} or POJO {@link SpydCollection}. */
public final class EntityMetadata<T> {
    private static final Pattern DECIMAL_PATTERN =
            Pattern.compile("^decimal\\(\\s*(\\d+)\\s*,\\s*(\\d+)\\s*\\)$", Pattern.CASE_INSENSITIVE);

    private static final ClassValue<EntityMetadata<?>> CACHE =
            new ClassValue<>() {
                @Override
                protected EntityMetadata<?> computeValue(Class<?> type) {
                    return inspect(type);
                }
            };

    public record FieldDef(
            String name,
            String javaName,
            Class<?> javaType,
            String typeDdl,
            boolean nullable,
            boolean primary,
            boolean autoIncrement,
            boolean unique,
            boolean encrypted,
            IndexKind indexKind,
            String defaultLiteral,
            boolean storeColumn,
            Integer decimalPrecision,
            Integer decimalScale,
            MethodHandle getter,
            MethodHandle setter) {

        public String ddl(boolean includeUnique) {
            List<String> parts = new ArrayList<>();
            parts.add(OrmSyntax.quoteIdentifier(name) + ": " + typeDdl);
            if (primary) {
                parts.add("primary");
            }
            if (autoIncrement) {
                parts.add("auto_increment");
            }
            if (!nullable && !primary) {
                parts.add("not_null");
            }
            if (unique && includeUnique && !encrypted) {
                parts.add("unique");
            }
            if (encrypted) {
                parts.add("encrypted");
            }
            if (defaultLiteral != null && !defaultLiteral.isEmpty()) {
                parts.add("default " + defaultLiteral);
            }
            return String.join(" ", parts);
        }

        public boolean isDecimal() {
            return decimalPrecision != null && decimalScale != null;
        }
    }

    public record IndexDef(String name, List<String> fields, boolean unique, IndexKind kind) {
        public String ddl(String collection) {
            List<String> parts = new ArrayList<>();
            parts.add("create");
            if (unique) {
                parts.add("unique");
            }
            parts.add("index");
            parts.add(OrmSyntax.quoteIdentifier(name));
            parts.add("on");
            parts.add(OrmSyntax.quoteIdentifier(collection));
            List<String> quotedCols = new ArrayList<>(fields.size());
            for (String f : fields) {
                quotedCols.add(OrmSyntax.quoteIdentifier(f));
            }
            parts.add("(" + String.join(", ", quotedCols) + ")");
            if (kind != null && kind.isPresent()) {
                parts.add("using " + kind.asSpydql());
            }
            return String.join(" ", parts);
        }
    }

    private final Class<T> entityClass;
    private final String modelName;
    private final String collection;
    private final boolean columnar;
    private final boolean isRecord;
    private final List<FieldDef> fields;
    private final Map<String, FieldDef> fieldsByName;
    private final List<IndexDef> indexes;
    private final List<FieldDef> primaryKeys;
    private final Constructor<T> constructor;

    private EntityMetadata(
            Class<T> entityClass,
            String modelName,
            String collection,
            boolean columnar,
            boolean isRecord,
            List<FieldDef> fields,
            List<IndexDef> indexes,
            Constructor<T> constructor) {
        this.entityClass = entityClass;
        this.modelName = modelName;
        this.collection = collection;
        this.columnar = columnar;
        this.isRecord = isRecord;
        this.fields = List.copyOf(fields);
        Map<String, FieldDef> map = new LinkedHashMap<>();
        List<FieldDef> pks = new ArrayList<>();
        for (FieldDef f : fields) {
            map.put(f.name(), f);
            if (f.primary()) {
                pks.add(f);
            }
        }
        this.fieldsByName = Map.copyOf(map);
        this.primaryKeys = List.copyOf(pks);
        this.indexes = List.copyOf(indexes);
        this.constructor = constructor;
    }

    @SuppressWarnings("unchecked")
    public static <T> EntityMetadata<T> of(Class<T> entityClass) {
        Objects.requireNonNull(entityClass, "entityClass");
        return (EntityMetadata<T>) CACHE.get(entityClass);
    }

    public Class<T> entityClass() {
        return entityClass;
    }

    public String modelName() {
        return modelName;
    }

    public String collection() {
        return collection;
    }

    public boolean isColumnar() {
        return columnar;
    }

    public List<FieldDef> fields() {
        return fields;
    }

    public FieldDef field(String name) {
        return fieldsByName.get(name);
    }

    public List<FieldDef> primaryKeys() {
        return primaryKeys;
    }

    public List<IndexDef> indexes() {
        return indexes;
    }

    public List<SchemaChange> createStatements() {
        List<String> items = new ArrayList<>(fields.size() + 1);
        for (FieldDef field : fields) {
            items.add(field.ddl(false));
        }
        if (columnar && !fields.isEmpty()) {
            List<String> cols = new ArrayList<>(fields.size());
            for (FieldDef f : fields) {
                cols.add(OrmSyntax.quoteIdentifier(f.name()));
            }
            items.add("store column for (" + String.join(", ", cols) + ")");
        }
        String create =
                "create collection if not exists "
                        + OrmSyntax.quoteIdentifier(collection)
                        + " { "
                        + String.join(", ", items)
                        + " }";
        List<SchemaChange> changes = new ArrayList<>(indexes.size() + 1);
        changes.add(new SchemaChange(collection, "create collection", create));
        for (IndexDef idx : indexes) {
            changes.add(new SchemaChange(collection, "create index", idx.ddl(collection)));
        }
        return changes;
    }

    public String toDefinitionJson() {
        StringWriter sw = new StringWriter();
        try (JsonGenerator gen = OrmSyntax.JSON_FACTORY.createGenerator(sw)) {
            gen.writeStartObject();
            gen.writeStringField("collection", collection);
            gen.writeStringField("layout", columnar ? "column" : "row");
            gen.writeArrayFieldStart("fields");
            for (FieldDef f : fields) {
                gen.writeStartObject();
                gen.writeStringField("name", f.name());
                gen.writeStringField("type", f.typeDdl());
                gen.writeBooleanField("nullable", f.nullable());
                gen.writeBooleanField("primary", f.primary());
                gen.writeBooleanField("auto_increment", f.autoIncrement());
                gen.writeBooleanField("unique", f.unique());
                gen.writeBooleanField("encrypted", f.encrypted());
                if (f.indexKind().isPresent()) {
                    gen.writeStringField("index", f.indexKind().asSpydql());
                } else {
                    gen.writeNullField("index");
                }
                if (f.defaultLiteral() != null && !f.defaultLiteral().isEmpty()) {
                    gen.writeStringField("default", f.defaultLiteral());
                } else {
                    gen.writeNullField("default");
                }
                gen.writeBooleanField("store_column", f.storeColumn());
                gen.writeEndObject();
            }
            gen.writeEndArray();
            gen.writeArrayFieldStart("indexes");
            for (IndexDef idx : indexes) {
                gen.writeStartObject();
                gen.writeStringField("name", idx.name());
                gen.writeArrayFieldStart("fields");
                for (String col : idx.fields()) {
                    gen.writeString(col);
                }
                gen.writeEndArray();
                gen.writeBooleanField("unique", idx.unique());
                if (idx.kind() != null && idx.kind().isPresent()) {
                    gen.writeStringField("kind", idx.kind().asSpydql());
                } else {
                    gen.writeNullField("kind");
                }
                gen.writeEndObject();
            }
            gen.writeEndArray();
            gen.writeEndObject();
        } catch (IOException error) {
            throw OrmSyntax.schemaError("cannot serialize schema JSON: " + error.getMessage(), error);
        }
        return sw.toString();
    }

    public boolean hasPrimaryKeyValue(T entity) {
        if (primaryKeys.isEmpty()) {
            return false;
        }
        for (FieldDef pk : primaryKeys) {
            if (readField(entity, pk) == null) {
                return false;
            }
        }
        return true;
    }

    public Object readField(T entity, FieldDef field) {
        try {
            return field.getter().invoke(entity);
        } catch (Throwable error) {
            throw OrmSyntax.schemaError(
                    "cannot read `" + modelName + "." + field.javaName() + "`", error);
        }
    }

    public T fromRow(SpydRow row) {
        if (row.size() != fields.size()) {
            throw OrmSyntax.schemaError(
                    "`" + modelName + "` expects " + fields.size() + " columns, got " + row.size());
        }
        try {
            if (isRecord) {
                Object[] args = new Object[fields.size()];
                for (int i = 0; i < fields.size(); i++) {
                    FieldDef f = fields.get(i);
                    args[i] = OrmSyntax.fromSpydValue(row.value(i), f.javaType(), f.typeDdl());
                }
                return constructor.newInstance(args);
            }
            T instance = constructor.newInstance();
            for (int i = 0; i < fields.size(); i++) {
                FieldDef f = fields.get(i);
                Object val = OrmSyntax.fromSpydValue(row.value(i), f.javaType(), f.typeDdl());
                f.setter().invoke(instance, val);
            }
            return instance;
        } catch (RuntimeException error) {
            throw error;
        } catch (Throwable error) {
            throw OrmSyntax.schemaError("cannot instantiate `" + modelName + "` from row", error);
        }
    }

    public List<String> allColumnIdentifiers() {
        List<String> cols = new ArrayList<>(fields.size());
        for (FieldDef f : fields) {
            cols.add(OrmSyntax.quoteIdentifier(f.name()));
        }
        return cols;
    }

    private static <T> EntityMetadata<T> inspect(Class<T> type) {
        SpydCollection collAnn = type.getAnnotation(SpydCollection.class);
        if (collAnn == null) {
            throw OrmSyntax.schemaError(
                    type.getName() + " must be annotated with @SpydCollection");
        }
        String collection = collAnn.value();
        OrmSyntax.quoteIdentifier(collection);
        boolean modelColumnar = collAnn.columnar();

        MethodHandles.Lookup lookup = MethodHandles.lookup();
        MethodHandles.Lookup privateLookup;
        try {
            privateLookup = MethodHandles.privateLookupIn(type, lookup);
        } catch (IllegalAccessException error) {
            privateLookup = lookup;
        }

        List<FieldDef> defs = new ArrayList<>();
        boolean isRecord = type.isRecord();
        Constructor<T> ctor;

        if (isRecord) {
            RecordComponent[] components = type.getRecordComponents();
            Class<?>[] paramTypes = new Class<?>[components.length];
            for (int i = 0; i < components.length; i++) {
                RecordComponent rc = components[i];
                paramTypes[i] = rc.getType();
                SpydField ann = rc.getAnnotation(SpydField.class);
                MethodHandle getter;
                try {
                    getter = privateLookup.unreflect(rc.getAccessor());
                } catch (IllegalAccessException error) {
                    throw OrmSyntax.schemaError(
                            "record accessor not accessible on " + type.getName(), error);
                }
                defs.add(
                        buildFieldDef(
                                rc.getName(),
                                rc.getType(),
                                ann,
                                modelColumnar,
                                getter,
                                null));
            }
            try {
                ctor = type.getDeclaredConstructor(paramTypes);
                ctor.setAccessible(true);
            } catch (NoSuchMethodException error) {
                throw OrmSyntax.schemaError(
                        "record canonical constructor missing on " + type.getName(), error);
            }
        } else {
            try {
                ctor = type.getDeclaredConstructor();
                ctor.setAccessible(true);
            } catch (NoSuchMethodException error) {
                throw OrmSyntax.schemaError(
                        "POJO `" + type.getName() + "` requires a no-arg constructor", error);
            }
            for (Field field : type.getDeclaredFields()) {
                int mod = field.getModifiers();
                if (Modifier.isStatic(mod) || Modifier.isTransient(mod) || field.isSynthetic()) {
                    continue;
                }
                field.setAccessible(true);
                SpydField ann = field.getAnnotation(SpydField.class);
                try {
                    MethodHandle getter = privateLookup.unreflectGetter(field);
                    MethodHandle setter = privateLookup.unreflectSetter(field);
                    defs.add(
                            buildFieldDef(
                                    field.getName(),
                                    field.getType(),
                                    ann,
                                    modelColumnar,
                                    getter,
                                    setter));
                } catch (IllegalAccessException error) {
                    throw OrmSyntax.schemaError(
                            "field `" + field.getName() + "` not accessible on " + type.getName(),
                            error);
                }
            }
        }

        if (defs.isEmpty()) {
            throw OrmSyntax.schemaError("`" + type.getName() + "` declares no mapped fields");
        }
        boolean allColumnar = defs.stream().allMatch(FieldDef::storeColumn);
        List<IndexDef> indexes = buildEffectiveIndexes(type, collection, defs);
        return new EntityMetadata<>(
                type,
                type.getSimpleName(),
                collection,
                allColumnar,
                isRecord,
                defs,
                indexes,
                ctor);
    }

    private static FieldDef buildFieldDef(
            String javaName,
            Class<?> javaType,
            SpydField ann,
            boolean modelColumnar,
            MethodHandle getter,
            MethodHandle setter) {
        String colName =
                ann != null && !ann.name().isEmpty() ? ann.name() : javaName;
        OrmSyntax.quoteIdentifier(colName);

        boolean primary = ann != null && (ann.primary() || ann.autoIncrement());
        boolean autoInc = ann != null && ann.autoIncrement();
        boolean unique = ann != null && ann.unique();
        boolean encrypted = ann != null && ann.encrypted();
        IndexKind idx = ann != null ? ann.index() : IndexKind.NONE;
        String defaultVal =
                ann != null && !ann.defaultValue().isEmpty() ? ann.defaultValue() : null;
        boolean storeColumn = modelColumnar || (ann != null && ann.storeColumn());

        boolean nullable;
        if (primary) {
            nullable = false;
        } else if (ann != null && ann.notNull()) {
            nullable = false;
        } else if (ann != null && ann.nullableSpecified()) {
            nullable = ann.nullable();
        } else {
            nullable = !javaType.isPrimitive();
        }

        String ddlType = resolveTypeDdl(javaType, ann, autoInc);
        Integer decPrec = null;
        Integer decScale = null;
        Matcher m = DECIMAL_PATTERN.matcher(ddlType);
        if (m.matches()) {
            int p = Integer.parseInt(m.group(1));
            int s = Integer.parseInt(m.group(2));
            if (p <= 0 || p > 38 || s < 0 || s > p) {
                throw OrmSyntax.schemaError("invalid decimal(" + p + ", " + s + ") on `" + colName + "`");
            }
            decPrec = p;
            decScale = s;
        }

        return new FieldDef(
                colName,
                javaName,
                javaType,
                ddlType,
                nullable,
                primary,
                autoInc,
                unique,
                encrypted,
                idx,
                defaultVal,
                storeColumn,
                decPrec,
                decScale,
                getter,
                setter);
    }

    private static String resolveTypeDdl(Class<?> javaType, SpydField ann, boolean autoInc) {
        if (ann != null && !ann.type().isBlank()) {
            return ann.type().trim().toLowerCase(Locale.ROOT);
        }
        if (javaType == boolean.class || javaType == Boolean.class) {
            return "bool";
        }
        if (javaType == byte.class || javaType == Byte.class) {
            return "i8";
        }
        if (javaType == short.class || javaType == Short.class) {
            return "i16";
        }
        if (javaType == int.class || javaType == Integer.class) {
            return autoInc ? "u32" : "i32";
        }
        if (javaType == long.class || javaType == Long.class || javaType == BigInteger.class) {
            return autoInc ? "u64" : "i64";
        }
        if (javaType == float.class || javaType == Float.class) {
            return "f32";
        }
        if (javaType == double.class || javaType == Double.class) {
            return "f64";
        }
        if (javaType == BigDecimal.class) {
            int p = ann != null && ann.precision() > 0 ? ann.precision() : 38;
            int s = ann != null && ann.precision() > 0 ? ann.scale() : 18;
            if (p > 38 || s < 0 || s > p) {
                throw OrmSyntax.schemaError("invalid decimal(" + p + ", " + s + ")");
            }
            return "decimal(" + p + ", " + s + ")";
        }
        if (javaType == String.class) {
            int maxLen = ann != null ? ann.maxLength() : 0;
            return maxLen > 0 ? "string(" + maxLen + ")" : "text";
        }
        if (javaType == byte[].class) {
            return "bytes";
        }
        if (javaType == Instant.class) {
            return "timestamp";
        }
        if (javaType == LocalDate.class) {
            return "date";
        }
        if (javaType == float[].class) {
            int dims = ann != null ? ann.dimensions() : 0;
            if (dims <= 0) {
                throw OrmSyntax.schemaError("float[] vector field requires dimensions > 0 or explicit type");
            }
            return "vector(" + dims + ")";
        }
        if (javaType == dev.spyddb.SpydGeo.class) {
            return "geo_point";
        }
        if (javaType.isEnum()) {
            String[] variants = ann != null && ann.enumValues().length > 0 ? ann.enumValues() : null;
            List<String> rendered = new ArrayList<>();
            if (variants != null) {
                for (String v : variants) {
                    rendered.add(OrmSyntax.quoteString(v));
                }
            } else {
                for (Object constant : javaType.getEnumConstants()) {
                    rendered.add(OrmSyntax.quoteString(((Enum<?>) constant).name()));
                }
            }
            return "enum(" + String.join(", ", rendered) + ")";
        }
        throw OrmSyntax.schemaError("unsupported Java field type for SpydDB ORM: " + javaType.getName());
    }

    private static List<IndexDef> buildEffectiveIndexes(
            Class<?> type, String collection, List<FieldDef> fields) {
        List<IndexDef> indexes = new ArrayList<>();
        Set<String> names = new LinkedHashSet<>();
        Set<String> covered = new LinkedHashSet<>();

        for (SpydIndex ann : type.getAnnotationsByType(SpydIndex.class)) {
            if (ann.fields().length == 0) {
                throw OrmSyntax.schemaError("index `" + ann.name() + "` must name at least one field");
            }
            OrmSyntax.quoteIdentifier(ann.name());
            if (!names.add(ann.name())) {
                throw OrmSyntax.schemaError(
                        "the index name `" + ann.name() + "` is declared twice on `" + collection + "`");
            }
            List<String> cols = List.of(ann.fields());
            covered.addAll(cols);
            indexes.add(new IndexDef(ann.name(), cols, ann.unique(), ann.kind()));
        }

        for (FieldDef field : fields) {
            if (covered.contains(field.name())) {
                continue;
            }
            if (field.unique()) {
                String name = field.name() + "_unique";
                if (!names.add(name)) {
                    throw OrmSyntax.schemaError(
                            "the index name `" + name + "` is declared twice on `" + collection + "`");
                }
                IndexKind kind = field.encrypted() ? IndexKind.BLIND : field.indexKind();
                indexes.add(new IndexDef(name, List.of(field.name()), true, kind));
            } else if (field.indexKind().isPresent()) {
                String name = field.name() + "_index";
                if (!names.add(name)) {
                    throw OrmSyntax.schemaError(
                            "the index name `" + name + "` is declared twice on `" + collection + "`");
                }
                indexes.add(new IndexDef(name, List.of(field.name()), false, field.indexKind()));
            }
        }
        return indexes;
    }
}
