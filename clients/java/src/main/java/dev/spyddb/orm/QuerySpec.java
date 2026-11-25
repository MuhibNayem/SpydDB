package dev.spyddb.orm;

import dev.spyddb.SpydValue;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/** Immutable pure SpydQL query compiler shared by sync and async ORM builders. */
public final class QuerySpec<T> {
    public record CompiledQuery(String spydql, List<SpydValue> parameters) {}

    private final EntityMetadata<T> metadata;
    private final Expr where;
    private final List<Order> orders;
    private final Long limit;
    private final Long offset;
    private final List<String> projection;
    private final List<String> distinctColumns;
    private final boolean allDistinct;
    private final List<String> groupBy;
    private final List<Aggregate> aggregates;

    private QuerySpec(
            EntityMetadata<T> metadata,
            Expr where,
            List<Order> orders,
            Long limit,
            Long offset,
            List<String> projection,
            List<String> distinctColumns,
            boolean allDistinct,
            List<String> groupBy,
            List<Aggregate> aggregates) {
        this.metadata = metadata;
        this.where = where;
        this.orders = List.copyOf(orders);
        this.limit = limit;
        this.offset = offset;
        this.projection = projection == null ? null : List.copyOf(projection);
        this.distinctColumns = distinctColumns == null ? null : List.copyOf(distinctColumns);
        this.allDistinct = allDistinct;
        this.groupBy = List.copyOf(groupBy);
        this.aggregates = List.copyOf(aggregates);
    }

    public static <T> QuerySpec<T> of(Class<T> entityClass) {
        return new QuerySpec<>(
                EntityMetadata.of(entityClass),
                null,
                List.of(),
                null,
                null,
                null,
                null,
                false,
                List.of(),
                List.of());
    }

    public EntityMetadata<T> metadata() {
        return metadata;
    }

    public QuerySpec<T> filter(Expr expr) {
        Objects.requireNonNull(expr, "expr");
        Expr combined = where == null ? expr : where.and(expr);
        return new QuerySpec<>(
                metadata,
                combined,
                orders,
                limit,
                offset,
                projection,
                distinctColumns,
                allDistinct,
                groupBy,
                aggregates);
    }

    public QuerySpec<T> orderBy(Order... more) {
        if (more == null || more.length == 0) {
            return this;
        }
        List<Order> next = new ArrayList<>(orders.size() + more.length);
        next.addAll(orders);
        for (Order o : more) {
            next.add(Objects.requireNonNull(o, "order"));
        }
        return new QuerySpec<>(
                metadata,
                where,
                next,
                limit,
                offset,
                projection,
                distinctColumns,
                allDistinct,
                groupBy,
                aggregates);
    }

    public QuerySpec<T> limit(long value) {
        if (value < 0) {
            throw OrmSyntax.schemaError("limit must be non-negative");
        }
        return new QuerySpec<>(
                metadata,
                where,
                orders,
                value,
                offset,
                projection,
                distinctColumns,
                allDistinct,
                groupBy,
                aggregates);
    }

    public QuerySpec<T> offset(long value) {
        if (value < 0) {
            throw OrmSyntax.schemaError("offset must be non-negative");
        }
        return new QuerySpec<>(
                metadata,
                where,
                orders,
                limit,
                value,
                projection,
                distinctColumns,
                allDistinct,
                groupBy,
                aggregates);
    }

    public QuerySpec<T> select(String... columns) {
        List<String> cols = columns == null ? List.of() : List.of(columns);
        return new QuerySpec<>(
                metadata,
                where,
                orders,
                limit,
                offset,
                cols,
                distinctColumns,
                allDistinct,
                groupBy,
                aggregates);
    }

    public QuerySpec<T> distinct() {
        return new QuerySpec<>(
                metadata,
                where,
                orders,
                limit,
                offset,
                projection,
                null,
                true,
                groupBy,
                aggregates);
    }

    public QuerySpec<T> distinctOn(String... columns) {
        List<String> cols = columns == null ? List.of() : List.of(columns);
        return new QuerySpec<>(
                metadata,
                where,
                orders,
                limit,
                offset,
                projection,
                cols,
                false,
                groupBy,
                aggregates);
    }

    public QuerySpec<T> groupBy(String... columns) {
        List<String> cols = columns == null ? List.of() : List.of(columns);
        return new QuerySpec<>(
                metadata,
                where,
                orders,
                limit,
                offset,
                projection,
                distinctColumns,
                allDistinct,
                cols,
                aggregates);
    }

    public QuerySpec<T> aggregate(Aggregate... more) {
        if (more == null || more.length == 0) {
            return this;
        }
        List<Aggregate> next = new ArrayList<>(aggregates.size() + more.length);
        next.addAll(aggregates);
        for (Aggregate agg : more) {
            next.add(Objects.requireNonNull(agg, "aggregate"));
        }
        return new QuerySpec<>(
                metadata,
                where,
                orders,
                limit,
                offset,
                projection,
                distinctColumns,
                allDistinct,
                groupBy,
                next);
    }

    boolean returnsRowsNotModels() {
        return projection != null || !aggregates.isEmpty() || !groupBy.isEmpty();
    }

    private void validateColumns() {
        if (projection != null) {
            if (projection.isEmpty()) {
                throw OrmSyntax.schemaError("select requires at least one column");
            }
            for (String col : projection) {
                requireField(col);
            }
        }
        if (distinctColumns != null) {
            for (String col : distinctColumns) {
                requireField(col);
            }
        }
        for (String col : groupBy) {
            requireField(col);
        }
    }

    private void requireField(String name) {
        if (metadata.field(name) == null) {
            throw OrmSyntax.schemaError(
                    "`" + metadata.modelName() + "` has no field `" + name + "`");
        }
    }

    private StringBuilder prefixSql(Binder binder) {
        StringBuilder sql = new StringBuilder(OrmSyntax.quoteIdentifier(metadata.collection()));
        if (where != null) {
            sql.append(" | where ").append(where.render(metadata, binder));
        }
        if (!orders.isEmpty()) {
            List<String> clauses = new ArrayList<>(orders.size());
            for (Order order : orders) {
                clauses.add(order.clause());
            }
            sql.append(" | sort ").append(String.join(", ", clauses));
        }
        if (offset != null) {
            sql.append(" | skip ").append(offset);
        }
        if (limit != null) {
            sql.append(" | take ").append(limit);
        }
        return sql;
    }

    public CompiledQuery toSpydql() {
        validateColumns();
        if (!aggregates.isEmpty() && (allDistinct || distinctColumns != null)) {
            throw OrmSyntax.schemaError("distinct cannot be combined with aggregate");
        }
        if (projection != null && (!aggregates.isEmpty() || !groupBy.isEmpty())) {
            throw OrmSyntax.schemaError("select cannot be combined with groupBy or aggregate");
        }

        Binder binder = new Binder();
        StringBuilder sql = new StringBuilder(OrmSyntax.quoteIdentifier(metadata.collection()));
        if (where != null) {
            sql.append(" | where ").append(where.render(metadata, binder));
        }
        if (!groupBy.isEmpty()) {
            List<String> cols = new ArrayList<>(groupBy.size());
            for (String col : groupBy) {
                cols.add(OrmSyntax.quoteIdentifier(col));
            }
            sql.append(" | group by ").append(String.join(", ", cols));
        }
        if (!aggregates.isEmpty()) {
            List<String> parts = new ArrayList<>(aggregates.size());
            for (Aggregate agg : aggregates) {
                parts.add(agg.render());
            }
            sql.append(" | agg ").append(String.join(", ", parts));
        }

        List<String> selected;
        if (projection != null) {
            selected = projection;
        } else if (!aggregates.isEmpty() || !groupBy.isEmpty()) {
            selected = null;
        } else {
            selected = new ArrayList<>(metadata.fields().size());
            for (EntityMetadata.FieldDef f : metadata.fields()) {
                selected.add(f.name());
            }
        }

        if (allDistinct) {
            if (selected != null) {
                sql.append(" | distinct ").append(joinQuoted(selected));
            } else {
                sql.append(" | distinct");
            }
        } else if (distinctColumns != null) {
            sql.append(" | distinct ").append(joinQuoted(distinctColumns));
        } else if (selected != null) {
            sql.append(" | pick ").append(joinQuoted(selected));
        }

        if (!orders.isEmpty()) {
            List<String> clauses = new ArrayList<>(orders.size());
            for (Order order : orders) {
                clauses.add(order.clause());
            }
            sql.append(" | sort ").append(String.join(", ", clauses));
        }
        if (offset != null) {
            sql.append(" | skip ").append(offset);
        }
        if (limit != null) {
            sql.append(" | take ").append(limit);
        }
        return new CompiledQuery(sql.toString(), binder.parameters());
    }

    public CompiledQuery toCountSql() {
        Binder binder = new Binder();
        StringBuilder sql = prefixSql(binder);
        sql.append(" | count");
        return new CompiledQuery(sql.toString(), binder.parameters());
    }

    public CompiledQuery toExplainSql(boolean analyze) {
        CompiledQuery q = toSpydql();
        return new CompiledQuery((analyze ? "explain analyze " : "explain ") + q.spydql(), q.parameters());
    }

    public CompiledQuery toUpdateSql(List<Assignment> assignments) {
        if (returnsRowsNotModels()) {
            throw OrmSyntax.schemaError("update cannot be combined with select, groupBy, or aggregate");
        }
        if (assignments == null || assignments.isEmpty()) {
            throw OrmSyntax.schemaError("update requires at least one assignment");
        }
        Binder binder = new Binder();
        StringBuilder sql = prefixSql(binder);
        List<String> parts = new ArrayList<>(assignments.size());
        for (Assignment a : assignments) {
            EntityMetadata.FieldDef field = metadata.field(a.column());
            if (field == null) {
                throw OrmSyntax.schemaError(
                        "`" + metadata.modelName() + "` has no field `" + a.column() + "`");
            }
            String rhs = Expr.renderOperand(a.value(), field.name(), metadata, binder);
            parts.add(OrmSyntax.quoteIdentifier(field.name()) + ": " + rhs);
        }
        sql.append(" | set { ").append(String.join(", ", parts)).append(" }");
        return new CompiledQuery(sql.toString(), binder.parameters());
    }

    public CompiledQuery toDeleteSql() {
        if (returnsRowsNotModels()) {
            throw OrmSyntax.schemaError("delete cannot be combined with select, groupBy, or aggregate");
        }
        Binder binder = new Binder();
        StringBuilder sql = prefixSql(binder);
        sql.append(" | delete");
        return new CompiledQuery(sql.toString(), binder.parameters());
    }

    static <T> List<CompiledQuery> compileInsertChunks(
            EntityMetadata<T> meta, List<T> entities, int chunkSize) {
        if (entities == null || entities.isEmpty()) {
            return List.of();
        }
        String returned = String.join(", ", meta.allColumnIdentifiers());
        List<CompiledQuery> batches = new ArrayList<>();
        for (int start = 0; start < entities.size(); start += chunkSize) {
            int end = Math.min(entities.size(), start + chunkSize);
            Binder binder = new Binder();
            List<String> docs = new ArrayList<>(end - start);
            for (int i = start; i < end; i++) {
                T entity = entities.get(i);
                List<String> parts = new ArrayList<>();
                for (EntityMetadata.FieldDef field : meta.fields()) {
                    Object val = meta.readField(entity, field);
                    boolean omitDefaultedNull =
                            val == null && (field.autoIncrement() || field.defaultLiteral() != null);
                    if (omitDefaultedNull) {
                        continue;
                    }
                    String bound = binder.bindFieldValue(val, field);
                    parts.add(OrmSyntax.quoteIdentifier(field.name()) + ": " + bound);
                }
                docs.add("{ " + String.join(", ", parts) + " }");
            }
            String body = docs.size() == 1 ? docs.get(0) : "[" + String.join(", ", docs) + "]";
            String sql =
                    OrmSyntax.quoteIdentifier(meta.collection())
                            + " | insert "
                            + body
                            + " | returning "
                            + returned;
            batches.add(new CompiledQuery(sql, binder.parameters()));
        }
        return batches;
    }

    static <T> CompiledQuery compileGetByPk(EntityMetadata<T> meta, Object pk) {
        List<EntityMetadata.FieldDef> pks = meta.primaryKeys();
        if (pks.size() != 1) {
            throw OrmSyntax.schemaError(
                    "`" + meta.modelName() + "` has " + pks.size() + " primary key fields; use query()");
        }
        EntityMetadata.FieldDef pkField = pks.get(0);
        Binder binder = new Binder();
        String ph = binder.bindFieldValue(pk, pkField);
        String sql =
                OrmSyntax.quoteIdentifier(meta.collection())
                        + " | where "
                        + OrmSyntax.quoteIdentifier(pkField.name())
                        + " == "
                        + ph
                        + " | pick "
                        + String.join(", ", meta.allColumnIdentifiers())
                        + " | take 1";
        return new CompiledQuery(sql, binder.parameters());
    }

    static <T> CompiledQuery compileSaveUpdate(EntityMetadata<T> meta, T entity) {
        List<EntityMetadata.FieldDef> pks = meta.primaryKeys();
        if (pks.isEmpty()) {
            throw OrmSyntax.schemaError("`" + meta.modelName() + "` has no primary key");
        }
        Binder binder = new Binder();
        List<String> whereClauses = new ArrayList<>(pks.size());
        for (EntityMetadata.FieldDef pk : pks) {
            Object val = meta.readField(entity, pk);
            if (val == null) {
                throw OrmSyntax.schemaError("primary key field `" + pk.name() + "` is null");
            }
            whereClauses.add(
                    OrmSyntax.quoteIdentifier(pk.name())
                            + " == "
                            + binder.bindFieldValue(val, pk));
        }
        List<String> sets = new ArrayList<>();
        for (EntityMetadata.FieldDef field : meta.fields()) {
            if (field.primary()) {
                continue;
            }
            Object val = meta.readField(entity, field);
            sets.add(
                    OrmSyntax.quoteIdentifier(field.name())
                            + ": "
                            + binder.bindFieldValue(val, field));
        }
        if (sets.isEmpty()) {
            return null;
        }
        String sql =
                OrmSyntax.quoteIdentifier(meta.collection())
                        + " | where "
                        + String.join(" and ", whereClauses)
                        + " | set { "
                        + String.join(", ", sets)
                        + " } | returning "
                        + String.join(", ", meta.allColumnIdentifiers());
        return new CompiledQuery(sql, binder.parameters());
    }

    static <T> CompiledQuery compileUpsert(
            EntityMetadata<T> meta, T entity, List<String> conflictCols) {
        List<String> keys =
                (conflictCols == null || conflictCols.isEmpty())
                        ? meta.primaryKeys().stream().map(EntityMetadata.FieldDef::name).toList()
                        : conflictCols;
        if (keys.isEmpty()) {
            throw OrmSyntax.schemaError("upsert requires conflict key fields");
        }
        Binder binder = new Binder();
        List<String> parts = new ArrayList<>();
        for (EntityMetadata.FieldDef field : meta.fields()) {
            Object val = meta.readField(entity, field);
            boolean omitDefaultedNull =
                    val == null && (field.autoIncrement() || field.defaultLiteral() != null);
            if (omitDefaultedNull) {
                continue;
            }
            parts.add(
                    OrmSyntax.quoteIdentifier(field.name())
                            + ": "
                            + binder.bindFieldValue(val, field));
        }
        String sql =
                OrmSyntax.quoteIdentifier(meta.collection())
                        + " | upsert on "
                        + joinQuoted(keys)
                        + " { "
                        + String.join(", ", parts)
                        + " } | returning "
                        + String.join(", ", meta.allColumnIdentifiers());
        return new CompiledQuery(sql, binder.parameters());
    }

    static <T> CompiledQuery compileDeleteEntity(EntityMetadata<T> meta, T entity) {
        List<EntityMetadata.FieldDef> pks = meta.primaryKeys();
        if (pks.isEmpty()) {
            throw OrmSyntax.schemaError("`" + meta.modelName() + "` has no primary key");
        }
        Binder binder = new Binder();
        List<String> clauses = new ArrayList<>(pks.size());
        for (EntityMetadata.FieldDef pk : pks) {
            Object val = meta.readField(entity, pk);
            if (val == null) {
                throw OrmSyntax.schemaError("primary key field `" + pk.name() + "` is null");
            }
            clauses.add(
                    OrmSyntax.quoteIdentifier(pk.name())
                            + " == "
                            + binder.bindFieldValue(val, pk));
        }
        String sql =
                OrmSyntax.quoteIdentifier(meta.collection())
                        + " | where "
                        + String.join(" and ", clauses)
                        + " | delete";
        return new CompiledQuery(sql, binder.parameters());
    }

    static <T> String compilePreparedFiltered(
            EntityMetadata<T> meta, String filterClause, List<Order> orders) {
        StringBuilder sql =
                new StringBuilder(OrmSyntax.quoteIdentifier(meta.collection()))
                        .append(" | where ")
                        .append(filterClause)
                        .append(" | pick ")
                        .append(String.join(", ", meta.allColumnIdentifiers()));
        if (orders != null && !orders.isEmpty()) {
            List<String> clauses = new ArrayList<>(orders.size());
            for (Order order : orders) {
                clauses.add(order.clause());
            }
            sql.append(" | sort ").append(String.join(", ", clauses));
        }
        return sql.toString();
    }

    private static String joinQuoted(List<String> cols) {
        List<String> out = new ArrayList<>(cols.size());
        for (String col : cols) {
            out.add(OrmSyntax.quoteIdentifier(col));
        }
        return String.join(", ", out);
    }
}
