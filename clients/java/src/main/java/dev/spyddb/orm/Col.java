package dev.spyddb.orm;

import java.util.Collection;
import java.util.List;
import java.util.Objects;

/** Column reference providing SpydQL predicates, ordering clauses, and update assignments. */
public final class Col {
    private final String name;

    private Col(String name) {
        OrmSyntax.quoteIdentifier(name);
        this.name = name;
    }

    public static Col of(String columnName) {
        return new Col(columnName);
    }

    public String name() {
        return name;
    }

    String quoted() {
        return OrmSyntax.quoteIdentifier(name);
    }

    public Expr eq(Object value) {
        return new Expr.CmpExpr(this, "==", value, name);
    }

    public Expr ne(Object value) {
        return new Expr.CmpExpr(this, "!=", value, name);
    }

    public Expr lt(Object value) {
        return new Expr.CmpExpr(this, "<", value, name);
    }

    public Expr lte(Object value) {
        return new Expr.CmpExpr(this, "<=", value, name);
    }

    public Expr gt(Object value) {
        return new Expr.CmpExpr(this, ">", value, name);
    }

    public Expr gte(Object value) {
        return new Expr.CmpExpr(this, ">=", value, name);
    }

    public Expr like(String pattern) {
        Objects.requireNonNull(pattern, "pattern");
        return new Expr.CmpExpr(this, "like", pattern, name);
    }

    public Expr between(Object low, Object high) {
        Objects.requireNonNull(low, "low");
        Objects.requireNonNull(high, "high");
        return new Expr.BetweenExpr(this, low, high, name);
    }

    public Expr in(Collection<?> values) {
        Objects.requireNonNull(values, "values");
        return new Expr.InExpr(this, List.copyOf(values), false, name);
    }

    public Expr in(Object... values) {
        return in(values == null ? List.of() : List.of(values));
    }

    public Expr notIn(Collection<?> values) {
        Objects.requireNonNull(values, "values");
        return new Expr.InExpr(this, List.copyOf(values), true, name);
    }

    public Expr notIn(Object... values) {
        return notIn(values == null ? List.of() : List.of(values));
    }

    public Expr isNull() {
        return new Expr.NullExpr(this, false, name);
    }

    public Expr isNotNull() {
        return new Expr.NullExpr(this, true, name);
    }

    public Order asc() {
        return new Order(this, false, null);
    }

    public Order desc() {
        return new Order(this, true, null);
    }

    public Assignment set(Object value) {
        return Assignment.set(name, value);
    }

    /** Scalar function call operand composable in expressions and filters. */
    public static final class Func {
        private final String functionName;
        private final List<Object> args;

        Func(String functionName, List<Object> args) {
            if (functionName == null || !functionName.matches("[a-zA-Z_][a-zA-Z0-9_]*")) {
                throw OrmSyntax.schemaError("invalid SpydQL function name `" + functionName + "`");
            }
            this.functionName = functionName;
            this.args = List.copyOf(args);
        }

        public Expr asExpr() {
            return new Expr.FuncExpr(this);
        }

        public Expr eq(Object value) {
            return new Expr.CmpExpr(this, "==", value, null);
        }

        public Expr ne(Object value) {
            return new Expr.CmpExpr(this, "!=", value, null);
        }

        public Expr lt(Object value) {
            return new Expr.CmpExpr(this, "<", value, null);
        }

        public Expr lte(Object value) {
            return new Expr.CmpExpr(this, "<=", value, null);
        }

        public Expr gt(Object value) {
            return new Expr.CmpExpr(this, ">", value, null);
        }

        public Expr gte(Object value) {
            return new Expr.CmpExpr(this, ">=", value, null);
        }

        String renderSql(String colHint, EntityMetadata<?> meta, Binder binder) {
            List<String> rendered = new java.util.ArrayList<>(args.size());
            for (Object arg : args) {
                rendered.add(Expr.renderOperand(arg, colHint, meta, binder));
            }
            return functionName + "(" + String.join(", ", rendered) + ")";
        }
    }
}
