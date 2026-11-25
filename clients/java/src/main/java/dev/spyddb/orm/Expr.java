package dev.spyddb.orm;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/** Typed composable SpydQL filter expression AST. */
public abstract class Expr {
    Expr() {}

    abstract String render(EntityMetadata<?> meta, Binder binder);

    public Expr and(Expr other) {
        Objects.requireNonNull(other, "other");
        return new BinaryExpr("and", this, other);
    }

    public Expr or(Expr other) {
        Objects.requireNonNull(other, "other");
        return new BinaryExpr("or", this, other);
    }

    public Expr not() {
        return new NotExpr(this);
    }

    public static Expr andAll(Expr... exprs) {
        if (exprs == null || exprs.length == 0) {
            return LiteralExpr.TRUE;
        }
        Expr acc = exprs[0];
        for (int i = 1; i < exprs.length; i++) {
            acc = acc.and(exprs[i]);
        }
        return acc;
    }

    public static Expr orAll(Expr... exprs) {
        if (exprs == null || exprs.length == 0) {
            return LiteralExpr.FALSE;
        }
        Expr acc = exprs[0];
        for (int i = 1; i < exprs.length; i++) {
            acc = acc.or(exprs[i]);
        }
        return acc;
    }

    public static Expr raw(String template, Object... params) {
        return new RawExpr(template, params == null ? List.of() : List.of(params));
    }

    /** Function call expression usable inside filters or updates. */
    public static Col.Func func(String name, Object... args) {
        return new Col.Func(name, args == null ? List.of() : List.of(args));
    }

    public static Col.Func lower(Object arg) {
        return func("lower", arg);
    }

    public static Col.Func upper(Object arg) {
        return func("upper", arg);
    }

    public static Col.Func length(Object arg) {
        return func("length", arg);
    }

    public static Col.Func abs(Object arg) {
        return func("abs", arg);
    }

    public static Col.Func round(Object arg, int scale) {
        return func("round", arg, scale);
    }

    public static Col.Func coalesce(Object... args) {
        return func("coalesce", args);
    }

    public static Col.Func concat(Object... args) {
        return func("concat", args);
    }

    public static Expr contains(Col col, String needle) {
        return func("contains", col, needle).asExpr();
    }

    public static Expr startsWith(Col col, String prefix) {
        return func("starts_with", col, prefix).asExpr();
    }

    public static Expr endsWith(Col col, String suffix) {
        return func("ends_with", col, suffix).asExpr();
    }

    public static Col.Func now() {
        return func("now");
    }

    static String renderOperand(Object operand, String targetColHint, EntityMetadata<?> meta, Binder binder) {
        if (operand instanceof Col col) {
            return col.quoted();
        }
        if (operand instanceof Col.Func fn) {
            return fn.renderSql(targetColHint, meta, binder);
        }
        if (operand instanceof Expr expr) {
            return expr.render(meta, binder);
        }
        return binder.bindColumnValue(meta, targetColHint, operand);
    }

    static final class LiteralExpr extends Expr {
        static final LiteralExpr TRUE = new LiteralExpr("true");
        static final LiteralExpr FALSE = new LiteralExpr("false");
        private final String literal;

        LiteralExpr(String literal) {
            this.literal = literal;
        }

        @Override
        String render(EntityMetadata<?> meta, Binder binder) {
            return literal;
        }
    }

    private static final class BinaryExpr extends Expr {
        private final String op;
        private final Expr left;
        private final Expr right;

        BinaryExpr(String op, Expr left, Expr right) {
            this.op = op;
            this.left = left;
            this.right = right;
        }

        @Override
        String render(EntityMetadata<?> meta, Binder binder) {
            return "(" + left.render(meta, binder) + ") " + op + " (" + right.render(meta, binder) + ")";
        }
    }

    private static final class NotExpr extends Expr {
        private final Expr inner;

        NotExpr(Expr inner) {
            this.inner = inner;
        }

        @Override
        String render(EntityMetadata<?> meta, Binder binder) {
            return "not (" + inner.render(meta, binder) + ")";
        }
    }

    static final class CmpExpr extends Expr {
        private final Object left;
        private final String op;
        private final Object right;
        private final String colHint;

        CmpExpr(Object left, String op, Object right, String colHint) {
            this.left = left;
            this.op = op;
            this.right = right;
            this.colHint = colHint;
        }

        @Override
        String render(EntityMetadata<?> meta, Binder binder) {
            if (right == null && ("==".equals(op) || "!=".equals(op))) {
                String lhs = renderOperand(left, colHint, meta, binder);
                return "==".equals(op) ? lhs + " is null" : lhs + " is not null";
            }
            if (right == null) {
                throw OrmSyntax.schemaError("cannot compare `" + colHint + "` with null using `" + op + "`");
            }
            return renderOperand(left, colHint, meta, binder)
                    + " "
                    + op
                    + " "
                    + renderOperand(right, colHint, meta, binder);
        }
    }

    static final class NullExpr extends Expr {
        private final Object target;
        private final boolean negated;
        private final String colHint;

        NullExpr(Object target, boolean negated, String colHint) {
            this.target = target;
            this.negated = negated;
            this.colHint = colHint;
        }

        @Override
        String render(EntityMetadata<?> meta, Binder binder) {
            return renderOperand(target, colHint, meta, binder)
                    + (negated ? " is not null" : " is null");
        }
    }

    static final class InExpr extends Expr {
        private final Object target;
        private final List<?> values;
        private final boolean negated;
        private final String colHint;

        InExpr(Object target, List<?> values, boolean negated, String colHint) {
            this.target = target;
            this.values = List.copyOf(values);
            this.negated = negated;
            this.colHint = colHint;
        }

        @Override
        String render(EntityMetadata<?> meta, Binder binder) {
            if (values.isEmpty()) {
                return negated ? "true" : "false";
            }
            List<String> bound = new ArrayList<>(values.size());
            for (Object v : values) {
                bound.add(renderOperand(v, colHint, meta, binder));
            }
            return renderOperand(target, colHint, meta, binder)
                    + (negated ? " not in [" : " in [")
                    + String.join(", ", bound)
                    + "]";
        }
    }

    static final class BetweenExpr extends Expr {
        private final Object target;
        private final Object low;
        private final Object high;
        private final String colHint;

        BetweenExpr(Object target, Object low, Object high, String colHint) {
            this.target = target;
            this.low = low;
            this.high = high;
            this.colHint = colHint;
        }

        @Override
        String render(EntityMetadata<?> meta, Binder binder) {
            String t = renderOperand(target, colHint, meta, binder);
            String lo = renderOperand(low, colHint, meta, binder);
            String hi = renderOperand(high, colHint, meta, binder);
            return "(" + t + " >= " + lo + ") and (" + t + " <= " + hi + ")";
        }
    }

    private static final class RawExpr extends Expr {
        private final String template;
        private final List<Object> params;

        RawExpr(String template, List<Object> params) {
            this.template = Objects.requireNonNull(template, "template");
            this.params = params;
        }

        @Override
        String render(EntityMetadata<?> meta, Binder binder) {
            int expected = 0;
            for (int i = 0; i < template.length(); i++) {
                if (template.charAt(i) == '?') {
                    expected++;
                }
            }
            if (expected != params.size()) {
                throw OrmSyntax.schemaError(
                        "raw expression has " + expected + " `?` placeholders but " + params.size() + " args");
            }
            StringBuilder out = new StringBuilder(template.length() + params.size() * 4);
            int pIdx = 0;
            for (int i = 0; i < template.length(); i++) {
                char c = template.charAt(i);
                if (c == '?') {
                    out.append(renderOperand(params.get(pIdx++), null, meta, binder));
                } else {
                    out.append(c);
                }
            }
            return out.toString();
        }
    }

    static final class FuncExpr extends Expr {
        private final Col.Func fn;

        FuncExpr(Col.Func fn) {
            this.fn = fn;
        }

        @Override
        String render(EntityMetadata<?> meta, Binder binder) {
            return fn.renderSql(null, meta, binder);
        }
    }
}
