package dev.spyddb.orm;

/** SpydQL aggregate projection for {@code | agg ...}. */
public record Aggregate(String function, Col column, String alias, boolean distinct) {
    public static Aggregate count() {
        return new Aggregate("count", null, null, false);
    }

    public static Aggregate count(Col column) {
        return new Aggregate("count", column, null, false);
    }

    public static Aggregate count(String column) {
        return count(Col.of(column));
    }

    public static Aggregate countDistinct(Col column) {
        return new Aggregate("count_distinct", column, null, true);
    }

    public static Aggregate countDistinct(String column) {
        return countDistinct(Col.of(column));
    }

    public static Aggregate sum(Col column) {
        return new Aggregate("sum", column, null, false);
    }

    public static Aggregate sum(String column) {
        return sum(Col.of(column));
    }

    public static Aggregate avg(Col column) {
        return new Aggregate("avg", column, null, false);
    }

    public static Aggregate avg(String column) {
        return avg(Col.of(column));
    }

    public static Aggregate min(Col column) {
        return new Aggregate("min", column, null, false);
    }

    public static Aggregate min(String column) {
        return min(Col.of(column));
    }

    public static Aggregate max(Col column) {
        return new Aggregate("max", column, null, false);
    }

    public static Aggregate max(String column) {
        return max(Col.of(column));
    }

    public Aggregate as(String alias) {
        OrmSyntax.quoteIdentifier(alias);
        return new Aggregate(function, column, alias, distinct);
    }

    String render() {
        String call = column == null ? function + "()" : function + "(" + column.quoted() + ")";
        return alias == null ? call : call + " as " + OrmSyntax.quoteIdentifier(alias);
    }
}
