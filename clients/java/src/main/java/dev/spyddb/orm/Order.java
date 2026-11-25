package dev.spyddb.orm;

/** Sort specification emitted in SpydQL {@code | sort ...}. */
public record Order(Col column, boolean descending, Boolean nullsFirstOrder) {
    public Order nullsFirst() {
        return new Order(column, descending, Boolean.TRUE);
    }

    public Order nullsLast() {
        return new Order(column, descending, Boolean.FALSE);
    }

    public static Order asc(String column) {
        return Col.of(column).asc();
    }

    public static Order desc(String column) {
        return Col.of(column).desc();
    }

    String clause() {
        StringBuilder out = new StringBuilder(column.quoted());
        out.append(descending ? " desc" : " asc");
        if (nullsFirstOrder != null) {
            out.append(nullsFirstOrder ? " nulls first" : " nulls last");
        }
        return out.toString();
    }
}
