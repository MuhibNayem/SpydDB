package dev.spyddb.orm;

/** Column mutation inside a batch query update ({@code | set { col: value }}). */
public record Assignment(String column, Object value) {
    public static Assignment set(String column, Object value) {
        OrmSyntax.quoteIdentifier(column);
        return new Assignment(column, value);
    }
}
