package dev.spyddb.orm;

/** One DDL change planned or executed by schema management. */
public record SchemaChange(String model, String action, String statement) {
    @Override
    public String toString() {
        return model + ": " + action + ": " + statement;
    }
}
