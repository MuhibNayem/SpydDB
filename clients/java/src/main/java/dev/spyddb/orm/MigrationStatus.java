package dev.spyddb.orm;

/** Current application state of a declared {@link Migration}. */
public record MigrationStatus(String id, boolean applied) {}
