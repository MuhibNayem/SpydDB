package dev.spyddb.orm;

/** Controls whether {@code sync} permits destructive field or index drops. */
public record SyncOptions(boolean allowDestructive) {
    public static final SyncOptions SAFE_ONLY = new SyncOptions(false);
    public static final SyncOptions ALLOW_DESTRUCTIVE = new SyncOptions(true);
}
