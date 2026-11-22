package dev.sonicdb;

/** The outcome of a write or of a streaming query. */
public record SonicSummary(
        long queryId, long affected, String message, long elapsedMillis, String requestId) {}
