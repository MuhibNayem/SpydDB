package dev.spyddb;

/** The outcome of a write or of a streaming query. */
public record SpydSummary(
        long queryId, long affected, String message, long elapsedMillis, String requestId) {}
