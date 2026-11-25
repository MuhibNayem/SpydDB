package dev.spyddb;

/** Liveness, readiness, and storage state from {@code GET /v1/health}. */
public record SpydHealth(String status, boolean draining, String storage, String version) {
    public boolean healthy() {
        return "ok".equals(status);
    }

    public boolean serviceable() {
        return "ok".equals(storage);
    }
}
