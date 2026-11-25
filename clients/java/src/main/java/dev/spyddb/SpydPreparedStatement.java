package dev.spyddb;

import java.util.List;

/**
 * A server-side SpydQL statement prepared under one security context.
 *
 * <p>The server caches the analyzed read plan. A catalog change or a change to
 * the session's roles, tenant, or attributes expires it; this handle then
 * prepares the same SQL again and retries once. It is not JDBC: there is no
 * SQL dialect and no {@code ?} placeholder.
 */
public final class SpydPreparedStatement implements AutoCloseable {
    private final SpydClient client;
    private final String spydql;
    private final boolean readOnly;
    private final Object refresh = new Object();
    private volatile long id;
    private volatile boolean closed;

    SpydPreparedStatement(
            SpydClient client, long id, boolean readOnly, String spydql) {
        this.client = client;
        this.id = id;
        this.readOnly = readOnly;
        this.spydql = spydql;
    }

    /** The current server-side statement identifier. */
    public long id() {
        return id;
    }

    /** Whether the server can reuse the analyzed plan across executions. */
    public boolean readOnly() {
        return readOnly;
    }

    public SpydResult execute(SpydValue... parameters) {
        return execute(parameters == null ? List.of() : List.of(parameters));
    }

    public SpydResult execute(List<SpydValue> parameters) {
        if (closed) {
            throw new SpydException(
                    "the prepared statement is closed",
                    "client_closed",
                    0,
                    null,
                    id,
                    null);
        }
        try {
            return client.executePrepared(id, parameters, readOnly);
        } catch (SpydException error) {
            if (!"statement_expired".equals(error.code())
                    && !"statement_not_found".equals(error.code())) {
                throw error;
            }
            refresh();
            return client.executePrepared(id, parameters, readOnly);
        }
    }

    private void refresh() {
        synchronized (refresh) {
            SpydPreparedStatement fresh = client.prepare(spydql);
            id = fresh.id;
        }
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        client.closePrepared(id);
    }

    @Override
    public String toString() {
        return "SpydPreparedStatement(id=" + id + ", readOnly=" + readOnly + ", closed=" + closed + ")";
    }
}
