package dev.sonicdb;

import java.util.List;

/**
 * A server-side SonicQL statement prepared under one security context.
 *
 * <p>The server caches the analyzed read plan. A catalog change or a change to
 * the session's roles, tenant, or attributes expires it; this handle then
 * prepares the same SQL again and retries once. It is not JDBC: there is no
 * SQL dialect and no {@code ?} placeholder.
 */
public final class SonicPreparedStatement implements AutoCloseable {
    private final SonicClient client;
    private final String sonicql;
    private final boolean readOnly;
    private final Object refresh = new Object();
    private volatile long id;
    private volatile boolean closed;

    SonicPreparedStatement(
            SonicClient client, long id, boolean readOnly, String sonicql) {
        this.client = client;
        this.id = id;
        this.readOnly = readOnly;
        this.sonicql = sonicql;
    }

    /** The current server-side statement identifier. */
    public long id() {
        return id;
    }

    /** Whether the server can reuse the analyzed plan across executions. */
    public boolean readOnly() {
        return readOnly;
    }

    public SonicResult execute(SonicValue... parameters) {
        return execute(parameters == null ? List.of() : List.of(parameters));
    }

    public SonicResult execute(List<SonicValue> parameters) {
        if (closed) {
            throw new SonicException(
                    "the prepared statement is closed",
                    "client_closed",
                    0,
                    null,
                    id,
                    null);
        }
        try {
            return client.executePrepared(id, parameters, readOnly);
        } catch (SonicException error) {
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
            SonicPreparedStatement fresh = client.prepare(sonicql);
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
        return "SonicPreparedStatement(id=" + id + ", readOnly=" + readOnly + ", closed=" + closed + ")";
    }
}
