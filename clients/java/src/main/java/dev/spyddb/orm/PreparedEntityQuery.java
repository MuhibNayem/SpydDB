package dev.spyddb.orm;

import dev.spyddb.SpydException;
import dev.spyddb.SpydResult;
import dev.spyddb.SpydRow;
import dev.spyddb.SpydValue;
import dev.spyddb.SpydWireClient;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Synchronous typed prepared SpydWire {@code SPD2} query handle with transparent DDL auto-reprepare.
 */
public final class PreparedEntityQuery<T> implements AutoCloseable {
    private final EntityMetadata<T> metadata;
    private final String sql;
    private final SpydWireClient.PreparedHandle poolHandle;
    private final SpydWireClient.TransactionHandle txHandle;
    private final ReentrantLock txLock = new ReentrantLock();
    private long txStatementId;
    private boolean closed;

    PreparedEntityQuery(EntityMetadata<T> metadata, SpydWireClient.PreparedHandle poolHandle) {
        this.metadata = Objects.requireNonNull(metadata, "metadata");
        this.poolHandle = Objects.requireNonNull(poolHandle, "poolHandle");
        this.sql = poolHandle.sql();
        this.txHandle = null;
    }

    PreparedEntityQuery(
            EntityMetadata<T> metadata, SpydWireClient.TransactionHandle txHandle, String sql) {
        this.metadata = Objects.requireNonNull(metadata, "metadata");
        this.txHandle = Objects.requireNonNull(txHandle, "txHandle");
        this.sql = Objects.requireNonNull(sql, "sql");
        this.poolHandle = null;
        this.txStatementId = txHandle.prepare(sql);
    }

    public String sql() {
        return sql;
    }

    public long id() {
        return poolHandle != null ? poolHandle.id() : txStatementId;
    }

    public List<T> query(Object... parameters) {
        List<SpydValue> encoded = new ArrayList<>(parameters == null ? 0 : parameters.length);
        if (parameters != null) {
            for (Object param : parameters) {
                encoded.add(SpydValue.of(param));
            }
        }
        return queryValues(encoded);
    }

    public List<T> queryValues(List<SpydValue> parameters) {
        List<SpydValue> params = parameters == null ? List.of() : parameters;
        SpydResult res;
        if (poolHandle != null) {
            res = poolHandle.query(params);
        } else {
            res = executeOnTx(params);
        }
        List<T> out = new ArrayList<>(res.size());
        for (SpydRow row : res.rows()) {
            out.add(metadata.fromRow(row));
        }
        return out;
    }

    private SpydResult executeOnTx(List<SpydValue> params) {
        txLock.lock();
        try {
            if (closed) {
                throw new SpydException("prepared query is closed", "client_closed", 0, null, null, null);
            }
            try {
                return txHandle.executePrepared(txStatementId, params);
            } catch (SpydException error) {
                if (OrmSyntax.isPreparedExpired(error)) {
                    txStatementId = txHandle.prepare(sql);
                    return txHandle.executePrepared(txStatementId, params);
                }
                throw error;
            }
        } finally {
            txLock.unlock();
        }
    }

    @Override
    public void close() {
        if (poolHandle != null) {
            poolHandle.close();
            return;
        }
        txLock.lock();
        try {
            if (closed) {
                return;
            }
            closed = true;
            if (txHandle != null && txHandle.isActive()) {
                txHandle.closePrepared(txStatementId);
            }
        } catch (RuntimeException ignored) {
            // Best effort release.
        } finally {
            txLock.unlock();
        }
    }
}
