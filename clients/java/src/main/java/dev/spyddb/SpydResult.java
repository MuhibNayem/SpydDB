package dev.spyddb;

import java.util.Iterator;
import java.util.List;

/** A materialized SpydQL result. */
public final class SpydResult implements Iterable<SpydRow> {
    private final long queryId;
    private final List<SpydColumn> columns;
    private final List<SpydRow> rows;
    private final long affected;
    private final String message;
    private final long elapsedMillis;
    private final String requestId;

    SpydResult(
            long queryId,
            List<SpydColumn> columns,
            List<SpydRow> rows,
            long affected,
            String message,
            long elapsedMillis,
            String requestId) {
        this.queryId = queryId;
        this.columns = List.copyOf(columns);
        this.rows = List.copyOf(rows);
        this.affected = affected;
        this.message = message;
        this.elapsedMillis = elapsedMillis;
        this.requestId = requestId;
    }

    public long queryId() {
        return queryId;
    }

    public List<SpydColumn> columns() {
        return columns;
    }

    public List<SpydRow> rows() {
        return rows;
    }

    public SpydRow row(int index) {
        return rows.get(index);
    }

    public int size() {
        return rows.size();
    }

    public boolean isEmpty() {
        return rows.isEmpty();
    }

    public long affected() {
        return affected;
    }

    public String message() {
        return message;
    }

    public long elapsedMillis() {
        return elapsedMillis;
    }

    public String requestId() {
        return requestId;
    }

    @Override
    public Iterator<SpydRow> iterator() {
        return rows.iterator();
    }

    @Override
    public String toString() {
        return "SpydResult(query=" + queryId
                + ", columns=" + columns.size()
                + ", rows=" + rows.size()
                + ", affected=" + affected
                + ", elapsed=" + elapsedMillis + "ms)";
    }
}
