package dev.sonicdb;

import java.util.Iterator;
import java.util.List;

/** A materialized SonicQL result. */
public final class SonicResult implements Iterable<SonicRow> {
    private final long queryId;
    private final List<SonicColumn> columns;
    private final List<SonicRow> rows;
    private final long affected;
    private final String message;
    private final long elapsedMillis;
    private final String requestId;

    SonicResult(
            long queryId,
            List<SonicColumn> columns,
            List<SonicRow> rows,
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

    public List<SonicColumn> columns() {
        return columns;
    }

    public List<SonicRow> rows() {
        return rows;
    }

    public SonicRow row(int index) {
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
    public Iterator<SonicRow> iterator() {
        return rows.iterator();
    }

    @Override
    public String toString() {
        return "SonicResult(query=" + queryId
                + ", columns=" + columns.size()
                + ", rows=" + rows.size()
                + ", affected=" + affected
                + ", elapsed=" + elapsedMillis + "ms)";
    }
}
