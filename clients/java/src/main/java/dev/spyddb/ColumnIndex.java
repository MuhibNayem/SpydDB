package dev.spyddb;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/** Column lookup shared by every row of one result. */
final class ColumnIndex {
    private final List<SpydColumn> columns;
    private final Map<String, Integer> exact;
    private final Map<String, Integer> folded;

    ColumnIndex(List<SpydColumn> columns) {
        this.columns = List.copyOf(columns);
        this.exact = new LinkedHashMap<>();
        this.folded = new LinkedHashMap<>();
        for (int index = 0; index < columns.size(); index++) {
            SpydColumn column = columns.get(index);
            exact.putIfAbsent(column.name(), index);
            folded.putIfAbsent(column.name().toLowerCase(Locale.ROOT), index);
        }
    }

    List<SpydColumn> columns() {
        return columns;
    }

    int find(String name) {
        Integer index = exact.get(name);
        if (index == null) {
            index = folded.get(name.toLowerCase(Locale.ROOT));
        }
        if (index == null) {
            throw new SpydException(
                    "there is no column called `" + name + "`", "client_no_column", 0, null, null, null);
        }
        return index;
    }
}
