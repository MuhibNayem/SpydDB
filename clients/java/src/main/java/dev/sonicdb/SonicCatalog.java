package dev.sonicdb;

import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** The schema of every collection the credential may select from. */
public final class SonicCatalog implements Iterable<SonicCatalog.Table> {
    private final List<Table> tables;
    private final Map<String, Table> byName;

    SonicCatalog(List<Table> tables) {
        this.tables = List.copyOf(tables);
        this.byName = new LinkedHashMap<>();
        for (Table table : tables) {
            byName.putIfAbsent(table.name(), table);
        }
    }

    public List<Table> tables() {
        return tables;
    }

    public Table table(String name) {
        return byName.get(name);
    }

    public boolean contains(String name) {
        return byName.containsKey(name);
    }

    public int size() {
        return tables.size();
    }

    @Override
    public Iterator<Table> iterator() {
        return tables.iterator();
    }

    @Override
    public String toString() {
        return "SonicCatalog(" + tables.size() + " collections)";
    }

    public record Table(String name, List<Field> fields, List<Index> indexes) {
        public Table {
            fields = List.copyOf(fields);
            indexes = List.copyOf(indexes);
        }

        public Field field(String name) {
            for (Field field : fields) {
                if (field.name().equals(name)) {
                    return field;
                }
            }
            return null;
        }
    }

    public record Field(
            String name,
            SonicType type,
            boolean nullable,
            boolean primaryKey,
            boolean autoIncrement,
            boolean encrypted) {}

    public record Index(
            String name, List<String> fields, boolean unique, String kind, boolean building) {
        public Index {
            fields = List.copyOf(fields);
        }
    }
}
