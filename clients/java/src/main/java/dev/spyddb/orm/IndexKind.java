package dev.spyddb.orm;

/** Secondary index implementation hint for SpydDB {@code create index ... using ...}. */
public enum IndexKind {
    NONE(""),
    BTREE("btree"),
    HASH("hash"),
    BLIND("blind");

    private final String keyword;

    IndexKind(String keyword) {
        this.keyword = keyword;
    }

    public String asSpydql() {
        return keyword;
    }

    public boolean isPresent() {
        return !keyword.isEmpty();
    }
}
