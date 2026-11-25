package dev.spyddb.orm;

import dev.spyddb.SpydResult;
import dev.spyddb.SpydValue;
import java.util.List;

/** Synchronous execution target implemented by {@link SpydDatabase} and {@link SpydTransaction}. */
public interface OrmExecutor {
    SpydResult query(String spydql, List<SpydValue> parameters);

    default SpydResult query(String spydql, SpydValue... parameters) {
        return query(spydql, parameters == null ? List.of() : List.of(parameters));
    }

    default long execute(String spydql, List<SpydValue> parameters) {
        return query(spydql, parameters).affected();
    }

    default long execute(String spydql, SpydValue... parameters) {
        return execute(spydql, parameters == null ? List.of() : List.of(parameters));
    }

    <T> PreparedEntityQuery<T> prepare(Class<T> entityClass, String spydql);
}
