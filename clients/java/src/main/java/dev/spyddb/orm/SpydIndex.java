package dev.spyddb.orm;

import java.lang.annotation.ElementType;
import java.lang.annotation.Repeatable;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/** Declares a composite or single-column secondary index on a {@link SpydCollection}. */
@Target(ElementType.TYPE)
@Retention(RetentionPolicy.RUNTIME)
@Repeatable(SpydIndexes.class)
public @interface SpydIndex {
    String name();

    String[] fields();

    boolean unique() default false;

    IndexKind kind() default IndexKind.NONE;
}
