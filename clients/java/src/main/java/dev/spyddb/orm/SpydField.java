package dev.spyddb.orm;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/** Configures column mapping, SpydDB types, defaults, and constraints for a field/component. */
@Target({ElementType.FIELD, ElementType.RECORD_COMPONENT})
@Retention(RetentionPolicy.RUNTIME)
public @interface SpydField {
    String name() default "";

    /** Explicit SpydQL column type override, e.g. {@code "string(160)"}, {@code "decimal(12, 2)"}. */
    String type() default "";

    boolean primary() default false;

    boolean autoIncrement() default false;

    /** Explicit nullability override for {@link #nullableSpecified()} = true. */
    boolean nullable() default true;

    boolean nullableSpecified() default false;

    boolean notNull() default false;

    boolean unique() default false;

    boolean encrypted() default false;

    IndexKind index() default IndexKind.NONE;

    /** Raw SpydQL literal default, e.g. {@code "true"}, {@code "now()"}, {@code "\"free\""}, {@code "0.00"}. */
    String defaultValue() default "";

    boolean storeColumn() default false;

    int maxLength() default 0;

    int precision() default 0;

    int scale() default 0;

    int dimensions() default 0;

    String[] enumValues() default {};
}
