package dev.spyddb.orm;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/** Maps a Java {@code record} or POJO class to a SpydDB collection. */
@Target(ElementType.TYPE)
@Retention(RetentionPolicy.RUNTIME)
public @interface SpydCollection {
    String value();

    boolean columnar() default false;
}
