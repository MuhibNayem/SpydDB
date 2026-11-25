package dev.spyddb.orm;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/** Immutable migration with forward ({@code up}) and optional rollback ({@code down}) SpydQL statements. */
public record Migration(String id, List<String> up, List<String> down) {
    public Migration {
        if (id == null || id.isBlank()) {
            throw OrmSyntax.schemaError("migration id cannot be blank");
        }
        up = up == null ? List.of() : List.copyOf(up);
        down = down == null ? List.of() : List.copyOf(down);
    }

    public static Migration of(String id, List<String> up, List<String> down) {
        return new Migration(id, up, down);
    }

    public static Migration of(String id, String... up) {
        return new Migration(id, List.of(up), List.of());
    }

    /** Cross-language SHA-256 checksum matching Python, TypeScript, and Rust SpydDB ORMs. */
    public String checksum() {
        String body = String.join("\n;\n", up) + "\n-- down --\n" + String.join("\n;\n", down);
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256")
                    .digest(body.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 unavailable", impossible);
        }
    }

    static void checkDuplicates(List<Migration> migrations) {
        Objects.requireNonNull(migrations, "migrations");
        Set<String> seen = new LinkedHashSet<>();
        for (Migration m : migrations) {
            if (!seen.add(m.id())) {
                throw OrmSyntax.schemaError("duplicate migration id `" + m.id() + "`");
            }
        }
    }
}
