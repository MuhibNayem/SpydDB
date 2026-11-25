package dev.spyddb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

@EnabledIfEnvironmentVariable(named = "SPYD_WIRE_URL", matches = ".+")
class SpydWireClientIntegrationTest {
    private static SpydWireClient client() {
        String rawUrl = System.getenv("SPYD_WIRE_URL");
        SpydWireClient.Builder builder =
                SpydWireClient.parseUri(rawUrl).requestTimeout(Duration.ofSeconds(20));
        String token = System.getenv("SPYD_TOKEN");
        if (token != null && !token.isBlank()) {
            builder.token(token);
        }
        String ca = System.getenv("SPYD_CA");
        if (ca != null && !ca.isBlank()) {
            builder.ca(Path.of(ca));
        }
        String serverName = System.getenv("SPYD_SERVER_NAME");
        if (serverName != null && !serverName.isBlank()) {
            builder.serverName(serverName);
        }
        return builder.build();
    }

    @Test
    void pingQueryPreparedAndTransactionsOverTls() {
        String col = "java_wire_" + Math.abs(System.nanoTime() % 1_000_000_000L);
        try (SpydWireClient client = client()) {
            client.ping();
            client.execute("drop collection if exists " + col);
            try {
                client.execute(
                        "create collection " + col + " { id: u64 primary, name: string(40) }");
                client.execute(
                        col + " | insert [{ id: 1, name: $1 }, { id: 2, name: $2 }]",
                        SpydValue.string("Ada"),
                        SpydValue.string("Grace"));

                try (SpydWireClient.PreparedHandle stmt =
                        client.prepare(col + " | where id == $1 | pick id, name")) {
                    assertTrue(stmt.readOnly());
                    SpydResult r1 = stmt.query(SpydValue.u64(1));
                    assertEquals(1, r1.size());
                    assertEquals("Ada", r1.row(0).getString("name"));

                    SpydResult r2 = stmt.query(SpydValue.u64(2));
                    assertEquals(1, r2.size());
                    assertEquals("Grace", r2.row(0).getString("name"));

                    // DDL triggers statement_expired -> auto-reprepare transparently!
                    client.execute("alter collection " + col + " { add note: text }");
                    SpydResult afterDdl = stmt.query(SpydValue.u64(2));
                    assertEquals("Grace", afterDdl.row(0).getString("name"));
                }

                try (SpydWireClient.TransactionHandle tx = client.beginTransaction()) {
                    tx.execute(col + " | insert [{ id: 3, name: \"RolledBack\" }]");
                    tx.rollback();
                }
                assertEquals(2, client.query(col + " | pick id").size());

                try (SpydWireClient.TransactionHandle tx = client.beginTransaction()) {
                    tx.execute(col + " | insert [{ id: 4, name: \"Committed\" }]");
                    tx.commit();
                }
                assertEquals(3, client.query(col + " | pick id").size());
                assertThrows(
                        SpydException.class,
                        () -> client.query("missing_col_xyz | pick id"));
            } finally {
                client.execute("drop collection if exists " + col);
            }
        }
    }
}
