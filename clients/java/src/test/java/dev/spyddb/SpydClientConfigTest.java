package dev.spyddb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import org.junit.jupiter.api.Test;

class SpydClientConfigTest {
    @Test
    void buildsAnHttpsClient() {
        try (SpydClient client = SpydClient.builder()
                .endpoint("https://localhost:8080")
                .token("token")
                .build()) {
            assertTrue(client.toString().contains("https://localhost:8080"));
        }
    }

    @Test
    void refusesPlaintextOffLoopback() {
        SpydException error = assertThrows(
                SpydException.class,
                () -> SpydClient.builder()
                        .endpoint("http://db.example.com:8080")
                        .token("token")
                        .allowPlaintext(true)
                        .build());
        assertEquals("client_config", error.code());
    }

    @Test
    void refusesPlaintextWithoutTheExplicitFlag() {
        assertThrows(
                SpydException.class,
                () -> SpydClient.builder()
                        .endpoint("http://127.0.0.1:8080")
                        .token("token")
                        .build());
        try (SpydClient client = SpydClient.builder()
                .endpoint("http://127.0.0.1:8080")
                .token("token")
                .allowPlaintext(true)
                .build()) {
            assertTrue(client.toString().contains("http://127.0.0.1:8080"));
        }
    }

    @Test
    void refusesAnEmptyToken() {
        assertThrows(
                SpydException.class,
                () -> SpydClient.builder().endpoint("https://localhost:8080").token("").build());
        assertThrows(
                SpydException.class,
                () -> SpydClient.builder().endpoint("https://localhost:8080").build());
    }

    @Test
    void refusesAPathAndBadLimits() {
        assertThrows(
                SpydException.class,
                () -> SpydClient.builder()
                        .endpoint("https://localhost:8080/prefix")
                        .token("token")
                        .build());
        assertThrows(
                SpydException.class,
                () -> SpydClient.builder()
                        .endpoint("https://localhost:8080")
                        .token("token")
                        .maxConcurrency(0)
                        .build());
        assertThrows(
                SpydException.class,
                () -> SpydClient.builder()
                        .endpoint("https://localhost:8080")
                        .token("token")
                        .requestTimeout(Duration.ZERO)
                        .build());
    }

    @Test
    void refusesCaAndCustomContextTogether() {
        assertThrows(
                SpydException.class,
                () -> SpydClient.builder()
                        .endpoint("https://localhost:8080")
                        .token("token")
                        .ca(java.nio.file.Path.of("ca.crt"))
                        .sslContext(javax.net.ssl.SSLContext.getDefault())
                        .build());
    }
}
