package dev.sonicdb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import org.junit.jupiter.api.Test;

class SonicClientConfigTest {
    @Test
    void buildsAnHttpsClient() {
        try (SonicClient client = SonicClient.builder()
                .endpoint("https://localhost:8080")
                .token("token")
                .build()) {
            assertTrue(client.toString().contains("https://localhost:8080"));
        }
    }

    @Test
    void refusesPlaintextOffLoopback() {
        SonicException error = assertThrows(
                SonicException.class,
                () -> SonicClient.builder()
                        .endpoint("http://db.example.com:8080")
                        .token("token")
                        .allowPlaintext(true)
                        .build());
        assertEquals("client_config", error.code());
    }

    @Test
    void refusesPlaintextWithoutTheExplicitFlag() {
        assertThrows(
                SonicException.class,
                () -> SonicClient.builder()
                        .endpoint("http://127.0.0.1:8080")
                        .token("token")
                        .build());
        try (SonicClient client = SonicClient.builder()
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
                SonicException.class,
                () -> SonicClient.builder().endpoint("https://localhost:8080").token("").build());
        assertThrows(
                SonicException.class,
                () -> SonicClient.builder().endpoint("https://localhost:8080").build());
    }

    @Test
    void refusesAPathAndBadLimits() {
        assertThrows(
                SonicException.class,
                () -> SonicClient.builder()
                        .endpoint("https://localhost:8080/prefix")
                        .token("token")
                        .build());
        assertThrows(
                SonicException.class,
                () -> SonicClient.builder()
                        .endpoint("https://localhost:8080")
                        .token("token")
                        .maxConcurrency(0)
                        .build());
        assertThrows(
                SonicException.class,
                () -> SonicClient.builder()
                        .endpoint("https://localhost:8080")
                        .token("token")
                        .requestTimeout(Duration.ZERO)
                        .build());
    }

    @Test
    void refusesCaAndCustomContextTogether() {
        assertThrows(
                SonicException.class,
                () -> SonicClient.builder()
                        .endpoint("https://localhost:8080")
                        .token("token")
                        .ca(java.nio.file.Path.of("ca.crt"))
                        .sslContext(javax.net.ssl.SSLContext.getDefault())
                        .build());
    }
}
