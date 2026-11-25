package dev.spyddb.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class SpydDriverTlsUnitTest {
    @Test
    void parsesUrlQueryParametersWithoutBreakingDatabaseOrHost(
            @TempDir Path tempDir) throws Exception {
        Path ca = tempDir.resolve("ca.crt");
        Files.writeString(ca, "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n");

        SpydDriver.Endpoint withDb = SpydDriver.Endpoint.parse(
                "jdbc:spyddb://127.0.0.1:5432/app?sslmode=verify-full&sslrootcert="
                        + ca + "&sslServerName=localhost");
        assertEquals("127.0.0.1", withDb.host());
        assertEquals(5432, withDb.port());
        assertEquals("app", withDb.database());
        assertEquals("verify-full", withDb.queryParameters().get("sslmode"));
        assertEquals(ca.toString(), withDb.queryParameters().get("sslrootcert"));
        assertEquals("localhost", withDb.queryParameters().get("sslServerName"));

        SpydDriver.Endpoint withoutDb = SpydDriver.Endpoint.parse(
                "jdbc:spyddb://127.0.0.1:5432?sslrootcert=" + ca);
        assertEquals("127.0.0.1", withoutDb.host());
        assertEquals(5432, withoutDb.port());
        assertEquals("", withoutDb.database());
        assertEquals(ca.toString(), withoutDb.queryParameters().get("sslrootcert"));
    }

    @Test
    void parsesTlsPropertiesFailClosed(@TempDir Path tempDir) throws Exception {
        Path ca = tempDir.resolve("ca.crt");
        Files.writeString(ca, "dummy");

        SpydDriver.TlsConfig disabled = SpydDriver.TlsConfig.fromProperties(new Properties());
        assertFalse(disabled.enabled());
        assertNull(disabled.rootCert());

        Properties implicitVerifyFull = new Properties();
        implicitVerifyFull.setProperty("sslrootcert", ca.toString());
        implicitVerifyFull.setProperty("sslServerName", "localhost");
        SpydDriver.TlsConfig tls = SpydDriver.TlsConfig.fromProperties(implicitVerifyFull);
        assertTrue(tls.enabled());
        assertTrue(tls.verifyHostname());
        assertEquals(ca, tls.rootCert());
        assertEquals("localhost", tls.serverName());

        Properties badMode = new Properties();
        badMode.setProperty("sslmode", "allow");
        assertThrows(SQLException.class, () -> SpydDriver.TlsConfig.fromProperties(badMode));

        Properties missingCa = new Properties();
        missingCa.setProperty("sslmode", "verify-full");
        missingCa.setProperty("sslrootcert", tempDir.resolve("missing.crt").toString());
        assertThrows(SQLException.class, () -> SpydDriver.TlsConfig.fromProperties(missingCa));

        Properties conflict = new Properties();
        conflict.setProperty("sslmode", "disable");
        conflict.setProperty("ssl", "true");
        assertThrows(SQLException.class, () -> SpydDriver.TlsConfig.fromProperties(conflict));
    }

    @Test
    void sendsPostgresSslRequestAndFailsClosedWhenRefused() throws Exception {
        try (ServerSocket server = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            CompletableFuture<byte[]> receivedSslRequest = new CompletableFuture<>();
            Thread accept = new Thread(() -> {
                try (Socket client = server.accept()) {
                    InputStream in = client.getInputStream();
                    byte[] header = in.readNBytes(8);
                    receivedSslRequest.complete(header);
                    client.getOutputStream().write('N');
                    client.getOutputStream().flush();
                } catch (IOException failure) {
                    receivedSslRequest.completeExceptionally(failure);
                }
            });
            accept.start();

            String url = "jdbc:spyddb://127.0.0.1:" + server.getLocalPort() + "/app?sslmode=require";
            SQLException error = assertThrows(
                    SQLException.class, () -> DriverManager.getConnection(url, "app", "secret"));
            assertEquals("08001", error.getSQLState());

            byte[] packet = receivedSslRequest.get();
            ByteArrayOutputStream expected = new ByteArrayOutputStream();
            expected.write(new byte[] {0, 0, 0, 8, 4, (byte) 0xd2, 0x16, 0x2f});
            assertEquals(8, packet.length);
            assertEquals(expected.toByteArray()[0], packet[0]);
            assertEquals(expected.toByteArray()[3], packet[3]);
            assertEquals(expected.toByteArray()[4], packet[4]);
            assertEquals(expected.toByteArray()[5], packet[5]);
            assertEquals(expected.toByteArray()[6], packet[6]);
            assertEquals(expected.toByteArray()[7], packet[7]);
            accept.join(2_000);
        }
    }
}
