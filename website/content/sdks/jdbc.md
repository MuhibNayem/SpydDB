# Java JDBC Driver (`dev.spyddb:spyddb-jdbc`)

The zero-dependency **JDBC 4.2** driver (`dev.spyddb:spyddb-jdbc`) speaks PostgreSQL Wire v3 over TLS so Spring Data JDBC, HikariCP, JDBI, Flyway, DBeaver, DataGrip, and BI connectors talk to SpydDB seamlessly.

## 1. Installation (Maven & Gradle)

```xml
<dependency>
  <groupId>dev.spyddb</groupId>
  <artifactId>spyddb-jdbc</artifactId>
  <version>0.1.0</version>
</dependency>
```

The driver auto-registers via JDBC 4 `ServiceLoader` / `DriverManager`, so `Class.forName` is unnecessary.

## 2. JDBC URL Format & TLS Properties

```text
jdbc:spyddb://host[:port]/database[?property=value&...]
```

| Property | Default | Description |
|---|---|---|
| `user` | URL userinfo | Authenticated user identifier |
| `password` | URL password / empty | Bearer token or SCRAM password |
| `sslmode` | `disable` (or `verify-full` if `ssl=true`) | `disable`, `require`, `verify-ca`, `verify-full` |
| `sslrootcert` | none | Path to PEM CA certificate file |
| `sslServerName` | none | Explicit TLS SNI / SAN hostname override |
| `connectTimeout` | `15000` | Socket connect timeout in milliseconds |

## 3. Complete Query, Prepared Statement & Transaction Example

```java
import java.math.BigDecimal;
import java.sql.*;
import java.util.Properties;

public class BillingJob {
    public static void main(String[] args) throws SQLException {
        String url = "jdbc:spyddb://127.0.0.1:5432/default";
        Properties props = new Properties();
        props.setProperty("user", "admin");
        props.setProperty("password", System.getenv("SPYD_TOKEN"));
        props.setProperty("sslmode", "verify-ca");
        props.setProperty("sslrootcert", "docker/tls/ca.crt");
        props.setProperty("sslServerName", "localhost");

        try (Connection conn = DriverManager.getConnection(url, props)) {
            conn.setAutoCommit(false);
            try {
                try (PreparedStatement insert = conn.prepareStatement(
                        "INSERT INTO invoices (id, customer, amount, status) VALUES (?, ?, ?, ?)")) {
                    insert.setLong(1, 501L);
                    insert.setString(2, "Ada Lovelace");
                    insert.setBigDecimal(3, new BigDecimal("299.00"));
                    insert.setString(4, "paid");
                    insert.executeUpdate();
                }

                try (PreparedStatement query = conn.prepareStatement(
                        "SELECT id, customer, amount FROM invoices WHERE status = ? ORDER BY id")) {
                    query.setString(1, "paid");
                    try (ResultSet rs = query.executeQuery()) {
                        while (rs.next()) {
                            System.out.printf("Invoice %d: %s (%s)%n",
                                rs.getLong("id"),
                                rs.getString("customer"),
                                rs.getBigDecimal("amount"));
                        }
                    }
                }

                conn.commit();
            } catch (SQLException ex) {
                conn.rollback();
                throw ex;
            }
        }
    }
}
```

## 4. Using with HikariCP Connection Pool

```java
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;

HikariConfig config = new HikariConfig();
config.setJdbcUrl("jdbc:spyddb://127.0.0.1:5432/default?sslmode=verify-ca&sslrootcert=/etc/spyd/ca.crt");
config.setUsername("app");
config.setPassword(System.getenv("SPYD_TOKEN"));
config.setMaximumPoolSize(20);
config.setConnectionTestQuery("SELECT 1");

try (HikariDataSource ds = new HikariDataSource(config);
     Connection conn = ds.getConnection()) {
    // Ready for Spring JdbcTemplate, jOOQ, or JDBI
}
```
