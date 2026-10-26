//! Configuration structures for SonicDB engine.
//!
//! All configuration values have sensible defaults suitable for embedded mode.
//! Server-mode and production deployments should tune these based on available
//! resources and workload characteristics.

use std::path::PathBuf;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::error::ConfigError;
use crate::{SonicError, SonicResult};

/// Deployment environment, used to enforce secure defaults.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum Environment {
    /// Development environment with relaxed requirements.
    #[default]
    Development,
    /// Production environment that refuses to start with insecure settings.
    Production,
}

/// Top-level configuration for a SonicDB instance.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SonicConfig {
    /// Environment the engine is running in.
    pub environment: Environment,

    /// Storage engine configuration.
    pub storage: StorageConfig,

    /// Buffer pool configuration.
    pub buffer_pool: BufferPoolConfig,

    /// WAL configuration.
    pub wal: WalConfig,

    /// MemTable configuration.
    pub memtable: MemTableConfig,

    /// Transaction manager configuration.
    pub transaction: TransactionConfig,

    /// Security configuration.
    pub security: SecurityConfig,

    /// Network server configuration (ignored in embedded mode).
    pub network: NetworkConfig,

    /// Observability / telemetry configuration.
    pub telemetry: TelemetryConfig,
}

impl SonicConfig {
    /// Validate the configuration against the rules of its environment.
    ///
    /// A production configuration must never start with plaintext transport,
    /// without row-level security, without the audit log, or without a master
    /// encryption key. Refusing to start is the only safe response, because a
    /// database that silently drops its security controls is worse than one
    /// that is unavailable.
    pub fn validate(&self) -> SonicResult<()> {
        if self.environment != Environment::Production {
            return Ok(());
        }

        if !self.security.rls_enabled {
            return Err(insecure("row-level security must be enabled in production"));
        }
        if !self.security.audit_enabled {
            return Err(insecure("the audit log must be enabled in production"));
        }
        if !self.security.rbac_enabled {
            return Err(insecure(
                "role-based access control must be enabled in production",
            ));
        }
        if self.security.column_encryption_enabled && self.security.master_key_path.is_none() {
            return Err(insecure(
                "column encryption is enabled but no master key path is configured",
            ));
        }
        if !self.network.tls_enabled {
            return Err(insecure("TLS must be enabled in production"));
        }
        if self.network.tls_cert_path.is_none() || self.network.tls_key_path.is_none() {
            return Err(insecure(
                "a TLS certificate and private key must be configured in production",
            ));
        }
        if self.network.mtls_enabled && self.network.mtls_ca_path.is_none() {
            return Err(insecure(
                "mutual TLS is enabled but no certificate authority is configured",
            ));
        }
        if !self.storage.sync_writes {
            return Err(insecure(
                "synchronous WAL writes must be enabled in production",
            ));
        }
        if self.wal.durability != WalDurability::Sync {
            return Err(insecure(
                "the write-ahead log must use synchronous durability in production",
            ));
        }

        Ok(())
    }
}

fn insecure(message: &str) -> SonicError {
    SonicError::Config(ConfigError::InsecureProduction(message.to_owned()))
}

/// Storage engine settings.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StorageConfig {
    /// Root directory for all data files.
    pub data_dir: PathBuf,

    /// Page size in bytes (must be a power of 2, minimum 4096).
    pub page_size: usize,

    /// Enable direct I/O (bypass OS page cache) for WAL writes.
    pub direct_io: bool,

    /// Background compaction thread count.
    pub compaction_threads: usize,

    /// Hot-to-cold migration threshold (data older than this migrates to column store).
    pub hot_cold_threshold: Duration,

    /// Enable fsync after every WAL write (strongest durability).
    pub sync_writes: bool,
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            data_dir: PathBuf::from("./sonicdb_data"),
            page_size: crate::PAGE_SIZE,
            direct_io: false,
            compaction_threads: 2,
            hot_cold_threshold: Duration::from_secs(24 * 3600), // 24 hours
            sync_writes: true,
        }
    }
}

/// Buffer pool manager settings (write-path only).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BufferPoolConfig {
    /// Total number of pages in the buffer pool.
    pub pool_size_pages: usize,

    /// Size of each buffer pool page in bytes (matches storage page size).
    pub page_size: usize,

    /// Enable huge pages (2MB) for the buffer pool arena.
    pub use_huge_pages: bool,

    /// Number of partitions for reducing lock contention.
    pub num_partitions: usize,
}

impl Default for BufferPoolConfig {
    fn default() -> Self {
        Self {
            pool_size_pages: 1024, // 1024 × 16KB = 16MB default
            page_size: crate::PAGE_SIZE,
            use_huge_pages: false,
            num_partitions: 16,
        }
    }
}

/// Write-Ahead Log settings.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WalConfig {
    /// Directory for WAL segment files (defaults to `{data_dir}/wal/`).
    pub wal_dir: Option<PathBuf>,

    /// Maximum WAL segment file size in bytes.
    pub segment_size: u64,

    /// Durability mode for WAL writes.
    pub durability: WalDurability,

    /// Group commit window: batch WAL writes within this duration.
    pub group_commit_interval: Duration,

    /// Maximum number of WAL segments to retain before recycling.
    pub max_segments: usize,

    /// Enable WAL compression (LZ4).
    pub compress: bool,
}

impl Default for WalConfig {
    fn default() -> Self {
        Self {
            wal_dir: None,
            segment_size: crate::WAL_SEGMENT_SIZE,
            durability: WalDurability::Sync,
            group_commit_interval: Duration::from_millis(1),
            max_segments: 64,
            compress: false,
        }
    }
}

/// WAL durability modes controlling fsync behavior.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum WalDurability {
    /// fsync every commit. Strongest durability, ~200μs latency on NVMe.
    Sync,

    /// Group commit: batch fsync within a configurable interval. ~1ms latency.
    Batch,

    /// Write to OS buffer only, no fsync. Fastest, risk of last-interval data loss.
    Async,
}

/// MemTable (in-memory write buffer) settings.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemTableConfig {
    /// Maximum MemTable size in bytes before triggering a flush.
    pub max_size_bytes: usize,

    /// Number of immutable MemTables allowed before blocking writes.
    pub max_immutable_count: usize,
}

impl Default for MemTableConfig {
    fn default() -> Self {
        Self {
            max_size_bytes: 64 * 1024 * 1024, // 64MB
            max_immutable_count: 4,
        }
    }
}

/// Transaction manager settings.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransactionConfig {
    /// Default isolation level for new transactions.
    pub default_isolation: IsolationLevel,

    /// Maximum time a transaction can hold locks before being aborted.
    pub lock_timeout: Duration,

    /// Interval between garbage collection passes for old MVCC versions.
    pub gc_interval: Duration,

    /// Maximum number of concurrent active transactions.
    pub max_active_transactions: usize,
}

impl Default for TransactionConfig {
    fn default() -> Self {
        Self {
            default_isolation: IsolationLevel::Snapshot,
            lock_timeout: Duration::from_secs(30),
            gc_interval: Duration::from_secs(10),
            max_active_transactions: 4096,
        }
    }
}

/// Transaction isolation levels supported by SonicDB.
///
/// These are tunable per-query via the `| consistency <level>` SonicQL syntax.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum IsolationLevel {
    /// Serializable Snapshot Isolation (SSI). Prevents all anomalies.
    Serializable,

    /// Snapshot isolation via MVCC. Prevents dirty and non-repeatable reads.
    Snapshot,

    /// Read committed. Only prevents dirty reads.
    ReadCommitted,

    /// Read-your-writes. Causal consistency for session-local writes.
    ReadYourWrites,

    /// Eventual consistency. No coordination, fastest reads.
    Eventual,
}

/// Security subsystem settings.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SecurityConfig {
    /// Enable Row-Level Security policy enforcement.
    pub rls_enabled: bool,

    /// Enable column-level encryption.
    pub column_encryption_enabled: bool,

    /// Enable field-level masking.
    pub field_masking_enabled: bool,

    /// Enable the immutable audit log.
    pub audit_enabled: bool,

    /// Enable multi-tenant namespace isolation.
    pub multi_tenant_enabled: bool,

    /// Enable RBAC.
    pub rbac_enabled: bool,

    /// Enable ABAC policy engine.
    pub abac_enabled: bool,

    /// Path to the master encryption key or KMS URI.
    pub master_key_path: Option<String>,

    /// Audit log retention duration.
    pub audit_retention: Duration,
}

impl Default for SecurityConfig {
    fn default() -> Self {
        Self {
            rls_enabled: true,
            column_encryption_enabled: true,
            field_masking_enabled: true,
            audit_enabled: true,
            multi_tenant_enabled: false,
            rbac_enabled: true,
            abac_enabled: false,
            master_key_path: None,
            audit_retention: Duration::from_secs(7 * 365 * 24 * 3600), // 7 years
        }
    }
}

/// Network server settings (client-server mode).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NetworkConfig {
    /// Bind address for the SonicWire binary protocol.
    pub bind_address: String,

    /// Port for the SonicWire binary protocol.
    pub port: u16,

    /// Bind address for the gRPC server.
    pub grpc_address: String,

    /// Port for the gRPC server.
    pub grpc_port: u16,

    /// Maximum number of concurrent client connections.
    pub max_connections: usize,

    /// Enable TLS 1.3 for all connections.
    pub tls_enabled: bool,

    /// Path to TLS certificate file (PEM).
    pub tls_cert_path: Option<String>,

    /// Path to TLS private key file (PEM).
    pub tls_key_path: Option<String>,

    /// Enable mutual TLS (client certificate verification).
    pub mtls_enabled: bool,

    /// Path to CA certificate for mTLS client verification.
    pub mtls_ca_path: Option<String>,
}

impl Default for NetworkConfig {
    fn default() -> Self {
        Self {
            bind_address: "127.0.0.1".to_owned(),
            port: 5433,
            grpc_address: "127.0.0.1".to_owned(),
            grpc_port: 5434,
            max_connections: 256,
            tls_enabled: false,
            tls_cert_path: None,
            tls_key_path: None,
            mtls_enabled: false,
            mtls_ca_path: None,
        }
    }
}

/// Observability and telemetry settings.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TelemetryConfig {
    /// Enable OpenTelemetry trace export.
    pub tracing_enabled: bool,

    /// OTLP endpoint for trace export.
    pub otlp_endpoint: Option<String>,

    /// Enable Prometheus-compatible metrics endpoint.
    pub metrics_enabled: bool,

    /// Prometheus metrics scrape port.
    pub metrics_port: u16,

    /// Minimum log level.
    pub log_level: String,

    /// Enable JSON-formatted structured logging.
    pub json_logs: bool,
}

impl Default for TelemetryConfig {
    fn default() -> Self {
        Self {
            tracing_enabled: false,
            otlp_endpoint: None,
            metrics_enabled: true,
            metrics_port: 9090,
            log_level: "info".to_owned(),
            json_logs: false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default_config() {
        let config = SonicConfig::default();
        assert_eq!(config.storage.page_size, crate::PAGE_SIZE);
        assert_eq!(config.buffer_pool.pool_size_pages, 1024);
        assert!(config.security.rls_enabled);
        assert_eq!(config.network.port, 5433);
        assert_eq!(
            config.transaction.default_isolation,
            IsolationLevel::Snapshot
        );
    }

    #[test]
    fn test_config_serialization_roundtrip() {
        let config = SonicConfig::default();
        let json = serde_json::to_string_pretty(&config).unwrap();
        let deserialized: SonicConfig = serde_json::from_str(&json).unwrap();
        assert_eq!(deserialized.storage.page_size, config.storage.page_size);
        assert_eq!(deserialized.network.port, config.network.port);
    }
}
