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

    /// Snapshot export and logical replication configuration.
    #[serde(default)]
    pub logical: LogicalConfig,

    /// Query execution settings.
    #[serde(default)]
    pub execution: ExecutionConfig,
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
        self.validate_storage()?;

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
        // A keyring is required only when column encryption is switched on;
        // `validate_storage` refuses that configuration when the path is
        // missing, so encryption is never silently accepted and ignored.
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

/// Smallest buffer pool that the storage engine accepts, in pages.
///
/// A split of the tree keeps several pages pinned at once, and a pool that
/// cannot hold them fails the split, and with it the flush.
pub const MIN_POOL_SIZE_PAGES: usize = 16;

/// Largest buffer pool that the storage engine accepts, in pages.
///
/// The bound keeps a mistyped setting from reserving an address range that the
/// process cannot back. It is 64 GiB at a page size of 16 KiB; a store that
/// needs more asks for it by changing the constant rather than by silently
/// starting with a pool that fails under its first write.
pub const MAX_POOL_SIZE_PAGES: usize = 1 << 22;

/// Largest number of frozen memtables that a writer may wait behind.
pub const MAX_IMMUTABLE_MEMTABLES: usize = 1 << 20;

/// Largest number of log segments that a log may keep.
pub const MAX_WAL_SEGMENTS: usize = 1 << 20;

/// Smallest memtable budget that the storage engine accepts, in bytes.
///
/// The budget has to hold the largest entry that the store accepts together
/// with the framing of the memtable.
pub const MIN_MEMTABLE_SIZE_BYTES: usize = 16 * 1024;

/// Smallest segment of the write-ahead log that the storage engine accepts,
/// in bytes.
pub const MIN_WAL_SEGMENT_SIZE: u64 = 4096;

/// The smallest a store may be limited to.
///
/// A store holds a metadata page, a root page and the pages of its data, so a
/// limit of a few pages leaves no room for anything.
pub const MIN_STORE_BYTES: u64 = 16 * crate::PAGE_SIZE as u64;

impl SonicConfig {
    /// Validate the settings that the storage engine reads, in every
    /// environment.
    ///
    /// A setting that the engine cannot honour is refused instead of being
    /// ignored: a store that silently ran without the compression or the page
    /// size that it was configured with would behave differently from what
    /// its operator was promised.
    pub fn validate_storage(&self) -> SonicResult<()> {
        if self.storage.page_size != crate::PAGE_SIZE
            || self.buffer_pool.page_size != crate::PAGE_SIZE
        {
            return Err(invalid(&format!(
                "the page size must be {} bytes; other page sizes are not supported",
                crate::PAGE_SIZE
            )));
        }
        if self.storage.direct_io {
            return Err(invalid("direct I/O is not supported yet"));
        }
        if self.buffer_pool.use_huge_pages {
            return Err(invalid(
                "huge pages for the buffer pool are not supported yet",
            ));
        }
        if self.wal.compress {
            return Err(invalid(
                "compression of the write-ahead log is not supported yet",
            ));
        }
        if self.buffer_pool.pool_size_pages < MIN_POOL_SIZE_PAGES {
            return Err(invalid(&format!(
                "the buffer pool needs at least {MIN_POOL_SIZE_PAGES} pages, got {}",
                self.buffer_pool.pool_size_pages
            )));
        }
        if self.buffer_pool.pool_size_pages > MAX_POOL_SIZE_PAGES {
            return Err(invalid(&format!(
                "the buffer pool holds at most {MAX_POOL_SIZE_PAGES} pages, got {}",
                self.buffer_pool.pool_size_pages
            )));
        }
        if self.memtable.max_size_bytes < MIN_MEMTABLE_SIZE_BYTES {
            return Err(invalid(&format!(
                "the memtable needs a budget of at least {MIN_MEMTABLE_SIZE_BYTES} bytes, got {}",
                self.memtable.max_size_bytes
            )));
        }
        if self.memtable.max_immutable_count == 0 {
            return Err(invalid(
                "at least one frozen memtable has to be allowed to wait for the flusher",
            ));
        }
        if self.memtable.max_immutable_count > MAX_IMMUTABLE_MEMTABLES {
            return Err(invalid(&format!(
                "at most {MAX_IMMUTABLE_MEMTABLES} frozen memtables may wait for the flusher, got {}",
                self.memtable.max_immutable_count
            )));
        }
        if self.wal.segment_size < MIN_WAL_SEGMENT_SIZE {
            return Err(invalid(&format!(
                "a log segment needs at least {MIN_WAL_SEGMENT_SIZE} bytes, got {}",
                self.wal.segment_size
            )));
        }
        if self.wal.max_segments < 2 {
            return Err(invalid(
                "the log has to be allowed to keep at least two segments",
            ));
        }
        if self.wal.max_segments > MAX_WAL_SEGMENTS {
            return Err(invalid(&format!(
                "the log keeps at most {MAX_WAL_SEGMENTS} segments, got {}",
                self.wal.max_segments
            )));
        }
        if !self.storage.sync_writes && self.wal.durability == WalDurability::Sync {
            return Err(invalid(
                "synchronous writes are switched off, but the log is configured for synchronous \
                 durability; choose the batch or the asynchronous durability instead",
            ));
        }
        if self.security.column_encryption_enabled && self.security.master_key_path.is_none() {
            return Err(invalid(
                "column encryption is enabled but no keyring path is configured",
            ));
        }
        // A store that may not grow past a few pages cannot hold anything, so
        // a limit that small is a mistake in the configuration rather than a
        // limit an operator meant.
        if self.storage.max_bytes > 0 && self.storage.max_bytes < MIN_STORE_BYTES {
            return Err(invalid(&format!(
                "the store may not grow past {MIN_STORE_BYTES} bytes, so a limit of {} bytes \
                 leaves no room for anything",
                self.storage.max_bytes
            )));
        }
        Ok(())
    }
}

fn invalid(message: &str) -> SonicError {
    SonicError::Config(ConfigError::Invalid(message.to_owned()))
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
    ///
    /// Reserved for the compaction of a later phase; Phase 1 does not read it.
    pub compaction_threads: usize,

    /// Hot-to-cold migration threshold (data older than this migrates to column store).
    ///
    /// Used by the opt-in server storage-tiering scheduler.
    pub hot_cold_threshold: Duration,

    /// Synchronise the log after every write.
    ///
    /// It has to agree with [`WalConfig::durability`]: switching it off
    /// requires the batch or the asynchronous durability, and production
    /// requires it switched on.
    pub sync_writes: bool,

    /// Whether a columnar scan may skip segments from their zone maps.
    #[serde(default = "default_true")]
    pub columnar_zone_maps: bool,

    /// Whether columnar scans use chunk predicates and column aggregates.
    #[serde(default = "default_true")]
    pub columnar_vectorized: bool,

    /// Whether the store is opened for reading only.
    ///
    /// A store that is opened for reading holds a shared lock, so that readers
    /// may share it and a writer is kept out. It serves the reads of the row
    /// store and refuses every write. It never writes to the log, never
    /// checkpoints and never repairs the store, so it can open a store that
    /// sits on a filesystem that no longer accepts writes.
    ///
    /// A store that is opened for reading shows the store as of its last
    /// checkpoint, because the records that the log holds and the tree has not
    /// received are not applied. A checkpoint that committed before a crash and
    /// that the store has not received yet IS applied, so that the reader
    /// never shows a store that is older than the newest complete image of it.
    pub read_only: bool,

    /// The largest the store may hold, in bytes.
    ///
    /// Zero means no limit. A write that would grow the store past this limit
    /// is refused before it reaches the log, so that the store never holds
    /// more than the operator allowed for it.
    ///
    /// The limit covers the pages that the store holds. The file that holds
    /// them is larger, because the engine reserves room in it for the pages
    /// that the store adds later, and the log and the staging area live beside
    /// it and are bounded by their own settings.
    pub max_bytes: u64,

    /// The free space the engine keeps on the filesystem for its own write
    /// path, in bytes.
    ///
    /// Zero means no reserve. The engine needs room for the log, for the copy
    /// of the pages that a checkpoint stages, and for the pages that the tree
    /// adds. A write that would eat into the reserve is refused, so that the
    /// engine cannot fill the filesystem of the host it runs on.
    ///
    /// A reserve of at least one log segment plus the largest checkpoint is
    /// what keeps the engine able to checkpoint.
    pub reserve_bytes: u64,

    /// Require the process memory to be locked with `mlockall`.
    ///
    /// When true, a host whose memlock limit cannot cover the process refuses
    /// to open the database instead of silently allowing pages to swap.
    #[serde(default)]
    pub lock_memory: bool,

    /// Path to the 32-byte storage encryption key.
    ///
    /// When set, pages, write-ahead log payloads, and the double-write
    /// staging area are encrypted with AES-256-GCM-SIV. The key file is not
    /// stored in the data directory. A store opened without the key cannot
    /// read encrypted contents, and a wrong key fails authentication.
    #[serde(default)]
    pub encryption_key_path: Option<PathBuf>,

    /// Old storage keys retained for decryption during a rotation pass.
    ///
    /// These keys never encrypt new data. They are needed while pages, log
    /// segments, or a committed staging area still carry ciphertext from the
    /// previous active key.
    #[serde(default)]
    pub encryption_old_key_paths: Vec<PathBuf>,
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
            columnar_zone_maps: true,
            columnar_vectorized: true,
            read_only: false,
            max_bytes: 0,
            reserve_bytes: 0,
            lock_memory: false,
            encryption_key_path: None,
            encryption_old_key_paths: Vec::new(),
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
    ///
    /// Reserved; the Phase 1 pool is not partitioned and does not read it.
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

    /// Number of log segments after which the engine checkpoints, so that the
    /// segments that the checkpoint covers can be released.
    ///
    /// The bound limits the space that the log takes on the disk and the time
    /// that a recovery spends replaying it.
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
///
/// Reserved for the transaction manager of Phase 5; Phase 1 does not read them.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransactionConfig {
    /// Default isolation level for new transactions.
    pub default_isolation: IsolationLevel,

    /// Maximum time a transaction can hold locks before being aborted.
    pub lock_timeout: Duration,

    /// Interval between garbage collection passes for old MVCC versions.
    pub gc_interval: Duration,

    /// Time-based retention for historical versions and point-in-time
    /// recovery. Zero disables the automatic collector.
    #[serde(default = "default_version_retention")]
    pub version_retention: Duration,

    /// Maximum number of concurrent active transactions.
    pub max_active_transactions: usize,
}

fn default_version_retention() -> Duration {
    Duration::from_secs(7 * 24 * 3600)
}

fn default_true() -> bool {
    true
}

impl Default for TransactionConfig {
    fn default() -> Self {
        Self {
            default_isolation: IsolationLevel::Snapshot,
            lock_timeout: Duration::from_secs(30),
            gc_interval: Duration::from_secs(60),
            version_retention: default_version_retention(),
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

/// Query execution settings.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ExecutionConfig {
    /// The most threads that one scan of one statement may use. Zero, the
    /// default, means one thread per available core, capped at eight; one
    /// makes every scan sequential.
    #[serde(default)]
    pub max_parallelism: usize,
}

/// Snapshot export and logical replication settings.
///
/// The change stream is always available to a consumer; these settings bound
/// what it costs. A stream that is never read records nothing, because the
/// capture is opened on first demand and a statement checks the switch once.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogicalConfig {
    /// Retain at most this many bytes of change log. Zero keeps every
    /// segment until an age floor or a consumer removes it.
    #[serde(default = "default_logical_max_bytes")]
    pub max_bytes: u64,

    /// Remove a change segment older than this once no slot needs it.
    #[serde(default = "default_logical_max_age")]
    pub max_age: Duration,
}

fn default_logical_max_bytes() -> u64 {
    256 * 1024 * 1024
}

fn default_logical_max_age() -> Duration {
    Duration::from_secs(24 * 3600)
}

impl Default for LogicalConfig {
    fn default() -> Self {
        Self {
            max_bytes: default_logical_max_bytes(),
            max_age: default_logical_max_age(),
        }
    }
}

/// Security subsystem settings.
///
/// Phase 1 implements none of these controls. The production check refuses a
/// configuration that switches one off, but switching one on does not protect
/// anything until the phase that implements it.
///
/// Column encryption is the exception: an operator cannot check whether the
/// data on the disk is encrypted, so a configuration that claims it is on is
/// refused outright rather than accepted and ignored.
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

    /// Maximum stored bytes per tenant, or zero for no limit.
    #[serde(default)]
    pub tenant_max_bytes: u64,

    /// Maximum rows per tenant, or zero for no limit.
    #[serde(default)]
    pub tenant_max_rows: u64,

    /// Enable RBAC.
    pub rbac_enabled: bool,

    /// Enable ABAC policy engine.
    pub abac_enabled: bool,

    /// Path to the master encryption key or KMS URI.
    pub master_key_path: Option<String>,

    /// Audit log retention duration. Zero keeps every segment forever.
    #[serde(default = "default_audit_retention")]
    pub audit_retention: Duration,

    /// Target size of one audit segment in bytes.
    #[serde(default = "default_audit_segment_bytes")]
    pub audit_segment_bytes: u64,

    /// Number of sealed audit segments kept regardless of their age.
    #[serde(default = "default_audit_min_sealed_segments")]
    pub audit_min_sealed_segments: usize,
}

fn default_audit_retention() -> Duration {
    Duration::from_secs(7 * 365 * 24 * 3600)
}

fn default_audit_segment_bytes() -> u64 {
    64 * 1024 * 1024
}

fn default_audit_min_sealed_segments() -> usize {
    1
}

impl Default for SecurityConfig {
    fn default() -> Self {
        Self {
            rls_enabled: true,
            // Column encryption is not implemented, and a configuration that
            // claims it is on would store plaintext. It is off by default and
            // refused when it is turned on, so that the default configuration
            // never claims a protection that is not there.
            column_encryption_enabled: false,
            field_masking_enabled: true,
            audit_enabled: true,
            multi_tenant_enabled: false,
            tenant_max_bytes: 0,
            tenant_max_rows: 0,
            rbac_enabled: true,
            abac_enabled: false,
            master_key_path: None,
            audit_retention: default_audit_retention(),
            audit_segment_bytes: default_audit_segment_bytes(),
            audit_min_sealed_segments: default_audit_min_sealed_segments(),
        }
    }
}

/// Network server settings (client-server mode).
///
/// Reserved for the server of Phase 6; Phase 1 does not read them.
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

    /// Client source networks that may connect, in CIDR form. An empty list
    /// accepts every peer.
    #[serde(default)]
    pub allowed_cidrs: Vec<String>,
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
            allowed_cidrs: Vec::new(),
        }
    }
}

/// Observability and telemetry settings.
///
/// Reserved for the telemetry of Phase 8; Phase 1 does not read them.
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
    fn settings_above_their_upper_bound_are_refused() {
        let mut config = SonicConfig::default();
        config.buffer_pool.pool_size_pages = MAX_POOL_SIZE_PAGES + 1;
        assert!(config.validate_storage().is_err());

        let mut config = SonicConfig::default();
        config.memtable.max_immutable_count = MAX_IMMUTABLE_MEMTABLES + 1;
        assert!(config.validate_storage().is_err());

        let mut config = SonicConfig::default();
        config.wal.max_segments = MAX_WAL_SEGMENTS + 1;
        assert!(config.validate_storage().is_err());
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
