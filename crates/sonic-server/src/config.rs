//! The on-disk server configuration.
//!
//! The configuration deliberately separates the engine settings from the
//! credential table. A deployment can keep the file private and mount the
//! tokens from a secret manager, or use the binary's environment overrides in
//! a container. TLS material is loaded before the listener binds, so a
//! deployment cannot start in plaintext by accident.

use std::net::ToSocketAddrs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::{Deserialize, Serialize};

/// How often the idle sweep runs when the configuration names no interval.
fn default_sweep_millis() -> u64 {
    30_000
}

/// The same default, for the runtime configuration's own serde attribute.
pub(crate) fn default_sweep_millis_public() -> u64 {
    default_sweep_millis()
}
use sonic_core::config::{Environment, SonicConfig};
use sonic_core::{SonicError, SonicResult};

use crate::{
    ClientIdentity, IdentityConfig, ScramIdentity, ServerConfig, TenantQuota, WorkloadQuota,
};

/// Files that make up a TLS listener.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TlsFiles {
    /// PEM certificate chain.
    pub certificate: PathBuf,
    /// PEM private key.
    pub private_key: PathBuf,
    /// PEM CA used to verify client certificates when `mtls` is true.
    #[serde(default)]
    pub client_ca: Option<PathBuf>,
    /// Require a client certificate.
    #[serde(default)]
    pub mtls: bool,
}

/// The JSON file accepted by `sonic-server --config`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerFileConfig {
    /// Directory that owns the data, WAL, audit log, and spill files.
    #[serde(default = "default_data_dir")]
    pub data_dir: PathBuf,
    /// Deployment environment. Production applies the engine's security gate.
    #[serde(default)]
    pub environment: Environment,
    /// Address to bind. Use a loopback address for plaintext development.
    #[serde(default = "default_bind")]
    pub bind_address: String,
    /// TCP port. Zero asks the operating system for a free port.
    #[serde(default = "default_port")]
    pub port: u16,
    /// Optional loopback address for health and metrics.
    #[serde(default)]
    pub metrics_bind: Option<String>,
    /// Optional OTLP/HTTP collector base address.
    #[serde(default)]
    pub otlp_endpoint: Option<String>,
    /// The S3-compatible store that `s3://` locations read through.
    #[serde(default)]
    pub s3: Option<crate::ServerS3Config>,
    /// The Kafka cluster that `USING kafka` declarations read.
    #[serde(default)]
    pub kafka_bootstrap: Option<String>,
    /// How often the data streams' lifecycle policies run. Unset disables it.
    #[serde(default)]
    pub lifecycle_interval_secs: Option<u64>,
    /// How often the ingestion pipelines poll. Unset disables it.
    #[serde(default)]
    pub pipeline_interval_secs: Option<u64>,
    /// How often the transforms run. Unset disables it.
    #[serde(default)]
    pub transform_interval_secs: Option<u64>,
    /// How often the stream jobs run. Unset disables it.
    #[serde(default)]
    pub stream_job_interval_secs: Option<u64>,
    /// Maximum number of simultaneous connections.
    #[serde(default)]
    pub max_connections: Option<usize>,
    /// Optional directory refreshed by the background WAL archiver.
    #[serde(default)]
    pub wal_archive_dir: Option<PathBuf>,
    /// Seconds between background WAL archive refreshes.
    #[serde(default = "default_wal_interval")]
    pub wal_archive_interval_secs: u64,
    /// TLS material. Production configurations must set this.
    #[serde(default)]
    pub tls: Option<TlsFiles>,
    /// Per-tenant connection and active-query limits.
    #[serde(default)]
    pub tenant_quotas: Vec<TenantQuota>,
    /// Per-workload connection and active-query limits.
    #[serde(default)]
    pub workload_quotas: Vec<WorkloadQuota>,
    /// Failed authentications allowed per peer per window.
    #[serde(default)]
    pub auth_failure_limit: Option<usize>,
    /// Window for the authentication failure limiter.
    #[serde(default)]
    pub auth_failure_window: Option<Duration>,
    /// How long a database may go without a statement before it is closed, in
    /// milliseconds. Zero, the default, keeps every database open.
    #[serde(default)]
    pub idle_suspend_millis: u64,
    /// How often the idle sweep runs, in milliseconds.
    #[serde(default = "default_sweep_millis")]
    pub idle_sweep_millis: u64,
    /// Whether the default database may be suspended.
    #[serde(default)]
    pub suspend_default_database: bool,
    /// Accepted token credentials.
    #[serde(default)]
    pub tokens: Vec<ClientIdentity>,
    /// Accepted SCRAM credentials.
    #[serde(default)]
    pub scram: Vec<ScramIdentity>,
    /// Optional addressing for the authenticated HTTP query API.
    #[serde(default)]
    pub http_bind: Option<String>,
    /// Optional PostgreSQL-wire listener address.
    #[serde(default)]
    pub pgwire_bind: Option<String>,
    /// Optional gRPC listener address. Unset binds no gRPC socket.
    #[serde(default)]
    pub grpc_bind: Option<String>,
    /// Maximum decoded request accepted by the gRPC listener.
    #[serde(default)]
    pub grpc_max_request_bytes: Option<usize>,
    /// Maximum encoded response the gRPC listener will send.
    #[serde(default)]
    pub grpc_max_response_bytes: Option<usize>,
    /// Total seconds one gRPC call may take, including its response.
    #[serde(default)]
    pub grpc_request_timeout_secs: Option<u64>,
    /// Maximum rows one gRPC `Query` returns before it reports truncation.
    #[serde(default)]
    pub grpc_max_rows: Option<usize>,
    /// Directory that server-side `COPY ... TO/FROM 'file'` may use.
    #[serde(default)]
    pub copy_directory: Option<PathBuf>,
    /// Maximum JSON body accepted by the HTTP query API.
    #[serde(default)]
    pub http_max_body_bytes: Option<usize>,
    /// Maximum JSON response the HTTP query API will send.
    #[serde(default)]
    pub http_max_response_bytes: Option<usize>,
    /// Total seconds one HTTP request may take, including its response.
    #[serde(default)]
    pub http_request_timeout_secs: Option<u64>,
    /// Browser origins allowed to call the HTTP query API.
    #[serde(default)]
    pub http_cors_origins: Vec<String>,
    /// Target size of one audit segment in bytes.
    #[serde(default)]
    pub audit_segment_bytes: Option<u64>,
    /// Audit retention in seconds. Zero keeps every segment forever.
    #[serde(default)]
    pub audit_retention_secs: Option<u64>,
    /// Sealed audit segments kept regardless of their age.
    #[serde(default)]
    pub audit_min_sealed_segments: Option<usize>,
    /// Seconds between automatic version and chunk collection passes.
    #[serde(default)]
    pub version_gc_interval_secs: Option<u64>,
    /// Time-based version/PITR retention in seconds. Zero disables collection.
    #[serde(default)]
    pub version_retention_secs: Option<u64>,
    /// Seconds between automatic materialized-view refreshes. Unset disables
    /// the scheduler.
    #[serde(default)]
    pub materialized_refresh_interval_secs: Option<u64>,
    /// Seconds between bounded age-based row-to-column migration batches.
    /// Unset disables automatic tiering.
    #[serde(default)]
    pub tiering_interval_secs: Option<u64>,
    /// Age of the latest row write before automatic migration (default 24h).
    #[serde(default)]
    pub hot_cold_threshold_secs: Option<u64>,
    /// Primary-key entries inspected per migration tick (default 128, max 256).
    #[serde(default)]
    pub tiering_batch_rows: Option<usize>,
    /// Whether columnar scans may skip segments from their zone maps.
    #[serde(default)]
    pub columnar_zone_maps: Option<bool>,
    /// Whether columnar scans use chunk predicates and column aggregates.
    #[serde(default)]
    pub columnar_vectorized: Option<bool>,
    /// The most threads that one scan of one statement may use. Zero means
    /// one thread per available core; one makes every scan sequential.
    #[serde(default)]
    pub max_parallelism: Option<usize>,
    /// The byte budget of the logical change stream, in bytes.
    #[serde(default)]
    pub logical_max_bytes: Option<u64>,
    /// The age floor of the logical change stream, in seconds.
    #[serde(default)]
    pub logical_max_age_secs: Option<u64>,
    /// Optional role created with full database privileges when missing.
    ///
    /// This exists for the first start of a new deployment. Remove it from
    /// the file after the roles have been provisioned.
    #[serde(default)]
    pub bootstrap_role: Option<String>,
    /// Federated identity providers (JWT, OIDC, SAML, LDAP, Kerberos).
    #[serde(default)]
    pub identity: IdentityConfig,
}

fn default_data_dir() -> PathBuf {
    PathBuf::from("sonic-data")
}

fn default_bind() -> String {
    "127.0.0.1".to_owned()
}

fn default_port() -> u16 {
    5433
}

fn default_wal_interval() -> u64 {
    5
}

impl Default for ServerFileConfig {
    fn default() -> Self {
        ServerFileConfig {
            s3: None,
            kafka_bootstrap: None,
            lifecycle_interval_secs: None,
            pipeline_interval_secs: None,
            transform_interval_secs: None,
            stream_job_interval_secs: None,
            data_dir: default_data_dir(),
            environment: Environment::default(),
            bind_address: default_bind(),
            port: default_port(),
            metrics_bind: None,
            otlp_endpoint: None,
            max_connections: None,
            wal_archive_dir: None,
            wal_archive_interval_secs: default_wal_interval(),
            tls: None,
            tenant_quotas: Vec::new(),
            workload_quotas: Vec::new(),
            auth_failure_limit: None,
            auth_failure_window: None,
            http_bind: None,
            pgwire_bind: None,
            grpc_bind: None,
            grpc_max_request_bytes: None,
            grpc_max_response_bytes: None,
            grpc_request_timeout_secs: None,
            grpc_max_rows: None,
            copy_directory: None,
            http_max_body_bytes: None,
            http_max_response_bytes: None,
            http_request_timeout_secs: None,
            http_cors_origins: Vec::new(),
            audit_segment_bytes: None,
            audit_retention_secs: None,
            audit_min_sealed_segments: None,
            version_gc_interval_secs: None,
            version_retention_secs: None,
            materialized_refresh_interval_secs: None,
            tiering_interval_secs: None,
            hot_cold_threshold_secs: None,
            tiering_batch_rows: None,
            columnar_zone_maps: None,
            columnar_vectorized: None,
            max_parallelism: None,
            logical_max_bytes: None,
            logical_max_age_secs: None,
            idle_suspend_millis: 0,
            idle_sweep_millis: default_sweep_millis(),
            suspend_default_database: false,
            tokens: Vec::new(),
            scram: Vec::new(),
            bootstrap_role: None,
            identity: IdentityConfig::default(),
        }
    }
}

impl ServerFileConfig {
    /// Read and validate a JSON configuration file.
    pub fn load(path: &Path) -> SonicResult<ServerFileConfig> {
        let bytes = std::fs::read(path).map_err(|error| {
            SonicError::InvalidArgument(format!("the server configuration cannot be read: {error}"))
        })?;
        let configuration: ServerFileConfig = serde_json::from_slice(&bytes).map_err(|error| {
            SonicError::InvalidArgument(format!(
                "the server configuration is not valid JSON: {error}"
            ))
        })?;
        configuration.validate()?;
        Ok(configuration)
    }

    /// Validate the combinations that the server cannot safely correct.
    pub fn validate(&self) -> SonicResult<()> {
        if self.tokens.is_empty() && self.scram.is_empty() && !self.identity.has_provider() {
            return Err(SonicError::InvalidArgument(
                "the server configuration has no credentials".to_owned(),
            ));
        }
        if let Some(bytes) = self.audit_segment_bytes
            && bytes < 4096
        {
            return Err(SonicError::InvalidArgument(
                "the audit segment size must be at least 4096 bytes".to_owned(),
            ));
        }
        if let Some(seconds) = self.version_gc_interval_secs
            && seconds == 0
        {
            return Err(SonicError::InvalidArgument(
                "the version GC interval must be positive".to_owned(),
            ));
        }
        if self.tiering_interval_secs == Some(0)
            || self
                .tiering_batch_rows
                .is_some_and(|rows| !(1..=256).contains(&rows))
        {
            return Err(SonicError::InvalidArgument(
                "tiering needs a positive interval and batch_rows in 1..=256".to_owned(),
            ));
        }
        if let Some(seconds) = self.materialized_refresh_interval_secs
            && seconds == 0
        {
            return Err(SonicError::InvalidArgument(
                "the materialized-view refresh interval must be positive".to_owned(),
            ));
        }
        for identity in &self.scram {
            if identity.user.is_empty() {
                return Err(SonicError::InvalidArgument(
                    "a SCRAM credential has no user".to_owned(),
                ));
            }
        }
        for identity in &self.tokens {
            if identity.token.is_empty() {
                return Err(SonicError::InvalidArgument(
                    "a token credential is empty".to_owned(),
                ));
            }
            if identity.user.is_empty() {
                return Err(SonicError::InvalidArgument(
                    "a token credential has no user".to_owned(),
                ));
            }
        }
        if let Some(tls) = &self.tls {
            if !tls.certificate.exists() {
                return Err(SonicError::InvalidArgument(format!(
                    "the TLS certificate does not exist: {}",
                    tls.certificate.display()
                )));
            }
            if !tls.private_key.exists() {
                return Err(SonicError::InvalidArgument(format!(
                    "the TLS private key does not exist: {}",
                    tls.private_key.display()
                )));
            }
            if tls.mtls && tls.client_ca.is_none() {
                return Err(SonicError::InvalidArgument(
                    "mTLS needs a client CA path".to_owned(),
                ));
            }
            if let Some(ca) = &tls.client_ca
                && !ca.exists()
            {
                return Err(SonicError::InvalidArgument(format!(
                    "the client CA does not exist: {}",
                    ca.display()
                )));
            }
        }
        let loopback = self
            .bind_address
            .parse::<std::net::IpAddr>()
            .map(|address| address.is_loopback())
            .unwrap_or(self.bind_address == "localhost");
        if self.tls.is_none() && !loopback {
            return Err(SonicError::InvalidArgument(
                "plaintext binding is only allowed on a loopback address".to_owned(),
            ));
        }
        if self.environment == Environment::Production && self.tls.is_none() {
            return Err(SonicError::InvalidArgument(
                "a production configuration needs a TLS listener".to_owned(),
            ));
        }
        if let Some(bind) = &self.http_bind {
            let address = bind
                .to_socket_addrs()
                .map_err(|error| {
                    SonicError::InvalidArgument(format!(
                        "the HTTP bind address is invalid: {error}"
                    ))
                })?
                .next()
                .ok_or_else(|| {
                    SonicError::InvalidArgument(
                        "the HTTP bind address resolves to nothing".to_owned(),
                    )
                })?;
            if !address.ip().is_loopback() && self.tls.is_none() {
                return Err(SonicError::InvalidArgument(
                    "plaintext HTTP is only allowed on a loopback address".to_owned(),
                ));
            }
            if matches!(self.http_max_body_bytes, Some(0)) {
                return Err(SonicError::InvalidArgument(
                    "http_max_body_bytes must be positive".to_owned(),
                ));
            }
            if matches!(self.http_max_response_bytes, Some(0)) {
                return Err(SonicError::InvalidArgument(
                    "http_max_response_bytes must be positive".to_owned(),
                ));
            }
            if let Some(seconds) = self.http_request_timeout_secs
                && !(1..=3600).contains(&seconds)
            {
                return Err(SonicError::InvalidArgument(
                    "http_request_timeout_secs must be between 1 and 3600".to_owned(),
                ));
            }
            for origin in &self.http_cors_origins {
                if origin != "*" {
                    let valid = (origin.starts_with("http://") || origin.starts_with("https://"))
                        && !origin.contains(|character: char| character.is_control())
                        && origin.len() <= 256;
                    if !valid {
                        return Err(SonicError::InvalidArgument(format!(
                            "the CORS origin `{origin}` is not an http(s) origin"
                        )));
                    }
                }
            }
        }
        if let Some(bind) = &self.pgwire_bind {
            let address = bind
                .to_socket_addrs()
                .map_err(|error| {
                    SonicError::InvalidArgument(format!(
                        "the PostgreSQL bind address is invalid: {error}"
                    ))
                })?
                .next()
                .ok_or_else(|| {
                    SonicError::InvalidArgument(
                        "the PostgreSQL bind address resolves to nothing".to_owned(),
                    )
                })?;
            if !address.ip().is_loopback() && self.tls.is_none() {
                return Err(SonicError::InvalidArgument(
                    "plaintext PostgreSQL wire is only allowed on a loopback address".to_owned(),
                ));
            }
        }
        if let Some(bind) = &self.grpc_bind {
            let address = bind
                .to_socket_addrs()
                .map_err(|error| {
                    SonicError::InvalidArgument(format!(
                        "the gRPC bind address is invalid: {error}"
                    ))
                })?
                .next()
                .ok_or_else(|| {
                    SonicError::InvalidArgument(
                        "the gRPC bind address resolves to nothing".to_owned(),
                    )
                })?;
            if !address.ip().is_loopback() && self.tls.is_none() {
                return Err(SonicError::InvalidArgument(
                    "plaintext gRPC is only allowed on a loopback address".to_owned(),
                ));
            }
            if matches!(self.grpc_max_request_bytes, Some(0)) {
                return Err(SonicError::InvalidArgument(
                    "grpc_max_request_bytes must be positive".to_owned(),
                ));
            }
            if matches!(self.grpc_max_response_bytes, Some(0)) {
                return Err(SonicError::InvalidArgument(
                    "grpc_max_response_bytes must be positive".to_owned(),
                ));
            }
            if matches!(self.grpc_max_rows, Some(0)) {
                return Err(SonicError::InvalidArgument(
                    "grpc_max_rows must be positive".to_owned(),
                ));
            }
            if let Some(seconds) = self.grpc_request_timeout_secs
                && !(1..=3600).contains(&seconds)
            {
                return Err(SonicError::InvalidArgument(
                    "grpc_request_timeout_secs must be between 1 and 3600".to_owned(),
                ));
            }
        }
        if let Some(directory) = &self.copy_directory
            && !directory.is_dir()
        {
            return Err(SonicError::InvalidArgument(format!(
                "the COPY directory is not a directory: {}",
                directory.display()
            )));
        }
        crate::config_identity::validate(&self.identity, self.environment)?;
        self.engine_config().validate()?;
        Ok(())
    }

    /// Build the engine configuration before opening the database.
    pub fn engine_config(&self) -> SonicConfig {
        let mut configuration = SonicConfig {
            environment: self.environment,
            ..SonicConfig::default()
        };
        configuration.storage.data_dir = self.data_dir.clone();
        configuration.network.bind_address = self.bind_address.clone();
        configuration.network.port = self.port;
        if let Some(maximum) = self.max_connections {
            configuration.network.max_connections = maximum;
        }
        if let Some(tls) = &self.tls {
            configuration.network.tls_enabled = true;
            configuration.network.tls_cert_path = Some(tls.certificate.display().to_string());
            configuration.network.tls_key_path = Some(tls.private_key.display().to_string());
            configuration.network.mtls_enabled = tls.mtls;
            configuration.network.mtls_ca_path = tls
                .client_ca
                .as_ref()
                .map(|path| path.display().to_string());
        }
        if let Some(bytes) = self.audit_segment_bytes {
            configuration.security.audit_segment_bytes = bytes;
        }
        if let Some(seconds) = self.audit_retention_secs {
            configuration.security.audit_retention = Duration::from_secs(seconds);
        }
        if let Some(segments) = self.audit_min_sealed_segments {
            configuration.security.audit_min_sealed_segments = segments;
        }
        if let Some(seconds) = self.version_gc_interval_secs {
            configuration.transaction.gc_interval = Duration::from_secs(seconds);
        }
        if let Some(seconds) = self.version_retention_secs {
            configuration.transaction.version_retention = Duration::from_secs(seconds);
        }
        if let Some(seconds) = self.hot_cold_threshold_secs {
            configuration.storage.hot_cold_threshold = Duration::from_secs(seconds);
        }
        if let Some(zone_maps) = self.columnar_zone_maps {
            configuration.storage.columnar_zone_maps = zone_maps;
        }
        if let Some(vectorized) = self.columnar_vectorized {
            configuration.storage.columnar_vectorized = vectorized;
        }
        if let Some(parallelism) = self.max_parallelism {
            configuration.execution.max_parallelism =
                parallelism.min(sonic_query::exec::MAX_PARALLEL_WORKERS);
        }
        if let Some(bytes) = self.logical_max_bytes {
            configuration.logical.max_bytes = bytes;
        }
        if let Some(seconds) = self.logical_max_age_secs {
            configuration.logical.max_age = Duration::from_secs(seconds);
        }
        configuration
    }

    /// Build the listener configuration passed to [`crate::Server::start`].
    pub fn server_config(&self) -> ServerConfig {
        ServerConfig {
            bind_address: self.bind_address.clone(),
            port: self.port,
            metrics_bind: self.metrics_bind.clone(),
            otlp_endpoint: self.otlp_endpoint.clone(),
            s3: self.s3.clone(),
            kafka_bootstrap: self.kafka_bootstrap.clone(),
            lifecycle_interval_secs: self.lifecycle_interval_secs,
            pipeline_interval_secs: self.pipeline_interval_secs,
            transform_interval_secs: self.transform_interval_secs,
            stream_job_interval_secs: self.stream_job_interval_secs,
            tenant_quotas: self.tenant_quotas.clone(),
            workload_quotas: self.workload_quotas.clone(),
            auth_failure_limit: self
                .auth_failure_limit
                .unwrap_or_else(|| ServerConfig::default().auth_failure_limit),
            auth_failure_window: self
                .auth_failure_window
                .unwrap_or_else(|| ServerConfig::default().auth_failure_window),
            idle_suspend_millis: self.idle_suspend_millis,
            idle_sweep_millis: self.idle_sweep_millis,
            suspend_default_database: self.suspend_default_database,
            tokens: self.tokens.clone(),
            scram: self.scram.clone(),
            http_bind: self.http_bind.clone(),
            pgwire_bind: self.pgwire_bind.clone(),
            copy_directory: self.copy_directory.clone(),
            http_max_body_bytes: self
                .http_max_body_bytes
                .unwrap_or_else(|| ServerConfig::default().http_max_body_bytes),
            http_max_response_bytes: self
                .http_max_response_bytes
                .unwrap_or_else(|| ServerConfig::default().http_max_response_bytes),
            http_request_timeout: self
                .http_request_timeout_secs
                .map(Duration::from_secs)
                .unwrap_or_else(|| ServerConfig::default().http_request_timeout),
            http_cors_origins: self.http_cors_origins.clone(),
            grpc_bind: self.grpc_bind.clone(),
            grpc_max_request_bytes: self
                .grpc_max_request_bytes
                .unwrap_or_else(|| ServerConfig::default().grpc_max_request_bytes),
            grpc_max_response_bytes: self
                .grpc_max_response_bytes
                .unwrap_or_else(|| ServerConfig::default().grpc_max_response_bytes),
            grpc_request_timeout: self
                .grpc_request_timeout_secs
                .map(Duration::from_secs)
                .unwrap_or_else(|| ServerConfig::default().grpc_request_timeout),
            grpc_max_rows: self
                .grpc_max_rows
                .unwrap_or_else(|| ServerConfig::default().grpc_max_rows),
            identity: self.identity.clone(),
            ..ServerConfig::default()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn identity() -> ClientIdentity {
        ClientIdentity {
            token: "token".to_owned(),
            user: "user".to_owned(),
            roles: vec!["reader".to_owned()],
            tenant: None,
            attributes: Default::default(),
        }
    }

    #[test]
    fn a_plaintext_remote_binding_is_refused() {
        let mut configuration = ServerFileConfig {
            bind_address: "0.0.0.0".to_owned(),
            tokens: vec![identity()],
            ..ServerFileConfig::default()
        };
        assert!(configuration.validate().is_err());
        configuration.bind_address = "127.0.0.1".to_owned();
        configuration.validate().unwrap();
    }

    #[test]
    fn a_configuration_round_trips_through_json() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("server.json");
        let configuration = ServerFileConfig {
            data_dir: directory.path().join("data"),
            metrics_bind: Some("127.0.0.1:0".to_owned()),
            tokens: vec![identity()],
            workload_quotas: vec![WorkloadQuota {
                workload: "analytics".to_owned(),
                max_connections: 3,
                max_active_queries: 2,
                max_query_memory: 0,
                max_query_time_millis: 0,
                max_result_rows: 0,
            }],
            ..ServerFileConfig::default()
        };
        std::fs::write(&path, serde_json::to_vec(&configuration).unwrap()).unwrap();
        let loaded = ServerFileConfig::load(&path).unwrap();
        assert_eq!(loaded.port, 5433);
        assert_eq!(loaded.tokens[0].user, "user");
        assert_eq!(loaded.workload_quotas, configuration.workload_quotas);
        assert_eq!(loaded.server_config().metrics_bind, loaded.metrics_bind);
    }

    #[test]
    fn the_engine_receives_the_environment_from_the_file() {
        let configuration = ServerFileConfig {
            environment: Environment::Production,
            ..ServerFileConfig::default()
        };
        assert_eq!(
            configuration.engine_config().environment,
            Environment::Production
        );
    }

    #[test]
    fn a_production_configuration_without_tls_is_refused() {
        let configuration = ServerFileConfig {
            environment: Environment::Production,
            tokens: vec![identity()],
            ..ServerFileConfig::default()
        };
        let error = configuration.validate().unwrap_err();
        assert!(error.to_string().contains("TLS"), "{error}");
    }

    #[test]
    fn an_http_bind_off_loopback_needs_tls() {
        let mut configuration = ServerFileConfig {
            tokens: vec![identity()],
            http_bind: Some("0.0.0.0:8080".to_owned()),
            ..ServerFileConfig::default()
        };
        let error = configuration.validate().unwrap_err();
        assert!(error.to_string().contains("loopback"), "{error}");
        configuration.http_bind = Some("127.0.0.1:8080".to_owned());
        configuration.validate().unwrap();
    }

    #[test]
    fn the_http_settings_reach_the_listener() {
        let configuration = ServerFileConfig {
            tokens: vec![identity()],
            http_bind: Some("127.0.0.1:8080".to_owned()),
            http_max_body_bytes: Some(4096),
            http_max_response_bytes: Some(8192),
            http_request_timeout_secs: Some(5),
            http_cors_origins: vec!["https://app.example".to_owned()],
            ..ServerFileConfig::default()
        };
        let server = configuration.server_config();
        assert_eq!(server.http_bind.as_deref(), Some("127.0.0.1:8080"));
        assert_eq!(server.http_max_body_bytes, 4096);
        assert_eq!(server.http_max_response_bytes, 8192);
        assert_eq!(server.http_request_timeout, Duration::from_secs(5));
        assert_eq!(server.http_cors_origins, vec!["https://app.example"]);
    }

    #[test]
    fn an_invalid_http_limit_or_origin_is_refused() {
        let mut configuration = ServerFileConfig {
            tokens: vec![identity()],
            http_bind: Some("127.0.0.1:8080".to_owned()),
            ..ServerFileConfig::default()
        };
        configuration.http_max_body_bytes = Some(0);
        assert!(configuration.validate().is_err());
        configuration.http_max_body_bytes = None;
        configuration.http_max_response_bytes = Some(0);
        assert!(configuration.validate().is_err());
        configuration.http_max_response_bytes = None;
        configuration.http_request_timeout_secs = Some(0);
        assert!(configuration.validate().is_err());
        configuration.http_request_timeout_secs = Some(3601);
        assert!(configuration.validate().is_err());
        configuration.http_request_timeout_secs = Some(30);
        configuration.http_cors_origins = vec!["not an origin".to_owned()];
        assert!(configuration.validate().is_err());
        configuration.http_cors_origins = vec!["*".to_owned()];
        configuration.validate().unwrap();
    }

    #[test]
    fn the_postgresql_binding_reaches_the_listener() {
        let configuration = ServerFileConfig {
            tokens: vec![identity()],
            pgwire_bind: Some("127.0.0.1:5432".to_owned()),
            copy_directory: Some(PathBuf::from(".")),
            ..ServerFileConfig::default()
        };
        let server = configuration.server_config();
        assert_eq!(server.pgwire_bind.as_deref(), Some("127.0.0.1:5432"));
        assert_eq!(server.copy_directory, Some(PathBuf::from(".")));
    }

    #[test]
    fn the_grpc_settings_reach_the_listener() {
        let configuration = ServerFileConfig {
            tokens: vec![identity()],
            grpc_bind: Some("127.0.0.1:9090".to_owned()),
            grpc_max_request_bytes: Some(4096),
            grpc_max_response_bytes: Some(8192),
            grpc_request_timeout_secs: Some(5),
            grpc_max_rows: Some(100),
            ..ServerFileConfig::default()
        };
        let server = configuration.server_config();
        assert_eq!(server.grpc_bind.as_deref(), Some("127.0.0.1:9090"));
        assert_eq!(server.grpc_max_request_bytes, 4096);
        assert_eq!(server.grpc_max_response_bytes, 8192);
        assert_eq!(server.grpc_request_timeout, Duration::from_secs(5));
        assert_eq!(server.grpc_max_rows, 100);
    }

    #[test]
    fn a_configuration_without_grpc_bind_binds_no_grpc_listener() {
        let server = ServerFileConfig {
            tokens: vec![identity()],
            ..ServerFileConfig::default()
        }
        .server_config();
        assert!(server.grpc_bind.is_none());
    }

    #[test]
    fn a_grpc_bind_off_loopback_needs_tls() {
        let mut configuration = ServerFileConfig {
            tokens: vec![identity()],
            grpc_bind: Some("0.0.0.0:9090".to_owned()),
            ..ServerFileConfig::default()
        };
        let error = configuration.validate().unwrap_err();
        assert!(error.to_string().contains("loopback"), "{error}");
        configuration.grpc_bind = Some("127.0.0.1:9090".to_owned());
        configuration.validate().unwrap();
    }

    #[test]
    fn an_invalid_grpc_limit_or_timeout_is_refused() {
        let mut configuration = ServerFileConfig {
            tokens: vec![identity()],
            grpc_bind: Some("127.0.0.1:9090".to_owned()),
            ..ServerFileConfig::default()
        };
        configuration.grpc_max_request_bytes = Some(0);
        assert!(configuration.validate().is_err());
        configuration.grpc_max_request_bytes = None;
        configuration.grpc_max_response_bytes = Some(0);
        assert!(configuration.validate().is_err());
        configuration.grpc_max_response_bytes = None;
        configuration.grpc_max_rows = Some(0);
        assert!(configuration.validate().is_err());
        configuration.grpc_max_rows = None;
        configuration.grpc_request_timeout_secs = Some(0);
        assert!(configuration.validate().is_err());
        configuration.grpc_request_timeout_secs = Some(3601);
        assert!(configuration.validate().is_err());
        configuration.grpc_request_timeout_secs = Some(30);
        configuration.validate().unwrap();
    }

    #[test]
    fn a_copy_directory_that_is_not_a_directory_is_refused() {
        let directory = TempDir::new().unwrap();
        let file = directory.path().join("copy");
        std::fs::write(&file, b"not a directory").unwrap();
        let configuration = ServerFileConfig {
            tokens: vec![identity()],
            copy_directory: Some(file),
            ..ServerFileConfig::default()
        };
        assert!(configuration.validate().is_err());
    }

    #[test]
    fn the_audit_settings_reach_the_engine() {
        let configuration = ServerFileConfig {
            audit_segment_bytes: Some(8192),
            audit_retention_secs: Some(3600),
            audit_min_sealed_segments: Some(2),
            ..ServerFileConfig::default()
        };
        let engine = configuration.engine_config();
        assert_eq!(engine.security.audit_segment_bytes, 8192);
        assert_eq!(engine.security.audit_retention, Duration::from_secs(3600));
        assert_eq!(engine.security.audit_min_sealed_segments, 2);
    }

    #[test]
    fn tiering_settings_validate_bounds_and_reach_the_engine() {
        let mut configuration = ServerFileConfig {
            tokens: vec![identity()],
            tiering_interval_secs: Some(10),
            tiering_batch_rows: Some(64),
            hot_cold_threshold_secs: Some(3600),
            ..ServerFileConfig::default()
        };
        configuration.validate().unwrap();
        assert_eq!(
            configuration.engine_config().storage.hot_cold_threshold,
            Duration::from_secs(3600)
        );
        configuration.tiering_interval_secs = Some(0);
        assert!(configuration.validate().is_err());
        configuration.tiering_interval_secs = Some(10);
        for rows in [0, 257] {
            configuration.tiering_batch_rows = Some(rows);
            assert!(configuration.validate().is_err());
        }
    }

    #[test]
    fn the_version_gc_settings_reach_the_engine() {
        let configuration = ServerFileConfig {
            version_gc_interval_secs: Some(60),
            version_retention_secs: Some(3600),
            ..ServerFileConfig::default()
        };
        let engine = configuration.engine_config();
        assert_eq!(engine.transaction.gc_interval, Duration::from_secs(60));
        assert_eq!(
            engine.transaction.version_retention,
            Duration::from_secs(3600)
        );
    }

    #[test]
    fn the_columnar_acceleration_settings_reach_the_engine() {
        let configuration = ServerFileConfig {
            columnar_zone_maps: Some(false),
            columnar_vectorized: Some(true),
            ..ServerFileConfig::default()
        };
        let engine = configuration.engine_config();
        assert!(!engine.storage.columnar_zone_maps);
        assert!(engine.storage.columnar_vectorized);
    }

    #[test]
    fn a_zero_version_gc_interval_is_refused() {
        let mut configuration = ServerFileConfig {
            tokens: vec![identity()],
            version_gc_interval_secs: Some(0),
            ..ServerFileConfig::default()
        };
        assert!(configuration.validate().is_err());
        configuration.version_gc_interval_secs = Some(1);
        configuration.validate().unwrap();
    }

    #[test]
    fn an_audit_segment_below_the_floor_is_refused() {
        let mut configuration = ServerFileConfig {
            tokens: vec![identity()],
            audit_segment_bytes: Some(4095),
            ..ServerFileConfig::default()
        };
        assert!(configuration.validate().is_err());
        configuration.audit_segment_bytes = Some(4096);
        configuration.validate().unwrap();
        configuration.audit_segment_bytes = Some(0);
        assert!(configuration.validate().is_err());
    }
}
