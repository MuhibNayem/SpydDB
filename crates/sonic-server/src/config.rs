//! The on-disk server configuration.
//!
//! The configuration deliberately separates the engine settings from the
//! credential table. A deployment can keep the file private and mount the
//! tokens from a secret manager, or use the binary's environment overrides in
//! a container. TLS material is loaded before the listener binds, so a
//! deployment cannot start in plaintext by accident.

use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use sonic_core::config::SonicConfig;
use sonic_core::{SonicError, SonicResult};

use crate::{ClientIdentity, ScramIdentity, ServerConfig, TenantQuota};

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
    /// Address to bind. Use a loopback address for plaintext development.
    #[serde(default = "default_bind")]
    pub bind_address: String,
    /// TCP port. Zero asks the operating system for a free port.
    #[serde(default = "default_port")]
    pub port: u16,
    /// Optional loopback address for health and metrics.
    #[serde(default)]
    pub metrics_bind: Option<String>,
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
    /// Failed authentications allowed per peer per window.
    #[serde(default)]
    pub auth_failure_limit: Option<usize>,
    /// Window for the authentication failure limiter.
    #[serde(default)]
    pub auth_failure_window: Option<Duration>,
    /// Accepted token credentials.
    #[serde(default)]
    pub tokens: Vec<ClientIdentity>,
    /// Accepted SCRAM credentials.
    #[serde(default)]
    pub scram: Vec<ScramIdentity>,
    /// Optional role created with full database privileges when missing.
    ///
    /// This exists for the first start of a new deployment. Remove it from
    /// the file after the roles have been provisioned.
    #[serde(default)]
    pub bootstrap_role: Option<String>,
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
            data_dir: default_data_dir(),
            bind_address: default_bind(),
            port: default_port(),
            metrics_bind: None,
            max_connections: None,
            wal_archive_dir: None,
            wal_archive_interval_secs: default_wal_interval(),
            tls: None,
            tenant_quotas: Vec::new(),
            auth_failure_limit: None,
            auth_failure_window: None,
            tokens: Vec::new(),
            scram: Vec::new(),
            bootstrap_role: None,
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
        if self.tokens.is_empty() && self.scram.is_empty() {
            return Err(SonicError::InvalidArgument(
                "the server configuration has no credentials".to_owned(),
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
        Ok(())
    }

    /// Build the engine configuration before opening the database.
    pub fn engine_config(&self) -> SonicConfig {
        let mut configuration = SonicConfig::default();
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
        configuration
    }

    /// Build the listener configuration passed to [`crate::Server::start`].
    pub fn server_config(&self) -> ServerConfig {
        ServerConfig {
            bind_address: self.bind_address.clone(),
            port: self.port,
            metrics_bind: self.metrics_bind.clone(),
            tenant_quotas: self.tenant_quotas.clone(),
            auth_failure_limit: self
                .auth_failure_limit
                .unwrap_or_else(|| ServerConfig::default().auth_failure_limit),
            auth_failure_window: self
                .auth_failure_window
                .unwrap_or_else(|| ServerConfig::default().auth_failure_window),
            tokens: self.tokens.clone(),
            scram: self.scram.clone(),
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
            ..ServerFileConfig::default()
        };
        std::fs::write(&path, serde_json::to_vec(&configuration).unwrap()).unwrap();
        let loaded = ServerFileConfig::load(&path).unwrap();
        assert_eq!(loaded.port, 5433);
        assert_eq!(loaded.tokens[0].user, "user");
        assert_eq!(loaded.server_config().metrics_bind, loaded.metrics_bind);
    }
}
