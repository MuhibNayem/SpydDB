//! Connection profiles and XDG configuration persistence.

use std::fs;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use spyd_wire::DEFAULT_PORT;

/// Environment badge for visual safety cues (never color alone: shown with label).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum Environment {
    #[default]
    Local,
    Development,
    Staging,
    Production,
}

impl Environment {
    pub fn label(self) -> &'static str {
        match self {
            Environment::Local => "LOCAL",
            Environment::Development => "DEV",
            Environment::Staging => "STAGE",
            Environment::Production => "PROD",
        }
    }
}

/// How SpydStudio connects to a SpydDB instance.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ConnectionTarget {
    /// Open a local SpydDB data directory directly in-process.
    Embedded {
        data_dir: PathBuf,
        #[serde(default)]
        read_only: bool,
        #[serde(default)]
        encryption_key_path: Option<PathBuf>,
    },
    /// Connect to a `spyd-server` listener over SpydWire TCP/TLS.
    SpydWire {
        host: String,
        port: u16,
        #[serde(default)]
        auth: WireAuth,
        #[serde(default)]
        tls_ca_path: Option<PathBuf>,
        #[serde(default)]
        tls_server_name: Option<String>,
        #[serde(default = "default_timeout_secs")]
        timeout_secs: u64,
    },
}

fn default_timeout_secs() -> u64 {
    30
}

/// Authentication method for SpydWire connections.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "method", rename_all = "snake_case")]
pub enum WireAuth {
    /// Static bearer token or env var (`$SPYD_TOKEN`).
    Token { token: String },
    /// Username and password (`AuthenticatePassword`).
    Password { user: String, password: String },
}

impl Default for WireAuth {
    fn default() -> Self {
        WireAuth::Token {
            token: String::new(),
        }
    }
}

/// A saved connection profile.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConnectionProfile {
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub environment: Environment,
    pub target: ConnectionTarget,
}

impl ConnectionProfile {
    /// Create a default local embedded profile.
    pub fn new_embedded(name: impl Into<String>, data_dir: PathBuf) -> Self {
        let name = name.into();
        let id = format!(
            "emb-{}",
            chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0)
        );
        Self {
            id,
            name,
            environment: Environment::Local,
            target: ConnectionTarget::Embedded {
                data_dir,
                read_only: false,
                encryption_key_path: None,
            },
        }
    }

    /// Create a default SpydWire remote profile.
    pub fn new_spydwire(name: impl Into<String>, host: impl Into<String>, port: u16) -> Self {
        let name = name.into();
        let id = format!(
            "wire-{}",
            chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0)
        );
        Self {
            id,
            name,
            environment: Environment::Development,
            target: ConnectionTarget::SpydWire {
                host: host.into(),
                port,
                auth: WireAuth::Token {
                    token: String::new(),
                },
                tls_ca_path: None,
                tls_server_name: None,
                timeout_secs: default_timeout_secs(),
            },
        }
    }

    /// Validate profile fields before attempting a connection.
    pub fn validate(&self) -> Result<(), String> {
        if self.name.trim().is_empty() {
            return Err("Connection profile name cannot be empty.".to_owned());
        }
        match &self.target {
            ConnectionTarget::Embedded { data_dir, .. } => {
                if data_dir.as_os_str().is_empty() {
                    return Err("Embedded data directory path cannot be empty.".to_owned());
                }
            }
            ConnectionTarget::SpydWire {
                host,
                port,
                auth,
                tls_ca_path,
                tls_server_name,
                ..
            } => {
                if host.trim().is_empty() {
                    return Err("Host cannot be empty.".to_owned());
                }
                if *port == 0 {
                    return Err("Port must be between 1 and 65535.".to_owned());
                }
                match auth {
                    WireAuth::Token { token } if token.trim().is_empty() => {
                        return Err(
                            "Token cannot be empty (you may use $ENV_VAR indirection).".to_owned()
                        );
                    }
                    WireAuth::Password { user, password }
                        if user.trim().is_empty() || password.is_empty() =>
                    {
                        return Err("Username and password are required.".to_owned());
                    }
                    _ => {}
                }
                if tls_ca_path.is_some()
                    && tls_server_name
                        .as_deref()
                        .map(str::trim)
                        .unwrap_or("")
                        .is_empty()
                {
                    return Err(
                        "TLS CA certificate requires a server_name for certificate verification."
                            .to_owned(),
                    );
                }
            }
        }
        Ok(())
    }

    /// Human-readable target summary for UI lists and status bar.
    pub fn summary(&self) -> String {
        match &self.target {
            ConnectionTarget::Embedded {
                data_dir,
                read_only,
                ..
            } => {
                let ro = if *read_only { " (read-only)" } else { "" };
                format!("embedded://{}{ro}", data_dir.display())
            }
            ConnectionTarget::SpydWire {
                host,
                port,
                tls_ca_path,
                ..
            } => {
                let scheme = if tls_ca_path.is_some() {
                    "spydwire+tls"
                } else {
                    "spydwire"
                };
                format!("{scheme}://{host}:{port}")
            }
        }
    }
}

/// Resolve `$ENV_VAR` indirection for tokens so secrets can live in env vars.
pub fn resolve_secret(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if let Some(var_name) = trimmed.strip_prefix('$') {
        if var_name.is_empty() {
            return Err("Environment variable name after `$` is empty.".to_owned());
        }
        std::env::var(var_name)
            .map_err(|_| format!("Environment variable `{var_name}` is not set."))
    } else {
        Ok(raw.to_owned())
    }
}

/// Persisted profile store.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProfileStore {
    pub version: u32,
    pub profiles: Vec<ConnectionProfile>,
}

impl Default for ProfileStore {
    fn default() -> Self {
        let default_data_dir = default_sandbox_dir();
        Self {
            version: 1,
            profiles: vec![
                ConnectionProfile {
                    id: "default-sandbox".to_owned(),
                    name: "Local Sandbox (Embedded)".to_owned(),
                    environment: Environment::Local,
                    target: ConnectionTarget::Embedded {
                        data_dir: default_data_dir,
                        read_only: false,
                        encryption_key_path: None,
                    },
                },
                ConnectionProfile {
                    id: "default-local-server".to_owned(),
                    name: "Local spyd-server".to_owned(),
                    environment: Environment::Development,
                    target: ConnectionTarget::SpydWire {
                        host: "127.0.0.1".to_owned(),
                        port: DEFAULT_PORT,
                        auth: WireAuth::Token {
                            token: "$SPYD_TOKEN".to_owned(),
                        },
                        tls_ca_path: None,
                        tls_server_name: None,
                        timeout_secs: default_timeout_secs(),
                    },
                },
            ],
        }
    }
}

/// Default XDG path for the sandbox data directory.
pub fn default_sandbox_dir() -> PathBuf {
    dirs::data_local_dir()
        .unwrap_or_else(std::env::temp_dir)
        .join("spyd-studio")
        .join("sandbox-db")
}

/// Default XDG path for saved connection profiles.
pub fn default_profiles_path() -> PathBuf {
    dirs::config_dir()
        .unwrap_or_else(std::env::temp_dir)
        .join("spyd-studio")
        .join("profiles.json")
}

impl ProfileStore {
    /// Load profiles from disk, falling back to sensible defaults if absent.
    pub fn load_from(path: &Path) -> Self {
        match fs::read_to_string(path) {
            Ok(text) => serde_json::from_str(&text).unwrap_or_default(),
            Err(_) => Self::default(),
        }
    }

    /// Save profiles atomically to disk with restrictive permissions on Unix.
    pub fn save_to(&self, path: &Path) -> Result<(), String> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)
                .map_err(|err| format!("Failed to create config directory: {err}"))?;
        }
        let body = serde_json::to_string_pretty(self)
            .map_err(|err| format!("Failed to serialize profiles: {err}"))?;
        let tmp = path.with_extension("json.tmp");
        fs::write(&tmp, body).map_err(|err| format!("Failed to write temp profiles: {err}"))?;

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = fs::set_permissions(&tmp, fs::Permissions::from_mode(0o600));
        }

        fs::rename(&tmp, path).map_err(|err| format!("Failed to persist profiles: {err}"))
    }
}
