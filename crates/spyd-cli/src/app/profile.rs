//! Connection profiles: named contexts in a config file, plus cached logins.
//!
//! The file is `$SPYD_CONFIG`, else `$XDG_CONFIG_HOME/spyddb/config.toml`,
//! else `~/.config/spyddb/config.toml`. A value on the command line wins over
//! its `SPYD_*` environment variable, which wins over the profile, which wins
//! over the built-in default. Secrets are never stored in the file: a profile
//! names the environment variable that holds a token or password, and a login
//! caches its session token in a private (0600) state file.

use std::collections::BTreeMap;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use super::error::{CliError, CliResult};

/// One named connection context.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Profile {
    /// The query target: `spydwire://`, `spydwires://`, `http(s)://`,
    /// `grpc(s)://`, or `embedded:<dir>`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    /// The HTTP API used for administration, search, catalog, and cancel.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub http: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub database: Option<String>,
    /// `token`, `scram`, `password`, or `session` (a cached `login`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user: Option<String>,
    /// The environment variable that holds the token (default `SPYD_TOKEN`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_env: Option<String>,
    /// The environment variable that holds the password (default `SPYD_PASSWORD`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub password_env: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ca: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub server_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cert: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_secs: Option<u64>,
}

/// The whole config file.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConfigFile {
    /// The profile used when none is named.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current: Option<String>,
    #[serde(default)]
    pub profiles: BTreeMap<String, Profile>,
}

fn home() -> Option<PathBuf> {
    std::env::var_os("HOME").map(PathBuf::from)
}

/// Where the config file lives.
pub fn config_path() -> PathBuf {
    if let Some(path) = std::env::var_os("SPYD_CONFIG") {
        return PathBuf::from(path);
    }
    let base = std::env::var_os("XDG_CONFIG_HOME")
        .map(PathBuf::from)
        .or_else(|| home().map(|home| home.join(".config")))
        .unwrap_or_else(|| PathBuf::from("."));
    base.join("spyddb").join("config.toml")
}

/// Where per-user state (history, sessions) lives.
pub fn state_dir() -> PathBuf {
    std::env::var_os("XDG_STATE_HOME")
        .map(PathBuf::from)
        .or_else(|| home().map(|home| home.join(".local").join("state")))
        .unwrap_or_else(|| PathBuf::from("."))
        .join("spyddb")
}

impl ConfigFile {
    /// Read the config file; a missing file is an empty config.
    pub fn load() -> CliResult<ConfigFile> {
        let path = config_path();
        match std::fs::read_to_string(&path) {
            Ok(text) => toml::from_str(&text).map_err(|error| {
                CliError::Usage(format!("{} is not a valid config: {error}", path.display()))
            }),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(ConfigFile::default()),
            Err(error) => Err(CliError::Other(format!("{}: {error}", path.display()))),
        }
    }

    /// Write the config file privately, atomically.
    pub fn save(&self) -> CliResult<PathBuf> {
        let path = config_path();
        let text = toml::to_string_pretty(self)
            .map_err(|error| CliError::Other(format!("the config cannot be written: {error}")))?;
        write_private(&path, text.as_bytes())?;
        Ok(path)
    }

    /// The profile named `name`, or the current one, or none.
    pub fn select(&self, name: Option<&str>) -> CliResult<(Option<String>, Profile)> {
        match name.or(self.current.as_deref()) {
            Some(name) => match self.profiles.get(name) {
                Some(profile) => Ok((Some(name.to_owned()), profile.clone())),
                None if name == "default" && self.profiles.is_empty() => {
                    Ok((None, Profile::default()))
                }
                None => Err(CliError::Usage(format!(
                    "there is no profile `{name}` in {}",
                    config_path().display()
                ))),
            },
            None => Ok((None, Profile::default())),
        }
    }
}

/// Write `bytes` to `path` with owner-only permissions, via a temporary file.
pub fn write_private(path: &std::path::Path, bytes: &[u8]) -> CliResult<()> {
    use std::io::Write;
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let temporary = path.with_extension("tmp");
    let mut options = std::fs::OpenOptions::new();
    options.create(true).write(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(&temporary)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    std::fs::rename(&temporary, path)?;
    Ok(())
}

/// A cached session token from `spyd login`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CachedSession {
    pub token: String,
    pub user: String,
    pub roles: Vec<String>,
    /// Seconds since the epoch after which the token is no longer valid.
    pub expires_at: u64,
}

fn session_path(profile: Option<&str>) -> PathBuf {
    state_dir()
        .join("sessions")
        .join(format!("{}.json", profile.unwrap_or("default")))
}

fn now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs())
}

impl CachedSession {
    /// The unexpired session cached for `profile`, if any.
    pub fn load(profile: Option<&str>) -> Option<CachedSession> {
        let bytes = std::fs::read(session_path(profile)).ok()?;
        let session: CachedSession = serde_json::from_slice(&bytes).ok()?;
        (session.expires_at > now_secs() + 5).then_some(session)
    }

    /// Cache a session for `profile`.
    pub fn store(
        profile: Option<&str>,
        token: String,
        user: String,
        roles: Vec<String>,
        lifetime_secs: u64,
    ) -> CliResult<PathBuf> {
        let session = CachedSession {
            token,
            user,
            roles,
            expires_at: now_secs().saturating_add(lifetime_secs),
        };
        let path = session_path(profile);
        let bytes = serde_json::to_vec(&session)
            .map_err(|error| CliError::Other(format!("the session cannot be cached: {error}")))?;
        write_private(&path, &bytes)?;
        Ok(path)
    }

    /// Forget the session cached for `profile`.
    pub fn remove(profile: Option<&str>) -> bool {
        std::fs::remove_file(session_path(profile)).is_ok()
    }
}
