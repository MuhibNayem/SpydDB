//! Errors and the exit codes scripts can rely on.

use std::fmt;
use std::process::ExitCode;

/// Why a command failed, which decides its exit code.
#[derive(Debug)]
pub enum CliError {
    /// The command line or its input was wrong (exit 2, like a usage error).
    Usage(String),
    /// Authentication failed or the caller lacks a privilege (exit 3).
    Auth(String),
    /// The named object does not exist (exit 4).
    NotFound(String),
    /// The server could not be reached, or TLS failed (exit 5).
    Connection(String),
    /// The server refused or failed the request (exit 1).
    Server {
        status: u16,
        code: String,
        message: String,
    },
    /// Interrupted by Ctrl-C (exit 130).
    Interrupted,
    /// Anything else (exit 1).
    Other(String),
}

impl CliError {
    /// The process exit code for this error.
    pub fn exit_code(&self) -> ExitCode {
        ExitCode::from(match self {
            CliError::Usage(_) => 2,
            CliError::Auth(_) => 3,
            CliError::NotFound(_) => 4,
            CliError::Connection(_) => 5,
            CliError::Interrupted => 130,
            CliError::Server { .. } | CliError::Other(_) => 1,
        })
    }

    /// Classify an HTTP error answer.
    pub fn from_status(status: u16, code: String, message: String) -> CliError {
        match status {
            401 | 403 => CliError::Auth(message),
            404 => CliError::NotFound(message),
            _ => CliError::Server {
                status,
                code,
                message,
            },
        }
    }

    /// Classify an engine or wire error.
    pub fn from_spyd(error: spyd_core::SpydError) -> CliError {
        use spyd_core::SpydError;
        match error {
            SpydError::Security(error) => CliError::Auth(error.to_string()),
            SpydError::Io(error) => CliError::Connection(error.to_string()),
            SpydError::InvalidArgument(message) => CliError::Usage(message),
            other => CliError::Other(other.to_string()),
        }
    }
}

impl fmt::Display for CliError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CliError::Usage(message)
            | CliError::Auth(message)
            | CliError::NotFound(message)
            | CliError::Connection(message)
            | CliError::Other(message) => formatter.write_str(message),
            CliError::Server {
                status,
                code,
                message,
            } => write!(formatter, "{message} ({code}, HTTP {status})"),
            CliError::Interrupted => formatter.write_str("interrupted"),
        }
    }
}

impl std::error::Error for CliError {}

impl From<std::io::Error> for CliError {
    fn from(error: std::io::Error) -> Self {
        CliError::Other(error.to_string())
    }
}

/// The result of a command.
pub type CliResult<T> = Result<T, CliError>;
