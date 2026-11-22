//! What a connector reports when it cannot answer.

use std::fmt;

/// The result of a connector operation.
pub type ConnectResult<T> = Result<T, ConnectError>;

/// Why a connector could not answer.
///
/// The distinction that matters to a caller is whether trying again might work.
/// A statement that reads an external table and meets a [`Retryable`] error may
/// try once more; one that meets [`Permanent`] must fail, because repeating it
/// would fail the same way and hide the reason.
///
/// [`Retryable`]: ConnectError::Retryable
/// [`Permanent`]: ConnectError::Permanent
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConnectError {
    /// A temporary condition: a timeout, a broker that is rebalancing, a
    /// throttled request. Trying again may succeed.
    Retryable {
        /// What failed, in the terms of the system that failed.
        message: String,
        /// How long the connector suggests waiting, when it suggests anything.
        retry_after_ms: Option<u64>,
    },
    /// A condition that will not change: a malformed URL, a missing credential,
    /// a schema that does not match the data.
    Permanent {
        /// What failed, and what the caller could change.
        message: String,
    },
    /// The source cannot express something the statement asked for.
    ///
    /// This is separate from [`Permanent`] because the caller's answer is
    /// different: it should push the work into the engine rather than fail the
    /// statement, which is what a filter on an unindexed column does.
    ///
    /// [`Permanent`]: ConnectError::Permanent
    Unsupported {
        /// What was asked for.
        feature: String,
    },
    /// The bytes are not what the format says they are.
    Corrupt {
        /// What was being read and what was wrong with it.
        message: String,
    },
}

impl ConnectError {
    /// A temporary failure.
    pub fn retryable(message: impl Into<String>) -> ConnectError {
        ConnectError::Retryable {
            message: message.into(),
            retry_after_ms: None,
        }
    }

    /// A temporary failure with a suggested wait.
    pub fn throttled(message: impl Into<String>, retry_after_ms: u64) -> ConnectError {
        ConnectError::Retryable {
            message: message.into(),
            retry_after_ms: Some(retry_after_ms),
        }
    }

    /// A failure that will not change on its own.
    pub fn permanent(message: impl Into<String>) -> ConnectError {
        ConnectError::Permanent {
            message: message.into(),
        }
    }

    /// Something the connector cannot do.
    pub fn unsupported(feature: impl Into<String>) -> ConnectError {
        ConnectError::Unsupported {
            feature: feature.into(),
        }
    }

    /// Bytes that do not match their format.
    pub fn corrupt(message: impl Into<String>) -> ConnectError {
        ConnectError::Corrupt {
            message: message.into(),
        }
    }

    /// Whether trying again might succeed.
    pub fn is_retryable(&self) -> bool {
        matches!(self, ConnectError::Retryable { .. })
    }

    /// The suggested wait before trying again, when there is one.
    pub fn retry_after_ms(&self) -> Option<u64> {
        match self {
            ConnectError::Retryable {
                retry_after_ms, ..
            } => *retry_after_ms,
            _ => None,
        }
    }
}

impl fmt::Display for ConnectError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ConnectError::Retryable {
                message,
                retry_after_ms,
            } => match retry_after_ms {
                Some(wait) => write!(formatter, "{message} (retry after {wait} ms)"),
                None => write!(formatter, "{message} (retryable)"),
            },
            ConnectError::Permanent { message } => write!(formatter, "{message}"),
            ConnectError::Unsupported { feature } => {
                write!(formatter, "a connector cannot {feature}")
            }
            ConnectError::Corrupt { message } => write!(formatter, "malformed data: {message}"),
        }
    }
}

impl std::error::Error for ConnectError {}

impl From<std::io::Error> for ConnectError {
    fn from(error: std::io::Error) -> ConnectError {
        // A refused or timed-out connection may succeed later; a missing file
        // will not.
        match error.kind() {
            std::io::ErrorKind::TimedOut
            | std::io::ErrorKind::Interrupted
            | std::io::ErrorKind::WouldBlock
            | std::io::ErrorKind::ConnectionRefused
            | std::io::ErrorKind::ConnectionReset
            | std::io::ErrorKind::ConnectionAborted => ConnectError::retryable(error.to_string()),
            _ => ConnectError::permanent(error.to_string()),
        }
    }
}
