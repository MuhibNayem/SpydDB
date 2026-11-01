//! Cooperative cancellation for one running statement.
//!
//! A token is shared by the caller that wants to stop a statement and the
//! executor that is walking rows or writes. The executor checks the token at
//! the same points where it checks its deadline, so cancellation releases the
//! statement without leaving a partially applied write behind. The token is
//! deliberately one-shot: a cancelled token never becomes live again.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use sonic_core::SonicResult;

/// A handle that asks one statement to stop.
#[derive(Debug, Clone, Default)]
pub struct CancellationToken {
    cancelled: Arc<AtomicBool>,
}

impl CancellationToken {
    /// A token that is not cancelled.
    pub fn new() -> CancellationToken {
        CancellationToken::default()
    }

    /// Ask the statement to stop at its next cancellation check.
    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
    }

    /// Whether a cancellation was requested.
    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    pub(crate) fn check(&self) -> SonicResult<()> {
        if self.is_cancelled() {
            return Err(sonic_core::error::QueryError::Cancelled.into());
        }
        Ok(())
    }
}
