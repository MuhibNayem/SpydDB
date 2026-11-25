//! Errors that point at the text of the query that caused them.

use spyd_core::SpydError;
use spyd_core::error::QueryError;

use crate::token::Span;

/// An error of meaning, such as an unknown field or a mismatched type, at
/// `span` of `source`, with its line and column.
pub fn semantic_error(source: &str, span: Span, message: impl Into<String>) -> SpydError {
    let (line, column) = span.line_and_column(source);
    QueryError::TypeError(format!("line {line}, column {column}: {}", message.into())).into()
}

/// An error of a feature that SpydQL accepts but this build cannot carry
/// out yet, which names the phase that brings it.
pub fn not_available(source: &str, span: Span, feature: &str, phase: u8) -> SpydError {
    semantic_error(
        source,
        span,
        format!("{feature} is not available yet; it arrives with phase {phase} of SpydDB"),
    )
}
