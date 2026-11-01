//! SonicQL: the query language of SonicDB.
//!
//! A query travels through the stages of this crate in order: the lexer
//! turns its text into tokens, the parser turns the tokens into a syntax
//! tree, the analyzer resolves names and checks types against the catalog,
//! the planner and the optimizer turn the tree into a plan, and the executor
//! runs the plan against the storage engine.

pub mod analyzer;
pub mod ast;
mod audit;
mod cancel;
pub mod catalog;
mod catalog_image;
mod columnar;
pub mod database;
pub mod diagnostic;
mod encryption;
pub mod exec;
pub mod expr;
pub mod keys;
pub mod lexer;
pub mod parser;
pub mod plan;
pub mod row;
pub mod security;
mod serialization;
mod store;
mod subquery;
pub mod token;
mod transaction;
pub mod types;
mod versioned;
mod window;
pub mod write;

pub use cancel::CancellationToken;
pub use database::{Database, Limits, QueryResult, RestorePoint, ResultColumn, WalArchiveHandle};
pub use encryption::Keyring;
pub use lexer::{MAX_IDENTIFIER_BYTES, MAX_QUERY_BYTES, MAX_TOKENS, tokenize};
pub use parser::{MAX_NESTING, parse, parse_expression, parse_statement};
pub use token::{DurationUnit, Keyword, Parameter, Span, Token, TokenKind};
pub use transaction::Transaction;
