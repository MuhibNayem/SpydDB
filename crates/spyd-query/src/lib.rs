//! SpydQL: the query language of SpydDB.
//!
//! A query travels through the stages of this crate in order: the lexer
//! turns its text into tokens, the parser turns the tokens into a syntax
//! tree, the analyzer resolves names and checks types against the catalog,
//! the planner and the optimizer turn the tree into a plan, and the executor
//! runs the plan against the storage engine.

pub mod analyzer;
pub mod archive;
pub mod ast;
pub mod audit;
pub mod bulk;
mod cancel;
pub mod catalog;
mod catalog_image;
pub mod changestream;
pub mod collation;
mod columnar;
pub mod compile;
pub mod cost;
mod jit;

mod columnar_aggregate;
pub mod database;
pub mod diagnostic;
pub mod distributed;
mod encryption;
mod exclusion;
pub mod exec;
pub mod expr;
mod failpoints;
mod foreign;
pub mod fulltext;
pub mod geo;
pub mod graph_index;
pub mod graph_match;
mod group_by;
pub mod hnsw;
pub mod ilm;
pub mod keys;
pub mod lexer;
pub mod logical;
mod materialized;
pub mod ml;
pub mod parser;
pub mod partition;
pub mod pipeline;
pub mod plan;
mod plpgsql;
pub mod pool;
mod procedure_exec;
pub mod replication;
pub mod row;
pub mod search;
pub mod security;
mod serialization;
pub mod sharding;
mod simd;
pub mod sql;
pub mod store;
pub mod stream;
pub mod streamjob;
mod subquery;
pub mod text_analysis;
pub mod token;
mod transaction;
pub mod transform;
pub mod type_catalog;
pub mod types;
pub mod udf_exec;
mod vector;
pub mod vector_index;
mod versioned;
mod wasm_udf;
mod window;
mod wire_client;
pub mod write;
mod zonemap;

pub use cancel::CancellationToken;

/// The current time in microseconds since the Unix epoch.
pub(crate) fn now_micros() -> i64 {
    chrono::Utc::now().timestamp_micros()
}
pub use database::{
    Database, EventTimeCutoff, Limits, MigrationBatch, MigrationCursor, MigrationPolicy,
    PreparedStatement, QueryResult, QueryStreamSink, RestorePoint, ResultColumn, StatementNeed,
    StorageTier, StorageTieringHandle, VersionGcHandle, WalArchiveHandle, statement_need,
};
pub use encryption::Keyring;
pub use lexer::{MAX_IDENTIFIER_BYTES, MAX_QUERY_BYTES, MAX_TOKENS, tokenize};
pub use parser::{MAX_NESTING, parse, parse_expression, parse_statement};
pub use replication::{
    FENCING_STATE_KEY, FencingState, FollowerMonitor, FollowerPolicy, FollowerStatus,
    ReplicaFollower, ReplicaRole, ReplicationSpine, ReplicationStatus, StreamingFollowerStatus,
    StreamingReplicaFollower, WalStreamSource, fence_local_node, load_fencing_state,
    promote_replica, promote_replica_fenced, renew_primary_lease, replication_status,
    save_fencing_state, start_replication_spine,
};
pub use spyd_storage::{WalReplayOutcome, WalStreamBatch, WalStreamFrame};
pub use token::{DurationUnit, Keyword, Parameter, Span, Token, TokenKind};
pub use transaction::Transaction;

mod row_lock;
pub use row_lock::{LockMode, LockPolicy};

mod delta;
