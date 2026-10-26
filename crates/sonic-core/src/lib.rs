//! # SonicDB Core
//!
//! Foundational types, error definitions, configuration, and utility functions
//! shared across all SonicDB crates. This crate is dependency-free from other
//! SonicDB crates and defines the canonical representations for:
//!
//! - **Data types and values** ([`types::datum::DataType`], [`types::datum::Value`])
//! - **Schema definitions** ([`types::schema::Schema`], [`types::schema::Field`])
//! - **Page-level constants** ([`PAGE_SIZE`], [`PageId`], [`LogSequenceNumber`])
//! - **Error hierarchy** ([`error::SonicError`])
//! - **Engine configuration** ([`config::SonicConfig`])
//! - **Checksum and hashing utilities** ([`util`])

pub mod config;
pub mod error;
pub mod types;
pub mod util;

// Re-export commonly used items at crate root for ergonomic imports.
pub use error::{SonicError, SonicResult};
pub use types::datum::{DataType, Value};
pub use types::schema::{CollectionId, ColumnDef, Field, IndexDef, IndexType, Schema};

/// Page size in bytes (16 KiB). All on-disk pages use this fixed size.
///
/// Chosen to align with common OS page sizes (4 KiB multiples) and SSD block
/// sizes, while providing enough space for a high B+ tree fanout (~500 keys).
pub const PAGE_SIZE: usize = 16_384;

/// Maximum number of rows processed per vectorized execution batch.
///
/// Matches Apache Arrow's default batch size. Chosen to fit L1 cache for
/// SIMD-friendly column-at-a-time processing.
pub const VECTOR_BATCH_SIZE: usize = 1_024;

/// WAL segment file size in bytes (64 MiB).
pub const WAL_SEGMENT_SIZE: u64 = 64 * 1024 * 1024;

/// Page header size in bytes.
pub const PAGE_HEADER_SIZE: usize = 64;

/// Magic bytes identifying SonicDB files.
pub const SONIC_MAGIC: [u8; 4] = *b"SNDB";

/// Current on-disk format version.
pub const FORMAT_VERSION: u16 = 1;

/// Unique identifier for an on-disk page.
pub type PageId = u64;

/// Monotonically increasing transaction identifier.
pub type TransactionId = u64;

/// Log Sequence Number — monotonic position in the WAL stream.
pub type LogSequenceNumber = u64;

/// Tenant identifier for multi-tenant isolation.
pub type TenantId = u64;

/// Epoch number for lock-free memory reclamation.
pub type Epoch = u64;
