//! Error types for all SpydDB subsystems.
//!
//! [`SpydError`] is the top-level error enum that every crate in the workspace
//! returns. Subsystem-specific variants carry contextual information for
//! precise diagnostics and structured logging.

use std::fmt;

/// Convenience type alias used throughout SpydDB.
pub type SpydResult<T> = Result<T, SpydError>;

/// Top-level error type for all SpydDB operations.
///
/// Each variant corresponds to a distinct failure domain. Errors carry enough
/// context for structured logging without leaking internal implementation details
/// to end users.
#[derive(Debug, thiserror::Error)]
pub enum SpydError {
    /// I/O error from the underlying filesystem or network.
    #[error("I/O error: {0}")]
    Io(std::io::Error),

    /// Data corruption detected (checksum mismatch, invalid format, etc.).
    #[error("data corruption: {0}")]
    Corruption(String),

    /// Storage engine error (page full, WAL error, segment error, etc.).
    #[error("storage error: {0}")]
    Storage(StorageError),

    /// Query compilation or planning error.
    #[error("query error: {0}")]
    Query(QueryError),

    /// Transaction error (conflict, deadlock, isolation violation).
    #[error("transaction error: {0}")]
    Transaction(TransactionError),

    /// Security error (authentication failure, authorization denied, etc.).
    #[error("security error: {0}")]
    Security(SecurityError),

    /// Schema or catalog error (collection not found, type mismatch, etc.).
    #[error("schema error: {0}")]
    Schema(SchemaError),

    /// Configuration error (invalid settings, missing required values).
    #[error("config error: {0}")]
    Config(ConfigError),

    /// Invalid argument supplied by the caller.
    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    /// Replication could not authorize or finish an operation. An uncertain
    /// outcome requires application-level reconciliation, not blind retries.
    #[error("replication unavailable: {message}")]
    Replication {
        message: String,
        outcome_unknown: bool,
    },

    /// Internal invariant violation (should never happen; indicates a bug).
    #[error("internal error: {0}")]
    Internal(String),
}

/// Configuration failures.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigError {
    /// A setting is missing or malformed.
    Invalid(String),

    /// A production deployment was configured in a way that would silently
    /// disable a security control.
    InsecureProduction(String),
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ConfigError::Invalid(message) => write!(f, "invalid configuration: {message}"),
            ConfigError::InsecureProduction(message) => {
                write!(f, "insecure production configuration: {message}")
            }
        }
    }
}

impl std::error::Error for ConfigError {}

/// Storage engine specific errors.
#[derive(Debug)]
pub enum StorageError {
    /// The target page is full and cannot accept more tuples.
    PageFull {
        page_id: crate::PageId,
        available: usize,
        required: usize,
    },

    /// WAL write or replay failure.
    WalError(String),

    /// WAL checksum mismatch during replay.
    WalChecksumMismatch {
        expected: u32,
        actual: u32,
        lsn: crate::LogSequenceNumber,
    },

    /// Requested page was not found in the buffer pool or on disk.
    PageNotFound(crate::PageId),

    /// The store has no page identifier left to hand out.
    ///
    /// The identifier of a page is multiplied by the size of a page to reach
    /// the offset of the page in the file, so the counter cannot be allowed to
    /// wrap: a wrapped counter would hand out the identifier of the metadata
    /// page again.
    PageIdExhausted { page_id: crate::PageId },

    /// Buffer pool is at capacity and all pages are pinned.
    BufferPoolExhausted { pool_size: usize },

    /// The filesystem has no room left.
    ///
    /// A disk that is full is an operational condition that an operator can
    /// act on, and it is not the same failure as a read error. It is named so
    /// that a caller can tell the two apart, and so that a store that cannot
    /// grow is reported as such instead of as a plain I/O error.
    OutOfDiskSpace { message: String },

    /// The store is open for reading only.
    ///
    /// A store that is opened for reading serves the reads of the row store
    /// and refuses every write. The refusal names the store, so that a caller
    /// can tell it apart from a write that failed.
    StoreIsReadOnly,

    /// Column segment file is corrupted or has an invalid format.
    SegmentCorrupted(String),

    /// Key not found in the B+ tree index.
    KeyNotFound,

    /// Duplicate key violation (insert into unique index).
    DuplicateKey(String),

    /// MemTable is at capacity and needs flushing.
    MemTableFull { size_bytes: usize },

    /// The store is open in another engine, in this process or another one.
    ///
    /// Two engines on one store would write the same files independently of
    /// each other, and each would destroy what the other wrote.
    StoreLocked(String),
}

impl fmt::Display for StorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StorageError::PageFull {
                page_id,
                available,
                required,
            } => write!(
                f,
                "page {page_id} full: {available} bytes available, {required} required"
            ),
            StorageError::WalError(msg) => write!(f, "WAL error: {msg}"),
            StorageError::WalChecksumMismatch {
                expected,
                actual,
                lsn,
            } => write!(
                f,
                "WAL checksum mismatch at LSN {lsn}: expected 0x{expected:08X}, got 0x{actual:08X}"
            ),
            StorageError::PageNotFound(id) => write!(f, "page {id} not found"),
            StorageError::PageIdExhausted { page_id } => {
                write!(f, "no page identifier left to hand out after {page_id}")
            }
            StorageError::BufferPoolExhausted { pool_size } => {
                write!(f, "buffer pool exhausted ({pool_size} pages, all pinned)")
            }
            StorageError::SegmentCorrupted(msg) => {
                write!(f, "column segment corrupted: {msg}")
            }
            StorageError::KeyNotFound => write!(f, "key not found"),
            StorageError::DuplicateKey(key) => write!(f, "duplicate key: {key}"),
            StorageError::MemTableFull { size_bytes } => {
                write!(f, "memtable full ({size_bytes} bytes)")
            }
            StorageError::StoreLocked(path) => {
                write!(f, "the store at {path} is already open in another engine")
            }
            StorageError::OutOfDiskSpace { message } => {
                write!(f, "the filesystem has no room left: {message}")
            }
            StorageError::StoreIsReadOnly => {
                write!(f, "the store is open for reading only")
            }
        }
    }
}

impl From<StorageError> for SpydError {
    #[inline]
    fn from(e: StorageError) -> Self {
        SpydError::Storage(e)
    }
}

/// Query compilation and execution errors.
#[derive(Debug)]
pub enum QueryError {
    /// Lexer encountered an invalid or unexpected character.
    LexerError { position: usize, message: String },

    /// Parser failed to build a valid AST.
    ParseError { position: usize, message: String },

    /// Semantic analysis found a type mismatch or unresolved reference.
    TypeError(String),

    /// Referenced collection does not exist.
    CollectionNotFound(String),

    /// Referenced field does not exist in the schema.
    FieldNotFound { collection: String, field: String },

    /// A statement failed while it was executing.
    Execution(String),

    /// Query execution was cancelled (timeout or user request).
    Cancelled,

    /// Query exceeded its resource budget (memory, time, row count).
    ResourceBudgetExceeded(String),

    /// The session is not allowed to perform the statement.
    PermissionDenied(String),

    /// A transaction's write set conflicts with a newer committed version.
    SerializationConflict(String),

    /// A row lock could not be acquired immediately or before its deadline.
    LockUnavailable(String),
    /// A cycle of transaction lock waits was detected.
    DeadlockDetected(String),

    /// A prepared statement's cached plan is stale; prepare it again.
    PreparedStatementExpired,
}

impl fmt::Display for QueryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            QueryError::LexerError { position, message } => {
                write!(f, "lexer error at position {position}: {message}")
            }
            QueryError::ParseError { position, message } => {
                write!(f, "parse error at position {position}: {message}")
            }
            QueryError::TypeError(msg) => write!(f, "type error: {msg}"),
            QueryError::CollectionNotFound(name) => {
                write!(f, "collection not found: {name}")
            }
            QueryError::FieldNotFound { collection, field } => {
                write!(f, "field '{field}' not found in collection '{collection}'")
            }
            QueryError::Execution(msg) => write!(f, "query execution failed: {msg}"),
            QueryError::Cancelled => write!(f, "query cancelled"),
            QueryError::ResourceBudgetExceeded(msg) => {
                write!(f, "resource budget exceeded: {msg}")
            }
            QueryError::PermissionDenied(msg) => write!(f, "permission denied: {msg}"),
            QueryError::SerializationConflict(msg) => {
                write!(f, "serialization conflict: {msg}")
            }
            QueryError::LockUnavailable(msg) => write!(f, "lock unavailable: {msg}"),
            QueryError::DeadlockDetected(msg) => write!(f, "deadlock detected: {msg}"),
            QueryError::PreparedStatementExpired => {
                write!(f, "the prepared statement has expired; prepare it again")
            }
        }
    }
}

impl From<QueryError> for SpydError {
    #[inline]
    fn from(e: QueryError) -> Self {
        SpydError::Query(e)
    }
}

/// Transaction subsystem errors.
#[derive(Debug)]
pub enum TransactionError {
    /// Write-write conflict between concurrent transactions.
    WriteConflict {
        txn_id: crate::TransactionId,
        conflicting_txn: crate::TransactionId,
    },

    /// Transaction was aborted due to serialization failure (SSI).
    SerializationFailure(crate::TransactionId),

    /// Transaction has already been committed or aborted.
    AlreadyFinalized(crate::TransactionId),

    /// Deadlock detected between transactions.
    Deadlock(Vec<crate::TransactionId>),

    /// Transaction timed out waiting for a lock.
    LockTimeout {
        txn_id: crate::TransactionId,
        waited_ms: u64,
    },
}

impl fmt::Display for TransactionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TransactionError::WriteConflict {
                txn_id,
                conflicting_txn,
            } => write!(
                f,
                "write conflict: txn {txn_id} conflicts with txn {conflicting_txn}"
            ),
            TransactionError::SerializationFailure(id) => {
                write!(f, "serialization failure in txn {id}")
            }
            TransactionError::AlreadyFinalized(id) => {
                write!(f, "transaction {id} already committed/aborted")
            }
            TransactionError::Deadlock(txns) => {
                write!(f, "deadlock detected among transactions: {txns:?}")
            }
            TransactionError::LockTimeout { txn_id, waited_ms } => {
                write!(f, "txn {txn_id} timed out after {waited_ms}ms")
            }
        }
    }
}

impl From<TransactionError> for SpydError {
    #[inline]
    fn from(e: TransactionError) -> Self {
        SpydError::Transaction(e)
    }
}

/// Security subsystem errors.
#[derive(Debug)]
pub enum SecurityError {
    /// Authentication failed (bad credentials, expired token, etc.).
    AuthenticationFailed(String),

    /// The authenticated user lacks permission for the requested operation.
    PermissionDenied {
        user: String,
        action: String,
        resource: String,
    },

    /// Row-level security policy denied access to specific rows.
    RlsPolicyDenied {
        policy_name: String,
        collection: String,
    },

    /// The encryption key for a column could not be found or decrypted.
    EncryptionKeyNotFound(String),

    /// Tenant isolation boundary was violated.
    TenantBoundaryViolation {
        source_tenant: crate::TenantId,
        target_tenant: crate::TenantId,
    },

    /// Audit log integrity check failed (tamper detected).
    AuditIntegrityViolation(String),

    /// TLS handshake or certificate validation error.
    TlsError(String),

    /// A file or directory of the store is reachable by users other than the
    /// owner of the store.
    InsecurePermissions(String),
}

impl fmt::Display for SecurityError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SecurityError::AuthenticationFailed(msg) => {
                write!(f, "authentication failed: {msg}")
            }
            SecurityError::PermissionDenied {
                user,
                action,
                resource,
            } => write!(
                f,
                "permission denied: user '{user}' cannot {action} on '{resource}'"
            ),
            SecurityError::RlsPolicyDenied {
                policy_name,
                collection,
            } => write!(
                f,
                "RLS policy '{policy_name}' denied access to '{collection}'"
            ),
            SecurityError::EncryptionKeyNotFound(key_id) => {
                write!(f, "encryption key not found: {key_id}")
            }
            SecurityError::TenantBoundaryViolation {
                source_tenant,
                target_tenant,
            } => write!(
                f,
                "tenant boundary violation: tenant {source_tenant} cannot access tenant {target_tenant}"
            ),
            SecurityError::AuditIntegrityViolation(msg) => {
                write!(f, "audit integrity violation: {msg}")
            }
            SecurityError::TlsError(msg) => write!(f, "TLS error: {msg}"),
            SecurityError::InsecurePermissions(msg) => {
                write!(f, "insecure file permissions: {msg}")
            }
        }
    }
}

impl From<SecurityError> for SpydError {
    #[inline]
    fn from(e: SecurityError) -> Self {
        SpydError::Security(e)
    }
}

/// Schema and catalog errors.
#[derive(Debug)]
pub enum SchemaError {
    /// Collection with the given name already exists.
    CollectionAlreadyExists(String),

    /// Collection not found.
    CollectionNotFound(String),

    /// Schema evolution is incompatible (e.g., changing a column type).
    IncompatibleEvolution(String),

    /// Invalid schema definition (e.g., no primary key, invalid types).
    InvalidDefinition(String),
}

impl fmt::Display for SchemaError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SchemaError::CollectionAlreadyExists(name) => {
                write!(f, "collection '{name}' already exists")
            }
            SchemaError::CollectionNotFound(name) => {
                write!(f, "collection '{name}' not found")
            }
            SchemaError::IncompatibleEvolution(msg) => {
                write!(f, "incompatible schema evolution: {msg}")
            }
            SchemaError::InvalidDefinition(msg) => {
                write!(f, "invalid schema definition: {msg}")
            }
        }
    }
}

impl From<SchemaError> for SpydError {
    #[inline]
    fn from(e: SchemaError) -> Self {
        SpydError::Schema(e)
    }
}

impl From<std::io::Error> for SpydError {
    /// Turn an I/O error into the error that names it.
    ///
    /// A filesystem that has no room left is an operational condition that an
    /// operator can act on: the store has to grow, and nothing else about the
    /// failure says so. It is named here, so that a caller can tell it apart
    /// from a read error and report it as what it is.
    fn from(error: std::io::Error) -> Self {
        if matches!(
            error.kind(),
            std::io::ErrorKind::StorageFull | std::io::ErrorKind::QuotaExceeded
        ) {
            return SpydError::Storage(StorageError::OutOfDiskSpace {
                message: error.to_string(),
            });
        }
        SpydError::Io(error)
    }
}
