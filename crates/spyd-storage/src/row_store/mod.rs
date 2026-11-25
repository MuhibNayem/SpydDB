//! Row store subsystem.
//!
//! The row store keeps records in a B+ tree whose nodes are pages managed by
//! the buffer pool. Leaves are linked so that a range scan walks the chain
//! without returning to the root.

pub mod btree;
pub mod cursor;

pub use btree::{BTree, FreeList, MAX_ENTRY_PAYLOAD, MAX_KEY_SIZE};
pub use cursor::Cursor;
