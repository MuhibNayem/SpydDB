//! Memtable subsystem.
//!
//! The engine keeps exactly one mutable memtable that accepts writes and a
//! queue of immutable memtables that are waiting to be flushed into the row
//! store. Reads probe the mutable memtable first and then the immutable ones
//! from newest to oldest, so the first version found for a key is the newest
//! one and a tombstone correctly hides older versions.

pub mod skiplist;

use std::collections::BTreeMap;
use std::sync::Arc;

use parking_lot::RwLock;
use sonic_core::{LogSequenceNumber, SonicResult};

use crate::buffer_pool::arena::Arena;

pub use skiplist::{MemTable, MemValue, payload_of};

struct MemTableState {
    mutable: Arc<MemTable>,
    immutable: Vec<Arc<MemTable>>,
}

/// The set of memtables that buffer writes before they reach the row store.
pub struct MemTables {
    state: RwLock<MemTableState>,
    arena: Arc<Arena>,
    max_size_bytes: usize,
}

impl MemTables {
    /// Create a memtable set that freezes the mutable memtable once it grows
    /// past `max_size_bytes`.
    pub fn new(max_size_bytes: usize) -> Self {
        let arena = Arc::new(Arena::default());
        let mutable = Arc::new(MemTable::new(Arc::clone(&arena)));

        Self {
            state: RwLock::new(MemTableState {
                mutable,
                immutable: Vec::new(),
            }),
            arena,
            max_size_bytes,
        }
    }

    /// Insert or replace the value stored under `key`.
    pub fn put(&self, key: &[u8], value: &[u8], lsn: LogSequenceNumber) -> SonicResult<()> {
        self.state.read().mutable.put(key, value, lsn)
    }

    /// Remove `key` by writing a tombstone over it.
    pub fn delete(&self, key: &[u8], lsn: LogSequenceNumber) -> SonicResult<()> {
        self.state.read().mutable.delete(key, lsn)
    }

    /// Look up the newest value stored under `key`.
    ///
    /// Returns `None` when the key is absent. A tombstone is returned as a
    /// value that carries no payload; use [`payload_of`] to tell a tombstone
    /// from a live value that happens to be empty.
    pub fn get(&self, key: &[u8]) -> Option<MemValue> {
        let state = self.state.read();

        if let Some(value) = state.mutable.get(key) {
            return Some(value);
        }

        for memtable in state.immutable.iter().rev() {
            if let Some(value) = memtable.get(key) {
                return Some(value);
            }
        }

        None
    }

    /// Whether the mutable memtable has outgrown its budget.
    pub fn should_freeze(&self) -> bool {
        let state = self.state.read();
        state.mutable.is_full(self.max_size_bytes)
    }

    /// Freeze the mutable memtable and install a fresh one.
    ///
    /// Returns the memtable that was frozen.
    pub fn freeze(&self) -> Arc<MemTable> {
        let mut state = self.state.write();
        let frozen = std::mem::replace(
            &mut state.mutable,
            Arc::new(MemTable::new(Arc::clone(&self.arena))),
        );
        state.immutable.push(Arc::clone(&frozen));
        frozen
    }

    /// Remove the oldest immutable memtable so that it can be flushed.
    pub fn take_oldest(&self) -> Option<Arc<MemTable>> {
        let mut state = self.state.write();
        if state.immutable.is_empty() {
            return None;
        }
        Some(state.immutable.remove(0))
    }

    /// Number of immutable memtables waiting to be flushed.
    pub fn immutable_count(&self) -> usize {
        self.state.read().immutable.len()
    }

    /// Collect the newest version of every key in `[start, end)`.
    ///
    /// The result is ordered by key. A `None` value marks a tombstone, which
    /// means the key has been deleted and must not be reported by a scan.
    /// Memtables are probed newest first, so a key that was written again
    /// after being frozen keeps its newest value.
    pub fn range(&self, start: &[u8], end: Option<&[u8]>) -> Vec<(Vec<u8>, Option<Vec<u8>>)> {
        let state = self.state.read();
        let mut merged: BTreeMap<Vec<u8>, Option<Vec<u8>>> = BTreeMap::new();

        for memtable in std::iter::once(&state.mutable).chain(state.immutable.iter().rev()) {
            for (key, value) in memtable.range(start, end) {
                merged
                    .entry(key)
                    .or_insert_with(|| payload_of(&value).map(|payload| payload.to_vec()));
            }
        }

        merged.into_iter().collect()
    }

    /// Approximate number of bytes buffered across every memtable.
    pub fn size_bytes(&self) -> usize {
        let state = self.state.read();
        let mut total = state.mutable.size_bytes();
        for memtable in &state.immutable {
            total += memtable.size_bytes();
        }
        total
    }

    /// Arena that backs the values written into every memtable.
    pub fn arena(&self) -> &Arc<Arena> {
        &self.arena
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_put_and_get_through_the_mutable_memtable() {
        let tables = MemTables::new(1024 * 1024);
        tables.put(b"key", b"value", 1).unwrap();

        assert_eq!(payload_of(&tables.get(b"key").unwrap()).unwrap(), b"value");
        assert!(tables.get(b"missing").is_none());
    }

    #[test]
    fn test_frozen_memtable_is_still_readable() {
        let tables = MemTables::new(1024 * 1024);
        tables.put(b"old", b"value", 1).unwrap();

        tables.freeze();
        tables.put(b"new", b"value", 2).unwrap();

        assert_eq!(payload_of(&tables.get(b"old").unwrap()).unwrap(), b"value");
        assert_eq!(payload_of(&tables.get(b"new").unwrap()).unwrap(), b"value");
        assert_eq!(tables.immutable_count(), 1);
    }

    #[test]
    fn test_newest_version_wins_across_memtables() {
        let tables = MemTables::new(1024 * 1024);
        tables.put(b"key", b"first", 1).unwrap();
        tables.freeze();
        tables.put(b"key", b"second", 2).unwrap();
        tables.freeze();
        tables.put(b"key", b"third", 3).unwrap();

        assert_eq!(payload_of(&tables.get(b"key").unwrap()).unwrap(), b"third");
    }

    #[test]
    fn test_tombstone_hides_older_versions() {
        let tables = MemTables::new(1024 * 1024);
        tables.put(b"key", b"value", 1).unwrap();
        tables.freeze();
        tables.delete(b"key", 2).unwrap();

        let value = tables.get(b"key").unwrap();
        assert!(payload_of(&value).is_none());
    }

    #[test]
    fn test_take_oldest_removes_in_order() {
        let tables = MemTables::new(1024 * 1024);
        tables.put(b"a", b"1", 1).unwrap();
        tables.freeze();
        tables.put(b"b", b"2", 2).unwrap();
        tables.freeze();

        let oldest = tables.take_oldest().unwrap();
        assert_eq!(payload_of(&oldest.get(b"a").unwrap()).unwrap(), b"1");

        let next = tables.take_oldest().unwrap();
        assert_eq!(payload_of(&next.get(b"b").unwrap()).unwrap(), b"2");

        assert!(tables.take_oldest().is_none());
    }

    #[test]
    fn test_should_freeze_tracks_the_budget() {
        let tables = MemTables::new(8);
        tables.put(b"key", b"value", 1).unwrap();

        assert!(tables.should_freeze());
    }
}
