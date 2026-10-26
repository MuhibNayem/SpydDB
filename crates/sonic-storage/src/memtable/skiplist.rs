//! Lock-free skip-list memtable.
//!
//! The memtable buffers recent writes in sorted order so that they can be
//! flushed into the row store as one sequential unit. Reads and writes run
//! concurrently without a mutex because the underlying skip list is lock-free,
//! and values are stored in an arena so that inserting a record does not
//! allocate.

use std::ops::Bound;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use crossbeam_skiplist::SkipMap;
use sonic_core::{LogSequenceNumber, SonicResult};

use crate::buffer_pool::arena::{Arena, ArenaValue};

/// A value held by the memtable.
///
/// An empty value is a tombstone that hides older versions of the key.
pub type MemValue = ArenaValue;

/// Marker byte that prefixes a live value inside the arena.
///
/// The tag lets a live value be empty while a tombstone, which carries no
/// payload at all, stays distinguishable from it.
const LIVE_VALUE_TAG: u8 = 0x01;

/// Extract the payload of a stored value.
///
/// Returns `None` when the value is a tombstone.
pub fn payload_of(value: &MemValue) -> Option<&[u8]> {
    if value.is_empty() {
        None
    } else {
        Some(&value[1..])
    }
}

/// A sorted, lock-free buffer of recent writes.
pub struct MemTable {
    entries: SkipMap<Box<[u8]>, MemValue>,
    arena: Arc<Arena>,
    size_bytes: AtomicUsize,
    max_lsn: AtomicU64,
}

impl MemTable {
    /// Create an empty memtable that allocates values from `arena`.
    pub fn new(arena: Arc<Arena>) -> Self {
        Self {
            entries: SkipMap::new(),
            arena,
            size_bytes: AtomicUsize::new(0),
            max_lsn: AtomicU64::new(0),
        }
    }

    /// Insert or replace the value stored under `key`.
    pub fn put(&self, key: &[u8], value: &[u8], lsn: LogSequenceNumber) -> SonicResult<()> {
        self.write(key, Some(value), lsn)
    }

    /// Remove `key` by writing a tombstone over it.
    pub fn delete(&self, key: &[u8], lsn: LogSequenceNumber) -> SonicResult<()> {
        self.write(key, None, lsn)
    }

    fn write(&self, key: &[u8], value: Option<&[u8]>, lsn: LogSequenceNumber) -> SonicResult<()> {
        let stored = match value {
            Some(value) => self.arena.copy_tagged(LIVE_VALUE_TAG, value)?,
            None => self.arena.allocate(0)?,
        };
        let footprint = key.len() + stored.len();

        self.entries.insert(key.to_vec().into_boxed_slice(), stored);

        self.size_bytes.fetch_add(footprint, Ordering::Relaxed);
        self.max_lsn.fetch_max(lsn, Ordering::Relaxed);

        Ok(())
    }

    /// Look up the newest value stored under `key`.
    ///
    /// Returns `None` when the key is absent. A tombstone is returned as an
    /// empty value.
    pub fn get(&self, key: &[u8]) -> Option<MemValue> {
        let entry = self.entries.get(key)?;
        Some(entry.value().clone())
    }

    /// Number of keys currently held by the memtable.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Whether the memtable holds no keys.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Approximate number of bytes held by the memtable.
    ///
    /// The counter tracks every byte copied into the backing arena. Because
    /// the arena never releases memory, the figure matches the real footprint
    /// of the memtable rather than the size of the live keys alone.
    pub fn size_bytes(&self) -> usize {
        self.size_bytes.load(Ordering::Relaxed)
    }

    /// Highest log sequence number written into the memtable.
    pub fn max_lsn(&self) -> LogSequenceNumber {
        self.max_lsn.load(Ordering::Relaxed)
    }

    /// Whether the memtable has grown past its configured budget.
    pub fn is_full(&self, max_size_bytes: usize) -> bool {
        self.size_bytes() >= max_size_bytes
    }

    /// Iterate over the entries in key order.
    pub fn iter(&self) -> impl Iterator<Item = (Vec<u8>, MemValue)> {
        self.entries
            .iter()
            .map(|entry| (entry.key().to_vec(), entry.value().clone()))
    }

    /// Collect the entries whose keys fall in `[start, end)` in key order.
    ///
    /// An absent upper bound means that the scan continues to the end of the
    /// memtable.
    pub fn range(&self, start: &[u8], end: Option<&[u8]>) -> Vec<(Vec<u8>, MemValue)> {
        let bounds = match end {
            Some(end) => (Bound::Included(start), Bound::Excluded(end)),
            None => (Bound::Included(start), Bound::Unbounded),
        };

        self.entries
            .range::<[u8], _>(bounds)
            .map(|entry| (entry.key().to_vec(), entry.value().clone()))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn memtable() -> MemTable {
        MemTable::new(Arc::new(Arena::new(64 * 1024)))
    }

    #[test]
    fn test_put_and_get() {
        let table = memtable();
        table.put(b"alpha", b"one", 1).unwrap();
        table.put(b"beta", b"two", 2).unwrap();

        assert_eq!(payload_of(&table.get(b"alpha").unwrap()).unwrap(), b"one");
        assert_eq!(payload_of(&table.get(b"beta").unwrap()).unwrap(), b"two");
        assert!(table.get(b"gamma").is_none());
        assert_eq!(table.len(), 2);
    }

    #[test]
    fn test_put_overwrites_previous_value() {
        let table = memtable();
        table.put(b"key", b"first", 1).unwrap();
        table.put(b"key", b"second", 2).unwrap();

        assert_eq!(table.len(), 1);
        assert_eq!(payload_of(&table.get(b"key").unwrap()).unwrap(), b"second");
    }

    #[test]
    fn test_delete_writes_a_tombstone() {
        let table = memtable();
        table.put(b"key", b"value", 1).unwrap();
        table.delete(b"key", 2).unwrap();

        let value = table.get(b"key").unwrap();
        assert!(value.is_empty());
    }

    #[test]
    fn test_iteration_is_ordered_by_key() {
        let table = memtable();
        table.put(b"charlie", b"3", 1).unwrap();
        table.put(b"alpha", b"1", 2).unwrap();
        table.put(b"bravo", b"2", 3).unwrap();

        let keys = table
            .iter()
            .map(|(key, _)| key.to_vec())
            .collect::<Vec<_>>();
        assert_eq!(
            keys,
            vec![b"alpha".to_vec(), b"bravo".to_vec(), b"charlie".to_vec()]
        );
    }

    #[test]
    fn test_size_and_lsn_accounting() {
        let table = memtable();
        table.put(b"key", b"value", 42).unwrap();

        assert_eq!(table.size_bytes(), 9);
        assert_eq!(table.max_lsn(), 42);
        assert!(!table.is_full(1024));
        assert!(table.is_full(8));
    }

    #[test]
    fn test_concurrent_writers_are_visible() {
        let table = Arc::new(memtable());
        let mut handles = Vec::new();

        for worker in 0..8u8 {
            let table = Arc::clone(&table);
            handles.push(std::thread::spawn(move || {
                for index in 0..64u8 {
                    let key = [worker, index];
                    table
                        .put(&key, b"value", u64::from(worker) * 100 + u64::from(index))
                        .unwrap();
                }
            }));
        }

        for handle in handles {
            handle.join().unwrap();
        }

        assert_eq!(table.len(), 8 * 64);
        assert_eq!(payload_of(&table.get(&[3, 10]).unwrap()).unwrap(), b"value");
    }
}
