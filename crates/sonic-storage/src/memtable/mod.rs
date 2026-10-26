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

use arc_swap::ArcSwap;
use parking_lot::Mutex;
use sonic_core::{LogSequenceNumber, SonicResult};

use crate::buffer_pool::arena::{Arena, DEFAULT_CHUNK_SIZE};

pub use skiplist::{MemTable, MemValue, payload_of};

/// Smallest arena chunk that a memtable reserves.
///
/// A chunk is reserved as a whole, so a chunk that is much larger than the
/// budget of the memtable would hold more memory than the memtable needs.
const MIN_ARENA_CHUNK_SIZE: usize = 64 * 1024;

#[derive(Clone)]
struct MemTableState {
    mutable: Arc<MemTable>,
    immutable: Vec<Arc<MemTable>>,
}

/// The set of memtables that buffer writes before they reach the row store.
///
/// Readers load the current set of memtables as a snapshot without taking a
/// lock, so concurrent reads do not write to memory that they share. A change
/// of the set, a freeze or a release, builds a new snapshot and swaps it in.
/// The engine freezes the mutable memtable under the same lock under which it
/// publishes writes, so a write that has returned is in every snapshot that a
/// reader loads after it, and a snapshot that a reader still holds can only
/// carry a released memtable whose entries the row store holds already.
pub struct MemTables {
    state: ArcSwap<MemTableState>,

    /// Serialises the changes of the set of memtables against each other.
    changes: Mutex<()>,
    chunk_size: usize,
    max_size_bytes: usize,
}

/// A key and its newest value in the memtables, `None` for a tombstone.
pub type BufferedEntry = (Vec<u8>, Option<Vec<u8>>);

impl MemTables {
    /// Create a memtable set that freezes the mutable memtable once it grows
    /// past `max_size_bytes`.
    ///
    /// Every memtable owns the arena that backs its values. The arena never
    /// releases a range, so a shared arena would hold the memory of every
    /// value that the store ever wrote. An arena that belongs to a single
    /// memtable is released together with that memtable, and the memory that
    /// the store holds therefore follows the memtables that wait to be
    /// flushed.
    pub fn new(max_size_bytes: usize) -> Self {
        let chunk_size = max_size_bytes.clamp(MIN_ARENA_CHUNK_SIZE, DEFAULT_CHUNK_SIZE);
        let mutable = Arc::new(MemTable::new(Arc::new(Arena::new(chunk_size))));

        Self {
            state: ArcSwap::from_pointee(MemTableState {
                mutable,
                immutable: Vec::new(),
            }),
            changes: Mutex::new(()),
            chunk_size,
            max_size_bytes,
        }
    }

    /// Insert or replace the value stored under `key`.
    pub fn put(&self, key: &[u8], value: &[u8], lsn: LogSequenceNumber) -> SonicResult<()> {
        self.state.load().mutable.put(key, value, lsn)
    }

    /// Remove `key` by writing a tombstone over it.
    pub fn delete(&self, key: &[u8], lsn: LogSequenceNumber) -> SonicResult<()> {
        self.state.load().mutable.delete(key, lsn)
    }

    /// Look up the newest value stored under `key`.
    ///
    /// Returns `None` when the key is absent. A tombstone is returned as a
    /// value that carries no payload; use [`payload_of`] to tell a tombstone
    /// from a live value that happens to be empty.
    pub fn get(&self, key: &[u8]) -> Option<MemValue> {
        let state = self.state.load();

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
        let state = self.state.load();
        state.mutable.is_full(self.max_size_bytes)
    }

    /// Freeze the mutable memtable and install a fresh one.
    ///
    /// Returns the memtable that was frozen.
    pub fn freeze(&self) -> Arc<MemTable> {
        let _changes = self.changes.lock();
        let mut state = MemTableState::clone(&self.state.load());
        let frozen = std::mem::replace(
            &mut state.mutable,
            Arc::new(MemTable::new(Arc::new(Arena::new(self.chunk_size)))),
        );
        state.immutable.push(Arc::clone(&frozen));
        self.state.store(Arc::new(state));
        frozen
    }

    /// The oldest immutable memtable, which is the one that a flush drains.
    ///
    /// The memtable stays visible to readers until it is released. A flush
    /// therefore never removes a memtable from the view of a reader before the
    /// row store holds the entries that it carries, and a key is never missing
    /// from the memtable and from the row store at the same time.
    pub fn oldest(&self) -> Option<Arc<MemTable>> {
        self.state.load().immutable.first().cloned()
    }

    /// Release the oldest immutable memtable.
    ///
    /// A memtable may only be released after the row store holds its entries
    /// durably. A flush that failed keeps the memtable, so that the entries
    /// that it still holds are applied by a later flush instead of being lost.
    pub fn release_oldest(&self) -> Option<Arc<MemTable>> {
        let _changes = self.changes.lock();
        let mut state = MemTableState::clone(&self.state.load());
        if state.immutable.is_empty() {
            return None;
        }
        let released = state.immutable.remove(0);
        self.state.store(Arc::new(state));
        Some(released)
    }

    /// Number of immutable memtables waiting to be flushed.
    pub fn immutable_count(&self) -> usize {
        self.state.load().immutable.len()
    }

    /// Collect the newest version of every key in `[start, end)`.
    ///
    /// The result is ordered by key. A `None` value marks a tombstone, which
    /// means the key has been deleted and must not be reported by a scan.
    /// Memtables are probed newest first, so a key that was written again
    /// after being frozen keeps its newest value.
    pub fn range(&self, start: &[u8], end: Option<&[u8]>) -> Vec<(Vec<u8>, Option<Vec<u8>>)> {
        let state = self.state.load();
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

    /// Collect the newest version of the keys in `[start, end)`, reading at
    /// most `limit` entries of every memtable.
    ///
    /// The result is complete up to the returned frontier: every key up to
    /// and including it that any memtable holds is in the result, and keys
    /// beyond it may be missing. A frontier of `None` means that the result
    /// holds the whole range. Tombstones are reported as `None` values.
    pub fn range_limited(
        &self,
        start: &[u8],
        end: Option<&[u8]>,
        limit: usize,
    ) -> (Vec<BufferedEntry>, Option<Vec<u8>>) {
        let state = self.state.load();
        let mut merged: BTreeMap<Vec<u8>, Option<Vec<u8>>> = BTreeMap::new();
        let mut frontier: Option<Vec<u8>> = None;

        for memtable in std::iter::once(&state.mutable).chain(state.immutable.iter().rev()) {
            let (entries, more) = memtable.range_limited(start, end, limit);
            if more
                && let Some((last, _)) = entries.last()
                && frontier.as_ref().is_none_or(|frontier| last < frontier)
            {
                frontier = Some(last.clone());
            }
            for (key, value) in entries {
                merged
                    .entry(key)
                    .or_insert_with(|| payload_of(&value).map(|payload| payload.to_vec()));
            }
        }

        let entries = match &frontier {
            Some(frontier) => merged
                .into_iter()
                .take_while(|(key, _)| key <= frontier)
                .collect(),
            None => merged.into_iter().collect(),
        };
        (entries, frontier)
    }

    /// Approximate number of bytes buffered across every memtable.
    pub fn size_bytes(&self) -> usize {
        let state = self.state.load();
        let mut total = state.mutable.size_bytes();
        for memtable in &state.immutable {
            total += memtable.size_bytes();
        }
        total
    }

    /// Number of bytes that the arenas of the memtables hold.
    ///
    /// The figure covers the arenas of the memtables that wait to be flushed
    /// and the arena of the mutable memtable. The arena of a memtable that was
    /// flushed is released together with that memtable.
    pub fn arena_bytes(&self) -> usize {
        let state = self.state.load();
        let mut total = state.mutable.arena_bytes();
        for memtable in &state.immutable {
            total += memtable.arena_bytes();
        }
        total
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
    fn test_a_memtable_is_released_only_after_it_was_drained() {
        let tables = MemTables::new(1024 * 1024);
        tables.put(b"a", b"1", 1).unwrap();
        tables.freeze();
        tables.put(b"b", b"2", 2).unwrap();
        tables.freeze();

        let oldest = tables.oldest().unwrap();
        assert_eq!(payload_of(&oldest.get(b"a").unwrap()).unwrap(), b"1");

        // The oldest memtable is still visible while it is being drained, so
        // that a reader never sees a key disappear from the memtable before
        // the row store holds it.
        assert_eq!(tables.immutable_count(), 2);
        assert_eq!(payload_of(&tables.get(b"a").unwrap()).unwrap(), b"1");

        tables.release_oldest();
        assert_eq!(tables.immutable_count(), 1);
        assert!(tables.get(b"a").is_none());

        let next = tables.oldest().unwrap();
        assert_eq!(payload_of(&next.get(b"b").unwrap()).unwrap(), b"2");

        tables.release_oldest();
        assert!(tables.oldest().is_none());
    }

    #[test]
    fn test_the_memory_of_a_flushed_memtable_is_released() {
        let budget = 64 * 1024;
        let tables = MemTables::new(budget);

        for round in 1..=256u64 {
            tables.put(b"key", &vec![0xABu8; 1024], round).unwrap();
            tables.freeze();
            tables.release_oldest();
        }

        assert!(
            tables.arena_bytes() <= 2 * budget,
            "the store holds {} bytes of arena for a {budget} byte memtable budget",
            tables.arena_bytes()
        );
    }

    #[test]
    fn test_should_freeze_tracks_the_budget() {
        let tables = MemTables::new(8);
        tables.put(b"key", b"value", 1).unwrap();

        assert!(tables.should_freeze());
    }
}
