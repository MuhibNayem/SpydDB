//! Bump allocator for variable-length byte buffers.
//!
//! The arena hands out byte ranges carved from large pre-reserved chunks.
//! Values produced by the arena carry a reference to their chunk and can be
//! stored inline in a data structure, which removes the per-value heap
//! allocation from the memtable write path. A chunk is never mutated once a
//! range inside it has been published, so readers observe stable bytes.

use std::cell::UnsafeCell;
use std::ops::Deref;
use std::sync::Arc;

use parking_lot::Mutex;
use sonic_core::SonicResult;

/// Default chunk size, matching the huge page size used by the engine.
pub const DEFAULT_CHUNK_SIZE: usize = 2 * 1024 * 1024;

struct Chunk {
    bytes: Box<[UnsafeCell<u8>]>,
    locked: bool,
}

// SAFETY: the arena hands out disjoint byte ranges and writes to a range only
// while it is still reserved, before any reference to it is published. A
// published range is never written again, so two threads can never access the
// same byte concurrently and the shared reference is therefore sound.
unsafe impl Sync for Chunk {}

impl Drop for Chunk {
    fn drop(&mut self) {
        if self.locked {
            crate::security::unlock_memory(self.bytes.as_ptr() as *const u8, self.bytes.len());
        }
        for cell in &self.bytes {
            // SAFETY: the chunk is being destroyed and no reference to its
            // bytes can outlive it, so each cell is written exclusively.
            // A volatile write keeps the compiler from eliding the scrub.
            unsafe { cell.get().write_volatile(0) };
        }
    }
}

impl Chunk {
    fn with_capacity(len: usize) -> Self {
        let mut bytes = Vec::with_capacity(len);
        bytes.resize_with(len, || UnsafeCell::new(0u8));
        let bytes = bytes.into_boxed_slice();
        let locked = crate::security::lock_memory(bytes.as_ptr() as *const u8, bytes.len()).is_ok();
        Self { bytes, locked }
    }

    fn len(&self) -> usize {
        self.bytes.len()
    }
}

/// A byte range owned by an [`Arena`].
#[derive(Clone)]
pub struct ArenaValue {
    chunk: Arc<Chunk>,
    offset: usize,
    len: usize,
}

impl Deref for ArenaValue {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        // SAFETY: the arena hands out disjoint ranges and never writes to a
        // range after it has been published, so the bytes are immutable for
        // the lifetime of this reference.
        unsafe {
            std::slice::from_raw_parts(
                (self.chunk.bytes.as_ptr() as *const u8).add(self.offset),
                self.len,
            )
        }
    }
}

impl ArenaValue {
    /// Length of the range in bytes.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Whether the range is empty.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
}

struct ArenaState {
    chunks: Vec<Arc<Chunk>>,
    used_in_last: usize,
}

/// A bump allocator over a sequence of pre-reserved chunks.
pub struct Arena {
    inner: Mutex<ArenaState>,
    chunk_size: usize,
}

impl Arena {
    /// Create an arena that reserves memory in chunks of `chunk_size` bytes.
    pub fn new(chunk_size: usize) -> Self {
        Self {
            inner: Mutex::new(ArenaState {
                chunks: Vec::new(),
                used_in_last: 0,
            }),
            chunk_size: chunk_size.max(1),
        }
    }

    /// Reserve `len` bytes and return a handle to the reserved range.
    pub fn allocate(&self, len: usize) -> SonicResult<ArenaValue> {
        let mut state = self.inner.lock();
        let last = state.chunks.last().cloned();

        if let Some(chunk) = last
            && len <= self.chunk_size
            && let Some(new_used) = state.used_in_last.checked_add(len)
            && new_used <= chunk.len()
        {
            let offset = state.used_in_last;
            state.used_in_last = new_used;
            return Ok(ArenaValue { chunk, offset, len });
        }

        let capacity = self.chunk_size.max(len);
        let chunk = Arc::new(Chunk::with_capacity(capacity));
        state.chunks.push(Arc::clone(&chunk));
        state.used_in_last = len;

        Ok(ArenaValue {
            chunk,
            offset: 0,
            len,
        })
    }

    /// Copy `bytes` into the arena and return a handle to the copy.
    pub fn copy_from(&self, bytes: &[u8]) -> SonicResult<ArenaValue> {
        let value = self.allocate(bytes.len())?;

        if !bytes.is_empty() {
            // SAFETY: the range was reserved by `allocate` and has not been
            // published yet, so no other reference can alias it.
            unsafe {
                let destination = value.chunk.bytes.as_ptr().add(value.offset) as *mut u8;
                std::ptr::copy_nonoverlapping(bytes.as_ptr(), destination, bytes.len());
            }
        }

        Ok(value)
    }

    /// Copy several byte ranges into the arena as one contiguous range.
    ///
    /// The parts are laid out in the order they are given, which lets a caller
    /// frame a value with a header without a second allocation.
    pub fn copy_parts(&self, parts: &[&[u8]]) -> SonicResult<ArenaValue> {
        let total = parts.iter().map(|part| part.len()).sum();
        let value = self.allocate(total)?;

        if total == 0 {
            return Ok(value);
        }

        // SAFETY: the range was reserved by `allocate` and has not been
        // published yet, so no other reference can alias it.
        unsafe {
            let mut destination = value.chunk.bytes.as_ptr().add(value.offset) as *mut u8;

            for part in parts {
                if part.is_empty() {
                    continue;
                }

                std::ptr::copy_nonoverlapping(part.as_ptr(), destination, part.len());
                destination = destination.add(part.len());
            }
        }

        Ok(value)
    }

    /// Total number of bytes reserved by the arena.
    pub fn allocated_bytes(&self) -> usize {
        let state = self.inner.lock();
        state.chunks.iter().map(|chunk| chunk.len()).sum()
    }

    /// Number of chunks reserved by the arena.
    pub fn chunk_count(&self) -> usize {
        self.inner.lock().chunks.len()
    }
}

impl Default for Arena {
    fn default() -> Self {
        Self::new(DEFAULT_CHUNK_SIZE)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_allocations_do_not_overlap() {
        let arena = Arena::new(1024);
        let first = arena.allocate(16).unwrap();
        let second = arena.allocate(16).unwrap();

        assert_eq!(first.len(), 16);
        assert_eq!(second.len(), 16);
        assert_eq!(second.offset, first.offset + 16);
    }

    #[test]
    fn test_copy_from_preserves_content() {
        let arena = Arena::new(1024);
        let value = arena.copy_from(b"hello arena").unwrap();
        assert_eq!(&*value, b"hello arena");
    }

    #[test]
    fn test_allocation_spills_into_a_new_chunk() {
        let arena = Arena::new(64);
        arena.allocate(32).unwrap();
        arena.allocate(32).unwrap();
        let third = arena.allocate(32).unwrap();

        assert_eq!(arena.chunk_count(), 2);
        assert_eq!(third.offset, 0);
    }

    #[test]
    fn test_oversized_allocation_gets_its_own_chunk() {
        let arena = Arena::new(64);
        let value = arena.allocate(4096).unwrap();
        assert_eq!(value.len(), 4096);
        assert_eq!(arena.chunk_count(), 1);
        assert_eq!(arena.allocated_bytes(), 4096);
    }

    #[test]
    fn test_copies_do_not_alias() {
        let arena = Arena::new(1024);
        let first = arena.copy_from(b"aaaa").unwrap();
        let second = arena.copy_from(b"bbbb").unwrap();

        assert_eq!(&*first, b"aaaa");
        assert_eq!(&*second, b"bbbb");
    }

    #[test]
    fn test_empty_copy_yields_an_empty_range() {
        let arena = Arena::new(64);
        let value = arena.copy_from(b"").unwrap();
        assert_eq!(value.len(), 0);
        assert!(value.is_empty());
        assert_eq!(&*value, b"");
    }
}
