//! Clock-sweep page cache for the row store.
//!
//! The pool owns a fixed set of page frames. Frames are recycled using a
//! clock hand that walks the frame array, which approximates least-recently-used
//! eviction without maintaining a linked list and therefore without the
//! pointer chasing or lock contention that an exact LRU would introduce.
//!
//! The read-write lock inside a frame doubles as the page latch. Readers hold
//! it in shared mode and writers hold it exclusively, so the tree can couple
//! latches from parent to child without ever observing a torn page.

use std::collections::HashMap;
use std::ops::Deref;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};

use parking_lot::{Mutex, RwLock, RwLockReadGuard, RwLockWriteGuard};
use sonic_core::error::StorageError;
use sonic_core::{PageId, SonicError, SonicResult};

use crate::mmap::MmapRegion;
use crate::page::{PAGE_SIZE, Page, PageType};

use super::prefetch::Prefetcher;

/// Identifier of a frame within the pool.
pub type FrameId = usize;

/// Highest usage count a frame can reach before the clock hand stops granting
/// it further second chances.
const MAX_USAGE_COUNT: u8 = 5;

/// Granularity used when growing the underlying file.
const FILE_GROWTH_CHUNK: usize = 64 * 1024 * 1024;

/// Page identifier reserved for frames that are not currently in use.
const NO_PAGE: PageId = u64::MAX;

/// Clear the dirty flag of a frame that was written back.
///
/// The flag is only cleared when the frame still holds the page that was
/// written and the page has not been modified since. Comparing the version
/// alone is not enough: a frame can be evicted and handed to a different page
/// while a write-back is in flight, and two different pages can carry the same
/// version. Clearing the flag of the wrong page would leave it unwritten, and
/// the store would then read a page that was never persisted.
fn clear_dirty_if_unchanged(frame: &Frame, page_id: PageId, version: u64) {
    let guard = frame.write();
    if frame.page_id() == page_id && guard.version() == version {
        frame.is_dirty.store(false, Ordering::Release);
    }
}

/// A cached page frame.
pub struct Frame {
    page_id: AtomicU64,
    page: RwLock<Page>,
    pin_count: AtomicUsize,
    usage_count: AtomicU8,
    is_dirty: AtomicBool,
}

impl Frame {
    fn empty() -> Self {
        Self {
            page_id: AtomicU64::new(NO_PAGE),
            page: RwLock::new(Page::new(0, PageType::Leaf)),
            pin_count: AtomicUsize::new(0),
            usage_count: AtomicU8::new(0),
            is_dirty: AtomicBool::new(false),
        }
    }

    /// Identifier of the page currently held by this frame.
    pub fn page_id(&self) -> PageId {
        self.page_id.load(Ordering::Acquire)
    }

    /// Number of outstanding pins on this frame.
    pub fn pin_count(&self) -> usize {
        self.pin_count.load(Ordering::Acquire)
    }

    /// Whether this frame holds modifications that are not yet on disk.
    pub fn is_dirty(&self) -> bool {
        self.is_dirty.load(Ordering::Acquire)
    }

    /// Acquire the page latch in shared mode.
    pub fn read(&self) -> RwLockReadGuard<'_, Page> {
        self.page.read()
    }

    /// Acquire the page latch in exclusive mode.
    pub fn write(&self) -> RwLockWriteGuard<'_, Page> {
        self.page.write()
    }

    fn pin(&self) {
        self.pin_count.fetch_add(1, Ordering::AcqRel);
    }

    fn unpin(&self) {
        self.pin_count.fetch_sub(1, Ordering::AcqRel);
    }

    fn touch(&self) {
        let mut current = self.usage_count.load(Ordering::Relaxed);
        while current < MAX_USAGE_COUNT {
            match self.usage_count.compare_exchange_weak(
                current,
                current + 1,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return,
                Err(actual) => current = actual,
            }
        }
    }

    fn mark_dirty(&self) {
        self.is_dirty.store(true, Ordering::Release);
    }
}

/// A pinned handle to a page frame.
///
/// The frame stays resident in the pool for as long as the guard lives.
pub struct PageGuard {
    frame: Arc<Frame>,
}

impl PageGuard {
    /// Identifier of the page held by this guard.
    pub fn page_id(&self) -> PageId {
        self.frame.page_id()
    }

    /// The underlying frame.
    pub fn frame(&self) -> &Arc<Frame> {
        &self.frame
    }
}

impl Deref for PageGuard {
    type Target = Frame;

    fn deref(&self) -> &Frame {
        &self.frame
    }
}

impl Drop for PageGuard {
    fn drop(&mut self) {
        self.frame.unpin();
    }
}

/// Counters describing pool behaviour.
#[derive(Debug, Clone, Copy, Default)]
pub struct BufferPoolStats {
    /// Number of page lookups served from a resident frame.
    pub hits: u64,
    /// Number of page lookups that had to be loaded from disk.
    pub misses: u64,
    /// Number of pages currently resident in the pool.
    pub resident_pages: u64,
    /// Number of pages that have been written back to disk.
    pub flushed_pages: u64,
}

/// The mutable bookkeeping of the pool.
///
/// The page table and the free list share one lock so that a frame can never
/// be handed to two threads at the same time. A frame is claimed by pinning
/// it while the lock is held, which keeps the clock sweep away from it.
struct PoolState {
    table: HashMap<PageId, FrameId>,
    free_frames: Vec<FrameId>,
}

/// A clock-sweep cache of page frames.
pub struct BufferPool {
    frames: Vec<Arc<Frame>>,
    state: Mutex<PoolState>,
    clock_hand: AtomicUsize,
    next_page_id: AtomicU64,
    region: Arc<MmapRegion>,
    prefetcher: Prefetcher,
    hits: AtomicU64,
    misses: AtomicU64,
    flushed_pages: AtomicU64,
}

impl BufferPool {
    /// Create a pool that caches up to `pool_size_pages` pages.
    pub fn new(region: Arc<MmapRegion>, pool_size_pages: usize) -> Self {
        let frames = (0..pool_size_pages)
            .map(|_| Arc::new(Frame::empty()))
            .collect::<Vec<_>>();
        let free_frames = (0..pool_size_pages).rev().collect::<Vec<_>>();

        Self {
            frames,
            state: Mutex::new(PoolState {
                table: HashMap::new(),
                free_frames,
            }),
            clock_hand: AtomicUsize::new(0),
            next_page_id: AtomicU64::new(1),
            region,
            prefetcher: Prefetcher::default(),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            flushed_pages: AtomicU64::new(0),
        }
    }

    /// Fetch a page, loading it from the store when it is not resident.
    pub fn fetch(self: &Arc<Self>, page_id: PageId) -> SonicResult<PageGuard> {
        self.fetch_page(page_id, true)
    }

    /// Fetch a page and, when the access continues a forward scan, read ahead.
    ///
    /// The read ahead must never read ahead itself. A prefetched page that
    /// triggered another read ahead would nest the fetches as deeply as the
    /// number of pages that the pool can hold, because every level of the
    /// nesting holds a pin on its own page. The nesting would overflow the
    /// stack of the thread that performs the scan and abort the process.
    fn fetch_page(self: &Arc<Self>, page_id: PageId, read_ahead: bool) -> SonicResult<PageGuard> {
        {
            let state = self.state.lock();
            if let Some(&frame_id) = state.table.get(&page_id) {
                let frame = &self.frames[frame_id];
                frame.pin();
                frame.touch();
                self.hits.fetch_add(1, Ordering::Relaxed);
                return Ok(PageGuard {
                    frame: Arc::clone(frame),
                });
            }
        }

        self.misses.fetch_add(1, Ordering::Relaxed);

        let page = self.region.read_page(page_id)?;
        let frame_id = self.acquire_frame()?;
        let frame = &self.frames[frame_id];

        {
            let mut state = self.state.lock();
            if let Some(&existing) = state.table.get(&page_id) {
                drop(state);
                self.release_frame(frame_id);
                let existing_frame = &self.frames[existing];
                existing_frame.pin();
                existing_frame.touch();
                return Ok(PageGuard {
                    frame: Arc::clone(existing_frame),
                });
            }

            *frame.write() = page;
            frame.page_id.store(page_id, Ordering::Release);
            frame.is_dirty.store(false, Ordering::Release);
            state.table.insert(page_id, frame_id);
        }

        frame.touch();

        if read_ahead && self.prefetcher.observe(page_id) {
            self.prefetch_ahead(page_id);
        }

        Ok(PageGuard {
            frame: Arc::clone(frame),
        })
    }

    /// Allocate a new page and return a handle to it.
    pub fn allocate_page(self: &Arc<Self>, page_type: PageType) -> SonicResult<PageGuard> {
        let page_id = self.next_page_id.fetch_add(1, Ordering::SeqCst);
        let required = (page_id as usize + 1) * PAGE_SIZE;

        if required > self.region.size_bytes() {
            let target = required.max(self.region.size_bytes() + FILE_GROWTH_CHUNK);
            self.region.grow(target)?;
        }

        let frame_id = self.acquire_frame()?;
        let frame = &self.frames[frame_id];

        *frame.write() = Page::new(page_id, page_type);
        frame.page_id.store(page_id, Ordering::Release);
        frame.mark_dirty();
        self.state.lock().table.insert(page_id, frame_id);

        frame.touch();

        Ok(PageGuard {
            frame: Arc::clone(frame),
        })
    }

    /// Write every dirty page back to the store.
    ///
    /// The pages are handed to the operating system but are not made durable.
    /// A page cache writeback does not need to be durable, because the
    /// write-ahead log holds every mutation that the page contains and can
    /// rebuild it during recovery.
    pub fn flush_all(&self) -> SonicResult<()> {
        self.flush_all_staged(|_| Ok(()))
    }

    /// Write every dirty page back to the store, staging the pages first.
    ///
    /// The staging callback receives the pages that are about to be written
    /// and runs before they reach the store. It can copy them into a staging
    /// area and make that area durable, so that a page that a power loss
    /// tears while it is written can be restored from the staging area. The
    /// callback runs even when no page is dirty, so that the caller can stage
    /// a page of its own.
    pub fn flush_all_staged(
        &self,
        stage: impl FnOnce(&[Page]) -> SonicResult<()>,
    ) -> SonicResult<()> {
        let mut captured = Vec::new();

        for frame in &self.frames {
            if !frame.is_dirty() {
                continue;
            }
            let guard = frame.read();
            captured.push((
                Arc::clone(frame),
                frame.page_id(),
                guard.version(),
                guard.clone(),
            ));
        }

        let pages = captured
            .iter()
            .map(|(_, _, _, page)| page.clone())
            .collect::<Vec<_>>();

        // The staging callback runs even when no page is dirty, because the
        // caller may stage a page of its own, such as the metadata.
        stage(&pages)?;

        if pages.is_empty() {
            return Ok(());
        }

        self.region.write_pages(&pages)?;
        self.flushed_pages
            .fetch_add(captured.len() as u64, Ordering::Relaxed);

        for (frame, page_id, version, _) in captured {
            clear_dirty_if_unchanged(&frame, page_id, version);
        }

        Ok(())
    }

    /// Write every dirty page back to the store and make them durable.
    pub fn flush_all_and_sync(&self) -> SonicResult<()> {
        self.flush_all()?;
        self.region.sync()
    }

    /// Write back a single page if it holds unflushed modifications.
    pub fn flush_page(&self, page_id: PageId) -> SonicResult<()> {
        let frame_id = match self.state.lock().table.get(&page_id) {
            Some(&frame_id) => frame_id,
            None => return Ok(()),
        };
        let frame = &self.frames[frame_id];

        if !frame.is_dirty() {
            return Ok(());
        }

        let (version, page) = {
            let guard = frame.read();
            (guard.version(), guard.clone())
        };
        self.region.write_pages(&[page])?;
        self.flushed_pages.fetch_add(1, Ordering::Relaxed);

        clear_dirty_if_unchanged(frame, page_id, version);

        Ok(())
    }

    /// Mark a page as holding unflushed modifications.
    ///
    /// The page has to be resident in the pool. A page that is not resident
    /// cannot be marked, and the caller has to learn about that instead of
    /// losing the modification silently.
    pub fn mark_dirty(&self, page_id: PageId) -> SonicResult<()> {
        let state = self.state.lock();
        let Some(&frame_id) = state.table.get(&page_id) else {
            return Err(SonicError::Storage(StorageError::PageNotFound(page_id)));
        };

        self.frames[frame_id].mark_dirty();
        Ok(())
    }

    /// Number of pages that have been allocated from the store.
    pub fn allocated_pages(&self) -> u64 {
        self.next_page_id.load(Ordering::Acquire)
    }

    /// Restore the page identifier counter when a store is reopened.
    ///
    /// The counter only ever moves forward, so a stale or lower value can never
    /// make the engine hand out an identifier that the file already uses.
    pub fn restore_page_id_counter(&self, next_page_id: PageId) {
        self.next_page_id.fetch_max(next_page_id, Ordering::SeqCst);
    }

    /// The memory-mapped region that backs this pool.
    pub fn region(&self) -> &Arc<MmapRegion> {
        &self.region
    }

    /// Snapshot of the pool counters.
    pub fn stats(&self) -> BufferPoolStats {
        BufferPoolStats {
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            resident_pages: self.state.lock().table.len() as u64,
            flushed_pages: self.flushed_pages.load(Ordering::Relaxed),
        }
    }

    /// Read the pages that follow `page_id` into the pool.
    ///
    /// The pages are fetched without reading ahead themselves, so the read
    /// ahead stays one level deep. A page that cannot be read is skipped: the
    /// page is read again when something asks for it, and the failure is
    /// reported there.
    fn prefetch_ahead(self: &Arc<Self>, page_id: PageId) {
        let range = self.prefetcher.read_ahead_range(page_id);

        // Only the pages that the store allocated are worth reading. The file
        // may be longer than the pages that were written to it, and a page
        // that was never written cannot be read.
        let limit = self.next_page_id.load(Ordering::Acquire);

        for target in range {
            if target >= limit {
                break;
            }
            let ready = {
                let state = self.state.lock();
                !state.free_frames.is_empty() && !state.table.contains_key(&target)
            };
            if !ready {
                continue;
            }
            let _ = self.fetch_page(target, false);
        }
    }

    fn acquire_frame(&self) -> SonicResult<FrameId> {
        {
            let mut state = self.state.lock();
            if let Some(frame_id) = state.free_frames.pop() {
                self.frames[frame_id].pin();
                return Ok(frame_id);
            }
        }
        self.evict_one()
    }

    fn release_frame(&self, frame_id: FrameId) {
        let frame = &self.frames[frame_id];
        frame.unpin();
        frame.page_id.store(NO_PAGE, Ordering::Release);
        frame.is_dirty.store(false, Ordering::Release);
        self.state.lock().free_frames.push(frame_id);
    }

    fn evict_one(&self) -> SonicResult<FrameId> {
        let total = self.frames.len();
        let mut examined = 0usize;

        // The clock hand grants every frame a second chance before it becomes
        // a candidate, so a frame that was used recently is visited as many
        // times as the maximum usage count before it can be evicted. A sweep
        // therefore has to be allowed to travel around the frame array that
        // many times before it can conclude that no victim exists.
        let limit = total * (MAX_USAGE_COUNT as usize + 1);

        while examined < limit {
            let index = self.clock_hand.fetch_add(1, Ordering::Relaxed) % total;
            examined += 1;
            let frame = &self.frames[index];

            if frame.pin_count() > 0 {
                continue;
            }

            if frame.usage_count.load(Ordering::Relaxed) > 0 {
                frame.usage_count.fetch_sub(1, Ordering::Relaxed);
                continue;
            }

            let (victim, needs_flush) = {
                let mut state = self.state.lock();

                if frame.pin_count() > 0 {
                    continue;
                }

                if frame.usage_count.load(Ordering::Relaxed) > 0 {
                    frame.usage_count.fetch_sub(1, Ordering::Relaxed);
                    continue;
                }

                let victim = frame.page_id.load(Ordering::Acquire);
                if victim != NO_PAGE {
                    state.table.remove(&victim);
                }

                frame.page_id.store(NO_PAGE, Ordering::Release);
                frame.pin();

                (victim, frame.is_dirty.load(Ordering::Acquire))
            };

            if needs_flush {
                let (version, page) = {
                    let guard = frame.read();
                    (guard.version(), guard.clone())
                };

                if let Err(error) = self.region.write_pages(&[page]) {
                    // The page could not be written back, so the frame has to
                    // keep holding it. Returning the frame to the pool with
                    // its contents intact lets a later sweep write it out.
                    self.restore_frame(index, victim);
                    return Err(error);
                }

                self.flushed_pages.fetch_add(1, Ordering::Relaxed);

                // A page that was modified while it was being written out
                // still holds changes that the file does not, so it has to
                // stay dirty.
                let guard = frame.write();
                if guard.version() == version {
                    frame.is_dirty.store(false, Ordering::Release);
                }
            }

            return Ok(index);
        }

        Err(SonicError::Storage(StorageError::BufferPoolExhausted {
            pool_size: total,
        }))
    }

    /// Put a frame that could not be evicted back into the page table.
    fn restore_frame(&self, frame_id: FrameId, page_id: PageId) {
        let frame = &self.frames[frame_id];

        if page_id != NO_PAGE {
            frame.page_id.store(page_id, Ordering::Release);
            self.state.lock().table.insert(page_id, frame_id);
        } else {
            frame.is_dirty.store(false, Ordering::Release);
            self.state.lock().free_frames.push(frame_id);
        }

        frame.unpin();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn pool_with(pages: usize) -> (TempDir, Arc<BufferPool>) {
        let dir = TempDir::new().unwrap();
        let region = Arc::new(MmapRegion::open(&dir.path().join("data.db")).unwrap());
        let pool = Arc::new(BufferPool::new(region, pages));
        (dir, pool)
    }

    #[test]
    fn test_allocate_and_fetch_same_page() {
        let (_dir, pool) = pool_with(16);

        let guard = pool.allocate_page(PageType::Leaf).unwrap();
        let page_id = guard.page_id();
        drop(guard);

        let fetched = pool.fetch(page_id).unwrap();
        assert_eq!(fetched.page_id(), page_id);
        assert_eq!(pool.stats().hits, 1);
        assert_eq!(pool.stats().misses, 0);
    }

    #[test]
    fn test_the_dirty_flag_survives_a_frame_that_is_handed_to_another_page() {
        let (_dir, pool) = pool_with(16);

        let guard = pool.allocate_page(PageType::Leaf).unwrap();
        let first_page_id = guard.page_id();
        let frame = Arc::clone(guard.frame());
        drop(guard);

        // The frame is handed to a different page while a write-back of the
        // first page is still in flight. Both pages carry the same version,
        // because a page that was never modified keeps the version it was
        // created with.
        let second_page_id = 42;
        frame.page_id.store(second_page_id, Ordering::Release);
        {
            let mut page = frame.write();
            *page = Page::new(second_page_id, PageType::Leaf);
        }
        frame.mark_dirty();

        clear_dirty_if_unchanged(&frame, first_page_id, 0);

        assert!(
            frame.is_dirty(),
            "the dirty flag of the page that now occupies the frame was cleared"
        );
    }

    #[test]
    fn test_allocated_page_is_dirty_and_flushes() {
        let (_dir, pool) = pool_with(16);

        let guard = pool.allocate_page(PageType::Leaf).unwrap();
        let page_id = guard.page_id();
        {
            let mut page = guard.write();
            page.insert(0, b"key", b"value").unwrap();
            page.set_lsn(7);
        }
        pool.mark_dirty(page_id).unwrap();
        drop(guard);

        pool.flush_all().unwrap();
        assert_eq!(pool.stats().flushed_pages, 1);
    }

    #[test]
    fn test_fetch_after_flush_reads_persisted_content() {
        let (_dir, pool) = pool_with(16);

        let guard = pool.allocate_page(PageType::Leaf).unwrap();
        let page_id = guard.page_id();
        {
            let mut page = guard.write();
            page.insert(0, b"persisted", b"value").unwrap();
            page.set_lsn(1);
        }
        pool.mark_dirty(page_id).unwrap();
        pool.flush_all().unwrap();
        drop(guard);

        let fetched = pool.fetch(page_id).unwrap();
        assert_eq!(fetched.read().key(0).unwrap(), b"persisted");
    }

    #[test]
    fn test_eviction_recycles_frames() {
        let (_dir, pool) = pool_with(4);

        for _ in 0..4 {
            let guard = pool.allocate_page(PageType::Leaf).unwrap();
            drop(guard);
        }
        assert_eq!(pool.stats().resident_pages, 4);

        let guard = pool.allocate_page(PageType::Leaf).unwrap();
        assert!(guard.page_id() >= 4);
        assert_eq!(pool.stats().resident_pages, 4);
    }

    #[test]
    fn test_pinned_frames_are_not_evicted() {
        let (_dir, pool) = pool_with(2);

        let first = pool.allocate_page(PageType::Leaf).unwrap();
        let second = pool.allocate_page(PageType::Leaf).unwrap();
        drop(second);

        let third = pool.allocate_page(PageType::Leaf).unwrap();
        assert_ne!(third.page_id(), first.page_id());
        drop(first);
        drop(third);
    }

    #[test]
    fn test_eviction_survives_frames_that_hold_a_full_usage_count() {
        let (_dir, pool) = pool_with(4);

        for _ in 0..4 {
            let guard = pool.allocate_page(PageType::Leaf).unwrap();
            drop(guard);
        }

        // Every frame was used recently, so the clock hand has to grant each of
        // them a second chance before one of them becomes a victim.
        for _ in 0..16 {
            let guard = pool.allocate_page(PageType::Leaf).unwrap();
            assert!(guard.page_id() >= 4);
        }

        assert_eq!(pool.stats().resident_pages, 4);
    }

    #[test]
    fn test_a_scan_over_more_pages_than_the_pool_holds_succeeds() {
        let (_dir, pool) = pool_with(4);

        for index in 0..32u32 {
            let guard = pool.allocate_page(PageType::Leaf).unwrap();
            {
                let mut page = guard.write();
                page.insert(0, &index.to_be_bytes(), &index.to_le_bytes())
                    .unwrap();
                page.seal();
            }
            pool.mark_dirty(guard.page_id()).unwrap();
            drop(guard);
        }

        for index in 0..32u32 {
            let guard = pool.fetch(index as u64 + 1).unwrap();
            assert_eq!(guard.read().key(0).unwrap(), index.to_be_bytes());
        }
    }
}
