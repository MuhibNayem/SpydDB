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
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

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

    /// Set while the page that the frame is registered for is being read in.
    ///
    /// The thread that loads the page holds the page latch exclusively for
    /// the whole load, so a reader that finds the flag set waits on the latch
    /// and then checks that the load succeeded.
    loading: AtomicBool,
}

impl Frame {
    fn empty() -> Self {
        Self {
            page_id: AtomicU64::new(NO_PAGE),
            page: RwLock::new(Page::new(0, PageType::Leaf)),
            pin_count: AtomicUsize::new(0),
            usage_count: AtomicU8::new(0),
            is_dirty: AtomicBool::new(false),
            loading: AtomicBool::new(false),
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

/// The number of pages that the pool writes back in one batch.
///
/// A page that the pool evicts is written back in a batch, so that the
/// staging area is made durable once for the whole batch and not once for
/// every page. A synchronisation costs a few milliseconds, and a pool that
/// synchronised once per evicted page would spend most of a flush waiting for
/// the disk.
const WRITEBACK_BATCH_SIZE: usize = 64;

/// The staging of the pages that are about to be written to the store.
///
/// The hook copies the pages into a staging area and makes that area durable
/// before the pages reach the store. A page that a power loss tears while it
/// is written can then be restored from the staging area.
pub type StagingHook = Arc<dyn Fn(&[Page]) -> SonicResult<()> + Send + Sync>;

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

    /// The hook that stages the pages that the pool writes back on its own.
    ///
    /// A page that the pool writes back when it evicts a frame has to be
    /// staged as well, because a page that a power loss tears while it is
    /// written cannot be interpreted and the tree cannot descend past it.
    staging: OnceLock<StagingHook>,

    /// The pages that were evicted and that are waiting for the next write back.
    ///
    /// A page that the pool evicts leaves the pool before it reaches the
    /// store, because the frame that held it is needed for another page. Its
    /// content is kept here until the batch that carries it has been staged
    /// and written, so that a read of the page never sees an older copy of it
    /// than the one that the pool holds.
    pending: Mutex<Vec<(PageId, Arc<Page>)>>,

    /// Serializes the write backs that the pool performs on its own.
    ///
    /// The pages that are written back and the pages that the pool evicts
    /// have to be ordered against each other, or a page that is evicted while
    /// a write back is running could be written twice with two different
    /// versions.
    write_back: Mutex<()>,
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
            staging: OnceLock::new(),
            pending: Mutex::new(Vec::new()),
            write_back: Mutex::new(()),
        }
    }

    /// Install the hook that stages the pages that the pool writes back.
    ///
    /// The hook is installed once, before the pool serves a page. A pool
    /// without a hook writes the pages that it evicts straight to the store,
    /// and a page that a power loss tears while it is written is then lost.
    pub fn set_staging_hook(&self, staging: StagingHook) -> SonicResult<()> {
        self.staging
            .set(staging)
            .map_err(|_| SonicError::Internal("the staging hook is already installed".to_owned()))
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
        loop {
            if let Some(guard) = self.fetch_resident(page_id) {
                return Ok(guard);
            }
            if let Some(guard) = self.load_page(page_id, read_ahead)? {
                return Ok(guard);
            }
        }
    }

    /// Pin the frame that holds `page_id`, when the page is resident.
    ///
    /// A frame whose page is still being read in is waited for. When the load
    /// failed the frame no longer names the page, and the caller loads it
    /// again, which reports the failure to it as well.
    fn fetch_resident(&self, page_id: PageId) -> Option<PageGuard> {
        let frame = {
            let state = self.state.lock();
            let &frame_id = state.table.get(&page_id)?;
            let frame = &self.frames[frame_id];
            frame.pin();
            frame.touch();
            Arc::clone(frame)
        };

        if frame.loading.load(Ordering::Acquire) {
            // The loader holds the latch exclusively until the page is in
            // place, so taking the latch in shared mode waits for the load.
            drop(frame.read());
            if frame.page_id() != page_id {
                frame.unpin();
                return None;
            }
        }

        self.hits.fetch_add(1, Ordering::Relaxed);
        Some(PageGuard { frame })
    }

    /// Read a page that is not resident into a frame of the pool.
    ///
    /// The frame is registered for the page before the page is read, and the
    /// page latch is held exclusively until the content is in place. Exactly
    /// one thread therefore loads a page: a second reader finds the frame and
    /// waits for the latch instead of reading a second copy that could
    /// overwrite a newer one, and the frame cannot be evicted while it loads,
    /// because the loader holds a pin on it.
    ///
    /// The newest copy of a page that no frame holds is the newest copy in the
    /// pending list, and the copy in the store otherwise. Nothing else can
    /// produce a newer copy while the page is registered to this frame.
    ///
    /// Returns `None` when another thread registered the page first.
    fn load_page(
        self: &Arc<Self>,
        page_id: PageId,
        read_ahead: bool,
    ) -> SonicResult<Option<PageGuard>> {
        let frame_id = self.acquire_frame()?;
        let frame = Arc::clone(&self.frames[frame_id]);

        let mut latch = {
            let mut state = self.state.lock();
            if state.table.contains_key(&page_id) {
                drop(state);
                self.release_frame(frame_id);
                return Ok(None);
            }

            // The frame is pinned by this thread and is not registered for
            // any page, so no other thread holds its latch for longer than a
            // write back takes to copy it.
            let latch = frame.write();
            frame.loading.store(true, Ordering::Release);
            frame.is_dirty.store(false, Ordering::Release);
            frame.page_id.store(page_id, Ordering::Release);
            state.table.insert(page_id, frame_id);
            latch
        };

        let loaded = match self.pending_copy(page_id) {
            Some(page) => {
                // The page was found in memory, so it is a hit even though it
                // was not held by a frame of the pool.
                self.hits.fetch_add(1, Ordering::Relaxed);
                Ok(page)
            }
            None => {
                self.misses.fetch_add(1, Ordering::Relaxed);
                self.region.read_page(page_id)
            }
        };

        match loaded {
            Ok(page) => {
                *latch = page;
                frame.loading.store(false, Ordering::Release);
                drop(latch);
            }
            Err(error) => {
                {
                    let mut state = self.state.lock();
                    if state.table.get(&page_id) == Some(&frame_id) {
                        state.table.remove(&page_id);
                    }
                    frame.page_id.store(NO_PAGE, Ordering::Release);
                    frame.loading.store(false, Ordering::Release);
                }
                drop(latch);
                // The frame is no longer registered for any page. Readers that
                // were waiting for it still hold a pin, so it is not put on
                // the free list; the clock sweep reclaims it once it is idle.
                frame.unpin();
                return Err(error);
            }
        }

        frame.touch();

        if read_ahead && self.prefetcher.observe(page_id) {
            self.prefetch_ahead(page_id);
        }

        Ok(Some(PageGuard { frame }))
    }

    /// The newest copy of a page that was evicted and that waits for its
    /// write back.
    ///
    /// Copies are appended in the order of their eviction, so the last copy of
    /// a page is its newest one.
    fn pending_copy(&self, page_id: PageId) -> Option<Page> {
        let pending = self.pending.lock();
        pending
            .iter()
            .rev()
            .find(|(queued, _)| *queued == page_id)
            .map(|(_, page)| (**page).clone())
    }

    /// Allocate a new page and return a handle to it.
    pub fn allocate_page(self: &Arc<Self>, page_type: PageType) -> SonicResult<PageGuard> {
        let page_id = self.next_page_id()?;
        let required = (page_id as usize)
            .checked_add(1)
            .and_then(|count| count.checked_mul(PAGE_SIZE))
            .ok_or(SonicError::Storage(StorageError::PageIdExhausted {
                page_id,
            }))?;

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
    ///
    /// The pages are staged through the installed hook when the pool has
    /// one, so that a page that a power loss tears while it is written is
    /// still available in its complete form.
    pub fn flush_all(&self) -> SonicResult<()> {
        self.flush_all_staged(|pages| match self.staging.get() {
            Some(staging) => staging(pages),
            None => Ok(()),
        })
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
        // The write back and the evictions are ordered against each other, so
        // that a page cannot be written twice with two different versions.
        let _write_back = self.write_back.lock();

        let mut captured = Vec::new();

        for frame in &self.frames {
            if !frame.is_dirty() {
                continue;
            }
            let guard = frame.read();
            let page_id = frame.page_id();
            if page_id == NO_PAGE {
                continue;
            }
            captured.push((Arc::clone(frame), page_id, guard.version(), guard.clone()));
        }

        // The pages that were evicted and that are waiting for their write
        // back are written as well. They are not held by a frame any more, so
        // nothing else would write them, and the checkpoint that the caller
        // records may only cover pages that the store holds.
        let pending_pages: Vec<(PageId, Arc<Page>)> = self.pending.lock().clone();

        // A page can have a copy in the pending list and a newer copy in a
        // frame, when it was read back and modified after its eviction. Every
        // page is written once, with its newest copy: writing both would let
        // the order of the writes decide which copy the store keeps, and the
        // frame would be marked clean although the store held the older copy.
        let mut newest: HashMap<PageId, (u64, Page)> = HashMap::new();
        for (page_id, page) in &pending_pages {
            let version = page.version();
            if newest.get(page_id).is_none_or(|(held, _)| *held < version) {
                newest.insert(*page_id, (version, (**page).clone()));
            }
        }
        for (_, page_id, version, page) in &captured {
            if newest
                .get(page_id)
                .is_none_or(|(held, _)| *held <= *version)
            {
                newest.insert(*page_id, (*version, page.clone()));
            }
        }

        let mut pages: Vec<Page> = newest.into_values().map(|(_, page)| page).collect();
        pages.sort_unstable_by_key(Page::page_id);

        // The staging callback runs even when no page is dirty, because the
        // caller may stage a page of its own, such as the metadata.
        stage(&pages)?;

        if pages.is_empty() {
            return Ok(());
        }

        self.region.write_pages(&pages)?;
        self.flushed_pages
            .fetch_add(pages.len() as u64, Ordering::Relaxed);

        for (frame, page_id, version, _) in captured {
            clear_dirty_if_unchanged(&frame, page_id, version);
        }

        // Only the copies that were written leave the list.
        {
            let mut pending = self.pending.lock();
            pending.retain(|(_, queued)| {
                !pending_pages
                    .iter()
                    .any(|(_, written)| Arc::ptr_eq(written, queued))
            });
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

    /// Take the next page identifier.
    ///
    /// The counter cannot be allowed to wrap. A wrapped counter hands out the
    /// identifier of the metadata page again, and the write that carried it
    /// would destroy the metadata of the store and with it the description of
    /// every page that the store holds.
    fn next_page_id(&self) -> SonicResult<PageId> {
        self.next_page_id
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |current| {
                current.checked_add(1)
            })
            .map_err(|current| {
                SonicError::Storage(StorageError::PageIdExhausted { page_id: current })
            })
    }

    /// Restore the page identifier counter when a store is reopened.
    ///
    /// The counter only ever moves forward, so a stale or lower value can never
    /// make the engine hand out an identifier that the file already uses.
    ///
    /// The counter names the identifier that the engine hands out next, and
    /// that identifier is multiplied by the size of a page to reach the offset
    /// of the page in the file. A counter that the file cannot back is
    /// therefore refused: the file is the ground truth for how many pages the
    /// store has, and a counter beyond it would place the pages that follow
    /// at an offset that no page can represent.
    pub fn restore_page_id_counter(&self, next_page_id: PageId) -> SonicResult<()> {
        let pages = self.region.size_bytes() / PAGE_SIZE;
        let capacity = u64::try_from(pages).unwrap_or(u64::MAX);

        if next_page_id > capacity {
            return Err(SonicError::Corruption(format!(
                "the metadata names the page identifier {next_page_id}, but the file holds only {capacity} pages"
            )));
        }

        self.next_page_id.fetch_max(next_page_id, Ordering::SeqCst);
        Ok(())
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

            let queued = {
                let mut state = self.state.lock();

                if frame.pin_count() > 0 {
                    continue;
                }

                if frame.usage_count.load(Ordering::Relaxed) > 0 {
                    frame.usage_count.fetch_sub(1, Ordering::Relaxed);
                    continue;
                }

                let victim = frame.page_id.load(Ordering::Acquire);
                let dirty = victim != NO_PAGE && frame.is_dirty.load(Ordering::Acquire);

                // A dirty page is handed to the pending list in the same
                // critical section that removes it from the page table. A
                // reader that misses the page in the table therefore always
                // finds it in the pending list, and never reads the older
                // copy that the store still holds, or a slot of the store
                // that was never written. No thread holds a pin on the frame,
                // so its content cannot change while it is copied.
                if dirty {
                    let copy = Arc::new(frame.read().clone());
                    let mut pending = self.pending.lock();
                    pending.retain(|(queued, _)| *queued != victim);
                    pending.push((victim, copy));
                }

                if victim != NO_PAGE {
                    state.table.remove(&victim);
                }

                frame.page_id.store(NO_PAGE, Ordering::Release);
                frame.is_dirty.store(false, Ordering::Release);
                frame.pin();

                dirty
            };

            if queued {
                // The pages are written back in a batch, so that the staging
                // area is made durable once for the whole batch and not once
                // for every page. A synchronisation costs a few milliseconds,
                // and a pool that synchronised once per evicted page would
                // spend most of a flush waiting for the disk.
                let full = self.pending.lock().len() >= WRITEBACK_BATCH_SIZE;
                if full {
                    let _write_back = self.write_back.lock();
                    if let Err(error) = self.write_back_pending() {
                        // The evicted page stays in the pending list, where
                        // every reader finds it and the next write back
                        // retries it, so the frame can still be released.
                        drop(_write_back);
                        self.release_frame(index);
                        return Err(error);
                    }
                }
            }

            return Ok(index);
        }

        Err(SonicError::Storage(StorageError::BufferPoolExhausted {
            pool_size: total,
        }))
    }

    /// Write the pages that were evicted and that are waiting for it.
    ///
    /// The pages are staged and the staging area is made durable before they
    /// reach the store, so that a page that a power loss tears while it is
    /// written is still available in its complete form. The staged copies stay
    /// in the staging area until the store is made durable, which the engine
    /// does before it records the checkpoint that covers the pages.
    ///
    /// The pages are removed from the pending list only after they have
    /// reached the store. A read of a page that is being written back is
    /// therefore served from the pending list, and never from the older copy
    /// that the store holds until the write reaches it.
    ///
    /// The caller holds the write back lock.
    fn write_back_pending(&self) -> SonicResult<()> {
        let batch: Vec<(PageId, Arc<Page>)> = {
            let pending = self.pending.lock();
            pending.clone()
        };

        if batch.is_empty() {
            return Ok(());
        }

        // The pages are copied outside of the lock, so that a read is not held
        // up while a megabyte of pages is copied.
        let pages: Vec<Page> = batch.iter().map(|(_, page)| (**page).clone()).collect();

        if let Some(staging) = self.staging.get() {
            staging(&pages)?;
        }

        self.region.write_pages(&pages)?;

        // Only the copies that were written leave the list. A newer copy of a
        // page that was queued while the batch was written stays, because it
        // has not reached the store yet.
        {
            let mut pending = self.pending.lock();
            pending.retain(|(_, queued)| {
                !batch
                    .iter()
                    .any(|(_, written)| Arc::ptr_eq(written, queued))
            });
        }

        self.flushed_pages
            .fetch_add(pages.len() as u64, Ordering::Relaxed);

        Ok(())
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
    fn test_the_page_identifier_counter_refuses_a_value_the_file_cannot_back() {
        let (_dir, pool) = pool_with(16);

        let capacity = (pool.region().size_bytes() / PAGE_SIZE) as u64;

        assert!(pool.restore_page_id_counter(capacity).is_ok());
        assert!(pool.restore_page_id_counter(capacity + 1).is_err());
        assert!(pool.restore_page_id_counter(u64::MAX).is_err());
    }

    #[test]
    fn test_the_page_identifier_counter_does_not_wrap() {
        let (_dir, pool) = pool_with(16);

        pool.next_page_id.store(u64::MAX, Ordering::SeqCst);

        let error = pool.next_page_id().unwrap_err();
        assert!(matches!(
            error,
            SonicError::Storage(StorageError::PageIdExhausted { .. })
        ));

        // The counter is left where it was, so the identifier of the metadata
        // page is never handed out a second time.
        assert_eq!(pool.next_page_id.load(Ordering::SeqCst), u64::MAX);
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
    fn test_a_fetch_that_races_with_a_write_back_never_rolls_the_page_back() {
        let (dir, pool) = pool_with(4);
        let path = dir.path().join("data.db");

        let guard = pool.allocate_page(PageType::Leaf).unwrap();
        let page_id = guard.page_id();
        {
            let mut page = guard.write();
            page.insert(0, b"key", b"v0").unwrap();
            page.set_version(1);
        }
        pool.mark_dirty(page_id).unwrap();
        drop(guard);

        let writer_pool = Arc::clone(&pool);
        let writer = std::thread::spawn(move || {
            for round in 1..=200u64 {
                let guard = writer_pool.fetch(page_id).unwrap();
                {
                    let mut page = guard.write();
                    page.insert(0, b"key", format!("v{round}").as_bytes())
                        .unwrap();
                    page.set_version(round + 1);
                }
                writer_pool.mark_dirty(page_id).unwrap();
                drop(guard);
                writer_pool.flush_all().unwrap();
            }
        });

        let reader_pool = Arc::clone(&pool);
        let reader = std::thread::spawn(move || {
            for _ in 0..200u64 {
                let guard = reader_pool.fetch(page_id).unwrap();
                let payload = guard.read().payload(0).unwrap().to_vec();
                drop(guard);
                assert!(
                    payload.starts_with(b"v"),
                    "the pool served a payload that was never written"
                );
            }
        });

        writer.join().unwrap();
        reader.join().unwrap();

        let region = MmapRegion::open(&path).unwrap();
        let stored = region.read_page(page_id).unwrap();
        assert_eq!(stored.version(), 201, "the store holds an older version");
    }

    #[test]
    fn test_an_evicted_dirty_page_is_staged_before_it_reaches_the_store() {
        let (dir, pool) = pool_with(2);

        let region = Arc::clone(pool.region());
        let staged = Arc::new(Mutex::new(Vec::new()));
        let recorder = Arc::clone(&staged);
        pool.set_staging_hook(Arc::new(move |pages: &[Page]| {
            for page in pages {
                // The page must not have reached the store yet, because a page
                // that a power loss tears while it is written can only be
                // restored from a copy that was made durable first.
                assert!(
                    region.read_page(page.page_id()).is_err(),
                    "the page reached the store before it was staged"
                );
            }
            recorder
                .lock()
                .extend(pages.iter().map(|page| page.page_id()));
            Ok(())
        }))
        .unwrap();

        let guard = pool.allocate_page(PageType::Leaf).unwrap();
        let page_id = guard.page_id();
        {
            let mut page = guard.write();
            page.insert(0, b"key", b"value").unwrap();
        }
        pool.mark_dirty(page_id).unwrap();
        drop(guard);

        // The pool holds two frames, so the third page forces the eviction of
        // the frame that holds the dirty page.
        let _second = pool.allocate_page(PageType::Leaf).unwrap();
        let _third = pool.allocate_page(PageType::Leaf).unwrap();

        // The evicted page is written back in a batch, and the batch is
        // written when the store is flushed.
        pool.flush_all().unwrap();

        let staged = staged.lock().clone();
        assert!(
            staged.contains(&page_id),
            "the dirty page reached the store without being staged"
        );

        let region = MmapRegion::open(&dir.path().join("data.db")).unwrap();
        assert_eq!(region.read_page(page_id).unwrap().key(0).unwrap(), b"key");
    }

    #[test]
    fn test_a_page_that_is_being_evicted_is_never_read_from_the_store() {
        let (_dir, pool) = pool_with(2);

        // The staging hook parks the first write back while it holds the
        // write back lock, which is the moment at which an eviction used to
        // leave its page neither in the page table nor in the pending list.
        let (parked_sender, parked) = std::sync::mpsc::channel::<()>();
        let (release, released) = std::sync::mpsc::channel::<()>();
        let released = Mutex::new(Some(released));
        let parked_sender = Mutex::new(Some(parked_sender));
        pool.set_staging_hook(Arc::new(move |_: &[Page]| {
            if let Some(sender) = parked_sender.lock().take() {
                sender.send(()).unwrap();
                if let Some(receiver) = released.lock().take() {
                    receiver.recv().unwrap();
                }
            }
            Ok(())
        }))
        .unwrap();

        let flusher_pool = Arc::clone(&pool);
        let flusher = std::thread::spawn(move || flusher_pool.flush_all().unwrap());
        parked.recv().unwrap();

        // A page that the store has never seen is modified and then evicted,
        // and read back while the write back is still parked. The work runs
        // on its own thread, so that a pool that blocks the eviction behind
        // the parked write back fails the test instead of hanging it.
        let worker_pool = Arc::clone(&pool);
        let (done, outcome) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let guard = worker_pool.allocate_page(PageType::Leaf).unwrap();
            let page_id = guard.page_id();
            guard.write().insert(0, b"key", b"value").unwrap();
            worker_pool.mark_dirty(page_id).unwrap();
            drop(guard);

            for _ in 0..2 {
                drop(worker_pool.allocate_page(PageType::Leaf).unwrap());
            }

            let fetched = worker_pool
                .fetch(page_id)
                .map(|guard| guard.read().payload(0).unwrap().to_vec());
            let _ = done.send(fetched.map_err(|error| error.to_string()));
        });

        let fetched = outcome
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("the eviction waited for the parked write back");
        assert_eq!(
            fetched.expect("the evicted page must stay readable"),
            b"value"
        );

        release.send(()).unwrap();
        flusher.join().unwrap();
    }

    #[test]
    fn test_a_write_back_keeps_the_newest_copy_of_a_page_that_was_evicted_and_read_back() {
        let (dir, pool) = pool_with(2);

        let guard = pool.allocate_page(PageType::Leaf).unwrap();
        let page_id = guard.page_id();
        {
            let mut page = guard.write();
            page.insert(0, b"key", b"old").unwrap();
            page.bump_version();
        }
        pool.mark_dirty(page_id).unwrap();
        drop(guard);

        // The page is evicted into the pending list and read back from it.
        drop(pool.allocate_page(PageType::Leaf).unwrap());
        drop(pool.allocate_page(PageType::Leaf).unwrap());
        let guard = pool.fetch(page_id).unwrap();
        {
            let mut page = guard.write();
            page.remove(0).unwrap();
            page.insert(0, b"key", b"new").unwrap();
            page.bump_version();
        }
        pool.mark_dirty(page_id).unwrap();
        drop(guard);

        // The write back sees the older copy in the pending list and the
        // newer copy in the frame, and the store has to keep the newer one.
        pool.flush_all().unwrap();

        let region = MmapRegion::open(&dir.path().join("data.db")).unwrap();
        assert_eq!(
            region.read_page(page_id).unwrap().payload(0).unwrap(),
            b"new"
        );
        assert!(pool.pending.lock().is_empty());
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
