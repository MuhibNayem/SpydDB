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
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use parking_lot::{Mutex, RwLock, RwLockReadGuard, RwLockWriteGuard};
use sonic_core::error::StorageError;
use sonic_core::{PageId, SonicError, SonicResult};

use crate::access::AccessTracker;
use crate::double_write::{DoubleWriteBuffer, StagedCheckpoint};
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

/// Bit of the pin count of a frame that an eviction claimed.
const CLAIMED: usize = 1 << (usize::BITS - 1);

/// Number of page identifiers that one chunk of the page table maps.
const TABLE_CHUNK: usize = 1 << 16;

/// Number of chunks of the page table, which bounds the page identifiers
/// that the pool can hold to 2^32, a store of 64 TiB.
const TABLE_CHUNKS: usize = 1 << 16;

/// The page table: which frame holds a page.
///
/// Page identifiers are dense, so the table is an array indexed by them, in
/// chunks that are allocated when the first page of their range is mapped.
/// A lookup is two loads and takes no lock, so readers that hit the pool do
/// not write to memory that they share. Entries change only under the lock of
/// the pool.
struct PageTable {
    chunks: Box<[OnceLock<Box<[AtomicU32; TABLE_CHUNK]>>]>,
    resident: AtomicUsize,
}

impl PageTable {
    fn new() -> Self {
        Self {
            chunks: (0..TABLE_CHUNKS).map(|_| OnceLock::new()).collect(),
            resident: AtomicUsize::new(0),
        }
    }

    fn slot(&self, page_id: PageId) -> Option<&AtomicU32> {
        if page_id >> 32 != 0 {
            return None;
        }
        let chunk = self.chunks[(page_id >> 16) as usize].get()?;
        Some(&chunk[(page_id as usize) & (TABLE_CHUNK - 1)])
    }

    /// The frame that holds `page_id`, when one does.
    fn get(&self, page_id: PageId) -> Option<FrameId> {
        match self.slot(page_id)?.load(Ordering::Acquire) {
            0 => None,
            entry => Some(entry as usize - 1),
        }
    }

    /// Map `page_id` to `frame_id`. The caller holds the lock of the pool.
    fn insert(&self, page_id: PageId, frame_id: FrameId) -> SonicResult<()> {
        if page_id >> 32 != 0 {
            return Err(SonicError::Storage(StorageError::PageIdExhausted {
                page_id,
            }));
        }
        let chunk = self.chunks[(page_id >> 16) as usize].get_or_init(|| {
            let slots: Box<[AtomicU32]> = (0..TABLE_CHUNK).map(|_| AtomicU32::new(0)).collect();
            slots.try_into().expect("a chunk has the size of a chunk")
        });
        let previous = chunk[(page_id as usize) & (TABLE_CHUNK - 1)]
            .swap(frame_id as u32 + 1, Ordering::AcqRel);
        if previous == 0 {
            self.resident.fetch_add(1, Ordering::Relaxed);
        }
        Ok(())
    }

    /// Unmap `page_id` when it maps to `frame_id`. The caller holds the lock
    /// of the pool.
    fn remove(&self, page_id: PageId, frame_id: FrameId) {
        if let Some(slot) = self.slot(page_id)
            && slot
                .compare_exchange(frame_id as u32 + 1, 0, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
        {
            self.resident.fetch_sub(1, Ordering::Relaxed);
        }
    }

    fn contains(&self, page_id: PageId) -> bool {
        self.get(page_id).is_some()
    }

    fn len(&self) -> usize {
        self.resident.load(Ordering::Relaxed)
    }
}

/// A counter that many threads increment without sharing a cache line.
///
/// Every page lookup counts a hit or a miss. A single atomic would make every
/// reader write to the same cache line, and the line would travel between the
/// cores on every lookup. The counter is spread over stripes on cache lines of
/// their own, and a thread keeps to one stripe.
struct StripedCounter {
    stripes: Box<[PaddedCounter]>,
}

#[repr(align(128))]
struct PaddedCounter(AtomicU64);

/// Number of stripes of a [`StripedCounter`].
const COUNTER_STRIPES: usize = 32;

impl StripedCounter {
    fn new() -> Self {
        Self {
            stripes: (0..COUNTER_STRIPES)
                .map(|_| PaddedCounter(AtomicU64::new(0)))
                .collect(),
        }
    }

    fn increment(&self) {
        self.stripes[thread_stripe()]
            .0
            .fetch_add(1, Ordering::Relaxed);
    }

    fn sum(&self) -> u64 {
        self.stripes
            .iter()
            .map(|stripe| stripe.0.load(Ordering::Relaxed))
            .sum()
    }
}

/// The stripe that the calling thread uses, handed out round robin.
fn thread_stripe() -> usize {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    thread_local! {
        static STRIPE: usize = NEXT.fetch_add(1, Ordering::Relaxed) % COUNTER_STRIPES;
    }
    STRIPE.with(|stripe| *stripe)
}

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

    /// Acquire the page latch in exclusive mode, giving up after `timeout`.
    pub fn try_write_for(
        &self,
        timeout: std::time::Duration,
    ) -> Option<RwLockWriteGuard<'_, Page>> {
        self.page.try_write_for(timeout)
    }

    /// Pin a frame that the caller owns already, or that nothing can claim.
    fn pin(&self) {
        self.pin_count.fetch_add(1, Ordering::AcqRel);
    }

    /// Pin a frame that the caller found without the lock of the pool.
    ///
    /// The pin fails while an eviction claims the frame, and the caller then
    /// takes the slow path, which waits for the eviction under the lock.
    fn try_pin(&self) -> bool {
        let mut current = self.pin_count.load(Ordering::Acquire);
        loop {
            if current & CLAIMED != 0 {
                return false;
            }
            match self.pin_count.compare_exchange_weak(
                current,
                current + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(actual) => current = actual,
            }
        }
    }

    /// Claim a frame that no thread pins, for an eviction.
    ///
    /// The claim succeeds only on a frame without pins, and it keeps every
    /// later pin out until [`Frame::finish_claim`] hands the frame over.
    fn try_claim(&self) -> bool {
        self.pin_count
            .compare_exchange(0, CLAIMED, Ordering::AcqRel, Ordering::Relaxed)
            .is_ok()
    }

    /// Hand a claimed frame to the evicting thread as a frame that it pins.
    fn finish_claim(&self) {
        let released =
            self.pin_count
                .compare_exchange(CLAIMED, 1, Ordering::AcqRel, Ordering::Relaxed);
        debug_assert!(released.is_ok(), "a claimed frame was pinned");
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
/// The frame stays resident in the pool for as long as the guard lives. The
/// guard borrows the frame from the pool instead of sharing ownership of it:
/// the frames live as long as the pool, and a reference count would make
/// every reader of a hot page, such as the root, write to the same memory.
pub struct PageGuard<'pool> {
    frame: &'pool Frame,
}

impl<'pool> PageGuard<'pool> {
    /// Identifier of the page held by this guard.
    pub fn page_id(&self) -> PageId {
        self.frame.page_id()
    }

    /// The underlying frame.
    pub fn frame(&self) -> &'pool Frame {
        self.frame
    }
}

impl Deref for PageGuard<'_> {
    type Target = Frame;

    fn deref(&self) -> &Frame {
        self.frame
    }
}

impl Drop for PageGuard<'_> {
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
/// Every change of the page table and of the free list happens under this
/// lock, so a frame can never be handed to two threads at the same time.
struct PoolState {
    free_frames: Vec<FrameId>,
}

/// The number of evicted pages that the pool writes back in one batch.
///
/// An evicted page is written back without a synchronisation, because the
/// staging area only has to be durable when a checkpoint commits. The batch
/// keeps the write back lock and the staging lock from being taken for every
/// single eviction.
const WRITEBACK_BATCH_SIZE: usize = 64;

/// A clock-sweep cache of page frames.
pub struct BufferPool {
    frames: Vec<Arc<Frame>>,
    /// The lock under which the page table and the free list change.
    ///
    /// A reader that hits the pool takes no lock: it finds the frame in the
    /// page table and pins it, and the pin fails while an eviction claims the
    /// frame, which keeps the two apart.
    state: Mutex<PoolState>,

    /// Which frame holds a page.
    table: PageTable,
    clock_hand: AtomicUsize,
    next_page_id: AtomicU64,
    region: Arc<MmapRegion>,
    prefetcher: Prefetcher,
    hits: StripedCounter,
    misses: StripedCounter,
    flushed_pages: AtomicU64,
    access: AccessTracker,

    /// The staging area that takes the pages that the pool evicts.
    ///
    /// A pool with a staging area never writes a page to the store on its
    /// own. An evicted page goes into the staging area and is read back from
    /// there, and the store only changes when a checkpoint commits. A pool
    /// without one writes evicted pages straight to the store, which is only
    /// correct for a store that nothing recovers, such as a tree in a test.
    staging: OnceLock<Arc<DoubleWriteBuffer>>,

    /// A checkpoint that the store has not received yet.
    ///
    /// A store that is opened for reading finds the checkpoint that committed
    /// before a crash in the staging area. That checkpoint is the newest
    /// complete image of the store, so its pages are served instead of the
    /// store's own. A store that is opened for writing never holds one: its
    /// recovery copies the checkpoint into the store before the store is read.
    overlay: OnceLock<Arc<StagedCheckpoint>>,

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
        // The page table names a frame in 32 bits.
        let pool_size_pages = pool_size_pages.min(u32::MAX as usize - 1);
        let frames = (0..pool_size_pages)
            .map(|_| Arc::new(Frame::empty()))
            .collect::<Vec<_>>();
        let free_frames = (0..pool_size_pages).rev().collect::<Vec<_>>();

        Self {
            frames,
            state: Mutex::new(PoolState { free_frames }),
            table: PageTable::new(),
            clock_hand: AtomicUsize::new(0),
            next_page_id: AtomicU64::new(1),
            region,
            prefetcher: Prefetcher::default(),
            hits: StripedCounter::new(),
            misses: StripedCounter::new(),
            flushed_pages: AtomicU64::new(0),
            access: AccessTracker::new(),
            staging: OnceLock::new(),
            overlay: OnceLock::new(),
            pending: Mutex::new(Vec::new()),
            write_back: Mutex::new(()),
        }
    }

    /// Install the staging area that takes the pages that the pool evicts.
    ///
    /// The staging area is installed once, before the pool serves a page, and
    /// it has to be recovered already.
    pub fn set_staging(&self, staging: Arc<DoubleWriteBuffer>) -> SonicResult<()> {
        self.staging
            .set(staging)
            .map_err(|_| SonicError::Internal("the staging area is already installed".to_owned()))
    }

    /// Install the checkpoint that the store has not received yet.
    ///
    /// The pages of the checkpoint are served instead of the store's own, so
    /// that a store that is opened for reading shows the newest complete image
    /// of the store and never an older one.
    pub fn set_overlay(&self, overlay: Arc<StagedCheckpoint>) -> SonicResult<()> {
        self.overlay.set(overlay).map_err(|_| {
            SonicError::Internal("the checkpoint overlay is already installed".to_owned())
        })
    }

    /// Fetch a page, loading it from the store when it is not resident.
    pub fn fetch(self: &Arc<Self>, page_id: PageId) -> SonicResult<PageGuard<'_>> {
        self.fetch_page(page_id, true)
    }

    /// Fetch a page and, when the access continues a forward scan, read ahead.
    ///
    /// The read ahead must never read ahead itself. A prefetched page that
    /// triggered another read ahead would nest the fetches as deeply as the
    /// number of pages that the pool can hold, because every level of the
    /// nesting holds a pin on its own page. The nesting would overflow the
    /// stack of the thread that performs the scan and abort the process.
    fn fetch_page(
        self: &Arc<Self>,
        page_id: PageId,
        read_ahead: bool,
    ) -> SonicResult<PageGuard<'_>> {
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
    fn fetch_resident(&self, page_id: PageId) -> Option<PageGuard<'_>> {
        let frame_id = self.table.get(page_id)?;
        let frame = &self.frames[frame_id];
        if !frame.try_pin() {
            return None;
        }
        // The table was read without the lock, so the frame may have been
        // given to another page since. The pin keeps it from changing hands
        // from here on.
        if frame.page_id() != page_id {
            frame.unpin();
            return None;
        }
        frame.touch();

        if frame.loading.load(Ordering::Acquire) {
            // The loader holds the latch exclusively until the page is in
            // place, so taking the latch in shared mode waits for the load.
            drop(frame.read());
            if frame.page_id() != page_id {
                frame.unpin();
                return None;
            }
        }

        self.hits.increment();
        self.access.record_read(page_id);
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
    ) -> SonicResult<Option<PageGuard<'_>>> {
        let frame_id = self.acquire_frame()?;
        let frame: &Frame = &self.frames[frame_id];

        let mut latch = {
            let state = self.state.lock();
            if self.table.contains(page_id) {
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
            if let Err(error) = self.table.insert(page_id, frame_id) {
                frame.page_id.store(NO_PAGE, Ordering::Release);
                frame.loading.store(false, Ordering::Release);
                drop(latch);
                drop(state);
                self.release_frame(frame_id);
                return Err(error);
            }
            latch
        };

        let loaded = match self.pending_copy(page_id) {
            Some(page) => {
                // The page was found in memory, so it is a hit even though it
                // was not held by a frame of the pool.
                self.hits.increment();
                Ok(page)
            }
            None => {
                self.misses.increment();
                self.read_written_page(page_id)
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
                    let _state = self.state.lock();
                    self.table.remove(page_id, frame_id);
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
        self.access.record_read(page_id);

        if read_ahead && self.prefetcher.observe(page_id) {
            self.prefetch_ahead(page_id);
        }

        Ok(Some(PageGuard { frame }))
    }

    /// Read a page that no frame holds and that no write back is waiting for.
    ///
    /// A page that was written back since the last checkpoint is in the
    /// staging area, and every other page is in the store.
    fn read_written_page(&self, page_id: PageId) -> SonicResult<Page> {
        // A checkpoint that the store has not received yet is the newest
        // complete image of the store, so it is served before anything else.
        if let Some(overlay) = self.overlay.get()
            && let Some(page) = overlay.page(page_id)?
        {
            // The store may hold a newer copy of the page: the checkpoint that
            // a crash left behind may have been copied into the store before
            // the crash, and the store may have been written again since. The
            // versions decide which of the two is the newer one, exactly as
            // they decide it in the recovery of a store that is opened for
            // writing.
            match self.region.read_page(page_id) {
                Ok(stored) if stored.version() >= page.version() => return Ok(stored),
                _ => return Ok(page),
            }
        }
        if let Some(staging) = self.staging.get()
            && let Some(page) = staging.read_page(page_id)?
        {
            return Ok(page);
        }
        self.region.read_page(page_id)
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
    pub fn allocate_page(self: &Arc<Self>, page_type: PageType) -> SonicResult<PageGuard<'_>> {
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
        {
            let _state = self.state.lock();
            if let Err(error) = self.table.insert(page_id, frame_id) {
                drop(_state);
                self.release_frame(frame_id);
                return Err(error);
            }
        }

        frame.touch();

        Ok(PageGuard { frame })
    }

    /// Write every modified page to the store, without metadata.
    ///
    /// This is a checkpoint that carries no page of its own, which suits a
    /// tree that is used without the engine. See [`BufferPool::checkpoint`].
    pub fn flush_all(&self) -> SonicResult<()> {
        self.checkpoint(&[])
    }

    /// Write every modified page and `extra` to the store as one atomic unit.
    ///
    /// The pages that frames hold, the pages that wait for their write back,
    /// and `extra`, which carries the metadata page of the engine, are
    /// committed to the staging area together with every page that was
    /// evicted into it since the last checkpoint, and only then copied into
    /// the store. A crash at any point leaves the store either at the previous
    /// checkpoint or, after recovery, at this one, and never at a mixture of
    /// the two. The store is durable when the call returns.
    ///
    /// No page may be modified while a checkpoint runs; the engine guarantees
    /// that by running checkpoints under its flush lock.
    pub fn checkpoint(&self, extra: &[Page]) -> SonicResult<()> {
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
        let written = pages.len();
        pages.extend(extra.iter().cloned());

        match self.staging.get() {
            Some(staging) => staging.checkpoint(&self.region, &pages)?,
            None if pages.is_empty() => {}
            None => {
                self.region.write_pages(&pages)?;
                self.region.sync()?;
            }
        }
        self.flushed_pages
            .fetch_add(written as u64, Ordering::Relaxed);

        // The copies that were written leave the pending list before any
        // frame is marked clean. A frame that is clean can be evicted without
        // a write back, and a read of its page then looks in the pending list
        // first: an older copy that was still waiting there would be handed
        // out instead of the newest copy, which the store holds now.
        {
            let mut pending = self.pending.lock();
            pending.retain(|(_, queued)| {
                !pending_pages
                    .iter()
                    .any(|(_, written)| Arc::ptr_eq(written, queued))
            });
        }

        debug_assert!(
            {
                let pending = self.pending.lock();
                captured.iter().all(|(_, page_id, version, _)| {
                    pending
                        .iter()
                        .all(|(queued, page)| queued != page_id || page.version() >= *version)
                })
            },
            "a frame is about to be marked clean while an older copy of its page waits in the pending list"
        );

        for (frame, page_id, version, _) in captured {
            clear_dirty_if_unchanged(&frame, page_id, version);
        }

        Ok(())
    }

    /// Mark a page as holding unflushed modifications.
    ///
    /// The page has to be resident in the pool. A page that is not resident
    /// cannot be marked, and the caller has to learn about that instead of
    /// losing the modification silently.
    pub fn mark_dirty(&self, page_id: PageId) -> SonicResult<()> {
        // The caller pins the page, so its frame cannot change hands, and the
        // table can be read without the lock.
        let Some(frame_id) = self.table.get(page_id) else {
            return Err(SonicError::Storage(StorageError::PageNotFound(page_id)));
        };

        self.frames[frame_id].mark_dirty();
        self.access.record_write(page_id);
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
        let capacity = (self.region.size_bytes() / PAGE_SIZE) as u64;
        self.restore_page_id_counter_with_capacity(next_page_id, capacity)
    }

    /// Restore the page identifier counter against an explicit capacity.
    ///
    /// A reader that serves a checkpoint from the staging area can address
    /// pages that the store file does not hold yet. The checkpoint is the
    /// newest complete image of the store, so it is the ground truth for how
    /// many pages the store has, even when the file has not received the copy
    /// of those pages. The caller passes the capacity that the image
    /// describes; the file alone would refuse it.
    pub fn restore_page_id_counter_with_capacity(
        &self,
        next_page_id: PageId,
        capacity: u64,
    ) -> SonicResult<()> {
        if next_page_id > capacity {
            return Err(SonicError::Corruption(format!(
                "the metadata names the page identifier {next_page_id}, but the store holds only {capacity} pages"
            )));
        }

        self.next_page_id.fetch_max(next_page_id, Ordering::SeqCst);
        Ok(())
    }

    /// The memory-mapped region that backs this pool.
    pub fn region(&self) -> &Arc<MmapRegion> {
        &self.region
    }

    /// A bounded snapshot of per-page read/write counters and hot/cold
    /// classification.
    pub fn access_stats(&self) -> Vec<crate::access::PageAccess> {
        self.access.snapshot()
    }

    /// Snapshot of the pool counters.
    pub fn stats(&self) -> BufferPoolStats {
        BufferPoolStats {
            hits: self.hits.sum(),
            misses: self.misses.sum(),
            resident_pages: self.table.len() as u64,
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
                !state.free_frames.is_empty() && !self.table.contains(target)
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

    /// Give a frame that the caller owns back to the free list.
    ///
    /// The frame joins the free list before the pin of the caller is dropped,
    /// in one critical section with the sweep. A frame that was unpinned first
    /// would hold no page and no pin for a moment, the sweep could claim it,
    /// and the free list would then hand the same frame to a second owner.
    fn release_frame(&self, frame_id: FrameId) {
        let frame = &self.frames[frame_id];
        let mut state = self.state.lock();
        frame.page_id.store(NO_PAGE, Ordering::Release);
        frame.is_dirty.store(false, Ordering::Release);
        state.free_frames.push(frame_id);
        frame.unpin();
    }

    fn evict_one(&self) -> SonicResult<FrameId> {
        let total = self.frames.len();
        if total == 0 {
            return Err(SonicError::Storage(StorageError::BufferPoolExhausted {
                pool_size: 0,
            }));
        }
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

                if frame.usage_count.load(Ordering::Relaxed) > 0 {
                    frame.usage_count.fetch_sub(1, Ordering::Relaxed);
                    continue;
                }

                // The claim succeeds only on a frame that no thread pins, and
                // it keeps out every reader that found the frame in the table
                // without the lock and tries to pin it now.
                if !frame.try_claim() {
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
                    self.table.remove(victim, index);
                } else if let Some(position) =
                    state.free_frames.iter().position(|&free| free == index)
                {
                    // A frame without a page may be on the free list, and a
                    // frame that the sweep claims has to leave it: otherwise
                    // the next thread that takes a free frame gets the same
                    // frame, and two pages share it.
                    state.free_frames.swap_remove(position);
                }

                frame.page_id.store(NO_PAGE, Ordering::Release);
                frame.is_dirty.store(false, Ordering::Release);
                // The frame no longer names a page and the table no longer
                // leads to it, so a reader that pins it from here on sees that
                // it holds another page and lets go.
                frame.finish_claim();

                dirty
            };

            if queued {
                // The pages are written back in a batch, so that the locks of
                // the write back are not taken for every single eviction.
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
    /// The pages go into the staging area, not into the store, and they are
    /// not made durable: the store only changes when a checkpoint commits, and
    /// the next checkpoint commits these pages together with everything else.
    ///
    /// The pages are removed from the pending list only after they have been
    /// written. A read of a page that is being written back is therefore
    /// served from the pending list.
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

        match self.staging.get() {
            Some(staging) => staging.stage(&pages)?,
            None => self.region.write_pages(&pages)?,
        }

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
        let frame = guard.frame();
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

        clear_dirty_if_unchanged(frame, first_page_id, 0);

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

    fn pool_with_staging(pages: usize) -> (TempDir, Arc<BufferPool>, Arc<DoubleWriteBuffer>) {
        let (dir, pool) = pool_with(pages);
        let staging = Arc::new(
            DoubleWriteBuffer::open(&dir.path().join(crate::double_write::DOUBLE_WRITE_FILE_NAME))
                .unwrap(),
        );
        pool.set_staging(Arc::clone(&staging)).unwrap();
        (dir, pool, staging)
    }

    #[test]
    fn test_an_evicted_page_reaches_the_store_only_through_a_checkpoint() {
        let (_dir, pool, staging) = pool_with_staging(2);

        let guard = pool.allocate_page(PageType::Leaf).unwrap();
        let page_id = guard.page_id();
        guard.write().insert(0, b"key", b"value").unwrap();
        pool.mark_dirty(page_id).unwrap();
        drop(guard);

        // Enough allocations to evict the page and to write back the batch
        // that carries it.
        for _ in 0..(WRITEBACK_BATCH_SIZE + 4) {
            let guard = pool.allocate_page(PageType::Leaf).unwrap();
            let id = guard.page_id();
            drop(guard);
            pool.mark_dirty(id).unwrap();
        }

        assert!(
            pool.region().read_page(page_id).is_err(),
            "an evicted page reached the store outside of a checkpoint"
        );
        assert!(staging.read_page(page_id).unwrap().is_some());
        assert_eq!(
            pool.fetch(page_id).unwrap().read().payload(0).unwrap(),
            b"value"
        );

        pool.flush_all().unwrap();

        assert_eq!(
            pool.region().read_page(page_id).unwrap().key(0).unwrap(),
            b"key"
        );
        assert!(staging.is_empty().unwrap());
    }

    #[test]
    fn test_a_page_that_is_being_evicted_is_never_read_from_the_store() {
        let (_dir, pool, _staging) = pool_with_staging(2);

        // The write back lock is held for the whole test, which is what a
        // checkpoint that is copying pages does. An eviction used to remove
        // its page from the page table and then wait for this lock before the
        // page reached the pending list, so a read in between found the page
        // nowhere and read the store instead.
        let write_back = pool.write_back.lock();

        // The work runs on its own thread, so that a pool that blocks the
        // eviction behind the lock fails the test instead of hanging it.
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
            .expect("the eviction waited for the write back lock");
        assert_eq!(
            fetched.expect("the evicted page must stay readable"),
            b"value"
        );

        drop(write_back);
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
    fn test_a_frame_that_the_sweep_claims_is_never_handed_out_from_the_free_list_as_well() {
        let (_dir, pool) = pool_with(2);

        // Every frame is free, so the sweep finds frames that hold no page. A
        // frame that it claims must leave the free list, or the next thread
        // that takes a free frame gets the same frame, and two pages share it.
        let claimed = pool.evict_one().unwrap();
        let taken = pool.acquire_frame().unwrap();
        assert_ne!(claimed, taken, "one frame was handed to two owners");
    }

    #[test]
    fn test_a_checkpoint_retires_an_older_pending_copy_before_it_marks_the_frame_clean() {
        let (_dir, pool, _staging) = pool_with_staging(2);

        let guard = pool.allocate_page(PageType::Leaf).unwrap();
        let page_id = guard.page_id();
        {
            let mut page = guard.write();
            page.insert(0, b"key", b"old").unwrap();
            page.bump_version();
        }
        pool.mark_dirty(page_id).unwrap();
        drop(guard);

        // The page is evicted into the pending list, read back from it, and
        // changed again, so the pending list holds an older copy of a page
        // whose newest copy is in a frame.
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

        // The checkpoint asserts that the older copy is gone before the frame
        // is marked clean: a clean frame can be evicted without a write back,
        // and a read would then find the older copy first.
        pool.flush_all().unwrap();

        drop(pool.allocate_page(PageType::Leaf).unwrap());
        drop(pool.allocate_page(PageType::Leaf).unwrap());
        assert_eq!(
            pool.fetch(page_id).unwrap().read().payload(0).unwrap(),
            b"new"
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
