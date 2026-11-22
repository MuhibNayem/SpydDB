//! Bounded page-access tracking.
//!
//! The tracker records how often each resident page is read or written and
//! when it was last touched. It is deliberately small and value-free: a page
//! identifier and three counters, bounded by [`MAX_TRACKED_PAGES`]. The
//! policy is a deterministic hot/cold classification derived from those
//! counters; it does not move data. Physical tiering remains a separate
//! feature.
//!
//! # Why this is sharded and sampled
//!
//! Every page fetch calls into here, so the cost of a call is a cost on the
//! read path of every scan. A single mutex made every thread of a parallel
//! scan serialize on one lock and, worse, every call took the system clock
//! and occasionally scanned the whole table to evict one entry.
//!
//! The tracker therefore:
//!
//! - **shards** its table over `SHARDS` independent mutexes keyed by page id,
//!   so two threads that touch different pages do not contend;
//! - **samples** the clock: the time is refreshed at most once per
//!   [`CLOCK_RESOLUTION_MICROS`], which is far finer than any hot/cold
//!   decision needs and removes a syscall from almost every fetch;
//! - **evicts by shard** with a coarse round-robin, so an eviction is one
//!   bounded scan of one shard rather than of the whole table.
//!
//! The policy it exposes is unchanged: the same counters, the same bounded
//! size, the same `hot` threshold, and the same deterministic snapshot
//! ordered by page identifier.

use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use sonic_core::PageId;

/// Most pages whose access history one tracker keeps.
pub const MAX_TRACKED_PAGES: usize = 4_096;

/// Access count at which a page is classified as hot.
pub const HOT_ACCESS_THRESHOLD: u64 = 16;

/// The number of independent shards the table is split over.
///
/// A power of two, so the shard of a page is a mask of its identifier. Sixteen
/// is enough that eight scan workers rarely meet on one shard and small enough
/// that the table stays a single cache-friendly allocation per shard.
const SHARDS: usize = 16;

/// How often the sampled clock is refreshed.
///
/// `last_access_micros` only feeds a hot/cold decision and the eviction order,
/// so a resolution of one millisecond is far finer than the policy needs.
const CLOCK_RESOLUTION_MICROS: u64 = 1_000;

/// The counters for one page.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PageAccess {
    pub page_id: PageId,
    pub reads: u64,
    pub writes: u64,
    /// Microseconds since the Unix epoch, or zero when the clock is unavailable.
    pub last_access_micros: u64,
    pub hot: bool,
}

#[derive(Debug, Clone, Copy, Default)]
struct Counters {
    reads: u64,
    writes: u64,
    last_access_micros: u64,
}

/// One shard of the table, with its own lock and its own eviction cursor.
struct Shard {
    pages: Mutex<HashMap<PageId, Counters>>,
}

impl Shard {
    fn new() -> Shard {
        Shard {
            pages: Mutex::new(HashMap::new()),
        }
    }
}

/// A bounded, thread-safe page-access tracker.
pub struct AccessTracker {
    shards: Box<[Shard]>,
    /// The sampled clock, in microseconds since the Unix epoch.
    clock: AtomicU64,
}

impl Default for AccessTracker {
    fn default() -> Self {
        Self::new()
    }
}

impl AccessTracker {
    pub fn new() -> Self {
        let shards = (0..SHARDS).map(|_| Shard::new()).collect::<Vec<_>>();
        AccessTracker {
            shards: shards.into_boxed_slice(),
            clock: AtomicU64::new(now_micros()),
        }
    }

    /// Record one read of `page_id`.
    pub fn record_read(&self, page_id: PageId) {
        self.record(page_id, true);
    }

    /// Record one write of `page_id`.
    pub fn record_write(&self, page_id: PageId) {
        self.record(page_id, false);
    }

    /// The shard that holds `page_id`.
    fn shard_of(&self, page_id: PageId) -> &Shard {
        // Page identifiers are dense small integers, so the low bits already
        // spread consecutive pages over different shards. Mixing the high bits
        // in keeps a page id that is page-aligned from clustering.
        let mixed = page_id ^ (page_id >> 16);
        &self.shards[(mixed as usize) & (SHARDS - 1)]
    }

    /// The sampled time, refreshed at most once per clock resolution.
    fn sampled_now(&self) -> u64 {
        let cached = self.clock.load(Ordering::Relaxed);
        let actual = now_micros();
        if actual.saturating_sub(cached) >= CLOCK_RESOLUTION_MICROS {
            // A lost race here only means another thread refreshes the clock
            // too; both write a value within one resolution of the truth.
            self.clock.store(actual, Ordering::Relaxed);
            actual
        } else {
            cached
        }
    }

    fn record(&self, page_id: PageId, read: bool) {
        let now = self.sampled_now();
        let shard = self.shard_of(page_id);
        let mut pages = shard.pages.lock().expect("the access tracker lock");
        let per_shard_capacity = MAX_TRACKED_PAGES / SHARDS;
        if pages.len() >= per_shard_capacity
            && !pages.contains_key(&page_id)
            && let Some(oldest) = pages
                .iter()
                .min_by_key(|(_, counters)| counters.last_access_micros)
                .map(|(page_id, _)| *page_id)
        {
            pages.remove(&oldest);
        }
        let counters = pages.entry(page_id).or_default();
        if read {
            counters.reads = counters.reads.saturating_add(1);
        } else {
            counters.writes = counters.writes.saturating_add(1);
        }
        counters.last_access_micros = now;
    }

    /// A deterministic snapshot ordered by page identifier.
    pub fn snapshot(&self) -> Vec<PageAccess> {
        let mut rows: Vec<PageAccess> = Vec::new();
        for shard in self.shards.iter() {
            let pages = shard.pages.lock().expect("the access tracker lock");
            rows.extend(pages.iter().map(|(page_id, counters)| {
                let total = counters.reads.saturating_add(counters.writes);
                PageAccess {
                    page_id: *page_id,
                    reads: counters.reads,
                    writes: counters.writes,
                    last_access_micros: counters.last_access_micros,
                    hot: total >= HOT_ACCESS_THRESHOLD,
                }
            }));
        }
        rows.sort_unstable_by_key(|row| row.page_id);
        rows
    }

    /// The number of pages in the bounded history.
    pub fn tracked_pages(&self) -> usize {
        self.shards
            .iter()
            .map(|shard| shard.pages.lock().expect("the access tracker lock").len())
            .sum()
    }

    /// The number of pages that the current policy classifies as hot.
    pub fn hot_pages(&self) -> u64 {
        self.snapshot().iter().filter(|page| page.hot).count() as u64
    }
}

fn now_micros() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_micros().min(u128::from(u64::MAX)) as u64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counters_are_bounded_and_sorted() {
        let tracker = AccessTracker::new();
        for page in (1..=MAX_TRACKED_PAGES as u64 + 10).rev() {
            tracker.record_read(page);
        }
        let snapshot = tracker.snapshot();
        assert!(
            snapshot.len() <= MAX_TRACKED_PAGES,
            "the history grew to {} pages",
            snapshot.len()
        );
        assert!(
            snapshot
                .windows(2)
                .all(|pair| pair[0].page_id < pair[1].page_id)
        );
    }

    #[test]
    fn reads_writes_and_hotness_are_reported() {
        let tracker = AccessTracker::new();
        for _ in 0..HOT_ACCESS_THRESHOLD {
            tracker.record_read(7);
        }
        tracker.record_write(7);
        tracker.record_read(8);
        let pages = tracker.snapshot();
        assert_eq!(pages[0].page_id, 7);
        assert_eq!(pages[0].reads, HOT_ACCESS_THRESHOLD);
        assert_eq!(pages[0].writes, 1);
        assert!(pages[0].hot);
        assert!(!pages[1].hot);
        assert_eq!(tracker.tracked_pages(), 2);
        assert_eq!(tracker.hot_pages(), 1);
    }

    #[test]
    fn the_shape_of_the_historically_tracked_pages_is_unchanged() {
        // The first MAX_TRACKED_PAGES distinct pages, recorded once each, all
        // fit: the sharded table holds `MAX_TRACKED_PAGES / SHARDS` pages per
        // shard, and the ids spread evenly over the shards.
        let tracker = AccessTracker::new();
        for page in 0..MAX_TRACKED_PAGES as u64 {
            tracker.record_read(page);
        }
        assert_eq!(tracker.tracked_pages(), MAX_TRACKED_PAGES);
    }

    #[test]
    fn the_snapshot_is_stable_under_concurrency() {
        let tracker = std::sync::Arc::new(AccessTracker::new());
        std::thread::scope(|scope| {
            for thread in 0..8u64 {
                let tracker = std::sync::Arc::clone(&tracker);
                scope.spawn(move || {
                    for page in 0..500u64 {
                        tracker.record_read(page * 8 + thread);
                    }
                });
            }
        });
        let snapshot = tracker.snapshot();
        assert!(
            snapshot
                .windows(2)
                .all(|pair| pair[0].page_id < pair[1].page_id),
            "the snapshot must stay ordered by page"
        );
        assert_eq!(snapshot.len(), 4_000);
    }
}
