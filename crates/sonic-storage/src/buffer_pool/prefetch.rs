//! Sequential access detection and read-ahead planning.
//!
//! The prefetcher recognises a forward scan over consecutive pages and
//! reports the range that should be fetched ahead of the current page.

use std::ops::Range;

use parking_lot::Mutex;
use sonic_core::PageId;

/// Number of pages fetched ahead of the current page during a scan.
pub const DEFAULT_READ_AHEAD_PAGES: usize = 16;

struct AccessState {
    last_page: Option<PageId>,
    consecutive: usize,
}

/// Tracks access locality and plans read-ahead windows.
pub struct Prefetcher {
    state: Mutex<AccessState>,
    read_ahead_pages: usize,
}

impl Prefetcher {
    /// Create a prefetcher that reads `read_ahead_pages` pages ahead.
    pub fn new(read_ahead_pages: usize) -> Self {
        Self {
            state: Mutex::new(AccessState {
                last_page: None,
                consecutive: 0,
            }),
            read_ahead_pages,
        }
    }

    /// Record an access and report whether it continues a forward scan.
    pub fn observe(&self, page_id: PageId) -> bool {
        let mut state = self.state.lock();
        let sequential = matches!(state.last_page, Some(last) if page_id == last + 1);

        if sequential {
            state.consecutive += 1;
        } else {
            state.consecutive = 1;
        }
        state.last_page = Some(page_id);

        sequential && state.consecutive > 1
    }

    /// Range of pages that should be fetched ahead of `page_id`.
    pub fn read_ahead_range(&self, page_id: PageId) -> Range<PageId> {
        let start = page_id + 1;
        start..start + self.read_ahead_pages as PageId
    }

    /// Number of consecutive forward accesses observed so far.
    pub fn consecutive_accesses(&self) -> usize {
        self.state.lock().consecutive
    }

    /// Number of pages fetched ahead of the current page.
    pub fn read_ahead_pages(&self) -> usize {
        self.read_ahead_pages
    }
}

impl Default for Prefetcher {
    fn default() -> Self {
        Self::new(DEFAULT_READ_AHEAD_PAGES)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_detects_forward_scan() {
        let prefetcher = Prefetcher::new(4);

        assert!(!prefetcher.observe(10));
        assert!(prefetcher.observe(11));
        assert!(prefetcher.observe(12));
        assert_eq!(prefetcher.consecutive_accesses(), 3);
    }

    #[test]
    fn test_random_access_breaks_the_scan() {
        let prefetcher = Prefetcher::new(4);

        prefetcher.observe(10);
        prefetcher.observe(11);
        assert!(!prefetcher.observe(500));
        assert_eq!(prefetcher.consecutive_accesses(), 1);
    }

    #[test]
    fn test_read_ahead_range_follows_the_page() {
        let prefetcher = Prefetcher::new(4);
        assert_eq!(prefetcher.read_ahead_range(10), 11..15);
    }
}
