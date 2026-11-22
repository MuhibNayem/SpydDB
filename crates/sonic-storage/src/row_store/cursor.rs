//! Forward cursor over the leaf chain of the row store.
//!
//! The cursor positions itself by key and not by slot. Writers change a leaf
//! between two steps of a scan: an insert or a delete shifts the slots behind
//! it, and a split moves the upper half of the leaf into a new right sibling.
//! A cursor that remembered a slot index would then return an entry twice or
//! skip one, and the keys of a scan would no longer be strictly ascending.
//!
//! The cursor therefore copies the entries of a leaf that follow the last key
//! it returned, in one visit under the latch of the leaf, and returns them
//! from that copy. It reads the right link of the leaf only when it moves on,
//! so a split that happened while the copy was returned is followed into the
//! new sibling, and the entries of the sibling that it returned already are
//! skipped by key.

use std::collections::VecDeque;
use std::sync::Arc;

use sonic_core::SonicResult;

use crate::buffer_pool::{BufferPool, PageGuard};
use crate::page::{NO_RIGHT_LINK, SlotPosition};

/// The lowest key that the next entry of the cursor may carry.
enum LowerBound {
    /// The next entry may carry this key.
    Included(Vec<u8>),

    /// The next entry has to carry a key above this one.
    Excluded(Vec<u8>),
}

/// A cursor that walks the leaf chain in key order.
pub struct Cursor<'pool> {
    pool: &'pool Arc<BufferPool>,
    leaf: Option<PageGuard<'pool>>,
    lower: LowerBound,
    copied: bool,
    entries: VecDeque<(Vec<u8>, Vec<u8>)>,
    keys: VecDeque<Vec<u8>>,
}

impl<'pool> Cursor<'pool> {
    /// Create a cursor over the entries whose keys are not below `start`,
    /// beginning with `leaf`.
    ///
    /// The leaf may lie to the left of the entries, when a split moved them
    /// into a sibling after the leaf was found; the cursor follows the leaf
    /// chain to them.
    pub fn new(pool: &'pool Arc<BufferPool>, leaf: PageGuard<'pool>, start: &[u8]) -> Self {
        Self {
            pool,
            leaf: Some(leaf),
            lower: LowerBound::Included(start.to_vec()),
            copied: false,
            entries: VecDeque::new(),
            keys: VecDeque::new(),
        }
    }

    /// Advance to the next entry, returning `None` at the end of the chain.
    pub fn next_entry(&mut self) -> SonicResult<Option<(Vec<u8>, Vec<u8>)>> {
        loop {
            if let Some(entry) = self.entries.pop_front() {
                return Ok(Some(entry));
            }

            let Some(guard) = self.leaf.as_ref() else {
                return Ok(None);
            };

            if !self.copied {
                copy_leaf(guard, &mut self.lower, &mut self.entries)?;
                self.copied = true;
                continue;
            }

            let next_link = guard.read().right_link();
            if next_link == NO_RIGHT_LINK {
                self.leaf = None;
                return Ok(None);
            }

            self.leaf = Some(self.pool.fetch(next_link)?);
            self.copied = false;
        }
    }

    /// Advance to the next key without copying its payload.
    pub fn next_key(&mut self) -> SonicResult<Option<Vec<u8>>> {
        loop {
            if let Some(key) = self.keys.pop_front() {
                return Ok(Some(key));
            }

            let Some(guard) = self.leaf.as_ref() else {
                return Ok(None);
            };

            if !self.copied {
                copy_leaf_keys(guard, &mut self.lower, &mut self.keys)?;
                self.copied = true;
                continue;
            }

            let next_link = guard.read().right_link();
            if next_link == NO_RIGHT_LINK {
                self.leaf = None;
                return Ok(None);
            }

            self.leaf = Some(self.pool.fetch(next_link)?);
            self.copied = false;
        }
    }
}

/// Copy the entries of the leaf that lie above the lower bound.
fn copy_leaf(
    guard: &PageGuard<'_>,
    lower: &mut LowerBound,
    entries: &mut VecDeque<(Vec<u8>, Vec<u8>)>,
) -> SonicResult<()> {
    let page = guard.read();
    let count = page.slot_count();

    let first = match lower {
        LowerBound::Included(key) => match page.find_slot(key)? {
            SlotPosition::Found(slot) | SlotPosition::Absent(slot) => slot,
        },
        LowerBound::Excluded(key) => match page.find_slot(key)? {
            SlotPosition::Found(slot) => slot + 1,
            SlotPosition::Absent(slot) => slot,
        },
    };

    for slot in first..count {
        entries.push_back((page.key(slot)?.to_vec(), page.payload(slot)?.to_vec()));
    }

    // Every copied entry is returned before the cursor visits a leaf again,
    // so the last copied key is the bound of the next visit.
    if let Some((key, _)) = entries.back() {
        *lower = LowerBound::Excluded(key.clone());
    }

    Ok(())
}

/// Copy the keys of the leaf that lie above the lower bound, without reading
/// or copying their payloads.
fn copy_leaf_keys(
    guard: &PageGuard<'_>,
    lower: &mut LowerBound,
    keys: &mut VecDeque<Vec<u8>>,
) -> SonicResult<()> {
    let page = guard.read();
    let count = page.slot_count();

    let first = match lower {
        LowerBound::Included(key) => match page.find_slot(key)? {
            SlotPosition::Found(slot) | SlotPosition::Absent(slot) => slot,
        },
        LowerBound::Excluded(key) => match page.find_slot(key)? {
            SlotPosition::Found(slot) => slot + 1,
            SlotPosition::Absent(slot) => slot,
        },
    };

    for slot in first..count {
        keys.push_back(page.key(slot)?.to_vec());
    }

    if let Some(key) = keys.back() {
        *lower = LowerBound::Excluded(key.clone());
    }

    Ok(())
}

impl Iterator for Cursor<'_> {
    type Item = SonicResult<(Vec<u8>, Vec<u8>)>;

    fn next(&mut self) -> Option<Self::Item> {
        self.next_entry().transpose()
    }
}
