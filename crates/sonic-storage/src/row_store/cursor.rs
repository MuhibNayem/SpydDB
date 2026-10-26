//! Forward cursor over the leaf chain of the row store.

use std::sync::Arc;

use sonic_core::SonicResult;

use crate::buffer_pool::{BufferPool, PageGuard};
use crate::page::NO_RIGHT_LINK;

/// A cursor that walks the leaf chain in key order.
pub struct Cursor {
    pool: Arc<BufferPool>,
    leaf: Option<PageGuard>,
    slot: u16,
}

impl Cursor {
    /// Create a cursor positioned at `slot` of `leaf`.
    pub fn new(pool: Arc<BufferPool>, leaf: PageGuard, slot: u16) -> Self {
        Self {
            pool,
            leaf: Some(leaf),
            slot,
        }
    }

    /// Advance to the next entry, returning `None` at the end of the chain.
    pub fn next_entry(&mut self) -> SonicResult<Option<(Vec<u8>, Vec<u8>)>> {
        loop {
            let (entry, key, value, next_link) = {
                let guard = match self.leaf.as_ref() {
                    Some(guard) => guard,
                    None => return Ok(None),
                };
                let page = guard.read();

                if self.slot < page.slot_count() {
                    (
                        true,
                        page.key(self.slot)?.to_vec(),
                        page.payload(self.slot)?.to_vec(),
                        0,
                    )
                } else {
                    (false, Vec::new(), Vec::new(), page.right_link())
                }
            };

            if entry {
                self.slot += 1;
                return Ok(Some((key, value)));
            }

            if next_link == NO_RIGHT_LINK {
                self.leaf = None;
                return Ok(None);
            }

            self.leaf = Some(self.pool.fetch(next_link)?);
            self.slot = 0;
        }
    }
}

impl Iterator for Cursor {
    type Item = SonicResult<(Vec<u8>, Vec<u8>)>;

    fn next(&mut self) -> Option<Self::Item> {
        self.next_entry().transpose()
    }
}
