//! B+ tree row store.
//!
//! Keys are ordered byte strings and values are opaque byte strings. Interior
//! nodes store a lower bound of the keys of each child subtree, so the child
//! that owns a key is the last entry whose separator is not greater than that
//! key.
//!
//! The leftmost child of every level owns every key below the separator of its
//! right neighbour, including keys that are smaller than any key the tree held
//! when the child was created. Its separator is therefore the empty key, which
//! sorts below every key. A separator that recorded the lowest key of the child
//! instead would become stale as soon as a smaller key arrived, and a split of
//! the child would then publish a separator that sorts before it and take over
//! the keys that the child still holds.
//!
//! Readers traverse the tree without holding a latch across the descent, which
//! is the optimistic lock coupling protocol. A reader that finds the key it
//! was asked for answers at once, because a key lives in exactly one leaf and
//! the leaf is read under its own latch. A reader that does not find the key
//! descends a second time while holding the structure guard in shared mode, so
//! that no split can move the key while the answer is decided. Writers take the
//! page latch exclusively and always acquire it from the root down, so a writer
//! never waits for a lock that a reader holds.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::RwLock;
use spyd_core::{LogSequenceNumber, PageId, SpydError, SpydResult};

use crate::buffer_pool::{BufferPool, PageGuard};
use crate::meta::NO_FREE_PAGE;
use crate::page::{
    NO_RIGHT_LINK, PAGE_CAPACITY, Page, PageType, SLOT_SIZE, SlotPosition, TUPLE_HEADER_SIZE,
};

/// Width of the child page identifier stored in an interior node entry.
const CHILD_ID_WIDTH: usize = 8;

/// Largest key that the tree can route.
///
/// A key is copied into the interior nodes of the tree whenever a node
/// splits, and an interior node holds at least two keys, because a node with
/// a single child carries no separator. Two keys therefore have to fit into
/// an interior page, and a key that is larger than this could never be routed
/// to once the tree grew around it.
pub const MAX_KEY_SIZE: usize = (PAGE_CAPACITY - 2 * SLOT_SIZE - 2 * (4 + CHILD_ID_WIDTH)) / 2;

/// Largest key-plus-value payload that a leaf entry can carry.
///
/// A page that overflows is split in two, and the split has to succeed for
/// every write that the store accepts: a write that the log holds and the tree
/// cannot apply would fail every flush and every recovery after it, and the
/// store could never be opened again.
///
/// The split always succeeds when no entry costs more than half of a page.
/// The entries of an overflowing page cost at most a page plus the entry that
/// is written. Take the longest run of leading entries that fits into a page;
/// the entry that follows it did not fit, so the entries behind the run cost
/// less than the written entry plus that next entry, which is at most two
/// halves of a page. Both sides of the cut therefore fit. This is the rule that
/// keeps at least two entries in every page, which InnoDB applies as well.
pub const MAX_ENTRY_PAYLOAD: usize = PAGE_CAPACITY / 2 - TUPLE_HEADER_SIZE - SLOT_SIZE;

/// A key and its value.
pub type Entry = (Vec<u8>, Vec<u8>);

/// A leaf, or an interior node that is not the root, is merged with a sibling
/// once its entries take less than this many bytes.
const MERGE_TRIGGER: usize = PAGE_CAPACITY / 4;

/// Two siblings are merged only when their entries take at most this many
/// bytes together, so that the merged page keeps room for new entries and is
/// not split again by the next few writes.
const MERGE_LIMIT: usize = PAGE_CAPACITY * 3 / 4;

/// Longest wait for the latch of a page that the free list names.
const FREE_PAGE_LATCH_TIMEOUT: std::time::Duration = std::time::Duration::from_millis(100);

/// Deepest descent that a reader without the structure guard attempts.
///
/// A descent that does not hold the guard can pass through a page that was
/// freed and reused while it walked, and the reused page can lead anywhere. A
/// tree of 16 KiB pages is a handful of levels deep, so a descent that goes
/// deeper than this is not reading a tree, and the reader looks again under
/// the guard.
const MAX_UNGUARDED_DEPTH: usize = 64;

/// Deepest descent that the tree may have.
///
/// A tree of 16 KiB pages holds a handful of levels, because an entry may take
/// at most half a page and an interior page holds thousands of children. A
/// descent that goes deeper than this is not walking a tree but a cycle, which
/// a damaged page can describe by naming itself as its own child. Every walk
/// from the root to a leaf is bounded by this, so such a page is reported as
/// corruption instead of being followed forever.
const MAX_TREE_DEPTH: usize = 64;

/// A snapshot of which leaf owns which range of keys.
///
/// The interior levels of the tree change only when a split or a merge
/// changes the shape of the tree, and a reader that routes a key through this
/// snapshot touches no interior page: it reads the leaf directly, so readers
/// do not contend for the pages at the top of the tree. The snapshot is built
/// from the interior levels and carries the shape epoch at which it was built.
struct Routing {
    /// The lower bounds of the leaves, concatenated, in key order.
    bounds: Vec<u8>,

    /// The end of every lower bound in `bounds`.
    ends: Vec<u32>,

    /// The leaves, in the order of their lower bounds.
    leaves: Vec<PageId>,

    /// The shape epoch at which the snapshot was taken.
    epoch: u64,
}

impl Routing {
    fn empty() -> Self {
        Self {
            bounds: Vec::new(),
            ends: Vec::new(),
            leaves: Vec::new(),
            epoch: u64::MAX,
        }
    }

    fn bound(&self, index: usize) -> &[u8] {
        let start = if index == 0 {
            0
        } else {
            self.ends[index - 1] as usize
        };
        &self.bounds[start..self.ends[index] as usize]
    }

    /// The leaf whose range holds `key`: the last leaf whose lower bound is
    /// not greater than the key.
    fn leaf_for(&self, key: &[u8]) -> Option<PageId> {
        if self.leaves.is_empty() {
            return None;
        }
        let (mut low, mut high) = (0usize, self.leaves.len());
        while low < high {
            let middle = (low + high) / 2;
            if self.bound(middle) <= key {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        Some(self.leaves[low.saturating_sub(1)])
    }
}

/// What a leaf says about a key.
enum LeafAnswer {
    Found(Vec<u8>),
    Absent,
}

/// The pages that the tree released, chained through their right links.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FreeList {
    /// The first page of the list, or [`NO_FREE_PAGE`].
    pub head: PageId,

    /// Number of pages on the list.
    pub count: u64,
}

impl FreeList {
    /// A free list without a page.
    pub const EMPTY: FreeList = FreeList {
        head: NO_FREE_PAGE,
        count: 0,
    };
}

/// The route taken to reach a leaf, captured before any lock is held.
/// Leaves a run of deletes left underfull, each once, with a key it held.
pub type UnderfullLeaves = Vec<(PageId, Vec<u8>)>;

struct Descent {
    /// Identifiers of the interior nodes from the root down to the leaf's parent.
    ancestors: Vec<PageId>,

    /// Identifier of the leaf that owns the key.
    leaf_id: PageId,
}

/// A step of the cascade that publishes a separator into the tree.
///
/// The steps are planned before the first entry is moved, so that every page
/// that the cascade needs is allocated first. A split that cannot get the
/// pages it needs then fails while the tree still holds every entry that it
/// held before, instead of leaving entries in a page that the tree cannot
/// reach.
enum CascadeStep {
    /// The node takes the separator and the child that the separator leads to.
    Absorb {
        node_id: PageId,
        position: u16,
        separator: Vec<u8>,
        child: PageId,
    },

    /// The node splits, and the entries above the split move into a new page.
    Split {
        node_id: PageId,
        position: u16,
        split_at: u16,
        entry_goes_right: bool,
        separator: Vec<u8>,
        child: PageId,
        new_page: PageId,
    },

    /// The root grows, and it owns both halves of the old root.
    ///
    /// The left half is the leftmost node of its level, so its separator is
    /// the empty key.
    NewRoot {
        left_id: PageId,
        left_low_key: Vec<u8>,
        right_id: PageId,
        right_low_key: Vec<u8>,
        new_page: PageId,
    },
}

/// A B+ tree over the pages managed by a [`BufferPool`].
pub struct BTree {
    pool: Arc<BufferPool>,
    root_page_id: AtomicU64,

    /// Freezes the shape of the tree while a writer works.
    ///
    /// A writer holds this guard in shared mode for the whole operation, so no
    /// page can be split while the writer descends and writes. A writer that
    /// has to split a page takes the guard in exclusive mode, which keeps the
    /// shape of the tree stable for the whole split and for the publication of
    /// the new sibling into the parent chain.
    ///
    /// Without this guard a writer can descend through a parent, lose the race
    /// against a concurrent split of that parent, and publish the separator of
    /// its new sibling into a parent that no longer owns the sibling. The
    /// subtree below the new sibling would then be unreachable.
    ///
    /// A merge takes the guard in exclusive mode as well, and so does every
    /// allocation, because it may reuse a page that the tree released. A scan
    /// holds the guard in shared mode for its whole length, so that no page
    /// it walks is merged away or reused under it.
    structure: RwLock<()>,

    /// The pages that the tree released and that it reuses before it grows
    /// the file. It changes only under the exclusive structure guard.
    free_list: parking_lot::Mutex<FreeList>,

    /// The snapshot that routes a read straight to its leaf.
    routing: arc_swap::ArcSwap<Routing>,

    /// Counts the changes of the shape of the tree.
    ///
    /// The epoch moves before a split or a merge changes the first page, so a
    /// reader that read a leaf and still sees the epoch of its routing
    /// snapshot knows that no page has moved since the snapshot was taken.
    shape_epoch: AtomicU64,
}

impl BTree {
    /// Open the tree rooted at `root_page_id`, without released pages.
    pub fn open(pool: Arc<BufferPool>, root_page_id: PageId) -> Self {
        Self::open_with_free_list(pool, root_page_id, FreeList::EMPTY)
    }

    /// Open the tree rooted at `root_page_id`, whose released pages form
    /// `free_list`.
    pub fn open_with_free_list(
        pool: Arc<BufferPool>,
        root_page_id: PageId,
        free_list: FreeList,
    ) -> Self {
        Self {
            pool,
            root_page_id: AtomicU64::new(root_page_id),
            structure: RwLock::new(()),
            free_list: parking_lot::Mutex::new(free_list),
            routing: arc_swap::ArcSwap::from_pointee(Routing::empty()),
            shape_epoch: AtomicU64::new(0),
        }
    }

    /// The pages that the tree released.
    pub fn free_list(&self) -> FreeList {
        *self.free_list.lock()
    }

    /// Verify that the free list is a chain of released pages.
    ///
    /// The list is read from the file, and a damaged file can chain a page back
    /// to itself or to a page that is further down the list. Such a list is
    /// walked again every time a page is allocated, and it hands out a page
    /// that the tree still holds. The chain is therefore walked once here, and
    /// a list that runs in a circle, or that does not hold the number of pages
    /// it claims, is reported as corruption.
    ///
    /// The walk is bounded by the number of pages the list claims, so a list
    /// that runs in a circle is found without remembering the pages it passed.
    pub fn validate_free_list(&self) -> SpydResult<()> {
        let free_list = self.free_list.lock();
        if free_list.head == NO_FREE_PAGE {
            return Ok(());
        }

        let mut page_id = free_list.head;
        let mut walked = 0u64;
        while page_id != NO_RIGHT_LINK {
            if walked >= free_list.count {
                return Err(SpydError::Corruption(format!(
                    "the free list holds more than the {} pages it claims, so it runs in a circle",
                    free_list.count
                )));
            }
            if page_id >= self.pool.allocated_pages() {
                return Err(SpydError::Corruption(format!(
                    "the free list names page {page_id}, which the store never allocated"
                )));
            }

            let guard = self.pool.fetch(page_id)?;
            let page = guard.read();
            if !page.is_freed() {
                return Err(SpydError::Corruption(format!(
                    "the free list names page {page_id}, which is not a released page"
                )));
            }
            page_id = page.right_link();
            walked += 1;
        }

        if walked != free_list.count {
            return Err(SpydError::Corruption(format!(
                "the free list holds {walked} pages, but it claims {}",
                free_list.count
            )));
        }

        Ok(())
    }

    /// Identifier of the current root page.
    pub fn root_page_id(&self) -> PageId {
        self.root_page_id.load(Ordering::Acquire)
    }

    /// Look up the value stored under `key`.
    ///
    /// The read descends without holding a latch across the path and stops at
    /// the leaf that owns the key. A key lives in exactly one leaf of the tree,
    /// and the leaf is read under its own latch, so a reader that finds the key
    /// answers at once: the value it read was the value of the key at the
    /// moment the leaf was read. A writer that changed another key of the same
    /// leaf, or that split another part of the tree, does not make the reader
    /// start over, because neither of them can change the answer.
    ///
    /// A reader that does not find the key cannot answer from that descent
    /// alone. A split that is in flight has already moved the entries of the
    /// upper half of a leaf into a sibling that is not published yet, so the
    /// leaf that the descent reached does not hold the key even though the key
    /// exists. The read therefore descends a second time while holding the
    /// structure guard in shared mode. The guard keeps every split out, so the
    /// shape of the tree is stable for the whole descent, the leaf that is
    /// reached owns the key, and the answer is final.
    ///
    /// A descent without the guard can also pass through a page that a merge
    /// released, or that was reused since. A released page is marked, and a
    /// reused one holds current entries of the tree, so a value that the
    /// first descent finds is current. Anything else that the first descent
    /// meets, an error included, is decided again under the guard, where the
    /// tree is stable and an error is real.
    ///
    /// The read first goes straight to the leaf that the routing snapshot
    /// names. A key lives in exactly one leaf, so a leaf that holds the key
    /// gives the current value however old the snapshot is. A leaf that does
    /// not hold the key gives a final answer only when the shape of the tree
    /// has not changed since the snapshot was taken; otherwise the read
    /// descends as described above.
    pub fn get(&self, key: &[u8]) -> SpydResult<Option<Vec<u8>>> {
        let routing = self.routing.load();
        if let Some(leaf_id) = routing.leaf_for(key) {
            match self.lookup_leaf(leaf_id, key) {
                Some(LeafAnswer::Found(value)) => return Ok(Some(value)),
                Some(LeafAnswer::Absent)
                    if self.shape_epoch.load(Ordering::SeqCst) == routing.epoch =>
                {
                    return Ok(None);
                }
                _ => {}
            }
        }

        if let Ok(Some(value)) = self.lookup(key, MAX_UNGUARDED_DEPTH) {
            return Ok(Some(value));
        }

        let _structure = self.structure.read();
        self.lookup(key, MAX_TREE_DEPTH)
    }

    /// Read the values under `keys`, in the order they are given.
    ///
    /// The keys are visited in key order, so a run of them that share a leaf
    /// reads that leaf from the pool once: an index scan resolving its entries
    /// asks for thousands of keys, and fetching the same page for each of them
    /// is most of what the scan costs. The answer is what `get` would return
    /// for each key, in the caller's order.
    pub fn get_many(&self, keys: &[&[u8]]) -> SpydResult<Vec<Option<Vec<u8>>>> {
        let routing = self.routing.load();
        let mut answer: Vec<Option<Vec<u8>>> = vec![None; keys.len()];
        let mut order: Vec<usize> = (0..keys.len()).collect();
        order.sort_unstable_by(|left, right| keys[*left].cmp(keys[*right]));
        let mut resolved = 0usize;
        for index in order.iter().copied() {
            let key = keys[index];
            if let Some(leaf_id) = routing.leaf_for(key)
                && let Some(LeafAnswer::Found(value)) = self.lookup_leaf(leaf_id, key)
            {
                answer[index] = Some(value);
                resolved += 1;
                continue;
            }
            // The routing snapshot does not name the leaf: fall back to the
            // guarded descent for this key alone, which is what `get` does.
            if let Some(value) = self.lookup(key, MAX_UNGUARDED_DEPTH)? {
                answer[index] = Some(value);
                resolved += 1;
            }
        }
        if resolved == keys.len() {
            return Ok(answer);
        }
        let _structure = self.structure.read();
        for index in order {
            if answer[index].is_none()
                && let Some(value) = self.lookup(keys[index], MAX_TREE_DEPTH)?
            {
                answer[index] = Some(value);
            }
        }
        Ok(answer)
    }

    /// Read `key` from the page that the routing snapshot names, or `None`
    /// when that page is no longer a leaf of the tree, or cannot be read.
    fn lookup_leaf(&self, leaf_id: PageId, key: &[u8]) -> Option<LeafAnswer> {
        let guard = self.pool.fetch(leaf_id).ok()?;
        let page = guard.read();
        if page.is_freed() || page.page_type().ok()? != PageType::Leaf {
            return None;
        }
        match page.find_slot(key).ok()? {
            SlotPosition::Found(slot) => Some(LeafAnswer::Found(page.payload(slot).ok()?.to_vec())),
            SlotPosition::Absent(_) => Some(LeafAnswer::Absent),
        }
    }

    /// Rebuild the routing snapshot from the interior levels of the tree.
    ///
    /// The structure guard is held in shared mode, so no split or merge runs
    /// while the snapshot is built and the epoch that it records is exact.
    ///
    /// The snapshot only speeds reads up. When an interior page cannot be
    /// read, the snapshot is emptied and the error returned: every read then
    /// descends through the tree, and a read whose path crosses the damaged
    /// page reports it, while the reads that do not cross it still answer.
    pub fn refresh_routing(&self) -> SpydResult<()> {
        self.build_routing().inspect_err(|_| {
            self.routing.store(Arc::new(Routing::empty()));
        })
    }

    fn build_routing(&self) -> SpydResult<()> {
        let _structure = self.structure.read();
        let epoch = self.shape_epoch.load(Ordering::SeqCst);

        let mut routing = Routing {
            bounds: Vec::new(),
            ends: Vec::new(),
            leaves: Vec::new(),
            epoch,
        };
        // Every leaf sits at the same depth, so the depth of the leftmost leaf
        // tells which interior level points at leaves, and the leaves are
        // recorded without being read.
        let mut height = 0usize;
        let mut node_id = self.root_page_id();
        for _ in 0..MAX_TREE_DEPTH {
            let guard = self.pool.fetch(node_id)?;
            let page = guard.read();
            match page.page_type()? {
                PageType::Leaf => break,
                PageType::Internal => {
                    node_id = read_child_id(&page, 0)?;
                    height += 1;
                }
                PageType::Meta => {
                    return Err(SpydError::Corruption(format!(
                        "page {node_id} is a metadata page and cannot hold tree entries"
                    )));
                }
            }
        }
        if height >= MAX_TREE_DEPTH {
            return Err(SpydError::Corruption(format!(
                "the tree is deeper than {MAX_TREE_DEPTH} levels, so a page of it names itself"
            )));
        }

        let record = |routing: &mut Routing, leaf: PageId, low: &[u8]| -> SpydResult<()> {
            routing.bounds.extend_from_slice(low);
            routing
                .ends
                .push(u32::try_from(routing.bounds.len()).map_err(|_| {
                    SpydError::Internal("the routing snapshot outgrew 4 GiB".to_owned())
                })?);
            routing.leaves.push(leaf);
            Ok(())
        };

        if height == 0 {
            record(&mut routing, self.root_page_id(), b"")?;
        } else {
            let mut stack: Vec<(PageId, Vec<u8>, usize)> =
                vec![(self.root_page_id(), Vec::new(), 1)];
            while let Some((node_id, low, depth)) = stack.pop() {
                let guard = self.pool.fetch(node_id)?;
                let page = guard.read();
                if page.page_type()? != PageType::Internal {
                    return Err(SpydError::Corruption(format!(
                        "page {node_id} sits at depth {depth} of the tree but is not an interior page"
                    )));
                }
                let count = page.slot_count();
                if depth == height {
                    for slot in 0..count {
                        let bound = if slot == 0 {
                            low.clone()
                        } else {
                            page.key(slot)?.to_vec()
                        };
                        record(&mut routing, read_child_id(&page, slot)?, &bound)?;
                    }
                } else {
                    // The children are pushed in reverse, so that they are
                    // visited, and their leaves recorded, in key order.
                    for slot in (0..count).rev() {
                        let bound = if slot == 0 {
                            low.clone()
                        } else {
                            page.key(slot)?.to_vec()
                        };
                        stack.push((read_child_id(&page, slot)?, bound, depth + 1));
                    }
                }
            }
        }

        self.routing.store(Arc::new(routing));
        Ok(())
    }

    /// Mark the start of a change of the shape of the tree.
    ///
    /// The caller holds the exclusive structure guard and has not changed a
    /// page yet. A reader that reads a page after the change sees the new
    /// epoch, because the change is ordered after this increment.
    fn begin_shape_change(&self) {
        self.shape_epoch.fetch_add(1, Ordering::SeqCst);
    }

    /// Walk from the root to the leaf that owns `key` and read the key from it.
    ///
    /// The caller must not hold the structure guard, so the descent observes a
    /// tree that a writer may be changing. The result therefore says only that
    /// the leaf that was reached did not hold the key. The key may still exist
    /// in a sibling that a split has created but not published, which is why a
    /// caller that did not find the key has to decide again under the guard.
    fn lookup(&self, key: &[u8], max_depth: usize) -> SpydResult<Option<Vec<u8>>> {
        let mut node_id = self.root_page_id();

        for _ in 0..max_depth {
            let guard = self.pool.fetch(node_id)?;
            let page = guard.read();

            if page.is_freed() {
                return Ok(None);
            }

            match page.page_type()? {
                PageType::Leaf => {
                    return match page.find_slot(key)? {
                        SlotPosition::Found(slot) => Ok(Some(page.payload(slot)?.to_vec())),
                        SlotPosition::Absent(_) => Ok(None),
                    };
                }
                PageType::Internal => {
                    node_id = read_child_id(&page, page.find_child(key)?)?;
                }
                PageType::Meta => {
                    return Err(SpydError::Corruption(format!(
                        "page {node_id} is a metadata page and cannot hold tree entries"
                    )));
                }
            }
        }

        // The descent ran deeper than the tree can be deep, so the tree holds a
        // cycle. A reader that did not hold the structure guard treats this as
        // "not found" and decides again under the guard; a reader that did hold
        // it reports the corruption.
        Err(SpydError::Corruption(format!(
            "the tree is deeper than {max_depth} levels, so a page of it names itself"
        )))
    }

    /// Insert or replace the value stored under `key`.
    ///
    /// The page that holds the key records `lsn` as the log sequence number of
    /// the newest change that it holds.
    pub fn put(&self, key: &[u8], value: &[u8], lsn: LogSequenceNumber) -> SpydResult<()> {
        validate_entry(key, value)?;

        {
            let _structure = self.structure.read();
            let descent = self.descend(key)?;
            let leaf_guard = self.pool.fetch(descent.leaf_id)?;
            let mut leaf = leaf_guard.write();

            if fits_in_page(&leaf, key, value)? {
                insert_into_page(&mut leaf, key, value)?;
                leaf.bump_version();
                leaf.raise_lsn(lsn);
                self.pool.mark_dirty(descent.leaf_id)?;
                return Ok(());
            }
        }

        self.put_with_split(key, value, lsn)
    }

    /// Insert `key` and split the leaf that owns it when it does not fit.
    ///
    /// The exclusive structure guard freezes the shape of the tree, so the
    /// ancestor chain captured by the descent still describes the tree when
    /// the new sibling is published into it.
    fn put_with_split(&self, key: &[u8], value: &[u8], lsn: LogSequenceNumber) -> SpydResult<()> {
        let _structure = self.structure.write();
        self.begin_shape_change();

        let descent = self.descend(key)?;
        let leaf_guard = self.pool.fetch(descent.leaf_id)?;
        let mut leaf = leaf_guard.write();

        let (position, replaced_cost) = match leaf.find_slot(key)? {
            SlotPosition::Found(slot) => {
                // The value that replaces the entry fits in this page after
                // all, because the space that the entry occupies is freed
                // before the new one is written. The page does not have to be
                // split for it.
                if leaf.can_fit_replacing(slot, key.len(), value.len())? {
                    insert_into_page(&mut leaf, key, value)?;
                    leaf.bump_version();
                    leaf.raise_lsn(lsn);
                    self.pool.mark_dirty(descent.leaf_id)?;
                    return Ok(());
                }

                // The replacement is larger than the entry it replaces, so the
                // page has to be split for it. The cost of the entry that is
                // replaced is not part of the cost of the page any more, and
                // the split has to be chosen with that in mind.
                let replaced = leaf.tuple_len_at(slot)? + SLOT_SIZE;
                (slot, Some(replaced))
            }
            SlotPosition::Absent(position) => {
                // The leaf that the first descent reached may have changed
                // while this write waited for the structure guard, so the
                // decision is taken again here.
                if leaf.can_fit(key.len(), value.len()) {
                    insert_into_page(&mut leaf, key, value)?;
                    leaf.bump_version();
                    leaf.raise_lsn(lsn);
                    self.pool.mark_dirty(descent.leaf_id)?;
                    return Ok(());
                }

                (position, None)
            }
        };

        let entry_cost = Page::tuple_len(key.len(), value.len()) + SLOT_SIZE;
        let split = choose_split_point(&leaf, position, entry_cost, replaced_cost)?;
        let (split_at, entry_goes_right) = match replaced_cost {
            // A replacement does not add an entry to the page, so the split
            // point counts the entries of the page directly. The entry that is
            // replaced and the entry that replaces it always end up in the
            // same half, and the half that receives it is the one that holds
            // the entry it replaces.
            Some(_) => (split as u16, split <= position as usize),
            None => split_boundary(split, position),
        };

        // The separator that the split publishes is the lowest key of the new
        // page. It is read before the leaf is touched, because the pages of
        // the whole cascade are allocated before the first entry moves.
        let separator = if entry_goes_right && position == split_at {
            key.to_vec()
        } else {
            leaf.key(split_at)?.to_vec()
        };

        let right_guard = self.allocate(PageType::Leaf)?;
        let right_page_id = right_guard.page_id();

        // Every page that the split needs is allocated before the leaf is
        // touched. A split that cannot get a page fails while the tree still
        // holds every entry that it held before.
        let (new_root_id, cascade) = if descent.ancestors.is_empty() {
            let new_root = self.allocate(PageType::Internal)?;
            (Some(new_root.page_id()), Vec::new())
        } else {
            (
                None,
                self.plan_cascade(&descent.ancestors, separator.clone(), right_page_id)?,
            )
        };

        let mut right_page = leaf.split(right_page_id, split_at)?;

        if entry_goes_right {
            insert_into_page(&mut right_page, key, value)?;
        } else {
            insert_into_page(&mut leaf, key, value)?;
        }

        right_page.set_right_link(leaf.right_link());
        leaf.set_right_link(right_page_id);
        leaf.bump_version();
        leaf.raise_lsn(lsn);
        right_page.bump_version();
        right_page.raise_lsn(lsn);

        {
            let mut installed = right_guard.write();
            // The new page continues the version of the page it replaces. A
            // page that the free list handed out carries the versions of its
            // earlier lives, and a copy whose version went back would count as
            // older than those and be discarded by the staging area.
            right_page.set_version(installed.version().max(right_page.version()) + 1);
            *installed = right_page;
        }
        self.pool.mark_dirty(right_page_id)?;
        self.pool.mark_dirty(descent.leaf_id)?;

        let Some(new_root_id) = new_root_id else {
            return self.apply_cascade(&cascade, lsn);
        };

        // The leaf was the root of the tree, so the tree grows a new root that
        // owns both halves of the old one.
        let root_step = CascadeStep::NewRoot {
            left_id: descent.leaf_id,
            left_low_key: Vec::new(),
            right_id: right_page_id,
            right_low_key: separator,
            new_page: new_root_id,
        };
        self.apply_cascade(&[root_step], lsn)
    }

    /// Remove `key`, returning whether it was present.
    ///
    /// The page that held the key records `lsn` as the log sequence number of
    /// the newest change that it holds.
    ///
    /// A leaf that the delete leaves less than a quarter full is merged with a
    /// sibling, so that the space of deleted entries is released and reused.
    pub fn delete(&self, key: &[u8], lsn: LogSequenceNumber) -> SpydResult<bool> {
        let underfull = {
            let _structure = self.structure.read();

            let descent = self.descend(key)?;
            let leaf_guard = self.pool.fetch(descent.leaf_id)?;
            let mut leaf = leaf_guard.write();

            let slot = match leaf.find_slot(key)? {
                SlotPosition::Found(slot) => slot,
                SlotPosition::Absent(_) => return Ok(false),
            };
            leaf.remove(slot)?;
            leaf.bump_version();
            leaf.raise_lsn(lsn);
            self.pool.mark_dirty(descent.leaf_id)?;

            !descent.ancestors.is_empty() && leaf.used_space() < MERGE_TRIGGER
        };

        if underfull {
            self.rebalance(key, lsn)?;
        }

        Ok(true)
    }

    /// Remove a run of keys, in ascending order, without merging.
    ///
    /// See [`UnderfullLeaves`] for what it hands back.
    ///
    /// Keys that land in the same leaf are removed from it together, with one
    /// rewrite of the page. It answers how many keys were present and every
    /// non-root leaf the run left underfull, once each, for
    /// [`BTree::merge_underfull`].
    pub fn delete_sorted(
        &self,
        keys: &[Vec<u8>],
        lsn: LogSequenceNumber,
    ) -> SpydResult<(usize, UnderfullLeaves)> {
        let _structure = self.structure.read();
        let mut removed = 0usize;
        let mut underfull = Vec::new();
        let mut index = 0usize;
        while index < keys.len() {
            let descent = self.descend(&keys[index])?;
            let mut run_end = index + 1;
            while run_end < keys.len() && self.descend(&keys[run_end])?.leaf_id == descent.leaf_id {
                run_end += 1;
            }
            let leaf_guard = self.pool.fetch(descent.leaf_id)?;
            let mut leaf = leaf_guard.write();
            let mut slots = Vec::with_capacity(run_end - index);
            for key in &keys[index..run_end] {
                if let SlotPosition::Found(slot) = leaf.find_slot(key)? {
                    slots.push(slot);
                }
            }
            if !slots.is_empty() {
                slots.sort_unstable();
                slots.dedup();
                removed += slots.len();
                leaf.remove_many(&slots)?;
                leaf.bump_version();
                leaf.raise_lsn(lsn);
                self.pool.mark_dirty(descent.leaf_id)?;
                if !descent.ancestors.is_empty() && leaf.used_space() < MERGE_TRIGGER {
                    underfull.push((descent.leaf_id, keys[index].clone()));
                }
            }
            index = run_end;
        }
        Ok((removed, underfull))
    }

    /// Merge the leaves that [`BTree::delete_sorted`] left underfull.
    ///
    /// `pending` names each leaf once, with a key it held. A leaf is merged
    /// until it is no longer underfull or no sibling can take it, so a run of
    /// emptied leaves collapses as it would have under one delete at a time,
    /// at the cost of one structure change per leaf rather than per key.
    pub fn merge_underfull(
        &self,
        pending: &[(PageId, Vec<u8>)],
        lsn: LogSequenceNumber,
    ) -> SpydResult<()> {
        for (_, key) in pending {
            // Each merge shrinks the tree by a page; a page count bounds the
            // rounds even if a sibling keeps refusing.
            for _ in 0..64 {
                if !self.leaf_underfull(key)? {
                    break;
                }
                let before = self.free_list().count;
                self.rebalance(key, lsn)?;
                if self.free_list().count == before {
                    break;
                }
            }
        }
        Ok(())
    }

    /// Whether the non-root leaf that would hold `key` is underfull.
    fn leaf_underfull(&self, key: &[u8]) -> SpydResult<bool> {
        let _structure = self.structure.read();
        let descent = self.descend(key)?;
        if descent.ancestors.is_empty() {
            return Ok(false);
        }
        let leaf_guard = self.pool.fetch(descent.leaf_id)?;
        let leaf = leaf_guard.read();
        Ok(leaf.used_space() < MERGE_TRIGGER)
    }

    /// Merge the underfull nodes on the path to `key` with their siblings.
    ///
    /// The entries of the right page of a pair move into the left page, the
    /// left page takes over the right link of the right one, and the entry of
    /// the right page leaves the parent. The left page keeps its own entry in
    /// the parent, so the separator of the leftmost child of every level stays
    /// the empty key, and the separators of the others stay lower bounds of
    /// their children. Only siblings under the same parent are merged, so the
    /// merge changes no page outside the pair and their parent.
    ///
    /// A parent that the merge leaves underfull is merged in turn, and a root
    /// that is left with a single child gives way to that child.
    ///
    /// The exclusive structure guard is held for the whole merge, so no reader
    /// that holds the guard sees it in flight. A reader without the guard can
    /// reach the released page, which is marked as freed and sends the reader
    /// back to look again under the guard.
    fn rebalance(&self, key: &[u8], lsn: LogSequenceNumber) -> SpydResult<()> {
        let _structure = self.structure.write();
        self.begin_shape_change();
        let descent = self.descend(key)?;

        let mut child_id = descent.leaf_id;
        let mut depth = descent.ancestors.len();

        while depth > 0 {
            let parent_id = descent.ancestors[depth - 1];
            let parent_guard = self.pool.fetch(parent_id)?;
            let mut parent = parent_guard.write();

            let index = parent.find_child(key)?;
            if read_child_id(&parent, index)? != child_id {
                return Err(SpydError::Internal(format!(
                    "page {parent_id} does not lead to its child {child_id}"
                )));
            }

            let count = parent.slot_count();
            let (left_index, right_index) = if index + 1 < count {
                (index, index + 1)
            } else if index > 0 {
                (index - 1, index)
            } else {
                break;
            };

            let left_id = read_child_id(&parent, left_index)?;
            let right_id = read_child_id(&parent, right_index)?;
            let left_guard = self.pool.fetch(left_id)?;
            let right_guard = self.pool.fetch(right_id)?;
            let mut left = left_guard.write();
            let mut right = right_guard.write();

            if left.used_space() + right.used_space() > MERGE_LIMIT {
                break;
            }

            for slot in 0..right.slot_count() {
                let position = left.slot_count();
                let (entry_key, payload) =
                    (right.key(slot)?.to_vec(), right.payload(slot)?.to_vec());
                left.insert(position, &entry_key, &payload)?;
            }
            if left.page_type()? == PageType::Leaf {
                left.set_right_link(right.right_link());
            }
            left.bump_version();
            left.raise_lsn(lsn);
            self.pool.mark_dirty(left_id)?;

            self.release(right_id, &mut right, lsn)?;
            drop(right);
            drop(left);

            parent.remove(right_index)?;
            parent.bump_version();
            parent.raise_lsn(lsn);
            self.pool.mark_dirty(parent_id)?;

            depth -= 1;
            if depth == 0 {
                // The parent is the root. A root with a single child adds a
                // level that leads nowhere else, so the child becomes the root.
                if parent.slot_count() == 1 {
                    let only_child = read_child_id(&parent, 0)?;
                    self.root_page_id.store(only_child, Ordering::Release);
                    self.release(parent_id, &mut parent, lsn)?;
                }
                break;
            }

            if parent.used_space() >= MERGE_TRIGGER {
                break;
            }
            child_id = parent_id;
        }

        Ok(())
    }

    /// Put a page that the tree no longer reaches on the free list.
    ///
    /// The caller holds the exclusive structure guard and the latch of the
    /// page. The page is wiped, so that its entries do not outlive it.
    fn release(&self, page_id: PageId, page: &mut Page, lsn: LogSequenceNumber) -> SpydResult<()> {
        let mut free_list = self.free_list.lock();
        let next = if free_list.head == NO_FREE_PAGE {
            NO_RIGHT_LINK
        } else {
            free_list.head
        };

        page.mark_freed(next);
        page.bump_version();
        page.raise_lsn(lsn);
        self.pool.mark_dirty(page_id)?;

        free_list.head = page_id;
        free_list.count += 1;
        Ok(())
    }

    /// Allocate a page, reusing a released one before the file grows.
    ///
    /// The caller holds the exclusive structure guard. A page that the free
    /// list names has to be a released page: the list is read from the file,
    /// and a list that names a page in use, or that runs in a circle back to a
    /// page that was reused already, is reported as corruption instead of
    /// handing out a page that the tree still holds.
    ///
    /// The reused page continues the version of the released one, because the
    /// staging area and every write back keep the newest version of a page.
    fn allocate(&self, page_type: PageType) -> SpydResult<PageGuard<'_>> {
        let mut free_list = self.free_list.lock();
        if free_list.head == NO_FREE_PAGE {
            return self.pool.allocate_page(page_type);
        }

        let page_id = free_list.head;
        if page_id >= self.pool.allocated_pages() {
            return Err(SpydError::Corruption(format!(
                "the free list names page {page_id}, which the store never allocated"
            )));
        }

        let guard = self.pool.fetch(page_id)?;
        let next = {
            // A released page is latched by nobody but a reader that reached
            // it through a stale link, and only for a moment. A page whose
            // latch stays taken is in use, possibly by this very thread, and a
            // free list that names it is damaged: waiting for the latch would
            // never end.
            let Some(mut page) = guard.try_write_for(FREE_PAGE_LATCH_TIMEOUT) else {
                return Err(SpydError::Corruption(format!(
                    "the free list names page {page_id}, which is in use"
                )));
            };
            if !page.is_freed() {
                return Err(SpydError::Corruption(format!(
                    "the free list names page {page_id}, which is not a released page"
                )));
            }
            let next = page.right_link();
            let version = page.version().saturating_add(1);
            *page = Page::new(page_id, page_type);
            page.set_version(version);
            next
        };
        self.pool.mark_dirty(page_id)?;

        free_list.head = if next == NO_RIGHT_LINK {
            NO_FREE_PAGE
        } else {
            next
        };
        free_list.count = free_list.count.saturating_sub(1);
        Ok(guard)
    }

    /// Iterate over the entries whose keys fall in `[start, end)`.
    ///
    /// The scan holds the structure guard in shared mode for its whole
    /// length, so no page that it walks is split, merged away, or reused while
    /// it walks it. Writers that change an entry in place still run alongside,
    /// and the cursor positions itself by key so that they cannot make it
    /// repeat or skip an entry.
    pub fn scan(&self, start: &[u8], end: Option<&[u8]>) -> SpydResult<Vec<(Vec<u8>, Vec<u8>)>> {
        let _structure = self.structure.read();
        let mut entries = Vec::new();
        let mut cursor = self.seek(start)?;

        while let Some((key, value)) = cursor.next_entry()? {
            if let Some(end) = end
                && key.as_slice() >= end
            {
                break;
            }
            entries.push((key, value));
        }

        Ok(entries)
    }

    /// Return at most `limit` entries whose keys fall in `[start, end)`, in
    /// key order, and whether the range holds more after them.
    ///
    /// The structure guard is held for the call only, so a long scan made of
    /// many calls never holds up a flush for longer than one call.
    pub fn scan_limited(
        &self,
        start: &[u8],
        end: Option<&[u8]>,
        limit: usize,
    ) -> SpydResult<(Vec<Entry>, bool)> {
        let _structure = self.structure.read();
        let mut entries = Vec::with_capacity(limit.min(1024));
        let mut cursor = self.seek(start)?;

        while let Some((key, value)) = cursor.next_entry()? {
            if let Some(end) = end
                && key.as_slice() >= end
            {
                return Ok((entries, false));
            }
            if entries.len() == limit {
                return Ok((entries, true));
            }
            entries.push((key, value));
        }

        Ok((entries, false))
    }

    /// Return at most `limit` keys whose entries fall in `[start, end)`, in
    /// key order, and whether the range holds more after them. Payloads are
    /// never read or copied.
    pub fn scan_keys_limited(
        &self,
        start: &[u8],
        end: Option<&[u8]>,
        limit: usize,
    ) -> SpydResult<(Vec<Vec<u8>>, bool)> {
        let _structure = self.structure.read();
        let mut keys = Vec::with_capacity(limit.min(1024));
        let mut cursor = self.seek(start)?;

        while let Some(key) = cursor.next_key()? {
            if let Some(end) = end
                && key.as_slice() >= end
            {
                break;
            }
            if keys.len() == limit {
                break;
            }
            keys.push(key);
        }
        let more = keys.len() == limit;

        Ok((keys, more))
    }

    /// Position a cursor at the first entry whose key is not less than `key`.
    ///
    /// The caller holds the structure guard, so that no page that the cursor
    /// walks is merged away or reused under it.
    fn seek(&self, key: &[u8]) -> SpydResult<crate::row_store::cursor::Cursor<'_>> {
        let mut node_id = self.root_page_id();

        for _ in 0..MAX_TREE_DEPTH {
            let guard = self.pool.fetch(node_id)?;

            let page_type = {
                let page = guard.read();
                page.page_type()?
            };

            match page_type {
                PageType::Leaf => {
                    return Ok(crate::row_store::cursor::Cursor::new(
                        &self.pool, guard, key,
                    ));
                }
                PageType::Internal => {
                    let child = {
                        let page = guard.read();
                        read_child_id(&page, page.find_child(key)?)?
                    };
                    node_id = child;
                }
                PageType::Meta => {
                    return Err(SpydError::Corruption(format!(
                        "page {node_id} is a metadata page and cannot hold tree entries"
                    )));
                }
            }
        }

        Err(SpydError::Corruption(format!(
            "the tree is deeper than {MAX_TREE_DEPTH} levels, so a page of it names itself"
        )))
    }

    /// Walk the leaf chain under the structure guard and describe every step
    /// as (page, version, right link, freed, slots).
    #[cfg(test)]
    pub(crate) fn debug_leaf_chain(&self) -> Vec<(PageId, u64, u64, bool, u16)> {
        let _structure = self.structure.read();
        let mut node_id = self.root_page_id();
        loop {
            let guard = self.pool.fetch(node_id).unwrap();
            let page = guard.read();
            if page.page_type().unwrap() == PageType::Leaf {
                break;
            }
            node_id = read_child_id(&page, 0).unwrap();
        }
        let mut steps = Vec::new();
        while node_id != NO_RIGHT_LINK && steps.len() < 100_000 {
            let guard = self.pool.fetch(node_id).unwrap();
            let page = guard.read();
            steps.push((
                node_id,
                page.version(),
                page.right_link(),
                page.is_freed(),
                page.slot_count(),
            ));
            if page.is_freed() {
                break;
            }
            node_id = page.right_link();
        }
        steps
    }

    /// Write every modified page back to the store.
    pub fn flush(&self) -> SpydResult<()> {
        self.pool.flush_all()
    }

    /// Walk from the root to the leaf that owns `key`.
    ///
    /// The caller must hold the structure guard, so the shape of the tree
    /// cannot change while the descent runs and the captured ancestor chain
    /// stays valid.
    fn descend(&self, key: &[u8]) -> SpydResult<Descent> {
        let mut ancestors = Vec::new();
        let mut node_id = self.root_page_id();

        for _ in 0..MAX_TREE_DEPTH {
            let guard = self.pool.fetch(node_id)?;
            let page = guard.read();

            // Under the structure guard the tree is stable, so a released page
            // on the path means that the tree itself is damaged.
            if page.is_freed() {
                return Err(SpydError::Corruption(format!(
                    "page {node_id} is on the path of the tree although it was released"
                )));
            }

            match page.page_type()? {
                PageType::Leaf => {
                    return Ok(Descent {
                        ancestors,
                        leaf_id: node_id,
                    });
                }
                PageType::Internal => {
                    ancestors.push(node_id);
                    node_id = read_child_id(&page, page.find_child(key)?)?;
                }
                PageType::Meta => {
                    return Err(SpydError::Corruption(format!(
                        "page {node_id} is a metadata page and cannot hold tree entries"
                    )));
                }
            }
        }

        Err(SpydError::Corruption(format!(
            "the tree is deeper than {MAX_TREE_DEPTH} levels, so a page of it names itself"
        )))
    }

    /// Plan the cascade that publishes a separator into the ancestor chain.
    ///
    /// The separator that belongs to the new child is inserted into the
    /// parent. When the parent has no room left it is split, and the split is
    /// propagated to the grandparent.
    ///
    /// When the parent is the root the split cannot be propagated any
    /// further, because the root has no grandparent. The tree then grows a new
    /// root that owns both halves of the old one.
    ///
    /// The plan is computed before anything is changed, and it allocates every
    /// page that the cascade needs. The caller holds the exclusive structure
    /// guard, so the ancestor chain still describes the tree and no page of it
    /// can be split by another writer while the plan is computed.
    fn plan_cascade(
        &self,
        ancestors: &[PageId],
        separator: Vec<u8>,
        right_child: PageId,
    ) -> SpydResult<Vec<CascadeStep>> {
        let mut steps = Vec::new();
        let mut separator = separator;
        let mut child = right_child;
        let mut level = ancestors.len();

        loop {
            let node_id = ancestors[level - 1];
            let guard = self.pool.fetch(node_id)?;
            let node = guard.read();

            let position = match node.find_slot(&separator)? {
                SlotPosition::Found(slot) => slot,
                SlotPosition::Absent(slot) => slot,
            };

            if node.can_fit(separator.len(), CHILD_ID_WIDTH) {
                steps.push(CascadeStep::Absorb {
                    node_id,
                    position,
                    separator,
                    child,
                });
                break;
            }

            let entry_cost = Page::tuple_len(separator.len(), CHILD_ID_WIDTH) + SLOT_SIZE;
            let split = choose_split_point(&node, position, entry_cost, None)?;
            let (split_at, entry_goes_right) = split_boundary(split, position);

            // The lowest key of the new page is the separator itself when the
            // separator is written into it, and the key that the node holds at
            // the split point otherwise.
            let up_key = if entry_goes_right && position == split_at {
                separator.clone()
            } else {
                node.key(split_at)?.to_vec()
            };

            drop(node);
            drop(guard);

            let new_page = self.allocate(PageType::Internal)?;
            let new_page_id = new_page.page_id();

            steps.push(CascadeStep::Split {
                node_id,
                position,
                split_at,
                entry_goes_right,
                separator,
                child,
                new_page: new_page_id,
            });

            separator = up_key;
            child = new_page_id;
            level -= 1;

            if level == 0 {
                // The root has no grandparent, so the tree grows a new root
                // that owns both halves of the old one. Handing the split to
                // the caller would build a root with a single child and drop
                // the subtree that the old root used to own.
                let new_root = self.allocate(PageType::Internal)?;
                steps.push(CascadeStep::NewRoot {
                    left_id: node_id,
                    left_low_key: Vec::new(),
                    right_id: new_page_id,
                    right_low_key: separator,
                    new_page: new_root.page_id(),
                });
                break;
            }
        }

        Ok(steps)
    }

    /// Apply the planned cascade.
    ///
    /// Every page that the cascade needs is already allocated, and every entry
    /// that the cascade writes fits into the page that receives it, so the
    /// cascade cannot fail after it has started.
    fn apply_cascade(&self, steps: &[CascadeStep], lsn: LogSequenceNumber) -> SpydResult<()> {
        for step in steps {
            match step {
                CascadeStep::Absorb {
                    node_id,
                    position,
                    separator,
                    child,
                } => {
                    let guard = self.pool.fetch(*node_id)?;
                    let mut node = guard.write();
                    node.insert(*position, separator, &child.to_le_bytes())?;
                    node.bump_version();
                    node.raise_lsn(lsn);
                    self.pool.mark_dirty(*node_id)?;
                }
                CascadeStep::Split {
                    node_id,
                    position,
                    split_at,
                    entry_goes_right,
                    separator,
                    child,
                    new_page,
                } => {
                    let guard = self.pool.fetch(*node_id)?;
                    let mut node = guard.write();
                    let new_guard = self.pool.fetch(*new_page)?;
                    let mut installed = new_guard.write();

                    let mut right_page = node.split(*new_page, *split_at)?;

                    if *entry_goes_right {
                        right_page.insert(
                            (*position as usize - *split_at as usize) as u16,
                            separator,
                            &child.to_le_bytes(),
                        )?;
                    } else {
                        node.insert(*position, separator, &child.to_le_bytes())?;
                    }

                    right_page.raise_lsn(lsn);
                    // See the leaf split: the version continues the page that
                    // is replaced.
                    right_page.set_version(installed.version().max(right_page.version()) + 1);
                    *installed = right_page;

                    node.bump_version();
                    node.raise_lsn(lsn);

                    self.pool.mark_dirty(*new_page)?;
                    self.pool.mark_dirty(*node_id)?;
                }
                CascadeStep::NewRoot {
                    left_id,
                    left_low_key,
                    right_id,
                    right_low_key,
                    new_page,
                } => {
                    let guard = self.pool.fetch(*new_page)?;
                    let mut page = guard.write();
                    page.insert(0, left_low_key, &left_id.to_le_bytes())?;
                    page.insert(1, right_low_key, &right_id.to_le_bytes())?;
                    page.bump_version();
                    page.raise_lsn(lsn);
                    self.pool.mark_dirty(*new_page)?;

                    self.root_page_id.store(*new_page, Ordering::Release);
                }
            }
        }

        Ok(())
    }
}

fn read_child_id(page: &Page, slot: u16) -> SpydResult<PageId> {
    let payload = page.payload(slot)?;
    if payload.len() != CHILD_ID_WIDTH {
        return Err(SpydError::Corruption(format!(
            "interior node entry {slot} does not hold a child page identifier"
        )));
    }
    Ok(u64::from_le_bytes(payload.try_into().unwrap()))
}

/// Reject an entry that the tree cannot store.
///
/// An entry that costs more than half of a page could leave a page that no
/// split can divide (see [`MAX_ENTRY_PAYLOAD`]), and a key that is larger than
/// half of an interior page could never be routed to once the tree grew
/// around it. Both are refused before the entry reaches the tree, because
/// a write that the tree accepts and cannot carry would leave the tree in a
/// state that it cannot recover from.
///
/// This is the single definition of the limits of an entry. The engine calls
/// it before the entry reaches the log, and the tree calls it before the
/// entry reaches a page, so that the two can never disagree about what the
/// store can hold.
pub(crate) fn validate_entry(key: &[u8], value: &[u8]) -> SpydResult<()> {
    if key.len() > MAX_KEY_SIZE {
        return Err(SpydError::InvalidArgument(format!(
            "key of {} bytes exceeds the {MAX_KEY_SIZE} byte limit",
            key.len()
        )));
    }

    let payload_len = key.len() + value.len();
    if payload_len > MAX_ENTRY_PAYLOAD {
        return Err(SpydError::InvalidArgument(format!(
            "key and value total {payload_len} bytes, which exceeds the {MAX_ENTRY_PAYLOAD} byte limit"
        )));
    }

    Ok(())
}

/// Whether a tuple fits into a page, crediting the space that the tuple it
/// replaces occupies.
fn fits_in_page(page: &Page, key: &[u8], value: &[u8]) -> SpydResult<bool> {
    match page.find_slot(key)? {
        SlotPosition::Found(slot) => page.can_fit_replacing(slot, key.len(), value.len()),
        SlotPosition::Absent(_) => Ok(page.can_fit(key.len(), value.len())),
    }
}

/// Choose the number of entries that stay in the left half of a split.
///
/// The split point is chosen by the space that the entries take and not by
/// their number, because a single entry can fill a page almost completely.
/// Splitting by number would then place that entry in a half together with
/// entries that no longer fit into a page.
///
/// The result is the number of entries that the left half holds, counted over
/// the entries of the page together with the entry that is being written.
///
/// `replaced_cost` is the cost of the entry that the write replaces, and it
/// is `None` when the write adds an entry. A replacement does not add an
/// entry to the page: the entry that is replaced leaves it, and the entry
/// that replaces it takes its place. The cost of the page is therefore the
/// cost of the entries that remain plus the cost of the new entry, and the
/// old cost is not counted twice.
fn choose_split_point(
    page: &Page,
    position: u16,
    entry_cost: usize,
    replaced_cost: Option<usize>,
) -> SpydResult<usize> {
    let count = page.slot_count() as usize;

    let mut costs = Vec::with_capacity(count + 1);
    costs.push(0usize);
    let mut running = 0usize;
    for index in 0..count {
        running += page.tuple_len_at(index as u16)? + SLOT_SIZE;
        costs.push(running);
    }

    // The number of entries that the page holds after the write. A
    // replacement leaves the count of the page unchanged, and an insert adds
    // one entry to it.
    let sequence_len = if replaced_cost.is_some() {
        count
    } else {
        count + 1
    };

    let mut combined = Vec::with_capacity(sequence_len + 1);
    for index in 0..=sequence_len {
        let cost = match replaced_cost {
            // A replacement: the entry that is replaced leaves the page and
            // the new entry takes its place, so the cost of the entries that
            // follow it carries the difference between the two.
            Some(replaced) => {
                if index <= position as usize {
                    costs[index]
                } else {
                    costs[index].saturating_sub(replaced) + entry_cost
                }
            }
            // An insert: the new entry joins the sequence at the position.
            None => {
                if index <= position as usize {
                    costs[index]
                } else {
                    costs[index - 1] + entry_cost
                }
            }
        };
        combined.push(cost);
    }

    let total = combined.len() - 1;
    let total_cost = combined[total];

    // Both halves have to fit into a page. The half that holds fewer entries
    // is bounded by the space that the other half leaves, and the half that
    // holds more is bounded by the space of a page.
    let mut lowest = 1usize;
    while lowest < total && total_cost - combined[lowest] > PAGE_CAPACITY {
        lowest += 1;
    }
    let mut highest = total - 1;
    while highest > lowest && combined[highest] > PAGE_CAPACITY {
        highest -= 1;
    }

    // Balance the two halves by the space that they take.
    let target = total_cost / 2;
    let mut best = lowest;
    for candidate in lowest..=highest {
        if combined[candidate].abs_diff(target) < combined[best].abs_diff(target) {
            best = candidate;
        }
    }

    // The limits of an entry guarantee that a split exists, so a page that
    // cannot be split is a defect of the tree and not of the write. It is still
    // refused before the page is touched, so the tree stays as it was.
    if combined[best] > PAGE_CAPACITY || total_cost - combined[best] > PAGE_CAPACITY {
        return Err(SpydError::Internal(
            "the entries of the page cannot be split into two pages".to_owned(),
        ));
    }

    Ok(best)
}

/// Translate a split point into the boundary of the page and the side that the
/// new entry belongs to.
///
/// The split point counts the entries of the page together with the entry
/// that is being written. The boundary of the page counts only the entries
/// that the page already holds.
fn split_boundary(split: usize, position: u16) -> (u16, bool) {
    if split <= position as usize {
        (split as u16, true)
    } else {
        ((split - 1) as u16, false)
    }
}

fn insert_into_page(page: &mut Page, key: &[u8], value: &[u8]) -> SpydResult<()> {
    let position = match page.find_slot(key)? {
        SlotPosition::Found(slot) => {
            page.remove(slot)?;
            slot
        }
        SlotPosition::Absent(slot) => slot,
    };

    page.insert(position, key, value)
}

#[cfg(test)]
/// Check the structure of the tree and return the number of its entries.
///
/// Every node holds its keys in ascending order, every key of a subtree
/// lies within the range that the separators of its parent give it, the
/// leftmost node of every level carries the empty separator, and the leaf
/// chain visits the leaves in the order of the tree.
pub(crate) fn check_invariants(tree: &BTree) -> usize {
    fn walk(
        tree: &BTree,
        node_id: PageId,
        low: &[u8],
        high: Option<&[u8]>,
        leaves: &mut Vec<PageId>,
    ) -> usize {
        let guard = tree.pool.fetch(node_id).unwrap();
        let page = guard.read();
        assert!(!page.is_freed(), "page {node_id} is reachable but released");
        let count = page.slot_count();
        for slot in 0..count {
            let key = page.key(slot).unwrap();
            assert!(
                key >= low,
                "page {node_id} slot {slot} lies below its range"
            );
            if let Some(high) = high {
                assert!(
                    key < high,
                    "page {node_id} slot {slot} lies above its range"
                );
            }
            if slot > 0 {
                assert!(
                    page.key(slot - 1).unwrap() < key,
                    "page {node_id} is not in order at slot {slot}"
                );
            }
        }
        match page.page_type().unwrap() {
            PageType::Leaf => {
                leaves.push(node_id);
                count as usize
            }
            PageType::Internal => {
                assert!(count > 0, "interior page {node_id} has no child");
                let mut entries = 0;
                for slot in 0..count {
                    let child_low = page.key(slot).unwrap().to_vec();
                    let child_high = if slot + 1 < count {
                        Some(page.key(slot + 1).unwrap().to_vec())
                    } else {
                        high.map(<[u8]>::to_vec)
                    };
                    let child = read_child_id(&page, slot).unwrap();
                    entries += walk(tree, child, &child_low, child_high.as_deref(), leaves);
                }
                entries
            }
            PageType::Meta => panic!("page {node_id} is a metadata page inside the tree"),
        }
    }

    let root = tree.root_page_id();
    {
        let guard = tree.pool.fetch(root).unwrap();
        let page = guard.read();
        if page.page_type().unwrap() == PageType::Internal {
            assert!(
                page.key(0).unwrap().is_empty(),
                "the root does not lead with the empty separator"
            );
        }
    }
    let mut leaves = Vec::new();
    let entries = walk(tree, root, b"", None, &mut leaves);
    for pair in leaves.windows(2) {
        let link = tree.pool.fetch(pair[0]).unwrap().read().right_link();
        assert_eq!(
            link, pair[1],
            "leaf {} links to {link} instead of {}",
            pair[0], pair[1]
        );
    }
    let last = tree
        .pool
        .fetch(*leaves.last().unwrap())
        .unwrap()
        .read()
        .right_link();
    assert_eq!(last, NO_RIGHT_LINK, "the last leaf links onwards");
    entries
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::meta::{META_PAGE_ID, MetaPage};
    use crate::mmap::MmapRegion;
    use tempfile::TempDir;

    fn tree(pool_size: usize) -> (TempDir, BTree) {
        let dir = TempDir::new().unwrap();
        let region = Arc::new(MmapRegion::open(&dir.path().join("data.db")).unwrap());
        let pool = Arc::new(BufferPool::new(region, pool_size));
        let root = pool.allocate_page(PageType::Leaf).unwrap();
        let root_id = root.page_id();
        drop(root);
        (dir, BTree::open(pool, root_id))
    }

    fn key_of(index: u32) -> Vec<u8> {
        index.to_be_bytes().to_vec()
    }

    #[test]
    fn test_a_page_carries_the_log_sequence_number_of_its_newest_change() {
        let (_dir, tree) = tree(64);
        tree.put(b"key", b"value", 42).unwrap();

        let root = tree.pool.fetch(tree.root_page_id()).unwrap();
        assert_eq!(root.read().lsn(), 42);
    }

    #[test]
    fn test_the_log_sequence_number_of_a_page_never_moves_backwards() {
        let (_dir, tree) = tree(64);
        tree.put(b"key", b"value", 42).unwrap();
        tree.put(b"key", b"other", 7).unwrap();

        let root = tree.pool.fetch(tree.root_page_id()).unwrap();
        assert_eq!(root.read().lsn(), 42);
    }

    #[test]
    fn test_a_split_carries_the_log_sequence_number_of_the_write_that_caused_it() {
        let (_dir, tree) = tree(64);
        let value = vec![b'x'; 512];

        for index in 0..64u32 {
            tree.put(&index.to_be_bytes(), &value, u64::from(index) + 1)
                .unwrap();
        }

        // The leaf that owns the last key carries the sequence number of the
        // write that put the key into it.
        let descent = tree.descend(&63u32.to_be_bytes()).unwrap();
        let leaf = tree.pool.fetch(descent.leaf_id).unwrap();
        assert_eq!(leaf.read().lsn(), 64);

        // The root only changes when a split reaches it, so its number is the
        // sequence number of the write that caused the last of those splits.
        let root = tree.pool.fetch(tree.root_page_id()).unwrap();
        assert!(root.read().lsn() <= 64);
        assert!(root.read().lsn() > 0);
    }

    #[test]
    fn test_put_and_get_single_entry() {
        let (_dir, tree) = tree(64);
        tree.put(b"alpha", b"one", 1).unwrap();

        assert_eq!(tree.get(b"alpha").unwrap().unwrap(), b"one");
        assert!(tree.get(b"beta").unwrap().is_none());
    }

    #[test]
    fn test_put_overwrites_existing_value() {
        let (_dir, tree) = tree(64);
        tree.put(b"key", b"first", 1).unwrap();
        tree.put(b"key", b"second", 2).unwrap();

        assert_eq!(tree.get(b"key").unwrap().unwrap(), b"second");
    }

    #[test]
    fn test_many_entries_survive_splits() {
        let (_dir, tree) = tree(64);
        let count = 2_000u32;

        for index in 0..count {
            tree.put(&key_of(index), &index.to_le_bytes(), u64::from(index) + 1)
                .unwrap();
        }

        for index in 0..count {
            let value = tree.get(&key_of(index)).unwrap().unwrap();
            assert_eq!(value, index.to_le_bytes(), "missing key {index}");
        }
    }

    #[test]
    fn test_reverse_insert_order_survives_splits() {
        let (_dir, tree) = tree(64);
        let count = 1_000u32;

        for index in (0..count).rev() {
            tree.put(&key_of(index), &index.to_le_bytes(), u64::from(index) + 1)
                .unwrap();
        }

        for index in 0..count {
            assert_eq!(
                tree.get(&key_of(index)).unwrap().unwrap(),
                index.to_le_bytes(),
                "missing key {index}"
            );
        }
    }

    #[test]
    fn test_keys_below_the_first_separator_survive_a_split_of_the_leftmost_leaf() {
        let (_dir, tree) = tree(64);
        let value = vec![b'x'; 512];
        let mut lsn = 0u64;

        // High keys first, until the root leaf splits and the tree has a
        // separator for its leftmost child.
        let mut high = 10_000u32;
        let root = tree.root_page_id();
        while tree.root_page_id() == root {
            lsn += 1;
            tree.put(&key_of(high), &value, lsn).unwrap();
            high += 1;
        }

        // Keys below every key that the tree held when its root split go to
        // the leftmost leaf, until it splits as well, several times.
        for low in 0..400u32 {
            lsn += 1;
            tree.put(&key_of(low), &value, lsn).unwrap();
        }

        for index in (0..400u32).chain(10_000..high) {
            assert!(
                tree.get(&key_of(index)).unwrap().is_some(),
                "key {index} cannot be found after the leftmost leaf split"
            );
        }
        assert_eq!(
            tree.scan(b"", None).unwrap().len(),
            400 + (high - 10_000) as usize
        );
    }

    #[test]
    fn test_rounds_of_writes_and_deletes_keep_the_tree_intact() {
        rounds_keep_the_tree_intact(64, false);
    }

    #[test]
    fn test_rounds_of_writes_and_deletes_keep_the_tree_intact_under_eviction_and_checkpoints() {
        rounds_keep_the_tree_intact(16, true);
    }

    fn rounds_keep_the_tree_intact(pool_size: usize, checkpoints: bool) {
        let (dir, tree) = tree(pool_size);
        if checkpoints {
            let staging = Arc::new(
                crate::double_write::DoubleWriteBuffer::open(&dir.path().join("doublewrite.db"))
                    .unwrap(),
            );
            tree.pool.set_staging(staging).unwrap();
        }
        let keys = 4_000u64;
        let mut lsn = 0u64;

        for index in 0..keys * 6 {
            lsn += 1;
            let key = (index % keys)
                .wrapping_mul(0x9E37_79B9_7F4A_7C15)
                .to_be_bytes();
            if (index / keys) % 2 == 1 {
                tree.delete(&key, lsn).unwrap();
            } else {
                tree.put(&key, &[0xAB; 200], lsn).unwrap();
            }
            if checkpoints && index % 1_000 == 999 {
                tree.pool.flush_all().unwrap();
            }
            if index % 97 == 0 || index % keys == keys - 1 {
                let entries = check_invariants(&tree);
                let round_done = index % keys == keys - 1;
                if round_done {
                    let expected = if (index / keys) % 2 == 1 {
                        0
                    } else {
                        keys as usize
                    };
                    assert_eq!(entries, expected, "after round {}", index / keys);
                }
            }
        }
    }

    #[test]
    fn test_deleting_every_entry_releases_the_pages_and_collapses_the_tree() {
        let (_dir, tree) = tree(256);
        let value = vec![b'x'; 200];
        let count = 3_000u32;

        for index in 0..count {
            tree.put(&key_of(index), &value, u64::from(index) + 1)
                .unwrap();
        }
        let grown = tree.pool.allocated_pages();
        let root_before = tree.root_page_id();

        for index in 0..count {
            assert!(
                tree.delete(&key_of(index), 10_000 + u64::from(index))
                    .unwrap()
            );
        }

        assert!(tree.free_list().count > 0, "no page was released");
        let root = tree.pool.fetch(tree.root_page_id()).unwrap();
        assert_eq!(
            root.read().page_type().unwrap(),
            PageType::Leaf,
            "the tree did not collapse"
        );
        assert_ne!(tree.root_page_id(), root_before);
        drop(root);
        assert!(tree.scan(b"", None).unwrap().is_empty());

        // The released pages are reused before the file grows.
        for index in 0..count {
            tree.put(&key_of(index), &value, 20_000 + u64::from(index))
                .unwrap();
        }
        assert!(
            tree.pool.allocated_pages() <= grown + 1,
            "the tree grew from {grown} to {} pages although it had released pages",
            tree.pool.allocated_pages()
        );
        for index in 0..count {
            assert_eq!(tree.get(&key_of(index)).unwrap().unwrap(), value);
        }
    }

    #[test]
    fn test_deleting_most_entries_merges_the_leaves_that_remain() {
        let (_dir, tree) = tree(256);
        let value = vec![b'x'; 200];

        for index in 0..3_000u32 {
            tree.put(&key_of(index), &value, u64::from(index) + 1)
                .unwrap();
        }
        // Every leaf keeps a few entries, which a policy that only released
        // empty pages would never reclaim.
        for index in (0..3_000u32).filter(|index| index % 10 != 0) {
            tree.delete(&key_of(index), 10_000 + u64::from(index))
                .unwrap();
        }

        assert!(
            tree.free_list().count > 0,
            "the sparse leaves were not merged"
        );
        let remaining = tree.scan(b"", None).unwrap();
        assert_eq!(remaining.len(), 300);
        for (position, (key, _)) in remaining.iter().enumerate() {
            assert_eq!(key, &key_of(position as u32 * 10));
        }
    }

    #[test]
    fn test_a_free_list_that_names_a_page_in_use_is_reported() {
        let (_dir, tree) = tree(64);
        tree.put(b"key", b"value", 1).unwrap();

        // A free list read from a damaged file that names the root.
        let forged = BTree::open_with_free_list(
            Arc::clone(&tree.pool),
            tree.root_page_id(),
            FreeList {
                head: tree.root_page_id(),
                count: 1,
            },
        );
        let value = vec![b'x'; 2_000];
        let outcome = (0..20u32).try_for_each(|index| forged.put(&key_of(index), &value, 2));
        assert!(
            matches!(outcome, Err(SpydError::Corruption(_))),
            "a page in use was handed out of the free list: {outcome:?}"
        );
    }

    #[test]
    fn test_a_page_that_names_itself_as_its_own_child_is_refused() {
        let (_dir, tree) = tree(64);
        tree.put(b"key", b"value", 1).unwrap();

        // A damaged file can make an interior page its own child. The page
        // contradicts nothing that the validator can see, but every walk from
        // the root to a leaf then goes in a circle, so the walk is bounded and
        // the tree reports the damage instead of hanging.
        let root_id = tree.root_page_id();
        {
            let guard = tree.pool.fetch(root_id).unwrap();
            let mut page = guard.write();
            *page = Page::new(root_id, PageType::Internal);
            page.insert(0, b"a", &root_id.to_le_bytes()).unwrap();
            page.seal();
        }

        let get = tree.get(b"key");
        match get {
            Err(SpydError::Corruption(message)) => assert!(
                message.contains("deeper than"),
                "the read reported a different damage: {message}"
            ),
            other => panic!("a read of a tree that walks in a circle did not report it: {other:?}"),
        }

        let put = tree.put(b"other", b"value", 2);
        assert!(
            matches!(put, Err(SpydError::Corruption(_))),
            "a write to a tree that walks in a circle did not report it: {put:?}"
        );

        let scan = tree.scan(b"", None);
        assert!(
            matches!(scan, Err(SpydError::Corruption(_))),
            "a scan of a tree that walks in a circle did not report it: {scan:?}"
        );
    }

    #[test]
    fn test_a_free_list_that_runs_in_a_circle_is_refused() {
        let (_dir, tree) = tree(64);

        // A released page that names itself as the next page of the list. The
        // list is walked every time a page is allocated, so a list that runs in
        // a circle hands out a page that the tree still holds, and the list
        // that is written into the metadata names a page in use.
        let page_id = {
            let guard = tree.pool.allocate_page(PageType::Leaf).unwrap();
            let page_id = guard.page_id();
            guard.write().mark_freed(page_id);
            page_id
        };

        let forged = BTree::open_with_free_list(
            Arc::clone(&tree.pool),
            tree.root_page_id(),
            FreeList {
                head: page_id,
                count: 1,
            },
        );

        let outcome = forged.validate_free_list();
        assert!(
            matches!(outcome, Err(SpydError::Corruption(_))),
            "a free list that runs in a circle was accepted: {outcome:?}"
        );
    }

    #[test]
    fn test_a_stale_routing_snapshot_never_gives_a_wrong_answer() {
        let (_dir, tree) = tree(256);
        let value = |index: u32| index.to_le_bytes().repeat(25);
        let mut lsn = 0u64;

        for index in (0..4_000u32).step_by(2) {
            lsn += 1;
            tree.put(&key_of(index), &value(index), lsn).unwrap();
        }
        tree.refresh_routing().unwrap();

        // The snapshot is now left behind while splits, merges, releases, and
        // reuse change the shape of the tree under it.
        for round in 0..3u32 {
            for index in (1..4_000u32).step_by(2) {
                lsn += 1;
                if round % 2 == 0 {
                    tree.put(&key_of(index), &value(index), lsn).unwrap();
                } else {
                    tree.delete(&key_of(index), lsn).unwrap();
                }
            }
            for index in 0..4_000u32 {
                let expected = (index % 2 == 0 || round % 2 == 0).then(|| value(index));
                assert_eq!(
                    tree.get(&key_of(index)).unwrap(),
                    expected,
                    "key {index} after round {round}"
                );
            }
            assert!(tree.get(&key_of(9_999)).unwrap().is_none());
        }

        // A fresh snapshot answers the same. The last round wrote every key.
        tree.refresh_routing().unwrap();
        for index in 0..4_000u32 {
            assert_eq!(tree.get(&key_of(index)).unwrap(), Some(value(index)));
        }
        assert!(tree.get(&key_of(9_999)).unwrap().is_none());
        check_invariants(&tree);
    }

    #[test]
    fn test_scan_returns_entries_in_key_order() {
        let (_dir, tree) = tree(64);
        for index in (0..500u32).rev() {
            tree.put(&key_of(index), &index.to_le_bytes(), u64::from(index) + 1)
                .unwrap();
        }

        let entries = tree.scan(b"", None).unwrap();
        assert_eq!(entries.len(), 500);
        for (position, (key, value)) in entries.iter().enumerate() {
            assert_eq!(key, &key_of(position as u32));
            assert_eq!(value, &(position as u32).to_le_bytes());
        }
    }

    #[test]
    fn test_scan_respects_bounds() {
        let (_dir, tree) = tree(64);
        for index in 0..100u32 {
            tree.put(&key_of(index), &index.to_le_bytes(), u64::from(index) + 1)
                .unwrap();
        }

        let entries = tree.scan(&key_of(10), Some(&key_of(20))).unwrap();
        assert_eq!(entries.len(), 10);
        assert_eq!(entries.first().unwrap().0, key_of(10));
        assert_eq!(entries.last().unwrap().0, key_of(19));
    }

    #[test]
    fn test_delete_removes_entry() {
        let (_dir, tree) = tree(64);
        tree.put(b"key", b"value", 1).unwrap();

        assert!(tree.delete(b"key", 2).unwrap());
        assert!(tree.get(b"key").unwrap().is_none());
        assert!(!tree.delete(b"key", 2).unwrap());
    }

    #[test]
    fn test_delete_keeps_other_entries() {
        let (_dir, tree) = tree(64);
        for index in 0..200u32 {
            tree.put(&key_of(index), &index.to_le_bytes(), u64::from(index) + 1)
                .unwrap();
        }

        for index in (0..200u32).step_by(2) {
            assert!(tree.delete(&key_of(index), u64::from(index) + 1).unwrap());
        }

        for index in 0..200u32 {
            let present = tree.get(&key_of(index)).unwrap().is_some();
            assert_eq!(
                present,
                index % 2 == 1,
                "unexpected presence for key {index}"
            );
        }
    }

    #[test]
    fn test_entries_survive_a_flush_and_reopen() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("data.db");

        {
            let region = Arc::new(MmapRegion::open(&path).unwrap());
            let pool = Arc::new(BufferPool::new(region, 64));
            let root = pool.allocate_page(PageType::Leaf).unwrap();
            let root_id = root.page_id();
            drop(root);

            let tree = BTree::open(Arc::clone(&pool), root_id);
            for index in 0..500u32 {
                tree.put(&key_of(index), &index.to_le_bytes(), u64::from(index) + 1)
                    .unwrap();
            }
            tree.flush().unwrap();

            let meta = MetaPage {
                free_head: 0,
                free_count: 0,
                root_page_id: tree.root_page_id(),
                page_count: pool.allocated_pages(),
                last_lsn: 0,
                version: 0,
            };
            pool.region().write_pages(&[meta.encode()]).unwrap();
            pool.region().sync().unwrap();
        }

        let region = Arc::new(MmapRegion::open(&path).unwrap());
        let pool = Arc::new(BufferPool::new(region, 64));
        let meta = MetaPage::decode(&pool.region().read_page(META_PAGE_ID).unwrap()).unwrap();
        let tree = BTree::open(Arc::clone(&pool), meta.root_page_id);

        for index in 0..500u32 {
            assert_eq!(
                tree.get(&key_of(index)).unwrap().unwrap(),
                index.to_le_bytes(),
                "missing key {index} after reopen"
            );
        }
    }

    #[test]
    fn test_a_scan_that_races_with_splits_neither_repeats_nor_skips_an_entry() {
        let (_dir, tree) = tree(256);
        let tree = Arc::new(tree);

        // The even keys exist for the whole test, so every scan has to return
        // each of them exactly once. The odd keys are written while the scans
        // run, which splits the leaves that the scans are walking.
        for index in (0..4_000u32).step_by(2) {
            tree.put(&key_of(index), &[0xAB; 48], u64::from(index) + 1)
                .unwrap();
        }

        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let writers: Vec<_> = (0..2u32)
            .map(|writer| {
                let (tree, stop) = (Arc::clone(&tree), Arc::clone(&stop));
                std::thread::spawn(move || {
                    let mut index = 1 + 2 * writer;
                    while !stop.load(Ordering::Relaxed) && index < 4_000 {
                        tree.put(&key_of(index), &[0xCD; 48], 10_000 + u64::from(index))
                            .unwrap();
                        index += 4;
                    }
                })
            })
            .collect();

        let started = std::time::Instant::now();
        while started.elapsed() < std::time::Duration::from_secs(2) {
            let entries = tree.scan(b"", None).unwrap();
            assert!(
                entries.windows(2).all(|pair| pair[0].0 < pair[1].0),
                "a scan returned its keys out of order or twice"
            );
            let even = entries
                .iter()
                .filter(|(key, _)| u32::from_be_bytes(key[..4].try_into().unwrap()) % 2 == 0)
                .count();
            assert_eq!(
                even, 2_000,
                "a scan skipped an entry that existed throughout"
            );
        }

        stop.store(true, Ordering::Relaxed);
        for writer in writers {
            writer.join().unwrap();
        }
    }

    #[test]
    fn test_concurrent_readers_and_writers() {
        let (_dir, tree) = tree(256);
        let tree = Arc::new(tree);

        let mut handles = Vec::new();

        for reader in 0..4u8 {
            let tree = Arc::clone(&tree);
            handles.push(std::thread::spawn(move || {
                for round in 0..200u32 {
                    let index = (round + u32::from(reader)) % 100;
                    let _ = tree.get(&key_of(index)).unwrap();
                }
            }));
        }

        for writer in 0..2u8 {
            let tree = Arc::clone(&tree);
            handles.push(std::thread::spawn(move || {
                for round in 0..300u32 {
                    let index = round + u32::from(writer) * 1000;
                    tree.put(&key_of(index), &index.to_le_bytes(), u64::from(index) + 1)
                        .unwrap();
                }
            }));
        }

        for handle in handles {
            handle.join().unwrap();
        }

        for index in 0..300u32 {
            assert!(
                tree.get(&key_of(index)).unwrap().is_some(),
                "missing key {index}"
            );
        }
        for index in 1000..1300u32 {
            assert!(
                tree.get(&key_of(index)).unwrap().is_some(),
                "missing key {index}"
            );
        }
        assert!(tree.get(&key_of(50_000)).unwrap().is_none());
    }
}
