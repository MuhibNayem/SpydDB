//! B+ tree row store.
//!
//! Keys are ordered byte strings and values are opaque byte strings. Interior
//! nodes store the lowest key of each child subtree, so the child that owns a
//! key is the last entry whose separator is not greater than that key.
//!
//! Readers traverse the tree without holding a latch across the descent and
//! validate afterwards that no node they visited was rewritten, which is the
//! optimistic lock coupling protocol. Writers take the page latch exclusively
//! and always acquire it from the root down, so a writer never waits for a
//! lock that a reader holds.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::RwLock;
use sonic_core::error::StorageError;
use sonic_core::{LogSequenceNumber, PageId, SonicError, SonicResult};

use crate::buffer_pool::BufferPool;
use crate::page::{Page, PageType, SlotPosition};

/// Width of the child page identifier stored in an interior node entry.
const CHILD_ID_WIDTH: usize = 8;

/// Highest number of times a read is restarted before it is reported as
/// contended.
///
/// A read descends without holding a latch and verifies afterwards that no
/// page it visited was rewritten. A writer that rewrites a page of the path
/// while the reader is on its way down invalidates the result, and the read
/// starts over. The number of restarts is bounded, because a writer that
/// rewrites the same page faster than the reader can descend would otherwise
/// keep the reader going forever without ever answering the question.
const MAX_READ_ATTEMPTS: u32 = 64;

/// The route taken to reach a leaf, captured before any lock is held.
struct Descent {
    /// Identifiers of the interior nodes from the root down to the leaf's parent.
    ancestors: Vec<PageId>,

    /// Identifier of the leaf that owns the key.
    leaf_id: PageId,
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
    structure: RwLock<()>,
}

impl BTree {
    /// Open the tree rooted at `root_page_id`.
    pub fn open(pool: Arc<BufferPool>, root_page_id: PageId) -> Self {
        Self {
            pool,
            root_page_id: AtomicU64::new(root_page_id),
            structure: RwLock::new(()),
        }
    }

    /// Identifier of the current root page.
    pub fn root_page_id(&self) -> PageId {
        self.root_page_id.load(Ordering::Acquire)
    }

    /// Look up the value stored under `key`.
    ///
    /// The read descends without holding a latch and verifies afterwards that
    /// no page it visited was rewritten. A writer that rewrites a page of the
    /// path while the reader is on its way down invalidates the result, and
    /// the read starts over. The number of restarts is bounded, because a
    /// writer that rewrites the same page faster than the reader can descend
    /// would otherwise keep the reader going forever.
    pub fn get(&self, key: &[u8]) -> SonicResult<Option<Vec<u8>>> {
        let mut attempts = 0u32;

        loop {
            attempts += 1;

            let mut path = Vec::new();
            let mut node_id = self.root_page_id();

            let found = loop {
                let guard = self.pool.fetch(node_id)?;
                let page = guard.read();
                path.push((node_id, page.version()));

                match page.page_type()? {
                    PageType::Leaf => {
                        break match page.find_slot(key)? {
                            SlotPosition::Found(slot) => Some(page.payload(slot)?.to_vec()),
                            SlotPosition::Absent(_) => None,
                        };
                    }
                    PageType::Internal => {
                        node_id = read_child_id(&page, page.find_child(key)?)?;
                    }
                    PageType::Meta => {
                        return Err(SonicError::Corruption(format!(
                            "page {node_id} is a metadata page and cannot hold tree entries"
                        )));
                    }
                }
            };

            if self.validate(&path)? {
                return Ok(found);
            }

            if attempts >= MAX_READ_ATTEMPTS {
                return Err(SonicError::Storage(StorageError::ReadContention {
                    attempts,
                }));
            }
        }
    }

    /// Insert or replace the value stored under `key`.
    ///
    /// The page that holds the key records `lsn` as the log sequence number of
    /// the newest change that it holds.
    pub fn put(&self, key: &[u8], value: &[u8], lsn: LogSequenceNumber) -> SonicResult<()> {
        {
            let _structure = self.structure.read();
            let descent = self.descend(key)?;
            let leaf_guard = self.pool.fetch(descent.leaf_id)?;
            let mut leaf = leaf_guard.write();

            if leaf.can_fit(key.len(), value.len()) {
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
    fn put_with_split(&self, key: &[u8], value: &[u8], lsn: LogSequenceNumber) -> SonicResult<()> {
        let _structure = self.structure.write();

        let descent = self.descend(key)?;
        let leaf_guard = self.pool.fetch(descent.leaf_id)?;
        let mut leaf = leaf_guard.write();

        if leaf.can_fit(key.len(), value.len()) {
            insert_into_page(&mut leaf, key, value)?;
            leaf.bump_version();
            leaf.raise_lsn(lsn);
            self.pool.mark_dirty(descent.leaf_id)?;
            return Ok(());
        }

        let right_guard = self.pool.allocate_page(PageType::Leaf)?;
        let right_page_id = right_guard.page_id();
        let split_at = leaf.slot_count() / 2;
        let mut right_page = leaf.split(right_page_id, split_at)?;
        let separator = right_page.key(0)?.to_vec();

        right_page.set_right_link(leaf.right_link());
        leaf.set_right_link(right_page_id);
        leaf.bump_version();
        leaf.raise_lsn(lsn);
        right_page.bump_version();
        right_page.raise_lsn(lsn);

        {
            let mut installed = right_guard.write();
            *installed = right_page;
        }
        self.pool.mark_dirty(right_page_id)?;

        if key < separator.as_slice() {
            insert_into_page(&mut leaf, key, value)?;
            leaf.bump_version();
            leaf.raise_lsn(lsn);
        } else {
            let mut right_page = right_guard.write();
            insert_into_page(&mut right_page, key, value)?;
            right_page.bump_version();
            right_page.raise_lsn(lsn);
            self.pool.mark_dirty(right_page_id)?;
        }
        self.pool.mark_dirty(descent.leaf_id)?;

        if descent.ancestors.is_empty() {
            let left_low_key = leaf.key(0)?.to_vec();
            self.install_new_root(descent.leaf_id, left_low_key, right_page_id, separator, lsn)?;
            return Ok(());
        }

        self.publish_separator(&descent.ancestors, separator, right_page_id, lsn)
    }

    /// Remove `key`, returning whether it was present.
    ///
    /// The page that held the key records `lsn` as the log sequence number of
    /// the newest change that it holds.
    pub fn delete(&self, key: &[u8], lsn: LogSequenceNumber) -> SonicResult<bool> {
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

        Ok(true)
    }

    /// Iterate over the entries whose keys fall in `[start, end)`.
    pub fn scan(&self, start: &[u8], end: Option<&[u8]>) -> SonicResult<Vec<(Vec<u8>, Vec<u8>)>> {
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

    /// Position a cursor at the first entry whose key is not less than `key`.
    pub fn seek(&self, key: &[u8]) -> SonicResult<crate::row_store::cursor::Cursor> {
        let mut node_id = self.root_page_id();

        loop {
            let guard = self.pool.fetch(node_id)?;

            let page_type = {
                let page = guard.read();
                page.page_type()?
            };

            match page_type {
                PageType::Leaf => {
                    let slot = {
                        let page = guard.read();
                        match page.find_slot(key)? {
                            SlotPosition::Found(slot) => slot,
                            SlotPosition::Absent(slot) => slot,
                        }
                    };
                    return Ok(crate::row_store::cursor::Cursor::new(
                        Arc::clone(&self.pool),
                        guard,
                        slot,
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
                    return Err(SonicError::Corruption(format!(
                        "page {node_id} is a metadata page and cannot hold tree entries"
                    )));
                }
            }
        }
    }

    /// Write every modified page back to the store.
    pub fn flush(&self) -> SonicResult<()> {
        self.pool.flush_all()
    }

    fn validate(&self, path: &[(PageId, u64)]) -> SonicResult<bool> {
        for (page_id, version) in path {
            let guard = self.pool.fetch(*page_id)?;
            if guard.read().version() != *version {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Walk from the root to the leaf that owns `key`.
    ///
    /// The caller must hold the structure guard, so the shape of the tree
    /// cannot change while the descent runs and the captured ancestor chain
    /// stays valid.
    fn descend(&self, key: &[u8]) -> SonicResult<Descent> {
        let mut ancestors = Vec::new();
        let mut node_id = self.root_page_id();

        loop {
            let guard = self.pool.fetch(node_id)?;
            let page = guard.read();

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
                    return Err(SonicError::Corruption(format!(
                        "page {node_id} is a metadata page and cannot hold tree entries"
                    )));
                }
            }
        }
    }

    /// Publish a newly created child into its parent.
    ///
    /// The separator that belongs to the new child is inserted into the
    /// parent. When the parent has no room left it is split, and the split is
    /// propagated to the grandparent.
    ///
    /// When the parent is the root the split cannot be propagated any
    /// further, because the root has no grandparent. The tree then grows a new
    /// root that owns both halves of the old one.
    ///
    /// The caller holds the exclusive structure guard, so the ancestor chain
    /// still describes the tree and the parent cannot be split by another
    /// writer while it is being modified here.
    fn publish_separator(
        &self,
        ancestors: &[PageId],
        separator: Vec<u8>,
        right_child: PageId,
        lsn: LogSequenceNumber,
    ) -> SonicResult<()> {
        let Some(&parent_id) = ancestors.last() else {
            return Err(SonicError::Corruption(
                "a separator cannot be published without a parent page".to_owned(),
            ));
        };

        let parent_guard = self.pool.fetch(parent_id)?;
        let mut parent = parent_guard.write();

        let position = match parent.find_slot(&separator)? {
            SlotPosition::Found(slot) => slot,
            SlotPosition::Absent(slot) => slot,
        };

        if parent.can_fit(separator.len(), CHILD_ID_WIDTH) {
            parent.insert(position, &separator, &right_child.to_le_bytes())?;
            parent.bump_version();
            parent.raise_lsn(lsn);
            self.pool.mark_dirty(parent_id)?;
            return Ok(());
        }

        let count = parent.slot_count();
        let split_at = (count / 2).clamp(1, count - 1);

        let new_right_guard = self.pool.allocate_page(PageType::Internal)?;
        let new_right_id = new_right_guard.page_id();
        let right_page = parent.split(new_right_id, split_at)?;

        let up_key = if position == split_at {
            separator.clone()
        } else {
            right_page.key(0)?.to_vec()
        };

        {
            let mut installed = new_right_guard.write();
            *installed = right_page;
            installed.bump_version();
            installed.raise_lsn(lsn);
        }
        self.pool.mark_dirty(new_right_id)?;
        parent.bump_version();
        parent.raise_lsn(lsn);
        self.pool.mark_dirty(parent_id)?;

        if position >= split_at {
            let mut right_page = new_right_guard.write();
            right_page.insert(position - split_at, &separator, &right_child.to_le_bytes())?;
            right_page.bump_version();
            right_page.raise_lsn(lsn);
            self.pool.mark_dirty(new_right_id)?;
        } else {
            parent.insert(position, &separator, &right_child.to_le_bytes())?;
            parent.bump_version();
            parent.raise_lsn(lsn);
            self.pool.mark_dirty(parent_id)?;
        }

        // The root has no grandparent, so the tree grows a new root that owns
        // both halves of the old root. Handing the split to the caller would
        // build a root with a single child and drop the subtree that the old
        // root used to own.
        if ancestors.len() == 1 {
            let left_low_key = parent.key(0)?.to_vec();
            let right_low_key = {
                let right_page = new_right_guard.read();
                right_page.key(0)?.to_vec()
            };

            self.install_new_root(parent_id, left_low_key, new_right_id, right_low_key, lsn)?;
            return Ok(());
        }

        self.publish_separator(&ancestors[..ancestors.len() - 1], up_key, new_right_id, lsn)
    }

    /// Install a new root that owns the two halves of the old root.
    ///
    /// The low keys are supplied by the caller because the halves are already
    /// latched there, and taking their latch a second time would deadlock.
    fn install_new_root(
        &self,
        left_id: PageId,
        left_low_key: Vec<u8>,
        right_id: PageId,
        right_low_key: Vec<u8>,
        lsn: LogSequenceNumber,
    ) -> SonicResult<()> {
        let new_root = self.pool.allocate_page(PageType::Internal)?;
        let new_root_id = new_root.page_id();

        {
            let mut page = new_root.write();
            page.insert(0, &left_low_key, &left_id.to_le_bytes())?;
            page.insert(1, &right_low_key, &right_id.to_le_bytes())?;
            page.bump_version();
            page.raise_lsn(lsn);
        }
        self.pool.mark_dirty(new_root_id)?;

        self.root_page_id.store(new_root_id, Ordering::Release);

        Ok(())
    }
}

fn read_child_id(page: &Page, slot: u16) -> SonicResult<PageId> {
    let payload = page.payload(slot)?;
    if payload.len() != CHILD_ID_WIDTH {
        return Err(SonicError::Corruption(format!(
            "interior node entry {slot} does not hold a child page identifier"
        )));
    }
    Ok(u64::from_le_bytes(payload.try_into().unwrap()))
}

fn insert_into_page(page: &mut Page, key: &[u8], value: &[u8]) -> SonicResult<()> {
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
