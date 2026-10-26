//! A staging area that makes the write of a page to the store recoverable.
//!
//! A page reaches the store with a single write of sixteen kilobytes. A power
//! loss during that write can leave the page half written, and a page whose
//! checksum does not match its contents cannot be interpreted: the tree cannot
//! descend past it, so the store cannot be opened at all. The write ahead log
//! does not help either, because it holds the records and not the pages, and
//! the pages that were flushed earlier are no longer in the log.
//!
//! The staging area removes the failure. Every page that is about to be
//! written is copied into the staging area first, and the staging area is made
//! durable before the page is written to the store. A page that a power loss
//! tore is therefore still available in its complete form, and the recovery
//! restores it before the log is replayed. This is the double write buffer of
//! InnoDB, and it is the reason an InnoDB database survives a power loss in
//! the middle of a flush.
//!
//! # Ordering
//!
//! The staging area is only useful when the copy it holds is newer than the
//! copy the store holds, and it is only needed when the store copy is torn.
//! Both properties follow from the order of the steps:
//!
//! 1. the pages are copied into the staging area and the staging area is made
//!    durable, so the copies survive a crash that happens from here on;
//! 2. the pages are written to the store, where a crash may tear them;
//! 3. the store is made durable;
//! 4. the staging area is emptied, because the store now holds the same pages.
//!
//! A crash between steps one and two leaves the store untouched, so there is
//! nothing to restore. A crash between steps two and three leaves torn pages
//! in the store and complete copies in the staging area. A crash after step
//! four leaves a staging area that is empty, so there is nothing to restore.
//!
//! A copy that is older than the copy the store holds is never restored. The
//! version that every page carries orders the two copies, and a staged copy
//! that does not carry a higher version than the stored one is discarded. That
//! rule keeps a staging area that was left behind by an earlier flush from
//! rolling newer pages back to an older state.

use std::collections::HashMap;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use parking_lot::Mutex;
use sonic_core::SonicResult;

use crate::mmap::MmapRegion;
use crate::page::{PAGE_SIZE, Page};

/// Name of the staging file inside the data directory.
pub const DOUBLE_WRITE_FILE_NAME: &str = "doublewrite.db";

/// The staging area of the store.
pub struct DoubleWriteBuffer {
    path: PathBuf,
    file: Mutex<File>,
}

impl DoubleWriteBuffer {
    /// Open the staging area, creating it when it does not exist.
    pub fn open(path: &Path) -> SonicResult<Self> {
        let file = crate::security::open_private_file(path)?;

        Ok(Self {
            path: path.to_path_buf(),
            file: Mutex::new(file),
        })
    }

    /// Path of the staging file.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Copy the pages that are about to be written into the staging area.
    ///
    /// The staging area holds the pages in the order they are given and each
    /// page is sealed, so that a staged page carries a checksum that describes
    /// its contents. A page that the staging write itself tore is detected by
    /// that checksum instead of being restored into the store.
    ///
    /// The pages are appended. The staging area is emptied when the store
    /// holds the same pages durably, and a batch that is staged in the
    /// meantime must not be able to drop the pages of the batch that came
    /// before it.
    pub fn stage(&self, pages: &[Page]) -> SonicResult<()> {
        let mut file = self.file.lock();
        file.seek(SeekFrom::End(0))?;

        for page in pages {
            let mut sealed = page.clone();
            sealed.seal();
            file.write_all(sealed.as_bytes())?;
        }

        Ok(())
    }

    /// Make the staged pages durable.
    pub fn sync(&self) -> SonicResult<()> {
        let file = self.file.lock();
        file.sync_all()?;
        Ok(())
    }

    /// Drop the staged pages.
    ///
    /// The staged copies are only redundant once the store holds the same
    /// pages durably. The truncation is made durable as well, so that a
    /// power loss cannot leave a stale copy behind that a later recovery would
    /// restore over a newer page.
    pub fn clear(&self) -> SonicResult<()> {
        let file = self.file.lock();
        file.set_len(0)?;
        file.sync_all()?;
        Ok(())
    }

    /// Number of bytes that the staging area currently holds.
    pub fn len(&self) -> SonicResult<u64> {
        Ok(self.file.lock().metadata()?.len())
    }

    /// Whether the staging area holds no pages.
    pub fn is_empty(&self) -> SonicResult<bool> {
        Ok(self.len()? == 0)
    }

    /// Restore the pages that the store lost, and report how many were
    /// restored.
    ///
    /// A staged page is restored when the store holds no readable copy of it,
    /// or when the copy in the store is older than the staged one. A staged
    /// page that is not newer than the stored one is discarded, because
    /// restoring it would roll the store back to an older state.
    ///
    /// A staged page that names a slot beyond the end of the store file is
    /// discarded as well: the store never allocated that slot, so the staged
    /// page cannot belong to it.
    pub fn repair(&self, region: &MmapRegion) -> SonicResult<usize> {
        let staged = self.read_staged_pages(region.page_count() as u64)?;

        if staged.is_empty() {
            return Ok(0);
        }

        let mut restored = Vec::new();

        for page in staged {
            if page.page_id() as usize >= region.page_count() {
                continue;
            }

            match region.read_page(page.page_id()) {
                Ok(stored) if stored.version() >= page.version() => continue,
                _ => restored.push(page),
            }
        }

        if restored.is_empty() {
            return Ok(0);
        }

        region.write_pages(&restored)?;
        Ok(restored.len())
    }

    /// Read the staged pages, keeping the newest copy of every page.
    ///
    /// A block that does not describe a page, or whose checksum does not match
    /// its contents, is skipped: it is a copy that the staging write itself
    /// tore, and it cannot be restored.
    ///
    /// A page that names a slot beyond the end of the store is skipped as
    /// well, because the store never allocated that slot and the page can
    /// therefore never be restored. The skip happens while the file is read
    /// rather than afterwards, so that a staging area that was replaced with
    /// a file of a size that the store cannot justify does not have to be held
    /// in memory before it is discarded.
    fn read_staged_pages(&self, page_limit: u64) -> SonicResult<Vec<Page>> {
        let mut file = self.file.lock();
        let length = file.metadata()?.len();

        if length == 0 {
            return Ok(Vec::new());
        }

        file.seek(SeekFrom::Start(0))?;

        let mut buffer = vec![0u8; PAGE_SIZE];
        let mut staged: HashMap<u64, Page> = HashMap::new();
        let mut offset = 0u64;

        while offset + PAGE_SIZE as u64 <= length {
            file.read_exact(&mut buffer)?;

            if let Ok(page) = Page::from_bytes(&buffer)
                && page.verify_checksum().is_ok()
                && page.page_id() < page_limit
            {
                let replace = staged
                    .get(&page.page_id())
                    .is_none_or(|held| held.version() < page.version());
                if replace {
                    staged.insert(page.page_id(), page);
                }
            }

            offset += PAGE_SIZE as u64;
        }

        Ok(staged.into_values().collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::page::PageType;
    use tempfile::TempDir;

    fn page(id: u64, key: &[u8]) -> Page {
        let mut page = Page::new(id, PageType::Leaf);
        page.insert(0, key, b"value").unwrap();
        page.bump_version();
        page
    }

    /// Open a store file that holds `pages` addressable slots.
    ///
    /// A store only ever restores a page that it allocated, and an allocated
    /// page always has a slot in the file, so the tests have to give the file
    /// the room that the staged pages refer to.
    fn region_with(path: &Path, pages: usize) -> MmapRegion {
        let region = MmapRegion::open(path).unwrap();
        region.grow(PAGE_SIZE * pages).unwrap();
        region
    }

    #[test]
    fn test_a_staged_page_is_restored_after_the_store_lost_it() {
        let dir = TempDir::new().unwrap();
        let region = region_with(&dir.path().join("data.db"), 4);
        let buffer = DoubleWriteBuffer::open(&dir.path().join(DOUBLE_WRITE_FILE_NAME)).unwrap();

        buffer.stage(&[page(3, b"key")]).unwrap();
        buffer.sync().unwrap();

        assert_eq!(buffer.repair(&region).unwrap(), 1);
        assert_eq!(region.read_page(3).unwrap().key(0).unwrap(), b"key");
    }

    #[test]
    fn test_an_empty_staging_area_restores_nothing() {
        let dir = TempDir::new().unwrap();
        let region = MmapRegion::open(&dir.path().join("data.db")).unwrap();
        let buffer = DoubleWriteBuffer::open(&dir.path().join(DOUBLE_WRITE_FILE_NAME)).unwrap();

        assert_eq!(buffer.repair(&region).unwrap(), 0);
    }

    #[test]
    fn test_a_cleared_staging_area_restores_nothing() {
        let dir = TempDir::new().unwrap();
        let region = MmapRegion::open(&dir.path().join("data.db")).unwrap();
        let buffer = DoubleWriteBuffer::open(&dir.path().join(DOUBLE_WRITE_FILE_NAME)).unwrap();

        buffer.stage(&[page(3, b"key")]).unwrap();
        buffer.sync().unwrap();
        buffer.clear().unwrap();

        assert_eq!(buffer.repair(&region).unwrap(), 0);
    }

    #[test]
    fn test_a_staged_page_that_was_torn_is_not_restored() {
        let dir = TempDir::new().unwrap();
        let region = MmapRegion::open(&dir.path().join("data.db")).unwrap();
        let path = dir.path().join(DOUBLE_WRITE_FILE_NAME);
        let buffer = DoubleWriteBuffer::open(&path).unwrap();

        buffer.stage(&[page(3, b"key")]).unwrap();
        buffer.sync().unwrap();
        drop(buffer);

        let mut bytes = std::fs::read(&path).unwrap();
        bytes[100] ^= 0xFF;
        std::fs::write(&path, &bytes).unwrap();

        let buffer = DoubleWriteBuffer::open(&path).unwrap();
        assert_eq!(buffer.repair(&region).unwrap(), 0);
    }

    #[test]
    fn test_a_torn_page_in_the_store_is_repaired_from_the_staging_area() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("data.db");
        let region = region_with(&path, 4);
        let buffer = DoubleWriteBuffer::open(&dir.path().join(DOUBLE_WRITE_FILE_NAME)).unwrap();

        buffer.stage(&[page(3, b"key")]).unwrap();
        buffer.sync().unwrap();
        buffer.repair(&region).unwrap();

        let mut bytes = std::fs::read(&path).unwrap();
        bytes[3 * PAGE_SIZE + 100] ^= 0xFF;
        std::fs::write(&path, &bytes).unwrap();

        let reopened = MmapRegion::open(&path).unwrap();
        assert!(reopened.read_page(3).is_err());

        let buffer = DoubleWriteBuffer::open(&dir.path().join(DOUBLE_WRITE_FILE_NAME)).unwrap();
        assert_eq!(buffer.repair(&reopened).unwrap(), 1);
        assert_eq!(reopened.read_page(3).unwrap().key(0).unwrap(), b"key");
    }

    #[test]
    fn test_a_staged_page_that_is_older_than_the_stored_one_is_not_restored() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("data.db");
        let region = region_with(&path, 4);

        let mut newer = page(1, b"new");
        newer.set_version(9);
        region.write_pages(&[newer]).unwrap();

        let mut older = page(1, b"old");
        older.set_version(3);
        let buffer = DoubleWriteBuffer::open(&dir.path().join(DOUBLE_WRITE_FILE_NAME)).unwrap();
        buffer.stage(&[older]).unwrap();
        buffer.sync().unwrap();

        // The store already holds the newer copy, so the staged copy must not
        // roll it back.
        assert_eq!(buffer.repair(&region).unwrap(), 0);
        assert_eq!(region.read_page(1).unwrap().key(0).unwrap(), b"new");
    }

    #[test]
    fn test_a_staged_page_that_is_newer_than_the_stored_one_is_restored() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("data.db");
        let region = region_with(&path, 4);

        let mut older = page(1, b"old");
        older.set_version(3);
        region.write_pages(&[older]).unwrap();

        let mut newer = page(1, b"new");
        newer.set_version(9);
        let buffer = DoubleWriteBuffer::open(&dir.path().join(DOUBLE_WRITE_FILE_NAME)).unwrap();
        buffer.stage(&[newer]).unwrap();
        buffer.sync().unwrap();

        assert_eq!(buffer.repair(&region).unwrap(), 1);
        assert_eq!(region.read_page(1).unwrap().key(0).unwrap(), b"new");
    }

    #[test]
    fn test_a_staged_page_for_a_slot_the_store_never_allocated_is_discarded() {
        let dir = TempDir::new().unwrap();
        let region = MmapRegion::open(&dir.path().join("data.db")).unwrap();
        let buffer = DoubleWriteBuffer::open(&dir.path().join(DOUBLE_WRITE_FILE_NAME)).unwrap();

        buffer.stage(&[page(9, b"key")]).unwrap();
        buffer.sync().unwrap();

        assert_eq!(buffer.repair(&region).unwrap(), 0);
        assert_eq!(region.page_count(), 1);
    }

    #[test]
    fn test_the_newest_copy_of_a_page_wins_when_the_staging_area_holds_several() {
        let dir = TempDir::new().unwrap();
        let region = region_with(&dir.path().join("data.db"), 4);
        let buffer = DoubleWriteBuffer::open(&dir.path().join(DOUBLE_WRITE_FILE_NAME)).unwrap();

        let mut older = page(1, b"old");
        older.set_version(3);
        let mut newer = page(1, b"new");
        newer.set_version(9);

        buffer.stage(&[older, newer]).unwrap();
        buffer.sync().unwrap();

        assert_eq!(buffer.repair(&region).unwrap(), 1);
        assert_eq!(region.read_page(1).unwrap().key(0).unwrap(), b"new");
    }

    #[test]
    fn test_a_partially_written_block_is_ignored() {
        let dir = TempDir::new().unwrap();
        let region = region_with(&dir.path().join("data.db"), 4);
        let path = dir.path().join(DOUBLE_WRITE_FILE_NAME);
        let buffer = DoubleWriteBuffer::open(&path).unwrap();

        buffer.stage(&[page(1, b"key")]).unwrap();
        buffer.sync().unwrap();
        drop(buffer);

        let mut bytes = std::fs::read(&path).unwrap();
        bytes.truncate(PAGE_SIZE + 100);
        std::fs::write(&path, &bytes).unwrap();

        let buffer = DoubleWriteBuffer::open(&path).unwrap();
        assert_eq!(buffer.repair(&region).unwrap(), 1);
        assert_eq!(region.read_page(1).unwrap().key(0).unwrap(), b"key");
    }
}
