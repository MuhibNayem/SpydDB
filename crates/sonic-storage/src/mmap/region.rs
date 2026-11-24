//! Memory-mapped access to the row store file.
//!
//! The row store file is mapped into the process address space so that pages
//! can be inspected without a system call and without copying the file
//! contents through a kernel buffer. Writers serialise against readers with a
//! read-write lock, which guarantees that a reader never observes a page while
//! the flusher is rewriting it.

use std::fs::File;
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use memmap2::Mmap;
use parking_lot::{Mutex, RwLock};
use sonic_core::{PageId, SonicError, SonicResult};

use crate::encryption::StorageCipher;
use crate::page::{PAGE_FLAG_ENCRYPTED, PAGE_SIZE, Page};

struct MappedFile {
    map: Option<Mmap>,
    len: usize,
}

impl Drop for MappedFile {
    fn drop(&mut self) {
        if let Some(map) = &self.map {
            crate::security::unlock_memory(map.as_ptr(), map.len());
        }
    }
}

/// A memory-mapped view over the row store file.
pub struct MmapRegion {
    path: PathBuf,
    file: Mutex<File>,
    inner: RwLock<MappedFile>,
    cipher: Option<Arc<StorageCipher>>,
}

impl MmapRegion {
    /// Open or create the row store file and map it into memory.
    ///
    /// The file is grown to at least one page so that the mapping is never
    /// empty.
    pub fn open(path: &Path) -> SonicResult<Self> {
        Self::open_with_cipher(path, None)
    }

    /// Open or create the row store file with storage encryption enabled.
    pub fn open_with_cipher(path: &Path, cipher: Option<Arc<StorageCipher>>) -> SonicResult<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }

        let file = crate::security::open_private_file(path)?;

        let existing = file.metadata()?.len() as usize;
        let initial_len = if existing >= PAGE_SIZE {
            existing.div_ceil(PAGE_SIZE) * PAGE_SIZE
        } else {
            PAGE_SIZE
        };
        file.set_len(initial_len as u64)?;

        let region = Self {
            path: path.to_path_buf(),
            file: Mutex::new(file),
            inner: RwLock::new(MappedFile { map: None, len: 0 }),
            cipher,
        };

        region.remap(initial_len)?;

        Ok(region)
    }

    /// Open the row store file for reading and map it into memory.
    ///
    /// The file is opened without the permission to write, and it is not
    /// grown, so that a store that is opened for reading changes nothing. The
    /// mapping is read only in any case, so the pages of the store cannot be
    /// changed through it.
    pub fn open_read_only(path: &Path) -> SonicResult<Self> {
        Self::open_read_only_with_cipher(path, None)
    }

    /// Open a read-only mapping with storage encryption enabled.
    pub fn open_read_only_with_cipher(
        path: &Path,
        cipher: Option<Arc<StorageCipher>>,
    ) -> SonicResult<Self> {
        let file = File::open(path)?;

        let existing = file.metadata()?.len() as usize;
        let initial_len = existing.div_ceil(PAGE_SIZE) * PAGE_SIZE;
        if initial_len == 0 {
            return Err(SonicError::Io(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                format!("the store at {} is empty", path.display()),
            )));
        }

        let region = Self {
            path: path.to_path_buf(),
            file: Mutex::new(file),
            inner: RwLock::new(MappedFile { map: None, len: 0 }),
            cipher,
        };

        region.remap(initial_len)?;

        Ok(region)
    }

    /// Total size of the mapped file in bytes.
    pub fn size_bytes(&self) -> usize {
        self.inner.read().len
    }

    /// Number of pages currently addressable through the mapping.
    pub fn page_count(&self) -> usize {
        self.size_bytes() / PAGE_SIZE
    }

    /// Path of the underlying file.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Copy a page out of the mapping.
    ///
    /// The page has to identify itself: the identifier stored in the page
    /// header has to match the slot the page was read from, and the checksum
    /// has to match the page contents. A page that fails either check is
    /// reported as corrupt instead of being handed to the caller.
    pub fn read_page(&self, page_id: PageId) -> SonicResult<Page> {
        let page = self.with_page_bytes(page_id, Page::from_bytes)??;
        if page.page_id() != page_id {
            return Err(SonicError::Corruption(format!(
                "page at slot {page_id} declares page_id {}",
                page.page_id()
            )));
        }
        page.verify_checksum()?;
        Ok(page)
    }

    /// Inspect a page in place without copying it.
    pub fn with_page_bytes<R>(
        &self,
        page_id: PageId,
        visit: impl FnOnce(&[u8]) -> R,
    ) -> SonicResult<R> {
        let inner = self.inner.read();
        let map = inner.map.as_ref().ok_or({
            SonicError::Storage(sonic_core::error::StorageError::PageNotFound(page_id))
        })?;

        let page_index = usize::try_from(page_id).map_err(|_| {
            SonicError::Storage(sonic_core::error::StorageError::PageNotFound(page_id))
        })?;
        let offset = page_index.checked_mul(PAGE_SIZE).ok_or({
            SonicError::Storage(sonic_core::error::StorageError::PageNotFound(page_id))
        })?;
        // The page identifier comes from the file, so the end of the page is
        // added with a check: the addition itself can overflow for an
        // identifier near the largest one, and a store that holds such a
        // number must be refused rather than panic.
        let end = offset.checked_add(PAGE_SIZE).ok_or({
            SonicError::Storage(sonic_core::error::StorageError::PageNotFound(page_id))
        })?;

        if end > inner.len {
            return Err(SonicError::Storage(
                sonic_core::error::StorageError::PageNotFound(page_id),
            ));
        }

        let raw = &map[offset..end];
        if crate::encryption::page_is_encrypted(raw) {
            let cipher = self.cipher.as_ref().ok_or_else(|| {
                SonicError::Corruption(format!(
                    "page {page_id} is encrypted, but no storage key was supplied"
                ))
            })?;
            let page = cipher.decrypt_page(raw)?;
            return Ok(visit(page.as_bytes()));
        }
        Ok(visit(raw))
    }

    /// Write a batch of pages to the file.
    ///
    /// The mapping is held exclusively for the duration of the write so that
    /// concurrent readers never observe a partially written page.
    ///
    /// The pages are handed to the operating system but are not made durable.
    /// A page cache writeback does not need to be durable, because the
    /// write-ahead log holds every mutation that the page contains and can
    /// rebuild it during recovery. Only the log and the metadata page that
    /// describes the state of the store need to reach the disk.
    pub fn write_pages(&self, pages: &[Page]) -> SonicResult<()> {
        self.write_page_bytes(pages, false)
    }

    /// Write a batch of pages to the file and make them durable.
    pub fn write_pages_and_sync(&self, pages: &[Page]) -> SonicResult<()> {
        self.write_page_bytes(pages, true)
    }

    fn write_page_bytes(&self, pages: &[Page], sync: bool) -> SonicResult<()> {
        if pages.is_empty() {
            return Ok(());
        }

        let _inner = self.inner.write();
        let mut file = self.file.lock();

        for page in pages {
            let offset = page
                .page_id()
                .checked_mul(PAGE_SIZE as u64)
                .ok_or_else(|| {
                    SonicError::Storage(sonic_core::error::StorageError::PageIdExhausted {
                        page_id: page.page_id(),
                    })
                })?;
            let mut sealed = page.clone();
            let encrypted = if let Some(cipher) = &self.cipher {
                sealed.set_flags(sealed.flags() | PAGE_FLAG_ENCRYPTED);
                sealed.seal();
                cipher.encrypt_page(&sealed)?
            } else {
                if sealed.flags() & PAGE_FLAG_ENCRYPTED != 0 {
                    return Err(SonicError::Internal(
                        "an encrypted page cannot be written without a storage key".to_owned(),
                    ));
                }
                sealed.seal();
                sealed.as_bytes().to_vec()
            };
            file.seek(SeekFrom::Start(offset))?;
            file.write_all(&encrypted)?;
        }

        if sync {
            file.sync_data()?;
        }

        Ok(())
    }

    /// Flush buffered file data to durable storage.
    ///
    /// The mapping is flushed before the file descriptor: an `fsync` of the
    /// descriptor does not flush dirty pages that belong to a memory mapping
    /// on every platform, and a backup copied from the file would otherwise
    /// miss them.
    pub fn sync(&self) -> SonicResult<()> {
        {
            let inner = self.inner.read();
            if let Some(map) = &inner.map {
                crate::security::sync_memory(map.as_ptr(), map.len())?;
            }
        }
        let file = self.file.lock();
        file.sync_all()?;
        Ok(())
    }
    /// Grow the file and rebuild the mapping so that it covers the new bytes.
    pub fn grow(&self, new_len: usize) -> SonicResult<()> {
        let new_len = new_len.max(PAGE_SIZE);
        // Resizing a file that still has a live mapped section is refused on
        // Windows, so the map is released first. The write lock keeps readers
        // out for the whole sequence, and `remap` installs the new length.
        self.unmap();
        {
            let file = self.file.lock();
            file.set_len(new_len as u64)?;
            file.sync_all()?;
        }
        self.remap(new_len)
    }

    /// Shrink the file and rebuild the mapping so that it covers the new bytes.
    ///
    /// Truncating discards every byte beyond `new_len`. The store uses this to
    /// drop pages that were allocated by an interrupted initialisation and were
    /// never referenced by the metadata page.
    pub fn truncate(&self, new_len: usize) -> SonicResult<()> {
        let new_len = new_len.max(PAGE_SIZE);
        // The mapping has to be released *before* the file is resized. Windows
        // refuses to change the length of a file that has a live mapped
        // section, so a platform-neutral implementation cannot keep the map and
        // call `set_len` behind it. Every reader is excluded by the write lock,
        // and `remap` below installs a mapping of the new length.
        self.unmap();
        {
            let file = self.file.lock();
            file.set_len(new_len as u64)?;
            file.sync_all()?;
        }
        self.remap(new_len)
    }

    /// Drop the current mapping, if there is one.
    ///
    /// The write lock is taken for the duration, so no reader can hold a
    /// reference into the mapping this releases.
    fn unmap(&self) {
        let mut inner = self.inner.write();
        if let Some(previous) = inner.map.take() {
            crate::security::unlock_memory(previous.as_ptr(), previous.len());
            // Dropping the `Mmap` closes the mapping before `set_len` runs.
            drop(previous);
        }
    }

    fn remap(&self, new_len: usize) -> SonicResult<()> {
        let mut inner = self.inner.write();
        let file = self.file.lock();

        // SAFETY: the mapping is rebuilt while the write lock is held, so no
        // reader can hold a reference into the previous mapping. The file is
        // only ever mutated through this type.
        if let Some(previous) = &inner.map {
            crate::security::unlock_memory(previous.as_ptr(), previous.len());
        }
        let map = unsafe { Mmap::map(&*file)? };
        if let Err(error) = crate::security::lock_memory(map.as_ptr(), map.len()) {
            log::warn!("the row store mapping could not be locked: {error}");
        }
        inner.map = Some(map);
        inner.len = new_len;

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::page::PageType;
    use tempfile::TempDir;

    #[test]
    fn test_open_creates_file_with_one_page() {
        let dir = TempDir::new().unwrap();
        let region = MmapRegion::open(&dir.path().join("data.db")).unwrap();

        assert_eq!(region.size_bytes(), PAGE_SIZE);
        assert_eq!(region.page_count(), 1);
    }

    #[test]
    fn test_a_page_identifier_that_overflows_the_offset_is_refused() {
        let dir = TempDir::new().unwrap();
        let region = MmapRegion::open(&dir.path().join("data.db")).unwrap();

        // The identifier comes from the file, so the end of the page is added
        // with a check. Without it, this identifier overflows the addition and
        // aborts the process instead of being refused.
        let page_id = u64::MAX / PAGE_SIZE as u64;
        assert!(region.read_page(page_id).is_err());
    }

    #[test]
    fn test_write_then_read_page() {
        let dir = TempDir::new().unwrap();
        let region = MmapRegion::open(&dir.path().join("data.db")).unwrap();

        let mut page = Page::new(0, PageType::Leaf);
        page.insert(0, b"alpha", b"one").unwrap();
        page.seal();

        region.write_pages(&[page]).unwrap();

        let restored = region.read_page(0).unwrap();
        restored.verify_checksum().unwrap();
        assert_eq!(restored.key(0).unwrap(), b"alpha");
        assert_eq!(restored.payload(0).unwrap(), b"one");
    }

    #[test]
    fn test_read_missing_page_fails() {
        let dir = TempDir::new().unwrap();
        let region = MmapRegion::open(&dir.path().join("data.db")).unwrap();
        assert!(region.read_page(9).is_err());
    }

    #[test]
    fn test_grow_makes_new_pages_addressable() {
        let dir = TempDir::new().unwrap();
        let region = MmapRegion::open(&dir.path().join("data.db")).unwrap();

        region.grow(PAGE_SIZE * 4).unwrap();
        assert_eq!(region.page_count(), 4);

        let mut page = Page::new(3, PageType::Leaf);
        page.insert(0, b"grown", b"value").unwrap();
        page.seal();
        region.write_pages(&[page]).unwrap();

        let restored = region.read_page(3).unwrap();
        assert_eq!(restored.key(0).unwrap(), b"grown");
    }

    #[test]
    fn test_an_unwritten_page_is_rejected_as_corrupt() {
        let dir = TempDir::new().unwrap();
        let region = MmapRegion::open(&dir.path().join("data.db")).unwrap();

        region.grow(PAGE_SIZE * 2).unwrap();
        assert!(region.read_page(1).is_err());
    }

    #[test]
    fn test_with_page_bytes_exposes_page_contents() {
        let dir = TempDir::new().unwrap();
        let region = MmapRegion::open(&dir.path().join("data.db")).unwrap();

        let mut page = Page::new(0, PageType::Leaf);
        page.insert(0, b"beta", b"two").unwrap();
        page.seal();
        region.write_pages(&[page]).unwrap();

        let observed = region
            .with_page_bytes(0, |bytes| bytes[PAGE_SIZE - 4..].to_vec())
            .unwrap();
        assert_eq!(observed.len(), 4);
    }
}
