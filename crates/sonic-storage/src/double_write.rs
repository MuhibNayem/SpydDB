//! The staging area: the only path by which a page reaches the store.
//!
//! The store file is changed only by a checkpoint that has been committed in
//! full. Between two checkpoints the store holds exactly the state of the last
//! one, and the write-ahead log describes every change since. That is the
//! invariant that makes recovery correct.
//!
//! # Why the store must not change between checkpoints
//!
//! A change to the B+ tree can touch several pages at once: a split rewrites
//! the leaf, fills a new sibling, and adds a separator to the parent. The log
//! records the key that was written, not the pages that changed, so recovery
//! can only redo the records behind the last checkpoint. A store that received
//! one page of a split but not the others would lose the keys that the split
//! moved, because those keys came from before the checkpoint and no record
//! behind it brings them back. A page that the buffer pool evicts is therefore
//! written here and not to the store, and it is read back from here.
//!
//! # Checkpoints
//!
//! A checkpoint writes every page that changed since the last one, together
//! with the metadata page, into the staging area. It then appends a commit
//! footer, which carries a digest of the checksum of every staged page, and
//! makes the staging area durable with a single synchronisation. Only then are
//! the pages copied into the store. The store is made durable and the staging
//! area is emptied.
//!
//! # Recovery
//!
//! A staging area with a commit footer whose digest matches every staged page
//! holds a whole checkpoint, and recovery copies it into the store again. That
//! repairs a store page that a power loss tore while the checkpoint was being
//! copied, and it is harmless when the copy had already completed. A staging
//! area without a valid footer holds a checkpoint that never committed, or
//! pages that were evicted after the last checkpoint. The store never saw any
//! of them, so they are discarded and the log is replayed from the checkpoint
//! that the store holds.
//!
//! One synchronisation suffices for the commit, because the footer only
//! verifies when every staged page reached the disk with the content that the
//! digest describes. A crash that lets the footer reach the disk before a page
//! leaves a digest that does not match, and the checkpoint counts as never
//! committed. That is safe, because the store is not touched before the
//! synchronisation returns.

use std::collections::HashMap;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use parking_lot::{RwLock, RwLockUpgradableReadGuard, RwLockWriteGuard};
use sonic_core::{PageId, SonicError, SonicResult};

use crate::encryption::StorageCipher;
use crate::mmap::MmapRegion;
use crate::page::{PAGE_FLAG_ENCRYPTED, PAGE_SIZE, Page};

/// Name of the staging file inside the data directory.
pub const DOUBLE_WRITE_FILE_NAME: &str = "doublewrite.db";

/// Magic bytes that open the commit footer.
const COMMIT_MAGIC: [u8; 8] = *b"SNDWCMT1";

/// Size of the commit footer that follows the staged pages.
///
/// The footer holds the magic, the number of staged pages, the digest of their
/// checksums, and a checksum of the footer itself.
pub const COMMIT_FOOTER_SIZE: usize = 32;

/// Number of staged pages that a checkpoint copies into the store at once.
///
/// The pages are read back from the staging area in batches, so that copying
/// a large checkpoint does not hold every page of it in memory.
const APPLY_BATCH_PAGES: usize = 256;

/// What recovery found in the staging area.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StagingRecovery {
    /// Number of pages of a committed checkpoint that were copied into the
    /// store because the store did not hold them intact.
    pub restored_pages: usize,

    /// Number of staged pages that were discarded because no checkpoint had
    /// committed them. The store never held them, so nothing was lost.
    pub discarded_pages: u64,
}

struct Staging {
    file: File,
    cipher: Option<Arc<StorageCipher>>,

    /// The slot and the version of the copy of every staged page.
    index: HashMap<PageId, (u64, u64)>,

    /// The checksum of the page held by every slot, in slot order.
    checksums: Vec<u32>,

    /// Whether the file is known to hold nothing but the slots of the index.
    ///
    /// A staging area that was left behind by a crash has to be recovered
    /// before a page is staged into it, or the new pages would be mixed with
    /// the remains of the old ones.
    ready: bool,
}

impl Staging {
    fn slot_count(&self) -> u64 {
        self.checksums.len() as u64
    }

    fn stage(&mut self, pages: &[Page]) -> SonicResult<()> {
        if !self.ready {
            return Err(SonicError::Internal(
                "the staging area has to be recovered before a page is staged".to_owned(),
            ));
        }

        for page in pages {
            let mut sealed = page.clone();
            if self.cipher.is_some() {
                sealed.set_flags(sealed.flags() | PAGE_FLAG_ENCRYPTED);
            }
            sealed.seal();
            let page_id = sealed.page_id();
            let version = sealed.version();

            let slot = match self.index.get(&page_id) {
                // Every copy of a page that reaches the staging area is at
                // least as new as the one it holds: the pool writes a page
                // back with its newest copy, and the version of a page only
                // grows. A copy that is older would replace newer content with
                // older content, and dropping it would lose the newer content
                // of the caller instead, so either way a write is lost. It is
                // reported as the defect that it is.
                Some(&(_, staged)) if version < staged => {
                    return Err(SonicError::Internal(format!(
                        "page {page_id} was staged at version {version}, below the staged version {staged}"
                    )));
                }
                Some(&(slot, _)) => slot,
                None => self.slot_count(),
            };

            let bytes = match &self.cipher {
                Some(cipher) => cipher.encrypt_page(&sealed)?,
                None => sealed.as_bytes().to_vec(),
            };
            write_at(&self.file, &bytes, slot * PAGE_SIZE as u64)?;

            let checksum = sealed.compute_checksum();
            if slot == self.slot_count() {
                self.checksums.push(checksum);
            } else {
                self.checksums[slot as usize] = checksum;
            }
            self.index.insert(page_id, (slot, version));
        }

        Ok(())
    }

    /// Append the commit footer. The commit is durable once the file is
    /// synchronised.
    fn write_footer(&mut self) -> SonicResult<()> {
        let footer = encode_footer(self.slot_count(), digest(&self.checksums));
        write_at(&self.file, &footer, self.slot_count() * PAGE_SIZE as u64)
    }

    fn read_slot(&self, slot: u64) -> SonicResult<Page> {
        let mut buffer = vec![0u8; PAGE_SIZE];
        read_at(&self.file, &mut buffer, slot * PAGE_SIZE as u64)?;
        let page = if crate::encryption::page_is_encrypted(&buffer) {
            let cipher = self.cipher.as_ref().ok_or_else(|| {
                SonicError::Corruption(
                    "a staged page is encrypted, but no storage key was supplied".to_owned(),
                )
            })?;
            cipher.decrypt_page(&buffer)?
        } else {
            Page::from_bytes(&buffer)?
        };
        page.verify_checksum()?;
        Ok(page)
    }

    /// Empty the staging area without making the emptying durable.
    ///
    /// That is only correct once the store holds every staged page durably.
    /// A crash that loses the emptying then leaves either the committed
    /// checkpoint, which recovery copies into the store again without
    /// changing it, or a commit whose pages were overwritten by later ones,
    /// which no longer verifies and is discarded.
    fn reset(&mut self) -> SonicResult<()> {
        self.file.set_len(0)?;
        self.index.clear();
        self.checksums.clear();
        self.ready = true;
        Ok(())
    }

    fn clear(&mut self) -> SonicResult<()> {
        self.reset()?;
        self.file.sync_all()?;
        Ok(())
    }
}

/// The staging area of the store.
pub struct DoubleWriteBuffer {
    path: PathBuf,
    state: RwLock<Staging>,
}

impl DoubleWriteBuffer {
    /// Open the staging area, creating it when it does not exist.
    ///
    /// A staging area that holds pages has to be recovered with
    /// [`DoubleWriteBuffer::repair`] before a page can be staged into it.
    pub fn open(path: &Path) -> SonicResult<Self> {
        Self::open_with_cipher(path, None)
    }

    /// Open the staging area with storage encryption enabled.
    pub fn open_with_cipher(path: &Path, cipher: Option<Arc<StorageCipher>>) -> SonicResult<Self> {
        let file = crate::security::open_private_file(path)?;
        let ready = file.metadata()?.len() == 0;

        Ok(Self {
            path: path.to_path_buf(),
            state: RwLock::new(Staging {
                file,
                cipher,
                index: HashMap::new(),
                checksums: Vec::new(),
                ready,
            }),
        })
    }

    /// Path of the staging file.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Stage pages without committing them.
    ///
    /// The pages are not durable, and they do not have to be: a page that is
    /// staged without a checkpoint is discarded by recovery, because the store
    /// never saw it. A page that is staged again replaces its older copy.
    pub fn stage(&self, pages: &[Page]) -> SonicResult<()> {
        self.state.write().stage(pages)
    }

    /// Commit the pages that are staged.
    ///
    /// The commit is durable when the call returns. The pages are not copied
    /// into the store; [`DoubleWriteBuffer::repair`] does that, and so does a
    /// [`DoubleWriteBuffer::checkpoint`].
    pub fn commit(&self) -> SonicResult<()> {
        let mut state = self.state.write();
        state.write_footer()?;
        state.file.sync_all()?;
        Ok(())
    }

    /// The staged copy of a page, when the staging area holds one.
    pub fn read_page(&self, page_id: PageId) -> SonicResult<Option<Page>> {
        let state = self.state.read();
        match state.index.get(&page_id) {
            Some(&(slot, _)) => state.read_slot(slot).map(Some),
            None => Ok(None),
        }
    }

    /// Stage `pages`, commit every staged page, and copy them into the store.
    ///
    /// The store is durable and the staging area is empty when the call
    /// returns. Pages can be read from the staging area while the commit is
    /// synchronised and while the pages are copied, because neither changes
    /// the staged pages. Staging a page has to wait: a page staged behind the
    /// footer would break the commit, and a page staged between the copy and
    /// the emptying of the staging area would be lost.
    pub fn checkpoint(&self, region: &MmapRegion, pages: &[Page]) -> SonicResult<()> {
        let mut state = self.state.write();
        state.stage(pages)?;
        state.write_footer()?;

        let state = RwLockWriteGuard::downgrade_to_upgradable(state);
        state.file.sync_all()?;

        let slots = state.slot_count();
        let mut slot = 0u64;
        while slot < slots {
            let end = (slot + APPLY_BATCH_PAGES as u64).min(slots);
            let batch = (slot..end)
                .map(|index| state.read_slot(index))
                .collect::<SonicResult<Vec<_>>>()?;
            region.write_pages(&batch)?;
            slot = end;
        }
        region.sync()?;

        log::debug!(
            "checkpointed {} pages into the store at {}",
            slots,
            region.path().display()
        );

        let mut state = RwLockUpgradableReadGuard::upgrade(state);
        state.reset()
    }

    /// Recover the staging area after the store was opened.
    ///
    /// A committed checkpoint is copied into the store again, and anything
    /// else is discarded. A staged page is copied only when the store does
    /// not hold an intact copy that is at least as new, so that a staging
    /// area cannot roll the store back. A page that names a slot beyond the
    /// end of the store is never copied, because the store never allocated
    /// that slot.
    ///
    /// A committed checkpoint whose pages fail their own checksums after the
    /// digest matched cannot be produced by a crash, and it is reported as
    /// corruption instead of being discarded.
    pub fn repair(&self, region: &MmapRegion) -> SonicResult<StagingRecovery> {
        let mut state = self.state.write();
        let length = state.file.metadata()?.len();

        if length == 0 {
            state.ready = true;
            return Ok(StagingRecovery::default());
        }

        let Some(slots) = committed_slot_count(&state, length)? else {
            let discarded = length / PAGE_SIZE as u64;
            state.clear()?;
            return Ok(StagingRecovery {
                restored_pages: 0,
                discarded_pages: discarded,
            });
        };

        let page_limit = region.page_count() as u64;
        let mut restored = 0usize;
        let mut slot = 0u64;
        while slot < slots {
            let end = (slot + APPLY_BATCH_PAGES as u64).min(slots);
            let mut batch = Vec::new();
            for index in slot..end {
                let page = state.read_slot(index)?;
                if page.page_id() >= page_limit {
                    continue;
                }
                match region.read_page(page.page_id()) {
                    Ok(stored) if stored.version() >= page.version() => {}
                    _ => batch.push(page),
                }
            }
            restored += batch.len();
            region.write_pages(&batch)?;
            slot = end;
        }

        if restored > 0 {
            region.sync()?;
        }
        state.clear()?;

        Ok(StagingRecovery {
            restored_pages: restored,
            discarded_pages: 0,
        })
    }

    /// Drop every staged page.
    pub fn clear(&self) -> SonicResult<()> {
        self.state.write().clear()
    }

    /// Number of bytes that the staging area currently holds.
    pub fn len(&self) -> SonicResult<u64> {
        Ok(self.state.read().file.metadata()?.len())
    }

    /// Whether the staging area holds no pages.
    pub fn is_empty(&self) -> SonicResult<bool> {
        Ok(self.len()? == 0)
    }
}

/// The number of pages of a committed checkpoint, or `None` when the staging
/// area does not hold one.
///
/// A checkpoint is committed when the file ends with a footer that verifies,
/// the length of the file matches the number of pages that the footer names,
/// and the digest of the checksums of those pages matches the footer. A page
/// that fails its own checksum cannot match the digest, so a staging area
/// whose pages were torn before the commit reached the disk is reported as
/// uncommitted.
fn committed_slot_count(state: &Staging, length: u64) -> SonicResult<Option<u64>> {
    Ok(
        committed_checkpoint(&state.file, length, state.cipher.as_deref())?
            .map(|checkpoint| checkpoint.slots),
    )
}

/// A committed checkpoint, read from a staging area.
pub struct StagedCheckpoint {
    file: File,

    /// The slot of every page of the checkpoint.
    slots: HashMap<PageId, u64>,

    /// Number of pages of the checkpoint.
    count: u64,

    /// Storage key used to decrypt the staged pages.
    cipher: Option<Arc<StorageCipher>>,
}

impl StagedCheckpoint {
    /// Open the staging area at `path` and read the checkpoint it holds.
    ///
    /// The staging area is opened for reading only, so that a store that is
    /// opened for reading never changes it. The checkpoint is verified in full
    /// before it is returned: the footer has to match, the length of the file
    /// has to match the number of pages that the footer names, every page has
    /// to pass its own checksum, and the digest of those checksums has to
    /// match the footer. A staging area that holds no committed checkpoint
    /// yields nothing, and the store file is then the newest image of the
    /// store.
    pub fn open(path: &Path) -> SonicResult<Option<Self>> {
        Self::open_with_cipher(path, None)
    }

    /// Read a committed checkpoint with storage encryption enabled.
    pub fn open_with_cipher(
        path: &Path,
        cipher: Option<Arc<StorageCipher>>,
    ) -> SonicResult<Option<Self>> {
        if !path.exists() {
            return Ok(None);
        }

        let file = File::open(path)?;
        let length = file.metadata()?.len();
        if length == 0 {
            return Ok(None);
        }

        let Some(checkpoint) = committed_checkpoint(&file, length, cipher.as_deref())? else {
            return Ok(None);
        };

        Ok(Some(Self {
            file,
            slots: checkpoint.pages,
            count: checkpoint.slots,
            cipher,
        }))
    }

    /// The page, when the checkpoint holds it.
    pub fn page(&self, page_id: PageId) -> SonicResult<Option<Page>> {
        let Some(&slot) = self.slots.get(&page_id) else {
            return Ok(None);
        };

        let mut buffer = vec![0u8; PAGE_SIZE];
        read_at(&self.file, &mut buffer, slot * PAGE_SIZE as u64)?;
        let page = if crate::encryption::page_is_encrypted(&buffer) {
            let cipher = self.cipher.as_ref().ok_or_else(|| {
                SonicError::Corruption(
                    "a staged checkpoint is encrypted, but no storage key was supplied".to_owned(),
                )
            })?;
            cipher.decrypt_page(&buffer)?
        } else {
            Page::from_bytes(&buffer)?
        };
        page.verify_checksum()?;
        Ok(Some(page))
    }

    /// Number of pages of the checkpoint.
    pub fn len(&self) -> u64 {
        self.count
    }

    /// Number of pages of the checkpoint that the store has not allocated.
    ///
    /// A checkpoint that added pages to the store names page identifiers that
    /// the store file does not reach yet, so the store file is shorter than
    /// the image that the checkpoint describes.
    pub fn pages_beyond(&self, allocated: u64) -> u64 {
        self.slots
            .keys()
            .filter(|page_id| **page_id >= allocated)
            .count() as u64
    }

    /// Whether the checkpoint holds no page.
    pub fn is_empty(&self) -> bool {
        self.count == 0
    }
}

/// A committed checkpoint, read from a staging area.
struct CommittedCheckpoint {
    /// Number of pages of the checkpoint.
    slots: u64,

    /// The slot of every page of the checkpoint.
    pages: HashMap<PageId, u64>,
}

/// Read and verify the committed checkpoint that a staging area holds.
///
/// The verification is the same as the one that recovery performs: the footer
/// has to match, the length of the file has to match the number of pages that
/// the footer names, every page has to pass its own checksum, and the digest
/// of those checksums has to match the footer. A checkpoint that fails any of
/// these is not committed, and the store file is the image of the store.
fn committed_checkpoint(
    file: &File,
    length: u64,
    cipher: Option<&StorageCipher>,
) -> SonicResult<Option<CommittedCheckpoint>> {
    if length < COMMIT_FOOTER_SIZE as u64 {
        return Ok(None);
    }

    let mut footer = [0u8; COMMIT_FOOTER_SIZE];
    read_at(file, &mut footer, length - COMMIT_FOOTER_SIZE as u64)?;
    let Some((slots, expected_digest)) = decode_footer(&footer) else {
        return Ok(None);
    };

    let expected_length = slots
        .checked_mul(PAGE_SIZE as u64)
        .and_then(|bytes| bytes.checked_add(COMMIT_FOOTER_SIZE as u64));
    if expected_length != Some(length) {
        return Ok(None);
    }

    let mut checksums = Vec::with_capacity(slots.min(1 << 20) as usize);
    let mut pages = HashMap::with_capacity(slots.min(1 << 20) as usize);
    let mut buffer = vec![0u8; PAGE_SIZE];
    for slot in 0..slots {
        read_at(file, &mut buffer, slot * PAGE_SIZE as u64)?;
        let page = if crate::encryption::page_is_encrypted(&buffer) {
            match cipher {
                Some(cipher) => cipher.decrypt_page(&buffer),
                None => return Ok(None),
            }
        } else {
            Page::from_bytes(&buffer)
        };
        match page {
            Ok(page) if page.verify_checksum().is_ok() => {
                checksums.push(page.compute_checksum());
                pages.insert(page.page_id(), slot);
            }
            _ => return Ok(None),
        }
    }

    if digest(&checksums) != expected_digest {
        return Ok(None);
    }

    Ok(Some(CommittedCheckpoint { slots, pages }))
}

/// The digest of the checksums of the staged pages, in slot order.
fn digest(checksums: &[u32]) -> u32 {
    checksums.iter().fold(0u32, |digest, checksum| {
        crc32c::crc32c_append(digest, &checksum.to_le_bytes())
    })
}

fn encode_footer(slots: u64, digest: u32) -> [u8; COMMIT_FOOTER_SIZE] {
    let mut footer = [0u8; COMMIT_FOOTER_SIZE];
    footer[0..8].copy_from_slice(&COMMIT_MAGIC);
    footer[8..16].copy_from_slice(&slots.to_le_bytes());
    footer[16..20].copy_from_slice(&digest.to_le_bytes());
    let checksum = crc32c::crc32c(&footer[0..20]);
    footer[20..24].copy_from_slice(&checksum.to_le_bytes());
    footer
}

fn decode_footer(footer: &[u8; COMMIT_FOOTER_SIZE]) -> Option<(u64, u32)> {
    if footer[0..8] != COMMIT_MAGIC {
        return None;
    }
    let stored = u32::from_le_bytes(footer[20..24].try_into().ok()?);
    if crc32c::crc32c(&footer[0..20]) != stored {
        return None;
    }
    let slots = u64::from_le_bytes(footer[8..16].try_into().ok()?);
    let digest = u32::from_le_bytes(footer[16..20].try_into().ok()?);
    Some((slots, digest))
}

#[cfg(unix)]
fn write_at(file: &File, bytes: &[u8], offset: u64) -> SonicResult<()> {
    use std::os::unix::fs::FileExt;
    file.write_all_at(bytes, offset)?;
    Ok(())
}

#[cfg(unix)]
fn read_at(file: &File, buffer: &mut [u8], offset: u64) -> SonicResult<()> {
    use std::os::unix::fs::FileExt;
    file.read_exact_at(buffer, offset)?;
    Ok(())
}

#[cfg(windows)]
fn write_at(file: &File, bytes: &[u8], offset: u64) -> SonicResult<()> {
    use std::os::windows::fs::FileExt;
    let mut written = 0usize;
    while written < bytes.len() {
        written += file.seek_write(&bytes[written..], offset + written as u64)?;
    }
    Ok(())
}

#[cfg(windows)]
fn read_at(file: &File, buffer: &mut [u8], offset: u64) -> SonicResult<()> {
    use std::os::windows::fs::FileExt;
    let mut read = 0usize;
    while read < buffer.len() {
        match file.seek_read(&mut buffer[read..], offset + read as u64)? {
            0 => return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof).into()),
            count => read += count,
        }
    }
    Ok(())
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

    fn buffer_in(dir: &TempDir) -> DoubleWriteBuffer {
        DoubleWriteBuffer::open(&dir.path().join(DOUBLE_WRITE_FILE_NAME)).unwrap()
    }

    #[test]
    fn test_a_committed_page_is_restored_after_the_store_lost_it() {
        let dir = TempDir::new().unwrap();
        let region = region_with(&dir.path().join("data.db"), 4);
        let buffer = buffer_in(&dir);

        buffer.stage(&[page(3, b"key")]).unwrap();
        buffer.commit().unwrap();

        assert_eq!(buffer.repair(&region).unwrap().restored_pages, 1);
        assert_eq!(region.read_page(3).unwrap().key(0).unwrap(), b"key");
        assert!(buffer.is_empty().unwrap());
    }

    #[test]
    fn test_pages_that_were_never_committed_are_discarded() {
        let dir = TempDir::new().unwrap();
        let region = region_with(&dir.path().join("data.db"), 4);
        let buffer = buffer_in(&dir);

        buffer.stage(&[page(1, b"a"), page(2, b"b")]).unwrap();
        drop(buffer);

        let buffer = buffer_in(&dir);
        let recovery = buffer.repair(&region).unwrap();
        assert_eq!(recovery.restored_pages, 0);
        assert_eq!(recovery.discarded_pages, 2);
        assert!(
            region.read_page(1).is_err(),
            "an uncommitted page reached the store"
        );
        assert!(buffer.is_empty().unwrap());
    }

    #[test]
    fn test_a_staging_area_must_be_recovered_before_it_is_used() {
        let dir = TempDir::new().unwrap();
        let buffer = buffer_in(&dir);
        buffer.stage(&[page(1, b"a")]).unwrap();
        drop(buffer);

        let buffer = buffer_in(&dir);
        assert!(buffer.stage(&[page(2, b"b")]).is_err());
    }

    #[test]
    fn test_an_empty_staging_area_restores_nothing() {
        let dir = TempDir::new().unwrap();
        let region = MmapRegion::open(&dir.path().join("data.db")).unwrap();
        let buffer = buffer_in(&dir);

        assert_eq!(buffer.repair(&region).unwrap(), StagingRecovery::default());
    }

    #[test]
    fn test_a_cleared_staging_area_restores_nothing() {
        let dir = TempDir::new().unwrap();
        let region = MmapRegion::open(&dir.path().join("data.db")).unwrap();
        let buffer = buffer_in(&dir);

        buffer.stage(&[page(3, b"key")]).unwrap();
        buffer.commit().unwrap();
        buffer.clear().unwrap();

        assert_eq!(buffer.repair(&region).unwrap().restored_pages, 0);
    }

    #[test]
    fn test_a_commit_whose_page_was_torn_counts_as_never_committed() {
        let dir = TempDir::new().unwrap();
        let region = region_with(&dir.path().join("data.db"), 4);
        let path = dir.path().join(DOUBLE_WRITE_FILE_NAME);
        let buffer = DoubleWriteBuffer::open(&path).unwrap();

        buffer.stage(&[page(1, b"a"), page(3, b"key")]).unwrap();
        buffer.commit().unwrap();
        drop(buffer);

        // The footer reached the disk, a page did not: the commit never
        // completed, and the store was never touched.
        let mut bytes = std::fs::read(&path).unwrap();
        bytes[PAGE_SIZE + 100] ^= 0xFF;
        std::fs::write(&path, &bytes).unwrap();

        let buffer = DoubleWriteBuffer::open(&path).unwrap();
        let recovery = buffer.repair(&region).unwrap();
        assert_eq!(recovery.restored_pages, 0);
        assert!(
            region.read_page(1).is_err(),
            "half a checkpoint reached the store"
        );
    }

    #[test]
    fn test_a_torn_footer_counts_as_never_committed() {
        let dir = TempDir::new().unwrap();
        let region = region_with(&dir.path().join("data.db"), 4);
        let path = dir.path().join(DOUBLE_WRITE_FILE_NAME);
        let buffer = DoubleWriteBuffer::open(&path).unwrap();

        buffer.stage(&[page(3, b"key")]).unwrap();
        buffer.commit().unwrap();
        drop(buffer);

        let mut bytes = std::fs::read(&path).unwrap();
        let last = bytes.len() - 10;
        bytes[last] ^= 0xFF;
        std::fs::write(&path, &bytes).unwrap();

        let buffer = DoubleWriteBuffer::open(&path).unwrap();
        assert_eq!(buffer.repair(&region).unwrap().restored_pages, 0);
        assert!(region.read_page(3).is_err());
    }

    #[test]
    fn test_a_torn_page_in_the_store_is_repaired_from_a_committed_checkpoint() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("data.db");
        let region = region_with(&path, 4);
        let buffer = buffer_in(&dir);

        buffer.stage(&[page(3, b"key")]).unwrap();
        buffer.commit().unwrap();
        drop(buffer);

        // The checkpoint was being copied when the power went away, and the
        // copy of page 3 was torn. The mapping has to go before the file is
        // rewritten: Windows refuses to write a file with a live mapped
        // section.
        region.write_pages(&[page(3, b"key")]).unwrap();
        drop(region);
        let mut bytes = std::fs::read(&path).unwrap();
        bytes[3 * PAGE_SIZE + 100] ^= 0xFF;
        std::fs::write(&path, &bytes).unwrap();

        let reopened = MmapRegion::open(&path).unwrap();
        assert!(reopened.read_page(3).is_err());

        let buffer = buffer_in(&dir);
        assert_eq!(buffer.repair(&reopened).unwrap().restored_pages, 1);
        assert_eq!(reopened.read_page(3).unwrap().key(0).unwrap(), b"key");
    }

    #[test]
    fn test_a_committed_page_that_is_older_than_the_stored_one_is_not_restored() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("data.db");
        let region = region_with(&path, 4);

        let mut newer = page(1, b"new");
        newer.set_version(9);
        region.write_pages(&[newer]).unwrap();

        let mut older = page(1, b"old");
        older.set_version(3);
        let buffer = buffer_in(&dir);
        buffer.stage(&[older]).unwrap();
        buffer.commit().unwrap();

        // The store already holds the newer copy, so the staged copy must not
        // roll it back.
        assert_eq!(buffer.repair(&region).unwrap().restored_pages, 0);
        assert_eq!(region.read_page(1).unwrap().key(0).unwrap(), b"new");
    }

    #[test]
    fn test_a_committed_page_for_a_slot_the_store_never_allocated_is_discarded() {
        let dir = TempDir::new().unwrap();
        let region = MmapRegion::open(&dir.path().join("data.db")).unwrap();
        let buffer = buffer_in(&dir);

        buffer.stage(&[page(9, b"key")]).unwrap();
        buffer.commit().unwrap();

        assert_eq!(buffer.repair(&region).unwrap().restored_pages, 0);
        assert_eq!(region.page_count(), 1);
    }

    #[test]
    fn test_staging_a_page_again_keeps_one_slot_and_refuses_an_older_copy() {
        let dir = TempDir::new().unwrap();
        let buffer = buffer_in(&dir);

        let mut older = page(1, b"old");
        older.set_version(3);
        let mut newer = page(1, b"new");
        newer.set_version(9);

        buffer.stage(&[older.clone()]).unwrap();
        buffer.stage(&[newer]).unwrap();
        // A copy older than the staged one would lose a write either way, and
        // it is refused.
        assert!(buffer.stage(&[older]).is_err());

        assert_eq!(buffer.len().unwrap(), PAGE_SIZE as u64);
        let staged = buffer.read_page(1).unwrap().unwrap();
        assert_eq!(staged.key(0).unwrap(), b"new");
    }

    #[test]
    fn test_a_checkpoint_reaches_the_store_and_empties_the_staging_area() {
        let dir = TempDir::new().unwrap();
        let region = region_with(&dir.path().join("data.db"), 4);
        let buffer = buffer_in(&dir);

        buffer.stage(&[page(1, b"evicted")]).unwrap();
        buffer.checkpoint(&region, &[page(2, b"dirty")]).unwrap();

        assert!(buffer.is_empty().unwrap());
        assert!(buffer.read_page(1).unwrap().is_none());
        assert_eq!(region.read_page(1).unwrap().key(0).unwrap(), b"evicted");
        assert_eq!(region.read_page(2).unwrap().key(0).unwrap(), b"dirty");
    }

    #[test]
    fn test_a_staging_area_of_any_length_without_a_commit_is_discarded() {
        let dir = TempDir::new().unwrap();
        let region = region_with(&dir.path().join("data.db"), 4);
        let path = dir.path().join(DOUBLE_WRITE_FILE_NAME);

        for length in [
            1usize,
            31,
            32,
            33,
            PAGE_SIZE,
            PAGE_SIZE + 32,
            2 * PAGE_SIZE + 7,
        ] {
            std::fs::write(&path, vec![0xABu8; length]).unwrap();
            let buffer = DoubleWriteBuffer::open(&path).unwrap();
            assert_eq!(buffer.repair(&region).unwrap().restored_pages, 0);
            assert!(buffer.is_empty().unwrap());
        }
    }
}
