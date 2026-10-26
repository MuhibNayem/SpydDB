//! Root metadata page for the SonicDB row store.
//!
//! The metadata page always occupies the first slot of the store file. It
//! records the identifier of the tree root, the number of pages allocated in
//! the file, and the highest log sequence number applied to the tree.

use sonic_core::{PageId, SonicError, SonicResult};

use crate::page::{PAGE_HEADER_SIZE, PAGE_SIZE, Page, PageType};

/// Identifier of the metadata page, which always occupies the first file slot.
pub const META_PAGE_ID: PageId = 0;

/// Magic bytes written at the start of the metadata payload.
pub const FILE_MAGIC: [u8; 4] = *b"SNDB";

/// On-disk format version understood by this build.
///
/// Version 2 brought the free list into the metadata page, the commit footer
/// of the staging area, the empty separator of the leftmost child of every
/// level, and the limit of an entry to half a page. A store of version 1 may
/// carry a separator that routes keys away from the leaf that holds them, so
/// it is refused rather than read.
///
/// Version 3 brought the batch record into the log. A store of version 2 is
/// read as it is, since nothing of it changed, and the first checkpoint
/// writes it as version 3; a build of version 2 then refuses it, where it
/// would otherwise stop at the first batch in the log.
pub const FORMAT_VERSION: u16 = 3;

/// Oldest format version that this build reads.
pub const OLDEST_READABLE_FORMAT_VERSION: u16 = 2;

const MAGIC_OFFSET: usize = PAGE_HEADER_SIZE;
const VERSION_OFFSET: usize = MAGIC_OFFSET + 4;
const ROOT_OFFSET: usize = VERSION_OFFSET + 4;
const PAGE_COUNT_OFFSET: usize = ROOT_OFFSET + 8;
const LSN_OFFSET: usize = PAGE_COUNT_OFFSET + 8;
const FREE_HEAD_OFFSET: usize = LSN_OFFSET + 8;
const FREE_COUNT_OFFSET: usize = FREE_HEAD_OFFSET + 8;

/// The value of [`MetaPage::free_head`] when the free list is empty.
///
/// Page 0 is the metadata page, so it can never be on the free list, and a
/// metadata page that was written before the store had a free list holds zero
/// there.
pub const NO_FREE_PAGE: PageId = 0;

/// Persistent description of the row store.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MetaPage {
    /// Identifier of the root page of the B+ tree.
    pub root_page_id: PageId,

    /// Number of pages currently allocated in the store file.
    pub page_count: PageId,

    /// Highest log sequence number applied to the tree.
    pub last_lsn: u64,

    /// The first page of the free list, or [`NO_FREE_PAGE`].
    ///
    /// Every page that the tree released is on the list, chained through its
    /// right link, and the tree allocates from the list before it grows the
    /// file.
    pub free_head: PageId,

    /// Number of pages on the free list.
    pub free_count: u64,

    /// Monotonic version of the metadata page itself.
    ///
    /// The version orders two copies of the metadata page. A recovery uses it
    /// to decide whether a copy that the staging area holds is newer than the
    /// copy that the store file holds, and restores the staged copy only when
    /// it is. Without it a stale copy could roll the metadata back and hide
    /// pages that the store already contains.
    pub version: u64,
}

impl MetaPage {
    /// Create metadata describing a fresh tree rooted at `root_page_id`.
    pub fn new(root_page_id: PageId) -> Self {
        Self {
            root_page_id,
            page_count: root_page_id + 1,
            last_lsn: 0,
            free_head: NO_FREE_PAGE,
            free_count: 0,
            version: 0,
        }
    }

    /// Encode this metadata into an on-disk page.
    ///
    /// The page carries the log sequence number of the newest change that the
    /// metadata describes, which is the same number that the metadata records.
    pub fn encode(&self) -> Page {
        let mut page = Page::new(META_PAGE_ID, PageType::Meta);
        page.set_version(self.version);
        page.set_lsn(self.last_lsn);
        let bytes = page.as_bytes_mut();

        bytes[MAGIC_OFFSET..MAGIC_OFFSET + 4].copy_from_slice(&FILE_MAGIC);
        bytes[VERSION_OFFSET..VERSION_OFFSET + 2].copy_from_slice(&FORMAT_VERSION.to_le_bytes());
        bytes[ROOT_OFFSET..ROOT_OFFSET + 8].copy_from_slice(&self.root_page_id.to_le_bytes());
        bytes[PAGE_COUNT_OFFSET..PAGE_COUNT_OFFSET + 8]
            .copy_from_slice(&self.page_count.to_le_bytes());
        bytes[LSN_OFFSET..LSN_OFFSET + 8].copy_from_slice(&self.last_lsn.to_le_bytes());
        bytes[FREE_HEAD_OFFSET..FREE_HEAD_OFFSET + 8]
            .copy_from_slice(&self.free_head.to_le_bytes());
        bytes[FREE_COUNT_OFFSET..FREE_COUNT_OFFSET + 8]
            .copy_from_slice(&self.free_count.to_le_bytes());

        page.seal();
        page
    }

    /// Decode metadata from an on-disk page.
    pub fn decode(page: &Page) -> SonicResult<Self> {
        if page.page_type()? != PageType::Meta {
            return Err(SonicError::Corruption(format!(
                "page {} is not a metadata page",
                page.page_id()
            )));
        }

        let bytes = page.as_bytes();

        let magic: [u8; 4] = bytes[MAGIC_OFFSET..MAGIC_OFFSET + 4].try_into().unwrap();
        if magic != FILE_MAGIC {
            return Err(SonicError::Corruption(format!(
                "bad file magic: expected {:?}, found {magic:?}",
                FILE_MAGIC
            )));
        }

        let version = u16::from_le_bytes(
            bytes[VERSION_OFFSET..VERSION_OFFSET + 2]
                .try_into()
                .unwrap(),
        );
        if !(OLDEST_READABLE_FORMAT_VERSION..=FORMAT_VERSION).contains(&version) {
            return Err(SonicError::Corruption(format!(
                "unsupported format version {version}, this build reads versions \
                 {OLDEST_READABLE_FORMAT_VERSION} to {FORMAT_VERSION}"
            )));
        }

        Ok(Self {
            root_page_id: u64::from_le_bytes(
                bytes[ROOT_OFFSET..ROOT_OFFSET + 8].try_into().unwrap(),
            ),
            page_count: u64::from_le_bytes(
                bytes[PAGE_COUNT_OFFSET..PAGE_COUNT_OFFSET + 8]
                    .try_into()
                    .unwrap(),
            ),
            last_lsn: u64::from_le_bytes(bytes[LSN_OFFSET..LSN_OFFSET + 8].try_into().unwrap()),
            free_head: u64::from_le_bytes(
                bytes[FREE_HEAD_OFFSET..FREE_HEAD_OFFSET + 8]
                    .try_into()
                    .unwrap(),
            ),
            free_count: u64::from_le_bytes(
                bytes[FREE_COUNT_OFFSET..FREE_COUNT_OFFSET + 8]
                    .try_into()
                    .unwrap(),
            ),
            version: page.version(),
        })
    }

    /// Check the metadata against the size of the file that holds it.
    ///
    /// The metadata states how many pages the store has, and the file is the
    /// ground truth for that number: a store cannot hold more pages than its
    /// file has room for. The page count is the identifier that the engine
    /// hands out next, so a count that the file cannot back would make the
    /// engine write pages at an offset that no page can represent. The
    /// identifier is multiplied by the size of a page to reach that offset,
    /// and a count that is large enough to overflow that multiplication wraps
    /// it around to a small offset, where the write destroys the pages that
    /// live there instead of adding a new one.
    ///
    /// A metadata page that was forged passes this check only when the file
    /// really is that large, so the check is not a defence against an
    /// attacker with write access to the file. It is a defence against a
    /// metadata page that says something the file cannot be: a store that
    /// claims more pages than it has is corrupt, and the engine has to say so
    /// rather than write over its own data.
    pub fn validate(&self, file_len: u64) -> SonicResult<()> {
        if self.page_count == 0 {
            return Err(SonicError::Corruption(
                "the metadata claims a store without a single page".to_owned(),
            ));
        }

        if self.root_page_id >= self.page_count {
            return Err(SonicError::Corruption(format!(
                "the root page {} is not below the page count {}",
                self.root_page_id, self.page_count
            )));
        }

        if self.free_head != NO_FREE_PAGE
            && (self.free_head >= self.page_count || self.free_head == self.root_page_id)
        {
            return Err(SonicError::Corruption(format!(
                "the free list starts at page {}, which is not a page that the store can release",
                self.free_head
            )));
        }

        if self.free_count >= self.page_count
            || (self.free_count == 0) != (self.free_head == NO_FREE_PAGE)
        {
            return Err(SonicError::Corruption(format!(
                "the free list claims {} pages, which does not agree with its first page {}",
                self.free_count, self.free_head
            )));
        }

        let required = self
            .page_count
            .checked_mul(PAGE_SIZE as u64)
            .ok_or_else(|| {
                SonicError::Corruption(format!(
                    "the page count {} does not fit into the address space of a file",
                    self.page_count
                ))
            })?;

        if required > file_len {
            return Err(SonicError::Corruption(format!(
                "the metadata describes {} pages, which need {required} bytes, but the file holds {file_len}",
                self.page_count
            )));
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_a_store_of_an_earlier_format_is_refused() {
        let mut page = MetaPage::new(1).encode();
        page.as_bytes_mut()[VERSION_OFFSET..VERSION_OFFSET + 2]
            .copy_from_slice(&1u16.to_le_bytes());
        page.seal();
        let error = MetaPage::decode(&page).unwrap_err();
        assert!(
            error.to_string().contains("unsupported format version 1"),
            "{error}"
        );
    }

    #[test]
    fn test_a_store_of_a_later_format_is_refused_and_one_of_version_2_is_read() {
        for (version, readable) in [
            (2u16, true),
            (FORMAT_VERSION, true),
            (FORMAT_VERSION + 1, false),
        ] {
            let mut page = MetaPage::new(1).encode();
            page.as_bytes_mut()[VERSION_OFFSET..VERSION_OFFSET + 2]
                .copy_from_slice(&version.to_le_bytes());
            page.seal();
            assert_eq!(
                MetaPage::decode(&page).is_ok(),
                readable,
                "version {version}"
            );
        }
    }

    #[test]
    fn test_meta_roundtrip() {
        let meta = MetaPage {
            free_head: 0,
            free_count: 0,
            root_page_id: 42,
            page_count: 100,
            last_lsn: 987_654,
            version: 7,
        };
        let page = meta.encode();
        page.verify_checksum().unwrap();
        assert_eq!(MetaPage::decode(&page).unwrap(), meta);
    }

    #[test]
    fn test_the_metadata_page_carries_its_own_version() {
        let meta = MetaPage {
            free_head: 0,
            free_count: 0,
            root_page_id: 42,
            page_count: 100,
            last_lsn: 0,
            version: 9,
        };

        assert_eq!(meta.encode().version(), 9);
    }

    #[test]
    fn test_meta_detects_bad_magic() {
        let mut page = MetaPage::new(1).encode();
        page.as_bytes_mut()[PAGE_HEADER_SIZE] = b'X';
        assert!(MetaPage::decode(&page).is_err());
    }

    #[test]
    fn test_meta_rejects_non_meta_page() {
        let page = Page::new(1, PageType::Leaf);
        assert!(MetaPage::decode(&page).is_err());
    }

    #[test]
    fn test_a_metadata_page_that_the_file_cannot_back_is_rejected() {
        let meta = MetaPage {
            free_head: 0,
            free_count: 0,
            root_page_id: 1,
            page_count: 100,
            last_lsn: 0,
            version: 0,
        };

        assert!(meta.validate(100 * PAGE_SIZE as u64).is_ok());
        assert!(meta.validate(99 * PAGE_SIZE as u64).is_err());
    }

    #[test]
    fn test_a_page_count_that_overflows_the_offset_is_rejected() {
        let meta = MetaPage {
            free_head: 0,
            free_count: 0,
            root_page_id: 1,
            page_count: 1u64 << 51,
            last_lsn: 0,
            version: 0,
        };

        // The count is large enough that the identifier of a page multiplied
        // by the size of a page wraps around, so the store would write at an
        // offset that no page can represent.
        assert!(meta.validate(u64::MAX).is_err());
    }

    #[test]
    fn test_a_root_beyond_the_page_count_is_rejected() {
        let meta = MetaPage {
            free_head: 0,
            free_count: 0,
            root_page_id: 100,
            page_count: 100,
            last_lsn: 0,
            version: 0,
        };

        assert!(meta.validate(100 * PAGE_SIZE as u64).is_err());
    }

    #[test]
    fn test_a_store_without_a_single_page_is_rejected() {
        let meta = MetaPage {
            free_head: 0,
            free_count: 0,
            root_page_id: 0,
            page_count: 0,
            last_lsn: 0,
            version: 0,
        };

        assert!(meta.validate(0).is_err());
    }
}
