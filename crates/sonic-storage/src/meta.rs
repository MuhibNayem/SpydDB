//! Root metadata page for the SonicDB row store.
//!
//! The metadata page always occupies the first slot of the store file. It
//! records the identifier of the tree root, the number of pages allocated in
//! the file, and the highest log sequence number applied to the tree.

use sonic_core::{PageId, SonicError, SonicResult};

use crate::page::{PAGE_HEADER_SIZE, Page, PageType};

/// Identifier of the metadata page, which always occupies the first file slot.
pub const META_PAGE_ID: PageId = 0;

/// Magic bytes written at the start of the metadata payload.
pub const FILE_MAGIC: [u8; 4] = *b"SNDB";

/// On-disk format version understood by this build.
pub const FORMAT_VERSION: u16 = 1;

const MAGIC_OFFSET: usize = PAGE_HEADER_SIZE;
const VERSION_OFFSET: usize = MAGIC_OFFSET + 4;
const ROOT_OFFSET: usize = VERSION_OFFSET + 4;
const PAGE_COUNT_OFFSET: usize = ROOT_OFFSET + 8;
const LSN_OFFSET: usize = PAGE_COUNT_OFFSET + 8;

/// Persistent description of the row store.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MetaPage {
    /// Identifier of the root page of the B+ tree.
    pub root_page_id: PageId,

    /// Number of pages currently allocated in the store file.
    pub page_count: PageId,

    /// Highest log sequence number applied to the tree.
    pub last_lsn: u64,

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
        if version != FORMAT_VERSION {
            return Err(SonicError::Corruption(format!(
                "unsupported format version {version}, expected {FORMAT_VERSION}"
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
            version: page.version(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_meta_roundtrip() {
        let meta = MetaPage {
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
}
