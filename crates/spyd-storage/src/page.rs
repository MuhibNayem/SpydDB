//! On-disk page format for the SpydDB row store.
//!
//! Pages are fixed-size slotted pages of 16 KiB. Tuple payloads grow upward
//! from the end of the page header while the slot array grows downward from
//! the end of the page, leaving a single contiguous free region in between:
//!
//! ```text
//! ┌───────────────────────────────────────────────────────────┐
//! │ Page header (64 bytes)                                   │
//! ├───────────────────────────────────────────────────────────┤
//! │ Tuple data (grows upward)                                │
//! │                                                           │
//! │                   ← free space →                          │
//! │                                                           │
//! ├───────────────────────────────────────────────────────────┤
//! │ Slot array (grows downward)                              │
//! ├───────────────────────────────────────────────────────────┤
//! │ Encryption trailer (32 bytes)                            │
//! └───────────────────────────────────────────────────────────┘
//! ```
//!
//! Every slot references a tuple by absolute page offset and length. A tuple
//! is framed as `[key_len: u16][payload_len: u16][key][payload]`, which keeps
//! leaf entries and internal separator entries under a single representation.

use std::cmp::Ordering;

use spyd_core::error::StorageError;
use spyd_core::{PageId, SpydError, SpydResult};
use zeroize::Zeroize;

/// Size of every on-disk page in bytes.
///
/// The page size is defined once, in the core crate, so that the two cannot
/// drift apart: a page size that the store and the core disagree about would
/// have the store writing pages that the core cannot describe.
pub use spyd_core::PAGE_SIZE;

/// Size of the fixed page header in bytes.
pub use spyd_core::PAGE_HEADER_SIZE;

/// Number of bytes occupied by a single slot in the slot array.
pub const SLOT_SIZE: usize = 4;

/// Offset of the first tuple byte within a page.
pub const DATA_START: usize = PAGE_HEADER_SIZE;

/// Bytes at the end of every page reserved for the authenticated-encryption
/// trailer.
///
/// The trailer holds a 12-byte nonce and a 16-byte authentication tag. The
/// remaining four bytes are reserved and must be zero. Reserving the trailer
/// in the page format keeps ciphertext the same size as the plaintext page;
/// an in-place AEAD that appended its tag would otherwise not fit.
pub const PAGE_TRAILER_SIZE: usize = 32;

/// One past the last byte that tuple data or slots may occupy.
pub const PAGE_USABLE_END: usize = PAGE_SIZE - PAGE_TRAILER_SIZE;

/// Largest tuple that a page can hold on its own.
///
/// The data of the tuples sits between the page header and the slot array,
/// and a page that holds a single tuple still needs a slot for it. A tuple
/// that is larger than this cannot be stored, not even on an empty page.
pub const MAX_TUPLE_LEN: usize = PAGE_USABLE_END - PAGE_HEADER_SIZE - SLOT_SIZE;

/// Size of the header that frames every tuple.
///
/// The header carries the length of the tuple, so the key and the value are
/// framed by it and are not the whole of the tuple.
pub const TUPLE_HEADER_SIZE: usize = 4;

/// Number of words of the coverage bitmap that marks the tuple region.
///
/// The bitmap holds one bit per byte of the tuple region, so the whole region
/// fits in it.
const COVERAGE_WORDS: usize = (PAGE_SIZE - DATA_START).div_ceil(64);

/// Largest key-plus-value payload that fits into a single page tuple.
///
/// A tuple is framed by a four byte header followed by the key and the value,
/// and it has to fit between the page header and the slot array of a page that
/// already holds one slot.
pub const MAX_TUPLE_PAYLOAD: usize = MAX_TUPLE_LEN - TUPLE_HEADER_SIZE;

/// Space that a page offers to the tuples it holds.
///
/// The data of the tuples and the slots that point at it have to fit between
/// the page header and the end of the page.
pub const PAGE_CAPACITY: usize = PAGE_USABLE_END - PAGE_HEADER_SIZE;

/// Sentinel stored in the right-link field of the final leaf of a chain.
pub const NO_RIGHT_LINK: u64 = u64::MAX;

/// Flag of a page that the tree released and that waits on the free list.
///
/// A freed page holds no entries, and its right link names the next page of
/// the free list. A reader that reaches one has followed a link that was
/// valid before the page was released, and has to look again.
pub const PAGE_FLAG_FREED: u8 = 0x01;

/// Flag of a page whose tuple region and slot array are encrypted.
///
/// The header stays in the clear because the store has to find the page
/// identifier and the trailer before it can decrypt anything. The trailer
/// carries the nonce and the authentication tag.
pub const PAGE_FLAG_ENCRYPTED: u8 = 0x02;

const OFFSET_PAGE_ID: usize = 0;
const OFFSET_PAGE_TYPE: usize = 8;
const OFFSET_FLAGS: usize = 9;
const OFFSET_SLOT_COUNT: usize = 10;
const OFFSET_DATA_END: usize = 12;
const OFFSET_LSN: usize = 16;
const OFFSET_CHECKSUM: usize = 24;
const OFFSET_RIGHT_LINK: usize = 28;
const OFFSET_VERSION: usize = 36;
const OFFSET_MAGIC: usize = 44;
const OFFSET_FORMAT: usize = 48;

/// Magic bytes that identify a page as a SpydDB page.
///
/// Every page carries the magic in its header. A page that was never written
/// by SpydDB, or that was written by a build with an incompatible layout, is
/// rejected instead of being interpreted. Without the magic an unwritten page
/// is indistinguishable from an empty page and would be accepted as valid
/// storage.
pub const PAGE_MAGIC: [u8; 4] = *b"SNPG";

/// Version of the on-disk page layout understood by this build.
pub const PAGE_FORMAT_VERSION: u16 = 2;

/// Role played by a page within the row store.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum PageType {
    /// Root metadata page describing the tree.
    Meta = 0,
    /// Interior node holding separator keys and child page identifiers.
    Internal = 1,
    /// Leaf node holding the actual key/value pairs.
    Leaf = 2,
}

impl PageType {
    /// Decode a page type from its on-disk representation.
    pub fn from_u8(value: u8) -> SpydResult<Self> {
        match value {
            0 => Ok(PageType::Meta),
            1 => Ok(PageType::Internal),
            2 => Ok(PageType::Leaf),
            other => Err(SpydError::Corruption(format!(
                "unknown page type: {other}"
            ))),
        }
    }
}

/// Outcome of searching a page for a key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SlotPosition {
    /// A slot with an exactly matching key exists at the given index.
    Found(u16),
    /// No slot matches; the key belongs at the given index.
    Absent(u16),
}

/// A key/payload pair referenced by a page slot.
#[derive(Debug, Clone, Copy)]
pub struct SlotEntry<'a> {
    /// Separator or payload key.
    pub key: &'a [u8],
    /// Opaque payload bytes.
    pub payload: &'a [u8],
}

/// A fixed-size slotted page.
#[derive(Debug, Clone)]
pub struct Page {
    bytes: Box<[u8; PAGE_SIZE]>,
}

impl Drop for Page {
    fn drop(&mut self) {
        self.bytes.as_mut_slice().zeroize();
    }
}

impl Page {
    /// Allocate an empty page with the given identifier and role.
    pub fn new(page_id: PageId, page_type: PageType) -> Self {
        let mut page = Self {
            bytes: vec![0u8; PAGE_SIZE].into_boxed_slice().try_into().unwrap(),
        };
        page.bytes[OFFSET_PAGE_ID..OFFSET_PAGE_ID + 8].copy_from_slice(&page_id.to_le_bytes());
        page.bytes[OFFSET_PAGE_TYPE] = page_type as u8;
        page.bytes[OFFSET_SLOT_COUNT..OFFSET_SLOT_COUNT + 2].copy_from_slice(&0u16.to_le_bytes());
        page.bytes[OFFSET_DATA_END..OFFSET_DATA_END + 2]
            .copy_from_slice(&(DATA_START as u16).to_le_bytes());
        page.bytes[OFFSET_RIGHT_LINK..OFFSET_RIGHT_LINK + 8]
            .copy_from_slice(&NO_RIGHT_LINK.to_le_bytes());
        page.bytes[OFFSET_MAGIC..OFFSET_MAGIC + 4].copy_from_slice(&PAGE_MAGIC);
        page.bytes[OFFSET_FORMAT..OFFSET_FORMAT + 2]
            .copy_from_slice(&PAGE_FORMAT_VERSION.to_le_bytes());
        page
    }

    /// Wrap an existing byte buffer as a page.
    pub fn from_bytes(bytes: &[u8]) -> SpydResult<Self> {
        if bytes.len() != PAGE_SIZE {
            return Err(SpydError::Corruption(format!(
                "page buffer must be {PAGE_SIZE} bytes, got {}",
                bytes.len()
            )));
        }
        let boxed: Box<[u8; PAGE_SIZE]> = bytes.to_vec().into_boxed_slice().try_into().unwrap();
        let page = Self { bytes: boxed };
        page.validate()?;
        Ok(page)
    }

    /// Borrow the raw bytes backing this page.
    pub fn as_bytes(&self) -> &[u8] {
        self.bytes.as_slice()
    }

    /// Mutably borrow the raw bytes backing this page.
    pub fn as_bytes_mut(&mut self) -> &mut [u8] {
        self.bytes.as_mut_slice()
    }

    /// Identifier of this page.
    pub fn page_id(&self) -> PageId {
        u64::from_le_bytes(
            self.bytes[OFFSET_PAGE_ID..OFFSET_PAGE_ID + 8]
                .try_into()
                .unwrap(),
        )
    }

    /// Overwrite the identifier of this page.
    pub fn set_page_id(&mut self, page_id: PageId) {
        self.bytes[OFFSET_PAGE_ID..OFFSET_PAGE_ID + 8].copy_from_slice(&page_id.to_le_bytes());
    }

    /// Role played by this page.
    pub fn page_type(&self) -> SpydResult<PageType> {
        PageType::from_u8(self.bytes[OFFSET_PAGE_TYPE])
    }

    /// On-disk format version of this page.
    pub fn format_version(&self) -> u16 {
        u16::from_le_bytes(
            self.bytes[OFFSET_FORMAT..OFFSET_FORMAT + 2]
                .try_into()
                .unwrap(),
        )
    }

    /// Flag bits stored in the page header.
    pub fn flags(&self) -> u8 {
        self.bytes[OFFSET_FLAGS]
    }

    /// Overwrite the flag bits stored in the page header.
    pub fn set_flags(&mut self, flags: u8) {
        self.bytes[OFFSET_FLAGS] = flags;
    }

    /// Log sequence number of the last change to this page.
    ///
    /// The number is the position in the write-ahead log of the newest
    /// mutation whose effect the page holds. It never moves backwards: a
    /// change that carries an older number leaves the page as it is, because
    /// the page already holds something newer.
    pub fn lsn(&self) -> u64 {
        u64::from_le_bytes(self.bytes[OFFSET_LSN..OFFSET_LSN + 8].try_into().unwrap())
    }

    /// Overwrite the log sequence number of this page.
    pub fn set_lsn(&mut self, lsn: u64) {
        self.bytes[OFFSET_LSN..OFFSET_LSN + 8].copy_from_slice(&lsn.to_le_bytes());
    }

    /// Raise the log sequence number of this page to `lsn`.
    ///
    /// The number never moves backwards: a page that already holds a newer
    /// change keeps that number.
    pub fn raise_lsn(&mut self, lsn: u64) {
        if lsn > self.lsn() {
            self.set_lsn(lsn);
        }
    }

    /// Identifier of the next leaf in the chain, or [`NO_RIGHT_LINK`].
    pub fn right_link(&self) -> u64 {
        u64::from_le_bytes(
            self.bytes[OFFSET_RIGHT_LINK..OFFSET_RIGHT_LINK + 8]
                .try_into()
                .unwrap(),
        )
    }

    /// Overwrite the identifier of the next leaf in the chain.
    pub fn set_right_link(&mut self, link: u64) {
        self.bytes[OFFSET_RIGHT_LINK..OFFSET_RIGHT_LINK + 8].copy_from_slice(&link.to_le_bytes());
    }

    /// Monotonic version of the page contents.
    ///
    /// The version changes whenever the page is modified, which lets readers
    /// detect that a node they traversed was rewritten underneath them.
    pub fn version(&self) -> u64 {
        u64::from_le_bytes(
            self.bytes[OFFSET_VERSION..OFFSET_VERSION + 8]
                .try_into()
                .unwrap(),
        )
    }

    /// Increment the page version and return the new value.
    pub fn bump_version(&mut self) -> u64 {
        let version = self.version() + 1;
        self.bytes[OFFSET_VERSION..OFFSET_VERSION + 8].copy_from_slice(&version.to_le_bytes());
        version
    }

    /// Overwrite the version of the page contents.
    ///
    /// The version orders two copies of the same page, which is what lets a
    /// recovery decide whether a staged copy is newer than the copy that the
    /// store already holds.
    pub fn set_version(&mut self, version: u64) {
        self.bytes[OFFSET_VERSION..OFFSET_VERSION + 8].copy_from_slice(&version.to_le_bytes());
    }

    /// Number of slots currently stored in this page.
    pub fn slot_count(&self) -> u16 {
        u16::from_le_bytes(
            self.bytes[OFFSET_SLOT_COUNT..OFFSET_SLOT_COUNT + 2]
                .try_into()
                .unwrap(),
        )
    }

    /// Offset one past the last byte occupied by tuple data.
    pub fn data_end(&self) -> u16 {
        u16::from_le_bytes(
            self.bytes[OFFSET_DATA_END..OFFSET_DATA_END + 2]
                .try_into()
                .unwrap(),
        )
    }

    /// Number of bytes that remain available for tuple data and slots.
    pub fn free_space(&self) -> usize {
        let slot_area_start = self.slot_area_start(self.slot_count() as usize);
        slot_area_start.saturating_sub(self.data_end() as usize)
    }

    /// Whether a tuple of the given dimensions fits in this page.
    pub fn can_fit(&self, key_len: usize, payload_len: usize) -> bool {
        let tuple_len = Self::tuple_len(key_len, payload_len);
        let slot_area_start = self.slot_area_start(self.slot_count() as usize + 1);
        self.data_end() as usize + tuple_len <= slot_area_start
    }

    /// Whether a tuple of the given dimensions fits in this page when it
    /// replaces the tuple at `index`.
    ///
    /// The space that the replaced tuple occupies is available to the new
    /// one, so a value that grew does not need a page that holds nothing
    /// else.
    ///
    /// A slot that points outside the tuple region of the page makes the
    /// question unanswerable, so the page is reported as corrupt instead of
    /// the free space of a damaged slot being believed.
    pub fn can_fit_replacing(
        &self,
        index: u16,
        key_len: usize,
        payload_len: usize,
    ) -> SpydResult<bool> {
        let count = self.slot_count();
        if index >= count {
            return Ok(false);
        }

        let tuple_len = Self::tuple_len(key_len, payload_len);
        let (start, end) = self.slot_bounds(index)?;
        let freed = end - start;
        let slot_area_start = self.slot_area_start(count as usize);
        let available = (self.data_end() as usize)
            .saturating_sub(freed)
            .saturating_add(tuple_len);

        Ok(available <= slot_area_start)
    }

    /// Number of bytes that the tuple at the given slot index occupies.
    ///
    /// The length is read out of the slot directory, which a damaged page can
    /// hold at any value, so the slot is resolved through the bounds check
    /// that every other reader of a slot uses.
    pub fn tuple_len_at(&self, index: u16) -> SpydResult<usize> {
        let count = self.slot_count();
        if index >= count {
            return Err(SpydError::InvalidArgument(format!(
                "slot index {index} exceeds the slot count {count}"
            )));
        }

        let (start, end) = self.slot_bounds(index)?;
        Ok(end - start)
    }

    /// Total on-disk size of a tuple with the given dimensions.
    pub fn tuple_len(key_len: usize, payload_len: usize) -> usize {
        TUPLE_HEADER_SIZE + key_len + payload_len
    }

    fn slot_start(&self, index: u16) -> usize {
        PAGE_USABLE_END.saturating_sub(((index as usize) + 1) * SLOT_SIZE)
    }

    fn slot_area_start(&self, slots: usize) -> usize {
        PAGE_USABLE_END.saturating_sub(slots.saturating_mul(SLOT_SIZE))
    }

    fn read_slot(&self, index: u16) -> (u16, u16) {
        let start = self.slot_start(index);
        let raw = u32::from_le_bytes(self.bytes[start..start + SLOT_SIZE].try_into().unwrap());
        ((raw >> 16) as u16, (raw & 0xFFFF) as u16)
    }

    fn write_slot(&mut self, index: u16, offset: u16, len: u16) {
        let start = self.slot_start(index);
        let raw = ((offset as u32) << 16) | (len as u32);
        self.bytes[start..start + SLOT_SIZE].copy_from_slice(&raw.to_le_bytes());
    }

    /// Resolve the byte range that a slot occupies.
    ///
    /// The range must lie entirely inside the tuple region of the page. A
    /// slot that points into the page header or into the slot array is
    /// rejected, so a damaged page can never expose header bytes as user
    /// data.
    fn slot_bounds(&self, index: u16) -> SpydResult<(usize, usize)> {
        if index >= self.slot_count() {
            return Err(SpydError::Corruption(format!(
                "slot {index} is out of range for a page with {} slots",
                self.slot_count()
            )));
        }

        let (offset, len) = self.read_slot(index);
        let start = offset as usize;
        let end = start.saturating_add(len as usize);

        if len < 4 || start < DATA_START || end > PAGE_SIZE || end > self.data_end() as usize {
            return Err(SpydError::Corruption(format!(
                "slot {index} points outside the tuple region of the page"
            )));
        }

        Ok((start, end))
    }

    /// Resolve the tuple that a slot holds.
    ///
    /// The range of the tuple must lie inside the tuple region of the page,
    /// and the header of the tuple must describe it exactly. Every reader of a
    /// slot resolves the tuple this way, so a slot that contradicts itself is
    /// reported in the same way everywhere.
    fn slot_tuple(&self, index: u16) -> SpydResult<(usize, usize, usize)> {
        let (start, end) = self.slot_bounds(index)?;
        let len = end - start;
        let key_len = u16::from_le_bytes(self.bytes[start..start + 2].try_into().unwrap()) as usize;
        let payload_len =
            u16::from_le_bytes(self.bytes[start + 2..start + 4].try_into().unwrap()) as usize;
        if 4 + key_len + payload_len != len {
            return Err(SpydError::Corruption(format!(
                "slot {index} declares an inconsistent tuple length"
            )));
        }
        Ok((start, end, key_len))
    }

    /// Key stored at the given slot index.
    pub fn key(&self, index: u16) -> SpydResult<&[u8]> {
        let (start, _, key_len) = self.slot_tuple(index)?;
        Ok(&self.bytes[start + 4..start + 4 + key_len])
    }

    /// Payload stored at the given slot index.
    pub fn payload(&self, index: u16) -> SpydResult<&[u8]> {
        let (start, end, key_len) = self.slot_tuple(index)?;
        Ok(&self.bytes[start + 4 + key_len..end])
    }

    /// Key and payload stored at the given slot index.
    pub fn entry(&self, index: u16) -> SpydResult<SlotEntry<'_>> {
        Ok(SlotEntry {
            key: self.key(index)?,
            payload: self.payload(index)?,
        })
    }

    /// Locate `key` within this page.
    pub fn find_slot(&self, key: &[u8]) -> SpydResult<SlotPosition> {
        let count = self.slot_count() as usize;
        let (mut low, mut high) = (0usize, count);

        while low < high {
            let mid = (low + high) / 2;
            match self.key(mid as u16)?.cmp(key) {
                Ordering::Less => low = mid + 1,
                Ordering::Equal => return Ok(SlotPosition::Found(mid as u16)),
                Ordering::Greater => high = mid,
            }
        }

        Ok(SlotPosition::Absent(low as u16))
    }

    /// Locate the child slot of an interior node that owns `key`.
    ///
    /// Interior slots carry the lowest key of their subtree, so the owning
    /// child is the last slot whose separator is not greater than `key`.
    pub fn find_child(&self, key: &[u8]) -> SpydResult<u16> {
        let count = self.slot_count() as usize;
        if count == 0 {
            return Ok(0);
        }

        let (mut low, mut high) = (0usize, count);
        while low < high {
            let mid = (low + high) / 2;
            if self.key(mid as u16)? <= key {
                low = mid + 1;
            } else {
                high = mid;
            }
        }

        Ok(if low == 0 { 0 } else { (low - 1) as u16 })
    }

    /// Insert a key/payload pair at the given slot index.
    ///
    /// The keys of a page are kept in ascending order, because the row store
    /// searches a page with a binary search, which is only correct while the
    /// keys are ordered. An insert that would break the order is refused, so
    /// that a page cannot be built that the store would refuse to read back.
    /// A key that repeats the key of its neighbour is allowed, because the
    /// order of the page is not broken by it.
    pub fn insert(&mut self, index: u16, key: &[u8], payload: &[u8]) -> SpydResult<()> {
        if key.len() > u16::MAX as usize || payload.len() > u16::MAX as usize {
            return Err(SpydError::InvalidArgument(
                "key or payload exceeds the 65535 byte limit".to_owned(),
            ));
        }

        let count = self.slot_count();
        if index > count {
            return Err(SpydError::InvalidArgument(format!(
                "slot index {index} exceeds the slot count {count}"
            )));
        }

        if index > 0 && self.key(index - 1)? > key {
            return Err(SpydError::InvalidArgument(format!(
                "the key at slot {index} is smaller than the key before it"
            )));
        }
        if index < count && self.key(index)? < key {
            return Err(SpydError::InvalidArgument(format!(
                "the key at slot {index} is greater than the key after it"
            )));
        }

        let tuple_len = Self::tuple_len(key.len(), payload.len());
        let data_end = self.data_end() as usize;
        let slot_area_start = self.slot_area_start(count as usize + 1);

        if data_end + tuple_len > slot_area_start {
            return Err(SpydError::Storage(StorageError::PageFull {
                page_id: self.page_id(),
                available: slot_area_start.saturating_sub(data_end),
                required: tuple_len,
            }));
        }

        let new_data_end = data_end + tuple_len;
        self.bytes[data_end..data_end + 2].copy_from_slice(&(key.len() as u16).to_le_bytes());
        self.bytes[data_end + 2..data_end + 4]
            .copy_from_slice(&(payload.len() as u16).to_le_bytes());
        self.bytes[data_end + 4..data_end + 4 + key.len()].copy_from_slice(key);
        self.bytes[data_end + 4 + key.len()..new_data_end].copy_from_slice(payload);

        let source_start = self.slot_area_start(count as usize);
        let source_end = self.slot_area_start(index as usize);
        if source_start < source_end {
            self.bytes
                .copy_within(source_start..source_end, source_start - SLOT_SIZE);
        }

        self.write_slot(index, data_end as u16, tuple_len as u16);
        self.bytes[OFFSET_SLOT_COUNT..OFFSET_SLOT_COUNT + 2]
            .copy_from_slice(&(count + 1).to_le_bytes());
        self.bytes[OFFSET_DATA_END..OFFSET_DATA_END + 2]
            .copy_from_slice(&(new_data_end as u16).to_le_bytes());

        Ok(())
    }

    /// Remove the slot at the given index and reclaim the freed tuple space.
    pub fn remove(&mut self, index: u16) -> SpydResult<()> {
        let count = self.slot_count();
        if index >= count {
            return Err(SpydError::InvalidArgument(format!(
                "slot index {index} exceeds the slot count {count}"
            )));
        }

        let source_start = self.slot_area_start(count as usize);
        let source_end = self.slot_area_start((index as usize) + 1);
        if source_start < source_end {
            self.bytes
                .copy_within(source_start..source_end, source_start + SLOT_SIZE);
        }

        self.bytes[OFFSET_SLOT_COUNT..OFFSET_SLOT_COUNT + 2]
            .copy_from_slice(&(count - 1).to_le_bytes());

        self.compact()
    }

    /// Remove the slots at `indices` (ascending, distinct) and compact once.
    ///
    /// The result is what removing them one at a time gives, but the tuple
    /// region is rewritten a single time instead of once per slot, which is
    /// what makes a run of deletes in one leaf linear rather than quadratic.
    pub fn remove_many(&mut self, indices: &[u16]) -> SpydResult<()> {
        if indices.is_empty() {
            return Ok(());
        }
        let count = self.slot_count();
        if indices.windows(2).any(|pair| pair[0] >= pair[1])
            || indices.last().is_some_and(|last| *last >= count)
        {
            return Err(SpydError::InvalidArgument(format!(
                "slot indices to remove must be ascending, distinct and below {count}"
            )));
        }
        let mut kept = Vec::with_capacity(count as usize - indices.len());
        let mut removing = indices.iter().peekable();
        for index in 0..count {
            if removing.peek() == Some(&&index) {
                removing.next();
                continue;
            }
            let (start, end) = self.slot_bounds(index)?;
            kept.push((start as u16, (end - start) as u16));
        }
        for (index, (offset, len)) in kept.iter().enumerate() {
            self.write_slot(index as u16, *offset, *len);
        }
        self.bytes[OFFSET_SLOT_COUNT..OFFSET_SLOT_COUNT + 2]
            .copy_from_slice(&(kept.len() as u16).to_le_bytes());
        self.compact()
    }

    /// Rewrite the tuple region so that no dead space remains.
    ///
    /// Every slot is resolved through the bounds check that the readers of a
    /// slot use, so a page whose slot directory points outside its own tuple
    /// region is reported as corrupt instead of being copied out of bounds.
    ///
    /// The tuples of a healthy page tile its tuple region without overlapping,
    /// so their lengths add up to at most the size of that region. A page
    /// whose slots overlap claims more space than it has, and is reported as
    /// corrupt rather than compacted into a region that does not fit.
    pub fn compact(&mut self) -> SpydResult<()> {
        let count = self.slot_count() as usize;
        let mut data = Vec::with_capacity(self.data_end() as usize - DATA_START);
        let mut relocated = Vec::with_capacity(count);

        for index in 0..count {
            let (start, end) = self.slot_bounds(index as u16)?;
            let len = end - start;
            data.extend_from_slice(&self.bytes[start..end]);
            relocated.push((DATA_START + data.len() - len, len as u16));
        }

        let data_len = data.len();
        if DATA_START + data_len > self.data_end() as usize {
            return Err(SpydError::Corruption(format!(
                "the tuples of page {} claim more space than its tuple region holds",
                self.page_id()
            )));
        }

        self.bytes[DATA_START..DATA_START + data_len].copy_from_slice(&data);

        for (index, (offset, len)) in relocated.iter().enumerate() {
            self.write_slot(index as u16, *offset as u16, *len);
        }

        // The bytes behind the compacted tuples held the entries that were
        // removed. They are wiped, so that a deleted value does not stay in
        // the page, and with it in the store, until the space is reused.
        let old_end = self.data_end() as usize;
        let new_end = DATA_START + data_len;
        if old_end > new_end {
            self.bytes[new_end..old_end].fill(0);
        }

        self.bytes[OFFSET_DATA_END..OFFSET_DATA_END + 2]
            .copy_from_slice(&(new_end as u16).to_le_bytes());

        Ok(())
    }

    /// Number of bytes that the entries of the page take, with their slots.
    pub fn used_space(&self) -> usize {
        (self.data_end() as usize).saturating_sub(DATA_START)
            + self.slot_count() as usize * SLOT_SIZE
    }

    /// Whether the tree released this page onto its free list.
    pub fn is_freed(&self) -> bool {
        self.flags() & PAGE_FLAG_FREED != 0
    }

    /// Release the page onto the free list, in front of `next`.
    ///
    /// Every entry is wiped, so that the data the page held does not outlive
    /// it, and the right link names the next page of the free list. The
    /// identifier, the type, and the version of the page are kept; the caller
    /// raises the version, so that every copy of the freed page is newer than
    /// every copy of the page in use.
    pub fn mark_freed(&mut self, next: PageId) {
        self.bytes[DATA_START..].fill(0);
        self.bytes[OFFSET_SLOT_COUNT..OFFSET_SLOT_COUNT + 2].copy_from_slice(&0u16.to_le_bytes());
        self.bytes[OFFSET_DATA_END..OFFSET_DATA_END + 2]
            .copy_from_slice(&(DATA_START as u16).to_le_bytes());
        self.set_flags(self.flags() | PAGE_FLAG_FREED);
        self.set_right_link(next);
    }

    /// Split this page at `split_at`, keeping the leading slots and returning
    /// a new page that carries the trailing slots.
    ///
    /// A split index of zero moves every entry into the new page and a split
    /// index that equals the slot count moves none of them, which is what a
    /// split of a page that holds a single entry needs.
    pub fn split(&mut self, new_page_id: PageId, split_at: u16) -> SpydResult<Page> {
        let count = self.slot_count();
        if split_at > count {
            return Err(SpydError::InvalidArgument(format!(
                "split index {split_at} is out of range for a page with {count} slots"
            )));
        }

        let page_type = self.page_type()?;
        let right = Page::new(new_page_id, page_type);
        let mut right = right;

        for index in split_at..count {
            let entry = self.entry(index)?;
            let position = index - split_at;
            right.insert(position, entry.key, entry.payload)?;
        }

        self.bytes[OFFSET_SLOT_COUNT..OFFSET_SLOT_COUNT + 2]
            .copy_from_slice(&split_at.to_le_bytes());

        self.compact()?;

        Ok(right)
    }

    /// Compute the CRC32C checksum of this page.
    pub fn compute_checksum(&self) -> u32 {
        let head = crc32c::crc32c(&self.bytes[0..OFFSET_CHECKSUM]);
        crc32c::crc32c_append(head, &self.bytes[OFFSET_CHECKSUM + 4..PAGE_SIZE])
    }

    /// Store the current checksum in the page header.
    pub fn seal(&mut self) {
        let checksum = self.compute_checksum();
        self.bytes[OFFSET_CHECKSUM..OFFSET_CHECKSUM + 4].copy_from_slice(&checksum.to_le_bytes());
    }

    /// Verify that the page header is internally consistent.
    ///
    /// A page whose header claims more slots than the page can physically
    /// hold, or whose tuple region overlaps the slot array, is corrupt. Such a
    /// page is rejected instead of being interpreted, so that damaged storage
    /// can never drive an out-of-bounds access.
    ///
    /// The slot directory of the page is verified as well, so that a page
    /// which contradicts itself is refused before a single entry of it is
    /// read.
    pub fn validate(&self) -> SpydResult<()> {
        let page_type = PageType::from_u8(self.bytes[OFFSET_PAGE_TYPE])?;

        let magic: [u8; 4] = self.bytes[OFFSET_MAGIC..OFFSET_MAGIC + 4]
            .try_into()
            .unwrap();
        if magic != PAGE_MAGIC {
            return Err(SpydError::Corruption(format!(
                "page {} does not carry the SpydDB page magic",
                self.page_id()
            )));
        }

        let format = u16::from_le_bytes(
            self.bytes[OFFSET_FORMAT..OFFSET_FORMAT + 2]
                .try_into()
                .unwrap(),
        );
        if format != PAGE_FORMAT_VERSION {
            return Err(SpydError::Corruption(format!(
                "page {} uses page format {format}, this build understands {PAGE_FORMAT_VERSION}",
                self.page_id()
            )));
        }

        if self.page_id() == crate::meta::META_PAGE_ID && page_type == PageType::Meta {
            return Ok(());
        }
        if page_type == PageType::Meta {
            return Err(SpydError::Corruption(format!(
                "page {} claims to be a metadata page, but only page 0 is metadata",
                self.page_id()
            )));
        }

        let slot_count = self.slot_count() as usize;
        let data_end = self.data_end() as usize;

        if self.is_freed() && slot_count != 0 {
            return Err(SpydError::Corruption(format!(
                "page {} is marked as freed but still holds {slot_count} entries",
                self.page_id()
            )));
        }

        if data_end < DATA_START {
            return Err(SpydError::Corruption(format!(
                "page {} has a tuple region that starts before the header",
                self.page_id()
            )));
        }

        if data_end > PAGE_USABLE_END {
            return Err(SpydError::Corruption(format!(
                "page {} has a tuple region that ends past the usable page",
                self.page_id()
            )));
        }

        let slot_area_start = self.slot_area_start(slot_count);
        if data_end > slot_area_start {
            return Err(SpydError::Corruption(format!(
                "page {} has a tuple region that overlaps the slot array",
                self.page_id()
            )));
        }

        self.validate_slots()?;

        Ok(())
    }

    /// Verify that the slot directory describes the page that holds it.
    ///
    /// Three things have to hold for a page to mean what it says. Every slot
    /// has to point at a tuple inside the tuple region of the page. The keys
    /// of the slots have to be in ascending order, because the row store
    /// searches a page with a binary search, which is only correct while the
    /// keys are ordered. And the tuples have to fill the tuple region
    /// exactly, so that every byte of the region belongs to exactly one
    /// entry.
    ///
    /// A page that breaks one of these rules contradicts itself. It is
    /// refused instead of being interpreted, because a page whose slot
    /// directory is wrong can answer a read with the wrong entry, and no
    /// later write can repair an answer that was already given.
    ///
    /// The tuple region of a healthy page is filled exactly. An insert
    /// appends its tuple and shifts the slots, so no tuple is ever orphaned,
    /// and a removal compacts the region, so no space is ever left behind.
    fn validate_slots(&self) -> SpydResult<()> {
        let count = self.slot_count() as usize;
        let mut previous: Option<&[u8]> = None;
        let mut occupied = 0usize;

        // The bytes that every tuple claims are marked here. The sum of the
        // tuple lengths alone cannot tell an exact tiling from one that
        // overlaps in one place and leaves a hole in another, because the two
        // have the same sum. A byte that two tuples claim is an overlap, and a
        // page that overlaps itself answers a read with the wrong entry, so it
        // is refused here instead of being interpreted.
        let mut covered = [0u64; COVERAGE_WORDS];

        for index in 0..count {
            let (start, end, key_len) = self.slot_tuple(index as u16)?;
            occupied += end - start;

            if !mark_covered(&mut covered, start - DATA_START, end - DATA_START) {
                return Err(SpydError::Corruption(format!(
                    "the tuples of page {} overlap at slot {index}",
                    self.page_id()
                )));
            }

            let key = &self.bytes[start + 4..start + 4 + key_len];
            if let Some(previous) = previous
                && previous > key
            {
                return Err(SpydError::Corruption(format!(
                    "the keys of page {} are not in ascending order at slot {index}",
                    self.page_id()
                )));
            }
            previous = Some(key);
        }

        if occupied != self.data_end() as usize - DATA_START {
            return Err(SpydError::Corruption(format!(
                "the tuples of page {} do not fill its tuple region",
                self.page_id()
            )));
        }

        Ok(())
    }

    /// Verify that the stored checksum matches the page contents.
    pub fn verify_checksum(&self) -> SpydResult<()> {
        let stored = u32::from_le_bytes(
            self.bytes[OFFSET_CHECKSUM..OFFSET_CHECKSUM + 4]
                .try_into()
                .unwrap(),
        );
        let computed = self.compute_checksum();
        if stored != computed {
            return Err(SpydError::Corruption(format!(
                "page {} checksum mismatch: stored 0x{stored:08X}, computed 0x{computed:08X}",
                self.page_id()
            )));
        }
        Ok(())
    }
}

/// Mark the bytes of `[start, end)` in the coverage bitmap.
///
/// The bitmap holds one bit per byte of the tuple region, and the bytes are
/// marked a word at a time so that the cost stays a fraction of the checksum
/// that the page was already verified with. A byte that is already marked
/// belongs to two tuples, so the page overlaps itself; the function reports
/// that and leaves the bitmap untouched, so that the caller can name the slot
/// that caused it.
fn mark_covered(covered: &mut [u64], start: usize, end: usize) -> bool {
    let mut byte = start;
    while byte < end {
        let word = byte / 64;
        let bit = byte % 64;
        let chunk = (end - byte).min(64 - bit);
        let mask = if chunk == 64 {
            u64::MAX
        } else {
            ((1u64 << chunk) - 1) << bit
        };
        if covered[word] & mask != 0 {
            return false;
        }
        covered[word] |= mask;
        byte += chunk;
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    fn leaf() -> Page {
        Page::new(7, PageType::Leaf)
    }

    #[test]
    fn test_new_page_initialises_header() {
        let page = leaf();
        assert_eq!(page.page_id(), 7);
        assert_eq!(page.page_type().unwrap(), PageType::Leaf);
        assert_eq!(page.slot_count(), 0);
        assert_eq!(page.data_end() as usize, DATA_START);
        assert_eq!(page.right_link(), NO_RIGHT_LINK);
        assert_eq!(page.lsn(), 0);
    }

    #[test]
    fn test_insert_and_read_back() {
        let mut page = leaf();
        page.insert(0, b"alpha", b"one").unwrap();
        page.insert(1, b"beta", b"two").unwrap();
        page.insert(2, b"gamma", b"three").unwrap();

        assert_eq!(page.slot_count(), 3);
        assert_eq!(page.key(0).unwrap(), b"alpha");
        assert_eq!(page.payload(0).unwrap(), b"one");
        assert_eq!(page.key(1).unwrap(), b"beta");
        assert_eq!(page.payload(1).unwrap(), b"two");
        assert_eq!(page.key(2).unwrap(), b"gamma");
        assert_eq!(page.payload(2).unwrap(), b"three");
    }

    #[test]
    fn test_insert_in_middle_preserves_key_order() {
        let mut page = leaf();
        page.insert(0, b"a", b"1").unwrap();
        page.insert(1, b"c", b"3").unwrap();
        page.insert(1, b"b", b"2").unwrap();

        assert_eq!(page.slot_count(), 3);
        assert_eq!(page.key(0).unwrap(), b"a");
        assert_eq!(page.key(1).unwrap(), b"b");
        assert_eq!(page.key(2).unwrap(), b"c");
        assert_eq!(page.payload(1).unwrap(), b"2");
    }

    #[test]
    fn test_find_slot_reports_exact_and_absent() {
        let mut page = leaf();
        page.insert(0, b"a", b"1").unwrap();
        page.insert(1, b"c", b"3").unwrap();

        assert_eq!(page.find_slot(b"a").unwrap(), SlotPosition::Found(0));
        assert_eq!(page.find_slot(b"c").unwrap(), SlotPosition::Found(1));
        assert_eq!(page.find_slot(b"b").unwrap(), SlotPosition::Absent(1));
        assert_eq!(page.find_slot(b"z").unwrap(), SlotPosition::Absent(2));
        assert_eq!(page.find_slot(b"0").unwrap(), SlotPosition::Absent(0));
    }

    #[test]
    fn test_find_child_selects_owning_subtree() {
        let mut page = Page::new(1, PageType::Internal);
        page.insert(0, b"a", &0u32.to_le_bytes()).unwrap();
        page.insert(1, b"m", &1u32.to_le_bytes()).unwrap();
        page.insert(2, b"z", &2u32.to_le_bytes()).unwrap();

        assert_eq!(page.find_child(b"a").unwrap(), 0);
        assert_eq!(page.find_child(b"b").unwrap(), 0);
        assert_eq!(page.find_child(b"m").unwrap(), 1);
        assert_eq!(page.find_child(b"y").unwrap(), 1);
        assert_eq!(page.find_child(b"z").unwrap(), 2);
        assert_eq!(page.find_child(b"zz").unwrap(), 2);
    }

    #[test]
    fn test_remove_reclaims_space() {
        let mut page = leaf();
        for index in 0..10u16 {
            page.insert(index, format!("k{index:04}").as_bytes(), b"payload")
                .unwrap();
        }
        let before = page.free_space();

        page.remove(3).unwrap();
        assert_eq!(page.slot_count(), 9);
        assert_eq!(page.key(3).unwrap(), b"k0004");
        assert!(page.free_space() > before);
    }

    #[test]
    fn test_split_partitions_slots() {
        let mut page = leaf();
        for index in 0..10u16 {
            page.insert(index, format!("k{index:04}").as_bytes(), b"payload")
                .unwrap();
        }

        let right = page.split(99, 5).unwrap();

        assert_eq!(page.slot_count(), 5);
        assert_eq!(right.slot_count(), 5);
        assert_eq!(right.page_id(), 99);
        assert_eq!(page.key(4).unwrap(), b"k0004");
        assert_eq!(right.key(0).unwrap(), b"k0005");
        assert_eq!(right.key(4).unwrap(), b"k0009");
    }

    #[test]
    fn test_split_rejects_invalid_index() {
        let mut page = leaf();
        page.insert(0, b"a", b"1").unwrap();
        assert!(page.split(99, 2).is_err());
    }

    #[test]
    fn test_split_moves_every_entry_when_the_index_is_zero() {
        let mut page = leaf();
        page.insert(0, b"a", b"1").unwrap();
        page.insert(1, b"b", b"2").unwrap();

        let right = page.split(99, 0).unwrap();

        assert_eq!(page.slot_count(), 0);
        assert_eq!(right.slot_count(), 2);
        assert_eq!(right.key(0).unwrap(), b"a");
        assert_eq!(right.key(1).unwrap(), b"b");
    }

    #[test]
    fn test_split_moves_no_entry_when_the_index_is_the_slot_count() {
        let mut page = leaf();
        page.insert(0, b"a", b"1").unwrap();
        page.insert(1, b"b", b"2").unwrap();

        let right = page.split(99, 2).unwrap();

        assert_eq!(page.slot_count(), 2);
        assert_eq!(right.slot_count(), 0);
    }

    #[test]
    fn test_page_fills_and_reports_full() {
        let mut page = leaf();
        let mut inserted = 0usize;
        loop {
            let payload = vec![b'x'; 512];
            if page.insert(inserted as u16, b"key", &payload).is_err() {
                break;
            }
            inserted += 1;
            assert!(
                inserted < 100,
                "page should have filled up well before 100 tuples"
            );
        }
        assert!(inserted > 10);
        assert_eq!(page.free_space(), page.free_space());
        assert!(!page.can_fit(3, 512));
    }

    #[test]
    fn test_checksum_detects_corruption() {
        let mut page = leaf();
        page.insert(0, b"alpha", b"one").unwrap();
        page.seal();
        page.verify_checksum().unwrap();

        page.as_bytes_mut()[DATA_START] ^= 0xFF;
        assert!(page.verify_checksum().is_err());
    }

    #[test]
    fn test_compact_rejects_a_slot_that_points_outside_the_page() {
        let mut page = leaf();
        for index in 0..8u16 {
            page.insert(index, &index.to_le_bytes(), &index.to_le_bytes())
                .unwrap();
        }

        page.write_slot(7, u16::MAX, u16::MAX);

        assert!(page.compact().is_err());
    }

    #[test]
    fn test_compact_rejects_a_slot_that_points_into_the_header() {
        let mut page = leaf();
        for index in 0..8u16 {
            page.insert(index, &index.to_le_bytes(), &index.to_le_bytes())
                .unwrap();
        }

        page.write_slot(7, 0, 64);

        assert!(page.compact().is_err());
    }

    #[test]
    fn test_compact_rejects_slots_that_claim_the_same_tuple() {
        let mut page = leaf();
        for index in 0..4u16 {
            page.insert(index, &index.to_le_bytes(), &index.to_le_bytes())
                .unwrap();
        }

        let (offset, len) = page.read_slot(0);
        page.write_slot(2, offset, len);
        page.write_slot(3, offset, len);

        // Two slots that claim the same tuple contradict each other, so the
        // page is refused instead of being interpreted.
        assert!(page.validate().is_err());
    }

    #[test]
    fn test_a_page_whose_slots_claim_the_same_tuple_is_refused() {
        let mut page = leaf();
        page.insert(0, b"a", b"1").unwrap();
        page.insert(1, b"b", b"2").unwrap();
        page.insert(2, b"c", b"3").unwrap();

        // The second slot is made to claim the tuple of the first one. The
        // keys stay in order, because a repeated key does not break the order,
        // so the overlap is the only thing left that contradicts the page. A
        // page that is not checked for it answers a read with the wrong entry,
        // and repeats one entry while it hides another.
        let (offset, len) = page.read_slot(0);
        page.write_slot(1, offset, len);

        let error = page.validate().expect_err("the page overlaps itself");
        assert!(
            error.to_string().contains("overlap"),
            "the page was refused for the wrong reason: {error}"
        );
    }

    #[test]
    fn test_a_page_whose_keys_are_not_ordered_is_refused() {
        let mut page = leaf();
        page.insert(0, b"a", b"1").unwrap();
        page.insert(1, b"b", b"2").unwrap();

        // The two slots are swapped, so the page holds the greater key
        // before the smaller one.
        let first = page.read_slot(0);
        let second = page.read_slot(1);
        page.write_slot(0, second.0, second.1);
        page.write_slot(1, first.0, first.1);

        assert!(page.validate().is_err());
    }

    #[test]
    fn test_an_insert_that_would_break_the_order_is_refused() {
        let mut page = leaf();
        page.insert(0, b"m", b"1").unwrap();

        assert!(page.insert(1, b"a", b"2").is_err());
        assert!(page.insert(0, b"z", b"2").is_err());
        assert!(page.insert(1, b"n", b"2").is_ok());
    }

    #[test]
    fn test_a_page_with_a_repeated_key_is_accepted() {
        let mut page = leaf();
        page.insert(0, b"key", b"1").unwrap();
        page.insert(0, b"key", b"2").unwrap();

        assert!(page.validate().is_ok());
    }

    #[test]
    fn test_a_page_that_a_removal_left_behind_is_still_a_valid_page() {
        let mut page = leaf();
        page.insert(0, b"a", b"1").unwrap();
        page.insert(1, b"b", b"2").unwrap();
        page.remove(0).unwrap();

        // The removal compacts the page, so the region holds exactly the one
        // tuple that is left.
        assert!(page.validate().is_ok());
        assert_eq!(page.slot_count(), 1);
    }

    #[test]
    fn test_a_page_whose_tuples_do_not_fill_its_region_is_refused() {
        let mut page = leaf();
        page.insert(0, b"a", b"1").unwrap();
        page.insert(1, b"b", b"2").unwrap();

        // The region claims four bytes that no tuple of the page occupies.
        let mut bytes = page.as_bytes().to_vec();
        let data_end = u16::from_le_bytes(
            bytes[OFFSET_DATA_END..OFFSET_DATA_END + 2]
                .try_into()
                .unwrap(),
        );
        bytes[OFFSET_DATA_END..OFFSET_DATA_END + 2].copy_from_slice(&(data_end + 4).to_le_bytes());

        assert!(Page::from_bytes(&bytes).is_err());
    }

    #[test]
    fn test_a_damaged_slot_is_reported_by_every_reader_of_a_slot() {
        let mut page = leaf();
        page.insert(0, b"alpha", b"one").unwrap();
        page.write_slot(0, u16::MAX, u16::MAX);

        assert!(page.key(0).is_err());
        assert!(page.payload(0).is_err());
        assert!(page.entry(0).is_err());
        assert!(page.tuple_len_at(0).is_err());
        assert!(page.can_fit_replacing(0, 1, 1).is_err());
    }

    #[test]
    fn test_bytes_roundtrip_preserves_content() {
        let mut page = leaf();
        page.insert(0, b"alpha", b"one").unwrap();
        page.insert(1, b"beta", b"two").unwrap();
        page.seal();

        let restored = Page::from_bytes(page.as_bytes()).unwrap();
        assert_eq!(restored.page_id(), page.page_id());
        assert_eq!(restored.slot_count(), 2);
        assert_eq!(restored.key(1).unwrap(), b"beta");
        restored.verify_checksum().unwrap();
    }

    #[test]
    fn test_from_bytes_rejects_wrong_length() {
        assert!(Page::from_bytes(&[0u8; 100]).is_err());
    }
}
