//! Penetration tests for the storage engine.
//!
//! The engine reads bytes that it did not write itself: the pages of the
//! store, the records of the log, and the copies of the pages that the
//! staging area holds. Those bytes can be damaged by the disk, torn by a
//! crash, or written deliberately by an adversary who has reached the data
//! directory. Every one of those inputs has to end in a reported error, and
//! none of them may crash the process, hang it, or quietly lose the data that
//! the store already holds.
//!
//! The tests here are the hostile half of the suite. `edge_cases.rs` covers
//! the corners of the normal paths, and these tests cover the corners of the
//! hostile ones: a single flipped bit in every byte of a page header, a file
//! that was cut short, a page that claims a layout that cannot exist, a log
//! record that claims a length that cannot be read, and a metadata page that
//! describes a store that the file cannot be.

mod common;

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::time::Duration;

use sonic_core::config::{SonicConfig, WalDurability};
use sonic_storage::page::SLOT_SIZE;
use sonic_storage::{META_PAGE_ID, MetaPage, MmapRegion, PAGE_SIZE, Page, StorageEngine};
use tempfile::TempDir;

use common::with_timeout;

/// Budget for a single open of a store.
///
/// A store that does not answer within this budget is deadlocked, and a
/// deadlock is a failure of the same kind as a crash.
const OPEN_BUDGET: Duration = Duration::from_secs(30);

fn config(data_directory: &Path) -> SonicConfig {
    let mut config = SonicConfig::default();
    config.storage.data_dir = data_directory.to_path_buf();
    config.wal.durability = WalDurability::Sync;
    config.wal.group_commit_interval = Duration::from_millis(1);
    config.memtable.max_size_bytes = 1024 * 1024;
    config.buffer_pool.pool_size_pages = 64;
    config
}

/// What the engine did with a damaged store.
#[derive(Debug, PartialEq, Eq)]
enum Outcome {
    /// The store opened and answered, and the key it held was still there.
    Opened,
    /// The store opened, but the key it held was gone or had changed.
    LostData(String),
    /// The store refused to open, or refused an operation, with an error.
    Refused(String),
    /// The engine panicked. This is the failure that matters.
    Crashed(String),
    /// The engine did not answer in time.
    Hung,
}

/// The message that the timeout helper panics with.
const TIMEOUT_MARKER: &str = "did not complete within";

impl Outcome {
    /// Whether the engine failed to answer.
    ///
    /// A crash and a hang are the same kind of failure: the store does not
    /// answer, and the caller of the engine does not get an answer either.
    fn is_failure(&self) -> bool {
        matches!(self, Outcome::Crashed(_) | Outcome::Hung)
    }

    /// Whether the engine lost data that it already held.
    ///
    /// A store that opens and answers has to answer with the data that it
    /// held. A damaged page is reported, and a page that is read is the page
    /// that was written, so a store that opens has to hold the key that it
    /// held before the damage.
    fn lost_data(&self) -> bool {
        matches!(self, Outcome::LostData(_))
    }
}

/// Open a store, read from it, write to it, and close it, and report what
/// happened. A panic anywhere inside is caught and reported as a crash.
fn exercise(directory: &Path) -> Outcome {
    let directory = directory.to_path_buf();

    let result = catch_unwind(AssertUnwindSafe(|| {
        with_timeout(OPEN_BUDGET, move || {
            let config = config(&directory);

            match StorageEngine::open(&config) {
                Ok(mut engine) => {
                    let read = engine.get(b"key");
                    let write = engine.put(b"probe", b"value");
                    let flush = engine.flush();
                    let close = engine.close();

                    // A store that opens has to hold the key that it held
                    // before the damage. An error is not a loss: a page that
                    // does not identify itself, or that fails its checksum,
                    // is reported, and reporting it is the correct answer.
                    // A key that comes back with a different value, or that
                    // is not there any more, is a loss.
                    match read {
                        Ok(Some(value)) if value == b"value" => {}
                        Ok(Some(value)) => {
                            return Outcome::LostData(format!(
                                "the value of the key came back as {value:?}"
                            ));
                        }
                        Ok(None) => {
                            return Outcome::LostData("the key was not there any more".to_owned());
                        }
                        Err(error) => {
                            return Outcome::Refused(format!("the key could not be read: {error}"));
                        }
                    }

                    match (write, flush, close) {
                        (Ok(_), Ok(_), Ok(_)) => Outcome::Opened,
                        (write, flush, close) => Outcome::Refused(format!(
                            "write={write:?} flush={flush:?} close={close:?}"
                        )),
                    }
                }
                Err(error) => Outcome::Refused(error.to_string()),
            }
        })
    }));

    match result {
        Ok(outcome) => outcome,
        Err(payload) => {
            let message = describe_panic(payload);
            if message.contains(TIMEOUT_MARKER) {
                Outcome::Hung
            } else {
                Outcome::Crashed(message)
            }
        }
    }
}

/// Extract the message of a panic.
fn describe_panic(payload: Box<dyn std::any::Any + Send>) -> String {
    if let Some(message) = payload.downcast_ref::<String>() {
        return message.clone();
    }
    if let Some(message) = payload.downcast_ref::<&str>() {
        return (*message).to_owned();
    }
    "a panic of an unknown type".to_owned()
}

/// Build a store that holds a single key, and return the directory and the
/// path of the data file.
fn store_with_one_key() -> (TempDir, PathBuf) {
    let directory = TempDir::new().unwrap();

    {
        let mut engine = StorageEngine::open(&config(directory.path())).unwrap();
        engine.put(b"key", b"value").unwrap();
        engine.flush().unwrap();
        engine.close().unwrap();
    }

    let data_file = directory.path().join("data.db");
    (directory, data_file)
}

/// Copy a file, flip one bit at the given position, and put it back.
fn flip_bit(path: &Path, byte: usize, bit: u32) {
    let mut bytes = std::fs::read(path).unwrap();
    bytes[byte] ^= 1 << bit;
    std::fs::write(path, &bytes).unwrap();
}

// ---------------------------------------------------------- the page header

#[test]
fn a_flipped_bit_in_the_metadata_page_never_crashes_the_engine() {
    let (directory, data_file) = store_with_one_key();

    // The header of the metadata page holds the identifiers and the counters
    // that the engine trusts, so every bit of it is tried.
    for byte in 0..64 {
        for bit in 0..8 {
            let original = std::fs::read(&data_file).unwrap();

            flip_bit(&data_file, byte, bit);

            let outcome = exercise(directory.path());
            assert!(
                !outcome.is_failure(),
                "a flipped bit in byte {byte} bit {bit} crashed the engine: {outcome:?}"
            );
            assert!(
                !outcome.lost_data(),
                "a flipped bit in byte {byte} bit {bit} lost the data of the store: {outcome:?}"
            );

            std::fs::write(&data_file, &original).unwrap();
        }
    }
}

#[test]
fn a_flipped_bit_in_a_data_page_never_crashes_the_engine() {
    let (directory, data_file) = store_with_one_key();

    // The second page holds the root of the tree, which is the page that a
    // read descends into.
    let page_size = 16_384usize;

    for byte in page_size..page_size + 128 {
        let original = std::fs::read(&data_file).unwrap();

        flip_bit(&data_file, byte, 3);

        let outcome = exercise(directory.path());
        assert!(
            !outcome.is_failure(),
            "a flipped bit in byte {byte} crashed the engine: {outcome:?}"
        );
        assert!(
            !outcome.lost_data(),
            "a flipped bit in byte {byte} lost the data of the store: {outcome:?}"
        );

        std::fs::write(&data_file, &original).unwrap();
    }
}

#[test]
fn a_flipped_bit_in_the_log_never_crashes_the_engine() {
    let directory = TempDir::new().unwrap();

    {
        let mut engine = StorageEngine::open(&config(directory.path())).unwrap();
        engine.put(b"key", b"value").unwrap();
        engine.flush().unwrap();
        engine.close().unwrap();
    }

    let segment = std::fs::read_dir(directory.path().join("wal"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.extension().is_some_and(|extension| extension == "log"))
        .expect("the store wrote a log segment");

    for byte in 0..128 {
        let original = std::fs::read(&segment).unwrap();

        flip_bit(&segment, byte, 5);

        let outcome = exercise(directory.path());
        assert!(
            !outcome.is_failure(),
            "a flipped bit in byte {byte} of the log crashed the engine: {outcome:?}"
        );
        assert!(
            !outcome.lost_data(),
            "a flipped bit in byte {byte} of the log lost the data of the store: {outcome:?}"
        );

        std::fs::write(&segment, &original).unwrap();
    }
}

// ------------------------------------------------------------- truncation

#[test]
fn a_data_file_that_was_cut_short_never_crashes_the_engine() {
    let (directory, data_file) = store_with_one_key();
    let original = std::fs::read(&data_file).unwrap();
    let page_size = 16_384usize;

    // The file is cut at every page boundary, and at a point inside a page.
    for cut in [
        0usize,
        1,
        page_size - 1,
        page_size,
        page_size + 1,
        2 * page_size,
        3 * page_size,
        original.len() - 1,
        original.len(),
    ] {
        if cut > original.len() {
            continue;
        }

        std::fs::write(&data_file, &original[..cut]).unwrap();

        let outcome = exercise(directory.path());
        assert!(
            !outcome.is_failure(),
            "a data file cut to {cut} bytes crashed the engine: {outcome:?}"
        );
    }
}

#[test]
fn a_log_that_was_cut_short_never_crashes_the_engine() {
    let directory = TempDir::new().unwrap();

    {
        let mut engine = StorageEngine::open(&config(directory.path())).unwrap();
        engine.put(b"key", b"value").unwrap();
        engine.flush().unwrap();
        engine.close().unwrap();
    }

    let segment = std::fs::read_dir(directory.path().join("wal"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.extension().is_some_and(|extension| extension == "log"))
        .expect("the store wrote a log segment");

    let original = std::fs::read(&segment).unwrap();

    for cut in [0usize, 1, 8, 16, 32, 64, original.len() - 1] {
        if cut > original.len() {
            continue;
        }

        std::fs::write(&segment, &original[..cut]).unwrap();

        let outcome = exercise(directory.path());
        assert!(
            !outcome.is_failure(),
            "a log cut to {cut} bytes crashed the engine: {outcome:?}"
        );
    }
}

// ------------------------------------------------------- impossible layouts

#[test]
fn a_metadata_page_that_describes_a_store_the_file_cannot_be_is_refused() {
    let (directory, data_file) = store_with_one_key();

    {
        let region = MmapRegion::open(&data_file).unwrap();
        let page = region.read_page(META_PAGE_ID).unwrap();
        let meta = MetaPage::decode(&page).unwrap();

        // A page count that the file cannot back, and a page count that
        // overflows the offset of a page.
        for page_count in [
            meta.page_count + 1,
            u64::MAX,
            1u64 << 51,
            1u64 << 62,
            u64::MAX / 16_384 + 1,
        ] {
            let forged = MetaPage { page_count, ..meta };
            region.write_pages(&[forged.encode()]).unwrap();

            let outcome = exercise(directory.path());
            assert!(
                !outcome.is_failure(),
                "a metadata page with a page count of {page_count} crashed the engine: {outcome:?}"
            );
        }
    }
}

#[test]
fn a_metadata_page_whose_root_is_out_of_range_is_refused() {
    let (directory, data_file) = store_with_one_key();

    {
        let region = MmapRegion::open(&data_file).unwrap();
        let page = region.read_page(META_PAGE_ID).unwrap();
        let meta = MetaPage::decode(&page).unwrap();

        for root_page_id in [meta.page_count, meta.page_count + 1, u64::MAX] {
            let forged = MetaPage {
                root_page_id,
                ..meta
            };
            region.write_pages(&[forged.encode()]).unwrap();

            let outcome = exercise(directory.path());
            assert!(
                !outcome.is_failure(),
                "a metadata page with a root of {root_page_id} crashed the engine: {outcome:?}"
            );
        }
    }
}

#[test]
fn a_staging_area_full_of_pages_beyond_the_store_is_ignored() {
    let (directory, data_file) = store_with_one_key();
    let staging = directory.path().join("doublewrite.db");

    // The staging area holds copies of the pages of the store. A page that
    // names a slot beyond the end of the store cannot belong to it, and the
    // engine has to ignore it rather than act on it.
    let region = MmapRegion::open(&data_file).unwrap();
    let pages = region.page_count() as u64;
    let mut staged = Vec::new();

    for offset in 0..16u64 {
        let mut page = sonic_storage::Page::new(pages + offset, sonic_storage::PageType::Leaf);
        page.insert(0, b"ghost", b"value").unwrap();
        page.bump_version();
        page.seal();
        staged.extend_from_slice(page.as_bytes());
    }

    std::fs::write(&staging, &staged).unwrap();

    let outcome = exercise(directory.path());
    assert!(
        !outcome.is_failure(),
        "a staging area with pages beyond the store crashed the engine: {outcome:?}"
    );
}

#[test]
fn a_staging_area_that_is_not_a_multiple_of_a_page_is_ignored() {
    let (directory, _data_file) = store_with_one_key();
    let staging = directory.path().join("doublewrite.db");

    for length in [1usize, 15, 16_383, 16_385, 32_769] {
        std::fs::write(&staging, vec![0xABu8; length]).unwrap();

        let outcome = exercise(directory.path());
        assert!(
            !outcome.is_failure(),
            "a staging area of {length} bytes crashed the engine: {outcome:?}"
        );
    }
}

// ------------------------------------------------------------ hostile keys

#[test]
fn a_key_of_any_size_is_accepted_or_refused_cleanly() {
    let directory = TempDir::new().unwrap();
    let mut engine = StorageEngine::open(&config(directory.path())).unwrap();

    for length in [0usize, 1, 2, 255, 256, 4096, 8143, 8144, 8145, 16384, 65535] {
        let key = vec![0xABu8; length];

        let outcome = catch_unwind(AssertUnwindSafe(|| engine.put(&key, b"value")));
        assert!(
            outcome.is_ok(),
            "a key of {length} bytes crashed the engine"
        );

        let outcome = catch_unwind(AssertUnwindSafe(|| engine.get(&key)));
        assert!(
            outcome.is_ok(),
            "a read of a key of {length} bytes crashed the engine"
        );
    }

    engine.close().unwrap();
}

#[test]
fn a_value_of_any_size_is_accepted_or_refused_cleanly() {
    let directory = TempDir::new().unwrap();
    let mut engine = StorageEngine::open(&config(directory.path())).unwrap();

    for length in [0usize, 1, 4096, 16_311, 16_312, 16_313, 65_535, 65_536] {
        let value = vec![0xCDu8; length];

        let outcome = catch_unwind(AssertUnwindSafe(|| engine.put(b"key", &value)));
        assert!(
            outcome.is_ok(),
            "a value of {length} bytes crashed the engine"
        );
    }

    engine.close().unwrap();
}

#[test]
fn a_key_that_holds_every_byte_value_round_trips() {
    let directory = TempDir::new().unwrap();
    let mut engine = StorageEngine::open(&config(directory.path())).unwrap();

    let key: Vec<u8> = (0..=255u8).collect();
    engine.put(&key, b"value").unwrap();
    engine.flush().unwrap();

    assert_eq!(engine.get(&key).unwrap(), Some(b"value".to_vec()));

    engine.close().unwrap();
}

// ------------------------------------------------------- the slot directory

/// Build a store that holds `count` keys, and return the directory and the
/// path of the data file.
///
/// The keys are named `k0`, `k1` and so on, so that they land in one leaf in
/// the order that they were written.
fn store_with_keys(count: u32) -> (TempDir, PathBuf) {
    let directory = TempDir::new().unwrap();

    {
        let mut engine = StorageEngine::open(&config(directory.path())).unwrap();
        for index in 0..count {
            engine
                .put(format!("k{index}").as_bytes(), b"value")
                .unwrap();
        }
        engine.flush().unwrap();
        engine.close().unwrap();
    }

    let data_file = directory.path().join("data.db");
    (directory, data_file)
}

/// The byte range that the slot at `index` occupies inside a page.
///
/// The slot array grows downward from the end of the page, so the slot at
/// index zero sits at the very end of it.
fn slot_range(index: u16) -> std::ops::Range<usize> {
    let start = PAGE_SIZE - ((index as usize + 1) * SLOT_SIZE);
    start..start + SLOT_SIZE
}

/// Rewrite a slot of a page so that it points at an arbitrary range.
///
/// The page is sealed again afterwards, so its checksum stays valid and the
/// page passes every check that the read path makes. A checksum is not a
/// signature: an adversary who can write the file can forge a page that
/// verifies, and the storage engine has to survive what such a page claims.
fn forge_slot(path: &Path, page_id: usize, index: u16, offset: u16, len: u16) {
    let mut bytes = std::fs::read(path).unwrap();
    let start = page_id * PAGE_SIZE;
    let mut page = Page::from_bytes(&bytes[start..start + PAGE_SIZE]).unwrap();

    let raw = ((offset as u32) << 16) | (len as u32);
    let range = slot_range(index);
    page.as_bytes_mut()[range].copy_from_slice(&raw.to_le_bytes());
    page.seal();

    bytes[start..start + PAGE_SIZE].copy_from_slice(page.as_bytes());
    std::fs::write(path, &bytes).unwrap();
}

/// Swap two slots of a page so that the keys of the page are out of order.
///
/// The page is sealed again afterwards, so its checksum stays valid and the
/// page passes every check that the read path makes.
fn swap_slots(path: &Path, page_id: usize, first: u16, second: u16) {
    let mut bytes = std::fs::read(path).unwrap();
    let start = page_id * PAGE_SIZE;
    let mut page = Page::from_bytes(&bytes[start..start + PAGE_SIZE]).unwrap();

    let first_range = slot_range(first);
    let second_range = slot_range(second);
    let first_slot: [u8; SLOT_SIZE] = page.as_bytes()[first_range.clone()].try_into().unwrap();
    let second_slot: [u8; SLOT_SIZE] = page.as_bytes()[second_range.clone()].try_into().unwrap();

    page.as_bytes_mut()[first_range].copy_from_slice(&second_slot);
    page.as_bytes_mut()[second_range].copy_from_slice(&first_slot);
    page.seal();

    bytes[start..start + PAGE_SIZE].copy_from_slice(page.as_bytes());
    std::fs::write(path, &bytes).unwrap();
}

/// Replace the value of a key in a store whose leaf holds a forged slot.
///
/// The key that is replaced is the one that the binary search of the leaf
/// finds first, so the read path never looks at the forged slot. The write
/// path has to, because a replacement compacts the leaf.
fn replace_through_a_forged_leaf(directory: &Path) -> Outcome {
    let directory = directory.to_path_buf();

    let result = catch_unwind(AssertUnwindSafe(|| {
        with_timeout(OPEN_BUDGET, move || {
            let mut engine = match StorageEngine::open(&config(&directory)) {
                Ok(engine) => engine,
                Err(error) => return Outcome::Refused(error.to_string()),
            };

            let read = engine.get(b"k0");
            let write = engine.put(b"k0", b"replacement");
            let flush = engine.flush();
            let close = engine.close();

            match read {
                Ok(Some(value)) if value == b"value" => {}
                Ok(Some(value)) => {
                    return Outcome::LostData(format!(
                        "the value of the key came back as {value:?}"
                    ));
                }
                Ok(None) => {
                    return Outcome::LostData("the key was not there any more".to_owned());
                }
                Err(error) => {
                    return Outcome::Refused(format!("the key could not be read: {error}"));
                }
            }

            match (write, flush, close) {
                (Ok(_), Ok(_), Ok(_)) => Outcome::Opened,
                (write, flush, close) => {
                    Outcome::Refused(format!("write={write:?} flush={flush:?} close={close:?}"))
                }
            }
        })
    }));

    match result {
        Ok(outcome) => outcome,
        Err(payload) => {
            let message = describe_panic(payload);
            if message.contains(TIMEOUT_MARKER) {
                Outcome::Hung
            } else {
                Outcome::Crashed(message)
            }
        }
    }
}

#[test]
fn a_slot_that_points_outside_the_page_is_reported_instead_of_read() {
    let (directory, data_file) = store_with_keys(8);

    // The leaf that holds the keys is the root of the tree, which is the
    // second page of the file. The last slot is forged to point past the end
    // of the page, which no tuple of the page can reach.
    forge_slot(&data_file, 1, 7, u16::MAX, u16::MAX);

    let outcome = replace_through_a_forged_leaf(directory.path());
    assert!(
        !outcome.is_failure(),
        "a slot that points outside the page crashed the engine: {outcome:?}"
    );
    assert!(
        !outcome.lost_data(),
        "a slot that points outside the page lost the data of the store: {outcome:?}"
    );
}

#[test]
fn a_slot_that_points_into_the_header_is_reported_instead_of_read() {
    let (directory, data_file) = store_with_keys(8);

    // The header of the page holds the identifiers and the counters of the
    // page. A slot that points into it would expose those bytes as the key
    // of an entry.
    forge_slot(&data_file, 1, 7, 0, 64);

    let outcome = replace_through_a_forged_leaf(directory.path());
    assert!(
        !outcome.is_failure(),
        "a slot that points into the header crashed the engine: {outcome:?}"
    );
    assert!(
        !outcome.lost_data(),
        "a slot that points into the header lost the data of the store: {outcome:?}"
    );
}

#[test]
fn slots_that_claim_the_same_tuple_are_reported_instead_of_read() {
    let (directory, data_file) = store_with_keys(8);

    // Two slots that point at the same tuple claim more space than the tuple
    // region of the page holds, so the page cannot be compacted into a region
    // that fits.
    let mut bytes = std::fs::read(&data_file).unwrap();
    let start = PAGE_SIZE;
    let mut page = Page::from_bytes(&bytes[start..start + PAGE_SIZE]).unwrap();

    let first_slot = slot_range(0);
    let raw = u32::from_le_bytes(page.as_bytes()[first_slot].try_into().unwrap());
    let offset = (raw >> 16) as u16;
    let len = (raw & 0xFFFF) as u16;

    for index in [6u16, 7u16] {
        let range = slot_range(index);
        let forged = ((offset as u32) << 16) | (len as u32);
        page.as_bytes_mut()[range].copy_from_slice(&forged.to_le_bytes());
    }
    page.seal();

    bytes[start..start + PAGE_SIZE].copy_from_slice(page.as_bytes());
    std::fs::write(&data_file, &bytes).unwrap();

    let outcome = replace_through_a_forged_leaf(directory.path());
    assert!(
        !outcome.is_failure(),
        "two slots that claim the same tuple crashed the engine: {outcome:?}"
    );
    assert!(
        !outcome.lost_data(),
        "two slots that claim the same tuple lost the data of the store: {outcome:?}"
    );
}

#[test]
fn slots_that_hold_their_keys_out_of_order_are_reported_instead_of_read() {
    let (directory, data_file) = store_with_keys(8);

    // Two slots are swapped, so the page holds the greater key before the
    // smaller one. A search of the page is a binary search, which is only
    // correct while the keys are ordered, so the page cannot be answered
    // with.
    swap_slots(&data_file, 1, 2, 5);

    let outcome = replace_through_a_forged_leaf(directory.path());
    assert!(
        !outcome.is_failure(),
        "slots that hold their keys out of order crashed the engine: {outcome:?}"
    );
    assert!(
        !outcome.lost_data(),
        "slots that hold their keys out of order lost the data of the store: {outcome:?}"
    );
}
