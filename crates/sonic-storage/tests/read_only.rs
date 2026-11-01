//! A store that is opened for reading.
//!
//! A reader holds the store in shared, so that readers may share it and a
//! writer is kept out. It never writes: it holds no log, it never checkpoints,
//! and it refuses every write. What it answers is the store as of its last
//! checkpoint, and a checkpoint that a crash left behind is served from the
//! staging area, so that the reader never shows a store that is older than the
//! newest complete image of it.

use std::path::Path;

use sonic_core::config::{SonicConfig, WalDurability};
use sonic_core::error::{SonicError, StorageError};
use sonic_storage::{DoubleWriteBuffer, Page, StorageEngine};
use tempfile::TempDir;

const VALUE: &[u8] = b"VALUE-ONE";

fn config(directory: &Path) -> SonicConfig {
    let mut config = SonicConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    config.wal.durability = WalDurability::Async;
    config.memtable.max_size_bytes = 64 * 1024;
    config.buffer_pool.pool_size_pages = 16;
    config
}

fn reading(directory: &Path) -> SonicConfig {
    let mut config = config(directory);
    config.storage.read_only = true;
    config
}

/// A store that holds one key, and the directory that holds it.
fn store_with_one_key() -> (TempDir, SonicConfig) {
    let directory = TempDir::new().unwrap();
    let config = config(directory.path());
    {
        let mut engine = StorageEngine::open(&config).unwrap();
        engine.put(b"key", VALUE).unwrap();
        engine.close().unwrap();
    }
    (directory, config)
}

#[test]
fn a_store_opened_for_reading_serves_the_data_it_holds() {
    let (directory, _config) = store_with_one_key();

    let engine = StorageEngine::open(&reading(directory.path())).unwrap();

    assert!(engine.is_read_only());
    assert_eq!(engine.get(b"key").unwrap().as_deref(), Some(VALUE));
    assert_eq!(engine.count().unwrap(), 1);

    let entries = engine.scan(b"", None).unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].0, b"key".to_vec());
    assert_eq!(entries[0].1, VALUE.to_vec());
}

#[test]
fn every_write_on_a_store_opened_for_reading_is_refused() {
    let (directory, _config) = store_with_one_key();

    let engine = StorageEngine::open(&reading(directory.path())).unwrap();

    let outcomes = [
        engine.put(b"other", b"value").map(|_| ()),
        engine.delete(b"key").map(|_| ()),
        engine
            .write_batch(&[sonic_storage::BatchOperation::Put {
                key: b"other".to_vec(),
                value: b"value".to_vec(),
            }])
            .map(|_| ()),
        engine.flush(),
    ];

    for outcome in outcomes {
        match outcome {
            Err(SonicError::Storage(StorageError::StoreIsReadOnly)) => {}
            Err(error) => panic!(
                "a write on a store that is read only was refused for the wrong reason: {error}"
            ),
            Ok(()) => panic!("a write on a store that is read only was not refused"),
        }
    }

    // The store that was read still holds what it held.
    assert_eq!(engine.get(b"key").unwrap().as_deref(), Some(VALUE));
    assert_eq!(engine.get(b"other").unwrap(), None);
}

#[test]
fn a_store_opened_for_reading_changes_nothing() {
    let (directory, _config) = store_with_one_key();

    let store = directory.path().join("data.db");
    let before = std::fs::read(&store).unwrap();
    let segments = |directory: &Path| {
        let mut names: Vec<String> = std::fs::read_dir(directory.join("wal"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    };
    let segments_before = segments(directory.path());

    {
        let engine = StorageEngine::open(&reading(directory.path())).unwrap();
        assert_eq!(engine.get(b"key").unwrap().as_deref(), Some(VALUE));
        let _ = engine.scan(b"", None).unwrap();
    }

    assert_eq!(before, std::fs::read(&store).unwrap());
    assert_eq!(segments_before, segments(directory.path()));
}

#[test]
fn two_readers_share_a_store_and_a_writer_cannot_join_them() {
    let (directory, config) = store_with_one_key();

    let first = StorageEngine::open(&reading(directory.path())).unwrap();
    let second = StorageEngine::open(&reading(directory.path())).unwrap();

    assert_eq!(first.get(b"key").unwrap().as_deref(), Some(VALUE));
    assert_eq!(second.get(b"key").unwrap().as_deref(), Some(VALUE));

    // A writer changes the shape of the tree while it runs, so it is kept out
    // of a store that a reader holds.
    match StorageEngine::open(&config) {
        Err(SonicError::Storage(StorageError::StoreLocked(_))) => {}
        Err(error) => panic!("a writer was refused for the wrong reason: {error}"),
        Ok(_) => panic!("a writer opened a store that a reader holds"),
    }
}

#[test]
fn a_store_that_does_not_exist_cannot_be_opened_for_reading() {
    let directory = TempDir::new().unwrap();

    match StorageEngine::open(&reading(&directory.path().join("missing"))) {
        Err(SonicError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => {
            panic!("a store that does not exist was refused for the wrong reason: {error}")
        }
        Ok(_) => panic!("a store that does not exist was opened for reading"),
    }
}

/// The page of the store that holds `value`, the bytes of the store, and the
/// place of the value inside the page.
fn page_holding(directory: &Path, value: &[u8]) -> (Vec<u8>, usize, usize) {
    let bytes = std::fs::read(directory.join("data.db")).unwrap();
    let page_size = sonic_storage::PAGE_SIZE;
    for offset in (0..bytes.len()).step_by(page_size) {
        let page = &bytes[offset..offset + page_size];
        if let Some(place) = page.windows(value.len()).position(|window| window == value) {
            return (bytes.clone(), offset, place);
        }
    }
    panic!("the store holds no page with the value");
}

#[test]
fn a_reader_serves_a_checkpoint_that_names_pages_the_file_does_not_hold() {
    let (directory, _config) = store_with_one_key();
    let data_file = directory.path().join("data.db");

    // A checkpoint that added a page stages the page and a metadata page whose
    // page count names it, but a crash before the copy into the store leaves
    // the file one page short. The checkpoint is still the newest complete
    // image, so the reader has to open it instead of refusing the page count.
    let region = sonic_storage::MmapRegion::open(&data_file).unwrap();
    let allocated = region.page_count() as u64;
    let meta = sonic_storage::MetaPage::decode(&region.read_page(0).unwrap()).unwrap();

    let mut extra = Page::new(allocated, sonic_storage::PageType::Leaf);
    extra.insert(0, b"extra", b"value").unwrap();
    extra.bump_version();
    extra.seal();

    let forged = sonic_storage::MetaPage {
        page_count: allocated + 1,
        version: meta.version + 1,
        ..meta
    };

    let staging = DoubleWriteBuffer::open(&directory.path().join("doublewrite.db")).unwrap();
    staging.stage(&[extra, forged.encode()]).unwrap();
    staging.commit().unwrap();

    let reader = StorageEngine::open(&reading(directory.path())).unwrap();
    assert_eq!(reader.get(b"key").unwrap().as_deref(), Some(VALUE));
}

#[cfg(unix)]
#[test]
fn a_reader_opens_a_store_that_only_its_owner_may_write() {
    use std::os::unix::fs::PermissionsExt;

    let (directory, _config) = store_with_one_key();
    let lock = directory.path().join("LOCK");

    std::fs::set_permissions(&lock, std::fs::Permissions::from_mode(0o400)).unwrap();
    std::fs::set_permissions(directory.path(), std::fs::Permissions::from_mode(0o500)).unwrap();

    let opened = StorageEngine::open(&reading(directory.path()));

    // Restore the permissions before the assertion, so a failure still lets
    // the temporary directory remove itself.
    std::fs::set_permissions(directory.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::set_permissions(&lock, std::fs::Permissions::from_mode(0o600)).unwrap();

    let reader = opened.expect("a reader needed the permission to write to open the store");
    assert_eq!(reader.get(b"key").unwrap().as_deref(), Some(VALUE));
}

#[test]
fn a_reader_serves_the_checkpoint_that_the_store_has_not_received() {
    let (directory, config) = store_with_one_key();

    // A checkpoint that committed before a crash and that the store has not
    // received is the newest complete image of the store. It is staged into
    // the staging area with a value that the store file does not hold, which
    // is what a crash between the commit of the checkpoint and its copy into
    // the store leaves behind.
    let (bytes, offset, place) = page_holding(directory.path(), VALUE);
    let mut page = Page::from_bytes(&bytes[offset..offset + sonic_storage::PAGE_SIZE]).unwrap();
    // The checkpoint holds a newer copy of the page than the store file does,
    // which is what a crash between the commit of the checkpoint and its copy
    // into the store leaves behind.
    page.bump_version();
    page.as_bytes_mut()[place..place + VALUE.len()].copy_from_slice(b"VALUE-TWO");
    page.seal();

    let staging = DoubleWriteBuffer::open(&directory.path().join("doublewrite.db")).unwrap();
    staging.stage(std::slice::from_ref(&page)).unwrap();
    staging.commit().unwrap();

    // The reader shows the checkpoint, not the older store file.
    let reader = StorageEngine::open(&reading(directory.path())).unwrap();
    assert_eq!(
        reader.get(b"key").unwrap().as_deref(),
        Some(b"VALUE-TWO".as_slice()),
        "the reader did not serve the checkpoint that the store had not received"
    );

    // A writer recovers the checkpoint into the store, and then shows it too.
    drop(reader);
    let mut writer = StorageEngine::open(&config).unwrap();
    assert_eq!(
        writer.get(b"key").unwrap().as_deref(),
        Some(b"VALUE-TWO".as_slice()),
        "the recovery did not copy the checkpoint into the store"
    );
    writer.close().unwrap();
}
