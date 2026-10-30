//! The limits of a store.
//!
//! A store may be limited in how large it may grow, and it may keep a reserve
//! of the filesystem for its own write path. A write that would break either
//! limit is refused before it reaches the log, so that a write that is
//! refused never leaves a record behind that the store will not apply.

use std::path::Path;

use sonic_core::config::{SonicConfig, WalDurability};
use sonic_core::error::{SonicError, StorageError};
use sonic_storage::{BatchOperation, StorageEngine};
use tempfile::TempDir;

/// The size of a value that fills a good part of a page.
const VALUE: usize = 4 * 1024;

fn config(directory: &Path) -> SonicConfig {
    let mut config = SonicConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    config.wal.durability = WalDurability::Async;
    config.memtable.max_size_bytes = 64 * 1024;
    config.buffer_pool.pool_size_pages = 32;
    config
}

fn value(index: u64) -> Vec<u8> {
    let mut bytes = vec![0u8; VALUE];
    bytes[..8].copy_from_slice(&index.to_le_bytes());
    bytes
}

/// The pages that the store holds after `writes` writes of a value that fills
/// a good part of a page.
fn grown_store(writes: u64) -> (TempDir, SonicConfig, u64) {
    let directory = TempDir::new().unwrap();
    let config = config(directory.path());
    let mut engine = StorageEngine::open(&config).unwrap();
    for index in 0..writes {
        engine.put(&index.to_be_bytes(), &value(index)).unwrap();
    }
    engine.flush().unwrap();
    let pages = engine.stats().allocated_pages;
    engine.close().unwrap();
    (directory, config, pages)
}

#[test]
fn a_write_that_would_grow_the_store_past_its_limit_is_refused() {
    let (_directory, config, pages) = grown_store(100);
    assert!(pages > 8, "the store did not grow as the test expects");

    let mut config = config;
    config.storage.max_bytes = pages * sonic_storage::PAGE_SIZE as u64;

    let engine = StorageEngine::open(&config).unwrap();

    // The store is at its limit, so the next write would grow it past the
    // limit and is refused.
    let refused = engine.put(b"over", &value(0));
    match refused {
        Err(SonicError::Storage(StorageError::OutOfDiskSpace { .. })) => {}
        Err(error) => panic!("the write was refused for the wrong reason: {error}"),
        Ok(()) => panic!("the write was not refused"),
    }

    // The store still serves what it holds.
    assert!(engine.get(&0u64.to_be_bytes()).unwrap().is_some());
    assert!(engine.get(b"over").unwrap().is_none());
}

#[test]
fn a_refused_write_does_not_reach_the_log() {
    let (_directory, mut config, pages) = grown_store(100);
    config.storage.max_bytes = pages * sonic_storage::PAGE_SIZE as u64;

    {
        let mut engine = StorageEngine::open(&config).unwrap();
        assert!(engine.put(b"over", &value(0)).is_err());
        engine.close().unwrap();
    }

    // The write was refused before it reached the log, so the store does not
    // hold it after a restart.
    let engine = StorageEngine::open(&config).unwrap();
    assert!(
        engine.get(b"over").unwrap().is_none(),
        "the refused write reached the log"
    );
    assert!(engine.get(&0u64.to_be_bytes()).unwrap().is_some());
}

#[test]
fn a_store_within_its_limit_keeps_writing() {
    let (_directory, mut config, pages) = grown_store(100);
    // The limit leaves room for the pages that the writes below need.
    config.storage.max_bytes = (pages + 64) * sonic_storage::PAGE_SIZE as u64;

    let engine = StorageEngine::open(&config).unwrap();
    for index in 100..150u64 {
        engine
            .put(&index.to_be_bytes(), &value(index))
            .expect("a write inside the limit was refused");
    }
    assert_eq!(engine.count().unwrap(), 150);
}

#[test]
fn a_batch_is_refused_before_a_single_write() {
    let (_directory, mut config, pages) = grown_store(100);
    // The limit leaves room for one page more than the store holds, so that a
    // single write fits and a batch of a hundred does not.
    config.storage.max_bytes = (pages + 2) * sonic_storage::PAGE_SIZE as u64;

    let engine = StorageEngine::open(&config).unwrap();

    engine
        .put(b"single", &value(0))
        .expect("a single write inside the limit was refused");

    let batch: Vec<BatchOperation> = (0..100u64)
        .map(|index| BatchOperation::Put {
            key: index.to_be_bytes().to_vec(),
            value: value(index),
        })
        .collect();
    match engine.write_batch(&batch) {
        Err(SonicError::Storage(StorageError::OutOfDiskSpace { .. })) => {}
        Err(error) => panic!("the batch was refused for the wrong reason: {error}"),
        Ok(()) => panic!("the batch was not refused"),
    }

    // The store still takes a single write after the batch was refused.
    engine
        .put(b"another", &value(0))
        .expect("a single write inside the limit was refused");
}

#[test]
fn the_reserve_of_the_store_keeps_the_filesystem_free() {
    let (_directory, mut config, _pages) = grown_store(20);
    // A reserve that no filesystem can satisfy refuses every write, which is
    // what a filesystem that is nearly full does.
    config.storage.reserve_bytes = 1 << 60;

    let engine = StorageEngine::open(&config).unwrap();
    match engine.put(b"key", &value(0)) {
        Err(SonicError::Storage(StorageError::OutOfDiskSpace { .. })) => {}
        Err(error) => panic!("the write was refused for the wrong reason: {error}"),
        Ok(()) => panic!("the write was not refused"),
    }
}

#[test]
fn a_limit_that_leaves_no_room_is_refused_at_the_start() {
    let directory = TempDir::new().unwrap();
    let mut config = config(directory.path());
    config.storage.max_bytes = 1024;

    match config.validate() {
        Err(SonicError::Config(_)) => {}
        other => panic!("a limit that leaves no room was accepted: {other:?}"),
    }
}

#[test]
fn the_store_makes_room_before_it_refuses_a_write() {
    let (_directory, mut config, pages) = grown_store(100);
    // The store is exactly at its limit, so a write that needs a page of its
    // own does not fit.
    config.storage.max_bytes = pages * sonic_storage::PAGE_SIZE as u64;

    let engine = StorageEngine::open(&config).unwrap();

    // The deletions sit in the memtable. The tree has not merged them yet, so
    // the free list is empty and the store is still at its limit. A deletion
    // never grows the store, so it is accepted.
    for index in 0..90u64 {
        engine.delete(&index.to_be_bytes()).unwrap();
    }
    assert_eq!(
        engine.stats().free_pages,
        0,
        "the free list is not empty yet"
    );

    // The write needs a page of its own. The engine makes room first: it
    // flushes the deletions into the tree, the tree merges the leaves that
    // became empty, and the pages they release join the free list. The write
    // then fits, and the store never grows past its limit.
    engine
        .put(b"new", &value(0))
        .expect("the engine did not make room for the write");
    assert!(
        engine.stats().free_pages > 0,
        "the merges of the deletions released no pages"
    );
    assert!(
        engine.stats().store_bytes <= pages * sonic_storage::PAGE_SIZE as u64,
        "the store grew past its limit"
    );
}

#[test]
fn the_engine_reports_the_footprint_of_the_store() {
    let (_directory, config, pages) = grown_store(100);
    let engine = StorageEngine::open(&config).unwrap();
    let stats = engine.stats();

    assert_eq!(stats.store_bytes, pages * sonic_storage::PAGE_SIZE as u64);
    assert!(
        stats.store_file_bytes >= stats.store_bytes,
        "the file of the store is smaller than the data that it holds"
    );
    assert!(stats.wal_bytes > 0, "the log holds no bytes");
    assert!(
        stats.free_bytes > 0,
        "the free space of the filesystem is unknown"
    );
}
