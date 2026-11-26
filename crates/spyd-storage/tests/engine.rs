//! Integration tests for the durable storage engine.
//!
//! The suite covers the write, read, flush, and recovery paths of the engine
//! together with the corner cases that a crash can expose: a truncated log
//! tail, a store that was interrupted during initialisation, and writes that
//! were still in the log when the process died.

mod common;

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use spyd_core::config::{Environment, SpydConfig, WalDurability};
use spyd_storage::{MAX_TUPLE_SIZE, META_PAGE_ID, MetaPage, MmapRegion, StorageEngine};
use tempfile::TempDir;

// ------------------------------------------------------------------ helpers

fn config(data_directory: &Path) -> SpydConfig {
    let mut config = SpydConfig::default();
    config.storage.data_dir = data_directory.to_path_buf();
    config.wal.durability = WalDurability::Sync;
    config.wal.group_commit_interval = Duration::from_millis(1);
    config.memtable.max_size_bytes = 1024 * 1024;
    config.buffer_pool.pool_size_pages = 256;
    config
}

fn key_of(index: u32) -> Vec<u8> {
    index.to_be_bytes().to_vec()
}

/// Copy a directory tree, producing a point-in-time snapshot of a store.
fn copy_directory(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();

    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());

        if entry.file_type().unwrap().is_dir() {
            copy_directory(&entry.path(), &target);
        } else {
            let mut input = std::fs::File::open(entry.path()).unwrap();
            let mut output = std::fs::File::create(&target).unwrap();
            std::io::copy(&mut input, &mut output).unwrap();
            output.sync_all().unwrap();
        }
    }
}

/// Path of the single write-ahead log segment in a store directory.
fn wal_segment(directory: &Path) -> PathBuf {
    let wal_directory = directory.join("wal");
    let mut segments = std::fs::read_dir(&wal_directory)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|extension| extension == "log"))
        .collect::<Vec<_>>();
    segments.sort();
    assert_eq!(segments.len(), 1, "expected exactly one log segment");
    segments.remove(0)
}

// ------------------------------------------------------------- basic access

#[test]
fn a_written_value_can_be_read_back() {
    let directory = TempDir::new().unwrap();
    let engine = StorageEngine::open(&config(directory.path())).unwrap();

    engine.put(b"alpha", b"one").unwrap();

    assert_eq!(engine.get(b"alpha").unwrap().unwrap(), b"one");
}

#[test]
fn an_unknown_key_is_absent() {
    let directory = TempDir::new().unwrap();
    let engine = StorageEngine::open(&config(directory.path())).unwrap();

    assert!(engine.get(b"missing").unwrap().is_none());
    assert!(!engine.contains_key(b"missing").unwrap());
}

#[test]
fn a_value_can_be_replaced() {
    let directory = TempDir::new().unwrap();
    let engine = StorageEngine::open(&config(directory.path())).unwrap();

    engine.put(b"key", b"first").unwrap();
    engine.put(b"key", b"second").unwrap();

    assert_eq!(engine.get(b"key").unwrap().unwrap(), b"second");
}

#[test]
fn a_deleted_key_disappears() {
    let directory = TempDir::new().unwrap();
    let engine = StorageEngine::open(&config(directory.path())).unwrap();

    engine.put(b"key", b"value").unwrap();
    assert!(engine.delete(b"key").unwrap());

    assert!(engine.get(b"key").unwrap().is_none());
    assert!(!engine.delete(b"key").unwrap());
}

#[test]
fn an_empty_value_is_stored_and_read_back() {
    let directory = TempDir::new().unwrap();
    let engine = StorageEngine::open(&config(directory.path())).unwrap();

    engine.put(b"key", b"").unwrap();

    assert_eq!(engine.get(b"key").unwrap().unwrap(), b"");
}

#[test]
fn an_empty_value_is_not_confused_with_a_deletion() {
    let directory = TempDir::new().unwrap();
    let engine = StorageEngine::open(&config(directory.path())).unwrap();

    engine.put(b"key", b"value").unwrap();
    engine.put(b"key", b"").unwrap();

    assert_eq!(engine.get(b"key").unwrap().unwrap(), b"");

    engine.put(b"other", b"value").unwrap();
    engine.delete(b"other").unwrap();

    assert!(engine.get(b"other").unwrap().is_none());
}

#[test]
fn an_empty_key_is_supported() {
    let directory = TempDir::new().unwrap();
    let engine = StorageEngine::open(&config(directory.path())).unwrap();

    engine.put(b"", b"value").unwrap();

    assert_eq!(engine.get(b"").unwrap().unwrap(), b"value");
}

#[test]
fn a_value_that_does_not_fit_in_a_page_is_rejected() {
    let directory = TempDir::new().unwrap();
    let engine = StorageEngine::open(&config(directory.path())).unwrap();

    let oversized = vec![0xABu8; MAX_TUPLE_SIZE + 1];
    let error = engine.put(b"key", &oversized).unwrap_err();

    assert!(matches!(error, spyd_core::SpydError::InvalidArgument(_)));
    assert!(engine.get(b"key").unwrap().is_none());
}

#[test]
fn a_value_that_exactly_fits_in_a_page_is_accepted() {
    let directory = TempDir::new().unwrap();
    let engine = StorageEngine::open(&config(directory.path())).unwrap();

    let key = b"key";
    let largest = vec![0xABu8; MAX_TUPLE_SIZE - key.len()];
    engine.put(key, &largest).unwrap();

    assert_eq!(engine.get(key).unwrap().unwrap().len(), largest.len());
}

// -------------------------------------------------------------------- scans

#[test]
fn a_scan_returns_the_entries_in_key_order() {
    let directory = TempDir::new().unwrap();
    let engine = StorageEngine::open(&config(directory.path())).unwrap();

    for index in (0..100u32).rev() {
        engine.put(&key_of(index), &index.to_le_bytes()).unwrap();
    }

    let entries = engine.scan(b"", None).unwrap();

    assert_eq!(entries.len(), 100);
    for (position, (key, value)) in entries.iter().enumerate() {
        assert_eq!(key, &key_of(position as u32));
        assert_eq!(value, &(position as u32).to_le_bytes());
    }
}

#[test]
fn a_scan_merges_the_memtable_with_the_row_store() {
    let directory = TempDir::new().unwrap();
    let engine = StorageEngine::open(&config(directory.path())).unwrap();

    for index in 0..50u32 {
        engine.put(&key_of(index), b"persisted").unwrap();
    }
    engine.flush().unwrap();

    for index in 50..100u32 {
        engine.put(&key_of(index), b"buffered").unwrap();
    }

    let entries = engine.scan(b"", None).unwrap();

    assert_eq!(entries.len(), 100);
    assert_eq!(entries[0].1, b"persisted");
    assert_eq!(entries[99].1, b"buffered");
}

#[test]
fn a_scan_hides_a_key_that_was_deleted_after_the_flush() {
    let directory = TempDir::new().unwrap();
    let engine = StorageEngine::open(&config(directory.path())).unwrap();

    engine.put(b"kept", b"value").unwrap();
    engine.put(b"removed", b"value").unwrap();
    engine.flush().unwrap();

    engine.delete(b"removed").unwrap();

    let entries = engine.scan(b"", None).unwrap();

    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].0, b"kept");
}

#[test]
fn a_scan_reports_the_newest_value_of_a_key_that_was_written_twice() {
    let directory = TempDir::new().unwrap();
    let engine = StorageEngine::open(&config(directory.path())).unwrap();

    engine.put(b"key", b"old").unwrap();
    engine.flush().unwrap();
    engine.put(b"key", b"new").unwrap();

    let entries = engine.scan(b"", None).unwrap();

    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].1, b"new");
}

#[test]
fn a_scan_respects_its_bounds() {
    let directory = TempDir::new().unwrap();
    let engine = StorageEngine::open(&config(directory.path())).unwrap();

    for index in 0..100u32 {
        engine.put(&key_of(index), &index.to_le_bytes()).unwrap();
    }

    let entries = engine.scan(&key_of(10), Some(&key_of(20))).unwrap();

    assert_eq!(entries.len(), 10);
    assert_eq!(entries.first().unwrap().0, key_of(10));
    assert_eq!(entries.last().unwrap().0, key_of(19));
}

// ------------------------------------------------------------------ flushing

#[test]
fn a_flush_moves_the_data_into_the_row_store() {
    let directory = TempDir::new().unwrap();
    let engine = StorageEngine::open(&config(directory.path())).unwrap();

    for index in 0..2_000u32 {
        engine.put(&key_of(index), &index.to_le_bytes()).unwrap();
    }

    engine.flush().unwrap();

    assert_eq!(engine.stats().immutable_memtables, 0);
    assert!(engine.stats().flushed_pages > 0);

    for index in 0..2_000u32 {
        assert_eq!(
            engine.get(&key_of(index)).unwrap().unwrap(),
            index.to_le_bytes(),
            "missing key {index}"
        );
    }
}

#[test]
fn the_background_flusher_moves_the_data_into_the_row_store() {
    let directory = TempDir::new().unwrap();
    let mut configuration = config(directory.path());
    configuration.memtable.max_size_bytes = 64 * 1024;

    let engine = StorageEngine::open(&configuration).unwrap();

    for index in 0..4_000u32 {
        engine.put(&key_of(index), &index.to_le_bytes()).unwrap();
    }

    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while std::time::Instant::now() < deadline {
        if engine.stats().immutable_memtables == 0 && engine.stats().flushed_pages > 0 {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }

    assert!(engine.stats().flushed_pages > 0);

    for index in 0..4_000u32 {
        assert_eq!(
            engine.get(&key_of(index)).unwrap().unwrap(),
            index.to_le_bytes(),
            "missing key {index}"
        );
    }
}

// ----------------------------------------------------------------- recovery

#[test]
fn a_store_survives_a_reopen() {
    let directory = TempDir::new().unwrap();

    {
        let mut engine = StorageEngine::open(&config(directory.path())).unwrap();
        for index in 0..500u32 {
            engine.put(&key_of(index), &index.to_le_bytes()).unwrap();
        }
        engine.close().unwrap();
    }

    let engine = StorageEngine::open(&config(directory.path())).unwrap();

    assert_eq!(engine.recovery().mutations_replayed, 0);
    for index in 0..500u32 {
        assert_eq!(
            engine.get(&key_of(index)).unwrap().unwrap(),
            index.to_le_bytes(),
            "missing key {index}"
        );
    }
}

#[test]
fn a_crash_before_the_flush_is_recovered_from_the_log() {
    let directory = TempDir::new().unwrap();
    let live = directory.path().join("live");
    let snapshot = directory.path().join("snapshot");

    {
        let engine = StorageEngine::open(&config(&live)).unwrap();
        for index in 0..500u32 {
            engine.put(&key_of(index), &index.to_le_bytes()).unwrap();
        }

        // Snapshot the store while the writes are still only in the log, which
        // is exactly the state a crash during the flush would leave behind.
        copy_directory(&live, &snapshot);
    }

    let engine = StorageEngine::open(&config(&snapshot)).unwrap();

    assert_eq!(engine.recovery().mutations_replayed, 500);
    for index in 0..500u32 {
        assert_eq!(
            engine.get(&key_of(index)).unwrap().unwrap(),
            index.to_le_bytes(),
            "missing key {index}"
        );
    }
}

#[test]
fn a_crash_after_a_delete_is_recovered_from_the_log() {
    let directory = TempDir::new().unwrap();
    let live = directory.path().join("live");
    let snapshot = directory.path().join("snapshot");

    {
        let engine = StorageEngine::open(&config(&live)).unwrap();
        engine.put(b"kept", b"value").unwrap();
        engine.put(b"removed", b"value").unwrap();
        engine.delete(b"removed").unwrap();

        copy_directory(&live, &snapshot);
    }

    let engine = StorageEngine::open(&config(&snapshot)).unwrap();

    assert_eq!(engine.get(b"kept").unwrap().unwrap(), b"value");
    assert!(engine.get(b"removed").unwrap().is_none());
}

#[test]
fn a_torn_log_tail_does_not_hide_the_records_before_it() {
    let directory = TempDir::new().unwrap();
    let live = directory.path().join("live");
    let snapshot = directory.path().join("snapshot");

    {
        let engine = StorageEngine::open(&config(&live)).unwrap();
        for index in 0..100u32 {
            engine.put(&key_of(index), &index.to_le_bytes()).unwrap();
        }

        copy_directory(&live, &snapshot);
    }

    // Write a partial frame behind the last record, which is what a crash
    // in the middle of an append leaves. The segment is zero-filled ahead of
    // the writer, so that place is the logical end, not the end of the file.
    let segment = wal_segment(&snapshot);
    let mut bytes = std::fs::read(&segment).unwrap();
    let end = common::logical_end(&segment);
    bytes[end..end + 37].fill(0xAB);
    std::fs::write(&segment, &bytes).unwrap();

    let engine = StorageEngine::open(&config(&snapshot)).unwrap();

    assert!(engine.recovery().truncated_tail);
    for index in 0..100u32 {
        assert_eq!(
            engine.get(&key_of(index)).unwrap().unwrap(),
            index.to_le_bytes(),
            "missing key {index}"
        );
    }
}

#[test]
fn a_corrupted_metadata_page_is_reported_rather_than_ignored() {
    let directory = TempDir::new().unwrap();

    {
        let mut engine = StorageEngine::open(&config(directory.path())).unwrap();
        engine.put(b"key", b"value").unwrap();
        engine.close().unwrap();
    }

    let store_file = directory.path().join("data.db");
    let mut bytes = std::fs::read(&store_file).unwrap();
    bytes[64] = b'X';
    std::fs::write(&store_file, &bytes).unwrap();

    assert!(StorageEngine::open(&config(directory.path())).is_err());
}

#[test]
fn a_store_that_was_never_initialised_is_created_on_open() {
    let directory = TempDir::new().unwrap();

    let engine = StorageEngine::open(&config(directory.path())).unwrap();

    assert!(engine.recovery().initialized);
    engine.put(b"key", b"value").unwrap();
    assert_eq!(engine.get(b"key").unwrap().unwrap(), b"value");
}

// ------------------------------------------------------------- concurrency

#[test]
fn concurrent_writers_do_not_lose_a_record() {
    let directory = TempDir::new().unwrap();
    let mut configuration = config(directory.path());
    configuration.memtable.max_size_bytes = 32 * 1024;

    let engine = Arc::new(StorageEngine::open(&configuration).unwrap());

    let mut handles = Vec::new();
    for worker in 0..8u64 {
        let engine = Arc::clone(&engine);
        handles.push(std::thread::spawn(move || {
            for index in 0..250u64 {
                let key = (worker * 1_000 + index).to_be_bytes();
                let value = (worker * 1_000 + index).to_le_bytes();
                engine.put(&key, &value).unwrap();
            }
        }));
    }

    for handle in handles {
        handle.join().unwrap();
    }

    engine.flush().unwrap();

    for worker in 0..8u64 {
        for index in 0..250u64 {
            let key = (worker * 1_000 + index).to_be_bytes();
            let value = (worker * 1_000 + index).to_le_bytes();
            assert_eq!(
                engine.get(&key).unwrap().unwrap(),
                value,
                "missing key {worker}/{index}"
            );
        }
    }
}

#[test]
fn concurrent_writers_and_a_flush_agree_on_the_final_state() {
    let directory = TempDir::new().unwrap();
    let mut configuration = config(directory.path());
    configuration.memtable.max_size_bytes = 16 * 1024;

    let engine = Arc::new(StorageEngine::open(&configuration).unwrap());

    let writer = {
        let engine = Arc::clone(&engine);
        std::thread::spawn(move || {
            for index in 0..4_000u64 {
                let key = index.to_be_bytes();
                let value = index.to_le_bytes();
                engine.put(&key, &value).unwrap();
            }
        })
    };

    for _ in 0..20 {
        engine.flush().unwrap();
        std::thread::sleep(Duration::from_millis(1));
    }

    writer.join().unwrap();
    engine.flush().unwrap();

    let expected = 4_000u64;
    assert_eq!(engine.count().unwrap(), expected);

    for index in 0..expected {
        assert_eq!(
            engine.get(&index.to_be_bytes()).unwrap().unwrap(),
            index.to_le_bytes(),
            "missing key {index}"
        );
    }
}

#[test]
fn a_reader_sees_a_write_that_has_not_been_flushed_yet() {
    let directory = TempDir::new().unwrap();
    let engine = StorageEngine::open(&config(directory.path())).unwrap();

    engine.put(b"key", b"value").unwrap();

    assert_eq!(engine.get(b"key").unwrap().unwrap(), b"value");
    assert!(engine.stats().memtable_bytes > 0);
}

// ----------------------------------------------------------------- security

#[test]
fn a_production_configuration_without_security_controls_is_refused() {
    let directory = TempDir::new().unwrap();
    let mut configuration = config(directory.path());
    configuration.environment = Environment::Production;

    assert!(StorageEngine::open(&configuration).is_err());
}

#[test]
fn a_production_configuration_with_security_controls_is_accepted() {
    let directory = TempDir::new().unwrap();
    let mut configuration = config(directory.path());
    configuration.environment = Environment::Production;
    configuration.security.rls_enabled = true;
    configuration.security.audit_enabled = true;
    configuration.security.rbac_enabled = true;
    configuration.security.master_key_path = Some("/nonexistent/master.key".to_owned());
    configuration.network.tls_enabled = true;
    configuration.network.tls_cert_path = Some("/nonexistent/cert.pem".to_owned());
    configuration.network.tls_key_path = Some("/nonexistent/key.pem".to_owned());
    configuration.network.mtls_enabled = true;
    configuration.network.mtls_ca_path = Some("/nonexistent/ca.pem".to_owned());
    configuration.storage.sync_writes = true;
    configuration.wal.durability = WalDurability::Sync;

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(directory.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    }

    assert!(StorageEngine::open(&configuration).is_ok());
}

#[test]
fn the_store_creates_its_files_for_the_owner_only() {
    let directory = TempDir::new().unwrap();
    let engine = StorageEngine::open(&config(directory.path())).unwrap();
    engine.put(b"key", b"value").unwrap();
    engine.flush().unwrap();
    drop(engine);

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;

        let mode = |path: &Path| std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
        let wal_directory = directory.path().join("wal");
        let data_file = directory.path().join("data.db");

        assert_eq!(
            mode(&wal_directory),
            0o700,
            "the log directory is reachable by other users"
        );
        assert_eq!(
            mode(&data_file),
            0o600,
            "the data file is readable by other users"
        );

        for entry in std::fs::read_dir(&wal_directory).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_file() {
                assert_eq!(
                    mode(&entry.path()),
                    0o600,
                    "a log segment is readable by other users"
                );
            }
        }
    }
}

#[test]
fn a_production_store_refuses_to_start_when_its_staging_area_is_readable_by_others() {
    let directory = TempDir::new().unwrap();
    let mut configuration = config(directory.path());
    configuration.environment = Environment::Production;
    configuration.security.rls_enabled = true;
    configuration.security.audit_enabled = true;
    configuration.security.rbac_enabled = true;
    configuration.security.master_key_path = Some("/nonexistent/master.key".to_owned());
    configuration.network.tls_enabled = true;
    configuration.network.tls_cert_path = Some("/nonexistent/cert.pem".to_owned());
    configuration.network.tls_key_path = Some("/nonexistent/key.pem".to_owned());
    configuration.network.mtls_enabled = true;
    configuration.network.mtls_ca_path = Some("/nonexistent/ca.pem".to_owned());
    configuration.storage.sync_writes = true;
    configuration.wal.durability = WalDurability::Sync;

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(directory.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    }

    // The staging area holds complete copies of the pages, so it has to be as
    // private as the store file itself.
    let staging = directory.path().join("doublewrite.db");
    std::fs::write(&staging, b"").unwrap();

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&staging, std::fs::Permissions::from_mode(0o644)).unwrap();
    }

    // POSIX mode bits are what leak a staging area to the group or to other
    // users. A Windows file is guarded by an ACL and has no such bits, so the
    // mode rule must not misfire there — the assertion is that the store is
    // never refused *for this reason*, whatever else it may object to.
    let outcome = StorageEngine::open(&configuration);
    #[cfg(unix)]
    assert!(
        matches!(
            outcome,
            Err(spyd_core::SpydError::Security(
                spyd_core::error::SecurityError::InsecurePermissions(_)
            ))
        ),
        "a production store started with a staging area that other users can read"
    );
    #[cfg(not(unix))]
    assert!(
        !matches!(
            outcome,
            Err(spyd_core::SpydError::Security(
                spyd_core::error::SecurityError::InsecurePermissions(_)
            ))
        ),
        "a staging area with no POSIX mode bits was refused as insecure"
    );
}

#[test]
fn a_production_store_refuses_to_start_when_its_directory_is_reachable_by_others() {
    let directory = TempDir::new().unwrap();
    let mut configuration = config(directory.path());
    configuration.environment = Environment::Production;
    configuration.security.rls_enabled = true;
    configuration.security.audit_enabled = true;
    configuration.security.rbac_enabled = true;
    configuration.security.master_key_path = Some("/nonexistent/master.key".to_owned());
    configuration.network.tls_enabled = true;
    configuration.network.tls_cert_path = Some("/nonexistent/cert.pem".to_owned());
    configuration.network.tls_key_path = Some("/nonexistent/key.pem".to_owned());
    configuration.network.mtls_enabled = true;
    configuration.network.mtls_ca_path = Some("/nonexistent/ca.pem".to_owned());
    configuration.storage.sync_writes = true;
    configuration.wal.durability = WalDurability::Sync;

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(directory.path(), std::fs::Permissions::from_mode(0o755)).unwrap();
    }

    let outcome = StorageEngine::open(&configuration);
    #[cfg(unix)]
    assert!(
        matches!(
            outcome,
            Err(spyd_core::SpydError::Security(
                spyd_core::error::SecurityError::InsecurePermissions(_)
            ))
        ),
        "a production store started with a directory that other users can enter"
    );
    #[cfg(not(unix))]
    assert!(
        !matches!(
            outcome,
            Err(spyd_core::SpydError::Security(
                spyd_core::error::SecurityError::InsecurePermissions(_)
            ))
        ),
        "a directory with no POSIX mode bits was refused as insecure"
    );
}

// ------------------------------------------------------- power loss recovery

/// Stage the pages of the store and tear some of them.
///
/// This is the state a power loss in the middle of a checkpoint leaves behind:
/// the staging area holds the committed pages, and a page in the store was
/// torn while the checkpoint was being copied into it.
///
/// The pages are staged before the tearing, because a page that is already
/// torn can no longer be read and would therefore be missing from the staged
/// set.
fn tear_pages(directory: &Path, page_ids: &[u64]) {
    let store = directory.join("data.db");
    {
        let region = spyd_storage::mmap::MmapRegion::open(&store).unwrap();

        let mut staged = Vec::new();
        for candidate in 0..16 {
            if let Ok(page) = region.read_page(candidate) {
                staged.push(page);
            }
        }

        let buffer =
            spyd_storage::double_write::DoubleWriteBuffer::open(&directory.join("doublewrite.db"))
                .unwrap();
        buffer.stage(&staged).unwrap();
        buffer.commit().unwrap();
        // Both mappings end here. Windows refuses to write a file that still has
        // a mapped section, so the tear below can only happen after the region
        // and the staging buffer are gone.
    }

    let mut bytes = std::fs::read(&store).unwrap();
    for page_id in page_ids {
        let offset = *page_id as usize * spyd_storage::page::PAGE_SIZE + 100;
        bytes[offset] ^= 0xFF;
    }
    std::fs::write(&store, &bytes).unwrap();
}

/// Stage the pages of the store and tear one of them.
fn tear_a_page(directory: &Path, page_id: u64) {
    tear_pages(directory, &[page_id]);
}

#[test]
fn a_page_that_a_power_loss_tore_is_restored_from_the_staging_area() {
    let directory = TempDir::new().unwrap();
    let engine = StorageEngine::open(&config(directory.path())).unwrap();
    engine.put(b"key", b"value").unwrap();
    engine.flush().unwrap();
    drop(engine);

    tear_a_page(directory.path(), 1);

    let engine = StorageEngine::open(&config(directory.path())).unwrap();
    assert_eq!(engine.get(b"key").unwrap().unwrap(), b"value");
}

#[test]
fn a_torn_page_without_a_staging_copy_is_reported_instead_of_read() {
    let directory = TempDir::new().unwrap();
    let engine = StorageEngine::open(&config(directory.path())).unwrap();
    engine.put(b"key", b"value").unwrap();
    engine.flush().unwrap();
    drop(engine);

    let store = directory.path().join("data.db");
    let mut bytes = std::fs::read(&store).unwrap();
    bytes[spyd_storage::page::PAGE_SIZE + 100] ^= 0xFF;
    std::fs::write(&store, &bytes).unwrap();

    let engine = StorageEngine::open(&config(directory.path())).unwrap();
    assert!(
        engine.get(b"key").is_err(),
        "a torn page was read as if it were intact"
    );
}

#[test]
fn the_staging_area_is_empty_after_a_completed_flush() {
    let directory = TempDir::new().unwrap();
    let engine = StorageEngine::open(&config(directory.path())).unwrap();
    engine.put(b"key", b"value").unwrap();
    engine.flush().unwrap();
    drop(engine);

    let staged = directory.path().join("doublewrite.db");
    assert_eq!(
        std::fs::metadata(&staged).unwrap().len(),
        0,
        "the staging area still holds pages after a completed flush"
    );
}

#[test]
fn the_staging_area_is_empty_after_the_engine_was_closed() {
    let directory = TempDir::new().unwrap();
    let mut engine = StorageEngine::open(&config(directory.path())).unwrap();
    engine.put(b"key", b"value").unwrap();
    engine.close().unwrap();

    let staged = directory.path().join("doublewrite.db");
    assert_eq!(
        std::fs::metadata(&staged).unwrap().len(),
        0,
        "the staging area still holds pages after the engine was closed"
    );
}

#[test]
fn a_flush_that_fails_after_the_pages_are_written_leaves_the_staging_area_empty() {
    let directory = TempDir::new().unwrap();
    let mut engine = StorageEngine::open(&config(directory.path())).unwrap();
    engine.put(b"key", b"value").unwrap();
    engine.close().unwrap();

    // The log is closed, so the flush cannot record its checkpoint any more.
    // The pages themselves are durable at that point, which means that the
    // staged copies of those pages are no longer needed and have to be gone.
    assert!(engine.flush().is_err());

    let staged = directory.path().join("doublewrite.db");
    assert_eq!(
        std::fs::metadata(&staged).unwrap().len(),
        0,
        "a failed flush left pages in the staging area"
    );
}

#[test]
fn closing_an_engine_twice_is_harmless() {
    let directory = TempDir::new().unwrap();
    let mut engine = StorageEngine::open(&config(directory.path())).unwrap();
    engine.put(b"key", b"value").unwrap();

    engine.close().unwrap();
    engine.close().unwrap();

    // The engine is dropped a third time, and the drop closes it again.
    drop(engine);

    let staged = directory.path().join("doublewrite.db");
    assert_eq!(
        std::fs::metadata(&staged).unwrap().len(),
        0,
        "a repeated close left pages in the staging area"
    );
}

#[test]
fn a_stored_page_carries_the_log_sequence_number_of_its_newest_change() {
    let directory = TempDir::new().unwrap();
    let engine = StorageEngine::open(&config(directory.path())).unwrap();
    engine.put(b"key", b"value").unwrap();
    engine.flush().unwrap();
    drop(engine);

    let store = directory.path().join("data.db");
    let region = spyd_storage::mmap::MmapRegion::open(&store).unwrap();

    // The first record of a fresh log carries the sequence number one.
    assert_eq!(region.read_page(1).unwrap().lsn(), 1);
    assert_eq!(region.read_page(0).unwrap().lsn(), 1);
}

#[test]
fn a_stored_page_carries_the_log_sequence_number_of_the_newest_write() {
    let directory = TempDir::new().unwrap();
    let engine = StorageEngine::open(&config(directory.path())).unwrap();
    engine.put(b"first", b"value").unwrap();
    engine.put(b"second", b"value").unwrap();
    engine.flush().unwrap();
    drop(engine);

    let store = directory.path().join("data.db");
    let region = spyd_storage::mmap::MmapRegion::open(&store).unwrap();

    assert_eq!(region.read_page(1).unwrap().lsn(), 2);
    assert_eq!(region.read_page(0).unwrap().lsn(), 2);
}

#[test]
fn the_metadata_page_carries_the_log_sequence_number_that_it_describes() {
    let directory = TempDir::new().unwrap();
    let engine = StorageEngine::open(&config(directory.path())).unwrap();
    engine.put(b"key", b"value").unwrap();
    engine.flush().unwrap();
    drop(engine);

    let store = directory.path().join("data.db");
    let region = spyd_storage::mmap::MmapRegion::open(&store).unwrap();
    let metadata = spyd_storage::meta::MetaPage::decode(&region.read_page(0).unwrap()).unwrap();

    assert_eq!(metadata.last_lsn, 1);
    assert_eq!(region.read_page(0).unwrap().lsn(), metadata.last_lsn);
}

#[test]
fn a_store_that_is_reopened_keeps_the_log_sequence_number_of_its_pages() {
    let directory = TempDir::new().unwrap();

    {
        let engine = StorageEngine::open(&config(directory.path())).unwrap();
        engine.put(b"key", b"value").unwrap();
        engine.flush().unwrap();
    }

    let engine = StorageEngine::open(&config(directory.path())).unwrap();
    engine.put(b"other", b"value").unwrap();
    engine.flush().unwrap();
    drop(engine);

    let store = directory.path().join("data.db");
    let region = spyd_storage::mmap::MmapRegion::open(&store).unwrap();
    let metadata = spyd_storage::meta::MetaPage::decode(&region.read_page(0).unwrap()).unwrap();

    // The page and the metadata agree on the position in the log that they
    // describe, and that position is newer than the one of the first flush.
    assert_eq!(region.read_page(1).unwrap().lsn(), metadata.last_lsn);
    assert!(metadata.last_lsn > 1);
}

#[test]
fn a_torn_metadata_page_is_restored_from_the_staging_area() {
    let directory = TempDir::new().unwrap();
    let engine = StorageEngine::open(&config(directory.path())).unwrap();
    engine.put(b"key", b"value").unwrap();
    engine.flush().unwrap();
    drop(engine);

    tear_a_page(directory.path(), 0);

    let engine = StorageEngine::open(&config(directory.path())).unwrap();
    assert_eq!(engine.get(b"key").unwrap().unwrap(), b"value");
}

#[test]
fn a_metadata_page_that_was_torn_together_with_a_data_page_is_restored() {
    let directory = TempDir::new().unwrap();
    let engine = StorageEngine::open(&config(directory.path())).unwrap();
    engine.put(b"key", b"value").unwrap();
    engine.flush().unwrap();
    drop(engine);

    tear_pages(directory.path(), &[0, 1]);

    let engine = StorageEngine::open(&config(directory.path())).unwrap();
    assert_eq!(engine.get(b"key").unwrap().unwrap(), b"value");
}

#[test]
fn a_stale_staged_page_does_not_replace_a_newer_page_in_the_store() {
    let directory = TempDir::new().unwrap();
    let engine = StorageEngine::open(&config(directory.path())).unwrap();
    engine.put(b"key", b"old").unwrap();
    engine.flush().unwrap();
    engine.put(b"key", b"new").unwrap();
    engine.flush().unwrap();
    drop(engine);

    // Commit a copy of the root that carries an older value for the same key,
    // which is what a staging area that was left behind by an earlier
    // checkpoint would look like.
    let store = directory.path().join("data.db");
    let region = spyd_storage::mmap::MmapRegion::open(&store).unwrap();
    let root = region.read_page(1).unwrap();

    let mut stale = spyd_storage::page::Page::new(root.page_id(), root.page_type().unwrap());
    stale.insert(0, b"key", b"old").unwrap();
    stale.set_version(root.version().saturating_sub(1));

    let buffer = spyd_storage::double_write::DoubleWriteBuffer::open(
        &directory.path().join("doublewrite.db"),
    )
    .unwrap();
    buffer.stage(&[stale]).unwrap();
    buffer.commit().unwrap();

    let engine = StorageEngine::open(&config(directory.path())).unwrap();
    assert_eq!(
        engine.get(b"key").unwrap().unwrap(),
        b"new",
        "a stale staged copy replaced the newer page in the store"
    );
}

// ------------------------------------------------------- oversized entries

#[test]
fn values_of_the_largest_size_are_split_across_leaves() {
    let directory = TempDir::new().unwrap();
    let engine = StorageEngine::open(&config(directory.path())).unwrap();

    // Two entries of the largest size fill a page, so the third one forces a
    // split.
    let value = vec![0xABu8; MAX_TUPLE_SIZE - 1];
    for key in [b"a", b"b", b"c"] {
        engine.put(key, &value).unwrap();
    }
    engine.flush().unwrap();

    for key in [b"a", b"b", b"c"] {
        assert_eq!(engine.get(key).unwrap().unwrap(), value);
    }
}

#[test]
fn a_store_whose_leaves_had_to_split_can_be_opened_again() {
    let directory = TempDir::new().unwrap();
    let value = vec![0xABu8; MAX_TUPLE_SIZE - 1];

    {
        let mut engine = StorageEngine::open(&config(directory.path())).unwrap();
        for key in [b"a", b"b", b"c"] {
            engine.put(key, &value).unwrap();
        }
        engine.flush().unwrap();
        engine.close().unwrap();
    }

    let engine = StorageEngine::open(&config(directory.path())).unwrap();
    for key in [b"a", b"b", b"c"] {
        assert_eq!(engine.get(key).unwrap().unwrap(), value);
    }
}

#[test]
fn a_value_that_grows_replaces_the_value_that_is_there() {
    let directory = TempDir::new().unwrap();
    let engine = StorageEngine::open(&config(directory.path())).unwrap();

    // The neighbours leave no room for the value to grow in place, so the
    // replacement has to split the leaf.
    engine.put(b"j", &vec![0x01u8; 6000]).unwrap();
    engine.put(b"k", &vec![0xABu8; 3000]).unwrap();
    engine.put(b"l", &vec![0x02u8; 6000]).unwrap();
    engine.flush().unwrap();

    let grown = vec![0xCDu8; MAX_TUPLE_SIZE - 1];
    engine.put(b"k", &grown).unwrap();
    engine.flush().unwrap();

    assert_eq!(engine.get(b"k").unwrap().unwrap(), grown);
    assert_eq!(engine.get(b"j").unwrap().unwrap(), vec![0x01u8; 6000]);
    assert_eq!(engine.get(b"l").unwrap().unwrap(), vec![0x02u8; 6000]);
}

#[test]
fn a_large_entry_between_two_large_entries_does_not_make_the_store_unopenable() {
    let directory = TempDir::new().unwrap();
    let largest = vec![0xBBu8; MAX_TUPLE_SIZE - 1];

    // Two entries that leave less than half of a page free, and a third entry
    // of the largest size between them. A store that accepted the write and
    // could not split the page would fail every flush and every recovery.
    {
        let mut engine = StorageEngine::open(&config(directory.path())).unwrap();
        engine.put(b"a", &vec![0xAAu8; 6000]).unwrap();
        engine.put(b"c", &vec![0xCCu8; 6000]).unwrap();
        engine.flush().unwrap();
        engine.put(b"b", &largest).unwrap();
        engine.flush().unwrap();
        engine.close().unwrap();
    }

    let engine = StorageEngine::open(&config(directory.path())).unwrap();
    assert_eq!(engine.get(b"a").unwrap().unwrap(), vec![0xAAu8; 6000]);
    assert_eq!(engine.get(b"b").unwrap().unwrap(), largest);
    assert_eq!(engine.get(b"c").unwrap().unwrap(), vec![0xCCu8; 6000]);
}

#[test]
fn every_layout_of_large_entries_can_be_flushed_and_reopened() {
    let directory = TempDir::new().unwrap();
    let mut state = 0x9E37_79B9_7F4A_7C15u64;
    let mut next = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    let mut expected = std::collections::BTreeMap::new();

    {
        let mut engine = StorageEngine::open(&config(directory.path())).unwrap();
        for round in 0..600u32 {
            let key = ((next() % 64) as u16).to_be_bytes();
            let len = (next() as usize) % MAX_TUPLE_SIZE.saturating_sub(key.len());
            let value = vec![(round % 251) as u8; len];
            engine.put(&key, &value).unwrap();
            expected.insert(key.to_vec(), value);
            if round % 50 == 49 {
                engine.flush().unwrap();
            }
        }
        engine.close().unwrap();
    }

    let engine = StorageEngine::open(&config(directory.path())).unwrap();
    for (key, value) in &expected {
        assert_eq!(&engine.get(key).unwrap().unwrap(), value);
    }
}

#[test]
fn a_key_that_cannot_live_in_an_interior_node_is_rejected() {
    let directory = TempDir::new().unwrap();
    let engine = StorageEngine::open(&config(directory.path())).unwrap();

    let error = engine.put(&vec![0xABu8; 9000], b"value").unwrap_err();

    assert!(matches!(error, spyd_core::SpydError::InvalidArgument(_)));
    assert!(engine.get(&vec![0xABu8; 9000]).unwrap().is_none());
}

// ------------------------------------------------- a metadata page that lies

#[test]
fn a_metadata_page_that_claims_more_pages_than_the_file_holds_is_refused() {
    // The page count in the metadata is the identifier that the engine hands
    // out next, and the identifier of a page is multiplied by the size of a
    // page to reach the offset of the page in the file. A count that the file
    // cannot back therefore places the pages that follow at an offset that no
    // page can represent, and the write lands on top of the pages that live
    // there.
    //
    // The checksum of a page is not a key, so a metadata page that says
    // something the file cannot be is written deliberately as easily as it is
    // reached by a damaged byte. The store has to refuse it.
    let directory = TempDir::new().unwrap();
    let data_file = directory.path().join("data.db");

    {
        let mut engine = StorageEngine::open(&config(directory.path())).unwrap();
        engine.put(b"key", b"value").unwrap();
        engine.flush().unwrap();
        engine.close().unwrap();
    }

    {
        let region = MmapRegion::open(&data_file).unwrap();
        let page = region.read_page(META_PAGE_ID).unwrap();
        let meta = MetaPage::decode(&page).unwrap();
        let forged = MetaPage {
            free_head: 0,
            free_count: 0,
            page_count: 1u64 << 51,
            ..meta
        };
        region.write_pages(&[forged.encode()]).unwrap();
    }

    let error = match StorageEngine::open(&config(directory.path())) {
        Ok(_) => panic!("the store opened a metadata page that the file cannot back"),
        Err(error) => error,
    };
    assert!(
        matches!(error, spyd_core::SpydError::Corruption(_)),
        "unexpected error: {error}"
    );

    // The store that the forged page describes is refused, and the store that
    // was there before the forgery is untouched.
    let region = MmapRegion::open(&data_file).unwrap();
    let page = region.read_page(META_PAGE_ID).unwrap();
    let meta = MetaPage::decode(&page).unwrap();
    assert_eq!(meta.page_count, 1u64 << 51);
    assert_eq!(meta.root_page_id, 1);
    assert_eq!(meta.last_lsn, 1);
}

#[test]
fn a_metadata_page_whose_root_is_beyond_its_page_count_is_refused() {
    let directory = TempDir::new().unwrap();
    let data_file = directory.path().join("data.db");

    {
        let mut engine = StorageEngine::open(&config(directory.path())).unwrap();
        engine.put(b"key", b"value").unwrap();
        engine.flush().unwrap();
        engine.close().unwrap();
    }

    {
        let region = MmapRegion::open(&data_file).unwrap();
        let page = region.read_page(META_PAGE_ID).unwrap();
        let meta = MetaPage::decode(&page).unwrap();
        let forged = MetaPage {
            free_head: 0,
            free_count: 0,
            root_page_id: meta.page_count + 10,
            ..meta
        };
        region.write_pages(&[forged.encode()]).unwrap();
    }

    let error = match StorageEngine::open(&config(directory.path())) {
        Ok(_) => panic!("the store opened a metadata page that the file cannot back"),
        Err(error) => error,
    };
    assert!(
        matches!(error, spyd_core::SpydError::Corruption(_)),
        "unexpected error: {error}"
    );
}

// ------------------------------------------------------------ back-pressure

#[test]
fn writers_wait_for_the_flusher_instead_of_growing_the_memtables_without_bound() {
    let directory = TempDir::new().unwrap();
    let mut configuration = config(directory.path());
    configuration.memtable.max_size_bytes = 64 * 1024;
    configuration.memtable.max_immutable_count = 1;
    configuration.buffer_pool.pool_size_pages = 16;
    let engine = std::sync::Arc::new(StorageEngine::open(&configuration).unwrap());

    let writers: Vec<_> = (0..4u32)
        .map(|writer| {
            let engine = std::sync::Arc::clone(&engine);
            std::thread::spawn(move || {
                for index in 0..3_000u32 {
                    let key = [writer.to_be_bytes(), index.to_be_bytes()].concat();
                    engine.put(&key, &[0xAB; 200]).unwrap();
                }
            })
        })
        .collect();

    let mut most_waiting = 0;
    let mut most_bytes = 0;
    while writers.iter().any(|writer| !writer.is_finished()) {
        let stats = engine.stats();
        most_waiting = most_waiting.max(stats.immutable_memtables);
        most_bytes = most_bytes.max(stats.memtable_bytes);
        std::thread::sleep(std::time::Duration::from_micros(200));
    }
    for writer in writers {
        writer.join().unwrap();
    }

    assert!(
        most_waiting <= 1,
        "{most_waiting} frozen memtables waited although the bound is one"
    );
    // One frozen and one mutable memtable of 64 KiB each, plus the arena chunk
    // that each of them may have started.
    let bound = 4 * 64 * 1024;
    assert!(
        most_bytes <= bound,
        "the memtables held {most_bytes} bytes against a bound of {bound}"
    );
    for writer in 0..4u32 {
        for index in 0..3_000u32 {
            let key = [writer.to_be_bytes(), index.to_be_bytes()].concat();
            assert!(
                engine.get(&key).unwrap().is_some(),
                "missing {writer}/{index}"
            );
        }
    }
}

// ---------------------------------------------------------------- the lock

#[test]
fn a_store_that_is_open_cannot_be_opened_a_second_time() {
    let directory = TempDir::new().unwrap();
    let first = StorageEngine::open(&config(directory.path())).unwrap();
    first.put(b"key", b"value").unwrap();

    let error = match StorageEngine::open(&config(directory.path())) {
        Ok(_) => panic!("a second engine opened a store that was open already"),
        Err(error) => error,
    };
    assert!(
        matches!(
            error,
            spyd_core::SpydError::Storage(spyd_core::error::StorageError::StoreLocked(_))
        ),
        "the second open failed for another reason: {error}"
    );

    // The first engine is unaffected, and the store opens again once it is
    // gone.
    assert_eq!(first.get(b"key").unwrap().unwrap(), b"value");
    drop(first);
    let reopened = StorageEngine::open(&config(directory.path())).unwrap();
    assert_eq!(reopened.get(b"key").unwrap().unwrap(), b"value");
}

#[test]
fn a_blank_metadata_page_in_a_store_that_holds_data_is_reported_instead_of_replaced() {
    let directory = TempDir::new().unwrap();
    {
        let mut engine = StorageEngine::open(&config(directory.path())).unwrap();
        for index in 0..300u32 {
            engine.put(&key_of(index), &[0xAB; 64]).unwrap();
        }
        engine.flush().unwrap();
        engine.close().unwrap();
    }

    let store = directory.path().join("data.db");
    let mut bytes = std::fs::read(&store).unwrap();
    bytes[..spyd_storage::page::PAGE_SIZE].fill(0);
    std::fs::write(&store, &bytes).unwrap();

    let error = match StorageEngine::open(&config(directory.path())) {
        Ok(engine) => panic!(
            "a store with a blank metadata page was opened as a new store with {} entries",
            engine.count().unwrap()
        ),
        Err(error) => error,
    };
    assert!(matches!(error, spyd_core::SpydError::Corruption(_)));

    // Nothing was discarded: the pages are still in the file.
    let length = std::fs::metadata(&store).unwrap().len();
    assert_eq!(length, bytes.len() as u64);
}

#[test]
fn an_initialisation_that_was_interrupted_is_started_again() {
    let directory = TempDir::new().unwrap();

    // An interrupted initialisation leaves a data file whose pages are all
    // blank, because its first checkpoint never committed, and an empty log.
    std::fs::write(
        directory.path().join("data.db"),
        vec![0u8; 8 * spyd_storage::page::PAGE_SIZE],
    )
    .unwrap();

    let engine = StorageEngine::open(&config(directory.path())).unwrap();
    assert!(engine.recovery().initialized);
    engine.put(b"key", b"value").unwrap();
    assert_eq!(engine.get(b"key").unwrap().unwrap(), b"value");
}

// ---------------------------------------------------------- configuration

#[test]
fn the_flusher_checkpoints_when_the_log_holds_more_segments_than_allowed() {
    let directory = TempDir::new().unwrap();
    let mut configuration = config(directory.path());
    configuration.wal.segment_size = 4096;
    configuration.wal.max_segments = 4;
    configuration.memtable.max_size_bytes = 16 * 1024 * 1024;
    let engine = StorageEngine::open(&configuration).unwrap();

    // Far more log than four segments hold, and far less than the memtable
    // budget, so only the bound on the segments can start a flush.
    for index in 0..400u32 {
        engine.put(&key_of(index), &[0xAB; 200]).unwrap();
    }

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while engine.stats().wal_segments > 4 && std::time::Instant::now() < deadline {
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    assert!(
        engine.stats().wal_segments <= 4,
        "the log kept {} segments against a bound of 4",
        engine.stats().wal_segments
    );
    for index in 0..400u32 {
        assert!(engine.get(&key_of(index)).unwrap().is_some());
    }
}

#[test]
fn settings_that_the_engine_cannot_honour_are_refused() {
    let directory = TempDir::new().unwrap();
    type Change = fn(&mut SpydConfig);
    let refused: [(&str, Change); 9] = [
        ("page size", |c| c.storage.page_size = 4096),
        ("pool page size", |c| c.buffer_pool.page_size = 8192),
        ("direct I/O", |c| c.storage.direct_io = true),
        ("huge pages", |c| c.buffer_pool.use_huge_pages = true),
        ("log compression", |c| c.wal.compress = true),
        ("empty pool", |c| c.buffer_pool.pool_size_pages = 0),
        ("tiny memtable", |c| c.memtable.max_size_bytes = 1024),
        ("tiny segment", |c| c.wal.segment_size = 512),
        ("contradictory durability", |c| {
            c.storage.sync_writes = false
        }),
    ];

    for (name, change) in refused {
        let mut configuration = config(directory.path());
        change(&mut configuration);
        assert!(
            matches!(
                StorageEngine::open(&configuration),
                Err(spyd_core::SpydError::Config(_))
            ),
            "a configuration with an unsupported {name} was accepted"
        );
    }
}

// ----------------------------------------------------- space reclamation

#[test]
fn the_space_of_deleted_entries_is_reused_and_survives_a_reopen() {
    let directory = TempDir::new().unwrap();
    let value = [0xABu8; 200];

    let grown = {
        let mut engine = StorageEngine::open(&config(directory.path())).unwrap();
        for index in 0..20_000u32 {
            engine.put(&key_of(index), &value).unwrap();
        }
        engine.flush().unwrap();
        let grown = engine.stats().allocated_pages;

        for index in 0..20_000u32 {
            engine.delete(&key_of(index)).unwrap();
        }
        engine.flush().unwrap();
        assert!(engine.stats().free_pages > 0, "no page was released");
        engine.close().unwrap();
        grown
    };

    let mut engine = StorageEngine::open(&config(directory.path())).unwrap();
    assert!(
        engine.stats().free_pages > 0,
        "the free list was lost on reopen"
    );
    assert_eq!(engine.count().unwrap(), 0);

    for index in 0..20_000u32 {
        engine.put(&key_of(index), &value).unwrap();
    }
    engine.flush().unwrap();
    assert!(
        engine.stats().allocated_pages <= grown + 2,
        "the store grew from {grown} to {} pages although it had released pages",
        engine.stats().allocated_pages
    );
    for index in 0..20_000u32 {
        assert_eq!(engine.get(&key_of(index)).unwrap().unwrap(), value);
    }
    engine.close().unwrap();
}

#[test]
fn a_deleted_value_does_not_remain_in_the_data_file() {
    let directory = TempDir::new().unwrap();
    let secret = b"a value that must not outlive its deletion".repeat(4);

    {
        let mut engine = StorageEngine::open(&config(directory.path())).unwrap();
        for index in 0..2_000u32 {
            engine.put(&key_of(index), &[0x11; 150]).unwrap();
        }
        engine.put(b"secret", &secret).unwrap();
        engine.flush().unwrap();
        engine.delete(b"secret").unwrap();
        // The neighbours go as well, so that the leaf is merged and released.
        for index in 0..2_000u32 {
            engine.delete(&key_of(index)).unwrap();
        }
        engine.flush().unwrap();
        engine.close().unwrap();
    }

    let bytes = std::fs::read(directory.path().join("data.db")).unwrap();
    assert!(
        !bytes
            .windows(secret.len())
            .any(|window| window == secret.as_slice()),
        "the deleted value is still in the data file"
    );
}

#[test]
fn the_log_can_live_on_a_volume_of_its_own() {
    // A deployment with two devices puts the log on the one that is written
    // sequentially and the pages on the other. `wal_dir` is what says so, and
    // this proves the engine honours it: the segments are written under the
    // configured directory and nowhere under the data directory.
    let data = TempDir::new().unwrap();
    let log = TempDir::new().unwrap();
    let mut configuration = config(data.path());
    configuration.wal.wal_dir = Some(log.path().to_path_buf());
    let mut engine = StorageEngine::open(&configuration).unwrap();
    engine.put(b"key", b"value").unwrap();
    engine.flush().unwrap();
    let read = engine.get(b"key").unwrap();
    engine.close().unwrap();
    // The lock is released when the engine is dropped, not when it is closed:
    // a closed handle still holds the file it locked.
    drop(engine);
    assert_eq!(read.as_deref(), Some(b"value".as_slice()));

    // The log's segments are on the volume it was given.
    let segments: Vec<PathBuf> = std::fs::read_dir(log.path())
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|extension| extension == "log"))
        .collect();
    assert!(
        !segments.is_empty(),
        "the log's segments are in the directory it was given"
    );
    // And none of them is under the data directory.
    let stray: Vec<PathBuf> = std::fs::read_dir(data.path().join("wal"))
        .map(|entries| {
            entries
                .map(|entry| entry.unwrap().path())
                .filter(|path| path.extension().is_some_and(|extension| extension == "log"))
                .collect()
        })
        .unwrap_or_default();
    assert!(
        stray.is_empty(),
        "the data directory holds log segments: {stray:?}"
    );

    // A reopen through the same configuration reads what was written, which is
    // what makes the separation a deployment rather than a copy.
    let engine = StorageEngine::open(&configuration).unwrap();
    assert_eq!(
        engine.get(b"key").unwrap().as_deref(),
        Some(b"value".as_slice()),
        "a store with its log elsewhere reopens"
    );
}
