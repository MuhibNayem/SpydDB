//! Storage-level encryption integration tests.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Duration;

use sonic_core::config::{SonicConfig, WalDurability};
use sonic_storage::encryption::StorageCipher;
use sonic_storage::page::{Page, PageType};
use sonic_storage::{DoubleWriteBuffer, StagedCheckpoint, StorageEngine};
use tempfile::TempDir;

fn key_file(path: &Path, byte: u8) -> PathBuf {
    let mut options = std::fs::OpenOptions::new();
    options.create_new(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(path).unwrap();
    file.write_all(&[byte; 32]).unwrap();
    file.sync_all().unwrap();
    path.to_path_buf()
}

fn config_with_old(data: &Path, key: &Path, old: &[PathBuf]) -> SonicConfig {
    let mut config = config(data, key);
    config.storage.encryption_old_key_paths = old.to_vec();
    config
}

fn config(data: &Path, key: &Path) -> SonicConfig {
    let mut config = SonicConfig::default();
    config.storage.data_dir = data.to_path_buf();
    config.storage.encryption_key_path = Some(key.to_path_buf());
    config.wal.durability = WalDurability::Sync;
    config.wal.group_commit_interval = Duration::from_millis(1);
    config.memtable.max_size_bytes = 1024 * 1024;
    config.buffer_pool.pool_size_pages = 256;
    config
}

fn all_file_bytes(directory: &Path) -> Vec<u8> {
    let mut bytes = Vec::new();
    let mut stack = vec![directory.to_path_buf()];
    while let Some(directory) = stack.pop() {
        for entry in std::fs::read_dir(directory).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if entry.file_type().unwrap().is_dir() {
                stack.push(path);
            } else {
                bytes.extend_from_slice(&std::fs::read(path).unwrap());
            }
        }
    }
    bytes
}

fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    haystack
        .windows(needle.len())
        .any(|window| window == needle)
}

#[test]
fn encrypted_store_round_trips_and_contains_no_plaintext() {
    let directory = TempDir::new().unwrap();
    let key = key_file(&directory.path().join("storage.key"), 0x41);
    let data = directory.path().join("data");
    let marker = b"plaintext-secret-marker-9f3c2a";

    {
        let mut engine = StorageEngine::open(&config(&data, &key)).unwrap();
        engine.put(b"secret", marker).unwrap();
        engine.flush().unwrap();
        engine.close().unwrap();
    }

    let bytes = all_file_bytes(&data);
    assert!(
        !contains(&bytes, marker),
        "the store leaked a plaintext value"
    );

    let engine = StorageEngine::open(&config(&data, &key)).unwrap();
    assert_eq!(engine.get(b"secret").unwrap().unwrap(), marker);
    drop(engine);

    let mut read_only = config(&data, &key);
    read_only.storage.read_only = true;
    let reader = StorageEngine::open(&read_only).unwrap();
    assert_eq!(reader.get(b"secret").unwrap().unwrap(), marker);
}

#[test]
fn a_storage_key_can_come_from_the_environment() {
    let directory = TempDir::new().unwrap();
    let data = directory.path().join("data");
    let variable = format!("SONICDB_TEST_STORAGE_KEY_{}", std::process::id());
    // SAFETY: the test names a process-unique variable and restores it below.
    unsafe {
        std::env::set_var(&variable, "41".repeat(32));
    }
    let mut config = SonicConfig::default();
    config.storage.data_dir = data.clone();
    config.storage.encryption_key_path = Some(PathBuf::from(format!("env:{variable}")));
    {
        let mut engine = StorageEngine::open(&config).unwrap();
        engine.put(b"env-key", b"value").unwrap();
        engine.close().unwrap();
    }
    {
        let mut engine = StorageEngine::open(&config).unwrap();
        assert_eq!(
            engine.get(b"env-key").unwrap().as_deref(),
            Some(b"value".as_slice())
        );
        engine.close().unwrap();
    }
    // SAFETY: the variable was set by this test above.
    unsafe {
        std::env::remove_var(&variable);
    }
}

#[test]
fn a_wrong_or_missing_key_refuses_the_store() {
    let directory = TempDir::new().unwrap();
    let key = key_file(&directory.path().join("storage.key"), 0x42);
    let wrong = key_file(&directory.path().join("wrong.key"), 0x43);
    let data = directory.path().join("data");

    {
        let mut engine = StorageEngine::open(&config(&data, &key)).unwrap();
        engine.put(b"secret", b"value").unwrap();
        engine.close().unwrap();
    }

    assert!(StorageEngine::open(&config(&data, &wrong)).is_err());

    let mut missing = config(&data, &key);
    missing.storage.encryption_key_path = None;
    assert!(StorageEngine::open(&missing).is_err());
}

#[cfg(unix)]
#[test]
fn a_key_file_with_group_access_is_refused() {
    use std::os::unix::fs::PermissionsExt;

    let directory = TempDir::new().unwrap();
    let key = key_file(&directory.path().join("storage.key"), 0x44);
    std::fs::set_permissions(&key, std::fs::Permissions::from_mode(0o644)).unwrap();
    let data = directory.path().join("data");

    assert!(StorageEngine::open(&config(&data, &key)).is_err());
}

#[test]
fn the_staging_area_holds_ciphertext_and_reads_back_with_the_key() {
    use std::sync::Arc;

    let directory = TempDir::new().unwrap();
    let path = directory.path().join("doublewrite.db");
    let cipher = Arc::new(StorageCipher::from_key([0x55; 32]));
    let marker = b"staged-plaintext-marker-7b1d";

    let mut page = Page::new(3, PageType::Leaf);
    page.insert(0, b"key", marker).unwrap();

    let buffer = DoubleWriteBuffer::open_with_cipher(&path, Some(Arc::clone(&cipher))).unwrap();
    buffer.stage(&[page]).unwrap();
    buffer.commit().unwrap();

    let bytes = std::fs::read(&path).unwrap();
    assert!(
        !contains(&bytes, marker),
        "the staging area leaked plaintext"
    );

    let checkpoint = StagedCheckpoint::open_with_cipher(&path, Some(cipher))
        .unwrap()
        .expect("a committed checkpoint");
    let page = checkpoint.page(3).unwrap().unwrap();
    assert_eq!(page.entry(0).unwrap().payload, marker);
}

#[test]
fn a_rotation_pass_rewrites_pages_and_retains_old_ciphertext_readability() {
    let directory = TempDir::new().unwrap();
    let first_key = key_file(&directory.path().join("first.key"), 0x61);
    let second_key = key_file(&directory.path().join("second.key"), 0x62);
    let data = directory.path().join("data");

    {
        let mut engine = StorageEngine::open(&config(&data, &first_key)).unwrap();
        engine.put(b"first", b"value-one").unwrap();
        engine.flush().unwrap();
        engine.close().unwrap();
    }

    {
        let mut engine = StorageEngine::open(&config_with_old(
            &data,
            &second_key,
            std::slice::from_ref(&first_key),
        ))
        .unwrap();
        let rewritten = engine.rotate_storage_key([0x62; 32]).unwrap();
        assert!(rewritten > 0, "the rotation pass rewrote no pages");
        engine.put(b"second", b"value-two").unwrap();
        engine.flush().unwrap();
        engine.close().unwrap();
    }

    let engine = StorageEngine::open(&config_with_old(&data, &second_key, &[first_key])).unwrap();
    assert_eq!(engine.get(b"first").unwrap().unwrap(), b"value-one");
    assert_eq!(engine.get(b"second").unwrap().unwrap(), b"value-two");
}

#[test]
fn retirement_succeeds_only_after_pages_and_log_no_longer_need_the_old_key() {
    let directory = TempDir::new().unwrap();
    let first_key = key_file(&directory.path().join("first.key"), 0x71);
    let second_key = key_file(&directory.path().join("second.key"), 0x72);
    let data = directory.path().join("data");

    {
        let mut engine = StorageEngine::open(&config(&data, &first_key)).unwrap();
        engine.rotate_storage_key([0x72; 32]).unwrap();
        assert_eq!(engine.retire_old_storage_keys().unwrap(), 1);
        engine.close().unwrap();
    }

    let engine = StorageEngine::open(&config(&data, &second_key)).unwrap();
    assert!(engine.get(b"anything").unwrap().is_none());
}

#[test]
fn retirement_refuses_while_a_log_segment_still_needs_the_old_key() {
    let directory = TempDir::new().unwrap();
    let first_key = key_file(&directory.path().join("first.key"), 0x73);
    let second_key = key_file(&directory.path().join("second.key"), 0x74);
    let data = directory.path().join("data");

    {
        let mut engine = StorageEngine::open(&config(&data, &first_key)).unwrap();
        engine.put(b"key", b"value").unwrap();
        engine.close().unwrap();
    }

    let engine = StorageEngine::open(&config_with_old(&data, &second_key, &[first_key])).unwrap();
    engine.rotate_storage_key([0x74; 32]).unwrap();
    assert!(engine.retire_old_storage_keys().is_err());
}

#[test]
fn a_closed_log_can_be_purged_before_retiring_the_old_key() {
    let directory = TempDir::new().unwrap();
    let first_key = key_file(&directory.path().join("first.key"), 0x81);
    let second_key = key_file(&directory.path().join("second.key"), 0x82);
    let data = directory.path().join("data");

    {
        let mut engine = StorageEngine::open(&config(&data, &first_key)).unwrap();
        engine.put(b"key", b"value").unwrap();
        engine.close().unwrap();
        engine.purge_closed_wal().unwrap();
    }

    let mut engine =
        StorageEngine::open(&config_with_old(&data, &second_key, &[first_key])).unwrap();
    engine.put(b"after", b"rotation").unwrap();
    engine.rotate_storage_key([0x82; 32]).unwrap();
    engine.close().unwrap();
    engine.purge_closed_wal().unwrap();
    drop(engine);

    let mut engine = StorageEngine::open(&config(&data, &second_key)).unwrap();
    assert_eq!(engine.get(b"key").unwrap().unwrap(), b"value");
    assert_eq!(engine.get(b"after").unwrap().unwrap(), b"rotation");
    engine.retire_old_storage_keys().unwrap();
    engine.close().unwrap();
}

#[test]
fn a_logical_rebuild_copies_every_key_into_a_new_keyed_store() {
    let directory = TempDir::new().unwrap();
    let first_key = key_file(&directory.path().join("first.key"), 0x91);
    let second_key = key_file(&directory.path().join("second.key"), 0x92);
    let source = directory.path().join("source");
    let destination = directory.path().join("destination");
    std::fs::create_dir(&destination).unwrap();

    let source_engine = StorageEngine::open(&config(&source, &first_key)).unwrap();
    source_engine.put(b"alpha", b"one").unwrap();
    source_engine.put(b"beta", b"two").unwrap();
    source_engine.flush().unwrap();

    let destination_config = config(&destination, &second_key);
    let copied = source_engine
        .rebuild_into(&destination, &destination_config)
        .unwrap();
    assert_eq!(copied, 2);
    drop(source_engine);

    let rebuilt = StorageEngine::open(&destination_config).unwrap();
    assert_eq!(rebuilt.get(b"alpha").unwrap().unwrap(), b"one");
    assert_eq!(rebuilt.get(b"beta").unwrap().unwrap(), b"two");
}
