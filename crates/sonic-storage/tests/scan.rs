//! A bounded scan returns exactly what the store holds, batch by batch, in
//! bounded memory, wherever the entries live: in the mutable memtable, in a
//! frozen one, or in the row store, with tombstones hiding older versions.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use sonic_core::config::{SonicConfig, WalDurability};
use sonic_storage::StorageEngine;
use tempfile::TempDir;

fn config(directory: &Path) -> SonicConfig {
    let mut config = SonicConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    config.wal.durability = WalDurability::Async;
    config.wal.group_commit_interval = Duration::from_millis(1);
    // A tiny memtable spreads the entries over frozen memtables and the row
    // store while the test writes.
    config.memtable.max_size_bytes = 16 * 1024;
    config.buffer_pool.pool_size_pages = 64;
    config
}

struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}

fn key(index: u64) -> Vec<u8> {
    format!("key{:05}", index % 3_000).into_bytes()
}

fn collect(
    engine: &StorageEngine,
    start: &[u8],
    end: Option<&[u8]>,
    limit: usize,
) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut entries = Vec::new();
    let mut next = Some(start.to_vec());
    while let Some(start) = next {
        let batch = engine.scan_batch(&start, end, limit).unwrap();
        assert!(batch.entries.len() <= limit, "a batch exceeded its limit");
        if let (Some(last), Some(resume)) = (batch.entries.last(), &batch.resume) {
            assert!(&last.0 < resume, "the next batch would repeat a key");
        }
        entries.extend(batch.entries);
        next = batch.resume;
    }
    entries
}

#[test]
fn key_only_batches_match_entry_batches_and_never_repeat() {
    let directory = TempDir::new().unwrap();
    let engine = StorageEngine::open(&config(directory.path())).unwrap();
    let mut expected = BTreeMap::new();
    let mut random = Random(0xD1B5_4A32_D192_ED03);
    for _ in 0..5_000 {
        let index = random.next();
        let key = key(index);
        if random.next().is_multiple_of(4) {
            engine.delete(&key).unwrap();
            expected.remove(&key);
        } else {
            engine.put(&key, &index.to_le_bytes()).unwrap();
            expected.insert(key, ());
        }
    }
    engine.flush().unwrap();
    for limit in [1usize, 3, 64, 1_000] {
        let mut keys = Vec::new();
        let mut next = Some(Vec::new());
        while let Some(start) = next {
            let batch = engine.scan_keys_batch(&start, None, limit).unwrap();
            assert!(batch.keys.len() <= limit);
            if let (Some(last), Some(resume)) = (batch.keys.last(), &batch.resume) {
                assert!(last < resume, "the next key batch would repeat a key");
            }
            keys.extend(batch.keys);
            next = batch.resume;
        }
        assert_eq!(
            keys,
            expected.keys().cloned().collect::<Vec<_>>(),
            "limit {limit}"
        );
    }
}

#[test]
fn batches_of_every_size_return_exactly_what_the_store_holds() {
    let directory = TempDir::new().unwrap();
    let engine = StorageEngine::open(&config(directory.path())).unwrap();
    let mut model = BTreeMap::new();
    let mut random = Random(0x9E37_79B9_7F4A_7C15);

    for round in 0..4u32 {
        for _ in 0..2_500 {
            let index = random.next();
            let key = key(index);
            if random.next().is_multiple_of(3) {
                engine.delete(&key).unwrap();
                model.remove(&key);
            } else {
                let value = index.to_le_bytes().repeat(1 + (index % 8) as usize);
                engine.put(&key, &value).unwrap();
                model.insert(key, value);
            }
        }
        if !round.is_multiple_of(2) {
            engine.flush().unwrap();
        }

        let expected: Vec<_> = model.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        assert_eq!(engine.scan(&[], None).unwrap(), expected);
        // Batches of one entry are checked on the bounded range below.
        for limit in [3usize, 64, 1_000, 100_000] {
            assert_eq!(
                collect(&engine, &[], None, limit),
                expected,
                "round {round}, limit {limit}"
            );
        }

        let (start, end) = (b"key00500".to_vec(), b"key01500".to_vec());
        let bounded: Vec<_> = model
            .range(start.clone()..end.clone())
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        for limit in [1usize, 5, 50] {
            assert_eq!(collect(&engine, &start, Some(&end), limit), bounded);
        }
        let iterated: Vec<_> = engine
            .range(&start, Some(&end), 13)
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(iterated, bounded);
    }

    // An empty or inverted range holds nothing.
    assert!(collect(&engine, b"b", Some(b"a"), 5).is_empty());
    assert!(collect(&engine, b"key", Some(b"key"), 5).is_empty());
}

#[test]
fn a_range_of_deleted_keys_ends_without_returning_them() {
    let directory = TempDir::new().unwrap();
    let engine = StorageEngine::open(&config(directory.path())).unwrap();
    for index in 0..2_000u64 {
        engine.put(&key(index), b"v").unwrap();
    }
    engine.flush().unwrap();
    for index in 0..1_999u64 {
        engine.delete(&key(index)).unwrap();
    }
    // The tombstones of the memtable hide the row store batch after batch.
    assert_eq!(
        collect(&engine, &[], None, 10),
        vec![(key(1_999), b"v".to_vec())]
    );
}

#[test]
fn a_scan_beside_writers_sees_every_key_once_and_in_order() {
    let directory = TempDir::new().unwrap();
    let engine = Arc::new(StorageEngine::open(&config(directory.path())).unwrap());
    for index in 0..3_000u64 {
        engine.put(&key(index), b"stable").unwrap();
    }
    let done = Arc::new(AtomicBool::new(false));
    let writer = {
        let engine = Arc::clone(&engine);
        let done = Arc::clone(&done);
        std::thread::spawn(move || {
            let mut random = Random(42);
            while !done.load(Ordering::Acquire) {
                let index = random.next();
                // Rewrite existing keys only, so every key stays present.
                engine.put(&key(index), &index.to_le_bytes()).unwrap();
            }
        })
    };

    for _ in 0..8 {
        let keys: Vec<_> = engine
            .range(&[], None, 37)
            .map(|entry| entry.unwrap().0)
            .collect();
        assert_eq!(keys.len(), 3_000, "a key was lost or repeated");
        assert!(keys.windows(2).all(|pair| pair[0] < pair[1]));
    }
    done.store(true, Ordering::Release);
    writer.join().unwrap();
}
