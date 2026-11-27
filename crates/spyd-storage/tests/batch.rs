//! A batch is one write: the log holds it in one record, a crash keeps all of
//! it or none of it, and readers see its operations take effect in order.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use spyd_core::config::{SpydConfig, WalDurability};
use spyd_storage::{BatchOperation, MAX_BATCH_PAYLOAD, MAX_TUPLE_SIZE, StorageEngine};
use tempfile::TempDir;

fn config(directory: &Path) -> SpydConfig {
    let mut config = SpydConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    config.wal.durability = WalDurability::Sync;
    config.wal.group_commit_interval = Duration::from_millis(1);
    config.memtable.max_size_bytes = 256 * 1024;
    config.buffer_pool.pool_size_pages = 64;
    config
}

fn put(key: &[u8], value: &[u8]) -> BatchOperation {
    BatchOperation::Put {
        key: key.to_vec(),
        value: value.to_vec(),
    }
}

fn delete(key: &[u8]) -> BatchOperation {
    BatchOperation::Delete { key: key.to_vec() }
}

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

fn wal_segment(directory: &Path) -> PathBuf {
    let mut segments = std::fs::read_dir(directory.join("wal"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|extension| extension == "log"))
        .collect::<Vec<_>>();
    segments.sort();
    segments.pop().expect("a log segment")
}

#[test]
fn a_batch_applies_every_operation_in_order() {
    let directory = TempDir::new().unwrap();
    let engine = StorageEngine::open(&config(directory.path())).unwrap();
    engine.put(b"gone", b"old").unwrap();

    engine
        .write_batch(&[
            put(b"a", b"1"),
            put(b"b", b"2"),
            delete(b"gone"),
            put(b"a", b"3"),
        ])
        .unwrap();

    assert_eq!(engine.get(b"a").unwrap().unwrap(), b"3");
    assert_eq!(engine.get(b"b").unwrap().unwrap(), b"2");
    assert!(engine.get(b"gone").unwrap().is_none());

    // An empty batch does nothing.
    engine.write_batch(&[]).unwrap();
}

#[test]
fn a_batch_survives_a_crash_and_a_flush() {
    let directory = TempDir::new().unwrap();
    let live = directory.path().join("live");
    let snapshot = directory.path().join("snapshot");
    let operations: Vec<_> = (0..500u32)
        .map(|index| put(&index.to_be_bytes(), &[index as u8; 100]))
        .collect();

    {
        let engine = StorageEngine::open(&config(&live)).unwrap();
        engine.write_batch(&operations).unwrap();
        // The copy is what a crash leaves: the log, and no checkpoint.
        copy_directory(&live, &snapshot);
    }

    for store in [&live, &snapshot] {
        let engine = StorageEngine::open(&config(store)).unwrap();
        for index in 0..500u32 {
            assert_eq!(
                engine.get(&index.to_be_bytes()).unwrap().unwrap(),
                [index as u8; 100],
                "key {index} in {}",
                store.display()
            );
        }
    }
}

#[test]
fn a_torn_batch_is_dropped_whole() {
    let directory = TempDir::new().unwrap();
    let live = directory.path().join("live");
    let snapshot = directory.path().join("snapshot");

    {
        let engine = StorageEngine::open(&config(&live)).unwrap();
        engine.put(b"before", b"kept").unwrap();
        let operations: Vec<_> = (0..200u32)
            .map(|index| put(&index.to_be_bytes(), &[7; 64]))
            .collect();
        engine.write_batch(&operations).unwrap();
        copy_directory(&live, &snapshot);
    }

    // Cut the batch record anywhere past its first byte: a crash in the
    // middle of the append leaves that.
    // The segment is zero-filled ahead of the writer, so a torn append leaves
    // the end of the record as zeros rather than a shorter file: the end of
    // the records is found by reading them.
    let segment = wal_segment(&snapshot);
    let bytes = std::fs::read(&segment).unwrap();
    let mut end = spyd_storage::wal::segment::SEGMENT_HEADER_SIZE;
    let mut reader = spyd_storage::wal::segment::SegmentReader::open(&segment).unwrap();
    while let spyd_storage::wal::segment::SegmentRead::Record(frame) = reader.read_record().unwrap()
    {
        end += frame.len();
    }
    for cut in [1usize, 24, 500, 10_000] {
        let torn = directory.path().join(format!("torn-{cut}"));
        copy_directory(&snapshot, &torn);
        let mut torn_bytes = bytes.clone();
        torn_bytes[end - cut..end].fill(0);
        std::fs::write(wal_segment(&torn), &torn_bytes).unwrap();

        let engine = StorageEngine::open(&config(&torn)).unwrap();
        assert!(engine.recovery().truncated_tail, "cut {cut}");
        assert_eq!(engine.get(b"before").unwrap().unwrap(), b"kept");
        let survivors = (0..200u32)
            .filter(|index| engine.get(&index.to_be_bytes()).unwrap().is_some())
            .count();
        assert_eq!(
            survivors, 0,
            "a torn batch left {survivors} writes behind (cut {cut})"
        );
    }
}

#[test]
fn a_batch_that_is_too_large_or_invalid_is_refused_whole() {
    let directory = TempDir::new().unwrap();
    let engine = StorageEngine::open(&config(directory.path())).unwrap();

    let value = vec![1u8; 4_000];
    let count = MAX_BATCH_PAYLOAD / 4_000 + 1;
    let operations: Vec<_> = (0..count as u32)
        .map(|index| put(&index.to_be_bytes(), &value))
        .collect();
    let message = engine.write_batch(&operations).unwrap_err().to_string();
    assert!(message.contains("limit of a batch"), "{message}");

    let message = engine
        .write_batch(&[
            put(b"fine", b"1"),
            put(b"huge", &vec![0; MAX_TUPLE_SIZE + 1]),
        ])
        .unwrap_err()
        .to_string();
    assert!(message.contains("exceeds"), "{message}");

    // Nothing of either batch was applied.
    assert!(engine.get(&0u32.to_be_bytes()).unwrap().is_none());
    assert!(engine.get(b"fine").unwrap().is_none());
}

#[test]
fn readers_never_see_an_operation_before_the_one_that_precedes_it() {
    // A writer keeps an index entry in step with its row: the entry goes in
    // before the row, and when the row is deleted, the row goes first. Two
    // reads are two moments, so each phase is checked by the implication that
    // holds across them: while rows are inserted, a row that is visible has
    // its entry; while rows are deleted, an entry that is gone has no row.
    let directory = TempDir::new().unwrap();
    let mut config = config(directory.path());
    config.wal.durability = WalDurability::Async;
    config.memtable.max_size_bytes = 64 * 1024;
    let engine = Arc::new(StorageEngine::open(&config).unwrap());
    // Even phases insert, odd phases delete; the phase changes only after
    // every batch of the previous one returned.
    let phase = Arc::new(AtomicU64::new(0));
    let done = Arc::new(AtomicBool::new(false));
    const ROWS: u32 = 2_000;

    let row = |index: u32| [b"r".as_slice(), &index.to_be_bytes()].concat();
    let entry = |index: u32| [b"i".as_slice(), &index.to_be_bytes()].concat();

    let readers: Vec<_> = (0..3)
        .map(|_| {
            let engine = Arc::clone(&engine);
            let phase = Arc::clone(&phase);
            let done = Arc::clone(&done);
            std::thread::spawn(move || {
                let mut checks = 0u64;
                while !done.load(Ordering::Acquire) {
                    for index in 0..ROWS {
                        let before = phase.load(Ordering::Acquire);
                        let consistent = if before.is_multiple_of(2) {
                            let row_seen = engine.get(&row(index)).unwrap().is_some();
                            !row_seen || engine.get(&entry(index)).unwrap().is_some()
                        } else {
                            let entry_seen = engine.get(&entry(index)).unwrap().is_some();
                            entry_seen || engine.get(&row(index)).unwrap().is_none()
                        };
                        if phase.load(Ordering::Acquire) == before {
                            assert!(consistent, "row {index} is out of step with its entry");
                            checks += 1;
                        }
                    }
                }
                checks
            })
        })
        .collect();

    for round in 0..6u64 {
        for index in 0..ROWS {
            let operations = if round.is_multiple_of(2) {
                vec![
                    put(&entry(index), b""),
                    put(&row(index), &[round as u8; 48]),
                ]
            } else {
                vec![delete(&row(index)), delete(&entry(index))]
            };
            engine.write_batch(&operations).unwrap();
        }
        phase.store(round + 1, Ordering::Release);
    }
    done.store(true, Ordering::Release);
    let checks: u64 = readers
        .into_iter()
        .map(|reader| reader.join().unwrap())
        .sum();
    assert!(checks > 0);
}
