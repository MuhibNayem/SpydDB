//! The delete path: `remove` skips the point read that `delete` pays for its
//! answer, and a flush merges the leaves a run of deletes emptied once per
//! leaf instead of once per key.

use std::path::Path;
use std::time::{Duration, Instant};

use spyd_core::config::{SpydConfig, WalDurability};
use spyd_storage::{BatchOperation, StorageEngine};
use tempfile::TempDir;

fn config(data_directory: &Path, durability: WalDurability) -> SpydConfig {
    let mut config = SpydConfig::default();
    config.storage.data_dir = data_directory.to_path_buf();
    config.wal.durability = durability;
    config.wal.group_commit_interval = Duration::from_millis(1);
    config.memtable.max_size_bytes = 4 * 1024 * 1024;
    config.buffer_pool.pool_size_pages = 512;
    config
}

fn key(index: u32) -> Vec<u8> {
    format!("key-{index:08}").into_bytes()
}

fn load(engine: &StorageEngine, count: u32) {
    let value = vec![7u8; 64];
    for start in (0..count).step_by(1_000) {
        let batch: Vec<BatchOperation> = (start..(start + 1_000).min(count))
            .map(|index| BatchOperation::Put {
                key: key(index),
                value: value.clone(),
            })
            .collect();
        engine.write_batch(&batch).unwrap();
    }
    engine.flush().unwrap();
}

#[test]
fn a_bulk_delete_reclaims_leaves_and_leaves_a_usable_tree() {
    let directory = TempDir::new().unwrap();
    let engine = StorageEngine::open(&config(directory.path(), WalDurability::Sync)).unwrap();
    load(&engine, 20_000);
    let before = engine.stats().free_pages;

    // Remove everything but every hundredth key, then flush.
    for index in (0..20_000).filter(|index| index % 100 != 0) {
        engine.remove(&key(index)).unwrap();
    }
    engine.flush().unwrap();
    let after = engine.stats().free_pages;
    assert!(
        after > before + 50,
        "emptied leaves were merged and released ({before} -> {after} free pages)"
    );

    // Exactly the survivors remain, in order, and the tree accepts new keys.
    let survivors: Vec<Vec<u8>> = engine
        .scan(b"key-", None)
        .unwrap()
        .into_iter()
        .map(|(k, _)| k)
        .collect();
    let expected: Vec<Vec<u8>> = (0..20_000).filter(|i| i % 100 == 0).map(key).collect();
    assert_eq!(survivors, expected);
    for index in 20_000..21_000 {
        engine.put(&key(index), b"again").unwrap();
    }
    engine.flush().unwrap();
    assert_eq!(
        engine.get(&key(20_500)).unwrap().as_deref(),
        Some(&b"again"[..])
    );
    assert!(engine.get(&key(1)).unwrap().is_none());

    // And it reopens to the same state.
    drop(engine);
    let engine = StorageEngine::open(&config(directory.path(), WalDurability::Sync)).unwrap();
    assert_eq!(engine.scan(b"key-", None).unwrap().len(), 200 + 1_000);
}

#[test]
fn remove_and_delete_agree_on_the_outcome() {
    let directory = TempDir::new().unwrap();
    let engine = StorageEngine::open(&config(directory.path(), WalDurability::Sync)).unwrap();
    engine.put(b"a", b"1").unwrap();
    engine.put(b"b", b"2").unwrap();
    assert!(engine.delete(b"a").unwrap());
    assert!(!engine.delete(b"a").unwrap());
    engine.remove(b"b").unwrap();
    engine.remove(b"missing").unwrap();
    assert!(engine.get(b"a").unwrap().is_none());
    assert!(engine.get(b"b").unwrap().is_none());
}

/// Run with `cargo test -p spyd-storage --test delete_path -- --ignored
/// --nocapture` to see the timings. Debug builds measure the ratio, not the
/// absolute speed.
#[test]
#[ignore = "timing report, not a correctness check"]
fn delete_timings() {
    for (label, use_remove) in [("delete (reads first)", false), ("remove (no read)", true)] {
        let directory = TempDir::new().unwrap();
        let engine = StorageEngine::open(&config(directory.path(), WalDurability::Async)).unwrap();
        let load_started = Instant::now();
        load(&engine, 200_000);
        println!(
            "{label}: load + flush of 200k puts {:?}",
            load_started.elapsed()
        );
        let started = Instant::now();
        for index in 0..200_000 {
            if use_remove {
                engine.remove(&key(index)).unwrap();
            } else {
                engine.delete(&key(index)).unwrap();
            }
        }
        let issued = started.elapsed();
        let flush_started = Instant::now();
        engine.flush().unwrap();
        let flushed = flush_started.elapsed();
        println!("{label}: issue {issued:?}, flush {flushed:?}");
    }
}

/// Durable single-writer throughput on the real disk (`CARGO_TARGET_TMPDIR` is
/// under `target/`, not a memory-backed `/tmp`, where a sync costs nothing).
/// Run with `cargo test -p spyd-storage --test delete_path -- --ignored
/// --nocapture durable_single_writer`.
#[test]
#[ignore = "timing report on the real disk"]
fn durable_single_writer_throughput() {
    let directory = TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let engine = StorageEngine::open(&config(directory.path(), WalDurability::Sync)).unwrap();
    let operations = 2_000u32;
    let started = Instant::now();
    for index in 0..operations {
        engine.put(&key(index), b"durable").unwrap();
    }
    let elapsed = started.elapsed();
    println!(
        "durable single-writer puts: {operations} in {elapsed:?} = {:.0} ops/s",
        f64::from(operations) / elapsed.as_secs_f64()
    );
}

/// Durable throughput with concurrent writers on the real disk: group commit
/// shares one log sync among the writers waiting for it.
#[test]
#[ignore = "timing report on the real disk"]
fn durable_concurrent_writer_throughput() {
    let directory = TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let engine = std::sync::Arc::new(
        StorageEngine::open(&config(directory.path(), WalDurability::Sync)).unwrap(),
    );
    let writers = 16u32;
    let per_writer = 250u32;
    let started = Instant::now();
    let handles: Vec<_> = (0..writers)
        .map(|writer| {
            let engine = std::sync::Arc::clone(&engine);
            std::thread::spawn(move || {
                for index in 0..per_writer {
                    engine
                        .put(&key(writer * per_writer + index), b"durable")
                        .unwrap();
                }
            })
        })
        .collect();
    for handle in handles {
        handle.join().unwrap();
    }
    let elapsed = started.elapsed();
    let total = writers * per_writer;
    println!(
        "durable puts from {writers} writers: {total} in {elapsed:?} = {:.0} ops/s",
        f64::from(total) / elapsed.as_secs_f64()
    );
}
