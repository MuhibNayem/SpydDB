//! Isolate whether the storage read path scales across threads.
//!
//! This measures the raw `Store` scan, without the planner, the executor, or
//! row decoding: `workers` threads each scan a disjoint half-open key range,
//! against one thread scanning the whole range. If the ratio is far from
//! `workers`, the bottleneck is in storage, not in the query engine.

use std::sync::Arc;
use std::time::{Duration, Instant};

use sonic_core::config::{SonicConfig, WalDurability};
use sonic_storage::{BatchOperation, StorageEngine};
use tempfile::TempDir;

fn config(directory: &std::path::Path) -> SonicConfig {
    let mut config = SonicConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    config.wal.durability = WalDurability::Async;
    config.memtable.max_size_bytes = 4 * 1024 * 1024;
    config.buffer_pool.pool_size_pages = 4096;
    config
}

const ROWS: u64 = 200_000;
const PREFIX: u8 = 0xAA;

fn key(id: u64) -> Vec<u8> {
    let mut key = vec![PREFIX];
    key.extend_from_slice(&id.to_be_bytes());
    key
}

/// Read every key in `[start, end)` with a batch scan, counting rows so the
/// work cannot be optimized away.
fn scan_range(engine: &StorageEngine, start: u64, end: u64) -> usize {
    let mut cursor = Some(key(start));
    let end_key = key(end);
    let mut rows = 0;
    while let Some(from) = cursor {
        let batch = engine.scan_batch(&from, Some(&end_key), 256).expect("scan");
        rows += batch.entries.len();
        cursor = batch.resume;
        if batch.entries.is_empty() {
            break;
        }
    }
    rows
}

fn build(directory: &std::path::Path) -> Arc<StorageEngine> {
    let engine = StorageEngine::open(&config(directory)).expect("open");
    let mut operations = Vec::with_capacity(1_000);
    for id in 0..ROWS {
        operations.push(BatchOperation::Put {
            key: key(id),
            value: vec![7u8; 100],
        });
        if operations.len() == 1_000 {
            engine.write_batch(&operations).expect("write");
            operations.clear();
        }
    }
    if !operations.is_empty() {
        engine.write_batch(&operations).expect("write");
    }
    engine.flush().expect("flush");
    Arc::new(engine)
}

fn time_sequential(engine: &StorageEngine, repeats: usize) -> (Duration, usize) {
    let mut best = Duration::from_secs(u64::MAX);
    let mut rows = 0;
    for _ in 0..repeats {
        let start = Instant::now();
        rows = scan_range(engine, 0, ROWS);
        best = best.min(start.elapsed());
    }
    (best, rows)
}

fn time_parallel(engine: &Arc<StorageEngine>, workers: u64, repeats: usize) -> (Duration, usize) {
    let total = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let mut best = Duration::from_secs(u64::MAX);
    for _ in 0..repeats {
        total.store(0, std::sync::atomic::Ordering::Relaxed);
        let start = Instant::now();
        std::thread::scope(|scope| {
            for worker in 0..workers {
                let engine = Arc::clone(engine);
                let total = Arc::clone(&total);
                scope.spawn(move || {
                    let span = ROWS / workers;
                    let begin = worker * span;
                    let end = if worker + 1 == workers {
                        ROWS
                    } else {
                        begin + span
                    };
                    let rows = scan_range(&engine, begin, end);
                    total.fetch_add(rows, std::sync::atomic::Ordering::Relaxed);
                });
            }
        });
        best = best.min(start.elapsed());
    }
    (best, total.load(std::sync::atomic::Ordering::Relaxed))
}

#[test]
fn a_storage_scan_scales_across_threads() {
    let directory = TempDir::new().unwrap();
    let engine = build(directory.path());

    let (sequential, rows) = time_sequential(&engine, 5);
    assert_eq!(rows, ROWS as usize, "the sequential scan lost rows");

    for workers in [2u64, 4, 8] {
        let (parallel, rows) = time_parallel(&engine, workers, 5);
        assert_eq!(rows, ROWS as usize, "{workers} workers lost rows");
        let ratio = sequential.as_secs_f64() / parallel.as_secs_f64();
        eprintln!(
            "storage scan: 1 worker {sequential:?}, {workers} workers {parallel:?} \
             (speed-up {ratio:.2}x)"
        );
    }
}
