//! Microbenchmarks for the hot paths of the storage engine.
//!
//! The benchmarks isolate the components that dominate the latency of a
//! request: the slotted page, the B+ tree descent, the log framing, the
//! memtable, and the page checksum. They complement the acceptance harness in
//! `sonic-bench`, which measures the latency of a complete request against a
//! store that holds a million records.

use std::sync::Arc;

use criterion::{Criterion, black_box, criterion_group, criterion_main};
use sonic_storage::buffer_pool::BufferPool;
use sonic_storage::memtable::{MemTable, payload_of};
use sonic_storage::mmap::MmapRegion;
use sonic_storage::page::{Page, PageType, SlotPosition};
use sonic_storage::row_store::BTree;
use sonic_storage::wal::{Record, decode_frame};
use tempfile::TempDir;

/// Number of entries that the page benchmarks fill.
const PAGE_ENTRIES: u32 = 100;

/// Size of the value stored under each key.
const VALUE_SIZE: usize = 100;

fn value(index: u32) -> Vec<u8> {
    let mut bytes = vec![0u8; VALUE_SIZE];
    bytes[..4].copy_from_slice(&index.to_le_bytes());
    bytes
}

/// Measure the slotted page, which every write and every read passes through.
fn slotted_page(c: &mut Criterion) {
    let mut group = c.benchmark_group("page");

    group.bench_function("insert_sequential", |b| {
        b.iter(|| {
            let mut page = Page::new(1, PageType::Leaf);
            for index in 0..PAGE_ENTRIES {
                page.insert(index as u16, &index.to_be_bytes(), &value(index))
                    .unwrap();
            }
            black_box(page)
        })
    });

    group.bench_function("insert_random", |b| {
        b.iter(|| {
            let mut page = Page::new(1, PageType::Leaf);
            for index in (0..PAGE_ENTRIES).rev() {
                // The multiply is exact in sixty-four bits: the multiplier is
                // coprime with the number of entries, so the keys of the page
                // are a permutation of the range and every key is inserted
                // once. A multiply that wraps in thirty-two bits collides,
                // and the page holds the same key twice.
                let key = ((u64::from(index) * 2_654_435_761) % PAGE_ENTRIES as u64).to_be_bytes();
                // A page keeps its keys in order, so a random key goes to the
                // position that the search finds for it.
                let position = match page.find_slot(&key).unwrap() {
                    SlotPosition::Found(slot) | SlotPosition::Absent(slot) => slot,
                };
                page.insert(position, &key, &value(index)).unwrap();
            }
            black_box(page)
        })
    });

    let mut filled = Page::new(1, PageType::Leaf);
    for index in 0..PAGE_ENTRIES {
        filled
            .insert(index as u16, &index.to_be_bytes(), &value(index))
            .unwrap();
    }

    group.bench_function("lookup", |b| {
        b.iter(|| {
            let mut found = 0usize;
            for index in 0..PAGE_ENTRIES {
                if matches!(
                    filled.find_slot(&index.to_be_bytes()).unwrap(),
                    SlotPosition::Found(_)
                ) {
                    found += 1;
                }
            }
            black_box(found)
        })
    });

    group.bench_function("checksum", |b| {
        b.iter(|| black_box(filled.compute_checksum()))
    });

    group.finish();
}

/// Measure the B+ tree, which turns a key into a page and a slot.
fn btree(c: &mut Criterion) {
    let directory = TempDir::new().unwrap();
    let region = Arc::new(MmapRegion::open(&directory.path().join("data.db")).unwrap());
    let pool = Arc::new(BufferPool::new(region, 256));
    let root = pool.allocate_page(PageType::Leaf).unwrap();
    let root_id = root.page_id();
    drop(root);

    let tree = BTree::open(Arc::clone(&pool), root_id);

    for index in 0..5_000u32 {
        tree.put(&index.to_be_bytes(), &value(index), u64::from(index) + 1)
            .unwrap();
    }

    let mut group = c.benchmark_group("btree");

    group.bench_function("point_read", |b| {
        let mut index = 0u32;
        b.iter(|| {
            index = (index + 1) % 5_000;
            // The multiplier is coprime with the modulus, so the keys of one
            // cycle are a permutation of the range and every key is read once
            // per cycle.
            let key = ((u64::from(index) * 2_654_435_761) % 5_000) as u32;
            black_box(tree.get(&key.to_be_bytes()).unwrap())
        })
    });

    group.bench_function("insert", |b| {
        let mut counter = 10_000u32;
        b.iter(|| {
            counter += 1;
            tree.put(
                &counter.to_be_bytes(),
                &value(counter),
                u64::from(counter) + 1,
            )
            .unwrap();
        })
    });

    group.finish();
}

/// Measure the log framing, which every committed write pays for.
fn wal_framing(c: &mut Criterion) {
    let mut group = c.benchmark_group("wal");

    group.bench_function("encode", |b| {
        b.iter(|| {
            let record = Record::Put {
                key: 42u32.to_be_bytes().to_vec(),
                value: value(42),
            };
            black_box(record.encode(1).unwrap())
        })
    });

    let encoded = Record::Put {
        key: 42u32.to_be_bytes().to_vec(),
        value: value(42),
    }
    .encode(1)
    .unwrap();

    group.bench_function("decode", |b| {
        b.iter(|| black_box(decode_frame(&encoded).unwrap()))
    });

    group.finish();
}

/// Measure the memtable, which every write passes through before it reaches
/// the row store.
fn memtable(c: &mut Criterion) {
    let mut group = c.benchmark_group("memtable");

    group.bench_function("insert", |b| {
        b.iter(|| {
            let table = MemTable::new(Arc::new(sonic_storage::buffer_pool::Arena::new(
                1024 * 1024,
            )));
            for index in 0..1_000u32 {
                table
                    .put(&index.to_be_bytes(), &value(index), index as u64 + 1)
                    .unwrap();
            }
            black_box(table)
        })
    });

    group.finish();
}

/// Measure the value path of the memtable, which is the part that runs on
/// every read that is served from memory.
fn memtable_value(c: &mut Criterion) {
    let table = MemTable::new(Arc::new(sonic_storage::buffer_pool::Arena::new(
        1024 * 1024,
    )));
    for index in 0..1_000u32 {
        table
            .put(&index.to_be_bytes(), &value(index), index as u64 + 1)
            .unwrap();
    }

    c.bench_function("memtable_lookup", |b| {
        let mut index = 0u32;
        b.iter(|| {
            index = (index + 1) % 1_000;
            // The same permutation as in the tree benchmark, so every key of
            // the table is read once per cycle.
            let key = ((u64::from(index) * 2_654_435_761) % 1_000) as u32;
            let found = table.get(&key.to_be_bytes());
            black_box(found.map(|value| payload_of(&value).map(<[u8]>::len)))
        })
    });
}

criterion_group!(
    benches,
    slotted_page,
    btree,
    wal_framing,
    memtable,
    memtable_value
);
criterion_main!(benches);
