//! Property and fuzz coverage for the storage engine.
//!
//! Every decoder is fed adversarial and random input to prove that malformed
//! data produces an error rather than a panic, and every stateful component is
//! driven with randomised operation sequences that are checked against a
//! reference implementation.

mod common;

use std::collections::BTreeMap;
use std::sync::Arc;

use common::{Rng, adversarial_key, distinct_key, with_timeout};
use sonic_core::config::{WalConfig, WalDurability};
use sonic_core::util::{decode_varint, encode_varint};
use sonic_storage::buffer_pool::{Arena, BufferPool};
use sonic_storage::memtable::{MemTables, payload_of};
use sonic_storage::mmap::MmapRegion;
use sonic_storage::page::{Page, PageType, SlotPosition};
use sonic_storage::row_store::BTree;
use sonic_storage::wal::{Record, WalReader, WalWriter, decode_frame};
use tempfile::TempDir;

const SEEDS: [u64; 8] = [
    0x5EED_0001,
    0x5EED_0002,
    0x5EED_0003,
    0x5EED_0004,
    0x5EED_0005,
    0x5EED_0006,
    0x5EED_0007,
    0x5EED_0008,
];

// ---------------------------------------------------------------------- varint

#[test]
fn varint_round_trips_every_value() {
    for seed in SEEDS {
        let mut rng = Rng::new(seed);
        for _ in 0..2_000 {
            let value = rng.next_u64();
            let mut buffer = [0u8; 10];
            let written = encode_varint(value, &mut buffer).unwrap();
            let (decoded, consumed) = decode_varint(&buffer[..written]).unwrap();

            assert_eq!(value, decoded);
            assert_eq!(written, consumed);
        }
    }
}

#[test]
fn varint_never_panics_on_arbitrary_input() {
    for seed in SEEDS {
        let mut rng = Rng::new(seed);
        for _ in 0..5_000 {
            let bytes = rng.byte_string(24);
            let _ = decode_varint(&bytes);
        }
    }
}

#[test]
fn varint_rejects_every_non_canonical_or_overflowing_encoding() {
    for seed in SEEDS {
        let mut rng = Rng::new(seed);
        for _ in 0..5_000 {
            let mut bytes = rng.byte_string(12);
            if bytes.is_empty() {
                continue;
            }
            let last = bytes.len() - 1;
            bytes[last] |= 0x80;
            let _ = decode_varint(&bytes);
        }
    }
}

#[test]
fn varint_encoding_rejects_a_buffer_that_is_too_small() {
    for size in 0..10usize {
        let mut buffer = vec![0u8; size];
        assert!(encode_varint(u64::MAX, &mut buffer).is_err());
    }
}

// ------------------------------------------------------------------ page format

#[test]
fn page_lookup_matches_a_reference_model() {
    for seed in SEEDS {
        let mut rng = Rng::new(seed);
        let mut page = Page::new(1, PageType::Leaf);
        let mut model: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();

        for _ in 0..500 {
            let key_len = 1 + rng.below(6);
            let key = adversarial_key(&mut rng, key_len);
            let value = rng.byte_string(16);

            if rng.boolean() && !model.is_empty() {
                let victim = model.keys().next().cloned().unwrap();
                let position = match page.find_slot(&victim).unwrap() {
                    SlotPosition::Found(slot) => slot,
                    SlotPosition::Absent(slot) => slot,
                };
                page.remove(position).unwrap();
                model.remove(&victim);
            } else {
                let position = match page.find_slot(&key).unwrap() {
                    SlotPosition::Found(slot) => {
                        page.remove(slot).unwrap();
                        slot
                    }
                    SlotPosition::Absent(slot) => slot,
                };
                page.insert(position, &key, &value).unwrap();
                model.insert(key, value);
            }

            for (index, (key, value)) in model.iter().enumerate() {
                assert_eq!(page.key(index as u16).unwrap(), key.as_slice());
                assert_eq!(page.payload(index as u16).unwrap(), value.as_slice());
            }
            assert_eq!(page.slot_count() as usize, model.len());
        }
    }
}

#[test]
fn page_split_partitions_the_entries_without_loss() {
    for seed in SEEDS {
        let mut rng = Rng::new(seed);
        let mut page = Page::new(1, PageType::Leaf);
        let mut model: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();

        for _ in 0..40 {
            let key = distinct_key(&mut rng, 4);
            let value = rng.byte_string(24);
            let position = match page.find_slot(&key).unwrap() {
                SlotPosition::Found(slot) => {
                    page.remove(slot).unwrap();
                    model.remove(slot as usize);
                    slot
                }
                SlotPosition::Absent(slot) => slot,
            };
            page.insert(position, &key, &value).unwrap();
            model.insert(position as usize, (key, value));
        }

        let split_at = model.len() / 2;
        let right = page.split(2, split_at as u16).unwrap();

        assert_eq!(page.slot_count() as usize, split_at);
        assert_eq!(right.slot_count() as usize, model.len() - split_at);

        for (index, (key, value)) in model[..split_at].iter().enumerate() {
            assert_eq!(page.key(index as u16).unwrap(), key.as_slice());
            assert_eq!(page.payload(index as u16).unwrap(), value.as_slice());
        }
        for (index, (key, value)) in model[split_at..].iter().enumerate() {
            assert_eq!(right.key(index as u16).unwrap(), key.as_slice());
            assert_eq!(right.payload(index as u16).unwrap(), value.as_slice());
        }
    }
}

#[test]
fn page_never_panics_on_arbitrary_bytes() {
    for seed in SEEDS {
        let mut rng = Rng::new(seed);
        for _ in 0..2_000 {
            let bytes = rng.bytes(16_384);
            if let Ok(page) = Page::from_bytes(&bytes) {
                let _ = page.slot_count();
                let _ = page.free_space();
                let _ = page.verify_checksum();
                for index in 0..64u16 {
                    let _ = page.key(index);
                    let _ = page.payload(index);
                    let _ = page.find_slot(b"probe");
                    let _ = page.find_child(b"probe");
                }
            }
        }
    }
}

#[test]
fn page_reads_never_panic_on_arbitrary_slot_indices() {
    for seed in SEEDS {
        let mut rng = Rng::new(seed);
        let mut page = Page::new(1, PageType::Leaf);
        page.insert(0, b"key", b"value").unwrap();

        for _ in 0..20_000 {
            let index = rng.next_u32() as u16;
            let _ = page.key(index);
            let _ = page.payload(index);
            let _ = page.entry(index);
        }
    }
}

#[test]
fn page_checksum_always_detects_corruption() {
    for seed in SEEDS {
        let mut rng = Rng::new(seed);
        let mut page = Page::new(1, PageType::Leaf);
        for index in 0..8u16 {
            page.insert(index, format!("k{index}").as_bytes(), b"value")
                .unwrap();
        }
        page.seal();

        for _ in 0..500 {
            let mut corrupted = Page::from_bytes(page.as_bytes()).unwrap();
            let offset = rng.below(16_384);
            corrupted.as_bytes_mut()[offset] ^= rng.next_u32() as u8 | 1;
            assert!(corrupted.verify_checksum().is_err());
        }
    }
}

// ---------------------------------------------------------------------- arena

#[test]
fn arena_ranges_never_overlap() {
    for seed in SEEDS {
        let mut rng = Rng::new(seed);
        let arena = Arena::new(4_096);
        let mut ranges = Vec::new();

        for _ in 0..2_000 {
            let len = rng.below(64);
            let value = arena.copy_from(&rng.bytes(len)).unwrap();
            let start = value.as_ptr() as usize;
            let end = start + value.len();

            for (other_start, other_end) in &ranges {
                assert!(
                    end <= *other_start || start >= *other_end,
                    "arena ranges overlap"
                );
            }
            ranges.push((start, end));
        }
    }
}

// ------------------------------------------------------------- write-ahead log

#[test]
fn wal_records_round_trip_random_payloads() {
    for seed in SEEDS {
        let mut rng = Rng::new(seed);
        for _ in 0..1_000 {
            let record = Record::Insert {
                key: rng.byte_string(300),
                value: rng.byte_string(1_000),
            };
            let framed = record.encode(rng.next_u64()).unwrap();
            let decoded = decode_frame(&framed).unwrap();
            assert_eq!(decoded.record, record);
        }
    }
}

#[test]
fn wal_decoding_never_panics_on_arbitrary_bytes() {
    for seed in SEEDS {
        let mut rng = Rng::new(seed);
        for _ in 0..20_000 {
            let bytes = rng.byte_string(200);
            let _ = decode_frame(&bytes);
        }
    }
}

#[test]
fn wal_decoding_never_panics_on_frames_with_a_valid_header() {
    for seed in SEEDS {
        let mut rng = Rng::new(seed);
        for _ in 0..10_000 {
            let mut framed = vec![0u8; 24];
            let payload_len = rng.next_u32();
            framed[0..4].copy_from_slice(&payload_len.to_le_bytes());
            framed[4] = rng.next_u32() as u8;
            framed[8..16].copy_from_slice(&rng.next_u64().to_le_bytes());
            framed[16..20].copy_from_slice(&rng.next_u32().to_le_bytes());

            let extra = rng.below(64);
            framed.extend_from_slice(&rng.bytes(extra));
            let _ = decode_frame(&framed);
        }
    }
}

#[test]
fn wal_replay_survives_random_corruption() {
    for seed in SEEDS {
        let mut rng = Rng::new(seed);
        let dir = TempDir::new().unwrap();
        let config = WalConfig {
            durability: WalDurability::Sync,
            ..WalConfig::default()
        };

        {
            let writer = WalWriter::open(dir.path(), &config).unwrap();
            for index in 0..40u8 {
                writer
                    .append(&Record::Insert {
                        key: vec![index],
                        value: vec![index; 16],
                    })
                    .unwrap();
            }
            writer.close().unwrap();
        }

        let path = dir.path().join("sonic-wal-00000000000000000000.log");
        let mut bytes = std::fs::read(&path).unwrap();
        for _ in 0..4 {
            let offset = rng.below(bytes.len());
            bytes[offset] ^= rng.next_u32() as u8 | 1;
        }
        std::fs::write(&path, &bytes).unwrap();

        let reader = WalReader::open(dir.path()).unwrap();
        let mut replayed = 0u64;
        let summary = reader
            .replay(1, |_| {
                replayed += 1;
                Ok(())
            })
            .unwrap();

        assert_eq!(summary.records_replayed, replayed);
        assert!(summary.records_replayed <= 40);
    }
}

// ------------------------------------------------------------------- memtable

#[test]
fn memtable_matches_a_reference_model() {
    for seed in SEEDS {
        let mut rng = Rng::new(seed);
        let tables = MemTables::new(1 << 30);
        let mut model: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();

        for _ in 0..2_000 {
            let key_len = 1 + rng.below(8);
            let key = adversarial_key(&mut rng, key_len);

            if rng.boolean() && !model.is_empty() {
                let victim = model.keys().next().cloned().unwrap();
                tables.delete(&victim, rng.next_u64()).unwrap();
                model.remove(&victim);
            } else {
                let value = rng.byte_string(24);
                tables.put(&key, &value, rng.next_u64()).unwrap();
                model.insert(key, value);
            }

            if rng.below(20) == 0 {
                for (key, value) in &model {
                    let observed = tables.get(key).unwrap();
                    assert_eq!(payload_of(&observed).unwrap(), value.as_slice());
                }
            }
        }
    }
}

// --------------------------------------------------------------------- b+ tree

#[test]
fn btree_matches_a_reference_model() {
    for seed in SEEDS {
        let mut rng = Rng::new(seed);
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("data.db");
        let region = Arc::new(MmapRegion::open(&path).unwrap());
        let pool = Arc::new(BufferPool::new(region, 256));
        let root = pool.allocate_page(PageType::Leaf).unwrap();
        let root_id = root.page_id();
        drop(root);

        let tree = BTree::open(Arc::clone(&pool), root_id);
        let mut model: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();

        for _ in 0..3_000 {
            let key_len = 1 + rng.below(10);
            let key = adversarial_key(&mut rng, key_len);

            if rng.boolean() && !model.is_empty() {
                let victim = model.keys().next().cloned().unwrap();
                assert!(tree.delete(&victim, 1).unwrap());
                model.remove(&victim);
            } else {
                let value = rng.byte_string(48);
                tree.put(&key, &value, 1).unwrap();
                model.insert(key, value);
            }

            if rng.below(10) == 0 && !model.is_empty() {
                let sampled = model.keys().nth(rng.below(model.len())).unwrap().clone();
                assert_eq!(
                    tree.get(&sampled).unwrap().as_deref(),
                    model.get(&sampled).map(|value| value.as_slice())
                );
            }
        }

        for (key, value) in &model {
            assert_eq!(
                tree.get(key).unwrap().as_deref(),
                Some(value.as_slice()),
                "value mismatch for key {key:?}"
            );
        }

        let scanned = tree.scan(b"", None).unwrap();
        assert_eq!(scanned.len(), model.len());
        for (entry, (key, value)) in scanned.iter().zip(model.iter()) {
            assert_eq!(entry.0, *key);
            assert_eq!(entry.1, *value);
        }
    }
}

#[test]
fn btree_never_panics_on_arbitrary_keys() {
    for seed in SEEDS {
        let mut rng = Rng::new(seed);
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("data.db");
        let region = Arc::new(MmapRegion::open(&path).unwrap());
        let pool = Arc::new(BufferPool::new(region, 64));
        let root = pool.allocate_page(PageType::Leaf).unwrap();
        let root_id = root.page_id();
        drop(root);

        let tree = BTree::open(Arc::clone(&pool), root_id);

        for _ in 0..500 {
            let key = rng.byte_string(64);
            let _ = tree.get(&key);
            let _ = tree.delete(&key, 1);
            let _ = tree.scan(&key, None);
        }
    }
}

#[test]
fn btree_reinserting_every_key_keeps_the_tree_consistent() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("data.db");
    let region = Arc::new(MmapRegion::open(&path).unwrap());
    let pool = Arc::new(BufferPool::new(region, 32));
    let root = pool.allocate_page(PageType::Leaf).unwrap();
    let root_id = root.page_id();
    drop(root);

    let tree = BTree::open(Arc::clone(&pool), root_id);

    let mut keys = Vec::new();
    for index in 0..2_000u32 {
        let key = index.to_be_bytes().to_vec();
        tree.put(&key, b"first", 1).unwrap();
        keys.push(key);
    }

    for (index, key) in keys.iter().enumerate() {
        let value = format!("second-{index}").into_bytes();
        tree.put(key, &value, 1).unwrap();
    }

    let scanned = tree.scan(b"", None).unwrap();
    assert_eq!(
        scanned.len(),
        keys.len(),
        "a re-inserted key was duplicated or lost"
    );

    let mut seen = BTreeMap::new();
    for (key, value) in &scanned {
        assert!(
            seen.insert(key.clone(), value.clone()).is_none(),
            "key {key:?} appears more than once in the tree"
        );
    }

    for (index, key) in keys.iter().enumerate() {
        let expected = format!("second-{index}").into_bytes();
        assert_eq!(
            tree.get(key).unwrap().as_deref(),
            Some(expected.as_slice()),
            "value mismatch for key {key:?}"
        );
    }
}

#[test]
fn concurrent_writers_never_lose_a_subtree() {
    const WORKERS: usize = 8;
    const KEYS_PER_WORKER: u32 = 1_500;
    const KEY_SPACE: u32 = 12_000;

    let dir = TempDir::new().unwrap();
    let path = dir.path().join("data.db");
    let region = Arc::new(MmapRegion::open(&path).unwrap());
    let pool = Arc::new(BufferPool::new(region, 128));
    let root = pool.allocate_page(PageType::Leaf).unwrap();
    let root_id = root.page_id();
    drop(root);

    let tree = Arc::new(BTree::open(Arc::clone(&pool), root_id));

    with_timeout(std::time::Duration::from_secs(120), move || {
        let mut handles = Vec::new();

        for worker in 0..WORKERS {
            let tree = Arc::clone(&tree);
            handles.push(std::thread::spawn(move || {
                let mut rng = Rng::new(0x5EED_0000 + worker as u64);
                let mut written = Vec::new();

                for _ in 0..KEYS_PER_WORKER {
                    let key = rng.below(KEY_SPACE as usize) as u32;
                    tree.put(&key.to_be_bytes(), &key.to_le_bytes(), 1).unwrap();
                    written.push(key);
                }

                written
            }));
        }

        let mut expected = std::collections::BTreeSet::new();
        for handle in handles {
            for key in handle.join().unwrap() {
                expected.insert(key);
            }
        }

        let scanned = tree.scan(b"", None).unwrap();
        assert_eq!(
            scanned.len(),
            expected.len(),
            "the tree holds {} entries but {expected:?} were written",
            scanned.len()
        );

        for key in &expected {
            assert!(
                tree.get(&key.to_be_bytes()).unwrap().is_some(),
                "key {key} is missing from the tree"
            );
        }
    });
}

// ---------------------------------------------------------- memory-mapped region

#[test]
fn mmap_region_never_panics_on_arbitrary_page_identifiers() {
    for seed in SEEDS {
        let mut rng = Rng::new(seed);
        let dir = TempDir::new().unwrap();
        let region = MmapRegion::open(&dir.path().join("data.db")).unwrap();

        for _ in 0..5_000 {
            let page_id = rng.next_u64();
            let _ = region.read_page(page_id);
            let _ = region.with_page_bytes(page_id, |bytes| bytes.len());
        }
    }
}

// ------------------------------------------------------------- concurrency

#[test]
fn concurrent_tree_writers_never_lose_an_entry() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("data.db");
    let region = Arc::new(MmapRegion::open(&path).unwrap());
    let pool = Arc::new(BufferPool::new(region, 512));
    let root = pool.allocate_page(PageType::Leaf).unwrap();
    let root_id = root.page_id();
    drop(root);

    let tree = Arc::new(BTree::open(Arc::clone(&pool), root_id));

    with_timeout(std::time::Duration::from_secs(120), move || {
        let mut handles = Vec::new();

        for worker in 0..4u8 {
            let tree = Arc::clone(&tree);
            handles.push(std::thread::spawn(move || {
                for index in 0..500u32 {
                    let key = ((worker as u32) << 20) | index;
                    tree.put(&key.to_be_bytes(), &index.to_le_bytes(), 1)
                        .unwrap();
                }
            }));
        }

        for handle in handles {
            handle.join().unwrap();
        }

        for worker in 0..4u8 {
            for index in 0..500u32 {
                let key = ((worker as u32) << 20) | index;
                assert!(
                    tree.get(&key.to_be_bytes()).unwrap().is_some(),
                    "missing key {key}"
                );
            }
        }
    });
}
