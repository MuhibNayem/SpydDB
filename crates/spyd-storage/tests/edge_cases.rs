//! Exhaustive edge-case coverage for the storage engine.

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::{Rng, with_timeout};
use spyd_core::config::{WalConfig, WalDurability};
use spyd_storage::buffer_pool::BufferPool;
use spyd_storage::memtable::{MemTables, payload_of};
use spyd_storage::meta::{META_PAGE_ID, MetaPage};
use spyd_storage::mmap::MmapRegion;
use spyd_storage::page::{
    DATA_START, PAGE_CAPACITY, PAGE_HEADER_SIZE, PAGE_SIZE, Page, PageType, SlotPosition,
};
use spyd_storage::row_store::BTree;
use spyd_storage::wal::{
    RECORD_HEADER_SIZE, Record, SEGMENT_HEADER_SIZE, SegmentRead, WalReader, WalWriter,
    decode_frame, framed_size,
};
use tempfile::TempDir;

fn leaf() -> Page {
    Page::new(1, PageType::Leaf)
}

fn wal_config(durability: WalDurability) -> WalConfig {
    WalConfig {
        durability,
        group_commit_interval: Duration::from_millis(1),
        ..WalConfig::default()
    }
}

fn pool_with(path: &std::path::Path, pages: usize) -> Arc<BufferPool> {
    let region = Arc::new(MmapRegion::open(path).unwrap());
    Arc::new(BufferPool::new(region, pages))
}

fn tree_with(path: &std::path::Path, pages: usize) -> (Arc<BufferPool>, BTree) {
    let pool = pool_with(path, pages);
    let root = pool.allocate_page(PageType::Leaf).unwrap();
    let root_id = root.page_id();
    drop(root);
    let tree = BTree::open(Arc::clone(&pool), root_id);
    (pool, tree)
}

// ---------------------------------------------------------------- page format

#[test]
fn empty_page_reports_full_capacity() {
    let page = leaf();
    assert_eq!(page.slot_count(), 0);
    assert_eq!(page.data_end() as usize, DATA_START);
    assert_eq!(page.free_space(), PAGE_CAPACITY);
    assert_eq!(
        page.find_slot(b"anything").unwrap(),
        SlotPosition::Absent(0)
    );
}

#[test]
fn empty_key_is_accepted() {
    let mut page = leaf();
    page.insert(0, b"", b"value").unwrap();
    assert_eq!(page.key(0).unwrap(), b"");
    assert_eq!(page.payload(0).unwrap(), b"value");
    assert_eq!(page.find_slot(b"").unwrap(), SlotPosition::Found(0));
}

#[test]
fn empty_value_is_accepted() {
    let mut page = leaf();
    page.insert(0, b"key", b"").unwrap();
    assert_eq!(page.payload(0).unwrap(), b"");
    assert_eq!(page.slot_count(), 1);
}

#[test]
fn key_longer_than_the_field_limit_is_rejected() {
    let mut page = leaf();
    let key = vec![b'k'; 65_536];
    assert!(page.insert(0, &key, b"value").is_err());
    assert_eq!(page.slot_count(), 0);
}

#[test]
fn payload_longer_than_the_field_limit_is_rejected() {
    let mut page = leaf();
    let value = vec![b'v'; 65_536];
    assert!(page.insert(0, b"key", &value).is_err());
    assert_eq!(page.slot_count(), 0);
}

#[test]
fn insert_beyond_the_slot_count_is_rejected() {
    let mut page = leaf();
    page.insert(0, b"a", b"1").unwrap();
    assert!(page.insert(5, b"b", b"2").is_err());
}

#[test]
fn find_slot_reports_every_boundary_position() {
    let mut page = leaf();
    page.insert(0, b"b", b"1").unwrap();
    page.insert(1, b"d", b"2").unwrap();
    page.insert(2, b"f", b"3").unwrap();

    assert_eq!(page.find_slot(b"a").unwrap(), SlotPosition::Absent(0));
    assert_eq!(page.find_slot(b"b").unwrap(), SlotPosition::Found(0));
    assert_eq!(page.find_slot(b"c").unwrap(), SlotPosition::Absent(1));
    assert_eq!(page.find_slot(b"d").unwrap(), SlotPosition::Found(1));
    assert_eq!(page.find_slot(b"e").unwrap(), SlotPosition::Absent(2));
    assert_eq!(page.find_slot(b"f").unwrap(), SlotPosition::Found(2));
    assert_eq!(page.find_slot(b"g").unwrap(), SlotPosition::Absent(3));
}

#[test]
fn find_child_on_an_empty_node_returns_zero() {
    let page = Page::new(1, PageType::Internal);
    assert_eq!(page.find_child(b"anything").unwrap(), 0);
}

#[test]
fn find_child_uses_the_last_separator_not_greater_than_the_key() {
    let mut page = Page::new(1, PageType::Internal);
    page.insert(0, b"a", &0u64.to_le_bytes()).unwrap();
    page.insert(1, b"m", &1u64.to_le_bytes()).unwrap();
    page.insert(2, b"z", &2u64.to_le_bytes()).unwrap();

    assert_eq!(page.find_child(b"a").unwrap(), 0);
    assert_eq!(page.find_child(b"l").unwrap(), 0);
    assert_eq!(page.find_child(b"m").unwrap(), 1);
    assert_eq!(page.find_child(b"y").unwrap(), 1);
    assert_eq!(page.find_child(b"z").unwrap(), 2);
    assert_eq!(page.find_child(b"zz").unwrap(), 2);
    assert_eq!(page.find_child(b"0").unwrap(), 0);
}

#[test]
fn removing_the_only_slot_empties_the_page() {
    let mut page = leaf();
    page.insert(0, b"key", b"value").unwrap();
    page.remove(0).unwrap();

    assert_eq!(page.slot_count(), 0);
    assert_eq!(page.free_space(), PAGE_CAPACITY);
    assert_eq!(page.find_slot(b"key").unwrap(), SlotPosition::Absent(0));
}

#[test]
fn removing_from_an_empty_page_is_rejected() {
    let mut page = leaf();
    assert!(page.remove(0).is_err());
}

#[test]
fn removing_an_out_of_range_slot_is_rejected() {
    let mut page = leaf();
    page.insert(0, b"key", b"value").unwrap();
    assert!(page.remove(1).is_err());
}

#[test]
fn reading_an_out_of_range_slot_is_rejected() {
    let page = leaf();
    assert!(page.key(0).is_err());
    assert!(page.payload(0).is_err());
}

#[test]
fn split_beyond_the_last_slot_is_rejected() {
    let mut page = leaf();
    page.insert(0, b"a", b"1").unwrap();
    page.insert(1, b"b", b"2").unwrap();

    assert!(page.split(9, 3).is_err());
}

#[test]
fn split_at_the_first_slot_moves_every_entry_to_the_new_page() {
    let mut page = leaf();
    page.insert(0, b"a", b"1").unwrap();
    page.insert(1, b"b", b"2").unwrap();

    let right = page.split(9, 0).unwrap();

    assert_eq!(page.slot_count(), 0);
    assert_eq!(right.slot_count(), 2);
    assert_eq!(right.key(0).unwrap(), b"a");
    assert_eq!(right.key(1).unwrap(), b"b");
}

#[test]
fn split_at_the_last_slot_moves_no_entry_to_the_new_page() {
    let mut page = leaf();
    page.insert(0, b"a", b"1").unwrap();
    page.insert(1, b"b", b"2").unwrap();

    let right = page.split(9, 2).unwrap();

    assert_eq!(page.slot_count(), 2);
    assert_eq!(right.slot_count(), 0);
}

#[test]
fn split_of_a_two_slot_page_keeps_one_entry_on_each_side() {
    let mut page = leaf();
    page.insert(0, b"a", b"1").unwrap();
    page.insert(1, b"b", b"2").unwrap();

    let right = page.split(9, 1).unwrap();
    assert_eq!(page.slot_count(), 1);
    assert_eq!(right.slot_count(), 1);
    assert_eq!(page.key(0).unwrap(), b"a");
    assert_eq!(right.key(0).unwrap(), b"b");
}

#[test]
fn page_version_increments_monotonically() {
    let mut page = leaf();
    assert_eq!(page.version(), 0);
    assert_eq!(page.bump_version(), 1);
    assert_eq!(page.bump_version(), 2);
    assert_eq!(page.version(), 2);
}

#[test]
fn checksum_detects_every_single_byte_corruption() {
    let mut page = leaf();
    for index in 0..16u16 {
        // The keys are padded, because the keys of a page are kept in
        // ascending order and an unpadded number does not sort the way a
        // number reads.
        page.insert(index, format!("k{index:02}").as_bytes(), b"value")
            .unwrap();
    }
    page.seal();
    page.verify_checksum().unwrap();

    for offset in 0..PAGE_SIZE {
        let mut corrupted = Page::from_bytes(page.as_bytes()).unwrap();
        corrupted.as_bytes_mut()[offset] ^= 0x01;
        assert!(
            corrupted.verify_checksum().is_err(),
            "corruption at byte {offset} was not detected"
        );
    }
}

#[test]
fn from_bytes_rejects_a_short_buffer() {
    assert!(Page::from_bytes(&[0u8; PAGE_SIZE - 1]).is_err());
    assert!(Page::from_bytes(&[0u8; PAGE_SIZE + 1]).is_err());
    assert!(Page::from_bytes(&[]).is_err());
}

#[test]
fn compact_preserves_order_and_content() {
    let mut page = leaf();
    for index in 0..20u16 {
        page.insert(index, format!("k{index:03}").as_bytes(), b"value")
            .unwrap();
    }
    page.remove(5).unwrap();
    page.remove(0).unwrap();

    assert_eq!(page.slot_count(), 18);
    for index in 0..18u16 {
        let expected = if index < 4 {
            format!("k{:03}", index + 1)
        } else {
            format!("k{:03}", index + 2)
        };
        assert_eq!(page.key(index).unwrap(), expected.as_bytes());
    }
}

// --------------------------------------------------------------- write-ahead log

#[test]
fn empty_segment_yields_no_records() {
    let dir = TempDir::new().unwrap();
    let writer = WalWriter::open(dir.path(), &wal_config(WalDurability::Sync)).unwrap();
    writer.close().unwrap();

    let reader = WalReader::open(dir.path()).unwrap();
    let summary = reader.replay(1, |_| Ok(())).unwrap();
    assert_eq!(summary.records_replayed, 0);
}

#[test]
fn record_with_empty_key_and_value_round_trips() {
    let record = Record::Insert {
        key: Vec::new(),
        value: Vec::new(),
    };
    let framed = record.encode(7).unwrap();
    let decoded = decode_frame(&framed).unwrap();
    assert_eq!(decoded.lsn, 7);
    assert_eq!(decoded.record, record);
}

#[test]
fn record_with_the_largest_key_round_trips() {
    let record = Record::Insert {
        key: vec![b'k'; 65_535],
        value: vec![b'v'; 65_535],
    };
    let framed = record.encode(1).unwrap();
    assert_eq!(framed.len(), RECORD_HEADER_SIZE + 8 + 65_535 + 65_535);
    let decoded = decode_frame(&framed).unwrap();
    assert_eq!(decoded.record, record);
}

#[test]
fn oversized_payload_length_is_rejected_without_panicking() {
    let mut framed = Record::Insert {
        key: b"k".to_vec(),
        value: b"v".to_vec(),
    }
    .encode(1)
    .unwrap();
    framed[0..4].copy_from_slice(&u32::MAX.to_le_bytes());

    assert!(decode_frame(&framed).is_err());
}

#[test]
fn payload_length_longer_than_the_frame_is_rejected() {
    let mut framed = Record::Insert {
        key: b"k".to_vec(),
        value: b"v".to_vec(),
    }
    .encode(1)
    .unwrap();
    framed[0..4].copy_from_slice(&9_999u32.to_le_bytes());

    assert!(decode_frame(&framed).is_err());
}

#[test]
fn truncated_frame_is_rejected() {
    let framed = Record::Insert {
        key: b"k".to_vec(),
        value: b"v".to_vec(),
    }
    .encode(1)
    .unwrap();
    assert!(decode_frame(&framed[..framed.len() - 1]).is_err());
    assert!(decode_frame(&framed[..RECORD_HEADER_SIZE - 1]).is_err());
}

#[test]
fn unknown_record_type_is_rejected() {
    let mut framed = Record::Insert {
        key: b"k".to_vec(),
        value: b"v".to_vec(),
    }
    .encode(1)
    .unwrap();
    framed[4] = 0xEE;
    assert!(decode_frame(&framed).is_err());
}

#[test]
fn replay_stops_at_a_corrupt_record_and_keeps_earlier_ones() {
    let dir = TempDir::new().unwrap();
    let writer = WalWriter::open(dir.path(), &wal_config(WalDurability::Sync)).unwrap();
    for index in 0..10u8 {
        writer
            .append(&Record::Insert {
                key: vec![index],
                value: b"v".to_vec(),
            })
            .unwrap();
    }
    writer.close().unwrap();

    let path = dir.path().join("spyd-wal-00000000000000000000.log");
    let mut bytes = std::fs::read(&path).unwrap();
    let corrupt_at = common::logical_end(&path) - 3;
    bytes[corrupt_at] ^= 0xFF;
    std::fs::write(&path, &bytes).unwrap();

    let reader = WalReader::open(dir.path()).unwrap();
    let mut seen = Vec::new();
    let summary = reader
        .replay(1, |frame| {
            seen.push(frame.lsn);
            Ok(())
        })
        .unwrap();

    assert_eq!(seen.len(), 9);
    assert_eq!(summary.records_replayed, 9);
    assert!(summary.truncated_tail);
}

#[test]
fn a_torn_tail_does_not_fail_the_replay() {
    let dir = TempDir::new().unwrap();
    let writer = WalWriter::open(dir.path(), &wal_config(WalDurability::Sync)).unwrap();
    writer
        .append(&Record::Insert {
            key: b"k".to_vec(),
            value: b"v".to_vec(),
        })
        .unwrap();
    writer.close().unwrap();

    let path = dir.path().join("spyd-wal-00000000000000000000.log");
    let mut bytes = std::fs::read(&path).unwrap();
    let end = common::logical_end(&path);
    bytes[end..end + 3].copy_from_slice(&[0x80, 0x80, 0x80]);
    std::fs::write(&path, &bytes).unwrap();

    let reader = WalReader::open(dir.path()).unwrap();
    let summary = reader.replay(1, |_| Ok(())).unwrap();
    assert_eq!(summary.records_replayed, 1);
    assert!(summary.truncated_tail);
}

#[test]
fn reopening_the_log_continues_the_sequence_numbers() {
    let dir = TempDir::new().unwrap();
    {
        let writer = WalWriter::open(dir.path(), &wal_config(WalDurability::Sync)).unwrap();
        writer
            .append(&Record::Insert {
                key: b"a".to_vec(),
                value: b"1".to_vec(),
            })
            .unwrap();
        writer.close().unwrap();
    }

    let writer = WalWriter::open(dir.path(), &wal_config(WalDurability::Sync)).unwrap();
    let lsn = writer
        .append(&Record::Insert {
            key: b"b".to_vec(),
            value: b"2".to_vec(),
        })
        .unwrap();
    assert_eq!(lsn, 2);
    writer.close().unwrap();
}

#[test]
fn pruning_keeps_segments_that_still_hold_unflushed_records() {
    let dir = TempDir::new().unwrap();
    let mut config = wal_config(WalDurability::Sync);
    config.segment_size = 512;

    let writer = WalWriter::open(dir.path(), &config).unwrap();
    for index in 0..64u8 {
        writer
            .append(&Record::Insert {
                key: vec![index],
                value: vec![0xAB; 64],
            })
            .unwrap();
    }
    let last_lsn = writer.last_lsn();
    writer.close().unwrap();

    let before = WalReader::open(dir.path()).unwrap().segment_count();
    let writer = WalWriter::open(dir.path(), &config).unwrap();
    let removed = writer.prune_flushed(last_lsn).unwrap();
    let after = WalReader::open(dir.path()).unwrap().segment_count();

    assert!(removed > 0);
    assert_eq!(after, before - removed);
}

#[test]
fn concurrent_appends_all_become_durable() {
    let dir = TempDir::new().unwrap();
    let writer = Arc::new(WalWriter::open(dir.path(), &wal_config(WalDurability::Sync)).unwrap());

    let handles = (0..8u8)
        .map(|worker| {
            let writer = Arc::clone(&writer);
            std::thread::spawn(move || {
                for index in 0..50u8 {
                    writer
                        .append(&Record::Insert {
                            key: vec![worker, index],
                            value: b"v".to_vec(),
                        })
                        .unwrap();
                }
            })
        })
        .collect::<Vec<_>>();

    for handle in handles {
        handle.join().unwrap();
    }

    let reader = WalReader::open(dir.path()).unwrap();
    let summary = reader.replay(1, |_| Ok(())).unwrap();
    assert_eq!(summary.records_replayed, 400);
}

// ----------------------------------------------------------------- buffer pool

#[test]
fn pool_of_zero_pages_cannot_allocate() {
    let dir = TempDir::new().unwrap();
    let pool = pool_with(&dir.path().join("data.db"), 0);
    assert!(pool.allocate_page(PageType::Leaf).is_err());
}

#[test]
fn pool_of_one_page_recycles_the_frame() {
    let dir = TempDir::new().unwrap();
    let pool = pool_with(&dir.path().join("data.db"), 1);

    let first = pool.allocate_page(PageType::Leaf).unwrap();
    let first_id = first.page_id();
    drop(first);

    let second = pool.allocate_page(PageType::Leaf).unwrap();
    assert_ne!(second.page_id(), first_id);
}

#[test]
fn allocating_with_every_frame_pinned_fails_instead_of_blocking() {
    let dir = TempDir::new().unwrap();
    let pool = pool_with(&dir.path().join("data.db"), 2);

    let first = pool.allocate_page(PageType::Leaf).unwrap();
    let second = pool.allocate_page(PageType::Leaf).unwrap();

    assert!(pool.allocate_page(PageType::Leaf).is_err());
    drop(first);
    drop(second);
}

#[test]
fn every_allocated_page_reaches_the_disk_despite_concurrent_flushes() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("data.db");
    let region = Arc::new(MmapRegion::open(&path).unwrap());
    let pool = Arc::new(BufferPool::new(Arc::clone(&region), 64));

    let mut allocated = Vec::new();

    // Every frame starts out holding a modified page, so a flush captures the
    // whole pool and the write-back takes long enough for the frames to be
    // handed to other pages while it is in flight.
    for _ in 0..64 {
        let guard = pool.allocate_page(PageType::Leaf).unwrap();
        {
            let mut page = guard.write();
            page.insert(0, b"key", b"value").unwrap();
            page.bump_version();
        }
        allocated.push(guard.page_id());
        drop(guard);
    }

    let flusher = {
        let pool = Arc::clone(&pool);
        std::thread::spawn(move || {
            for _ in 0..200 {
                pool.flush_all().unwrap();
            }
        })
    };

    let mut handles = Vec::new();
    for _ in 0..4 {
        let pool = Arc::clone(&pool);
        handles.push(std::thread::spawn(move || {
            let mut ids = Vec::new();
            for _ in 0..500 {
                let guard = pool.allocate_page(PageType::Leaf).unwrap();
                {
                    let mut page = guard.write();
                    page.insert(0, b"key", b"value").unwrap();
                    page.bump_version();
                }
                ids.push(guard.page_id());
                drop(guard);
            }
            ids
        }));
    }

    for handle in handles {
        allocated.extend(handle.join().unwrap());
    }
    flusher.join().unwrap();

    pool.flush_all().unwrap();

    for page_id in &allocated {
        assert!(
            region.read_page(*page_id).is_ok(),
            "page {page_id} was never written to the store"
        );
    }
}

#[test]
fn fetching_a_page_that_was_never_written_fails() {
    let dir = TempDir::new().unwrap();
    let pool = pool_with(&dir.path().join("data.db"), 8);
    assert!(pool.fetch(999).is_err());
}

#[test]
fn flushing_with_no_dirty_pages_is_a_no_op() {
    let dir = TempDir::new().unwrap();
    let pool = pool_with(&dir.path().join("data.db"), 8);
    pool.flush_all().unwrap();
    assert_eq!(pool.stats().flushed_pages, 0);
}

#[test]
fn a_read_against_a_page_that_is_rewritten_continuously_still_answers() {
    // A writer that rewrites the page faster than the reader can descend must
    // not keep the reader going forever, and it must not make the reader fail
    // either: the key lives in exactly one leaf and the leaf is read under its
    // own latch, so the reader always has an answer for it.
    let directory = TempDir::new().unwrap();
    let (_pool, tree) = tree_with(&directory.path().join("data.db"), 64);
    let tree = Arc::new(tree);
    tree.put(b"key", b"value", 1).unwrap();

    let writer_tree = Arc::clone(&tree);
    let writer = std::thread::spawn(move || {
        for index in 0..200_000u64 {
            writer_tree.put(b"key", b"value", index + 2).unwrap();
        }
    });

    with_timeout(Duration::from_secs(30), move || {
        for _ in 0..2_000 {
            match tree.get(b"key") {
                Ok(Some(value)) => assert_eq!(value, b"value"),
                Ok(None) => panic!("the key that was written is missing"),
                Err(error) => panic!("unexpected error: {error}"),
            }
        }
    });

    writer.join().unwrap();
}

#[test]
fn a_read_is_not_disturbed_by_a_writer_that_changes_another_key_of_the_same_leaf() {
    // Every write to any key of a leaf rewrites that leaf, so a writer that
    // works on one key of a leaf rewrites the leaf of every other key of it.
    // A reader must not restart because of a write that cannot change its
    // answer: the key lives in exactly one leaf, and the leaf is read under
    // its own latch. A reader that restarts here never finishes, because the
    // writer is queued on the latch of that leaf and takes it the moment the
    // reader lets go of it.
    let directory = TempDir::new().unwrap();
    let (_pool, tree) = tree_with(&directory.path().join("data.db"), 64);
    let tree = Arc::new(tree);

    tree.put(b"read", b"value", 1).unwrap();
    tree.put(b"other", b"value", 2).unwrap();

    let writer_tree = Arc::clone(&tree);
    let writer = std::thread::spawn(move || {
        for index in 0..100_000u64 {
            writer_tree.put(b"other", b"value", index + 3).unwrap();
        }
    });

    with_timeout(Duration::from_secs(60), move || {
        for _ in 0..5_000 {
            assert_eq!(tree.get(b"read").unwrap(), Some(b"value".to_vec()));
        }
    });

    writer.join().unwrap();
}

#[test]
fn a_read_of_a_key_that_does_not_exist_answers_while_the_tree_is_written() {
    // A read that does not find its key cannot answer from the descent alone,
    // because a split that is in flight may have moved the key into a sibling
    // that is not published yet. The read therefore decides under the guard,
    // and the answer it gives is final even while the tree is being written.
    let directory = TempDir::new().unwrap();
    let (_pool, tree) = tree_with(&directory.path().join("data.db"), 64);
    let tree = Arc::new(tree);

    tree.put(b"present", b"value", 1).unwrap();

    let writer_tree = Arc::clone(&tree);
    let writer = std::thread::spawn(move || {
        for index in 0..100_000u64 {
            writer_tree.put(b"other", b"value", index + 2).unwrap();
        }
    });

    with_timeout(Duration::from_secs(60), move || {
        for _ in 0..5_000 {
            assert_eq!(tree.get(b"absent").unwrap(), None);
            assert_eq!(tree.get(b"present").unwrap(), Some(b"value".to_vec()));
        }
    });

    writer.join().unwrap();
}

#[test]
fn a_split_that_cannot_get_its_pages_leaves_the_tree_unchanged() {
    // A split needs a page for the new sibling and, when the root itself
    // splits, a page for the new root. A pool with two frames hands out the
    // first page and refuses the second, so the split fails.
    //
    // The split has to fail before it moves a single entry. A split that
    // moved the entries first and then failed would leave them in a page that
    // the tree cannot reach, and the keys of those entries would be gone.
    let directory = TempDir::new().unwrap();
    let (_pool, tree) = tree_with(&directory.path().join("data.db"), 2);

    // The leaf is filled until it cannot take another entry, so the entry that
    // follows splits it into two halves that both hold keys that are already
    // there.
    let mut keys = Vec::new();
    let error = loop {
        let key = (keys.len() as u32).to_be_bytes();
        match tree.put(&key, b"v", 1) {
            Ok(()) => keys.push(key.to_vec()),
            Err(error) => break error,
        }
    };
    assert!(
        error.to_string().contains("exhausted"),
        "unexpected error: {error}"
    );
    assert!(keys.len() > 1, "the tree was never filled");

    for key in &keys {
        assert_eq!(
            tree.get(key).unwrap(),
            Some(b"v".to_vec()),
            "the key {key:?} was lost by the failed split"
        );
    }

    let scanned = tree.scan(&[], None).unwrap();
    assert_eq!(
        scanned.len(),
        keys.len(),
        "the scan disagrees with the tree"
    );
}

#[test]
fn a_forward_walk_over_consecutive_pages_does_not_nest_the_read_ahead() {
    // The read ahead must not read ahead itself. A prefetched page that
    // triggered another read ahead would nest the fetches as deeply as the
    // number of pages that the pool can hold, because every level of the
    // nesting holds a pin on its own page, and the nesting overflows the
    // stack of the thread that performs the walk.
    let directory = TempDir::new().unwrap();
    let store = directory.path().join("data.db");
    let region = Arc::new(MmapRegion::open(&store).unwrap());
    region.grow(PAGE_SIZE * 5000).unwrap();

    let pages = (1..5000u64)
        .map(|page_id| Page::new(page_id, PageType::Leaf))
        .collect::<Vec<_>>();
    region.write_pages(&pages).unwrap();

    let pool = Arc::new(BufferPool::new(Arc::clone(&region), 8192));

    // The read ahead only reaches the pages that the store allocated, so the
    // counter has to know about them.
    pool.restore_page_id_counter(5000).unwrap();

    let walker = std::thread::Builder::new()
        .stack_size(1024 * 1024)
        .spawn(move || {
            for page_id in 1..5000u64 {
                pool.fetch(page_id).unwrap();
            }
        })
        .unwrap();

    walker.join().expect("the forward walk did not finish");
}

#[test]
fn marking_an_unknown_page_as_dirty_is_reported() {
    let dir = TempDir::new().unwrap();
    let pool = pool_with(&dir.path().join("data.db"), 8);

    assert!(
        pool.mark_dirty(4242).is_err(),
        "a modification of a page that is not resident was dropped silently"
    );
}

#[test]
fn a_recycled_frame_does_not_leak_the_previous_page() {
    let dir = TempDir::new().unwrap();
    let pool = pool_with(&dir.path().join("data.db"), 1);

    let first = pool.allocate_page(PageType::Leaf).unwrap();
    {
        let mut page = first.write();
        page.insert(0, b"secret", b"value").unwrap();
    }
    let first_id = first.page_id();
    drop(first);

    let second = pool.allocate_page(PageType::Leaf).unwrap();
    assert_eq!(second.read().slot_count(), 0);
    assert_ne!(second.page_id(), first_id);
}

#[test]
fn a_pinned_frame_is_never_evicted() {
    let dir = TempDir::new().unwrap();
    let pool = pool_with(&dir.path().join("data.db"), 2);

    let pinned = pool.allocate_page(PageType::Leaf).unwrap();
    let pinned_id = pinned.page_id();
    let other = pool.allocate_page(PageType::Leaf).unwrap();
    drop(other);

    let third = pool.allocate_page(PageType::Leaf).unwrap();
    assert_ne!(third.page_id(), pinned_id);
    drop(pinned);
    drop(third);
}

// ------------------------------------------------------------ memory-mapped region

#[test]
fn reopening_a_store_preserves_its_contents() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("data.db");

    {
        let region = MmapRegion::open(&path).unwrap();
        let mut page = Page::new(0, PageType::Leaf);
        page.insert(0, b"persisted", b"value").unwrap();
        page.seal();
        region.write_pages(&[page]).unwrap();
        region.sync().unwrap();
    }

    let region = MmapRegion::open(&path).unwrap();
    let restored = region.read_page(0).unwrap();
    assert_eq!(restored.key(0).unwrap(), b"persisted");
}

#[test]
fn reading_past_the_end_of_the_file_fails() {
    let dir = TempDir::new().unwrap();
    let region = MmapRegion::open(&dir.path().join("data.db")).unwrap();
    assert!(region.read_page(1).is_err());
    assert!(region.read_page(u64::MAX).is_err());
}

#[test]
fn growing_the_region_exposes_the_new_pages() {
    let dir = TempDir::new().unwrap();
    let region = MmapRegion::open(&dir.path().join("data.db")).unwrap();

    region.grow(PAGE_SIZE * 8).unwrap();
    assert_eq!(region.page_count(), 8);

    let mut page = Page::new(7, PageType::Leaf);
    page.insert(0, b"grown", b"value").unwrap();
    page.seal();
    region.write_pages(&[page]).unwrap();

    assert_eq!(region.read_page(7).unwrap().key(0).unwrap(), b"grown");
}

#[test]
fn a_page_that_was_never_written_is_rejected() {
    let dir = TempDir::new().unwrap();
    let region = MmapRegion::open(&dir.path().join("data.db")).unwrap();

    region.grow(PAGE_SIZE * 4).unwrap();

    for page_id in 1..4 {
        assert!(
            region.read_page(page_id).is_err(),
            "page {page_id} was accepted even though it was never written"
        );
    }
}

#[test]
fn a_page_that_does_not_carry_the_page_magic_is_rejected() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("data.db");
    let region = MmapRegion::open(&path).unwrap();

    let mut page = Page::new(0, PageType::Leaf);
    page.insert(0, b"written", b"value").unwrap();
    region.write_pages(&[page]).unwrap();

    // The mapping has to go before the file is rewritten: Windows refuses to
    // write a file that still has a mapped section.
    drop(region);
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[44] ^= 0xFF;
    std::fs::write(&path, &bytes).unwrap();

    let reopened = MmapRegion::open(&path).unwrap();
    assert!(
        reopened.read_page(0).is_err(),
        "a page without the page magic was accepted"
    );
}

#[test]
fn a_page_whose_checksum_does_not_match_its_contents_is_rejected() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("data.db");
    let region = MmapRegion::open(&path).unwrap();

    let mut page = Page::new(0, PageType::Leaf);
    page.insert(0, b"written", b"value").unwrap();
    region.write_pages(&[page]).unwrap();

    drop(region);
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[100] ^= 0xFF;
    std::fs::write(&path, &bytes).unwrap();

    let reopened = MmapRegion::open(&path).unwrap();
    assert!(
        reopened.read_page(0).is_err(),
        "a page with a stale checksum was accepted"
    );
}

#[test]
fn a_page_that_claims_the_wrong_identifier_is_rejected() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("data.db");
    let region = MmapRegion::open(&path).unwrap();

    region.grow(PAGE_SIZE * 2).unwrap();

    let mut page = Page::new(0, PageType::Leaf);
    page.insert(0, b"written", b"value").unwrap();
    region.write_pages(&[page]).unwrap();

    // Move the page into the second slot without touching its header, so the
    // page is intact but claims the identifier of the first slot.
    drop(region);
    let mut bytes = std::fs::read(&path).unwrap();
    bytes.copy_within(0..PAGE_SIZE, PAGE_SIZE);
    std::fs::write(&path, &bytes).unwrap();

    let reopened = MmapRegion::open(&path).unwrap();
    assert!(
        reopened.read_page(1).is_err(),
        "a page stored in the wrong slot was accepted"
    );
}

#[test]
fn reading_a_page_that_was_never_written_is_rejected() {
    let dir = TempDir::new().unwrap();
    let region = MmapRegion::open(&dir.path().join("data.db")).unwrap();

    region.grow(PAGE_SIZE * 8).unwrap();
    assert!(region.read_page(7).is_err());
}

#[test]
fn writing_an_empty_page_batch_is_a_no_op() {
    let dir = TempDir::new().unwrap();
    let region = MmapRegion::open(&dir.path().join("data.db")).unwrap();
    region.write_pages(&[]).unwrap();
}

// -------------------------------------------------------------------- memtable

#[test]
fn memtable_reports_absent_for_an_unknown_key() {
    let tables = MemTables::new(1 << 20);
    assert!(tables.get(b"missing").is_none());
}

#[test]
fn memtable_delete_of_an_unknown_key_still_writes_a_tombstone() {
    let tables = MemTables::new(1 << 20);
    tables.delete(b"missing", 1).unwrap();

    let value = tables.get(b"missing").unwrap();
    assert!(payload_of(&value).is_none());
}

#[test]
fn memtable_tombstone_over_a_tombstone_stays_deleted() {
    let tables = MemTables::new(1 << 20);
    tables.delete(b"key", 1).unwrap();
    tables.delete(b"key", 2).unwrap();

    assert!(payload_of(&tables.get(b"key").unwrap()).is_none());
}

#[test]
fn memtable_freezes_exactly_at_the_budget() {
    // Three key bytes, and a value that carries a tag byte, the eight bytes of
    // the log sequence number, and the five bytes of the payload.
    let footprint = 3 + 1 + 8 + 5;

    let tables = MemTables::new(footprint - 1);
    tables.put(b"key", b"value", 1).unwrap();
    assert!(tables.should_freeze());

    let tables = MemTables::new(footprint + 1);
    tables.put(b"key", b"value", 1).unwrap();
    assert!(!tables.should_freeze());
}

#[test]
fn memtable_stores_a_zero_length_value() {
    let tables = MemTables::new(1 << 20);
    tables.put(b"key", b"", 1).unwrap();

    let value = tables.get(b"key").unwrap();
    assert_eq!(payload_of(&value).unwrap(), b"");
}

#[test]
fn memtable_freeze_and_release_preserve_the_newest_version() {
    let tables = MemTables::new(1 << 20);
    tables.put(b"key", b"first", 1).unwrap();
    tables.freeze();
    tables.put(b"key", b"second", 2).unwrap();

    let oldest = tables.oldest().unwrap();
    assert_eq!(payload_of(&oldest.get(b"key").unwrap()).unwrap(), b"first");
    assert_eq!(payload_of(&tables.get(b"key").unwrap()).unwrap(), b"second");

    tables.release_oldest();
    assert_eq!(tables.immutable_count(), 0);
}

// --------------------------------------------------------------------- b+ tree

#[test]
fn empty_tree_returns_nothing() {
    let dir = TempDir::new().unwrap();
    let (_pool, tree) = tree_with(&dir.path().join("data.db"), 16);

    assert!(tree.get(b"missing").unwrap().is_none());
    assert!(!tree.delete(b"missing", 1).unwrap());
    assert!(tree.scan(b"", None).unwrap().is_empty());
}

#[test]
fn single_entry_round_trips() {
    let dir = TempDir::new().unwrap();
    let (_pool, tree) = tree_with(&dir.path().join("data.db"), 16);

    tree.put(b"key", b"value", 1).unwrap();
    assert_eq!(tree.get(b"key").unwrap().unwrap(), b"value");
    assert_eq!(tree.scan(b"", None).unwrap().len(), 1);
}

#[test]
fn prefix_keys_are_ordered_correctly() {
    let dir = TempDir::new().unwrap();
    let (_pool, tree) = tree_with(&dir.path().join("data.db"), 16);

    for key in [b"a".as_slice(), b"ab", b"abc", b"b", b""] {
        tree.put(key, b"v", 1).unwrap();
    }

    let entries = tree.scan(b"", None).unwrap();
    let keys = entries
        .iter()
        .map(|(key, _)| key.clone())
        .collect::<Vec<_>>();

    assert_eq!(
        keys,
        vec![
            Vec::new(),
            b"a".to_vec(),
            b"ab".to_vec(),
            b"abc".to_vec(),
            b"b".to_vec()
        ]
    );
}

#[test]
fn the_root_identifier_changes_when_the_root_splits() {
    let dir = TempDir::new().unwrap();
    let (_pool, tree) = tree_with(&dir.path().join("data.db"), 16);

    let initial_root = tree.root_page_id();
    for index in 0..2_000u32 {
        tree.put(&index.to_be_bytes(), b"value", 1).unwrap();
    }

    assert_ne!(tree.root_page_id(), initial_root);
}

#[test]
fn scan_with_an_empty_range_returns_nothing() {
    let dir = TempDir::new().unwrap();
    let (_pool, tree) = tree_with(&dir.path().join("data.db"), 16);
    for index in 0..100u32 {
        tree.put(&index.to_be_bytes(), b"value", 1).unwrap();
    }

    assert!(
        tree.scan(&10u32.to_be_bytes(), Some(&10u32.to_be_bytes()))
            .unwrap()
            .is_empty()
    );
}

#[test]
fn scan_with_inverted_bounds_returns_nothing() {
    let dir = TempDir::new().unwrap();
    let (_pool, tree) = tree_with(&dir.path().join("data.db"), 16);
    for index in 0..100u32 {
        tree.put(&index.to_be_bytes(), b"value", 1).unwrap();
    }

    let entries = tree
        .scan(&50u32.to_be_bytes(), Some(&10u32.to_be_bytes()))
        .unwrap();
    assert!(entries.is_empty());
}

#[test]
fn scan_from_a_key_that_does_not_exist_starts_at_the_next_key() {
    let dir = TempDir::new().unwrap();
    let (_pool, tree) = tree_with(&dir.path().join("data.db"), 16);
    for index in 0..100u32 {
        tree.put(&index.to_be_bytes(), b"value", 1).unwrap();
    }

    let entries = tree
        .scan(&50u32.to_be_bytes(), Some(&55u32.to_be_bytes()))
        .unwrap();
    assert_eq!(entries.len(), 5);
    assert_eq!(entries[0].0, 50u32.to_be_bytes());
}

#[test]
fn a_zero_length_key_is_stored_and_found() {
    let dir = TempDir::new().unwrap();
    let (_pool, tree) = tree_with(&dir.path().join("data.db"), 16);

    tree.put(b"", b"value", 1).unwrap();
    assert_eq!(tree.get(b"").unwrap().unwrap(), b"value");
}

#[test]
fn deleting_every_entry_empties_the_tree() {
    let dir = TempDir::new().unwrap();
    let (_pool, tree) = tree_with(&dir.path().join("data.db"), 16);

    for index in 0..500u32 {
        tree.put(&index.to_be_bytes(), b"value", 1).unwrap();
    }
    for index in 0..500u32 {
        assert!(tree.delete(&index.to_be_bytes(), 2).unwrap());
    }

    assert!(tree.scan(b"", None).unwrap().is_empty());
    for index in 0..500u32 {
        assert!(tree.get(&index.to_be_bytes()).unwrap().is_none());
    }
}

#[test]
fn a_large_value_is_stored_in_a_split_leaf() {
    let dir = TempDir::new().unwrap();
    let (_pool, tree) = tree_with(&dir.path().join("data.db"), 64);

    let value = vec![b'x'; 8_000];
    tree.put(b"large", &value, 1).unwrap();
    assert_eq!(tree.get(b"large").unwrap().unwrap().len(), 8_000);
}

#[test]
fn concurrent_readers_and_writers_finish_within_the_budget() {
    let dir = TempDir::new().unwrap();
    let (_pool, tree) = tree_with(&dir.path().join("data.db"), 256);
    let tree = Arc::new(tree);

    with_timeout(Duration::from_secs(60), move || {
        let mut handles = Vec::new();

        for _reader in 0..4u8 {
            let tree = Arc::clone(&tree);
            handles.push(std::thread::spawn(move || {
                for round in 0..500u32 {
                    let _ = tree.get(&round.to_be_bytes()).unwrap();
                }
            }));
        }

        for _writer in 0..2u8 {
            let tree = Arc::clone(&tree);
            handles.push(std::thread::spawn(move || {
                for round in 0..1_000u32 {
                    tree.put(&round.to_be_bytes(), b"value", 1).unwrap();
                }
            }));
        }

        for handle in handles {
            handle.join().unwrap();
        }
    });
}

#[test]
fn a_meta_page_is_readable_after_a_flush() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("data.db");

    let root_id;
    {
        let pool = pool_with(&path, 64);
        let root = pool.allocate_page(PageType::Leaf).unwrap();
        root_id = root.page_id();
        drop(root);

        let tree = BTree::open(Arc::clone(&pool), root_id);
        for index in 0..300u32 {
            tree.put(&index.to_be_bytes(), b"value", 1).unwrap();
        }
        tree.flush().unwrap();

        let meta = MetaPage {
            free_head: 0,
            free_count: 0,
            root_page_id: tree.root_page_id(),
            page_count: pool.allocated_pages(),
            last_lsn: 0,
            version: 0,
        };
        pool.region().write_pages(&[meta.encode()]).unwrap();
    }

    let region = MmapRegion::open(&path).unwrap();
    let meta = MetaPage::decode(&region.read_page(META_PAGE_ID).unwrap()).unwrap();
    assert!(meta.page_count > 1);
    assert!(meta.root_page_id > 0);
}

// ------------------------------------------------------------------- metadata

#[test]
fn a_meta_page_with_a_damaged_magic_is_rejected() {
    let mut page = MetaPage::new(1).encode();
    page.as_bytes_mut()[PAGE_HEADER_SIZE] = 0;
    assert!(MetaPage::decode(&page).is_err());
}

#[test]
fn a_meta_page_with_an_unsupported_version_is_rejected() {
    let mut page = MetaPage::new(1).encode();
    page.as_bytes_mut()[PAGE_HEADER_SIZE + 4] = 99;
    assert!(MetaPage::decode(&page).is_err());
}

#[test]
fn a_meta_page_with_the_wrong_type_is_rejected() {
    let page = Page::new(0, PageType::Leaf);
    assert!(MetaPage::decode(&page).is_err());
}

// ------------------------------------------------------------------ segment io

#[test]
fn a_segment_with_no_records_reports_end_of_segment() {
    let dir = TempDir::new().unwrap();
    let writer = WalWriter::open(dir.path(), &wal_config(WalDurability::Sync)).unwrap();
    writer.close().unwrap();

    let path = dir.path().join("spyd-wal-00000000000000000000.log");
    let mut reader = spyd_storage::wal::segment::SegmentReader::open(&path).unwrap();
    assert!(matches!(
        reader.read_record().unwrap(),
        SegmentRead::EndOfSegment
    ));
}

#[test]
fn a_value_that_replaces_a_larger_value_in_a_full_leaf_is_written() {
    // A leaf that is full cannot take another entry, so a write that replaces
    // an entry with a larger one has to split the leaf. The entry that is
    // replaced leaves the page and the entry that replaces it takes its
    // place, and the split has to be chosen so that the half which receives
    // the new entry has room for it.
    let directory = TempDir::new().unwrap();
    let (_pool, tree) = tree_with(&directory.path().join("data.db"), 256);
    let tree = Arc::new(tree);

    let mut keys = Vec::new();
    for index in 0..2000u32 {
        let key = index.to_be_bytes().to_vec();
        tree.put(&key, b"small", 1).unwrap();
        keys.push(key);
    }

    let target = keys[10].clone();
    let large = vec![0x5Au8; 8000];
    tree.put(&target, &large, 2).unwrap();

    assert_eq!(tree.get(&target).unwrap(), Some(large));

    for key in &keys {
        if key == &target {
            continue;
        }
        assert!(
            tree.get(key).unwrap().is_some(),
            "the key {key:?} was lost by the split"
        );
    }
}

#[test]
fn a_value_that_replaces_a_larger_value_survives_a_flush_and_a_reopen() {
    // The same replacement, followed by a flush and a reopen, so that the
    // page that holds the replacement is written out and read back.
    let directory = TempDir::new().unwrap();
    let (_pool, tree) = tree_with(&directory.path().join("data.db"), 256);
    let tree = Arc::new(tree);

    let mut keys = Vec::new();
    for index in 0..2000u32 {
        let key = index.to_be_bytes().to_vec();
        tree.put(&key, b"small", 1).unwrap();
        keys.push(key);
    }

    let target = keys[10].clone();
    let large = vec![0xC3u8; 8000];
    tree.put(&target, &large, 2).unwrap();
    tree.flush().unwrap();

    assert_eq!(tree.get(&target).unwrap(), Some(large));

    let scanned = tree.scan(&[], None).unwrap();
    assert_eq!(
        scanned.len(),
        keys.len(),
        "the scan disagrees with the tree"
    );
}

#[test]
fn a_key_that_a_concurrent_writer_inserted_while_the_page_was_full_is_written() {
    // A write that does not fit decides to split the leaf, and it releases the
    // structure guard to do so. A writer that is waiting for the guard can
    // insert the key in the meantime, and the write that comes back then
    // finds the key in a leaf that it never saw. The write has to replace the
    // value that the other writer left, and it has to do it in a leaf that
    // cannot take another entry, so the leaf has to be split for it.
    //
    // The race is made likely by a small key space, so that the same keys are
    // written over and over, and by a small pool, so that the pages of the
    // tree are written back and fetched again while the writers are running.
    const WORKERS: usize = 8;
    const WRITES_PER_WORKER: usize = 2_000;
    const KEY_SPACE: u32 = 4_000;

    let directory = TempDir::new().unwrap();
    let (_pool, tree) = tree_with(&directory.path().join("data.db"), 64);
    let tree = Arc::new(tree);

    let mut handles = Vec::new();

    for worker in 0..WORKERS {
        let tree = Arc::clone(&tree);
        handles.push(std::thread::spawn(move || {
            let mut rng = Rng::new(0xC0FFEE + worker as u64);
            let mut written = Vec::new();

            for _ in 0..WRITES_PER_WORKER {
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

    for key in &expected {
        assert!(
            tree.get(&key.to_be_bytes()).unwrap().is_some(),
            "the key {key} is missing from the tree"
        );
    }

    let scanned = tree.scan(&[], None).unwrap();
    assert_eq!(
        scanned.len(),
        expected.len(),
        "the tree holds {} entries but {} were written",
        scanned.len(),
        expected.len()
    );
}

// ---------------------------------------------------------- replay prefixes

fn insert_record(index: u8) -> Record {
    Record::Insert {
        key: vec![index],
        value: b"v".to_vec(),
    }
}

fn segments_of(directory: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut segments: Vec<_> = std::fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|extension| extension == "log"))
        .collect();
    segments.sort();
    segments
}

#[test]
fn damage_in_a_segment_that_is_followed_by_another_refuses_the_replay() {
    let dir = TempDir::new().unwrap();
    let mut config = wal_config(WalDurability::Sync);
    config.segment_size = 4096;
    let writer = WalWriter::open(dir.path(), &config).unwrap();
    for index in 0..250u8 {
        writer.append(&insert_record(index)).unwrap();
    }
    writer.close().unwrap();

    let segments = segments_of(dir.path());
    assert!(segments.len() >= 3, "the test needs several segments");
    // A byte inside the third record of the first segment.
    let mut bytes = std::fs::read(&segments[0]).unwrap();
    bytes[SEGMENT_HEADER_SIZE + 2 * framed_size(10) + 30] ^= 0xFF;
    std::fs::write(&segments[0], &bytes).unwrap();

    let reader = WalReader::open(dir.path()).unwrap();
    let error = reader.replay(1, |_| Ok(())).unwrap_err();
    assert!(
        matches!(error, spyd_core::SpydError::Corruption(_)),
        "damage in the middle of the log was not reported: {error}"
    );
}

#[test]
fn a_gap_in_the_sequence_numbers_refuses_the_replay() {
    let dir = TempDir::new().unwrap();
    let config = wal_config(WalDurability::Sync);
    {
        let writer = WalWriter::open(dir.path(), &config).unwrap();
        for index in 0..5u8 {
            writer.append(&insert_record(index)).unwrap();
        }
        writer.close().unwrap();
    }
    {
        // A log that was reopened behind a store that had moved ahead of it
        // continues at the position of the store.
        let writer = WalWriter::open_with_minimum_lsn(dir.path(), &config, 10).unwrap();
        writer.append(&insert_record(5)).unwrap();
        writer.close().unwrap();
    }

    let reader = WalReader::open(dir.path()).unwrap();
    assert!(matches!(
        reader.replay(1, |_| Ok(())),
        Err(spyd_core::SpydError::Corruption(_))
    ));

    // A store that holds everything up to the gap replays from behind it.
    let summary = reader.replay(11, |_| Ok(())).unwrap();
    assert_eq!(summary.records_replayed, 1);
    assert_eq!(summary.last_lsn, 11);
}

#[test]
fn damage_in_the_last_segment_stops_the_replay_and_counts_the_records_behind_it() {
    let dir = TempDir::new().unwrap();
    let writer = WalWriter::open(dir.path(), &wal_config(WalDurability::Sync)).unwrap();
    for index in 0..10u8 {
        writer.append(&insert_record(index)).unwrap();
    }
    writer.close().unwrap();

    let segment = segments_of(dir.path()).remove(0);
    let record_size = framed_size(10);
    let mut bytes = std::fs::read(&segment).unwrap();
    bytes[SEGMENT_HEADER_SIZE + 4 * record_size + 30] ^= 0xFF;
    std::fs::write(&segment, &bytes).unwrap();

    let reader = WalReader::open(dir.path()).unwrap();
    let summary = reader.replay(1, |_| Ok(())).unwrap();
    assert_eq!(summary.records_replayed, 4);
    assert!(summary.truncated_tail);
    assert_eq!(summary.records_after_damage, 5);
}

#[test]
fn sync_makes_the_records_of_the_asynchronous_mode_durable() {
    let dir = TempDir::new().unwrap();
    let writer = WalWriter::open(dir.path(), &wal_config(WalDurability::Async)).unwrap();
    for index in 0..10u8 {
        writer.append(&insert_record(index)).unwrap();
    }

    // The asynchronous mode acknowledges a record before it is durable.
    assert_eq!(writer.durable_lsn(), 0);

    writer.sync().unwrap();
    assert_eq!(writer.durable_lsn(), 10);

    // The records are in the segment, where a recovery reads them.
    let reader = WalReader::open(dir.path()).unwrap();
    assert_eq!(reader.replay(1, |_| Ok(())).unwrap().records_replayed, 10);

    writer.close().unwrap();
}
