//! Crash tests against a real process.
//!
//! The test binary starts itself again as a child process that writes into a
//! store and reports every write that the engine acknowledged. The parent
//! kills the child at an arbitrary moment, which is what a crash of the
//! process does: the operating system keeps every byte that reached it, and
//! nothing that the engine still held in memory. The parent then opens the
//! store and checks that every acknowledged write survived.
//!
//! The store is configured with a tiny buffer pool and a tiny memtable, so
//! that the child is almost always in the middle of a flush, a split, or an
//! eviction when it dies.

use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use sonic_core::config::SonicConfig;
use sonic_storage::{BatchOperation, StorageEngine};

/// Environment variable that turns the test binary into the writing child.
const CHILD_DIRECTORY: &str = "SONIC_CRASH_CHILD_DIRECTORY";

/// Environment variable that makes the child delete as well as write.
const CHILD_DELETES: &str = "SONIC_CRASH_CHILD_DELETES";

/// Number of writes in every batch of the child that writes batches.
const BATCH_SIZE: u64 = 64;

/// Prefix of the lines in which the child reports an acknowledged write.
const ACKNOWLEDGED: &str = "acknowledged ";

fn config(directory: &Path) -> SonicConfig {
    let mut config = SonicConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    config.buffer_pool.pool_size_pages = 16;
    config.memtable.max_size_bytes = 256 * 1024;
    config
}

/// Number of distinct keys that the child writes.
///
/// The child cycles through them for as long as it lives, so that every kill
/// lands in the middle of the workload, the writes replace values as well as
/// insert them, and the check after the crash costs the same however long the
/// child ran.
const KEY_COUNT: u64 = 4_000;

/// The key that the write with the given index goes to.
///
/// The keys are scattered over the key space, so that the splits happen all
/// over the tree instead of only at its right edge.
fn key_of(index: u64) -> [u8; 8] {
    (index % KEY_COUNT)
        .wrapping_mul(0x9E37_79B9_7F4A_7C15)
        .to_be_bytes()
}

/// The value of the write with the given index, which carries the index.
fn value_of(index: u64) -> Vec<u8> {
    let mut value = index.to_le_bytes().to_vec();
    value.resize(200, 0xAB);
    value
}

/// Whether the operation with the given index deletes its key.
///
/// The child that deletes alternates whole rounds over the keys: one round
/// writes every key, the next deletes every key. The deleting rounds empty
/// the leaves, which merges them and releases their pages, and the writing
/// rounds that follow reuse the released pages.
fn deletes(index: u64) -> bool {
    (index / KEY_COUNT) % 2 == 1
}

/// Write, and with `with_deletes` delete, until killed, reporting every
/// acknowledged operation.
fn run_child(directory: &Path, with_deletes: bool) -> ! {
    let engine = StorageEngine::open(&config(directory)).unwrap();
    let mut output = std::io::stdout().lock();

    for index in 0u64.. {
        if with_deletes && deletes(index) {
            engine.delete(&key_of(index)).unwrap();
        } else {
            engine.put(&key_of(index), &value_of(index)).unwrap();
        }
        writeln!(output, "{ACKNOWLEDGED}{index}").unwrap();
        output.flush().unwrap();
    }

    unreachable!("the child writes until it is killed")
}

/// Write batches until killed, reporting every acknowledged batch.
///
/// Batch `b` writes the keys `b ++ 0` to `b ++ 63`, so that a crash can be
/// checked batch by batch: each one is in the store completely, or not at
/// all.
fn run_batch_child(directory: &Path) -> ! {
    let engine = StorageEngine::open(&config(directory)).unwrap();
    let mut output = std::io::stdout().lock();

    for batch in 0u64.. {
        let operations: Vec<_> = (0..BATCH_SIZE)
            .map(|index| BatchOperation::Put {
                key: batch_key(batch, index),
                value: vec![index as u8; 120],
            })
            .collect();
        engine.write_batch(&operations).unwrap();
        writeln!(output, "{ACKNOWLEDGED}{batch}").unwrap();
        output.flush().unwrap();
    }

    unreachable!("the child writes until it is killed")
}

fn batch_key(batch: u64, index: u64) -> Vec<u8> {
    let mut key = batch.to_be_bytes().to_vec();
    key.push(index as u8);
    key
}

/// Start the child, kill it after `lifetime`, and return the index of the
/// last write that it acknowledged.
fn crash_after(
    directory: &Path,
    lifetime: Duration,
    test: &str,
    with_deletes: bool,
) -> Option<u64> {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args([test, "--exact", "--nocapture", "--test-threads=1"])
        .env(CHILD_DIRECTORY, directory);
    if with_deletes {
        command.env(CHILD_DELETES, "1");
    }

    let mut child = command
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();

    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let mut acknowledged = None;
    let started = Instant::now();

    while started.elapsed() < lifetime {
        match lines.next() {
            Some(Ok(line)) => {
                if let Some(index) = line.strip_prefix(ACKNOWLEDGED) {
                    acknowledged = index.trim().parse().ok();
                }
            }
            _ => break,
        }
    }

    child.kill().unwrap();

    // A write that the child reported before it died was acknowledged, even
    // when the parent reads the report only now.
    for line in lines.map_while(Result::ok) {
        if let Some(index) = line.strip_prefix(ACKNOWLEDGED)
            && let Ok(index) = index.trim().parse()
        {
            acknowledged = Some(index);
        }
    }
    child.wait().unwrap();

    acknowledged
}

#[test]
fn a_killed_process_keeps_every_acknowledged_write() {
    if let Some(directory) = std::env::var_os(CHILD_DIRECTORY) {
        run_child(Path::new(&directory), false);
    }

    let lifetimes = [350u64, 600, 900, 1300, 1700, 2100];

    for (run, lifetime) in lifetimes.into_iter().enumerate() {
        let directory = tempfile::TempDir::new().unwrap();
        let Some(last) = crash_after(
            directory.path(),
            Duration::from_millis(lifetime),
            "a_killed_process_keeps_every_acknowledged_write",
            false,
        ) else {
            continue;
        };

        let engine = StorageEngine::open(&config(directory.path()))
            .unwrap_or_else(|error| panic!("run {run}: the store cannot be opened: {error}"));

        // The newest acknowledged write of every key has to be there, or a
        // newer write that the child had issued but not yet reported.
        let mut lost = Vec::new();
        for slot in 0..KEY_COUNT.min(last + 1) {
            let newest = last - (last - slot) % KEY_COUNT;
            let stored = engine
                .get(&key_of(slot))
                .unwrap()
                .map(|value| u64::from_le_bytes(value[..8].try_into().unwrap()));
            if stored.is_none_or(|index| index < newest) {
                lost.push((newest, stored));
            }
        }

        assert!(
            lost.is_empty(),
            "run {run}: {} acknowledged writes were lost after a crash at write {last}, \
             for example (acknowledged, recovered) {:?}",
            lost.len(),
            &lost[..lost.len().min(8)]
        );
    }
}

#[test]
fn a_killed_process_keeps_every_acknowledged_delete_and_reused_page() {
    if let Some(directory) = std::env::var_os(CHILD_DIRECTORY) {
        run_child(
            Path::new(&directory),
            std::env::var_os(CHILD_DELETES).is_some(),
        );
    }

    let lifetimes = [400u64, 700, 1000, 1400, 1800, 2400];

    for (run, lifetime) in lifetimes.into_iter().enumerate() {
        let directory = tempfile::TempDir::new().unwrap();
        let Some(last) = crash_after(
            directory.path(),
            Duration::from_millis(lifetime),
            "a_killed_process_keeps_every_acknowledged_delete_and_reused_page",
            true,
        ) else {
            continue;
        };

        let engine = StorageEngine::open(&config(directory.path()))
            .unwrap_or_else(|error| panic!("run {run}: the store cannot be opened: {error}"));

        // The operation that the child had issued but not reported when it
        // died may or may not have reached the log, so its key is checked
        // against either outcome.
        let in_flight = (last + 1) % KEY_COUNT;
        let mut wrong = Vec::new();
        for slot in 0..KEY_COUNT.min(last + 1) {
            let newest = last - (last - slot) % KEY_COUNT;
            let stored = engine
                .get(&key_of(slot))
                .unwrap()
                .map(|value| u64::from_le_bytes(value[..8].try_into().unwrap()));
            let expected = if deletes(newest) { None } else { Some(newest) };
            let in_flight_outcome = if deletes(last + 1) {
                None
            } else {
                Some(last + 1)
            };
            if stored != expected && !(slot == in_flight && stored == in_flight_outcome) {
                wrong.push((slot, newest, stored));
            }
        }

        assert!(
            wrong.is_empty(),
            "run {run}: {} keys disagree with their acknowledged operation after a crash at \
             operation {last}, for example (key, operation, recovered) {:?}",
            wrong.len(),
            &wrong[..wrong.len().min(8)]
        );
    }
}

#[test]
fn a_killed_process_keeps_every_batch_whole_or_not_at_all() {
    if let Some(directory) = std::env::var_os(CHILD_DIRECTORY) {
        run_batch_child(Path::new(&directory));
    }

    let lifetimes = [300u64, 650, 1000, 1500, 2000];
    let mut crashes = 0;

    for (run, lifetime) in lifetimes.into_iter().enumerate() {
        let directory = tempfile::TempDir::new().unwrap();
        let Some(last) = crash_after(
            directory.path(),
            Duration::from_millis(lifetime),
            "a_killed_process_keeps_every_batch_whole_or_not_at_all",
            false,
        ) else {
            continue;
        };

        crashes += 1;
        let engine = StorageEngine::open(&config(directory.path()))
            .unwrap_or_else(|error| panic!("run {run}: the store cannot be opened: {error}"));

        let mut written = std::collections::BTreeMap::<u64, u64>::new();
        for (key, _) in engine.scan(&[], None).unwrap() {
            let batch = u64::from_be_bytes(key[..8].try_into().unwrap());
            *written.entry(batch).or_default() += 1;
        }

        // Every acknowledged batch is whole, the one in flight is whole or
        // absent, and nothing else exists.
        for batch in 0..=last {
            assert_eq!(
                written.get(&batch).copied(),
                Some(BATCH_SIZE),
                "run {run}: acknowledged batch {batch} of {last} is not whole"
            );
        }
        for (&batch, &count) in written.range(last + 1..) {
            assert!(
                batch == last + 1 && count == BATCH_SIZE,
                "run {run}: batch {batch} after the last acknowledged {last} holds {count} writes"
            );
        }
    }
    assert!(
        crashes > 0,
        "no child lived long enough to acknowledge a batch"
    );
}
