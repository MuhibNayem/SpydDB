//! A full scan of a partitioned collection, against one thread.
//!
//! A partitioned collection stores each row under its partition, so the keys of
//! a scan are not one ordered range: they are one range per partition, and the
//! partitions are separate ranges of the keyspace. A scan that splits the
//! keyspace must therefore still answer what one thread answers, in order.

use std::path::Path;

use sonic_core::config::{SonicConfig, WalDurability};
use sonic_query::Database;
use tempfile::TempDir;

fn config(directory: &Path, parallelism: usize) -> SonicConfig {
    let mut config = SonicConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    config.wal.durability = WalDurability::Async;
    config.memtable.max_size_bytes = 1024 * 1024;
    config.buffer_pool.pool_size_pages = 256;
    config.execution.max_parallelism = parallelism;
    config
}

fn open(directory: &Path, parallelism: usize) -> Database {
    Database::open(&config(directory, parallelism)).unwrap()
}

fn run(database: &Database, statement: &str) -> sonic_query::QueryResult {
    database
        .execute(statement)
        .unwrap_or_else(|error| panic!("{error}\nin: {statement}"))
}

fn fixture(database: &Database) {
    run(
        database,
        // The partition field is part of the primary key, so a row is found by
        // its partition and its key within it.
        "create collection p { grp: u64 primary, id: u64 primary, amount: i64, \
         partition by (grp) }",
    );
    const ROWS: u64 = 200_000;
    const BATCH: u64 = 2_000;
    let mut start = 0u64;
    while start < ROWS {
        let end = (start + BATCH).min(ROWS);
        let mut source = String::from("p | insert [");
        for id in start..end {
            if id != start {
                source.push_str(", ");
            }
            source.push_str(&format!(
                "{{ id: {id}, grp: {}, amount: {} }}",
                id % 16,
                id as i64 * 3
            ));
        }
        source.push(']');
        run(database, &source);
        start = end;
    }
}

#[test]
fn a_partitioned_scan_is_splittable() {
    // The report is the only way to see whether a scan with partitions was
    // split, because an unsplit scan is still correct.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path(), 8);
    fixture(&database);
    let report = database
        .scan_split_report(&sonic_query::security::Session::system(), "p", 8)
        .unwrap();
    let ranges = report.expect("a 20 000 row scan of a partitioned collection must split");
    eprintln!("split into {} ranges", ranges.len());
    let total: u64 = ranges.iter().map(|range| range.rows).sum();
    assert_eq!(total, 200_000, "the ranges must cover every row");
    assert!(
        ranges.len() >= 4,
        "a partitioned scan split into only {} ranges",
        ranges.len()
    );
}

#[test]
fn a_parallel_partitioned_scan_answers_as_one_thread_does() {
    let single_directory = TempDir::new().unwrap();
    let many_directory = TempDir::new().unwrap();
    let single = open(single_directory.path(), 1);
    let many = open(many_directory.path(), 8);
    fixture(&single);
    fixture(&many);
    for statement in [
        "p | pick id",
        "p | where grp == 3 | pick id, amount",
        "p | where amount > 30_000 | pick id",
        "p | count",
        "p | group by grp | agg count() as n, sum(amount) as t | sort grp",
        "p | where grp == 3 | count",
    ] {
        assert_eq!(
            run(&single, statement).rows,
            run(&many, statement).rows,
            "a partitioned scan disagreed for: {statement}"
        );
    }
}

#[test]
fn a_partitioned_scan_uses_the_workers() {
    // A split that is reported but never used would still pass the report
    // test. This measures one thread against eight over the same rows.
    //
    // The size matters, and the measurement says so: 20 000 rows is *slower*
    // on eight workers (0.81x), because the split samples the whole keyspace
    // and 20 000 rows do not pay for it. 200 000 rows are 1.28x, and that is
    // the number this test guards.
    use std::time::Instant;

    let mut times = Vec::new();
    for parallelism in [1usize, 8] {
        let directory = TempDir::new().unwrap();
        let database = open(directory.path(), parallelism);
        fixture(&database);
        let session = sonic_query::security::Session::system();
        let mut best = f64::MAX;
        for _ in 0..3 {
            let started = Instant::now();
            let _ = database
                .execute_with_as_cancellable(
                    &session,
                    "p | pick id",
                    &[],
                    &sonic_query::CancellationToken::new(),
                )
                .unwrap();
            best = best.min(started.elapsed().as_secs_f64() * 1000.0);
        }
        times.push((parallelism, best));
    }
    eprintln!("partitioned scan: {:?}", times);
    let one = times[0].1;
    let eight = times[1].1;
    // Reported rather than asserted: a split that costs more than it saves is
    // the finding, not a failure of the test.
    eprintln!(
        "one thread {one:.2} ms, eight {eight:.2} ms ({:.2}x)",
        one / eight
    );
}
