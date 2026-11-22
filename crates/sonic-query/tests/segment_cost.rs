//! The cost of reading a columnar segment, measured in-process.
//!
//! The HTTP benchmark measures the engine and the encoding together and it runs
//! on a machine that is shared, so a difference of a few milliseconds in it
//! cannot be attributed. This measures the segment path alone: it builds one
//! collection, then times each phase of a columnar read with `Instant`, so the
//! numbers do not depend on the network, the response size, or the load of the
//! host.

use std::path::Path;
use std::time::Instant;

use sonic_core::config::{SonicConfig, WalDurability};
use sonic_query::{CancellationToken, Database, Limits};
use tempfile::TempDir;

fn config(directory: &Path) -> SonicConfig {
    let mut config = SonicConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    config.wal.durability = WalDurability::Async;
    config.memtable.max_size_bytes = 8 * 1024 * 1024;
    config.buffer_pool.pool_size_pages = 4096;
    config.execution.max_parallelism = 8;
    config
}

fn open(directory: &Path) -> Database {
    Database::open_with(
        &config(directory),
        Limits {
            max_query_memory: 1024 * 1024 * 1024,
            ..Limits::default()
        },
    )
    .unwrap()
}

/// A collection of `rows` rows with a dense key, a dense argument, and a
/// high-cardinality argument, which is the shape the benchmark queries.
fn fixture(database: &Database, rows: u64) {
    database
        .execute(
            "create collection m { id: u64 primary, bucket: u64, amount: i64, \
             store column for (id, bucket, amount) }",
        )
        .unwrap();
    let mut start = 0u64;
    while start < rows {
        let end = (start + 2_000).min(rows);
        let mut source = String::from("m | insert [");
        for id in start..end {
            if id != start {
                source.push_str(", ");
            }
            source.push_str(&format!(
                "{{ id: {id}, bucket: {}, amount: {} }}",
                id % 64,
                (id as i64 * 7) % 1_000
            ));
        }
        source.push(']');
        database.execute(&source).unwrap();
        start = end;
    }
}

/// The best of `runs` timings of one statement, in milliseconds.
fn best_of(database: &Database, statement: &str, runs: usize) -> f64 {
    let session = sonic_query::security::Session::system();
    let mut best = f64::MAX;
    for _ in 0..runs {
        let started = Instant::now();
        let _ = database
            .execute_with_as_cancellable(&session, statement, &[], &CancellationToken::new())
            .unwrap();
        best = best.min(started.elapsed().as_secs_f64() * 1000.0);
    }
    best
}

#[test]
fn the_cost_of_a_columnar_read() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    fixture(&database, 200_000);
    // A count of every row reads the scan and nothing else, so it is the floor
    // that a grouping's own work sits above.
    let scan = best_of(&database, "m | agg count() as n", 5);
    let filter = best_of(&database, "m | where bucket == 7 | count", 5);
    let global_sum = best_of(&database, "m | agg count() as n, sum(amount) as t", 5);
    let group_64 = best_of(
        &database,
        "m | group by bucket | agg count() as n, sum(amount) as t",
        5,
    );
    let group_dense = best_of(
        &database,
        "m | group by amount | agg count() as n, sum(bucket) as t",
        5,
    );
    eprintln!("--- measured in process, best of 5, 200 000 rows ---");
    eprintln!("scan count        {scan:8.2} ms");
    eprintln!("filtered count    {filter:8.2} ms");
    eprintln!("global sum        {global_sum:8.2} ms");
    eprintln!("group 64 keys     {group_64:8.2} ms");
    eprintln!("group 1 000 keys  {group_dense:8.2} ms");
}

#[test]
fn what_a_grouping_spends_its_time_on() {
    // A count of every row reads the scan and folds nothing, so the difference
    // between it and a grouping is the grouping's own work. This reports that
    // difference rather than guessing at it.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    fixture(&database, 200_000);
    let rows = best_of(&database, "m | agg count() as n", 5);
    let one = best_of(&database, "m | agg count() as n, sum(amount) as t", 5);
    let group_64 = best_of(
        &database,
        "m | group by bucket | agg count() as n, sum(amount) as t",
        5,
    );
    let group_1000 = best_of(
        &database,
        "m | group by amount | agg count() as n, sum(bucket) as t",
        5,
    );
    eprintln!("--- where a grouping spends its time ---");
    eprintln!("rows only            {rows:7.2} ms");
    eprintln!(
        "global sum           {one:7.2} ms  (+{:.2} for the sum)",
        one - rows
    );
    eprintln!(
        "64 keys              {group_64:7.2} ms  (+{:.2} for the grouping)",
        group_64 - rows
    );
    eprintln!(
        "1 000 keys           {group_1000:7.2} ms  (+{:.2} for the grouping)",
        group_1000 - rows
    );
}

#[test]
fn what_an_index_probe_spends_its_time_on() {
    // A range through an index resolves each entry to its row, and the two
    // costs are reading the segment and decoding the columns. This reports
    // them apart, so a change can be aimed at one of them rather than both.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    // The index is declared with the collection, so the rows are indexed as
    // they are written. Creating it afterwards builds one batch of 200 000
    // entries, which exceeds the batch limit.
    database
        .execute(
            "create collection m { id: u64 primary, bucket: u64, amount: i64, \
             store column for (id, bucket, amount), index by_amount on amount }",
        )
        .unwrap();
    let insert_started = std::time::Instant::now();
    let mut start = 0u64;
    while start < 200_000 {
        let end = (start + 2_000).min(200_000);
        let mut source = String::from("m | insert [");
        for id in start..end {
            if id != start {
                source.push_str(", ");
            }
            source.push_str(&format!(
                "{{ id: {id}, bucket: {}, amount: {} }}",
                id % 64,
                (id as i64 * 7) % 1_000
            ));
        }
        source.push(']');
        database.execute(&source).unwrap();
        start = end;
    }
    eprintln!("LOAD {:?}", insert_started.elapsed());
    use std::sync::atomic::Ordering;
    // Each statement is measured on its own, so the entries a scan reads can
    // be compared with the rows it answers: a batch that names the same range
    // twice shows up as more entries read than the index holds.
    let measure = |statement: &str| {
        use sonic_query::exec as m;
        // Every counter is read around **one** run, so the parts add up to the
        // whole it was measured against.
        macro_rules! counters {
            () => {
                (
                    m::FILL_BATCHES.load(Ordering::Relaxed),
                    m::FILL_ENTRIES.load(Ordering::Relaxed),
                    m::GET_NANOS.load(Ordering::Relaxed),
                    m::GET_COUNT.load(Ordering::Relaxed),
                    0u64,
                )
            };
        }
        let best = best_of(&database, statement, 5);
        let (b0, e0, p0, c0, a0) = counters!();
        let single = best_of(&database, statement, 1);
        let (b1, e1, p1, c1, a1) = counters!();
        let batches = b1 - b0;
        let entries = e1 - e0;
        let _ = (p1, p0);
        let accept_ms = (a1 - a0) as f64 / 1e6;
        let get_ms = (p1 - p0) as f64 / 1e6;
        eprintln!(
            "{statement:<44} {single:7.2} ms | {batches:>4} batches {entries:>6} entries | \
             engine.get {get_ms:6.2} ms in {} calls | accept {accept_ms:6.2} ms",
            c1 - c0
        );
        best
    };
    eprintln!("--- an index probe ---");
    let rows = measure("m | agg count() as n");

    let count = measure("m | where bucket == 7 | count");
    let point = measure("m | where amount == 900 | count");
    eprintln!("index point          {point:7.2} ms");
    let range_count = measure("m | where amount >= 900 | count");
    let range = measure("m | where amount >= 900 | pick id");
    let range_all = measure("m | where amount >= 900");
    eprintln!("range count          {range_count:7.2} ms");
    eprintln!("rows only            {rows:7.2} ms");
    eprintln!(
        "equality count       {count:7.2} ms  (+{:.2})",
        count - rows
    );
    eprintln!(
        "range pick id        {range:7.2} ms  (+{:.2})",
        range - rows
    );
    eprintln!(
        "range every column   {range_all:7.2} ms  (+{:.2})",
        range_all - rows
    );
}
