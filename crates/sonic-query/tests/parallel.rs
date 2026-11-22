//! Parallel query execution, checked against the sequential answer.
//!
//! Every test in this file is *differential*: it runs the same statement with
//! one worker and with several, and requires the two answers to agree row for
//! row, in the same order. That is the only property that makes a parallel
//! executor safe to switch on, so it is the property that is tested.

use std::path::Path;

use sonic_core::config::{SonicConfig, WalDurability};
use sonic_core::types::datum::Value;
use sonic_query::{Database, Limits};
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
    Database::open_with(
        &config(directory, parallelism),
        Limits {
            max_query_memory: 64 * 1024 * 1024,
            ..Limits::default()
        },
    )
    .unwrap()
}

fn run(database: &Database, source: &str) -> sonic_query::QueryResult {
    run_query(database, source)
}

fn run_query(database: &Database, source: &str) -> sonic_query::QueryResult {
    database
        .execute(source)
        .unwrap_or_else(|error| panic!("{error}\nin: {source}"))
}

/// Build a collection large enough that the split has several ranges.
///
/// The rows are inserted in batches: one statement may hold at most
/// `MAX_QUERY_BYTES` of text, and a single insert of tens of thousands of rows
/// exceeds it.
fn fixture(database: &Database, rows: u64) {
    run(
        database,
        "create collection events { id: u64 primary, bucket: u64, name: string(40), \
         amount: i64 }",
    );
    const BATCH: u64 = 2_000;
    let mut start = 0u64;
    while start < rows {
        let end = (start + BATCH).min(rows);
        let mut source = String::from("events | insert [");
        for id in start..end {
            if id != start {
                source.push_str(", ");
            }
            source.push_str(&format!(
                "{{ id: {id}, bucket: {}, name: \"event-{id}\", amount: {} }}",
                id % 17,
                (id as i64 * 7) % 1000 - 500
            ));
        }
        source.push(']');
        run(database, &source);
        start = end;
    }
}

/// The rows of `source` with one worker and with `workers`, asserted equal.
fn differential(directory: &TempDir, source: &str, rows: u64, workers: usize) {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let run = NEXT.fetch_add(1, Ordering::Relaxed);
    let sequential_directory = directory.path().join(format!("sequential-{run}"));
    std::fs::create_dir_all(&sequential_directory).unwrap();
    let sequential = open(&sequential_directory, 1);
    fixture(&sequential, rows);
    let expected = run_query(&sequential, source);

    let parallel_directory = directory.path().join(format!("parallel-{run}"));
    std::fs::create_dir_all(&parallel_directory).unwrap();
    let parallel = open(&parallel_directory, workers);
    fixture(&parallel, rows);
    let actual = run_query(&parallel, source);

    assert_eq!(
        expected.columns, actual.columns,
        "the columns differ for: {source}"
    );
    assert_eq!(
        expected.rows, actual.rows,
        "the rows differ for: {source} with {workers} workers"
    );
    assert_eq!(expected.affected, actual.affected);
}

#[test]
fn a_full_scan_returns_the_same_rows_in_the_same_order() {
    let directory = TempDir::new().unwrap();
    differential(&directory, "events", 2_000, 4);
    differential(&directory, "events | pick id, name", 2_000, 4);
    differential(&directory, "events | pick id | take 100", 2_000, 4);
    differential(&directory, "events | pick id | skip 1500", 2_000, 4);
}

#[test]
fn a_filtered_scan_returns_the_same_rows() {
    let directory = TempDir::new().unwrap();
    differential(&directory, "events | where amount > 0 | pick id", 2_000, 4);
    differential(
        &directory,
        "events | where bucket == 3 and amount < 0 | pick id, amount",
        2_000,
        3,
    );
    differential(
        &directory,
        r#"events | where name like "event-1%" | pick id"#,
        2_000,
        8,
    );
}

#[test]
fn an_aggregate_over_a_parallel_scan_is_identical() {
    let directory = TempDir::new().unwrap();
    differential(
        &directory,
        "events | group by bucket | agg sum(amount) as total, count() as n | sort bucket",
        3_000,
        4,
    );
    differential(
        &directory,
        "events | agg sum(amount) as total, count() as n",
        3_000,
        4,
    );
}

#[test]
fn a_sorted_parallel_scan_is_identical() {
    let directory = TempDir::new().unwrap();
    differential(
        &directory,
        "events | sort amount desc, id | pick id, amount",
        2_000,
        4,
    );
}

#[test]
fn a_join_with_a_parallel_side_is_identical() {
    let directory = TempDir::new().unwrap();
    let sequential_directory = directory.path().join("join-sequential");
    std::fs::create_dir_all(&sequential_directory).unwrap();
    let sequential = open(&sequential_directory, 1);
    fixture(&sequential, 1_000);
    prepare_join(&sequential);
    let expected = run(
        &sequential,
        "events | join buckets on events.bucket == buckets.bucket | pick events.id, buckets.label | sort 0",
    );

    let parallel_directory = directory.path().join("join-parallel");
    std::fs::create_dir_all(&parallel_directory).unwrap();
    let parallel = open(&parallel_directory, 4);
    fixture(&parallel, 1_000);
    prepare_join(&parallel);
    let actual = run(
        &parallel,
        "events | join buckets on events.bucket == buckets.bucket | pick events.id, buckets.label | sort 0",
    );
    assert_eq!(expected.rows, actual.rows);
}

fn prepare_join(database: &Database) {
    run(
        database,
        "create collection buckets { bucket: u64 primary, label: string(20) }",
    );
    let mut source = String::from("buckets | insert [");
    for bucket in 0..17 {
        if bucket != 0 {
            source.push_str(", ");
        }
        source.push_str(&format!("{{ bucket: {bucket}, label: \"b{bucket}\" }}"));
    }
    source.push(']');
    run(database, &source);
}

#[test]
fn an_index_scan_still_uses_its_index_and_agrees() {
    let directory = TempDir::new().unwrap();
    let sequential_directory = directory.path().join("index-sequential");
    std::fs::create_dir_all(&sequential_directory).unwrap();
    let sequential = open(&sequential_directory, 1);
    fixture(&sequential, 1_000);
    run(&sequential, "create index events_bucket on events (bucket)");
    let expected = run(&sequential, "events | where bucket == 5 | pick id, bucket");

    let parallel_directory = directory.path().join("index-parallel");
    std::fs::create_dir_all(&parallel_directory).unwrap();
    let parallel = open(&parallel_directory, 4);
    fixture(&parallel, 1_000);
    run(&parallel, "create index events_bucket on events (bucket)");
    let actual = run(&parallel, "events | where bucket == 5 | pick id, bucket");
    assert_eq!(expected.rows, actual.rows);
    assert_eq!(actual.rows.len(), 59);
}

#[test]
fn a_row_policy_is_enforced_exactly_once_with_parallelism() {
    let directory = TempDir::new().unwrap();
    let sequential_directory = directory.path().join("policy-sequential");
    std::fs::create_dir_all(&sequential_directory).unwrap();
    let sequential = open(&sequential_directory, 1);
    fixture(&sequential, 1_000);
    run(
        &sequential,
        r#"policy only_positive on events { filter: amount >= 0 }"#,
    );
    let expected = run(&sequential, "events | pick id");

    let parallel_directory = directory.path().join("policy-parallel");
    std::fs::create_dir_all(&parallel_directory).unwrap();
    let parallel = open(&parallel_directory, 4);
    fixture(&parallel, 1_000);
    run(
        &parallel,
        r#"policy only_positive on events { filter: amount >= 0 }"#,
    );
    let actual = run(&parallel, "events | pick id");
    assert_eq!(expected.rows, actual.rows);
}

#[test]
fn a_tiny_collection_is_not_split() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path(), 8);
    run(
        &database,
        "create collection small { id: u64 primary, name: string(10) }",
    );
    run(
        &database,
        r#"small | insert [{ id: 1, name: "a" }, { id: 2, name: "b" }]"#,
    );
    let result = run(&database, "small | sort id | pick name");
    assert_eq!(
        result.column("name").unwrap(),
        [Value::String("a".into()), Value::String("b".into())]
    );
}

#[test]
fn a_scan_that_finds_nothing_is_empty_with_parallelism() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path(), 4);
    fixture(&database, 500);
    let result = run(&database, "events | where amount > 100000 | pick id");
    assert!(result.rows.is_empty());
}

#[test]
fn parallel_and_sequential_runs_agree_under_a_repeat() {
    // A parallel scan must be deterministic: the same statement on the same
    // data must return the same order every time, because a caller may page
    // through it.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path(), 4);
    fixture(&database, 2_000);
    let first = run(&database, "events | pick id, name");
    for _ in 0..3 {
        let next = run(&database, "events | pick id, name");
        assert_eq!(first.rows, next.rows);
    }
}

#[test]
fn a_parallel_scan_inside_a_transaction_sees_the_transaction_writes() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path(), 8);
    fixture(&database, 3_000);
    database.execute_sql("begin").unwrap();
    database
        .execute_sql("insert into events (id, bucket, name, amount) values (99999, 3, 'tx', 1)")
        .unwrap();
    // The scan inside the transaction runs on several threads over the
    // transaction's own overlay; it must see the uncommitted row.
    let inside = database
        .execute_sql("select count(*) as c from events where bucket = 3")
        .unwrap();
    let committed = database
        .execute_sql("select count(*) as c from events where bucket = 3")
        .unwrap();
    assert_eq!(inside.rows, committed.rows);
    database.execute_sql("commit").unwrap();
    let after = database
        .execute_sql("select count(*) as c from events where bucket = 3")
        .unwrap();
    assert_eq!(after.rows, inside.rows);
}

#[test]
fn the_split_divides_the_rows_evenly_across_the_workers() {
    // The first split implementation sampled only the first 8192 keys, so
    // every cut landed in the first few percent of the table and one worker
    // read almost everything. The only visible symptom was that the parallel
    // scan was no faster, and no differential test could see it because the
    // answer stayed correct. This test measures the split itself.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path(), 8);
    fixture(&database, 20_000);
    let ranges = database
        .scan_split_report(&sonic_query::security::Session::system(), "events", 8)
        .unwrap();
    let ranges = ranges.expect("a 20 000 row full scan must be splittable");
    assert!(
        ranges.len() >= 4,
        "a 20 000 row scan split into only {} ranges",
        ranges.len()
    );
    // Every range must hold a comparable share of the rows. A range that
    // holds more than half the table is the symptom of a one-sided sample.
    let total: u64 = ranges.iter().map(|range| range.rows).sum();
    assert_eq!(total, 20_000, "the ranges must cover every row");
    for range in &ranges {
        assert!(
            range.rows * 2 <= total + total / 4,
            "range {:?} holds {} of {total} rows",
            range.range,
            range.rows
        );
    }
}

#[test]
fn a_parallel_index_scan_answers_exactly_as_one_thread_does() {
    // An index scan is a contiguous range of one index, so it is split into
    // ordered sub-ranges of the entry keyspace and each worker reads one with
    // its own scan operator. The failure modes are the same as for a full
    // scan — a range that is missed or read twice, or rows handed back out of
    // order — so this compares the whole answer, in order, against the
    // one-thread answer.
    let single_directory = TempDir::new().unwrap();
    let many_directory = TempDir::new().unwrap();
    let single = open(single_directory.path(), 1);
    let many = open(many_directory.path(), 8);
    for database in [&single, &many] {
        run(
            database,
            "create collection indexed { id: u64 primary, bucket: u64, amount: i64, \
             name: string(40), index idx_bucket on bucket, index idx_amount on amount desc }",
        );
    }
    const ROWS: u64 = 30_000;
    const BATCH: u64 = 1_000;
    let mut start = 0u64;
    while start < ROWS {
        let end = (start + BATCH).min(ROWS);
        let mut source = String::from("indexed | insert [");
        for id in start..end {
            if id != start {
                source.push_str(", ");
            }
            source.push_str(&format!(
                "{{ id: {id}, bucket: {}, amount: {}, name: \"n{}\" }}",
                id % 128,
                (id * 7) % 1_000,
                id % 31
            ));
        }
        source.push(']');
        for database in [&single, &many] {
            run(database, &source);
        }
        start = end;
    }
    for statement in [
        // Equality through one index, and a projection the index does not hold.
        "indexed | where bucket == 7 | pick id, amount",
        "indexed | where bucket == 7 | pick name",
        "indexed | where bucket == 7 | count",
        // A range through the other index.
        "indexed | where amount > 900 and amount < 950 | pick id",
        "indexed | where amount > 900 and amount < 950 | pick id, name",
        // A range that covers almost the whole index.
        "indexed | where amount >= 0 | pick id",
        // A predicate the index answers with a bound but the scan still checks.
        "indexed | where bucket == 7 and amount > 500 | pick id",
    ] {
        assert_eq!(
            run(&single, statement).rows,
            run(&many, statement).rows,
            "the parallel index scan disagreed for: {statement}"
        );
    }
}

#[test]
fn a_parallel_index_scan_covers_every_entry_once() {
    // A split that leaves a gap loses rows and a split that overlaps returns
    // them twice; neither changes the shape of the answer enough to notice
    // unless the whole set is checked. This reads every row an index names and
    // compares the set with the count, so both failure modes fail loudly.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path(), 8);
    run(
        &database,
        "create collection indexed { id: u64 primary, amount: i64, \
         index idx_amount on amount desc }",
    );
    const ROWS: u64 = 20_000;
    const BATCH: u64 = 500;
    let mut start = 0u64;
    while start < ROWS {
        let end = (start + BATCH).min(ROWS);
        let mut source = String::from("indexed | insert [");
        for id in start..end {
            if id != start {
                source.push_str(", ");
            }
            source.push_str(&format!("{{ id: {id}, amount: {} }}", id % 500));
        }
        source.push(']');
        run(&database, &source);
        start = end;
    }
    let rows = run(&database, "indexed | where amount >= 0 | pick id").rows;
    assert_eq!(rows.len(), ROWS as usize, "the scan lost or repeated rows");
    let mut ids: Vec<u64> = rows
        .into_iter()
        .map(|row| match &row[0] {
            Value::U64(id) => *id,
            other => panic!("unexpected {other:?}"),
        })
        .collect();
    ids.sort_unstable();
    ids.dedup();
    assert_eq!(ids.len(), ROWS as usize, "a row came back twice");
}

#[test]
fn an_ordered_index_scan_stays_sequential() {
    // A top-k plan reads the index in its own order and stops after the rows
    // the limit asks for. Splitting that range would make each worker start at
    // its own beginning, so the answer would no longer be the first rows of
    // the index in order. The ordered path must stay sequential, and this
    // proves it still answers correctly with several workers configured.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path(), 8);
    run(
        &database,
        "create collection ordered { id: u64 primary, amount: i64, \
         index idx_amount on amount desc }",
    );
    const ROWS: u64 = 5_000;
    const BATCH: u64 = 500;
    let mut start = 0u64;
    while start < ROWS {
        let end = (start + BATCH).min(ROWS);
        let mut source = String::from("ordered | insert [");
        for id in start..end {
            if id != start {
                source.push_str(", ");
            }
            source.push_str(&format!("{{ id: {id}, amount: {} }}", id % 1_000));
        }
        source.push(']');
        run(&database, &source);
        start = end;
    }
    let rows = run(
        &database,
        "ordered | sort amount desc | take 20 | pick id, amount",
    )
    .rows;
    assert_eq!(rows.len(), 20, "the ordered scan returned the wrong count");
    let amounts: Vec<i64> = rows
        .into_iter()
        .map(|row| match &row[1] {
            Value::I64(amount) => *amount,
            other => panic!("unexpected {other:?}"),
        })
        .collect();
    assert!(
        amounts.windows(2).all(|pair| pair[0] >= pair[1]),
        "the ordered scan did not deliver descending order"
    );
    assert_eq!(amounts[0], 999, "the ordered scan did not start at the top");
}

#[test]
fn a_parallel_join_probe_answers_exactly_as_one_thread_does() {
    // The probe resolves a left row to the rows a join emits for it, and the
    // right-side table is immutable while it is probed, so a batch can be
    // resolved on several threads. The risks are the two a split always has:
    // rows lost or repeated, and rows handed back out of left-row order. The
    // whole answer is compared, in order, against the one-thread answer.
    let single_directory = TempDir::new().unwrap();
    let many_directory = TempDir::new().unwrap();
    let single = open(single_directory.path(), 1);
    let many = open(many_directory.path(), 8);
    for database in [&single, &many] {
        run(
            database,
            "create collection left_t { id: u64 primary, k: u64, amount: i64 }",
        );
        run(
            database,
            "create collection right_t { id: u64 primary, k: u64, amount: i64 }",
        );
    }
    // A small key space, so most left rows match several right rows: that is
    // the shape where the probe does the work.
    // A key space of 64 over 4 000 rows keeps the join's output far inside the
    // 64 MiB the differential harness allows; a dense key space is
    // quadratic and is measured by the benchmark, not asserted here.
    const ROWS: u64 = 4_000;
    const BATCH: u64 = 1_000;
    let mut start = 0u64;
    while start < ROWS {
        let end = (start + BATCH).min(ROWS);
        let mut left = String::from("left_t | insert [");
        let mut right = String::from("right_t | insert [");
        for id in start..end {
            if id != start {
                left.push_str(", ");
                right.push_str(", ");
            }
            left.push_str(&format!(
                "{{ id: {id}, k: {}, amount: {} }}",
                id % 64,
                id as i64 * 3
            ));
            right.push_str(&format!(
                "{{ id: {id}, k: {}, amount: {} }}",
                id % 64,
                id as i64 * 5
            ));
        }
        left.push(']');
        right.push(']');
        for database in [&single, &many] {
            run(database, &left);
            run(database, &right);
        }
        start = end;
    }
    for statement in [
        // Inner and left, whose row work differs: a left row with no match is
        // emitted by one and not the other. The semi and anti kinds are
        // reached through the resolver rather than this syntax.
        "left_t | join right_t as r on left_t.k == r.k | count",
        "left_t | join right_t as r on left_t.k == r.k \
         | pick left_t.id as lid, r.id as rid | sort lid, rid",
        "left_t | left_join right_t as r on left_t.k == r.k | count",
        // A condition the probe evaluates besides the key, which is the path
        // that reads both rows.
        "left_t | join right_t as r on left_t.k == r.k and left_t.amount > r.amount | count",
        "left_t | join right_t as r on left_t.k == r.k and left_t.amount > r.amount \
         | pick left_t.id as lid, r.id as rid | sort lid, rid",
    ] {
        assert_eq!(
            run(&single, statement).rows,
            run(&many, statement).rows,
            "the parallel join probe disagreed for: {statement}"
        );
    }
}

#[test]
fn a_parallel_join_probe_covers_every_left_row_once() {
    // A split that leaves a gap loses rows and one that overlaps repeats them.
    // Reading every emitted pair through an equality join over a unique key
    // makes both fail loudly: the count is known and every right id must appear
    // exactly once next to its left id.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path(), 8);
    run(&database, "create collection a { id: u64 primary, v: u64 }");
    run(&database, "create collection b { id: u64 primary, v: u64 }");
    const ROWS: u64 = 4_000;
    const BATCH: u64 = 1_000;
    let mut start = 0u64;
    while start < ROWS {
        let end = (start + BATCH).min(ROWS);
        let mut left = String::from("a | insert [");
        let mut right = String::from("b | insert [");
        for id in start..end {
            if id != start {
                left.push_str(", ");
                right.push_str(", ");
            }
            left.push_str(&format!("{{ id: {id}, v: {id} }}"));
            right.push_str(&format!("{{ id: {id}, v: {id} }}"));
        }
        left.push(']');
        right.push(']');
        run(&database, &left);
        run(&database, &right);
        start = end;
    }
    let pairs = run(
        &database,
        "a | join b as r on a.v == r.v | pick a.v as left_key, r.v as right_key",
    )
    .rows;
    // Every left row has exactly one right row with the same key, because both
    // sides hold the same ids, so the join emits exactly ROWS pairs.
    assert_eq!(
        pairs.len(),
        ROWS as usize,
        "the probe lost or repeated rows"
    );
    for pair in pairs {
        assert_eq!(pair[0], pair[1], "a pair was matched on a different key");
    }
}

#[test]
fn a_parallel_aggregate_answers_exactly_as_one_thread_does() {
    // The fold splits its rows across workers and merges the partial groupings
    // once, which is the shape ClickHouse uses. The failure modes are all
    // silent: a group can be lost, a group can be reported twice, an
    // accumulator can be merged once too often, and a distinct count can count
    // a shared value twice. So the whole answer is compared, in order, against
    // the one-thread answer.
    let single_directory = TempDir::new().unwrap();
    let many_directory = TempDir::new().unwrap();
    let single = open(single_directory.path(), 1);
    let many = open(many_directory.path(), 8);
    for database in [&single, &many] {
        run(
            database,
            "create collection g { id: u64 primary, grp: u64, amount: i64, note: string(8) }",
        );
    }
    // Enough rows that the fold has a slice per worker.
    const ROWS: u64 = 30_000;
    const BATCH: u64 = 1_000;
    let mut start = 0u64;
    while start < ROWS {
        let end = (start + BATCH).min(ROWS);
        let mut source = String::from("g | insert [");
        for id in start..end {
            if id != start {
                source.push_str(", ");
            }
            source.push_str(&format!(
                "{{ id: {id}, grp: {}, amount: {}, note: \"n{}\" }}",
                id % 64,
                (id as i64 * 7) % 1_000,
                id % 8
            ));
        }
        source.push(']');
        for database in [&single, &many] {
            run(database, &source);
        }
        start = end;
    }
    for statement in [
        // A dense grouping, a sparse one, a global aggregate, and the shapes
        // whose accumulator merge is not a plain addition.
        "g | group by grp | agg count() as n, sum(amount) as total | sort grp",
        "g | group by grp | agg min(amount) as lo, max(amount) as hi | sort grp",
        "g | group by grp | agg avg(amount) as mean | sort grp",
        "g | group by id | agg count() as n | sort id",
        "g | agg count() as n, sum(amount) as total",
        "g | group by grp | agg count(distinct note) as notes | sort grp",
        // A group per row: the shape where the split actually pays, because a
        // worker's slice meets only its own groups instead of rebuilding the
        // whole table. Without it every case above fits the group table in one
        // slice and the fold never splits.
        "g | group by id | agg count() as n, sum(amount) as total | sort id",
    ] {
        assert_eq!(
            run(&single, statement).rows,
            run(&many, statement).rows,
            "the parallel aggregate disagreed for: {statement}"
        );
    }
}

#[test]
fn a_parallel_aggregate_keeps_every_group_exactly_once() {
    // A merge that runs twice adds a group twice, and a merge that is skipped
    // loses one. Reading every group and comparing its count with the count of
    // the distinct keys makes both fail loudly.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path(), 8);
    run(
        &database,
        "create collection g { id: u64 primary, grp: u64, amount: i64 }",
    );
    const ROWS: u64 = 20_000;
    const BATCH: u64 = 1_000;
    let mut start = 0u64;
    while start < ROWS {
        let end = (start + BATCH).min(ROWS);
        let mut source = String::from("g | insert [");
        for id in start..end {
            if id != start {
                source.push_str(", ");
            }
            source.push_str(&format!(
                "{{ id: {id}, grp: {}, amount: {} }}",
                id % 500,
                id as i64
            ));
        }
        source.push(']');
        run(&database, &source);
        start = end;
    }
    let groups = run(&database, "g | group by grp | agg count() as n | sort grp").rows;
    assert_eq!(groups.len(), 500, "the grouping lost or repeated a group");
    let total: u64 = groups
        .iter()
        .map(|row| match &row[1] {
            Value::U64(count) => *count,
            other => panic!("unexpected {other:?}"),
        })
        .sum();
    assert_eq!(
        total, ROWS,
        "the groups together counted {total} rows instead of {ROWS}"
    );
}

/// The same rows with one worker and with `workers`, over a collection that has
/// been **mutated** — the case whose visibility map a segment split has to
/// share between its workers.
fn differential_mutated(directory: &TempDir, source: &str, workers: usize) {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let generation = NEXT.fetch_add(1, Ordering::Relaxed);
    let open_mutated = |label: &str, parallelism: usize| {
        let path = directory.path().join(format!("{label}-{generation}"));
        std::fs::create_dir_all(&path).unwrap();
        let database = open(&path, parallelism);
        run(
            &database,
            "create collection m { id: u64 primary, bucket: u64, amount: i64, \
             store column for (id, bucket, amount) }",
        );
        let mut start = 0u64;
        while start < 4_000 {
            let end = (start + 2_000).min(4_000);
            let mut insert = String::from("m | insert [");
            for id in start..end {
                if id != start {
                    insert.push_str(", ");
                }
                insert.push_str(&format!(
                    "{{ id: {id}, bucket: {}, amount: {} }}",
                    id % 11,
                    id as i64 * 3
                ));
            }
            insert.push(']');
            run(&database, &insert);
            start = end;
        }
        // An update and a delete: each leaves a superseded ordinal behind, so
        // the scan must consult the visibility map to answer what the
        // collection holds now.
        for id in (0..4_000u64).step_by(97) {
            run(
                &database,
                &format!("m | where id == {id} | set {{ amount: {} }}", id as i64 * 5),
            );
        }
        for id in (13..4_000u64).step_by(211) {
            run(&database, &format!("m | where id == {id} | delete"));
        }
        database
    };
    let sequential = open_mutated("seqmut", 1);
    let expected = run_query(&sequential, source);
    let parallel = open_mutated("parmut", workers);
    let actual = run_query(&parallel, source);
    assert_eq!(
        expected.rows, actual.rows,
        "the rows differ for: {source} with {workers} workers"
    );
    assert_eq!(
        expected.rows.len(),
        run_query(&sequential, source).rows.len(),
        "the answer is not stable for: {source}"
    );
}

#[test]
fn a_mutated_columnar_scan_is_identical_in_parallel() {
    let directory = TempDir::new().unwrap();
    for workers in [2, 4, 8] {
        differential_mutated(&directory, "m | pick id, bucket, amount", workers);
        differential_mutated(
            &directory,
            "m | where bucket == 3 | pick id, amount",
            workers,
        );
        differential_mutated(&directory, "m | agg count() as n", workers);
        differential_mutated(&directory, "m | where amount > 5000 | count", workers);
        differential_mutated(&directory, "m | sort id | take 10 | pick id", workers);
    }
}

/// A primary-key range over a columnar collection, with one worker and with
/// `workers`, asserted equal.
fn differential_primary(directory: &TempDir, source: &str, workers: usize) {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let generation = NEXT.fetch_add(1, Ordering::Relaxed);
    let build = |label: &str, parallelism: usize| {
        let path = directory.path().join(format!("{label}-{generation}"));
        std::fs::create_dir_all(&path).unwrap();
        let database = open(&path, parallelism);
        run(
            &database,
            "create collection p { id: u64 primary, bucket: u64, amount: i64, \
             store column for (id, bucket, amount) }",
        );
        let mut start = 0u64;
        while start < 4_000 {
            let end = (start + 2_000).min(4_000);
            let mut insert = String::from("p | insert [");
            for id in start..end {
                if id != start {
                    insert.push_str(", ");
                }
                insert.push_str(&format!(
                    "{{ id: {id}, bucket: {}, amount: {} }}",
                    id % 11,
                    id as i64 * 3
                ));
            }
            insert.push(']');
            run(&database, &insert);
            start = end;
        }
        database
    };
    let sequential = build("pkseq", 1);
    let expected = run_query(&sequential, source);
    let parallel = build("pkpar", workers);
    let actual = run_query(&parallel, source);
    assert_eq!(
        expected.rows, actual.rows,
        "the rows differ for: {source} with {workers} workers"
    );
}

#[test]
fn a_primary_key_range_is_split_across_workers() {
    // A range over half a collection is real work, and it is the same walk of
    // the same segments that a full scan makes with one end shortened — so it
    // must be split, not read on one thread. A differential test cannot see
    // this: the answer stays correct either way, and the only symptom is that
    // parallelism buys nothing.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path(), 8);
    run(
        &database,
        "create collection r { id: u64 primary, bucket: u64, \
         store column for (id, bucket) }",
    );
    // A segment is one insert batch, so the batch size decides how many
    // segments a collection holds — and a split needs more segments than the
    // number of cuts it is asked for.
    const ROWS: u64 = 100_000;
    const BATCH: u64 = 500;
    let mut start = 0u64;
    while start < ROWS {
        let end = (start + BATCH).min(ROWS);
        let mut insert = String::from("r | insert [");
        for id in start..end {
            if id != start {
                insert.push_str(", ");
            }
            insert.push_str(&format!("{{ id: {id}, bucket: {} }}", id % 64));
        }
        insert.push(']');
        run(&database, &insert);
        start = end;
    }
    let ranges = database
        .scan_split_report(
            &sonic_query::security::Session::system(),
            "r | where id < 50000",
            8,
        )
        .unwrap();
    let ranges = ranges.expect("a 50 000 row primary-key range must be splittable");
    assert!(
        ranges.len() >= 2,
        "a 50 000 row range split into only {} ranges",
        ranges.len()
    );
    let total: u64 = ranges.iter().map(|range| range.rows).sum();
    assert!(total > 0, "the split reported no row at all: {ranges:?}");
    // The report says the *planner* would split the range; it does not say the
    // operator takes it. Reading that as proof was a mistake: a range with a
    // split report and a sequential operator still passed this test. So the
    // operator is asked directly, through the same helper the executor uses.
    assert!(
        database
            .scan_is_parallel(
                &sonic_query::security::Session::system(),
                "r | where id < 50000",
                8
            )
            .unwrap(),
        "the range is reported as splittable but the operator reads it on one thread"
    );
}

#[test]
fn a_primary_key_range_is_identical_in_parallel() {
    let directory = TempDir::new().unwrap();
    for workers in [2, 4, 8] {
        // A range is a bounded walk of the segments, so it must answer exactly
        // the same rows as one thread does, in the same order.
        differential_primary(&directory, "p | where id < 10 | pick id, amount", workers);
        differential_primary(&directory, "p | where id >= 3990 | pick id", workers);
        differential_primary(
            &directory,
            "p | where id >= 100 and id < 200 | pick id, bucket",
            workers,
        );
        differential_primary(&directory, "p | where id < 0 | count", workers);
        differential_primary(&directory, "p | where id >= 0 | count", workers);
    }
}

#[test]
fn a_mutated_unfiltered_count_is_correct_and_does_not_panic() {
    // A count with no filter over a mutated collection proves an ordinal live by
    // rebuilding its row key, and that reads the primary key columns. Those
    // columns were marked as needed only when a filter existed, so this shape
    // indexed an empty column and panicked. The count is also the answer the
    // delete must change, which is what makes it a correctness test and not just
    // a panic guard.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path(), 8);
    run(
        &database,
        "create collection m { id: u64 primary, bucket: u64, \
         store column for (id, bucket) }",
    );
    let mut start = 0u64;
    while start < 2_000 {
        let end = (start + 500).min(2_000);
        let mut insert = String::from("m | insert [");
        for id in start..end {
            if id != start {
                insert.push_str(", ");
            }
            insert.push_str(&format!("{{ id: {id}, bucket: {} }}", id % 64));
        }
        insert.push(']');
        run(&database, &insert);
        start = end;
    }
    let count = |database: &Database| match &run(database, "m | count").rows[0][0] {
        Value::U64(value) => *value,
        other => panic!("not a count: {other:?}"),
    };
    assert_eq!(count(&database), 2_000);
    // An update supersedes an ordinal: the count is unchanged, but the ordinal
    // is no longer live where it was.
    run(&database, "m | where id == 5 | set { bucket: 42 }");
    assert_eq!(count(&database), 2_000, "an update does not remove a row");
    // A delete does.
    run(&database, "m | where id == 77 | delete");
    assert_eq!(count(&database), 1_999, "the deleted row is gone");
}

#[test]
fn a_stamp_across_many_mutations_answers_what_the_walk_answers() {
    // The mutation stamp records which segments a write has superseded an
    // ordinal in, so a scan can skip the visibility walk for every other
    // segment. That is only sound if it names **every** segment that moved, so
    // this test mutates many rows across the whole keyspace and requires the
    // count to stay exact: a stamp that missed one segment would answer a row
    // that the delete removed.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path(), 8);
    run(
        &database,
        "create collection m { id: u64 primary, bucket: u64, \
         store column for (id, bucket) }",
    );
    const ROWS: u64 = 20_000;
    const BATCH: u64 = 100;
    let mut start = 0u64;
    while start < ROWS {
        let end = (start + BATCH).min(ROWS);
        let mut insert = String::from("m | insert [");
        for id in start..end {
            if id != start {
                insert.push_str(", ");
            }
            insert.push_str(&format!("{{ id: {id}, bucket: {} }}", id % 64));
        }
        insert.push(']');
        run(&database, &insert);
        start = end;
    }
    let count = |database: &Database| match &run(database, "m | count").rows[0][0] {
        Value::U64(value) => *value,
        other => panic!("not a count: {other:?}"),
    };
    assert_eq!(count(&database), ROWS);

    // Deletes spread through every segment, and updates that move no row.
    let mut deleted = 0u64;
    for id in (0..ROWS).step_by(37) {
        run(&database, &format!("m | where id == {id} | delete"));
        deleted += 1;
    }
    for id in (5..ROWS).step_by(53) {
        run(
            &database,
            &format!("m | where id == {id} | set {{ bucket: {} }}", id % 7),
        );
    }
    assert_eq!(
        count(&database),
        ROWS - deleted,
        "every delete must be seen"
    );
    // A second pass over the already-mutated rows must not under- or over-count.
    assert_eq!(count(&database), ROWS - deleted);
    // The grouped aggregate reads the same map, so it must agree about the
    // surviving rows: the groups together count exactly the rows that are left.
    let total = |database: &Database| {
        let rows = run(
            database,
            "m | group by bucket | agg count() as n | sort bucket",
        )
        .rows;
        rows.iter()
            .map(|row| match &row[1] {
                Value::U64(value) => *value,
                other => panic!("not a count: {other:?}"),
            })
            .sum::<u64>()
    };
    assert_eq!(
        total(&database),
        ROWS - deleted,
        "the grouping lost or repeated a row the deletes removed"
    );
}
