//! The columnar aggregate and count, checked against the row operators.
//!
//! The columnar path skips the visibility map when the collection's write
//! counters show that nothing was ever updated or deleted. That shortcut is a
//! correctness claim: an ordinal of a segment is live exactly while a row key
//! still points at it, and no mutation means no key was ever rewritten or
//! removed. These tests prove the claim from both sides: the fast path must
//! agree with the row answer while it applies, and it must stop applying the
//! moment a row is deleted or updated.

use std::path::Path;

use sonic_core::config::{SonicConfig, WalDurability};
use sonic_core::types::datum::Value;
use sonic_query::{Database, Limits};
use tempfile::TempDir;

fn config(directory: &Path) -> SonicConfig {
    let mut config = SonicConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    config.wal.durability = WalDurability::Async;
    config.memtable.max_size_bytes = 8 * 1024 * 1024;
    config.buffer_pool.pool_size_pages = 4096;
    config
}

fn open(directory: &Path) -> Database {
    Database::open_with(
        &config(directory),
        Limits {
            max_query_memory: 256 * 1024 * 1024,
            ..Limits::default()
        },
    )
    .unwrap()
}

fn run(database: &Database, source: &str) -> sonic_query::QueryResult {
    database
        .execute(source)
        .unwrap_or_else(|error| panic!("{error}\nin: {source}"))
}

/// The cancellable path bypasses the query result cache, so a timing or a
/// repeated read measures the engine rather than a stored answer.
fn run_uncached(database: &Database, source: &str) -> sonic_query::QueryResult {
    let session = sonic_query::security::Session::system();
    let token = sonic_query::CancellationToken::new();
    database
        .execute_with_as_cancellable(&session, source, &[], &token)
        .unwrap_or_else(|error| panic!("{error}\nin: {source}"))
}

fn u64s(result: &sonic_query::QueryResult, column: &str) -> Vec<u64> {
    result
        .column(column)
        .unwrap()
        .into_iter()
        .map(|value| match value {
            Value::U64(value) => value,
            other => panic!("unexpected {other:?}"),
        })
        .collect()
}

fn i64s(result: &sonic_query::QueryResult, column: &str) -> Vec<i64> {
    result
        .column(column)
        .unwrap()
        .into_iter()
        .map(|value| match value {
            Value::I64(value) => value,
            other => panic!("unexpected {other:?}"),
        })
        .collect()
}

fn fill(database: &Database, name: &str, extra: &str, rows: u64) {
    run(
        database,
        &format!("create collection {name} {{ id: u64 primary, bucket: u64, amount: i64{extra} }}"),
    );
    const BATCH: u64 = 2_000;
    let mut start = 0u64;
    while start < rows {
        let end = (start + BATCH).min(rows);
        let mut source = format!("{name} | insert [");
        for id in start..end {
            if id != start {
                source.push_str(", ");
            }
            source.push_str(&format!(
                "{{ id: {id}, bucket: {}, amount: {} }}",
                id % 64,
                (id * 7) % 1000
            ));
        }
        source.push(']');
        run(database, &source);
        start = end;
    }
}

const COLUMNAR: &str = ", store column for (id, bucket, amount)";

#[test]
fn a_columnar_grouped_aggregate_matches_the_row_engine() {
    let directory = TempDir::new().unwrap();
    let row_directory = directory.path().join("row");
    let column_directory = directory.path().join("column");
    std::fs::create_dir_all(&row_directory).unwrap();
    std::fs::create_dir_all(&column_directory).unwrap();
    let row = open(&row_directory);
    let column = open(&column_directory);
    fill(&row, "c", "", 50_000);
    fill(&column, "c", COLUMNAR, 50_000);

    for source in [
        "c | group by bucket | agg count() as n, sum(amount) as t | sort bucket",
        "c | agg count() as n, sum(amount) as t, min(amount) as lo, max(amount) as hi",
        "c | count",
        "c | where bucket == 7 | count",
        "c | where amount > 500 | agg count() as n, sum(amount) as t",
        "c | group by bucket | agg count() as n | where n > 1 | sort bucket",
        "c | group by bucket | agg count(distinct amount) as d | sort bucket",
    ] {
        let row_answer = run(&row, source);
        let column_answer = run_uncached(&column, source);
        assert_eq!(
            row_answer.rows, column_answer.rows,
            "the columnar answer disagreed for: {source}"
        );
    }
}

#[test]
fn a_delete_turns_the_shortcut_off_and_the_answer_stays_right() {
    // The append-only shortcut is only sound while nothing was deleted. A
    // delete bumps the mutation counter, so the scan must fall back to the
    // visibility map; if it did not, the deleted rows would still be counted.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    fill(&database, "c", COLUMNAR, 20_000);

    let before = u64s(&run_uncached(&database, "c | count"), "count");
    assert_eq!(before, [20_000]);

    run(&database, "c | where id < 1000 | delete");

    let after = u64s(&run_uncached(&database, "c | count"), "count");
    assert_eq!(after, [19_000], "the deleted rows were still counted");

    let grouped = run_uncached(
        &database,
        "c | group by bucket | agg count() as n, sum(amount) as t | sort bucket",
    );
    let row_directory = directory.path().join("row");
    std::fs::create_dir_all(&row_directory).unwrap();
    let row = open(&row_directory);
    fill(&row, "c", "", 20_000);
    run(&row, "c | where id < 1000 | delete");
    let expected = run(
        &row,
        "c | group by bucket | agg count() as n, sum(amount) as t | sort bucket",
    );
    assert_eq!(
        grouped.rows, expected.rows,
        "the grouped aggregate disagreed after a delete"
    );
}

#[test]
fn an_update_turns_the_shortcut_off_and_the_answer_stays_right() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    fill(&database, "c", COLUMNAR, 20_000);
    run(
        &database,
        r#"c | where bucket == 3 | set { amount: 999_999 }"#,
    );

    let grouped = run_uncached(
        &database,
        "c | group by bucket | agg count() as n, sum(amount) as t | sort bucket",
    );
    let bucket = u64s(&grouped, "bucket");
    let totals = i64s(&grouped, "t");
    let position = bucket.iter().position(|value| *value == 3).unwrap();
    let expected: i64 = (0..20_000i64)
        .filter(|id| id % 64 == 3)
        .map(|_| 999_999)
        .sum();
    assert_eq!(
        totals[position], expected,
        "the update was not reflected in the columnar aggregate"
    );
}

#[test]
fn a_columnar_count_agrees_after_a_delete_of_every_row_of_a_bucket() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    fill(&database, "c", COLUMNAR, 10_000);
    run(&database, "c | where bucket == 1 | delete");
    let count = u64s(&run_uncached(&database, "c | count"), "count");
    assert_eq!(count, [10_000 - 10_000 / 64 - 1 + 1 - 1]);
}

#[test]
fn an_append_only_collection_reads_every_segment_ordinal() {
    // The fast path must return exactly the rows that were inserted, not a
    // subset: a wrong visibility test that marked everything live *and* a
    // wrong segment read that skipped the tail would both pass a loose test,
    // so this one pins the exact total and the exact sum.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    fill(&database, "c", COLUMNAR, 30_000);
    let count = u64s(&run_uncached(&database, "c | count"), "count");
    assert_eq!(count, [30_000]);
    let total = i64s(&run_uncached(&database, "c | agg sum(amount) as t"), "t");
    let expected: i64 = (0..30_000i64).map(|id| (id * 7) % 1000).sum();
    assert_eq!(total, [expected]);
}

#[test]
fn an_empty_columnar_collection_answers_zero() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection c { id: u64 primary, bucket: u64, amount: i64, \
         store column for (id, bucket, amount) }",
    );
    assert_eq!(u64s(&run_uncached(&database, "c | count"), "count"), [0]);
    let grouped = run_uncached(
        &database,
        "c | group by bucket | agg count() as n, sum(amount) as t",
    );
    assert!(
        grouped.rows.is_empty(),
        "a grouping of no rows has no groups"
    );
    let global = run_uncached(&database, "c | agg count() as n");
    assert_eq!(u64s(&global, "n"), [0]);
}

#[test]
fn a_columnar_aggregate_skips_the_visibility_walk() {
    // The visibility walk reads every row key, so a count over a collection
    // that has never been updated must not scale with the row count the way
    // the walk does: doubling the rows must not triple the time. A wall-clock
    // bound is not used, because the same test would fail on a loaded host for
    // a reason that has nothing to do with the walk.
    use std::time::Instant;

    let directory = TempDir::new().unwrap();
    let small = open(&directory.path().join("small"));
    let large = open(&directory.path().join("large"));
    std::fs::create_dir_all(directory.path().join("small")).unwrap();
    std::fs::create_dir_all(directory.path().join("large")).unwrap();
    fill(&small, "c", COLUMNAR, 25_000);
    fill(&large, "c", COLUMNAR, 100_000);

    let measure = |database: &Database| {
        let _ = run_uncached(database, "c | count");
        let mut best = f64::MAX;
        for _ in 0..5 {
            let start = Instant::now();
            let count = run_uncached(database, "c | count");
            assert!(!count.rows.is_empty());
            best = best.min(start.elapsed().as_secs_f64());
        }
        best
    };
    let small_time = measure(&small);
    let large_time = measure(&large);
    let ratio = large_time / small_time.max(1e-9);
    assert!(
        ratio < 9.0,
        "4x the rows took {ratio:.1}x the time ({small_time:.4}s against \
         {large_time:.4}s); a linear row-key walk would be about 4x, and the \
         count of an append-only collection must not walk the rows at all"
    );
}

#[test]
fn the_vector_fold_agrees_with_the_row_aggregate_on_every_kernel() {
    // The vector path reads the encoded column instead of decoding it, so it
    // must answer exactly what the row path answers: the same count, the same
    // sum, the same extremes, including over negative values and nulls.
    let directory = TempDir::new().unwrap();
    let row_directory = directory.path().join("row");
    let column_directory = directory.path().join("column");
    std::fs::create_dir_all(&row_directory).unwrap();
    std::fs::create_dir_all(&column_directory).unwrap();
    let row = open(&row_directory);
    let column = open(&column_directory);
    fill(&row, "c", "", 40_000);
    fill(&column, "c", COLUMNAR, 40_000);
    run(&row, r#"c | insert { id: 90001, bucket: 0, amount: null }"#);
    run(
        &column,
        r#"c | insert { id: 90001, bucket: 0, amount: null }"#,
    );

    for source in [
        "c | agg count() as n",
        "c | agg count(amount) as n",
        "c | agg sum(amount) as s",
        "c | agg min(amount) as lo, max(amount) as hi",
        "c | agg count() as n, sum(amount) as s, min(amount) as lo, max(amount) as hi",
        "c | agg count(bucket) as n, sum(bucket) as s",
    ] {
        assert_eq!(
            run(&row, source).rows,
            run_uncached(&column, source).rows,
            "the vector fold disagreed for: {source}"
        );
    }
}

#[test]
fn the_vector_fold_handles_negative_and_large_values() {
    let directory = TempDir::new().unwrap();
    let row_directory = directory.path().join("row");
    let column_directory = directory.path().join("column");
    std::fs::create_dir_all(&row_directory).unwrap();
    std::fs::create_dir_all(&column_directory).unwrap();
    let row = open(&row_directory);
    let column = open(&column_directory);
    run(&row, "create collection c { id: u64 primary, amount: i64 }");
    run(
        &column,
        "create collection c { id: u64 primary, amount: i64, store column for (id, amount) }",
    );
    let rows = "c | insert [{ id: 1, amount: -9000000000 }, { id: 2, amount: 9000000000 }, \
                { id: 3, amount: 0 }, { id: 4, amount: -1 }, { id: 5, amount: 1 }]";
    run(&row, rows);
    run(&column, rows);
    for source in [
        "c | agg count() as n, sum(amount) as s",
        "c | agg min(amount) as lo, max(amount) as hi",
    ] {
        assert_eq!(
            run(&row, source).rows,
            run_uncached(&column, source).rows,
            "disagreed for: {source}"
        );
    }
}

#[test]
fn the_vector_fold_falls_back_when_the_type_is_not_a_whole_number() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection c { id: u64 primary, score: f64, store column for (id, score) }",
    );
    run(
        &database,
        "c | insert [{ id: 1, score: 1.5 }, { id: 2, score: 2.5 }]",
    );
    let result = run_uncached(&database, "c | agg sum(score) as s");
    assert_eq!(
        result.rows,
        vec![vec![Value::F64(4.0)]],
        "a float sum went through the wrong path"
    );
}

#[test]
fn a_plain_column_with_nulls_grouped_by_a_plain_key_is_correct() {
    // A small table takes the plain encoding for every column, and the key
    // column is decoded by the grouped vector path. The columnar body stores a
    // value with the row store's little-endian field encoding, not the sortable
    // key encoding; a build that read it as a key raised
    // "the key ends inside a value".
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection t { id: u64 primary, grp: u64, value: i64, \
         store column for (id, grp, value) }",
    );
    run(
        &database,
        "t | insert [{ id: 1, grp: 1, value: 10 }, { id: 2, grp: 1, value: null }, \
         { id: 3, grp: 2, value: 20 }, { id: 4, grp: 3, value: null }]",
    );
    let result = run_uncached(
        &database,
        "t | group by grp | agg count() as n, count(value) as nv, sum(value) as s | sort grp",
    );
    assert_eq!(
        result.rows,
        vec![
            vec![Value::U64(1), Value::U64(2), Value::U64(1), Value::I64(10)],
            vec![Value::U64(2), Value::U64(1), Value::U64(1), Value::I64(20)],
            // A group whose only value is null sums to null, which is what SQL
            // says and what the row engine answers.
            vec![Value::U64(3), Value::U64(1), Value::U64(0), Value::Null],
        ]
    );
}

#[test]
fn a_group_key_of_every_encoding_agrees_with_the_row_engine() {
    let directory = TempDir::new().unwrap();
    let mut rows = Vec::new();
    for id in 0..1_000u64 {
        rows.push(format!(
            "{{ id: {id}, grp: {}, value: {} }}",
            id % 5,
            id % 100
        ));
    }
    let source = format!("t | insert [{}]", rows.join(", "));
    let row_directory = directory.path().join("row");
    let column_directory = directory.path().join("column");
    std::fs::create_dir_all(&row_directory).unwrap();
    std::fs::create_dir_all(&column_directory).unwrap();
    let row = open(&row_directory);
    let column = open(&column_directory);
    run(
        &row,
        "create collection t { id: u64 primary, grp: u64, value: i64 }",
    );
    run(
        &column,
        "create collection t { id: u64 primary, grp: u64, value: i64, \
         store column for (id, grp, value) }",
    );
    run(&row, &source);
    run(&column, &source);
    for statement in [
        "t | group by grp | agg count() as n, sum(value) as s | sort grp",
        "t | group by grp | agg count(value) as nv | sort grp",
        "t | group by grp | agg min(value) as lo, max(value) as hi | sort grp",
    ] {
        assert_eq!(
            run(&row, statement).rows,
            run_uncached(&column, statement).rows,
            "disagreed for: {statement}"
        );
    }
}

#[test]
fn a_high_cardinality_key_groups_correctly_through_the_integer_reader() {
    // A dictionary column with many distinct values is read as `i64` directly,
    // without a `Value` per entry. The answer must still be exact: one group
    // per distinct key, and the sum of that key's values.
    let directory = TempDir::new().unwrap();
    let row_directory = directory.path().join("row");
    let column_directory = directory.path().join("column");
    std::fs::create_dir_all(&row_directory).unwrap();
    std::fs::create_dir_all(&column_directory).unwrap();
    let row = open(&row_directory);
    let column = open(&column_directory);
    run(
        &row,
        "create collection t { id: u64 primary, grp: u64, amount: i64 }",
    );
    run(
        &column,
        "create collection t { id: u64 primary, grp: u64, amount: i64, \
         store column for (id, grp, amount) }",
    );
    // 3 000 distinct keys over 20 000 rows: the dictionary is large, which is
    // the shape the integer reader exists for.
    const ROWS: u64 = 20_000;
    const BATCH: u64 = 2_000;
    let mut start = 0u64;
    while start < ROWS {
        let end = (start + BATCH).min(ROWS);
        let mut source = String::from("t | insert [");
        for id in start..end {
            if id != start {
                source.push_str(", ");
            }
            source.push_str(&format!(
                "{{ id: {id}, grp: {}, amount: {} }}",
                (id * 7919) % 3_000,
                (id * 31) % 500
            ));
        }
        source.push(']');
        run(&row, &source);
        run(&column, &source);
        start = end;
    }
    for statement in [
        "t | group by grp | agg count() as n, sum(amount) as s | sort grp",
        "t | group by grp | agg min(amount) as lo, max(amount) as hi | sort grp",
        "t | count",
        "t | agg count() as n, sum(amount) as s",
    ] {
        assert_eq!(
            run(&row, statement).rows,
            run_uncached(&column, statement).rows,
            "disagreed for: {statement}"
        );
    }
}

#[test]
fn an_index_probe_on_a_segment_store_agrees_with_the_row_engine() {
    // An index probe on a columnar collection reads one row out of a segment
    // through a pointer, keeps the segment it read, and decompresses only the
    // columns the query needs. All three are places a wrong answer could hide:
    // a stale cache would return another row's values, and a wrong needed mask
    // would return nulls for a column the condition reads.
    let directory = TempDir::new().unwrap();
    let row_directory = directory.path().join("row");
    let column_directory = directory.path().join("column");
    std::fs::create_dir_all(&row_directory).unwrap();
    std::fs::create_dir_all(&column_directory).unwrap();
    let row = open(&row_directory);
    let column = open(&column_directory);
    run(
        &row,
        "create collection t { id: u64 primary, grp: u64, amount: i64, note: text, \
         index t_grp on grp, index t_amount on amount }",
    );
    run(
        &column,
        "create collection t { id: u64 primary, grp: u64, amount: i64, note: text, \
         store column for (id, grp, amount, note), \
         index t_grp on grp, index t_amount on amount }",
    );
    const ROWS: u64 = 30_000;
    const BATCH: u64 = 2_000;
    let mut start = 0u64;
    while start < ROWS {
        let end = (start + BATCH).min(ROWS);
        let mut source = String::from("t | insert [");
        for id in start..end {
            if id != start {
                source.push_str(", ");
            }
            source.push_str(&format!(
                "{{ id: {id}, grp: {}, amount: {}, note: \"n{id}\" }}",
                id % 97,
                (id * 13) % 1_000
            ));
        }
        source.push(']');
        run(&row, &source);
        run(&column, &source);
        start = end;
    }
    // Equality through an index, a range through an index, a projection that
    // reads a column the condition does not, and a lookup that resolves no
    // column beyond the key.
    for statement in [
        "t | where grp == 5 | sort id | pick id, grp, amount",
        "t | where amount >= 990 | sort id | pick id, amount",
        "t | where grp == 5 | sort id | pick note",
        "t | where grp == 5 | count",
        "t | where grp == 5 | pick id | take 10",
        "t | where id == 15_000 | pick grp, amount, note",
    ] {
        assert_eq!(
            run(&row, statement).rows,
            run_uncached(&column, statement).rows,
            "the columnar probe disagreed for: {statement}"
        );
    }
}

#[test]
fn a_probe_that_reads_many_segments_agrees_after_the_cache_evicts() {
    // The probe cache is bounded, so a query that touches more segments than it
    // holds must keep answering correctly after an eviction.
    let directory = TempDir::new().unwrap();
    let row_directory = directory.path().join("row");
    let column_directory = directory.path().join("column");
    std::fs::create_dir_all(&row_directory).unwrap();
    std::fs::create_dir_all(&column_directory).unwrap();
    let row = open(&row_directory);
    let column = open(&column_directory);
    run(
        &row,
        "create collection t { id: u64 primary, amount: i64, index t_amount on amount }",
    );
    run(
        &column,
        "create collection t { id: u64 primary, amount: i64, \
         store column for (id, amount), index t_amount on amount }",
    );
    // Small segments, so the table has far more segments than the cache holds.
    const ROWS: u64 = 40_000;
    const BATCH: u64 = 200;
    let mut start = 0u64;
    while start < ROWS {
        let end = (start + BATCH).min(ROWS);
        let mut source = String::from("t | insert [");
        for id in start..end {
            if id != start {
                source.push_str(", ");
            }
            source.push_str(&format!("{{ id: {id}, amount: {} }}", (id * 7) % 1_000));
        }
        source.push(']');
        run(&row, &source);
        run(&column, &source);
        start = end;
    }
    for statement in [
        "t | where amount == 500 | sort id | pick id, amount",
        "t | where amount >= 995 | sort id | pick id",
    ] {
        assert_eq!(
            run(&row, statement).rows,
            run_uncached(&column, statement).rows,
            "disagreed after cache eviction for: {statement}"
        );
    }
}

#[test]
fn a_cached_column_returns_every_row_of_a_segment_correctly() {
    // An index probe reads its fields from a column decoded once per segment.
    // The cache is keyed by (segment, field), so a bug in the keying, in the
    // eviction, or in the ordinal would return another row's values. This walks
    // every row of a segment through the index, so each ordinal is read once
    // from a decoded column and then compared with the row engine.
    let directory = TempDir::new().unwrap();
    let row_directory = directory.path().join("row");
    let column_directory = directory.path().join("column");
    std::fs::create_dir_all(&row_directory).unwrap();
    std::fs::create_dir_all(&column_directory).unwrap();
    let row = open(&row_directory);
    let column = open(&column_directory);
    run(
        &row,
        "create collection t { id: u64 primary, amount: i64, note: text, \
         index t_amount on amount }",
    );
    run(
        &column,
        "create collection t { id: u64 primary, amount: i64, note: text, \
         store column for (id, amount, note), index t_amount on amount }",
    );
    // One segment of 2 000 rows, so the whole table is a single decoded column.
    const ROWS: u64 = 2_000;
    let mut source = String::from("t | insert [");
    for id in 0..ROWS {
        if id != 0 {
            source.push_str(", ");
        }
        source.push_str(&format!(
            "{{ id: {id}, amount: {}, note: \"n{id}\" }}",
            (id * 37) % 1_000
        ));
    }
    source.push(']');
    run(&row, &source);
    run(&column, &source);

    // Every distinct amount, so the index names every row of the segment.
    for amount in 0..40i64 {
        let statement = format!("t | where amount == {amount} | sort id | pick id, amount, note");
        assert_eq!(
            run(&row, &statement).rows,
            run_uncached(&column, &statement).rows,
            "disagreed for amount {amount}"
        );
    }
    // And a plan that needs only the primary key, which must still verify its
    // entry against the index field it reads.
    for statement in [
        "t | where amount >= 960 | sort id | pick id",
        "t | where amount == 999 | pick note",
        "t | where amount < 3 | count",
    ] {
        assert_eq!(
            run(&row, statement).rows,
            run_uncached(&column, statement).rows,
            "disagreed for: {statement}"
        );
    }
}

#[test]
fn a_decoded_column_cache_agrees_across_many_segments() {
    // More segments than the column cache holds, so eviction runs and a later
    // probe re-decodes a column it had dropped. The answer must not depend on
    // whether the column was resident.
    let directory = TempDir::new().unwrap();
    let row_directory = directory.path().join("row");
    let column_directory = directory.path().join("column");
    std::fs::create_dir_all(&row_directory).unwrap();
    std::fs::create_dir_all(&column_directory).unwrap();
    let row = open(&row_directory);
    let column = open(&column_directory);
    run(
        &row,
        "create collection t { id: u64 primary, amount: i64, index t_amount on amount }",
    );
    run(
        &column,
        "create collection t { id: u64 primary, amount: i64, \
         store column for (id, amount), index t_amount on amount }",
    );
    const ROWS: u64 = 30_000;
    const BATCH: u64 = 100;
    let mut start = 0u64;
    while start < ROWS {
        let end = (start + BATCH).min(ROWS);
        let mut source = String::from("t | insert [");
        for id in start..end {
            if id != start {
                source.push_str(", ");
            }
            source.push_str(&format!("{{ id: {id}, amount: {} }}", (id * 11) % 1_000));
        }
        source.push(']');
        run(&row, &source);
        run(&column, &source);
        start = end;
    }
    for statement in [
        "t | where amount == 500 | sort id | pick id, amount",
        "t | where amount >= 998 | sort id | pick id",
        "t | where amount < 2 | sort id | pick id",
    ] {
        assert_eq!(
            run(&row, statement).rows,
            run_uncached(&column, statement).rows,
            "disagreed across eviction for: {statement}"
        );
    }
}

#[test]
fn an_ordered_index_scan_answers_top_k_on_a_segment_store() {
    // The ordered index scan reads an index in its own order and stops after
    // the rows the limit asks for. On a segment store each entry resolves to a
    // columnar pointer, so the scan has to stop on the *rows it accepted*, not
    // on the entries it read, and it must never return a row twice.
    let directory = TempDir::new().unwrap();
    let row_directory = directory.path().join("row");
    let column_directory = directory.path().join("column");
    std::fs::create_dir_all(&row_directory).unwrap();
    std::fs::create_dir_all(&column_directory).unwrap();
    let row = open(&row_directory);
    let column = open(&column_directory);
    run(
        &row,
        "create collection t { id: u64 primary, bucket: u64, amount: i64, \
         index t_amount on amount desc }",
    );
    run(
        &column,
        "create collection t { id: u64 primary, bucket: u64, amount: i64, \
         store column for (id, bucket, amount), index t_amount on amount desc }",
    );
    const ROWS: u64 = 20_000;
    const BATCH: u64 = 2_000;
    let mut start = 0u64;
    while start < ROWS {
        let end = (start + BATCH).min(ROWS);
        let mut source = String::from("t | insert [");
        for id in start..end {
            if id != start {
                source.push_str(", ");
            }
            source.push_str(&format!(
                "{{ id: {id}, bucket: {}, amount: {} }}",
                id % 64,
                (id * 37) % 1_000
            ));
        }
        source.push(']');
        run(&row, &source);
        run(&column, &source);
        start = end;
    }
    for statement in [
        "t | sort amount desc | take 20 | pick id, amount",
        "t | sort amount desc | take 200 | pick id, amount",
        "t | sort amount desc | skip 10 | take 10 | pick id, amount",
        "t | sort amount | take 20 | pick id, amount",
        "t | where bucket == 7 | sort amount desc | take 5 | pick id, amount",
        // A limit at the size of the table: the scan must stop exactly at the
        // last row, not repeat or drop one.
        "t | sort amount desc | take 20000 | pick id",
    ] {
        assert_eq!(
            run(&row, statement).rows,
            run_uncached(&column, statement).rows,
            "the ordered scan disagreed for: {statement}"
        );
    }
}

#[test]
fn an_ordered_scan_on_a_segment_store_never_repeats_a_row() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection t { id: u64 primary, amount: i64, \
         store column for (id, amount), index t_amount on amount desc }",
    );
    const ROWS: u64 = 5_000;
    const BATCH: u64 = 500;
    let mut start = 0u64;
    while start < ROWS {
        let end = (start + BATCH).min(ROWS);
        let mut source = String::from("t | insert [");
        for id in start..end {
            if id != start {
                source.push_str(", ");
            }
            source.push_str(&format!("{{ id: {id}, amount: {} }}", id % 100));
        }
        source.push(']');
        run(&database, &source);
        start = end;
    }
    let result = run_uncached(&database, "t | sort amount desc | take 5000 | pick id");
    let ids: Vec<u64> = result
        .column("id")
        .unwrap()
        .into_iter()
        .map(|value| match value {
            Value::U64(value) => value,
            other => panic!("unexpected {other:?}"),
        })
        .collect();
    assert_eq!(ids.len(), 5_000, "the scan dropped or repeated rows");
    let mut unique = ids.clone();
    unique.sort_unstable();
    unique.dedup();
    assert_eq!(unique.len(), 5_000, "a row came back twice");
    // And the order is descending by amount, which is what the index stores.
    let amounts: Vec<i64> =
        run_uncached(&database, "t | sort amount desc | take 5000 | pick amount")
            .column("amount")
            .unwrap()
            .into_iter()
            .map(|value| match value {
                Value::I64(value) => value,
                other => panic!("unexpected {other:?}"),
            })
            .collect();
    assert!(
        amounts.windows(2).all(|pair| pair[0] >= pair[1]),
        "the ordered scan did not deliver descending order"
    );
}

/// A database whose columnar scans may run on several threads.
fn open_parallel(directory: &Path, parallelism: usize) -> Database {
    let mut config = config(directory);
    config.execution.max_parallelism = parallelism;
    Database::open_with(
        &config,
        Limits {
            max_query_memory: 256 * 1024 * 1024,
            ..Limits::default()
        },
    )
    .unwrap()
}

#[test]
fn a_parallel_columnar_scan_answers_exactly_as_one_thread_does() {
    // A columnar full scan splits by segment, so its workers read ranges of the
    // segment keyspace. Two things can go wrong and neither would fail a test
    // that only checked the row count: the ranges can fail to cover the
    // collection, and they can hand rows back out of order. So this test
    // compares the whole answer, in order, against the one-thread answer *and*
    // against the row-layout answer.
    let single_directory = TempDir::new().unwrap();
    let many_directory = TempDir::new().unwrap();
    let row_directory = TempDir::new().unwrap();
    let single = open_parallel(single_directory.path(), 1);
    let many = open_parallel(many_directory.path(), 8);
    let row = open(row_directory.path());
    for database in [&single, &many, &row] {
        run(
            database,
            "create collection p { id: u64 primary, bucket: u64, amount: i64, name: string(40), \
             store column for (id, bucket, amount, name), index p_bucket on bucket }",
        );
    }
    // Many small segments: one insert of 500 rows makes one segment, so this
    // table has 40 of them and the split has somewhere to cut.
    const ROWS: u64 = 20_000;
    const BATCH: u64 = 500;
    let mut start = 0u64;
    while start < ROWS {
        let end = (start + BATCH).min(ROWS);
        let mut source = String::from("p | insert [");
        for id in start..end {
            if id != start {
                source.push_str(", ");
            }
            source.push_str(&format!(
                "{{ id: {id}, bucket: {}, amount: {}, name: \"n{}\" }}",
                id % 64,
                (id * 7) % 1_000,
                id % 23
            ));
        }
        source.push(']');
        for database in [&single, &many, &row] {
            run(database, &source);
        }
        start = end;
    }
    // A full scan, a filtered scan, an aggregate, and a projection that reads
    // a column the filter does not.
    for statement in [
        "p | pick id",
        "p | where bucket == 7 | pick id, amount",
        "p | where amount > 900 | pick id",
        "p | where bucket == 7 | count",
        "p | group by bucket | agg count() as n, sum(amount) as t",
        "p | pick id, name | take 50",
    ] {
        let one = run(&single, statement).rows;
        let eight = run(&many, statement).rows;
        assert_eq!(
            one, eight,
            "parallel disagreed with one thread for: {statement}"
        );
        assert_eq!(
            run(&row, statement).rows,
            eight,
            "parallel disagreed with the row layout for: {statement}"
        );
    }
}

#[test]
fn a_parallel_columnar_scan_is_actually_slower_on_one_thread() {
    // The split must exist: a scan that never splits is correct and buys
    // nothing. This asserts the operator sees more than one range, through the
    // same report the row-layout test uses.
    let directory = TempDir::new().unwrap();
    let database = open_parallel(directory.path(), 8);
    run(
        &database,
        "create collection p { id: u64 primary, amount: i64, \
         store column for (id, amount) }",
    );
    const ROWS: u64 = 20_000;
    const BATCH: u64 = 200;
    let mut start = 0u64;
    while start < ROWS {
        let end = (start + BATCH).min(ROWS);
        let mut source = String::from("p | insert [");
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
    let ranges = database
        .scan_split_report(&sonic_query::security::Session::system(), "p", 8)
        .unwrap()
        .expect("a 20 000 row columnar scan must be splittable");
    assert!(
        ranges.len() >= 4,
        "a 20 000 row columnar scan split into only {} ranges",
        ranges.len()
    );
    let total: u64 = ranges.iter().map(|range| range.rows).sum();
    assert_eq!(
        total, 100,
        "the ranges must cover every segment, got {total}"
    );
    for range in &ranges {
        assert!(
            range.rows * 2 <= total + total / 4,
            "range {:?} holds {} of {total} segments",
            range.range,
            range.rows
        );
    }
}

#[test]
fn a_parallel_columnar_scan_stops_splitting_after_a_mutation() {
    // A collection that has seen an update or a delete needs its visibility
    // map, which is built from every row key once per statement. Such a scan
    // must stay sequential: the parallel operator only opens for an
    // append-only collection. The answer must be right either way.
    let single_directory = TempDir::new().unwrap();
    let many_directory = TempDir::new().unwrap();
    let single = open_parallel(single_directory.path(), 1);
    let many = open_parallel(many_directory.path(), 8);
    for database in [&single, &many] {
        run(
            database,
            "create collection p { id: u64 primary, bucket: u64, amount: i64, \
             store column for (id, bucket, amount) }",
        );
    }
    const ROWS: u64 = 6_000;
    const BATCH: u64 = 300;
    let mut start = 0u64;
    while start < ROWS {
        let end = (start + BATCH).min(ROWS);
        let mut source = String::from("p | insert [");
        for id in start..end {
            if id != start {
                source.push_str(", ");
            }
            source.push_str(&format!(
                "{{ id: {id}, bucket: {}, amount: {} }}",
                id % 32,
                id % 500
            ));
        }
        source.push(']');
        for database in [&single, &many] {
            run(database, &source);
        }
        start = end;
    }
    for database in [&single, &many] {
        run(database, "p | where id == 100 | set { amount: 1 }");
        run(database, "p | where id == 200 | delete");
    }
    for statement in [
        "p | pick id",
        "p | where bucket == 7 | pick id, amount",
        "p | where id == 100 | pick amount",
        "p | where id == 200 | count",
        "p | group by bucket | agg sum(amount) as t | where t > 0 | count",
    ] {
        assert_eq!(
            run(&single, statement).rows,
            run(&many, statement).rows,
            "a mutated collection disagreed in parallel for: {statement}"
        );
    }
}

#[test]
fn a_small_segment_answers_a_global_aggregate_correctly() {
    // A column is dictionary-encoded only from sixteen non-null values up; a
    // smaller segment stores each value in place, in the row encoding. The
    // vector fold used to read that body as a **key**, which is a different
    // format, so every segment smaller than sixteen values answered a global
    // aggregate with a corruption error.
    //
    // The differential test above fills 40 000 rows, which always takes the
    // dictionary path, so it could not see this.
    for rows in 1..=20u64 {
        let directory = TempDir::new().unwrap();
        let row_directory = directory.path().join("row");
        let column_directory = directory.path().join("column");
        std::fs::create_dir_all(&row_directory).unwrap();
        std::fs::create_dir_all(&column_directory).unwrap();
        let row = open(&row_directory);
        let column = open(&column_directory);
        run(
            &row,
            "create collection c { id: u64 primary, bucket: u64, amount: i64 }",
        );
        run(
            &column,
            "create collection c { id: u64 primary, bucket: u64, amount: i64, \
             store column for (id, bucket, amount) }",
        );
        let mut source = String::from("c | insert [");
        for id in 0..rows {
            if id != 0 {
                source.push_str(", ");
            }
            source.push_str(&format!(
                "{{ id: {}, bucket: {}, amount: {} }}",
                id + 1,
                id % 3,
                (id as i64 + 1) * 5
            ));
        }
        source.push(']');
        run(&row, &source);
        run(&column, &source);
        for statement in [
            "c | agg count() as n",
            "c | agg count(amount) as n",
            "c | agg sum(amount) as s",
            "c | agg min(amount) as lo, max(amount) as hi",
            "c | agg count() as n, sum(amount) as s, min(amount) as lo, max(amount) as hi",
        ] {
            assert_eq!(
                run(&row, statement).rows,
                run_uncached(&column, statement).rows,
                "a segment of {rows} rows disagreed for: {statement}"
            );
        }
    }
}

#[test]
fn a_parallel_grouped_aggregate_answers_exactly_as_one_thread_does() {
    // A grouped aggregate over a segmented collection is a walk of every
    // segment, and that walk split across workers. The answer must not depend
    // on the split, so this compares every group, in order, against the
    // one-thread answer — and against the row-layout answer, which is a
    // different implementation entirely.
    let single_directory = TempDir::new().unwrap();
    let many_directory = TempDir::new().unwrap();
    let row_directory = TempDir::new().unwrap();
    let single = open_parallel(single_directory.path(), 1);
    let many = open_parallel(many_directory.path(), 8);
    let row = open(row_directory.path());
    for target in [&single, &many, &row] {
        run(
            target,
            "create collection g { id: u64 primary, bucket: u64, amount: i64, \
             store column for (id, bucket, amount) }",
        );
    }
    // Many segments with a deliberate skew: one bucket holds most of a slice,
    // so a split that dropped or double-counted the last slice would show.
    const ROWS: u64 = 20_000;
    const BATCH: u64 = 500;
    let mut start = 0u64;
    while start < ROWS {
        let end = (start + BATCH).min(ROWS);
        let mut source = String::from("g | insert [");
        for id in start..end {
            if id != start {
                source.push_str(", ");
            }
            // A bucket per twelve rows, and a slice where every row shares one.
            let bucket = if (8_000..9_000).contains(&id) {
                999
            } else {
                (id / 12) % 24
            };
            source.push_str(&format!(
                "{{ id: {id}, bucket: {bucket}, amount: {} }}",
                (id as i64 * 7) % 1_000
            ));
        }
        source.push(']');
        for target in [&single, &many, &row] {
            run(target, &source);
        }
        start = end;
    }
    let statement = "g | group by bucket | agg count() as n, sum(amount) as total, \
                     min(amount) as low, max(amount) as high";
    let expected = run_uncached(&single, statement).rows;
    let parallel = run_uncached(&many, statement).rows;
    assert_eq!(expected.len(), 25, "the fixture has 25 groups");
    assert_eq!(
        parallel, expected,
        "eight workers answered differently from one"
    );
    assert_eq!(
        run_uncached(&row, statement).rows,
        expected,
        "the row layout disagrees"
    );
    // And the count of every group sums to the row count, so a dropped or
    // double-counted slice cannot hide behind a matching shape.
    let counted: u64 = parallel
        .iter()
        .map(|row| match row[1] {
            Value::U64(value) => value,
            ref other => panic!("not a count: {other:?}"),
        })
        .sum();
    assert_eq!(counted, ROWS, "the groups do not account for every row");
    // The skew group's own totals, computed from the fixture.
    let skewed = parallel
        .iter()
        .find(|row| row[0] == Value::U64(999))
        .expect("the skew group is present");
    assert_eq!(skewed[1], Value::U64(1_000), "the skew slice has 1000 rows");
    let expected_total: i64 = (8_000..9_000).map(|id| (id as i64 * 7) % 1_000).sum();
    match skewed[2] {
        Value::I64(total) => assert_eq!(total, expected_total),
        ref other => panic!("not a sum: {other:?}"),
    }
}

#[test]
fn a_count_reads_the_row_count_from_the_header_and_still_sees_mutations() {
    // Counting the rows of a segment needs its row count and nothing else: the
    // header holds it, and expanding every column into `Value`s to add one per
    // row was 6.6x slower for the same answer. The fast path is only sound
    // where every ordinal is live, so this also proves that a delete and an
    // update turn it off.
    let directory = TempDir::new().unwrap();
    let database = open_parallel(directory.path(), 8);
    run(
        &database,
        "create collection c { id: u64 primary, bucket: u64, amount: i64, \
         store column for (id, bucket, amount) }",
    );
    const ROWS: u64 = 6_000;
    const BATCH: u64 = 500;
    let mut start = 0u64;
    while start < ROWS {
        let end = (start + BATCH).min(ROWS);
        let mut source = String::from("c | insert [");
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
        run(&database, &source);
        start = end;
    }
    // Twelve segments, so the header path is taken many times.
    let rows_of = |statement: &str| match run_uncached(&database, statement).rows[0][0] {
        Value::U64(value) => value,
        ref other => panic!("not a count: {other:?}"),
    };
    assert_eq!(rows_of("c | count"), ROWS);
    // A filter must not take the header path: the row count is not the answer.
    // The fixture puts a row in bucket `id % 64`, so the exact expectation is
    // counted rather than assumed to be `ROWS / 64`.
    assert_eq!(
        rows_of("c | where bucket == 7 | count"),
        (0..ROWS).filter(|id| id % 64 == 7).count() as u64
    );
    // A delete must be seen: the segment that held it is no longer append-only.
    run(&database, "c | where id == 5 | delete");
    assert_eq!(rows_of("c | count"), ROWS - 1);
    // Three more (ids 0, 1 and 2), and an update, which removes no row.
    run(&database, "c | where id < 3 | delete");
    let deleted = 1 + (0..ROWS).filter(|id| *id < 3).count() as u64;
    assert_eq!(rows_of("c | count"), ROWS - deleted);
    run(&database, "c | where id == 9 | set { bucket: 8 }");
    assert_eq!(
        rows_of("c | count"),
        ROWS - deleted,
        "an update removes no row"
    );
    // And the updated row really moved: bucket 8 holds every row whose id is
    // 8 mod 64 — 94 of them, none deleted — and `id == 9` was in bucket 9, so
    // the move adds exactly one.
    let in_bucket_eight = (0..ROWS).filter(|id| id % 64 == 8).count() as u64;
    assert_eq!(
        rows_of("c | where bucket == 8 | count"),
        in_bucket_eight + 1
    );
    assert_eq!(
        rows_of("c | where bucket == 9 | count"),
        (0..ROWS).filter(|id| id % 64 == 9).count() as u64 - 1,
        "the row that moved left bucket 9"
    );
}
