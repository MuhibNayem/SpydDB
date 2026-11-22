//! Approximate aggregates: `approx_count_distinct` and `approx_percentile`.
//!
//! Every test compares an estimate with the exact answer over a deterministic
//! data set, and checks the error that the aggregate documents rather than a
//! particular number: the sketches are fixed functions of their input, so the
//! answers are stable, but the tests state the bound that a user is promised.
//!
//! The documented bounds, which the tests below restate:
//!
//! - `approx_count_distinct` has a standard relative error of 1.63%, so a
//!   count of a thousand values is expected within 5% (three standard
//!   deviations), and a handful of values is within one or two.
//! - `approx_percentile` returns a value whose rank is within
//!   `max(1, 2 * rows / 200)` ranks of the requested one — at most 1% of the
//!   input — and is exact for the fractions `0` and `1`.

use std::path::Path;

use sonic_core::config::{SonicConfig, WalDurability};
use sonic_core::types::datum::Value;
use sonic_query::{Database, Limits, QueryResult};
use tempfile::TempDir;

/// The relative error that an approximate distinct count is expected within:
/// three standard deviations of the 1.63% of a 4096-register sketch.
const DISTINCT_ERROR: f64 = 0.05;

/// Check an approximate count against the exact one: within three standard
/// deviations of the sketch, or within two values when the count is so small
/// that a single value is already more than that.
fn assert_within_distinct_error(exact: u64, estimate: u64) {
    let tolerance = ((exact as f64) * DISTINCT_ERROR).max(2.0);
    let error = (estimate as f64 - exact as f64).abs();
    assert!(
        error <= tolerance,
        "{exact} distinct values were estimated as {estimate}"
    );
}

/// How many ranks a percentile of `rows` values may be off by: at most 1%.
fn percentile_bound(rows: u64) -> u64 {
    (2 * rows / 200).max(1)
}

fn config(directory: &Path) -> SonicConfig {
    let mut config = SonicConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    config.wal.durability = WalDurability::Async;
    config
}

fn open(directory: &Path) -> Database {
    Database::open(&config(directory)).unwrap()
}

fn open_within(directory: &Path, memory: usize) -> Database {
    Database::open_with(
        &config(directory),
        Limits {
            max_query_memory: memory,
            ..Limits::default()
        },
    )
    .unwrap()
}

fn run(database: &Database, source: &str) -> QueryResult {
    database
        .execute(source)
        .unwrap_or_else(|error| panic!("{source}: {error}"))
}

fn u64_of(value: &Value) -> u64 {
    match value {
        Value::U64(value) => *value,
        value => panic!("not a count: {value:?}"),
    }
}

fn f64_of(value: &Value) -> f64 {
    match value {
        Value::F64(value) => *value,
        value => panic!("not a percentile: {value:?}"),
    }
}

/// A number as a float, whatever its exact type.
fn number_of(value: &Value) -> f64 {
    match value {
        Value::U64(value) => *value as f64,
        Value::I64(value) => *value as f64,
        Value::F64(value) => *value,
        value => panic!("not a number: {value:?}"),
    }
}

/// The values `1..=count` in an order that is not the order of their rank, so
/// that a digest cannot pass by reading sorted input.
fn shuffled(count: u64) -> Vec<u64> {
    let mut values: Vec<u64> = (1..=count).collect();
    let mut state = 0x2545_f491_4f6c_dd1du64;
    for index in (1..values.len()).rev() {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        let swap = (state % (index as u64 + 1)) as usize;
        values.swap(index, swap);
    }
    values
}

/// Insert rows in chunks, so that no one statement comes near the token limit
/// of the lexer.
fn insert_rows(database: &Database, collection: &str, rows: &[(u64, u64, i64)]) {
    for chunk in rows.chunks(500) {
        let mut source = format!("{collection} | insert [");
        for (position, (id, grp, value)) in chunk.iter().enumerate() {
            if position > 0 {
                source.push(',');
            }
            source.push_str(&format!("{{ id: {id}, grp: {grp}, value: {value} }}"));
        }
        source.push(']');
        run(database, &source);
    }
}

fn create(database: &Database, collection: &str, columnar: bool) {
    let store = if columnar {
        ", store column for (id, grp, value)"
    } else {
        ""
    };
    run(
        database,
        &format!(
            "create collection {collection} {{ id: u64 primary, grp: u64, value: i64{store} }}"
        ),
    );
}

#[test]
fn an_approximate_distinct_count_agrees_with_the_exact_count() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    create(&database, "counted", false);
    // Forty groups of fifty rows, with a thousand distinct values overall and
    // twenty-five of them in every group.
    let rows: Vec<(u64, u64, i64)> = (0..2_000u64)
        .map(|id| (id + 1, id % 40, ((id * 7) % 1_000) as i64))
        .collect();
    insert_rows(&database, "counted", &rows);

    let result = run(
        &database,
        "counted | agg count(distinct value) as exact, approx_count_distinct(value) as sketch",
    );
    let exact = u64_of(&result.rows[0][0]);
    let estimate = u64_of(&result.rows[0][1]);
    assert_eq!(exact, 1_000, "the data set holds a thousand values");
    assert_within_distinct_error(exact, estimate);

    // Grouped, every group has a sketch of its own, and a value that repeats
    // inside a group still counts once.
    let grouped = run(
        &database,
        "counted | group by grp | agg count(distinct value) as exact, \
         approx_count_distinct(value) as sketch | sort grp",
    );
    assert_eq!(grouped.rows.len(), 40);
    for row in &grouped.rows {
        let exact = u64_of(&row[1]);
        let estimate = u64_of(&row[2]);
        assert_eq!(exact, 25);
        assert_within_distinct_error(exact, estimate);
    }
}

#[test]
fn an_approximate_distinct_count_answers_the_same_from_the_row_and_columnar_paths() {
    let row_directory = TempDir::new().unwrap();
    let column_directory = TempDir::new().unwrap();
    let row_store = open(row_directory.path());
    let column_store = open(column_directory.path());
    create(&row_store, "paths", false);
    create(&column_store, "paths", true);
    let rows: Vec<(u64, u64, i64)> = (0..1_000u64)
        .map(|id| (id + 1, id % 8, ((id * 13) % 500) as i64))
        .collect();
    insert_rows(&row_store, "paths", &rows);
    insert_rows(&column_store, "paths", &rows);

    let statement = "paths | agg count(distinct value) as exact, \
         approx_count_distinct(value) as sketch, approx_percentile(value, 0.5) as median";
    let from_rows = run(&row_store, statement).rows;
    let from_columns = run(&column_store, statement).rows;
    // The sketch is a function of the set of values, not of the order in which
    // they arrive, so the two paths agree on the count exactly.
    assert_eq!(from_rows[0][1], from_columns[0][1]);
    assert_eq!(u64_of(&from_rows[0][0]), 500);
    // The digest folds its centroids in the order of the values that it sees,
    // so the two paths may differ, but not by more than the documented bound.
    let bound = percentile_bound(1_000) as f64;
    let left = f64_of(&from_rows[0][2]);
    let right = f64_of(&from_columns[0][2]);
    assert!(
        (left - 250.5).abs() <= bound && (right - 250.5).abs() <= bound,
        "the medians were {left} and {right}, and the exact one is 250.5"
    );
}

#[test]
fn an_approximate_percentile_stays_within_its_documented_rank_error() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    create(&database, "numbers", false);
    let count = 5_000u64;
    let rows: Vec<(u64, u64, i64)> = shuffled(count)
        .into_iter()
        .enumerate()
        .map(|(position, value)| (position as u64 + 1, 0, value as i64))
        .collect();
    insert_rows(&database, "numbers", &rows);

    let bound = percentile_bound(count);
    // The values are `1..=count` once each, so the value at a rank is the rank.
    for (fraction, target) in [
        ("0.1", 500u64),
        ("0.25", 1_250),
        ("0.5", 2_500),
        ("0.9", 4_500),
        ("0.99", 4_950),
    ] {
        let result = run(
            &database,
            &format!("numbers | agg approx_percentile(value, {fraction}) as p"),
        );
        let estimate = f64_of(&result.rows[0][0]);
        assert!(
            (estimate - target as f64).abs() <= bound as f64,
            "the {fraction} percentile was {estimate}, and the rank is {target} ± {bound}"
        );
    }

    // The ends of the order are exact, and they agree with `min` and `max`.
    let ends = run(
        &database,
        "numbers | agg approx_percentile(value, 0) as low, approx_percentile(value, 1) as high, \
         min(value) as exact_low, max(value) as exact_high",
    );
    assert_eq!(f64_of(&ends.rows[0][0]), number_of(&ends.rows[0][2]));
    assert_eq!(f64_of(&ends.rows[0][1]), number_of(&ends.rows[0][3]));
    assert_eq!(f64_of(&ends.rows[0][0]), 1.0);
    assert_eq!(f64_of(&ends.rows[0][1]), count as f64);
}

#[test]
fn an_approximate_percentile_is_exact_while_the_input_is_small() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    create(&database, "small", false);
    let rows: Vec<(u64, u64, i64)> = shuffled(100)
        .into_iter()
        .enumerate()
        .map(|(position, value)| (position as u64 + 1, 0, value as i64))
        .collect();
    insert_rows(&database, "small", &rows);
    for (fraction, expected) in [("0.25", 25.0), ("0.5", 50.0), ("0.99", 99.0)] {
        let result = run(
            &database,
            &format!("small | agg approx_percentile(value, {fraction}) as p"),
        );
        assert_eq!(f64_of(&result.rows[0][0]), expected, "{fraction}");
    }
}

#[test]
fn approximate_aggregates_skip_null_and_hold_an_empty_input() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    create(&database, "nullable", false);
    run(
        &database,
        "nullable | insert [
            { id: 1, grp: 0, value: 10 },
            { id: 2, grp: 0, value: null },
            { id: 3, grp: 0, value: 20 },
            { id: 4, grp: 0, value: 30 }
        ]",
    );
    // A null is not a value: it is not counted and it has no rank.
    let with_nulls = run(
        &database,
        "nullable | agg approx_count_distinct(value) as distinct_values, \
         approx_percentile(value, 0.5) as median",
    );
    assert_eq!(with_nulls.rows, vec![vec![Value::U64(3), Value::F64(20.0)]]);

    // A collection with no rows at all: no distinct value, and no rank to
    // report, exactly as `count(distinct ...)` and `min` answer.
    create(&database, "empty", false);
    let empty = run(
        &database,
        "empty | agg approx_count_distinct(value) as distinct_values, \
         approx_percentile(value, 0.5) as median",
    );
    assert_eq!(empty.rows, vec![vec![Value::U64(0), Value::Null]]);

    // Every row null is the same as no row at all.
    run(&database, "empty | insert { id: 1, grp: 0, value: null }");
    let nulls = run(
        &database,
        "empty | agg approx_count_distinct(value) as distinct_values, \
         approx_percentile(value, 0.5) as median",
    );
    assert_eq!(nulls.rows, vec![vec![Value::U64(0), Value::Null]]);

    // A group with no value of its own still reports a count and no rank.
    run(
        &database,
        "nullable | insert { id: 5, grp: 1, value: null }",
    );
    let grouped = run(
        &database,
        "nullable | group by grp | agg approx_count_distinct(value) as d, \
         approx_percentile(value, 0.5) as p | sort grp",
    );
    assert_eq!(
        grouped.rows,
        vec![
            vec![Value::U64(0), Value::U64(3), Value::F64(20.0)],
            vec![Value::U64(1), Value::U64(0), Value::Null],
        ]
    );
}

#[test]
fn approximate_aggregates_merge_across_a_spill() {
    let directory = TempDir::new().unwrap();
    // The budget holds a handful of groups: an approximate distinct count
    // keeps 4 KiB of registers for a group, and an approximate percentile
    // keeps about 6.4 KiB of centroids and buffer, so sixty groups cannot fit
    // and the grouping has to spill them.
    let database = open_within(directory.path(), 32 * 1024);
    create(&database, "spilled", false);
    let rows: Vec<(u64, u64, i64)> = (0..1_200u64)
        .map(|id| (id + 1, id % 60, ((id * 11) % 400) as i64))
        .collect();
    insert_rows(&database, "spilled", &rows);

    // The median of the twenty values of every group, computed exactly from
    // the same rows: the values of a group are `(id * 11) % 400` for the ids
    // that share its remainder.
    let mut values: Vec<Vec<i64>> = vec![Vec::new(); 60];
    for (id, grp, value) in &rows {
        assert_eq!(*grp, (id - 1) % 60);
        values[*grp as usize].push(*value);
    }
    let medians: Vec<f64> = values
        .iter_mut()
        .map(|values| {
            values.sort_unstable();
            let rank = (0.5 * (values.len() - 1) as f64).floor() as usize;
            values[rank] as f64
        })
        .collect();

    let grouped = run(
        &database,
        "spilled | group by grp | agg count(distinct value) as exact, \
         approx_count_distinct(value) as sketch, approx_percentile(value, 0.5) as median \
         | sort grp",
    );
    assert_eq!(grouped.rows.len(), 60);
    for (group, row) in grouped.rows.iter().enumerate() {
        let exact = u64_of(&row[1]);
        let estimate = u64_of(&row[2]);
        assert_within_distinct_error(exact, estimate);
        // Twenty values leave every centroid at weight one, so the median is
        // the value at that rank rather than a mean of neighbours.
        assert_eq!(
            f64_of(&row[3]),
            medians[group],
            "the median of group {group}"
        );
    }

    // The same statement over a budget that holds every group gives the same
    // estimate for the distinct count, because merging sketches is exact.
    let roomy_directory = TempDir::new().unwrap();
    let roomy = open(roomy_directory.path());
    create(&roomy, "spilled", false);
    insert_rows(&roomy, "spilled", &rows);
    let unspilled = run(
        &roomy,
        "spilled | group by grp | agg approx_count_distinct(value) as sketch | sort grp",
    );
    let spilled_sketches: Vec<&Value> = grouped.rows.iter().map(|row| &row[2]).collect();
    let unspilled_sketches: Vec<&Value> = unspilled.rows.iter().map(|row| &row[1]).collect();
    assert_eq!(spilled_sketches, unspilled_sketches);
}

#[test]
fn the_analyzer_refuses_what_an_approximate_aggregate_cannot_mean() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    create(&database, "refused", false);
    run(&database, "refused | insert { id: 1, grp: 0, value: 1 }");

    for (source, expected) in [
        (
            "refused | agg approx_count_distinct() as d",
            "`approx_count_distinct` takes one value",
        ),
        (
            "refused | agg approx_count_distinct(*) as d",
            "`approx_count_distinct(*)` means nothing",
        ),
        (
            "refused | agg approx_count_distinct(distinct value) as d",
            "keeps one value of each already",
        ),
        (
            "refused | agg approx_percentile(value) as p",
            "takes a value and a fraction",
        ),
        (
            "refused | agg approx_percentile(value, 1.5) as p",
            "the fraction is a number between 0 and 1",
        ),
        (
            "refused | agg approx_percentile(value, 0.5, 1) as p",
            "takes a value and a fraction",
        ),
        (
            "refused | agg approx_percentile(value, grp) as p",
            "the fraction is a number between 0 and 1, written in place",
        ),
        (
            "refused | where approx_count_distinct(value) > 0",
            "it belongs in `agg`",
        ),
        (
            "refused | agg sum(approx_count_distinct(value)) as d",
            "an aggregate cannot hold another aggregate",
        ),
        (
            "refused | window approx_percentile(value, 0.5) over () as p",
            "there is no window function `approx_percentile`",
        ),
    ] {
        let message = database.execute(source).unwrap_err().to_string();
        assert!(
            message.contains(expected),
            "{source} was refused with the wrong message: {message}"
        );
    }

    // A percentile of a value with no order is refused, like `min` of it.
    run(
        &database,
        "create collection labelled { id: u64 primary, label: text }",
    );
    let message = database
        .execute("labelled | agg approx_percentile(label, 0.5) as p")
        .unwrap_err()
        .to_string();
    assert!(
        message.contains("`approx_percentile` reads numbers"),
        "{message}"
    );
}
