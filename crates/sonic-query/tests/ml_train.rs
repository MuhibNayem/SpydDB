//! `ml_train` as an aggregate: a model fitted to the rows of a relation.
//!
//! The point of this aggregate is that the model is fitted to the rows the
//! statement reads, so a grouping trains one per group. These tests require it
//! to learn a relationship that is really in the data, and to refuse a shape it
//! cannot fit.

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

fn run(database: &Database, statement: &str) -> sonic_query::QueryResult {
    database
        .execute(statement)
        .unwrap_or_else(|error| panic!("{error}\nin: {statement}"))
}

/// Insert rows whose vector is `[target, feature]` and whose `grp` is the
/// group, so a grouping trains one model per group.
fn fixture(database: &Database, rows: u64) {
    run(
        database,
        "create collection t { id: u64 primary, grp: u64, features: vector(2) }",
    );
    const BATCH: u64 = 2_000;
    let mut start = 0u64;
    while start < rows {
        let end = (start + BATCH).min(rows);
        let mut source = String::from("t | insert [");
        for id in start..end {
            if id != start {
                source.push_str(", ");
            }
            // Within a group the target is exactly twice the feature, so a fit
            // has a relationship to find.
            let feature = (id % 50) as f64;
            let target = 2.0 * feature + 1.0;
            source.push_str(&format!(
                "{{ id: {id}, grp: {}, features: [{target}, {feature}] }}",
                id % 3
            ));
        }
        source.push(']');
        run(database, &source);
        start = end;
    }
}

#[test]
fn a_grouping_trains_one_model_per_group() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    fixture(&database, 6_000);
    let result = run(
        &database,
        "t | group by grp | agg ml_train(features) as model | sort grp",
    );
    assert_eq!(result.rows.len(), 3, "one model per group");
    for row in &result.rows {
        let Value::Text(text) = &row[1] else {
            panic!("a fitted model is text, and this is {:?}", row[1]);
        };
        let model = sonic_query::ml::Model::parse(text).expect("the model parses");
        // The rows were made with `target = 2 * feature + 1`, so a fit that
        // learned anything recovers that slope and intercept.
        let sonic_query::ml::Model::Linear { weights, bias } = &model else {
            panic!("a regression fit is a linear model");
        };
        assert_eq!(weights.len(), 1, "one feature");
        assert!(
            (weights[0] - 2.0).abs() < 0.1,
            "the fit learned slope {}",
            weights[0]
        );
        assert!((bias - 1.0).abs() < 0.1, "the fit learned bias {bias}");
    }
}

#[test]
fn a_global_ml_train_fits_every_row() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    fixture(&database, 4_000);
    let result = run(&database, "t | agg ml_train(features) as model");
    assert_eq!(result.rows.len(), 1);
    let Value::Text(text) = &result.rows[0][0] else {
        panic!("a fitted model is text");
    };
    let model = sonic_query::ml::Model::parse(text).expect("the model parses");
    let sonic_query::ml::Model::Linear { weights, bias } = &model else {
        panic!("a regression fit is a linear model");
    };
    assert!((weights[0] - 2.0).abs() < 0.1, "slope {}", weights[0]);
    assert!((bias - 1.0).abs() < 0.1, "bias {bias}");
}

#[test]
fn ml_train_refuses_a_field_it_cannot_fit() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection t { id: u64 primary, amount: i64 }",
    );
    run(&database, "t | insert { id: 1, amount: 5 }");
    // A scalar is not a vector: the fit needs features, and guessing at them
    // would answer a model that means nothing.
    let error = database
        .execute("t | agg ml_train(amount) as model")
        .unwrap_err()
        .to_string();
    assert!(error.contains("vector"), "{error}");
}

#[test]
fn a_statement_names_a_nearest_neighbours_fit() {
    // `ml_train(field, k)` names the third target: it fits no weights, it
    // remembers the rows. The syntax is what makes that target reachable from a
    // statement rather than only from the library.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    fixture(&database, 3_000);
    let result = run(
        &database,
        "t | group by grp | agg ml_train(features, 3) as model | sort grp",
    );
    assert_eq!(result.rows.len(), 3, "one model per group");
    for row in &result.rows {
        let Value::Text(text) = &row[1] else {
            panic!("a fitted model is text, and this is {:?}", row[1]);
        };
        let model = sonic_query::ml::Model::parse(text).expect("the model parses");
        let sonic_query::ml::Model::NearestNeighbours { k, rows } = &model else {
            panic!("naming a k fits a nearest-neighbours model");
        };
        assert_eq!(*k, 3, "the model reads the k the statement named");
        assert!(!rows.is_empty(), "the model remembered rows");
        // A vector of `[target, feature]` gives a model **one** feature, and
        // the rows were made with `target = 2 * feature + 1`, so a memorised
        // answer reads that back where a row of the fixture sits.
        assert_eq!(model.dimensions(), Some(1));
        let answer = model.score(&[7.0]).unwrap();
        assert!(
            (answer - 15.0).abs() < 1.0,
            "the memorised answer at feature 7 was {answer}"
        );
        // The model must still be usable by the classifier the engine ships.
        assert!(model.classify(&[7.0]).is_ok());
    }
}

#[test]
fn ml_train_refuses_a_row_count_it_cannot_read() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    fixture(&database, 200);
    for statement in [
        // Zero rows is not a model.
        "t | agg ml_train(features, 0) as model",
        // A count that is not a whole number written in place.
        "t | agg ml_train(features, 1.5) as model",
        // More rows than the model may remember reading.
        "t | agg ml_train(features, 100000) as model",
    ] {
        let error = database
            .execute(statement)
            .expect_err(&format!("`{statement}` must be refused"));
        let message = error.to_string();
        assert!(
            message.contains("nearest-neighbours") || message.contains("whole number"),
            "the refusal for `{statement}` was: {message}"
        );
    }
}
