//! The cost-based access-path choice, against a real store.
//!
//! A plan is chosen by arithmetic over the segment statistics the writer put
//! beside the data, so the test has to produce real segments with real bounds
//! and then read the chosen plan back out of `explain`. Each test writes its
//! rows in ten separate statements, which is what makes ten segments: one
//! statement becomes one segment, and ten segments with different ranges are
//! what a cost estimate has to reason about.

use sonic_core::config::SonicConfig;
use sonic_core::types::datum::Value;
use sonic_query::{Database, QueryResult};
use tempfile::TempDir;

fn open(directory: &std::path::Path) -> Database {
    let mut config = SonicConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    Database::open(&config).unwrap()
}

fn run(database: &Database, source: &str) -> QueryResult {
    database
        .execute(source)
        .unwrap_or_else(|error| panic!("{error}\nin: {source}"))
}

/// The plan of `source`, as one string.
fn plan(database: &Database, source: &str) -> String {
    run(database, &format!("explain {source}"))
        .rows
        .iter()
        .filter_map(|row| match row.first() {
            Some(Value::Text(text)) => Some(text.to_string()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// Ten segments of a hundred rows, in `bucket` order: segment `n` holds
/// `100n .. 100n + 99`.
fn seeded() -> (TempDir, Database) {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection costed { \
            id: u64 primary, \
            bucket: u64, \
            store column for (id, bucket) \
        }",
    );
    run(&database, "create index by_bucket on costed (bucket)");
    for segment in 0..10u64 {
        let rows = (0..100u64)
            .map(|row| {
                let value = segment * 100 + row;
                format!("{{ id: {value}, bucket: {value} }}")
            })
            .collect::<Vec<_>>()
            .join(", ");
        run(&database, &format!("costed | insert [{rows}]"));
    }
    (directory, database)
}

#[test]
fn a_range_that_covers_most_of_the_collection_is_served_by_a_scan() {
    let (_directory, database) = seeded();
    let plan = plan(&database, "costed | where bucket >= 0 | pick id");
    assert!(
        plan.contains("scan costed by every row"),
        "a range over every segment is a scan:\n{plan}"
    );
    // The estimate is printed, so the decision can be read rather than guessed.
    assert!(plan.contains("estimate:"), "{plan}");
    assert!(plan.contains("of 1000 rows"), "{plan}");
}

#[test]
fn a_range_that_covers_one_segment_is_served_by_the_index() {
    let (_directory, database) = seeded();
    // Nine hundred and ninety-five is five rows at the very top of the last
    // segment. The shape of the statement — a range over an indexed column of
    // a column store — is the same as the test above, and the shape-based rule
    // read it as a scan. Only the bounds say otherwise.
    let plan = plan(&database, "costed | where bucket >= 995 | pick id");
    assert!(
        plan.contains("by index by_bucket"),
        "five rows of a thousand is a lookup:\n{plan}"
    );
}

#[test]
fn a_point_lookup_is_served_by_the_primary_key() {
    let (_directory, database) = seeded();
    let plan = plan(&database, "costed | where id == 500 | pick bucket");
    assert!(
        plan.contains("by primary key"),
        "one row is a key probe:\n{plan}"
    );
    let result = run(&database, "costed | where id == 500 | pick bucket");
    assert_eq!(result.rows, vec![vec![Value::U64(500)]]);
}

#[test]
fn the_estimate_names_its_sampling_when_it_could_not_read_every_segment() {
    // More segments than the estimate reads in one plan: the line has to say
    // so, because an estimate from a sample is a different claim from one from
    // the whole collection.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection sampled { \
            id: u64 primary, \
            bucket: u64, \
            store column for (id, bucket) \
        }",
    );
    // One statement per segment, past the reader's limit.
    let segments = sonic_query::cost::MAX_SEGMENTS_READ + 10;
    for segment in 0..segments as u64 {
        let rows = (0..4u64)
            .map(|row| {
                let value = segment * 4 + row;
                format!("{{ id: {value}, bucket: {value} }}")
            })
            .collect::<Vec<_>>()
            .join(", ");
        run(&database, &format!("sampled | insert [{rows}]"));
    }
    let plan = plan(&database, "sampled | where bucket >= 0 | pick id");
    assert!(
        plan.contains("segments"),
        "the estimate says it sampled:\n{plan}"
    );
}
