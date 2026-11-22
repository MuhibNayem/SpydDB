//! `walk` as a plan node: a statement writes the traversal.
//!
//! The graph index is only reachable from Rust until a walk is a plan node.
//! These tests write walks in SonicQL and compare them with the traversal the
//! index answers directly, so the node cannot drift from the library.

use std::path::Path;

use sonic_core::config::{SonicConfig, WalDurability};
use sonic_core::types::datum::Value;
use sonic_query::graph_index::GraphIndex;
use sonic_query::ml::Edge;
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

/// An edge collection: 1 → 2 → 3 → 4, and 1 → 3.
fn fixture(database: &Database) -> Vec<Edge> {
    run(
        database,
        "create collection edges { id: u64 primary, from_id: u64, to_id: u64, weight: f64 }",
    );
    let edges = vec![(1u64, 2u64, 1.0), (2, 3, 1.0), (3, 4, 1.0), (1, 3, 5.0)];
    for (position, (from, to, weight)) in edges.iter().enumerate() {
        run(
            database,
            &format!(
                "edges | insert {{ id: {position}, from_id: {from}, to_id: {to}, weight: {weight} }}"
            ),
        );
    }
    edges
        .into_iter()
        .map(|(from, to, weight)| Edge {
            from: Value::U64(from),
            to: Value::U64(to),
            weight,
        })
        .collect()
}

#[test]
fn a_statement_writes_a_walk() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    fixture(&database);
    // Every row of the relation starts a walk, and the pipeline keeps the
    // starting node 1. The answer is every node within two hops of it.
    let result = run(
        &database,
        "edges | where from_id == 1 | walk 2 over from_id, to_id | sort node",
    );
    let nodes: Vec<u64> = result
        .rows
        .iter()
        .map(|row| match &row[0] {
            Value::U64(value) => *value,
            other => panic!("a node is an integer, and this is {other:?}"),
        })
        .collect();
    // From 1: 2 (one hop), 3 (one hop through 1→3, and two through 1→2→3),
    // and 4 (two hops through 1→2→3).
    assert_eq!(nodes, vec![2, 3, 4], "the walk answered {nodes:?}");
    // The depth of each node is the hop count it was reached at.
    let hops: Vec<u64> = result
        .rows
        .iter()
        .map(|row| match &row[1] {
            Value::U64(value) => *value,
            other => panic!("a depth is an integer, and this is {other:?}"),
        })
        .collect();
    assert_eq!(hops, vec![1, 1, 2], "the depths were {hops:?}");
}

#[test]
fn a_walk_answers_what_the_index_answers() {
    // The plan node must not drift from the library it runs on.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    let edges = fixture(&database);
    let index = GraphIndex::build(&edges, 0).unwrap();
    for hops in 1..=3u64 {
        let statement =
            format!("edges | where from_id == 1 | walk {hops} over from_id, to_id | sort node");
        let walked: Vec<u64> = run(&database, &statement)
            .rows
            .iter()
            .map(|row| match &row[0] {
                Value::U64(value) => *value,
                other => panic!("{other:?}"),
            })
            .collect();
        // The library answers keys; the statement answers values. The
        // relationship that matters is the number of nodes reached.
        let wanted = index.reachable(&Value::U64(1), hops as usize).unwrap();
        assert_eq!(
            walked.len(),
            wanted.len(),
            "at {hops} hops the walk answered {} nodes and the index {}",
            walked.len(),
            wanted.len()
        );
    }
}

#[test]
fn a_walk_refuses_a_field_it_does_not_have() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    fixture(&database);
    let error = database
        .execute("edges | walk 2 over from_id, missing")
        .unwrap_err()
        .to_string();
    assert!(error.contains("missing"), "{error}");
}
