#![allow(dead_code, unused_imports)]

//! The HNSW graph of a vector index: persistence, recall, maintenance, and
//! the paths that have to stay exact.

use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;

use sonic_core::config::SonicConfig;
use sonic_core::types::datum::Value;
use sonic_query::security::Session;
use sonic_query::{Database, Limits, QueryResult};
use tempfile::TempDir;

fn config(directory: &Path) -> SonicConfig {
    let mut config = SonicConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    config.memtable.max_size_bytes = 256 * 1024;
    config.buffer_pool.pool_size_pages = 128;
    config
}

fn open(directory: &Path) -> Database {
    Database::open(&config(directory)).unwrap()
}

fn run(database: &Database, source: &str) -> QueryResult {
    database
        .execute(source)
        .unwrap_or_else(|error| panic!("{error}\nin: {source}"))
}

fn vector(values: &[f32]) -> Value {
    Value::Vector(Arc::from(values))
}

fn insert(database: &Database, collection: &str, id: u64, values: &[f32]) {
    database
        .execute_with(
            &format!("{collection} | insert {{ id: $1, v: $2 }}"),
            &[Value::U64(id), vector(values)],
        )
        .unwrap_or_else(|error| panic!("insert {id}: {error}"));
}

fn nearest(database: &Database, collection: &str, query: &[f32], k: usize) -> Vec<u64> {
    ids(&database
        .execute_with(
            &format!("{collection} | where nearest(v, $1, {k}) | pick id"),
            &[vector(query)],
        )
        .unwrap_or_else(|error| panic!("nearest {k}: {error}")))
}

fn nearest_as(
    database: &Database,
    session: &Session,
    collection: &str,
    query: &[f32],
    k: usize,
) -> Vec<u64> {
    ids(&database
        .execute_with_as(
            session,
            &format!("{collection} | where nearest(v, $1, {k}) | pick id"),
            &[vector(query)],
        )
        .unwrap_or_else(|error| panic!("nearest {k}: {error}")))
}

fn ids(result: &QueryResult) -> Vec<u64> {
    result
        .rows
        .iter()
        .map(|row| match &row[0] {
            Value::U64(value) => *value,
            Value::I64(value) => *value as u64,
            other => panic!("not an identifier: {other:?}"),
        })
        .collect()
}

fn count(result: &QueryResult) -> u64 {
    match &result.rows[0][0] {
        Value::U64(value) => *value,
        Value::I64(value) => *value as u64,
        other => panic!("not a count: {other:?}"),
    }
}

/// Deterministic sample points: a few clusters, so that a nearest-neighbor
/// query has a clear answer instead of a field of ties.
fn dataset(rows: usize, dimensions: usize) -> Vec<Vec<f32>> {
    let mut state: u64 = 0x2545_F491_4F6C_DD1D;
    let mut next = || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    let centers: Vec<Vec<f32>> = (0..6)
        .map(|_| {
            (0..dimensions)
                .map(|_| ((next() % 2000) as f32 / 1000.0) - 1.0)
                .collect()
        })
        .collect();
    (0..rows)
        .map(|row| {
            let center = &centers[row % centers.len()];
            (0..dimensions)
                .map(|axis| {
                    let noise = ((next() % 1000) as f32 / 1000.0 - 0.5) * 0.2;
                    center[axis] + noise
                })
                .collect()
        })
        .collect()
}

fn query_points(dimensions: usize) -> Vec<Vec<f32>> {
    (0..12)
        .map(|index| {
            (0..dimensions)
                .map(|axis| ((index * 7 + axis * 13) % 21) as f32 / 10.0 - 1.0)
                .collect()
        })
        .collect()
}

#[test]
fn the_graph_is_persisted_and_a_query_uses_it_after_a_reopen() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection vecs { id: u64 primary, v: vector(3), index vec_idx on v using hnsw }",
    );
    for (id, values) in [
        (1u64, [1.0f32, 0.0, 0.0]),
        (2, [0.9, 0.1, 0.0]),
        (3, [0.0, 1.0, 0.0]),
        (4, [0.0, 0.0, 1.0]),
    ] {
        insert(&database, "vecs", id, &values);
    }
    let stats = database
        .vector_graph_stats(None, "vecs", "vec_idx", "l2")
        .unwrap()
        .expect("the index holds a graph");
    assert_eq!(stats.dimensions, 3);
    assert_eq!(stats.count, 4);
    assert_eq!(stats.m, sonic_query::hnsw::M as u16);
    assert_eq!(
        stats.ef_construction,
        sonic_query::hnsw::EF_CONSTRUCTION as u16
    );
    assert!(stats.entry.is_some());
    assert_eq!(
        database
            .vector_graph_stats(None, "vecs", "vec_idx", "cosine")
            .unwrap()
            .map(|stats| stats.count),
        Some(4)
    );
    assert_eq!(nearest(&database, "vecs", &[1.0, 0.0, 0.0], 2), vec![1, 2]);
    drop(database);
    let database = open(directory.path());
    assert_eq!(
        database
            .vector_graph_stats(None, "vecs", "vec_idx", "l2")
            .unwrap()
            .map(|stats| stats.count),
        Some(4)
    );
    assert_eq!(nearest(&database, "vecs", &[1.0, 0.0, 0.0], 2), vec![1, 2]);
}

#[test]
fn recall_at_ten_against_the_exact_entries_is_measured_and_high() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection grounded { id: u64 primary, v: vector(8), index vec_idx on v using hnsw }",
    );
    let rows = dataset(300, 8);
    for (index, values) in rows.iter().enumerate() {
        insert(&database, "grounded", index as u64 + 1, values);
        let stats = database
            .vector_graph_stats(None, "grounded", "vec_idx", "l2")
            .unwrap()
            .expect("a graph");
        if stats.count != index as u64 + 1 {
            panic!(
                "after {} rows the graph counts {}: {stats:?}",
                index + 1,
                stats.count
            );
        }
    }
    let stats = database
        .vector_graph_stats(None, "grounded", "vec_idx", "l2")
        .unwrap()
        .expect("a graph");
    assert_eq!(stats.count, 300);
    let mut measured = Vec::new();
    for query in query_points(8) {
        let recall = database
            .vector_recall(None, "grounded", "vec_idx", &query, 10, "l2")
            .unwrap()
            .expect("a graph answers");
        measured.push(recall);
    }
    let mean = measured.iter().sum::<f64>() / measured.len() as f64;
    assert!(
        mean >= sonic_query::hnsw::RECALL_FLOOR,
        "recall {mean} is below the floor: {measured:?}"
    );
    // A graph answer is a subset of the collection: every row that it names
    // is a row that the exact entries hold.
    let found = nearest(&database, "grounded", &query_points(8)[0], 10);
    assert_eq!(found.len(), 10);
    assert!(found.iter().all(|id| *id >= 1 && *id <= 300));
}
