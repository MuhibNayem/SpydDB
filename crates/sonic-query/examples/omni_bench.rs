//! Reproducible flagship multi-index benchmark.
//!
//! Run with:
//! `cargo run --release -p sonic-query --example omni_bench`
//!
//! The workload is fixed: 2,000 documents, one full-text index, one HNSW
//! vector index, one geo index, and a row predicate. It measures the
//! intersection path, not a single-index microbenchmark.

use std::sync::Arc;
use std::time::{Duration, Instant};

use sonic_core::config::SonicConfig;
use sonic_core::types::datum::Value;
use sonic_query::Database;

const DOCUMENTS: u64 = 2_000;
const RUNS: usize = 200;
const VECTOR_DIMENSIONS: usize = 8;

fn percentile(sorted: &[Duration], percentile: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let index = ((sorted.len() - 1) as f64 * percentile).round() as usize;
    sorted[index].as_secs_f64() * 1_000.0
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let directory = std::env::temp_dir().join(format!("sonic-omni-bench-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&directory);
    std::fs::create_dir_all(&directory)?;

    let mut config = SonicConfig::default();
    config.storage.data_dir = directory.clone();
    config.wal.durability = sonic_core::config::WalDurability::Sync;
    let database = Database::open(&config)?;

    database.execute(
        "create collection omni_bench {
            id: u64 primary,
            region: u64,
            body: text,
            v: vector(8),
            p: geo_point,
            index ft on body using fulltext,
            index hnsw on v using hnsw,
            index geo on p using rtree
        }",
    )?;

    let started = Instant::now();
    for id in 0..DOCUMENTS {
        let mut vector = vec![0.0f32; VECTOR_DIMENSIONS];
        vector[(id as usize) % VECTOR_DIMENSIONS] = 1.0;
        database.execute_with(
            "omni_bench | insert { id: $1, region: $2, body: $3, v: $4, p: $5 }",
            &[
                Value::U64(id),
                Value::U64(id % 4),
                Value::Text(Arc::from(format!("common document token{}", id % 32))),
                Value::Vector(Arc::from(vector)),
                Value::GeoPoint {
                    lat: (id % 20) as f64,
                    lng: (id % 20) as f64,
                },
            ],
        )?;
    }
    let ingest = started.elapsed();

    let query = Value::Vector(Arc::from(vec![1.0f32; VECTOR_DIMENSIONS]));
    let sql = "omni_bench | where nearest(v, $1, 50) and match(body, \"token0\") and geo_within(p, -1, -1, 20, 20) and region == 0 | count";
    let result = database.execute_with(sql, std::slice::from_ref(&query))?;
    let count = match result.rows.first().and_then(|row| row.first()) {
        Some(Value::U64(value)) => *value,
        other => return Err(format!("unexpected result: {other:?}").into()),
    };
    if count == 0 {
        return Err("the flagship query returned no rows".into());
    }

    let mut latencies = Vec::with_capacity(RUNS);
    for _ in 0..RUNS {
        let started = Instant::now();
        let result = database.execute_with(sql, std::slice::from_ref(&query))?;
        std::hint::black_box(result);
        latencies.push(started.elapsed());
    }
    latencies.sort_unstable();

    let p50 = percentile(&latencies, 0.50);
    let p95 = percentile(&latencies, 0.95);
    let p99 = percentile(&latencies, 0.99);
    println!(
        "{{\"documents\":{DOCUMENTS},\"runs\":{RUNS},\"rows\":{count},\"ingest_ms\":{:.3},\"p50_ms\":{p50:.3},\"p95_ms\":{p95:.3},\"p99_ms\":{p99:.3}}}",
        ingest.as_secs_f64() * 1_000.0
    );

    drop(database);
    let _ = std::fs::remove_dir_all(&directory);
    Ok(())
}
