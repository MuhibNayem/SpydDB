//! Measures the Phase 2 columnar path against the same engine with zone maps
//! and chunk execution disabled. Both databases hold identical rows.

use std::hint::black_box;
use std::path::Path;
use std::time::{Duration, Instant};

use sonic_core::config::{SonicConfig, WalDurability};
use sonic_query::Database;
use tempfile::TempDir;

fn config(directory: &Path, accelerated: bool) -> SonicConfig {
    let mut config = SonicConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    config.storage.columnar_zone_maps = accelerated;
    config.storage.columnar_vectorized = accelerated;
    config.wal.durability = WalDurability::Async;
    config.memtable.max_size_bytes = 8 * 1024 * 1024;
    config.buffer_pool.pool_size_pages = 4_096;
    config
}

fn dataset(database: &Database, rows: u64) {
    database
        .execute(
            "create collection bench_events {
                id: u64 primary,
                grp: u64,
                value: i64,
                note: text,
                store column for (id, grp, value, note)
            }",
        )
        .unwrap();
    let mut id = 1u64;
    while id <= rows {
        let end = (id + 1_999).min(rows);
        let mut insert = String::from("bench_events | insert [");
        for current in id..=end {
            if current > id {
                insert.push(',');
            }
            insert.push_str(&format!(
                "{{ id: {current}, grp: {}, value: {}, note: \"n{}\" }}",
                current % 10,
                (current as i64) * 2,
                current % 13
            ));
        }
        insert.push(']');
        database.execute(&insert).unwrap();
        id = end + 1;
    }
}

fn median(database: &Database, query: &str) -> Duration {
    let mut samples = Vec::new();
    for _ in 0..5 {
        let started = Instant::now();
        black_box(database.execute(query).unwrap());
        samples.push(started.elapsed());
    }
    samples.sort();
    samples[2]
}

fn main() {
    let fast_dir = TempDir::new().unwrap();
    let slow_dir = TempDir::new().unwrap();
    let fast = Database::open(&config(fast_dir.path(), true)).unwrap();
    let slow = Database::open(&config(slow_dir.path(), false)).unwrap();
    let rows = 100_000;
    let started = Instant::now();
    dataset(&fast, rows);
    println!("inserted {rows} rows in {:.2?}", started.elapsed());
    dataset(&slow, rows);

    for (name, query) in [
        (
            "outside-range",
            "bench_events | where value > 100000000 | count",
        ),
        (
            "selective-range",
            "bench_events | where value >= 100000 and value < 100200 | count",
        ),
        (
            "five-percent",
            "bench_events | where value >= 180000 | count",
        ),
        (
            "aggregate",
            "bench_events | agg count() as n, sum(value) as s, min(value) as low, max(value) as high",
        ),
        (
            "group",
            "bench_events | group by grp | agg count() as n, sum(value) as s",
        ),
    ] {
        let fast_time = median(&fast, query);
        let slow_time = median(&slow, query);
        let speedup = slow_time.as_secs_f64() / fast_time.as_secs_f64().max(f64::EPSILON);
        println!("{name:16} fast {fast_time:>10.2?}  disabled {slow_time:>10.2?}  {speedup:>6.2}x");
    }
}
