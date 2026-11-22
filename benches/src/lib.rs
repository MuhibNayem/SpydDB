//! Shared measurement primitives for the SonicDB benchmark harness.
//!
//! The harness measures the latency of individual operations rather than the
//! throughput of a loop, because the acceptance criterion of the storage
//! engine is expressed as a tail latency: the ninety-ninth percentile of a
//! point read must stay below a fixed budget.

use std::path::{Path, PathBuf};
use std::time::Instant;

use sonic_core::config::{SonicConfig, WalDurability};
use sonic_core::{SonicError, SonicResult};
use sonic_storage::StorageEngine;

pub mod analytical_bench;
pub mod fingerprint;
pub mod json;
pub mod sql_bench;
pub mod storage_bench;
pub mod ycsb_bench;

use crate::json::Json;

/// The schema identifier of the machine-readable result documents.
///
/// The value changes when the shape of a document changes incompatibly, and
/// `scripts/bench_report.py` refuses a document it does not know.
pub const RESULT_SCHEMA: &str = "sonic-bench-result/1";

/// A deterministic pseudo-random generator.
///
/// The benchmarks must produce the same key sequence on every run so that two
/// runs are comparable, which rules out a generator that is seeded from the
/// clock.
#[derive(Debug, Clone)]
pub struct Rng {
    state: u64,
}

impl Rng {
    /// Create a generator from a seed.
    pub fn new(seed: u64) -> Self {
        Self { state: seed | 1 }
    }

    /// Draw the next 64 bit value.
    pub fn next_u64(&mut self) -> u64 {
        let mut value = self.state;
        value ^= value >> 12;
        value ^= value << 25;
        value ^= value >> 27;
        self.state = value;
        value.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    /// Draw a value that is strictly below `bound`.
    pub fn below(&mut self, bound: u64) -> u64 {
        if bound == 0 {
            return 0;
        }
        self.next_u64() % bound
    }
}

/// The recorded latency of every measured operation, in nanoseconds.
#[derive(Debug, Clone, Default)]
pub struct Latencies {
    samples: Vec<u64>,
}

impl Latencies {
    /// Create an empty recorder.
    pub fn new() -> Self {
        Self {
            samples: Vec::new(),
        }
    }

    /// Reserve room for `capacity` samples.
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            samples: Vec::with_capacity(capacity),
        }
    }

    /// Record one measurement.
    pub fn record(&mut self, nanoseconds: u64) {
        self.samples.push(nanoseconds);
    }

    /// Number of recorded measurements.
    pub fn len(&self) -> usize {
        self.samples.len()
    }

    /// Whether no measurement was recorded.
    pub fn is_empty(&self) -> bool {
        self.samples.is_empty()
    }

    /// The requested percentile of the recorded measurements.
    ///
    /// The nearest-rank method is used, so the result is always a measured
    /// value rather than an interpolation between two samples.
    pub fn percentile(&self, percentile: f64) -> u64 {
        if self.samples.is_empty() {
            return 0;
        }

        let mut sorted = self.samples.clone();
        sorted.sort_unstable();

        let rank = (percentile / 100.0 * sorted.len() as f64).ceil() as usize;
        let index = rank.saturating_sub(1).min(sorted.len() - 1);
        sorted[index]
    }

    /// The arithmetic mean of the recorded measurements.
    pub fn mean(&self) -> f64 {
        if self.samples.is_empty() {
            return 0.0;
        }

        let total: u128 = self.samples.iter().map(|value| u128::from(*value)).sum();
        total as f64 / self.samples.len() as f64
    }

    /// The slowest recorded measurement.
    pub fn max(&self) -> u64 {
        self.samples.iter().copied().max().unwrap_or(0)
    }

    /// The fastest recorded measurement.
    pub fn min(&self) -> u64 {
        self.samples.iter().copied().min().unwrap_or(0)
    }

    /// The share of measurements that stayed below `budget` nanoseconds.
    pub fn share_within(&self, budget: u64) -> f64 {
        if self.samples.is_empty() {
            return 1.0;
        }

        let within = self
            .samples
            .iter()
            .filter(|value| **value <= budget)
            .count();
        within as f64 / self.samples.len() as f64
    }
}

/// Settings that describe one benchmark run.
#[derive(Debug, Clone)]
pub struct BenchmarkOptions {
    /// Number of records written into the store.
    pub records: u64,

    /// Number of point reads measured after the load phase.
    pub reads: u64,

    /// Size of the value stored under each key in bytes.
    pub value_size: usize,

    /// Number of buffer pool frames used by the measured scenario.
    pub pool_pages: usize,

    /// Seed of the key sequence.
    pub seed: u64,

    /// Directory that holds the store, or `None` for a temporary directory.
    pub data_directory: Option<PathBuf>,
}

impl Default for BenchmarkOptions {
    fn default() -> Self {
        Self {
            records: 1_000_000,
            reads: 200_000,
            value_size: 100,
            pool_pages: 8_192,
            seed: 0x5EED_1234_ABCD_0001,
            data_directory: None,
        }
    }
}

/// The key that holds the record with the given index.
pub fn key_of(index: u64) -> [u8; 8] {
    index.to_be_bytes()
}

/// The value that belongs to the record with the given index.
///
/// The index is stored in the first eight bytes so that a benchmark can prove
/// that it read the record it asked for instead of a neighbouring one.
pub fn value_of(index: u64, value_size: usize) -> Vec<u8> {
    let mut value = vec![0xA5u8; value_size];
    if value_size >= 8 {
        value[..8].copy_from_slice(&index.to_be_bytes());
    }
    value
}

/// Build the engine configuration used by the benchmarks.
///
/// The load phase uses asynchronous durability because a synchronous commit
/// costs one `fsync` per record, which would make the benchmark measure the
/// disk rather than the engine. The log is synchronised before the measured
/// phase begins.
pub fn engine_config(data_directory: &Path, pool_pages: usize) -> SonicConfig {
    let mut config = SonicConfig::default();
    config.storage.data_dir = data_directory.to_path_buf();
    config.wal.durability = WalDurability::Async;
    config.memtable.max_size_bytes = 64 * 1024 * 1024;
    config.buffer_pool.pool_size_pages = pool_pages;
    config
}

/// Fill a store with the records described by `options`.
///
/// The returned pair holds the time the writes took and the time the flush
/// into the row store took.
pub fn populate(engine: &StorageEngine, options: &BenchmarkOptions) -> SonicResult<(f64, f64)> {
    let write_started = Instant::now();

    for index in 0..options.records {
        engine.put(&key_of(index), &value_of(index, options.value_size))?;
    }

    let write_seconds = write_started.elapsed().as_secs_f64();

    let flush_started = Instant::now();
    engine.sync()?;
    engine.flush()?;
    let flush_seconds = flush_started.elapsed().as_secs_f64();

    Ok((write_seconds, flush_seconds))
}

/// Verify that the store holds the expected number of records.
pub fn verify(engine: &StorageEngine, options: &BenchmarkOptions) -> SonicResult<()> {
    let count = engine.count()?;
    if count != options.records {
        return Err(SonicError::Internal(format!(
            "the store holds {count} records but {} were written",
            options.records
        )));
    }

    Ok(())
}

/// Measure the latency of a single point read.
pub fn measure_point_read(engine: &StorageEngine, key: &[u8]) -> (u64, Option<Vec<u8>>) {
    let started = Instant::now();
    let value = engine.get(key);
    let elapsed = started.elapsed();

    (elapsed.as_nanos() as u64, value.ok().flatten())
}

/// Render a latency in a human readable form.
pub fn format_duration(nanoseconds: u64) -> String {
    if nanoseconds < 1_000 {
        format!("{nanoseconds} ns")
    } else if nanoseconds < 1_000_000 {
        format!("{:.2} µs", nanoseconds as f64 / 1_000.0)
    } else {
        format!("{:.2} ms", nanoseconds as f64 / 1_000_000.0)
    }
}

/// The latency block shared by every machine-readable result document.
///
/// The values are raw nanoseconds, taken from the same recorder the human
/// report formats, so a reader never has to re-parse a rendered duration.
pub fn latency_json(latencies: &Latencies) -> Json {
    Json::Object(vec![
        ("unit", Json::text("nanoseconds")),
        ("samples", Json::Integer(latencies.len() as u64)),
        ("p50_ns", Json::Integer(latencies.percentile(50.0))),
        ("p95_ns", Json::Integer(latencies.percentile(95.0))),
        ("p99_ns", Json::Integer(latencies.percentile(99.0))),
        ("min_ns", Json::Integer(latencies.min())),
        ("max_ns", Json::Integer(latencies.max())),
        ("mean_ns", Json::Real(latencies.mean())),
    ])
}
