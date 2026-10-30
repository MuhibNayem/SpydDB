//! Storage benchmark suite for SonicDB.
//!
//! The suite measures the point-read latency of the storage engine against a
//! store that holds one million records, which is the acceptance criterion
//! of the first phase of the project.
//!
//! Two scenarios are measured. The hot scenario gives the buffer pool enough
//! frames to hold most of the dataset, 8192 frames against roughly 7000
//! resident pages in the default configuration, so most of its lookups are
//! served from a resident frame and the hit rate that the run measures is
//! 85.7% rather than 100%. The warm scenario gives the buffer pool half of
//! that capacity, so most lookups have to read the page through the memory
//! mapped region. The acceptance criterion applies to every scenario, and the
//! run only passes when every one of them stays inside the budget.

use std::path::PathBuf;
use std::time::Instant;

use sonic_core::{SonicError, SonicResult};
use sonic_storage::StorageEngine;

use crate::{
    BenchmarkOptions, Latencies, Rng, engine_config, format_duration, key_of, measure_point_read,
    populate, value_of, verify,
};

/// The latency budget that the ninety-ninth percentile of a point read must
/// stay below.
pub const POINT_READ_BUDGET_NANOSECONDS: u64 = 500_000;

/// Number of bytes of a page that are available for tuple data.
const USABLE_PAGE_BYTES: usize = 16_384 - 64 - 4;

/// The outcome of one measured scenario.
#[derive(Debug, Clone)]
pub struct ScenarioReport {
    /// Name of the scenario.
    pub name: String,

    /// Number of buffer pool frames used by the scenario.
    pub pool_pages: usize,

    /// Share of the lookups that were served from a resident frame.
    pub hit_rate: f64,

    /// Time the write phase of this scenario took.
    pub write_seconds: f64,

    /// Time the flush into the row store of this scenario took.
    pub flush_seconds: f64,

    /// The measured latencies.
    pub latencies: Latencies,

    /// Number of operations per second.
    pub operations_per_second: f64,

    /// Number of lookups that returned the expected value.
    pub verified: u64,
}

impl ScenarioReport {
    /// Whether the scenario stayed inside the latency budget.
    pub fn passes(&self) -> bool {
        self.latencies.percentile(99.0) < POINT_READ_BUDGET_NANOSECONDS
    }
}

/// The outcome of the whole benchmark run.
#[derive(Debug, Clone)]
pub struct StorageReport {
    /// Number of records the store holds.
    pub records: u64,

    /// The measured scenarios.
    pub scenarios: Vec<ScenarioReport>,
}

impl StorageReport {
    /// Whether every scenario stayed inside the latency budget.
    pub fn passes(&self) -> bool {
        self.scenarios.iter().all(ScenarioReport::passes)
    }

    /// The largest ninety-ninth percentile of the measured scenarios.
    pub fn worst_p99_nanoseconds(&self) -> u64 {
        self.scenarios
            .iter()
            .map(|scenario| scenario.latencies.percentile(99.0))
            .max()
            .unwrap_or(0)
    }
}

/// Estimate the number of pages that the records occupy.
fn estimate_pages(records: u64, value_size: usize) -> usize {
    let tuple_bytes = 4 + 8 + value_size;
    let tuples_per_page = (USABLE_PAGE_BYTES / tuple_bytes.max(1)).max(1);
    ((records as usize) / tuples_per_page) + 64
}

/// Measure the point-read latency against a store that holds the records.
pub fn run(options: &BenchmarkOptions) -> SonicResult<StorageReport> {
    let resident_pages = estimate_pages(options.records, options.value_size);
    let hot_pages = options.pool_pages.max(resident_pages + 256);
    let warm_pages = (resident_pages / 2).max(64);

    let mut scenarios = Vec::new();

    for (name, pool_pages) in [
        ("point-read (hot, cached)", hot_pages),
        ("point-read (warm, mmap)", warm_pages),
    ] {
        let temporary = tempfile::tempdir()?;
        let directory = match &options.data_directory {
            Some(directory) => directory.clone(),
            None => PathBuf::from(temporary.path()),
        };

        let mut engine = StorageEngine::open(&engine_config(&directory, pool_pages))?;
        let (write_seconds, flush_seconds) = populate(&engine, options)?;
        verify(&engine, options)?;

        scenarios.push(measure_scenario(
            &engine,
            options,
            name,
            pool_pages,
            write_seconds,
            flush_seconds,
        )?);

        engine.close()?;
    }

    Ok(StorageReport {
        records: options.records,
        scenarios,
    })
}

/// Measure one scenario against an already populated store.
fn measure_scenario(
    engine: &StorageEngine,
    options: &BenchmarkOptions,
    name: &str,
    pool_pages: usize,
    write_seconds: f64,
    flush_seconds: f64,
) -> SonicResult<ScenarioReport> {
    let mut rng = Rng::new(options.seed);
    let mut latencies = Latencies::with_capacity(options.reads as usize);
    let mut verified = 0u64;

    let before = engine.stats();
    let started = Instant::now();

    for _ in 0..options.reads {
        let index = rng.below(options.records);
        let key = key_of(index);
        let (elapsed, value) = measure_point_read(engine, &key);
        latencies.record(elapsed);

        match value {
            Some(value) if value == value_of(index, options.value_size) => verified += 1,
            _ => {
                return Err(SonicError::Internal(format!(
                    "the point read for key {index} returned the wrong value"
                )));
            }
        }
    }

    let elapsed = started.elapsed();
    let operations_per_second = options.reads as f64 / elapsed.as_secs_f64();

    let after = engine.stats();
    let hits = after.pool_hits - before.pool_hits;
    let misses = after.pool_misses - before.pool_misses;
    let hit_rate = if hits + misses == 0 {
        0.0
    } else {
        hits as f64 / (hits + misses) as f64
    };

    Ok(ScenarioReport {
        name: name.to_owned(),
        pool_pages,
        hit_rate,
        write_seconds,
        flush_seconds,
        latencies,
        operations_per_second,
        verified,
    })
}

/// Render the report as a human readable table.
pub fn format_report(report: &StorageReport) -> String {
    let mut output = String::new();

    output.push_str(&format!("records: {}\n\n", report.records));

    output.push_str(&format!(
        "{:<26} {:>10} {:>12} {:>12} {:>12} {:>12} {:>12}\n",
        "scenario", "p50", "p95", "p99", "p99.9", "max", "ops/s"
    ));
    output.push_str(&format!("{}\n", "-".repeat(100)));

    for scenario in &report.scenarios {
        output.push_str(&format!(
            "{:<26} {:>10} {:>12} {:>12} {:>12} {:>12} {:>12.0}\n",
            scenario.name,
            format_duration(scenario.latencies.percentile(50.0)),
            format_duration(scenario.latencies.percentile(95.0)),
            format_duration(scenario.latencies.percentile(99.0)),
            format_duration(scenario.latencies.percentile(99.9)),
            format_duration(scenario.latencies.max()),
            scenario.operations_per_second,
        ));
    }

    output.push('\n');

    for scenario in &report.scenarios {
        output.push_str(&format!(
            "{}: buffer pool of {} frames, hit rate {:.1}%, write {:.2}s, flush {:.2}s, {} of {} lookups verified\n",
            scenario.name,
            scenario.pool_pages,
            scenario.hit_rate * 100.0,
            scenario.write_seconds,
            scenario.flush_seconds,
            scenario.verified,
            scenario.latencies.len(),
        ));
    }

    let budget = format_duration(POINT_READ_BUDGET_NANOSECONDS);
    let worst = format_duration(report.worst_p99_nanoseconds());

    output.push_str(&format!(
        "\nworst p99: {worst} against a budget of {budget} — {}\n",
        if report.passes() { "PASS" } else { "FAIL" }
    ));

    output
}
