//! A deterministic YCSB-like key/value workload over the SQL engine.
//!
//! Each operation is one autocommit statement against a seeded key sequence.
//! The default mix is 50% reads and 50% updates, matching YCSB workload A's
//! shape without claiming to be an official YCSB implementation.

use std::path::PathBuf;
use std::time::Instant;

use sonic_core::SonicResult;
use sonic_core::config::{SonicConfig, WalDurability};
use sonic_query::Database;
use tempfile::TempDir;

use crate::fingerprint::Fingerprint;
use crate::json::Json;
use crate::{Latencies, RESULT_SCHEMA, Rng, format_duration, latency_json};

/// The wording that marks this workload as unofficial in every document.
const DISCLAIMER: &str = "A seeded, YCSB-shaped read/update mix over one SonicDB collection. This is \
not an official YCSB driver result, not a certification, and not a capacity claim.";

#[derive(Debug, Clone)]
pub struct YcsbOptions {
    pub records: u64,
    pub operations: u64,
    pub read_percent: u64,
    pub seed: u64,
    pub data_directory: Option<PathBuf>,
}

impl Default for YcsbOptions {
    fn default() -> Self {
        Self {
            records: 1_000,
            operations: 1_000,
            read_percent: 50,
            seed: 0x5EED_1234_ABCD_0003,
            data_directory: None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct YcsbReport {
    pub records: u64,
    pub operations: u64,
    pub read_percent: u64,
    pub seed: u64,
    pub seconds: f64,
    pub latencies: Latencies,
    pub store_bytes: u64,
    /// The digest of every value the measured operations returned.
    pub fingerprint: String,
}

impl YcsbReport {
    pub fn operations_per_second(&self) -> f64 {
        if self.seconds == 0.0 {
            0.0
        } else {
            self.operations as f64 / self.seconds
        }
    }
}

pub fn run(options: &YcsbOptions) -> SonicResult<YcsbReport> {
    if options.read_percent > 100 {
        return Err(sonic_core::SonicError::InvalidArgument(
            "--read-percent must be between zero and one hundred".to_owned(),
        ));
    }
    let temporary;
    let directory = match &options.data_directory {
        Some(directory) => {
            std::fs::create_dir_all(directory)?;
            directory.as_path()
        }
        None => {
            temporary = TempDir::new()?;
            temporary.path()
        }
    };
    let mut config = SonicConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    config.wal.durability = WalDurability::Sync;
    config.memtable.max_size_bytes = 64 * 1024 * 1024;
    config.buffer_pool.pool_size_pages = 8_192;
    let database = Database::open(&config)?;

    database.execute("create collection ycsb { id: u64 primary, value: text }")?;
    for start in (0..options.records).step_by(1_000) {
        let end = (start + 1_000).min(options.records);
        let rows = (start..end)
            .map(|id| format!("{{ id: {id}, value: \"value-{id}\" }}"))
            .collect::<Vec<_>>()
            .join(",");
        database.execute(&format!("ycsb | insert [{rows}]"))?;
    }

    let mut rng = Rng::new(options.seed);
    let mut latencies = Latencies::with_capacity(options.operations as usize);
    let mut fingerprint = Fingerprint::new();
    fingerprint.number(options.records);
    fingerprint.number(options.operations);
    fingerprint.number(options.read_percent);
    fingerprint.number(options.seed);
    let started = Instant::now();
    for operation in 0..options.operations {
        let key = rng.below(options.records);
        let read = rng.below(100) < options.read_percent;
        let began = Instant::now();
        let result = if read {
            database.execute(&format!("ycsb | get id={key} | pick value"))?
        } else {
            database.execute(&format!(
                "ycsb | get id={key} | set {{ value: \"value-{key}-{operation}\" }}"
            ))?
        };
        latencies.record(began.elapsed().as_nanos() as u64);
        // The digest runs outside the timed span of each operation, so it does
        // not change a recorded latency. Its cost is inside the throughput
        // window, where it is far below the cost of one statement.
        fingerprint.number(u64::from(read));
        fingerprint.number(key);
        fingerprint.rows(&result.rows);
        fingerprint.number(result.affected);
    }
    let seconds = started.elapsed().as_secs_f64();
    Ok(YcsbReport {
        records: options.records,
        operations: options.operations,
        read_percent: options.read_percent,
        seed: options.seed,
        seconds,
        latencies,
        store_bytes: directory_size(directory),
        fingerprint: fingerprint.finish(),
    })
}

fn directory_size(path: &std::path::Path) -> u64 {
    let mut bytes = 0;
    let Ok(entries) = std::fs::read_dir(path) else {
        return 0;
    };
    for entry in entries.flatten() {
        let Ok(metadata) = entry.metadata() else {
            continue;
        };
        if metadata.is_dir() {
            bytes += directory_size(&entry.path());
        } else {
            bytes += metadata.len();
        }
    }
    bytes
}

pub fn format_report(report: &YcsbReport) -> String {
    format!(
        "YCSB-like: records={} operations={} reads={}% seconds={:.3} ops_per_second={:.2} p50={} p95={} p99={} store_bytes={}\n",
        report.records,
        report.operations,
        report.read_percent,
        report.seconds,
        report.operations_per_second(),
        format_duration(report.latencies.percentile(50.0)),
        format_duration(report.latencies.percentile(95.0)),
        format_duration(report.latencies.percentile(99.0)),
        report.store_bytes
    )
}

/// Render the run as one machine-readable document.
///
/// The document carries the parameters, the raw counters, the raw latency
/// percentiles, an explicit `official: false`, and the result fingerprint that
/// `scripts/bench_report.py` re-checks against the current build.
pub fn format_json(report: &YcsbReport) -> String {
    let document = Json::Object(vec![
        ("schema", Json::text(RESULT_SCHEMA)),
        ("benchmark", Json::text("ycsb_like")),
        ("label", Json::text("YCSB-like")),
        ("format", Json::text("ycsb-like")),
        ("official", Json::Bool(false)),
        ("certification", Json::text("none")),
        ("disclaimer", Json::text(DISCLAIMER)),
        (
            "parameters",
            Json::Object(vec![
                ("records", Json::Integer(report.records)),
                ("operations", Json::Integer(report.operations)),
                ("read_percent", Json::Integer(report.read_percent)),
                ("seed", Json::Integer(report.seed)),
            ]),
        ),
        (
            "counters",
            Json::Object(vec![
                ("work_units", Json::Integer(report.operations)),
                ("unit", Json::text("operations")),
                ("seconds", Json::Real(report.seconds)),
                ("per_second", Json::Real(report.operations_per_second())),
            ]),
        ),
        ("latency", latency_json(&report.latencies)),
        ("store_bytes", Json::Integer(report.store_bytes)),
        ("fingerprint", Json::text(report.fingerprint.clone())),
    ]);
    format!("{}\n", document.render())
}
