//! A deterministic analytical workload with two explicitly unofficial suites.
//!
//! The data is one columnar event table. The measured statements cover count,
//! filtered count, aggregate, grouped aggregate, top-k, and distinct grouping
//! in the `clickbench` suite, and a grouped aggregate, a filtered aggregate,
//! and a top-k in the `tpc-h` suite. Neither suite is an official ClickBench or
//! TPC-H result: the schema, the data, and the query text are SonicDB's own.

use std::path::PathBuf;
use std::time::Instant;

use sonic_core::SonicResult;
use sonic_core::config::{SonicConfig, WalDurability};
use sonic_query::Database;
use tempfile::TempDir;

use crate::fingerprint::Fingerprint;
use crate::json::Json;
use crate::{Latencies, RESULT_SCHEMA, Rng, format_duration, latency_json};

const REGIONS: u64 = 10;
const DEVICES: u64 = 5;

/// The wording that marks both suites as unofficial in every document.
const DISCLAIMER: &str = "A deterministic analytical workload over a SonicDB columnar table. It is \
ClickBench-shaped and TPC-H-shaped only; it is not an official ClickBench or TPC-H result, not a \
certification, and not a capacity claim.";

/// The selectable analytical suites.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum AnalyticalSuite {
    /// The default suite: count, filtered count, filtered aggregate, grouped
    /// aggregate, top-k, and distinct grouping.
    #[default]
    ClickBench,
    /// A TPC-H-shaped subset: a grouped aggregate, a filtered aggregate, and a
    /// top-k. It is not TPC-H: the schema is one synthetic table.
    TpcH,
}

impl AnalyticalSuite {
    /// Parse the `--suite` value.
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "clickbench" | "clickbench-like" => Some(Self::ClickBench),
            "tpc-h" | "tpc-h-like" => Some(Self::TpcH),
            _ => None,
        }
    }

    /// The suite label used in the machine-readable document.
    pub fn label(self) -> &'static str {
        match self {
            Self::ClickBench => "clickbench-like",
            Self::TpcH => "tpc-h-like",
        }
    }

    /// The suite heading used in the human report.
    pub fn title(self) -> &'static str {
        match self {
            Self::ClickBench => "ClickBench-like",
            Self::TpcH => "TPC-H-like",
        }
    }

    /// The measured statements, as a name and a query.
    pub fn queries(self) -> &'static [(&'static str, &'static str)] {
        match self {
            Self::ClickBench => &[
                ("count", "analytical | count"),
                (
                    "filtered count",
                    "analytical | where region == \"r3\" | count",
                ),
                (
                    "filtered aggregate",
                    "analytical | where value >= 500 | agg count() as n, sum(value) as total",
                ),
                (
                    "grouped aggregate",
                    "analytical | group by region | agg count() as n, sum(value) as total | sort -total",
                ),
                (
                    "top-k",
                    "analytical | where region == \"r3\" | sort -value | take 10 | pick id, value",
                ),
                (
                    "distinct grouping",
                    "analytical | group by device | agg count(distinct user_id) as users | sort device",
                ),
            ],
            Self::TpcH => &[
                (
                    "q1-like grouped aggregate",
                    "analytical | group by region | agg count() as n, sum(value) as total | sort region",
                ),
                (
                    "q6-like filtered aggregate",
                    "analytical | where value >= 500 | agg count() as n, sum(value) as total",
                ),
                (
                    "q10-like top-k",
                    "analytical | where region == \"r3\" | sort -value | take 10 | pick id, user_id, value",
                ),
            ],
        }
    }
}

#[derive(Debug, Clone)]
pub struct AnalyticalOptions {
    pub rows: u64,
    pub runs: u32,
    pub seed: u64,
    pub suite: AnalyticalSuite,
    pub data_directory: Option<PathBuf>,
}

impl Default for AnalyticalOptions {
    fn default() -> Self {
        Self {
            rows: 100_000,
            runs: 5,
            seed: 0x5EED_1234_ABCD_0004,
            suite: AnalyticalSuite::default(),
            data_directory: None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct QueryReport {
    pub name: &'static str,
    pub latencies: Latencies,
    pub rows: usize,
}

#[derive(Debug, Clone)]
pub struct AnalyticalReport {
    pub rows: u64,
    pub runs: u32,
    pub seed: u64,
    pub suite: AnalyticalSuite,
    pub seconds: f64,
    pub queries: Vec<QueryReport>,
    /// The digest of every result set the measured statements returned.
    pub fingerprint: String,
}

impl AnalyticalReport {
    /// The number of measured statement executions.
    pub fn executions(&self) -> u64 {
        self.queries.len() as u64 * u64::from(self.runs)
    }

    /// The measured statement executions per second.
    pub fn executions_per_second(&self) -> f64 {
        if self.seconds == 0.0 {
            0.0
        } else {
            self.executions() as f64 / self.seconds
        }
    }
}

pub fn run(options: &AnalyticalOptions) -> SonicResult<AnalyticalReport> {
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
    config.wal.durability = WalDurability::Async;
    config.memtable.max_size_bytes = 64 * 1024 * 1024;
    config.buffer_pool.pool_size_pages = 8_192;
    let database = Database::open(&config)?;

    database.execute(
        "create collection analytical {
            id: u64 primary,
            region: string(20),
            device: string(20),
            user_id: u64,
            value: u64,
            note: text,
            store column for (id, region, device, user_id, value, note)
        }",
    )?;

    let mut rng = Rng::new(options.seed);
    for start in (0..options.rows).step_by(1_000) {
        let end = (start + 1_000).min(options.rows);
        let rows = (start..end)
            .map(|id| {
                let region = rng.below(REGIONS);
                let device = rng.below(DEVICES);
                let user = rng.below(options.rows.max(1));
                let value = rng.below(1_000);
                format!(
                    "{{ id: {id}, region: \"r{region}\", device: \"d{device}\", user_id: {user}, value: {value}, note: \"event-{id}\" }}"
                )
            })
            .collect::<Vec<_>>()
            .join(",");
        database.execute(&format!("analytical | insert [{rows}]"))?;
    }

    let queries = options.suite.queries();

    // Warm every path before timing it.
    for &(_, query) in queries {
        database.execute(query)?;
    }

    let mut fingerprint = Fingerprint::new();
    fingerprint.number(options.rows);
    fingerprint.number(u64::from(options.runs));
    fingerprint.number(options.seed);
    fingerprint.text(options.suite.label());

    let started = Instant::now();
    let mut reports = Vec::with_capacity(queries.len());
    for &(name, query) in queries {
        let mut latencies = Latencies::with_capacity(options.runs as usize);
        let mut rows = 0;
        for _ in 0..options.runs {
            let began = Instant::now();
            let result = database.execute(query)?;
            latencies.record(began.elapsed().as_nanos() as u64);
            rows = result.rows.len();
            // Outside the timed span of the statement, inside the throughput
            // window, where a handful of hash rounds is unmeasurable against a
            // millisecond-scale aggregate.
            fingerprint.text(name);
            fingerprint.rows(&result.rows);
        }
        reports.push(QueryReport {
            name,
            latencies,
            rows,
        });
    }
    Ok(AnalyticalReport {
        rows: options.rows,
        runs: options.runs,
        seed: options.seed,
        suite: options.suite,
        seconds: started.elapsed().as_secs_f64(),
        queries: reports,
        fingerprint: fingerprint.finish(),
    })
}

pub fn format_report(report: &AnalyticalReport) -> String {
    let mut output = format!(
        "{}: rows={} runs={} seconds={:.3}\n",
        report.suite.title(),
        report.rows,
        report.runs,
        report.seconds
    );
    output.push_str(&format!(
        "{:<26} {:>10} {:>10} {:>10} {:>8}\n",
        "query", "p50", "p95", "p99", "rows"
    ));
    for query in &report.queries {
        output.push_str(&format!(
            "{:<26} {:>10} {:>10} {:>10} {:>8}\n",
            query.name,
            format_duration(query.latencies.percentile(50.0)),
            format_duration(query.latencies.percentile(95.0)),
            format_duration(query.latencies.percentile(99.0)),
            query.rows
        ));
    }
    output
}

/// Render the run as one machine-readable document.
///
/// The document carries the parameters, the raw counters, the raw latency
/// percentiles per statement, an explicit `official: false`, and the result
/// fingerprint that `scripts/bench_report.py` re-checks against the current
/// build.
pub fn format_json(report: &AnalyticalReport) -> String {
    let queries = report
        .queries
        .iter()
        .map(|query| {
            Json::Object(vec![
                ("name", Json::text(query.name)),
                ("rows", Json::Integer(query.rows as u64)),
                ("latency", latency_json(&query.latencies)),
            ])
        })
        .collect::<Vec<_>>();
    let document = Json::Object(vec![
        ("schema", Json::text(RESULT_SCHEMA)),
        ("benchmark", Json::text("analytical_like")),
        ("label", Json::text(report.suite.title())),
        ("format", Json::text(report.suite.label())),
        ("suite", Json::text(report.suite.label())),
        ("official", Json::Bool(false)),
        ("certification", Json::text("none")),
        ("disclaimer", Json::text(DISCLAIMER)),
        (
            "parameters",
            Json::Object(vec![
                ("rows", Json::Integer(report.rows)),
                ("runs", Json::Integer(u64::from(report.runs))),
                ("seed", Json::Integer(report.seed)),
            ]),
        ),
        (
            "counters",
            Json::Object(vec![
                ("work_units", Json::Integer(report.executions())),
                ("unit", Json::text("statement executions")),
                ("seconds", Json::Real(report.seconds)),
                ("per_second", Json::Real(report.executions_per_second())),
            ]),
        ),
        ("queries", Json::Array(queries)),
        ("fingerprint", Json::text(report.fingerprint.clone())),
    ]);
    format!("{}\n", document.render())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn suite_names_parse_both_spellings() {
        assert_eq!(
            AnalyticalSuite::parse("clickbench"),
            Some(AnalyticalSuite::ClickBench)
        );
        assert_eq!(
            AnalyticalSuite::parse("clickbench-like"),
            Some(AnalyticalSuite::ClickBench)
        );
        assert_eq!(AnalyticalSuite::parse("tpc-h"), Some(AnalyticalSuite::TpcH));
        assert_eq!(
            AnalyticalSuite::parse("tpc-h-like"),
            Some(AnalyticalSuite::TpcH)
        );
        assert_eq!(AnalyticalSuite::parse("tpc-c"), None);
    }

    #[test]
    fn every_suite_declares_its_format_and_statements() {
        for suite in [AnalyticalSuite::ClickBench, AnalyticalSuite::TpcH] {
            assert!(suite.label().ends_with("-like"));
            assert!(suite.title().ends_with("-like"));
            assert!(!suite.queries().is_empty());
            let mut names: Vec<&str> = suite.queries().iter().map(|(name, _)| *name).collect();
            let declared = names.len();
            names.sort_unstable();
            names.dedup();
            assert_eq!(names.len(), declared, "a suite repeats a statement name");
            for (name, query) in suite.queries() {
                assert!(!name.is_empty(), "a statement has no name");
                assert!(query.starts_with("analytical | "), "{name}: {query}");
            }
        }
        assert_eq!(AnalyticalSuite::default(), AnalyticalSuite::ClickBench);
    }

    #[test]
    fn the_suites_measure_different_statements() {
        assert_ne!(
            AnalyticalSuite::ClickBench.queries(),
            AnalyticalSuite::TpcH.queries()
        );
        assert_eq!(AnalyticalSuite::ClickBench.queries().len(), 6);
        assert_eq!(AnalyticalSuite::TpcH.queries().len(), 3);
    }
}
