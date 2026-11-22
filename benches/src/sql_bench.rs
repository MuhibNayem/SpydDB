//! A deterministic TPC-B-like transaction benchmark.
//!
//! The workload models a bank branch with checking accounts. Each measured
//! transaction reads and updates one account, one branch, and one teller, then
//! appends a history row before committing. The key sequence is seeded, so two
//! runs with the same options perform the same operations.

use std::path::PathBuf;
use std::time::Instant;

use sonic_core::SonicError;
use sonic_core::SonicResult;
use sonic_core::config::{SonicConfig, WalDurability};
use sonic_core::types::datum::Value;
use sonic_query::security::Session;
use sonic_query::{Database, QueryResult};
use tempfile::TempDir;

use crate::fingerprint::Fingerprint;
use crate::json::Json;
use crate::{Latencies, RESULT_SCHEMA, Rng, format_duration, latency_json};

const BRANCHES: u64 = 10;
const TELLERS: u64 = 10;

/// The wording that marks this workload as unofficial in every document.
const DISCLAIMER: &str = "A seeded, TPC-B-shaped bank transaction over the SonicDB SQL engine. This is \
not an official TPC-B result, not a TPC audit, and not a capacity claim.";

/// Settings for one TPC-B-like run.
#[derive(Debug, Clone)]
pub struct SqlBenchOptions {
    pub accounts: u64,
    pub transactions: u64,
    pub seed: u64,
    pub data_directory: Option<PathBuf>,
}

impl Default for SqlBenchOptions {
    fn default() -> Self {
        Self {
            accounts: 1_000,
            transactions: 1_000,
            seed: 0x5EED_1234_ABCD_0002,
            data_directory: None,
        }
    }
}

/// The outcome of a TPC-B-like run.
#[derive(Debug, Clone)]
pub struct SqlBenchReport {
    pub accounts: u64,
    pub transactions: u64,
    pub seed: u64,
    pub seconds: f64,
    pub latencies: Latencies,
    pub store_bytes: u64,
    /// The digest of every balance the measured transactions read.
    pub fingerprint: String,
}

impl SqlBenchReport {
    pub fn transactions_per_second(&self) -> f64 {
        if self.seconds == 0.0 {
            0.0
        } else {
            self.transactions as f64 / self.seconds
        }
    }
}

/// Run the seeded bank workload.
pub fn run(options: &SqlBenchOptions) -> SonicResult<SqlBenchReport> {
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
    let session = Session::system();

    seed(&database, options.accounts)?;

    let mut rng = Rng::new(options.seed);
    let mut latencies = Latencies::with_capacity(options.transactions as usize);
    let mut fingerprint = Fingerprint::new();
    fingerprint.number(options.accounts);
    fingerprint.number(options.transactions);
    fingerprint.number(options.seed);
    let mut total = 0i64;
    let started = Instant::now();
    for transaction in 0..options.transactions {
        let branch = rng.below(BRANCHES);
        let teller = rng.below(TELLERS);
        let account = rng.below(options.accounts);
        let amount = (rng.below(100) + 1) as i64;
        total += amount;
        let began = Instant::now();
        let mut transaction_handle = database.begin();
        let account_balance = balance(&transaction_handle.execute(
            &session,
            &format!("accounts | get id={account} | pick balance"),
        )?);
        let branch_balance = balance(&transaction_handle.execute(
            &session,
            &format!("branches | get id={branch} | pick balance"),
        )?);
        let teller_balance = balance(&transaction_handle.execute(
            &session,
            &format!("tellers | get id={teller} | pick balance"),
        )?);
        transaction_handle.execute(
            &session,
            &format!(
                "accounts | get id={account} | set {{ balance: {} }}",
                account_balance + amount
            ),
        )?;
        transaction_handle.execute(
            &session,
            &format!(
                "branches | get id={branch} | set {{ balance: {} }}",
                branch_balance + amount
            ),
        )?;
        transaction_handle.execute(
            &session,
            &format!(
                "tellers | get id={teller} | set {{ balance: {} }}",
                teller_balance + amount
            ),
        )?;
        transaction_handle.execute(
            &session,
            &format!(
                "history | insert {{ id: {transaction}, account_id: {account}, amount: {amount} }}"
            ),
        )?;
        transaction_handle.commit()?;
        latencies.record(began.elapsed().as_nanos() as u64);
        // The digest is built after the transaction is timed and committed, so
        // it costs nothing per operation beyond a few hash rounds.
        fingerprint.number(account);
        fingerprint.number(branch);
        fingerprint.number(teller);
        fingerprint.number(amount.unsigned_abs());
        fingerprint.number(account_balance.unsigned_abs());
        fingerprint.number(branch_balance.unsigned_abs());
        fingerprint.number(teller_balance.unsigned_abs());
    }
    let seconds = started.elapsed().as_secs_f64();
    for (collection, field) in [
        ("accounts", "balance"),
        ("branches", "balance"),
        ("tellers", "balance"),
        ("history", "amount"),
    ] {
        let observed = sum(database.execute(&format!("{collection} | pick {field}"))?);
        if observed != total {
            return Err(SonicError::Internal(format!(
                "{collection}.{field} sums to {observed}, but the workload moved {total}"
            )));
        }
    }
    Ok(SqlBenchReport {
        accounts: options.accounts,
        transactions: options.transactions,
        seed: options.seed,
        seconds,
        latencies,
        store_bytes: directory_size(directory),
        fingerprint: fingerprint.finish(),
    })
}

fn seed(database: &Database, accounts: u64) -> SonicResult<()> {
    database.execute("create collection accounts { id: u64 primary, balance: i64 not_null }")?;
    database.execute("create collection branches { id: u64 primary, balance: i64 not_null }")?;
    database.execute("create collection tellers { id: u64 primary, balance: i64 not_null }")?;
    database.execute(
        "create collection history {
            id: u64 primary,
            account_id: u64 not_null,
            amount: i64 not_null
        }",
    )?;

    let branch_rows = (0..BRANCHES)
        .map(|id| format!("{{ id: {id}, balance: 0 }}"))
        .collect::<Vec<_>>()
        .join(",");
    database.execute(&format!("branches | insert [{branch_rows}]"))?;
    let teller_rows = (0..TELLERS)
        .map(|id| format!("{{ id: {id}, balance: 0 }}"))
        .collect::<Vec<_>>()
        .join(",");
    database.execute(&format!("tellers | insert [{teller_rows}]"))?;
    let account_rows = (0..accounts)
        .map(|id| format!("{{ id: {id}, balance: 0 }}"))
        .collect::<Vec<_>>()
        .join(",");
    database.execute(&format!("accounts | insert [{account_rows}]"))?;
    Ok(())
}

fn balance(result: &QueryResult) -> i64 {
    match result.rows.first().and_then(|row| row.first()) {
        Some(Value::I64(value)) => *value,
        value => panic!("expected a balance, got {value:?}"),
    }
}

fn sum(result: QueryResult) -> i64 {
    result
        .rows
        .iter()
        .map(|row| match row.first() {
            Some(Value::I64(value)) => *value,
            value => panic!("expected a balance, got {value:?}"),
        })
        .sum()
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

/// Render a report in a stable, line-oriented form.
pub fn format_report(report: &SqlBenchReport) -> String {
    format!(
        "TPC-B-like: accounts={} transactions={} seconds={:.3} tps={:.2} p50={} p95={} p99={} store_bytes={}\n",
        report.accounts,
        report.transactions,
        report.seconds,
        report.transactions_per_second(),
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
pub fn format_json(report: &SqlBenchReport) -> String {
    let document = Json::Object(vec![
        ("schema", Json::text(RESULT_SCHEMA)),
        ("benchmark", Json::text("tpc_b_like")),
        ("label", Json::text("TPC-B-like")),
        ("format", Json::text("tpc-b-like")),
        ("official", Json::Bool(false)),
        ("certification", Json::text("none")),
        ("disclaimer", Json::text(DISCLAIMER)),
        (
            "parameters",
            Json::Object(vec![
                ("accounts", Json::Integer(report.accounts)),
                ("transactions", Json::Integer(report.transactions)),
                ("seed", Json::Integer(report.seed)),
            ]),
        ),
        (
            "counters",
            Json::Object(vec![
                ("work_units", Json::Integer(report.transactions)),
                ("unit", Json::text("transactions")),
                ("seconds", Json::Real(report.seconds)),
                ("per_second", Json::Real(report.transactions_per_second())),
            ]),
        ),
        ("latency", latency_json(&report.latencies)),
        ("store_bytes", Json::Integer(report.store_bytes)),
        ("fingerprint", Json::text(report.fingerprint.clone())),
    ]);
    format!("{}\n", document.render())
}
