//! The acceptance measurement of Phase 1.
//!
//! The exit criterion of Phase 1 is a point-read latency below five hundred
//! microseconds at the ninety-ninth percentile, measured on a store that holds
//! a million records. The measurement runs here so that `cargo bench` reports
//! the outcome of the criterion, and the run fails when the criterion is not
//! met.
//!
//! The measurement is slow by design: it writes a million records, flushes
//! them into the row store, and then reads two hundred thousand of them back.
//! It is a separate target from the microbenchmarks so that the fast ones stay
//! fast.

use std::process::ExitCode;

use sonic_bench::BenchmarkOptions;
use sonic_bench::storage_bench;

fn main() -> ExitCode {
    let mut options = BenchmarkOptions::default();

    if let Some(value) = option_value("--records") {
        match value.parse() {
            Ok(records) => options.records = records,
            Err(_) => {
                eprintln!("error: --records needs a number");
                return ExitCode::FAILURE;
            }
        }
    }

    if let Some(value) = option_value("--reads") {
        match value.parse() {
            Ok(reads) => options.reads = reads,
            Err(_) => {
                eprintln!("error: --reads needs a number");
                return ExitCode::FAILURE;
            }
        }
    }

    match storage_bench::run(&options) {
        Ok(report) => {
            print!("{}", storage_bench::format_report(&report));

            if report.passes() {
                ExitCode::SUCCESS
            } else {
                eprintln!("error: the point-read latency budget was not met");
                ExitCode::FAILURE
            }
        }
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::FAILURE
        }
    }
}

/// Read the value that follows the given option on the command line.
fn option_value(name: &str) -> Option<String> {
    let mut arguments = std::env::args().skip(1);

    while let Some(argument) = arguments.next() {
        if argument == name {
            return arguments.next();
        }
    }

    None
}
