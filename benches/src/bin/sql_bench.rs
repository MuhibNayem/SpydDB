//! Command-line entry point for the TPC-B-like transaction benchmark.
//!
//! The workload is TPC-B-shaped, not an official TPC-B result. `--json` prints
//! the machine-readable result document that `scripts/bench_report.py`
//! consumes.

use std::process::ExitCode;

use sonic_bench::sql_bench::{self, SqlBenchOptions};

const USAGE: &str =
    "usage: sql_bench [--accounts N] [--transactions N] [--seed N] [--data-dir PATH] [--json]";

fn main() -> ExitCode {
    let (options, json) = match parse_options() {
        Ok(parsed) => parsed,
        Err(message) => {
            eprintln!("error: {message}");
            eprintln!("{USAGE}");
            return ExitCode::FAILURE;
        }
    };

    match sql_bench::run(&options) {
        Ok(report) => {
            if json {
                print!("{}", sql_bench::format_json(&report));
            } else {
                print!("{}", sql_bench::format_report(&report));
            }
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::FAILURE
        }
    }
}

fn parse_options() -> Result<(SqlBenchOptions, bool), String> {
    let mut options = SqlBenchOptions::default();
    let mut json = false;
    let mut arguments = std::env::args().skip(1);

    while let Some(argument) = arguments.next() {
        let mut value = || {
            arguments
                .next()
                .ok_or_else(|| format!("{argument} needs a value"))
        };

        match argument.as_str() {
            "--accounts" => {
                options.accounts = value()?
                    .parse()
                    .map_err(|_| "--accounts needs a number".to_owned())?;
            }
            "--transactions" => {
                options.transactions = value()?
                    .parse()
                    .map_err(|_| "--transactions needs a number".to_owned())?;
            }
            "--seed" => {
                options.seed = value()?
                    .parse()
                    .map_err(|_| "--seed needs a number".to_owned())?;
            }
            "--data-dir" => {
                options.data_directory = Some(std::path::PathBuf::from(value()?));
            }
            "--json" => json = true,
            "--help" | "-h" => {
                println!("{USAGE}");
                std::process::exit(0);
            }
            other => return Err(format!("unknown option {other}")),
        }
    }

    if options.accounts == 0 {
        return Err("--accounts must be greater than zero".to_owned());
    }
    if options.transactions == 0 {
        return Err("--transactions must be greater than zero".to_owned());
    }
    Ok((options, json))
}
