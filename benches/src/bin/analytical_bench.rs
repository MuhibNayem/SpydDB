//! Command-line entry point for the ClickBench-like and TPC-H-like analytical
//! workloads.
//!
//! Both suites are unofficial. `--suite clickbench` (the default) measures the
//! six ClickBench-shaped statements; `--suite tpc-h` measures the three
//! TPC-H-shaped statements. `--json` prints the machine-readable result
//! document that `scripts/bench_report.py` consumes.

use std::process::ExitCode;

use sonic_bench::analytical_bench::{self, AnalyticalOptions, AnalyticalSuite};

const USAGE: &str = "usage: analytical_bench [--rows N] [--runs N] [--seed N] [--suite clickbench|tpc-h] [--data-dir PATH] [--json]";

fn main() -> ExitCode {
    let (options, json) = match parse_options() {
        Ok(parsed) => parsed,
        Err(message) => {
            eprintln!("error: {message}");
            eprintln!("{USAGE}");
            return ExitCode::FAILURE;
        }
    };
    match analytical_bench::run(&options) {
        Ok(report) => {
            if json {
                print!("{}", analytical_bench::format_json(&report));
            } else {
                print!("{}", analytical_bench::format_report(&report));
            }
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::FAILURE
        }
    }
}

fn parse_options() -> Result<(AnalyticalOptions, bool), String> {
    let mut options = AnalyticalOptions::default();
    let mut json = false;
    let mut arguments = std::env::args().skip(1);
    while let Some(argument) = arguments.next() {
        let mut value = || {
            arguments
                .next()
                .ok_or_else(|| format!("{argument} needs a value"))
        };
        match argument.as_str() {
            "--rows" => {
                options.rows = value()?
                    .parse()
                    .map_err(|_| "--rows needs a number".to_owned())?;
            }
            "--runs" => {
                options.runs = value()?
                    .parse()
                    .map_err(|_| "--runs needs a number".to_owned())?;
            }
            "--seed" => {
                options.seed = value()?
                    .parse()
                    .map_err(|_| "--seed needs a number".to_owned())?;
            }
            "--suite" => {
                let requested = value()?;
                options.suite = AnalyticalSuite::parse(&requested)
                    .ok_or_else(|| format!("unknown suite {requested}"))?;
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
    if options.rows == 0 {
        return Err("--rows must be greater than zero".to_owned());
    }
    if options.runs == 0 {
        return Err("--runs must be greater than zero".to_owned());
    }
    Ok((options, json))
}
