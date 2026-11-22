//! Command-line entry point for the YCSB-like workload.
//!
//! The workload is YCSB-shaped, not an official YCSB driver result. `--json`
//! prints the machine-readable result document that `scripts/bench_report.py`
//! consumes.

use std::process::ExitCode;

use sonic_bench::ycsb_bench::{self, YcsbOptions};

const USAGE: &str = "usage: ycsb_bench [--records N] [--operations N] [--read-percent N] [--seed N] [--data-dir PATH] [--json]";

fn main() -> ExitCode {
    let (options, json) = match parse_options() {
        Ok(parsed) => parsed,
        Err(message) => {
            eprintln!("error: {message}");
            eprintln!("{USAGE}");
            return ExitCode::FAILURE;
        }
    };
    match ycsb_bench::run(&options) {
        Ok(report) => {
            if json {
                print!("{}", ycsb_bench::format_json(&report));
            } else {
                print!("{}", ycsb_bench::format_report(&report));
            }
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::FAILURE
        }
    }
}

fn parse_options() -> Result<(YcsbOptions, bool), String> {
    let mut options = YcsbOptions::default();
    let mut json = false;
    let mut arguments = std::env::args().skip(1);
    while let Some(argument) = arguments.next() {
        let mut value = || {
            arguments
                .next()
                .ok_or_else(|| format!("{argument} needs a value"))
        };
        match argument.as_str() {
            "--records" => {
                options.records = value()?
                    .parse()
                    .map_err(|_| "--records needs a number".to_owned())?;
            }
            "--operations" => {
                options.operations = value()?
                    .parse()
                    .map_err(|_| "--operations needs a number".to_owned())?;
            }
            "--read-percent" => {
                options.read_percent = value()?
                    .parse()
                    .map_err(|_| "--read-percent needs a number".to_owned())?;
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
    if options.records == 0 {
        return Err("--records must be greater than zero".to_owned());
    }
    if options.operations == 0 {
        return Err("--operations must be greater than zero".to_owned());
    }
    if options.read_percent > 100 {
        return Err("--read-percent must be between zero and one hundred".to_owned());
    }
    Ok((options, json))
}
