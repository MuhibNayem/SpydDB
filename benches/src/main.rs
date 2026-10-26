//! Command line entry point of the SonicDB benchmark harness.
//!
//! The binary runs the storage benchmark and reports whether the acceptance
//! criterion of the storage engine was met. It exits with a failure code when
//! the criterion was not met, which lets a continuous integration job gate on
//! it.

use std::process::ExitCode;

use sonic_bench::BenchmarkOptions;
use sonic_bench::storage_bench;

fn main() -> ExitCode {
    let options = match parse_options() {
        Ok(options) => options,
        Err(message) => {
            eprintln!("error: {message}");
            eprintln!(
                "usage: sonic-bench [--records N] [--reads N] [--value-size N] [--pool-pages N] [--data-dir PATH]"
            );
            return ExitCode::FAILURE;
        }
    };

    match storage_bench::run(&options) {
        Ok(report) => {
            print!("{}", storage_bench::format_report(&report));

            if report.passes() {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            }
        }
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::FAILURE
        }
    }
}

/// Read the benchmark settings from the command line.
fn parse_options() -> Result<BenchmarkOptions, String> {
    let mut options = BenchmarkOptions::default();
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
            "--reads" => {
                options.reads = value()?
                    .parse()
                    .map_err(|_| "--reads needs a number".to_owned())?;
            }
            "--value-size" => {
                options.value_size = value()?
                    .parse()
                    .map_err(|_| "--value-size needs a number".to_owned())?;
            }
            "--pool-pages" => {
                options.pool_pages = value()?
                    .parse()
                    .map_err(|_| "--pool-pages needs a number".to_owned())?;
            }
            "--data-dir" => {
                options.data_directory = Some(std::path::PathBuf::from(value()?));
            }
            "--help" | "-h" => {
                println!(
                    "usage: sonic-bench [--records N] [--reads N] [--value-size N] [--pool-pages N] [--data-dir PATH]"
                );
                std::process::exit(0);
            }
            other => return Err(format!("unknown option {other}")),
        }
    }

    if options.records == 0 {
        return Err("--records must be greater than zero".to_owned());
    }
    if options.reads == 0 {
        return Err("--reads must be greater than zero".to_owned());
    }
    if options.pool_pages == 0 {
        return Err("--pool-pages must be greater than zero".to_owned());
    }

    Ok(options)
}
