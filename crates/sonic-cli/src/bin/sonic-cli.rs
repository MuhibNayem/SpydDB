//! A one-shot SonicWire command-line client.
//!
//! Prefer `SONIC_TOKEN` over `--token`: process arguments are visible to other
//! users on the host. TLS verification requires both `--ca` and a server name
//! that appears in the certificate.

use std::path::PathBuf;
use std::process::ExitCode;

use sonic_cli::Client;
use sonic_core::config::SonicConfig;
use sonic_core::types::datum::Value;
use sonic_query::Database;
use sonic_query::security::Session;
use sonic_storage::StorageEngine;

struct Options {
    address: String,
    token: Option<String>,
    ca: Option<PathBuf>,
    server_name: Option<String>,
    query: Option<String>,
    embedded: bool,
    interactive: bool,
    data: PathBuf,
    keyring: Option<PathBuf>,
    rotate_keyring: bool,
    retire_old_keys: bool,
    storage_key: Option<PathBuf>,
    old_storage_keys: Vec<PathBuf>,
    rotate_storage: bool,
    retire_storage_keys: bool,
    rebuild_to: Option<PathBuf>,
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("sonic-cli: {error}");
            ExitCode::FAILURE
        }
    }
}

fn storage_config(options: &Options) -> SonicConfig {
    let mut configuration = SonicConfig::default();
    configuration.storage.data_dir = options.data.clone();
    configuration.storage.encryption_key_path = options.storage_key.clone();
    configuration.storage.encryption_old_key_paths = options.old_storage_keys.clone();
    configuration
}

fn run() -> Result<(), String> {
    let options = options()?;
    if let Some(destination) = &options.rebuild_to {
        if !options.embedded {
            return Err("storage maintenance needs --embedded".to_owned());
        }
        let source_config = storage_config(&options);
        let mut destination_config = source_config.clone();
        destination_config.storage.data_dir = destination.clone();
        destination_config.storage.encryption_old_key_paths.clear();
        destination_config.storage.read_only = false;
        destination_config.wal.wal_dir = None;
        let source = StorageEngine::open(&source_config).map_err(|error| error.to_string())?;
        let copied = source
            .rebuild_into(destination, &destination_config)
            .map_err(|error| error.to_string())?;
        for name in ["audit.log", "backup.json"] {
            let from = options.data.join(name);
            if from.is_file() {
                std::fs::copy(&from, destination.join(name))
                    .map_err(|error| format!("cannot copy {}: {error}", from.display()))?;
            }
        }
        println!("copied keys: {copied}");
        return Ok(());
    }
    if options.rotate_storage || options.retire_storage_keys {
        if !options.embedded {
            return Err("storage maintenance needs --embedded".to_owned());
        }
        let mut engine =
            StorageEngine::open(&storage_config(&options)).map_err(|error| error.to_string())?;
        if options.rotate_storage {
            let key = options
                .storage_key
                .as_ref()
                .ok_or_else(|| "--storage-key is required for --rotate-storage".to_owned())?;
            let pages = engine
                .rotate_storage_key_from_file(key)
                .map_err(|error| error.to_string())?;
            println!("re-encrypted pages: {pages}");

            engine.close().map_err(|error| error.to_string())?;
            engine
                .purge_closed_wal()
                .map_err(|error| error.to_string())?;
            drop(engine);

            let mut reopened = StorageEngine::open(&storage_config(&options))
                .map_err(|error| error.to_string())?;
            if options.retire_storage_keys {
                let retired = reopened
                    .retire_old_storage_keys()
                    .map_err(|error| error.to_string())?;
                println!("retired storage keys: {retired}");
            }
            reopened.close().map_err(|error| error.to_string())?;
            return Ok(());
        }
        if options.retire_storage_keys {
            let retired = engine
                .retire_old_storage_keys()
                .map_err(|error| error.to_string())?;
            println!("retired storage keys: {retired}");
        }
        engine.close().map_err(|error| error.to_string())?;
        return Ok(());
    }
    if options.rotate_keyring || options.retire_old_keys {
        if !options.embedded {
            return Err("key operations need --embedded".to_owned());
        }
        let keyring = options
            .keyring
            .ok_or_else(|| "--keyring is required for key operations".to_owned())?;
        let mut configuration = SonicConfig::default();
        configuration.storage.data_dir = options.data;
        configuration.storage.encryption_key_path = options.storage_key;
        configuration.storage.encryption_old_key_paths = options.old_storage_keys;
        configuration.security.column_encryption_enabled = true;
        configuration.security.master_key_path = Some(keyring.display().to_string());
        let database = Database::open(&configuration).map_err(|error| error.to_string())?;
        if options.rotate_keyring {
            let active = database
                .rotate_keyring()
                .map_err(|error| error.to_string())?;
            println!("active encryption key: {active}");
        }
        if options.retire_old_keys {
            let retired = database
                .retire_old_keys()
                .map_err(|error| error.to_string())?;
            println!("retired encryption keys: {retired}");
        }
        return Ok(());
    }
    if options.interactive {
        return interactive(options);
    }
    let sql = match &options.query {
        Some(query) => query.clone(),
        None => {
            let mut query = String::new();
            std::io::Read::read_to_string(&mut std::io::stdin(), &mut query)
                .map_err(|error| format!("the query cannot be read: {error}"))?;
            query
        }
    };
    if options.embedded {
        let configuration = storage_config(&options);
        let database = Database::open(&configuration).map_err(|error| error.to_string())?;
        let result = database
            .execute_as(&Session::system(), &sql)
            .map_err(|error| error.to_string())?;
        print_rows(
            result
                .columns
                .iter()
                .map(|column| column.name.clone())
                .collect(),
            &result.rows,
            result.message,
            result.affected,
        );
        return Ok(());
    }
    let token = options
        .token
        .ok_or_else(|| "no token supplied; set SONIC_TOKEN or pass --token".to_owned())?;
    let mut client = Client::connect(
        &options.address,
        &token,
        options.ca.as_deref(),
        options.server_name.as_deref(),
    )
    .map_err(|error| error.to_string())?;
    let outcome = client.execute(&sql).map_err(|error| error.to_string())?;
    print_rows(
        outcome
            .columns
            .iter()
            .map(|column| column.name.clone())
            .collect(),
        &outcome.rows,
        outcome.message,
        outcome.affected,
    );
    Ok(())
}

fn interactive(options: Options) -> Result<(), String> {
    if options.embedded {
        let configuration = storage_config(&options);
        let database = Database::open(&configuration).map_err(|error| error.to_string())?;
        repl(|sql| {
            database
                .execute_as(&Session::system(), sql)
                .map(|result| {
                    print_rows(
                        result
                            .columns
                            .iter()
                            .map(|column| column.name.clone())
                            .collect(),
                        &result.rows,
                        result.message,
                        result.affected,
                    );
                })
                .map_err(|error| error.to_string())
        })
    } else {
        let token = options
            .token
            .ok_or_else(|| "no token supplied; set SONIC_TOKEN or pass --token".to_owned())?;
        let mut client = Client::connect(
            &options.address,
            &token,
            options.ca.as_deref(),
            options.server_name.as_deref(),
        )
        .map_err(|error| error.to_string())?;
        repl(|sql| {
            client
                .execute(sql)
                .map(|outcome| {
                    print_rows(
                        outcome
                            .columns
                            .iter()
                            .map(|column| column.name.clone())
                            .collect(),
                        &outcome.rows,
                        outcome.message,
                        outcome.affected,
                    );
                })
                .map_err(|error| error.to_string())
        })
    }
}

fn repl(mut execute: impl FnMut(&str) -> Result<(), String>) -> Result<(), String> {
    use std::io::{BufRead, Write};
    let stdin = std::io::stdin();
    let mut input = stdin.lock();
    println!("SonicDB interactive shell. Type :help for commands.");
    loop {
        print!("sonic> ");
        std::io::stdout()
            .flush()
            .map_err(|error| format!("the prompt cannot be written: {error}"))?;
        let mut line = String::new();
        let read = input
            .read_line(&mut line)
            .map_err(|error| format!("the input cannot be read: {error}"))?;
        if read == 0 {
            break;
        }
        let statement = line.trim();
        if statement.is_empty() {
            continue;
        }
        match statement {
            ":quit" | ":exit" | "\\q" => break,
            ":help" => {
                println!(
                    "  :help, :quit\n  any other line is sent as one SonicQL statement\n  \
                     multi-line statements are not supported in the shell; use --query for those"
                );
            }
            _ => {
                if let Err(error) = execute(statement) {
                    eprintln!("error: {error}");
                }
            }
        }
    }
    Ok(())
}

fn print_rows(columns: Vec<String>, rows: &[Vec<Value>], message: Option<String>, affected: u64) {
    if !columns.is_empty() {
        println!("{}", columns.join("\t"));
    }
    for row in rows {
        println!(
            "{}",
            row.iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join("\t")
        );
    }
    if let Some(message) = message {
        println!("{message}");
    }
    if affected > 0 {
        println!("{affected} rows affected");
    }
}

fn options() -> Result<Options, String> {
    let mut arguments = std::env::args().skip(1);
    let mut address =
        std::env::var("SONIC_ADDRESS").unwrap_or_else(|_| "127.0.0.1:5433".to_owned());
    let mut token = std::env::var("SONIC_TOKEN").ok();
    let mut ca = None;
    let mut server_name = None;
    let mut query = None;
    let mut embedded = false;
    let mut keyring = None;
    let mut rotate_keyring = false;
    let mut retire_old_keys = false;
    let mut storage_key = None;
    let mut old_storage_keys = Vec::new();
    let mut rotate_storage = false;
    let mut retire_storage_keys = false;
    let mut rebuild_to = None;
    let mut interactive = false;
    let mut data = std::env::var("SONIC_DATA_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("sonic-data"));
    while let Some(argument) = arguments.next() {
        match argument.as_str() {
            "--address" => address = next(&mut arguments, "--address")?,
            "--token" => token = Some(next(&mut arguments, "--token")?),
            "--ca" => ca = Some(PathBuf::from(next(&mut arguments, "--ca")?)),
            "--server-name" => server_name = Some(next(&mut arguments, "--server-name")?),
            "--query" => query = Some(next(&mut arguments, "--query")?),
            "--embedded" => embedded = true,
            "--keyring" => keyring = Some(PathBuf::from(next(&mut arguments, "--keyring")?)),
            "--rotate-keyring" => rotate_keyring = true,
            "--retire-old-keys" => retire_old_keys = true,
            "--storage-key" => {
                storage_key = Some(PathBuf::from(next(&mut arguments, "--storage-key")?))
            }
            "--old-storage-key" => {
                old_storage_keys.push(PathBuf::from(next(&mut arguments, "--old-storage-key")?))
            }
            "--rotate-storage" => rotate_storage = true,
            "--retire-storage-keys" => retire_storage_keys = true,
            "--rebuild-to" => {
                rebuild_to = Some(PathBuf::from(next(&mut arguments, "--rebuild-to")?))
            }
            "--interactive" | "-i" => interactive = true,
            "--data" => data = PathBuf::from(next(&mut arguments, "--data")?),
            "--help" | "-h" => {
                println!(
                    "usage: sonic-cli --embedded --data DIR --query SQL\n\
                     or:    sonic-cli [--address HOST:PORT] [--ca FILE --server-name NAME] --query SQL\n\
                     or:    sonic-cli --embedded --data DIR --interactive\n\
                     token: --token or SONIC_TOKEN (preferred) when not embedded
                     keys:  --embedded --data DIR --keyring FILE --rotate-keyring
                            or --retire-old-keys
                     storage: --embedded --data DIR --storage-key FILE [--old-storage-key FILE]
                              [--rotate-storage] [--retire-storage-keys]
                              [--rebuild-to DIR]"
                );
                std::process::exit(0);
            }
            other => return Err(format!("unknown option `{other}`")),
        }
    }
    if ca.is_some() && server_name.is_none() {
        return Err("TLS needs --server-name as well as --ca".to_owned());
    }
    if !embedded && token.is_none() {
        return Err("no token supplied; set SONIC_TOKEN or pass --token".to_owned());
    }
    Ok(Options {
        address,
        token,
        ca,
        server_name,
        query,
        embedded,
        interactive,
        data,
        keyring,
        rotate_keyring,
        retire_old_keys,
        storage_key,
        old_storage_keys,
        rotate_storage,
        retire_storage_keys,
        rebuild_to,
    })
}

fn next(arguments: &mut impl Iterator<Item = String>, option: &str) -> Result<String, String> {
    arguments
        .next()
        .ok_or_else(|| format!("{option} needs a value"))
}
