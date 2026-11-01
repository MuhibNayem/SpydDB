//! External-sort tests with a deliberately small memory budget.

use sonic_core::config::{SonicConfig, WalDurability};
use sonic_core::types::datum::Value;
use sonic_query::{Database, Limits, QueryResult};
use tempfile::TempDir;

fn config(directory: &std::path::Path) -> SonicConfig {
    let mut config = SonicConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    config.wal.durability = WalDurability::Async;
    config
}

fn run(database: &Database, source: &str) -> QueryResult {
    database
        .execute(source)
        .unwrap_or_else(|error| panic!("{source}: {error}"))
}

fn spill_directories() -> Vec<std::path::PathBuf> {
    let prefix = format!("sonicdb-spill-{}-", std::process::id());
    std::fs::read_dir(std::env::temp_dir())
        .unwrap()
        .filter_map(|entry| entry.ok())
        .filter(|entry| entry.file_name().to_string_lossy().starts_with(&prefix))
        .map(|entry| entry.path())
        .collect()
}

#[test]
fn a_small_sort_spills_and_merges_the_full_result() {
    let directory = TempDir::new().unwrap();
    let database = Database::open_with(
        &config(directory.path()),
        Limits {
            max_query_memory: 32768,
            ..Limits::default()
        },
    )
    .unwrap();
    run(
        &database,
        "create collection spilled { id: u64 primary, body: string(200) }",
    );
    for id in 0..300u64 {
        run(
            &database,
            &format!(
                "spilled | insert {{ id: {id}, body: \"{}\" }}",
                "x".repeat(100)
            ),
        );
    }
    let before = spill_directories();
    let ids = run(&database, "spilled | sort -id | pick id");
    assert_eq!(ids.rows.len(), 300);
    assert_eq!(ids.rows[0], vec![Value::U64(299)]);
    assert_eq!(ids.rows[299], vec![Value::U64(0)]);
    let first = run(&database, "spilled | sort id | take 3 | pick id");
    assert_eq!(
        first.rows,
        vec![
            vec![Value::U64(0)],
            vec![Value::U64(1)],
            vec![Value::U64(2)]
        ]
    );
    assert_eq!(spill_directories(), before);
}

#[test]
fn a_sort_that_cannot_fit_one_row_still_fails_closed() {
    let directory = TempDir::new().unwrap();
    let database = Database::open_with(
        &config(directory.path()),
        Limits {
            max_query_memory: 8,
            ..Limits::default()
        },
    )
    .unwrap();
    run(
        &database,
        "create collection tiny { id: u64 primary, body: string(20) }",
    );
    run(&database, "tiny | insert { id: 1, body: \"too large\" }");
    let error = database.execute("tiny | sort body | pick id").unwrap_err();
    assert!(error.to_string().contains("memory"), "{error}");
}
