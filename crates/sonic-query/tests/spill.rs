//! External-sort tests with a deliberately small memory budget.

use sonic_core::config::{SonicConfig, WalDurability};
use sonic_core::types::datum::Value;
use sonic_query::{Database, Limits, QueryResult};
use tempfile::TempDir;

static SPILL_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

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

fn window_spill_directories() -> Vec<std::path::PathBuf> {
    let prefix = format!("sonicdb-window-spill-{}-", std::process::id());
    std::fs::read_dir(std::env::temp_dir())
        .unwrap()
        .filter_map(|entry| entry.ok())
        .filter(|entry| entry.file_name().to_string_lossy().starts_with(&prefix))
        .map(|entry| entry.path())
        .collect()
}

fn subquery_spill_directories() -> Vec<std::path::PathBuf> {
    let prefix = format!("sonicdb-subquery-spill-{}-", std::process::id());
    std::fs::read_dir(std::env::temp_dir())
        .unwrap()
        .filter_map(|entry| entry.ok())
        .filter(|entry| entry.file_name().to_string_lossy().starts_with(&prefix))
        .map(|entry| entry.path())
        .collect()
}

#[test]
fn a_small_sort_spills_and_merges_the_full_result() {
    let _spill_guard = SPILL_TEST_LOCK.lock().unwrap();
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
    let _spill_guard = SPILL_TEST_LOCK.lock().unwrap();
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

#[test]
fn a_hash_aggregation_spills_groups_and_merges_them() {
    let _spill_guard = SPILL_TEST_LOCK.lock().unwrap();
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
        "create collection aggregate_spill { id: u64 primary, grp: string(120), value: i64 }",
    );
    for id in 0..300u64 {
        run(
            &database,
            &format!("aggregate_spill | insert {{ id: {id}, grp: \"{id:0>100}\", value: 1 }}"),
        );
    }
    let before = spill_directories();
    let result = run(
        &database,
        "aggregate_spill | group by grp | agg count() as n, sum(value) as total | count",
    );
    assert_eq!(result.rows, vec![vec![Value::U64(300)]]);
    let wrong = run(
        &database,
        "aggregate_spill | group by grp | agg count() as n | where n != 1 | count",
    );
    assert_eq!(wrong.rows, vec![vec![Value::U64(0)]]);
    assert_eq!(spill_directories(), before);
}

#[test]
fn a_hash_join_spills_its_build_side_and_joins_each_partition() {
    let _spill_guard = SPILL_TEST_LOCK.lock().unwrap();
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
        "create collection join_spill_left { id: u64 primary, grp: string(200) }",
    );
    run(
        &database,
        "create collection join_spill_right { id: u64 primary, grp: string(200) }",
    );
    for id in 0..500u64 {
        let grp = format!("{id:0>190}");
        run(
            &database,
            &format!("join_spill_left | insert {{ id: {id}, grp: \"{grp}\" }}"),
        );
        run(
            &database,
            &format!("join_spill_right | insert {{ id: {id}, grp: \"{grp}\" }}"),
        );
    }
    run(
        &database,
        "join_spill_left | insert { id: 500, grp: \"left-only\" }",
    );
    run(
        &database,
        "join_spill_right | insert { id: 600, grp: \"right-only\" }",
    );
    let before = spill_directories();
    let joined = run(
        &database,
        "join_spill_left | join join_spill_right on join_spill_left.grp == join_spill_right.grp | count",
    );
    assert_eq!(joined.rows, vec![vec![Value::U64(500)]]);
    let left = run(
        &database,
        "join_spill_left | left_join join_spill_right on join_spill_left.grp == join_spill_right.grp | count",
    );
    assert_eq!(left.rows, vec![vec![Value::U64(501)]]);
    let right = run(
        &database,
        "join_spill_left | right_join join_spill_right on join_spill_left.grp == join_spill_right.grp | count",
    );
    assert_eq!(right.rows, vec![vec![Value::U64(501)]]);
    let full = run(
        &database,
        "join_spill_left | full_join join_spill_right on join_spill_left.grp == join_spill_right.grp | count",
    );
    assert_eq!(full.rows, vec![vec![Value::U64(502)]]);
    let semi = run(
        &database,
        "join_spill_left | semi_join join_spill_right on join_spill_left.grp == join_spill_right.grp | count",
    );
    assert_eq!(semi.rows, vec![vec![Value::U64(500)]]);
    let anti = run(
        &database,
        "join_spill_left | anti_join join_spill_right on join_spill_left.grp == join_spill_right.grp | count",
    );
    assert_eq!(anti.rows, vec![vec![Value::U64(1)]]);
    assert_eq!(spill_directories(), before);
}

#[test]
fn a_window_partition_spills_and_restores_input_order() {
    let _spill_guard = SPILL_TEST_LOCK.lock().unwrap();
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
        "create collection window_spill { id: u64 primary, grp: string(120), value: i64 }",
    );
    for id in 0..300u64 {
        run(
            &database,
            &format!("window_spill | insert {{ id: {id}, grp: \"{id:0>100}\", value: 1 }}"),
        );
    }
    let before = window_spill_directories();
    let first = run(
        &database,
        "window_spill | window row_number() over (partition by grp sort by id) as rn | where rn == 1 | count",
    );
    assert_eq!(first.rows, vec![vec![Value::U64(300)]]);
    let all = run(
        &database,
        "window_spill | window row_number() over (partition by grp sort by id) as rn | count",
    );
    assert_eq!(all.rows, vec![vec![Value::U64(300)]]);
    assert_eq!(window_spill_directories(), before);
}

#[test]
fn an_in_subquery_spills_its_value_set() {
    let _spill_guard = SPILL_TEST_LOCK.lock().unwrap();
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
        "create collection subquery_inner { id: u64 primary, value: string(120) }",
    );
    run(
        &database,
        "create collection subquery_outer { id: u64 primary, value: string(120) }",
    );
    for id in 0..500u64 {
        let value = format!("{id:0>100}");
        run(
            &database,
            &format!("subquery_inner | insert {{ id: {id}, value: \"{value}\" }}"),
        );
        run(
            &database,
            &format!("subquery_outer | insert {{ id: {id}, value: \"{value}\" }}"),
        );
    }
    let before = subquery_spill_directories();
    let result = run(
        &database,
        "subquery_outer | where value in (subquery_inner | pick value) | count",
    );
    assert_eq!(result.rows, vec![vec![Value::U64(500)]]);
    assert_eq!(subquery_spill_directories(), before);
}

#[test]
fn a_sort_under_a_limit_keeps_only_the_rows_the_limit_can_yield() {
    let _spill_guard = SPILL_TEST_LOCK.lock().unwrap();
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
        "create collection bounded { id: u64 primary, body: string(200) }",
    );
    for id in 0..300u64 {
        run(
            &database,
            &format!(
                "bounded | insert {{ id: {id}, body: \"{}\" }}",
                "x".repeat(100)
            ),
        );
    }
    let top = run(&database, "bounded | sort -id | take 3 | pick id");
    assert_eq!(
        top.rows,
        vec![
            vec![Value::U64(299)],
            vec![Value::U64(298)],
            vec![Value::U64(297)]
        ]
    );
    let skipped = run(&database, "bounded | sort id | skip 10 | take 2 | pick id");
    assert_eq!(
        skipped.rows,
        vec![vec![Value::U64(10)], vec![Value::U64(11)]]
    );
}
