#![cfg(feature = "failpoints")]

//! Child-process crash points for the deterministic fault matrix.
//!
//! Each case starts a child test process, arms one commit boundary, and lets
//! the process abort there. The parent reopens the store and asserts whether
//! the data or catalog change survived.

use std::path::Path;
use std::process::{Command, Stdio};

use sonic_core::config::{SonicConfig, WalDurability};
use sonic_core::types::datum::Value;
use sonic_query::Database;
use tempfile::TempDir;

const CHILD: &str = "SONIC_FAILPOINT_CHILD";
const POINT: &str = "SONIC_FAILPOINT";
const TEST_NAME: &str = "a_failpoint_crashes_at_each_commit_boundary_and_recovers";

fn config(directory: &Path) -> SonicConfig {
    let mut config = SonicConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    config.wal.durability = WalDurability::Sync;
    config.memtable.max_size_bytes = 256 * 1024;
    config.buffer_pool.pool_size_pages = 128;
    config
}

fn open(directory: &Path) -> Database {
    Database::open(&config(directory)).unwrap()
}

fn child(directory: &Path) -> ! {
    let point = std::env::var(POINT).expect("the child names a failpoint");
    // SAFETY: the child is single-threaded during setup and owns this env var.
    unsafe {
        std::env::remove_var(POINT);
    }
    let database = open(directory);
    database
        .execute("create collection fp { id: u64 primary, value: u64 }")
        .unwrap();
    database
        .execute("fp | insert { id: 1, value: 10 }")
        .unwrap();

    let mut transaction = database.begin();
    if point.contains("ddl") {
        transaction
            .execute(
                &sonic_query::security::Session::system(),
                "create collection fp_ddl { id: u64 primary }",
            )
            .unwrap();
    } else {
        transaction
            .execute(
                &sonic_query::security::Session::system(),
                "fp | insert { id: 2, value: 20 }",
            )
            .unwrap();
    }
    // SAFETY: the child owns this single-threaded test process.
    unsafe {
        std::env::set_var(POINT, point);
    }
    transaction.commit().unwrap();
    std::process::exit(0)
}

#[test]
fn a_failpoint_crashes_at_each_commit_boundary_and_recovers() {
    if std::env::var_os(CHILD).is_some() {
        let directory = std::env::var_os("SONIC_FAILPOINT_DIRECTORY").unwrap();
        child(Path::new(&directory));
    }

    let cases = [
        ("before-data-commit", false, false),
        ("after-data-commit", true, false),
        ("before-wal-commit", false, false),
        ("after-wal-commit", true, false),
        ("before-ddl-commit", false, true),
        ("after-ddl-commit", true, true),
    ];
    for (point, survives, is_ddl) in cases {
        let directory = TempDir::new().unwrap();
        let status = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", TEST_NAME, "--test-threads=1", "--nocapture"])
            .env(CHILD, "1")
            .env(POINT, point)
            .env("SONIC_FAILPOINT_DIRECTORY", directory.path())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .unwrap();
        assert!(!status.success(), "{point} did not abort the child");

        let database = open(directory.path());
        if is_ddl {
            let present = database.execute("fp_ddl | count").is_ok();
            assert_eq!(present, survives, "{point} catalog outcome");
        } else {
            let result = database.execute("fp | get id=2 | count").unwrap();
            let present = matches!(result.rows[0][0], Value::U64(1));
            assert_eq!(present, survives, "{point} row outcome");
        }
    }
}
