//! End-to-end tests for the embedded CLI path.

use std::io::Write;
use std::process::{Command, Stdio};

use tempfile::TempDir;

fn run(directory: &TempDir, query: &str) -> String {
    let output = Command::new(env!("CARGO_BIN_EXE_sonic-cli"))
        .args([
            "--embedded",
            "--data",
            directory.path().to_str().unwrap(),
            "--query",
            query,
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "embedded CLI failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

#[test]
fn embedded_mode_creates_inserts_and_reads_a_store() {
    let directory = TempDir::new().unwrap();
    assert!(
        run(
            &directory,
            "create collection embedded { id: u64 primary, name: string(40) }"
        )
        .contains("created collection")
    );
    assert!(
        run(
            &directory,
            "embedded | insert [{ id: 1, name: \"Ada\" }, { id: 2, name: \"Grace\" }]"
        )
        .contains("2 rows affected")
    );
    let output = run(&directory, "embedded | sort id | pick id, name");
    assert!(output.contains("id\tname"), "{output}");
    assert!(output.contains("1\tAda"), "{output}");
    assert!(output.contains("2\tGrace"), "{output}");
}

#[test]
fn interactive_mode_runs_several_statements_on_one_connection() {
    let directory = TempDir::new().unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_sonic-cli"))
        .args([
            "--embedded",
            "--interactive",
            "--data",
            directory.path().to_str().unwrap(),
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    input
        .write_all(
            b"create collection shell { id: u64 primary }\n\
              shell | insert { id: 1 }\n\
              shell | count\n\
              :quit\n",
        )
        .unwrap();
    drop(input);
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(stdout.contains("created collection shell"), "{stdout}");
    assert!(stdout.contains("1 rows affected"), "{stdout}");
    assert!(stdout.contains("count\n1"), "{stdout}");
}

#[test]
fn dump_and_restore_round_trip_a_collection() {
    let source = TempDir::new().unwrap();
    let destination = TempDir::new().unwrap();
    let dump = source.path().join("dump.json");
    run(
        &source,
        "create collection dump_items { id: u64 primary, name: string(40) }",
    );
    run(
        &source,
        "dump_items | insert [{ id: 1, name: \"Ada\" }, { id: 2, name: \"Grace\" }]",
    );
    let dumped = Command::new(env!("CARGO_BIN_EXE_sonic-cli"))
        .args([
            "--embedded",
            "--data",
            source.path().to_str().unwrap(),
            "--dump",
            dump.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        dumped.status.success(),
        "{}",
        String::from_utf8_lossy(&dumped.stderr)
    );
    let restored = Command::new(env!("CARGO_BIN_EXE_sonic-cli"))
        .args([
            "--embedded",
            "--data",
            destination.path().to_str().unwrap(),
            "--restore",
            dump.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        restored.status.success(),
        "{}",
        String::from_utf8_lossy(&restored.stderr)
    );
    let output = run(&destination, "dump_items | sort id | pick id, name");
    assert!(output.contains("1\tAda"), "{output}");
    assert!(output.contains("2\tGrace"), "{output}");
}

#[test]
fn sql_dump_and_restore_round_trip_a_collection() {
    let source = TempDir::new().unwrap();
    let destination = TempDir::new().unwrap();
    let dump = source.path().join("dump.sql");
    run(
        &source,
        "create collection sql_items { id: u64 primary, name: string(40) }",
    );
    run(
        &source,
        "sql_items | insert [{ id: 1, name: \"Ada\" }, { id: 2, name: \"Grace\" }]",
    );
    let dumped = Command::new(env!("CARGO_BIN_EXE_sonic-cli"))
        .args([
            "--embedded",
            "--data",
            source.path().to_str().unwrap(),
            "--dump-sql",
            dump.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        dumped.status.success(),
        "{}",
        String::from_utf8_lossy(&dumped.stderr)
    );
    let sql = std::fs::read_to_string(&dump).unwrap();
    assert!(sql.contains("CREATE TABLE"), "{sql}");
    assert!(sql.contains("INSERT INTO"), "{sql}");
    let restored = Command::new(env!("CARGO_BIN_EXE_sonic-cli"))
        .args([
            "--embedded",
            "--data",
            destination.path().to_str().unwrap(),
            "--restore-sql",
            dump.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        restored.status.success(),
        "{}",
        String::from_utf8_lossy(&restored.stderr)
    );
    let output = run(&destination, "sql_items | sort id | pick id, name");
    assert!(output.contains("1\tAda"), "{output}");
    assert!(output.contains("2\tGrace"), "{output}");
}

#[test]
fn dump_and_restore_round_trip_constraints_roles_and_views() {
    let source = TempDir::new().unwrap();
    let destination = TempDir::new().unwrap();
    let dump = source.path().join("dump.json");
    run(
        &source,
        "create collection dump_parent { id: u64 primary, name: string(40) }",
    );
    run(
        &source,
        "create collection dump_child { id: u64 primary, parent_id: u64, foreign key fk_parent (parent_id) references dump_parent (id) }",
    );
    run(&source, "create type dump_pair as { a: u64, b: text }");
    run(
        &source,
        "create collection dump_typed { id: u64 primary, pair: dump_pair }",
    );
    run(&source, "create sequence dump_seq");
    run(&source, "nextval dump_seq");
    run(&source, "nextval dump_seq");
    run(
        &source,
        "policy dump_policy on dump_parent { filter: id == 1 }",
    );
    run(&source, "dump_parent | insert { id: 1, name: \"parent\" }");
    run(
        &source,
        "dump_typed | insert { id: 1, pair: { a: 7, b: \"value\" } }",
    );
    run(&source, "dump_child | insert { id: 1, parent_id: 1 }");
    run(
        &source,
        "create role dump_reader { grant select on collection(dump_parent) }",
    );
    run(&source, "create view dump_view as dump_parent | pick id");
    let dumped = Command::new(env!("CARGO_BIN_EXE_sonic-cli"))
        .args([
            "--embedded",
            "--data",
            source.path().to_str().unwrap(),
            "--dump",
            dump.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        dumped.status.success(),
        "{}",
        String::from_utf8_lossy(&dumped.stderr)
    );
    let restored = Command::new(env!("CARGO_BIN_EXE_sonic-cli"))
        .args([
            "--embedded",
            "--data",
            destination.path().to_str().unwrap(),
            "--restore",
            dump.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        restored.status.success(),
        "{}",
        String::from_utf8_lossy(&restored.stderr)
    );
    let child = run(&destination, "dump_child | count");
    assert!(child.contains("1"), "{child}");
    let view = run(&destination, "dump_view | count");
    assert!(view.contains("1"), "{view}");
    let typed = run(&destination, "dump_typed | pick pair");
    assert!(typed.contains("7") && typed.contains("value"), "{typed}");
    let sequence = run(&destination, "nextval dump_seq");
    assert!(sequence.contains("3"), "{sequence}");
}

#[test]
fn a_format_one_dump_still_restores_sequences() {
    let source = TempDir::new().unwrap();
    let destination = TempDir::new().unwrap();
    let dump = source.path().join("legacy.json");
    std::fs::write(
        &dump,
        r#"{
            "format": 1,
            "schemas": [],
            "collections": [],
            "sequences": ["create sequence legacy_seq"]
        }"#,
    )
    .unwrap();
    let restored = Command::new(env!("CARGO_BIN_EXE_sonic-cli"))
        .args([
            "--embedded",
            "--data",
            destination.path().to_str().unwrap(),
            "--restore",
            dump.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        restored.status.success(),
        "{}",
        String::from_utf8_lossy(&restored.stderr)
    );
    let sequence = run(&destination, "nextval legacy_seq");
    assert!(sequence.contains("1"), "{sequence}");
}

#[cfg(unix)]
#[test]
fn storage_maintenance_rotates_and_retires_a_key() {
    use std::os::unix::fs::OpenOptionsExt;

    let directory = TempDir::new().unwrap();
    let data = directory.path().join("data");
    let first = directory.path().join("first.key");
    let second = directory.path().join("second.key");
    for (path, byte) in [(&first, 0x31u8), (&second, 0x32u8)] {
        let mut file = std::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(path)
            .unwrap();
        use std::io::Write as _;
        file.write_all(&[byte; 32]).unwrap();
    }
    let data = data.to_str().unwrap();
    let first = first.to_str().unwrap();
    let second = second.to_str().unwrap();

    let create = Command::new(env!("CARGO_BIN_EXE_sonic-cli"))
        .args([
            "--embedded",
            "--data",
            data,
            "--storage-key",
            first,
            "--query",
            "create collection rotated { id: u64 primary }",
        ])
        .output()
        .unwrap();
    assert!(
        create.status.success(),
        "{}",
        String::from_utf8_lossy(&create.stderr)
    );

    let insert = Command::new(env!("CARGO_BIN_EXE_sonic-cli"))
        .args([
            "--embedded",
            "--data",
            data,
            "--storage-key",
            first,
            "--query",
            "rotated | insert { id: 1 }",
        ])
        .output()
        .unwrap();
    assert!(
        insert.status.success(),
        "{}",
        String::from_utf8_lossy(&insert.stderr)
    );

    let maintenance = Command::new(env!("CARGO_BIN_EXE_sonic-cli"))
        .args([
            "--embedded",
            "--data",
            data,
            "--storage-key",
            second,
            "--old-storage-key",
            first,
            "--rotate-storage",
            "--retire-storage-keys",
        ])
        .output()
        .unwrap();
    assert!(
        maintenance.status.success(),
        "{}",
        String::from_utf8_lossy(&maintenance.stderr)
    );

    let read = Command::new(env!("CARGO_BIN_EXE_sonic-cli"))
        .args([
            "--embedded",
            "--data",
            data,
            "--storage-key",
            second,
            "--query",
            "rotated | count",
        ])
        .output()
        .unwrap();
    assert!(
        read.status.success(),
        "{}",
        String::from_utf8_lossy(&read.stderr)
    );
    assert!(String::from_utf8_lossy(&read.stdout).contains("1"));
}
