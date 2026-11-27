//! Live backup and point-in-time recovery (PITR) fire drill on actual disk.
//!
//! Subcommands:
//!   pitr_fire_drill backup  --data-dir DIR --backup-dir DIR --wal-archive-dir DIR --manifest FILE
//!   pitr_fire_drill restore --backup-dir DIR --wal-archive-dir DIR --restore-dir DIR --target-lsn N [--verify-tamper]

use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use sha2::{Digest, Sha256};
use spyd_core::config::SpydConfig;
use spyd_core::types::datum::Value;
use spyd_query::Database;

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("pitr_fire_drill: {error}");
            ExitCode::FAILURE
        }
    }
}

fn run() -> Result<(), String> {
    let mut args = std::env::args().skip(1);
    let subcommand = args
        .next()
        .ok_or_else(|| "expected subcommand: `backup` or `restore`".to_owned())?;
    match subcommand.as_str() {
        "backup" => run_backup(args),
        "restore" => run_restore(args),
        other => Err(format!("unknown subcommand `{other}`")),
    }
}

fn run_backup(mut args: impl Iterator<Item = String>) -> Result<(), String> {
    let mut data_dir: Option<PathBuf> = None;
    let mut backup_dir: Option<PathBuf> = None;
    let mut wal_archive_dir: Option<PathBuf> = None;
    let mut manifest_path: Option<PathBuf> = None;
    while let Some(flag) = args.next() {
        match flag.as_str() {
            "--data-dir" => data_dir = Some(PathBuf::from(next_val(&mut args, "--data-dir")?)),
            "--backup-dir" => {
                backup_dir = Some(PathBuf::from(next_val(&mut args, "--backup-dir")?))
            }
            "--wal-archive-dir" => {
                wal_archive_dir = Some(PathBuf::from(next_val(&mut args, "--wal-archive-dir")?))
            }
            "--manifest" => manifest_path = Some(PathBuf::from(next_val(&mut args, "--manifest")?)),
            other => return Err(format!("unknown flag `{other}`")),
        }
    }
    let data_dir = data_dir.ok_or("--data-dir is required")?;
    let backup_dir = backup_dir.ok_or("--backup-dir is required")?;
    let wal_archive_dir = wal_archive_dir.ok_or("--wal-archive-dir is required")?;
    let manifest_path = manifest_path.ok_or("--manifest is required")?;

    let mut config = SpydConfig::default();
    config.storage.data_dir = data_dir;
    let database = Arc::new(Database::open(&config).map_err(|e| format!("open failed: {e}"))?);

    database
        .execute(
            "create collection ledger { id: u64 primary, account: text, amount: i64, wave: u64 }",
        )
        .map_err(|e| format!("create collection failed: {e}"))?;

    // Wave 1: pre-backup baseline rows (ids 1..=200).
    for id in 1..=200u64 {
        let amount = (id as i64) * 100;
        database
            .execute(&format!(
                "ledger | insert {{ id: {id}, account: \"acct-{id:04}\", amount: {amount}, wave: 1 }}"
            ))
            .map_err(|e| format!("wave 1 insert {id} failed: {e}"))?;
    }

    // Wave 2: 4 concurrent writers inserting ids 201..=600 while live backup runs.
    let active_writes = Arc::new(AtomicUsize::new(0));
    let backup_done = Arc::new(AtomicBool::new(false));
    let mut handles = Vec::new();
    for worker in 0..4u64 {
        let db = Arc::clone(&database);
        let counter = Arc::clone(&active_writes);
        let done = Arc::clone(&backup_done);
        handles.push(thread::spawn(move || -> Result<usize, String> {
            let start = 201 + worker * 100;
            let end = start + 100;
            let mut written_before_backup_finished = 0usize;
            for id in start..end {
                let amount = (id as i64) * 100;
                db.execute(&format!(
                    "ledger | insert {{ id: {id}, account: \"acct-{id:04}\", amount: {amount}, wave: 2 }}"
                ))
                .map_err(|e| format!("wave 2 insert {id} failed: {e}"))?;
                counter.fetch_add(1, Ordering::Release);
                if !done.load(Ordering::Acquire) {
                    written_before_backup_finished += 1;
                }
            }
            Ok(written_before_backup_finished)
        }));
    }

    // Wait until concurrent writers have actively started committing before triggering live backup.
    let wait_start = Instant::now();
    while active_writes.load(Ordering::Acquire) < 40 {
        if wait_start.elapsed() > Duration::from_secs(30) {
            return Err("timed out waiting for concurrent writers to start".to_owned());
        }
        thread::sleep(Duration::from_millis(5));
    }

    let writes_before_backup = active_writes.load(Ordering::Acquire);
    let backup_started = Instant::now();
    database
        .backup_to(&backup_dir)
        .map_err(|e| format!("live backup_to failed: {e}"))?;
    let backup_ms = backup_started.elapsed().as_millis();
    backup_done.store(true, Ordering::Release);
    let writes_after_backup = active_writes.load(Ordering::Acquire);

    for handle in handles {
        handle
            .join()
            .map_err(|_| "writer thread panicked".to_owned())??;
    }

    // Wave 2b: post-backup rows BEFORE PITR target so base_lsn < pitr_lsn < final_lsn
    // is guaranteed (proving WAL replay stops at an exact mid-archive LSN).
    for id in 601..=700u64 {
        let amount = (id as i64) * 100;
        database
            .execute(&format!(
                "ledger | insert {{ id: {id}, account: \"acct-{id:04}\", amount: {amount}, wave: 2 }}"
            ))
            .map_err(|e| format!("wave 2b insert {id} failed: {e}"))?;
    }

    // Capture exact PITR target LSN and checksum after Wave 2b completes (700 rows).
    let pitr_lsn = database.last_lsn();
    let (pitr_row_count, pitr_sha256) = compute_ledger_checksum(&database)?;

    // Wave 3: post-PITR mutations (200 new rows + 1 update to id=1) that must NOT
    // appear in the PITR restore, but MUST appear in the latest restore.
    for id in 701..=900u64 {
        let amount = (id as i64) * 100;
        database
            .execute(&format!(
                "ledger | insert {{ id: {id}, account: \"acct-{id:04}\", amount: {amount}, wave: 3 }}"
            ))
            .map_err(|e| format!("wave 3 insert {id} failed: {e}"))?;
    }
    database
        .execute("ledger | get id=1 | set { amount: 999999 }")
        .map_err(|e| format!("wave 3 update failed: {e}"))?;

    let final_lsn = database.last_lsn();
    let (final_row_count, final_sha256) = compute_ledger_checksum(&database)?;

    // Archive WAL covering both PITR LSN and final LSN.
    let archived_lsn = database
        .archive_wal_to(&wal_archive_dir)
        .map_err(|e| format!("archive_wal_to failed: {e}"))?;

    let backup_manifest: serde_json::Value = serde_json::from_slice(
        &std::fs::read(backup_dir.join("backup.json"))
            .map_err(|e| format!("read backup.json failed: {e}"))?,
    )
    .map_err(|e| format!("parse backup.json failed: {e}"))?;
    let base_lsn = backup_manifest["lsn"]
        .as_u64()
        .ok_or("backup.json missing lsn")?;

    if writes_after_backup <= writes_before_backup {
        return Err(format!(
            "live backup did not overlap with concurrent writes (before={writes_before_backup}, after={writes_after_backup})"
        ));
    }
    if !(base_lsn < pitr_lsn && pitr_lsn < final_lsn) {
        return Err(format!(
            "expected strict LSN ordering base_lsn ({base_lsn}) < pitr_lsn ({pitr_lsn}) < final_lsn ({final_lsn})"
        ));
    }
    if pitr_row_count != 700 || final_row_count != 900 || pitr_sha256 == final_sha256 {
        return Err(format!(
            "unexpected row counts or identical checksums (pitr={pitr_row_count}, final={final_row_count})"
        ));
    }

    let report = serde_json::json!({
        "base_lsn": base_lsn,
        "pitr_lsn": pitr_lsn,
        "final_lsn": final_lsn,
        "archived_lsn": archived_lsn,
        "backup_ms": backup_ms,
        "writes_before_backup": writes_before_backup,
        "writes_after_backup": writes_after_backup,
        "pitr_row_count": pitr_row_count,
        "pitr_sha256": pitr_sha256,
        "final_row_count": final_row_count,
        "final_sha256": final_sha256,
    });
    let pretty = serde_json::to_string_pretty(&report).map_err(|e| e.to_string())?;
    std::fs::write(&manifest_path, &pretty).map_err(|e| format!("write manifest failed: {e}"))?;
    println!("{pretty}");
    Ok(())
}

fn run_restore(mut args: impl Iterator<Item = String>) -> Result<(), String> {
    let mut backup_dir: Option<PathBuf> = None;
    let mut wal_archive_dir: Option<PathBuf> = None;
    let mut restore_dir: Option<PathBuf> = None;
    let mut target_lsn: Option<u64> = None;
    let mut verify_tamper = false;
    while let Some(flag) = args.next() {
        match flag.as_str() {
            "--backup-dir" => {
                backup_dir = Some(PathBuf::from(next_val(&mut args, "--backup-dir")?))
            }
            "--wal-archive-dir" => {
                wal_archive_dir = Some(PathBuf::from(next_val(&mut args, "--wal-archive-dir")?))
            }
            "--restore-dir" => {
                restore_dir = Some(PathBuf::from(next_val(&mut args, "--restore-dir")?))
            }
            "--target-lsn" => {
                target_lsn = Some(
                    next_val(&mut args, "--target-lsn")?
                        .parse::<u64>()
                        .map_err(|e| format!("invalid --target-lsn: {e}"))?,
                )
            }
            "--verify-tamper" => verify_tamper = true,
            other => return Err(format!("unknown flag `{other}`")),
        }
    }
    let backup_dir = backup_dir.ok_or("--backup-dir is required")?;
    let wal_archive_dir = wal_archive_dir.ok_or("--wal-archive-dir is required")?;
    let restore_dir = restore_dir.ok_or("--restore-dir is required")?;
    let target_lsn = target_lsn.ok_or("--target-lsn is required")?;

    let config = SpydConfig::default();

    let mut tamper_rejected = false;
    if verify_tamper {
        let tamper_root = restore_dir.with_extension("tamper-check");
        let tampered_backup = tamper_root.join("backup");
        let tampered_dest = tamper_root.join("dest");
        copy_dir_recursive(&backup_dir, &tampered_backup)?;
        let manifest_file = tampered_backup.join("backup.json");
        let mut bytes = std::fs::read(&manifest_file).map_err(|e| e.to_string())?;
        if let Some(last) = bytes.last_mut() {
            *last ^= 0x01;
        }
        std::fs::write(&manifest_file, &bytes).map_err(|e| e.to_string())?;
        let attempt = Database::restore_to_lsn(
            &tampered_backup,
            &wal_archive_dir,
            &tampered_dest,
            target_lsn,
            &config,
        );
        let _ = std::fs::remove_dir_all(&tamper_root);
        if attempt.is_ok() {
            return Err("tampered backup was NOT rejected by checksum verification".to_owned());
        }
        tamper_rejected = true;
    }

    let started = Instant::now();
    let restored = Database::restore_to_lsn(
        &backup_dir,
        &wal_archive_dir,
        &restore_dir,
        target_lsn,
        &config,
    )
    .map_err(|e| format!("restore_to_lsn({target_lsn}) failed: {e}"))?;
    let restore_ms = started.elapsed().as_millis();

    let (row_count, sha256) = compute_ledger_checksum(&restored)?;
    let report = serde_json::json!({
        "target_lsn": target_lsn,
        "restore_ms": restore_ms,
        "tamper_rejected": tamper_rejected,
        "row_count": row_count,
        "sha256": sha256,
    });
    println!(
        "{}",
        serde_json::to_string_pretty(&report).map_err(|e| e.to_string())?
    );
    Ok(())
}

fn compute_ledger_checksum(database: &Database) -> Result<(usize, String), String> {
    let result = database
        .execute("ledger | pick id, account, amount, wave | sort id")
        .map_err(|e| format!("checksum query failed: {e}"))?;
    let mut hasher = Sha256::new();
    for row in &result.rows {
        if row.len() != 4 {
            return Err(format!("unexpected column count: {}", row.len()));
        }
        let line = format!(
            "{}|{}|{}|{}\n",
            fmt_value(&row[0]),
            fmt_value(&row[1]),
            fmt_value(&row[2]),
            fmt_value(&row[3]),
        );
        hasher.update(line.as_bytes());
    }
    let digest = hasher
        .finalize()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect::<String>();
    Ok((result.rows.len(), digest))
}

fn fmt_value(value: &Value) -> String {
    match value {
        Value::U64(v) => v.to_string(),
        Value::I64(v) => v.to_string(),
        Value::Text(s) => s.to_string(),
        other => format!("{other:?}"),
    }
}

fn next_val(args: &mut impl Iterator<Item = String>, flag: &str) -> Result<String, String> {
    args.next()
        .ok_or_else(|| format!("{flag} requires a value"))
}

fn copy_dir_recursive(src: &Path, dst: &Path) -> Result<(), String> {
    std::fs::create_dir_all(dst).map_err(|e| e.to_string())?;
    for entry in std::fs::read_dir(src).map_err(|e| e.to_string())? {
        let entry = entry.map_err(|e| e.to_string())?;
        let target = dst.join(entry.file_name());
        if entry.file_type().map_err(|e| e.to_string())?.is_dir() {
            copy_dir_recursive(&entry.path(), &target)?;
        } else {
            std::fs::copy(entry.path(), target).map_err(|e| e.to_string())?;
        }
    }
    Ok(())
}
