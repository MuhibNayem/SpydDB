//! End-to-end encrypted-field tests.

use sonic_core::config::SonicConfig;
use sonic_core::types::datum::Value;
use sonic_query::{Database, Keyring};
use tempfile::TempDir;

fn config(directory: &std::path::Path, keyring: &std::path::Path) -> SonicConfig {
    let mut config = SonicConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    config.security.column_encryption_enabled = true;
    config.security.master_key_path = Some(keyring.display().to_string());
    config
}

#[test]
fn an_encrypted_field_round_trips_and_reopens_without_plaintext_on_disk() {
    let directory = TempDir::new().unwrap();
    let keyring_path = directory.path().join("keys.json");
    let keyring = Keyring::generate().unwrap();
    keyring.save(&keyring_path).unwrap();
    let database = Database::open(&config(directory.path(), &keyring_path)).unwrap();
    database
        .execute("create collection people { id: u64 primary, ssn: string(20) encrypted }")
        .unwrap();
    database
        .execute("people | insert { id: 1, ssn: \"123-45-6789\" }")
        .unwrap();
    assert_eq!(
        database
            .execute("people | get id=1 | pick ssn")
            .unwrap()
            .rows,
        vec![vec![Value::String(std::sync::Arc::from("123-45-6789"))]]
    );

    let mut found_plaintext = false;
    for entry in database
        .engine()
        .range(&[0x02], None, 4_096)
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
    {
        if entry.1.windows(11).any(|window| window == b"123-45-6789") {
            found_plaintext = true;
        }
    }
    assert!(!found_plaintext, "the plaintext reached the store");
    drop(database);

    let reopened = Database::open(&config(directory.path(), &keyring_path)).unwrap();
    assert_eq!(
        reopened
            .execute("people | get id=1 | pick ssn")
            .unwrap()
            .rows,
        vec![vec![Value::String(std::sync::Arc::from("123-45-6789"))]]
    );
}

#[test]
fn encrypted_fields_cannot_be_primary_or_ordinary_index_keys() {
    let directory = TempDir::new().unwrap();
    let keyring_path = directory.path().join("keys.json");
    Keyring::generate().unwrap().save(&keyring_path).unwrap();
    let database = Database::open(&config(directory.path(), &keyring_path)).unwrap();
    let primary = database
        .execute("create collection bad { id: u64 primary encrypted }")
        .unwrap_err();
    assert!(primary.to_string().contains("encrypted"), "{primary}");
    database
        .execute("create collection docs { id: u64 primary, secret: string(20) encrypted }")
        .unwrap();
    let index = database
        .execute("create index by_secret on docs (secret)")
        .unwrap_err();
    assert!(index.to_string().contains("encrypted"), "{index}");
}

#[test]
fn a_blind_index_answers_equality_without_exposing_the_value() {
    let directory = TempDir::new().unwrap();
    let keyring_path = directory.path().join("keys.json");
    Keyring::generate().unwrap().save(&keyring_path).unwrap();
    let database = Database::open(&config(directory.path(), &keyring_path)).unwrap();
    database
        .execute("create collection blind_people { id: u64 primary, ssn: string(20) encrypted }")
        .unwrap();
    database
        .execute("create index by_ssn on blind_people (ssn) using blind")
        .unwrap();
    database
        .execute(
            "blind_people | insert [{ id: 1, ssn: \"123-45-6789\" }, { id: 2, ssn: \"987-65-4321\" }]",
        )
        .unwrap();
    assert_eq!(
        database
            .execute("blind_people | where ssn == \"123-45-6789\" | pick id")
            .unwrap()
            .rows,
        vec![vec![Value::U64(1)]]
    );
    let plan = plan_text(
        &database,
        "explain blind_people | where ssn == \"123-45-6789\"",
    );
    assert!(plan.contains("index by_ssn"), "{plan}");
    let error = database
        .execute("blind_people | where ssn > \"1\"")
        .unwrap_err()
        .to_string();
    assert!(error.contains("equality only"), "{error}");
    let error = database
        .execute("blind_people | sort ssn")
        .unwrap_err()
        .to_string();
    assert!(error.contains("no order"), "{error}");
    let mut plaintext = false;
    for entry in database
        .engine()
        .range(&[0x02], None, 4_096)
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
    {
        if entry.1.windows(11).any(|window| window == b"123-45-6789") {
            plaintext = true;
        }
    }
    assert!(!plaintext);
}

#[test]
fn a_unique_blind_index_refuses_duplicate_plaintext() {
    let directory = TempDir::new().unwrap();
    let keyring_path = directory.path().join("keys.json");
    Keyring::generate().unwrap().save(&keyring_path).unwrap();
    let database = Database::open(&config(directory.path(), &keyring_path)).unwrap();
    database
        .execute("create collection unique_ssn { id: u64 primary, ssn: string(20) encrypted }")
        .unwrap();
    database
        .execute("create unique index by_ssn_unique on unique_ssn (ssn) using blind")
        .unwrap();
    database
        .execute("unique_ssn | insert { id: 1, ssn: \"123-45-6789\" }")
        .unwrap();
    let error = database
        .execute("unique_ssn | insert { id: 2, ssn: \"123-45-6789\" }")
        .unwrap_err();
    assert!(error.to_string().contains("unique"), "{error}");
}

#[test]
fn a_columnar_segment_encrypts_its_fields_and_keeps_blind_equality() {
    let directory = TempDir::new().unwrap();
    let keyring_path = directory.path().join("keys.json");
    Keyring::generate().unwrap().save(&keyring_path).unwrap();
    let database = Database::open(&config(directory.path(), &keyring_path)).unwrap();
    database
        .execute(
            "create collection columnar_secrets {
                id: u64 primary,
                ssn: string(20) encrypted,
                store column for (id, ssn)
            }",
        )
        .unwrap();
    database
        .execute("create index by_ssn on columnar_secrets (ssn) using blind")
        .unwrap();
    database
        .execute(
            "columnar_secrets | insert [{ id: 1, ssn: \"123-45-6789\" }, { id: 2, ssn: \"987-65-4321\" }]",
        )
        .unwrap();
    assert_eq!(
        database
            .execute("columnar_secrets | where ssn == \"123-45-6789\" | pick id")
            .unwrap()
            .rows,
        vec![vec![Value::U64(1)]]
    );
    let mut plaintext = false;
    for entry in database
        .engine()
        .range(&[0x02], None, 4_096)
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
    {
        if entry.1.windows(11).any(|window| window == b"123-45-6789") {
            plaintext = true;
        }
    }
    assert!(!plaintext);
}

#[test]
fn an_old_key_is_needed_to_read_after_rotation() {
    let directory = TempDir::new().unwrap();
    let keyring_path = directory.path().join("keys.json");
    let mut keyring = Keyring::generate().unwrap();
    keyring.save(&keyring_path).unwrap();
    let database = Database::open(&config(directory.path(), &keyring_path)).unwrap();
    database
        .execute("create collection rotated { id: u64 primary, secret: string(30) encrypted }")
        .unwrap();
    database
        .execute("rotated | insert { id: 1, secret: \"old-key-value\" }")
        .unwrap();
    drop(database);

    keyring.rotate(2, [7u8; 32]).unwrap();
    keyring.save(&keyring_path).unwrap();
    let reopened = Database::open(&config(directory.path(), &keyring_path)).unwrap();
    assert_eq!(
        reopened
            .execute("rotated | get id=1 | pick secret")
            .unwrap()
            .rows,
        vec![vec![Value::String(std::sync::Arc::from("old-key-value"))]]
    );
    reopened
        .execute("rotated | insert { id: 2, secret: \"new-key-value\" }")
        .unwrap();
}

fn plan_text(database: &Database, query: &str) -> String {
    let result = database.execute(query).unwrap();
    result
        .rows
        .iter()
        .flatten()
        .filter_map(|value| match value {
            Value::Text(text) => Some(text.to_string()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n")
}

#[test]
fn bulk_rotation_reencrypts_rows_and_segments_and_reopens() {
    let directory = TempDir::new().unwrap();
    let keyring_path = directory.path().join("keys.json");
    Keyring::generate().unwrap().save(&keyring_path).unwrap();
    let database = Database::open(&config(directory.path(), &keyring_path)).unwrap();
    database
        .execute(
            "create collection rotate_rows {
                id: u64 primary,
                ssn: string(20) encrypted,
                store column for (id, ssn)
            }",
        )
        .unwrap();
    database
        .execute("create index by_ssn on rotate_rows (ssn) using blind")
        .unwrap();
    database
        .execute(
            "rotate_rows | insert [{ id: 1, ssn: \"123-45-6789\" }, { id: 2, ssn: \"987-65-4321\" }]",
        )
        .unwrap();
    database
        .execute("create collection rotate_plain { id: u64 primary, ssn: string(20) encrypted }")
        .unwrap();
    database
        .execute("rotate_plain | insert { id: 1, ssn: \"123-45-6789\" }")
        .unwrap();

    let before: Vec<Vec<u8>> = database
        .engine()
        .range(&[0x02], None, 8_192)
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
        .into_iter()
        .map(|(_, value)| value)
        .collect();

    let active = database.rotate_keyring().unwrap();
    assert!(active > 1);
    assert_eq!(database.keyring().unwrap().active_key_id(), active,);
    assert_eq!(
        database
            .execute("rotate_rows | where ssn == \"123-45-6789\" | pick id")
            .unwrap()
            .rows,
        vec![vec![Value::U64(1)]]
    );
    assert_eq!(
        database
            .execute("rotate_plain | where id == 1 | pick ssn")
            .unwrap()
            .rows,
        vec![vec![Value::String(std::sync::Arc::from("123-45-6789"))]]
    );
    database
        .execute("rotate_plain | insert { id: 2, ssn: \"111-22-3333\" }")
        .unwrap();
    let second = database.rotate_keyring().unwrap();
    assert!(second > active);
    let retired = database.retire_old_keys().unwrap();
    assert!(retired >= 2);
    assert_eq!(database.keyring().unwrap().key_count(), 1);
    assert_eq!(
        database
            .execute("rotate_plain | where id == 2 | pick ssn")
            .unwrap()
            .rows,
        vec![vec![Value::String(std::sync::Arc::from("111-22-3333"))]]
    );

    let after: Vec<Vec<u8>> = database
        .engine()
        .range(&[0x02], None, 8_192)
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
        .into_iter()
        .map(|(_, value)| value)
        .collect();
    assert_ne!(before, after, "the stored envelopes did not change");
    drop(database);

    let reopened = Database::open(&config(directory.path(), &keyring_path)).unwrap();
    assert_eq!(
        reopened
            .execute("rotate_rows | where ssn == \"987-65-4321\" | pick id")
            .unwrap()
            .rows,
        vec![vec![Value::U64(2)]]
    );
    assert_eq!(
        reopened
            .execute("rotate_plain | where id == 1 | pick ssn")
            .unwrap()
            .rows,
        vec![vec![Value::String(std::sync::Arc::from("123-45-6789"))]]
    );
}

#[test]
fn a_backup_verifies_catalog_rows_and_segments_without_modifying_it() {
    let source = TempDir::new().unwrap();
    let backup = TempDir::new().unwrap();
    let keyring_path = source.path().join("keys.json");
    Keyring::generate().unwrap().save(&keyring_path).unwrap();
    let database = Database::open(&config(source.path(), &keyring_path)).unwrap();
    database
        .execute("create collection verified_rows { id: u64 primary, ssn: string(20) encrypted }")
        .unwrap();
    database
        .execute(
            "create collection verified_segments {
                id: u64 primary,
                ssn: string(20) encrypted,
                store column for (id, ssn)
            }",
        )
        .unwrap();
    database
        .execute("verified_rows | insert [{ id: 1, ssn: \"123-45-6789\" }, { id: 2, ssn: \"987-65-4321\" }]")
        .unwrap();
    database
        .execute("verified_segments | insert [{ id: 1, ssn: \"123-45-6789\" }]")
        .unwrap();
    database.backup_to(backup.path()).unwrap();
    let verified =
        Database::verify_backup(backup.path(), &config(source.path(), &keyring_path)).unwrap();
    assert_eq!(verified.collections, 2);
    assert_eq!(verified.rows, 3);
    assert_eq!(verified.sequence, database.commit_sequence());
}
