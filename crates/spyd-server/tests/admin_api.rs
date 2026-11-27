//! Online administration over HTTP: base backups, WAL archives, restore into
//! a new served database, audit-chain verification, and key rotation.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value as JsonValue, json};
use spyd_core::config::{NetworkConfig, SpydConfig, WalDurability};
use spyd_query::Database;
use spyd_server::{ClientIdentity, Server, ServerConfig, ServerHandle};
use tempfile::TempDir;

const ADMIN: &str = "admin-token";
const READER: &str = "reader-token";

struct Reply {
    status: u16,
    body: Vec<u8>,
}

impl Reply {
    fn json(&self) -> JsonValue {
        serde_json::from_slice(&self.body).unwrap_or_else(|error| {
            panic!(
                "status {} not JSON ({error}): {}",
                self.status,
                String::from_utf8_lossy(&self.body)
            )
        })
    }

    fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }
}

fn call(
    address: SocketAddr,
    method: &str,
    path: &str,
    token: &str,
    database: Option<&str>,
    body: Option<JsonValue>,
) -> Reply {
    let mut stream = TcpStream::connect(address).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .unwrap();
    let payload = body
        .as_ref()
        .map(|value| serde_json::to_vec(value).unwrap())
        .unwrap_or_default();
    let mut head = format!(
        "{method} {path} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\nAuthorization: Bearer {token}\r\n"
    );
    if let Some(name) = database {
        head.push_str(&format!("x-spyd-database: {name}\r\n"));
    }
    if body.is_some() {
        head.push_str(&format!(
            "Content-Type: application/json\r\nContent-Length: {}\r\n",
            payload.len()
        ));
    }
    head.push_str("\r\n");
    stream.write_all(head.as_bytes()).unwrap();
    stream.write_all(&payload).unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).unwrap();
    let split = raw.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    let status = String::from_utf8_lossy(&raw[..split])
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    Reply {
        status,
        body: raw[split + 4..].to_vec(),
    }
}

fn sql(address: SocketAddr, database: Option<&str>, statement: &str) -> Reply {
    call(
        address,
        "POST",
        "/v1/query",
        ADMIN,
        database,
        Some(json!({ "sql": statement })),
    )
}

fn count(address: SocketAddr, database: Option<&str>, statement: &str) -> u64 {
    let reply = sql(address, database, statement);
    assert_eq!(reply.status, 200, "{}", reply.text());
    reply.json()["rows"][0][0].as_u64().unwrap()
}

fn key_file(path: &Path, byte: u8) -> PathBuf {
    let mut options = std::fs::OpenOptions::new();
    options.create_new(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(path).unwrap();
    file.write_all(&[byte; 32]).unwrap();
    file.sync_all().unwrap();
    path.to_path_buf()
}

struct Fixture {
    _root: TempDir,
    data: PathBuf,
    backups: PathBuf,
    keys: PathBuf,
    server: ServerHandle,
    address: SocketAddr,
}

fn start(encrypted: bool) -> Fixture {
    start_with_backup_location(encrypted, false)
}

fn start_with_backup_location(encrypted: bool, inside_store: bool) -> Fixture {
    let root = TempDir::new().unwrap();
    let data = root.path().join("data");
    let backups = if inside_store {
        data.join("backups")
    } else {
        root.path().join("backups")
    };
    let keys = root.path().join("keys");
    std::fs::create_dir_all(&backups).unwrap();
    std::fs::create_dir_all(&keys).unwrap();
    let mut engine = SpydConfig::default();
    engine.storage.data_dir = data.clone();
    engine.wal.durability = WalDurability::Sync;
    engine.network = NetworkConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        max_connections: 64,
        ..NetworkConfig::default()
    };
    if encrypted {
        engine.storage.encryption_key_path = Some(key_file(&keys.join("storage-1.key"), 0x41));
        let keyring = keys.join("columns.keyring");
        spyd_query::Keyring::generate()
            .unwrap()
            .save(&keyring)
            .unwrap();
        engine.security.column_encryption_enabled = true;
        engine.security.master_key_path = Some(keyring.display().to_string());
    }
    let database = Database::open(&engine).unwrap();
    database
        .execute("create role admin { grant all on database(*) grant all on system(*) }")
        .unwrap();
    database
        .execute("create role reader { grant select on database(*) }")
        .unwrap();
    let identity = |token: &str, role: &str| ClientIdentity {
        token: token.to_owned(),
        user: role.to_owned(),
        roles: vec![role.to_owned()],
        tenant: None,
        attributes: Default::default(),
    };
    let config = ServerConfig {
        http_bind: Some("127.0.0.1:0".to_owned()),
        tokens: vec![identity(ADMIN, "admin"), identity(READER, "reader")],
        backup_root: Some(backups.clone()),
        key_root: Some(keys.clone()),
        ..ServerConfig::default()
    };
    let server = Server::start(Arc::new(database), engine, config).unwrap();
    let address = server.http_address().unwrap();
    Fixture {
        _root: root,
        data,
        backups,
        keys,
        server,
        address,
    }
}

#[test]
fn an_online_backup_and_wal_archive_restore_into_a_new_served_database() {
    let fixture = start(false);
    let address = fixture.address;
    assert_eq!(
        sql(
            address,
            None,
            "create collection items { id: u64 primary, v: i64 }"
        )
        .status,
        200
    );
    for id in 0..20 {
        assert_eq!(
            sql(
                address,
                None,
                &format!("items | insert {{ id: {id}, v: {id} }}")
            )
            .status,
            200
        );
    }

    // A base backup, taken while the server serves.
    let backup = call(
        address,
        "POST",
        "/v1/admin/backups",
        ADMIN,
        None,
        Some(json!({ "name": "base-1" })),
    );
    assert_eq!(backup.status, 200, "{}", backup.text());
    assert!(fixture.backups.join("base-1").join("backup.json").is_file());
    let again = call(
        address,
        "POST",
        "/v1/admin/backups",
        ADMIN,
        None,
        Some(json!({ "name": "base-1" })),
    );
    assert_eq!(again.status, 409, "a backup is never overwritten");
    let escape = call(
        address,
        "POST",
        "/v1/admin/backups",
        ADMIN,
        None,
        Some(json!({ "name": "../outside" })),
    );
    assert_eq!(escape.status, 400, "a name can never leave the backup root");

    let verified = call(
        address,
        "POST",
        "/v1/admin/backups/verify",
        ADMIN,
        None,
        Some(json!({ "name": "base-1" })),
    );
    assert_eq!(verified.status, 200, "{}", verified.text());
    assert_eq!(verified.json()["rows"], 20);

    // More writes after the backup, then a WAL archive that covers them.
    for id in 20..30 {
        assert_eq!(
            sql(
                address,
                None,
                &format!("items | insert {{ id: {id}, v: {id} }}")
            )
            .status,
            200
        );
    }
    let archive = call(
        address,
        "POST",
        "/v1/admin/wal/archive",
        ADMIN,
        None,
        Some(json!({ "name": "wal-1" })),
    );
    assert_eq!(archive.status, 200, "{}", archive.text());
    let last_lsn = archive.json()["last_lsn"].as_u64().unwrap();

    let listed = call(address, "GET", "/v1/admin/backups", ADMIN, None, None).json();
    assert_eq!(listed["backups"][0]["name"], "base-1");
    assert_eq!(listed["wal_archives"][0]["name"], "wal-1");

    // Point-in-time restore through the archive, into a new database the
    // server then serves; the source database is untouched.
    let restored = call(
        address,
        "POST",
        "/v1/admin/restore",
        ADMIN,
        None,
        Some(
            json!({ "backup": "base-1", "wal_archive": "wal-1", "lsn": last_lsn, "database": "restored" }),
        ),
    );
    assert_eq!(restored.status, 200, "{}", restored.text());
    assert_eq!(count(address, Some("restored"), "items | count"), 30);
    assert_eq!(count(address, None, "items | count"), 30);

    // A restore never replaces a database, and needs a restore point.
    let clash = call(
        address,
        "POST",
        "/v1/admin/restore",
        ADMIN,
        None,
        Some(json!({ "backup": "base-1", "lsn": 1, "database": "restored" })),
    );
    assert_eq!(clash.status, 409, "{}", clash.text());
    let pointless = call(
        address,
        "POST",
        "/v1/admin/restore",
        ADMIN,
        None,
        Some(json!({ "backup": "base-1", "database": "other" })),
    );
    assert_eq!(pointless.status, 400, "{}", pointless.text());
    fixture.server.shutdown();
}

#[test]
fn administration_needs_the_manage_privilege() {
    let fixture = start(false);
    for (method, path, body) in [
        ("GET", "/v1/admin/backups", None),
        ("POST", "/v1/admin/backups", Some(json!({ "name": "x" }))),
        ("GET", "/v1/admin/audit/verify", None),
        ("GET", "/v1/admin/audit/events", None),
        ("GET", "/v1/admin/identities", None),
        ("POST", "/v1/admin/keys/column/rotate", None),
    ] {
        let reply = call(fixture.address, method, path, READER, None, body);
        assert_eq!(reply.status, 403, "{method} {path}: {}", reply.text());
    }
    fixture.server.shutdown();
}

#[test]
fn the_audit_chain_verifies_and_a_tampered_record_is_detected() {
    let fixture = start(false);
    let address = fixture.address;
    assert_eq!(
        sql(
            address,
            None,
            "create collection notes { id: u64 primary, t: text }"
        )
        .status,
        200
    );
    for id in 0..5 {
        assert_eq!(
            sql(
                address,
                None,
                &format!("notes | insert {{ id: {id}, t: \"n\" }}")
            )
            .status,
            200
        );
    }
    let verified = call(address, "GET", "/v1/admin/audit/verify", ADMIN, None, None);
    assert_eq!(verified.status, 200, "{}", verified.text());
    let report = verified.json();
    assert_eq!(report["verified"], true);
    assert!(
        report["chain"]["records"].as_u64().unwrap() >= 6,
        "{report}"
    );

    // The newest records come back first, with who did what.
    let events = call(
        address,
        "GET",
        "/v1/admin/audit/events?limit=3",
        ADMIN,
        None,
        None,
    );
    assert_eq!(events.status, 200, "{}", events.text());
    let events = events.json();
    let list = events["events"].as_array().unwrap();
    assert_eq!(list.len(), 3, "{events}");
    assert!(
        list[0]["seq"].as_u64() > list[1]["seq"].as_u64(),
        "{events}"
    );
    assert!(
        list[0]["user"].is_string() && list[0]["action"].is_string(),
        "{events}"
    );

    // Identities name users and roles, never the secrets.
    let people = call(address, "GET", "/v1/admin/identities", ADMIN, None, None);
    assert_eq!(people.status, 200, "{}", people.text());
    let text = people.text();
    assert!(text.contains("\"reader\""), "{text}");
    assert!(
        !text.contains(ADMIN) && !text.contains(READER),
        "a token leaked: {text}"
    );

    // Change one byte inside the first recorded line.
    let log = fixture.data.join("audit.log");
    let mut bytes = std::fs::read(&log).unwrap();
    let target = bytes.iter().position(|byte| *byte == b'n').unwrap();
    bytes[target] = b'm';
    std::fs::write(&log, &bytes).unwrap();
    let broken = call(address, "GET", "/v1/admin/audit/verify", ADMIN, None, None);
    assert_eq!(broken.status, 409, "{}", broken.text());
    assert_eq!(broken.json()["verified"], false);
    fixture.server.shutdown();
}

#[test]
fn column_and_storage_keys_rotate_online() {
    let fixture = start(true);
    let address = fixture.address;
    assert_eq!(
        sql(
            address,
            None,
            "create collection secrets { id: u64 primary, s: text encrypted }"
        )
        .status,
        200
    );
    for id in 0..10 {
        assert_eq!(
            sql(
                address,
                None,
                &format!("secrets | insert {{ id: {id}, s: \"v{id}\" }}")
            )
            .status,
            200
        );
    }

    let rotated = call(
        address,
        "POST",
        "/v1/admin/keys/column/rotate",
        ADMIN,
        None,
        None,
    );
    assert_eq!(rotated.status, 200, "{}", rotated.text());
    let retired = call(
        address,
        "POST",
        "/v1/admin/keys/column/retire",
        ADMIN,
        None,
        None,
    );
    assert_eq!(retired.status, 200, "{}", retired.text());
    assert!(retired.json()["retired"].as_u64().unwrap() >= 1);
    assert_eq!(
        count(address, None, "secrets | where s == \"v3\" | count"),
        1
    );

    key_file(&fixture.keys.join("storage-2.key"), 0x42);
    let storage = call(
        address,
        "POST",
        "/v1/admin/keys/storage/rotate",
        ADMIN,
        None,
        Some(json!({ "key_file": "storage-2.key" })),
    );
    assert_eq!(storage.status, 200, "{}", storage.text());
    assert!(storage.json()["reencrypted_pages"].as_u64().unwrap() > 0);
    let escape = call(
        address,
        "POST",
        "/v1/admin/keys/storage/rotate",
        ADMIN,
        None,
        Some(json!({ "key_file": "../storage-2.key" })),
    );
    assert_eq!(escape.status, 400);
    // The rows still read after the online page rewrite.
    assert_eq!(count(address, None, "secrets | count"), 10);
    let Fixture {
        _root,
        data,
        keys,
        server,
        ..
    } = fixture;
    server.shutdown();
    drop(server);
    let fixture_data = data;
    let fixture_keys = keys;

    // A restart with the new key, and the old one kept, reads everything.
    let mut engine = SpydConfig::default();
    engine.storage.data_dir = fixture_data.clone();
    engine.storage.encryption_key_path = Some(fixture_keys.join("storage-2.key"));
    engine.storage.encryption_old_key_paths = vec![fixture_keys.join("storage-1.key")];
    engine.security.column_encryption_enabled = true;
    engine.security.master_key_path =
        Some(fixture_keys.join("columns.keyring").display().to_string());
    let reopened = Database::open(&engine).unwrap();
    assert_eq!(
        reopened.execute("secrets | count").unwrap().rows,
        vec![vec![spyd_core::types::datum::Value::U64(10)]]
    );
}

#[test]
fn restore_does_not_block_registry_reads_or_publish_a_partial_database() {
    use spyd_server::Databases;
    use std::sync::mpsc;
    let root = TempDir::new().unwrap();
    let mut config = SpydConfig::default();
    config.storage.data_dir = root.path().join("primary");
    config.buffer_pool.pool_size_pages = 128;
    let source = Arc::new(Database::open(&config).unwrap());
    let registry = Databases::new("primary", source.clone())
        .with_factory(root.path().join("databases"), config);
    let (started, entered) = mpsc::sync_channel(1);
    let (release, resume) = mpsc::sync_channel(1);
    let (resolved, result) = mpsc::sync_channel(1);
    std::thread::scope(|scope| {
        let restoring_registry = &registry;
        let worker = scope.spawn(move || {
            restoring_registry.restore_database("restoring", |directory, config| {
                std::fs::write(directory.join("partial-marker"), b"unpublished")?;
                started.send(()).unwrap();
                resume.recv().unwrap();
                Database::open(config)
            })
        });
        entered.recv_timeout(Duration::from_secs(5)).unwrap();
        scope.spawn(|| {
            let visible = registry.get("primary").is_some();
            let partial = registry.database_for("restoring").is_some();
            let create = registry.create_database("restoring", &source).is_err();
            let drop = registry.drop_database("restoring").is_err();
            resolved.send((visible, partial, create, drop)).unwrap();
        });
        let observed = result.recv_timeout(Duration::from_secs(2));
        // Release even if the regression blocks the resolver, so a failed test
        // cannot leave a scoped worker waiting forever.
        release.send(()).unwrap();
        assert!(worker.join().unwrap().is_ok());
        assert_eq!(observed.unwrap(), (true, false, true, true));
    });
    assert!(registry.get("restoring").is_some());
}

#[test]
fn failed_and_panicking_restores_release_the_name_and_owned_directory() {
    use spyd_server::Databases;
    let root = TempDir::new().unwrap();
    let mut config = SpydConfig::default();
    config.storage.data_dir = root.path().join("primary");
    config.buffer_pool.pool_size_pages = 128;
    let source = Arc::new(Database::open(&config).unwrap());
    let directory = root.path().join("databases");
    let registry = Databases::new("primary", source).with_factory(directory.clone(), config);
    assert!(
        registry
            .restore_database("reusable", |path, _| {
                std::fs::write(path.join("partial"), b"partial")?;
                Err(spyd_core::SpydError::Internal("restore failed".into()))
            })
            .is_err()
    );
    assert!(!directory.join("reusable").exists());
    let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = registry.restore_database("reusable", |_, _| panic!("interrupted restore"));
    }));
    assert!(panic.is_err());
    assert!(!directory.join("reusable").exists());
    registry
        .restore_database("reusable", |_, config| Database::open(config))
        .unwrap();
    let existing = directory.join("existing");
    std::fs::create_dir(&existing).unwrap();
    std::fs::write(existing.join("keep"), b"keep").unwrap();
    assert!(
        registry
            .restore_database("existing", |_, _| panic!("must not run"))
            .is_err()
    );
    assert_eq!(std::fs::read(existing.join("keep")).unwrap(), b"keep");
}

#[test]
fn interrupted_restore_is_not_opened_by_a_new_registry() {
    use spyd_server::Databases;
    let root = TempDir::new().unwrap();
    let mut config = SpydConfig::default();
    config.storage.data_dir = root.path().join("primary");
    config.buffer_pool.pool_size_pages = 128;
    let source = Arc::new(Database::open(&config).unwrap());
    let directory = root.path().join("databases");
    std::fs::create_dir_all(directory.join("restoring")).unwrap();
    std::fs::create_dir(directory.join(".restoring.restoring")).unwrap();
    let registry = Databases::new("primary", source.clone()).with_factory(directory, config);
    assert!(registry.database_for("restoring").is_none());
    assert!(registry.create_database("restoring", &source).is_err());
    assert!(registry.database_for("primary").is_some());
}

#[test]
fn wal_archive_names_are_exclusive_even_for_empty_existing_directories() {
    let fixture = start(false);
    std::fs::create_dir(fixture.backups.join("empty")).unwrap();
    let reply = call(
        fixture.address,
        "POST",
        "/v1/admin/wal/archive",
        ADMIN,
        None,
        Some(json!({"name": "empty"})),
    );
    assert_eq!(reply.status, 409, "{}", reply.text());
    assert!(
        fixture
            .backups
            .join("empty")
            .read_dir()
            .unwrap()
            .next()
            .is_none()
    );
    let first = call(
        fixture.address,
        "POST",
        "/v1/admin/wal/archive",
        ADMIN,
        None,
        Some(json!({"name": "once"})),
    );
    assert_eq!(first.status, 200, "{}", first.text());
    let manifest = std::fs::read(fixture.backups.join("once/wal.json")).unwrap();
    let second = call(
        fixture.address,
        "POST",
        "/v1/admin/wal/archive",
        ADMIN,
        None,
        Some(json!({"name": "once"})),
    );
    assert_eq!(second.status, 409, "{}", second.text());
    assert_eq!(
        std::fs::read(fixture.backups.join("once/wal.json")).unwrap(),
        manifest
    );
    fixture.server.shutdown();
}

#[cfg(unix)]
#[test]
fn admin_roots_reject_external_and_dangling_symlinks_and_do_not_list_them() {
    use std::os::unix::fs::symlink;
    let fixture = start(true);
    let outside = TempDir::new().unwrap();
    std::fs::write(
        outside.path().join("backup.json"),
        br#"{"secret":"must-not-leak"}"#,
    )
    .unwrap();
    key_file(&outside.path().join("external.key"), 0x66);
    symlink(outside.path(), fixture.backups.join("escape")).unwrap();
    symlink(
        outside.path().join("missing"),
        fixture.backups.join("dangling"),
    )
    .unwrap();
    symlink(
        outside.path().join("external.key"),
        fixture.keys.join("escape.key"),
    )
    .unwrap();
    for name in ["escape", "dangling"] {
        for route in [
            "/v1/admin/backups",
            "/v1/admin/backups/verify",
            "/v1/admin/wal/archive",
        ] {
            let reply = call(
                fixture.address,
                "POST",
                route,
                ADMIN,
                None,
                Some(json!({"name": name})),
            );
            assert_eq!(reply.status, 403, "{route}: {}", reply.text());
        }
        let reply = call(
            fixture.address,
            "POST",
            "/v1/admin/restore",
            ADMIN,
            None,
            Some(json!({"backup":name,"database":"escaped"})),
        );
        assert_eq!(reply.status, 403, "{}", reply.text());
    }
    let reply = call(
        fixture.address,
        "POST",
        "/v1/admin/keys/storage/rotate",
        ADMIN,
        None,
        Some(json!({"key_file":"escape.key"})),
    );
    assert_eq!(reply.status, 403, "{}", reply.text());
    // A real directory with a symlink manifest must not leak JSON either.
    std::fs::create_dir(fixture.backups.join("manifest-link")).unwrap();
    symlink(
        outside.path().join("backup.json"),
        fixture.backups.join("manifest-link/backup.json"),
    )
    .unwrap();
    let reply = call(
        fixture.address,
        "GET",
        "/v1/admin/backups",
        ADMIN,
        None,
        None,
    );
    assert_eq!(reply.status, 200, "{}", reply.text());
    assert!(!reply.text().contains("must-not-leak"));
    assert!(reply.json()["backups"].as_array().unwrap().is_empty());
    assert!(!outside.path().join("wal.json").exists());
    fixture.server.shutdown();
}

#[test]
fn failed_backup_and_archive_remove_only_the_new_owned_destination() {
    let fixture = start_with_backup_location(false, true);
    for route in ["/v1/admin/backups", "/v1/admin/wal/archive"] {
        let reply = call(
            fixture.address,
            "POST",
            route,
            ADMIN,
            None,
            Some(json!({"name":"fails"})),
        );
        assert_ne!(reply.status, 200, "{}", reply.text());
        assert!(!fixture.backups.join("fails").exists());
        // Failure released the reservation rather than leaving an unusable
        // partial archive that would make every subsequent attempt conflict.
        let again = call(
            fixture.address,
            "POST",
            route,
            ADMIN,
            None,
            Some(json!({"name":"fails"})),
        );
        assert_ne!(again.status, 409, "{}", again.text());
        assert!(!fixture.backups.join("fails").exists());
    }
    fixture.server.shutdown();
}

#[test]
fn racing_archive_creators_never_remove_the_winners_files() {
    let fixture = start(false);
    let barrier = std::sync::Barrier::new(2);
    let replies = std::thread::scope(|scope| {
        let requests: Vec<_> = (0..2)
            .map(|_| {
                scope.spawn(|| {
                    barrier.wait();
                    call(
                        fixture.address,
                        "POST",
                        "/v1/admin/wal/archive",
                        ADMIN,
                        None,
                        Some(json!({"name":"racing"})),
                    )
                })
            })
            .collect();
        requests
            .into_iter()
            .map(|request| request.join().unwrap())
            .collect::<Vec<_>>()
    });
    let mut statuses: Vec<_> = replies.iter().map(|reply| reply.status).collect();
    statuses.sort();
    assert_eq!(statuses, [200, 409]);
    assert!(fixture.backups.join("racing/wal.json").is_file());
    fixture.server.shutdown();
}
