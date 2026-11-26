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
            panic!("status {} not JSON ({error}): {}", self.status, String::from_utf8_lossy(&self.body))
        })
    }

    fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }
}

fn call(address: SocketAddr, method: &str, path: &str, token: &str, database: Option<&str>, body: Option<JsonValue>) -> Reply {
    let mut stream = TcpStream::connect(address).unwrap();
    stream.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
    let payload = body.as_ref().map(|value| serde_json::to_vec(value).unwrap()).unwrap_or_default();
    let mut head = format!(
        "{method} {path} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\nAuthorization: Bearer {token}\r\n"
    );
    if let Some(name) = database {
        head.push_str(&format!("x-spyd-database: {name}\r\n"));
    }
    if body.is_some() {
        head.push_str(&format!("Content-Type: application/json\r\nContent-Length: {}\r\n", payload.len()));
    }
    head.push_str("\r\n");
    stream.write_all(head.as_bytes()).unwrap();
    stream.write_all(&payload).unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).unwrap();
    let split = raw.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    let status = String::from_utf8_lossy(&raw[..split]).split_whitespace().nth(1).unwrap().parse().unwrap();
    Reply { status, body: raw[split + 4..].to_vec() }
}

fn sql(address: SocketAddr, database: Option<&str>, statement: &str) -> Reply {
    call(address, "POST", "/v1/query", ADMIN, database, Some(json!({ "sql": statement })))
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
    let root = TempDir::new().unwrap();
    let data = root.path().join("data");
    let backups = root.path().join("backups");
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
        spyd_query::Keyring::generate().unwrap().save(&keyring).unwrap();
        engine.security.column_encryption_enabled = true;
        engine.security.master_key_path = Some(keyring.display().to_string());
    }
    let database = Database::open(&engine).unwrap();
    database
        .execute("create role admin { grant all on database(*) grant all on system(*) }")
        .unwrap();
    database.execute("create role reader { grant select on database(*) }").unwrap();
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
    Fixture { _root: root, data, backups, keys, server, address }
}

#[test]
fn an_online_backup_and_wal_archive_restore_into_a_new_served_database() {
    let fixture = start(false);
    let address = fixture.address;
    assert_eq!(sql(address, None, "create collection items { id: u64 primary, v: i64 }").status, 200);
    for id in 0..20 {
        assert_eq!(sql(address, None, &format!("items | insert {{ id: {id}, v: {id} }}")).status, 200);
    }

    // A base backup, taken while the server serves.
    let backup = call(address, "POST", "/v1/admin/backups", ADMIN, None, Some(json!({ "name": "base-1" })));
    assert_eq!(backup.status, 200, "{}", backup.text());
    assert!(fixture.backups.join("base-1").join("backup.json").is_file());
    let again = call(address, "POST", "/v1/admin/backups", ADMIN, None, Some(json!({ "name": "base-1" })));
    assert_eq!(again.status, 409, "a backup is never overwritten");
    let escape = call(address, "POST", "/v1/admin/backups", ADMIN, None, Some(json!({ "name": "../outside" })));
    assert_eq!(escape.status, 400, "a name can never leave the backup root");

    let verified = call(address, "POST", "/v1/admin/backups/verify", ADMIN, None, Some(json!({ "name": "base-1" })));
    assert_eq!(verified.status, 200, "{}", verified.text());
    assert_eq!(verified.json()["rows"], 20);

    // More writes after the backup, then a WAL archive that covers them.
    for id in 20..30 {
        assert_eq!(sql(address, None, &format!("items | insert {{ id: {id}, v: {id} }}")).status, 200);
    }
    let archive = call(address, "POST", "/v1/admin/wal/archive", ADMIN, None, Some(json!({ "name": "wal-1" })));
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
        Some(json!({ "backup": "base-1", "wal_archive": "wal-1", "lsn": last_lsn, "database": "restored" })),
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
    assert_eq!(sql(address, None, "create collection notes { id: u64 primary, t: text }").status, 200);
    for id in 0..5 {
        assert_eq!(sql(address, None, &format!("notes | insert {{ id: {id}, t: \"n\" }}")).status, 200);
    }
    let verified = call(address, "GET", "/v1/admin/audit/verify", ADMIN, None, None);
    assert_eq!(verified.status, 200, "{}", verified.text());
    let report = verified.json();
    assert_eq!(report["verified"], true);
    assert!(report["chain"]["records"].as_u64().unwrap() >= 6, "{report}");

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
        sql(address, None, "create collection secrets { id: u64 primary, s: text encrypted }").status,
        200
    );
    for id in 0..10 {
        assert_eq!(sql(address, None, &format!("secrets | insert {{ id: {id}, s: \"v{id}\" }}")).status, 200);
    }

    let rotated = call(address, "POST", "/v1/admin/keys/column/rotate", ADMIN, None, None);
    assert_eq!(rotated.status, 200, "{}", rotated.text());
    let retired = call(address, "POST", "/v1/admin/keys/column/retire", ADMIN, None, None);
    assert_eq!(retired.status, 200, "{}", retired.text());
    assert!(retired.json()["retired"].as_u64().unwrap() >= 1);
    assert_eq!(count(address, None, "secrets | where s == \"v3\" | count"), 1);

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
    let Fixture { _root, data, keys, server, .. } = fixture;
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
    engine.security.master_key_path = Some(fixture_keys.join("columns.keyring").display().to_string());
    let reopened = Database::open(&engine).unwrap();
    assert_eq!(
        reopened.execute("secrets | count").unwrap().rows,
        vec![vec![spyd_core::types::datum::Value::U64(10)]]
    );
}
