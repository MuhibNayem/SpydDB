//! End-to-end tests for the command-line client transport.

use std::sync::Arc;
use std::time::Duration;

use sonic_cli::{Client, ClientPool, ConnectionOptions};
use sonic_core::config::{NetworkConfig, SonicConfig};
use sonic_core::types::datum::Value;
use sonic_query::Database;
use sonic_server::{ClientIdentity, Server, ServerConfig};
use tempfile::TempDir;

fn configuration(directory: &std::path::Path) -> SonicConfig {
    let mut configuration = SonicConfig::default();
    configuration.storage.data_dir = directory.to_path_buf();
    configuration.network = NetworkConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        ..NetworkConfig::default()
    };
    configuration
}

fn database(directory: &std::path::Path) -> Arc<Database> {
    let database = Database::open(&configuration(directory)).unwrap();
    database
        .execute("create collection cli_items { id: u64 primary, value: i64 }")
        .unwrap();
    database
        .execute("create role reader { grant select on collection(cli_items) }")
        .unwrap();
    database
        .execute("cli_items | insert [{ id: 1, value: 7 }, { id: 2, value: 9 }]")
        .unwrap();
    Arc::new(database)
}

fn identity() -> ClientIdentity {
    ClientIdentity {
        token: "cli-token".to_owned(),
        user: "cli-reader".to_owned(),
        roles: vec!["reader".to_owned()],
        tenant: None,
        attributes: Default::default(),
    }
}

fn server_config() -> ServerConfig {
    ServerConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        tokens: vec![identity()],
        idle_timeout: Duration::from_secs(1),
        metrics_bind: None,
        ..ServerConfig::default()
    }
}

#[test]
fn the_client_authenticates_and_returns_rows() {
    let directory = TempDir::new().unwrap();
    let database = database(directory.path());
    let handle = Server::start(
        Arc::clone(&database),
        configuration(directory.path()),
        server_config(),
    )
    .unwrap();
    let address = handle.address().to_string();
    let mut client = Client::connect(&address, "cli-token", None, None).unwrap();
    let outcome = client.execute("cli_items | count").unwrap();
    assert_eq!(outcome.rows, vec![vec![Value::U64(2)]]);
    let error = Client::connect(&address, "wrong", None, None)
        .err()
        .expect("a wrong token must fail");
    assert!(error.to_string().contains("authentication"), "{error}");
    handle.shutdown();
}

#[test]
fn a_connection_string_and_pool_execute_queries() {
    let directory = TempDir::new().unwrap();
    let database = database(directory.path());
    let handle = Server::start(
        Arc::clone(&database),
        configuration(directory.path()),
        server_config(),
    )
    .unwrap();
    let url = format!("sonicwire://{}?token=cli-token", handle.address());
    let options = ConnectionOptions::parse(&url).unwrap();
    assert_eq!(options.address, handle.address().to_string());
    let pool = ClientPool::new(options, 2);
    for _ in 0..4 {
        let mut client = pool.checkout().unwrap();
        let outcome = client.client().execute("cli_items | count").unwrap();
        assert_eq!(outcome.rows, vec![vec![Value::U64(2)]]);
    }
    assert!(ConnectionOptions::parse("postgres://localhost").is_err());
    handle.shutdown();
}

#[test]
fn the_client_verifies_tls_and_runs_a_query() {
    let directory = TempDir::new().unwrap();
    let certificates = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
    let certificate_path = directory.path().join("server.crt");
    let key_path = directory.path().join("server.key");
    std::fs::write(&certificate_path, certificates.cert.pem()).unwrap();
    std::fs::write(&key_path, certificates.key_pair.serialize_pem()).unwrap();
    let mut engine = configuration(&directory.path().join("store"));
    engine.network.tls_enabled = true;
    engine.network.tls_cert_path = Some(certificate_path.display().to_string());
    engine.network.tls_key_path = Some(key_path.display().to_string());
    let database = database(directory.path());
    let handle = Server::start(Arc::clone(&database), engine, server_config()).unwrap();
    let address = handle.address().to_string();
    let mut client = Client::connect(
        &address,
        "cli-token",
        Some(&certificate_path),
        Some("localhost"),
    )
    .unwrap();
    let outcome = client.execute("cli_items | count").unwrap();
    assert_eq!(outcome.rows, vec![vec![Value::U64(2)]]);
    handle.shutdown();
}
