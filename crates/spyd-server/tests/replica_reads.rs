//! A replica server, answered over a real socket.
//!
//! The unit tests decide the route from a role and a classification. These
//! start a server that is configured as a replica and check what a client
//! actually gets: an eventual read answered from local state, and a write or a
//! read that wants the primary refused with a message that says where to go.

use std::net::{SocketAddr, TcpStream};
use std::sync::Arc;
use std::time::Duration;

use spyd_core::config::NetworkConfig;
use spyd_core::config::SpydConfig;
use spyd_query::Database;
use spyd_server::protocol::{
    Request, Response, decode_response, encode_request, read_frame, write_frame,
};
use spyd_server::{ClientIdentity, ReplicaRole, Server, ServerConfig};

fn configuration(directory: &std::path::Path) -> SpydConfig {
    let mut configuration = SpydConfig::default();
    configuration.storage.data_dir = directory.to_path_buf();
    configuration.network = NetworkConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        max_connections: 16,
        ..NetworkConfig::default()
    };
    configuration
}

/// A server holding one row, and configured with `replica`.
fn start(
    directory: &std::path::Path,
    replica: Option<ReplicaRole>,
) -> (spyd_server::ServerHandle, u16) {
    let database = Arc::new(Database::open(&configuration(directory)).unwrap());
    database
        .execute("create collection events { id: u64 primary, label: text }")
        .unwrap();
    database
        .execute("events | insert { id: 1, label: \"applied\" }")
        .unwrap();
    let server_config = ServerConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        tokens: vec![ClientIdentity {
            token: "replica-token".to_owned(),
            user: "tester".to_owned(),
            roles: vec!["reader".to_owned(), "writer".to_owned()],
            tenant: None,
            attributes: Default::default(),
        }],
        idle_timeout: Duration::from_secs(5),
        replica,
        ..ServerConfig::default()
    };
    // `select` is enough for every read here; the write test also needs
    // `insert`, so the role holds both and the refusal a replica gives is the
    // replica's rather than the authorizer's.
    database
        .execute("create role reader { grant select on collection(events) }")
        .unwrap();
    database
        .execute("create role writer { grant select, insert on collection(events) }")
        .unwrap();
    let handle = Server::start(
        Arc::clone(&database),
        configuration(directory),
        server_config,
    )
    .unwrap();
    let port = handle.address().port();
    std::mem::forget(database);
    (handle, port)
}

fn query(address: SocketAddr, sql: &str) -> Response {
    let mut stream = TcpStream::connect(address).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let body = encode_request(&Request::Authenticate {
        token: "replica-token".to_owned(),
    })
    .unwrap();
    write_frame(&mut stream, &body).unwrap();
    let body = read_frame(&mut stream, 1024 * 1024).unwrap();
    assert!(
        matches!(
            decode_response(&body).unwrap(),
            Response::Authenticated { .. }
        ),
        "the replica refused authentication"
    );
    let body = encode_request(&Request::Query {
        id: 7,
        sql: sql.to_owned(),
        parameters: Vec::new(),
    })
    .unwrap();
    write_frame(&mut stream, &body).unwrap();
    let body = read_frame(&mut stream, 1024 * 1024).unwrap();
    decode_response(&body).unwrap()
}

fn rows(response: &Response) -> usize {
    match response {
        Response::Result { rows, .. } => rows.len(),
        other => panic!("expected rows, got {other:?}"),
    }
}

fn refusal(response: &Response) -> String {
    match response {
        Response::Error { message, .. } => message.clone(),
        other => panic!("expected a refusal, got {other:?}"),
    }
}

#[test]
fn a_replica_answers_an_eventual_read_from_what_it_has_applied() {
    let directory = tempfile::TempDir::new().unwrap();
    let (_handle, port) = start(
        directory.path(),
        Some(ReplicaRole {
            primary: "10.0.0.1:5433".to_owned(),
            // These tests are about routing, not following: a replica that is
            // not told where the stream is answers from the store it opened.
            follow: None,
        }),
    );
    let address = SocketAddr::from(([127, 0, 0, 1], port));
    let response = query(address, "events | consistency eventual | pick id, label");
    assert_eq!(
        rows(&response),
        1,
        "the replica did not answer the eventual read from its own state: {response:?}"
    );
}

#[test]
fn a_replica_refuses_a_read_that_wants_the_primary_and_names_it() {
    let directory = tempfile::TempDir::new().unwrap();
    let (_handle, port) = start(
        directory.path(),
        Some(ReplicaRole {
            primary: "10.0.0.1:5433".to_owned(),
            // These tests are about routing, not following: a replica that is
            // not told where the stream is answers from the store it opened.
            follow: None,
        }),
    );
    let address = SocketAddr::from(([127, 0, 0, 1], port));
    // No `consistency eventual`, so the read wants the primary's latest commit.
    let message = refusal(&query(address, "events | pick id, label"));
    assert!(
        message.contains("10.0.0.1:5433"),
        "the refusal does not say where the primary is: {message}"
    );
    assert!(
        message.contains("consistency eventual"),
        "the refusal does not say how to read this replica: {message}"
    );
}

#[test]
fn a_replica_refuses_a_write_instead_of_storing_a_row_of_its_own() {
    let directory = tempfile::TempDir::new().unwrap();
    let (_handle, port) = start(
        directory.path(),
        Some(ReplicaRole {
            primary: "10.0.0.1:5433".to_owned(),
            // These tests are about routing, not following: a replica that is
            // not told where the stream is answers from the store it opened.
            follow: None,
        }),
    );
    let address = SocketAddr::from(([127, 0, 0, 1], port));
    let message = refusal(&query(
        address,
        "events | insert { id: 2, label: \"local\" }",
    ));
    assert!(
        message.contains("does not accept writes"),
        "the replica accepted a write: {message}"
    );
    // And the row is not in the store, so a later read does not see a write the
    // primary never made.
    let response = query(address, "events | consistency eventual | pick id");
    assert_eq!(
        rows(&response),
        1,
        "the refused write reached the store: {response:?}"
    );
}

#[test]
fn a_replica_cannot_be_written_to_by_adding_an_eventual_clause() {
    let directory = tempfile::TempDir::new().unwrap();
    let (_handle, port) = start(
        directory.path(),
        Some(ReplicaRole {
            primary: "10.0.0.1:5433".to_owned(),
            // These tests are about routing, not following: a replica that is
            // not told where the stream is answers from the store it opened.
            follow: None,
        }),
    );
    let address = SocketAddr::from(([127, 0, 0, 1], port));
    let message = refusal(&query(address, "events | consistency eventual | delete"));
    assert!(
        message.contains("does not accept writes"),
        "a write hid behind a consistency clause: {message}"
    );
}

#[test]
fn a_standalone_server_is_unaffected_by_the_routing() {
    // The same statements that a replica refuses are answered by a server with
    // no replica role, which is what every existing deployment is.
    let directory = tempfile::TempDir::new().unwrap();
    let (_handle, port) = start(directory.path(), None);
    let address = SocketAddr::from(([127, 0, 0, 1], port));
    assert_eq!(rows(&query(address, "events | pick id, label")), 1);
    assert_eq!(
        rows(&query(address, "events | consistency eventual | pick id")),
        1
    );
    // A write is accepted, and read back.
    let response = query(address, "events | insert { id: 2, label: \"local\" }");
    assert!(
        matches!(response, Response::Result { .. }),
        "a standalone server refused a write: {response:?}"
    );
    assert_eq!(rows(&query(address, "events | pick id")), 2);
}

/// The whole path: a primary writes, its base and WAL ship to a standby, the
/// standby is promoted into a store, and that store is served as a replica.
///
/// This is the difference between "a server configured as a replica answers
/// reads" and "a replica answers reads with the primary's data". The unit and
/// socket tests above prove the routing; this proves the rows.
#[test]
fn a_replica_serves_the_rows_the_primary_shipped_to_it() {
    use spyd_query::replication;

    let primary_directory = tempfile::TempDir::new().unwrap();
    let standby = tempfile::TempDir::new().unwrap();
    let promoted_directory = tempfile::TempDir::new().unwrap();

    // --- the primary writes, and ships to the standby -----------------------
    let primary = Arc::new(Database::open(&configuration(primary_directory.path())).unwrap());
    let _spine = replication::start_replication_spine(
        &primary,
        standby.path().to_path_buf(),
        Duration::from_millis(20),
    )
    .unwrap();
    primary
        .execute("create collection events { id: u64 primary, label: text }")
        .unwrap();
    primary
        .execute("events | insert [{ id: 1, label: \"one\" }, { id: 2, label: \"two\" }]")
        .unwrap();
    let target = primary.last_lsn();
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let status = replication::replication_status(standby.path()).unwrap();
        if status.archived_lsn >= target {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the standby did not ship LSN {target}: {status:?}"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    drop(primary);

    // --- the standby becomes a store ---------------------------------------
    let promoted = Arc::new(
        replication::promote_replica(
            standby.path(),
            promoted_directory.path(),
            target,
            &configuration(promoted_directory.path()),
        )
        .unwrap(),
    );

    // --- that store is served as a replica ---------------------------------
    let server_config = ServerConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        tokens: vec![ClientIdentity {
            token: "replica-token".to_owned(),
            user: "tester".to_owned(),
            roles: vec!["reader".to_owned()],
            tenant: None,
            attributes: Default::default(),
        }],
        idle_timeout: Duration::from_secs(5),
        replica: Some(ReplicaRole {
            primary: "10.0.0.1:5433".to_owned(),
            follow: None,
        }),
        ..ServerConfig::default()
    };
    promoted
        .execute("create role reader { grant select on collection(events) }")
        .unwrap();
    let handle = Server::start(
        Arc::clone(&promoted),
        configuration(promoted_directory.path()),
        server_config,
    )
    .unwrap();
    let address = SocketAddr::from(([127, 0, 0, 1], handle.address().port()));
    std::mem::forget(promoted);

    // The rows the primary wrote are answered over the socket, from the
    // replica's own store.
    let response = query(
        address,
        "events | consistency eventual | pick id, label | sort id",
    );
    assert_eq!(
        rows(&response),
        2,
        "the replica did not serve the shipped rows: {response:?}"
    );
    // And a write is still refused, so the replica stays a replica.
    let message = refusal(&query(address, "events | insert { id: 3, label: \"x\" }"));
    assert!(message.contains("does not accept writes"), "{message}");
}
