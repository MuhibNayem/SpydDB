//! A replica *server* that follows, over a real socket.
//!
//! The routing tests prove a replica refuses what it must and answers what it
//! may. The follower tests prove the follower catches up. This is the join: a
//! `Server` is started with a replica configuration that names the primary's
//! stream, the primary writes **after** the server is listening, and the client
//! on the socket has to receive the new row.
//!
//! Without the server starting the follower — and without publishing each
//! catch-up into the registry the listeners read — that row never arrives,
//! because the server keeps answering from the database it opened.

use std::net::{SocketAddr, TcpStream};
use std::sync::Arc;
use std::time::{Duration, Instant};

use sonic_core::config::NetworkConfig;
use sonic_core::config::SonicConfig;
use sonic_core::types::datum::Value;
use sonic_query::{Database, replication};
use sonic_server::protocol::{
    Request, Response, decode_response, encode_request, read_frame, write_frame,
};
use sonic_server::{ClientIdentity, Databases, ReplicaFollow, ReplicaRole, Server, ServerConfig};

fn config(directory: &std::path::Path) -> SonicConfig {
    let mut configuration = SonicConfig::default();
    configuration.storage.data_dir = directory.to_path_buf();
    configuration.network = NetworkConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        max_connections: 16,
        ..NetworkConfig::default()
    };
    configuration
}

fn wait_for_archive(standby: &std::path::Path, target: u64) {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let status = replication::replication_status(standby).unwrap();
        if status.archived_lsn >= target {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the standby did not ship LSN {target}: {status:?}"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn query(address: SocketAddr, token: &str, sql: &str) -> Response {
    let mut stream = TcpStream::connect(address).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(15)))
        .unwrap();
    let body = encode_request(&Request::Authenticate {
        token: token.to_owned(),
    })
    .unwrap();
    write_frame(&mut stream, &body).unwrap();
    let body = read_frame(&mut stream, 1024 * 1024).unwrap();
    assert!(
        matches!(decode_response(&body).unwrap(), Response::Authenticated { .. }),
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

#[test]
fn a_running_replica_server_answers_a_row_the_primary_wrote_after_it_started() {
    let source = tempfile::TempDir::new().unwrap();
    let standby = tempfile::TempDir::new().unwrap();
    let replica_directory = tempfile::TempDir::new().unwrap();
    let scratch = tempfile::TempDir::new().unwrap();

    // --- the primary writes, and ships ---------------------------------------
    let primary = Arc::new(Database::open(&config(source.path())).unwrap());
    let _spine = replication::start_replication_spine(
        &primary,
        standby.path().to_path_buf(),
        Duration::from_millis(20),
    )
    .unwrap();
    primary
        .execute("create collection live { id: u64 primary, value: text }")
        .unwrap();
    // The role is created on the primary, so every catch-up carries it. A role
    // granted only on the promoted copy would vanish the first time the
    // follower rebuilt from the shipped base.
    primary
        .execute("create role reader { grant select on collection(live) }")
        .unwrap();
    primary
        .execute("live | insert { id: 1, value: \"before\" }")
        .unwrap();
    let first = primary.last_lsn();
    wait_for_archive(standby.path(), first);

    // --- a replica server starts on what has shipped ------------------------
    let promoted = Arc::new(
        replication::promote_replica(
            standby.path(),
            replica_directory.path(),
            first,
            &config(replica_directory.path()),
        )
        .unwrap(),
    );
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
            follow: Some(ReplicaFollow {
                base: standby.path().join("base"),
                archive: standby.path().to_path_buf(),
                scratch: scratch.path().to_path_buf(),
                interval_millis: 50,
            }),
        }),
        ..ServerConfig::default()
    };
    let server = Server::start_with_databases(
        Databases::new("sonicdb", Arc::clone(&promoted)),
        config(replica_directory.path()),
        server_config,
    )
    .unwrap();
    std::mem::forget(promoted);
    let address = SocketAddr::from(([127, 0, 0, 1], server.address().port()));

    // The server answers what had shipped.
    assert_eq!(
        rows(&query(
            address,
            "replica-token",
            "live | consistency eventual | pick id, value"
        )),
        1,
        "the replica server did not answer the promoted row"
    );

    // --- write *after* the server is already listening ---------------------
    primary
        .execute("live | insert { id: 2, value: \"after\" }")
        .unwrap();
    let second = primary.last_lsn();
    wait_for_archive(standby.path(), second);

    // The already-running server must answer the new row over the socket.
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let response = query(address, "replica-token", "live | consistency eventual | pick id");
        if rows(&response) == 2 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the running replica server answers {} rows; it did not follow the primary",
            rows(&response)
        );
        std::thread::sleep(Duration::from_millis(100));
    }
    // And the value is the primary's, not a placeholder.
    assert_eq!(
        query(
            address,
            "replica-token",
            "live | consistency eventual | where id == 2 | pick value"
        )
        .pipe_rows(),
        vec![vec![Value::Text(Arc::from("after"))]]
    );
    // The replica still refuses a write, so following did not make it a primary.
    let refused = match query(address, "replica-token", "live | insert { id: 3, value: \"x\" }") {
        Response::Error { message, .. } => message,
        other => panic!("the replica accepted a write: {other:?}"),
    };
    assert!(refused.contains("does not accept writes"), "{refused}");
}

/// Read rows from a result, for the value assertion.
trait Rows {
    fn pipe_rows(self) -> Vec<Vec<Value>>;
}

impl Rows for Response {
    fn pipe_rows(self) -> Vec<Vec<Value>> {
        match self {
            Response::Result { rows, .. } => rows,
            other => panic!("expected rows, got {other:?}"),
        }
    }
}
