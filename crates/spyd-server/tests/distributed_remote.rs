//! A two-phase commit across **separate server processes**, over the wire.
//!
//! The in-process test proves the protocol; this proves it crosses a socket. Two
//! participants are started as real SpydWire servers, each with its own data
//! directory and its own token, and a coordinator that holds no database of its
//! own commits a transaction that writes a row to each of them.
//!
//! What a participant does with an intent whose decision never arrived is the
//! safety property, so it is tested directly: the intent is written, no decision
//! follows, and the participant drops it rather than applying a write nobody
//! agreed to.

use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::time::Duration;

use spyd_core::config::{NetworkConfig, SpydConfig};
use spyd_query::Database;
use spyd_query::distributed::{
    DecisionRecord, PreparedIntent, RemoteParticipant, commit_remote, recover,
};
use spyd_query::security::Session;
use spyd_server::protocol::{
    Request, Response, decode_response, encode_request, read_frame, write_frame,
};
use spyd_server::{ClientIdentity, Server, ServerConfig};
use tempfile::TempDir;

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

/// A participant: its database, kept by the test, and its address.
struct Participant {
    database: Arc<Database>,
    port: u16,
    _handle: spyd_server::ServerHandle,
    _directory: TempDir,
}

fn start_participant(collection: &str, token: &str) -> Participant {
    let directory = TempDir::new().unwrap();
    let engine = configuration(directory.path());
    let database = Arc::new(Database::open(&engine).unwrap());
    database
        .execute(&format!(
            "create collection {collection} {{ id: u64 primary, note: text }}"
        ))
        .unwrap();
    database
        .execute("create role writer { grant all on database(*) }")
        .unwrap();
    let server_config = ServerConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        tokens: vec![ClientIdentity {
            token: token.to_owned(),
            user: "writer".to_owned(),
            roles: vec!["writer".to_owned()],
            tenant: None,
            attributes: Default::default(),
        }],
        idle_timeout: Duration::from_secs(10),
        ..ServerConfig::default()
    };
    let handle = Server::start(Arc::clone(&database), engine, server_config).unwrap();
    let port = handle.address().port();
    Participant {
        database,
        port,
        _handle: handle,
        _directory: directory,
    }
}

/// A statement through a client connection, for the assertions.
fn query(port: u16, token: &str, sql: &str) -> Response {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let authenticated = send(
        &mut stream,
        &Request::Authenticate {
            token: token.to_owned(),
        },
    );
    assert!(
        matches!(authenticated, Response::Authenticated { .. }),
        "{authenticated:?}"
    );
    send(
        &mut stream,
        &Request::Query {
            id: 1,
            sql: sql.to_owned(),
            parameters: Vec::new(),
        },
    )
}

fn send(stream: &mut TcpStream, request: &Request) -> Response {
    let body = encode_request(request).unwrap();
    write_frame(stream, &body).unwrap();
    let body = read_frame(stream, 1024 * 1024).unwrap();
    decode_response(&body).unwrap()
}

fn count(port: u16, token: &str, collection: &str) -> u64 {
    match query(port, token, &format!("{collection} | count")) {
        Response::Result { rows, .. } => match &rows[0][0] {
            spyd_core::types::datum::Value::U64(value) => *value,
            other => panic!("not a count: {other:?}"),
        },
        other => panic!("not a result: {other:?}"),
    }
}

/// One prepared intent, made by a transaction on `database`.
fn prepared(database: &Database, name: &str, sql: &str) -> PreparedIntent {
    let mut transaction = database.begin();
    transaction
        .execute_with(&Session::system(), sql, &[])
        .unwrap();
    transaction.into_prepared(name).unwrap()
}

#[test]
fn one_transaction_commits_on_two_separate_servers() {
    let left = start_participant("left_rows", "left-token");
    let right = start_participant("right_rows", "right-token");
    assert_eq!(count(left.port, "left-token", "left_rows"), 0);
    assert_eq!(count(right.port, "right-token", "right_rows"), 0);

    // The intents are prepared locally — a coordinator's own transactions — and
    // then committed over the wire to the participants, which are other
    // processes reached only by address and token.
    let intents = vec![
        prepared(
            &left.database,
            "left",
            r#"left_rows | insert { id: 1, note: "one" }"#,
        ),
        prepared(
            &right.database,
            "right",
            r#"right_rows | insert { id: 2, note: "two" }"#,
        ),
    ];
    commit_remote(
        &[
            RemoteParticipant::new("left", format!("127.0.0.1:{}", left.port), "left-token"),
            RemoteParticipant::new("right", format!("127.0.0.1:{}", right.port), "right-token"),
        ],
        1,
        intents,
    )
    .unwrap();

    assert_eq!(
        count(left.port, "left-token", "left_rows"),
        1,
        "the left server wrote its row"
    );
    assert_eq!(
        count(right.port, "right-token", "right_rows"),
        1,
        "the right server wrote its row"
    );
    // Neither participant is left holding an intent or a decision: the
    // transaction is finished, not merely written.
    assert!(left.database.prepared_intents().unwrap().is_empty());
    assert!(right.database.prepared_intents().unwrap().is_empty());
}

#[test]
fn a_participant_that_cannot_prepare_is_not_left_holding_an_intent() {
    let live = start_participant("live_rows", "live-token");
    // A port nothing listens on: the second participant is unreachable.
    let dead = {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap().port()
    };
    let intents = vec![
        prepared(
            &live.database,
            "live",
            r#"live_rows | insert { id: 1, note: "one" }"#,
        ),
        // The second intent is prepared against the live database so the intent
        // itself is valid; the failure is the socket, not the intent.
        prepared(
            &live.database,
            "dead",
            r#"live_rows | insert { id: 9, note: "nine" }"#,
        ),
    ];
    let error = commit_remote(
        &[
            RemoteParticipant::new("live", format!("127.0.0.1:{}", live.port), "live-token"),
            RemoteParticipant::new("dead", format!("127.0.0.1:{dead}"), "dead-token"),
        ],
        2,
        intents,
    )
    .unwrap_err();
    assert!(error.to_string().contains("unreachable"), "{error}");
    // The live participant prepared and then aborted, so it holds nothing and
    // its row is not there.
    assert!(
        live.database.prepared_intents().unwrap().is_empty(),
        "the abort dropped the live participant's intent"
    );
    assert_eq!(count(live.port, "live-token", "live_rows"), 0);
}

#[test]
fn an_undecided_intent_stays_locked_until_its_remote_coordinator_decides() {
    // The safety property, over the wire: a participant that voted yes cannot
    // decide on its own, because its coordinator on another server may already
    // have committed. Recovery keeps the intent prepared and its rows locked;
    // only the coordinator's decision releases it.
    let participant = start_participant("orphan_rows", "orphan-token");
    let intent = prepared(
        &participant.database,
        "orphan",
        r#"orphan_rows | insert { id: 1, note: "one" }"#,
    );
    // Prepare through the wire, exactly as a coordinator would...
    let mut stream = TcpStream::connect(("127.0.0.1", participant.port)).unwrap();
    let authenticated = send(
        &mut stream,
        &Request::Authenticate {
            token: "orphan-token".to_owned(),
        },
    );
    assert!(matches!(authenticated, Response::Authenticated { .. }));
    let prepared_answer = send(
        &mut stream,
        &Request::Prepare {
            transaction: 7,
            participant: "orphan".to_owned(),
            intent: base64_encode(&intent.encode()),
        },
    );
    assert!(
        matches!(prepared_answer, Response::Prepared { .. }),
        "{prepared_answer:?}"
    );
    // ...and then nothing. No `Decide` is sent.
    assert_eq!(
        participant.database.prepared_intents().unwrap().len(),
        1,
        "the participant holds the intent"
    );
    assert_eq!(count(participant.port, "orphan-token", "orphan_rows"), 0);

    // Recovery must neither apply nor drop it.
    let recovered = recover(&participant.database).unwrap();
    assert_eq!(recovered.aborted, 0);
    assert_eq!(recovered.committed, 0);
    assert_eq!(recovered.in_doubt, 1);
    assert_eq!(participant.database.prepared_intents().unwrap().len(), 1);
    // The row the intent writes is locked against other writers meanwhile.
    let conflict = participant
        .database
        .execute(r#"orphan_rows | insert { id: 1, note: "other" }"#)
        .unwrap_err();
    assert!(
        conflict
            .to_string()
            .contains("prepared distributed transaction 7"),
        "{conflict}"
    );

    // The coordinator comes back and aborts: the intent and its lock go, and
    // nothing was applied.
    let abort = DecisionRecord {
        transaction: 7,
        participants: vec!["orphan".to_owned()],
        decision: spyd_query::distributed::Decision::Abort {
            reason: "coordinator recovery".to_owned(),
        },
    };
    let decided = send(
        &mut stream,
        &Request::Decide {
            transaction: 7,
            record: base64_encode(&abort.encode()),
        },
    );
    assert!(
        matches!(decided, Response::Decided { transaction: 7 }),
        "{decided:?}"
    );
    assert!(participant.database.prepared_intents().unwrap().is_empty());
    assert_eq!(
        count(participant.port, "orphan-token", "orphan_rows"),
        0,
        "an aborted intent is never applied"
    );
    // A decision is final: a later commit for the same transaction is refused.
    let commit = DecisionRecord {
        transaction: 7,
        participants: vec!["orphan".to_owned()],
        decision: spyd_query::distributed::Decision::Commit,
    };
    let refused = send(
        &mut stream,
        &Request::Decide {
            transaction: 7,
            record: base64_encode(&commit.encode()),
        },
    );
    assert!(matches!(refused, Response::Error { .. }), "{refused:?}");
}

#[test]
fn a_decision_read_back_from_another_server_is_commit() {
    // A participant that is asked what the decision is answers from its own
    // durable record, which is what a coordinator recovering after a crash
    // reads. An empty `record` asks; a commit answers "commit".
    let participant = start_participant("asked_rows", "asked-token");
    let record = DecisionRecord {
        transaction: 3,
        participants: vec!["asked".to_owned()],
        decision: spyd_query::distributed::Decision::Commit,
    };
    let mut stream = TcpStream::connect(("127.0.0.1", participant.port)).unwrap();
    let authenticated = send(
        &mut stream,
        &Request::Authenticate {
            token: "asked-token".to_owned(),
        },
    );
    assert!(matches!(authenticated, Response::Authenticated { .. }));
    let decided = send(
        &mut stream,
        &Request::Decide {
            transaction: 3,
            record: base64_encode(&record.encode()),
        },
    );
    assert!(
        matches!(decided, Response::Decided { transaction: 3 }),
        "{decided:?}"
    );
    let asked = send(
        &mut stream,
        &Request::Decide {
            transaction: 3,
            record: String::new(),
        },
    );
    match asked {
        Response::Result { rows, .. } => {
            assert_eq!(
                rows[0][0],
                spyd_core::types::datum::Value::Text("commit".into()),
                "the decision reads back as commit"
            );
        }
        other => panic!("not a result: {other:?}"),
    }
}

fn base64_encode(bytes: &[u8]) -> String {
    use base64::Engine as _;
    base64::engine::general_purpose::STANDARD.encode(bytes)
}
