//! The pipeline source kinds that do not need a broker.
//!
//! A file and an HTTP feed are read by byte position, so what these test is the
//! resumability: bytes already read are not read again, a half-written line is
//! not answered until it is terminated, and a rewritten file is read from the
//! start rather than from a position that no longer means anything.

use std::path::Path;

use spyd_core::config::SpydConfig;
use spyd_core::types::datum::Value;
use spyd_query::Database;
use tempfile::TempDir;

/// A filesystem path written as the body of a SQL string literal.
///
/// The lexer reads a backslash as the start of an escape, so a Windows path —
/// `C:\Users\name` — would be parsed as a `\U` escape and rejected before the
/// statement reached the planner. Doubling the backslashes is what makes the
/// literal mean the path on every platform.
fn sql_path(path: &Path) -> String {
    path.display().to_string().replace('\\', "\\\\")
}

fn open(directory: &Path) -> Database {
    let mut config = SpydConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    Database::open(&config).unwrap()
}

fn run(database: &Database, source: &str) -> spyd_query::QueryResult {
    database
        .execute(source)
        .unwrap_or_else(|error| panic!("{source}: {error}"))
}

fn rows(database: &Database, source: &str) -> Vec<Vec<Value>> {
    run(database, source).rows
}

fn setup(database: &Database) {
    run(
        database,
        "create collection events { id: u64 primary, label: text }",
    );
}

#[test]
fn a_file_source_reads_its_lines_into_the_sink() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    let feed = directory.path().join("feed.ndjson");
    std::fs::write(
        &feed,
        "{\"id\": 1, \"label\": \"one\"}\n{\"id\": 2, \"label\": \"two\"}\n",
    )
    .unwrap();
    run(
        &database,
        &format!(
            "create pipeline from_file from file \"{}\" into events key id every 1s",
            sql_path(&feed)
        ),
    );
    run(&database, "run pipeline from_file");
    let read = rows(&database, "events | sort id | pick id, label");
    assert_eq!(read.len(), 2, "{read:?}");
    assert_eq!(read[0][0], Value::U64(1));
    assert_eq!(read[1][1], Value::Text("two".into()));
}

#[test]
fn a_second_poll_reads_only_the_lines_that_were_appended() {
    // The position is a byte offset, so the lines already read are not read
    // again — which is the whole point of a resumable source.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    let feed = directory.path().join("appending.ndjson");
    std::fs::write(&feed, "{\"id\": 1, \"label\": \"one\"}\n").unwrap();
    run(
        &database,
        &format!(
            "create pipeline appending from file \"{}\" into events key id every 1s",
            sql_path(&feed)
        ),
    );
    run(&database, "run pipeline appending");
    assert_eq!(
        rows(&database, "events | agg count() as n")[0][0],
        Value::U64(1)
    );
    // Append two more lines.
    let mut body = std::fs::read_to_string(&feed).unwrap();
    body.push_str("{\"id\": 2, \"label\": \"two\"}\n{\"id\": 3, \"label\": \"three\"}\n");
    std::fs::write(&feed, body).unwrap();
    run(&database, "run pipeline appending");
    let read = rows(&database, "events | sort id | pick id");
    assert_eq!(
        read.len(),
        3,
        "the appended lines were read once each: {read:?}"
    );
    assert_eq!(
        read[0][0],
        Value::U64(1),
        "the first line was not read twice"
    );
}

#[test]
fn a_half_written_line_is_not_answered_until_it_is_terminated() {
    // A record cut in half is not a record. Answering it would put half a row
    // in the sink and lose the other half when the rest arrived.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    let feed = directory.path().join("partial.ndjson");
    std::fs::write(&feed, "{\"id\": 1, \"label\": \"one\"}\n{\"id\": 2, \"lab").unwrap();
    run(
        &database,
        &format!(
            "create pipeline partial from file \"{}\" into events key id every 1s",
            sql_path(&feed)
        ),
    );
    run(&database, "run pipeline partial");
    let read = rows(&database, "events | sort id | pick id");
    assert_eq!(read.len(), 1, "only the complete line: {read:?}");
    assert_eq!(read[0][0], Value::U64(1));
    // Complete the line; the next poll answers it whole.
    let mut body = std::fs::read_to_string(&feed).unwrap();
    body.push_str("el\": \"two\"}\n");
    std::fs::write(&feed, body).unwrap();
    run(&database, "run pipeline partial");
    let read = rows(&database, "events | sort id | pick id, label");
    assert_eq!(read.len(), 2, "{read:?}");
    assert_eq!(read[1][1], Value::Text("two".into()));
}

#[test]
fn a_file_that_was_rewritten_is_read_from_the_start() {
    // A log rotated into place is shorter than the position that pointed into
    // the old one, so reading from that position would skip the new content.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    let feed = directory.path().join("rotated.ndjson");
    std::fs::write(
        &feed,
        "{\"id\": 1, \"label\": \"one\"}\n{\"id\": 2, \"label\": \"two\"}\n",
    )
    .unwrap();
    run(
        &database,
        &format!(
            "create pipeline rotated from file \"{}\" into events key id every 1s",
            sql_path(&feed)
        ),
    );
    run(&database, "run pipeline rotated");
    assert_eq!(
        rows(&database, "events | agg count() as n")[0][0],
        Value::U64(2)
    );
    // Rewrite it with a shorter file, as a rotation does.
    std::fs::write(&feed, "{\"id\": 9, \"label\": \"nine\"}\n").unwrap();
    run(&database, "run pipeline rotated");
    let read = rows(&database, "events | sort id | pick id");
    assert!(
        read.iter().any(|row| row[0] == Value::U64(9)),
        "the rewritten file's line was read: {read:?}"
    );
}

#[test]
fn a_directory_source_reads_every_file_in_name_order() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    let feed = directory.path().join("split");
    std::fs::create_dir(&feed).unwrap();
    std::fs::write(feed.join("a.ndjson"), "{\"id\": 1, \"label\": \"a\"}\n").unwrap();
    std::fs::write(feed.join("b.ndjson"), "{\"id\": 2, \"label\": \"b\"}\n").unwrap();
    run(
        &database,
        &format!(
            "create pipeline split from file \"{}\" into events key id every 1s",
            sql_path(&feed)
        ),
    );
    run(&database, "run pipeline split");
    let read = rows(&database, "events | sort id | pick id");
    assert_eq!(read.len(), 2, "{read:?}");
}

#[test]
fn a_source_kind_this_build_does_not_have_is_refused_at_declaration() {
    // A pipeline that is created and then fails on every tick is a surface that
    // looks present and is not.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    let error = database
        .execute("create pipeline bad from s3 \"bucket\" into events key id every 1s")
        .unwrap_err();
    assert!(
        error.to_string().contains("not a source this build has"),
        "{error}"
    );
}

#[test]
fn a_file_that_does_not_exist_reports_its_failure_rather_than_hanging() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    let absent = directory.path().join("absent.ndjson");
    run(
        &database,
        &format!(
            "create pipeline absent from file \"{}\" into events key id every 1s",
            sql_path(&absent)
        ),
    );
    let outcome = database.run_pipelines(1_700_000_000_000_000).unwrap();
    assert_eq!(outcome.len(), 1);
    assert!(
        outcome[0].1.failure.is_some(),
        "the missing file is reported: {outcome:?}"
    );
    let report = rows(&database, "system | stats pipelines");
    assert!(
        !matches!(report[0][8], Value::Null),
        "the failure is recorded"
    );
}

#[test]
fn a_file_source_survives_a_reopen_with_its_position() {
    let directory = TempDir::new().unwrap();
    let feed = directory.path().join("durable.ndjson");
    {
        let database = open(directory.path());
        setup(&database);
        std::fs::write(&feed, "{\"id\": 1, \"label\": \"one\"}\n").unwrap();
        run(
            &database,
            &format!(
                "create pipeline durable from file \"{}\" into events key id every 1s",
                sql_path(&feed)
            ),
        );
        run(&database, "run pipeline durable");
    }
    // A new process resumes at the position rather than replaying the file.
    let database = open(directory.path());
    let mut body = std::fs::read_to_string(&feed).unwrap();
    body.push_str("{\"id\": 2, \"label\": \"two\"}\n");
    std::fs::write(&feed, body).unwrap();
    run(&database, "run pipeline durable");
    let read = rows(&database, "events | sort id | pick id");
    assert_eq!(read.len(), 2, "only the appended line was new: {read:?}");
}

/// A tiny HTTP server that answers a body, honouring a `Range` request.
///
/// The test needs a real socket rather than a stub: a range request is the
/// whole mechanism the HTTP source resumes by, and a stub that ignored it would
/// pass while the real thing re-read the whole feed on every poll.
fn serve(
    body: String,
    seen: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
) -> (u16, std::thread::JoinHandle<()>) {
    use std::io::{Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let handle = std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { break };
            let mut buffer = [0u8; 4096];
            let read = stream.read(&mut buffer).unwrap_or(0);
            let request = String::from_utf8_lossy(&buffer[..read]).to_string();
            let range = request
                .lines()
                .find(|line| line.to_ascii_lowercase().starts_with("range:"))
                .and_then(|line| line.split('=').nth(1))
                .and_then(|spec| spec.split('-').next())
                .and_then(|start| start.trim().parse::<usize>().ok());
            seen.lock().unwrap().push(match range {
                Some(start) => format!("range:{start}"),
                None => "whole".to_owned(),
            });
            let (status, payload) = match range {
                Some(start) if start < body.len() => {
                    ("206 Partial Content", body[start..].to_owned())
                }
                Some(_) => ("416 Range Not Satisfiable", String::new()),
                None => ("200 OK", body.clone()),
            };
            let response = format!(
                "HTTP/1.1 {status}\r\nContent-Length: {}\r\nETag: \"v1\"\r\n\r\n{payload}",
                payload.len()
            );
            let _ = stream.write_all(response.as_bytes());
            let _ = stream.flush();
        }
    });
    (port, handle)
}

#[test]
fn an_http_source_reads_a_feed_and_resumes_from_its_position() {
    use std::sync::{Arc, Mutex};
    let seen = Arc::new(Mutex::new(Vec::new()));
    let (port, _server) = serve(
        "{\"id\": 1, \"label\": \"one\"}\n{\"id\": 2, \"label\": \"two\"}\n".to_owned(),
        Arc::clone(&seen),
    );
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    run(
        &database,
        &format!(
            "create pipeline from_http from http \"http://127.0.0.1:{port}/feed\" \
             into events key id every 1s"
        ),
    );
    run(&database, "run pipeline from_http");
    let read = rows(&database, "events | sort id | pick id, label");
    assert_eq!(read.len(), 2, "{read:?}");
    assert_eq!(read[0][1], Value::Text("one".into()));

    // The first request asked for the whole body; the second asks for the range
    // after it, which is what makes the source resumable.
    let requests = seen.lock().unwrap().clone();
    assert_eq!(
        requests.first().map(String::as_str),
        Some("whole"),
        "{requests:?}"
    );
    run(&database, "run pipeline from_http");
    let requests = seen.lock().unwrap().clone();
    assert_eq!(requests.len(), 2, "a second poll: {requests:?}");
    assert!(
        requests[1].starts_with("range:"),
        "the second request resumes rather than re-reading: {requests:?}"
    );
    // And nothing was read twice.
    assert_eq!(
        rows(&database, "events | agg count() as n")[0][0],
        Value::U64(2)
    );
}

#[test]
fn an_http_source_that_is_unreachable_reports_its_failure() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    run(
        &database,
        "create pipeline unreachable from http \"http://127.0.0.1:1/feed\" \
         into events key id every 1s",
    );
    let outcome = database.run_pipelines(1_700_000_000_000_000).unwrap();
    assert!(
        outcome[0].1.failure.is_some(),
        "an unreachable feed is reported, not hung on: {outcome:?}"
    );
}
