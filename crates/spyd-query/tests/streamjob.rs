//! Stream processing: windowed aggregation over a change stream.
//!
//! The tests are about the properties a windowed job must have: a row lands in
//! the window its event time says, a window is not emitted while a late row
//! could still join it, a hopping window puts a row in every window that
//! contains it, and a recomputation updates the window's row rather than
//! appending a second.

use std::path::Path;

use spyd_core::config::SpydConfig;
use spyd_core::types::datum::Value;
use spyd_query::Database;
use tempfile::TempDir;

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

const MINUTE: i64 = 60 * 1_000_000;

/// A timestamp `micros` after the epoch, as the text a row holds.
fn stamp(micros: i64) -> String {
    chrono::DateTime::from_timestamp_micros(micros)
        .unwrap_or_else(|| chrono::DateTime::from_timestamp_micros(0).expect("the epoch"))
        .format("%Y-%m-%dT%H:%M:%S%.6fZ")
        .to_string()
}

fn setup(database: &Database) {
    run(
        database,
        "create collection events { id: u64 primary, ts: timestamp, host: text, latency: i64 }",
    );
    run(
        database,
        "create collection metrics { window_start: i64 primary, total: u64, mean: f64 }",
    );
    run(database, "create change stream events_stream on events");
}

/// Insert an event at `micros`.
fn event(database: &Database, id: u64, micros: i64, host: &str, latency: i64) {
    run(
        database,
        &format!(
            "events | insert [{{ id: {id}, ts: \"{}\", host: \"{host}\", latency: {latency} }}]",
            stamp(micros)
        ),
    );
}

#[test]
fn a_tumbling_window_aggregates_the_rows_that_fall_in_it() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    // Four events: two in the first minute and two in the second.
    event(&database, 1, 10 * 1_000_000, "a", 10);
    event(&database, 2, 20 * 1_000_000, "a", 20);
    event(&database, 3, MINUTE + 10 * 1_000_000, "a", 30);
    event(&database, 4, MINUTE + 20 * 1_000_000, "a", 40);
    run(
        &database,
        "create stream job counts from stream events_stream window tumbling 1m by ts \
         agg count() as total, avg(latency) as mean into metrics key window_start every 1s",
    );
    run(&database, "run stream job counts");
    // The watermark is the newest event time (~90s), so the first window has
    // closed; the second has not, because nothing is late enough yet.
    let read = rows(
        &database,
        "metrics | sort window_start | pick window_start, total",
    );
    assert_eq!(read.len(), 1, "the closed window: {read:?}");
    assert_eq!(read[0][0], Value::I64(0));
    assert_eq!(read[0][1], Value::U64(2), "two rows fall in [0, 60s)");
}

#[test]
fn a_window_stays_open_until_its_allowed_lateness_passes() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    event(&database, 1, 10 * 1_000_000, "a", 10);
    // An event far into the second minute: without lateness the first window
    // would close the moment it ended.
    event(&database, 2, 90 * 1_000_000, "a", 20);
    run(
        &database,
        "create stream job lateness from stream events_stream window tumbling 1m by ts \
         agg count() as total into metrics key window_start allowed lateness 2m every 1s",
    );
    run(&database, "run stream job lateness");
    // The watermark is 90s; the first window closes at 60s + 2m = 180s, so it
    // is still open and nothing is written.
    assert_eq!(
        rows(&database, "metrics | agg count() as n")[0][0],
        Value::U64(0),
        "the first window is still open"
    );
    // A later event pushes the watermark past the lateness, and the window
    // closes.
    event(&database, 3, 200 * 1_000_000, "a", 30);
    run(&database, "run stream job lateness");
    let read = rows(
        &database,
        "metrics | sort window_start | pick window_start, total",
    );
    assert_eq!(read.len(), 1, "the first window closed: {read:?}");
    assert_eq!(read[0][1], Value::U64(1));
}

#[test]
fn a_hopping_window_puts_a_row_in_every_window_that_contains_it() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    // One event at 90s. With a three-minute window sliding every minute it is
    // inside the windows starting at -60s, 0 and 60s.
    event(&database, 1, 90 * 1_000_000, "a", 10);
    event(&database, 2, 400 * 1_000_000, "a", 20);
    run(
        &database,
        "create stream job sliding from stream events_stream window hopping 3m slide 1m by ts \
         agg count() as total into metrics key window_start every 1s",
    );
    run(&database, "run stream job sliding");
    // The watermark is 400s, so every window the first event is in has closed.
    let read = rows(
        &database,
        "metrics | sort window_start | pick window_start, total",
    );
    assert!(read.len() >= 3, "three overlapping windows: {read:?}");
    let starts: Vec<i64> = read
        .iter()
        .map(|row| match row[0] {
            Value::I64(start) => start,
            _ => 0,
        })
        .collect();
    assert!(starts.contains(&(-MINUTE)), "{starts:?}");
    assert!(starts.contains(&0), "{starts:?}");
    assert!(starts.contains(&MINUTE), "{starts:?}");
}

#[test]
fn a_recomputation_updates_the_window_rather_than_appending() {
    // The exactly-once property: a window's key is its start, so a second run
    // that recomputes it updates the same row.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    event(&database, 1, 10 * 1_000_000, "a", 10);
    event(&database, 2, 90 * 1_000_000, "a", 20);
    run(
        &database,
        "create stream job stable from stream events_stream window tumbling 1m by ts \
         agg count() as total into metrics key window_start every 1s",
    );
    run(&database, "run stream job stable");
    assert_eq!(
        rows(&database, "metrics | agg count() as n")[0][0],
        Value::U64(1)
    );
    // A second run with no new changes writes nothing new.
    run(&database, "run stream job stable");
    assert_eq!(
        rows(&database, "metrics | agg count() as n")[0][0],
        Value::U64(1),
        "the window is one row however many runs recomputed it"
    );
}

#[test]
fn a_delete_does_not_change_a_count_that_already_happened() {
    // A deleted row is not a row that never happened: the window that counted
    // it keeps its count, and the delete advances the cursor without adding a
    // reading.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    event(&database, 1, 10 * 1_000_000, "a", 10);
    event(&database, 2, 90 * 1_000_000, "a", 20);
    run(
        &database,
        "create stream job counted from stream events_stream window tumbling 1m by ts \
         agg count() as total into metrics key window_start every 1s",
    );
    run(&database, "run stream job counted");
    assert_eq!(rows(&database, "metrics | pick total")[0][0], Value::U64(1));
    // The first event is deleted; the window it was counted in does not change.
    run(&database, "events | where id == 1 | delete");
    run(&database, "run stream job counted");
    assert_eq!(
        rows(&database, "metrics | pick total")[0][0],
        Value::U64(1),
        "a deletion does not rewrite history"
    );
}

#[test]
fn a_job_survives_a_reopen_with_its_cursor_and_watermark() {
    let directory = TempDir::new().unwrap();
    {
        let database = open(directory.path());
        setup(&database);
        event(&database, 1, 10 * 1_000_000, "a", 10);
        event(&database, 2, 90 * 1_000_000, "a", 20);
        run(
            &database,
            "create stream job durable from stream events_stream window tumbling 1m by ts \
             agg count() as total into metrics key window_start every 1s",
        );
        run(&database, "run stream job durable");
    }
    let database = open(directory.path());
    let report = rows(&database, "system | stats stream_jobs");
    assert_eq!(report.len(), 1, "the job survived: {report:?}");
    assert!(
        matches!(report[0][6], Value::Timestamp(_)),
        "a watermark: {report:?}"
    );
    assert!(
        matches!(report[0][5], Value::U64(cursor) if cursor > 0),
        "a cursor"
    );
    // And the window it wrote is still there.
    assert_eq!(
        rows(&database, "metrics | agg count() as n")[0][0],
        Value::U64(1)
    );
}

#[test]
fn a_slide_that_does_not_divide_the_window_is_refused() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    let error = database
        .execute(
            "create stream job bad from stream events_stream window hopping 90s slide 1m by ts \
             agg count() as total into metrics key window_start every 1s",
        )
        .unwrap_err();
    assert!(
        error.to_string().contains("whole number of slides"),
        "{error}"
    );
}

#[test]
fn a_slide_longer_than_the_window_is_refused() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    let error = database
        .execute(
            "create stream job bad from stream events_stream window hopping 1m slide 2m by ts \
             agg count() as total into metrics key window_start every 1s",
        )
        .unwrap_err();
    assert!(error.to_string().contains("must not be longer"), "{error}");
}

#[test]
fn a_job_over_a_stream_that_is_not_a_change_stream_is_refused() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    let error = database
        .execute(
            "create stream job bad from stream events window tumbling 1m by ts \
             agg count() as total into metrics key window_start every 1s",
        )
        .unwrap_err();
    assert!(error.to_string().contains("not a change stream"), "{error}");
}

#[test]
fn a_window_kind_that_is_not_one_of_the_three_is_refused() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    let error = database
        .execute(
            "create stream job bad from stream events_stream window calendar 1m by ts \
             agg count() as total into metrics key window_start every 1s",
        )
        .unwrap_err();
    assert!(error.to_string().contains("is not a window"), "{error}");
}

#[test]
fn a_job_keyed_outside_the_primary_key_is_refused() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    let error = database
        .execute(
            "create stream job bad from stream events_stream window tumbling 1m by ts \
             agg count() as total into metrics key total every 1s",
        )
        .unwrap_err();
    assert!(
        error.to_string().contains("not part of the primary key"),
        "{error}"
    );
}

#[test]
fn a_job_schedule_is_honoured() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    run(
        &database,
        "create stream job scheduled from stream events_stream window tumbling 1m by ts \
         agg count() as total into metrics key window_start every 1h",
    );
    let now = 1_700_000_000_000_000i64;
    assert_eq!(database.run_stream_jobs(now).unwrap().len(), 1);
    assert!(
        database
            .run_stream_jobs(now + 1_000_000)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn dropping_a_job_leaves_the_sink_and_its_windows() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    event(&database, 1, 10 * 1_000_000, "a", 10);
    event(&database, 2, 90 * 1_000_000, "a", 20);
    run(
        &database,
        "create stream job gone from stream events_stream window tumbling 1m by ts \
         agg count() as total into metrics key window_start every 1s",
    );
    run(&database, "run stream job gone");
    run(&database, "drop stream job gone");
    assert_eq!(
        rows(&database, "metrics | agg count() as n")[0][0],
        Value::U64(1),
        "the window it wrote stays"
    );
    let again = run(&database, "drop stream job if exists gone");
    assert!(again.message.unwrap_or_default().contains("does not exist"));
}

#[test]
fn a_job_that_aggregates_a_field_computes_the_engines_own_answer() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    event(&database, 1, 10 * 1_000_000, "a", 10);
    event(&database, 2, 20 * 1_000_000, "a", 30);
    event(&database, 3, 90 * 1_000_000, "a", 1);
    run(
        &database,
        "create stream job averages from stream events_stream window tumbling 1m by ts \
         agg count() as total, avg(latency) as mean into metrics key window_start every 1s",
    );
    run(&database, "run stream job averages");
    let read = rows(&database, "metrics | sort window_start | pick total, mean");
    assert_eq!(read.len(), 1, "{read:?}");
    assert_eq!(read[0][0], Value::U64(2));
    // The mean of 10 and 30 is 20, which is what the engine computes for the
    // same rows in a query.
    let expected = rows(
        &database,
        "events | where id <= 2 | agg avg(latency) as mean | pick mean",
    );
    assert_eq!(read[0][1], expected[0][0], "the same average a query gives");
    assert_eq!(read[0][1], Value::F64(20.0));
}

#[test]
fn a_session_window_groups_rows_that_arrive_within_the_gap() {
    // A session is defined by the gaps between rows, not by boundaries on the
    // clock: two rows a second apart are one session however the clock falls.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    // Two rows close together, then a gap of ten minutes, then two more.
    event(&database, 1, 10 * 1_000_000, "a", 10);
    event(&database, 2, 40 * 1_000_000, "a", 20);
    event(&database, 3, 610 * 1_000_000, "a", 30);
    event(&database, 4, 640 * 1_000_000, "a", 40);
    // A watermark far past both sessions, so both close.
    event(&database, 5, 3_600 * 1_000_000, "a", 50);
    run(
        &database,
        "create stream job sessions from stream events_stream window session 5m by ts \
         agg count() as total into metrics key window_start every 1s",
    );
    run(&database, "run stream job sessions");
    let read = rows(
        &database,
        "metrics | sort window_start | pick window_start, total",
    );
    // Two sessions of two rows; the fifth row is its own session, still open.
    assert_eq!(read.len(), 2, "two closed sessions: {read:?}");
    let starts: Vec<i64> = read
        .iter()
        .map(|row| match row[0] {
            Value::I64(start) => start,
            _ => 0,
        })
        .collect();
    assert_eq!(starts, vec![10 * 1_000_000, 610 * 1_000_000]);
    assert_eq!(read[0][1], Value::U64(2), "the first session's two rows");
    assert_eq!(read[1][1], Value::U64(2), "the second session's two rows");
}

#[test]
fn a_session_stays_open_while_rows_keep_arriving() {
    // A session of many rows lasts as long as the rows do: its end is the last
    // row, not the first plus the gap.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    // Six rows a minute apart: one session of six, spanning five minutes,
    // against a two-minute gap.
    for index in 0..6 {
        event(
            &database,
            index + 1,
            (index as i64 + 1) * 60 * 1_000_000,
            "a",
            10,
        );
    }
    // A watermark ten minutes past the last row closes it.
    event(&database, 99, 1_200 * 1_000_000, "a", 10);
    run(
        &database,
        "create stream job long_session from stream events_stream window session 2m by ts \
         agg count() as total into metrics key window_start every 1s",
    );
    run(&database, "run stream job long_session");
    let read = rows(
        &database,
        "metrics | sort window_start | pick window_start, total",
    );
    assert!(!read.is_empty(), "the long session closed: {read:?}");
    assert_eq!(
        read[0][1],
        Value::U64(6),
        "all six rows are one session: {read:?}"
    );
}

#[test]
fn a_session_that_named_a_slide_is_refused() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    let error = database
        .execute(
            "create stream job bad from stream events_stream window session 5m slide 1m by ts \
             agg count() as total into metrics key window_start every 1s",
        )
        .unwrap_err();
    assert!(error.to_string().contains("has no `slide`"), "{error}");
}
