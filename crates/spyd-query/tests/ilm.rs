//! Data streams and index lifecycle management.
//!
//! The tests drive the policy with an explicit clock rather than waiting for
//! time to pass, so what they check is the policy's arithmetic and its effect
//! on real rows: a row moves to cold storage at the age it was said to, is
//! deleted at the age it was said to, and nothing happens before that.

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

/// The microseconds a `create data stream` stage's duration means.
const DAY: i64 = 86_400 * 1_000_000;

fn setup(database: &Database) {
    run(
        database,
        "create collection events { id: u64 primary, ts: timestamp, payload: text }",
    );
}

/// The RFC 3339 text of a time `days` before `now`.
fn stamp(now: i64, days: i64) -> String {
    let at = now - days * DAY;
    chrono::DateTime::from_timestamp_micros(at)
        .unwrap_or_else(|| chrono::DateTime::from_timestamp_micros(0).expect("the epoch"))
        .format("%Y-%m-%dT%H:%M:%S%.6fZ")
        .to_string()
}

/// Insert a row whose event time is `days` before `now`.
fn insert_at(database: &Database, id: u64, now: i64, days: i64) {
    let ts = stamp(now, days);
    run(
        database,
        &format!("events | insert [{{ id: {id}, ts: \"{ts}\", payload: \"p{id}\" }}]"),
    );
}

#[test]
fn a_data_stream_ages_rows_through_cold_and_into_deletion() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    // A row 20 days old has passed both stages; one 3 days old has passed
    // neither; one 10 days old has passed the first.
    let now = 1_700_000_000_000_000i64;
    insert_at(&database, 1, now, 20);
    insert_at(&database, 2, now, 10);
    insert_at(&database, 3, now, 3);

    run(
        &database,
        "create data stream events_life on events by ts stages \
         { hot, warm after 7d, delete after 14d }",
    );
    let outcome = database.run_lifecycle(now).unwrap();
    let (_, tick) = outcome
        .iter()
        .find(|(name, _)| name.contains("events_life"))
        .unwrap_or_else(|| panic!("no outcome for the stream: {outcome:?}"));
    // The 20-day row is past the delete stage, the 10-day row is due for cold.
    assert_eq!(
        tick.deleted_rows, 1,
        "only the row past the delete stage: {tick:?}"
    );
    // The rows that remain are the 10-day and 3-day ones.
    let remaining = rows(&database, "events | sort id | pick id");
    assert_eq!(remaining.len(), 2, "{remaining:?}");
    assert_eq!(remaining[0][0], Value::U64(2));
    assert_eq!(remaining[1][0], Value::U64(3));
}

#[test]
fn a_stage_that_is_not_due_does_nothing() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    let now = 1_700_000_000_000_000i64;
    insert_at(&database, 1, now, 1);
    insert_at(&database, 2, now, 2);
    run(
        &database,
        "create data stream young on events by ts stages \
         { hot, warm after 7d, delete after 30d }",
    );
    let outcome = database.run_lifecycle(now).unwrap();
    let (_, tick) = &outcome[0];
    assert_eq!(tick.deleted_rows, 0, "nothing is old enough: {tick:?}");
    assert_eq!(
        tick.migrated_rows, 0,
        "nothing is old enough to migrate: {tick:?}"
    );
    assert_eq!(
        rows(&database, "events | agg count() as n")[0][0],
        Value::U64(2)
    );
}

#[test]
fn a_row_with_a_null_time_is_never_deleted() {
    // Deleting a row because its time is missing would remove data the policy
    // never described.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    let now = 1_700_000_000_000_000i64;
    run(
        &database,
        "events | insert [{ id: 1, ts: null, payload: \"no time\" }]",
    );
    insert_at(&database, 2, now, 100);
    run(
        &database,
        "create data stream with_null on events by ts stages \
         { hot, delete after 7d }",
    );
    let outcome = database.run_lifecycle(now).unwrap();
    assert_eq!(outcome[0].1.deleted_rows, 1, "only the row with a time");
    let remaining = rows(&database, "events | pick id");
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0][0], Value::U64(1), "the null-time row survives");
}

#[test]
fn a_deletion_is_a_real_change_so_a_change_stream_sees_it() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    let now = 1_700_000_000_000_000i64;
    insert_at(&database, 1, now, 100);
    run(
        &database,
        "create data stream observed on events by ts stages { hot, delete after 7d }",
    );
    run(&database, "create change stream watching");
    database.run_lifecycle(now).unwrap();
    // The deletion went through the engine, so it is in the log like any other
    // write: an archive consumer sees the row the policy removed.
    let changes = rows(&database, "read change stream watching");
    assert!(
        changes
            .iter()
            .any(|row| row[2] == Value::Text("delete".into())),
        "the lifecycle deletion is a change: {changes:?}"
    );
}

#[test]
fn a_policy_over_a_field_that_is_not_a_timestamp_is_refused() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    let error = database
        .execute("create data stream bad on events by payload stages { hot, delete after 7d }")
        .unwrap_err();
    assert!(error.to_string().contains("not a timestamp"), "{error}");
}

#[test]
fn a_policy_over_a_field_the_collection_lacks_is_refused() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    let error = database
        .execute("create data stream bad on events by absent stages { hot, delete after 7d }")
        .unwrap_err();
    assert!(error.to_string().contains("absent"), "{error}");
}

#[test]
fn a_policy_that_does_not_begin_hot_is_refused() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    let error = database
        .execute("create data stream bad on events by ts stages { warm after 7d }")
        .unwrap_err();
    assert!(error.to_string().contains("begins at `hot`"), "{error}");
}

#[test]
fn a_policy_whose_stages_go_backwards_is_refused() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    let error = database
        .execute(
            "create data stream bad on events by ts stages \
             { hot, delete after 30d, warm after 7d }",
        )
        .unwrap_err();
    assert!(
        error.to_string().contains("later than the one before"),
        "{error}"
    );
}

#[test]
fn a_stage_name_that_is_not_one_of_the_four_is_refused() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    let error = database
        .execute("create data stream bad on events by ts stages { hot, freeze after 7d }")
        .unwrap_err();
    assert!(error.to_string().contains("is not a stage"), "{error}");
}

#[test]
fn a_data_stream_survives_a_reopen_and_reports_when_it_ran() {
    let directory = TempDir::new().unwrap();
    let now = 1_700_000_000_000_000i64;
    {
        let database = open(directory.path());
        setup(&database);
        insert_at(&database, 1, now, 100);
        run(
            &database,
            "create data stream durable on events by ts stages { hot, delete after 7d }",
        );
        database.run_lifecycle(now).unwrap();
    }
    let database = open(directory.path());
    let report = rows(&database, "system | stats ilm");
    assert_eq!(report.len(), 1, "the stream survived: {report:?}");
    // The report names the stream by its qualified name, which is what a
    // caller writes when it ack or drops it.
    assert_eq!(
        report[0][0],
        Value::Text("public.durable".into()),
        "{report:?}"
    );
    assert_eq!(report[0][1], Value::Text("events".into()));
    assert_eq!(report[0][2], Value::Text("ts".into()));
    // The last run is recorded, which is what says the policy is fresh.
    assert!(matches!(report[0][4], Value::Timestamp(_)), "{report:?}");
}

#[test]
fn dropping_a_data_stream_keeps_the_collection_and_its_rows() {
    // The stream is the policy, not the data: dropping it stops the aging and
    // removes nothing.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    let now = 1_700_000_000_000_000i64;
    insert_at(&database, 1, now, 100);
    run(
        &database,
        "create data stream short_lived on events by ts stages { hot, delete after 7d }",
    );
    run(&database, "drop data stream short_lived");
    assert!(database.run_lifecycle(now).unwrap().is_empty());
    assert_eq!(
        rows(&database, "events | agg count() as n")[0][0],
        Value::U64(1),
        "the row is still there"
    );
    // And the name is free again.
    run(
        &database,
        "create data stream short_lived on events by ts stages { hot, delete after 7d }",
    );
}

#[test]
fn dropping_a_data_stream_twice_with_if_exists_says_it_was_gone() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    run(
        &database,
        "create data stream gone on events by ts stages { hot, delete after 7d }",
    );
    run(&database, "drop data stream gone");
    let result = run(&database, "drop data stream if exists gone");
    assert!(
        result
            .message
            .unwrap_or_default()
            .contains("does not exist")
    );
}

#[test]
fn the_lifecycle_worker_runs_on_its_own_and_stops_promptly() {
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    let directory = TempDir::new().unwrap();
    let mut config = SpydConfig::default();
    config.storage.data_dir = directory.path().to_path_buf();
    let database = Arc::new(Database::open(&config).unwrap());
    setup(&database);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_micros() as i64)
        .unwrap();
    insert_at(&database, 1, now, 100);
    run(
        &database,
        "create data stream ticking on events by ts stages { hot, delete after 7d }",
    );
    let handle = database.start_lifecycle(Duration::from_millis(20)).unwrap();
    // The worker uses the real clock, and the row is old relative to it, so it
    // is deleted without the test calling anything.
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut deleted = false;
    while Instant::now() < deadline {
        if rows(&database, "events | agg count() as n")[0][0] == Value::U64(0) {
            deleted = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(deleted, "the worker deleted the old row");
    // Dropping the handle stops and joins the thread: a test that leaves it
    // running would pass and then interfere with the next one.
    let started = Instant::now();
    drop(handle);
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "the worker stopped"
    );
}

#[test]
fn two_streams_over_one_collection_each_age_it_once() {
    // A second policy over the same collection is a mistake, but it must not
    // double-delete: the work is idempotent.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    let now = 1_700_000_000_000_000i64;
    insert_at(&database, 1, now, 100);
    insert_at(&database, 2, now, 100);
    run(
        &database,
        "create data stream one on events by ts stages { hot, delete after 7d }",
    );
    run(
        &database,
        "create data stream two on events by ts stages { hot, delete after 7d }",
    );
    let outcome = database.run_lifecycle(now).unwrap();
    let deleted: u64 = outcome.iter().map(|(_, tick)| tick.deleted_rows).sum();
    // Both rows are deleted exactly once between the two streams.
    assert_eq!(deleted, 2, "{outcome:?}");
    assert_eq!(
        rows(&database, "events | agg count() as n")[0][0],
        Value::U64(0)
    );
}

#[test]
fn the_warm_stage_moves_a_row_by_its_own_event_time() {
    // A backfilled row carries last year's event time and committed a moment
    // ago. A stage written in event time must move it, which a policy using the
    // commit time would not.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    let now = 1_700_000_000_000_000i64;
    insert_at(&database, 1, now, 30);
    insert_at(&database, 2, now, 1);
    run(
        &database,
        "create data stream warmed on events by ts stages \
         { hot, warm after 7d, delete after 365d }",
    );
    let outcome = database.run_lifecycle(now).unwrap();
    let (_, tick) = &outcome[0];
    assert_eq!(
        tick.migrated_rows, 1,
        "only the 30-day row is past the warm stage: {tick:?}"
    );
    // The row is still readable, which is the point of a cold tier.
    let read = rows(&database, "events | sort id | pick id");
    assert_eq!(read.len(), 2, "cold rows are still rows: {read:?}");
    assert_eq!(read[0][0], Value::U64(1));
    // And the warm stage is idempotent: running it again moves nothing, because
    // the row is already cold.
    let again = database.run_lifecycle(now).unwrap();
    assert_eq!(again[0].1.migrated_rows, 0, "nothing is hot any more");
}

#[test]
fn a_multi_tenant_lifecycle_ages_each_namespace_with_its_own_session() {
    // A tenant's rows are only ever aged by a statement run as that tenant. The
    // policy is per collection and the data is per namespace, so the tick runs
    // once per tenant — and this test exists because the first version silently
    // skipped every stream in a multi-tenant store.
    use std::sync::Arc;

    let directory = TempDir::new().unwrap();
    let mut config = SpydConfig::default();
    config.storage.data_dir = directory.path().to_path_buf();
    config.security.multi_tenant_enabled = true;
    let database = Arc::new(Database::open(&config).unwrap());
    setup(&database);
    let now = 1_700_000_000_000_000i64;
    // One row 100 days old in each of two tenants.
    for tenant in [1u64, 2u64] {
        let session = spyd_query::security::Session::system().with_tenant(tenant);
        for id in [1u64, 2] {
            let ts = stamp(now, 100);
            database
                .execute_as(
                    &session,
                    &format!(
                        "events | insert [{{ id: {id}, ts: \"{ts}\", payload: \"t{tenant}\" }}]"
                    ),
                )
                .unwrap();
        }
    }
    run(
        &database,
        "create data stream multi on events by ts stages { hot, delete after 7d }",
    );
    let outcome = database.run_lifecycle(now).unwrap();
    assert_eq!(outcome.len(), 1, "the stream ran: {outcome:?}");
    // Four rows, two in each namespace, all old enough to be deleted.
    assert_eq!(
        outcome[0].1.deleted_rows, 4,
        "every tenant's rows were aged: {outcome:?}"
    );
    // Each tenant's namespace is empty; a tenant cannot see another's rows.
    for tenant in [1u64, 2u64] {
        let session = spyd_query::security::Session::system().with_tenant(tenant);
        let remaining = database
            .execute_as(&session, "events | agg count() as n")
            .unwrap()
            .rows;
        assert_eq!(
            remaining[0][0],
            Value::U64(0),
            "tenant {tenant}'s rows are gone"
        );
    }
}

#[test]
fn a_multi_tenant_lifecycle_leaves_rows_that_are_not_old_enough() {
    // The per-tenant loop must apply the same age rule in every namespace: the
    // one that deletes nothing anywhere.
    use std::sync::Arc;

    let directory = TempDir::new().unwrap();
    let mut config = SpydConfig::default();
    config.storage.data_dir = directory.path().to_path_buf();
    config.security.multi_tenant_enabled = true;
    let database = Arc::new(Database::open(&config).unwrap());
    setup(&database);
    let now = 1_700_000_000_000_000i64;
    for tenant in [3u64, 4u64] {
        let session = spyd_query::security::Session::system().with_tenant(tenant);
        let ts = stamp(now, 1);
        database
            .execute_as(
                &session,
                &format!("events | insert [{{ id: 1, ts: \"{ts}\", payload: \"young\" }}]"),
            )
            .unwrap();
    }
    run(
        &database,
        "create data stream young_multi on events by ts stages { hot, delete after 30d }",
    );
    let outcome = database.run_lifecycle(now).unwrap();
    assert_eq!(
        outcome[0].1.deleted_rows, 0,
        "nothing is old enough: {outcome:?}"
    );
    for tenant in [3u64, 4u64] {
        let session = spyd_query::security::Session::system().with_tenant(tenant);
        let remaining = database
            .execute_as(&session, "events | agg count() as n")
            .unwrap()
            .rows;
        assert_eq!(
            remaining[0][0],
            Value::U64(1),
            "tenant {tenant} keeps its row"
        );
    }
}

#[test]
fn a_multi_tenant_lifecycle_does_nothing_when_no_namespace_holds_data() {
    // An empty multi-tenant store has nothing to age, which is not a failure:
    // the rows arrive when a tenant writes, and the next tick ages them.
    let directory = TempDir::new().unwrap();
    let mut config = SpydConfig::default();
    config.storage.data_dir = directory.path().to_path_buf();
    config.security.multi_tenant_enabled = true;
    let database = Database::open(&config).unwrap();
    setup(&database);
    run(
        &database,
        "create data stream empty_multi on events by ts stages { hot, delete after 7d }",
    );
    let outcome = database.run_lifecycle(1_700_000_000_000_000).unwrap();
    assert!(outcome.is_empty(), "nothing to report: {outcome:?}");
}

#[test]
fn a_collection_larger_than_one_batch_is_migrated_across_several_ticks() {
    // A migration is bounded per tick, so a collection larger than one batch
    // needs several. Each tick must continue where the last stopped: a fresh
    // cursor rescans the rows the first tick already made cold, finds nothing
    // to move, and the rest of the collection never migrates — which is what
    // the first version did, stalling at one batch for ever.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    let now = 1_700_000_000_000_000i64;
    // Three hundred rows, all the same age, against a batch of 128.
    let old = stamp(now, 100);
    let rows: Vec<String> = (0..300)
        .map(|id| format!("{{ id: {id}, ts: \"{old}\", payload: \"p\" }}"))
        .collect();
    run(&database, &format!("events | insert [{}]", rows.join(", ")));
    run(
        &database,
        "create data stream batched on events by ts stages \
         { hot, warm after 7d, delete after 3650d }",
    );
    let mut total = 0u64;
    for _ in 0..6 {
        let outcome = database.run_lifecycle(now).unwrap();
        total += outcome
            .first()
            .map(|(_, tick)| tick.migrated_rows)
            .unwrap_or(0);
    }
    assert_eq!(
        total, 300,
        "every eligible row migrated across the ticks, not just the first batch"
    );
    // And a further tick moves nothing: the work is finished rather than
    // continuing for ever.
    let after = database.run_lifecycle(now).unwrap();
    assert_eq!(after[0].1.migrated_rows, 0, "the pass is complete");
}
