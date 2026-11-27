//! Transforms: a pipeline that runs on a schedule and writes a collection.
//!
//! The tests are about what makes a transform usable rather than merely
//! present: that a rerun updates instead of duplicating, that `replace` removes
//! what the source stopped producing, that enrichment is a real join, and that
//! a broken transform reports its failure without stopping the others.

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

/// One day in microseconds.
const DAY: i64 = 86_400 * 1_000_000;

fn setup(database: &Database) {
    run(
        database,
        "create collection sales { id: u64 primary, region: text, amount: i64 }",
    );
    run(
        database,
        "create collection totals { region: text primary, total: i64 }",
    );
}

#[test]
fn a_transform_aggregates_its_source_into_the_target() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    run(
        &database,
        "sales | insert [\
         { id: 1, region: \"eu\", amount: 10 }, \
         { id: 2, region: \"eu\", amount: 20 }, \
         { id: 3, region: \"us\", amount: 5 }]",
    );
    run(
        &database,
        "create transform rollup from sales | group by region | agg sum(amount) as total \
         into totals key region mode replace every 60s",
    );
    run(&database, "run transform rollup");
    let read = rows(&database, "totals | sort region | pick region, total");
    assert_eq!(read.len(), 2, "{read:?}");
    assert_eq!(read[0][0], Value::Text("eu".into()));
    assert_eq!(read[0][1], Value::I64(30));
    assert_eq!(read[1][1], Value::I64(5));
}

#[test]
fn a_rerun_updates_rather_than_duplicating_because_the_target_has_a_key() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    run(
        &database,
        "sales | insert [{ id: 1, region: \"eu\", amount: 10 }]",
    );
    run(
        &database,
        "create transform rollup from sales | group by region | agg sum(amount) as total \
         into totals key region mode upsert every 60s",
    );
    run(&database, "run transform rollup");
    assert_eq!(
        rows(&database, "totals | agg count() as n")[0][0],
        Value::U64(1)
    );
    // More sales, then a second run: the group's row is updated in place.
    run(
        &database,
        "sales | insert [{ id: 2, region: \"eu\", amount: 15 }]",
    );
    run(&database, "run transform rollup");
    let read = rows(&database, "totals | pick region, total");
    assert_eq!(
        read.len(),
        1,
        "one row per group, not one per run: {read:?}"
    );
    assert_eq!(read[0][1], Value::I64(25));
}

#[test]
fn replace_removes_the_rows_the_source_no_longer_produces() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    run(
        &database,
        "sales | insert [{ id: 1, region: \"eu\", amount: 10 }, \
         { id: 2, region: \"us\", amount: 5 }]",
    );
    run(
        &database,
        "create transform mirror from sales | group by region | agg sum(amount) as total \
         into totals key region mode replace every 60s",
    );
    run(&database, "run transform mirror");
    assert_eq!(
        rows(&database, "totals | agg count() as n")[0][0],
        Value::U64(2)
    );
    // Every `us` sale goes away, so the group disappears from the source and
    // the mirror must drop its row rather than keep the last value for ever.
    run(&database, "sales | where region == \"us\" | delete");
    run(&database, "run transform mirror");
    let read = rows(&database, "totals | pick region, total");
    assert_eq!(read.len(), 1, "the stale group is gone: {read:?}");
    assert_eq!(read[0][0], Value::Text("eu".into()));
}

#[test]
fn an_upsert_keeps_a_group_that_the_source_stopped_producing() {
    // The difference the two modes make, in one place: `upsert` is an
    // accumulating table and `replace` is a mirror.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    run(
        &database,
        "sales | insert [{ id: 1, region: \"eu\", amount: 10 }, \
         { id: 2, region: \"us\", amount: 5 }]",
    );
    run(
        &database,
        "create transform growing from sales | group by region | agg sum(amount) as total \
         into totals key region mode upsert every 60s",
    );
    run(&database, "run transform growing");
    run(&database, "sales | where region == \"us\" | delete");
    run(&database, "run transform growing");
    assert_eq!(
        rows(&database, "totals | agg count() as n")[0][0],
        Value::U64(2),
        "the group keeps its last row"
    );
}

#[test]
fn enrichment_is_a_join_against_a_lookup_collection() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    run(
        &database,
        "create collection regions { region: text primary, name: text }",
    );
    run(
        &database,
        "regions | insert [{ region: \"eu\", name: \"Europe\" }, \
         { region: \"us\", name: \"United States\" }]",
    );
    run(
        &database,
        "sales | insert [{ id: 1, region: \"eu\", amount: 10 }]",
    );
    // The target exists before the transform that writes to it, because a
    // declaration is checked against the target's key when it is created.
    run(
        &database,
        "create collection enriched { id: u64 primary, amount: i64, region_name: text }",
    );
    // The enrichment is the join the engine already has, so there is no second
    // lookup implementation to keep correct.
    run(
        &database,
        "create transform named from sales | join regions on sales.region == regions.region \
         | pick sales.id as id, sales.amount as amount, regions.name as region_name \
         into enriched key id mode replace every 60s",
    );
    run(&database, "run transform named");
    let read = rows(&database, "enriched | pick id, amount, region_name");
    assert_eq!(read.len(), 1, "{read:?}");
    assert_eq!(read[0][1], Value::I64(10));
    assert_eq!(read[0][2], Value::Text("Europe".into()));
}

#[test]
fn a_transform_is_due_only_when_its_interval_has_passed() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    run(
        &database,
        "sales | insert [{ id: 1, region: \"eu\", amount: 10 }]",
    );
    run(
        &database,
        "create transform scheduled from sales | group by region | agg sum(amount) as total \
         into totals key region mode replace every 1h",
    );
    let now = 1_700_000_000_000_000i64;
    // The first pass runs it, because it has never run.
    let first = database.run_transforms(now).unwrap();
    assert_eq!(first.len(), 1, "the transform ran: {first:?}");
    // A second pass a second later is not due.
    let second = database.run_transforms(now + 1_000_000).unwrap();
    assert!(second.is_empty(), "not due yet: {second:?}");
    // An hour later it is.
    let third = database.run_transforms(now + 3_600 * 1_000_000).unwrap();
    assert_eq!(third.len(), 1, "due again: {third:?}");
}

#[test]
fn a_transform_keyed_on_a_field_outside_the_primary_key_is_refused() {
    // A key that does not address a row makes a rerun a duplicate rather than
    // an update, which is the property the whole feature rests on.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    run(
        &database,
        "sales | insert [{ id: 1, region: \"eu\", amount: 10 }]",
    );
    let error = database
        .execute(
            "create transform bad from sales | group by region | agg sum(amount) as total \
             into totals key total mode upsert every 60s",
        )
        .unwrap_err();
    let message = error.to_string();
    assert!(
        message.contains("not part of the primary key") || message.contains("no such field"),
        "{message}"
    );
}

#[test]
fn a_transform_over_a_source_that_does_not_compile_is_refused() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    let error = database
        .execute(
            "create transform bad from absent | group region into totals key region \
             mode upsert every 60s",
        )
        .unwrap_err();
    assert!(!error.to_string().is_empty(), "{error}");
}

#[test]
fn a_transform_reports_its_last_run_and_rows() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    run(
        &database,
        "sales | insert [{ id: 1, region: \"eu\", amount: 10 }, \
         { id: 2, region: \"us\", amount: 5 }]",
    );
    run(
        &database,
        "create transform reported from sales | group by region | agg sum(amount) as total \
         into totals key region mode replace every 60s",
    );
    run(&database, "run transform reported");
    let report = rows(&database, "system | stats transforms");
    assert_eq!(report.len(), 1, "{report:?}");
    assert_eq!(report[0][0], Value::Text("public.reported".into()));
    assert_eq!(report[0][2], Value::Text("totals".into()));
    assert_eq!(report[0][3], Value::Text("replace".into()));
    assert_eq!(report[0][4], Value::U64(60));
    assert!(matches!(report[0][5], Value::Timestamp(_)), "{report:?}");
    assert_eq!(report[0][6], Value::U64(2), "two rows written");
    assert_eq!(report[0][7], Value::Null, "no failure");
}

#[test]
fn a_failing_transform_does_not_stop_the_others() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    run(
        &database,
        "sales | insert [{ id: 1, region: \"eu\", amount: 10 }]",
    );
    run(
        &database,
        "create transform good from sales | group by region | agg sum(amount) as total \
         into totals key region mode replace every 60s",
    );
    // A transform whose target disappears after it was declared: the run fails,
    // and that failure is recorded rather than thrown.
    run(
        &database,
        "create collection scratch { region: text primary, total: i64 }",
    );
    run(
        &database,
        "create transform broken from sales | group by region | agg sum(amount) as total \
         into scratch key region mode replace every 60s",
    );
    run(&database, "drop collection scratch");
    let outcome = database.run_transforms(1_700_000_000_000_000).unwrap();
    assert_eq!(outcome.len(), 2, "both were attempted: {outcome:?}");
    // The good one wrote its rows.
    let totals = rows(&database, "totals | pick region, total");
    assert_eq!(totals.len(), 1, "the good transform ran: {totals:?}");
    // The broken one recorded its failure.
    let report = rows(&database, "system | stats transforms");
    let broken = report
        .iter()
        .find(|row| row[0] == Value::Text("public.broken".into()))
        .expect("the broken transform is reported");
    assert!(
        !matches!(broken[7], Value::Null),
        "the failure is recorded: {broken:?}"
    );
}

#[test]
fn a_transform_survives_a_reopen() {
    let directory = TempDir::new().unwrap();
    {
        let database = open(directory.path());
        setup(&database);
        run(
            &database,
            "sales | insert [{ id: 1, region: \"eu\", amount: 10 }]",
        );
        run(
            &database,
            "create transform durable from sales | group by region | agg sum(amount) as total \
             into totals key region mode replace every 60s",
        );
        run(&database, "run transform durable");
    }
    let database = open(directory.path());
    let report = rows(&database, "system | stats transforms");
    assert_eq!(report.len(), 1, "the declaration survived: {report:?}");
    // And the target still holds what the transform wrote.
    let totals = rows(&database, "totals | pick region, total");
    assert_eq!(totals.len(), 1);
    assert_eq!(totals[0][1], Value::I64(10));
}

#[test]
fn dropping_a_transform_leaves_the_target_and_its_rows() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    run(
        &database,
        "sales | insert [{ id: 1, region: \"eu\", amount: 10 }]",
    );
    run(
        &database,
        "create transform gone from sales | group by region | agg sum(amount) as total \
         into totals key region mode replace every 60s",
    );
    run(&database, "run transform gone");
    run(&database, "drop transform gone");
    assert!(
        database
            .run_transforms(1_700_000_000_000_000)
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        rows(&database, "totals | agg count() as n")[0][0],
        Value::U64(1),
        "the target keeps its rows"
    );
    // The name is free again.
    run(
        &database,
        "create transform gone from sales | group by region | agg sum(amount) as total \
         into totals key region mode replace every 60s",
    );
}

#[test]
fn a_transform_writes_a_change_a_stream_on_the_target_sees() {
    // The transform writes through the engine, so its output is a normal write:
    // a downstream consumer does not need a second mechanism to follow it.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    run(
        &database,
        "sales | insert [{ id: 1, region: \"eu\", amount: 10 }]",
    );
    run(
        &database,
        "create transform seen from sales | group by region | agg sum(amount) as total \
         into totals key region mode replace every 60s",
    );
    run(&database, "create change stream on_totals on totals");
    run(&database, "run transform seen");
    let changes = rows(&database, "read change stream on_totals");
    assert!(
        !changes.is_empty(),
        "the transform's write is a change: {changes:?}"
    );
    assert!(
        changes
            .iter()
            .all(|row| row[3] == Value::Text("totals".into()))
    );
}

#[test]
fn a_daily_schedule_means_a_day() {
    // The duration the declaration writes is the interval the schedule uses,
    // which is the arithmetic a mistyped unit gets wrong.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    run(
        &database,
        "sales | insert [{ id: 1, region: \"eu\", amount: 10 }]",
    );
    run(
        &database,
        "create transform daily from sales | group by region | agg sum(amount) as total \
         into totals key region mode replace every 1d",
    );
    let now = 1_700_000_000_000_000i64;
    database.run_transforms(now).unwrap();
    assert!(database.run_transforms(now + DAY / 2).unwrap().is_empty());
    assert_eq!(database.run_transforms(now + DAY).unwrap().len(), 1);
}

#[test]
fn a_replace_over_a_large_target_removes_the_stale_rows_by_the_engines_own_compare() {
    // The removal is `where key not in (source keys) | delete`, so neither set
    // is held in this process. This proves the answer is right at a size where
    // the old chunked-diff would have read both sets whole.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    run(
        &database,
        "create transform sweep from sales | group by region | agg sum(amount) as total \
         into totals key region mode replace every 60s",
    );
    // Two thousand regions, which is more than one `in` chunk and more than the
    // old 500-key delete batches.
    let values: Vec<String> = (0..2_000)
        .map(|index| format!("{{ id: {index}, region: \"r{index}\", amount: {index} }}"))
        .collect();
    run(
        &database,
        &format!("sales | insert [{}]", values.join(", ")),
    );
    run(&database, "run transform sweep");
    assert_eq!(
        rows(&database, "totals | agg count() as n")[0][0],
        Value::U64(2_000)
    );
    // Half the source goes away, so half the target must.
    run(&database, "sales | where id >= 1000 | delete");
    run(&database, "run transform sweep");
    assert_eq!(
        rows(&database, "totals | agg count() as n")[0][0],
        Value::U64(1_000),
        "only the produced regions remain"
    );
    // And the ones that remain are the right ones.
    assert_eq!(
        rows(
            &database,
            "totals | where region == \"r0\" | agg count() as n"
        )[0][0],
        Value::U64(1)
    );
    assert_eq!(
        rows(
            &database,
            "totals | where region == \"r1999\" | agg count() as n"
        )[0][0],
        Value::U64(0),
        "a region the source stopped producing is gone"
    );
}
