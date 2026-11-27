//! Data streams and index lifecycle management.
//!
//! A **data stream** is a collection whose rows are written by time and whose
//! storage and retention follow that time. An **ILM policy** is the set of
//! stages a row passes through: it is written hot, becomes warm when it is old
//! enough, cold after that, and is deleted when it is older than the policy's
//! last duration. Elasticsearch calls this a lifecycle policy; the shape here is
//! the same and the actions are the ones this database actually has.
//!
//! # The stages, and what each one does
//!
//! | stage    | action                                                     |
//! |----------|------------------------------------------------------------|
//! | `hot`    | the writable stage; no action, and a policy must have one   |
//! | `warm`   | `migrate to cold` — the tiering engine rewrites the rows    |
//! | `cold`   | still readable; the rows are in compressed segments         |
//! | `delete` | `delete` — the rows older than the stage are removed        |
//!
//! A policy is evaluated per collection, and each stage has a duration. `warm
//! after 7d` means "rows whose time field is more than seven days old". The
//! stages must be written in increasing order, because a stage that is due
//! before an earlier one is a policy that never reaches it.
//!
//! # Why the time field is declared, not inferred
//!
//! The engine knows when it *committed* a row, and tiering already uses that.
//! ILM is about the row's own event time: a backfilled order is old when it
//! arrives. A policy therefore names a field, and that field must be a
//! timestamp. The two are different questions and conflating them would make a
//! backfilled batch of last year's orders disappear on arrival.
//!
//! # Idempotence
//!
//! Every action is idempotent. Migrating rows that are already cold is a no-op
//! the tiering engine answers without writing, and deleting rows older than the
//! cutoff twice deletes nothing the second time. That is what makes a crashed
//! run resumable: the next tick simply does the same work again.

use serde::{Deserialize, Serialize};

use spyd_core::types::datum::Value;
use spyd_core::{SpydError, SpydResult};

use crate::database::Database;
use crate::security::Session;

/// What a stage does.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StageAction {
    /// Rows are written here. No action runs.
    Hot,
    /// Rows are rewritten into compressed segments, staying readable.
    Cold,
    /// Rows are archived to an object store and then removed from the store.
    ///
    /// This is the **remote** tier: unlike `cold`, which stays in this
    /// database, an archived row lives in a bucket and is read from there
    /// through the archive table `archive` creates. The data is not in the
    /// store any more, which is what makes the tier worth having.
    Archive,
    /// Rows older than the stage are removed.
    Delete,
}

impl StageAction {
    /// The name a policy writes.
    pub fn as_str(self) -> &'static str {
        match self {
            StageAction::Hot => "hot",
            StageAction::Cold => "cold",
            StageAction::Archive => "archive",
            StageAction::Delete => "delete",
        }
    }

    /// The action a policy's stage name asks for.
    pub fn parse(name: &str) -> Option<StageAction> {
        match name.to_ascii_lowercase().as_str() {
            "hot" => Some(StageAction::Hot),
            "warm" | "cold" => Some(StageAction::Cold),
            "archive" | "remote" => Some(StageAction::Archive),
            "delete" => Some(StageAction::Delete),
            _ => None,
        }
    }
}

/// One stage of a policy.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Stage {
    /// The name the policy wrote: `hot`, `warm`, `cold` or `delete`.
    pub name: String,
    /// What it does.
    pub action: StageAction,
    /// How old a row must be for the stage to apply, in microseconds.
    ///
    /// The `hot` stage has none: it is where the rows are written.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after_micros: Option<i64>,
}

/// A lifecycle policy.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LifecyclePolicy {
    /// The collection it applies to.
    pub collection: String,
    /// The timestamp field whose age decides a stage.
    pub time_field: String,
    /// The stages, in the order they become due.
    pub stages: Vec<Stage>,
}

impl LifecyclePolicy {
    /// Check the policy against itself.
    ///
    /// A policy that has no stages, does not begin hot, or orders its stages by
    /// age in a way that skips one is refused here rather than at the first
    /// tick: each of those is a policy that silently does nothing.
    pub fn validate(&self) -> Result<(), String> {
        if self.collection.trim().is_empty() {
            return Err("a lifecycle policy names no collection".to_owned());
        }
        if self.time_field.trim().is_empty() {
            return Err("a lifecycle policy names no time field".to_owned());
        }
        let Some(first) = self.stages.first() else {
            return Err("a lifecycle policy has no stage".to_owned());
        };
        if first.action != StageAction::Hot {
            return Err(format!(
                "a lifecycle policy begins at `hot`, and this one begins at `{}`: a row is \
                 written somewhere before it ages",
                first.name
            ));
        }
        let mut previous = 0i64;
        let mut seen: Vec<&str> = Vec::new();
        for stage in &self.stages {
            if seen.contains(&stage.name.as_str()) {
                return Err(format!("the stage `{}` appears twice", stage.name));
            }
            seen.push(&stage.name);
            match (stage.action, stage.after_micros) {
                // The hot stage's age is zero: it is where the row starts.
                (StageAction::Hot, after) if after.is_some_and(|after| after < 0) => {
                    return Err("a stage's `after` must not be negative".to_owned());
                }
                (StageAction::Hot, _) => {}
                (_, None) => {
                    return Err(format!(
                        "the stage `{}` has no `after`: only `hot` may omit it, because every \
                         later stage is reached by age",
                        stage.name
                    ));
                }
                (_, Some(after)) => {
                    if after <= previous {
                        return Err(format!(
                            "the stage `{}` is due after {after} and the stage before it after \
                             {previous}: each stage must be later than the one before",
                            stage.name
                        ));
                    }
                    previous = after;
                }
            }
            if stage.action == StageAction::Delete
                && self
                    .stages
                    .iter()
                    .filter(|other| other.action == StageAction::Delete)
                    .count()
                    > 1
            {
                return Err("a lifecycle policy deletes once".to_owned());
            }
        }
        Ok(())
    }
}

/// What a tick did, for the report and for the tests.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TickOutcome {
    /// Rows migrated to the cold tier.
    pub migrated_rows: u64,
    /// Rows removed.
    pub deleted_rows: u64,
    /// Rows written to an object store and removed from this database.
    pub archived_rows: u64,
    /// Where each archive went, in the order the stages ran.
    pub archived_to: Vec<String>,
    /// Stages that were due and ran.
    pub actions: u64,
    /// A stage that could not run, and why.
    pub failures: Vec<String>,
}

impl TickOutcome {
    /// Whether the tick did anything.
    pub fn is_empty(&self) -> bool {
        self.migrated_rows == 0
            && self.deleted_rows == 0
            && self.archived_rows == 0
            && self.actions == 0
    }
}

/// The age of a row's time field, in microseconds before `now`.
///
/// A row whose field is null or not a timestamp has no age, and a stage does
/// not apply to it: deleting a row because its time is missing would remove
/// data the policy never described.
pub fn age_of(row: &[Value], field: &str, columns: &[String], now: i64) -> Option<i64> {
    let slot = columns.iter().position(|column| column == field)?;
    match row.get(slot)? {
        Value::Timestamp(micros) => Some(now - micros),
        Value::I64(micros) => Some(now - micros),
        _ => None,
    }
}

/// A timestamp as the text a statement writes.
fn stamp(micros: i64) -> String {
    chrono::DateTime::from_timestamp_micros(micros)
        .unwrap_or_else(|| chrono::DateTime::from_timestamp_micros(0).expect("the epoch"))
        .format("%Y-%m-%dT%H:%M:%S%.6fZ")
        .to_string()
}

/// The cutoff a stage implies: rows with a time at or before it are due.
fn cutoff(now: i64, after: i64) -> i64 {
    now.saturating_sub(after)
}

/// Run one policy over its collection.
///
/// The stages are walked in order and every due stage runs. `hot` never runs an
/// action; a `warm` or `cold` stage migrates the eligible rows through the
/// tiering engine; a `delete` stage removes them with a real `delete`
/// statement, so the change is in the log and a change stream sees it like any
/// other.
pub fn run_policy(
    database: &Database,
    session: &Session,
    collection: &str,
    policy: &LifecyclePolicy,
    now: i64,
    cursors: &mut std::collections::BTreeMap<String, crate::MigrationCursor>,
) -> SpydResult<TickOutcome> {
    let mut outcome = TickOutcome::default();
    let catalog = database.catalog();
    let Some(schema) = catalog.collection_str(collection).cloned() else {
        // A policy over a collection that no longer exists is not a failure:
        // the policy is replaced when the collection is created again, and
        // reporting it every tick would bury a real one.
        return Ok(outcome);
    };
    let columns: Vec<String> = schema
        .live_fields()
        .map(|field| field.name.clone())
        .collect();
    if !columns.contains(&policy.time_field) {
        outcome.failures.push(format!(
            "the collection `{collection}` has no field `{}`",
            policy.time_field
        ));
        return Ok(outcome);
    }
    // The field must be a timestamp, or "age" means nothing.
    let is_time = schema.live_fields().any(|field| {
        field.name == policy.time_field
            && matches!(
                field.data_type,
                spyd_core::types::datum::DataType::Timestamp
            )
    });
    if !is_time {
        outcome.failures.push(format!(
            "the field `{}` of `{collection}` is not a timestamp, so a row's age is not defined",
            policy.time_field
        ));
        return Ok(outcome);
    }

    for stage in &policy.stages {
        match stage.action {
            StageAction::Hot => continue,
            StageAction::Cold => {
                let Some(after) = stage.after_micros else {
                    continue;
                };
                let at = cutoff(now, after);
                // The stage names an **event** time: a backfilled order from
                // last year is old when it arrives. The tiering engine's own
                // cutoff is the commit time, which would leave that row hot for
                // a year, so the row's field and the cutoff are given to the
                // engine as the predicate it applies to each candidate.
                // The cursor is the stream's, not the tick's: a bounded batch
                // that started over each time would rescan the rows it had
                // already made cold and never reach the rest of the collection.
                let key = format!("{collection}/{}", session.tenant().unwrap_or(0));
                let cursor = cursors.entry(key).or_default();
                let policy = crate::MigrationPolicy {
                    target: crate::StorageTier::Cold,
                    older_than_micros: None,
                    batch_rows: 128,
                    event_time: Some(crate::EventTimeCutoff::new(&policy.time_field, at)),
                    // A lifecycle stage is a declaration about data the
                    // application has stopped needing, so it is not gated by
                    // how often the collection is read.
                    keep_above_reads: None,
                };
                match database.migrate_storage(None, collection, policy, cursor) {
                    Ok(batch) => {
                        outcome.migrated_rows += batch.moved as u64;
                        outcome.actions += u64::from(batch.moved > 0);
                    }
                    Err(error) => outcome.failures.push(format!(
                        "the `{}` stage of `{collection}` could not migrate: {error}",
                        stage.name
                    )),
                }
            }
            StageAction::Archive => {
                let Some(after) = stage.after_micros else {
                    continue;
                };
                // The rows this stage covers: older than its own age, and newer
                // than the stage before it, so a row archived by `warm` is not
                // archived again here. A stage that is the first of its kind
                // covers everything older than its age.
                // The rows this stage covers are the ones older than its own
                // age. A later stage's age is greater, so a row is archived by
                // exactly one stage: the one whose age it has passed most
                // recently. No boundary against the previous stage is needed,
                // because the previous stage's age is smaller — an earlier
                // stage never sees a row this one should.
                let to = cutoff(now, after);
                let selection = format!(
                    "{} | where {} <= \"{}\"",
                    collection,
                    policy.time_field,
                    stamp(to)
                );
                let due = match database.execute_as(session, &selection) {
                    Ok(due) => due,
                    Err(error) => {
                        outcome.failures.push(format!(
                            "the `{}` stage of `{collection}` could not read its rows: {error}",
                            stage.name
                        ));
                        continue;
                    }
                };
                if due.rows.is_empty() {
                    continue;
                }
                let fields: Vec<String> = due
                    .columns
                    .iter()
                    .map(|column| column.name.clone())
                    .collect();
                // The bucket comes from the S3 configuration when there is
                // one, and a store installed directly is used as it is — the
                // same seam an archive declaration uses, so a test proves the
                // same code a deployment runs.
                let bucket = database
                    .s3_config()
                    .map(|config| config.bucket)
                    .unwrap_or_else(|| "archive".to_owned());
                // The prefix carries the time and a counter, because a test or
                // a fast schedule can run two ticks within the same
                // microsecond and the second would overwrite the first's
                // archive.
                static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
                let sequence = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let prefix = format!(
                    "ilm/{}/{}-{now}-{sequence}",
                    policy.collection.trim_matches('/'),
                    stage.name
                );
                let Some(store) = database.archive_store(&bucket) else {
                    outcome.failures.push(format!(
                        "the `{}` stage of `{collection}` archives to an object store, and none \
                         is configured",
                        stage.name
                    ));
                    continue;
                };
                if let Err(error) = crate::archive::write(
                    store.as_ref(),
                    &prefix,
                    collection,
                    &fields,
                    &due.rows,
                    None,
                    None,
                ) {
                    outcome.failures.push(format!(
                        "the `{}` stage of `{collection}` could not archive: {error}",
                        stage.name
                    ));
                    continue;
                }
                // Only now are the rows somewhere else, so only now may they be
                // removed here. The archive is registered as a table, so the
                // rows are still readable: an archive nobody can query would
                // not be a tier.
                // The table name carries the run's time, because every run
                // writes a different prefix: one name for every archive would
                // mean the second run's rows were never queryable.
                let registered = database.register_archived_rows(
                    session,
                    &format!(
                        "{}_{}_{now}_{sequence}",
                        policy.collection.trim_matches('/'),
                        stage.name
                    ),
                    &format!("s3://{bucket}/{prefix}"),
                    &fields,
                    &due.columns,
                );
                if let Err(error) = registered {
                    outcome.failures.push(format!(
                        "the `{}` stage of `{collection}` archived {} rows and could not \
                         register the archive table: {error}",
                        stage.name,
                        due.rows.len()
                    ));
                    continue;
                }
                match database.execute_as(session, &format!("{selection} | delete")) {
                    Ok(result) => {
                        outcome.archived_rows += result.affected;
                        outcome.archived_to.push(format!("s3://{bucket}/{prefix}"));
                        outcome.actions += 1;
                    }
                    Err(error) => outcome.failures.push(format!(
                        "the `{}` stage of `{collection}` archived {} rows and could not remove \
                         them: {error}",
                        stage.name,
                        due.rows.len()
                    )),
                }
            }
            StageAction::Delete => {
                let Some(after) = stage.after_micros else {
                    continue;
                };
                // Deletion is the last thing that happens to a row, so it
                // removes everything older than its age whatever the earlier
                // stages did: an archived or cold row is already out of the
                // local set, and one that is still local because no stage
                // claimed it is removed here.
                let at = cutoff(now, after);
                // A real delete, through the engine, so the rows are removed
                // versionally, the change log records it, and a consumer sees
                // the same change any other write produces.
                // The cutoff is written as the RFC 3339 text a timestamp
                // literal is parsed from, so the comparison is between two
                // timestamps rather than between a timestamp and a number.
                let cutoff = chrono::DateTime::from_timestamp_micros(at)
                    .unwrap_or_else(|| {
                        chrono::DateTime::from_timestamp_micros(0).expect("the epoch")
                    })
                    .format("%Y-%m-%dT%H:%M:%S%.6fZ")
                    .to_string();
                let source = format!(
                    "{} | where {} <= \"{}\" | delete",
                    collection, policy.time_field, cutoff
                );
                match database.execute_as(session, &source) {
                    Ok(result) => {
                        outcome.deleted_rows += result.affected;
                        outcome.actions += u64::from(result.affected > 0);
                    }
                    Err(error) => outcome.failures.push(format!(
                        "the `{}` stage of `{collection}` could not delete: {error}",
                        stage.name
                    )),
                }
            }
        }
    }
    Ok(outcome)
}

/// The age at which a policy deletes, when it does.
pub fn deletion_age(policy: &LifecyclePolicy) -> Option<i64> {
    policy
        .stages
        .iter()
        .find(|stage| stage.action == StageAction::Delete)
        .and_then(|stage| stage.after_micros)
}

/// Whether a row's age makes it due at a stage.
///
/// Exposed so the report can say how many rows are eligible without running an
/// action, and so the tests can check the arithmetic independently.
pub fn due(age: Option<i64>, stage: &Stage) -> bool {
    match (age, stage.after_micros) {
        (Some(age), Some(after)) => age >= after,
        _ => false,
    }
}

/// A collection's age, when it has no policy: the report's default.
pub fn no_policy() -> SpydError {
    SpydError::InvalidArgument("the collection has no lifecycle policy".to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stage(name: &str, action: StageAction, after: Option<i64>) -> Stage {
        Stage {
            name: name.to_owned(),
            action,
            after_micros: after,
        }
    }

    #[test]
    fn a_policy_that_begins_away_from_hot_is_refused() {
        let policy = LifecyclePolicy {
            collection: "events".to_owned(),
            time_field: "ts".to_owned(),
            stages: vec![stage("warm", StageAction::Cold, Some(1_000))],
        };
        let error = policy.validate().unwrap_err();
        assert!(error.contains("begins at `hot`"), "{error}");
    }

    #[test]
    fn stages_must_be_later_than_the_one_before() {
        let policy = LifecyclePolicy {
            collection: "events".to_owned(),
            time_field: "ts".to_owned(),
            stages: vec![
                stage("hot", StageAction::Hot, None),
                stage("cold", StageAction::Cold, Some(1_000)),
                stage("delete", StageAction::Delete, Some(500)),
            ],
        };
        let error = policy.validate().unwrap_err();
        assert!(error.contains("later than the one before"), "{error}");
    }

    #[test]
    fn a_stage_that_is_not_hot_needs_an_age() {
        let policy = LifecyclePolicy {
            collection: "events".to_owned(),
            time_field: "ts".to_owned(),
            stages: vec![
                stage("hot", StageAction::Hot, None),
                stage("cold", StageAction::Cold, None),
            ],
        };
        let error = policy.validate().unwrap_err();
        assert!(error.contains("has no `after`"), "{error}");
    }

    #[test]
    fn a_stage_name_maps_to_the_action_it_asks_for() {
        assert_eq!(StageAction::parse("hot"), Some(StageAction::Hot));
        assert_eq!(StageAction::parse("warm"), Some(StageAction::Cold));
        assert_eq!(StageAction::parse("cold"), Some(StageAction::Cold));
        assert_eq!(StageAction::parse("delete"), Some(StageAction::Delete));
        assert_eq!(StageAction::parse("freeze"), None);
    }

    #[test]
    fn a_row_is_due_when_its_age_reaches_the_stage() {
        let cold = stage("cold", StageAction::Cold, Some(1_000));
        assert!(!due(Some(999), &cold));
        assert!(due(Some(1_000), &cold));
        assert!(due(Some(5_000), &cold));
        // A row with no age is never due: deleting one because its time is
        // missing would remove data the policy never described.
        assert!(!due(None, &cold));
    }

    #[test]
    fn the_age_of_a_row_comes_from_its_own_time_field() {
        let columns = vec!["id".to_owned(), "ts".to_owned()];
        let row = vec![Value::U64(1), Value::Timestamp(1_000)];
        assert_eq!(age_of(&row, "ts", &columns, 3_000), Some(2_000));
        // A field the collection does not have has no age.
        assert_eq!(age_of(&row, "absent", &columns, 3_000), None);
        // A null time has none either.
        let null_row = vec![Value::U64(1), Value::Null];
        assert_eq!(age_of(&null_row, "ts", &columns, 3_000), None);
    }
}
