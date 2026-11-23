//! Stream processing: windowed aggregation over a change stream.
//!
//! A stream job reads a change stream, groups the changes into **windows** by
//! their event time, aggregates each window, and writes the result. It is the
//! shape a monitoring dashboard is built from: "requests per minute", "errors
//! per five minutes", "the busiest host this hour".
//!
//! ```text
//! create stream job requests
//!   from stream events
//!   window tumbling 1m by ts
//!   agg count() as total, avg(latency) as mean
//!   into metrics key (window_start)
//!   every 10s
//! ```
//!
//! # Windows are event time, not arrival time
//!
//! A window is defined by the row's own timestamp field, not by when the
//! engine saw it. That is the difference between "the requests that happened
//! between 10:00 and 10:01" and "the requests that arrived between them", and a
//! backfilled batch makes the two wildly different. The field is declared for
//! the same reason an ILM stage declares one.
//!
//! # Watermarks, and why they exist
//!
//! Rows arrive out of order: a record from a producer that is a second behind
//! lands after one from a producer that is ahead. A window therefore cannot be
//! emitted the moment its last second passes — a late row would be missed. A
//! **watermark** is the policy that says how long to wait: a window closes when
//! the newest event time seen is more than `allowed_lateness` past its end.
//! Until then it is open and more rows join it.
//!
//! # Exactly once into the target
//!
//! A window's row is written with the window's start as its key, so re-emitting
//! a window updates the same row. The job's checkpoint advances only after the
//! write, so a crash replays the changes and recomputes the window, and the
//! upsert makes the replay produce the same row rather than a second one. That
//! is exactly-once **in effect**: the target holds one row per window however
//! many times a crash forced the window to be recomputed.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use sonic_core::types::datum::Value;
use sonic_core::{SonicError, SonicResult};

use crate::database::Database;
use crate::security::Session;

/// How a job groups changes into windows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WindowKind {
    /// Fixed, non-overlapping windows: `[10:00, 10:01)`, `[10:01, 10:02)`.
    Tumbling,
    /// Overlapping windows that start every `slide`: a row joins every window
    /// that contains it, which is what a moving average needs.
    Hopping,
    /// A window that opens at a row and stays open until `window` passes with
    /// no row in it.
    ///
    /// This is not a boundary computed from the clock: the windows depend on
    /// where the rows are, which is what makes it the right model for a
    /// session. `slide` is not used, and a sliding window is refused because a
    /// session that overlapped itself would have no single start.
    Session,
}

impl WindowKind {
    /// The name a declaration writes.
    pub fn as_str(self) -> &'static str {
        match self {
            WindowKind::Tumbling => "tumbling",
            WindowKind::Hopping => "hopping",
            WindowKind::Session => "session",
        }
    }

    /// The kind a declaration names.
    pub fn parse(name: &str) -> Option<WindowKind> {
        match name.to_ascii_lowercase().as_str() {
            "tumbling" | "tumble" => Some(WindowKind::Tumbling),
            "hopping" | "hop" | "sliding" => Some(WindowKind::Hopping),
            "session" => Some(WindowKind::Session),
            _ => None,
        }
    }
}

/// A job's declaration and its state.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StreamJobSchema {
    #[serde(default = "default_schema")]
    pub schema: String,
    pub name: String,
    /// The change stream it reads.
    pub stream: String,
    /// The window kind.
    pub window: WindowKind,
    /// The window's length, in microseconds.
    pub window_micros: i64,
    /// How often a window starts, in microseconds: equal to the length for a
    /// tumbling window, and less for a hopping one.
    pub slide_micros: i64,
    /// The timestamp field of the change's `after` row that says when it
    /// happened.
    pub time_field: String,
    /// The aggregates, as a pipeline `agg` body over the window's rows.
    pub aggregates: String,
    /// How late a row may arrive, in microseconds.
    ///
    /// A window closes when the newest event time is more than this past its
    /// end. Zero closes each window the moment its last microsecond passes,
    /// which is correct only when the source is ordered.
    pub allowed_lateness_micros: i64,
    /// The collection the window rows are written to.
    pub sink: String,
    /// The sink's key: a window's start, so a recomputation updates the row.
    pub key: String,
    /// How often it runs, in microseconds.
    pub every_micros: i64,
    /// The change sequence it has read through.
    #[serde(default)]
    pub cursor: u64,
    /// The newest event time seen, which is what the watermark is computed
    /// from. Zero before the first poll.
    #[serde(default)]
    pub watermark: i64,
    /// The readings held by windows that are still open.
    ///
    /// A window is open until its lateness passes, so the rows it holds must
    /// outlive the poll that read them: discarding them when the cursor
    /// advanced would make a window's count depend on how the batch happened to
    /// be cut. Bounded, because a window whose lateness is a year must not make
    /// the catalog grow for ever.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pending: Vec<PendingReading>,
    #[serde(default)]
    pub last_run_micros: i64,
    #[serde(default)]
    pub last_rows: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    #[serde(default)]
    pub created_micros: i64,
}

fn default_schema() -> String {
    crate::catalog::DEFAULT_SCHEMA.to_owned()
}

impl StreamJobSchema {
    /// The name as a query writes it.
    pub fn display(&self) -> String {
        if self.schema.is_empty() {
            self.name.clone()
        } else {
            format!("{}.{}", self.schema, self.name)
        }
    }

    /// Whether the schedule says it is due at `now`.
    pub fn is_due(&self, now: i64) -> bool {
        if self.every_micros <= 0 {
            return false;
        }
        self.last_run_micros.saturating_add(self.every_micros) <= now
    }

    /// Check the declaration.
    pub fn validate(&self) -> Result<(), String> {
        if self.name.trim().is_empty() {
            return Err("a stream job has no name".to_owned());
        }
        if self.stream.trim().is_empty() {
            return Err("a stream job reads no change stream".to_owned());
        }
        if self.time_field.trim().is_empty() {
            return Err("a stream job names no time field".to_owned());
        }
        if self.aggregates.trim().is_empty() {
            return Err("a stream job has no aggregate".to_owned());
        }
        if self.sink.trim().is_empty() {
            return Err("a stream job names no sink".to_owned());
        }
        if self.window_micros <= 0 {
            return Err("a stream job's window must be a positive duration".to_owned());
        }
        // A session has no slide: its start is a row rather than a boundary, so
        // a slide would be a declaration the engine could not honour.
        if self.window == WindowKind::Session {
            return self.validate_session();
        }
        if self.slide_micros <= 0 {
            return Err("a stream job's slide must be a positive duration".to_owned());
        }
        if self.slide_micros > self.window_micros {
            return Err(
                "a stream job's slide must not be longer than its window: a window that starts \
                 after the one before it ends leaves a gap no row can fall in"
                    .to_owned(),
            );
        }
        if self.window_micros % self.slide_micros != 0 {
            return Err(
                "a stream job's window must be a whole number of slides: otherwise the last \
                 window of every period is a different length from the rest"
                    .to_owned(),
            );
        }
        if self.allowed_lateness_micros < 0 {
            return Err("a stream job's allowed lateness must not be negative".to_owned());
        }
        if self.every_micros <= 0 {
            return Err(
                "a stream job needs a positive `every <duration>`: without a schedule it would \
                 never run"
                    .to_owned(),
            );
        }
        Ok(())
    }

    /// The checks a session window needs instead of a slide's.
    fn validate_session(&self) -> Result<(), String> {
        // The parser sets the slide to the window when none was written, so a
        // different value means the declaration named one.
        if self.slide_micros != self.window_micros {
            return Err(
                "a session window has no `slide`: its start is the first row of the session \
                 rather than a boundary on the clock"
                    .to_owned(),
            );
        }
        Ok(())
    }

    /// The windows a time falls in.
    ///
    /// A tumbling window is one window; a hopping window is several, because a
    /// row belongs to every window that contains it. The answer is the start of
    /// each, in order.
    pub fn windows_of(&self, time: i64) -> Vec<i64> {
        let mut out = Vec::new();
        // The earliest window that can contain `time` starts after
        // `time - window`, and every window start is a multiple of the slide
        // counted from the epoch.
        let first = time - self.window_micros + 1;
        let mut start = floor_to(first, self.slide_micros);
        while start <= time {
            if start + self.window_micros > time {
                out.push(start);
            }
            start = start.saturating_add(self.slide_micros);
            if out.len() > 10_000 {
                // A window ten thousand times its own slide is a declaration
                // mistake; the loop must not run for ever.
                break;
            }
        }
        out
    }

    /// The sessions the readings fall into, each a start and the positions
    /// that joined it.
    ///
    /// A session opens at its first row and closes when a row arrives more than
    /// `window_micros` after the previous one. The start is the first row's
    /// time, so two sessions with the same first row cannot be confused, and
    /// the answer is ordered by start — which is the order a consumer reads.
    pub fn sessions_of(&self, times: &[i64]) -> Vec<(i64, Vec<usize>)> {
        // The positions sorted by time, which is the order the gaps are
        // measured in rather than the order the rows happened to arrive.
        let mut order: Vec<usize> = (0..times.len()).collect();
        order.sort_by_key(|index| times[*index]);
        let mut sessions: Vec<(i64, Vec<usize>)> = Vec::new();
        let mut last_time: Option<i64> = None;
        for index in order {
            let time = times[index];
            match last_time {
                Some(previous) if time - previous <= self.window_micros => {
                    if let Some((_, members)) = sessions.last_mut() {
                        members.push(index);
                    }
                }
                _ => sessions.push((time, vec![index])),
            }
            last_time = Some(time);
        }
        sessions
    }

    /// Whether a window is closed at `watermark`.
    ///
    /// A window closes once the watermark is past its end plus the allowed
    /// lateness: until then a late row could still join it.
    pub fn is_closed(&self, start: i64, watermark: i64) -> bool {
        start
            .saturating_add(self.window_micros)
            .saturating_add(self.allowed_lateness_micros)
            < watermark
    }

    /// Whether a session that started at `start` and last saw a row at
    /// `last_time` has closed at `watermark`.
    ///
    /// A session stays open while rows keep arriving within the gap, so its
    /// end is the **last** row, not the start plus the window: a session of
    /// fifty rows lasts as long as the rows do.
    pub fn is_closed_session(&self, last_time: i64, watermark: i64) -> bool {
        last_time
            .saturating_add(self.window_micros)
            .saturating_add(self.allowed_lateness_micros)
            < watermark
    }
}

/// Round `time` down to a multiple of `step`.
fn floor_to(time: i64, step: i64) -> i64 {
    if step <= 0 {
        return time;
    }
    let remainder = time.rem_euclid(step);
    time - remainder
}

/// A reading held by an open window.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PendingReading {
    /// Its event time, which decides the windows it belongs to.
    pub time: i64,
    /// Its fields, as the aggregate reads them.
    pub fields: Vec<(String, Value)>,
}

/// The most readings an open-window buffer holds.
///
/// A job whose windows never close — a watermark that never advances because
/// the source is quiet — would otherwise grow without bound. Beyond this the
/// oldest are dropped, which is a bounded error rather than an unbounded one.
const MAX_PENDING: usize = 50_000;

/// One row a job read.
#[derive(Debug, Clone, PartialEq)]
pub struct Reading {
    /// The change's sequence, so the cursor can advance past it.
    pub sequence: u64,
    /// The event time, from the row's declared field.
    pub time: i64,
    /// The fields of the change's `after` row, keyed by name.
    pub fields: Vec<(String, Value)>,
}

/// What one run did.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct RunOutcome {
    /// The changes read.
    pub changes: u64,
    /// The windows written.
    pub windows: u64,
    /// The cursor after the run.
    pub cursor: u64,
    /// The watermark after the run.
    pub watermark: i64,
    /// Whether the rows are committed and the cursor advanced.
    pub committed: bool,
    /// The readings the still-open windows hold after the run.
    pub pending: Vec<PendingReading>,
    /// A failure the run could not absorb.
    pub failure: Option<String>,
}

/// Read the changes a job has not seen, as readings.
///
/// A change's `after` row is the row as it exists now, and its `time` field is
/// what the window is measured by. A `delete` has no `after`, so it carries
/// nothing a window could aggregate; it advances the cursor and contributes no
/// reading, which is what makes a deletion not change a count that already
/// happened.
pub fn read_changes(
    database: &Database,
    session: &Session,
    job: &StreamJobSchema,
) -> SonicResult<Vec<Reading>> {
    crate::logical::require_replication_privilege(session)?;
    let catalog = database.catalog();
    let stream = catalog
        .change_stream(
            &crate::ast::Name::new(job.stream.clone(), crate::token::Span::new(0, 0)),
            session.search_path(),
        )
        .cloned()
        .ok_or_else(|| {
            SonicError::InvalidArgument(format!(
                "the stream job `{}` reads `{}`, which is not a change stream",
                job.display(),
                job.stream
            ))
        })?;
    let log = database.open_logical_stream()?;
    let status = log.status();
    crate::changestream::check_retention(&stream, status.first_sequence)?;
    let changes = log.read_after(job.cursor, 4_096)?;
    let mut out = Vec::with_capacity(changes.len());
    for change in changes {
        // The stream's own filter applies: a job reads what the stream carries,
        // not everything in the log.
        if !stream.accepts(&change) {
            continue;
        }
        let Some(after) = &change.after else {
            // A delete has no row to aggregate.
            continue;
        };
        let Some(schema) = catalog.collection_str(&change.collection) else {
            continue;
        };
        let fields: Vec<(String, Value)> = schema
            .live_fields()
            .map(|field| field.name.clone())
            .zip(after.iter().cloned())
            .collect();
        let time = fields
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case(&job.time_field))
            .and_then(|(_, value)| match value {
                Value::Timestamp(micros) => Some(*micros),
                Value::I64(micros) => Some(*micros),
                _ => None,
            });
        let Some(time) = time else {
            continue;
        };
        out.push(Reading {
            sequence: change.sequence,
            time,
            fields,
        });
    }
    Ok(out)
}

/// Run one job: read, window, aggregate, and write the closed windows.
pub fn run_job(
    database: &Database,
    session: &Session,
    job: &StreamJobSchema,
) -> SonicResult<RunOutcome> {
    let readings = read_changes(database, session, job)?;
    let mut cursor = job.cursor;
    let mut watermark = job.watermark;
    for reading in &readings {
        cursor = cursor.max(reading.sequence);
        watermark = watermark.max(reading.time);
    }

    // The readings the open windows already hold, plus the ones this poll
    // added. A window that is still open must keep the rows it saw in an
    // earlier poll, or its count would depend on how the batch was cut.
    let mut pending: Vec<PendingReading> = job
        .pending
        .iter()
        .map(|held| PendingReading {
            time: held.time,
            fields: held.fields.clone(),
        })
        .collect();
    for reading in &readings {
        pending.push(PendingReading {
            time: reading.time,
            fields: reading.fields.clone(),
        });
    }
    // Drop the oldest beyond the bound, which is a bounded error rather than
    // an unbounded buffer.
    if pending.len() > MAX_PENDING {
        pending.drain(..pending.len() - MAX_PENDING);
    }

    // Every window a reading falls in, with the positions of the readings that
    // joined it. Positions rather than references, so the buffer can be pruned
    // once the windows are known without borrowing it twice.
    let mut windows: BTreeMap<i64, Vec<usize>> = BTreeMap::new();
    if job.window == WindowKind::Session {
        // A session is defined by the gaps between rows rather than by
        // boundaries computed from the clock, so it is grouped from the whole
        // buffer at once.
        let times: Vec<i64> = pending.iter().map(|reading| reading.time).collect();
        for (start, members) in job.sessions_of(&times) {
            windows.insert(start, members);
        }
    } else {
        for (index, reading) in pending.iter().enumerate() {
            for start in job.windows_of(reading.time) {
                windows.entry(start).or_default().push(index);
            }
        }
    }
    // A window that is still open is not written: a late row would change it,
    // and a dashboard that showed a partial window would be wrong.
    let closed: Vec<(i64, Vec<usize>)> = windows
        .into_iter()
        .filter(|(start, members)| match job.window {
            // A session closes on its **last** row, not its first: rows that
            // keep arriving within the gap extend it.
            WindowKind::Session => {
                let last = members
                    .iter()
                    .filter_map(|index| pending.get(*index).map(|reading| reading.time))
                    .max()
                    .unwrap_or(*start);
                job.is_closed_session(last, watermark)
            }
            _ => job.is_closed(*start, watermark),
        })
        .collect();
    if closed.is_empty() {
        return Ok(RunOutcome {
            changes: readings.len() as u64,
            cursor,
            watermark,
            committed: true,
            pending,
            ..RunOutcome::default()
        });
    }
    // The closed windows are written from a copy of the buffer, because their
    // indices address it; the buffer is pruned once they are in the target.
    let held = pending.clone();

    let scratch = format!("__streamjob_{}", job.name);
    let _ = database.execute_as(session, &format!("drop collection if exists {scratch}"));
    let result = (|| -> SonicResult<u64> {
        // One collection per job, with the fields the readings carry, so the
        // aggregate is the engine's own over the batch.
        let Some(first) = closed
            .first()
            .and_then(|(_, indices)| indices.first())
            .and_then(|index| held.get(*index))
        else {
            return Ok(0);
        };
        let columns = &first.fields;
        let declarations = columns
            .iter()
            .map(|(name, value)| {
                format!("{name}: {}", type_name(value))
            })
            .collect::<Vec<_>>()
            .join(", ");
        database.execute_as(
            session,
            &format!(
                "create collection {scratch} {{ row_id: u64 primary, window_start: i64, {declarations} }}"
            ),
        )?;
        let mut written = 0u64;
        let mut row_id = 0u64;
        for (start, indices) in &closed {
            for index in indices {
                let row = &held[*index];
                // A row object names each field and its value together: a list
                // of names and a list of values would have to agree in length,
                // and a single mistake there is a row whose columns shifted.
                let cells = row
                    .fields
                    .iter()
                    .map(|(name, value)| format!("{name}: {}", literal(value)))
                    .collect::<Vec<_>>()
                    .join(", ");
                database.execute_as(
                    session,
                    &format!(
                        "{scratch} | insert [{{ row_id: {row_id}, window_start: {start}, {cells} }}]"
                    ),
                )?;
                row_id += 1;
            }
            // The window's aggregate, computed by the engine.
            let source = format!("{scratch} | {agg_statement}", agg_statement = job.aggregates);
            let aggregate = database.execute_as(session, &source)?;
            if let Some(row) = aggregate.rows.first() {
                let mut object = serde_json::Map::new();
                object.insert(
                    job.key.clone(),
                    serde_json::Value::Number((*start).into()),
                );
                for (slot, column) in aggregate.columns.iter().enumerate() {
                    if column.name == job.key {
                        continue;
                    }
                    object.insert(
                        column.name.clone(),
                        crate::pipeline::json_value(row.get(slot)),
                    );
                }
                let statement =
                    format!("{} | upsert on {} [$1]", job.sink, job.key);
                database.execute_with_as(
                    session,
                    &statement,
                    &[Value::Json(serde_json::Value::Object(object))],
                )?;
                written += 1;
            }
            // The next window's rows must not include this one's.
            database.execute_as(session, &format!("{scratch} | delete"))?;
        }
        Ok(written)
    })();
    let _ = database.execute_as(session, &format!("drop collection if exists {scratch}"));
    let windows_written = result?;
    // The readings a closed window held leave the buffer: they are in the
    // target now, and keeping them would count them again if a later row
    // reopened a window at the same start.
    // A reading leaves the buffer when every window it joined has closed. A
    // session holds positions rather than times, so the answer is the set of
    // positions the closed windows held.
    let closed_positions: std::collections::BTreeSet<usize> =
        closed.iter().flat_map(|(_, members)| members.iter().copied()).collect();
    let mut kept = Vec::with_capacity(pending.len());
    for (index, reading) in pending.into_iter().enumerate() {
        if !closed_positions.contains(&index) {
            kept.push(reading);
        }
    }
    let pending = kept;
    Ok(RunOutcome {
        changes: readings.len() as u64,
        windows: windows_written,
        cursor,
        watermark,
        committed: true,
        pending,
        failure: None,
    })
}

/// A field's type, as the scratch collection declares it.
fn type_name(value: &Value) -> &'static str {
    match value {
        Value::Bool(_) => "bool",
        Value::I8(_) | Value::I16(_) | Value::I32(_) | Value::I64(_) => "i64",
        Value::U8(_) | Value::U16(_) | Value::U32(_) | Value::U64(_) => "u64",
        Value::F32(_) | Value::F64(_) => "f64",
        Value::Timestamp(_) => "timestamp",
        Value::Json(_) => "json",
        _ => "text",
    }
}

/// A value as a statement writes it.
fn literal(value: &Value) -> String {
    match value {
        Value::Null => "null".to_owned(),
        Value::Bool(value) => value.to_string(),
        Value::I8(value) => value.to_string(),
        Value::I16(value) => value.to_string(),
        Value::I32(value) => value.to_string(),
        Value::I64(value) => value.to_string(),
        Value::U8(value) => value.to_string(),
        Value::U16(value) => value.to_string(),
        Value::U32(value) => value.to_string(),
        Value::U64(value) => value.to_string(),
        Value::F32(value) => value.to_string(),
        Value::F64(value) => value.to_string(),
        Value::Text(text) | Value::String(text) => {
            format!("\"{}\"", text.replace('\\', "\\\\").replace('"', "\\\""))
        }
        Value::Timestamp(micros) => {
            let stamp = chrono::DateTime::from_timestamp_micros(*micros)
                .unwrap_or_else(|| {
                    chrono::DateTime::from_timestamp_micros(0).expect("the epoch")
                })
                .format("%Y-%m-%dT%H:%M:%S%.6fZ")
                .to_string();
            format!("\"{stamp}\"")
        }
        other => format!("\"{}\"", other.to_string().replace('"', "\\\"")),
    }
}

/// Run every job whose schedule is due.
pub fn run_due(database: &Database, now: i64) -> SonicResult<Vec<(String, RunOutcome)>> {
    let mut jobs: Vec<StreamJobSchema> = database.catalog().stream_jobs().cloned().collect();
    jobs.sort_by(|left, right| left.name.cmp(&right.name));
    let mut out = Vec::new();
    for job in jobs {
        if !job.is_due(now) {
            continue;
        }
        let session = Session::system();
        let outcome = run_job(database, &session, &job);
        let catalog = database.catalog();
        let name = match job.schema.as_str() {
            "" => crate::ast::Name::new(job.name.clone(), crate::token::Span::new(0, 0)),
            schema => crate::ast::Name::qualified(
                crate::ast::Name::new(schema, crate::token::Span::new(0, 0)),
                job.name.clone(),
                crate::token::Span::new(0, 0),
            ),
        };
        let (cursor, watermark, windows, pending, error) = match &outcome {
            Ok(outcome) => (
                outcome.cursor,
                outcome.watermark,
                outcome.windows,
                outcome.pending.clone(),
                outcome.failure.clone(),
            ),
            Err(error) => (
                job.cursor,
                job.watermark,
                0,
                job.pending.clone(),
                Some(error.to_string()),
            ),
        };
        if let Ok(Some(change)) = catalog.mark_stream_job_run(
            &name,
            now,
            cursor,
            watermark,
            windows,
            &pending,
            error,
            "stream job",
        ) {
            database.apply(change)?;
        }
        out.push((
            job.display(),
            outcome.unwrap_or_else(|error| RunOutcome {
                failure: Some(error.to_string()),
                ..RunOutcome::default()
            }),
        ));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    const MINUTE: i64 = 60 * 1_000_000;

    fn job() -> StreamJobSchema {
        StreamJobSchema {
            schema: "public".to_owned(),
            name: "requests".to_owned(),
            stream: "events".to_owned(),
            window: WindowKind::Tumbling,
            window_micros: MINUTE,
            slide_micros: MINUTE,
            time_field: "ts".to_owned(),
            aggregates: "agg count() as total".to_owned(),
            allowed_lateness_micros: 0,
            sink: "metrics".to_owned(),
            key: "window_start".to_owned(),
            every_micros: 10_000_000,
            cursor: 0,
            watermark: 0,
            pending: Vec::new(),
            last_run_micros: 0,
            last_rows: 0,
            last_error: None,
            created_micros: 0,
        }
    }

    #[test]
    fn a_tumbling_window_has_one_window_per_time() {
        let job = job();
        // 10:00:30 falls in the window that starts at 10:00.
        assert_eq!(job.windows_of(30 * 1_000_000), vec![0]);
        assert_eq!(job.windows_of(90 * 1_000_000), vec![MINUTE]);
        // Exactly on a boundary: the row is in the window it starts.
        assert_eq!(job.windows_of(MINUTE), vec![MINUTE]);
    }

    #[test]
    fn a_hopping_window_puts_a_row_in_every_window_that_contains_it() {
        let mut hopping = job();
        hopping.window = WindowKind::Hopping;
        hopping.window_micros = 3 * MINUTE;
        hopping.slide_micros = MINUTE;
        // 10:01:30 is inside the windows starting at 09:59, 10:00 and 10:01.
        let starts = hopping.windows_of(90 * 1_000_000);
        assert_eq!(
            starts,
            vec![-MINUTE, 0, MINUTE],
            "every overlapping window"
        );
    }

    #[test]
    fn a_window_closes_only_after_its_lateness() {
        let mut job = job();
        job.allowed_lateness_micros = 30 * 1_000_000;
        // The window [0, 60s) closes once the watermark passes 60s + 30s.
        assert!(!job.is_closed(0, 60 * 1_000_000));
        assert!(!job.is_closed(0, 89 * 1_000_000));
        assert!(job.is_closed(0, 91 * 1_000_000));
    }

    #[test]
    fn a_window_that_cannot_be_a_whole_number_of_slides_is_refused() {
        let mut job = job();
        job.window_micros = 90 * 1_000_000;
        job.slide_micros = 60 * 1_000_000;
        let error = job.validate().unwrap_err();
        assert!(error.contains("whole number of slides"), "{error}");
    }

    #[test]
    fn a_slide_longer_than_its_window_is_refused() {
        let mut job = job();
        job.window_micros = MINUTE;
        job.slide_micros = 2 * MINUTE;
        let error = job.validate().unwrap_err();
        assert!(error.contains("must not be longer"), "{error}");
    }

    #[test]
    fn the_window_kinds_are_named_the_way_a_declaration_writes_them() {
        assert_eq!(WindowKind::parse("tumbling"), Some(WindowKind::Tumbling));
        assert_eq!(WindowKind::parse("hop"), Some(WindowKind::Hopping));
        assert_eq!(WindowKind::parse("sliding"), Some(WindowKind::Hopping));
        assert_eq!(WindowKind::parse("session"), Some(WindowKind::Session));
    }

    #[test]
    fn a_negative_time_rounds_down_to_its_window() {
        // Event times before the epoch are still windows, and rounding must go
        // down rather than toward zero.
        let job = job();
        let before = -30 * 1_000_000;
        assert_eq!(job.windows_of(before), vec![-MINUTE]);
    }
}
