//! Window functions.
//!
//! A window function reads the rows of its partition through a frame, but it
//! does not change the rows of the query. The operator therefore reads its
//! input once, computes every function for every row, and returns the rows in
//! the order in which they arrived.
//!
//! The frame of a row is resolved before the first value is produced. A frame
//! that counts rows is a range of positions. A frame that follows the order
//! includes the peers of a row, so a RANGE frame over an order that cannot
//! tell two rows apart gives them the same frame. Additive aggregates use
//! prefix sums, so an unbounded frame costs one subtraction per row; minimum
//! and maximum use a segment tree, so every frame costs a logarithmic number
//! of comparisons rather than a walk over the frame.

use std::cmp::Ordering;
use std::collections::{HashMap, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::{BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};

use serde::{Deserialize, Serialize};
use sonic_core::error::QueryError;
use sonic_core::types::datum::{DataType, Value};
use sonic_core::{SonicError, SonicResult};

use crate::exec::{Operator, Runtime, compare_keys, row_size};
use crate::expr::{Context, Expr};
use crate::plan::{AggregateFunction, FrameEdge, WindowFunction, WindowKind};
use crate::types::{Number, group_key, sort_order};

static WINDOW_SPILL_SEQUENCE: AtomicU64 = AtomicU64::new(0);

#[derive(Serialize, Deserialize)]
struct WindowRow {
    index: usize,
    row: Vec<Value>,
}

struct WindowSpill {
    directory: PathBuf,
    files: HashMap<Vec<u8>, PathBuf>,
}

impl WindowSpill {
    fn new() -> SonicResult<WindowSpill> {
        let sequence = WINDOW_SPILL_SEQUENCE.fetch_add(1, AtomicOrdering::Relaxed);
        let stamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|elapsed| elapsed.as_nanos())
            .unwrap_or(0);
        let directory = std::env::temp_dir().join(format!(
            "sonicdb-window-spill-{}-{stamp}-{sequence}",
            std::process::id()
        ));
        sonic_storage::security::create_private_directory(&directory)?;
        Ok(WindowSpill {
            directory,
            files: HashMap::new(),
        })
    }

    fn push(&mut self, key: Vec<u8>, index: usize, row: Vec<Value>) -> SonicResult<()> {
        let path = match self.files.get(&key) {
            Some(path) => path.clone(),
            None => {
                let path = self
                    .directory
                    .join(format!("partition-{}", self.files.len()));
                self.files.insert(key, path.clone());
                path
            }
        };
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .map_err(SonicError::Io)?;
        let body = serde_json::to_vec(&WindowRow { index, row }).map_err(|error| {
            SonicError::Internal(format!("a window spill row cannot be encoded: {error}"))
        })?;
        file.write_all(&(body.len() as u32).to_le_bytes())
            .and_then(|()| file.write_all(&body))
            .map_err(SonicError::Io)
    }
}

impl Drop for WindowSpill {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

fn read_spill(path: &Path) -> SonicResult<Vec<WindowRow>> {
    let file = File::open(path).map_err(SonicError::Io)?;
    let mut reader = BufReader::new(file);
    let mut rows = Vec::new();
    loop {
        let mut length = [0u8; 4];
        match reader.read_exact(&mut length) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => break,
            Err(error) => return Err(SonicError::Io(error)),
        }
        let length = u32::from_le_bytes(length) as usize;
        if length > 64 * 1024 * 1024 {
            return Err(SonicError::Corruption(
                "a window spill record is larger than the spill bound".to_owned(),
            ));
        }
        let mut body = vec![0u8; length];
        reader.read_exact(&mut body).map_err(SonicError::Io)?;
        rows.push(serde_json::from_slice(&body).map_err(|error| {
            SonicError::Corruption(format!("a window spill record is damaged: {error}"))
        })?);
    }
    Ok(rows)
}

fn partition_key(
    function: &WindowFunction,
    row: &[Value],
    runtime: &Runtime<'_>,
) -> SonicResult<Vec<u8>> {
    let mut key = Vec::new();
    for expression in &function.partition {
        group_key(&mut key, &expression.eval(row, &runtime.context)?);
    }
    Ok(key)
}

/// A window operator that has read its input and is ready to hand out rows.
pub(crate) struct WindowOperator<'a> {
    input: Option<Box<dyn Operator + 'a>>,
    functions: &'a [WindowFunction],
    runtime: &'a Runtime<'a>,
    output: VecDeque<Vec<Value>>,
    held: usize,
}

/// Open a window over the input operator.
pub(crate) fn open<'a>(
    input: Box<dyn Operator + 'a>,
    functions: &'a [WindowFunction],
    runtime: &'a Runtime<'a>,
) -> Box<dyn Operator + 'a> {
    Box::new(WindowOperator {
        input: Some(input),
        functions,
        runtime,
        output: VecDeque::new(),
        held: 0,
    })
}

impl Operator for WindowOperator<'_> {
    fn next(&mut self) -> SonicResult<Option<Vec<Value>>> {
        self.run()?;
        Ok(self.output.pop_front())
    }
}

impl Drop for WindowOperator<'_> {
    fn drop(&mut self) {
        self.runtime.budget.give_back(self.held);
    }
}

impl WindowOperator<'_> {
    fn run_spilled(&mut self, spill: WindowSpill) -> SonicResult<()> {
        let paths: Vec<PathBuf> = spill.files.values().cloned().collect();
        let mut output = Vec::new();
        for path in paths {
            let records = read_spill(&path)?;
            let rows: Vec<Vec<Value>> = records.iter().map(|record| record.row.clone()).collect();
            let mut results = Vec::with_capacity(self.functions.len());
            for function in self.functions {
                results.push(compute(function, &rows, self.runtime)?);
            }
            for (position, record) in records.iter().enumerate() {
                let mut row = record.row.clone();
                for result in &results {
                    row.push(result[position].clone());
                }
                output.push((record.index, row));
            }
        }
        output.sort_by_key(|(index, _)| *index);
        for (_, row) in output {
            self.output.push_back(row);
        }
        Ok(())
    }

    fn run(&mut self) -> SonicResult<()> {
        let Some(mut input) = self.input.take() else {
            return Ok(());
        };

        let mut rows: Vec<Vec<Value>> = Vec::new();
        let mut index = 0;
        while let Some(row) = input.next()? {
            let size = row_size(&row);
            if self.runtime.budget.used().saturating_add(size) > self.runtime.budget.limit() {
                let partition = self
                    .functions
                    .first()
                    .map(|function| &function.partition)
                    .cloned()
                    .unwrap_or_default();
                if self
                    .functions
                    .iter()
                    .any(|function| format!("{:?}", function.partition) != format!("{partition:?}"))
                {
                    return Err(QueryError::ResourceBudgetExceeded(
                        "window functions with different partitions cannot spill".to_owned(),
                    )
                    .into());
                }
                let key_function = self
                    .functions
                    .first()
                    .ok_or_else(|| SonicError::Internal("a window has no function".to_owned()))?;
                let mut spill = WindowSpill::new()?;
                for (position, row) in rows.drain(..).enumerate() {
                    let key = partition_key(key_function, &row, self.runtime)?;
                    spill.push(key, position, row)?;
                }
                let key = partition_key(key_function, &row, self.runtime)?;
                spill.push(key, index, row)?;
                index += 1;
                while let Some(row) = input.next()? {
                    let key = partition_key(key_function, &row, self.runtime)?;
                    spill.push(key, index, row)?;
                    index += 1;
                }
                return self.run_spilled(spill);
            }
            self.runtime.budget.take(size)?;
            self.held += size;
            rows.push(row);
            index += 1;
        }

        let mut results = Vec::with_capacity(self.functions.len());
        for function in self.functions {
            let result = compute(function, &rows, self.runtime)?;
            let size = row_size(&result);
            self.runtime.budget.take(size)?;
            self.held += size;
            results.push(result);
        }

        let mut output = VecDeque::with_capacity(rows.len());
        for (index, row) in rows.into_iter().enumerate() {
            let mut row = row;
            for result in &results {
                row.push(result[index].clone());
            }
            let size = row_size(&row);
            self.runtime.budget.take(size)?;
            self.held += size;
            output.push_back(row);
        }

        self.output = output;
        Ok(())
    }
}

/// The frame of one function, with its offsets already evaluated.
#[derive(Debug, Clone)]
struct ResolvedFrame {
    rows: bool,
    start: ResolvedEdge,
    end: ResolvedEdge,
}

#[derive(Debug, Clone)]
enum ResolvedEdge {
    UnboundedPreceding,
    /// A distance in rows, for a `rows` frame.
    Preceding(usize),
    /// A distance in the order value, for a `range` frame.
    PrecedingValue(Value),
    CurrentRow,
    Following(usize),
    FollowingValue(Value),
    UnboundedFollowing,
}

impl ResolvedFrame {
    fn resolve(function: &WindowFunction, context: &Context<'_>) -> SonicResult<ResolvedFrame> {
        Ok(ResolvedFrame {
            rows: function.frame.rows,
            start: resolve_edge(&function.frame.start, function.frame.rows, context)?,
            end: resolve_edge(&function.frame.end, function.frame.rows, context)?,
        })
    }
}

fn resolve_edge(edge: &FrameEdge, rows: bool, context: &Context<'_>) -> SonicResult<ResolvedEdge> {
    Ok(match edge {
        FrameEdge::UnboundedPreceding => ResolvedEdge::UnboundedPreceding,
        FrameEdge::CurrentRow => ResolvedEdge::CurrentRow,
        FrameEdge::UnboundedFollowing => ResolvedEdge::UnboundedFollowing,
        FrameEdge::Preceding(offset) if rows => {
            ResolvedEdge::Preceding(resolve_offset(offset, context)?)
        }
        FrameEdge::Following(offset) if rows => {
            ResolvedEdge::Following(resolve_offset(offset, context)?)
        }
        FrameEdge::Preceding(offset) => {
            ResolvedEdge::PrecedingValue(resolve_range_offset(offset, context)?)
        }
        FrameEdge::Following(offset) => {
            ResolvedEdge::FollowingValue(resolve_range_offset(offset, context)?)
        }
    })
}

fn resolve_offset(offset: &Expr, context: &Context<'_>) -> SonicResult<usize> {
    let value = offset.eval(&[], context)?;
    match Number::of(&value) {
        Some(Number::Integer(offset)) if offset >= 0 => Ok(offset.min(usize::MAX as i128) as usize),
        _ => Err(error(
            "the offset of a window frame is a whole number that is not negative",
        )),
    }
}

fn resolve_range_offset(offset: &Expr, context: &Context<'_>) -> SonicResult<Value> {
    let value = offset.eval(&[], context)?;
    if value.is_null() {
        return Err(error("the offset of a range frame cannot be null"));
    }
    Ok(value)
}

fn error(message: impl Into<String>) -> SonicError {
    QueryError::TypeError(message.into()).into()
}

/// Compute one function for every row of the input, in the order in which the
/// rows arrived.
fn compute(
    function: &WindowFunction,
    rows: &[Vec<Value>],
    runtime: &Runtime<'_>,
) -> SonicResult<Vec<Value>> {
    let mut values = vec![Value::Null; rows.len()];
    if rows.is_empty() {
        return Ok(values);
    }

    let mut partitions: HashMap<Vec<u8>, Vec<usize>> = HashMap::new();
    if function.partition.is_empty() {
        partitions.insert(Vec::new(), (0..rows.len()).collect());
    } else {
        for (index, row) in rows.iter().enumerate() {
            let mut key = Vec::new();
            for expression in &function.partition {
                group_key(&mut key, &expression.eval(row, &runtime.context)?);
            }
            partitions.entry(key).or_default().push(index);
        }
    }

    for partition in partitions.into_values() {
        compute_partition(function, rows, partition, &mut values, runtime)?;
    }
    Ok(values)
}

fn compute_partition(
    function: &WindowFunction,
    rows: &[Vec<Value>],
    partition: Vec<usize>,
    values: &mut [Value],
    runtime: &Runtime<'_>,
) -> SonicResult<()> {
    let mut sorted: Vec<(usize, Vec<Value>)> = partition
        .into_iter()
        .map(|index| {
            let mut keys = Vec::with_capacity(function.order.len());
            for key in &function.order {
                keys.push(key.expr.eval(&rows[index], &runtime.context)?);
            }
            Ok((index, keys))
        })
        .collect::<SonicResult<_>>()?;

    // The original position breaks a tie, so a window without an order keeps
    // the order of its input and a window with one is deterministic.
    sorted.sort_by(|a, b| compare_keys(&function.order, &a.1, &b.1).then_with(|| a.0.cmp(&b.0)));

    let count = sorted.len();
    let (peer_start, peer_end, dense_rank) = peers(function, &sorted);
    let order_values = (function.order.len() == 1).then(|| {
        sorted
            .iter()
            .map(|(_, keys)| keys[0].clone())
            .collect::<Vec<_>>()
    });
    let order_range = order_values.as_ref().and_then(|values| {
        let first = values.iter().position(|value| !value.is_null())?;
        let last = values.iter().rposition(|value| !value.is_null())?;
        Some((first, last))
    });
    let descending = function.order.first().is_some_and(|key| key.descending);
    let frame = ResolvedFrame::resolve(function, &runtime.context)?;
    let offset = match function.kind {
        WindowKind::Lag | WindowKind::Lead => Some(lag_offset(function, runtime)?),
        _ => None,
    };
    let aggregate = match function.kind {
        WindowKind::Aggregate(kind) => Some(kind),
        _ => None,
    };

    let prefix = match aggregate {
        Some(AggregateFunction::Count) => Some(Prefix::Count(prefix_count(
            function, &sorted, rows, runtime,
        )?)),
        Some(AggregateFunction::Sum | AggregateFunction::Avg) => {
            Some(prefix_sum(function, &sorted, rows, runtime)?)
        }
        // A fit reads every row of the frame at once, so it has no running
        // prefix to keep.
        Some(AggregateFunction::Min | AggregateFunction::Max) => None,
        None => None,
    };
    let extreme = match aggregate {
        Some(AggregateFunction::Min | AggregateFunction::Max) => {
            Some(ExtremeTable::build(function, &sorted, rows, runtime)?)
        }
        _ => None,
    };

    for position in 0..count {
        let original = sorted[position].0;
        values[original] = match function.kind {
            WindowKind::RowNumber => Value::U64(position as u64 + 1),
            WindowKind::Rank => Value::U64(peer_start[position] as u64 + 1),
            WindowKind::DenseRank => Value::U64(dense_rank[position] as u64),
            WindowKind::Lag | WindowKind::Lead => {
                let offset = offset.expect("a lag or lead has an offset");
                let target = if matches!(function.kind, WindowKind::Lag) {
                    position.checked_sub(offset)
                } else {
                    position
                        .checked_add(offset)
                        .filter(|target| *target < count)
                };
                match target {
                    Some(target) => {
                        function.arguments[0].eval(&rows[sorted[target].0], &runtime.context)?
                    }
                    None => function
                        .arguments
                        .get(2)
                        .map(|default| default.eval(&rows[original], &runtime.context))
                        .transpose()?
                        .unwrap_or(Value::Null),
                }
            }
            WindowKind::FirstValue | WindowKind::LastValue => {
                let (start, end) = frame_range(
                    &frame,
                    position,
                    count,
                    &peer_start,
                    &peer_end,
                    order_values.as_deref(),
                    order_range,
                    descending,
                )?;
                if start > end {
                    Value::Null
                } else {
                    let target = if matches!(function.kind, WindowKind::FirstValue) {
                        start
                    } else {
                        end
                    };
                    function.arguments[0].eval(&rows[sorted[target].0], &runtime.context)?
                }
            }
            WindowKind::Aggregate(kind) => {
                let (start, end) = frame_range(
                    &frame,
                    position,
                    count,
                    &peer_start,
                    &peer_end,
                    order_values.as_deref(),
                    order_range,
                    descending,
                )?;
                if start > end {
                    match kind {
                        AggregateFunction::Count => Value::U64(0),
                        _ => Value::Null,
                    }
                } else {
                    match (kind, &prefix) {
                        (AggregateFunction::Min | AggregateFunction::Max, _) => extreme
                            .as_ref()
                            .expect("an extreme has a table")
                            .value(start, end)?,
                        (_, Some(prefix)) => prefix.finish(kind, start, end, &function.output)?,
                        _ => unreachable!("every aggregate has a prefix or a table"),
                    }
                }
            }
        };
    }

    Ok(())
}

/// The first and last peer of every row, and its dense rank.
fn peers(
    function: &WindowFunction,
    sorted: &[(usize, Vec<Value>)],
) -> (Vec<usize>, Vec<usize>, Vec<usize>) {
    let count = sorted.len();
    let mut start = vec![0usize; count];
    let mut end = vec![count.saturating_sub(1); count];
    let mut dense = vec![1usize; count];

    let mut group = 0usize;
    for position in 0..count {
        if position == 0
            || compare_keys(
                &function.order,
                &sorted[position - 1].1,
                &sorted[position].1,
            ) != Ordering::Equal
        {
            group += 1;
            start[position] = position;
        } else {
            start[position] = start[position - 1];
        }
        dense[position] = group;
    }
    for position in (0..count).rev() {
        if position + 1 < count
            && compare_keys(
                &function.order,
                &sorted[position].1,
                &sorted[position + 1].1,
            ) == Ordering::Equal
        {
            end[position] = end[position + 1];
        } else {
            end[position] = position;
        }
    }
    (start, end, dense)
}

fn lag_offset(function: &WindowFunction, runtime: &Runtime<'_>) -> SonicResult<usize> {
    let offset = function
        .arguments
        .get(1)
        .map(|offset| offset.eval(&[], &runtime.context))
        .transpose()?
        .unwrap_or(Value::I64(1));
    match Number::of(&offset) {
        Some(Number::Integer(offset)) if offset >= 0 => Ok(offset.min(usize::MAX as i128) as usize),
        _ => Err(error(
            "the offset of lag or lead is a whole number that is not negative",
        )),
    }
}

/// The inclusive range of sorted positions that a frame covers.
#[allow(clippy::too_many_arguments)]
fn frame_range(
    frame: &ResolvedFrame,
    position: usize,
    count: usize,
    peer_start: &[usize],
    peer_end: &[usize],
    order_values: Option<&[Value]>,
    order_range: Option<(usize, usize)>,
    descending: bool,
) -> SonicResult<(usize, usize)> {
    if count == 0 {
        return Ok((0, 0));
    }
    if !frame.rows {
        return range_frame_range(
            frame,
            position,
            count,
            peer_start,
            peer_end,
            order_values,
            order_range,
            descending,
        );
    }
    let last = count - 1;
    // The sentinel `(1, 0)` is a frame that starts after it ends. It is kept
    // apart from a valid empty frame (which cannot exist with a single
    // partition) so that a bound that lies outside the partition cannot turn
    // into the nearest row of it.
    let start = match frame.start {
        ResolvedEdge::UnboundedPreceding => 0,
        ResolvedEdge::Preceding(offset) => position.saturating_sub(offset),
        ResolvedEdge::CurrentRow => position,
        ResolvedEdge::Following(offset) => match position.checked_add(offset) {
            Some(target) if target < count => target,
            _ => return Ok((1, 0)),
        },
        ResolvedEdge::UnboundedFollowing => last,
        ResolvedEdge::PrecedingValue(_) | ResolvedEdge::FollowingValue(_) => {
            return Err(error(
                "a value frame bound reached a frame that counts rows",
            ));
        }
    };
    let end = match frame.end {
        ResolvedEdge::UnboundedPreceding => 0,
        ResolvedEdge::Preceding(offset) => match position.checked_sub(offset) {
            Some(target) => target,
            None => return Ok((1, 0)),
        },
        ResolvedEdge::CurrentRow => position,
        ResolvedEdge::Following(offset) => position.saturating_add(offset).min(last),
        ResolvedEdge::UnboundedFollowing => last,
        ResolvedEdge::PrecedingValue(_) | ResolvedEdge::FollowingValue(_) => {
            return Err(error(
                "a value frame bound reached a frame that counts rows",
            ));
        }
    };
    Ok((start, end))
}

/// Resolve a frame whose edges move through the order value.
#[allow(clippy::too_many_arguments)]
fn range_frame_range(
    frame: &ResolvedFrame,
    position: usize,
    count: usize,
    peer_start: &[usize],
    peer_end: &[usize],
    order_values: Option<&[Value]>,
    order_range: Option<(usize, usize)>,
    descending: bool,
) -> SonicResult<(usize, usize)> {
    let last = count - 1;
    let Some(order_values) = order_values else {
        let start = match frame.start {
            ResolvedEdge::UnboundedPreceding => 0,
            ResolvedEdge::CurrentRow => peer_start[position],
            ResolvedEdge::UnboundedFollowing => last,
            _ => return Err(error("a range frame needs one field to order by")),
        };
        let end = match frame.end {
            ResolvedEdge::UnboundedPreceding => 0,
            ResolvedEdge::CurrentRow => peer_end[position],
            ResolvedEdge::UnboundedFollowing => last,
            _ => return Err(error("a range frame needs one field to order by")),
        };
        return Ok((start, end));
    };
    let current = order_values
        .get(position)
        .ok_or_else(|| error("a range frame is missing the order value of a row"))?;
    if current.is_null() {
        // A null has no distance: a bounded edge of a null row is its peer
        // group, while an unbounded edge still reaches the end of the
        // partition.
        let start = match frame.start {
            ResolvedEdge::UnboundedPreceding => 0,
            ResolvedEdge::CurrentRow
            | ResolvedEdge::PrecedingValue(_)
            | ResolvedEdge::FollowingValue(_) => peer_start[position],
            ResolvedEdge::UnboundedFollowing => last,
            ResolvedEdge::Preceding(_) | ResolvedEdge::Following(_) => {
                return Err(error("a row bound reached a range frame"));
            }
        };
        let end = match frame.end {
            ResolvedEdge::UnboundedFollowing => last,
            ResolvedEdge::CurrentRow
            | ResolvedEdge::PrecedingValue(_)
            | ResolvedEdge::FollowingValue(_) => peer_end[position],
            ResolvedEdge::UnboundedPreceding => 0,
            ResolvedEdge::Preceding(_) | ResolvedEdge::Following(_) => {
                return Err(error("a row bound reached a range frame"));
            }
        };
        return Ok((start, end));
    }
    let Some((first, last_non_null)) = order_range else {
        return Ok((1, 0));
    };

    let start = match &frame.start {
        ResolvedEdge::UnboundedPreceding => Some(0),
        ResolvedEdge::CurrentRow => Some(peer_start[position]),
        ResolvedEdge::UnboundedFollowing => Some(last),
        ResolvedEdge::PrecedingValue(offset) => range_bound_position(
            current,
            offset,
            !descending,
            false,
            first,
            last_non_null,
            order_values,
            descending,
        )?,
        ResolvedEdge::FollowingValue(offset) => range_bound_position(
            current,
            offset,
            descending,
            false,
            first,
            last_non_null,
            order_values,
            descending,
        )?,
        ResolvedEdge::Preceding(_) | ResolvedEdge::Following(_) => {
            return Err(error("a row bound reached a range frame"));
        }
    };
    let end = match &frame.end {
        ResolvedEdge::UnboundedPreceding => Some(0),
        ResolvedEdge::CurrentRow => Some(peer_end[position]),
        ResolvedEdge::UnboundedFollowing => Some(last),
        ResolvedEdge::PrecedingValue(offset) => range_bound_position(
            current,
            offset,
            !descending,
            true,
            first,
            last_non_null,
            order_values,
            descending,
        )?,
        ResolvedEdge::FollowingValue(offset) => range_bound_position(
            current,
            offset,
            descending,
            true,
            first,
            last_non_null,
            order_values,
            descending,
        )?,
        ResolvedEdge::Preceding(_) | ResolvedEdge::Following(_) => {
            return Err(error("a row bound reached a range frame"));
        }
    };
    Ok(match (start, end) {
        (Some(start), Some(end)) => (start, end),
        _ => (1, 0),
    })
}

/// The first (`end` false) or last (`end` true) position whose order value is
/// within the bound that `current` moved by `offset` describes.
#[allow(clippy::too_many_arguments)]
fn range_bound_position(
    current: &Value,
    offset: &Value,
    subtract: bool,
    end: bool,
    first: usize,
    last: usize,
    order_values: &[Value],
    descending: bool,
) -> SonicResult<Option<usize>> {
    let target = range_bound(current, offset, subtract)?;
    // The sorted partition is split in two by the comparison with the target.
    // The lower bound finds the first value at or after the target; the upper
    // bound finds the first value after it.
    let mut left = first;
    let mut right = last + 1;
    while left < right {
        let middle = left + (right - left) / 2;
        let order = sort_order(&order_values[middle], &target);
        let before = if descending {
            order == Ordering::Greater
        } else {
            order == Ordering::Less
        };
        if before || (end && order == Ordering::Equal) {
            left = middle + 1;
        } else {
            right = middle;
        }
    }
    if end {
        if left == first {
            Ok(None)
        } else {
            Ok(Some(left - 1))
        }
    } else if left > last {
        Ok(None)
    } else {
        Ok(Some(left))
    }
}

/// Move an order value by a frame offset.
fn range_bound(current: &Value, offset: &Value, subtract: bool) -> SonicResult<Value> {
    if offset.is_null() {
        return Err(error("the offset of a range frame cannot be null"));
    }
    if let Some(number) = Number::of(offset) {
        let negative = match number {
            Number::Integer(value) => value < 0,
            Number::Decimal { mantissa, .. } => mantissa < 0,
            Number::Float(value) => value < 0.0,
        };
        if negative {
            return Err(error(
                "the offset of a range frame is a value that is not negative",
            ));
        }
    }
    let move_integer = |value: i64, delta: i64| -> SonicResult<i64> {
        if subtract {
            value
                .checked_sub(delta)
                .ok_or_else(|| error("the range frame is out of range"))
        } else {
            value
                .checked_add(delta)
                .ok_or_else(|| error("the range frame is out of range"))
        }
    };
    let integer_offset = || -> SonicResult<i64> {
        match Number::of(offset) {
            Some(Number::Integer(value)) => i64::try_from(value)
                .map_err(|_| error("the range frame is out of range for an instant")),
            _ => Err(error(
                "a range frame of an instant needs a whole-number offset",
            )),
        }
    };
    match current {
        Value::Timestamp(value) => Ok(Value::Timestamp(move_integer(*value, integer_offset()?)?)),
        Value::Date(value) => {
            let days = i64::from(*value);
            let moved = move_integer(days, integer_offset()?)?;
            let moved = i32::try_from(moved)
                .map_err(|_| error("the range frame is out of range for a date"))?;
            Ok(Value::Date(moved))
        }
        _ => {
            let current = Number::of(current)
                .ok_or_else(|| error("a range frame needs a number or an instant to order by"))?;
            let offset = Number::of(offset)
                .ok_or_else(|| error("the offset of a range frame is not a number"))?;
            if matches!(current, Number::Float(_)) || matches!(offset, Number::Float(_)) {
                let a = current.to_f64();
                let b = offset.to_f64();
                let moved = if subtract { a - b } else { a + b };
                if !moved.is_finite() {
                    return Err(error("the range frame is out of range"));
                }
                return Ok(Value::F64(moved));
            }
            let (a, sa) = exact(current);
            let (b, sb) = exact(offset);
            let scale = sa.max(sb);
            let a = lift_exact(a, sa, scale)?;
            let b = lift_exact(b, sb, scale)?;
            let moved = if subtract {
                a.checked_sub(b)
            } else {
                a.checked_add(b)
            }
            .ok_or_else(|| error("the range frame is out of range"))?;
            Ok(Value::Decimal {
                mantissa: moved,
                scale,
            })
        }
    }
}

fn exact(number: Number) -> (i128, u8) {
    match number {
        Number::Integer(value) => (value, 0),
        Number::Decimal { mantissa, scale } => (mantissa, scale),
        Number::Float(value) => (value as i128, 0),
    }
}

fn lift_exact(value: i128, from: u8, to: u8) -> SonicResult<i128> {
    10i128
        .checked_pow(u32::from(to.saturating_sub(from)))
        .and_then(|factor| value.checked_mul(factor))
        .ok_or_else(|| error("the range frame is out of range"))
}

/// A prefix sum over the sorted rows of a partition.
enum Prefix {
    Count(Vec<u64>),
    Float {
        sums: Vec<f64>,
        counts: Vec<u64>,
    },
    Exact {
        sums: Vec<i128>,
        counts: Vec<u64>,
        scale: u8,
    },
}

impl Prefix {
    fn finish(
        &self,
        function: AggregateFunction,
        start: usize,
        end: usize,
        output: &DataType,
    ) -> SonicResult<Value> {
        Ok(match self {
            Prefix::Count(counts) => Value::U64(counts[end + 1] - counts[start]),
            Prefix::Float { sums, counts } => {
                let count = counts[end + 1] - counts[start];
                if count == 0 {
                    return Ok(Value::Null);
                }
                let sum = sums[end + 1] - sums[start];
                if function == AggregateFunction::Avg {
                    Value::F64(sum / count as f64)
                } else {
                    Value::F64(sum)
                }
            }
            Prefix::Exact {
                sums,
                counts,
                scale,
            } => {
                let count = counts[end + 1] - counts[start];
                if count == 0 {
                    return Ok(Value::Null);
                }
                let sum = sums[end + 1] - sums[start];
                match (function, output) {
                    (AggregateFunction::Avg, DataType::Decimal { .. }) => {
                        let count = i128::from(count);
                        let (quotient, remainder) = (sum / count, sum % count);
                        let rounded = if remainder.unsigned_abs() * 2 >= count.unsigned_abs() {
                            quotient + sum.signum()
                        } else {
                            quotient
                        };
                        Value::Decimal {
                            mantissa: rounded,
                            scale: *scale,
                        }
                    }
                    (AggregateFunction::Avg, _) => Value::F64(sum as f64 / count as f64),
                    (_, DataType::Decimal { .. }) => Value::Decimal {
                        mantissa: sum,
                        scale: *scale,
                    },
                    (_, DataType::U64) => {
                        Value::U64(u64::try_from(sum).map_err(|_| overflow("sum"))?)
                    }
                    _ => Value::I64(i64::try_from(sum).map_err(|_| overflow("sum"))?),
                }
            }
        })
    }
}

fn prefix_count(
    function: &WindowFunction,
    sorted: &[(usize, Vec<Value>)],
    rows: &[Vec<Value>],
    runtime: &Runtime<'_>,
) -> SonicResult<Vec<u64>> {
    let mut counts = Vec::with_capacity(sorted.len() + 1);
    counts.push(0);
    for (index, _) in sorted {
        let counted = match function.arguments.first() {
            Some(argument) => {
                !matches!(argument.eval(&rows[*index], &runtime.context)?, Value::Null)
            }
            None => true,
        };
        let next = counts.last().copied().unwrap_or(0) + u64::from(counted);
        counts.push(next);
    }
    Ok(counts)
}

fn prefix_sum(
    function: &WindowFunction,
    sorted: &[(usize, Vec<Value>)],
    rows: &[Vec<Value>],
    runtime: &Runtime<'_>,
) -> SonicResult<Prefix> {
    let argument = function
        .arguments
        .first()
        .ok_or_else(|| error("an aggregate window needs a value"))?;

    if matches!(function.output, DataType::F32 | DataType::F64) {
        let mut sums = Vec::with_capacity(sorted.len() + 1);
        let mut counts = Vec::with_capacity(sorted.len() + 1);
        sums.push(0.0);
        counts.push(0);
        for (index, _) in sorted {
            let value = argument.eval(&rows[*index], &runtime.context)?;
            if value.is_null() {
                sums.push(*sums.last().expect("a prefix"));
                counts.push(*counts.last().expect("a prefix"));
                continue;
            }
            let number = Number::of(&value).ok_or_else(|| overflow("sum"))?;
            sums.push(sums.last().copied().unwrap_or(0.0) + number.to_f64());
            counts.push(counts.last().copied().unwrap_or(0) + 1);
        }
        return Ok(Prefix::Float { sums, counts });
    }

    let scale = match &function.output {
        DataType::Decimal { scale, .. } => *scale,
        _ => 0,
    };
    let mut sums = Vec::with_capacity(sorted.len() + 1);
    let mut counts = Vec::with_capacity(sorted.len() + 1);
    sums.push(0i128);
    counts.push(0);
    for (index, _) in sorted {
        let value = argument.eval(&rows[*index], &runtime.context)?;
        if value.is_null() {
            sums.push(*sums.last().expect("a prefix"));
            counts.push(*counts.last().expect("a prefix"));
            continue;
        }
        let lifted = lift(&value, scale)?;
        let sum = sums
            .last()
            .copied()
            .unwrap_or(0)
            .checked_add(lifted)
            .ok_or_else(|| overflow("sum"))?;
        sums.push(sum);
        counts.push(counts.last().copied().unwrap_or(0) + 1);
    }
    Ok(Prefix::Exact {
        sums,
        counts,
        scale,
    })
}

fn lift(value: &Value, scale: u8) -> SonicResult<i128> {
    let number = Number::of(value).ok_or_else(|| overflow("sum"))?;
    match number {
        Number::Integer(integer) => 10i128
            .checked_pow(u32::from(scale))
            .and_then(|factor| integer.checked_mul(factor))
            .ok_or_else(|| overflow("sum")),
        Number::Decimal {
            mantissa,
            scale: from,
        } => {
            if scale >= from {
                10i128
                    .checked_pow(u32::from(scale - from))
                    .and_then(|factor| mantissa.checked_mul(factor))
                    .ok_or_else(|| overflow("sum"))
            } else {
                Ok(round_division(
                    mantissa,
                    10i128.pow(u32::from(from - scale)),
                ))
            }
        }
        Number::Float(float) => {
            let scaled = float * 10f64.powi(i32::from(scale));
            if !scaled.is_finite() || scaled.abs() >= 1.7e38 {
                return Err(overflow("sum"));
            }
            Ok(scaled.round() as i128)
        }
    }
}

fn round_division(a: i128, b: i128) -> i128 {
    let quotient = a / b;
    let remainder = a % b;
    if remainder.unsigned_abs() * 2 >= b.unsigned_abs() {
        if (a < 0) == (b < 0) {
            quotient + 1
        } else {
            quotient - 1
        }
    } else {
        quotient
    }
}

fn overflow(what: &str) -> SonicError {
    QueryError::TypeError(format!("the {what} is out of range")).into()
}

/// A segment tree over the non-null values of a min or max aggregate.
struct ExtremeTable {
    values: Vec<Option<Value>>,
    tree: Vec<Option<usize>>,
    base: usize,
    minimum: bool,
}

impl ExtremeTable {
    fn build(
        function: &WindowFunction,
        sorted: &[(usize, Vec<Value>)],
        rows: &[Vec<Value>],
        runtime: &Runtime<'_>,
    ) -> SonicResult<ExtremeTable> {
        let argument = function
            .arguments
            .first()
            .ok_or_else(|| error("an extreme needs a value"))?;
        let mut values = Vec::with_capacity(sorted.len());
        for (index, _) in sorted {
            let value = argument.eval(&rows[*index], &runtime.context)?;
            values.push((!value.is_null()).then_some(value));
        }
        let base = values.len().next_power_of_two().max(1);
        let mut tree = vec![None; base * 2];
        for (index, value) in values.iter().enumerate() {
            if value.is_some() {
                tree[base + index] = Some(index);
            }
        }
        let minimum = matches!(function.kind, WindowKind::Aggregate(AggregateFunction::Min));
        for node in (1..base).rev() {
            tree[node] = combine(tree[node * 2], tree[node * 2 + 1], &values, minimum);
        }
        Ok(ExtremeTable {
            values,
            tree,
            base,
            minimum,
        })
    }

    fn value(&self, start: usize, end: usize) -> SonicResult<Value> {
        let mut left = start + self.base;
        let mut right = end + 1 + self.base;
        let mut best = None;
        while left < right {
            if left & 1 == 1 {
                best = combine(best, self.tree[left], &self.values, self.minimum);
                left += 1;
            }
            if right & 1 == 1 {
                right -= 1;
                best = combine(best, self.tree[right], &self.values, self.minimum);
            }
            left /= 2;
            right /= 2;
        }
        Ok(match best {
            Some(index) => self.values[index].clone().unwrap_or(Value::Null),
            None => Value::Null,
        })
    }
}

fn combine(
    left: Option<usize>,
    right: Option<usize>,
    values: &[Option<Value>],
    minimum: bool,
) -> Option<usize> {
    match (left, right) {
        (None, other) | (other, None) => other,
        (Some(left), Some(right)) => {
            let order = sort_order(
                values[left].as_ref().expect("a filled leaf"),
                values[right].as_ref().expect("a filled leaf"),
            );
            if (minimum && order == Ordering::Less) || (!minimum && order == Ordering::Greater) {
                Some(left)
            } else {
                Some(right)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(rows: bool) -> ResolvedFrame {
        ResolvedFrame {
            rows,
            start: ResolvedEdge::UnboundedPreceding,
            end: ResolvedEdge::CurrentRow,
        }
    }

    fn bounds(
        frame: &ResolvedFrame,
        position: usize,
        count: usize,
        peer_start: &[usize],
        peer_end: &[usize],
        values: Option<&[Value]>,
        descending: bool,
    ) -> SonicResult<(usize, usize)> {
        let range = values.map(|values| (0, values.len().saturating_sub(1)));
        frame_range(
            frame, position, count, peer_start, peer_end, values, range, descending,
        )
    }

    #[test]
    fn a_rows_frame_counts_positions() {
        let peer_start = vec![0, 0, 2, 3];
        let peer_end = vec![1, 1, 2, 3];
        assert_eq!(
            bounds(&frame(true), 1, 4, &peer_start, &peer_end, None, false).unwrap(),
            (0, 1)
        );
        assert_eq!(
            bounds(&frame(true), 3, 4, &peer_start, &peer_end, None, false).unwrap(),
            (0, 3)
        );
    }

    #[test]
    fn a_range_frame_includes_the_peers_of_the_row() {
        let peer_start = vec![0, 0, 2, 3];
        let peer_end = vec![1, 1, 2, 3];
        assert_eq!(
            bounds(&frame(false), 0, 4, &peer_start, &peer_end, None, false).unwrap(),
            (0, 1)
        );
        assert_eq!(
            bounds(&frame(false), 1, 4, &peer_start, &peer_end, None, false).unwrap(),
            (0, 1)
        );
        assert_eq!(
            bounds(&frame(false), 2, 4, &peer_start, &peer_end, None, false).unwrap(),
            (0, 2)
        );
    }

    #[test]
    fn a_range_frame_moves_through_the_order_value() {
        let values = vec![
            Value::I64(10),
            Value::I64(20),
            Value::I64(30),
            Value::I64(40),
        ];
        let peer_start = vec![0, 1, 2, 3];
        let peer_end = vec![0, 1, 2, 3];
        let frame = ResolvedFrame {
            rows: false,
            start: ResolvedEdge::PrecedingValue(Value::I64(10)),
            end: ResolvedEdge::CurrentRow,
        };
        assert_eq!(
            bounds(&frame, 2, 4, &peer_start, &peer_end, Some(&values), false).unwrap(),
            (1, 2)
        );
        assert_eq!(
            bounds(&frame, 0, 4, &peer_start, &peer_end, Some(&values), false).unwrap(),
            (0, 0)
        );

        let following = ResolvedFrame {
            rows: false,
            start: ResolvedEdge::CurrentRow,
            end: ResolvedEdge::FollowingValue(Value::I64(10)),
        };
        assert_eq!(
            bounds(
                &following,
                1,
                4,
                &peer_start,
                &peer_end,
                Some(&values),
                false
            )
            .unwrap(),
            (1, 2)
        );

        let descending = vec![
            Value::I64(40),
            Value::I64(30),
            Value::I64(20),
            Value::I64(10),
        ];
        let frame = ResolvedFrame {
            rows: false,
            start: ResolvedEdge::PrecedingValue(Value::I64(10)),
            end: ResolvedEdge::CurrentRow,
        };
        assert_eq!(
            bounds(
                &frame,
                1,
                4,
                &peer_start,
                &peer_end,
                Some(&descending),
                true
            )
            .unwrap(),
            (0, 1)
        );
    }

    #[test]
    fn a_range_bound_moves_numbers_dates_and_instants() {
        assert_eq!(
            range_bound(&Value::Timestamp(1_000), &Value::I64(100), false).unwrap(),
            Value::Timestamp(1_100)
        );
        assert_eq!(
            range_bound(&Value::Timestamp(1_000), &Value::I64(100), true).unwrap(),
            Value::Timestamp(900)
        );
        assert_eq!(
            range_bound(&Value::Date(10), &Value::I64(2), false).unwrap(),
            Value::Date(12)
        );
        assert_eq!(
            range_bound(&Value::F64(1.5), &Value::I64(1), false).unwrap(),
            Value::F64(2.5)
        );
        assert_eq!(
            range_bound(&Value::I64(2), &Value::I64(1), true).unwrap(),
            Value::Decimal {
                mantissa: 1,
                scale: 0
            }
        );
        assert!(range_bound(&Value::I64(2), &Value::I64(-1), false).is_err());
        assert!(range_bound(&Value::F64(2.0), &Value::F64(-0.5), false).is_err());
    }

    #[test]
    fn a_frame_that_starts_after_it_ends_is_empty() {
        let peer_start = vec![0];
        let peer_end = vec![0];
        let frame = ResolvedFrame {
            rows: true,
            start: ResolvedEdge::Following(1),
            end: ResolvedEdge::Preceding(1),
        };
        let (start, end) = bounds(&frame, 0, 1, &peer_start, &peer_end, None, false).unwrap();
        assert!(start > end);
    }

    #[test]
    fn a_prefix_sum_finishes_a_range_exactly() {
        let prefix = Prefix::Exact {
            sums: vec![0, 100, 250, 400],
            counts: vec![0, 1, 2, 3],
            scale: 2,
        };
        assert_eq!(
            prefix
                .finish(
                    AggregateFunction::Sum,
                    1,
                    2,
                    &DataType::Decimal {
                        precision: 38,
                        scale: 2
                    }
                )
                .unwrap(),
            Value::Decimal {
                mantissa: 300,
                scale: 2
            }
        );
        assert_eq!(
            prefix
                .finish(
                    AggregateFunction::Avg,
                    1,
                    2,
                    &DataType::Decimal {
                        precision: 38,
                        scale: 2
                    }
                )
                .unwrap(),
            Value::Decimal {
                mantissa: 150,
                scale: 2
            }
        );
    }

    #[test]
    fn an_unknown_frame_edge_is_rejected() {
        let context = Context::new(&[], 0);
        assert!(resolve_offset(&Expr::Literal(Value::I64(-1)), &context).is_err());
        assert!(resolve_offset(&Expr::Literal(Value::Text("1".into())), &context).is_err());
    }
}
