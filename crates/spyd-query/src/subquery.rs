//! Subqueries: the ones that are the same for every row, and the ones that
//! read the row of the query that names them.
//!
//! A subquery in an expression is not a row of the outer query; it is a value
//! that is computed for the row that the expression is evaluated for. When it
//! reads only its own collections, that value is the same for every row: the
//! analyzer keeps the subquery as a plan inside the expression, and
//! [`resolve`] runs that plan once, before the outer plan runs, and replaces
//! the expression with the value it produced. The pass is deliberately a
//! rewrite rather than an operator: after it, `in (subquery)` is a set of
//! keys, `exists` is a boolean, and a value subquery is a literal. That fast
//! path is what every subquery without a reference to an enclosing row takes,
//! and it costs one run of the subquery plan for the whole statement.
//!
//! A subquery that reads a column of a row of an enclosing query is a
//! different thing: its value changes with the row. The analyzer resolves the
//! name to an [`Expr::OuterColumn`](crate::expr::Expr::OuterColumn) that names
//! the row it reads and the position in it, marks the subquery as correlated,
//! and leaves the plan where it is. [`Engine`] then runs that plan for the row
//! being computed, with the rows of the enclosing queries that
//! [`Context::outer`](crate::expr::Context::outer) carries, and remembers what
//! it computed for a row, so that a predicate which is checked twice, or a row
//! that repeats, does not read the same rows again.
//!
//! Nothing here guesses. A correlated subquery is either evaluated for its row
//! or refused: it is refused while a statement writes, because the rows that
//! it reads can change while the statement changes them, and the answer would
//! then depend on the order of the writes.

use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::fs::{File, OpenOptions};
use std::io::{BufReader, Read, Write};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use spyd_core::SpydResult;
use spyd_core::error::QueryError;
use spyd_core::types::datum::Value;

use crate::analyzer::{Delete, Insert, Merge, RowSource, Update};
use crate::collation::Collation;
use crate::exec::{Runtime, open};
use crate::expr::{Expr, Subqueries};
use crate::plan::{Access, FrameEdge, KeyRange, Plan};
use crate::types::{group_key, group_key_with};

/// The most rows that one subquery may produce before it is refused.
///
/// A set subquery is materialised, so its size is memory. The bound is the
/// same order as the result limit of a statement; a query that needs more
/// asks for it explicitly with a statement of its own.
pub const MAX_SUBQUERY_ROWS: usize = 1_000_000;

/// The most rows of an enclosing query whose subquery results are remembered.
/// Past it, the cache starts over: it holds values that can be computed again.
const MAX_CACHE_ENTRIES: usize = 4096;

/// The most memory that the remembered values may hold.
const MAX_CACHE_BYTES: usize = 8 * 1024 * 1024;

static SUBQUERY_SPILL_SEQUENCE: AtomicU64 = AtomicU64::new(0);

thread_local! {
    /// The enclosing rows of the subquery currently running on this thread.
    /// Nested subqueries can be opened by a different subquery engine than the
    /// parent that reached them, so the engine-local stack is not enough.
    static ACTIVE_OUTER: RefCell<Vec<Vec<Value>>> = const { RefCell::new(Vec::new()) };
}

/// A set of subquery keys that did not fit in the query memory budget.
///
/// Keys are split into hash buckets on disk, so checking one operand reads
/// one small bucket instead of holding every value in memory.
pub struct SpilledSet {
    directory: PathBuf,
    buckets: [bool; 64],
}

impl std::fmt::Debug for SpilledSet {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("SpilledSet").finish_non_exhaustive()
    }
}

impl SpilledSet {
    fn new() -> SpydResult<SpilledSet> {
        let sequence = SUBQUERY_SPILL_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let stamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|elapsed| elapsed.as_nanos())
            .unwrap_or(0);
        let directory = std::env::temp_dir().join(format!(
            "spyddb-subquery-spill-{}-{stamp}-{sequence}",
            std::process::id()
        ));
        spyd_storage::security::create_private_directory(&directory)?;
        Ok(SpilledSet {
            directory,
            buckets: [false; 64],
        })
    }

    fn insert(&mut self, key: &[u8]) -> SpydResult<()> {
        let bucket = crate::partition::partition_of(key, 64) as usize;
        self.buckets[bucket] = true;
        let path = self.directory.join(format!("bucket-{bucket}"));
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .map_err(spyd_core::SpydError::Io)?;
        file.write_all(&(key.len() as u32).to_le_bytes())
            .and_then(|()| file.write_all(key))
            .map_err(spyd_core::SpydError::Io)
    }

    pub(crate) fn contains(&self, key: &[u8]) -> SpydResult<bool> {
        let bucket = crate::partition::partition_of(key, 64) as usize;
        if !self.buckets[bucket] {
            return Ok(false);
        }
        let path = self.directory.join(format!("bucket-{bucket}"));
        let file = File::open(path).map_err(spyd_core::SpydError::Io)?;
        let mut reader = BufReader::new(file);
        loop {
            let mut length = [0u8; 4];
            match reader.read_exact(&mut length) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => {
                    return Ok(false);
                }
                Err(error) => return Err(spyd_core::SpydError::Io(error)),
            }
            let length = u32::from_le_bytes(length) as usize;
            let mut candidate = vec![0u8; length];
            reader
                .read_exact(&mut candidate)
                .map_err(spyd_core::SpydError::Io)?;
            if candidate == key {
                return Ok(true);
            }
        }
    }
}

impl Drop for SpilledSet {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

/// Resolve every subquery in `plan` against `runtime`.
///
/// A subquery that reads a row of an enclosing query is left in place: it is
/// computed for its row by [`Engine`], which the runtime of a statement
/// carries.
pub(crate) fn resolve(plan: Plan, runtime: &Runtime<'_>) -> SpydResult<Plan> {
    resolve_plan(plan, runtime)
}

fn resolve_plan(plan: Plan, runtime: &Runtime<'_>) -> SpydResult<Plan> {
    Ok(match plan {
        Plan::LockRows { input, targets } => Plan::LockRows {
            input: Box::new(resolve_plan(*input, runtime)?),
            targets,
        },
        // An external table holds no expression, so no subquery can be in it.
        Plan::External { columns, table } => Plan::External { columns, table },
        Plan::TableFunction {
            name,
            columns,
            mut arguments,
            body,
        } => {
            for arg in &mut arguments {
                resolve_expr(arg, runtime)?;
            }
            Plan::TableFunction {
                name,
                columns,
                arguments,
                body,
            }
        }
        Plan::Scan(mut scan) => {
            if let Some(filter) = &mut scan.filter {
                resolve_expr(filter, runtime)?;
            }
            match &mut scan.access {
                Access::Full => {}
                Access::Primary(range) => resolve_range(range, runtime)?,
                Access::Index { range, .. } => resolve_range(range, runtime)?,
                Access::Ordered { range, wanted, .. } => {
                    resolve_range(range, runtime)?;
                    resolve_expr(wanted, runtime)?;
                }
                Access::FullText { query, extra, .. } => {
                    resolve_expr(query, runtime)?;
                    if let Some(extra) = extra {
                        resolve_expr(extra, runtime)?;
                    }
                }
                Access::MultiFullText { fields, query, .. } => {
                    resolve_expr(query, runtime)?;
                    for field in fields {
                        resolve_expr(&mut field.boost, runtime)?;
                    }
                }
                Access::Vector { query, k, .. } => {
                    resolve_expr(query, runtime)?;
                    resolve_expr(k, runtime)?;
                }
                Access::Intersect { accesses } => {
                    for access in accesses {
                        match access {
                            Access::FullText { query, extra, .. } => {
                                resolve_expr(query, runtime)?;
                                if let Some(extra) = extra {
                                    resolve_expr(extra, runtime)?;
                                }
                            }
                            Access::MultiFullText { fields, query, .. } => {
                                resolve_expr(query, runtime)?;
                                for field in fields {
                                    resolve_expr(&mut field.boost, runtime)?;
                                }
                            }
                            Access::Vector { query, k, .. } => {
                                resolve_expr(query, runtime)?;
                                resolve_expr(k, runtime)?;
                            }
                            Access::Geo { query, .. } => match query {
                                crate::plan::GeoQuery::Within {
                                    lat_min,
                                    lng_min,
                                    lat_max,
                                    lng_max,
                                } => {
                                    resolve_expr(lat_min, runtime)?;
                                    resolve_expr(lng_min, runtime)?;
                                    resolve_expr(lat_max, runtime)?;
                                    resolve_expr(lng_max, runtime)?;
                                }
                                crate::plan::GeoQuery::Radius { lat, lng, metres } => {
                                    resolve_expr(lat, runtime)?;
                                    resolve_expr(lng, runtime)?;
                                    resolve_expr(metres, runtime)?;
                                }
                                crate::plan::GeoQuery::Near { lat, lng, k } => {
                                    resolve_expr(lat, runtime)?;
                                    resolve_expr(lng, runtime)?;
                                    resolve_expr(k, runtime)?;
                                }
                                crate::plan::GeoQuery::Contains { lat, lng } => {
                                    resolve_expr(lat, runtime)?;
                                    resolve_expr(lng, runtime)?;
                                }
                            },
                            _ => {}
                        }
                    }
                }
                Access::Geo { query, .. } => match query {
                    crate::plan::GeoQuery::Within {
                        lat_min,
                        lng_min,
                        lat_max,
                        lng_max,
                    } => {
                        for expression in [lat_min, lng_min, lat_max, lng_max] {
                            resolve_expr(expression, runtime)?;
                        }
                    }
                    crate::plan::GeoQuery::Radius { lat, lng, metres }
                    | crate::plan::GeoQuery::Near {
                        lat,
                        lng,
                        k: metres,
                    } => {
                        for expression in [lat, lng, metres] {
                            resolve_expr(expression, runtime)?;
                        }
                    }
                    crate::plan::GeoQuery::Contains { lat, lng } => {
                        resolve_expr(lat, runtime)?;
                        resolve_expr(lng, runtime)?;
                    }
                },
            }
            Plan::Scan(scan)
        }
        Plan::Values { .. } => plan,
        Plan::Filter {
            input,
            mut condition,
        } => {
            resolve_expr(&mut condition, runtime)?;
            Plan::Filter {
                input: Box::new(resolve_plan(*input, runtime)?),
                condition,
            }
        }
        Plan::Project {
            input,
            mut expressions,
            columns,
        } => {
            for expression in &mut expressions {
                resolve_expr(expression, runtime)?;
            }
            Plan::Project {
                input: Box::new(resolve_plan(*input, runtime)?),
                expressions,
                columns,
            }
        }
        Plan::Sort {
            input,
            mut keys,
            mut limit,
        } => {
            for key in &mut keys {
                resolve_expr(&mut key.expr, runtime)?;
            }
            if let Some(limit) = &mut limit {
                resolve_expr(limit, runtime)?;
            }
            Plan::Sort {
                input: Box::new(resolve_plan(*input, runtime)?),
                keys,
                limit,
            }
        }
        Plan::Limit {
            input,
            mut skip,
            mut take,
        } => {
            if let Some(skip) = &mut skip {
                resolve_expr(skip, runtime)?;
            }
            if let Some(take) = &mut take {
                resolve_expr(take, runtime)?;
            }
            Plan::Limit {
                input: Box::new(resolve_plan(*input, runtime)?),
                skip,
                take,
            }
        }
        Plan::Distinct { input } => Plan::Distinct {
            input: Box::new(resolve_plan(*input, runtime)?),
        },
        Plan::Count { input, column } => Plan::Count {
            input: Box::new(resolve_plan(*input, runtime)?),
            column,
        },
        Plan::Aggregate {
            input,
            mut group,
            sets,
            mut aggregates,
            columns,
        } => {
            for expression in &mut group {
                resolve_expr(expression, runtime)?;
            }
            for aggregate in &mut aggregates {
                if let Some(argument) = &mut aggregate.argument {
                    resolve_expr(argument, runtime)?;
                }
            }
            Plan::Aggregate {
                input: Box::new(resolve_plan(*input, runtime)?),
                group,
                sets,
                aggregates,
                columns,
            }
        }
        Plan::Walk {
            input,
            edges,
            from,
            to,
            weight,
            direction,
            mut start,
            mut hops,
            graph_index,
            columns,
        } => {
            if let Some(expr) = &mut start {
                resolve_expr(expr, runtime)?;
            }
            resolve_expr(&mut hops, runtime)?;
            Plan::Walk {
                input: Box::new(resolve(*input, runtime)?),
                edges: Box::new(resolve(*edges, runtime)?),
                from,
                to,
                weight,
                direction,
                start,
                hops,
                graph_index,
                columns,
            }
        }
        Plan::GraphAlgo {
            input,
            edges,
            from,
            to,
            mut algo,
            graph_index,
            columns,
        } => {
            let mut err: Option<spyd_core::SpydError> = None;
            algo.visit_exprs_mut(&mut |expr| {
                if err.is_none()
                    && let Err(e) = resolve_expr(expr, runtime)
                {
                    err = Some(e);
                }
            });
            if let Some(e) = err {
                return Err(e);
            }
            Plan::GraphAlgo {
                input: Box::new(resolve(*input, runtime)?),
                edges: Box::new(resolve(*edges, runtime)?),
                from,
                to,
                algo,
                graph_index,
                columns,
            }
        }
        Plan::Unnest {
            input,
            mut expression,
            column,
            columns,
        } => {
            resolve_expr(&mut expression, runtime)?;
            Plan::Unnest {
                input: Box::new(resolve_plan(*input, runtime)?),
                expression,
                column,
                columns,
            }
        }
        Plan::Window {
            input,
            mut functions,
            columns,
        } => {
            for function in &mut functions {
                for expression in &mut function.arguments {
                    resolve_expr(expression, runtime)?;
                }
                for expression in &mut function.partition {
                    resolve_expr(expression, runtime)?;
                }
                for key in &mut function.order {
                    resolve_expr(&mut key.expr, runtime)?;
                }
                resolve_frame(&mut function.frame, runtime)?;
            }
            Plan::Window {
                input: Box::new(resolve_plan(*input, runtime)?),
                functions,
                columns,
            }
        }
        Plan::Join {
            left,
            right,
            kind,
            mut condition,
            mut equal,
            columns,
        } => {
            if let Some(condition) = &mut condition {
                resolve_expr(condition, runtime)?;
            }
            for (a, b, _) in &mut equal {
                resolve_expr(a, runtime)?;
                resolve_expr(b, runtime)?;
            }
            Plan::Join {
                left: Box::new(resolve_plan(*left, runtime)?),
                right: Box::new(resolve_plan(*right, runtime)?),
                kind,
                condition,
                equal,
                columns,
            }
        }
        Plan::SetOperation {
            left,
            right,
            operator,
        } => Plan::SetOperation {
            left: Box::new(resolve_plan(*left, runtime)?),
            right: Box::new(resolve_plan(*right, runtime)?),
            operator,
        },
        Plan::WorkingTable { .. } => plan,
        Plan::Recursive {
            name,
            working,
            base,
            step,
            distinct,
            columns,
        } => Plan::Recursive {
            name,
            working,
            base: Box::new(resolve_plan(*base, runtime)?),
            step: Box::new(resolve_plan(*step, runtime)?),
            distinct,
            columns,
        },
    })
}

fn resolve_range(range: &mut KeyRange, runtime: &Runtime<'_>) -> SpydResult<()> {
    for expression in &mut range.equal {
        resolve_expr(expression, runtime)?;
    }
    if let Some((expression, _)) = &mut range.low {
        resolve_expr(expression, runtime)?;
    }
    if let Some((expression, _)) = &mut range.high {
        resolve_expr(expression, runtime)?;
    }
    Ok(())
}

fn resolve_frame(frame: &mut crate::plan::Frame, runtime: &Runtime<'_>) -> SpydResult<()> {
    for edge in [&mut frame.start, &mut frame.end] {
        match edge {
            FrameEdge::Preceding(offset) | FrameEdge::Following(offset) => {
                resolve_expr(offset, runtime)?;
            }
            FrameEdge::UnboundedPreceding
            | FrameEdge::CurrentRow
            | FrameEdge::UnboundedFollowing => {}
        }
    }
    Ok(())
}

fn resolve_expr(expr: &mut Expr, runtime: &Runtime<'_>) -> SpydResult<()> {
    // Take the expression out so that a subquery can consume its plan and
    // replace itself without borrowing the slot that holds it.
    let original = std::mem::replace(expr, Expr::Literal(Value::Null));
    match original {
        Expr::InSubquery {
            mut operand,
            set,
            negated,
            id,
            correlated,
            collation,
        } => {
            resolve_expr(&mut operand, runtime)?;
            if correlated {
                // The set changes with the row of the query that names it, so
                // it stays a plan and is run for that row.
                *expr = Expr::InSubquery {
                    operand,
                    set,
                    negated,
                    id,
                    correlated,
                    collation,
                };
                return Ok(());
            }
            let plan = resolve_plan((*set).optimize(), runtime)?;
            let mut operator = open(&plan, runtime)?;
            let mut values: HashSet<Vec<u8>> = HashSet::new();
            let mut spilled: Option<SpilledSet> = None;
            let mut has_null = false;
            let mut read = 0usize;
            while let Some(row) = operator.next()? {
                runtime.budget.check_deadline()?;
                read += 1;
                if read > MAX_SUBQUERY_ROWS {
                    return Err(QueryError::ResourceBudgetExceeded(format!(
                        "a subquery of `in` reads more than {MAX_SUBQUERY_ROWS} rows for one row of \
                         the query that names it; narrow it with `where`, or ask for its values \
                         with a statement of its own"
                    ))
                    .into());
                }
                let [value] = row.as_slice() else {
                    return Err(QueryError::TypeError(
                        "a subquery of `in` has more than one field".to_owned(),
                    )
                    .into());
                };
                if value.is_null() {
                    has_null = true;
                    continue;
                }
                let mut key = Vec::new();
                group_key_with(&mut key, value, collation);
                if let Some(keys) = &mut spilled {
                    keys.insert(&key)?;
                    continue;
                }
                let cost = key.len() + 48;
                if runtime.budget.used().saturating_add(cost) > runtime.budget.limit() {
                    let mut keys = SpilledSet::new()?;
                    for value in values.drain() {
                        runtime.budget.give_back(value.len() + 48);
                        keys.insert(&value)?;
                    }
                    keys.insert(&key)?;
                    spilled = Some(keys);
                } else {
                    runtime.budget.take(cost)?;
                    values.insert(key);
                }
            }
            *expr = match spilled {
                Some(keys) => Expr::InSpilled {
                    operand,
                    keys: Arc::new(keys),
                    has_null,
                    negated,
                    collation,
                },
                None => Expr::InValues {
                    operand,
                    values: Arc::new(values),
                    has_null,
                    negated,
                    collation,
                },
            };
        }
        Expr::Exists {
            plan,
            id,
            correlated,
        } => {
            if correlated {
                *expr = Expr::Exists {
                    plan,
                    id,
                    correlated,
                };
                return Ok(());
            }
            let plan = resolve_plan((*plan).optimize(), runtime)?;
            let mut operator = open(&plan, runtime)?;
            let exists = operator.next()?.is_some();
            *expr = Expr::Literal(Value::Bool(exists));
        }
        Expr::Scalar {
            plan,
            id,
            correlated,
        } => {
            if correlated {
                *expr = Expr::Scalar {
                    plan,
                    id,
                    correlated,
                };
                return Ok(());
            }
            let plan = resolve_plan((*plan).optimize(), runtime)?;
            let mut operator = open(&plan, runtime)?;
            let first = operator.next()?;
            if operator.next()?.is_some() {
                return Err(QueryError::TypeError(
                    "a value subquery returned more than one row".to_owned(),
                )
                .into());
            }
            let value = match first {
                Some(row) => {
                    let [value] = row.as_slice() else {
                        return Err(QueryError::TypeError(
                            "a value subquery has more than one field".to_owned(),
                        )
                        .into());
                    };
                    value.clone()
                }
                None => Value::Null,
            };
            *expr = Expr::Literal(value);
        }
        other => {
            *expr = other;
            for child in expr.children_mut() {
                resolve_expr(child, runtime)?;
            }
        }
    }
    Ok(())
}

/// Resolve the subqueries of an insert, before it computes a row.
pub(crate) fn resolve_insert(insert: &mut Insert, runtime: &Runtime<'_>) -> SpydResult<()> {
    for source in &mut insert.rows {
        if let RowSource::Fields(values) = source {
            for expression in values.iter_mut().flatten() {
                resolve_expr(expression, runtime)?;
            }
        }
    }
    if let Some(returning) = &mut insert.returning {
        for expression in &mut returning.expressions {
            resolve_expr(expression, runtime)?;
        }
    }
    Ok(())
}

/// Resolve the subqueries of an update.
pub(crate) fn resolve_update(update: &mut Update, runtime: &Runtime<'_>) -> SpydResult<()> {
    update.target = resolve_plan(update.target.clone(), runtime)?;
    for (_, expression) in &mut update.assignments {
        resolve_expr(expression, runtime)?;
    }
    if let Some(returning) = &mut update.returning {
        for expression in &mut returning.expressions {
            resolve_expr(expression, runtime)?;
        }
    }
    Ok(())
}

/// Resolve the subqueries of a delete.
pub(crate) fn resolve_delete(delete: &mut Delete, runtime: &Runtime<'_>) -> SpydResult<()> {
    delete.target = resolve_plan(delete.target.clone(), runtime)?;
    if let Some(returning) = &mut delete.returning {
        for expression in &mut returning.expressions {
            resolve_expr(expression, runtime)?;
        }
    }
    Ok(())
}

/// Resolve the subqueries of a merge: the rows of the source, the condition
/// that matches them, the values that it assigns, and the row that it inserts.
pub(crate) fn resolve_merge(merge: &mut Merge, runtime: &Runtime<'_>) -> SpydResult<()> {
    merge.target = resolve_plan(merge.target.clone(), runtime)?;
    merge.source = resolve_plan(merge.source.clone(), runtime)?;
    resolve_expr(&mut merge.condition, runtime)?;
    for (_, expression) in &mut merge.assignments {
        resolve_expr(expression, runtime)?;
    }
    for expression in merge.insert.iter_mut().flatten().flatten() {
        resolve_expr(expression, runtime)?;
    }
    if let Some(returning) = &mut merge.returning {
        for expression in &mut returning.expressions {
            resolve_expr(expression, runtime)?;
        }
    }
    Ok(())
}

// --------------------------------------------------------- correlated plans

/// Runs the subqueries that read a row of an enclosing query.
///
/// One engine serves one statement. It holds the runtime of the statement
/// with the rows of the enclosing queries left out, and hands every
/// evaluation a runtime that carries them, so that the operators of a
/// correlated plan read a row of an enclosing query exactly as they read a
/// column of their own.
pub(crate) struct Engine<'a> {
    base: Runtime<'a>,
    /// The plan of every correlated subquery, with its own uncorrelated
    /// subqueries resolved and its access paths chosen. Neither depends on
    /// the row that is read, so the plan is resolved once.
    plans: RefCell<HashMap<(u32, usize), Arc<Plan>>>,
    /// The values computed for a row of an enclosing query.
    cache: RefCell<Cache>,
    /// The rows that enclose the subquery currently being evaluated. A nested
    /// subquery must see the whole chain, even when the runtime that reaches
    /// it was created for the parent subquery rather than for the statement.
    active: RefCell<Vec<Vec<Value>>>,
}

/// What a correlated subquery produced for one row of an enclosing query.
#[derive(Clone)]
enum Entry {
    Exists(bool),
    Value(Value),
    /// The answer to `operand in (<subquery>)`, whose operand comes from the
    /// same row.
    Member(Value),
}

#[derive(Default)]
struct Cache {
    entries: HashMap<Vec<u8>, (Entry, usize)>,
    bytes: usize,
}

impl<'a> Engine<'a> {
    /// An engine for a statement that runs on `base`.
    pub(crate) fn new(base: Runtime<'a>) -> Engine<'a> {
        Engine {
            base,
            plans: RefCell::new(HashMap::new()),
            cache: RefCell::new(Cache::default()),
            active: RefCell::new(Vec::new()),
        }
    }

    /// The runtime of the statement: no row encloses it, and its subqueries
    /// are the ones this engine runs.
    pub(crate) fn statement_runtime(&self) -> Runtime<'_> {
        self.base.with_outer(&[], self)
    }

    /// The runtime and the resolved plan of the subquery `id`, for a plan that
    /// reads the rows of `stack`.
    fn prepare<'s>(
        &'s self,
        id: u32,
        plan: &Plan,
        stack: &'s [&'s [Value]],
    ) -> SpydResult<(Runtime<'s>, Arc<Plan>)> {
        let runtime = self.base.with_outer(stack, self);
        let resolved = self.resolved(id, plan, &runtime)?;
        Ok((runtime, resolved))
    }

    fn resolved(&self, id: u32, plan: &Plan, runtime: &Runtime<'_>) -> SpydResult<Arc<Plan>> {
        // An analyzed nested subquery can carry the same numeric id as its
        // parent. The plan address is part of the identity, so one plan can
        // never be served for the other.
        let key = (id, plan as *const Plan as usize);
        if let Some(resolved) = self.plans.borrow().get(&key) {
            return Ok(Arc::clone(resolved));
        }
        let resolved = Arc::new(resolve(plan.clone(), runtime)?.optimize());
        self.plans.borrow_mut().insert(key, Arc::clone(&resolved));
        Ok(resolved)
    }

    /// The enclosing rows for one subquery evaluation.
    ///
    /// The active stack is authoritative while a parent subquery is running;
    /// it includes the parent row that the runtime passed to the nested
    /// expression may have dropped. Outside such a run, the context's outer
    /// rows are the only enclosing rows.
    fn stack_values(&self, outer: &[&[Value]], row: &[Value]) -> Vec<Vec<Value>> {
        let active = self.active.borrow();
        let inherited = ACTIVE_OUTER.with(|stack| stack.borrow().clone());
        let mut stack = if !active.is_empty() {
            active.clone()
        } else if !inherited.is_empty() {
            inherited
        } else {
            outer.iter().map(|row| row.to_vec()).collect()
        };
        stack.push(row.to_vec());
        stack
    }

    fn enter_stack(&self, values: &[Vec<Value>]) -> (Vec<Vec<Value>>, Vec<Vec<Value>>) {
        let previous = self.active.replace(values.to_vec());
        let inherited = ACTIVE_OUTER.with(|stack| stack.replace(values.to_vec()));
        (previous, inherited)
    }

    fn leave_stack(&self, previous: (Vec<Vec<Value>>, Vec<Vec<Value>>)) {
        *self.active.borrow_mut() = previous.0;
        ACTIVE_OUTER.with(|stack| *stack.borrow_mut() = previous.1);
    }

    fn recall(&self, key: &[u8]) -> Option<Entry> {
        let cache = self.cache.borrow();
        cache.entries.get(key).map(|(entry, _)| entry.clone())
    }

    /// Remember what a row produced, when the cache has room for it.
    fn remember(&self, key: Vec<u8>, entry: Entry) {
        if self.base.budget.check_deadline().is_err() {
            return;
        }
        let bytes = key.len() + std::mem::size_of::<Entry>() + 8;
        let mut cache = self.cache.borrow_mut();
        if cache.entries.len() >= MAX_CACHE_ENTRIES
            || cache.bytes.saturating_add(bytes) > MAX_CACHE_BYTES
        {
            // The cache only holds answers that can be computed again; when
            // it is full it starts over rather than hold them all.
            self.base.budget.give_back(cache.bytes);
            cache.entries.clear();
            cache.bytes = 0;
        }
        if self.base.budget.take(bytes).is_err() {
            return;
        }
        cache.bytes += bytes;
        if let Some((_, previous)) = cache.entries.insert(key, (entry, bytes)) {
            cache.bytes -= previous;
        }
    }
}

impl Drop for Engine<'_> {
    fn drop(&mut self) {
        let bytes = self.cache.borrow().bytes;
        self.base.budget.give_back(bytes);
    }
}

/// The key of the values of a row, for remembering what the row produced.
fn row_key(row: &[Value]) -> Vec<u8> {
    let mut key = Vec::new();
    for value in row {
        group_key(&mut key, value);
    }
    key
}

/// The key of a subquery result: the subquery, and the values that it read.
fn cache_key(id: u32, parts: &[&[u8]]) -> Vec<u8> {
    let mut key = Vec::with_capacity(16 + parts.iter().map(|part| part.len() + 8).sum::<usize>());
    key.extend_from_slice(&id.to_le_bytes());
    for part in parts {
        key.extend_from_slice(&(part.len() as u64).to_le_bytes());
        key.extend_from_slice(part);
    }
    key
}

impl Subqueries for Engine<'_> {
    fn exists(&self, id: u32, plan: &Plan, outer: &[&[Value]], row: &[Value]) -> SpydResult<bool> {
        let key = cache_key(id, &[&row_key(row)]);
        if let Some(Entry::Exists(value)) = self.recall(&key) {
            return Ok(value);
        }
        let values = self.stack_values(outer, row);
        let stack: Vec<&[Value]> = values.iter().map(Vec::as_slice).collect();
        let previous = self.enter_stack(&values);
        let result = (|| -> SpydResult<bool> {
            let (runtime, resolved) = self.prepare(id, plan, &stack)?;
            let mut operator = open(&resolved, &runtime)?;
            // One row is the whole answer, so the plan stops as soon as it
            // has one and never reads the rest.
            Ok(operator.next()?.is_some())
        })();
        self.leave_stack(previous);
        let exists = result?;
        self.remember(key, Entry::Exists(exists));
        Ok(exists)
    }

    fn value(&self, id: u32, plan: &Plan, outer: &[&[Value]], row: &[Value]) -> SpydResult<Value> {
        let key = cache_key(id, &[&row_key(row)]);
        if let Some(Entry::Value(value)) = self.recall(&key) {
            return Ok(value);
        }
        let values = self.stack_values(outer, row);
        let stack: Vec<&[Value]> = values.iter().map(Vec::as_slice).collect();
        let previous = self.enter_stack(&values);
        let result = (|| -> SpydResult<Value> {
            let (runtime, resolved) = self.prepare(id, plan, &stack)?;
            let mut operator = open(&resolved, &runtime)?;
            let first = operator.next()?;
            if operator.next()?.is_some() {
                return Err(QueryError::TypeError(
                    "a value subquery returned more than one row".to_owned(),
                )
                .into());
            }
            match first {
                Some(row) => {
                    let [value] = row.as_slice() else {
                        return Err(QueryError::TypeError(
                            "a value subquery has more than one field".to_owned(),
                        )
                        .into());
                    };
                    Ok(value.clone())
                }
                None => Ok(Value::Null),
            }
        })();
        self.leave_stack(previous);
        let value = result?;
        self.remember(key, Entry::Value(value.clone()));
        Ok(value)
    }

    fn membership(
        &self,
        id: u32,
        plan: &Plan,
        outer: &[&[Value]],
        row: &[Value],
        operand: &Value,
        negated: bool,
        collation: Collation,
    ) -> SpydResult<Value> {
        let mut operand_key = Vec::new();
        group_key_with(&mut operand_key, operand, collation);
        let key = cache_key(id, &[&row_key(row), &operand_key]);
        if let Some(Entry::Member(value)) = self.recall(&key) {
            return Ok(value);
        }
        let answer = if operand.is_null() {
            // `in` compares the operand with every value, and a comparison
            // with a null is unknown, so the answer is unknown without
            // reading the subquery at all.
            Value::Null
        } else {
            let values = self.stack_values(outer, row);
            let stack: Vec<&[Value]> = values.iter().map(Vec::as_slice).collect();
            let previous = self.enter_stack(&values);
            let result = (|| -> SpydResult<Value> {
                let (runtime, resolved) = self.prepare(id, plan, &stack)?;
                let mut operator = open(&resolved, &runtime)?;
                let mut found = false;
                let mut unknown = false;
                let mut read = 0usize;
                while let Some(row) = operator.next()? {
                    runtime.budget.check_deadline()?;
                    read += 1;
                    if read > MAX_SUBQUERY_ROWS {
                        return Err(QueryError::ResourceBudgetExceeded(format!(
                            "a subquery of `in` reads more than {MAX_SUBQUERY_ROWS} rows for one \
                             row of the query that names it; narrow it with `where`, or ask for \
                             its values with a statement of its own"
                        ))
                        .into());
                    }
                    let [value] = row.as_slice() else {
                        return Err(QueryError::TypeError(
                            "a subquery of `in` has more than one field".to_owned(),
                        )
                        .into());
                    };
                    if value.is_null() {
                        unknown = true;
                        continue;
                    }
                    let mut candidate = Vec::new();
                    group_key_with(&mut candidate, value, collation);
                    if candidate == operand_key {
                        // The operand is one of the values, so the rest of
                        // the subquery cannot change the answer.
                        found = true;
                        break;
                    }
                }
                Ok(if found {
                    Value::Bool(!negated)
                } else if unknown {
                    Value::Null
                } else {
                    Value::Bool(negated)
                })
            })();
            self.leave_stack(previous);
            result?
        };
        self.remember(key, Entry::Member(answer.clone()));
        Ok(answer)
    }
}
