//! Execution support for Phase 3 user-defined functions, table-valued functions,
//! custom user-defined aggregates, and WebAssembly 1.0 scalar UDFs.

use std::cell::Cell;
use std::collections::HashMap;
use std::sync::Arc;

use spyd_core::error::QueryError;
use spyd_core::types::datum::{DataType, Value};
use spyd_core::{SpydError, SpydResult};

use crate::analyzer::{AnalyzedExpr, AnalyzedProcStmt, AnalyzedProcedureBlock, Parameters};
use crate::catalog::{ProcedureParameter, StoredColumn};
use crate::exec::{Row, Runtime, collect};
use crate::expr::{Context, Expr};
use crate::plan::{Column, Plan};
use crate::procedure_exec::{MAX_PROCEDURE_ITERATIONS, cursor_row_to_value};
use crate::types::{coerce, compare_with};

/// Maximum nested/recursive scalar UDF execution depth per thread.
pub const MAX_SCALAR_UDF_DEPTH: usize = 64;

thread_local! {
    static SCALAR_UDF_DEPTH: Cell<usize> = const { Cell::new(0) };
}

struct ScalarDepthGuard;

impl ScalarDepthGuard {
    fn enter() -> SpydResult<Self> {
        let depth = SCALAR_UDF_DEPTH.with(|cell| cell.get());
        if depth >= MAX_SCALAR_UDF_DEPTH {
            return Err(QueryError::ResourceBudgetExceeded(format!(
                "maximum scalar function recursion depth ({MAX_SCALAR_UDF_DEPTH}) exceeded"
            ))
            .into());
        }
        SCALAR_UDF_DEPTH.with(|cell| cell.set(depth + 1));
        Ok(Self)
    }
}

impl Drop for ScalarDepthGuard {
    fn drop(&mut self) {
        SCALAR_UDF_DEPTH.with(|cell| {
            let cur = cell.get();
            cell.set(cur.saturating_sub(1));
        });
    }
}

/// Compiled execution form of a parameterized/procedural/WASM scalar UDF.
#[derive(Debug, Clone)]
pub enum UserScalarBody {
    /// Single-expression scalar function (`$param` / `$1` read `context.parameters`).
    Expr {
        expr: Box<Expr>,
        param_count: usize,
        return_type: DataType,
    },
    /// Pure procedural block ending with `return <expr>`.
    Block {
        block: AnalyzedProcedureBlock,
        parameters: Vec<ProcedureParameter>,
        return_type: DataType,
    },
    /// Deterministic pure-Rust WebAssembly 1.0 MVP module.
    Wasm {
        bytes: Arc<[u8]>,
        export: String,
        return_type: DataType,
    },
}

/// Compiled execution form of a table-valued function (TVF).
#[derive(Debug, Clone)]
pub enum TableFunctionBody {
    /// Single pipeline / SQL query returning typed columns.
    Query {
        plan: Box<Plan>,
        parameters: Parameters,
        declared_params: Vec<String>,
        columns: Vec<Column>,
    },
    /// Procedural block yielding rows via `RETURN NEXT` / `RETURN QUERY`.
    Block {
        block: AnalyzedProcedureBlock,
        parameters: Vec<ProcedureParameter>,
        columns: Vec<Column>,
    },
}

/// Compiled expressions backing a custom user-defined aggregate (`CREATE AGGREGATE`).
#[derive(Debug, Clone)]
pub struct CompiledUserAggregate {
    pub name: String,
    pub input_type: DataType,
    pub state_type: DataType,
    pub return_type: DataType,
    pub init: Expr,
    pub step: Expr,
    pub combine: Option<Expr>,
    pub finalize: Option<Expr>,
}

#[derive(Clone, Debug)]
struct TvfCursorState {
    columns: Vec<StoredColumn>,
    rows: Vec<Vec<Value>>,
    position: usize,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ControlFlow {
    Normal,
    Break,
    Continue,
    Return,
}

struct UdfFrame<'a> {
    now: i64,
    runtime: Option<&'a Runtime<'a>>,
    vars: HashMap<String, (DataType, Value)>,
    scope_order: Vec<String>,
    cursors: HashMap<String, TvfCursorState>,
    return_value: Option<Value>,
    table_columns: Option<&'a [Column]>,
    table_rows: Vec<Row>,
}

impl<'a> UdfFrame<'a> {
    fn new(
        parameters: &[ProcedureParameter],
        args: &[Value],
        scope_names: &[String],
        now: i64,
        runtime: Option<&'a Runtime<'a>>,
        table_columns: Option<&'a [Column]>,
    ) -> SpydResult<Self> {
        let mut vars = HashMap::with_capacity(scope_names.len());
        let mut scope_order = Vec::with_capacity(scope_names.len());
        for (idx, param) in parameters.iter().enumerate() {
            let raw = args.get(idx).cloned().unwrap_or(Value::Null);
            let val = coerce(&raw, &param.data_type)?;
            scope_order.push(param.name.clone());
            vars.insert(param.name.clone(), (param.data_type.clone(), val));
        }
        Ok(Self {
            now,
            runtime,
            vars,
            scope_order,
            cursors: HashMap::new(),
            return_value: None,
            table_columns,
            table_rows: Vec::new(),
        })
    }

    fn bind_parameters(&self, params: &Parameters) -> SpydResult<Vec<Value>> {
        if params.positional > 0 {
            let mut out = Vec::with_capacity(params.positional);
            for idx in 0..params.positional {
                let name = self.scope_order.get(idx).ok_or_else(|| {
                    SpydError::Internal(format!(
                        "function body names parameter `${}` out of bounds",
                        idx + 1
                    ))
                })?;
                let val = self
                    .vars
                    .get(name)
                    .map(|(_, v)| v.clone())
                    .unwrap_or(Value::Null);
                out.push(val);
            }
            Ok(out)
        } else {
            let mut out = Vec::with_capacity(params.named.len());
            for name in &params.named {
                let val = self
                    .vars
                    .get(name)
                    .map(|(_, v)| v.clone())
                    .ok_or_else(|| {
                        SpydError::Internal(format!(
                            "function body references undeclared variable `${name}`"
                        ))
                    })?;
                out.push(val);
            }
            Ok(out)
        }
    }

    fn eval_expr(&self, analyzed: &AnalyzedExpr) -> SpydResult<Value> {
        let param_values = self.bind_parameters(&analyzed.parameters)?;
        let context = Context::new(&param_values, self.now);
        analyzed.expr.eval(&[], &context)
    }

    fn check_deadline(&self) -> SpydResult<()> {
        if let Some(runtime) = self.runtime {
            runtime.budget.check_deadline()?;
        }
        Ok(())
    }

    fn run_read_plan(&self, plan: &Plan, parameters: &Parameters) -> SpydResult<(Vec<StoredColumn>, Vec<Row>)> {
        let runtime = self.runtime.ok_or_else(|| {
            QueryError::Execution("queries are not allowed inside scalar expression UDFs; use a table-valued function".to_owned())
        })?;
        let values = self.bind_parameters(parameters)?;
        let sub_runtime = runtime.with_parameters(&values);
        let resolved = crate::subquery::resolve(plan.clone(), &sub_runtime)?;
        let cols: Vec<StoredColumn> = resolved
            .columns()
            .iter()
            .map(|c| StoredColumn {
                name: c.name.clone(),
                data_type: c.ty.data_type(),
                collation: c.collation,
            })
            .collect();
        let rows = collect(&resolved, &sub_runtime, MAX_PROCEDURE_ITERATIONS as usize)?;
        Ok((cols, rows))
    }

    fn execute_stmts(&mut self, stmts: &[AnalyzedProcStmt]) -> SpydResult<ControlFlow> {
        for stmt in stmts {
            self.check_deadline()?;
            let flow = self.execute_stmt(stmt)?;
            if flow != ControlFlow::Normal {
                return Ok(flow);
            }
        }
        Ok(ControlFlow::Normal)
    }

    fn execute_stmt(&mut self, stmt: &AnalyzedProcStmt) -> SpydResult<ControlFlow> {
        match stmt {
            AnalyzedProcStmt::Let {
                name,
                data_type,
                expression,
            } => {
                let raw = self.eval_expr(expression)?;
                let val = coerce(&raw, data_type)?;
                if !self.vars.contains_key(name) {
                    self.scope_order.push(name.clone());
                }
                self.vars.insert(name.clone(), (data_type.clone(), val));
                Ok(ControlFlow::Normal)
            }
            AnalyzedProcStmt::Set {
                variable,
                data_type,
                expression,
            } => {
                let raw = self.eval_expr(expression)?;
                let val = coerce(&raw, data_type)?;
                self.vars.insert(variable.clone(), (data_type.clone(), val));
                Ok(ControlFlow::Normal)
            }
            AnalyzedProcStmt::If {
                branches,
                otherwise,
            } => {
                for (cond, body) in branches {
                    if truthy(&self.eval_expr(cond)?)? {
                        return self.execute_stmts(body);
                    }
                }
                if let Some(else_body) = otherwise {
                    return self.execute_stmts(else_body);
                }
                Ok(ControlFlow::Normal)
            }
            AnalyzedProcStmt::Case {
                subject,
                branches,
                otherwise,
            } => {
                match subject {
                    Some((subj_expr, collation)) => {
                        let subj_val = self.eval_expr(subj_expr)?;
                        for (when_expr, body) in branches {
                            let when_val = self.eval_expr(when_expr)?;
                            if !subj_val.is_null()
                                && !when_val.is_null()
                                && compare_with(*collation, &subj_val, &when_val)
                                    == Some(std::cmp::Ordering::Equal)
                            {
                                return self.execute_stmts(body);
                            }
                        }
                    }
                    None => {
                        for (cond, body) in branches {
                            if truthy(&self.eval_expr(cond)?)? {
                                return self.execute_stmts(body);
                            }
                        }
                    }
                }
                if let Some(else_body) = otherwise {
                    return self.execute_stmts(else_body);
                }
                Ok(ControlFlow::Normal)
            }
            AnalyzedProcStmt::While { condition, body } => {
                let mut iterations = 0u64;
                loop {
                    self.check_deadline()?;
                    if !truthy(&self.eval_expr(condition)?)? {
                        break;
                    }
                    iterations += 1;
                    if iterations > MAX_PROCEDURE_ITERATIONS {
                        return Err(QueryError::ResourceBudgetExceeded(format!(
                            "function `while` loop exceeded {MAX_PROCEDURE_ITERATIONS} iterations"
                        ))
                        .into());
                    }
                    match self.execute_stmts(body)? {
                        ControlFlow::Normal | ControlFlow::Continue => {}
                        ControlFlow::Break => break,
                        ControlFlow::Return => return Ok(ControlFlow::Return),
                    }
                }
                Ok(ControlFlow::Normal)
            }
            AnalyzedProcStmt::Repeat { count, body } => {
                let limit_val = self.eval_expr(count)?;
                let limit = crate::database::procedure_loop_count_value(&limit_val)?;
                if limit > MAX_PROCEDURE_ITERATIONS {
                    return Err(QueryError::ResourceBudgetExceeded(format!(
                        "function `repeat` count {limit} exceeds {MAX_PROCEDURE_ITERATIONS}"
                    ))
                    .into());
                }
                for _ in 0..limit {
                    self.check_deadline()?;
                    match self.execute_stmts(body)? {
                        ControlFlow::Normal | ControlFlow::Continue => {}
                        ControlFlow::Break => break,
                        ControlFlow::Return => return Ok(ControlFlow::Return),
                    }
                }
                Ok(ControlFlow::Normal)
            }
            AnalyzedProcStmt::Return { expression } => {
                if let Some(expr) = expression {
                    let val = coerce(&self.eval_expr(expr)?, &expr.ty)?;
                    self.return_value = Some(val);
                }
                Ok(ControlFlow::Return)
            }
            AnalyzedProcStmt::ReturnNext { expressions } => {
                let cols = self.table_columns.ok_or_else(|| {
                    QueryError::Execution("`RETURN NEXT` is only valid in a table-valued function".to_owned())
                })?;
                if expressions.len() != cols.len() {
                    return Err(QueryError::TypeError(format!(
                        "RETURN NEXT yielded {} column(s), expected {}",
                        expressions.len(),
                        cols.len()
                    ))
                    .into());
                }
                let mut row = Vec::with_capacity(cols.len());
                for (expr, col) in expressions.iter().zip(cols) {
                    let val = coerce(&self.eval_expr(expr)?, &col.ty.data_type())?;
                    row.push(val);
                }
                if self.table_rows.len() >= MAX_PROCEDURE_ITERATIONS as usize {
                    return Err(QueryError::ResourceBudgetExceeded(format!(
                        "table function yielded more than {MAX_PROCEDURE_ITERATIONS} rows"
                    ))
                    .into());
                }
                self.table_rows.push(row);
                Ok(ControlFlow::Normal)
            }
            AnalyzedProcStmt::ReturnQuery { plan, parameters } => {
                let expected = self.table_columns.ok_or_else(|| {
                    QueryError::Execution("`RETURN QUERY` is only valid in a table-valued function".to_owned())
                })?;
                let (got_cols, rows) = self.run_read_plan(plan, parameters)?;
                if got_cols.len() != expected.len() {
                    return Err(QueryError::TypeError(format!(
                        "RETURN QUERY returned {} column(s), expected {}",
                        got_cols.len(),
                        expected.len()
                    ))
                    .into());
                }
                for row in rows {
                    if self.table_rows.len() >= MAX_PROCEDURE_ITERATIONS as usize {
                        return Err(QueryError::ResourceBudgetExceeded(format!(
                            "table function yielded more than {MAX_PROCEDURE_ITERATIONS} rows"
                        ))
                        .into());
                    }
                    let mut coerced_row = Vec::with_capacity(expected.len());
                    for (val, col) in row.into_iter().zip(expected) {
                        coerced_row.push(coerce(&val, &col.ty.data_type())?);
                    }
                    self.table_rows.push(coerced_row);
                }
                Ok(ControlFlow::Normal)
            }
            AnalyzedProcStmt::SelectInto {
                variables,
                plan,
                parameters,
                strict,
            } => {
                let (_, rows) = self.run_read_plan(plan, parameters)?;
                if rows.is_empty() {
                    if *strict {
                        return Err(QueryError::Execution(
                            "SELECT INTO STRICT returned zero rows".to_owned(),
                        )
                        .into());
                    }
                    for (var_name, dt) in variables {
                        self.vars.insert(var_name.clone(), (dt.clone(), Value::Null));
                    }
                } else {
                    if *strict && rows.len() > 1 {
                        return Err(QueryError::Execution(format!(
                            "SELECT INTO STRICT returned {} rows; expected 1",
                            rows.len()
                        ))
                        .into());
                    }
                    for ((var_name, dt), val) in variables.iter().zip(&rows[0]) {
                        self.vars
                            .insert(var_name.clone(), (dt.clone(), coerce(val, dt)?));
                    }
                }
                Ok(ControlFlow::Normal)
            }
            AnalyzedProcStmt::ForQuery {
                variable,
                data_type,
                source,
                parameters,
                body,
            } => {
                let (cols, rows) = self.run_read_plan(source, parameters)?;
                if !self.vars.contains_key(variable) {
                    self.scope_order.push(variable.clone());
                }
                for row in rows {
                    self.check_deadline()?;
                    let row_val = cursor_row_to_value(&cols, &row);
                    self.vars
                        .insert(variable.clone(), (data_type.clone(), row_val));
                    match self.execute_stmts(body)? {
                        ControlFlow::Normal | ControlFlow::Continue => {}
                        ControlFlow::Break => break,
                        ControlFlow::Return => return Ok(ControlFlow::Return),
                    }
                }
                Ok(ControlFlow::Normal)
            }
            AnalyzedProcStmt::DeclareCursor {
                name,
                query,
                parameters,
            } => {
                let (cols, rows) = self.run_read_plan(query, parameters)?;
                self.cursors.insert(
                    name.clone(),
                    TvfCursorState {
                        columns: cols,
                        rows,
                        position: 0,
                    },
                );
                Ok(ControlFlow::Normal)
            }
            AnalyzedProcStmt::ForCursor {
                variable,
                cursor,
                body,
                ..
            } => {
                let state = self.cursors.get(cursor).cloned().ok_or_else(|| {
                    QueryError::Execution(format!("cursor `{cursor}` is not open"))
                })?;
                if !self.vars.contains_key(variable) {
                    self.scope_order.push(variable.clone());
                }
                let dt = if state.columns.len() == 1 {
                    state.columns[0].data_type.clone()
                } else {
                    DataType::Json
                };
                for idx in 0..state.rows.len() {
                    self.check_deadline()?;
                    if let Some(c) = self.cursors.get_mut(cursor) {
                        c.position = idx + 1;
                    }
                    let row_val = cursor_row_to_value(&state.columns, &state.rows[idx]);
                    self.vars.insert(variable.clone(), (dt.clone(), row_val));
                    match self.execute_stmts(body)? {
                        ControlFlow::Normal | ControlFlow::Continue => {}
                        ControlFlow::Break => break,
                        ControlFlow::Return => return Ok(ControlFlow::Return),
                    }
                }
                Ok(ControlFlow::Normal)
            }
            AnalyzedProcStmt::FetchCursor {
                cursor,
                variable,
                data_type,
                ..
            } => {
                let next_val = {
                    let state = self.cursors.get_mut(cursor).ok_or_else(|| {
                        QueryError::Execution(format!("cursor `{cursor}` is not open"))
                    })?;
                    if state.position < state.rows.len() {
                        let val = cursor_row_to_value(&state.columns, &state.rows[state.position]);
                        state.position += 1;
                        val
                    } else {
                        Value::Null
                    }
                };
                if !self.vars.contains_key(variable) {
                    self.scope_order.push(variable.clone());
                }
                self.vars
                    .insert(variable.clone(), (data_type.clone(), next_val));
                Ok(ControlFlow::Normal)
            }
            AnalyzedProcStmt::CloseCursor { cursor } => {
                self.cursors.remove(cursor);
                Ok(ControlFlow::Normal)
            }
            AnalyzedProcStmt::Raise { message } => {
                let msg = self.eval_expr(message)?;
                Err(QueryError::Execution(msg.to_string()).into())
            }
            AnalyzedProcStmt::Break => Ok(ControlFlow::Break),
            AnalyzedProcStmt::Continue => Ok(ControlFlow::Continue),
            AnalyzedProcStmt::Query { .. }
            | AnalyzedProcStmt::TryCatch { .. }
            | AnalyzedProcStmt::Savepoint(_)
            | AnalyzedProcStmt::RollbackToSavepoint(_)
            | AnalyzedProcStmt::ReleaseSavepoint(_)
            | AnalyzedProcStmt::Call { .. }
            | AnalyzedProcStmt::Transaction { .. } => Err(QueryError::Execution(
                "writes, savepoints, transactions, and nested CALL statements are not allowed inside functions"
                    .to_owned(),
            )
            .into()),
        }
    }
}

fn truthy(value: &Value) -> SpydResult<bool> {
    match value {
        Value::Bool(v) => Ok(*v),
        Value::Null => Ok(false),
        _ => Err(QueryError::TypeError(format!(
            "expected a boolean condition, found {}",
            crate::types::display(value)
        ))
        .into()),
    }
}

/// Evaluate a compiled scalar UDF (`Expr`, pure procedural `Block`, or `Wasm`).
pub(crate) fn eval_user_scalar(
    body: &UserScalarBody,
    args: &[Value],
    now: i64,
) -> SpydResult<Value> {
    let _guard = ScalarDepthGuard::enter()?;
    match body {
        UserScalarBody::Expr {
            expr,
            param_count,
            return_type,
        } => {
            let bound = &args[..(*param_count).min(args.len())];
            let context = Context::new(bound, now);
            let raw = expr.eval(&[], &context)?;
            coerce(&raw, return_type)
        }
        UserScalarBody::Block {
            block,
            parameters,
            return_type,
        } => {
            let mut frame = UdfFrame::new(parameters, args, &block.scope_names, now, None, None)?;
            frame.execute_stmts(&block.statements)?;
            let raw = frame.return_value.unwrap_or(Value::Null);
            coerce(&raw, return_type)
        }
        UserScalarBody::Wasm {
            bytes,
            export,
            return_type,
        } => crate::wasm_udf::invoke_wasm_scalar(bytes, export, args, return_type),
    }
}

/// Execute a compiled table-valued function (`Query` or procedural `Block`).
pub(crate) fn eval_table_function(
    body: &TableFunctionBody,
    args: &[Value],
    runtime: &Runtime<'_>,
) -> SpydResult<Vec<Row>> {
    match body {
        TableFunctionBody::Query {
            plan,
            parameters,
            declared_params,
            columns,
        } => {
            let bound = if parameters.positional > 0 {
                args.to_vec()
            } else {
                parameters
                    .named
                    .iter()
                    .map(|name| {
                        declared_params
                            .iter()
                            .position(|p| p == name)
                            .and_then(|idx| args.get(idx))
                            .cloned()
                            .unwrap_or(Value::Null)
                    })
                    .collect()
            };
            let sub_runtime = runtime.with_parameters(&bound);
            let resolved = crate::subquery::resolve(plan.as_ref().clone(), &sub_runtime)?;
            let raw_rows = collect(&resolved, &sub_runtime, MAX_PROCEDURE_ITERATIONS as usize)?;
            let mut out = Vec::with_capacity(raw_rows.len());
            for row in raw_rows {
                let mut coerced = Vec::with_capacity(columns.len());
                for (val, col) in row.into_iter().zip(columns) {
                    coerced.push(coerce(&val, &col.ty.data_type())?);
                }
                out.push(coerced);
            }
            Ok(out)
        }
        TableFunctionBody::Block {
            block,
            parameters,
            columns,
        } => {
            let mut frame = UdfFrame::new(
                parameters,
                args,
                &block.scope_names,
                runtime.context.now,
                Some(runtime),
                Some(columns),
            )?;
            frame.execute_stmts(&block.statements)?;
            Ok(frame.table_rows)
        }
    }
}

pub(crate) fn eval_uda_init(uda: &CompiledUserAggregate, now: i64) -> SpydResult<Value> {
    let val = uda.init.eval(&[], &Context::new(&[], now))?;
    coerce(&val, &uda.state_type)
}

pub(crate) fn eval_uda_step(
    uda: &CompiledUserAggregate,
    state: Value,
    input: Value,
    now: i64,
) -> SpydResult<Value> {
    let coerced_input = coerce(&input, &uda.input_type)?;
    let args = [state, coerced_input];
    let val = uda.step.eval(&[], &Context::new(&args, now))?;
    coerce(&val, &uda.state_type)
}

pub(crate) fn eval_uda_combine(
    uda: &CompiledUserAggregate,
    left: Value,
    right: Value,
    now: i64,
) -> SpydResult<Value> {
    let Some(combine) = &uda.combine else {
        return Err(SpydError::Internal(format!(
            "user-defined aggregate `{}` has no combine expression",
            uda.name
        )));
    };
    let args = [left, right];
    let val = combine.eval(&[], &Context::new(&args, now))?;
    coerce(&val, &uda.state_type)
}

pub(crate) fn eval_uda_finalize(
    uda: &CompiledUserAggregate,
    state: Value,
    now: i64,
) -> SpydResult<Value> {
    if let Some(finalize) = &uda.finalize {
        let args = [state];
        let val = finalize.eval(&[], &Context::new(&args, now))?;
        coerce(&val, &uda.return_type)
    } else {
        coerce(&state, &uda.return_type)
    }
}
