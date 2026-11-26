//! Procedural block execution engine for SpydDB stored procedures.
//!
//! Executes analyzed [`AnalyzedProcedureBlock`] statements with lexical
//! variable scopes, mutable state, `IN`/`OUT`/`INOUT` parameters, nested
//! `SAVEPOINT` and `TRY/CATCH` overlay isolation, materialized cursors,
//! `SELECT INTO`, bounded loops, and bounded recursive `CALL` invocation.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use spyd_core::error::QueryError;
use spyd_core::types::datum::{DataType, Value};
use spyd_core::{SpydError, SpydResult};

use crate::analyzer::{
    AnalyzedExpr, AnalyzedProcStmt, AnalyzedProcedureBlock, Bound, Parameters,
    analyze_procedure_body,
};
use crate::catalog::{Catalog, ParameterMode, ProcedureSchema, StoredColumn};
use crate::database::{Database, QueryResult, ResultColumn};
use crate::exec::{Runtime, collect};
use crate::expr::{Context, Expr};
use crate::security::{self, Session};
use crate::types::{coerce, compare_with};

/// Maximum nested/recursive stored procedure call depth.
pub const MAX_PROCEDURE_DEPTH: usize = 64;

/// Maximum iterations of any single `while` or `repeat` loop inside a block.
pub const MAX_PROCEDURE_ITERATIONS: u64 = 10_000;

static FRAME_SEQ: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Debug)]
struct CursorState {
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

struct ProcFrame<'a> {
    database: &'a Database,
    catalog: &'a Catalog,
    procedure: &'a ProcedureSchema,
    session: &'a Session,
    runtime: &'a Runtime<'a>,
    trigger_depth: usize,
    max_result_rows: usize,
    call_depth: usize,
    frame_id: u64,
    vars: HashMap<String, (DataType, Value)>,
    scope_order: Vec<String>,
    cursors: HashMap<String, CursorState>,
    user_savepoints: Vec<String>,
    try_seq: u64,
    last_result: Option<QueryResult>,
    return_value: Option<(DataType, Value)>,
    table_columns: Option<Vec<ResultColumn>>,
    table_rows: Vec<Vec<Value>>,
    callee_cache: &'a mut HashMap<(String, String), Arc<(ProcedureSchema, Bound)>>,
}

fn empty_result() -> QueryResult {
    QueryResult {
        columns: Vec::new(),
        rows: Vec::new(),
        affected: 0,
        message: None,
    }
}

#[inline(never)]
fn resolve_callee(
    catalog: &Catalog,
    caller_session: &Session,
    procedure: &ProcedureSchema,
    cache: &mut HashMap<(String, String), Arc<(ProcedureSchema, Bound)>>,
) -> SpydResult<Arc<(ProcedureSchema, Bound)>> {
    let key = (procedure.schema.clone(), procedure.name.clone());
    if let Some(entry) = cache.get(&key) {
        return Ok(entry.clone());
    }
    let live_proc = catalog
        .procedure_in(&procedure.schema, &procedure.name)
        .unwrap_or(procedure)
        .clone();
    let definer = if live_proc.security == crate::catalog::ProcedureSecurity::Definer {
        Some(security::definer_session(
            &live_proc,
            caller_session.tenant(),
        )?)
    } else {
        None
    };
    let body_session = definer.as_ref().unwrap_or(caller_session);
    let analysis = analyze_procedure_body(
        catalog,
        &live_proc.source,
        Some(body_session),
        body_session.tenant(),
        &live_proc.parameters,
    )?;
    let call_bound = Bound::CallProcedure {
        procedure: live_proc.clone(),
        arguments: live_proc
            .parameters
            .iter()
            .map(|_| Expr::Literal(Value::Null))
            .collect(),
        plan: analysis.plan,
        parameters: analysis.parameters,
        variables: analysis.variables,
        repeat: analysis.repeat,
        for_loop: analysis.for_loop,
        while_loop: analysis.while_loop,
        transaction: analysis.transaction,
        block: analysis.block,
    };
    security::authorize(catalog, caller_session, &call_bound)?;
    let entry = Arc::new((live_proc, call_bound));
    cache.insert(key, entry.clone());
    Ok(entry)
}

impl ProcFrame<'_> {
    #[inline(never)]
    fn eval_call_args(
        &self,
        live_proc: &ProcedureSchema,
        arguments: &[crate::analyzer::CallArgBinding],
    ) -> SpydResult<Vec<Value>> {
        let mut arg_values = Vec::with_capacity(arguments.len());
        for (binding, param) in arguments.iter().zip(&live_proc.parameters) {
            let raw = self.eval_expr(&binding.value)?;
            arg_values.push(coerce(&raw, &param.data_type)?);
        }
        Ok(arg_values)
    }

    #[inline(never)]
    fn execute_legacy_callee(
        &mut self,
        live_proc: &ProcedureSchema,
        call_bound: &Bound,
        arg_values: Vec<Value>,
    ) -> SpydResult<()> {
        if let Bound::CallProcedure {
            procedure: callee,
            arguments: _,
            plan,
            parameters,
            variables,
            repeat,
            for_loop,
            while_loop,
            transaction,
            block,
        } = call_bound
        {
            let bound_with_args = Bound::CallProcedure {
                procedure: callee.clone(),
                arguments: arg_values.into_iter().map(Expr::Literal).collect(),
                plan: plan.clone(),
                parameters: parameters.clone(),
                variables: variables.clone(),
                repeat: repeat.clone(),
                for_loop: for_loop.clone(),
                while_loop: while_loop.clone(),
                transaction: transaction.clone(),
                block: block.clone(),
            };
            let res = self.database.execute_bound_at(
                &bound_with_args,
                self.catalog,
                &live_proc.source,
                &[],
                self.session,
                self.runtime.engine,
                self.runtime.budget.cancellation(),
                self.trigger_depth,
            )?;
            self.last_result = Some(res);
        }
        Ok(())
    }

    #[inline(never)]
    fn apply_out_writebacks(
        &mut self,
        arguments: &[crate::analyzer::CallArgBinding],
        params: &[crate::catalog::ProcedureParameter],
        updated_vars: &HashMap<String, (DataType, Value)>,
    ) -> SpydResult<()> {
        for (binding, param) in arguments.iter().zip(params) {
            if let Some(target_var) = &binding.out_target
                && let Some((_, final_val)) = updated_vars.get(&param.name)
            {
                let target_dt = self
                    .vars
                    .get(target_var)
                    .map(|(dt, _)| dt.clone())
                    .unwrap_or(DataType::Text);
                let coerced = coerce(final_val, &target_dt)?;
                self.vars.insert(target_var.clone(), (target_dt, coerced));
            }
        }
        Ok(())
    }

    #[inline(never)]
    fn execute_call_stmt(
        &mut self,
        procedure: &ProcedureSchema,
        arguments: &[crate::analyzer::CallArgBinding],
    ) -> SpydResult<ControlFlow> {
        if self.call_depth + 1 >= MAX_PROCEDURE_DEPTH {
            return Err(QueryError::ResourceBudgetExceeded(format!(
                "maximum procedure recursion depth ({MAX_PROCEDURE_DEPTH}) exceeded calling `{}`",
                procedure.display()
            ))
            .into());
        }
        let cached = resolve_callee(self.catalog, self.session, procedure, self.callee_cache)?;
        let (live_proc, call_bound) = &*cached;
        let arg_values = self.eval_call_args(live_proc, arguments)?;
        if let Bound::CallProcedure {
            procedure: callee,
            block: Some(callee_block),
            parameters: callee_params,
            variables: callee_vars,
            ..
        } = call_bound
        {
            let definer = if live_proc.security == crate::catalog::ProcedureSecurity::Definer {
                Some(security::definer_session(live_proc, self.session.tenant())?)
            } else {
                None
            };
            let body_session = definer.as_ref().unwrap_or(self.session);
            let mut out_holder = Box::new((empty_result(), HashMap::new(), None));
            execute_procedure_block_inner(
                self.database,
                self.catalog,
                callee,
                callee_params,
                callee_vars,
                &arg_values,
                callee_block,
                body_session,
                self.runtime,
                self.trigger_depth,
                self.max_result_rows,
                self.call_depth + 1,
                self.callee_cache,
                &mut out_holder,
            )?;
            self.apply_out_writebacks(arguments, &callee.parameters, &out_holder.1)?;
            if let Some((dt, rv)) = out_holder.2.take() {
                self.last_result = Some(QueryResult {
                    columns: vec![ResultColumn {
                        name: "result".to_owned(),
                        data_type: dt,
                    }],
                    rows: vec![vec![rv]],
                    affected: 0,
                    message: None,
                });
            } else if !out_holder.0.columns.is_empty() {
                self.last_result = Some(std::mem::replace(&mut out_holder.0, empty_result()));
            }
        } else {
            self.execute_legacy_callee(live_proc, call_bound, arg_values)?;
        }
        Ok(ControlFlow::Normal)
    }
}

impl ProcFrame<'_> {
    fn savepoint_key(&self, name: &str) -> String {
        format!("\0proc_{}_{}", self.frame_id, name)
    }

    fn release_frame_savepoints(&mut self) {
        while let Some(name) = self.user_savepoints.pop() {
            let key = self.savepoint_key(&name);
            let _ = self.runtime.engine.overlay_release_savepoint(&key);
        }
    }

    fn bind_parameters(&self, params: &Parameters) -> SpydResult<Vec<Value>> {
        if params.positional > 0 {
            let mut out = Vec::with_capacity(params.positional);
            for idx in 0..params.positional {
                let name = self.scope_order.get(idx).ok_or_else(|| {
                    SpydError::Internal(format!(
                        "the procedure body names parameter `${}` out of bounds",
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
                            "the procedure body references undeclared variable `${name}`"
                        ))
                    })?;
                out.push(val);
            }
            Ok(out)
        }
    }

    fn eval_expr(&self, analyzed: &AnalyzedExpr) -> SpydResult<Value> {
        let param_values = self.bind_parameters(&analyzed.parameters)?;
        let context = Context::new(&param_values, self.runtime.context.now);
        analyzed.expr.eval(&[], &context)
    }

    fn execute_stmts(&mut self, stmts: &[AnalyzedProcStmt]) -> SpydResult<ControlFlow> {
        for stmt in stmts {
            self.runtime.budget.check_deadline()?;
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
            } => self.exec_let(name, data_type, expression),
            AnalyzedProcStmt::Set {
                variable,
                data_type,
                expression,
            } => self.exec_set(variable, data_type, expression),
            AnalyzedProcStmt::Query { bound, parameters } => self.exec_query(bound, parameters),
            AnalyzedProcStmt::SelectInto {
                variables,
                plan,
                parameters,
                strict,
            } => self.exec_select_into(variables, plan, parameters, *strict),
            AnalyzedProcStmt::Return { expression } => self.exec_return(expression),
            AnalyzedProcStmt::ReturnNext { expressions } => self.exec_return_next(expressions),
            AnalyzedProcStmt::ReturnQuery { plan, parameters } => {
                self.exec_return_query(plan, parameters)
            }
            AnalyzedProcStmt::If {
                branches,
                otherwise,
            } => self.exec_if(branches, otherwise),
            AnalyzedProcStmt::Case {
                subject,
                branches,
                otherwise,
            } => self.exec_case(subject, branches, otherwise),
            AnalyzedProcStmt::While { condition, body } => self.exec_while(condition, body),
            AnalyzedProcStmt::Repeat { count, body } => self.exec_repeat(count, body),
            AnalyzedProcStmt::ForQuery {
                variable,
                data_type,
                source,
                parameters,
                body,
            } => self.exec_for_query(variable, data_type, source, parameters, body),
            AnalyzedProcStmt::DeclareCursor {
                name,
                query,
                parameters,
            } => self.exec_declare_cursor(name, query, parameters),
            AnalyzedProcStmt::ForCursor {
                variable,
                cursor,
                body,
                ..
            } => self.exec_for_cursor(variable, cursor, body),
            AnalyzedProcStmt::FetchCursor {
                cursor,
                variable,
                data_type,
                ..
            } => self.exec_fetch_cursor(cursor, variable, data_type),
            AnalyzedProcStmt::CloseCursor { cursor } => {
                self.cursors.remove(cursor);
                Ok(ControlFlow::Normal)
            }
            AnalyzedProcStmt::TryCatch {
                try_body,
                error_variable,
                catch_body,
            } => self.exec_try_catch(try_body, error_variable, catch_body),
            AnalyzedProcStmt::Savepoint(name) => self.exec_savepoint(name),
            AnalyzedProcStmt::RollbackToSavepoint(name) => self.exec_rollback_to(name),
            AnalyzedProcStmt::ReleaseSavepoint(name) => self.exec_release_savepoint(name),
            AnalyzedProcStmt::Call {
                procedure,
                arguments,
            } => self.execute_call_stmt(procedure, arguments),
            AnalyzedProcStmt::Raise { message } => self.exec_raise(message),
            AnalyzedProcStmt::Break => Ok(ControlFlow::Break),
            AnalyzedProcStmt::Continue => Ok(ControlFlow::Continue),
            AnalyzedProcStmt::Transaction { statements } => self.exec_transaction(statements),
        }
    }

    #[inline(never)]
    fn exec_let(
        &mut self,
        name: &str,
        data_type: &DataType,
        expression: &AnalyzedExpr,
    ) -> SpydResult<ControlFlow> {
        let raw = self.eval_expr(expression)?;
        let val = coerce(&raw, data_type)?;
        if !self.vars.contains_key(name) {
            self.scope_order.push(name.to_owned());
        }
        self.vars.insert(name.to_owned(), (data_type.clone(), val));
        Ok(ControlFlow::Normal)
    }

    #[inline(never)]
    fn exec_set(
        &mut self,
        variable: &str,
        data_type: &DataType,
        expression: &AnalyzedExpr,
    ) -> SpydResult<ControlFlow> {
        let raw = self.eval_expr(expression)?;
        let val = coerce(&raw, data_type)?;
        self.vars
            .insert(variable.to_owned(), (data_type.clone(), val));
        Ok(ControlFlow::Normal)
    }

    #[inline(never)]
    fn exec_query(&mut self, bound: &Bound, parameters: &Parameters) -> SpydResult<ControlFlow> {
        let values = self.bind_parameters(parameters)?;
        let res = self.database.execute_bound_at(
            bound,
            self.catalog,
            &self.procedure.source,
            &values,
            self.session,
            self.runtime.engine,
            self.runtime.budget.cancellation(),
            self.trigger_depth,
        )?;
        if matches!(bound, Bound::Query(_)) {
            self.last_result = Some(res);
        }
        Ok(ControlFlow::Normal)
    }

    #[inline(never)]
    fn exec_select_into(
        &mut self,
        variables: &[(String, DataType)],
        plan: &crate::plan::Plan,
        parameters: &Parameters,
        strict: bool,
    ) -> SpydResult<ControlFlow> {
        let values = self.bind_parameters(parameters)?;
        let bound = Bound::Query(plan.clone());
        let res = self.database.execute_bound_at(
            &bound,
            self.catalog,
            &self.procedure.source,
            &values,
            self.session,
            self.runtime.engine,
            self.runtime.budget.cancellation(),
            self.trigger_depth,
        )?;
        if res.rows.is_empty() {
            if strict {
                return Err(QueryError::Execution(
                    "SELECT INTO STRICT returned zero rows".to_owned(),
                )
                .into());
            }
            for (var_name, dt) in variables {
                self.vars
                    .insert(var_name.clone(), (dt.clone(), Value::Null));
            }
        } else {
            if strict && res.rows.len() > 1 {
                return Err(QueryError::Execution(format!(
                    "SELECT INTO STRICT returned {} rows; expected 1",
                    res.rows.len()
                ))
                .into());
            }
            let first = &res.rows[0];
            for ((var_name, dt), val) in variables.iter().zip(first) {
                let coerced = coerce(val, dt)?;
                self.vars.insert(var_name.clone(), (dt.clone(), coerced));
            }
        }
        Ok(ControlFlow::Normal)
    }

    #[inline(never)]
    fn exec_return(&mut self, expression: &Option<AnalyzedExpr>) -> SpydResult<ControlFlow> {
        if let Some(expr) = expression {
            let val = coerce(&self.eval_expr(expr)?, &expr.ty)?;
            self.return_value = Some((expr.ty.clone(), val.clone()));
            self.last_result = Some(QueryResult {
                columns: vec![ResultColumn {
                    name: "result".to_owned(),
                    data_type: expr.ty.clone(),
                }],
                rows: vec![vec![val]],
                affected: 0,
                message: None,
            });
        }
        Ok(ControlFlow::Return)
    }

    #[inline(never)]
    fn exec_return_next(&mut self, expressions: &[AnalyzedExpr]) -> SpydResult<ControlFlow> {
        let mut row = Vec::with_capacity(expressions.len());
        let mut cols = Vec::with_capacity(expressions.len());
        for (idx, expr) in expressions.iter().enumerate() {
            let val = coerce(&self.eval_expr(expr)?, &expr.ty)?;
            cols.push(ResultColumn {
                name: format!("col{}", idx + 1),
                data_type: expr.ty.clone(),
            });
            row.push(val);
        }
        if self.table_columns.is_none() {
            self.table_columns = Some(cols);
        }
        if self.table_rows.len() >= self.max_result_rows {
            return Err(QueryError::ResourceBudgetExceeded(format!(
                "procedure returned more than {} rows",
                self.max_result_rows
            ))
            .into());
        }
        self.table_rows.push(row);
        Ok(ControlFlow::Normal)
    }

    #[inline(never)]
    fn exec_return_query(
        &mut self,
        plan: &crate::plan::Plan,
        parameters: &Parameters,
    ) -> SpydResult<ControlFlow> {
        let values = self.bind_parameters(parameters)?;
        let sub_runtime = self.runtime.with_parameters(&values);
        let resolved =
            crate::subquery::resolve(self.database.optimize_plan(plan.clone()), &sub_runtime)?;
        let cols: Vec<ResultColumn> = resolved
            .columns()
            .iter()
            .map(|c| ResultColumn {
                name: c.name.clone(),
                data_type: c.ty.data_type(),
            })
            .collect();
        let remaining = self.max_result_rows.saturating_sub(self.table_rows.len());
        let rows = collect(&resolved, &sub_runtime, remaining)?;
        if self.table_columns.is_none() {
            self.table_columns = Some(cols);
        }
        self.table_rows.extend(rows);
        Ok(ControlFlow::Normal)
    }

    #[inline(never)]
    fn exec_if(
        &mut self,
        branches: &[(AnalyzedExpr, Vec<AnalyzedProcStmt>)],
        otherwise: &Option<Vec<AnalyzedProcStmt>>,
    ) -> SpydResult<ControlFlow> {
        for (cond, body) in branches {
            let val = self.eval_expr(cond)?;
            if truthy(&val)? {
                return self.execute_stmts(body);
            }
        }
        if let Some(else_body) = otherwise {
            return self.execute_stmts(else_body);
        }
        Ok(ControlFlow::Normal)
    }

    #[inline(never)]
    fn exec_case(
        &mut self,
        subject: &Option<(AnalyzedExpr, crate::collation::Collation)>,
        branches: &[(AnalyzedExpr, Vec<AnalyzedProcStmt>)],
        otherwise: &Option<Vec<AnalyzedProcStmt>>,
    ) -> SpydResult<ControlFlow> {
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
                    let val = self.eval_expr(cond)?;
                    if truthy(&val)? {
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

    #[inline(never)]
    fn exec_while(
        &mut self,
        condition: &AnalyzedExpr,
        body: &[AnalyzedProcStmt],
    ) -> SpydResult<ControlFlow> {
        let mut iterations = 0u64;
        loop {
            self.runtime.budget.check_deadline()?;
            let cond = self.eval_expr(condition)?;
            if !truthy(&cond)? {
                break;
            }
            if iterations >= MAX_PROCEDURE_ITERATIONS {
                return Err(QueryError::ResourceBudgetExceeded(format!(
                    "a while loop runs at most {MAX_PROCEDURE_ITERATIONS} iterations"
                ))
                .into());
            }
            iterations += 1;
            match self.execute_stmts(body)? {
                ControlFlow::Normal | ControlFlow::Continue => {}
                ControlFlow::Break => break,
                ControlFlow::Return => return Ok(ControlFlow::Return),
            }
        }
        Ok(ControlFlow::Normal)
    }

    #[inline(never)]
    fn exec_repeat(
        &mut self,
        count: &AnalyzedExpr,
        body: &[AnalyzedProcStmt],
    ) -> SpydResult<ControlFlow> {
        let count_val = self.eval_expr(count)?;
        let n = crate::database::procedure_loop_count_value(&count_val)?;
        if !self.vars.contains_key("iteration") {
            self.scope_order.push("iteration".to_owned());
        }
        for i in 1..=n {
            self.runtime.budget.check_deadline()?;
            self.vars
                .insert("iteration".to_owned(), (DataType::U64, Value::U64(i)));
            match self.execute_stmts(body)? {
                ControlFlow::Normal | ControlFlow::Continue => {}
                ControlFlow::Break => break,
                ControlFlow::Return => return Ok(ControlFlow::Return),
            }
        }
        Ok(ControlFlow::Normal)
    }

    #[inline(never)]
    fn exec_for_query(
        &mut self,
        variable: &str,
        data_type: &DataType,
        source: &crate::plan::Plan,
        parameters: &Parameters,
        body: &[AnalyzedProcStmt],
    ) -> SpydResult<ControlFlow> {
        let values = self.bind_parameters(parameters)?;
        let sub_runtime = self.runtime.with_parameters(&values);
        let resolved =
            crate::subquery::resolve(self.database.optimize_plan(source.clone()), &sub_runtime)?;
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
        if !self.vars.contains_key(variable) {
            self.scope_order.push(variable.to_owned());
        }
        for row in rows {
            self.runtime.budget.check_deadline()?;
            let row_val = cursor_row_to_value(&cols, &row);
            self.vars
                .insert(variable.to_owned(), (data_type.clone(), row_val));
            match self.execute_stmts(body)? {
                ControlFlow::Normal | ControlFlow::Continue => {}
                ControlFlow::Break => break,
                ControlFlow::Return => return Ok(ControlFlow::Return),
            }
        }
        Ok(ControlFlow::Normal)
    }

    #[inline(never)]
    fn exec_declare_cursor(
        &mut self,
        name: &str,
        query: &crate::plan::Plan,
        parameters: &Parameters,
    ) -> SpydResult<ControlFlow> {
        let values = self.bind_parameters(parameters)?;
        let sub_runtime = self.runtime.with_parameters(&values);
        let resolved =
            crate::subquery::resolve(self.database.optimize_plan(query.clone()), &sub_runtime)?;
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
        self.cursors.insert(
            name.to_owned(),
            CursorState {
                columns: cols,
                rows,
                position: 0,
            },
        );
        Ok(ControlFlow::Normal)
    }

    #[inline(never)]
    fn exec_for_cursor(
        &mut self,
        variable: &str,
        cursor: &str,
        body: &[AnalyzedProcStmt],
    ) -> SpydResult<ControlFlow> {
        let state = self.cursors.get(cursor).cloned().ok_or_else(|| {
            QueryError::Execution(format!("cursor `{cursor}` is not open"))
        })?;
        if !self.vars.contains_key(variable) {
            self.scope_order.push(variable.to_owned());
        }
        let dt = if state.columns.len() == 1 {
            state.columns[0].data_type.clone()
        } else {
            DataType::Json
        };
        for idx in state.position..state.rows.len() {
            self.runtime.budget.check_deadline()?;
            if let Some(c) = self.cursors.get_mut(cursor) {
                c.position = idx + 1;
            }
            let row_val = cursor_row_to_value(&state.columns, &state.rows[idx]);
            self.vars
                .insert(variable.to_owned(), (dt.clone(), row_val));
            match self.execute_stmts(body)? {
                ControlFlow::Normal | ControlFlow::Continue => {}
                ControlFlow::Break => break,
                ControlFlow::Return => return Ok(ControlFlow::Return),
            }
        }
        Ok(ControlFlow::Normal)
    }

    #[inline(never)]
    fn exec_fetch_cursor(
        &mut self,
        cursor: &str,
        variable: &str,
        data_type: &DataType,
    ) -> SpydResult<ControlFlow> {
        let next_val = {
            let state = self.cursors.get_mut(cursor).ok_or_else(|| {
                QueryError::Execution(format!("cursor `{cursor}` is not open"))
            })?;
            if state.position < state.rows.len() {
                let row = &state.rows[state.position];
                let val = cursor_row_to_value(&state.columns, row);
                state.position += 1;
                val
            } else {
                Value::Null
            }
        };
        if !self.vars.contains_key(variable) {
            self.scope_order.push(variable.to_owned());
        }
        self.vars
            .insert(variable.to_owned(), (data_type.clone(), next_val));
        Ok(ControlFlow::Normal)
    }

    #[inline(never)]
    fn exec_try_catch(
        &mut self,
        try_body: &[AnalyzedProcStmt],
        error_variable: &Option<String>,
        catch_body: &[AnalyzedProcStmt],
    ) -> SpydResult<ControlFlow> {
        self.try_seq += 1;
        let sp_key = format!("\0try_{}_{}", self.frame_id, self.try_seq);
        let has_overlay = self.runtime.engine.overlay_savepoint(&sp_key)?;
        match self.execute_stmts(try_body) {
            Ok(flow) => {
                if has_overlay {
                    let _ = self.runtime.engine.overlay_release_savepoint(&sp_key);
                }
                Ok(flow)
            }
            Err(error) => {
                if has_overlay {
                    self.runtime.engine.overlay_rollback_to(&sp_key)?;
                    let _ = self.runtime.engine.overlay_release_savepoint(&sp_key);
                }
                if let Some(err_var) = error_variable {
                    if !self.vars.contains_key(err_var) {
                        self.scope_order.push(err_var.clone());
                    }
                    self.vars.insert(
                        err_var.clone(),
                        (DataType::Text, Value::Text(error.to_string().into())),
                    );
                }
                self.execute_stmts(catch_body)
            }
        }
    }

    #[inline(never)]
    fn exec_savepoint(&mut self, name: &str) -> SpydResult<ControlFlow> {
        let sp_key = self.savepoint_key(name);
        if !self.runtime.engine.overlay_savepoint(&sp_key)? {
            return Err(QueryError::Execution(
                "savepoints require a transactional execution context".to_owned(),
            )
            .into());
        }
        self.user_savepoints.push(name.to_owned());
        Ok(ControlFlow::Normal)
    }

    #[inline(never)]
    fn exec_rollback_to(&mut self, name: &str) -> SpydResult<ControlFlow> {
        let sp_key = self.savepoint_key(name);
        self.runtime.engine.overlay_rollback_to(&sp_key)?;
        if let Some(pos) = self.user_savepoints.iter().rposition(|n| n == name) {
            self.user_savepoints.truncate(pos + 1);
        }
        Ok(ControlFlow::Normal)
    }

    #[inline(never)]
    fn exec_release_savepoint(&mut self, name: &str) -> SpydResult<ControlFlow> {
        let sp_key = self.savepoint_key(name);
        self.runtime.engine.overlay_release_savepoint(&sp_key)?;
        if let Some(pos) = self.user_savepoints.iter().rposition(|n| n == name) {
            self.user_savepoints.truncate(pos);
        }
        Ok(ControlFlow::Normal)
    }

    #[inline(never)]
    fn exec_raise(&self, message: &AnalyzedExpr) -> SpydResult<ControlFlow> {
        let val = self.eval_expr(message)?;
        Err(QueryError::Execution(val.to_string()).into())
    }

    #[inline(never)]
    fn exec_transaction(&mut self, statements: &[AnalyzedProcStmt]) -> SpydResult<ControlFlow> {
        self.try_seq += 1;
        let sp_key = format!("\0tx_{}_{}", self.frame_id, self.try_seq);
        let has_overlay = self.runtime.engine.overlay_savepoint(&sp_key)?;
        match self.execute_stmts(statements) {
            Ok(flow) => {
                if has_overlay {
                    let _ = self.runtime.engine.overlay_release_savepoint(&sp_key);
                }
                Ok(flow)
            }
            Err(error) => {
                if has_overlay {
                    let _ = self.runtime.engine.overlay_rollback_to(&sp_key);
                    let _ = self.runtime.engine.overlay_release_savepoint(&sp_key);
                }
                Err(error)
            }
        }
    }
}

/// Entrypoint called by `Database::execute_bound_at` for procedural blocks.
#[allow(clippy::too_many_arguments)]
pub(crate) fn execute_procedure_block(
    database: &Database,
    catalog: &Catalog,
    procedure: &ProcedureSchema,
    parameters: &Parameters,
    variables: &[(String, Expr)],
    call_values: &[Value],
    block: &AnalyzedProcedureBlock,
    body_session: &Session,
    runtime: &Runtime<'_>,
    trigger_depth: usize,
    max_result_rows: usize,
) -> SpydResult<QueryResult> {
    let mut callee_cache = HashMap::new();
    let mut out_holder = Box::new((empty_result(), HashMap::new(), None));
    execute_procedure_block_inner(
        database,
        catalog,
        procedure,
        parameters,
        variables,
        call_values,
        block,
        body_session,
        runtime,
        trigger_depth,
        max_result_rows,
        0,
        &mut callee_cache,
        &mut out_holder,
    )?;
    Ok(out_holder.0)
}

type ProcedureExecOutput = Box<(
    QueryResult,
    HashMap<String, (DataType, Value)>,
    Option<(DataType, Value)>,
)>;

#[inline(never)]
#[allow(clippy::too_many_arguments)]
fn execute_procedure_block_inner(
    database: &Database,
    catalog: &Catalog,
    procedure: &ProcedureSchema,
    parameters: &Parameters,
    variables: &[(String, Expr)],
    call_values: &[Value],
    block: &AnalyzedProcedureBlock,
    body_session: &Session,
    runtime: &Runtime<'_>,
    trigger_depth: usize,
    max_result_rows: usize,
    call_depth: usize,
    callee_cache: &mut HashMap<(String, String), Arc<(ProcedureSchema, Bound)>>,
    out: &mut ProcedureExecOutput,
) -> SpydResult<()> {
    let mut vars: HashMap<String, (DataType, Value)> = HashMap::new();
    let mut scope_order: Vec<String> = Vec::with_capacity(block.scope_names.len());
    for (param, value) in procedure.parameters.iter().zip(call_values) {
        scope_order.push(param.name.clone());
        vars.insert(param.name.clone(), (param.data_type.clone(), value.clone()));
    }
    let mut combined: Vec<Value> = call_values.to_vec();
    for (name, expr) in variables {
        let context = Context::new(&combined, runtime.context.now);
        let value = expr.eval(&[], &context)?;
        let ty = crate::database::value_data_type(&value);
        scope_order.push(name.clone());
        combined.push(value.clone());
        vars.insert(name.clone(), (ty, value));
    }
    for name in &block.scope_names {
        if !vars.contains_key(name) && !parameters.named.is_empty() {
            scope_order.push(name.clone());
        }
    }

    let mut frame = Box::new(ProcFrame {
        database,
        catalog,
        procedure,
        session: body_session,
        runtime,
        trigger_depth,
        max_result_rows,
        call_depth,
        frame_id: FRAME_SEQ.fetch_add(1, Ordering::Relaxed),
        vars,
        scope_order,
        cursors: HashMap::new(),
        user_savepoints: Vec::new(),
        try_seq: 0,
        last_result: None,
        return_value: None,
        table_columns: None,
        table_rows: Vec::new(),
        callee_cache,
    });

    let res = frame.execute_stmts(&block.statements);
    frame.release_frame_savepoints();
    res?;

    let result = if let Some(cols) = frame.table_columns.take() {
        QueryResult {
            columns: cols,
            rows: frame.table_rows,
            affected: 0,
            message: None,
        }
    } else if frame.return_value.is_some() {
        frame.last_result.unwrap_or_else(empty_result)
    } else if has_out_params(procedure) {
        build_out_params_result(procedure, &frame.vars)
    } else if let Some(last) = frame.last_result {
        last
    } else {
        QueryResult {
            columns: Vec::new(),
            rows: Vec::new(),
            affected: 0,
            message: Some(format!("CALL {}", procedure.display())),
        }
    };
    out.0 = result;
    out.1 = frame.vars;
    out.2 = frame.return_value;
    Ok(())
}

fn has_out_params(procedure: &ProcedureSchema) -> bool {
    procedure
        .parameters
        .iter()
        .any(|p| matches!(p.mode, ParameterMode::Out | ParameterMode::InOut))
}

fn build_out_params_result(
    procedure: &ProcedureSchema,
    vars: &HashMap<String, (DataType, Value)>,
) -> QueryResult {
    let mut columns = Vec::new();
    let mut row = Vec::new();
    for param in &procedure.parameters {
        if matches!(param.mode, ParameterMode::Out | ParameterMode::InOut) {
            columns.push(ResultColumn {
                name: param.name.clone(),
                data_type: param.data_type.clone(),
            });
            row.push(
                vars.get(&param.name)
                    .map(|(_, v)| v.clone())
                    .unwrap_or(Value::Null),
            );
        }
    }
    QueryResult {
        columns,
        rows: vec![row],
        affected: 0,
        message: None,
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

/// Convert a row of a cursor/for-query into either a scalar (1 column) or a JSON
/// object (`col -> val`) so multi-column fields work via `$r.col`.
pub(crate) fn cursor_row_to_value(columns: &[StoredColumn], row: &[Value]) -> Value {
    if row.len() == 1 {
        return row[0].clone();
    }
    let mut map = serde_json::Map::new();
    for (col, val) in columns.iter().zip(row) {
        map.insert(col.name.clone(), value_to_json(val));
    }
    Value::Json(serde_json::Value::Object(map))
}

pub(crate) fn value_to_json(val: &Value) -> serde_json::Value {
    use serde_json::{Number as JsonNum, Value as JV};
    match val {
        Value::Null => JV::Null,
        Value::Bool(b) => JV::Bool(*b),
        Value::I8(n) => JV::from(*n),
        Value::I16(n) => JV::from(*n),
        Value::I32(n) => JV::from(*n),
        Value::I64(n) => JV::from(*n),
        Value::U8(n) => JV::from(*n),
        Value::U16(n) => JV::from(*n),
        Value::U32(n) => JV::from(*n),
        Value::U64(n) => JV::from(*n),
        Value::F32(f) => JsonNum::from_f64(f64::from(*f)).map_or(JV::Null, JV::Number),
        Value::F64(f) => JsonNum::from_f64(*f).map_or(JV::Null, JV::Number),
        Value::Text(s) | Value::String(s) => JV::String(s.to_string()),
        Value::Json(j) => j.clone(),
        Value::Array(items) => JV::Array(items.iter().map(value_to_json).collect()),
        other => JV::String(other.to_string()),
    }
}

#[allow(dead_code)]
fn _keep_hashset(_: &HashSet<String>) {}
