//! Lazy query builder, bound query executor, and auto-repreparing `PreparedQuery`.

use std::collections::BTreeMap;
use std::marker::PhantomData;

use spyd_core::types::datum::Value;

use crate::Error;

use super::database::Executor;
use super::expr::{Aggregate, Assignment, Binder, Expr, Order};
use super::model::Model;
use super::value::{FromSpydValue, quote_identifier};

/// Detachable lazy SpydQL query builder for [`Model`] `M`.
#[derive(Debug)]
pub struct Query<M: Model> {
    where_clause: Option<Expr>,
    orders: Vec<Order>,
    limit: Option<u64>,
    offset: Option<u64>,
    projection: Option<Vec<&'static str>>,
    distinct_columns: Option<Vec<&'static str>>,
    all_distinct: bool,
    group_by: Vec<&'static str>,
    aggregates: Vec<Aggregate>,
    _marker: PhantomData<fn() -> M>,
}

impl<M: Model> Clone for Query<M> {
    fn clone(&self) -> Self {
        Self {
            where_clause: self.where_clause.clone(),
            orders: self.orders.clone(),
            limit: self.limit,
            offset: self.offset,
            projection: self.projection.clone(),
            distinct_columns: self.distinct_columns.clone(),
            all_distinct: self.all_distinct,
            group_by: self.group_by.clone(),
            aggregates: self.aggregates.clone(),
            _marker: PhantomData,
        }
    }
}

impl<M: Model> Default for Query<M> {
    fn default() -> Self {
        Self::new()
    }
}

impl<M: Model> Query<M> {
    pub fn new() -> Self {
        Self {
            where_clause: None,
            orders: Vec::new(),
            limit: None,
            offset: None,
            projection: None,
            distinct_columns: None,
            all_distinct: false,
            group_by: Vec::new(),
            aggregates: Vec::new(),
            _marker: PhantomData,
        }
    }

    pub fn filter(mut self, expr: Expr) -> Self {
        self.where_clause = Some(match self.where_clause {
            Some(prev) => prev.and(expr),
            None => expr,
        });
        self
    }

    pub fn order_by(mut self, order: Order) -> Self {
        self.orders.push(order);
        self
    }

    pub fn limit(mut self, value: u64) -> Self {
        self.limit = Some(value);
        self
    }

    pub fn offset(mut self, value: u64) -> Self {
        self.offset = Some(value);
        self
    }

    pub fn select(mut self, columns: &[&'static str]) -> Self {
        self.projection = Some(columns.to_vec());
        self
    }

    pub fn distinct(mut self) -> Self {
        self.all_distinct = true;
        self.distinct_columns = None;
        self
    }

    pub fn distinct_on(mut self, columns: &[&'static str]) -> Self {
        self.distinct_columns = Some(columns.to_vec());
        self.all_distinct = false;
        self
    }

    pub fn group_by(mut self, columns: &[&'static str]) -> Self {
        self.group_by = columns.to_vec();
        self
    }

    pub fn aggregate(mut self, agg: Aggregate) -> Self {
        self.aggregates.push(agg);
        self
    }

    pub(crate) fn returns_rows_not_models(&self) -> bool {
        self.projection.is_some() || !self.aggregates.is_empty() || !self.group_by.is_empty()
    }

    fn validate_columns(&self) -> Result<(), Error> {
        let schema = M::schema();
        if let Some(proj) = &self.projection {
            if proj.is_empty() {
                return Err(Error::Schema(
                    "select requires at least one column".to_owned(),
                ));
            }
            for col in proj {
                if schema.field(col).is_none() {
                    return Err(Error::Schema(format!(
                        "`{}` has no field `{col}`",
                        schema.model_name
                    )));
                }
            }
        }
        if let Some(cols) = &self.distinct_columns {
            for col in cols {
                if schema.field(col).is_none() {
                    return Err(Error::Schema(format!(
                        "`{}` has no field `{col}`",
                        schema.model_name
                    )));
                }
            }
        }
        for col in &self.group_by {
            if schema.field(col).is_none() {
                return Err(Error::Schema(format!(
                    "`{}` has no field `{col}`",
                    schema.model_name
                )));
            }
        }
        Ok(())
    }

    fn prefix_sql(&self, binder: &mut Binder) -> Result<String, Error> {
        let schema = M::schema();
        let mut sql = quote_identifier(schema.collection)?;
        if let Some(expr) = &self.where_clause {
            sql.push_str(" | where ");
            sql.push_str(&binder.bind_expr(expr)?);
        }
        if !self.orders.is_empty() {
            let mut clauses = Vec::with_capacity(self.orders.len());
            for order in &self.orders {
                clauses.push(order.clause(binder)?);
            }
            sql.push_str(" | sort ");
            sql.push_str(&clauses.join(", "));
        }
        if let Some(offset) = self.offset {
            sql.push_str(&format!(" | skip {offset}"));
        }
        if let Some(limit) = self.limit {
            sql.push_str(&format!(" | take {limit}"));
        }
        Ok(sql)
    }

    /// Compile this query into `(spydql, positional_parameters)`.
    pub fn to_spydql(&self) -> Result<(String, Vec<Value>), Error> {
        self.validate_columns()?;
        if !self.aggregates.is_empty() && (self.all_distinct || self.distinct_columns.is_some()) {
            return Err(Error::Schema(
                "distinct cannot be combined with aggregate".to_owned(),
            ));
        }
        if self.projection.is_some() && (!self.aggregates.is_empty() || !self.group_by.is_empty()) {
            return Err(Error::Schema(
                "select cannot be combined with group_by or aggregate".to_owned(),
            ));
        }

        let schema = M::schema();
        let mut binder = Binder::new();
        let mut sql = quote_identifier(schema.collection)?;
        if let Some(expr) = &self.where_clause {
            sql.push_str(" | where ");
            sql.push_str(&binder.bind_expr(expr)?);
        }
        if !self.group_by.is_empty() {
            let cols: Result<Vec<String>, Error> =
                self.group_by.iter().map(|c| quote_identifier(c)).collect();
            sql.push_str(" | group by ");
            sql.push_str(&cols?.join(", "));
        }
        if !self.aggregates.is_empty() {
            let mut parts = Vec::with_capacity(self.aggregates.len());
            for agg in &self.aggregates {
                parts.push(agg.render(&mut binder)?);
            }
            sql.push_str(" | agg ");
            sql.push_str(&parts.join(", "));
        }

        let selected: Option<Vec<&'static str>> = if let Some(proj) = &self.projection {
            Some(proj.clone())
        } else if !self.aggregates.is_empty() || !self.group_by.is_empty() {
            None
        } else {
            Some(schema.fields.iter().map(|f| f.name).collect())
        };

        if self.all_distinct {
            if let Some(cols) = &selected {
                let q: Result<Vec<String>, Error> =
                    cols.iter().map(|c| quote_identifier(c)).collect();
                sql.push_str(" | distinct ");
                sql.push_str(&q?.join(", "));
            } else {
                sql.push_str(" | distinct");
            }
        } else if let Some(cols) = &self.distinct_columns {
            let q: Result<Vec<String>, Error> = cols.iter().map(|c| quote_identifier(c)).collect();
            sql.push_str(" | distinct ");
            sql.push_str(&q?.join(", "));
        } else if let Some(cols) = &selected {
            let q: Result<Vec<String>, Error> = cols.iter().map(|c| quote_identifier(c)).collect();
            sql.push_str(" | pick ");
            sql.push_str(&q?.join(", "));
        }

        if !self.orders.is_empty() {
            let mut clauses = Vec::with_capacity(self.orders.len());
            for order in &self.orders {
                clauses.push(order.clause(&mut binder)?);
            }
            sql.push_str(" | sort ");
            sql.push_str(&clauses.join(", "));
        }
        if let Some(offset) = self.offset {
            sql.push_str(&format!(" | skip {offset}"));
        }
        if let Some(limit) = self.limit {
            sql.push_str(&format!(" | take {limit}"));
        }
        Ok((sql, binder.into_params()))
    }

    pub fn all_on<E: Executor + ?Sized>(&self, exec: &mut E) -> Result<Vec<M>, Error> {
        if self.returns_rows_not_models() {
            return Err(Error::Schema(
                "projected/aggregated queries return rows(); call rows_on()".to_owned(),
            ));
        }
        let (sql, params) = self.to_spydql()?;
        let (_, rows) = exec.query_with_columns(&sql, &params)?;
        rows.iter().map(|r| M::from_row(r)).collect()
    }

    pub fn first_on<E: Executor + ?Sized>(&self, exec: &mut E) -> Result<Option<M>, Error> {
        let mut limited = self.clone();
        if limited.limit.is_none() {
            limited.limit = Some(1);
        }
        Ok(limited.all_on(exec)?.into_iter().next())
    }

    pub fn one_on<E: Executor + ?Sized>(&self, exec: &mut E) -> Result<M, Error> {
        let mut limited = self.clone();
        limited.limit = Some(2);
        let mut rows = limited.all_on(exec)?;
        match rows.len() {
            0 => Err(Error::NoResult),
            1 => Ok(rows.remove(0)),
            n => Err(Error::MultipleResults(n)),
        }
    }

    pub(crate) fn count_sql(&self) -> Result<(String, Vec<Value>), Error> {
        let mut binder = Binder::new();
        let mut sql = self.prefix_sql(&mut binder)?;
        sql.push_str(" | count");
        Ok((sql, binder.into_params()))
    }

    pub(crate) fn explain_sql(&self, analyze: bool) -> Result<(String, Vec<Value>), Error> {
        let (sql, params) = self.to_spydql()?;
        let stmt = if analyze {
            format!("explain analyze {sql}")
        } else {
            format!("explain {sql}")
        };
        Ok((stmt, params))
    }

    pub(crate) fn update_sql(
        &self,
        assignments: &[Assignment],
    ) -> Result<(String, Vec<Value>), Error> {
        if self.returns_rows_not_models() {
            return Err(Error::Schema(
                "update cannot be combined with select, group_by, or aggregate".to_owned(),
            ));
        }
        if assignments.is_empty() {
            return Err(Error::Value(
                "update requires at least one assignment".to_owned(),
            ));
        }
        let schema = M::schema();
        let mut binder = Binder::new();
        let mut sql = self.prefix_sql(&mut binder)?;
        let mut parts = Vec::with_capacity(assignments.len());
        for a in assignments {
            if schema.field(a.column).is_none() {
                return Err(Error::Schema(format!(
                    "`{}` has no field `{}`",
                    schema.model_name, a.column
                )));
            }
            let rhs = binder.bind_template(&a.template, &a.params)?;
            parts.push(format!("{}: {rhs}", quote_identifier(a.column)?));
        }
        sql.push_str(" | set { ");
        sql.push_str(&parts.join(", "));
        sql.push_str(" }");
        Ok((sql, binder.into_params()))
    }

    pub(crate) fn delete_sql(&self) -> Result<(String, Vec<Value>), Error> {
        if self.returns_rows_not_models() {
            return Err(Error::Schema(
                "delete cannot be combined with select, group_by, or aggregate".to_owned(),
            ));
        }
        let mut binder = Binder::new();
        let mut sql = self.prefix_sql(&mut binder)?;
        sql.push_str(" | delete");
        Ok((sql, binder.into_params()))
    }

    pub fn rows_on<E: Executor + ?Sized>(
        &self,
        exec: &mut E,
    ) -> Result<Vec<BTreeMap<String, Value>>, Error> {
        let (sql, params) = self.to_spydql()?;
        let (cols, rows) = exec.query_with_columns(&sql, &params)?;
        Ok(rows_from_columns(&cols, rows))
    }

    pub fn count_on<E: Executor + ?Sized>(&self, exec: &mut E) -> Result<u64, Error> {
        let (sql, params) = self.count_sql()?;
        let (_, rows) = exec.query_with_columns(&sql, &params)?;
        let cell = rows
            .first()
            .and_then(|r| r.first())
            .ok_or(Error::NoResult)?;
        u64::from_spyd_value(cell)
    }

    pub fn exists_on<E: Executor + ?Sized>(&self, exec: &mut E) -> Result<bool, Error> {
        let mut one = self.clone();
        one.limit = Some(1);
        if self.returns_rows_not_models() {
            Ok(!one.rows_on(exec)?.is_empty())
        } else {
            Ok(one.count_on(exec)? > 0)
        }
    }

    pub fn explain_on<E: Executor + ?Sized>(
        &self,
        exec: &mut E,
        analyze: bool,
    ) -> Result<Vec<String>, Error> {
        let (stmt, params) = self.explain_sql(analyze)?;
        let (_, rows) = exec.query_with_columns(&stmt, &params)?;
        rows.iter()
            .filter_map(|r| r.first())
            .map(String::from_spyd_value)
            .collect()
    }

    pub fn update_on<E: Executor + ?Sized>(
        &self,
        exec: &mut E,
        assignments: &[Assignment],
    ) -> Result<u64, Error> {
        let (sql, params) = self.update_sql(assignments)?;
        exec.execute(&sql, &params)
    }

    pub fn delete_on<E: Executor + ?Sized>(&self, exec: &mut E) -> Result<u64, Error> {
        let (sql, params) = self.delete_sql()?;
        exec.execute(&sql, &params)
    }

    /// Compile a read query with positional parameters directly on `exec` as a reusable [`PreparedQuery`].
    ///
    /// Use this when executing parameterized queries with `?` placeholders via [`Self::to_spydql`].
    pub fn prepare_on<E: Executor + ?Sized>(
        &self,
        exec: &mut E,
    ) -> Result<PreparedQuery<M>, Error> {
        let (sql, _) = self.to_spydql()?;
        PreparedQuery::prepare(exec, sql)
    }
}

/// Query bound to a mutable [`Executor`] (`&mut Database`, `&mut Transaction`, or `&mut Client`).
pub struct BoundQuery<'a, M: Model, E: Executor + ?Sized> {
    inner: Query<M>,
    exec: &'a mut E,
}

impl<'a, M: Model, E: Executor + ?Sized> BoundQuery<'a, M, E> {
    pub fn new(exec: &'a mut E) -> Self {
        Self {
            inner: Query::new(),
            exec,
        }
    }

    pub fn filter(mut self, expr: Expr) -> Self {
        self.inner = self.inner.filter(expr);
        self
    }

    pub fn order_by(mut self, order: Order) -> Self {
        self.inner = self.inner.order_by(order);
        self
    }

    pub fn limit(mut self, value: u64) -> Self {
        self.inner = self.inner.limit(value);
        self
    }

    pub fn offset(mut self, value: u64) -> Self {
        self.inner = self.inner.offset(value);
        self
    }

    pub fn select(mut self, columns: &[&'static str]) -> Self {
        self.inner = self.inner.select(columns);
        self
    }

    pub fn distinct(mut self) -> Self {
        self.inner = self.inner.distinct();
        self
    }

    pub fn distinct_on(mut self, columns: &[&'static str]) -> Self {
        self.inner = self.inner.distinct_on(columns);
        self
    }

    pub fn group_by(mut self, columns: &[&'static str]) -> Self {
        self.inner = self.inner.group_by(columns);
        self
    }

    pub fn aggregate(mut self, agg: Aggregate) -> Self {
        self.inner = self.inner.aggregate(agg);
        self
    }

    pub fn to_spydql(&self) -> Result<(String, Vec<Value>), Error> {
        self.inner.to_spydql()
    }

    pub fn all(self) -> Result<Vec<M>, Error> {
        self.inner.all_on(self.exec)
    }

    pub fn first(self) -> Result<Option<M>, Error> {
        self.inner.first_on(self.exec)
    }

    pub fn one(self) -> Result<M, Error> {
        self.inner.one_on(self.exec)
    }

    pub fn rows(self) -> Result<Vec<BTreeMap<String, Value>>, Error> {
        self.inner.rows_on(self.exec)
    }

    pub fn count(self) -> Result<u64, Error> {
        self.inner.count_on(self.exec)
    }

    pub fn exists(self) -> Result<bool, Error> {
        self.inner.exists_on(self.exec)
    }

    pub fn explain(self, analyze: bool) -> Result<Vec<String>, Error> {
        self.inner.explain_on(self.exec, analyze)
    }

    pub fn update(self, assignments: &[Assignment]) -> Result<u64, Error> {
        self.inner.update_on(self.exec, assignments)
    }

    pub fn delete(self) -> Result<u64, Error> {
        self.inner.delete_on(self.exec)
    }
}

pub(crate) fn rows_from_columns(
    cols: &[spyd_wire::Column],
    rows: Vec<Vec<Value>>,
) -> Vec<BTreeMap<String, Value>> {
    rows.into_iter()
        .map(|row| {
            cols.iter()
                .zip(row)
                .map(|(col, val)| (col.name.clone(), val))
                .collect()
        })
        .collect()
}

pub(crate) fn is_prepared_expired(msg: &str) -> bool {
    msg.contains("prepared statement has expired")
        || msg.contains("statement_expired")
        || msg.contains("statement_not_found")
}

pub(crate) fn build_prepared_filtered_sql<M: Model>(
    filter_clause: &str,
    order: Option<Order>,
) -> Result<String, Error> {
    let schema = M::schema();
    let cols: Result<Vec<String>, Error> = schema
        .fields
        .iter()
        .map(|f| quote_identifier(f.name))
        .collect();
    let mut sql = format!(
        "{} | where {filter_clause} | pick {}",
        quote_identifier(schema.collection)?,
        cols?.join(", ")
    );
    if let Some(ord) = order {
        let mut b = Binder::new();
        sql.push_str(" | sort ");
        sql.push_str(&ord.clause(&mut b)?);
    }
    Ok(sql)
}

/// Prepared SpydWire `SPD2` query handle for [`Model`] `M` with transparent DDL auto-reprepare.
#[derive(Debug)]
pub struct PreparedQuery<M: Model> {
    statement_id: u64,
    sql: String,
    read_only: bool,
    _marker: PhantomData<fn() -> M>,
}

impl<M: Model> PreparedQuery<M> {
    /// Prepare an explicit SpydQL query template targeting `M` (for example selecting all `M` fields).
    pub fn prepare<E: Executor + ?Sized>(
        exec: &mut E,
        sql: impl Into<String>,
    ) -> Result<Self, Error> {
        let sql = sql.into();
        let stmt = exec.prepare(&sql)?;
        Ok(Self {
            statement_id: stmt.id,
            sql,
            read_only: stmt.read_only,
            _marker: PhantomData,
        })
    }

    /// Build a parameterized prepared query over all fields of `M`:
    /// `collection | where <filter_template> [| sort ...] | pick <all model fields>`.
    pub fn prepare_filtered<E: Executor + ?Sized>(
        exec: &mut E,
        filter_clause: &str,
        order: Option<Order>,
    ) -> Result<Self, Error> {
        let sql = build_prepared_filtered_sql::<M>(filter_clause, order)?;
        Self::prepare(exec, sql)
    }

    pub fn statement_id(&self) -> u64 {
        self.statement_id
    }

    pub fn read_only(&self) -> bool {
        self.read_only
    }

    pub fn sql(&self) -> &str {
        &self.sql
    }

    /// Execute this prepared query over `SPD2`, re-preparing once if DDL invalidated the server handle.
    pub fn query<E: Executor + ?Sized>(
        &mut self,
        exec: &mut E,
        params: &[Value],
    ) -> Result<Vec<M>, Error> {
        let resp = match exec.execute_prepared(self.statement_id, params) {
            Ok(resp) => resp,
            Err(Error::Query(msg)) if is_prepared_expired(&msg) => {
                let refreshed = exec.prepare(&self.sql)?;
                self.statement_id = refreshed.id;
                self.read_only = refreshed.read_only;
                exec.execute_prepared(self.statement_id, params)?
            }
            Err(err) => return Err(err),
        };
        match resp {
            spyd_wire::Response::Result { rows, .. } => {
                rows.iter().map(|r| M::from_row(r)).collect()
            }
            other => Err(Error::Protocol(format!("{other:?}"))),
        }
    }

    /// Release the server-side prepared statement handle cleanly.
    pub fn close<E: Executor + ?Sized>(self, exec: &mut E) -> Result<bool, Error> {
        exec.close_prepared(self.statement_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spyd_model;

    spyd_model! {
        #[collection = "items"]
        pub struct Item {
            #[primary]
            #[auto_increment]
            pub id: Option<u64>,
            #[not_null]
            #[spyd_type = String(80)]
            pub name: String,
            pub qty: i64,
        }
    }

    #[test]
    fn query_renders_spydql_with_sort_skip_take() {
        let (sql, params) = Query::<Item>::new()
            .filter(
                Item::name()
                    .like("bolt%")
                    .unwrap()
                    .and(Item::qty().gt(0i64).unwrap()),
            )
            .order_by(Item::id().desc().unwrap())
            .offset(10)
            .limit(5)
            .to_spydql()
            .unwrap();
        assert_eq!(
            sql,
            "`items` | where (`name` like $1) and (`qty` > $2) | pick `id`, `name`, `qty` | sort `id` desc | skip 10 | take 5"
        );
        assert_eq!(
            params,
            vec![super::super::value::spyd_str("bolt%"), Value::I64(0)]
        );
    }
}
