//! Native non-blocking Tokio async ORM: [`AsyncDatabase`], [`AsyncTransaction`],
//! [`AsyncBoundQuery`], [`AsyncPreparedQuery`], [`AsyncSchemaManager`], and [`AsyncMigrator`].

use std::collections::BTreeMap;
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;

use spyd_core::types::datum::Value;
use spyd_wire::{Column, Response};

use crate::async_client::finish_pooled;
use crate::{
    AsyncClient, AsyncPool, Error, Options, PooledAsyncClient, PreparedStatement,
    is_transport_error,
};

use super::database::{
    build_delete_sql, build_get_by_pk_sql, build_insert_chunk_sql, build_save_sql, build_upsert_sql,
};
use super::expr::{Aggregate, Assignment, Expr, Order};
use super::migrations::{
    Migration, MigrationStatus, check_duplicates, delete_migration_sql, ensure_migrations_sql,
    insert_migration_sql, parse_applied_migrations_rows, select_applied_migrations_sql,
};
use super::model::Model;
use super::query::{Query, build_prepared_filtered_sql, is_prepared_expired, rows_from_columns};
use super::schema::{
    ModelSchema, SCHEMA_COLLECTION, SchemaChange, SyncOptions, destructive_sync_error, diff_schema,
    drop_schema_record_sql, ensure_schema_metadata_sql, get_schema_record_sql,
    is_idempotent_index_exists, parse_schema_record_row, upsert_schema_record_sql,
};
use super::value::{FromSpydValue, Timestamp, quote_identifier, spyd_str};

/// Asynchronous execution target implemented by [`AsyncDatabase`], [`AsyncTransaction`],
/// [`AsyncClient`], and [`PooledAsyncClient`].
pub trait AsyncExecutor: Send {
    fn query_with_columns<'a>(
        &'a mut self,
        sql: &'a str,
        params: &'a [Value],
    ) -> impl Future<Output = Result<(Vec<Column>, Vec<Vec<Value>>), Error>> + Send + 'a;

    fn execute<'a>(
        &'a mut self,
        sql: &'a str,
        params: &'a [Value],
    ) -> impl Future<Output = Result<u64, Error>> + Send + 'a;

    fn prepare<'a>(
        &'a mut self,
        sql: &'a str,
    ) -> impl Future<Output = Result<PreparedStatement, Error>> + Send + 'a;

    fn execute_prepared<'a>(
        &'a mut self,
        statement_id: u64,
        params: &'a [Value],
    ) -> impl Future<Output = Result<Response, Error>> + Send + 'a;

    fn close_prepared<'a>(
        &'a mut self,
        statement_id: u64,
    ) -> impl Future<Output = Result<bool, Error>> + Send + 'a;
}

impl<E: AsyncExecutor + ?Sized> AsyncExecutor for &mut E {
    fn query_with_columns<'a>(
        &'a mut self,
        sql: &'a str,
        params: &'a [Value],
    ) -> impl Future<Output = Result<(Vec<Column>, Vec<Vec<Value>>), Error>> + Send + 'a {
        (**self).query_with_columns(sql, params)
    }

    fn execute<'a>(
        &'a mut self,
        sql: &'a str,
        params: &'a [Value],
    ) -> impl Future<Output = Result<u64, Error>> + Send + 'a {
        (**self).execute(sql, params)
    }

    fn prepare<'a>(
        &'a mut self,
        sql: &'a str,
    ) -> impl Future<Output = Result<PreparedStatement, Error>> + Send + 'a {
        (**self).prepare(sql)
    }

    fn execute_prepared<'a>(
        &'a mut self,
        statement_id: u64,
        params: &'a [Value],
    ) -> impl Future<Output = Result<Response, Error>> + Send + 'a {
        (**self).execute_prepared(statement_id, params)
    }

    fn close_prepared<'a>(
        &'a mut self,
        statement_id: u64,
    ) -> impl Future<Output = Result<bool, Error>> + Send + 'a {
        (**self).close_prepared(statement_id)
    }
}

impl AsyncExecutor for AsyncClient {
    fn query_with_columns<'a>(
        &'a mut self,
        sql: &'a str,
        params: &'a [Value],
    ) -> impl Future<Output = Result<(Vec<Column>, Vec<Vec<Value>>), Error>> + Send + 'a {
        AsyncClient::query_with_columns(self, sql, params)
    }

    fn execute<'a>(
        &'a mut self,
        sql: &'a str,
        params: &'a [Value],
    ) -> impl Future<Output = Result<u64, Error>> + Send + 'a {
        AsyncClient::execute(self, sql, params)
    }

    fn prepare<'a>(
        &'a mut self,
        sql: &'a str,
    ) -> impl Future<Output = Result<PreparedStatement, Error>> + Send + 'a {
        AsyncClient::prepare(self, sql)
    }

    fn execute_prepared<'a>(
        &'a mut self,
        statement_id: u64,
        params: &'a [Value],
    ) -> impl Future<Output = Result<Response, Error>> + Send + 'a {
        AsyncClient::execute_prepared(self, statement_id, params)
    }

    fn close_prepared<'a>(
        &'a mut self,
        statement_id: u64,
    ) -> impl Future<Output = Result<bool, Error>> + Send + 'a {
        AsyncClient::close_prepared(self, statement_id)
    }
}

impl AsyncExecutor for PooledAsyncClient {
    fn query_with_columns<'a>(
        &'a mut self,
        sql: &'a str,
        params: &'a [Value],
    ) -> impl Future<Output = Result<(Vec<Column>, Vec<Vec<Value>>), Error>> + Send + 'a {
        AsyncClient::query_with_columns(self, sql, params)
    }

    fn execute<'a>(
        &'a mut self,
        sql: &'a str,
        params: &'a [Value],
    ) -> impl Future<Output = Result<u64, Error>> + Send + 'a {
        AsyncClient::execute(self, sql, params)
    }

    fn prepare<'a>(
        &'a mut self,
        sql: &'a str,
    ) -> impl Future<Output = Result<PreparedStatement, Error>> + Send + 'a {
        AsyncClient::prepare(self, sql)
    }

    fn execute_prepared<'a>(
        &'a mut self,
        statement_id: u64,
        params: &'a [Value],
    ) -> impl Future<Output = Result<Response, Error>> + Send + 'a {
        AsyncClient::execute_prepared(self, statement_id, params)
    }

    fn close_prepared<'a>(
        &'a mut self,
        statement_id: u64,
    ) -> impl Future<Output = Result<bool, Error>> + Send + 'a {
        AsyncClient::close_prepared(self, statement_id)
    }
}

impl AsyncExecutor for &AsyncDatabase {
    async fn query_with_columns(
        &mut self,
        sql: &str,
        params: &[Value],
    ) -> Result<(Vec<Column>, Vec<Vec<Value>>), Error> {
        let mut guard = self.pool.acquire().await?;
        let outcome = guard.query_with_columns(sql, params).await;
        finish_pooled(&mut guard, &outcome);
        outcome
    }

    async fn execute(&mut self, sql: &str, params: &[Value]) -> Result<u64, Error> {
        let mut guard = self.pool.acquire().await?;
        let outcome = guard.execute(sql, params).await;
        finish_pooled(&mut guard, &outcome);
        outcome
    }

    async fn prepare(&mut self, sql: &str) -> Result<PreparedStatement, Error> {
        let mut guard = self.pool.acquire().await?;
        let outcome = guard.prepare(sql).await;
        finish_pooled(&mut guard, &outcome);
        outcome
    }

    async fn execute_prepared(
        &mut self,
        statement_id: u64,
        params: &[Value],
    ) -> Result<Response, Error> {
        let mut guard = self.pool.acquire().await?;
        let outcome = guard.execute_prepared(statement_id, params).await;
        finish_pooled(&mut guard, &outcome);
        outcome
    }

    async fn close_prepared(&mut self, statement_id: u64) -> Result<bool, Error> {
        let mut guard = self.pool.acquire().await?;
        let outcome = guard.close_prepared(statement_id).await;
        finish_pooled(&mut guard, &outcome);
        outcome
    }
}

impl AsyncExecutor for AsyncDatabase {
    async fn query_with_columns(
        &mut self,
        sql: &str,
        params: &[Value],
    ) -> Result<(Vec<Column>, Vec<Vec<Value>>), Error> {
        let mut ref_self: &AsyncDatabase = self;
        ref_self.query_with_columns(sql, params).await
    }

    async fn execute(&mut self, sql: &str, params: &[Value]) -> Result<u64, Error> {
        let mut ref_self: &AsyncDatabase = self;
        ref_self.execute(sql, params).await
    }

    async fn prepare(&mut self, sql: &str) -> Result<PreparedStatement, Error> {
        let mut ref_self: &AsyncDatabase = self;
        ref_self.prepare(sql).await
    }

    async fn execute_prepared(
        &mut self,
        statement_id: u64,
        params: &[Value],
    ) -> Result<Response, Error> {
        let mut ref_self: &AsyncDatabase = self;
        ref_self.execute_prepared(statement_id, params).await
    }

    async fn close_prepared(&mut self, statement_id: u64) -> Result<bool, Error> {
        let mut ref_self: &AsyncDatabase = self;
        ref_self.close_prepared(statement_id).await
    }
}

/// Interactive asynchronous SpydWire `SPD2` database handle backed by an [`AsyncPool`].
///
/// Cloning [`AsyncDatabase`] is O(1) and shares the same bounded connection pool across tasks.
#[derive(Clone)]
pub struct AsyncDatabase {
    pool: AsyncPool,
}

impl AsyncDatabase {
    /// Open a pooled async ORM handle from a `spyddb://` or `spydwire://` DSN.
    pub fn connect(dsn: &str) -> Result<Self, Error> {
        Ok(Self {
            pool: AsyncPool::new(dsn, 16, 8)?,
        })
    }

    /// Open a pooled async ORM handle from explicit [`Options`] and pool bounds.
    pub fn with_options(options: Options, max_open: usize, max_idle: usize) -> Self {
        Self {
            pool: AsyncPool::with_options(options, max_open, max_idle),
        }
    }

    /// Wrap an existing [`AsyncPool`].
    pub fn from_pool(pool: AsyncPool) -> Self {
        Self { pool }
    }

    /// Underlying asynchronous connection pool.
    pub fn pool(&self) -> &AsyncPool {
        &self.pool
    }

    /// Ping the server on a pooled connection.
    pub async fn ping(&self) -> Result<(), Error> {
        self.pool.ping().await
    }

    /// Check out one dedicated connection inside an interactive transaction.
    ///
    /// Call [`AsyncTransaction::commit`] or [`AsyncTransaction::rollback`]. Dropping an
    /// uncommitted [`AsyncTransaction`] marks its underlying socket dirty and closes it cleanly
    /// so the server aborts the transaction without returning a dirty session to the pool.
    pub async fn begin(&self) -> Result<AsyncTransaction, Error> {
        let mut client = self.pool.acquire().await?;
        if let Err(err) = client.begin().await {
            if is_transport_error(&err) {
                client.mark_dirty();
            }
            return Err(err);
        }
        Ok(AsyncTransaction {
            client: Some(client),
            active: true,
        })
    }

    /// Execute an async closure inside an interactive transaction, committing on `Ok` and
    /// rolling back explicitly on `Err`.
    pub async fn transaction<T, F>(&self, f: F) -> Result<T, Error>
    where
        F: for<'a> FnOnce(
            &'a mut AsyncTransaction,
        ) -> Pin<Box<dyn Future<Output = Result<T, Error>> + Send + 'a>>,
    {
        let mut tx = self.begin().await?;
        let outcome = f(&mut tx).await;
        match outcome {
            Ok(value) => {
                tx.commit().await?;
                Ok(value)
            }
            Err(err) => {
                let _ = tx.rollback().await;
                Err(err)
            }
        }
    }

    pub async fn create_all(&self, schemas: &[ModelSchema]) -> Result<Vec<SchemaChange>, Error> {
        let mut exec = self;
        AsyncSchemaManager::new(&mut exec).create_all(schemas).await
    }

    pub async fn diff(
        &self,
        schemas: &[ModelSchema],
    ) -> Result<(Vec<SchemaChange>, Vec<SchemaChange>), Error> {
        let mut exec = self;
        AsyncSchemaManager::new(&mut exec).diff(schemas).await
    }

    pub async fn sync(
        &self,
        schemas: &[ModelSchema],
        options: SyncOptions,
    ) -> Result<Vec<SchemaChange>, Error> {
        let mut exec = self;
        AsyncSchemaManager::new(&mut exec)
            .sync(schemas, options)
            .await
    }

    pub async fn drop_all(&self, schemas: &[ModelSchema]) -> Result<Vec<SchemaChange>, Error> {
        let mut exec = self;
        AsyncSchemaManager::new(&mut exec).drop_all(schemas).await
    }

    pub fn migrator(&self) -> AsyncMigrator<&AsyncDatabase> {
        AsyncMigrator::new(self)
    }

    pub fn query<M: Model>(&self) -> AsyncBoundQuery<M, &AsyncDatabase> {
        AsyncBoundQuery::new(self)
    }

    pub async fn create<M: Model>(&self, model: &M) -> Result<M, Error> {
        let mut exec = self;
        create_one_async(&mut exec, model).await
    }

    pub async fn create_many<M: Model>(&self, models: &[M]) -> Result<Vec<M>, Error> {
        let mut exec = self;
        create_many_async(&mut exec, models).await
    }

    pub async fn get<M: Model>(&self, pk: M::PrimaryKey) -> Result<Option<M>, Error> {
        let mut exec = self;
        get_by_pk_async(&mut exec, pk).await
    }

    pub async fn require<M: Model>(&self, pk: M::PrimaryKey) -> Result<M, Error> {
        self.get::<M>(pk).await?.ok_or(Error::NoResult)
    }

    pub async fn save<M: Model>(&self, model: &M) -> Result<M, Error> {
        let mut exec = self;
        save_model_async(&mut exec, model).await
    }

    pub async fn upsert<M: Model>(&self, model: &M, on: &[&str]) -> Result<M, Error> {
        let mut exec = self;
        upsert_model_async(&mut exec, model, on).await
    }

    pub async fn delete<M: Model>(&self, model: &M) -> Result<u64, Error> {
        let mut exec = self;
        delete_model_async(&mut exec, model).await
    }
}

/// Active asynchronous transaction holding one dedicated pooled connection.
pub struct AsyncTransaction {
    client: Option<PooledAsyncClient>,
    active: bool,
}

impl AsyncTransaction {
    pub fn query<M: Model>(&mut self) -> AsyncBoundQuery<M, &mut Self> {
        AsyncBoundQuery::new(self)
    }

    pub async fn create<M: Model>(&mut self, model: &M) -> Result<M, Error> {
        create_one_async(self, model).await
    }

    pub async fn create_many<M: Model>(&mut self, models: &[M]) -> Result<Vec<M>, Error> {
        create_many_async(self, models).await
    }

    pub async fn get<M: Model>(&mut self, pk: M::PrimaryKey) -> Result<Option<M>, Error> {
        get_by_pk_async(self, pk).await
    }

    pub async fn require<M: Model>(&mut self, pk: M::PrimaryKey) -> Result<M, Error> {
        self.get::<M>(pk).await?.ok_or(Error::NoResult)
    }

    pub async fn save<M: Model>(&mut self, model: &M) -> Result<M, Error> {
        save_model_async(self, model).await
    }

    pub async fn upsert<M: Model>(&mut self, model: &M, on: &[&str]) -> Result<M, Error> {
        upsert_model_async(self, model, on).await
    }

    pub async fn delete<M: Model>(&mut self, model: &M) -> Result<u64, Error> {
        delete_model_async(self, model).await
    }

    pub fn migrator(&mut self) -> AsyncMigrator<&mut Self> {
        AsyncMigrator::new(self)
    }

    pub async fn create_all(
        &mut self,
        schemas: &[ModelSchema],
    ) -> Result<Vec<SchemaChange>, Error> {
        AsyncSchemaManager::new(self).create_all(schemas).await
    }

    /// Commit this transaction and return the underlying connection to the pool.
    pub async fn commit(&mut self) -> Result<(), Error> {
        let Some(client) = self.client.as_mut() else {
            return Err(Error::Protocol(
                "transaction is already finished".to_owned(),
            ));
        };
        self.active = false;
        let res = client.commit().await;
        if let Some(mut taken) = self.client.take() {
            finish_pooled(&mut taken, &res);
        }
        res
    }

    /// Roll back this transaction cleanly and return healthy connections to the pool.
    pub async fn rollback(&mut self) -> Result<(), Error> {
        let Some(client) = self.client.as_mut() else {
            return Ok(());
        };
        self.active = false;
        let res = client.rollback().await;
        if let Some(mut taken) = self.client.take() {
            finish_pooled(&mut taken, &res);
        }
        res
    }
}

impl Drop for AsyncTransaction {
    fn drop(&mut self) {
        if let Some(mut client) = self.client.take()
            && self.active
        {
            // Dropping an uncommitted async transaction cannot await `rollback()`,
            // so close the socket cleanly rather than leaking an open transaction
            // back into the pool; server TCP cleanup aborts the uncommitted tx.
            client.mark_dirty();
        }
    }
}

impl AsyncExecutor for AsyncTransaction {
    async fn query_with_columns(
        &mut self,
        sql: &str,
        params: &[Value],
    ) -> Result<(Vec<Column>, Vec<Vec<Value>>), Error> {
        let client = self
            .client
            .as_mut()
            .ok_or_else(|| Error::Protocol("transaction has finished".to_owned()))?;
        let res = client.query_with_columns(sql, params).await;
        finish_pooled(client, &res);
        res
    }

    async fn execute(&mut self, sql: &str, params: &[Value]) -> Result<u64, Error> {
        let client = self
            .client
            .as_mut()
            .ok_or_else(|| Error::Protocol("transaction has finished".to_owned()))?;
        let res = client.execute(sql, params).await;
        finish_pooled(client, &res);
        res
    }

    async fn prepare(&mut self, sql: &str) -> Result<PreparedStatement, Error> {
        let client = self
            .client
            .as_mut()
            .ok_or_else(|| Error::Protocol("transaction has finished".to_owned()))?;
        let res = client.prepare(sql).await;
        finish_pooled(client, &res);
        res
    }

    async fn execute_prepared(
        &mut self,
        statement_id: u64,
        params: &[Value],
    ) -> Result<Response, Error> {
        let client = self
            .client
            .as_mut()
            .ok_or_else(|| Error::Protocol("transaction has finished".to_owned()))?;
        let res = client.execute_prepared(statement_id, params).await;
        finish_pooled(client, &res);
        res
    }

    async fn close_prepared(&mut self, statement_id: u64) -> Result<bool, Error> {
        let client = self
            .client
            .as_mut()
            .ok_or_else(|| Error::Protocol("transaction has finished".to_owned()))?;
        let res = client.close_prepared(statement_id).await;
        finish_pooled(client, &res);
        res
    }
}

/// Asynchronous query bound to an [`AsyncExecutor`].
pub struct AsyncBoundQuery<M: Model, E: AsyncExecutor> {
    inner: Query<M>,
    exec: E,
}

impl<M: Model, E: AsyncExecutor> AsyncBoundQuery<M, E> {
    pub fn new(exec: E) -> Self {
        Self {
            inner: Query::new(),
            exec,
        }
    }

    pub fn from_query(query: Query<M>, exec: E) -> Self {
        Self { inner: query, exec }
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

    pub async fn all(mut self) -> Result<Vec<M>, Error> {
        if self.inner.returns_rows_not_models() {
            return Err(Error::Schema(
                "projected/aggregated queries return rows(); call rows()".to_owned(),
            ));
        }
        let (sql, params) = self.inner.to_spydql()?;
        let (_, rows) = self.exec.query_with_columns(&sql, &params).await?;
        rows.iter().map(|r| M::from_row(r)).collect()
    }

    pub async fn first(mut self) -> Result<Option<M>, Error> {
        self.inner = self.inner.limit(1);
        Ok(self.all().await?.into_iter().next())
    }

    pub async fn one(mut self) -> Result<M, Error> {
        self.inner = self.inner.limit(2);
        let mut rows = self.all().await?;
        match rows.len() {
            0 => Err(Error::NoResult),
            1 => Ok(rows.remove(0)),
            n => Err(Error::MultipleResults(n)),
        }
    }

    pub async fn rows(mut self) -> Result<Vec<BTreeMap<String, Value>>, Error> {
        let (sql, params) = self.inner.to_spydql()?;
        let (cols, rows) = self.exec.query_with_columns(&sql, &params).await?;
        Ok(rows_from_columns(&cols, rows))
    }

    pub async fn count(mut self) -> Result<u64, Error> {
        let (sql, params) = self.inner.count_sql()?;
        let (_, rows) = self.exec.query_with_columns(&sql, &params).await?;
        let cell = rows
            .first()
            .and_then(|r| r.first())
            .ok_or(Error::NoResult)?;
        u64::from_spyd_value(cell)
    }

    pub async fn exists(mut self) -> Result<bool, Error> {
        let one = self.inner.clone().limit(1);
        if self.inner.returns_rows_not_models() {
            let (sql, params) = one.to_spydql()?;
            let (_, rows) = self.exec.query_with_columns(&sql, &params).await?;
            Ok(!rows.is_empty())
        } else {
            let (sql, params) = one.count_sql()?;
            let (_, rows) = self.exec.query_with_columns(&sql, &params).await?;
            let cell = rows
                .first()
                .and_then(|r| r.first())
                .ok_or(Error::NoResult)?;
            Ok(u64::from_spyd_value(cell)? > 0)
        }
    }

    pub async fn explain(mut self, analyze: bool) -> Result<Vec<String>, Error> {
        let (stmt, params) = self.inner.explain_sql(analyze)?;
        let (_, rows) = self.exec.query_with_columns(&stmt, &params).await?;
        rows.iter()
            .filter_map(|r| r.first())
            .map(String::from_spyd_value)
            .collect()
    }

    pub async fn update(mut self, assignments: &[Assignment]) -> Result<u64, Error> {
        let (sql, params) = self.inner.update_sql(assignments)?;
        self.exec.execute(&sql, &params).await
    }

    pub async fn delete(mut self) -> Result<u64, Error> {
        let (sql, params) = self.inner.delete_sql()?;
        self.exec.execute(&sql, &params).await
    }

    pub async fn prepare(mut self) -> Result<AsyncPreparedQuery<M>, Error> {
        let (sql, _) = self.inner.to_spydql()?;
        AsyncPreparedQuery::prepare(&mut self.exec, sql).await
    }
}

impl<M: Model> Query<M> {
    /// Bind this detached query to an [`AsyncExecutor`] for non-blocking execution.
    pub fn bind_async<E: AsyncExecutor>(&self, exec: E) -> AsyncBoundQuery<M, E> {
        AsyncBoundQuery::from_query(self.clone(), exec)
    }
}

/// Asynchronous prepared SpydWire `SPD2` query handle for [`Model`] `M` with DDL auto-reprepare.
#[derive(Debug)]
pub struct AsyncPreparedQuery<M: Model> {
    statement_id: u64,
    sql: String,
    read_only: bool,
    _marker: PhantomData<fn() -> M>,
}

impl<M: Model> AsyncPreparedQuery<M> {
    /// Prepare an explicit SpydQL query template asynchronously.
    pub async fn prepare<E: AsyncExecutor + ?Sized>(
        exec: &mut E,
        sql: impl Into<String>,
    ) -> Result<Self, Error> {
        let sql = sql.into();
        let stmt = exec.prepare(&sql).await?;
        Ok(Self {
            statement_id: stmt.id,
            sql,
            read_only: stmt.read_only,
            _marker: PhantomData,
        })
    }

    /// Build a parameterized prepared query over all fields of `M`:
    /// `collection | where <filter_template> [| sort ...] | pick <all model fields>`.
    pub async fn prepare_filtered<E: AsyncExecutor + ?Sized>(
        exec: &mut E,
        filter_clause: &str,
        order: Option<Order>,
    ) -> Result<Self, Error> {
        let sql = build_prepared_filtered_sql::<M>(filter_clause, order)?;
        Self::prepare(exec, sql).await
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
    pub async fn query<E: AsyncExecutor + ?Sized>(
        &mut self,
        exec: &mut E,
        params: &[Value],
    ) -> Result<Vec<M>, Error> {
        let resp = match exec.execute_prepared(self.statement_id, params).await {
            Ok(resp) => resp,
            Err(Error::Query(msg)) if is_prepared_expired(&msg) => {
                let refreshed = exec.prepare(&self.sql).await?;
                self.statement_id = refreshed.id;
                self.read_only = refreshed.read_only;
                exec.execute_prepared(self.statement_id, params).await?
            }
            Err(err) => return Err(err),
        };
        match resp {
            Response::Result { rows, .. } => rows.iter().map(|r| M::from_row(r)).collect(),
            other => Err(Error::Protocol(format!("{other:?}"))),
        }
    }

    /// Release the server-side prepared statement handle cleanly.
    pub async fn close<E: AsyncExecutor + ?Sized>(self, exec: &mut E) -> Result<bool, Error> {
        exec.close_prepared(self.statement_id).await
    }
}

/// Asynchronous manager for `_spyd_orm_schema`, `create_all`, `diff`, `sync`, and `drop_all`.
pub struct AsyncSchemaManager<E: AsyncExecutor> {
    executor: E,
}

impl<E: AsyncExecutor> AsyncSchemaManager<E> {
    pub fn new(executor: E) -> Self {
        Self { executor }
    }

    pub async fn ensure_metadata(&mut self) -> Result<(), Error> {
        let sql = ensure_schema_metadata_sql()?;
        self.executor.execute(&sql, &[]).await?;
        Ok(())
    }

    async fn record(
        &mut self,
        collection: &str,
    ) -> Result<Option<(u64, serde_json::Value)>, Error> {
        let sql = get_schema_record_sql()?;
        let params = [spyd_str(collection)];
        let (_, rows) = self.executor.query_with_columns(&sql, &params).await?;
        let Some(row) = rows.first() else {
            return Ok(None);
        };
        Ok(Some(parse_schema_record_row(row)?))
    }

    async fn store(
        &mut self,
        schema: &ModelSchema,
        definition: serde_json::Value,
    ) -> Result<(), Error> {
        let revision = match self.record(schema.collection).await? {
            Some((rev, _)) => rev + 1,
            None => 1,
        };
        let sql = upsert_schema_record_sql()?;
        let params = [
            spyd_str(schema.collection),
            Value::U64(revision),
            Value::Json(definition),
            Value::Timestamp(Timestamp::now_utc().0),
        ];
        self.executor.execute(&sql, &params).await?;
        Ok(())
    }

    pub async fn create_all(
        &mut self,
        schemas: &[ModelSchema],
    ) -> Result<Vec<SchemaChange>, Error> {
        self.ensure_metadata().await?;
        let mut applied = Vec::new();
        for schema in schemas {
            let def = schema.to_definition_json()?;
            let statements = schema.create_statements()?;
            for change in statements {
                match self.executor.execute(&change.statement, &[]).await {
                    Ok(_) => applied.push(change),
                    Err(Error::Query(msg)) if is_idempotent_index_exists(&change, &msg) => {}
                    Err(err) => return Err(err),
                }
            }
            if self.record(schema.collection).await?.is_none() {
                self.store(schema, def).await?;
            }
        }
        Ok(applied)
    }

    pub async fn diff(
        &mut self,
        schemas: &[ModelSchema],
    ) -> Result<(Vec<SchemaChange>, Vec<SchemaChange>), Error> {
        self.ensure_metadata().await?;
        let mut safe = Vec::new();
        let mut destructive = Vec::new();
        for schema in schemas {
            match self.record(schema.collection).await? {
                None => safe.extend(schema.create_statements()?),
                Some((_, existing)) => {
                    let (s, d) = diff_schema(schema, &existing)?;
                    safe.extend(s);
                    destructive.extend(d);
                }
            }
        }
        Ok((safe, destructive))
    }

    pub async fn sync(
        &mut self,
        schemas: &[ModelSchema],
        options: SyncOptions,
    ) -> Result<Vec<SchemaChange>, Error> {
        let (safe, destructive) = self.diff(schemas).await?;
        if !destructive.is_empty() && !options.allow_destructive {
            return Err(destructive_sync_error(&destructive));
        }
        let mut applied = Vec::new();
        for change in destructive.into_iter().chain(safe) {
            match self.executor.execute(&change.statement, &[]).await {
                Ok(_) => applied.push(change),
                Err(Error::Query(msg)) if is_idempotent_index_exists(&change, &msg) => {}
                Err(err) => return Err(err),
            }
        }
        for schema in schemas {
            let def = schema.to_definition_json()?;
            self.store(schema, def).await?;
        }
        Ok(applied)
    }

    pub async fn drop_all(&mut self, schemas: &[ModelSchema]) -> Result<Vec<SchemaChange>, Error> {
        self.ensure_metadata().await?;
        let mut dropped = Vec::new();
        let del = drop_schema_record_sql()?;
        let _keep = SCHEMA_COLLECTION;
        for schema in schemas {
            let stmt = format!(
                "drop collection if exists {}",
                quote_identifier(schema.collection)?
            );
            self.executor.execute(&stmt, &[]).await?;
            let params = [spyd_str(schema.collection)];
            self.executor.execute(&del, &params).await?;
            dropped.push(SchemaChange {
                model: schema.collection.to_owned(),
                action: "drop collection",
                statement: stmt,
            });
        }
        Ok(dropped)
    }
}

/// Asynchronous runner for checksummed forward (`up`) and reverse (`down`) migrations.
pub struct AsyncMigrator<E: AsyncExecutor> {
    executor: E,
}

impl<E: AsyncExecutor> AsyncMigrator<E> {
    pub fn new(executor: E) -> Self {
        Self { executor }
    }

    pub async fn ensure(&mut self) -> Result<(), Error> {
        let sql = ensure_migrations_sql()?;
        self.executor.execute(&sql, &[]).await?;
        Ok(())
    }

    pub async fn applied(&mut self) -> Result<BTreeMap<String, String>, Error> {
        self.ensure().await?;
        let sql = select_applied_migrations_sql()?;
        let (_, rows) = self.executor.query_with_columns(&sql, &[]).await?;
        parse_applied_migrations_rows(&rows)
    }

    pub async fn status(
        &mut self,
        migrations: &[Migration],
    ) -> Result<Vec<MigrationStatus>, Error> {
        check_duplicates(migrations)?;
        let applied = self.applied().await?;
        Ok(migrations
            .iter()
            .map(|m| MigrationStatus {
                id: m.id.clone(),
                applied: applied.contains_key(&m.id),
            })
            .collect())
    }

    pub async fn up(
        &mut self,
        migrations: &[Migration],
        target: Option<&str>,
    ) -> Result<Vec<String>, Error> {
        check_duplicates(migrations)?;
        let applied = self.applied().await?;
        let record_sql = insert_migration_sql()?;
        let mut ran = Vec::new();
        for m in migrations {
            let sum = m.checksum();
            if let Some(recorded) = applied.get(&m.id) {
                if recorded != &sum {
                    return Err(Error::Schema(format!(
                        "migration `{}` was modified after application (recorded {}, now {})",
                        m.id,
                        &recorded[..recorded.len().min(12)],
                        &sum[..sum.len().min(12)]
                    )));
                }
                if target == Some(m.id.as_str()) {
                    break;
                }
                continue;
            }
            if m.up.is_empty() {
                return Err(Error::Schema(format!(
                    "migration `{}` has no up statements",
                    m.id
                )));
            }
            for stmt in &m.up {
                self.executor.execute(stmt, &[]).await?;
            }
            let params = [
                spyd_str(&m.id),
                spyd_str(&sum),
                Value::Timestamp(Timestamp::now_utc().0),
            ];
            self.executor.execute(&record_sql, &params).await?;
            ran.push(m.id.clone());
            if target == Some(m.id.as_str()) {
                break;
            }
        }
        Ok(ran)
    }

    pub async fn down(
        &mut self,
        migrations: &[Migration],
        steps: usize,
    ) -> Result<Vec<String>, Error> {
        if steps == 0 {
            return Ok(Vec::new());
        }
        check_duplicates(migrations)?;
        let applied = self.applied().await?;
        let del = delete_migration_sql()?;
        let mut rolled_back = Vec::new();
        for m in migrations.iter().rev() {
            if !applied.contains_key(&m.id) {
                continue;
            }
            if m.down.is_empty() {
                return Err(Error::Schema(format!(
                    "migration `{}` has no down statements",
                    m.id
                )));
            }
            for stmt in &m.down {
                self.executor.execute(stmt, &[]).await?;
            }
            let params = [spyd_str(&m.id)];
            self.executor.execute(&del, &params).await?;
            rolled_back.push(m.id.clone());
            if rolled_back.len() >= steps {
                break;
            }
        }
        Ok(rolled_back)
    }
}

pub async fn create_one_async<E: AsyncExecutor + ?Sized, M: Model>(
    exec: &mut E,
    model: &M,
) -> Result<M, Error> {
    let mut rows = create_many_async(exec, std::slice::from_ref(model)).await?;
    rows.pop().ok_or(Error::NoResult)
}

pub async fn create_many_async<E: AsyncExecutor + ?Sized, M: Model>(
    exec: &mut E,
    models: &[M],
) -> Result<Vec<M>, Error> {
    if models.is_empty() {
        return Ok(Vec::new());
    }
    let mut batches = Vec::new();
    for chunk in models.chunks(500) {
        batches.push(build_insert_chunk_sql(chunk)?);
    }
    let mut created = Vec::with_capacity(models.len());
    for (sql, params) in batches {
        let (_, rows) = exec.query_with_columns(&sql, &params).await?;
        for row in rows {
            created.push(M::from_row(&row)?);
        }
    }
    Ok(created)
}

pub async fn get_by_pk_async<E: AsyncExecutor + ?Sized, M: Model>(
    exec: &mut E,
    pk: M::PrimaryKey,
) -> Result<Option<M>, Error> {
    let (sql, params) = build_get_by_pk_sql::<M>(pk)?;
    let (_, rows) = exec.query_with_columns(&sql, &params).await?;
    match rows.first() {
        Some(row) => Ok(Some(M::from_row(row)?)),
        None => Ok(None),
    }
}

pub async fn save_model_async<E: AsyncExecutor + ?Sized, M: Model>(
    exec: &mut E,
    model: &M,
) -> Result<M, Error> {
    let Some(pk) = model.primary_key() else {
        return create_one_async(exec, model).await;
    };
    let Some((sql, params)) = build_save_sql(model)? else {
        return get_by_pk_async(exec, pk).await?.ok_or(Error::NoResult);
    };
    let (_, rows) = exec.query_with_columns(&sql, &params).await?;
    let row = rows.first().ok_or(Error::NoResult)?;
    M::from_row(row)
}

pub async fn upsert_model_async<E: AsyncExecutor + ?Sized, M: Model>(
    exec: &mut E,
    model: &M,
    on: &[&str],
) -> Result<M, Error> {
    let (sql, params) = build_upsert_sql(model, on)?;
    let (_, rows) = exec.query_with_columns(&sql, &params).await?;
    let row = rows.first().ok_or(Error::NoResult)?;
    M::from_row(row)
}

pub async fn delete_model_async<E: AsyncExecutor + ?Sized, M: Model>(
    exec: &mut E,
    model: &M,
) -> Result<u64, Error> {
    let (sql, params) = build_delete_sql(model)?;
    exec.execute(&sql, &params).await
}
