//! Database pool handle, `Executor` trait, CRUD helpers, and RAII interactive transactions.

use spyd_core::types::datum::Value;
use spyd_wire::{Column, Response};

use crate::{Client, Error, Options, Pool, PreparedStatement};

use super::expr::Binder;
use super::migrations::Migrator;
use super::model::Model;
use super::query::BoundQuery;
use super::schema::{ModelSchema, SchemaChange, SchemaManager, SyncOptions};
use super::value::{IntoSpydValue, quote_identifier};

/// Execution target implemented by [`Database`], [`Transaction`], and [`Client`].
pub trait Executor {
    fn query_with_columns(
        &mut self,
        sql: &str,
        params: &[Value],
    ) -> Result<(Vec<Column>, Vec<Vec<Value>>), Error>;

    fn execute(&mut self, sql: &str, params: &[Value]) -> Result<u64, Error>;

    fn prepare(&mut self, sql: &str) -> Result<PreparedStatement, Error>;

    fn execute_prepared(
        &mut self,
        statement_id: u64,
        params: &[Value],
    ) -> Result<Response, Error>;

    fn close_prepared(&mut self, statement_id: u64) -> Result<bool, Error>;
}

impl Executor for Client {
    fn query_with_columns(
        &mut self,
        sql: &str,
        params: &[Value],
    ) -> Result<(Vec<Column>, Vec<Vec<Value>>), Error> {
        Client::query_with_columns(self, sql, params)
    }

    fn execute(&mut self, sql: &str, params: &[Value]) -> Result<u64, Error> {
        Client::execute(self, sql, params)
    }

    fn prepare(&mut self, sql: &str) -> Result<PreparedStatement, Error> {
        Client::prepare(self, sql)
    }

    fn execute_prepared(
        &mut self,
        statement_id: u64,
        params: &[Value],
    ) -> Result<Response, Error> {
        Client::execute_prepared(self, statement_id, params)
    }

    fn close_prepared(&mut self, statement_id: u64) -> Result<bool, Error> {
        Client::close_prepared(self, statement_id)
    }
}

/// Interactive SpydWire `SPD2` database handle backed by a bounded connection [`Pool`].
pub struct Database {
    pool: Pool,
}

impl Database {
    /// Open a pooled ORM handle from a `spyddb://` or `spydwire://` DSN.
    pub fn connect(dsn: &str) -> Result<Self, Error> {
        Ok(Self {
            pool: Pool::new(dsn, 16, 8)?,
        })
    }

    /// Open a pooled ORM handle from explicit [`Options`] and pool bounds.
    pub fn with_options(options: Options, max_open: usize, max_idle: usize) -> Self {
        Self {
            pool: Pool::with_options(options, max_open, max_idle),
        }
    }

    /// Wrap an existing [`Pool`].
    pub fn from_pool(pool: Pool) -> Self {
        Self { pool }
    }

    pub fn pool(&self) -> &Pool {
        &self.pool
    }

    pub fn ping(&mut self) -> Result<(), Error> {
        self.pool.with_client(Client::ping)
    }

    /// Check out one dedicated connection in an interactive transaction.
    ///
    /// Dropping an uncommitted [`Transaction`] automatically issues `rollback()`.
    pub fn begin(&self) -> Result<Transaction<'_>, Error> {
        let mut client = self.pool.acquire()?;
        if let Err(err) = client.begin() {
            if matches!(err, Error::Io(_) | Error::Protocol(_) | Error::Connect(_)) {
                self.pool.discard(client);
            } else {
                self.pool.release(client);
            }
            return Err(err);
        }
        Ok(Transaction {
            pool: &self.pool,
            client: Some(client),
            active: true,
        })
    }

    /// Run `f` inside an interactive transaction, committing on `Ok` and rolling back on `Err`.
    pub fn transaction<T>(
        &self,
        f: impl FnOnce(&mut Transaction<'_>) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let mut tx = self.begin()?;
        let outcome = f(&mut tx);
        match outcome {
            Ok(value) => {
                tx.commit()?;
                Ok(value)
            }
            Err(err) => {
                let _ = tx.rollback();
                Err(err)
            }
        }
    }

    pub fn create_all(&mut self, schemas: &[ModelSchema]) -> Result<Vec<SchemaChange>, Error> {
        SchemaManager::new(self).create_all(schemas)
    }

    pub fn diff(
        &mut self,
        schemas: &[ModelSchema],
    ) -> Result<(Vec<SchemaChange>, Vec<SchemaChange>), Error> {
        SchemaManager::new(self).diff(schemas)
    }

    pub fn sync(
        &mut self,
        schemas: &[ModelSchema],
        options: SyncOptions,
    ) -> Result<Vec<SchemaChange>, Error> {
        SchemaManager::new(self).sync(schemas, options)
    }

    pub fn drop_all(&mut self, schemas: &[ModelSchema]) -> Result<Vec<SchemaChange>, Error> {
        SchemaManager::new(self).drop_all(schemas)
    }

    pub fn migrator(&mut self) -> Migrator<'_, Self> {
        Migrator::new(self)
    }

    pub fn query<M: Model>(&mut self) -> BoundQuery<'_, M, Self> {
        BoundQuery::new(self)
    }

    pub fn create<M: Model>(&mut self, model: &M) -> Result<M, Error> {
        create_one(self, model)
    }

    pub fn create_many<M: Model>(&mut self, models: &[M]) -> Result<Vec<M>, Error> {
        create_many(self, models)
    }

    pub fn get<M: Model>(&mut self, pk: M::PrimaryKey) -> Result<Option<M>, Error> {
        get_by_pk(self, pk)
    }

    pub fn require<M: Model>(&mut self, pk: M::PrimaryKey) -> Result<M, Error> {
        get_by_pk(self, pk)?.ok_or(Error::NoResult)
    }

    pub fn save<M: Model>(&mut self, model: &M) -> Result<M, Error> {
        save_model(self, model)
    }

    pub fn upsert<M: Model>(&mut self, model: &M, on: &[&str]) -> Result<M, Error> {
        upsert_model(self, model, on)
    }

    pub fn delete<M: Model>(&mut self, model: &M) -> Result<u64, Error> {
        delete_model(self, model)
    }
}

impl Executor for Database {
    fn query_with_columns(
        &mut self,
        sql: &str,
        params: &[Value],
    ) -> Result<(Vec<Column>, Vec<Vec<Value>>), Error> {
        self.pool
            .with_client(|c| Client::query_with_columns(c, sql, params))
    }

    fn execute(&mut self, sql: &str, params: &[Value]) -> Result<u64, Error> {
        self.pool.with_client(|c| Client::execute(c, sql, params))
    }

    fn prepare(&mut self, sql: &str) -> Result<PreparedStatement, Error> {
        self.pool.with_client(|c| Client::prepare(c, sql))
    }

    fn execute_prepared(
        &mut self,
        statement_id: u64,
        params: &[Value],
    ) -> Result<Response, Error> {
        self.pool
            .with_client(|c| Client::execute_prepared(c, statement_id, params))
    }

    fn close_prepared(&mut self, statement_id: u64) -> Result<bool, Error> {
        self.pool
            .with_client(|c| Client::close_prepared(c, statement_id))
    }
}

/// Active interactive transaction holding a checked-out connection until `commit`, `rollback`, or `Drop`.
pub struct Transaction<'a> {
    pool: &'a Pool,
    client: Option<Client>,
    active: bool,
}

impl<'a> Transaction<'a> {
    pub fn query<M: Model>(&mut self) -> BoundQuery<'_, M, Self> {
        BoundQuery::new(self)
    }

    pub fn create<M: Model>(&mut self, model: &M) -> Result<M, Error> {
        create_one(self, model)
    }

    pub fn create_many<M: Model>(&mut self, models: &[M]) -> Result<Vec<M>, Error> {
        create_many(self, models)
    }

    pub fn get<M: Model>(&mut self, pk: M::PrimaryKey) -> Result<Option<M>, Error> {
        get_by_pk(self, pk)
    }

    pub fn save<M: Model>(&mut self, model: &M) -> Result<M, Error> {
        save_model(self, model)
    }

    pub fn upsert<M: Model>(&mut self, model: &M, on: &[&str]) -> Result<M, Error> {
        upsert_model(self, model, on)
    }

    pub fn delete<M: Model>(&mut self, model: &M) -> Result<u64, Error> {
        delete_model(self, model)
    }

    pub fn migrator(&mut self) -> Migrator<'_, Self> {
        Migrator::new(self)
    }

    pub fn create_all(&mut self, schemas: &[ModelSchema]) -> Result<Vec<SchemaChange>, Error> {
        SchemaManager::new(self).create_all(schemas)
    }

    pub fn commit(&mut self) -> Result<(), Error> {
        let Some(client) = self.client.as_mut() else {
            return Err(Error::Protocol("transaction is already finished".to_owned()));
        };
        self.active = false;
        let res = client.commit();
        let taken = self.client.take().expect("checked");
        if matches!(
            res,
            Err(Error::Io(_) | Error::Protocol(_) | Error::Connect(_))
        ) {
            self.pool.discard(taken);
        } else {
            self.pool.release(taken);
        }
        res
    }

    pub fn rollback(&mut self) -> Result<(), Error> {
        let Some(client) = self.client.as_mut() else {
            return Ok(());
        };
        self.active = false;
        let res = client.rollback();
        let taken = self.client.take().expect("checked");
        if matches!(
            res,
            Err(Error::Io(_) | Error::Protocol(_) | Error::Connect(_))
        ) {
            self.pool.discard(taken);
        } else {
            self.pool.release(taken);
        }
        res
    }
}

impl Drop for Transaction<'_> {
    fn drop(&mut self) {
        if let Some(mut client) = self.client.take() {
            if self.active {
                if client.rollback().is_ok() {
                    self.pool.release(client);
                } else {
                    self.pool.discard(client);
                }
            } else {
                self.pool.release(client);
            }
        }
    }
}

impl Executor for Transaction<'_> {
    fn query_with_columns(
        &mut self,
        sql: &str,
        params: &[Value],
    ) -> Result<(Vec<Column>, Vec<Vec<Value>>), Error> {
        let client = self
            .client
            .as_mut()
            .ok_or_else(|| Error::Protocol("transaction has finished".to_owned()))?;
        client.query_with_columns(sql, params)
    }

    fn execute(&mut self, sql: &str, params: &[Value]) -> Result<u64, Error> {
        let client = self
            .client
            .as_mut()
            .ok_or_else(|| Error::Protocol("transaction has finished".to_owned()))?;
        client.execute(sql, params)
    }

    fn prepare(&mut self, sql: &str) -> Result<PreparedStatement, Error> {
        let client = self
            .client
            .as_mut()
            .ok_or_else(|| Error::Protocol("transaction has finished".to_owned()))?;
        client.prepare(sql)
    }

    fn execute_prepared(
        &mut self,
        statement_id: u64,
        params: &[Value],
    ) -> Result<Response, Error> {
        let client = self
            .client
            .as_mut()
            .ok_or_else(|| Error::Protocol("transaction has finished".to_owned()))?;
        client.execute_prepared(statement_id, params)
    }

    fn close_prepared(&mut self, statement_id: u64) -> Result<bool, Error> {
        let client = self
            .client
            .as_mut()
            .ok_or_else(|| Error::Protocol("transaction has finished".to_owned()))?;
        client.close_prepared(statement_id)
    }
}

pub(crate) fn build_insert_chunk_sql<M: Model>(chunk: &[M]) -> Result<(String, Vec<Value>), Error> {
    let schema = M::schema();
    let returned: Result<Vec<String>, Error> = schema
        .fields
        .iter()
        .map(|f| quote_identifier(f.name))
        .collect();
    let returned_list = returned?.join(", ");
    let mut binder = Binder::new();
    let mut docs = Vec::with_capacity(chunk.len());
    for item in chunk {
        let pairs = item.to_insert_pairs()?;
        let mut parts = Vec::with_capacity(pairs.len());
        for (name, val) in pairs {
            let fdef = schema
                .field(name)
                .ok_or_else(|| Error::Schema(format!("unknown field `{name}`")))?;
            let bound = binder.bind_field_value(val, &fdef.field_type)?;
            parts.push(format!("{}: {bound}", quote_identifier(name)?));
        }
        docs.push(format!("{{ {} }}", parts.join(", ")));
    }
    let body = if docs.len() == 1 {
        docs[0].clone()
    } else {
        format!("[{}]", docs.join(", "))
    };
    let sql = format!(
        "{} | insert {body} | returning {returned_list}",
        quote_identifier(schema.collection)?
    );
    Ok((sql, binder.into_params()))
}

pub(crate) fn build_get_by_pk_sql<M: Model>(
    pk: M::PrimaryKey,
) -> Result<(String, Vec<Value>), Error> {
    let schema = M::schema();
    let pks = schema.primary_keys();
    if pks.len() != 1 {
        return Err(Error::Schema(format!(
            "`{}` has {} primary key fields; use a Query filter instead",
            schema.model_name,
            pks.len()
        )));
    }
    let pk_col = pks[0];
    let fdef = schema
        .field(pk_col)
        .ok_or_else(|| Error::Schema("missing pk field".to_owned()))?;
    let mut binder = Binder::new();
    let val = pk.into_spyd_value()?;
    let ph = binder.bind_field_value(val, &fdef.field_type)?;
    let returned: Result<Vec<String>, Error> = schema
        .fields
        .iter()
        .map(|f| quote_identifier(f.name))
        .collect();
    let sql = format!(
        "{} | where {} == {ph} | pick {} | take 1",
        quote_identifier(schema.collection)?,
        quote_identifier(pk_col)?,
        returned?.join(", ")
    );
    Ok((sql, binder.into_params()))
}

pub(crate) fn build_save_sql<M: Model>(model: &M) -> Result<Option<(String, Vec<Value>)>, Error> {
    let schema = M::schema();
    let pks = model.primary_key_pairs()?;
    let updates = model.to_update_pairs()?;
    if updates.is_empty() {
        return Ok(None);
    }
    let mut binder = Binder::new();
    let mut clauses = Vec::with_capacity(pks.len());
    for (name, val) in pks {
        let fdef = schema
            .field(name)
            .ok_or_else(|| Error::Schema(format!("unknown pk `{name}`")))?;
        let ph = binder.bind_field_value(val, &fdef.field_type)?;
        clauses.push(format!("{} == {ph}", quote_identifier(name)?));
    }
    let mut assignments = Vec::with_capacity(updates.len());
    for (name, val) in updates {
        let fdef = schema
            .field(name)
            .ok_or_else(|| Error::Schema(format!("unknown field `{name}`")))?;
        let ph = binder.bind_field_value(val, &fdef.field_type)?;
        assignments.push(format!("{}: {ph}", quote_identifier(name)?));
    }
    let returned: Result<Vec<String>, Error> = schema
        .fields
        .iter()
        .map(|f| quote_identifier(f.name))
        .collect();
    let sql = format!(
        "{} | where {} | set {{ {} }} | returning {}",
        quote_identifier(schema.collection)?,
        clauses.join(" and "),
        assignments.join(", "),
        returned?.join(", ")
    );
    Ok(Some((sql, binder.into_params())))
}

pub(crate) fn build_upsert_sql<M: Model>(
    model: &M,
    on: &[&str],
) -> Result<(String, Vec<Value>), Error> {
    let schema = M::schema();
    let conflict_cols: Vec<&str> = if on.is_empty() {
        schema.primary_keys()
    } else {
        on.to_vec()
    };
    if conflict_cols.is_empty() {
        return Err(Error::Schema("upsert requires conflict key fields".to_owned()));
    }
    let mut binder = Binder::new();
    let pairs = model.to_insert_pairs()?;
    let mut parts = Vec::with_capacity(pairs.len());
    for (name, val) in pairs {
        let fdef = schema
            .field(name)
            .ok_or_else(|| Error::Schema(format!("unknown field `{name}`")))?;
        let ph = binder.bind_field_value(val, &fdef.field_type)?;
        parts.push(format!("{}: {ph}", quote_identifier(name)?));
    }
    let keys: Result<Vec<String>, Error> =
        conflict_cols.iter().map(|c| quote_identifier(c)).collect();
    let returned: Result<Vec<String>, Error> = schema
        .fields
        .iter()
        .map(|f| quote_identifier(f.name))
        .collect();
    let sql = format!(
        "{} | upsert on {} {{ {} }} | returning {}",
        quote_identifier(schema.collection)?,
        keys?.join(", "),
        parts.join(", "),
        returned?.join(", ")
    );
    Ok((sql, binder.into_params()))
}

pub(crate) fn build_delete_sql<M: Model>(model: &M) -> Result<(String, Vec<Value>), Error> {
    let schema = M::schema();
    let pks = model.primary_key_pairs()?;
    let mut binder = Binder::new();
    let mut clauses = Vec::with_capacity(pks.len());
    for (name, val) in pks {
        let fdef = schema
            .field(name)
            .ok_or_else(|| Error::Schema(format!("unknown pk `{name}`")))?;
        let ph = binder.bind_field_value(val, &fdef.field_type)?;
        clauses.push(format!("{} == {ph}", quote_identifier(name)?));
    }
    let sql = format!(
        "{} | where {} | delete",
        quote_identifier(schema.collection)?,
        clauses.join(" and ")
    );
    Ok((sql, binder.into_params()))
}

pub fn create_one<E: Executor + ?Sized, M: Model>(exec: &mut E, model: &M) -> Result<M, Error> {
    let mut rows = create_many(exec, std::slice::from_ref(model))?;
    rows.pop().ok_or(Error::NoResult)
}

pub fn create_many<E: Executor + ?Sized, M: Model>(
    exec: &mut E,
    models: &[M],
) -> Result<Vec<M>, Error> {
    if models.is_empty() {
        return Ok(Vec::new());
    }
    let mut created = Vec::with_capacity(models.len());
    for chunk in models.chunks(500) {
        let (sql, params) = build_insert_chunk_sql(chunk)?;
        let (_, rows) = exec.query_with_columns(&sql, &params)?;
        for row in rows {
            created.push(M::from_row(&row)?);
        }
    }
    Ok(created)
}

pub fn get_by_pk<E: Executor + ?Sized, M: Model>(
    exec: &mut E,
    pk: M::PrimaryKey,
) -> Result<Option<M>, Error> {
    let (sql, params) = build_get_by_pk_sql::<M>(pk)?;
    let (_, rows) = exec.query_with_columns(&sql, &params)?;
    match rows.first() {
        Some(row) => Ok(Some(M::from_row(row)?)),
        None => Ok(None),
    }
}

pub fn save_model<E: Executor + ?Sized, M: Model>(exec: &mut E, model: &M) -> Result<M, Error> {
    if model.primary_key().is_none() {
        return create_one(exec, model);
    }
    let Some((sql, params)) = build_save_sql(model)? else {
        let pk = model.primary_key().ok_or(Error::NoResult)?;
        return get_by_pk(exec, pk)?.ok_or(Error::NoResult);
    };
    let (_, rows) = exec.query_with_columns(&sql, &params)?;
    let row = rows.first().ok_or(Error::NoResult)?;
    M::from_row(row)
}

pub fn upsert_model<E: Executor + ?Sized, M: Model>(
    exec: &mut E,
    model: &M,
    on: &[&str],
) -> Result<M, Error> {
    let (sql, params) = build_upsert_sql(model, on)?;
    let (_, rows) = exec.query_with_columns(&sql, &params)?;
    let row = rows.first().ok_or(Error::NoResult)?;
    M::from_row(row)
}

pub fn delete_model<E: Executor + ?Sized, M: Model>(exec: &mut E, model: &M) -> Result<u64, Error> {
    let (sql, params) = build_delete_sql(model)?;
    exec.execute(&sql, &params)
}
