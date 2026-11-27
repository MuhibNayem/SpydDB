//! Model schema descriptors, DDL rendering, drift diffing, and `_spyd_orm_schema` management.

use std::collections::{BTreeMap, BTreeSet};

use spyd_core::types::datum::Value;

use crate::Error;

use super::database::Executor;
use super::value::{Decimal, Timestamp, quote_identifier, quote_string, spyd_str};

/// Metadata collection used by the ORM to track applied collection definitions.
pub const SCHEMA_COLLECTION: &str = "_spyd_orm_schema";

/// SpydDB schema field type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FieldType {
    Bool,
    U8,
    U16,
    U32,
    U64,
    I8,
    I16,
    I32,
    I64,
    F32,
    F64,
    Decimal { precision: u8, scale: u8 },
    String { max_len: Option<u32> },
    Text,
    Bytes,
    Timestamp,
    Date,
    Uuid,
    Json,
    Vector { dimensions: u32 },
    GeoPoint,
    Enum(Vec<&'static str>),
}

impl FieldType {
    /// Render this column type in SpydQL DDL syntax.
    pub fn to_ddl(&self) -> Result<String, Error> {
        Ok(match self {
            Self::Bool => "bool".to_owned(),
            Self::U8 => "u8".to_owned(),
            Self::U16 => "u16".to_owned(),
            Self::U32 => "u32".to_owned(),
            Self::U64 => "u64".to_owned(),
            Self::I8 => "i8".to_owned(),
            Self::I16 => "i16".to_owned(),
            Self::I32 => "i32".to_owned(),
            Self::I64 => "i64".to_owned(),
            Self::F32 => "f32".to_owned(),
            Self::F64 => "f64".to_owned(),
            Self::Decimal { precision, scale } => {
                if *precision == 0 || *precision > 38 || *scale > *precision {
                    return Err(Error::Schema(format!(
                        "invalid decimal({precision}, {scale})"
                    )));
                }
                format!("decimal({precision}, {scale})")
            }
            Self::String { max_len: Some(len) } => {
                if *len == 0 {
                    return Err(Error::Schema("string(max_len) must be >= 1".to_owned()));
                }
                format!("string({len})")
            }
            Self::String { max_len: None } => "string".to_owned(),
            Self::Text => "text".to_owned(),
            Self::Bytes => "bytes".to_owned(),
            Self::Timestamp => "timestamp".to_owned(),
            Self::Date => "date".to_owned(),
            Self::Uuid => "uuid".to_owned(),
            Self::Json => "json".to_owned(),
            Self::Vector { dimensions } => {
                if *dimensions == 0 {
                    return Err(Error::Schema("vector dimensions must be >= 1".to_owned()));
                }
                format!("vector({dimensions})")
            }
            Self::GeoPoint => "geo_point".to_owned(),
            Self::Enum(variants) => {
                if variants.is_empty() {
                    return Err(Error::Schema(
                        "enum requires at least one variant".to_owned(),
                    ));
                }
                let rendered: Result<Vec<String>, Error> =
                    variants.iter().map(|v| quote_string(v)).collect();
                format!("enum({})", rendered?.join(", "))
            }
        })
    }
}

/// Optional literal default value in SpydQL DDL.
#[derive(Debug, Clone, PartialEq)]
pub enum DefaultValue {
    Now,
    Null,
    Bool(bool),
    I64(i64),
    U64(u64),
    F64(f64),
    Str(&'static str),
    Decimal(&'static str),
}

impl DefaultValue {
    /// Render this default as a SpydQL literal.
    pub fn render(&self) -> Result<String, Error> {
        match self {
            Self::Now => Ok("now()".to_owned()),
            Self::Null => Ok("null".to_owned()),
            Self::Bool(b) => Ok(if *b { "true" } else { "false" }.to_owned()),
            Self::I64(n) => Ok(n.to_string()),
            Self::U64(n) => Ok(n.to_string()),
            Self::F64(n) => {
                if !n.is_finite() {
                    return Err(Error::Value(
                        "default float cannot be NaN or infinity".to_owned(),
                    ));
                }
                Ok(n.to_string())
            }
            Self::Str(s) => quote_string(s),
            Self::Decimal(s) => {
                let parsed: Decimal = s.parse()?;
                Ok(parsed.to_string())
            }
        }
    }
}

/// Secondary index kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexKind {
    BTree,
    Hash,
    Blind,
}

impl IndexKind {
    /// Keyword rendered after `using`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::BTree => "btree",
            Self::Hash => "hash",
            Self::Blind => "blind",
        }
    }
}

/// Metadata for a single model column.
#[derive(Debug, Clone, PartialEq)]
pub struct FieldDef {
    pub name: &'static str,
    pub field_type: FieldType,
    pub nullable: bool,
    pub primary: bool,
    pub auto_increment: bool,
    pub unique: bool,
    pub encrypted: bool,
    pub index: Option<IndexKind>,
    pub default: Option<DefaultValue>,
    pub store_column: bool,
}

impl FieldDef {
    /// Create a nullable column definition with default attributes.
    pub fn new(name: &'static str, field_type: FieldType) -> Self {
        Self {
            name,
            field_type,
            nullable: true,
            primary: false,
            auto_increment: false,
            unique: false,
            encrypted: false,
            index: None,
            default: None,
            store_column: false,
        }
    }

    pub fn primary(mut self) -> Self {
        self.primary = true;
        self.nullable = false;
        self
    }

    pub fn auto_increment(mut self) -> Self {
        self.auto_increment = true;
        self.primary = true;
        self.nullable = false;
        self
    }

    pub fn nullable(mut self, nullable: bool) -> Self {
        if !self.primary {
            self.nullable = nullable;
        }
        self
    }

    pub fn not_null(mut self) -> Self {
        self.nullable = false;
        self
    }

    pub fn unique(mut self) -> Self {
        self.unique = true;
        self
    }

    pub fn encrypted(mut self) -> Self {
        self.encrypted = true;
        self
    }

    pub fn index(mut self, kind: IndexKind) -> Self {
        self.index = Some(kind);
        self
    }

    pub fn default(mut self, default: DefaultValue) -> Self {
        self.default = Some(default);
        self
    }

    pub fn store_column(mut self) -> Self {
        self.store_column = true;
        self
    }

    /// Render this field clause in `create collection` / `alter collection`.
    pub fn ddl(&self, include_unique: bool) -> Result<String, Error> {
        let mut parts = vec![format!(
            "{}: {}",
            quote_identifier(self.name)?,
            self.field_type.to_ddl()?
        )];
        if self.primary {
            parts.push("primary".to_owned());
        }
        if self.auto_increment {
            parts.push("auto_increment".to_owned());
        }
        if !self.nullable && !self.primary {
            parts.push("not_null".to_owned());
        }
        if self.unique && include_unique && !self.encrypted {
            parts.push("unique".to_owned());
        }
        if self.encrypted {
            parts.push("encrypted".to_owned());
        }
        if let Some(default) = &self.default {
            parts.push(format!("default {}", default.render()?));
        }
        Ok(parts.join(" "))
    }

    fn to_json(&self) -> Result<serde_json::Value, Error> {
        let default = match &self.default {
            Some(d) => serde_json::Value::String(d.render()?),
            None => serde_json::Value::Null,
        };
        Ok(serde_json::json!({
            "name": self.name,
            "type": self.field_type.to_ddl()?,
            "nullable": self.nullable,
            "primary": self.primary,
            "auto_increment": self.auto_increment,
            "unique": self.unique,
            "encrypted": self.encrypted,
            "index": self.index.map(IndexKind::as_str),
            "default": default,
            "store_column": self.store_column,
        }))
    }
}

/// Secondary index definition on a collection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexDef {
    pub name: String,
    pub fields: Vec<&'static str>,
    pub unique: bool,
    pub kind: Option<IndexKind>,
}

impl IndexDef {
    /// Create a named index definition.
    pub fn new(
        name: impl Into<String>,
        fields: Vec<&'static str>,
        unique: bool,
        kind: Option<IndexKind>,
    ) -> Self {
        Self {
            name: name.into(),
            fields,
            unique,
            kind,
        }
    }

    /// Render the `create [unique] index` statement.
    pub fn ddl(&self, collection: &str) -> Result<String, Error> {
        let mut parts = vec!["create".to_owned()];
        if self.unique {
            parts.push("unique".to_owned());
        }
        parts.push("index".to_owned());
        parts.push(quote_identifier(&self.name)?);
        parts.push("on".to_owned());
        parts.push(quote_identifier(collection)?);
        let cols: Result<Vec<String>, Error> =
            self.fields.iter().map(|f| quote_identifier(f)).collect();
        parts.push(format!("({})", cols?.join(", ")));
        if let Some(kind) = self.kind {
            parts.push(format!("using {}", kind.as_str()));
        }
        Ok(parts.join(" "))
    }

    fn to_json(&self) -> serde_json::Value {
        serde_json::json!({
            "name": self.name,
            "fields": self.fields,
            "unique": self.unique,
            "kind": self.kind.map(IndexKind::as_str),
        })
    }
}

/// Complete schema definition for a model collection.
#[derive(Debug, Clone, PartialEq)]
pub struct ModelSchema {
    pub model_name: &'static str,
    pub collection: &'static str,
    pub fields: Vec<FieldDef>,
    pub indexes: Vec<IndexDef>,
}

impl ModelSchema {
    /// Look up a field descriptor by name.
    pub fn field(&self, name: &str) -> Option<&FieldDef> {
        self.fields.iter().find(|f| f.name == name)
    }

    /// All primary key field names in declaration order.
    pub fn primary_keys(&self) -> Vec<&'static str> {
        self.fields
            .iter()
            .filter(|f| f.primary)
            .map(|f| f.name)
            .collect()
    }

    /// True if every field asks for columnar storage.
    pub fn is_columnar(&self) -> bool {
        !self.fields.is_empty() && self.fields.iter().all(|f| f.store_column)
    }

    /// Effective index list combining model-level declarations and field-level unique/index attributes.
    pub fn effective_indexes(&self) -> Result<Vec<IndexDef>, Error> {
        let mut indexes = self.indexes.clone();
        let mut names: BTreeSet<String> = indexes.iter().map(|idx| idx.name.clone()).collect();
        let covered: BTreeSet<&'static str> = indexes
            .iter()
            .flat_map(|idx| idx.fields.iter().copied())
            .collect();
        for field in &self.fields {
            if covered.contains(field.name) {
                continue;
            }
            if field.unique {
                let name = format!("{}_unique", field.name);
                if !names.insert(name.clone()) {
                    return Err(Error::Schema(format!(
                        "the index name `{name}` is declared twice on `{}`",
                        self.collection
                    )));
                }
                let kind = if field.encrypted {
                    Some(IndexKind::Blind)
                } else {
                    field.index
                };
                indexes.push(IndexDef::new(name, vec![field.name], true, kind));
            } else if let Some(kind) = field.index {
                let name = format!("{}_index", field.name);
                if !names.insert(name.clone()) {
                    return Err(Error::Schema(format!(
                        "the index name `{name}` is declared twice on `{}`",
                        self.collection
                    )));
                }
                indexes.push(IndexDef::new(name, vec![field.name], false, Some(kind)));
            }
        }
        Ok(indexes)
    }

    /// Render the `create collection` and `create index` statements for this model.
    pub fn create_statements(&self) -> Result<Vec<SchemaChange>, Error> {
        let mut items: Vec<String> = Vec::with_capacity(self.fields.len() + 1);
        for field in &self.fields {
            items.push(field.ddl(false)?);
        }
        if self.is_columnar() {
            let cols: Result<Vec<String>, Error> = self
                .fields
                .iter()
                .map(|f| quote_identifier(f.name))
                .collect();
            items.push(format!("store column for ({})", cols?.join(", ")));
        }
        let create = format!(
            "create collection if not exists {} {{ {} }}",
            quote_identifier(self.collection)?,
            items.join(", ")
        );
        let mut changes = vec![SchemaChange {
            model: self.collection.to_owned(),
            action: "create collection",
            statement: create,
        }];
        for idx in self.effective_indexes()? {
            changes.push(SchemaChange {
                model: self.collection.to_owned(),
                action: "create index",
                statement: idx.ddl(self.collection)?,
            });
        }
        Ok(changes)
    }

    /// Serialized definition document stored in `_spyd_orm_schema`.
    pub fn to_definition_json(&self) -> Result<serde_json::Value, Error> {
        let fields: Result<Vec<serde_json::Value>, Error> =
            self.fields.iter().map(FieldDef::to_json).collect();
        let indexes: Vec<serde_json::Value> = self
            .effective_indexes()?
            .iter()
            .map(IndexDef::to_json)
            .collect();
        Ok(serde_json::json!({
            "collection": self.collection,
            "layout": if self.is_columnar() { "column" } else { "row" },
            "fields": fields?,
            "indexes": indexes,
        }))
    }
}

/// One schema mutation produced by `create_all`, `diff`, or `sync`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaChange {
    pub model: String,
    pub action: &'static str,
    pub statement: String,
}

/// Options controlling schema synchronization.
#[derive(Debug, Clone, Copy, Default)]
pub struct SyncOptions {
    /// When `false`, drops and type changes fail closed.
    pub allow_destructive: bool,
}

/// Compare an existing JSON definition from `_spyd_orm_schema` against `schema`.
///
/// Returns `(safe_changes, destructive_changes)`.
pub fn diff_schema(
    schema: &ModelSchema,
    existing: &serde_json::Value,
) -> Result<(Vec<SchemaChange>, Vec<SchemaChange>), Error> {
    let collection = schema.collection;
    let desired = schema.to_definition_json()?;

    let existing_layout = existing
        .get("layout")
        .and_then(|v| v.as_str())
        .unwrap_or("row");
    let desired_layout = desired
        .get("layout")
        .and_then(|v| v.as_str())
        .unwrap_or("row");
    if existing_layout != desired_layout {
        return Err(Error::Schema(format!(
            "`{collection}` uses {existing_layout} storage and `{}` asks for {desired_layout}; layout changes require a new collection",
            schema.model_name
        )));
    }

    let mut existing_fields: BTreeMap<String, &serde_json::Value> = BTreeMap::new();
    if let Some(arr) = existing.get("fields").and_then(|v| v.as_array()) {
        for item in arr {
            if let Some(name) = item.get("name").and_then(|v| v.as_str()) {
                existing_fields.insert(name.to_owned(), item);
            }
        }
    }
    let mut desired_fields: BTreeMap<String, &serde_json::Value> = BTreeMap::new();
    if let Some(arr) = desired.get("fields").and_then(|v| v.as_array()) {
        for item in arr {
            if let Some(name) = item.get("name").and_then(|v| v.as_str()) {
                desired_fields.insert(name.to_owned(), item);
            }
        }
    }

    let existing_pk: Vec<&str> = existing_fields
        .iter()
        .filter(|(_, v)| v.get("primary").and_then(|p| p.as_bool()).unwrap_or(false))
        .map(|(k, _)| k.as_str())
        .collect();
    let desired_pk: Vec<&str> = desired_fields
        .iter()
        .filter(|(_, v)| v.get("primary").and_then(|p| p.as_bool()).unwrap_or(false))
        .map(|(k, _)| k.as_str())
        .collect();
    if existing_pk != desired_pk {
        return Err(Error::Schema(format!(
            "the primary key of `{collection}` cannot change after creation ({existing_pk:?} -> {desired_pk:?})"
        )));
    }

    let mut changed_fields: BTreeSet<String> = BTreeSet::new();
    for (name, desired_item) in &desired_fields {
        if let Some(existing_item) = existing_fields.get(name)
            && *existing_item != *desired_item
        {
            changed_fields.insert(name.clone());
        }
    }
    let removed_fields: BTreeSet<String> = existing_fields
        .keys()
        .filter(|k| !desired_fields.contains_key(*k))
        .cloned()
        .collect();
    let rebuilt: BTreeSet<String> = changed_fields.union(&removed_fields).cloned().collect();
    for pk in &desired_pk {
        if rebuilt.contains(*pk) {
            return Err(Error::Schema(format!(
                "primary-key field `{collection}.{pk}` cannot be altered or dropped"
            )));
        }
    }

    let mut existing_indexes: BTreeMap<String, &serde_json::Value> = BTreeMap::new();
    if let Some(arr) = existing.get("indexes").and_then(|v| v.as_array()) {
        for item in arr {
            if let Some(name) = item.get("name").and_then(|v| v.as_str()) {
                existing_indexes.insert(name.to_owned(), item);
            }
        }
    }
    let effective_indexes = schema.effective_indexes()?;
    let desired_index_names: BTreeSet<&str> =
        effective_indexes.iter().map(|i| i.name.as_str()).collect();

    let mut safe = Vec::new();
    let mut destructive = Vec::new();
    let mut dropped_indexes: BTreeSet<String> = BTreeSet::new();

    for (name, item) in &existing_indexes {
        let indexed_fields: Vec<&str> = item
            .get("fields")
            .and_then(|v| v.as_array())
            .map(|a| a.iter().filter_map(|x| x.as_str()).collect())
            .unwrap_or_default();
        let touches_rebuilt = indexed_fields.iter().any(|f| rebuilt.contains(*f));
        if !desired_index_names.contains(name.as_str()) || touches_rebuilt {
            dropped_indexes.insert(name.clone());
            destructive.push(SchemaChange {
                model: collection.to_owned(),
                action: "drop index",
                statement: format!(
                    "drop index {} on {}",
                    quote_identifier(name)?,
                    quote_identifier(collection)?
                ),
            });
        }
    }

    for field in &schema.fields {
        if !existing_fields.contains_key(field.name) {
            if !field.nullable && field.default.is_none() && !field.auto_increment {
                return Err(Error::Schema(format!(
                    "`{collection}.{}` is not nullable and needs a default when added to an existing collection",
                    field.name
                )));
            }
            safe.push(SchemaChange {
                model: collection.to_owned(),
                action: "add field",
                statement: format!(
                    "alter collection {} {{ add {} }}",
                    quote_identifier(collection)?,
                    field.ddl(false)?
                ),
            });
        }
    }

    for name in &removed_fields {
        destructive.push(SchemaChange {
            model: collection.to_owned(),
            action: "drop field",
            statement: format!(
                "alter collection {} {{ drop {} }}",
                quote_identifier(collection)?,
                quote_identifier(name)?
            ),
        });
    }

    for name in &changed_fields {
        let field = schema
            .field(name)
            .ok_or_else(|| Error::Schema(format!("missing field `{name}`")))?;
        destructive.push(SchemaChange {
            model: collection.to_owned(),
            action: "drop changed field",
            statement: format!(
                "alter collection {} {{ drop {} }}",
                quote_identifier(collection)?,
                quote_identifier(name)?
            ),
        });
        destructive.push(SchemaChange {
            model: collection.to_owned(),
            action: "recreate changed field",
            statement: format!(
                "alter collection {} {{ add {} }}",
                quote_identifier(collection)?,
                field.ddl(false)?
            ),
        });
    }

    for idx in &effective_indexes {
        let exists = existing_indexes.get(&idx.name);
        let unchanged = exists.is_some_and(|e| *e == &idx.to_json());
        if !unchanged || dropped_indexes.contains(&idx.name) {
            if exists.is_some() && !dropped_indexes.contains(&idx.name) {
                destructive.push(SchemaChange {
                    model: collection.to_owned(),
                    action: "drop changed index",
                    statement: format!(
                        "drop index {} on {}",
                        quote_identifier(&idx.name)?,
                        quote_identifier(collection)?
                    ),
                });
            }
            safe.push(SchemaChange {
                model: collection.to_owned(),
                action: "create index",
                statement: idx.ddl(collection)?,
            });
        }
    }

    Ok((safe, destructive))
}

pub(crate) fn is_idempotent_index_exists(change: &SchemaChange, msg: &str) -> bool {
    if change.action != "create index" {
        return false;
    }
    let lower = msg.to_ascii_lowercase();
    lower.contains("exist") || lower.contains("defined twice")
}

pub(crate) fn ensure_schema_metadata_sql() -> Result<String, Error> {
    Ok(format!(
        "create collection if not exists {} {{ model: string(255) primary, revision: u64 not_null, definition: json not_null, updated: timestamp not_null }}",
        quote_identifier(SCHEMA_COLLECTION)?
    ))
}

pub(crate) fn get_schema_record_sql() -> Result<String, Error> {
    Ok(format!(
        "{} | get model=$1 | pick revision, definition",
        quote_identifier(SCHEMA_COLLECTION)?
    ))
}

pub(crate) fn parse_schema_record_row(row: &[Value]) -> Result<(u64, serde_json::Value), Error> {
    if row.len() != 2 {
        return Err(Error::Schema("corrupt _spyd_orm_schema row".to_owned()));
    }
    let rev = match &row[0] {
        Value::U64(n) => *n,
        Value::I64(n) if *n >= 0 => *n as u64,
        other => {
            return Err(Error::Schema(format!(
                "unexpected revision in _spyd_orm_schema: {other:?}"
            )));
        }
    };
    let def = match &row[1] {
        Value::Json(doc) => doc.clone(),
        other => {
            return Err(Error::Schema(format!(
                "unexpected definition in _spyd_orm_schema: {other:?}"
            )));
        }
    };
    Ok((rev, def))
}

pub(crate) fn upsert_schema_record_sql() -> Result<String, Error> {
    Ok(format!(
        "{} | upsert on model {{ model: $1, revision: $2, definition: $3, updated: $4 }}",
        quote_identifier(SCHEMA_COLLECTION)?
    ))
}

pub(crate) fn drop_schema_record_sql() -> Result<String, Error> {
    Ok(format!(
        "{} | get model=$1 | delete",
        quote_identifier(SCHEMA_COLLECTION)?
    ))
}

pub(crate) fn destructive_sync_error(destructive: &[SchemaChange]) -> Error {
    let summary = destructive
        .iter()
        .map(|c| format!("  {}: {}: {}", c.model, c.action, c.statement))
        .collect::<Vec<_>>()
        .join("\n");
    Error::Schema(format!(
        "sync requires destructive changes; set SyncOptions {{ allow_destructive: true }}:\n{summary}"
    ))
}

/// Manages schema metadata (`_spyd_orm_schema`), `create_all`, `diff`, `sync`, and `drop_all`.
pub struct SchemaManager<'a, E: Executor + ?Sized> {
    executor: &'a mut E,
}

impl<'a, E: Executor + ?Sized> SchemaManager<'a, E> {
    pub fn new(executor: &'a mut E) -> Self {
        Self { executor }
    }

    /// Ensure the internal `_spyd_orm_schema` metadata collection exists.
    pub fn ensure_metadata(&mut self) -> Result<(), Error> {
        let sql = ensure_schema_metadata_sql()?;
        self.executor.execute(&sql, &[])?;
        Ok(())
    }

    fn record(&mut self, collection: &str) -> Result<Option<(u64, serde_json::Value)>, Error> {
        let sql = get_schema_record_sql()?;
        let (_, rows) = self
            .executor
            .query_with_columns(&sql, &[spyd_str(collection)])?;
        let Some(row) = rows.first() else {
            return Ok(None);
        };
        Ok(Some(parse_schema_record_row(row)?))
    }

    fn store(&mut self, schema: &ModelSchema, definition: serde_json::Value) -> Result<(), Error> {
        let revision = match self.record(schema.collection)? {
            Some((rev, _)) => rev + 1,
            None => 1,
        };
        let sql = upsert_schema_record_sql()?;
        self.executor.execute(
            &sql,
            &[
                spyd_str(schema.collection),
                Value::U64(revision),
                Value::Json(definition),
                Value::Timestamp(Timestamp::now_utc().0),
            ],
        )?;
        Ok(())
    }

    /// Create collections and indexes for every schema cleanly (idempotent).
    pub fn create_all(&mut self, schemas: &[ModelSchema]) -> Result<Vec<SchemaChange>, Error> {
        self.ensure_metadata()?;
        let mut applied = Vec::new();
        for schema in schemas {
            let def = schema.to_definition_json()?;
            for change in schema.create_statements()? {
                match self.executor.execute(&change.statement, &[]) {
                    Ok(_) => applied.push(change),
                    Err(Error::Query(msg)) if is_idempotent_index_exists(&change, &msg) => {}
                    Err(err) => return Err(err),
                }
            }
            if self.record(schema.collection)?.is_none() {
                self.store(schema, def)?;
            }
        }
        Ok(applied)
    }

    /// Compute pending `(safe, destructive)` changes without executing them.
    pub fn diff(
        &mut self,
        schemas: &[ModelSchema],
    ) -> Result<(Vec<SchemaChange>, Vec<SchemaChange>), Error> {
        self.ensure_metadata()?;
        let mut safe = Vec::new();
        let mut destructive = Vec::new();
        for schema in schemas {
            match self.record(schema.collection)? {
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

    /// Apply schema changes cleanly, refusing destructive alterations unless `options.allow_destructive` is set.
    pub fn sync(
        &mut self,
        schemas: &[ModelSchema],
        options: SyncOptions,
    ) -> Result<Vec<SchemaChange>, Error> {
        let (safe, destructive) = self.diff(schemas)?;
        if !destructive.is_empty() && !options.allow_destructive {
            return Err(destructive_sync_error(&destructive));
        }
        let mut applied = Vec::new();
        for change in destructive.into_iter().chain(safe) {
            match self.executor.execute(&change.statement, &[]) {
                Ok(_) => applied.push(change),
                Err(Error::Query(msg)) if is_idempotent_index_exists(&change, &msg) => {}
                Err(err) => return Err(err),
            }
        }
        for schema in schemas {
            self.store(schema, schema.to_definition_json()?)?;
        }
        Ok(applied)
    }

    /// Drop collections and remove their entries from `_spyd_orm_schema`.
    pub fn drop_all(&mut self, schemas: &[ModelSchema]) -> Result<Vec<SchemaChange>, Error> {
        self.ensure_metadata()?;
        let mut dropped = Vec::new();
        let del = drop_schema_record_sql()?;
        for schema in schemas {
            let stmt = format!(
                "drop collection if exists {}",
                quote_identifier(schema.collection)?
            );
            self.executor.execute(&stmt, &[])?;
            self.executor
                .execute(&del, &[spyd_str(schema.collection)])?;
            dropped.push(SchemaChange {
                model: schema.collection.to_owned(),
                action: "drop collection",
                statement: stmt,
            });
        }
        Ok(dropped)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn user_schema() -> ModelSchema {
        ModelSchema {
            model_name: "User",
            collection: "users",
            fields: vec![
                FieldDef::new("id", FieldType::U64).auto_increment(),
                FieldDef::new("email", FieldType::String { max_len: Some(160) })
                    .not_null()
                    .unique(),
                FieldDef::new("name", FieldType::String { max_len: Some(80) })
                    .not_null()
                    .index(IndexKind::BTree),
            ],
            indexes: Vec::new(),
        }
    }

    #[test]
    fn schema_ddl_and_additive_diff() {
        let base = user_schema();
        let stmts = base.create_statements().unwrap();
        assert_eq!(stmts.len(), 3);
        assert!(stmts[0].statement.contains("auto_increment"));
        assert!(stmts[1].statement.starts_with("create unique index"));

        let existing = base.to_definition_json().unwrap();
        let mut updated = base.clone();
        updated.fields.push(
            FieldDef::new("tier", FieldType::String { max_len: Some(32) })
                .not_null()
                .default(DefaultValue::Str("free")),
        );
        let (safe, destructive) = diff_schema(&updated, &existing).unwrap();
        assert!(destructive.is_empty());
        assert_eq!(safe.len(), 1);
        assert!(safe[0].statement.contains(
            "alter collection `users` { add `tier`: string(32) not_null default \"free\" }"
        ));
    }

    #[test]
    fn schema_diff_refuses_layout_change_and_detects_destructive_drop() {
        let base = user_schema();
        let existing = base.to_definition_json().unwrap();
        let mut dropped = base.clone();
        dropped.fields.pop();
        let (_, destructive) = diff_schema(&dropped, &existing).unwrap();
        assert!(destructive.iter().any(|c| c.action == "drop field"));

        let mut columnar = base;
        for f in &mut columnar.fields {
            f.store_column = true;
        }
        assert!(diff_schema(&columnar, &existing).is_err());
    }
}
