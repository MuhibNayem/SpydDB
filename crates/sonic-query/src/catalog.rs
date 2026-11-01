//! The catalog: the collections of a database, their fields, and their
//! indexes.
//!
//! The catalog lives in the store beside the data, under a namespace of its
//! own, and every change of it is one atomic batch. A collection, a field,
//! and an index each get an identifier that is never handed out again, and
//! the keys of the data carry the identifiers rather than the names: a
//! rename touches nothing but the catalog, and the data that a dropped
//! collection leaves behind can never be read as part of a new one.
//!
//! The description of a collection is spread over one entry for the
//! collection and one for each of its fields and indexes, so that no entry
//! outgrows the limit that the store sets on one entry, however wide the
//! collection is.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use sonic_core::types::datum::DataType;
use sonic_core::{SonicError, SonicResult};
use sonic_storage::{BatchOperation, MAX_ENTRY_PAYLOAD};

use crate::ast::{
    CollectionDefinition, CollectionItem, CollectionPolicy, Expression, ExpressionKind,
    FieldConstraint, FieldDefinition, IndexDefinition, Literal, Name, PolicyItem, RoleDefinition,
    StoreLayout, TypeName, UnaryOperator,
};
use crate::diagnostic::{not_available, semantic_error};
use crate::row::FieldTypes;
use crate::token::Span;

/// First byte of every key of the catalog.
pub const CATALOG_NAMESPACE: u8 = 0x01;
/// First byte of every key of the data.
pub const DATA_NAMESPACE: u8 = 0x02;

const HEADER: u8 = 0x00;
const COLLECTIONS: u8 = 0x01;
const SEQUENCES: u8 = 0x02;
const SECURITY: u8 = 0x03;

const COLLECTION_ENTRY: u8 = 0x00;
const FIELD_ENTRY: u8 = 0x01;
const INDEX_ENTRY: u8 = 0x02;

/// Version of the encoding of the entries of the catalog.
pub const CATALOG_FORMAT: u8 = 1;

/// The identifier of the rows of a collection among its indexes: the rows are
/// the primary index.
pub const PRIMARY_INDEX: u16 = 0;

/// Most fields that a collection may have, counting the dropped ones.
pub const MAX_FIELDS: usize = 1_024;
/// Most indexes that a collection may have.
pub const MAX_INDEXES: usize = 64;
/// Most fields that a primary key or an index may span.
pub const MAX_KEY_FIELDS: usize = 16;

/// Name of the field that a collection without a primary key receives.
pub const IMPLICIT_KEY: &str = "_id";

/// A field of a collection.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FieldSchema {
    pub id: u16,
    pub name: String,
    pub data_type: DataType,
    pub nullable: bool,
    /// The default, as SonicQL text, evaluated when a row omits the field.
    pub default: Option<String>,
    pub auto_increment: bool,
    /// Where the field prefers to be stored. Every field lives in the row
    /// store until the column store arrives.
    pub layout: Layout,
    /// A dropped field stays known, so that its bytes in a row written before
    /// the drop can be stepped over.
    pub dropped: bool,
    /// The value that the rows written before the field was added hold in
    /// it: its default, computed when it was added.
    #[serde(default)]
    pub missing: Option<sonic_core::types::datum::Value>,
    /// Whether the field's value is stored in an authenticated envelope.
    #[serde(default)]
    pub encrypted: bool,
}

/// Where a field prefers to be stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum Layout {
    #[default]
    Row,
    Column,
}

/// How an index is organised.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum IndexKind {
    /// Ordered: answers equality and ranges.
    BTree,
    /// Answers equality. It is kept in order as well, so it can be scanned.
    Hash,
    /// A keyed HMAC token over encrypted field values. It answers only
    /// equality, and it reveals no plaintext ordering.
    Blind,
}

impl IndexKind {
    pub fn as_str(self) -> &'static str {
        match self {
            IndexKind::BTree => "btree",
            IndexKind::Hash => "hash",
            IndexKind::Blind => "blind",
        }
    }
}

/// A secondary index of a collection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexSchema {
    pub id: u16,
    pub name: String,
    pub fields: Vec<u16>,
    pub kind: IndexKind,
    pub unique: bool,
    /// Set while the index is filled from the rows that exist. An index that
    /// a crash left building is removed when the database opens; its
    /// identifier is never handed out again.
    #[serde(default)]
    pub building: bool,
}

/// The persisted roles and row policies of a database.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SecurityCatalog {
    #[serde(default)]
    pub roles: BTreeMap<String, RoleSchema>,
    #[serde(default)]
    pub policies: BTreeMap<String, PolicySchema>,
}

/// A role and the privileges that it grants or denies.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoleSchema {
    pub name: String,
    pub rules: Vec<PrivilegeSchema>,
}

/// One `grant` or `deny` rule of a role.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrivilegeSchema {
    pub grant: bool,
    pub privileges: Vec<String>,
    pub object_kind: String,
    pub objects: Vec<String>,
}

/// A row policy attached to a collection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PolicySchema {
    pub name: String,
    pub collection: String,
    /// The source of the `filter:` expression, if it has one.
    pub filter: Option<String>,
    /// The source of the `deny where` expression, if it has one.
    pub deny: Option<String>,
    /// Field masks applied before an unauthorized projection can observe a
    /// value.
    #[serde(default)]
    pub masks: Vec<MaskSchema>,
}

/// A masking expression for one field.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MaskSchema {
    pub field: String,
    pub expression: String,
    /// Roles for which this mask applies. An empty list applies to every
    /// non-system session.
    #[serde(default)]
    pub roles: Vec<String>,
}

/// The entry that describes a collection as a whole.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct CollectionHeader {
    name: String,
    version: u32,
    primary_key: Vec<u16>,
    next_field_id: u16,
    next_index_id: u16,
}

/// A collection: its fields, its primary key, and its indexes.
#[derive(Debug, Clone, PartialEq)]
pub struct CollectionSchema {
    pub id: u32,
    pub name: String,
    /// Raised by every change of the collection.
    pub version: u32,
    /// Every field, the dropped ones included, in the order of definition.
    pub fields: Vec<FieldSchema>,
    /// The fields of the primary key, in key order.
    pub primary_key: Vec<u16>,
    pub indexes: Vec<IndexSchema>,
    pub next_field_id: u16,
    pub next_index_id: u16,
}

impl FieldTypes for CollectionSchema {
    fn type_of(&self, id: u16) -> Option<&DataType> {
        self.field_by_id(id).map(|field| &field.data_type)
    }
}

impl CollectionSchema {
    /// The live field called `name`.
    pub fn field(&self, name: &str) -> Option<&FieldSchema> {
        self.fields
            .iter()
            .find(|field| !field.dropped && field.name == name)
    }

    /// The field with identifier `id`, dropped or not.
    pub fn field_by_id(&self, id: u16) -> Option<&FieldSchema> {
        self.fields.iter().find(|field| field.id == id)
    }

    /// The fields that rows have, in the order of definition.
    pub fn live_fields(&self) -> impl Iterator<Item = &FieldSchema> {
        self.fields.iter().filter(|field| !field.dropped)
    }

    /// The index called `name`.
    pub fn index(&self, name: &str) -> Option<&IndexSchema> {
        self.indexes.iter().find(|index| index.name == name)
    }

    /// Whether field `id` is part of the primary key.
    pub fn is_key_field(&self, id: u16) -> bool {
        self.primary_key.contains(&id)
    }

    /// Whether this collection is stored as immutable columnar segments.
    ///
    /// A collection opts in by declaring `store column` for every live field.
    /// A mixed declaration keeps the row representation and keeps the layout
    /// as a hint, rather than splitting one row across two storage formats.
    pub fn uses_column_store(&self) -> bool {
        let mut any = false;
        for field in self.live_fields() {
            any = true;
            if field.layout != Layout::Column {
                return false;
            }
        }
        any
    }

    /// Build the schema of a new collection from its definition.
    ///
    /// `source` is the text that holds the definition, for the positions of
    /// the errors.
    pub fn from_definition(
        definition: &CollectionDefinition,
        id: u32,
        source: &str,
    ) -> SonicResult<CollectionSchema> {
        let mut schema = CollectionSchema {
            id,
            name: definition.name.value.clone(),
            version: 1,
            fields: Vec::new(),
            primary_key: Vec::new(),
            indexes: Vec::new(),
            next_field_id: 1,
            next_index_id: 1,
        };

        let mut indexes = Vec::new();
        let mut unique_fields = Vec::new();
        let mut layouts = Vec::new();
        for item in &definition.items {
            match item {
                CollectionItem::Field(field) => {
                    let (field_schema, primary, unique) = field_from_definition(field, source)?;
                    if schema.field(&field_schema.name).is_some() {
                        return Err(semantic_error(
                            source,
                            field.name.span,
                            format!("the field `{}` is defined twice", field.name.value),
                        ));
                    }
                    if schema.fields.len() >= MAX_FIELDS {
                        return Err(semantic_error(
                            source,
                            field.name.span,
                            format!("a collection may have at most {MAX_FIELDS} fields"),
                        ));
                    }
                    let id = schema.allocate_field_id();
                    if primary {
                        schema.primary_key.push(id);
                    }
                    if unique {
                        unique_fields.push(field.name.clone());
                    }
                    schema.fields.push(FieldSchema { id, ..field_schema });
                }
                CollectionItem::Index(index) => indexes.push(index),
                CollectionItem::Store { layout, fields, .. } => layouts.push((layout, fields)),
                CollectionItem::Retention(expression) => {
                    return Err(not_available(source, expression.span, "retention", 7));
                }
                CollectionItem::Downsample(rules) => {
                    let span = rules.first().map_or(definition.name.span, |rule| rule.span);
                    return Err(not_available(source, span, "downsampling", 7));
                }
            }
        }

        if schema.fields.is_empty() {
            return Err(semantic_error(
                source,
                definition.name.span,
                "a collection needs at least one field",
            ));
        }

        schema.settle_primary_key(source, definition.name.span)?;

        for (layout, fields) in layouts {
            for name in fields {
                let field = schema.live_field_mut(&name.value).ok_or_else(|| {
                    semantic_error(
                        source,
                        name.span,
                        format!("there is no field `{}`", name.value),
                    )
                })?;
                field.layout = match layout {
                    StoreLayout::Row => Layout::Row,
                    StoreLayout::Column => Layout::Column,
                };
            }
        }

        for index in indexes {
            schema.add_index(index, source)?;
        }
        for name in unique_fields {
            let definition = IndexDefinition {
                name: Name {
                    value: format!("{}_unique", name.value),
                    span: name.span,
                },
                fields: vec![name.clone()],
                using: None,
                unique: true,
                span: name.span,
            };
            schema.add_index(&definition, source)?;
        }

        Ok(schema)
    }

    fn live_field_mut(&mut self, name: &str) -> Option<&mut FieldSchema> {
        self.fields
            .iter_mut()
            .find(|field| !field.dropped && field.name == name)
    }

    fn allocate_field_id(&mut self) -> u16 {
        let id = self.next_field_id;
        self.next_field_id += 1;
        id
    }

    /// Check the primary key, or give a collection without one an `_id`.
    fn settle_primary_key(&mut self, source: &str, span: Span) -> SonicResult<()> {
        if self.primary_key.is_empty() {
            if self.field(IMPLICIT_KEY).is_some() {
                return Err(semantic_error(
                    source,
                    span,
                    format!(
                        "the collection has a field `{IMPLICIT_KEY}` but no primary key; mark the \
                         field that identifies a row with `primary`"
                    ),
                ));
            }
            let id = self.allocate_field_id();
            self.fields.insert(
                0,
                FieldSchema {
                    id,
                    name: IMPLICIT_KEY.to_owned(),
                    data_type: DataType::U64,
                    nullable: false,
                    default: None,
                    auto_increment: true,
                    layout: Layout::Row,
                    dropped: false,
                    missing: None,
                    encrypted: false,
                },
            );
            self.primary_key.push(id);
        }
        if self.primary_key.len() > MAX_KEY_FIELDS {
            return Err(semantic_error(
                source,
                span,
                format!("a primary key may span at most {MAX_KEY_FIELDS} fields"),
            ));
        }

        let increments: Vec<u16> = self
            .fields
            .iter()
            .filter(|field| field.auto_increment)
            .map(|field| field.id)
            .collect();
        if increments.len() > 1 {
            return Err(semantic_error(
                source,
                span,
                "a collection may have at most one auto_increment field",
            ));
        }
        if let Some(&id) = increments.first()
            && self.primary_key != [id]
        {
            let name = &self.field_by_id(id).expect("the field exists").name;
            return Err(semantic_error(
                source,
                span,
                format!("`{name}` is auto_increment, so it has to be the whole primary key"),
            ));
        }

        for &id in &self.primary_key.clone() {
            let field = self.field_by_id(id).expect("the field exists").clone();
            if !field.data_type.is_orderable() || matches!(field.data_type, DataType::GeoPoint) {
                return Err(semantic_error(
                    source,
                    span,
                    format!(
                        "`{}` is of type {}, which has no order and cannot be a primary key",
                        field.name, field.data_type
                    ),
                ));
            }
            if let Some(field) = self.fields.iter_mut().find(|candidate| candidate.id == id) {
                field.nullable = false;
            }
        }
        Ok(())
    }

    /// Add the index of `definition`, checking it against the fields.
    pub fn add_index(&mut self, definition: &IndexDefinition, source: &str) -> SonicResult<()> {
        let name = &definition.name;
        if self.index(&name.value).is_some() {
            return Err(semantic_error(
                source,
                name.span,
                format!("the index `{}` is defined twice", name.value),
            ));
        }
        if self.indexes.len() >= MAX_INDEXES {
            return Err(semantic_error(
                source,
                name.span,
                format!("a collection may have at most {MAX_INDEXES} indexes"),
            ));
        }
        let kind = match definition
            .using
            .as_ref()
            .map(|using| using.value.to_ascii_lowercase())
        {
            None => IndexKind::BTree,
            Some(kind) if kind == "btree" => IndexKind::BTree,
            Some(kind) if kind == "hash" => IndexKind::Hash,
            Some(kind) if kind == "blind" => IndexKind::Blind,
            Some(kind) if kind == "fulltext" => {
                let span = definition
                    .using
                    .as_ref()
                    .map_or(name.span, |using| using.span);
                return Err(not_available(source, span, "a full-text index", 3));
            }
            Some(kind) => {
                let span = definition
                    .using
                    .as_ref()
                    .map_or(name.span, |using| using.span);
                return Err(semantic_error(
                    source,
                    span,
                    format!("there is no index kind `{kind}`; use `btree` or `hash`"),
                ));
            }
        };
        if definition.fields.len() > MAX_KEY_FIELDS {
            return Err(semantic_error(
                source,
                name.span,
                format!("an index may span at most {MAX_KEY_FIELDS} fields"),
            ));
        }
        let mut fields = Vec::with_capacity(definition.fields.len());
        for field_name in &definition.fields {
            let field = self.field(&field_name.value).ok_or_else(|| {
                semantic_error(
                    source,
                    field_name.span,
                    format!("there is no field `{}` to index", field_name.value),
                )
            })?;
            if kind == IndexKind::Blind && !field.encrypted {
                return Err(semantic_error(
                    source,
                    field_name.span,
                    format!(
                        "`{}` is not encrypted; a blind index would reveal its value",
                        field.name
                    ),
                ));
            }
            if kind != IndexKind::Blind && field.encrypted {
                return Err(semantic_error(
                    source,
                    field_name.span,
                    format!(
                        "`{}` is encrypted and needs a blind index; an ordered or hash index would leak its ordering",
                        field.name
                    ),
                ));
            }
            if kind != IndexKind::Blind
                && (!field.data_type.is_orderable()
                    || matches!(field.data_type, DataType::GeoPoint))
            {
                return Err(semantic_error(
                    source,
                    field_name.span,
                    format!(
                        "`{}` is of type {}, which a btree or hash index cannot hold",
                        field.name, field.data_type
                    ),
                ));
            }
            if fields.contains(&field.id) {
                return Err(semantic_error(
                    source,
                    field_name.span,
                    format!("the index names `{}` twice", field_name.value),
                ));
            }
            fields.push(field.id);
        }
        let id = self.next_index_id;
        self.next_index_id = self.next_index_id.checked_add(1).ok_or_else(|| {
            semantic_error(
                source,
                name.span,
                "the collection has used every index identifier",
            )
        })?;
        self.indexes.push(IndexSchema {
            id,
            name: name.value.clone(),
            fields,
            kind,
            unique: definition.unique,
            building: false,
        });
        Ok(())
    }

    /// Add the field of `definition` to a collection that may hold rows.
    ///
    /// The rows that exist hold no value for the field, so the field has to
    /// accept null or have a default; the caller computes the default and
    /// stores it as the value of those rows.
    pub fn add_field(&mut self, definition: &FieldDefinition, source: &str) -> SonicResult<()> {
        let (field, primary, unique) = field_from_definition(definition, source)?;
        let span = definition.name.span;
        if primary || field.auto_increment {
            return Err(semantic_error(
                source,
                span,
                "the primary key of a collection is fixed when it is created",
            ));
        }
        if unique {
            return Err(semantic_error(
                source,
                span,
                format!(
                    "add `{}` first, then give it a unique index with `create unique index`",
                    field.name
                ),
            ));
        }
        if self.field(&field.name).is_some() {
            return Err(semantic_error(
                source,
                span,
                format!("`{}` has a field `{}` already", self.name, field.name),
            ));
        }
        if !field.nullable && field.default.is_none() {
            return Err(semantic_error(
                source,
                span,
                format!(
                    "`{}` cannot be null, so it needs a default for the rows that exist",
                    field.name
                ),
            ));
        }
        if self.fields.len() >= MAX_FIELDS {
            return Err(semantic_error(
                source,
                span,
                format!("a collection may have at most {MAX_FIELDS} fields"),
            ));
        }
        let id = self.next_field_id;
        self.next_field_id = id.checked_add(1).ok_or_else(|| {
            semantic_error(
                source,
                span,
                "the collection has used every field identifier",
            )
        })?;
        self.fields.push(FieldSchema { id, ..field });
        Ok(())
    }

    /// Drop the field called `name`, which no key and no index may hold.
    pub fn drop_field(&mut self, name: &Name, source: &str) -> SonicResult<()> {
        let field = self.field(&name.value).ok_or_else(|| {
            semantic_error(
                source,
                name.span,
                format!("`{}` has no field `{}`", self.name, name.value),
            )
        })?;
        let id = field.id;
        if self.is_key_field(id) {
            return Err(semantic_error(
                source,
                name.span,
                format!("`{}` is part of the primary key", name.value),
            ));
        }
        if let Some(index) = self.indexes.iter().find(|index| index.fields.contains(&id)) {
            return Err(semantic_error(
                source,
                name.span,
                format!(
                    "the index `{}` holds `{}`; drop the index first",
                    index.name, name.value
                ),
            ));
        }
        if self.live_fields().count() == 1 {
            return Err(semantic_error(
                source,
                name.span,
                "a collection keeps at least one field",
            ));
        }
        let field = self
            .fields
            .iter_mut()
            .find(|field| field.id == id)
            .expect("the field exists");
        field.dropped = true;
        Ok(())
    }

    /// Rename the field called `from` to `to`.
    pub fn rename_field(&mut self, from: &Name, to: &Name, source: &str) -> SonicResult<()> {
        if self.field(&to.value).is_some() {
            return Err(semantic_error(
                source,
                to.span,
                format!("`{}` has a field `{}` already", self.name, to.value),
            ));
        }
        let field = self
            .fields
            .iter_mut()
            .find(|field| !field.dropped && field.name == from.value)
            .ok_or_else(|| {
                semantic_error(
                    source,
                    from.span,
                    format!("there is no field `{}`", from.value),
                )
            })?;
        field.name = to.value.clone();
        Ok(())
    }

    /// Drop the index called `name`.
    pub fn drop_index(&mut self, name: &Name, source: &str) -> SonicResult<()> {
        let position = self
            .indexes
            .iter()
            .position(|index| index.name == name.value)
            .ok_or_else(|| {
                semantic_error(
                    source,
                    name.span,
                    format!("`{}` has no index `{}`", self.name, name.value),
                )
            })?;
        self.indexes.remove(position);
        Ok(())
    }

    fn header(&self) -> CollectionHeader {
        CollectionHeader {
            name: self.name.clone(),
            version: self.version,
            primary_key: self.primary_key.clone(),
            next_field_id: self.next_field_id,
            next_index_id: self.next_index_id,
        }
    }

    /// The writes that store this description of the collection.
    fn entries(&self) -> SonicResult<Vec<BatchOperation>> {
        let mut operations = Vec::with_capacity(1 + self.fields.len() + self.indexes.len());
        operations.push(put_entry(
            collection_key(self.id, COLLECTION_ENTRY, 0),
            &self.header(),
            &self.name,
        )?);
        for field in &self.fields {
            operations.push(put_entry(
                collection_key(self.id, FIELD_ENTRY, field.id),
                field,
                &field.name,
            )?);
        }
        for index in &self.indexes {
            operations.push(put_entry(
                collection_key(self.id, INDEX_ENTRY, index.id),
                index,
                &index.name,
            )?);
        }
        Ok(operations)
    }

    /// The writes that remove this description of the collection.
    fn removals(&self) -> Vec<BatchOperation> {
        let mut operations = vec![BatchOperation::Delete {
            key: collection_key(self.id, COLLECTION_ENTRY, 0),
        }];
        operations.extend(self.fields.iter().map(|field| BatchOperation::Delete {
            key: collection_key(self.id, FIELD_ENTRY, field.id),
        }));
        operations.extend(self.indexes.iter().map(|index| BatchOperation::Delete {
            key: collection_key(self.id, INDEX_ENTRY, index.id),
        }));
        operations.push(BatchOperation::Delete {
            key: sequence_key(self.id),
        });
        operations
    }
}

/// The schema of a field and whether it is primary and unique.
fn field_from_definition(
    definition: &FieldDefinition,
    source: &str,
) -> SonicResult<(FieldSchema, bool, bool)> {
    let data_type = resolve_type(&definition.data_type, source)?;
    let mut field = FieldSchema {
        id: 0,
        name: definition.name.value.clone(),
        data_type,
        nullable: true,
        default: None,
        auto_increment: false,
        layout: Layout::Row,
        dropped: false,
        missing: None,
        encrypted: false,
    };
    let (mut primary, mut unique, mut not_null, mut nullable) = (false, false, false, false);
    for constraint in &definition.constraints {
        match constraint {
            FieldConstraint::Primary(_) => primary = true,
            FieldConstraint::AutoIncrement(span) => {
                if !is_integer(&field.data_type) {
                    return Err(semantic_error(
                        source,
                        *span,
                        format!(
                            "auto_increment needs an integer field, and `{}` is {}",
                            field.name, field.data_type
                        ),
                    ));
                }
                field.auto_increment = true;
                primary = true;
            }
            FieldConstraint::NotNull(_) => not_null = true,
            FieldConstraint::Nullable(_) => nullable = true,
            FieldConstraint::Unique(_) => unique = true,
            FieldConstraint::Encrypted(_) => {
                field.encrypted = true;
            }
            FieldConstraint::Default(expression) => {
                if field.default.is_some() {
                    return Err(semantic_error(
                        source,
                        expression.span,
                        format!("`{}` has two defaults", field.name),
                    ));
                }
                check_default(expression, &field, source)?;
                field.default = Some(source[expression.span.start..expression.span.end].to_owned());
            }
        }
    }
    if not_null && nullable {
        return Err(semantic_error(
            source,
            definition.span,
            format!("`{}` cannot be both not_null and nullable", field.name),
        ));
    }
    if primary && nullable {
        return Err(semantic_error(
            source,
            definition.span,
            format!(
                "`{}` is part of the primary key, which cannot be null",
                field.name
            ),
        ));
    }
    if field.encrypted && (primary || unique) {
        return Err(semantic_error(
            source,
            definition.span,
            format!(
                "`{}` is encrypted and cannot be a primary or unique key; use a blind index when it is implemented",
                field.name
            ),
        ));
    }
    field.nullable = !(not_null || primary);
    if field.auto_increment && field.default.is_some() {
        return Err(semantic_error(
            source,
            definition.span,
            format!(
                "`{}` is auto_increment and cannot have a default",
                field.name
            ),
        ));
    }
    Ok((field, primary, unique))
}

fn is_integer(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::U8
            | DataType::U16
            | DataType::U32
            | DataType::U64
            | DataType::I8
            | DataType::I16
            | DataType::I32
            | DataType::I64
    )
}

/// Refuse a default that is a literal of a kind that its field cannot hold.
/// Other defaults, such as `now()`, are checked when the analyzer meets them.
fn check_default(expression: &Expression, field: &FieldSchema, source: &str) -> SonicResult<()> {
    let literal = match &expression.kind {
        ExpressionKind::Literal(literal) => literal,
        ExpressionKind::Unary {
            operator: UnaryOperator::Negate,
            operand,
        } => match &operand.kind {
            ExpressionKind::Literal(literal @ (Literal::Integer(_) | Literal::Number(_))) => {
                literal
            }
            _ => return Ok(()),
        },
        _ => return Ok(()),
    };
    let fits = match (literal, &field.data_type) {
        (Literal::Null, _) => field.nullable,
        (Literal::Bool(_), DataType::Bool) => true,
        (Literal::Integer(_), data_type) => {
            is_integer(data_type)
                || matches!(
                    data_type,
                    DataType::F32 | DataType::F64 | DataType::Decimal { .. }
                )
        }
        (Literal::Number(_), DataType::F32 | DataType::F64 | DataType::Decimal { .. }) => true,
        (Literal::String(_), DataType::String { .. } | DataType::Text | DataType::Json) => true,
        (Literal::String(text), DataType::Enum { variants }) => {
            if !variants.iter().any(|variant| variant.as_ref() == text) {
                return Err(semantic_error(
                    source,
                    expression.span,
                    format!(
                        "the default \"{text}\" is not one of the variants of `{}`",
                        field.name
                    ),
                ));
            }
            true
        }
        (Literal::String(_), DataType::Timestamp | DataType::Date) => true,
        (Literal::Duration(_), DataType::I64 | DataType::U64) => true,
        _ => false,
    };
    if !fits {
        return Err(semantic_error(
            source,
            expression.span,
            format!(
                "the default does not fit `{}`, which is {}",
                field.name, field.data_type
            ),
        ));
    }
    Ok(())
}

/// The type that `name` spells, such as `u64`, `string(255)`, or
/// `enum("active", "inactive")`.
pub fn resolve_type(name: &TypeName, source: &str) -> SonicResult<DataType> {
    let word = name.name.value.to_ascii_lowercase();
    let arguments = &name.arguments;
    let none = |data_type: DataType| -> SonicResult<DataType> {
        if arguments.is_empty() {
            Ok(data_type)
        } else {
            Err(semantic_error(
                source,
                name.span,
                format!("the type `{word}` takes no arguments"),
            ))
        }
    };
    let integer = |index: usize, what: &str, max: u64| -> SonicResult<u64> {
        match arguments.get(index).map(|argument| &argument.kind) {
            Some(ExpressionKind::Literal(Literal::Integer(value))) if (1..=max).contains(value) => {
                Ok(*value)
            }
            _ => Err(semantic_error(
                source,
                arguments
                    .get(index)
                    .map_or(name.span, |argument| argument.span),
                format!("`{word}` takes {what}, a whole number from 1 to {max}"),
            )),
        }
    };
    match word.as_str() {
        "bool" => none(DataType::Bool),
        "u8" => none(DataType::U8),
        "u16" => none(DataType::U16),
        "u32" => none(DataType::U32),
        "u64" => none(DataType::U64),
        "i8" => none(DataType::I8),
        "i16" => none(DataType::I16),
        "i32" => none(DataType::I32),
        "i64" => none(DataType::I64),
        "f32" => none(DataType::F32),
        "f64" => none(DataType::F64),
        "text" => none(DataType::Text),
        "bytes" => none(DataType::Bytes),
        "timestamp" => none(DataType::Timestamp),
        "date" => none(DataType::Date),
        "json" => none(DataType::Json),
        "geo_point" => none(DataType::GeoPoint),
        "string" => match arguments.len() {
            0 => Ok(DataType::String { max_len: None }),
            1 => Ok(DataType::String {
                max_len: Some(integer(0, "a length in bytes", MAX_ENTRY_PAYLOAD as u64)? as u32),
            }),
            _ => Err(semantic_error(
                source,
                name.span,
                "`string` takes at most a length",
            )),
        },
        "decimal" => {
            if arguments.len() != 2 {
                return Err(semantic_error(
                    source,
                    name.span,
                    "`decimal` takes a precision and a scale, as in decimal(12, 2)",
                ));
            }
            let precision = integer(0, "a precision", 38)? as u8;
            let scale = match &arguments[1].kind {
                ExpressionKind::Literal(Literal::Integer(scale))
                    if *scale <= u64::from(precision) =>
                {
                    *scale as u8
                }
                _ => {
                    return Err(semantic_error(
                        source,
                        arguments[1].span,
                        format!(
                            "the scale of a decimal is a whole number from 0 to its precision {precision}"
                        ),
                    ));
                }
            };
            Ok(DataType::Decimal { precision, scale })
        }
        "vector" => {
            if arguments.len() != 1 {
                return Err(semantic_error(
                    source,
                    name.span,
                    "`vector` takes its number of dimensions",
                ));
            }
            let limit = (MAX_ENTRY_PAYLOAD / 4) as u64;
            Ok(DataType::Vector {
                dimensions: integer(0, "a number of dimensions", limit)? as u32,
            })
        }
        "enum" => {
            if arguments.is_empty() {
                return Err(semantic_error(
                    source,
                    name.span,
                    "`enum` takes its variants, as in enum(\"a\", \"b\")",
                ));
            }
            if arguments.len() > usize::from(u16::MAX) {
                return Err(semantic_error(
                    source,
                    name.span,
                    "an enum has too many variants",
                ));
            }
            let mut variants: Vec<Arc<str>> = Vec::with_capacity(arguments.len());
            for argument in arguments {
                let ExpressionKind::Literal(Literal::String(text)) = &argument.kind else {
                    return Err(semantic_error(
                        source,
                        argument.span,
                        "a variant of an enum is a string",
                    ));
                };
                if variants.iter().any(|variant| variant.as_ref() == text) {
                    return Err(semantic_error(
                        source,
                        argument.span,
                        format!("the variant \"{text}\" appears twice"),
                    ));
                }
                variants.push(Arc::from(text.as_str()));
            }
            Ok(DataType::Enum { variants })
        }
        "geo_polygon" => Err(not_available(source, name.span, "the geo_polygon type", 3)),
        _ => Err(semantic_error(
            source,
            name.name.span,
            format!(
                "there is no type `{}`; the types are bool, u8, u16, u32, u64, i8, i16, i32, \
                 i64, f32, f64, decimal(p, s), string, string(n), text, bytes, timestamp, date, \
                 json, vector(n), geo_point, and enum(...)",
                name.name.value
            ),
        )),
    }
}

// ------------------------------------------------------------------- keys

fn collection_key(collection: u32, entry: u8, id: u16) -> Vec<u8> {
    let mut key = vec![CATALOG_NAMESPACE, COLLECTIONS];
    key.extend_from_slice(&collection.to_be_bytes());
    key.push(entry);
    if entry != COLLECTION_ENTRY {
        key.extend_from_slice(&id.to_be_bytes());
    }
    key
}

/// The key under which the auto-increment counter of a collection is kept.
/// Marker for tenant-scoped row and index keys.
pub const TENANT_ROW_MARKER: u8 = 0xFE;
/// Marker for tenant-scoped columnar segments.
pub const TENANT_COLUMN_MARKER: u8 = 0xFD;
/// Marker for tenant-scoped columnar counters.
pub const TENANT_COUNTER_MARKER: u8 = 0xFC;
/// Marker for the durable tenant registry.
pub const TENANT_REGISTRY_MARKER: u8 = 0xFB;
/// Marker for the durable per-tenant storage usage.
pub const TENANT_USAGE_MARKER: u8 = 0xFA;

/// The prefix of the rows or an index, in the legacy or tenant layout.
pub fn index_prefix_for(tenant: Option<u64>, collection: u32, index: u16) -> Vec<u8> {
    match tenant {
        Some(tenant) => tenant_index_prefix(tenant, collection, index),
        None => index_prefix(collection, index),
    }
}

/// The prefix of the rows or an index of one tenant.
pub fn tenant_index_prefix(tenant: u64, collection: u32, index: u16) -> Vec<u8> {
    let mut key = vec![DATA_NAMESPACE, 0, 0, 0, 0, TENANT_ROW_MARKER];
    key.extend_from_slice(&tenant.to_be_bytes());
    key.extend_from_slice(&collection.to_be_bytes());
    key.extend_from_slice(&index.to_be_bytes());
    key
}

fn registry_prefix() -> Vec<u8> {
    vec![DATA_NAMESPACE, 0, 0, 0, 0, TENANT_REGISTRY_MARKER]
}

/// The key that registers one tenant for admin scans and index builds.
pub fn tenant_registry_key(tenant: u64) -> Vec<u8> {
    let mut key = registry_prefix();
    key.extend_from_slice(&tenant.to_be_bytes());
    key
}

/// The key that records a tenant's stored bytes and rows.
pub fn tenant_usage_key(tenant: u64) -> Vec<u8> {
    let mut key = vec![DATA_NAMESPACE, 0, 0, 0, 0, TENANT_USAGE_MARKER];
    key.extend_from_slice(&tenant.to_be_bytes());
    key
}

/// The prefix under which every registered tenant appears.
pub fn tenant_registry_prefix() -> Vec<u8> {
    registry_prefix()
}

pub fn sequence_key(collection: u32) -> Vec<u8> {
    let mut key = vec![CATALOG_NAMESPACE, SEQUENCES];
    key.extend_from_slice(&collection.to_be_bytes());
    key
}

fn header_key() -> Vec<u8> {
    vec![CATALOG_NAMESPACE, HEADER]
}

fn security_key() -> Vec<u8> {
    vec![CATALOG_NAMESPACE, SECURITY]
}

fn known_privilege(privilege: &str) -> bool {
    matches!(
        privilege,
        "all"
            | "select"
            | "read"
            | "insert"
            | "update"
            | "delete"
            | "write"
            | "create"
            | "drop"
            | "alter"
            | "manage"
            | "system"
            | "execute"
    )
}

fn canonical_object_kind(kind: &str) -> Option<&'static str> {
    Some(match kind {
        "collection" | "collections" => "collection",
        "database" | "databases" => "database",
        "system" => "system",
        "role" | "roles" => "role",
        "policy" | "policies" => "policy",
        "index" | "indexes" | "indices" => "index",
        "audit" => "audit",
        "function" | "functions" => "function",
        "all" => "all",
        _ => return None,
    })
}

fn policy_mask_roles(expression: &Expression, source: &str) -> SonicResult<Vec<String>> {
    let ExpressionKind::Call {
        name,
        arguments,
        distinct: false,
        star: false,
        over: None,
    } = &expression.kind
    else {
        return Err(semantic_error(
            source,
            expression.span,
            "a mask target is written as `for role(\"viewer\", \"analyst\")`",
        ));
    };
    if !name.value.eq_ignore_ascii_case("role") {
        return Err(semantic_error(
            source,
            name.span,
            "the mask target function is `role`",
        ));
    }
    let mut roles = Vec::with_capacity(arguments.len());
    for argument in arguments {
        let ExpressionKind::Literal(Literal::String(role)) = &argument.kind else {
            return Err(semantic_error(
                source,
                argument.span,
                "a mask role is a string literal, such as `role(\"viewer\")`",
            ));
        };
        roles.push(role.clone());
    }
    if roles.is_empty() {
        return Err(semantic_error(
            source,
            expression.span,
            "`role()` needs at least one role name",
        ));
    }
    Ok(roles)
}

fn expression_text(source: &str, span: Span) -> SonicResult<&str> {
    source.get(span.start..span.end).ok_or_else(|| {
        SonicError::Internal("a policy expression lies outside the statement text".to_owned())
    })
}

/// The first bytes of every key of index `index` of collection
/// `collection`; the rows are index [`PRIMARY_INDEX`].
pub fn index_prefix(collection: u32, index: u16) -> Vec<u8> {
    let mut key = Vec::with_capacity(7);
    key.push(DATA_NAMESPACE);
    key.extend_from_slice(&collection.to_be_bytes());
    key.extend_from_slice(&index.to_be_bytes());
    key
}

/// The first key after every key that starts with `prefix`, or `None` when
/// no key follows them all.
pub fn prefix_end(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut end = prefix.to_vec();
    while let Some(last) = end.pop() {
        if last < 0xFF {
            end.push(last + 1);
            return Some(end);
        }
    }
    None
}

fn put_entry(key: Vec<u8>, entry: &impl Serialize, name: &str) -> SonicResult<BatchOperation> {
    let mut value = vec![CATALOG_FORMAT];
    serde_json::to_writer(&mut value, entry).map_err(|error| {
        SonicError::Internal(format!("the catalog cannot describe `{name}`: {error}"))
    })?;
    if key.len() + value.len() > MAX_ENTRY_PAYLOAD {
        return Err(sonic_core::error::QueryError::TypeError(format!(
            "the description of `{name}` takes {} bytes, more than the {MAX_ENTRY_PAYLOAD} that \
             one entry of the catalog may; an enum with fewer or shorter variants fits",
            value.len()
        ))
        .into());
    }
    Ok(BatchOperation::Put { key, value })
}

fn read_entry<T: for<'de> Deserialize<'de>>(value: &[u8]) -> SonicResult<T> {
    let (&format, body) = value
        .split_first()
        .ok_or_else(|| SonicError::Corruption("an entry of the catalog is empty".to_owned()))?;
    if format != CATALOG_FORMAT {
        return Err(SonicError::Corruption(format!(
            "an entry of the catalog has format {format}, this build reads {CATALOG_FORMAT}"
        )));
    }
    serde_json::from_slice(body).map_err(|error| {
        SonicError::Corruption(format!("an entry of the catalog cannot be read: {error}"))
    })
}

/// The entries of one collection, as the store holds them.
#[derive(Default)]
struct StoredCollection {
    header: Option<CollectionHeader>,
    fields: Vec<FieldSchema>,
    indexes: Vec<IndexSchema>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
struct CatalogHeader {
    next_collection_id: u32,

    /// Set when a change of the catalog made rows or index entries
    /// unreachable, and they have not been removed from the store yet.
    ///
    /// The marker is part of the same atomic write as the change that made
    /// them unreachable. A crash between the change and the reclaim therefore
    /// leaves the marker behind, and the next open finishes the work. A store
    /// that has nothing to reclaim does not scan its data on open, which keeps
    /// the cost of opening a large store independent of its size.
    #[serde(default)]
    pending_reclaim: bool,
}

// ---------------------------------------------------------------- catalog

/// Every collection of a database.
///
/// A catalog is a value: a change produces a new catalog and the writes that
/// store it, and the caller installs the new catalog only once the writes
/// are durable.
#[derive(Debug, Clone, Default)]
pub struct Catalog {
    by_name: HashMap<String, Arc<CollectionSchema>>,
    next_collection_id: u32,
    pending_reclaim: bool,
    security: SecurityCatalog,
}

/// A change of the catalog, and the writes that store it.
pub struct CatalogChange {
    pub catalog: Catalog,
    pub operations: Vec<BatchOperation>,
}

impl Catalog {
    /// Identifier of the first collection; zero is never handed out.
    const FIRST_COLLECTION_ID: u32 = 1;

    /// Read the catalog from the entries of its namespace, in key order.
    pub fn load(entries: impl IntoIterator<Item = (Vec<u8>, Vec<u8>)>) -> SonicResult<Catalog> {
        let corrupt = |what: String| SonicError::Corruption(format!("catalog: {what}"));
        let mut header: Option<CatalogHeader> = None;
        let mut parts: BTreeMap<u32, StoredCollection> = BTreeMap::new();
        let mut security = SecurityCatalog::default();

        for (key, value) in entries {
            match key.get(..2) {
                Some([CATALOG_NAMESPACE, HEADER]) if key.len() == 2 => {
                    header = Some(read_entry(&value)?)
                }
                Some([CATALOG_NAMESPACE, SECURITY]) if key.len() == 2 => {
                    security = read_entry(&value)?;
                }
                Some([CATALOG_NAMESPACE, COLLECTIONS]) => {
                    let id = key
                        .get(2..6)
                        .map(|bytes| u32::from_be_bytes(bytes.try_into().expect("four bytes")))
                        .ok_or_else(|| corrupt("a key of a collection is truncated".to_owned()))?;
                    let part = parts.entry(id).or_default();
                    match (key.get(6), key.len()) {
                        (Some(&COLLECTION_ENTRY), 7) => part.header = Some(read_entry(&value)?),
                        (Some(&FIELD_ENTRY), 9) => part.fields.push(read_entry(&value)?),
                        (Some(&INDEX_ENTRY), 9) => part.indexes.push(read_entry(&value)?),
                        _ => {
                            return Err(corrupt(format!(
                                "collection {id} has an entry of an unknown kind"
                            )));
                        }
                    }
                }
                Some([CATALOG_NAMESPACE, SEQUENCES]) => {}
                _ => return Err(corrupt("an entry lies outside the catalog".to_owned())),
            }
        }

        let (next_collection_id, pending_reclaim) = header
            .map_or((Self::FIRST_COLLECTION_ID, false), |header| {
                (header.next_collection_id, header.pending_reclaim)
            });
        let mut catalog = Catalog {
            by_name: HashMap::new(),
            next_collection_id,
            pending_reclaim,
            security,
        };
        for (
            id,
            StoredCollection {
                header: collection,
                fields,
                indexes,
            },
        ) in parts
        {
            let collection = collection
                .ok_or_else(|| corrupt(format!("collection {id} has fields but no description")))?;
            if id >= catalog.next_collection_id {
                return Err(corrupt(format!(
                    "collection {id} has an identifier that the catalog has not handed out"
                )));
            }
            let schema = CollectionSchema {
                id,
                name: collection.name,
                version: collection.version,
                fields,
                primary_key: collection.primary_key,
                indexes,
                next_field_id: collection.next_field_id,
                next_index_id: collection.next_index_id,
            };
            validate_loaded(&schema)
                .map_err(|what| corrupt(format!("collection `{}`: {what}", schema.name)))?;
            if catalog
                .by_name
                .insert(schema.name.clone(), Arc::new(schema))
                .is_some()
            {
                return Err(corrupt(format!(
                    "two collections share the name of collection {id}"
                )));
            }
        }
        for (name, policy) in &catalog.security.policies {
            if !catalog.by_name.contains_key(&policy.collection) {
                return Err(corrupt(format!(
                    "the policy `{name}` names the collection `{}`, which does not exist",
                    policy.collection
                )));
            }
        }
        Ok(catalog)
    }

    /// The collection called `name`.
    pub fn collection(&self, name: &str) -> Option<&Arc<CollectionSchema>> {
        self.by_name.get(name)
    }

    /// Every collection, in no particular order.
    pub fn collections(&self) -> impl Iterator<Item = &Arc<CollectionSchema>> {
        self.by_name.values()
    }

    /// Every catalog entry as a full image, for point-in-time catalog
    /// restoration. Sequence counters are deliberately absent: they are not
    /// part of the schema and keeping them ahead is safer than reusing an
    /// identifier after a restore.
    pub(crate) fn snapshot_entries(&self) -> SonicResult<Vec<BatchOperation>> {
        let mut operations = vec![self.header_entry()?, self.security_entry()?];
        let mut collections: Vec<&Arc<CollectionSchema>> = self.by_name.values().collect();
        collections.sort_by_key(|collection| collection.id);
        for collection in collections {
            operations.extend(collection.entries()?);
        }
        Ok(operations)
    }

    /// Replace the live catalog with a restored image. Catalog keys that the
    /// image does not name are deleted; sequence counters are preserved.
    pub(crate) fn install_image(
        engine: &dyn crate::store::Store,
        entries: &[(Vec<u8>, Vec<u8>)],
    ) -> SonicResult<()> {
        let wanted: std::collections::HashSet<&[u8]> =
            entries.iter().map(|(key, _)| key.as_slice()).collect();
        let start = vec![CATALOG_NAMESPACE];
        let end = prefix_end(&start);
        let mut operations = Vec::new();
        let mut resume = None;
        loop {
            let batch =
                engine.scan_batch(resume.as_deref().unwrap_or(&start), end.as_deref(), 4_096)?;
            for (key, _) in batch.entries {
                if key.get(1) == Some(&SEQUENCES) {
                    continue;
                }
                if !wanted.contains(key.as_slice()) {
                    operations.push(BatchOperation::Delete { key });
                }
            }
            match batch.resume {
                Some(next) => resume = Some(next),
                None => break,
            }
        }
        for (key, value) in entries {
            operations.push(BatchOperation::Put {
                key: key.clone(),
                value: value.clone(),
            });
        }
        engine.write_batch(&operations)
    }

    /// The roles and row policies of the database.
    pub fn security(&self) -> &SecurityCatalog {
        &self.security
    }

    /// The policies attached to `collection`, in name order.
    pub fn policies_for<'a>(
        &'a self,
        collection: &'a str,
    ) -> impl Iterator<Item = &'a PolicySchema> + 'a {
        self.security
            .policies
            .values()
            .filter(move |policy| policy.collection == collection)
    }

    fn security_entry(&self) -> SonicResult<BatchOperation> {
        put_entry(security_key(), &self.security, "the security catalog")
    }

    /// A collection whose name differs from `name` only in case, which would
    /// be too easy to confuse with it.
    fn confusable(&self, name: &str) -> Option<&str> {
        self.by_name
            .keys()
            .find(|existing| existing.eq_ignore_ascii_case(name) && existing.as_str() != name)
            .map(String::as_str)
    }

    fn allocate_collection_id(&mut self, source: &str, span: Span) -> SonicResult<u32> {
        let id = self.next_collection_id.max(Self::FIRST_COLLECTION_ID);
        self.next_collection_id = id.checked_add(1).ok_or_else(|| {
            semantic_error(
                source,
                span,
                "the database has used every collection identifier",
            )
        })?;
        Ok(id)
    }

    fn header_entry(&self) -> SonicResult<BatchOperation> {
        put_entry(
            header_key(),
            &CatalogHeader {
                next_collection_id: self.next_collection_id,
                pending_reclaim: self.pending_reclaim,
            },
            "the catalog",
        )
    }

    /// Create the role of `definition`; `None` means that it exists and the
    /// statement said `if not exists`.
    pub fn create_role(
        &self,
        definition: &RoleDefinition,
        source: &str,
    ) -> SonicResult<Option<CatalogChange>> {
        let name = &definition.name;
        if self.security.roles.contains_key(&name.value) {
            return Err(semantic_error(
                source,
                name.span,
                format!("the role `{}` exists already", name.value),
            ));
        }
        let mut rules = Vec::with_capacity(definition.rules.len());
        for rule in &definition.rules {
            let raw_kind = rule.object_kind.value.to_ascii_lowercase();
            let Some(object_kind) = canonical_object_kind(&raw_kind) else {
                return Err(semantic_error(
                    source,
                    rule.object_kind.span,
                    format!(
                        "`{}` is not a kind of object that a role may control",
                        rule.object_kind.value
                    ),
                ));
            };
            let mut privileges = Vec::with_capacity(rule.privileges.len());
            for privilege in &rule.privileges {
                let privilege = privilege.value.to_ascii_lowercase();
                if !known_privilege(&privilege) {
                    return Err(semantic_error(
                        source,
                        rule.span,
                        format!("`{}` is not a privilege", privilege),
                    ));
                }
                privileges.push(privilege);
            }
            if privileges.is_empty() || rule.objects.is_empty() {
                return Err(semantic_error(
                    source,
                    rule.span,
                    "a grant or deny needs a privilege and an object",
                ));
            }
            rules.push(PrivilegeSchema {
                grant: rule.grant,
                privileges,
                object_kind: object_kind.to_owned(),
                objects: rule
                    .objects
                    .iter()
                    .map(|object| object.value.clone())
                    .collect(),
            });
        }
        let mut catalog = self.clone();
        catalog.security.roles.insert(
            name.value.clone(),
            RoleSchema {
                name: name.value.clone(),
                rules,
            },
        );
        let mut operations = vec![catalog.security_entry()?];
        operations.push(catalog.header_entry()?);
        Ok(Some(CatalogChange {
            catalog,
            operations,
        }))
    }

    /// Create a row policy on a collection.
    pub fn create_policy(
        &self,
        policy: &CollectionPolicy,
        source: &str,
    ) -> SonicResult<Option<CatalogChange>> {
        if self.security.policies.contains_key(&policy.name.value) {
            return Err(semantic_error(
                source,
                policy.name.span,
                format!("the policy `{}` exists already", policy.name.value),
            ));
        }
        if !self.by_name.contains_key(&policy.collection.value) {
            return Err(self.missing(&policy.collection, source));
        }
        let mut filter = None;
        let mut deny = None;
        let mut masks = Vec::new();
        for item in &policy.items {
            match item {
                PolicyItem::Filter(expression) => {
                    if filter.is_some() {
                        return Err(semantic_error(
                            source,
                            policy.name.span,
                            "a policy may have only one filter",
                        ));
                    }
                    let text = expression_text(source, expression.span)?;
                    crate::parse_expression(text).map_err(|error| {
                        semantic_error(source, expression.span, error.to_string())
                    })?;
                    filter = Some(text.to_owned());
                }
                PolicyItem::Deny(expression) => {
                    if deny.is_some() {
                        return Err(semantic_error(
                            source,
                            policy.name.span,
                            "a policy may have only one deny condition",
                        ));
                    }
                    let text = expression_text(source, expression.span)?;
                    crate::parse_expression(text).map_err(|error| {
                        semantic_error(source, expression.span, error.to_string())
                    })?;
                    deny = Some(text.to_owned());
                }
                PolicyItem::Mask {
                    field,
                    expression,
                    roles,
                    span: _,
                } => {
                    let collection = self
                        .by_name
                        .get(&policy.collection.value)
                        .expect("the collection was checked above");
                    if collection.field(&field.value).is_none() {
                        return Err(self.missing(field, source));
                    }
                    let text = expression_text(source, expression.span)?;
                    crate::parse_expression(text).map_err(|error| {
                        semantic_error(source, expression.span, error.to_string())
                    })?;
                    let roles = match roles {
                        Some(roles) => policy_mask_roles(roles, source)?,
                        None => Vec::new(),
                    };
                    masks.push(MaskSchema {
                        field: field.value.clone(),
                        expression: text.to_owned(),
                        roles,
                    });
                }
                PolicyItem::Encrypt { span, .. } => {
                    return Err(not_available(source, *span, "column encryption", 4));
                }
                PolicyItem::Audit(_) => {
                    return Err(not_available(source, policy.name.span, "policy audit", 4));
                }
            }
        }
        if filter.is_none() && deny.is_none() && masks.is_empty() {
            return Err(semantic_error(
                source,
                policy.name.span,
                "a policy needs a `filter:`, a `deny where`, or a `mask`",
            ));
        }
        let mut catalog = self.clone();
        catalog.security.policies.insert(
            policy.name.value.clone(),
            PolicySchema {
                name: policy.name.value.clone(),
                collection: policy.collection.value.clone(),
                filter,
                deny,
                masks,
            },
        );
        let mut operations = vec![catalog.security_entry()?];
        operations.push(catalog.header_entry()?);
        Ok(Some(CatalogChange {
            catalog,
            operations,
        }))
    }

    /// Create the collection of `definition`. `None` means that it exists and
    /// the definition said `if not exists`.
    pub fn create_collection(
        &self,
        definition: &CollectionDefinition,
        source: &str,
    ) -> SonicResult<Option<CatalogChange>> {
        let name = &definition.name;
        if self.by_name.contains_key(&name.value) {
            if definition.if_not_exists {
                return Ok(None);
            }
            return Err(semantic_error(
                source,
                name.span,
                format!("the collection `{}` exists already", name.value),
            ));
        }
        if let Some(existing) = self.confusable(&name.value) {
            return Err(semantic_error(
                source,
                name.span,
                format!(
                    "the collection `{existing}` exists, and `{}` differs from it only in case",
                    name.value
                ),
            ));
        }
        let mut catalog = self.clone();
        let id = catalog.allocate_collection_id(source, name.span)?;
        let schema = CollectionSchema::from_definition(definition, id, source)?;
        let mut operations = vec![catalog.header_entry()?];
        operations.extend(schema.entries()?);
        catalog
            .by_name
            .insert(schema.name.clone(), Arc::new(schema));
        Ok(Some(CatalogChange {
            catalog,
            operations,
        }))
    }

    /// Drop the collection called `name`. `None` means that it does not exist
    /// and the statement said `if exists`.
    ///
    /// The rows of the collection stay behind under its identifier, which no
    /// collection receives again, so they can never be read as part of
    /// another collection.
    pub fn drop_collection(
        &self,
        name: &Name,
        if_exists: bool,
        source: &str,
    ) -> SonicResult<Option<CatalogChange>> {
        let Some(schema) = self.by_name.get(&name.value) else {
            if if_exists {
                return Ok(None);
            }
            return Err(self.missing(name, source));
        };
        let mut catalog = self.clone();
        let mut operations = schema.removals();
        catalog.pending_reclaim = true;
        catalog.by_name.remove(&name.value);
        let policies = catalog.security.policies.len();
        catalog
            .security
            .policies
            .retain(|_, policy| policy.collection != name.value);
        if catalog.security.policies.len() != policies {
            operations.push(catalog.security_entry()?);
        }
        operations.push(catalog.header_entry()?);
        Ok(Some(CatalogChange {
            catalog,
            operations,
        }))
    }

    /// Empty the collection called `name` at once, by moving it to a new
    /// identifier; the auto-increment counter continues where it was, under
    /// the new identifier.
    pub fn truncate_collection(
        &self,
        name: &Name,
        source: &str,
        sequence: Option<Vec<u8>>,
    ) -> SonicResult<CatalogChange> {
        let schema = self
            .by_name
            .get(&name.value)
            .ok_or_else(|| self.missing(name, source))?;
        let mut catalog = self.clone();
        let id = catalog.allocate_collection_id(source, name.span)?;
        let mut moved = CollectionSchema::clone(schema);
        moved.id = id;
        moved.version += 1;
        let mut operations = schema.removals();
        catalog.pending_reclaim = true;
        operations.push(catalog.header_entry()?);
        operations.extend(moved.entries()?);
        if let Some(sequence) = sequence {
            operations.push(BatchOperation::Put {
                key: sequence_key(id),
                value: sequence,
            });
        }
        catalog.by_name.insert(moved.name.clone(), Arc::new(moved));
        Ok(CatalogChange {
            catalog,
            operations,
        })
    }

    /// Install `schema`, a changed description of a collection that exists.
    pub fn replace_collection(&self, schema: CollectionSchema) -> SonicResult<CatalogChange> {
        let mut catalog = self.clone();
        let previous = catalog.by_name.get(&schema.name).ok_or_else(|| {
            SonicError::Internal(format!("the collection `{}` vanished", schema.name))
        })?;
        let mut operations: Vec<BatchOperation> = previous
            .indexes
            .iter()
            .filter(|index| !schema.indexes.iter().any(|kept| kept.id == index.id))
            .map(|index| BatchOperation::Delete {
                key: collection_key(schema.id, INDEX_ENTRY, index.id),
            })
            .collect();
        operations.extend(schema.entries()?);
        catalog
            .by_name
            .insert(schema.name.clone(), Arc::new(schema));
        Ok(CatalogChange {
            catalog,
            operations,
        })
    }

    /// Install `schema` and mark the data that the change made unreachable.
    ///
    /// The marker travels in the same atomic write as the change, so a crash
    /// between the change and the removal of the data leaves a catalog that
    /// asks for the removal on the next open.
    pub fn replace_collection_marking_reclaim(
        &self,
        schema: CollectionSchema,
    ) -> SonicResult<CatalogChange> {
        let mut change = self.replace_collection(schema)?;
        change.catalog.pending_reclaim = true;
        change.operations.push(change.catalog.header_entry()?);
        Ok(change)
    }

    /// Whether data that no collection or index names is waiting to be
    /// removed.
    pub fn pending_reclaim(&self) -> bool {
        self.pending_reclaim
    }

    /// Clear the marker once the data that it names has been removed.
    pub fn clear_pending_reclaim(&self) -> SonicResult<CatalogChange> {
        let mut catalog = self.clone();
        catalog.pending_reclaim = false;
        let operations = vec![catalog.header_entry()?];
        Ok(CatalogChange {
            catalog,
            operations,
        })
    }

    fn missing(&self, name: &Name, source: &str) -> SonicError {
        let hint = self
            .confusable(&name.value)
            .map(|existing| format!("; did you mean `{existing}`?"))
            .unwrap_or_default();
        semantic_error(
            source,
            name.span,
            format!("there is no collection `{}`{hint}", name.value),
        )
    }

    /// The first key of the catalog and the first key after it.
    pub fn key_range() -> (Vec<u8>, Vec<u8>) {
        (vec![CATALOG_NAMESPACE], vec![CATALOG_NAMESPACE + 1])
    }
}

/// Check a collection read back from the store against itself.
fn validate_loaded(schema: &CollectionSchema) -> Result<(), String> {
    if schema.primary_key.is_empty() {
        return Err("it has no primary key".to_owned());
    }
    let mut ids: Vec<u16> = schema.fields.iter().map(|field| field.id).collect();
    ids.sort_unstable();
    if ids.windows(2).any(|pair| pair[0] == pair[1]) {
        return Err("two fields share an identifier".to_owned());
    }
    if ids.last().is_some_and(|&last| last >= schema.next_field_id) {
        return Err("a field has an identifier that was not handed out".to_owned());
    }
    for &id in &schema.primary_key {
        match schema.field_by_id(id) {
            Some(field) if !field.dropped => {}
            _ => {
                return Err(format!(
                    "the primary key names field {id}, which it does not have"
                ));
            }
        }
    }
    let mut index_names = HashSet::with_capacity(schema.indexes.len());
    for index in &schema.indexes {
        if !index_names.insert(index.name.as_str()) {
            return Err(format!("two indexes share the name `{}`", index.name));
        }
        if index.id == PRIMARY_INDEX || index.id >= schema.next_index_id {
            return Err(format!(
                "the index `{}` has an identifier that was not handed out",
                index.name
            ));
        }
        for &id in &index.fields {
            match schema.field_by_id(id) {
                Some(field) if !field.dropped => {}
                _ => {
                    return Err(format!(
                        "the index `{}` names a field it does not have",
                        index.name
                    ));
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ast::StatementKind;
    use crate::parse_statement;

    fn definition(source: &str) -> CollectionDefinition {
        match parse_statement(source).unwrap().kind {
            StatementKind::CreateCollection(definition) => definition,
            other => panic!("{other:?}"),
        }
    }

    fn create(catalog: &Catalog, source: &str) -> SonicResult<CatalogChange> {
        catalog
            .create_collection(&definition(source), source)
            .map(|change| change.expect("created"))
    }

    fn error(source: &str) -> String {
        create(&Catalog::default(), source)
            .err()
            .expect("an error")
            .to_string()
    }

    /// Apply the writes of a change to a model of the store.
    fn apply(store: &mut BTreeMap<Vec<u8>, Vec<u8>>, change: &CatalogChange) {
        for operation in &change.operations {
            match operation {
                BatchOperation::Put { key, value } => {
                    store.insert(key.clone(), value.clone());
                }
                BatchOperation::Delete { key } => {
                    store.remove(key);
                }
            }
        }
    }

    fn reload(store: &BTreeMap<Vec<u8>, Vec<u8>>) -> Catalog {
        Catalog::load(
            store
                .iter()
                .map(|(key, value)| (key.clone(), value.clone())),
        )
        .unwrap()
    }

    const USERS: &str = r#"create collection users {
        id       : u64 primary auto_increment,
        name     : string(255) not_null,
        email    : string(320) unique not_null,
        age      : u16,
        status   : enum("active", "inactive", "banned") default "active",
        metadata : json,
        created  : timestamp default now(),
        index idx_email on email using hash,
        index idx_age on age using btree,
        store row for (id, name, email, status),
        store column for (age, metadata, created)
    }"#;

    #[test]
    fn the_documented_collection_builds_what_it_says() {
        let change = create(&Catalog::default(), USERS).unwrap();
        let users = change.catalog.collection("users").unwrap();
        assert_eq!(users.id, 1);
        assert_eq!(users.primary_key, [users.field("id").unwrap().id]);
        let id = users.field("id").unwrap();
        assert!(id.auto_increment && !id.nullable);
        assert!(!users.field("name").unwrap().nullable);
        assert!(users.field("age").unwrap().nullable);
        assert_eq!(
            users.field("status").unwrap().default.as_deref(),
            Some("\"active\"")
        );
        assert_eq!(
            users.field("created").unwrap().default.as_deref(),
            Some("now()")
        );
        assert_eq!(users.field("age").unwrap().layout, Layout::Column);
        let names: Vec<_> = users
            .indexes
            .iter()
            .map(|index| index.name.as_str())
            .collect();
        assert_eq!(names, ["idx_email", "idx_age", "email_unique"]);
        assert_eq!(users.index("idx_email").unwrap().kind, IndexKind::Hash);
        assert!(users.index("email_unique").unwrap().unique);
    }

    #[test]
    fn what_cannot_be_honoured_yet_is_refused_and_says_when_it_arrives() {
        for (source, feature) in [
            (
                "create collection t { n: string, index i on n using fulltext }",
                "full-text index",
            ),
            (
                "create collection t { ts: timestamp primary, retention 90d }",
                "retention",
            ),
            (
                "create collection t { ts: timestamp primary, downsample { after 1d : avg per 1m } }",
                "downsampling",
            ),
            ("create collection t { area: geo_polygon }", "geo_polygon"),
        ] {
            let message = error(source);
            assert!(
                message.contains(feature) && message.contains("phase"),
                "{message}"
            );
        }
    }

    #[test]
    fn invalid_definitions_are_refused_where_they_go_wrong() {
        for (source, expected) in [
            ("create collection t { a: u8, a: u8 }", "defined twice"),
            (
                "create collection t { a: integer }",
                "there is no type `integer`",
            ),
            ("create collection t { a: string(0) }", "from 1 to"),
            ("create collection t { a: decimal(10, 11) }", "scale"),
            (
                "create collection t { a: enum(\"x\", \"x\") }",
                "appears twice",
            ),
            (
                "create collection t { a: string auto_increment }",
                "needs an integer",
            ),
            (
                "create collection t { a: u64 auto_increment, b: u64 auto_increment }",
                "at most one",
            ),
            (
                "create collection t { a: u64 primary, b: u64 auto_increment }",
                "whole primary key",
            ),
            ("create collection t { a: json primary }", "no order"),
            (
                "create collection t { a: u8, index i on b }",
                "no field `b`",
            ),
            (
                "create collection t { a: json, index i on a }",
                "cannot hold",
            ),
            ("create collection t { a: u8, index i on (a, a) }", "twice"),
            (
                "create collection t { a: u8, index i on a using bitmap }",
                "no index kind",
            ),
            (
                "create collection t { a: u8 default \"x\" }",
                "does not fit",
            ),
            (
                "create collection t { a: enum(\"x\") default \"y\" }",
                "not one of the variants",
            ),
            ("create collection t { a: u8 not_null nullable }", "both"),
            ("create collection t { _id: u8 }", "no primary key"),
            (
                "create collection t { a: u8, store row for (b) }",
                "no field `b`",
            ),
        ] {
            let message = error(source);
            assert!(message.contains(expected), "{source}: {message}");
            assert!(message.contains("line 1, column"), "{message}");
        }
    }

    #[test]
    fn a_collection_without_a_primary_key_gets_an_id() {
        let change = create(&Catalog::default(), "create collection logs { line: text }").unwrap();
        let logs = change.catalog.collection("logs").unwrap();
        let id = logs.field(IMPLICIT_KEY).unwrap();
        assert!(id.auto_increment);
        assert_eq!(logs.primary_key, [id.id]);
        assert_eq!(logs.live_fields().next().unwrap().name, IMPLICIT_KEY);
    }

    #[test]
    fn the_catalog_reads_back_what_it_stored() {
        let mut store = BTreeMap::new();
        let change = create(&Catalog::default(), USERS).unwrap();
        apply(&mut store, &change);
        let change = create(
            &change.catalog,
            "create collection orders { id: u64 primary, total: decimal(12, 2) }",
        )
        .unwrap();
        apply(&mut store, &change);

        let loaded = reload(&store);
        for name in ["users", "orders"] {
            assert_eq!(loaded.collection(name), change.catalog.collection(name));
        }
        assert_eq!(loaded.next_collection_id, 3);

        // Every entry fits in one entry of the store.
        for (key, value) in &store {
            assert!(key.len() + value.len() <= MAX_ENTRY_PAYLOAD);
        }
    }

    #[test]
    fn identifiers_are_never_handed_out_twice() {
        let mut store = BTreeMap::new();
        let change = create(&Catalog::default(), "create collection a { x: u8 }").unwrap();
        apply(&mut store, &change);
        let name = Name {
            value: "a".to_owned(),
            span: Span::default(),
        };
        let dropped = change
            .catalog
            .drop_collection(&name, false, "a")
            .unwrap()
            .unwrap();
        apply(&mut store, &dropped);
        let catalog = reload(&store);
        assert!(catalog.collection("a").is_none());

        let change = create(&catalog, "create collection a { x: u8 }").unwrap();
        apply(&mut store, &change);
        assert_eq!(reload(&store).collection("a").unwrap().id, 2);

        let truncated = reload(&store)
            .truncate_collection(&name, "a", None)
            .unwrap();
        apply(&mut store, &truncated);
        let catalog = reload(&store);
        assert_eq!(catalog.collection("a").unwrap().id, 3);
        assert_eq!(
            store
                .keys()
                .filter(|key| key[1] == COLLECTIONS)
                .map(|key| key[2..6].to_vec())
                .collect::<std::collections::BTreeSet<_>>()
                .len(),
            1
        );
    }

    #[test]
    fn existence_is_checked_and_case_confusion_refused() {
        let change = create(&Catalog::default(), "create collection users { x: u8 }").unwrap();
        let catalog = change.catalog;
        assert!(
            create(&catalog, "create collection users { x: u8 }")
                .err()
                .unwrap()
                .to_string()
                .contains("exists already")
        );
        assert!(
            catalog
                .create_collection(
                    &definition("create collection if not exists users { x: u8 }"),
                    ""
                )
                .unwrap()
                .is_none()
        );
        assert!(
            create(&catalog, "create collection Users { x: u8 }")
                .err()
                .unwrap()
                .to_string()
                .contains("only in case")
        );

        let missing = Name {
            value: "Users".to_owned(),
            span: Span::default(),
        };
        let message = catalog
            .drop_collection(&missing, false, "Users")
            .err()
            .unwrap()
            .to_string();
        assert!(message.contains("did you mean `users`"), "{message}");
        assert!(
            catalog
                .drop_collection(&missing, true, "Users")
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn a_damaged_catalog_is_refused() {
        let mut store = BTreeMap::new();
        apply(&mut store, &create(&Catalog::default(), USERS).unwrap());

        // An entry that does not decode.
        let mut damaged = store.clone();
        let key = damaged.keys().nth(3).unwrap().clone();
        damaged.insert(key, vec![CATALOG_FORMAT, b'{']);
        assert!(Catalog::load(damaged).is_err());

        // A field without the description of its collection.
        let mut damaged = store.clone();
        damaged.remove(&collection_key(1, COLLECTION_ENTRY, 0));
        assert!(Catalog::load(damaged).is_err());

        // A collection that the header never handed out.
        let mut damaged = store.clone();
        damaged.remove(&header_key());
        assert!(Catalog::load(damaged).is_err());

        // A key outside the catalog.
        let mut damaged = store;
        damaged.insert(vec![DATA_NAMESPACE], vec![]);
        assert!(Catalog::load(damaged).is_err());
    }

    #[test]
    fn two_indexes_may_not_share_a_name() {
        let mut store = BTreeMap::new();
        apply(&mut store, &create(&Catalog::default(), USERS).unwrap());
        let catalog = reload(&store);
        let mut schema = CollectionSchema::clone(catalog.collection("users").unwrap());
        let repeated = schema.indexes[0].clone();
        schema.indexes.push(repeated);
        assert!(
            validate_loaded(&schema)
                .unwrap_err()
                .contains("share the name")
        );
    }

    #[test]
    fn prefix_ends_bound_their_prefixes() {
        assert_eq!(prefix_end(&[1, 2]), Some(vec![1, 3]));
        assert_eq!(prefix_end(&[1, 0xFF]), Some(vec![2]));
        assert_eq!(prefix_end(&[0xFF, 0xFF]), None);
        let prefix = index_prefix(7, 3);
        let end = prefix_end(&prefix).unwrap();
        let mut inside = prefix.clone();
        inside.extend_from_slice(&[0xFF; 20]);
        assert!(prefix <= inside && inside < end);
    }
}
