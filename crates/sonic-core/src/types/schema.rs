//! Schema, field, and index definitions for SonicDB collections.
//!
//! A [`Schema`] describes the structure of a collection (analogous to a table).
//! Each [`Field`] defines a named, typed column with nullable/default metadata.
//! [`IndexDef`] captures secondary index configurations.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use serde::{Deserialize, Deserializer, Serialize};

use super::datum::DataType;
use crate::error::SchemaError;
use crate::{SonicError, SonicResult};

/// Unique identifier for a collection (table) within a database.
pub type CollectionId = u64;

/// A schema describes the column layout of a collection.
///
/// Schemas are immutable once created; schema evolution produces a new version.
#[derive(Debug, Clone, Eq, Serialize)]
pub struct Schema {
    /// Schema version, incremented on each DDL change.
    pub version: u32,

    /// Ordered list of fields (column definitions).
    pub fields: Vec<Field>,

    /// Name-to-index lookup for O(1) field resolution.
    #[serde(skip)]
    field_index: HashMap<Arc<str>, usize>,
}

impl Schema {
    /// Create a new schema from an ordered list of fields.
    ///
    /// Returns an error when field names collide or when more than one field
    /// is marked as the primary key.
    pub fn new(fields: Vec<Field>) -> SonicResult<Self> {
        let mut field_index = HashMap::with_capacity(fields.len());
        let mut primary_key_count = 0usize;

        for (index, field) in fields.iter().enumerate() {
            if field_index.insert(Arc::clone(&field.name), index).is_some() {
                return Err(SonicError::Schema(SchemaError::InvalidDefinition(format!(
                    "duplicate field name: {}",
                    field.name
                ))));
            }
            if field.is_primary_key {
                primary_key_count += 1;
            }
        }

        if primary_key_count > 1 {
            return Err(SonicError::Schema(SchemaError::InvalidDefinition(
                "schema declares more than one primary key".to_owned(),
            )));
        }

        Ok(Self {
            version: 1,
            fields,
            field_index,
        })
    }

    /// Look up a field by name. Returns the field and its ordinal index.
    #[inline]
    pub fn field_by_name(&self, name: &str) -> Option<(usize, &Field)> {
        self.field_index
            .get(name)
            .map(|&index| (index, &self.fields[index]))
    }

    /// Returns the number of fields in this schema.
    #[inline]
    pub fn num_fields(&self) -> usize {
        self.fields.len()
    }

    /// Returns the field at the given ordinal index.
    #[inline]
    pub fn field(&self, index: usize) -> Option<&Field> {
        self.fields.get(index)
    }

    /// Returns the primary key field, if one is designated.
    pub fn primary_key(&self) -> Option<(usize, &Field)> {
        self.fields
            .iter()
            .enumerate()
            .find(|(_, field)| field.is_primary_key)
    }

    /// Compute the minimum fixed-width tuple size (excluding variable-length fields).
    ///
    /// This is used by the row-store page layout to estimate slot capacity.
    pub fn min_tuple_size(&self) -> usize {
        let mut size = 0usize;
        let nullable_count = self.fields.iter().filter(|field| field.nullable).count();
        size += nullable_count.div_ceil(8);
        for field in &self.fields {
            size += field.data_type.fixed_size().unwrap_or(4);
        }
        size
    }

    /// Rebuild the internal field index after deserialization.
    pub fn rebuild_index(&mut self) {
        self.field_index.clear();
        for (index, field) in self.fields.iter().enumerate() {
            self.field_index.insert(Arc::clone(&field.name), index);
        }
    }
}

impl PartialEq for Schema {
    fn eq(&self, other: &Self) -> bool {
        self.version == other.version && self.fields == other.fields
    }
}

impl<'de> Deserialize<'de> for Schema {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        struct SchemaRepr {
            version: u32,
            fields: Vec<Field>,
        }

        let repr = SchemaRepr::deserialize(deserializer)?;
        let mut schema = Schema {
            version: repr.version,
            fields: repr.fields,
            field_index: HashMap::new(),
        };
        schema.rebuild_index();
        Ok(schema)
    }
}

impl fmt::Display for Schema {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "Schema v{} ({} fields):",
            self.version,
            self.fields.len()
        )?;
        for (index, field) in self.fields.iter().enumerate() {
            write!(f, "  [{index}] {field}")?;
            if index < self.fields.len() - 1 {
                writeln!(f)?;
            }
        }
        Ok(())
    }
}

/// A single column definition within a schema.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Field {
    /// Column name (interned for cheap cloning).
    pub name: Arc<str>,

    /// Data type of values in this column.
    pub data_type: DataType,

    /// Whether this column allows NULL values.
    pub nullable: bool,

    /// Whether this field is the primary key.
    pub is_primary_key: bool,

    /// Whether the primary key should auto-increment (u64 only).
    pub auto_increment: bool,

    /// Whether this column has a UNIQUE constraint.
    pub is_unique: bool,

    /// Column-level metadata (e.g., encryption settings, masking rules).
    pub metadata: HashMap<String, String>,
}

impl Field {
    /// Create a new non-nullable field with the given name and type.
    pub fn new(name: impl Into<Arc<str>>, data_type: DataType) -> Self {
        Self {
            name: name.into(),
            data_type,
            nullable: false,
            is_primary_key: false,
            auto_increment: false,
            is_unique: false,
            metadata: HashMap::new(),
        }
    }

    /// Mark this field as nullable.
    #[inline]
    pub fn nullable(mut self) -> Self {
        self.nullable = true;
        self
    }

    /// Mark this field as the primary key.
    #[inline]
    pub fn primary_key(mut self) -> Self {
        self.is_primary_key = true;
        self
    }

    /// Mark this field as auto-incrementing primary key.
    #[inline]
    pub fn auto_increment(mut self) -> Self {
        self.is_primary_key = true;
        self.auto_increment = true;
        self
    }

    /// Mark this field as having a UNIQUE constraint.
    #[inline]
    pub fn unique(mut self) -> Self {
        self.is_unique = true;
        self
    }

    /// Add a metadata key-value pair.
    #[inline]
    pub fn with_metadata(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.metadata.insert(key.into(), value.into());
        self
    }
}

impl fmt::Display for Field {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.name, self.data_type)?;
        if self.is_primary_key {
            write!(f, " PRIMARY")?;
        }
        if self.auto_increment {
            write!(f, " AUTO_INCREMENT")?;
        }
        if self.is_unique {
            write!(f, " UNIQUE")?;
        }
        if !self.nullable {
            write!(f, " NOT NULL")?;
        }
        Ok(())
    }
}

/// Describes a column definition for DDL operations (superset of [`Field`]).
///
/// This includes additional properties like default values, encryption markers,
/// and storage placement hints that are resolved during schema compilation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ColumnDef {
    /// The base field definition.
    pub field: Field,

    /// Default value expression (evaluated at insert time).
    pub default_expr: Option<String>,

    /// Whether this column should be encrypted at rest.
    pub encrypted: bool,

    /// Storage placement hint: `Some("row")` or `Some("column")`.
    pub store_hint: Option<String>,
}

/// Type of secondary index.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum IndexType {
    /// B+ tree index (default). Supports ordered scans.
    BTree,
    /// Hash index. O(1) exact-match lookups only.
    Hash,
    /// Full-text search index (inverted index).
    FullText,
    /// HNSW index for approximate nearest-neighbor vector search.
    Hnsw,
    /// R-tree index for geospatial queries.
    RTree,
}

impl fmt::Display for IndexType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            IndexType::BTree => write!(f, "btree"),
            IndexType::Hash => write!(f, "hash"),
            IndexType::FullText => write!(f, "fulltext"),
            IndexType::Hnsw => write!(f, "hnsw"),
            IndexType::RTree => write!(f, "rtree"),
        }
    }
}

/// Definition of a secondary index on a collection.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexDef {
    /// Index name (must be unique within the collection).
    pub name: Arc<str>,

    /// Names of the columns included in this index, in key order.
    pub columns: Vec<Arc<str>>,

    /// Type of index structure.
    pub index_type: IndexType,

    /// Whether this is a unique index.
    pub is_unique: bool,

    /// Index-specific parameters (e.g., HNSW `m`, `ef_construction`).
    pub params: HashMap<String, String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_schema() -> Schema {
        Schema::new(vec![
            Field::new("id", DataType::U64).primary_key(),
            Field::new("name", DataType::String { max_len: Some(255) }),
            Field::new("age", DataType::U16).nullable(),
        ])
        .unwrap()
    }

    #[test]
    fn test_schema_field_by_name() {
        let schema = sample_schema();

        assert_eq!(schema.num_fields(), 3);

        let (index, field) = schema.field_by_name("name").unwrap();
        assert_eq!(index, 1);
        assert_eq!(field.name.as_ref(), "name");
        assert!(!field.nullable);

        let (index, field) = schema.field_by_name("age").unwrap();
        assert_eq!(index, 2);
        assert!(field.nullable);

        assert!(schema.field_by_name("nonexistent").is_none());
    }

    #[test]
    fn test_schema_primary_key() {
        let schema = Schema::new(vec![
            Field::new("id", DataType::U64).auto_increment(),
            Field::new("email", DataType::String { max_len: Some(320) }).unique(),
        ])
        .unwrap();

        let (index, primary_key) = schema.primary_key().unwrap();
        assert_eq!(index, 0);
        assert_eq!(primary_key.name.as_ref(), "id");
        assert!(primary_key.auto_increment);
    }

    #[test]
    fn test_schema_rejects_duplicate_field_names() {
        let error = Schema::new(vec![
            Field::new("id", DataType::U64),
            Field::new("id", DataType::I64),
        ])
        .unwrap_err();

        assert!(error.to_string().contains("duplicate field name"));
    }

    #[test]
    fn test_schema_rejects_multiple_primary_keys() {
        let error = Schema::new(vec![
            Field::new("id", DataType::U64).primary_key(),
            Field::new("tenant_id", DataType::U64).primary_key(),
        ])
        .unwrap_err();

        assert!(error.to_string().contains("more than one primary key"));
    }

    #[test]
    fn test_field_display() {
        let field = Field::new("user_id", DataType::U64)
            .primary_key()
            .auto_increment();
        assert_eq!(
            field.to_string(),
            "user_id: u64 PRIMARY AUTO_INCREMENT NOT NULL"
        );
    }

    #[test]
    fn test_min_tuple_size() {
        let schema = Schema::new(vec![
            Field::new("id", DataType::U64),
            Field::new("age", DataType::U16),
            Field::new("active", DataType::Bool),
            Field::new("name", DataType::String { max_len: None }).nullable(),
        ])
        .unwrap();

        assert_eq!(schema.min_tuple_size(), 16);
    }

    #[test]
    fn test_schema_roundtrip_preserves_field_lookup() {
        let schema = sample_schema();
        let json = serde_json::to_string(&schema).unwrap();
        let restored: Schema = serde_json::from_str(&json).unwrap();

        assert_eq!(restored, schema);
        assert!(restored.field_by_name("id").is_some());
        assert!(restored.field_by_name("name").is_some());
        assert!(restored.field_by_name("age").is_some());
        assert_eq!(restored.field_by_name("id").unwrap().0, 0);
    }
}
