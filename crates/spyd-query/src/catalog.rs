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

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use spyd_core::types::bits::MAX_BITS;
use spyd_core::types::datum::{CompositeField, DataType, Value};
use spyd_core::{SpydError, SpydResult};
use spyd_storage::{BatchOperation, MAX_ENTRY_PAYLOAD};

use crate::ast::{
    CollectionDefinition, CollectionItem, CollectionPolicy, ExclusionDefinition, Expression,
    ExpressionKind, FieldConstraint, FieldDefinition, ForeignKeyDefinition, IndexDefinition,
    Literal, Name, PolicyItem, RoleDefinition, RulePolicy, StoreLayout, TypeFieldDefinition,
    TypeName, UnaryOperator,
};
use crate::collation::Collation;
use crate::diagnostic::{not_available, semantic_error};
use crate::row::FieldTypes;
use crate::token::{Span, TokenKind};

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

/// The identifier that the rows of a collection written in the partitioned
/// format carry in place of an index identifier.
///
/// It is not an index: every row of such a collection is stored under this
/// marker and then the identifier of its partition, so one collection can
/// have several disjoint row prefixes.
pub const PARTITIONED_PRIMARY: u16 = 0x8000;

/// The partition format of a collection written before rows were placed by
/// their partition field: every row lives under [`PRIMARY_INDEX`].
pub const PARTITION_FORMAT_LEGACY: u8 = 0;
/// The partition format of a collection created with `partition by`: a row is
/// hashed into one of [`crate::partition::PARTITION_BUCKETS`] partitions and
/// stored under [`PARTITIONED_PRIMARY`] and its partition.
pub const PARTITION_FORMAT_HASH: u8 = 1;
/// The partition format of a collection created with
/// `partition by range`: a row is placed by its partition field between
/// ordered boundaries.
pub const PARTITION_FORMAT_RANGE: u8 = 2;
/// The partition format of a collection created with
/// `partition by list`: each listed value owns a partition and unlisted
/// values share the default partition.
pub const PARTITION_FORMAT_LIST: u8 = 3;

/// Most fields that a collection may have, counting the dropped ones.
pub const MAX_FIELDS: usize = 1_024;
/// Most indexes that a collection may have.
pub const MAX_INDEXES: usize = 64;
/// Most foreign keys that a collection may have.
pub const MAX_FOREIGN_KEYS: usize = 32;
/// Most exclusion constraints that a collection may have.
pub const MAX_EXCLUSIONS: usize = 32;
/// Most fields that a primary key or an index may span.
pub const MAX_KEY_FIELDS: usize = 16;

/// Name of the field that a collection without a primary key receives.
pub const IMPLICIT_KEY: &str = "_id";

/// The field a schemaless collection keeps its undeclared values in.
///
/// It is added when the collection is created, so a query reads it like any
/// other field and an index may be built over an expression on it.
pub const DOCUMENT_FIELD: &str = "document";

/// The schema that every database holds, and the one that an unqualified name
/// resolves in.
pub const DEFAULT_SCHEMA: &str = "public";

/// Most schemas that a database may hold.
pub const MAX_SCHEMAS: usize = 1_024;

/// Most bytes that the name of a schema may take.
pub const MAX_SCHEMA_NAME: usize = 63;

/// Convert one literal range boundary to the type of the partition field.
fn partition_boundary(
    expression: &Expression,
    data_type: &DataType,
    source: &str,
) -> SpydResult<Value> {
    let value = match &expression.kind {
        ExpressionKind::Literal(Literal::Integer(value)) => Value::U64(*value),
        ExpressionKind::Literal(Literal::Number(value)) => match value.parse::<f64>() {
            Ok(value) => Value::F64(value),
            Err(_) => {
                return Err(semantic_error(
                    source,
                    expression.span,
                    "a range boundary is not a number",
                ));
            }
        },
        ExpressionKind::Literal(Literal::String(value)) => Value::Text(Arc::from(value.as_str())),
        _ => {
            return Err(semantic_error(
                source,
                expression.span,
                "a range boundary must be a literal",
            ));
        }
    };
    crate::types::coerce(&value, data_type).map_err(|error| {
        semantic_error(
            source,
            expression.span,
            format!("the range boundary does not fit the partition field: {error}"),
        )
    })
}

/// The schema of a collection that was described before the catalog held
/// schemas. Every such collection lives in the default schema.
fn default_schema() -> String {
    DEFAULT_SCHEMA.to_owned()
}

/// Whether `name` may name a schema.
///
/// A schema name is an identifier: it is never empty, never longer than
/// [`MAX_SCHEMA_NAME`], and never holds the separator that the catalog joins a
/// schema and a name with.
pub fn valid_schema_name(name: &str) -> Result<(), String> {
    if name.is_empty() {
        return Err("a schema name is not empty".to_owned());
    }
    if name.len() > MAX_SCHEMA_NAME {
        return Err(format!(
            "a schema name is at most {MAX_SCHEMA_NAME} bytes, and `{name}` is {}",
            name.len()
        ));
    }
    if name.chars().any(|character| character.is_control()) {
        return Err(format!(
            "a schema name has no control character, and `{name}` does"
        ));
    }
    Ok(())
}

/// The key under which a named object of a schema is held by a map of the
/// catalog: its schema and its name.
///
/// An object of the default schema keeps its plain name, so a catalog written
/// before schemas existed reads back unchanged, and a name is never ambiguous
/// because the separator is a byte that no name may hold.
fn object_key(schema: &str, name: &str) -> String {
    if schema == DEFAULT_SCHEMA {
        name.to_owned()
    } else {
        format!("{schema}\u{1}{name}")
    }
}

/// The schema and the name of an object held under `key`.
fn split_object_key(key: &str) -> (&str, &str) {
    match key.split_once('\u{1}') {
        Some((schema, name)) => (schema, name),
        None => (DEFAULT_SCHEMA, key),
    }
}

/// A named composite type: the fields that `create type` declared.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompositeTypeSchema {
    /// The schema that holds the type.
    #[serde(default = "default_schema")]
    pub schema: String,
    pub name: String,
    /// The fields, in declaration order.
    pub fields: Vec<CompositeField>,
}

impl CompositeTypeSchema {
    /// The type as a column names it: its schema and its name.
    pub fn qualified_name(&self) -> String {
        display_name(&self.schema, &self.name)
    }

    /// The analytic type that a column of this named type holds.
    pub fn data_type(&self) -> DataType {
        DataType::Composite {
            name: Arc::from(self.qualified_name().as_str()),
            fields: self.fields.clone().into(),
        }
    }
}

/// A field of a collection.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FieldSchema {
    pub id: u16,
    pub name: String,
    pub data_type: DataType,
    pub nullable: bool,
    /// The default, as SpydQL text, evaluated when a row omits the field.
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
    pub missing: Option<spyd_core::types::datum::Value>,
    /// Whether the field's value is stored in an authenticated envelope.
    #[serde(default)]
    pub encrypted: bool,
    /// Row expressions that every value of this field must satisfy.
    #[serde(default)]
    pub checks: Vec<String>,
    /// How the text values of the field compare. A catalog that was written
    /// before collations existed reads back as `binary`, which is the order
    /// that the keys of the store already have.
    #[serde(default)]
    pub collation: Collation,
}

impl FieldSchema {
    /// Whether the field compares text without case.
    pub fn is_nocase(&self) -> bool {
        self.collation == Collation::Nocase
    }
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
    /// An inverted index over the words of one text field. It answers the
    /// predicate `match`, with every query term required, and it carries the
    /// positions that a phrase would need.
    FullText,
    /// A vector index over one `vector(n)` field. The DDL kind is `hnsw`, and
    /// this build keeps that name in the catalog, but its entries are an
    /// exact flat list of the vectors of the collection: a nearest-neighbor
    /// query scans the list and returns the exact top-k. The HNSW graph, its
    /// construction parameters, and the recall that it trades away are
    /// pending; no approximate result is ever returned.
    Hnsw,
    /// A geo index over one `geo_point` field. The DDL kind is `rtree`, and
    /// this build keeps that name in the catalog, but its entries are an exact
    /// cell index ([`crate::geo`]): a box or a circle reads the cells that it
    /// covers, and a nearest-neighbor query reads the exact entries and
    /// measures them. The R-tree, its bounding rectangles, and the traversal
    /// that would let a nearest-neighbor query skip the cells that cannot hold
    /// a nearer row are pending; no approximate result is ever returned.
    Geo,
    /// Bidirectional property-graph adjacency index (`using graph (from, to[, weight])`).
    Graph,
}

impl IndexKind {
    pub fn as_str(self) -> &'static str {
        match self {
            IndexKind::BTree => "btree",
            IndexKind::Hash => "hash",
            IndexKind::Blind => "blind",
            IndexKind::FullText => "fulltext",
            IndexKind::Hnsw => "hnsw",
            IndexKind::Geo => "rtree",
            IndexKind::Graph => "graph",
        }
    }

    /// Whether the index holds one posting for each term of a row rather
    /// than one key for the row.
    pub fn is_fulltext(self) -> bool {
        matches!(self, IndexKind::FullText)
    }

    /// Whether the index holds one entry for each vector of a row rather
    /// than a key that answers equality and ranges.
    pub fn is_vector(self) -> bool {
        matches!(self, IndexKind::Hnsw)
    }

    /// Whether the index holds one entry for each point of a row, keyed by the
    /// cell of the grid that the point falls in.
    pub fn is_geo(self) -> bool {
        matches!(self, IndexKind::Geo)
    }

    /// Whether the index stores bidirectional graph adjacency entries.
    pub fn is_graph(self) -> bool {
        matches!(self, IndexKind::Graph)
    }

    /// Whether the index holds one key for a row whose bytes answer equality
    /// and ranges.
    pub fn is_keyed(self) -> bool {
        matches!(self, IndexKind::BTree | IndexKind::Hash | IndexKind::Blind)
    }
}

/// Whether `data_type` is supported as a vertex identifier in `IndexKind::Graph` and graph walks.
pub(crate) fn is_graph_node_type(data_type: &DataType) -> bool {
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
            | DataType::String { .. }
            | DataType::Text
            | DataType::Uuid
    )
}

/// Whether `data_type` is supported as an edge weight in `IndexKind::Graph`.
pub(crate) fn is_graph_weight_type(data_type: &DataType) -> bool {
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
            | DataType::F32
            | DataType::F64
    )
}

/// A secondary index of a collection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexSchema {
    pub id: u16,
    pub name: String,
    pub fields: Vec<u16>,
    /// The direction of every field inside the index key, in the order of
    /// `fields`.
    ///
    /// An index that stores a field descending sorts it in reverse inside the
    /// key, which is what makes an ordinary forward scan of the index deliver
    /// `order by field desc` without a sort. The list is empty for an index
    /// written before this field existed, and every field of it is then
    /// ascending, which is exactly what such an index holds.
    #[serde(default)]
    pub directions: Vec<crate::keys::Direction>,
    pub kind: IndexKind,
    pub unique: bool,
    /// Set while the index is filled from the rows that exist. An index that
    /// a crash left building is removed when the database opens; its
    /// identifier is never handed out again.
    #[serde(default)]
    pub building: bool,
}

impl IndexSchema {
    /// The direction of the field at `slot` of the index key.
    ///
    /// An index written before directions existed carries no list, and every
    /// field of it is ascending, which is what such an index holds.
    pub fn direction(&self, slot: usize) -> crate::keys::Direction {
        self.directions.get(slot).copied().unwrap_or_default()
    }
}

/// The comparison that an exclusion constraint makes between the fields of
/// two rows.
///
/// Only equality is implemented. The value is persisted rather than implied
/// so that a catalog written by a build that understands more operators is
/// read back as what it says, and refused by [`validate_loaded`] instead of
/// being enforced as equality.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum ExclusionOperator {
    /// Two rows may not hold the same values: `exclude (field with =)`.
    #[default]
    Equal,
}

/// An exclusion constraint of a collection: no two rows of it agree on the
/// fields that the constraint spans.
///
/// A row that holds a null in one of the fields promises nothing, as it does
/// for a unique index. The constraint is enforced against the rows as they
/// are stored, so a row policy or a mask cannot hide a row that a write would
/// conflict with.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExclusionSchema {
    pub name: String,
    /// The fields that the constraint spans.
    pub fields: Vec<u16>,
    /// How the fields are compared. A catalog written before the field
    /// existed holds equality, which is the only operator that this build
    /// writes.
    #[serde(default)]
    pub operator: ExclusionOperator,
}

/// A foreign key of a collection: the local fields hold the values of a key of
/// another collection.
///
/// The constraint names the parent by name rather than by identifier, so that
/// the catalog of a database that only holds a child reads as what it says.
/// The parent of a constraint cannot be dropped while the constraint exists,
/// so the name always resolves.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForeignKeySchema {
    pub name: String,
    /// The fields of this collection, in the order of `parent_fields`.
    pub fields: Vec<u16>,
    /// The schema of the collection that the local fields reference.
    ///
    /// A constraint written before the catalog held schemas reads back as one
    /// that names the default schema, which is where its parent lives.
    #[serde(default = "default_schema")]
    pub parent_schema: String,
    /// The collection that the local fields reference.
    pub parent: String,
    /// The fields of the parent that the local fields hold the values of, in
    /// the order of the key they name: its primary key, or the fields of one
    /// of its unique indexes, in the order that the key holds them.
    pub parent_fields: Vec<u16>,
}

impl ForeignKeySchema {
    /// The collection that this constraint names, as it is written:
    /// `schema.collection`, or `collection` when it lives in the default
    /// schema.
    pub fn parent_display(&self) -> String {
        if self.parent_schema == DEFAULT_SCHEMA {
            self.parent.clone()
        } else {
            format!("{}.{}", self.parent_schema, self.parent)
        }
    }
}

/// The persisted roles and row policies of a database.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct SecurityCatalog {
    /// Bumped by every change to roles, row policies, or rule policies, so
    /// nodes that share security can tell which of two catalogs is newer.
    #[serde(default)]
    pub security_version: u64,
    /// When the roles and policies last changed, in microseconds.
    #[serde(default)]
    pub security_updated_us: i64,
    #[serde(default)]
    pub roles: BTreeMap<String, RoleSchema>,
    #[serde(default)]
    pub policies: BTreeMap<String, PolicySchema>,
    /// Rules that apply to every collection and hide the rows where a
    /// condition holds. They are evaluated with the collection fields bound to
    /// `row`, so one rule can name fields that only some collections have.
    #[serde(default)]
    pub rule_policies: BTreeMap<String, RulePolicySchema>,
    #[serde(default)]
    pub views: BTreeMap<String, ViewSchema>,
    /// Tables read from outside this database, keyed by schema and name.
    #[serde(default)]
    pub external_tables: BTreeMap<String, ExternalTableSchema>,
    #[serde(default)]
    pub functions: BTreeMap<String, FunctionSchema>,
    #[serde(default)]
    pub aggregates: BTreeMap<String, AggregateSchema>,
    #[serde(default)]
    pub procedures: BTreeMap<String, ProcedureSchema>,
    #[serde(default)]
    pub triggers: BTreeMap<String, TriggerSchema>,
    #[serde(default)]
    pub sequences: BTreeMap<String, u64>,
    /// Named change streams, keyed by schema and name.
    ///
    /// A change stream is a durable cursor over the logical change log: the
    /// cursor is here, so a consumer that stops resumes where it stopped rather
    /// than replaying the collection. It is not a replication slot — a slot is
    /// a replica's position, and this is an application's.
    #[serde(default)]
    pub change_streams: BTreeMap<String, ChangeStreamSchema>,
    /// Data streams: a collection and the lifecycle that ages its rows.
    #[serde(default)]
    pub data_streams: BTreeMap<String, DataStreamSchema>,
    /// Transforms: a pipeline that runs on a schedule and writes a collection.
    #[serde(default)]
    pub transforms: BTreeMap<String, crate::transform::TransformSchema>,
    /// Ingestion pipelines: a source, a transform and a sink, declared once.
    #[serde(default)]
    pub pipelines: BTreeMap<String, crate::pipeline::PipelineSchema>,
    /// Stream jobs: a windowed aggregation over a change stream.
    #[serde(default)]
    pub stream_jobs: BTreeMap<String, crate::streamjob::StreamJobSchema>,
}

impl SecurityCatalog {
    /// Record that roles or policies changed.
    pub(crate) fn touch(&mut self) {
        self.security_version = self.security_version.saturating_add(1);
        self.security_updated_us = crate::database::now_micros();
    }

    /// The hashed pieces a fingerprint is composed from, computed once per
    /// catalog so that fingerprinting a statement is a lookup, not a
    /// serialisation of every role.
    pub fn fingerprint_parts(&self) -> FingerprintParts {
        let base = serde_json::json!({
            "roles": self.roles,
            "rule_policies": self.rule_policies,
        });
        FingerprintParts {
            base: sha256(base.to_string().as_bytes()),
            policies: self
                .policies
                .values()
                .map(|policy| {
                    let body = serde_json::to_string(policy).unwrap_or_default();
                    (
                        policy.name.clone(),
                        policy.collection.clone(),
                        format!("{}.{}", policy.collection_schema, policy.collection),
                        sha256(body.as_bytes()),
                    )
                })
                .collect(),
        }
    }

    /// A hash of everything that decides access to `collections`: every
    /// role, every rule policy, and the row policies on those collections
    /// (all row policies when `collections` is `None`). Two nodes with the
    /// same fingerprint answer a statement over those collections alike.
    pub fn fingerprint(&self, collections: Option<&BTreeSet<String>>) -> String {
        self.fingerprint_parts().fingerprint(collections)
    }
}

fn sha256(bytes: &[u8]) -> [u8; 32] {
    <sha2::Sha256 as sha2::Digest>::digest(bytes).into()
}

/// Precomputed hashes of a security catalog: one for all roles and rule
/// policies, one per row policy.
#[derive(Debug, Clone)]
pub struct FingerprintParts {
    base: [u8; 32],
    /// Name, collection, schema-qualified collection, and hash of each policy,
    /// in name order.
    policies: Vec<(String, String, String, [u8; 32])>,
}

impl FingerprintParts {
    /// Combine the base hash with the hashes of the policies on `collections`.
    pub fn fingerprint(&self, collections: Option<&BTreeSet<String>>) -> String {
        let mut hasher = <sha2::Sha256 as sha2::Digest>::new();
        sha2::Digest::update(&mut hasher, self.base);
        for (name, collection, qualified, digest) in &self.policies {
            let relevant =
                collections.is_none_or(|set| set.contains(collection) || set.contains(qualified));
            if relevant {
                sha2::Digest::update(&mut hasher, name.as_bytes());
                sha2::Digest::update(&mut hasher, [0u8]);
                sha2::Digest::update(&mut hasher, digest);
            }
        }
        sha2::Digest::finalize(hasher)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect()
    }
}

/// The roles and policies of one node, as shipped to another node that shares
/// security with it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SecuritySnapshot {
    pub version: u64,
    pub updated_us: i64,
    #[serde(default)]
    pub roles: BTreeMap<String, RoleSchema>,
    #[serde(default)]
    pub policies: BTreeMap<String, PolicySchema>,
    #[serde(default)]
    pub rule_policies: BTreeMap<String, RulePolicySchema>,
}

impl SecuritySnapshot {
    /// The whole-catalog fingerprint of this snapshot.
    pub fn fingerprint(&self) -> String {
        SecurityCatalog {
            roles: self.roles.clone(),
            policies: self.policies.clone(),
            rule_policies: self.rule_policies.clone(),
            ..SecurityCatalog::default()
        }
        .fingerprint(None)
    }

    /// Newer-than order: version, then time, then content hash.
    fn order_key(&self) -> (u64, i64, String) {
        (self.version, self.updated_us, self.fingerprint())
    }
}

impl SecurityCatalog {
    /// Re-key the views and the functions by the schema and the name that
    /// each of them carries.
    ///
    /// A catalog that was written before the database held schemas keys them
    /// by their plain name and does not hold a schema, which reads back as the
    /// default schema: the same object under the same key.
    fn normalized(mut self) -> Result<SecurityCatalog, String> {
        let views = std::mem::take(&mut self.views);
        for (_, view) in views {
            if view.name.is_empty() {
                return Err("a view has no name".to_owned());
            }
            let key = object_key(&view.schema, &view.name);
            let display = view.display();
            view.validate()
                .map_err(|why| format!("the view `{display}`: {why}"))?;
            if self.views.insert(key, view).is_some() {
                return Err(format!("two views share the name `{display}`"));
            }
        }
        let external = std::mem::take(&mut self.external_tables);
        for (_, table) in external {
            if table.name.is_empty() {
                return Err("an external table has no name".to_owned());
            }
            let key = object_key(&table.schema, &table.name);
            let display = table.display();
            table
                .validate()
                .map_err(|why| format!("the external table `{display}`: {why}"))?;
            if self.external_tables.insert(key, table).is_some() {
                return Err(format!("two external tables share the name `{display}`"));
            }
        }
        let functions = std::mem::take(&mut self.functions);
        for (_, function) in functions {
            if function.name.is_empty() {
                return Err("a function has no name".to_owned());
            }
            let key = function.signature_key();
            let display = function.signature_display();
            if self.functions.insert(key, function).is_some() {
                return Err(format!("two functions share the signature `{display}`"));
            }
        }
        let aggregates = std::mem::take(&mut self.aggregates);
        for (_, aggregate) in aggregates {
            if aggregate.name.is_empty() {
                return Err("an aggregate has no name".to_owned());
            }
            let key = object_key(&aggregate.schema, &aggregate.name);
            let display = aggregate.display();
            if self.aggregates.insert(key, aggregate).is_some() {
                return Err(format!("two aggregates share the name `{display}`"));
            }
        }
        let procedures = std::mem::take(&mut self.procedures);
        for (_, procedure) in procedures {
            let display = procedure.display();
            procedure
                .validate()
                .map_err(|why| format!("the procedure `{display}`: {why}"))?;
            let key = object_key(&procedure.schema, &procedure.name);
            if self.procedures.insert(key, procedure).is_some() {
                return Err(format!("two procedures share the name `{display}`"));
            }
        }
        let triggers = std::mem::take(&mut self.triggers);
        for (_, trigger) in triggers {
            let display = trigger.display();
            trigger
                .validate()
                .map_err(|why| format!("the trigger `{display}`: {why}"))?;
            let key = object_key(&trigger.schema, &trigger.name);
            if self.triggers.insert(key, trigger).is_some() {
                return Err(format!("two triggers share the name `{display}`"));
            }
        }
        let sequences = std::mem::take(&mut self.sequences);
        for (key, value) in sequences {
            let (schema, name) = split_object_key(&key);
            let key = object_key(schema, name);
            if self.sequences.insert(key, value).is_some() {
                return Err(format!("two sequences share the name `{name}`"));
            }
        }
        Ok(self)
    }
}

/// Execution language of a persisted user-defined function.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FunctionLanguage {
    #[default]
    Spydql,
    Sql,
    Plpgsql,
    Wasm,
}

/// Shape of values returned by a persisted user-defined function.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FunctionReturnKind {
    #[default]
    Scalar,
    Table(Vec<StoredColumn>),
}

/// A named user-defined function (scalar expression, procedural scalar,
/// table-valued function, or sandboxed WebAssembly 1.0 MVP function).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FunctionSchema {
    /// The schema that holds the function. A function that was defined before
    /// the catalog held schemas lives in the default schema.
    #[serde(default = "default_schema")]
    pub schema: String,
    pub name: String,
    /// Typed input parameters in declaration order.
    #[serde(default)]
    pub parameters: Vec<ProcedureParameter>,
    /// Explicit scalar return type when declared (or `None` for legacy 0-arg
    /// expressions and table-valued functions).
    #[serde(default)]
    pub return_type: Option<DataType>,
    /// Whether the function returns a scalar or a table of typed columns.
    #[serde(default)]
    pub return_kind: FunctionReturnKind,
    /// Implementation language (`spydql`, `sql`, `plpgsql`, `wasm`).
    #[serde(default)]
    pub language: FunctionLanguage,
    pub source: String,
    /// Validated WebAssembly 1.0 module bytes when `language == Wasm`.
    #[serde(default)]
    pub wasm_bytes: Option<Vec<u8>>,
    /// Exported WASM function name when `language == Wasm`.
    #[serde(default)]
    pub wasm_export: Option<String>,
}

/// A named custom user-defined aggregate defined by `init`, `step`, optional
/// `combine`, and optional `final` expressions.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AggregateSchema {
    #[serde(default = "default_schema")]
    pub schema: String,
    pub name: String,
    pub input_type: DataType,
    pub state_type: DataType,
    pub return_type: DataType,
    pub init_source: String,
    pub step_source: String,
    #[serde(default)]
    pub combine_source: Option<String>,
    #[serde(default)]
    pub final_source: Option<String>,
}

/// A persistent read-only pipeline with optional scalar variables, a counted
/// repeat, a one-column for loop, or a while loop with mutable variables.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProcedureSchema {
    /// The schema that holds the procedure.
    #[serde(default = "default_schema")]
    pub schema: String,
    pub name: String,
    /// The parameters, in the order that `call` binds its arguments.
    #[serde(default)]
    pub parameters: Vec<ProcedureParameter>,
    /// The body, as canonical SpydQL text.
    pub source: String,
    /// The columns of the rows that the body produced when it was created.
    #[serde(default)]
    pub columns: Vec<StoredColumn>,
    /// The user that defined the procedure.
    #[serde(default)]
    pub owner: String,
    /// Whose security context the body runs under.
    #[serde(default)]
    pub security: ProcedureSecurity,
    /// The context captured from the defining session, for a definer
    /// procedure. `None` for an invoker procedure.
    #[serde(default)]
    pub definer: Option<ProcedureDefiner>,
}

/// The security context that a definer procedure runs under.
///
/// A database has no persistent user-to-role assignment, so the only definer
/// context that exists is the session that defined the procedure. The roles
/// are names, not grants: a call resolves them against the current catalog,
/// so narrowing or dropping a role takes effect without recreating the
/// procedure. The caller's tenant is not stored here; a call keeps its own
/// tenant.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ProcedureDefiner {
    /// The numeric principal of the defining session, when it had one.
    #[serde(default)]
    pub user_id: Option<u64>,
    /// The roles that the defining session named.
    #[serde(default)]
    pub roles: Vec<String>,
    /// The ABAC attributes of the defining session.
    #[serde(default)]
    pub attributes: BTreeMap<String, Value>,
    /// Whether the defining session was the unrestricted system session.
    #[serde(default)]
    pub system: bool,
}

/// Mode of a stored procedure or function parameter.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ParameterMode {
    #[default]
    In,
    Out,
    InOut,
}

/// One parameter of a procedure or user-defined function.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProcedureParameter {
    #[serde(default)]
    pub mode: ParameterMode,
    pub name: String,
    pub data_type: DataType,
}

/// Whose security context a procedure body runs under.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProcedureSecurity {
    /// The caller's row policies and privileges apply.
    #[default]
    Invoker,
    /// The defining session's row policies and privileges apply, with the
    /// caller's tenant.
    Definer,
}

impl ProcedureSchema {
    /// The procedure as it is written: `schema.name`, or `name` when it lives
    /// in the default schema.
    pub fn display(&self) -> String {
        display_name(&self.schema, &self.name)
    }

    /// Check the stored definition of a procedure.
    fn validate(&self) -> Result<(), String> {
        if self.name.is_empty() {
            return Err("a procedure has no name".to_owned());
        }
        for (position, parameter) in self.parameters.iter().enumerate() {
            if parameter.name.is_empty() {
                return Err(format!("parameter {} has no name", position + 1));
            }
            if self.parameters[..position]
                .iter()
                .any(|earlier| earlier.name == parameter.name)
            {
                return Err(format!("the parameter `{}` appears twice", parameter.name));
            }
        }
        for column in &self.columns {
            if column.name.is_empty() {
                return Err("a result column has no name".to_owned());
            }
        }
        if self.security == ProcedureSecurity::Definer {
            if self.owner.is_empty() {
                return Err("a definer procedure has no owner".to_owned());
            }
            let Some(definer) = &self.definer else {
                return Err("a definer procedure has no definer context".to_owned());
            };
            if !definer.system && definer.roles.is_empty() {
                return Err("a definer procedure has no roles".to_owned());
            }
        } else if self.definer.is_some() {
            return Err("an invoker procedure carries a definer context".to_owned());
        }
        Ok(())
    }
}

/// A trigger on a collection.
///
/// It fires before or after an `insert`, `update`, or `delete` statement,
/// once for the statement or once for each changed row. The body is a write
/// pipeline, or, for a row-level before insert or before update trigger,
/// `new | set { ... }` to change the pending row before constraints are
/// checked. The body runs under the calling session's security context. The
/// trigger belongs to the tenant namespace that created it, so it fires only
/// for that tenant's statements.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TriggerSchema {
    /// The schema that holds the trigger.
    #[serde(default = "default_schema")]
    pub schema: String,
    pub name: String,
    /// The schema of the collection whose writes fire the trigger.
    #[serde(default = "default_schema")]
    pub collection_schema: String,
    /// The name of the collection whose writes fire the trigger.
    pub collection: String,
    #[serde(default)]
    pub event: TriggerEvent,
    /// Whether the trigger fires before or after the statement.
    #[serde(default)]
    pub timing: TriggerTiming,
    /// The write pipeline, as canonical SpydQL text.
    pub source: String,
    /// Whether the trigger fires once per statement or once per row.
    #[serde(default)]
    pub level: TriggerLevel,
    /// The user that defined the trigger.
    #[serde(default)]
    pub owner: String,
    /// The tenant namespace that the trigger belongs to, or `None` for a
    /// database without tenants.
    #[serde(default)]
    pub tenant: Option<u64>,
}

/// The event that fires a trigger.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TriggerEvent {
    /// An `insert` statement.
    #[default]
    #[serde(alias = "after_insert")]
    Insert,
    /// An `update` statement.
    #[serde(alias = "after_update")]
    Update,
    /// A `delete` statement.
    #[serde(alias = "after_delete")]
    Delete,
}

/// When a trigger fires relative to its statement.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TriggerTiming {
    /// Before the statement writes its rows.
    Before,
    /// After the statement writes its rows.
    #[default]
    After,
}

/// How often a trigger fires.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TriggerLevel {
    /// Once for the whole statement.
    #[default]
    Statement,
    /// Once for every changed row, in the order of the statement.
    Row,
}

impl TriggerSchema {
    /// The trigger as it is written: `schema.name`, or `name` when it lives
    /// in the default schema.
    pub fn display(&self) -> String {
        display_name(&self.schema, &self.name)
    }

    /// Check the stored definition of a trigger.
    fn validate(&self) -> Result<(), String> {
        if self.name.is_empty() {
            return Err("a trigger has no name".to_owned());
        }
        if self.collection.is_empty() {
            return Err("a trigger has no target collection".to_owned());
        }
        Ok(())
    }
}

/// A read-only named query.
///
/// A plain view is expanded into the pipeline of the statement that reads it.
/// A materialized view keeps the rows of its pipeline in the store, under a
/// namespace of its own, and a read of its name scans those rows; [`storage`]
/// holds the columns and the build that each tenant namespace reads.
///
/// [`storage`]: ViewSchema::storage
/// A table whose rows are read from outside this database.
///
/// The declaration is stored, not the data: a query over an external table
/// resolves the location and reads it when the statement runs, so a file that
/// changed or a topic that advanced is seen without a refresh.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExternalTableSchema {
    /// The schema that holds it.
    #[serde(default = "default_schema")]
    pub schema: String,
    /// Its name.
    pub name: String,
    /// What reads it: `file`, `s3`, `http`, `kafka`, `lake` or `archive`.
    pub using: String,
    /// The location, as the declaration wrote it.
    pub location: String,
    /// The format, when the declaration named one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub format: Option<String>,
    /// The compression, when the declaration named one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compression: Option<String>,
    /// The columns and their declared types, in order.
    pub columns: Vec<(String, DataType)>,
    /// Options the connector of that kind reads, such as a Kafka topic.
    #[serde(default)]
    pub options: BTreeMap<String, String>,
    /// Whether a query may read it.
    #[serde(default = "readable_by_default")]
    pub readable: bool,
}

fn readable_by_default() -> bool {
    true
}

impl ExternalTableSchema {
    /// The name as a query writes it.
    pub fn display(&self) -> String {
        if self.schema.is_empty() {
            self.name.clone()
        } else {
            format!("{}.{}", self.schema, self.name)
        }
    }

    /// Why the declaration cannot be honoured, if it cannot.
    ///
    /// Checked when the table is created rather than when it is read, because a
    /// declaration that only fails at its first query is a failure discovered by
    /// whoever runs the query.
    pub fn validate(&self) -> Result<(), String> {
        if self.name.trim().is_empty() {
            return Err("an external table has no name".to_owned());
        }
        if self.location.trim().is_empty() {
            return Err("an external table has no location".to_owned());
        }
        if !matches!(
            self.using.as_str(),
            "file" | "s3" | "http" | "kafka" | "lake" | "archive" | "csv" | "json" | "parquet"
        ) {
            return Err(format!(
                "`{}` is not a connector this build has (file, s3, http, kafka, lake, archive)",
                self.using
            ));
        }
        if self.columns.is_empty() {
            return Err("an external table declares no column".to_owned());
        }
        let mut seen: Vec<&String> = Vec::with_capacity(self.columns.len());
        for (name, _) in &self.columns {
            if name.trim().is_empty() {
                return Err("an external table has a column with no name".to_owned());
            }
            if seen.iter().any(|known| known.eq_ignore_ascii_case(name)) {
                return Err(format!(
                    "two columns of an external table are named `{name}`"
                ));
            }
            seen.push(name);
        }
        Ok(())
    }
}

/// A collection plus the lifecycle policy that ages its rows.
///
/// The collection is the storage and the stream is the policy, which is why a
/// data stream has no rows of its own: dropping the policy leaves the data, and
/// dropping the collection leaves a policy that reports it has nothing to
/// manage.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DataStreamSchema {
    #[serde(default = "default_schema")]
    pub schema: String,
    pub name: String,
    /// The collection whose rows it ages.
    pub collection: String,
    /// The timestamp field whose age decides a stage.
    pub time_field: String,
    /// The stages, in due order.
    pub stages: Vec<crate::ilm::Stage>,
    /// When the last tick ran, in microseconds, so a report can say how fresh
    /// the policy's view is.
    #[serde(default)]
    pub last_run_micros: i64,
    /// How far each cold stage has migrated, keyed by the tenant and the
    /// collection.
    ///
    /// A migration is bounded per tick, so a collection larger than one batch
    /// needs several. Keeping the cursor here is what makes the next tick
    /// continue rather than restart: a fresh cursor rescans the rows the first
    /// tick already made cold, finds nothing to move, and the rest of the
    /// collection never migrates.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub cursors: BTreeMap<String, crate::MigrationCursor>,
    #[serde(default)]
    pub created_micros: i64,
}

impl DataStreamSchema {
    /// The name as a query writes it.
    pub fn display(&self) -> String {
        if self.schema.is_empty() {
            self.name.clone()
        } else {
            format!("{}.{}", self.schema, self.name)
        }
    }

    /// The policy it describes.
    pub fn policy(&self) -> crate::ilm::LifecyclePolicy {
        crate::ilm::LifecyclePolicy {
            collection: self.collection.clone(),
            time_field: self.time_field.clone(),
            stages: self.stages.clone(),
        }
    }
}

/// A named, durable cursor over the database's change log.
///
/// The declaration says which changes it carries; `cursor` says how far its
/// consumer has read. Both are catalog state, so a restart of the process or of
/// the consumer resumes rather than replays, and the position is transactional
/// with the writes that produced it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChangeStreamSchema {
    /// The schema that holds it.
    #[serde(default = "default_schema")]
    pub schema: String,
    pub name: String,
    /// The collection it carries, or `None` for every collection.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub collection: Option<String>,
    /// The change kinds it accepts, empty meaning all of them.
    #[serde(default)]
    pub kinds: Vec<String>,
    /// The predicate over a change, when the declaration filters further.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter: Option<String>,
    /// The sequence the consumer has read through.
    ///
    /// `0` means nothing has been read, so the stream starts at the oldest
    /// change the log still keeps.
    #[serde(default)]
    pub cursor: u64,
    /// When the stream was created, in microseconds since the epoch.
    #[serde(default)]
    pub created_micros: i64,
}

impl ChangeStreamSchema {
    /// The name as a query writes it.
    pub fn display(&self) -> String {
        if self.schema.is_empty() {
            self.name.clone()
        } else {
            format!("{}.{}", self.schema, self.name)
        }
    }

    /// Whether the stream carries a change.
    ///
    /// This is the declaration's own filter, applied to the change's kind and
    /// collection. A predicate over the rows is evaluated when the change is
    /// read, because it needs the fields' types and the expression evaluator.
    pub fn accepts(&self, change: &crate::logical::Change) -> bool {
        if let Some(collection) = &self.collection
            && !collection.eq_ignore_ascii_case(&change.collection)
        {
            return false;
        }
        if !self.kinds.is_empty()
            && !self
                .kinds
                .iter()
                .any(|kind| kind.eq_ignore_ascii_case(change.kind.as_str()))
        {
            return false;
        }
        true
    }

    /// Why the declaration cannot be honoured, if it cannot.
    pub fn validate(&self) -> Result<(), String> {
        if self.name.trim().is_empty() {
            return Err("a change stream has no name".to_owned());
        }
        for kind in &self.kinds {
            if !matches!(
                kind.to_ascii_lowercase().as_str(),
                "insert" | "update" | "delete"
            ) {
                return Err(format!(
                    "`{kind}` is not a change kind (insert, update or delete)"
                ));
            }
        }
        if self.kinds.len() > 3 {
            return Err("a change stream names the same kind twice".to_owned());
        }
        let mut seen: Vec<String> = Vec::new();
        for kind in &self.kinds {
            let lowered = kind.to_ascii_lowercase();
            if seen.contains(&lowered) {
                return Err(format!("the change kind `{kind}` appears twice"));
            }
            seen.push(lowered);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ViewSchema {
    /// The schema that holds the view. A view that was defined before the
    /// catalog held schemas lives in the default schema.
    #[serde(default = "default_schema")]
    pub schema: String,
    pub name: String,
    pub source: String,
    /// Whether the view keeps its rows in the store.
    #[serde(default)]
    pub materialized: bool,
    /// The stored rows of a materialized view. A view that is not
    /// materialized never has any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage: Option<ViewStorage>,
}

/// The stored rows of a materialized view.
///
/// The rows are kept in a collection-like namespace: a build owns an
/// identifier, and the rows lie under the prefix that the identifier gives
/// them, exactly as the rows of a collection do. Every build of every view
/// has an identifier of its own and no identifier is ever handed out again,
/// so the rows of a build that a refresh replaced can never be read as part
/// of another build, and dropping them cannot take a row that a reader still
/// sees.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ViewStorage {
    /// The columns of the rows, in the order of the pipeline's result.
    pub columns: Vec<StoredColumn>,
    /// The build that each tenant namespace reads. The key is the identifier
    /// of the tenant, or the empty string for the namespace of a database
    /// that has no tenants.
    #[serde(default)]
    pub builds: BTreeMap<String, Build>,
    /// The source of a view that appends the rows its source adds instead of
    /// building every row again, or `None` for a view that is always built
    /// whole. Every build of the view is then measured against the same
    /// source.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub incremental: Option<IncrementalSource>,
    /// The interval of a continuous aggregate, in microseconds. `None` keeps
    /// the ordinary materialized-view behavior.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refresh_every_micros: Option<i64>,
}

/// The source of a materialized view that appends the rows that its source
/// adds, instead of building every row again.
///
/// A refresh can append only when the rows that the source added since the
/// last build are exactly the rows above [`Build::append`]'s watermark: the
/// rows of one collection, keyed by one field, that nothing has updated or
/// deleted since. A refresh that cannot prove that rebuilds the view.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IncrementalSource {
    /// The identifier of the collection that the source pipeline reads.
    pub collection: u32,
    /// The collection, as it is written, for a diagnostic.
    pub collection_name: String,
    /// The field that identifies a row that the build has not taken yet.
    pub field: String,
    /// The identifier of the field in its collection.
    pub field_id: u16,
    /// The type of the field. Only a type with an order that a range scan
    /// follows can be a watermark, and the type says which.
    pub data_type: DataType,
}

/// One column of the stored rows of a materialized view.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StoredColumn {
    pub name: String,
    pub data_type: DataType,
    /// How the text values of the column compare. A column that came from a
    /// field carries the collation of that field, and a computed column is
    /// `binary`.
    #[serde(default)]
    pub collation: Collation,
}

/// The time field and bucket of a dedicated time-series collection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimeSeriesSchema {
    /// The timestamp field that orders and buckets the rows.
    pub time_field: u16,
    /// The bucket width in microseconds.
    pub bucket_micros: i64,
}

/// One read-time downsampling rule of a collection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DownsampleSchema {
    /// Rows at least this old are downsampled.
    pub after_micros: i64,
    /// The aggregate applied to numeric fields: `avg`, `sum`, `min`, `max`,
    /// or `count`.
    pub function: String,
    /// The width of a bucket, in microseconds.
    pub per_micros: i64,
}

/// One build of a materialized view in one tenant namespace.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Build {
    /// The identifier of the collection-like namespace that holds the rows.
    pub storage: u32,
    /// The number of the build, counted from one. It names the build in the
    /// result of a statement and in a diagnostic; the rows are found by
    /// `storage`, which is never reused.
    pub generation: u64,
    /// The namespaces of the builds that this one replaced, and whose rows
    /// have not been removed yet. A refresh that cannot free them leaves them
    /// here, and the next refresh of the view tries again.
    #[serde(default)]
    pub stale: Vec<u32>,
    /// What the build has taken from its source, when the view appends the
    /// rows that the source adds. `None` for a view that is always built
    /// whole, whose every row is visible.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub append: Option<AppendState>,
    /// When this build was last written, as Unix microseconds. A continuous
    /// aggregate uses it to decide whether its interval has elapsed.
    #[serde(default)]
    pub refreshed_at_micros: i64,
}

/// How far a build of an append-only materialized view has come.
///
/// The rows of the build are numbered from zero and lie under one prefix, so
/// a build that gains rows gains them above the rows it already holds. The
/// rows at or above [`rows`] are the rows of an append that did not commit:
/// a reader stops at [`rows`], so a refresh that fails after it wrote its
/// rows leaves nothing that a reader can see, and the next refresh removes
/// them before it writes again.
///
/// [`rows`]: AppendState::rows
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AppendState {
    /// The number of rows of the build that a reader sees.
    pub rows: u64,
    /// The greatest value of the watermark field that the build has taken,
    /// or `None` when it holds no row of its source yet. A refresh reads the
    /// rows of the source whose watermark value is greater.
    pub watermark: Option<Value>,
    /// The number of rows that the source collection had inserted, and the
    /// number that it had updated or deleted, when the build last took rows.
    ///
    /// A refresh compares them with the counters of the source. The rows that
    /// the source added since the build are exactly the rows above the
    /// watermark only when every one of them lies above it, which is what the
    /// count of inserted rows tells; and a row that the build already holds
    /// is still the row that a full build would produce only when nothing has
    /// updated or deleted it, which is what the count of updates and deletes
    /// tells.
    pub appends: u64,
    pub mutations: u64,
}

impl ViewSchema {
    /// Check the stored definition of a materialized view.
    fn validate(&self) -> Result<(), String> {
        if !self.materialized {
            if self.storage.is_some() {
                return Err("an ordinary view holds stored rows".to_owned());
            }
            return Ok(());
        }
        let storage = self
            .storage
            .as_ref()
            .ok_or_else(|| "a materialized view has no stored columns".to_owned())?;
        if storage.columns.is_empty() {
            return Err("a materialized view has no columns".to_owned());
        }
        for column in &storage.columns {
            if column.name.is_empty() {
                return Err("a stored column has no name".to_owned());
            }
        }
        for (tenant, build) in &storage.builds {
            if build.storage == 0 || build.generation == 0 {
                return Err(format!("the build of `{tenant}` is invalid"));
            }
            if build.append.is_some() && storage.incremental.is_none() {
                return Err(format!(
                    "the build of `{tenant}` appends rows but the view names no source to append"
                ));
            }
            if let Some(append) = &build.append
                && append.rows == 0
                && append.watermark.is_some()
            {
                return Err(format!(
                    "the build of `{tenant}` has taken no row but names a watermark"
                ));
            }
        }
        if let Some(incremental) = &storage.incremental {
            if incremental.field.is_empty() {
                return Err("an appending view names no watermark field".to_owned());
            }
            if !crate::keys::is_orderable_key(&incremental.data_type) {
                return Err(format!(
                    "the field `{}` of the view's source has the type {}, which no range scan \
                     orders",
                    incremental.field, incremental.data_type
                ));
            }
        }
        Ok(())
    }

    /// The build that `tenant` reads, if the view was built for it.
    pub fn build(&self, tenant: Option<u64>) -> Option<&Build> {
        self.storage.as_ref()?.builds.get(&build_key(tenant))
    }

    /// The columns of the stored rows, or an empty list for a view that keeps
    /// no rows.
    pub fn columns(&self) -> &[StoredColumn] {
        match &self.storage {
            Some(storage) => &storage.columns,
            None => &[],
        }
    }

    /// The description of the rows of `build`: the columns of the view, then
    /// the hidden field that numbers them.
    ///
    /// The field is last so that the position of every column in a row is its
    /// position in the result; a scan of these rows drops it by projecting
    /// the columns that come before it. It is the primary key, which is what
    /// gives every row a key of its own when the pipeline produces the same
    /// values twice.
    pub fn row_schema(&self, build: &Build) -> CollectionSchema {
        let columns = self.columns();
        let mut fields = Vec::with_capacity(columns.len() + 1);
        for (position, column) in columns.iter().enumerate() {
            fields.push(FieldSchema {
                id: position as u16 + 1,
                name: column.name.clone(),
                data_type: column.data_type.clone(),
                nullable: true,
                default: None,
                auto_increment: false,
                layout: Layout::Row,
                dropped: false,
                missing: None,
                encrypted: false,
                checks: Vec::new(),
                collation: column.collation,
            });
        }
        let ordinal = columns.len() as u16 + 1;
        fields.push(FieldSchema {
            id: ordinal,
            name: ORDINAL_FIELD.to_owned(),
            data_type: DataType::U64,
            nullable: false,
            default: None,
            auto_increment: false,
            layout: Layout::Row,
            dropped: false,
            missing: None,
            encrypted: false,
            checks: Vec::new(),
            collation: Collation::Binary,
        });
        CollectionSchema {
            id: build.storage,
            schema: self.schema.clone(),
            name: self.name.clone(),
            version: 1,
            fields,
            primary_key: vec![ordinal],
            indexes: Vec::new(),
            next_field_id: ordinal + 1,
            next_index_id: 1,
            partition_by: None,
            partition_format: PARTITION_FORMAT_LEGACY,
            partition_bounds: Vec::new(),
            partition_values: Vec::new(),
            foreign_keys: Vec::new(),
            exclusion_constraints: Vec::new(),
            downsample: Vec::new(),
            time_series: None,
            schemaless: false,
        }
    }

    /// Every build of the view, of every tenant, with the tenant namespace
    /// that it belongs to.
    pub fn builds(&self) -> impl Iterator<Item = (Option<u64>, &Build)> {
        self.storage.iter().flat_map(|storage| {
            storage
                .builds
                .iter()
                .map(|(key, build)| (tenant_of_key(key), build))
        })
    }

    /// The view as it is written: `schema.view`, or `view` when it lives in
    /// the default schema.
    pub fn display(&self) -> String {
        display_name(&self.schema, &self.name)
    }
}

/// The name of the hidden field that numbers the rows of a materialized view.
///
/// A name of a field is a letter or an underscore followed by letters,
/// digits, and underscores, so a field that begins with `#` cannot be named
/// by a statement and cannot collide with a column of the view.
pub const ORDINAL_FIELD: &str = "#row";

/// The key under which the build of one tenant namespace is held.
pub fn build_key(tenant: Option<u64>) -> String {
    match tenant {
        Some(tenant) => tenant.to_string(),
        None => String::new(),
    }
}

/// The tenant namespace that `key` names.
fn tenant_of_key(key: &str) -> Option<u64> {
    key.parse().ok()
}

/// Check the columns that a materialized view freezes.
fn check_stored_columns(columns: &[StoredColumn], source: &str, span: Span) -> SpydResult<()> {
    if columns.is_empty() {
        return Err(semantic_error(
            source,
            span,
            "a materialized view keeps at least one column",
        ));
    }
    for column in columns {
        if column.name.is_empty() {
            return Err(semantic_error(
                source,
                span,
                "a column of a materialized view has no name",
            ));
        }
    }
    Ok(())
}

/// Cost of implicitly widening `from` to `to` for overloaded function resolution.
///
/// `Some(0)` means an exact match; smaller positive values indicate closer widening.
/// Returns `None` when no implicit widening is permitted.
fn widening_cost(from: &DataType, to: &DataType) -> Option<u32> {
    if from == to {
        return Some(0);
    }
    match (from, to) {
        (DataType::I8, DataType::I16) => Some(1),
        (DataType::I8, DataType::I32) => Some(2),
        (DataType::I8, DataType::I64) => Some(3),
        (DataType::I16, DataType::I32) => Some(1),
        (DataType::I16, DataType::I64) => Some(2),
        (DataType::I32, DataType::I64) => Some(1),

        (DataType::U8, DataType::U16) => Some(1),
        (DataType::U8, DataType::U32) => Some(2),
        (DataType::U8, DataType::U64) => Some(3),
        (DataType::U16, DataType::U32) => Some(1),
        (DataType::U16, DataType::U64) => Some(2),
        (DataType::U32, DataType::U64) => Some(1),

        (DataType::U8, DataType::I16) => Some(2),
        (DataType::U8 | DataType::U16, DataType::I32) => Some(3),
        (DataType::U8 | DataType::U16 | DataType::U32, DataType::I64) => Some(4),

        (DataType::F32, DataType::F64) => Some(1),
        (
            DataType::I8
            | DataType::I16
            | DataType::I32
            | DataType::I64
            | DataType::U8
            | DataType::U16
            | DataType::U32
            | DataType::U64,
            DataType::F64,
        ) => Some(5),
        (
            DataType::I8
            | DataType::I16
            | DataType::I32
            | DataType::I64
            | DataType::U8
            | DataType::U16
            | DataType::U32
            | DataType::U64,
            DataType::F32,
        ) => Some(6),
        (
            DataType::I8
            | DataType::I16
            | DataType::I32
            | DataType::I64
            | DataType::U8
            | DataType::U16
            | DataType::U32
            | DataType::U64
            | DataType::F32
            | DataType::F64,
            DataType::Decimal { .. },
        ) => Some(7),
        (DataType::Decimal { .. }, DataType::Decimal { .. }) => Some(1),
        (DataType::Decimal { .. }, DataType::F64) => Some(5),
        (DataType::Decimal { .. }, DataType::F32) => Some(6),

        (DataType::Date, DataType::Timestamp) => Some(1),
        (DataType::String { .. }, DataType::Text) => Some(1),
        (DataType::Text, DataType::String { max_len: None }) => Some(1),
        (DataType::String { max_len: Some(_) }, DataType::String { max_len: None }) => Some(1),
        _ => None,
    }
}

/// Stable canonical tag for a `DataType`, used in function overload keys and displays.
pub fn canonical_type_tag(data_type: &DataType) -> String {
    use spyd_core::types::range::RangeKind;
    match data_type {
        DataType::Bool => "bool".to_owned(),
        DataType::U8 => "u8".to_owned(),
        DataType::U16 => "u16".to_owned(),
        DataType::U32 => "u32".to_owned(),
        DataType::U64 => "u64".to_owned(),
        DataType::I8 => "i8".to_owned(),
        DataType::I16 => "i16".to_owned(),
        DataType::I32 => "i32".to_owned(),
        DataType::I64 => "i64".to_owned(),
        DataType::F32 => "f32".to_owned(),
        DataType::F64 => "f64".to_owned(),
        DataType::Decimal { precision, scale } => format!("decimal({precision},{scale})"),
        DataType::String { max_len: Some(n) } => format!("string({n})"),
        DataType::String { max_len: None } => "string".to_owned(),
        DataType::Text => "text".to_owned(),
        DataType::Bytes => "bytes".to_owned(),
        DataType::Timestamp => "timestamp".to_owned(),
        DataType::Date => "date".to_owned(),
        DataType::Uuid => "uuid".to_owned(),
        DataType::Json => "json".to_owned(),
        DataType::Hstore => "hstore".to_owned(),
        DataType::Vector { dimensions } => format!("vector({dimensions})"),
        DataType::GeoPoint => "geopoint".to_owned(),
        DataType::GeoPolygon => "geopolygon".to_owned(),
        DataType::Enum { variants } => format!("enum({})", variants.join("|")),
        DataType::Inet => "inet".to_owned(),
        DataType::Cidr => "cidr".to_owned(),
        DataType::Macaddr => "macaddr".to_owned(),
        DataType::Bit { length } => format!("bit({length})"),
        DataType::VarBit { max_len: Some(n) } => format!("varbit({n})"),
        DataType::VarBit { max_len: None } => "varbit".to_owned(),
        DataType::Xml => "xml".to_owned(),
        DataType::Range { kind } => match kind {
            RangeKind::Int4 => "int4range".to_owned(),
            RangeKind::Int8 => "int8range".to_owned(),
            RangeKind::Date => "daterange".to_owned(),
            RangeKind::Timestamp => "tsrange".to_owned(),
        },
        DataType::Array { element } => format!("{}[]", canonical_type_tag(element)),
        DataType::Composite { name, .. } => format!("composite({name})"),
    }
}

/// Catalog map key for an overloaded function signature.
///
/// Zero-parameter functions retain the legacy `object_key(schema, name)` form
/// so persisted pre-overload catalogs deserialize and resolve identically.
pub fn function_signature_key(schema: &str, name: &str, param_types: &[DataType]) -> String {
    let base = object_key(schema, name);
    if param_types.is_empty() {
        base
    } else {
        let tags: Vec<String> = param_types.iter().map(canonical_type_tag).collect();
        format!("{base}\0{}", tags.join(","))
    }
}

impl FunctionSchema {
    /// The function as it is written: `schema.function`, or `function` when it
    /// lives in the default schema.
    pub fn display(&self) -> String {
        display_name(&self.schema, &self.name)
    }

    /// The parameter types of this overload in declaration order.
    pub fn param_types(&self) -> Vec<DataType> {
        self.parameters
            .iter()
            .map(|param| param.data_type.clone())
            .collect()
    }

    /// Unique catalog map key identifying this overload.
    pub fn signature_key(&self) -> String {
        let param_types = self.param_types();
        function_signature_key(&self.schema, &self.name, &param_types)
    }

    /// Human-readable signature (`schema.fn(i64, text)`).
    pub fn signature_display(&self) -> String {
        let params: Vec<String> = self
            .parameters
            .iter()
            .map(|p| canonical_type_tag(&p.data_type))
            .collect();
        format!("{}({})", self.display(), params.join(", "))
    }
}

impl AggregateSchema {
    /// The aggregate as it is written: `schema.agg`, or `agg` when it lives in
    /// the default schema.
    pub fn display(&self) -> String {
        display_name(&self.schema, &self.name)
    }
}

/// An object as it is written: `schema.name`, or `name` when it lives in the
/// default schema.
pub fn display_name(schema: &str, name: &str) -> String {
    if schema == DEFAULT_SCHEMA {
        name.to_owned()
    } else {
        format!("{schema}.{name}")
    }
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
    /// The fields that a privilege applies to, by privilege name. A
    /// privilege without an entry applies to the whole collection.
    #[serde(default)]
    pub fields: BTreeMap<String, Vec<String>>,
    pub object_kind: String,
    pub objects: Vec<String>,
}

/// A row policy attached to a collection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PolicySchema {
    pub name: String,
    /// The schema of the collection that the policy filters. A policy that was
    /// defined before the catalog held schemas filters the default schema.
    #[serde(default = "default_schema")]
    pub collection_schema: String,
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

/// A rule policy that applies to every collection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RulePolicySchema {
    pub name: String,
    /// The rules in the order they were written. A row is denied when a
    /// [`RuleAction::Deny`] condition holds; a [`RuleAction::Audit`] rule
    /// keeps the row and records that its condition matched.
    pub rules: Vec<RuleSchema>,
    /// The source of the `log:` expression, if the policy has one. It is
    /// evaluated once for a statement with `session` bound and no row, and it
    /// decides whether the policy writes its decisions to the audit log. A
    /// policy without one records its `audit` rules only, so a policy that
    /// only denies keeps writing nothing until an operator asks it to.
    #[serde(default)]
    pub log: Option<String>,
}

/// One `when <condition> then <action>` rule.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuleSchema {
    /// The source of the condition, evaluated with `session` and `row` bound.
    pub condition: String,
    /// The action name: `deny` or `audit`, as [`RuleAction`] names them. It
    /// stays text so that a catalog written by an older build reads back
    /// unchanged, and the analyzer reads it with [`RuleAction::parse`].
    pub action: String,
}

/// What a `when ... then ...` rule of a rule policy does when its condition
/// holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum RuleAction {
    /// Hide the row from the statement, as a collection `deny where` does.
    Deny,
    /// Keep the row and record that the condition matched, so that a policy
    /// can observe what a session reads without hiding it.
    Audit,
}

impl RuleAction {
    /// Every action that a rule policy may name, in the order the language
    /// documents them.
    pub const ALL: [RuleAction; 2] = [RuleAction::Deny, RuleAction::Audit];

    /// The action that `text` names, or `None` when no action has that name.
    pub fn parse(text: &str) -> Option<RuleAction> {
        match text {
            "deny" => Some(RuleAction::Deny),
            "audit" => Some(RuleAction::Audit),
            _ => None,
        }
    }

    /// The name of the action, as it is written in a policy.
    pub fn name(self) -> &'static str {
        match self {
            RuleAction::Deny => "deny",
            RuleAction::Audit => "audit",
        }
    }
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
    /// The schema that holds the collection. A collection that was described
    /// before the catalog held schemas lives in the default schema.
    #[serde(default = "default_schema")]
    schema: String,
    version: u32,
    primary_key: Vec<u16>,
    next_field_id: u16,
    next_index_id: u16,
    #[serde(default)]
    partition_by: Option<u16>,
    /// The physical partition format of the collection. A collection that was
    /// described before rows were placed by their partition field reads back
    /// as legacy, so its rows stay where they were written.
    #[serde(default)]
    partition_format: u8,
    /// The ordered upper boundaries of a range-partitioned collection.
    #[serde(default)]
    partition_bounds: Vec<Value>,
    /// The listed values of a list-partitioned collection.
    #[serde(default)]
    partition_values: Vec<Value>,
    /// The foreign keys of the collection. A collection that was described
    /// before the catalog held them reads back with none.
    #[serde(default)]
    foreign_keys: Vec<ForeignKeySchema>,
    /// The exclusion constraints of the collection. A collection that was
    /// described before the catalog held them reads back with none.
    #[serde(default)]
    exclusion_constraints: Vec<ExclusionSchema>,
    /// Read-time downsampling rules. A collection that predates them has none.
    #[serde(default)]
    downsample: Vec<DownsampleSchema>,
    /// The time-series declaration, when the collection has one.
    #[serde(default)]
    time_series: Option<TimeSeriesSchema>,
    /// Whether undeclared fields are kept in the document field.
    #[serde(default)]
    schemaless: bool,
}

/// A collection: its fields, its primary key, and its indexes.
#[derive(Debug, Clone, PartialEq)]
pub struct CollectionSchema {
    pub id: u32,
    /// The schema that holds the collection.
    pub schema: String,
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
    /// The field that routes a row to a partition.
    pub partition_by: Option<u16>,
    /// How the rows of the collection are placed: [`PARTITION_FORMAT_LEGACY`],
    /// [`PARTITION_FORMAT_HASH`], or [`PARTITION_FORMAT_RANGE`].
    pub partition_format: u8,
    /// The ordered upper boundaries of a range-partitioned collection.
    pub partition_bounds: Vec<Value>,
    /// The listed values of a list-partitioned collection.
    pub partition_values: Vec<Value>,
    /// The foreign keys of the collection, in the order of definition.
    pub foreign_keys: Vec<ForeignKeySchema>,
    /// The exclusion constraints of the collection, in the order of
    /// definition.
    pub exclusion_constraints: Vec<ExclusionSchema>,
    /// Read-time downsampling rules, ordered by age.
    pub downsample: Vec<DownsampleSchema>,
    /// The time-series declaration, when this is a dedicated time-series
    /// collection.
    pub time_series: Option<TimeSeriesSchema>,
    /// Whether a field the collection does not declare is kept rather than
    /// refused.
    ///
    /// A schemaless collection holds one extra field, [`DOCUMENT_FIELD`], whose
    /// type is `json`. An insert that names a field the collection does not
    /// declare puts that field, and every other undeclared one, into the
    /// document; the declared fields are written as they are, so a schemaless
    /// collection is still a typed table for the fields it declares.
    pub schemaless: bool,
}

impl FieldTypes for CollectionSchema {
    fn type_of(&self, id: u16) -> Option<&DataType> {
        self.field_by_id(id).map(|field| &field.data_type)
    }
}

impl CollectionSchema {
    /// The collection as it is written: `schema.collection`, or `collection`
    /// when it lives in the default schema.
    pub fn qualified_name(&self) -> String {
        display_name(&self.schema, &self.name)
    }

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

    /// The foreign key called `name`.
    pub fn foreign_key(&self, name: &str) -> Option<&ForeignKeySchema> {
        self.foreign_keys
            .iter()
            .find(|foreign| foreign.name == name)
    }

    /// The foreign key that holds field `id`, if one does.
    pub fn foreign_key_of_field(&self, id: u16) -> Option<&ForeignKeySchema> {
        self.foreign_keys
            .iter()
            .find(|foreign| foreign.fields.contains(&id))
    }

    /// The exclusion constraint called `name`.
    pub fn exclusion(&self, name: &str) -> Option<&ExclusionSchema> {
        self.exclusion_constraints
            .iter()
            .find(|exclusion| exclusion.name == name)
    }

    /// The key of this collection that a foreign key may name, as the fields
    /// that identify one row of it, in the order of the key.
    ///
    /// The primary key is one, and so is every unique index: those are the
    /// only keys of a collection that identify exactly one of its rows.
    fn keys(&self) -> Vec<Vec<u16>> {
        let mut keys = vec![self.primary_key.clone()];
        keys.extend(
            self.indexes
                .iter()
                .filter(|index| index.unique)
                .map(|index| index.fields.clone()),
        );
        keys
    }

    /// Whether field `id` is part of the primary key.
    pub fn is_key_field(&self, id: u16) -> bool {
        self.primary_key.contains(&id)
    }

    /// Whether every live field is column-oriented. Only these collections
    /// can scan segments without also checking for legacy inline rows.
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

    /// Segment-only scans are safe only if the collection has never had row
    /// fields. Older binaries wrote mixed declarations as inline rows; even
    /// dropping those fields must not hide the surviving legacy rows.
    pub(crate) fn can_scan_segments(&self) -> bool {
        self.uses_column_store()
            && self
                .fields
                .iter()
                .all(|field| field.layout == Layout::Column)
    }

    /// Whether new writes use immutable segments, including mixed PAX layouts.
    pub fn uses_segment_store(&self) -> bool {
        self.live_fields()
            .any(|field| field.layout == Layout::Column)
    }

    /// Build the schema of a new collection from its definition.
    ///
    /// `source` is the text that holds the definition, for the positions of
    /// the errors; `catalog` is the catalog as it was before the collection,
    /// which the foreign keys of the definition are checked against.
    pub fn from_definition(
        definition: &CollectionDefinition,
        id: u32,
        schema_name: &str,
        source: &str,
        catalog: &Catalog,
    ) -> SpydResult<CollectionSchema> {
        let mut schema = CollectionSchema {
            id,
            schema: schema_name.to_owned(),
            name: definition.name.value.clone(),
            version: 1,
            fields: Vec::new(),
            primary_key: Vec::new(),
            indexes: Vec::new(),
            next_field_id: 1,
            next_index_id: 1,
            partition_by: None,
            partition_format: PARTITION_FORMAT_LEGACY,
            partition_bounds: Vec::new(),
            partition_values: Vec::new(),
            foreign_keys: Vec::new(),
            exclusion_constraints: Vec::new(),
            downsample: Vec::new(),
            time_series: None,
            schemaless: false,
        };

        let mut indexes = Vec::new();
        let mut unique_fields = Vec::new();
        let mut layouts = Vec::new();
        let mut partition = None;
        let mut partition_range = None;
        let mut partition_list = None;
        let mut foreign_keys = Vec::new();
        let mut exclusions = Vec::new();
        let mut downsample = Vec::new();
        let mut time_series = None;
        let mut schemaless = false;
        for item in &definition.items {
            match item {
                CollectionItem::Schemaless(_) => {
                    schemaless = true;
                }
                CollectionItem::Field(field) => {
                    let (field_schema, primary, unique) =
                        field_from_definition(catalog, field, source)?;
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
                CollectionItem::ForeignKey(foreign) => foreign_keys.push(foreign),
                CollectionItem::Exclusion(exclusion) => exclusions.push(exclusion),
                CollectionItem::Partition(fields) => {
                    if fields.len() != 1 {
                        return Err(semantic_error(
                            source,
                            definition.name.span,
                            "a collection has one partition field",
                        ));
                    }
                    partition = Some(fields[0].clone());
                }
                CollectionItem::PartitionRange { field, boundaries } => {
                    if partition.is_some() || partition_range.is_some() || partition_list.is_some()
                    {
                        return Err(semantic_error(
                            source,
                            definition.name.span,
                            "a collection has one partition field",
                        ));
                    }
                    partition_range = Some((field.clone(), boundaries.clone()));
                }
                CollectionItem::PartitionList { field, values } => {
                    if partition.is_some() || partition_range.is_some() || partition_list.is_some()
                    {
                        return Err(semantic_error(
                            source,
                            definition.name.span,
                            "a collection has one partition field",
                        ));
                    }
                    partition_list = Some((field.clone(), values.clone()));
                }
                CollectionItem::Store { layout, fields, .. } => layouts.push((layout, fields)),
                CollectionItem::Retention(expression) => {
                    return Err(not_available(source, expression.span, "retention", 7));
                }
                CollectionItem::TimeSeries { field, bucket } => {
                    if time_series.is_some() {
                        return Err(semantic_error(
                            source,
                            definition.name.span,
                            "a collection has one timeseries declaration",
                        ));
                    }
                    time_series = Some((field.clone(), bucket.clone()));
                }
                CollectionItem::Downsample(rules) => {
                    if rules.is_empty() {
                        return Err(semantic_error(
                            source,
                            definition.name.span,
                            "a downsample block needs at least one rule",
                        ));
                    }
                    if downsample.len() + rules.len() > 16 {
                        return Err(semantic_error(
                            source,
                            definition.name.span,
                            "a collection may have at most 16 downsample rules",
                        ));
                    }
                    if !downsample.is_empty() {
                        return Err(semantic_error(
                            source,
                            definition.name.span,
                            "a collection has one downsample block",
                        ));
                    }
                    for rule in rules {
                        let after_micros = duration_micros(rule.after.clone(), source)?;
                        let per_micros = duration_micros(rule.per.clone(), source)?;
                        if after_micros <= 0 || per_micros <= 0 {
                            return Err(semantic_error(
                                source,
                                rule.span,
                                "downsample ages and intervals must be positive",
                            ));
                        }
                        let function = rule.function.value.to_ascii_lowercase();
                        if !matches!(function.as_str(), "avg" | "sum" | "min" | "max" | "count") {
                            return Err(semantic_error(
                                source,
                                rule.function.span,
                                format!(
                                    "the downsample function `{}` is not one of avg, sum, min, \
                                     max, or count",
                                    rule.function.value
                                ),
                            ));
                        }
                        downsample.push(DownsampleSchema {
                            after_micros,
                            function,
                            per_micros,
                        });
                    }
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

        let partition_name = partition
            .as_ref()
            .or_else(|| partition_range.as_ref().map(|(name, _)| name))
            .or_else(|| partition_list.as_ref().map(|(name, _)| name));
        let partition_format = if partition_range.is_some() {
            PARTITION_FORMAT_RANGE
        } else if partition_list.is_some() {
            PARTITION_FORMAT_LIST
        } else {
            PARTITION_FORMAT_HASH
        };
        if let Some(name) = partition_name {
            let field = schema.live_field_mut(&name.value).ok_or_else(|| {
                semantic_error(
                    source,
                    name.span,
                    format!("there is no field `{}`", name.value),
                )
            })?;
            if field.nullable {
                return Err(semantic_error(
                    source,
                    name.span,
                    "the partition field cannot be nullable",
                ));
            }
            schema.partition_by = Some(field.id);
        }
        if schemaless {
            if schema.live_fields().count() >= MAX_FIELDS {
                return Err(semantic_error(
                    source,
                    definition.name.span,
                    format!("a collection may have at most {MAX_FIELDS} fields"),
                ));
            }
            if schema.field(DOCUMENT_FIELD).is_none() {
                let id = schema.allocate_field_id();
                schema.fields.push(FieldSchema {
                    id,
                    name: DOCUMENT_FIELD.to_owned(),
                    data_type: DataType::Json,
                    nullable: true,
                    default: None,
                    auto_increment: false,
                    layout: Layout::Row,
                    dropped: false,
                    missing: None,
                    encrypted: false,
                    checks: Vec::new(),
                    collation: crate::collation::Collation::Binary,
                });
            }
            schema.schemaless = true;
        }
        schema.settle_primary_key(source, definition.name.span)?;
        if let Some(name) = partition_name {
            // The primary key is settled here, so a collection without one
            // already holds its `_id`. The partition field has to be one of
            // the fields that are stored in the row key: an index entry ends
            // with the primary key, and the partition is read back from it
            // when the row is reconstructed.
            schema.settle_partition_key(source, name.span, partition_format)?;
        }
        if let Some((name, boundaries)) = &partition_range {
            let field = schema
                .field_by_id(schema.partition_by.expect("the partition field was set"))
                .expect("the partition field exists")
                .clone();
            let mut values = Vec::with_capacity(boundaries.len());
            for boundary in boundaries {
                values.push(partition_boundary(boundary, &field.data_type, source)?);
            }
            if values.is_empty() {
                return Err(semantic_error(
                    source,
                    name.span,
                    "a range partition needs at least one boundary",
                ));
            }
            for pair in values.windows(2) {
                if crate::types::compare(&pair[0], &pair[1]) != Some(std::cmp::Ordering::Less) {
                    return Err(semantic_error(
                        source,
                        boundaries
                            .first()
                            .map_or(name.span, |boundary| boundary.span),
                        "the boundaries of a range partition must be strictly increasing",
                    ));
                }
            }
            schema.partition_bounds = values;
        }
        if let Some((name, listed)) = &partition_list {
            let field = schema
                .field_by_id(schema.partition_by.expect("the partition field was set"))
                .expect("the partition field exists")
                .clone();
            let mut values = Vec::with_capacity(listed.len());
            for value in listed {
                values.push(partition_boundary(value, &field.data_type, source)?);
            }
            if values.is_empty() {
                return Err(semantic_error(
                    source,
                    name.span,
                    "a list partition needs at least one value",
                ));
            }
            for index in 0..values.len() {
                for other in index + 1..values.len() {
                    if crate::types::compare(&values[index], &values[other])
                        == Some(std::cmp::Ordering::Equal)
                    {
                        return Err(semantic_error(
                            source,
                            listed[index].span,
                            "a list partition contains a value twice",
                        ));
                    }
                }
            }
            schema.partition_values = values;
        }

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
                name: Name::new(format!("{}_unique", name.value), name.span),
                fields: vec![name.clone()],
                directions: vec![crate::keys::Direction::Ascending],
                using: None,
                unique: true,
                span: name.span,
            };
            schema.add_index(&definition, source)?;
        }

        // An exclusion constraint over an encrypted field needs the blind
        // index that answers its equality, so the constraints are resolved
        // after every index of the definition exists.
        for exclusion in exclusions {
            if schema.exclusion_constraints.len() >= MAX_EXCLUSIONS {
                return Err(semantic_error(
                    source,
                    exclusion.span,
                    format!("a collection may have at most {MAX_EXCLUSIONS} exclusion constraints"),
                ));
            }
            let resolved = exclusion_from_definition(&schema, exclusion, source)?;
            schema.exclusion_constraints.push(resolved);
        }

        // A constraint is checked against the collection as it will be, so a
        // collection may reference itself, and against the catalog as it was,
        // which holds every other collection that it may reference.
        for foreign in foreign_keys {
            if schema.foreign_keys.len() >= MAX_FOREIGN_KEYS {
                return Err(semantic_error(
                    source,
                    foreign.span,
                    format!("a collection may have at most {MAX_FOREIGN_KEYS} foreign keys"),
                ));
            }
            let itself = foreign.parent.value == schema.name
                && foreign
                    .parent
                    .schema_name()
                    .is_none_or(|named| named == schema.schema);
            let resolved = if itself {
                foreign_key_from_definition(&schema, &schema, foreign, source)?
            } else {
                let parent = match catalog.collection(&foreign.parent) {
                    Some(parent) => parent,
                    None => {
                        return Err(semantic_error(
                            source,
                            foreign.parent.span,
                            catalog.missing_parent(&foreign.parent, &schema.schema, &schema.name),
                        ));
                    }
                };
                foreign_key_from_definition(&schema, parent, foreign, source)?
            };
            schema.foreign_keys.push(resolved);
        }

        if !downsample.is_empty() {
            let time_id = *schema.primary_key.first().ok_or_else(|| {
                semantic_error(
                    source,
                    definition.name.span,
                    "a downsampled collection needs a timestamp primary key",
                )
            })?;
            let time_field = schema.field_by_id(time_id).ok_or_else(|| {
                SpydError::Corruption("the primary key lost its field".to_owned())
            })?;
            if !matches!(time_field.data_type, DataType::Timestamp) {
                return Err(semantic_error(
                    source,
                    definition.name.span,
                    "the first field of the primary key of a downsampled collection must be a timestamp",
                ));
            }
            downsample.sort_by_key(|rule| rule.after_micros);
            schema.downsample = downsample;
        }
        if let Some((name, bucket)) = time_series {
            let field = schema.field(&name.value).ok_or_else(|| {
                semantic_error(
                    source,
                    name.span,
                    format!("there is no field `{}`", name.value),
                )
            })?;
            if !matches!(field.data_type, DataType::Timestamp) {
                return Err(semantic_error(
                    source,
                    name.span,
                    "a timeseries field must be a timestamp",
                ));
            }
            if schema.primary_key.first() != Some(&field.id) {
                return Err(semantic_error(
                    source,
                    name.span,
                    "the timeseries field must be the first field of the primary key",
                ));
            }
            let bucket_micros = duration_micros(bucket, source)?;
            if bucket_micros <= 0 {
                return Err(semantic_error(
                    source,
                    name.span,
                    "a timeseries bucket must be a positive duration",
                ));
            }
            schema.time_series = Some(TimeSeriesSchema {
                time_field: field.id,
                bucket_micros,
            });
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
    fn settle_primary_key(&mut self, source: &str, span: Span) -> SpydResult<()> {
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
                    checks: Vec::new(),
                    collation: Collation::Binary,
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

    /// Check the field that `partition by` names, after the primary key is
    /// settled, and mark the collection as written in the partitioned format.
    ///
    /// A row is found by its primary key, and an index entry ends with that
    /// key, so the partition field has to be part of it: the partition of a
    /// row is read back from the encoded key when an index or a secondary
    /// structure names the row.
    fn settle_partition_key(&mut self, source: &str, span: Span, format: u8) -> SpydResult<()> {
        let Some(id) = self.partition_by else {
            return Ok(());
        };
        let field = self
            .field_by_id(id)
            .expect("the partition field exists")
            .clone();
        if !self.primary_key.contains(&id) {
            return Err(semantic_error(
                source,
                span,
                format!(
                    "the partition field `{}` must be part of the primary key, so that a row can \
                     be found by its partition",
                    field.name
                ),
            ));
        }
        if !field.data_type.is_orderable() || matches!(field.data_type, DataType::GeoPoint) {
            return Err(semantic_error(
                source,
                span,
                format!(
                    "`{}` is of type {}, which has no order and cannot route a row to a partition",
                    field.name, field.data_type
                ),
            ));
        }
        self.partition_format = format;
        Ok(())
    }

    /// Add the index of `definition`, checking it against the fields.
    pub fn add_index(&mut self, definition: &IndexDefinition, source: &str) -> SpydResult<()> {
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
            Some(kind) if kind == "fulltext" => IndexKind::FullText,
            Some(kind) if kind == "hnsw" => IndexKind::Hnsw,
            // `rtree` is the name that the DDL writes; the catalog keeps the
            // physical form that this build implements, which is a cell index
            // until the tree lands.
            Some(kind) if kind == "rtree" || kind == "geo" => IndexKind::Geo,
            Some(kind) if kind == "graph" => IndexKind::Graph,
            Some(kind) => {
                let span = definition
                    .using
                    .as_ref()
                    .map_or(name.span, |using| using.span);
                return Err(semantic_error(
                    source,
                    span,
                    format!(
                        "there is no index kind `{kind}`; use `btree`, `hash`, `blind`, \
                         `fulltext`, `hnsw`, `rtree`, or `graph`"
                    ),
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
        if kind.is_fulltext() {
            if definition.unique {
                return Err(semantic_error(
                    source,
                    name.span,
                    "a full-text index holds one entry for each word of a row, so it cannot be \
                     unique; it answers `match`, not equality",
                ));
            }
            if definition.fields.is_empty() || definition.fields.len() > MAX_KEY_FIELDS {
                return Err(semantic_error(
                    source,
                    name.span,
                    format!("a full-text index reads between 1 and {MAX_KEY_FIELDS} text fields"),
                ));
            }
        }
        if kind.is_vector() {
            if definition.unique {
                return Err(semantic_error(
                    source,
                    name.span,
                    "a vector index orders rows by distance, so it cannot be unique; the nearest \
                     row is not an equal value",
                ));
            }
            if definition.fields.len() != 1 {
                return Err(semantic_error(
                    source,
                    name.span,
                    "a vector index reads exactly one `vector(n)` field",
                ));
            }
        }
        if kind.is_geo() {
            if definition.unique {
                return Err(semantic_error(
                    source,
                    name.span,
                    "a geo index orders rows by distance, so it cannot be unique; the nearest row \
                     is not an equal value",
                ));
            }
            if definition.fields.len() != 1 {
                return Err(semantic_error(
                    source,
                    name.span,
                    "a geo index reads exactly one `geo_point` field",
                ));
            }
        }
        if kind.is_graph() {
            if definition.unique {
                return Err(semantic_error(
                    source,
                    name.span,
                    "a graph index cannot be unique",
                ));
            }
            if definition.fields.len() < 2 || definition.fields.len() > 3 {
                return Err(semantic_error(
                    source,
                    name.span,
                    "a graph index reads 2 or 3 fields (`from`, `to`, and optional `weight`)",
                ));
            }
        }
        let mut fields = Vec::with_capacity(definition.fields.len());
        for (slot, field_name) in definition.fields.iter().enumerate() {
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
            if kind.is_fulltext() {
                if field.encrypted {
                    return Err(semantic_error(
                        source,
                        field_name.span,
                        format!(
                            "`{}` is encrypted, and an index of its words would reveal them; a \
                             full-text index reads a plaintext field",
                            field.name
                        ),
                    ));
                }
                if !matches!(field.data_type, DataType::String { .. } | DataType::Text) {
                    return Err(semantic_error(
                        source,
                        field_name.span,
                        format!(
                            "`{}` is of type {}, which holds no words; a full-text index reads a \
                             string or a text",
                            field.name, field.data_type
                        ),
                    ));
                }
            } else if kind.is_vector() {
                if field.encrypted {
                    return Err(semantic_error(
                        source,
                        field_name.span,
                        format!(
                            "`{}` is encrypted, and a vector index would store its values in the \
                             clear next to the row; a vector index reads a plaintext field",
                            field.name
                        ),
                    ));
                }
                match &field.data_type {
                    DataType::Vector { dimensions }
                        if *dimensions > 0
                            && *dimensions as usize <= crate::vector_index::MAX_DIMENSIONS => {}
                    DataType::Vector { dimensions } if *dimensions == 0 => {
                        return Err(semantic_error(
                            source,
                            field_name.span,
                            format!(
                                "`{}` is a vector of no dimensions, which has no distance",
                                field.name
                            ),
                        ));
                    }
                    DataType::Vector { dimensions } => {
                        return Err(semantic_error(
                            source,
                            field_name.span,
                            format!(
                                "`{}` holds {dimensions} dimensions, more than the {} that one \
                                 vector index entry may store",
                                field.name,
                                crate::vector_index::MAX_DIMENSIONS
                            ),
                        ));
                    }
                    other => {
                        return Err(semantic_error(
                            source,
                            field_name.span,
                            format!(
                                "`{}` is of type {other}, which holds no vectors; a vector index \
                                 reads a `vector(n)` field",
                                field.name
                            ),
                        ));
                    }
                }
            } else if kind.is_geo() {
                if field.encrypted {
                    return Err(semantic_error(
                        source,
                        field_name.span,
                        format!(
                            "`{}` is encrypted, and a geo index would store its coordinates in the \
                             clear next to the row; a geo index reads a plaintext field",
                            field.name
                        ),
                    ));
                }
                match &field.data_type {
                    DataType::GeoPoint | DataType::GeoPolygon => {}
                    other => {
                        return Err(semantic_error(
                            source,
                            field_name.span,
                            format!(
                                "`{}` is of type {other}, which holds no points; a geo index reads \
                                 a `geo_point` field",
                                field.name
                            ),
                        ));
                    }
                }
            } else if kind.is_graph() {
                if field.encrypted {
                    return Err(semantic_error(
                        source,
                        field_name.span,
                        format!(
                            "`{}` is encrypted, and a graph index stores adjacency endpoints in \
                             the index; a graph index reads plaintext fields",
                            field.name
                        ),
                    ));
                }
                if !field.collation.is_key_capable() {
                    return Err(semantic_error(
                        source,
                        field_name.span,
                        format!(
                            "`{}` compares text without case, which a graph index cannot key",
                            field.name
                        ),
                    ));
                }
                if slot < 2 {
                    if !is_graph_node_type(&field.data_type) {
                        return Err(semantic_error(
                            source,
                            field_name.span,
                            format!(
                                "`{}` is of type {}, which cannot serve as a graph node identifier",
                                field.name, field.data_type
                            ),
                        ));
                    }
                } else if !is_graph_weight_type(&field.data_type) {
                    return Err(semantic_error(
                        source,
                        field_name.span,
                        format!(
                            "`{}` is of type {}, which cannot serve as a graph edge weight",
                            field.name, field.data_type
                        ),
                    ));
                }
            } else if !field.collation.is_key_capable() {
                return Err(semantic_error(
                    source,
                    field_name.span,
                    format!(
                        "`{}` compares text without case, and an index of it would be ordered by \
                         the bytes of the text: `Alice` and `alice` would be two entries although a \
                         comparison says they are one value, and a lookup or a range would miss \
                         rows. A collection can index a `collation binary` field of the same text, \
                         such as the folded value; a nocase field is read by a scan, which compares \
                         it correctly",
                        field.name
                    ),
                ));
            }
            if kind != IndexKind::Blind
                && !kind.is_fulltext()
                && !kind.is_vector()
                && !kind.is_geo()
                && !kind.is_graph()
                && field.encrypted
            {
                return Err(semantic_error(
                    source,
                    field_name.span,
                    format!(
                        "`{}` is encrypted and needs a blind index; an ordered or hash index would leak its ordering",
                        field.name
                    ),
                ));
            }
            if !kind.is_fulltext()
                && !kind.is_vector()
                && !kind.is_geo()
                && !kind.is_graph()
                && kind != IndexKind::Blind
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
        // The directions are kept only for a `btree` or `hash` index, which
        // stores one ordered entry per row. Every other kind orders its
        // entries by something other than the field values, so its
        // directions are all ascending.
        let directions = match kind {
            IndexKind::BTree | IndexKind::Hash => {
                let mut given = definition.directions.clone();
                given.resize(fields.len(), crate::keys::Direction::Ascending);
                given
            }
            _ => vec![crate::keys::Direction::Ascending; fields.len()],
        };
        self.indexes.push(IndexSchema {
            id,
            name: name.value.clone(),
            fields,
            directions,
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
    pub fn add_field(
        &mut self,
        catalog: &Catalog,
        definition: &FieldDefinition,
        source: &str,
    ) -> SpydResult<()> {
        let (field, primary, unique) = field_from_definition(catalog, definition, source)?;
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
    pub fn drop_field(&mut self, name: &Name, source: &str) -> SpydResult<()> {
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
        if let Some(foreign) = self.foreign_key_of_field(id) {
            return Err(semantic_error(
                source,
                name.span,
                format!(
                    "the foreign key `{}` holds `{}`; drop the constraint first",
                    foreign.name, name.value
                ),
            ));
        }
        if let Some(exclusion) = self
            .exclusion_constraints
            .iter()
            .find(|exclusion| exclusion.fields.contains(&id))
        {
            return Err(semantic_error(
                source,
                name.span,
                format!(
                    "the exclusion constraint `{}` spans `{}`; drop the constraint first",
                    exclusion.name, name.value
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
    pub fn rename_field(&mut self, from: &Name, to: &Name, source: &str) -> SpydResult<()> {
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

    /// Refuse to drop an index that an exclusion constraint over an encrypted
    /// field answers its equality with: without it the constraint could only
    /// compare ciphertext, which is not the same question.
    pub fn check_index_not_excluded(
        &self,
        index: &IndexSchema,
        source: &str,
        span: Span,
    ) -> SpydResult<()> {
        for exclusion in &self.exclusion_constraints {
            if exclusion.fields.len() != index.fields.len()
                || !same_fields(&exclusion.fields, &index.fields)
            {
                continue;
            }
            let encrypted = exclusion
                .fields
                .iter()
                .filter_map(|id| self.field_by_id(*id))
                .any(|field| field.encrypted);
            if encrypted {
                return Err(semantic_error(
                    source,
                    span,
                    format!(
                        "the exclusion constraint `{}` compares the encrypted field through that \
                         index; drop the constraint first",
                        exclusion.name
                    ),
                ));
            }
        }
        Ok(())
    }

    /// Drop the index called `name`.
    pub fn drop_index(&mut self, name: &Name, source: &str) -> SpydResult<()> {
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

    /// Add the foreign key of `definition`, checked against `catalog`.
    pub fn add_foreign_key(
        &mut self,
        definition: &ForeignKeyDefinition,
        catalog: &Catalog,
        source: &str,
    ) -> SpydResult<()> {
        if self.foreign_keys.len() >= MAX_FOREIGN_KEYS {
            return Err(semantic_error(
                source,
                definition.span,
                format!("a collection may have at most {MAX_FOREIGN_KEYS} foreign keys"),
            ));
        }
        let parent = catalog
            .collection(&definition.parent)
            .ok_or_else(|| {
                semantic_error(
                    source,
                    definition.parent.span,
                    catalog.missing_parent(&definition.parent, &self.schema, &self.name),
                )
            })?
            .clone();
        let foreign = foreign_key_from_definition(self, &parent, definition, source)?;
        self.foreign_keys.push(foreign);
        Ok(())
    }

    /// Drop the foreign key called `name`.
    pub fn drop_foreign_key(&mut self, name: &Name, source: &str) -> SpydResult<()> {
        let position = self
            .foreign_keys
            .iter()
            .position(|foreign| foreign.name == name.value)
            .ok_or_else(|| {
                semantic_error(
                    source,
                    name.span,
                    format!(
                        "`{}` has no foreign key `{}`; it has {}",
                        self.name,
                        name.value,
                        match self.foreign_keys.len() {
                            0 => "none".to_owned(),
                            _ => self
                                .foreign_keys
                                .iter()
                                .map(|foreign| format!("`{}`", foreign.name))
                                .collect::<Vec<_>>()
                                .join(", "),
                        }
                    ),
                )
            })?;
        self.foreign_keys.remove(position);
        Ok(())
    }

    /// Add the exclusion constraint of `definition`.
    ///
    /// The caller is responsible for checking that the rows that the
    /// collection holds already satisfy the constraint; a constraint that
    /// they do not satisfy promises something about rows that it did not
    /// write.
    pub fn add_exclusion(
        &mut self,
        definition: &ExclusionDefinition,
        source: &str,
    ) -> SpydResult<()> {
        if self.exclusion_constraints.len() >= MAX_EXCLUSIONS {
            return Err(semantic_error(
                source,
                definition.span,
                format!("a collection may have at most {MAX_EXCLUSIONS} exclusion constraints"),
            ));
        }
        let exclusion = exclusion_from_definition(self, definition, source)?;
        self.exclusion_constraints.push(exclusion);
        Ok(())
    }

    /// Drop the exclusion constraint called `name`.
    pub fn drop_exclusion(&mut self, name: &Name, source: &str) -> SpydResult<()> {
        let position = self
            .exclusion_constraints
            .iter()
            .position(|exclusion| exclusion.name == name.value)
            .ok_or_else(|| {
                semantic_error(
                    source,
                    name.span,
                    format!(
                        "`{}` has no exclusion constraint `{}`; it has {}",
                        self.name,
                        name.value,
                        match self.exclusion_constraints.len() {
                            0 => "none".to_owned(),
                            _ => self
                                .exclusion_constraints
                                .iter()
                                .map(|exclusion| format!("`{}`", exclusion.name))
                                .collect::<Vec<_>>()
                                .join(", "),
                        }
                    ),
                )
            })?;
        self.exclusion_constraints.remove(position);
        Ok(())
    }

    /// The index that answers the equality of every field of `exclusion`,
    /// when the collection has one.
    ///
    /// An index over exactly the fields of the constraint holds every value
    /// that the constraint compares, so its entries answer whether a row with
    /// those values exists without reading a row. A blind index answers the
    /// same question over encrypted fields without revealing them.
    pub fn exclusion_index(&self, exclusion: &ExclusionSchema) -> Option<&IndexSchema> {
        // Only an index whose entries are the values of the fields answers an
        // equality: a vector index holds distances, not a key of the values.
        self.indexes.iter().find(|index| {
            index.kind.is_keyed()
                && index.fields.len() == exclusion.fields.len()
                && same_fields(&index.fields, &exclusion.fields)
        })
    }

    fn header(&self) -> CollectionHeader {
        CollectionHeader {
            name: self.name.clone(),
            schema: self.schema.clone(),
            version: self.version,
            primary_key: self.primary_key.clone(),
            next_field_id: self.next_field_id,
            next_index_id: self.next_index_id,
            partition_by: self.partition_by,
            partition_format: self.partition_format,
            partition_bounds: self.partition_bounds.clone(),
            partition_values: self.partition_values.clone(),
            foreign_keys: self.foreign_keys.clone(),
            exclusion_constraints: self.exclusion_constraints.clone(),
            downsample: self.downsample.clone(),
            time_series: self.time_series.clone(),
            schemaless: self.schemaless,
        }
    }

    /// The writes that store this description of the collection.
    fn entries(&self) -> SpydResult<Vec<BatchOperation>> {
        let mut operations = Vec::with_capacity(1 + self.fields.len() + self.indexes.len());
        operations.push(put_entry(
            collection_key(self.id, COLLECTION_ENTRY, 0),
            &self.header(),
            &self.qualified_name(),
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
    catalog: &Catalog,
    definition: &FieldDefinition,
    source: &str,
) -> SpydResult<(FieldSchema, bool, bool)> {
    let data_type = resolve_type(catalog, &definition.data_type, source)?;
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
        checks: Vec::new(),
        collation: Collation::Binary,
    };
    let (mut primary, mut unique, mut not_null, mut nullable) = (false, false, false, false);
    let mut collation_span: Option<Span> = None;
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
            FieldConstraint::Collation { collation, span } => {
                if collation_span.is_some() {
                    return Err(semantic_error(
                        source,
                        *span,
                        format!("`{}` names its collation twice", field.name),
                    ));
                }
                collation_span = Some(*span);
                field.collation = *collation;
            }
            FieldConstraint::Check(expression) => {
                field
                    .checks
                    .push(source[expression.span.start..expression.span.end].to_owned());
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
    // A collation is how the text values of a field compare, so it belongs to
    // a field that holds text. Refusing it anywhere else keeps a definition
    // that promises something the field cannot do from being accepted.
    if !field.collation.is_key_capable() {
        let span = collation_span.unwrap_or(definition.span);
        if !matches!(field.data_type, DataType::String { .. } | DataType::Text) {
            return Err(semantic_error(
                source,
                span,
                format!(
                    "a collation applies to a text field, and `{}` is {}; declare it as text or \
                     string",
                    field.name, field.data_type
                ),
            ));
        }
    }
    if field.encrypted && !field.collation.is_key_capable() {
        return Err(semantic_error(
            source,
            collation_span.unwrap_or(definition.span),
            format!(
                "`{}` is encrypted, and an encrypted field is compared through the blind index of \
                 its ciphertext, which has no collation; declare it `collation binary`",
                field.name
            ),
        ));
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
    if !field.collation.is_key_capable() && (primary || unique) {
        return Err(semantic_error(
            source,
            collation_span.unwrap_or(definition.span),
            format!(
                "`{}` compares text without case and cannot be a primary or unique key: the key of \
                 the store is the bytes of the text, so `Alice` and `alice` would both be keys while \
                 a comparison says they are one value; give the key its own `binary` field, such as \
                 the folded value, and compare that",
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

/// Check one foreign key against the collection that holds it and the
/// collection that it names, and order its fields like the key that it
/// references.
///
/// A foreign key may only name a key that identifies exactly one row of the
/// parent: its primary key, or the fields of one of its unique indexes. The
/// primary key of a collection is fixed when it is created, so a constraint
/// over any other set of fields would be a promise that the parent cannot
/// keep.
fn foreign_key_from_definition(
    child: &CollectionSchema,
    parent: &CollectionSchema,
    definition: &ForeignKeyDefinition,
    source: &str,
) -> SpydResult<ForeignKeySchema> {
    if definition.fields.is_empty() {
        return Err(semantic_error(
            source,
            definition.span,
            "a foreign key spans at least one field",
        ));
    }
    if definition.fields.len() > MAX_KEY_FIELDS {
        return Err(semantic_error(
            source,
            definition.span,
            format!("a foreign key may span at most {MAX_KEY_FIELDS} fields"),
        ));
    }
    if !definition.parent_fields.is_empty()
        && definition.parent_fields.len() != definition.fields.len()
    {
        return Err(semantic_error(
            source,
            definition.span,
            format!(
                "the foreign key names {} field(s) of `{}` and {} of `{}`; both sides hold the \
                 same number of fields",
                definition.fields.len(),
                child.qualified_name(),
                definition.parent_fields.len(),
                parent.qualified_name()
            ),
        ));
    }

    let mut fields = Vec::with_capacity(definition.fields.len());
    for name in &definition.fields {
        let field = child.field(&name.value).ok_or_else(|| {
            semantic_error(
                source,
                name.span,
                format!("`{}` has no field `{}`", child.name, name.value),
            )
        })?;
        if field.encrypted {
            return Err(semantic_error(
                source,
                name.span,
                format!(
                    "`{}` is encrypted, so a foreign key cannot compare it with the values of \
                     another collection",
                    field.name
                ),
            ));
        }
        if !field.collation.is_key_capable() {
            return Err(semantic_error(
                source,
                name.span,
                format!(
                    "`{}` compares text without case, and a foreign key matches the key of the \
                     parent by the bytes of its encoding: a child value `Alice` would not find a \
                     parent value `alice`, although a comparison says they are one value. Reference \
                     a `collation binary` field of the parent instead",
                    field.name
                ),
            ));
        }
        if fields.contains(&field.id) {
            return Err(semantic_error(
                source,
                name.span,
                format!("the foreign key names `{}` twice", field.name),
            ));
        }
        fields.push(field.id);
    }

    let mut named = Vec::with_capacity(definition.fields.len());
    if definition.parent_fields.is_empty() {
        named.clone_from(&parent.primary_key);
    } else {
        for name in &definition.parent_fields {
            let field = parent.field(&name.value).ok_or_else(|| {
                semantic_error(
                    source,
                    name.span,
                    format!("`{}` has no field `{}`", parent.name, name.value),
                )
            })?;
            if !field.collation.is_key_capable() {
                return Err(semantic_error(
                    source,
                    name.span,
                    format!(
                        "`{}.{}` compares text without case, and the key that a foreign key matches \
                         is the bytes of the text, so a child row could hold a value that a \
                         comparison counts as equal to a parent row and the key does not. Reference \
                         a `collation binary` field of the parent instead",
                        parent.name, field.name
                    ),
                ));
            }
            if named.contains(&field.id) {
                return Err(semantic_error(
                    source,
                    name.span,
                    format!("the foreign key names `{}` twice", field.name),
                ));
            }
            named.push(field.id);
        }
    }

    let key = parent
        .keys()
        .into_iter()
        .find(|key| same_fields(key, &named))
        .ok_or_else(|| {
            let offered: Vec<String> = parent
                .keys()
                .into_iter()
                .map(|key| {
                    let names: Vec<String> = key
                        .iter()
                        .map(|id| parent.field_by_id(*id).expect("a live field").name.clone())
                        .collect();
                    format!("({})", names.join(", "))
                })
                .collect();
            semantic_error(
                source,
                definition.span,
                format!(
                    "a foreign key names the primary key of `{}` or the fields of one of its \
                     unique indexes; it has {}",
                    parent.name,
                    offered.join(", ")
                ),
            )
        })?;

    // The local fields are stored in the order of the key that they hold the
    // values of, so that a lookup of the parent needs no second mapping.
    let mut ordered = Vec::with_capacity(fields.len());
    for id in &key {
        let position = named
            .iter()
            .position(|named| named == id)
            .expect("the key names the same fields as the constraint");
        ordered.push(fields[position]);
    }

    for (local, referenced) in ordered.iter().zip(&key) {
        let local_field = child.field_by_id(*local).expect("a live field");
        let parent_field = parent.field_by_id(*referenced).expect("a live field");
        if !same_key_type(&local_field.data_type, &parent_field.data_type) {
            return Err(semantic_error(
                source,
                definition.span,
                format!(
                    "`{}.{}` is {} and `{}.{}` is {}; a foreign key compares values of the same \
                     type",
                    child.name,
                    local_field.name,
                    local_field.data_type,
                    parent.name,
                    parent_field.name,
                    parent_field.data_type
                ),
            ));
        }
    }

    let name = match &definition.name {
        Some(name) => name.value.clone(),
        None => {
            let names: Vec<String> = ordered
                .iter()
                .map(|id| child.field_by_id(*id).expect("a live field").name.clone())
                .collect();
            format!("{}_{}_fkey", child.name, names.join("_"))
        }
    };
    if child
        .foreign_keys
        .iter()
        .any(|foreign| foreign.name == name)
    {
        return Err(semantic_error(
            source,
            definition.span,
            format!("`{}` has a foreign key named `{name}` already", child.name),
        ));
    }

    Ok(ForeignKeySchema {
        name,
        fields: ordered,
        parent_schema: parent.schema.clone(),
        parent: parent.name.clone(),
        parent_fields: key,
    })
}

/// Check one exclusion constraint against the collection that holds it.
///
/// Equality is the only operator that is implemented, and comparing two
/// values for equality takes a key that both of them write the same way, so
/// the fields have to be of a type that a key can hold. A field that is
/// stored in an encrypted envelope is compared through a blind index, which
/// answers equality without revealing the value; without one, the constraint
/// could only compare ciphertext, so it is refused.
fn exclusion_from_definition(
    collection: &CollectionSchema,
    definition: &ExclusionDefinition,
    source: &str,
) -> SpydResult<ExclusionSchema> {
    if definition.fields.is_empty() {
        return Err(semantic_error(
            source,
            definition.span,
            "an exclusion constraint spans at least one field",
        ));
    }
    if definition.fields.len() > MAX_KEY_FIELDS {
        return Err(semantic_error(
            source,
            definition.span,
            format!("an exclusion constraint may span at most {MAX_KEY_FIELDS} fields"),
        ));
    }
    let mut fields = Vec::with_capacity(definition.fields.len());
    for name in &definition.fields {
        let field = collection.field(&name.value).ok_or_else(|| {
            semantic_error(
                source,
                name.span,
                format!("`{}` has no field `{}`", collection.name, name.value),
            )
        })?;
        if fields.contains(&field.id) {
            return Err(semantic_error(
                source,
                name.span,
                format!("the exclusion constraint names `{}` twice", field.name),
            ));
        }
        if !field.collation.is_key_capable() {
            return Err(semantic_error(
                source,
                name.span,
                format!(
                    "`{}` compares text without case, and an exclusion constraint answers \
                     equality with the key of the store, which is the bytes of the text: it would \
                     let `Alice` and `alice` both exist although a comparison says they are one \
                     value. Use a `collation binary` field of the same text, such as the folded \
                     value",
                    field.name
                ),
            ));
        }
        if !field.data_type.is_orderable() || matches!(field.data_type, DataType::GeoPoint) {
            return Err(semantic_error(
                source,
                name.span,
                format!(
                    "`{}` is of type {}, which has no equality key and cannot be part of an \
                     exclusion constraint",
                    field.name, field.data_type
                ),
            ));
        }
        fields.push(field.id);
    }
    let encrypted: Vec<&FieldSchema> = fields
        .iter()
        .filter_map(|id| collection.field_by_id(*id))
        .filter(|field| field.encrypted)
        .collect();
    if !encrypted.is_empty() {
        let blind = collection.indexes.iter().any(|index| {
            index.kind == IndexKind::Blind
                && index.fields.len() == fields.len()
                && same_fields(&index.fields, &fields)
        });
        if !blind {
            let names: Vec<&str> = encrypted.iter().map(|field| field.name.as_str()).collect();
            return Err(semantic_error(
                source,
                definition.span,
                format!(
                    "{} of `{}` {} encrypted, so an exclusion constraint on it compares the \
                     stored values and needs a blind index over ({}) to answer equality; create \
                     it with `create index <name> on {} ({}) using blind` first",
                    names.join(", "),
                    collection.name,
                    if names.len() == 1 { "is" } else { "are" },
                    definition
                        .fields
                        .iter()
                        .map(|field| field.value.as_str())
                        .collect::<Vec<_>>()
                        .join(", "),
                    collection.name,
                    definition
                        .fields
                        .iter()
                        .map(|field| field.value.as_str())
                        .collect::<Vec<_>>()
                        .join(", "),
                ),
            ));
        }
    }

    let name = match &definition.name {
        Some(name) => name.value.clone(),
        None => {
            let names: Vec<String> = fields
                .iter()
                .map(|id| {
                    collection
                        .field_by_id(*id)
                        .expect("a live field")
                        .name
                        .clone()
                })
                .collect();
            format!("{}_{}_exclude", collection.name, names.join("_"))
        }
    };
    if collection
        .exclusion_constraints
        .iter()
        .any(|exclusion| exclusion.name == name)
    {
        return Err(semantic_error(
            source,
            definition.span,
            format!(
                "`{}` has an exclusion constraint named `{name}` already",
                collection.name
            ),
        ));
    }
    Ok(ExclusionSchema {
        name,
        fields,
        operator: ExclusionOperator::Equal,
    })
}

/// Whether a value of one type is encoded into a key exactly as a value of the
/// other, which is what a foreign key compares.
///
/// Every string type writes its bytes the same way, so the length that one
/// side bounds does not matter; a `text` and a `string` compare equal as well.
fn same_key_type(left: &DataType, right: &DataType) -> bool {
    left == right
        || matches!(
            (left, right),
            (
                DataType::String { .. } | DataType::Text,
                DataType::String { .. } | DataType::Text
            )
        )
}

/// Whether two lists name the same fields, in any order.
fn same_fields(left: &[u16], right: &[u16]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut left = left.to_vec();
    let mut right = right.to_vec();
    left.sort_unstable();
    right.sort_unstable();
    left == right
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
fn check_default(expression: &Expression, field: &FieldSchema, source: &str) -> SpydResult<()> {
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
        (
            Literal::String(text),
            data_type @ (DataType::Inet
            | DataType::Cidr
            | DataType::Macaddr
            | DataType::Bit { .. }
            | DataType::VarBit { .. }
            | DataType::Range { .. }
            | DataType::Xml),
        ) => {
            // One rule for what a value of the type is: the same coercion that
            // a write runs decides whether the default is one.
            if let Err(error) = crate::types::coerce(
                &spyd_core::types::datum::Value::Text(text.as_str().into()),
                data_type,
            ) {
                return Err(semantic_error(
                    source,
                    expression.span,
                    format!(
                        "the default \"{text}\" does not fit `{}`, which is {}: {error}",
                        field.name, field.data_type
                    ),
                ));
            }
            true
        }
        (Literal::String(text), DataType::Uuid) => {
            if spyd_core::types::uuid::parse(text).is_none() {
                return Err(semantic_error(
                    source,
                    expression.span,
                    format!(
                        "the default \"{text}\" is not a uuid; write it as \
                         550e8400-e29b-41d4-a716-446655440000"
                    ),
                ));
            }
            true
        }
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

/// The type that `name` spells, such as `u64`, `string(255)`,
/// `enum("active", "inactive")`, `pair`, or an inline `row { ... }`.
pub fn resolve_type(catalog: &Catalog, name: &TypeName, source: &str) -> SpydResult<DataType> {
    if !name.fields.is_empty() {
        if name.array_depth > 0 || !name.arguments.is_empty() {
            return Err(semantic_error(
                source,
                name.span,
                "a composite type cannot take arguments or array brackets",
            ));
        }
        return Ok(DataType::Composite {
            name: std::sync::Arc::from(name.name.value.as_str()),
            fields: resolve_composite_fields(catalog, &name.fields, source)?.into(),
        });
    }
    let base = if let Some(composite) = catalog.composite_type(&name.name) {
        if !name.arguments.is_empty() {
            return Err(semantic_error(
                source,
                name.span,
                format!("the type `{}` takes no arguments", name.name.display()),
            ));
        }
        composite.data_type()
    } else if name.name.schema_name().is_some() {
        return Err(semantic_error(
            source,
            name.name.span,
            format!("there is no type `{}`", name.name.display()),
        ));
    } else {
        resolve_scalar_type(name, source)?
    };
    let mut base = base;
    for _ in 0..name.array_depth {
        base = DataType::Array {
            element: Box::new(base),
        };
    }
    Ok(base)
}

/// Resolve the fields of an inline or named composite type.
fn resolve_composite_fields(
    catalog: &Catalog,
    definitions: &[TypeFieldDefinition],
    source: &str,
) -> SpydResult<Vec<CompositeField>> {
    let mut fields = Vec::with_capacity(definitions.len());
    for field in definitions {
        if fields
            .iter()
            .any(|seen: &CompositeField| seen.name.as_ref() == field.name.value)
        {
            return Err(semantic_error(
                source,
                field.span,
                format!("the field `{}` appears twice", field.name.value),
            ));
        }
        fields.push(CompositeField {
            name: std::sync::Arc::from(field.name.value.as_str()),
            data_type: resolve_type(catalog, &field.data_type, source)?,
        });
    }
    Ok(fields)
}

/// Whether a column or another type names the composite type `target`.
fn type_uses_composite(data_type: &DataType, target: &str) -> bool {
    match data_type {
        DataType::Composite { name, fields } => {
            name.as_ref() == target
                || fields
                    .iter()
                    .any(|field| type_uses_composite(&field.data_type, target))
        }
        DataType::Array { element } => type_uses_composite(element, target),
        _ => false,
    }
}

fn resolve_scalar_type(name: &TypeName, source: &str) -> SpydResult<DataType> {
    let word = name.name.value.to_ascii_lowercase();
    let arguments = &name.arguments;
    let none = |data_type: DataType| -> SpydResult<DataType> {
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
    let integer = |index: usize, what: &str, max: u64| -> SpydResult<u64> {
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
        "uuid" => none(DataType::Uuid),
        "json" => none(DataType::Json),
        "hstore" => none(DataType::Hstore),
        "geo_point" => none(DataType::GeoPoint),
        "inet" => none(DataType::Inet),
        "cidr" => none(DataType::Cidr),
        "macaddr" => none(DataType::Macaddr),
        "xml" => none(DataType::Xml),
        "int4range" => none(DataType::Range {
            kind: spyd_core::types::range::RangeKind::Int4,
        }),
        "int8range" => none(DataType::Range {
            kind: spyd_core::types::range::RangeKind::Int8,
        }),
        "daterange" => none(DataType::Range {
            kind: spyd_core::types::range::RangeKind::Date,
        }),
        "tsrange" => none(DataType::Range {
            kind: spyd_core::types::range::RangeKind::Timestamp,
        }),
        // `bit` is one bit when no length is written, as it is in PostgreSQL,
        // and `bit(n)` is a whole number of bits that the column enforces.
        "bit" => match arguments.len() {
            0 => Ok(DataType::Bit { length: 1 }),
            1 => Ok(DataType::Bit {
                length: integer(0, "a length in bits", u64::from(MAX_BITS))? as u32,
            }),
            _ => Err(semantic_error(
                source,
                name.span,
                "`bit` takes at most a length in bits, as in bit(8)",
            )),
        },
        "varbit" | "bit varying" => match arguments.len() {
            0 => Ok(DataType::VarBit { max_len: None }),
            1 => Ok(DataType::VarBit {
                max_len: Some(integer(0, "a length in bits", u64::from(MAX_BITS))? as u32),
            }),
            _ => Err(semantic_error(
                source,
                name.span,
                "`varbit` takes at most a length in bits, as in varbit(8)",
            )),
        },
        "string" => match arguments.len() {
            0 => Ok(DataType::String { max_len: None }),
            1 => Ok(DataType::String {
                max_len: Some(integer(
                    0,
                    "a length in bytes",
                    crate::versioned::MAX_CHUNKED_VALUE as u64,
                )? as u32),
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
        "geo_polygon" => none(DataType::GeoPolygon),
        _ => Err(semantic_error(
            source,
            name.name.span,
            format!(
                "there is no type `{}`; the types are bool, u8, u16, u32, u64, i8, i16, i32, \
                 i64, f32, f64, decimal(p, s), string, string(n), text, bytes, timestamp, date, \
                 uuid, inet, cidr, macaddr, json, xml, bit(n), varbit(n), vector(n), geo_point, \
                 enum(...), and the named composite types created with `create type`",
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
/// Marker for the segments of a tenant and collection that a write has
/// superseded an ordinal in.
pub const TENANT_MUTATION_MARKER: u8 = 0xF8;

/// Marks the segment statistics of a tenant and collection.
pub const TENANT_STATS_MARKER: u8 = 0xF9;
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

/// Whether `index` names the keys of the rows of a collection, in either
/// partition format.
pub fn is_primary_index(index: u16) -> bool {
    index == PRIMARY_INDEX || index == PARTITIONED_PRIMARY
}

/// The prefix of every row key of a collection in `partition_format`, in the
/// legacy or the tenant layout.
///
/// A collection in [`PARTITION_FORMAT_HASH`] stores a row under
/// [`PARTITIONED_PRIMARY`] and then the identifier of its partition, and this
/// prefix stops before the partition so that it covers all of them. Every
/// other collection keeps its rows under [`PRIMARY_INDEX`], where they were
/// written before the partition slice.
pub fn row_prefix_for_format(
    tenant: Option<u64>,
    collection: u32,
    partition_format: u8,
) -> Vec<u8> {
    let mut key = index_prefix_for(tenant, collection, PRIMARY_INDEX);
    if partition_format != PARTITION_FORMAT_LEGACY {
        let at = key.len() - 2;
        key[at..].copy_from_slice(&PARTITIONED_PRIMARY.to_be_bytes());
    }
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

/// Marker for the counters of the rows that a collection added, and of the
/// rows that it updated or deleted.
///
/// The counters belong to the collection rather than to the tenant, so the
/// key carries the tenant after the marker, with a flag that says whether the
/// database has tenants at all.
pub const APPEND_COUNTER_MARKER: u8 = 0xF7;

/// The prefix of the write counters of every collection in `tenant`, up to
/// the identifier of the collection.
pub fn append_counter_prefix(tenant: Option<u64>) -> Vec<u8> {
    let mut key = vec![DATA_NAMESPACE, 0, 0, 0, 0, APPEND_COUNTER_MARKER];
    match tenant {
        Some(tenant) => {
            key.push(1);
            key.extend_from_slice(&tenant.to_be_bytes());
        }
        None => key.push(0),
    }
    key
}

/// The key under which the write counters of `collection` in `tenant` live.
pub fn append_counter_key(tenant: Option<u64>, collection: u32) -> Vec<u8> {
    let mut key = append_counter_prefix(tenant);
    key.extend_from_slice(&collection.to_be_bytes());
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

/// Whether `key` names the auto-increment counter of a collection.
pub fn is_sequence_key(key: &[u8]) -> bool {
    key.len() == 6 && key[0] == CATALOG_NAMESPACE && key[1] == SEQUENCES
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
            | "listen"
            | "notify"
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
        "channel" | "channels" => "channel",
        "all" => "all",
        _ => return None,
    })
}

/// Refuse a `log:` expression that reads a row field.
///
/// The log is evaluated once for a statement, before any row is read, so a
/// row member would have nothing to read. Only `session` is in scope, and
/// refusing the policy when it is defined is better than making every
/// statement of every session fail on it.
fn refuse_row_in_log(source: &str, span: Span, text: &str) -> SpydResult<()> {
    let tokens = crate::lexer::tokenize(text)?;
    for pair in tokens.windows(2) {
        let [first, second] = pair else {
            continue;
        };
        if let TokenKind::Identifier {
            name,
            quoted: false,
        } = &first.kind
            && name == "row"
            && second.kind == TokenKind::Dot
        {
            return Err(semantic_error(
                source,
                span,
                "`log:` is evaluated once for a statement, where no row has been read; it may \
                 read `session` attributes only, and a `row.<field>` belongs in the `when` \
                 condition",
            ));
        }
    }
    Ok(())
}

/// Whether `role` alone may manage security: it grants `manage` (or `all`)
/// on the database without a matching deny. Mirrors `security::allowed`.
fn role_manages_security(role: &RoleSchema) -> bool {
    let mut granted = false;
    for rule in &role.rules {
        let privilege = rule.privileges.iter().any(|p| p == "manage" || p == "all");
        let kind = rule.object_kind == "all" || rule.object_kind == "database";
        let target = rule.objects.iter().any(|o| o == "*" || o == "security");
        if !(privilege && kind && target) || rule.fields.contains_key("manage") {
            continue;
        }
        if !rule.grant {
            return false;
        }
        granted = true;
    }
    granted
}

fn policy_mask_roles(expression: &Expression, source: &str) -> SpydResult<Vec<String>> {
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

fn duration_micros(expression: Expression, source: &str) -> SpydResult<i64> {
    match expression.kind {
        ExpressionKind::Literal(Literal::Duration(nanoseconds)) => {
            crate::expr::micros_of_duration(nanoseconds)
                .map_err(|error| semantic_error(source, expression.span, error.to_string()))
        }
        _ => Err(semantic_error(
            source,
            expression.span,
            "a downsample age or interval must be a duration such as `1d` or `5m`",
        )),
    }
}

fn expression_text(source: &str, span: Span) -> SpydResult<&str> {
    source.get(span.start..span.end).ok_or_else(|| {
        SpydError::Internal("a policy expression lies outside the statement text".to_owned())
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

fn put_entry(key: Vec<u8>, entry: &impl Serialize, name: &str) -> SpydResult<BatchOperation> {
    let mut value = vec![CATALOG_FORMAT];
    serde_json::to_writer(&mut value, entry).map_err(|error| {
        SpydError::Internal(format!("the catalog cannot describe `{name}`: {error}"))
    })?;
    if key.len() + value.len() > MAX_ENTRY_PAYLOAD {
        return Err(spyd_core::error::QueryError::TypeError(format!(
            "the description of `{name}` takes {} bytes, more than the {MAX_ENTRY_PAYLOAD} that \
             one entry of the catalog may; an enum with fewer or shorter variants fits",
            value.len()
        ))
        .into());
    }
    Ok(BatchOperation::Put { key, value })
}

fn read_entry<T: for<'de> Deserialize<'de>>(value: &[u8]) -> SpydResult<T> {
    let (&format, body) = value
        .split_first()
        .ok_or_else(|| SpydError::Corruption("an entry of the catalog is empty".to_owned()))?;
    if format != CATALOG_FORMAT {
        return Err(SpydError::Corruption(format!(
            "an entry of the catalog has format {format}, this build reads {CATALOG_FORMAT}"
        )));
    }
    serde_json::from_slice(body).map_err(|error| {
        SpydError::Corruption(format!("an entry of the catalog cannot be read: {error}"))
    })
}

/// The entries of one collection, as the store holds them.
#[derive(Default)]
struct StoredCollection {
    header: Option<CollectionHeader>,
    fields: Vec<FieldSchema>,
    indexes: Vec<IndexSchema>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct CatalogHeader {
    next_collection_id: u32,

    /// Every schema of the database. A catalog that was written before the
    /// database held schemas reads back with the default schema alone.
    #[serde(default)]
    schemas: Vec<String>,

    /// The named composite types. A catalog written before named types
    /// existed reads back with none.
    #[serde(default)]
    types: Vec<CompositeTypeSchema>,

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

    /// The builds of the materialized views that the catalog no longer names,
    /// and whose rows have not been retired yet.
    ///
    /// A drop of a materialized view records every build of it here, in the
    /// same atomic write that removes the view. The rows are then retired one
    /// build at a time, and the entries leave the header only once the rows
    /// are gone. A crash in between therefore leaves the record behind and the
    /// next open finishes the work, exactly as `pending_reclaim` does for a
    /// dropped collection. The rows are retired as versions rather than
    /// erased, so a restore to a point before the drop still reads them.
    #[serde(default)]
    retired_builds: Vec<RetiredBuild>,
}

/// One build of a materialized view whose rows wait to be retired.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetiredBuild {
    /// The tenant namespace of the build, or `None` for the namespace of a
    /// database that has no tenants.
    pub tenant: Option<u64>,
    /// The identifier of the rows.
    pub storage: u32,
}

// ---------------------------------------------------------------- catalog

/// Every collection of a database, and the schemas that hold them.
///
/// A catalog is a value: a change produces a new catalog and the writes that
/// store it, and the caller installs the new catalog only once the writes
/// are durable.
#[derive(Debug, Clone)]
pub struct Catalog {
    /// The collections of every schema, by the name of the schema and the
    /// name of the collection.
    by_name: HashMap<String, HashMap<String, Arc<CollectionSchema>>>,
    /// Every schema of the database. The default schema is always one.
    schemas: BTreeSet<String>,
    /// The named composite types, by schema and name.
    types: BTreeMap<String, CompositeTypeSchema>,
    next_collection_id: u32,
    pending_reclaim: bool,
    retired_builds: Vec<RetiredBuild>,
    security: SecurityCatalog,
}

impl Default for Catalog {
    fn default() -> Catalog {
        let mut schemas = BTreeSet::new();
        schemas.insert(DEFAULT_SCHEMA.to_owned());
        Catalog {
            by_name: HashMap::new(),
            schemas,
            types: BTreeMap::new(),
            next_collection_id: 0,
            pending_reclaim: false,
            retired_builds: Vec::new(),
            security: SecurityCatalog::default(),
        }
    }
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
    pub fn load(entries: impl IntoIterator<Item = (Vec<u8>, Vec<u8>)>) -> SpydResult<Catalog> {
        let corrupt = |what: String| SpydError::Corruption(format!("catalog: {what}"));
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

        let (next_collection_id, pending_reclaim, retired_builds, schemas, types) = header
            .map_or_else(
                || {
                    (
                        Self::FIRST_COLLECTION_ID,
                        false,
                        Vec::new(),
                        Vec::new(),
                        Vec::new(),
                    )
                },
                |header| {
                    (
                        header.next_collection_id,
                        header.pending_reclaim,
                        header.retired_builds,
                        header.schemas,
                        header.types,
                    )
                },
            );
        let mut catalog = Catalog {
            next_collection_id,
            pending_reclaim,
            retired_builds,
            ..Catalog::default()
        };
        for schema in schemas {
            valid_schema_name(&schema)
                .map_err(|why| corrupt(format!("the schema `{schema}`: {why}")))?;
            catalog.schemas.insert(schema);
        }
        for composite in types {
            let schema = composite.schema.clone();
            if !catalog.schemas.contains(&schema) {
                return Err(corrupt(format!(
                    "the type `{}` lives in the schema `{schema}`, which the catalog does not hold",
                    composite.qualified_name()
                )));
            }
            let mut names = HashSet::new();
            for field in &composite.fields {
                if !names.insert(field.name.as_ref()) {
                    return Err(corrupt(format!(
                        "the type `{}` names the field `{}` twice",
                        composite.qualified_name(),
                        field.name
                    )));
                }
            }
            let key = object_key(&schema, &composite.name);
            if catalog.types.insert(key, composite).is_some() {
                return Err(corrupt("the catalog holds a type twice".to_owned()));
            }
        }
        catalog.security = security
            .normalized()
            .map_err(|why| corrupt(format!("the security catalog: {why}")))?;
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
            let schema_name = collection.schema;
            if !catalog.schemas.contains(&schema_name) {
                return Err(corrupt(format!(
                    "the collection `{}` lives in the schema `{schema_name}`, which the catalog \
                     does not hold",
                    collection.name
                )));
            }
            let schema = CollectionSchema {
                id,
                schema: schema_name,
                name: collection.name,
                version: collection.version,
                fields,
                primary_key: collection.primary_key,
                indexes,
                next_field_id: collection.next_field_id,
                next_index_id: collection.next_index_id,
                partition_by: collection.partition_by,
                partition_format: collection.partition_format,
                partition_bounds: collection.partition_bounds,
                partition_values: collection.partition_values,
                foreign_keys: collection.foreign_keys,
                exclusion_constraints: collection.exclusion_constraints,
                downsample: collection.downsample,
                time_series: collection.time_series,
                schemaless: collection.schemaless,
            };
            validate_loaded(&schema).map_err(|what| {
                corrupt(format!("collection `{}`: {what}", schema.qualified_name()))
            })?;
            if catalog.insert_collection(Arc::new(schema)).is_some() {
                return Err(corrupt(format!(
                    "two collections share the name of collection {id}"
                )));
            }
        }
        catalog.validate_schemas_of_objects().map_err(corrupt)?;
        catalog.validate_materialized_builds().map_err(corrupt)?;
        catalog
            .validate_foreign_keys()
            .map_err(|what| corrupt(format!("catalog: {what}")))?;
        Ok(catalog)
    }

    /// Check the builds of the materialized views: every identifier was
    /// handed out by the allocator of collections, and no identifier names
    /// two builds, or a build and a collection.
    ///
    /// The rows of a build live under a collection-like prefix, and a reader
    /// finds them by the identifier that the catalog names. Two builds with
    /// one identifier would read each other's rows, and a build whose
    /// identifier the allocator never handed out would collide with the next
    /// collection that it creates, so both are refused when the catalog is
    /// read back rather than served.
    fn validate_materialized_builds(&self) -> Result<(), String> {
        let mut seen: HashMap<u32, String> = HashMap::new();
        for collection in self.collections() {
            seen.insert(
                collection.id,
                format!("collection `{}`", collection.qualified_name()),
            );
        }
        for view in self.security.views.values() {
            for (_tenant, build) in view.builds() {
                for storage in std::iter::once(build.storage).chain(build.stale.iter().copied()) {
                    if storage == 0 || storage >= self.next_collection_id {
                        return Err(format!(
                            "the materialized view `{}` names build {storage}, which the catalog \
                             has not handed out",
                            view.display()
                        ));
                    }
                    if let Some(existing) = seen.insert(storage, view.display()) {
                        return Err(format!(
                            "the materialized view `{}` and {existing} share the build \
                             identifier {storage}",
                            view.display()
                        ));
                    }
                }
            }
            if view.materialized && view.columns().is_empty() {
                return Err(format!(
                    "the materialized view `{}` stores no column",
                    view.display()
                ));
            }
        }
        for retired in &self.retired_builds {
            if retired.storage == 0 || retired.storage >= self.next_collection_id {
                return Err(format!(
                    "a retired build names {retired}, which the catalog has not handed out",
                    retired = retired.storage
                ));
            }
        }
        Ok(())
    }

    /// Check that every view, function, policy, and foreign key of the catalog
    /// names a schema that the database holds, and that every policy names a
    /// collection that exists.
    fn validate_schemas_of_objects(&self) -> Result<(), String> {
        for view in self.security.views.values() {
            if !self.schemas.contains(&view.schema) {
                return Err(format!(
                    "the view `{}` lives in the schema `{}`, which does not exist",
                    view.display(),
                    view.schema
                ));
            }
        }
        for function in self.security.functions.values() {
            if !self.schemas.contains(&function.schema) {
                return Err(format!(
                    "the function `{}` lives in the schema `{}`, which does not exist",
                    function.display(),
                    function.schema
                ));
            }
        }
        for aggregate in self.security.aggregates.values() {
            if !self.schemas.contains(&aggregate.schema) {
                return Err(format!(
                    "the aggregate `{}` lives in the schema `{}`, which does not exist",
                    aggregate.display(),
                    aggregate.schema
                ));
            }
        }
        for procedure in self.security.procedures.values() {
            if !self.schemas.contains(&procedure.schema) {
                return Err(format!(
                    "the procedure `{}` lives in the schema `{}`, which does not exist",
                    procedure.display(),
                    procedure.schema
                ));
            }
        }
        for trigger in self.security.triggers.values() {
            if !self.schemas.contains(&trigger.schema) {
                return Err(format!(
                    "the trigger `{}` lives in the schema `{}`, which does not exist",
                    trigger.display(),
                    trigger.schema
                ));
            }
            if !self.schemas.contains(&trigger.collection_schema) {
                return Err(format!(
                    "the trigger `{}` targets the schema `{}`, which does not exist",
                    trigger.display(),
                    trigger.collection_schema
                ));
            }
            if self
                .collection_in(&trigger.collection_schema, &trigger.collection)
                .is_none()
            {
                return Err(format!(
                    "the trigger `{}` targets the collection `{}`, which does not exist",
                    trigger.display(),
                    display_name(&trigger.collection_schema, &trigger.collection)
                ));
            }
        }
        for key in self.security.sequences.keys() {
            let (schema, name) = split_object_key(key);
            if !self.schemas.contains(schema) {
                return Err(format!(
                    "the sequence `{name}` lives in the schema `{schema}`, which does not exist"
                ));
            }
        }
        for (name, policy) in &self.security.policies {
            if !self.schemas.contains(&policy.collection_schema) {
                return Err(format!(
                    "the policy `{name}` names the schema `{}`, which does not exist",
                    policy.collection_schema
                ));
            }
            if !self
                .by_name
                .get(&policy.collection_schema)
                .is_some_and(|collections| collections.contains_key(&policy.collection))
            {
                return Err(format!(
                    "the policy `{name}` names the collection `{}`, which does not exist",
                    display_name(&policy.collection_schema, &policy.collection)
                ));
            }
        }
        Ok(())
    }

    /// Insert a collection, keeping the map of its schema. The previous
    /// collection of the same name is returned.
    fn insert_collection(
        &mut self,
        collection: Arc<CollectionSchema>,
    ) -> Option<Arc<CollectionSchema>> {
        self.by_name
            .entry(collection.schema.clone())
            .or_default()
            .insert(collection.name.clone(), collection)
    }

    /// Remove the collection called `name` of `schema`, if there is one.
    fn remove_collection(&mut self, schema: &str, name: &str) -> Option<Arc<CollectionSchema>> {
        let collections = self.by_name.get_mut(schema)?;
        let removed = collections.remove(name);
        if collections.is_empty() {
            self.by_name.remove(schema);
        }
        removed
    }

    /// Check every foreign key of the catalog against the collection that it
    /// names, which only exists once every collection has been read.
    fn validate_foreign_keys(&self) -> Result<(), String> {
        for collection in self.collections() {
            for foreign in &collection.foreign_keys {
                if foreign.fields.len() != foreign.parent_fields.len() {
                    return Err(format!(
                        "the constraint `{}` of `{}` names {} field(s) and {} on `{}`",
                        foreign.name,
                        collection.qualified_name(),
                        foreign.fields.len(),
                        foreign.parent_fields.len(),
                        foreign.parent_display()
                    ));
                }
                let parent = self
                    .collection_in(&foreign.parent_schema, &foreign.parent)
                    .ok_or_else(|| {
                        format!(
                            "the constraint `{}` of `{}` names the collection `{}`, which does \
                             not exist",
                            foreign.name,
                            collection.qualified_name(),
                            foreign.parent_display()
                        )
                    })?;
                for &id in &foreign.parent_fields {
                    match parent.field_by_id(id) {
                        Some(field) if !field.dropped => {}
                        _ => {
                            return Err(format!(
                                "the constraint `{}` of `{}` names a field of `{}` that it does \
                                 not have",
                                foreign.name,
                                collection.qualified_name(),
                                foreign.parent_display()
                            ));
                        }
                    }
                }
                if !parent.primary_key.is_empty()
                    && !same_fields(&foreign.parent_fields, &parent.primary_key)
                    && !parent.indexes.iter().any(|index| {
                        index.unique && same_fields(&foreign.parent_fields, &index.fields)
                    })
                {
                    return Err(format!(
                        "the constraint `{}` of `{}` does not name the primary key of `{}` or \
                         one of its unique indexes",
                        foreign.name,
                        collection.qualified_name(),
                        foreign.parent_display()
                    ));
                }
            }
        }
        Ok(())
    }

    /// The collection that `name` names, resolving an unqualified name in the
    /// default schema.
    pub fn collection(&self, name: &Name) -> Option<&Arc<CollectionSchema>> {
        match name.schema_name() {
            Some(schema) => self.collection_in(schema, &name.value),
            None => self.collection_named(&name.value),
        }
    }

    /// The collection called `name` in the default schema.
    pub fn collection_str(&self, name: &str) -> Option<&Arc<CollectionSchema>> {
        self.collection_named(name)
    }

    /// The collection called `name` of `schema`.
    pub fn collection_in(&self, schema: &str, name: &str) -> Option<&Arc<CollectionSchema>> {
        self.by_name.get(schema)?.get(name)
    }

    /// The collection called `name` of the default schema.
    pub fn collection_named(&self, name: &str) -> Option<&Arc<CollectionSchema>> {
        self.collection_in(DEFAULT_SCHEMA, name)
    }

    /// Every collection, in no particular order.
    pub fn collections(&self) -> impl Iterator<Item = &Arc<CollectionSchema>> {
        self.by_name
            .values()
            .flat_map(|collections| collections.values())
    }

    /// Every collection of `schema`.
    pub fn collections_in<'a>(
        &'a self,
        schema: &'a str,
    ) -> impl Iterator<Item = &'a Arc<CollectionSchema>> + 'a {
        self.by_name
            .get(schema)
            .into_iter()
            .flat_map(|collections| collections.values())
    }

    /// Every schema of the database, in name order.
    /// The views, for a caller that lists what a schema holds.
    pub fn views(&self) -> impl Iterator<Item = &ViewSchema> {
        self.security.views.values()
    }

    pub fn schemas(&self) -> impl Iterator<Item = &str> {
        self.schemas.iter().map(String::as_str)
    }

    /// Whether the database holds a schema called `name`.
    pub fn schema_exists(&self, name: &str) -> bool {
        self.schemas.contains(name)
    }

    /// Every catalog entry as a full image, for point-in-time catalog
    /// restoration. Sequence counters are deliberately absent: they are not
    /// part of the schema and keeping them ahead is safer than reusing an
    /// identifier after a restore.
    pub(crate) fn snapshot_entries(&self) -> SpydResult<Vec<BatchOperation>> {
        let mut operations = vec![self.header_entry()?, self.security_entry()?];
        let mut collections: Vec<&Arc<CollectionSchema>> = self.collections().collect();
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
    ) -> SpydResult<()> {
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
        collection: &'a CollectionSchema,
    ) -> impl Iterator<Item = &'a PolicySchema> + 'a {
        self.security.policies.values().filter(move |policy| {
            policy.collection == collection.name && policy.collection_schema == collection.schema
        })
    }

    /// The rule policies that apply to every collection, in name order.
    pub fn rule_policies(&self) -> impl Iterator<Item = &RulePolicySchema> {
        self.security.rule_policies.values()
    }

    /// Refuse to drop a field that a row policy still masks.
    ///
    /// A policy that names a field which is gone cannot be compiled, and the
    /// failure would follow every statement of the collection. The drop is
    /// therefore refused while the mask exists, rather than accepted and
    /// broken afterwards.
    pub fn check_field_not_masked(
        &self,
        collection: &CollectionSchema,
        field: &str,
        source: &str,
        span: Span,
    ) -> SpydResult<()> {
        for policy in self.policies_for(collection) {
            if policy.masks.iter().any(|mask| mask.field == field) {
                return Err(semantic_error(
                    source,
                    span,
                    format!(
                        "the policy `{}` masks `{}`; drop the policy first",
                        policy.name, field
                    ),
                ));
            }
        }
        Ok(())
    }

    /// The foreign keys that name the collection called `parent`, with the
    /// collection that holds each of them.
    pub fn referencing<'a>(
        &'a self,
        parent: &'a CollectionSchema,
    ) -> impl Iterator<Item = (&'a Arc<CollectionSchema>, &'a ForeignKeySchema)> + 'a {
        self.collections().flat_map(move |child| {
            let named: Vec<&ForeignKeySchema> = child
                .foreign_keys
                .iter()
                .filter(|foreign| {
                    foreign.parent == parent.name && foreign.parent_schema == parent.schema
                })
                .collect();
            named.into_iter().map(move |foreign| (child, foreign))
        })
    }

    /// Refuse to drop or empty a collection that a foreign key names: the
    /// rows that the constraint promises exist would be gone with it.
    pub fn check_not_referenced(
        &self,
        collection: &CollectionSchema,
        action: &str,
        source: &str,
        span: Span,
    ) -> SpydResult<()> {
        if let Some((child, foreign)) = self.referencing(collection).next() {
            return Err(semantic_error(
                source,
                span,
                format!(
                    "the foreign key `{}` of `{}` names `{}`; drop that constraint before you \
                     {action} it",
                    foreign.name,
                    child.qualified_name(),
                    collection.qualified_name()
                ),
            ));
        }
        Ok(())
    }

    /// Refuse to drop a field of a collection that a foreign key of another
    /// collection holds the values of.
    pub fn check_field_not_referenced(
        &self,
        collection: &CollectionSchema,
        field: u16,
        source: &str,
        span: Span,
    ) -> SpydResult<()> {
        for (child, foreign) in self.referencing(collection) {
            if foreign.parent_fields.contains(&field) {
                return Err(semantic_error(
                    source,
                    span,
                    format!(
                        "the foreign key `{}` of `{}` holds the values of that field; drop the \
                         constraint first",
                        foreign.name,
                        child.qualified_name()
                    ),
                ));
            }
        }
        Ok(())
    }

    /// Refuse to drop an index whose fields a foreign key of another
    /// collection names: the constraint would no longer have a key to look
    /// the parent up by.
    pub fn check_index_not_referenced(
        &self,
        collection: &CollectionSchema,
        index: &IndexSchema,
        source: &str,
        span: Span,
    ) -> SpydResult<()> {
        for (child, foreign) in self.referencing(collection) {
            if same_fields(&foreign.parent_fields, &index.fields) {
                return Err(semantic_error(
                    source,
                    span,
                    format!(
                        "the foreign key `{}` of `{}` names that index; drop the constraint first",
                        foreign.name,
                        child.qualified_name()
                    ),
                ));
            }
        }
        Ok(())
    }

    fn security_entry(&self) -> SpydResult<BatchOperation> {
        put_entry(security_key(), &self.security, "the security catalog")
    }

    /// The roles and policies of this catalog, for another node to install.
    pub fn security_snapshot(&self) -> SecuritySnapshot {
        SecuritySnapshot {
            version: self.security.security_version,
            updated_us: self.security.security_updated_us,
            roles: self.security.roles.clone(),
            policies: self.security.policies.clone(),
            rule_policies: self.security.rule_policies.clone(),
        }
    }

    /// Install `snapshot` if it is newer than this catalog's security, by
    /// version, then time, then content hash (so every node picks the same
    /// winner between two concurrent changes). `None` means it is not newer.
    pub(crate) fn install_security_snapshot(
        &self,
        snapshot: &SecuritySnapshot,
    ) -> SpydResult<Option<CatalogChange>> {
        let local = self.security_snapshot();
        if snapshot.order_key() <= local.order_key() {
            return Ok(None);
        }
        let mut catalog = self.clone();
        catalog.security.roles = snapshot.roles.clone();
        catalog.security.policies = snapshot.policies.clone();
        catalog.security.rule_policies = snapshot.rule_policies.clone();
        catalog.security.security_version = snapshot.version;
        catalog.security.security_updated_us = snapshot.updated_us;
        let operations = vec![catalog.security_entry()?, catalog.header_entry()?];
        Ok(Some(CatalogChange {
            catalog,
            operations,
        }))
    }

    /// Replace the roles of this catalog, keeping every other object.
    pub(crate) fn replace_roles(
        &self,
        roles: BTreeMap<String, RoleSchema>,
    ) -> SpydResult<CatalogChange> {
        let mut catalog = self.clone();
        catalog.security.roles = roles;
        catalog.security.touch();
        Ok(CatalogChange {
            catalog: catalog.clone(),
            operations: vec![catalog.security_entry()?, catalog.header_entry()?],
        })
    }

    /// A collection whose name differs from `name` only in case, which would
    /// be too easy to confuse with it.
    fn confusable(&self, schema: &str, name: &str) -> Option<&str> {
        self.by_name.get(schema)?.keys().find_map(|existing| {
            (existing.eq_ignore_ascii_case(name) && existing.as_str() != name)
                .then_some(existing.as_str())
        })
    }

    fn allocate_collection_id(&mut self, source: &str, span: Span) -> SpydResult<u32> {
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

    fn header_entry(&self) -> SpydResult<BatchOperation> {
        put_entry(
            header_key(),
            &CatalogHeader {
                next_collection_id: self.next_collection_id,
                schemas: self.schemas.iter().cloned().collect(),
                types: self.types.values().cloned().collect(),
                pending_reclaim: self.pending_reclaim,
                retired_builds: self.retired_builds.clone(),
            },
            "the catalog",
        )
    }

    /// The builds whose rows wait to be retired.
    pub fn retired_builds(&self) -> &[RetiredBuild] {
        &self.retired_builds
    }

    /// Record builds whose rows must be retired, so that a crash between the
    /// change that removed them from a view and the retire itself is finished
    /// by the next open.
    pub fn record_retired_builds(
        &self,
        builds: &[(Option<u64>, u32)],
    ) -> SpydResult<Option<CatalogChange>> {
        let mut catalog = self.clone();
        let mut added = false;
        for &(tenant, storage) in builds {
            let entry = RetiredBuild { tenant, storage };
            if !catalog.retired_builds.contains(&entry) {
                catalog.retired_builds.push(entry);
                added = true;
            }
        }
        if !added {
            return Ok(None);
        }
        let operations = vec![catalog.header_entry()?];
        Ok(Some(CatalogChange {
            catalog,
            operations,
        }))
    }

    /// Forget the retired builds whose rows are gone.
    pub fn clear_retired_builds(
        &self,
        done: &[(Option<u64>, u32)],
    ) -> SpydResult<Option<CatalogChange>> {
        let mut catalog = self.clone();
        let before = catalog.retired_builds.len();
        catalog.retired_builds.retain(|retired| {
            !done
                .iter()
                .any(|&(tenant, storage)| retired.tenant == tenant && retired.storage == storage)
        });
        if catalog.retired_builds.len() == before {
            return Ok(None);
        }
        let operations = vec![catalog.header_entry()?];
        Ok(Some(CatalogChange {
            catalog,
            operations,
        }))
    }

    /// The schema that `name` resolves in, checked against the schemas that
    /// the database holds.
    fn schema_of(&self, name: &Name, source: &str) -> SpydResult<String> {
        let schema = name.schema_name().unwrap_or(DEFAULT_SCHEMA);
        if !self.schemas.contains(schema) {
            let span = name
                .schema
                .as_deref()
                .map_or(name.span, |schema| schema.span);
            return Err(semantic_error(
                source,
                span,
                format!(
                    "there is no schema `{schema}`; create it with `create schema {schema}`, or \
                     write an unqualified name to use the default schema `{DEFAULT_SCHEMA}`"
                ),
            ));
        }
        Ok(schema.to_owned())
    }

    /// Create a schema; `None` means that it exists and the statement said
    /// `if not exists`.
    pub fn create_schema(
        &self,
        name: &Name,
        if_not_exists: bool,
        source: &str,
    ) -> SpydResult<Option<CatalogChange>> {
        if let Err(why) = valid_schema_name(&name.value) {
            return Err(semantic_error(source, name.span, why));
        }
        if self.schemas.contains(&name.value) {
            if if_not_exists {
                return Ok(None);
            }
            return Err(semantic_error(
                source,
                name.span,
                format!("the schema `{}` exists already", name.value),
            ));
        }
        if self.schemas.len() >= MAX_SCHEMAS {
            return Err(semantic_error(
                source,
                name.span,
                format!("a database may hold at most {MAX_SCHEMAS} schemas"),
            ));
        }
        if let Some(existing) = self
            .schemas
            .iter()
            .find(|schema| schema.eq_ignore_ascii_case(&name.value) && **schema != name.value)
        {
            return Err(semantic_error(
                source,
                name.span,
                format!(
                    "the schema `{existing}` exists, and `{}` differs from it only in case",
                    name.value
                ),
            ));
        }
        let mut catalog = self.clone();
        catalog.schemas.insert(name.value.clone());
        Ok(Some(CatalogChange {
            catalog: catalog.clone(),
            operations: vec![catalog.header_entry()?],
        }))
    }

    /// Drop the schema called `name`.
    ///
    /// A schema that holds a collection, a view, a function, a procedure, a
    /// trigger, a sequence, or a policy is refused unless the statement says
    /// `cascade`, which drops them with it. The default schema cannot be
    /// dropped, and a collection that a foreign key of a collection outside
    /// the schema names is refused even with `cascade`: the constraint that
    /// names it is not part of the schema.
    pub fn drop_schema(
        &self,
        name: &Name,
        if_exists: bool,
        cascade: bool,
        source: &str,
    ) -> SpydResult<Option<CatalogChange>> {
        if !self.schemas.contains(&name.value) {
            if if_exists {
                return Ok(None);
            }
            return Err(semantic_error(
                source,
                name.span,
                format!("there is no schema `{}`", name.value),
            ));
        }
        if name.value == DEFAULT_SCHEMA {
            return Err(semantic_error(
                source,
                name.span,
                format!(
                    "the schema `{DEFAULT_SCHEMA}` is the schema that an unqualified name \
                     resolves in, and it cannot be dropped"
                ),
            ));
        }
        let schema = name.value.clone();
        let collections: Vec<Arc<CollectionSchema>> =
            self.collections_in(&schema).cloned().collect();
        let types: Vec<String> = self
            .types
            .keys()
            .filter(|key| split_object_key(key).0 == schema)
            .cloned()
            .collect();
        let views: Vec<String> = self
            .security
            .views
            .iter()
            .filter(|(_, view)| view.schema == schema)
            .map(|(key, _)| key.clone())
            .collect();
        let functions: Vec<String> = self
            .security
            .functions
            .iter()
            .filter(|(_, function)| function.schema == schema)
            .map(|(key, _)| key.clone())
            .collect();
        let aggregates: Vec<String> = self
            .security
            .aggregates
            .iter()
            .filter(|(_, aggregate)| aggregate.schema == schema)
            .map(|(key, _)| key.clone())
            .collect();
        let procedures: Vec<String> = self
            .security
            .procedures
            .iter()
            .filter(|(_, procedure)| procedure.schema == schema)
            .map(|(key, _)| key.clone())
            .collect();
        let triggers: Vec<String> = self
            .security
            .triggers
            .iter()
            .filter(|(_, trigger)| trigger.schema == schema || trigger.collection_schema == schema)
            .map(|(key, _)| key.clone())
            .collect();
        let sequences: Vec<String> = self
            .security
            .sequences
            .keys()
            .filter(|key| split_object_key(key).0 == schema)
            .cloned()
            .collect();
        let policies: Vec<String> = self
            .security
            .policies
            .iter()
            .filter(|(_, policy)| policy.collection_schema == schema)
            .map(|(key, _)| key.clone())
            .collect();
        if !cascade {
            let mut held: Vec<String> = Vec::new();
            held.extend(
                collections
                    .iter()
                    .map(|collection| format!("the collection `{}`", collection.qualified_name())),
            );
            held.extend(types.iter().map(|key| {
                format!(
                    "the type `{}`",
                    display_name(&schema, split_object_key(key).1)
                )
            }));
            held.extend(views.iter().map(|key| {
                format!(
                    "the view `{}`",
                    display_name(&schema, split_object_key(key).1)
                )
            }));
            held.extend(functions.iter().map(|key| {
                let sig = self.security.functions.get(key).map_or_else(
                    || display_name(&schema, split_object_key(key).1),
                    FunctionSchema::signature_display,
                );
                format!("the function `{sig}`")
            }));
            held.extend(aggregates.iter().map(|key| {
                format!(
                    "the aggregate `{}`",
                    display_name(&schema, split_object_key(key).1)
                )
            }));
            held.extend(procedures.iter().map(|key| {
                format!(
                    "the procedure `{}`",
                    display_name(&schema, split_object_key(key).1)
                )
            }));
            held.extend(triggers.iter().map(|key| {
                format!(
                    "the trigger `{}`",
                    display_name(&schema, split_object_key(key).1)
                )
            }));
            held.extend(sequences.iter().map(|key| {
                format!(
                    "the sequence `{}`",
                    display_name(&schema, split_object_key(key).1)
                )
            }));
            held.extend(
                policies
                    .iter()
                    .map(|name| format!("the policy `{}`", split_object_key(name).1)),
            );
            if !held.is_empty() {
                return Err(semantic_error(
                    source,
                    name.span,
                    format!(
                        "the schema `{schema}` holds {}; drop {} first, or write `drop schema \
                         {schema} cascade` to drop the schema and everything in it",
                        held.join(", "),
                        if held.len() == 1 { "it" } else { "them" },
                    ),
                ));
            }
        }
        let mut catalog = self.clone();
        let mut operations = Vec::new();
        for collection in &collections {
            catalog.check_not_referenced(collection, "drop", source, name.span)?;
        }
        for collection in &collections {
            operations.extend(collection.removals());
            catalog.remove_collection(&collection.schema, &collection.name);
            catalog.pending_reclaim = true;
        }
        for key in &types {
            catalog.types.remove(key);
        }
        for key in &views {
            catalog.security.views.remove(key);
        }
        for key in &functions {
            catalog.security.functions.remove(key);
        }
        for key in &aggregates {
            catalog.security.aggregates.remove(key);
        }
        for key in &procedures {
            catalog.security.procedures.remove(key);
        }
        for key in &triggers {
            catalog.security.triggers.remove(key);
        }
        for key in &sequences {
            catalog.security.sequences.remove(key);
        }
        for key in &policies {
            catalog.security.policies.remove(key);
        }
        catalog.schemas.remove(&schema);
        if !views.is_empty()
            || !functions.is_empty()
            || !aggregates.is_empty()
            || !procedures.is_empty()
            || !triggers.is_empty()
            || !sequences.is_empty()
            || !policies.is_empty()
            || !types.is_empty()
        {
            operations.push(catalog.security_entry()?);
        }
        operations.push(catalog.header_entry()?);
        Ok(Some(CatalogChange {
            catalog,
            operations,
        }))
    }

    /// The view that `name` names.
    pub fn view(&self, name: &Name) -> Option<&ViewSchema> {
        match name.schema_name() {
            Some(schema) => self.view_in(schema, &name.value),
            None => self.view_in(DEFAULT_SCHEMA, &name.value),
        }
    }

    /// The external table called `name`, searching the session's path.
    ///
    /// The search is the same one a collection uses, so an unqualified name
    /// finds an external table in `public` before one in another schema.
    /// Every external table and archive, in key order.
    pub fn external_tables(&self) -> impl Iterator<Item = &ExternalTableSchema> {
        self.security.external_tables.values()
    }

    pub fn external_table(&self, name: &Name, path: &[String]) -> Option<&ExternalTableSchema> {
        if let Some(schema) = name.schema_name() {
            return self.external_table_in(schema, &name.value);
        }
        for schema in path {
            if let Some(table) = self.external_table_in(schema, &name.value) {
                return Some(table);
            }
        }
        self.external_table_in(DEFAULT_SCHEMA, &name.value)
    }

    /// The external table called `name` of `schema`.
    pub fn external_table_in(&self, schema: &str, name: &str) -> Option<&ExternalTableSchema> {
        self.security.external_tables.get(&object_key(schema, name))
    }

    /// The view called `name` of `schema`.
    pub fn view_in(&self, schema: &str, name: &str) -> Option<&ViewSchema> {
        self.security.views.get(&object_key(schema, name))
    }

    /// Whether any function (possibly overloaded) exists with `name` in `schema`.
    pub fn has_function_named(&self, schema: &str, name: &str) -> bool {
        self.security
            .functions
            .values()
            .any(|function| function.schema == schema && function.name == name)
    }

    /// All overloads in the schema named by `name`.
    pub fn functions_named(&self, name: &Name) -> Vec<&FunctionSchema> {
        let schema = name.schema_name().unwrap_or(DEFAULT_SCHEMA);
        self.security
            .functions
            .values()
            .filter(|function| function.schema == schema && function.name == name.value)
            .collect()
    }

    /// The zero-argument (or sole unambiguous) function that `name` names.
    pub fn function(&self, name: &Name) -> Option<&FunctionSchema> {
        match name.schema_name() {
            Some(schema) => self.function_in(schema, &name.value),
            None => self.function_in(DEFAULT_SCHEMA, &name.value),
        }
    }

    /// The zero-argument (or sole unambiguous) function called `name` of `schema`.
    pub fn function_in(&self, schema: &str, name: &str) -> Option<&FunctionSchema> {
        if let Some(exact_zero) = self.security.functions.get(&object_key(schema, name)) {
            return Some(exact_zero);
        }
        let mut matches = self
            .security
            .functions
            .values()
            .filter(|function| function.schema == schema && function.name == name);
        let first = matches.next()?;
        if matches.next().is_some() {
            None
        } else {
            Some(first)
        }
    }

    /// Resolve a potentially overloaded function call by argument types:
    /// exact matches score 0, safe minimal widening wins, ties report ambiguity.
    ///
    /// Returns `Ok(None)` when no overload with `name` exists in the target
    /// schema so callers can emit `"there is no function"` hints.
    pub fn resolve_function(
        &self,
        name: &Name,
        arg_types: &[Option<DataType>],
        source: &str,
        span: Span,
    ) -> SpydResult<Option<&FunctionSchema>> {
        let candidates = self.functions_named(name);
        if candidates.is_empty() {
            return Ok(None);
        }
        let mut ranked: Vec<(u32, &FunctionSchema)> = Vec::new();
        for func in &candidates {
            if func.parameters.len() != arg_types.len() {
                continue;
            }
            let mut cost = 0u32;
            let mut compatible = true;
            for (arg_opt, param) in arg_types.iter().zip(&func.parameters) {
                match arg_opt {
                    None => cost += 1,
                    Some(arg_dt) => match widening_cost(arg_dt, &param.data_type) {
                        Some(step) => cost += step,
                        None => {
                            compatible = false;
                            break;
                        }
                    },
                }
            }
            if compatible {
                ranked.push((cost, func));
            }
        }
        if ranked.is_empty() {
            let sigs: Vec<String> = candidates.iter().map(|f| f.signature_display()).collect();
            return Err(semantic_error(
                source,
                span,
                format!(
                    "no overload of `{}` matches those arguments; candidates: {}",
                    name.display(),
                    sigs.join(", ")
                ),
            ));
        }
        let min_cost = ranked.iter().map(|(c, _)| *c).min().unwrap_or(0);
        let best: Vec<&FunctionSchema> = ranked
            .into_iter()
            .filter(|(c, _)| *c == min_cost)
            .map(|(_, f)| f)
            .collect();
        if best.len() > 1 {
            let tied: Vec<String> = best.iter().map(|f| f.signature_display()).collect();
            return Err(semantic_error(
                source,
                span,
                format!(
                    "ambiguous call to overloaded function `{}`; matches: {}",
                    name.display(),
                    tied.join(", ")
                ),
            ));
        }
        Ok(Some(best[0]))
    }

    /// The user-defined aggregate that `name` names.
    pub fn aggregate(&self, name: &Name) -> Option<&AggregateSchema> {
        match name.schema_name() {
            Some(schema) => self.aggregate_in(schema, &name.value),
            None => self.aggregate_in(DEFAULT_SCHEMA, &name.value),
        }
    }

    /// The user-defined aggregate called `name` of `schema`.
    pub fn aggregate_in(&self, schema: &str, name: &str) -> Option<&AggregateSchema> {
        self.security.aggregates.get(&object_key(schema, name))
    }

    /// Whether any user-defined aggregate carries `name` (case-insensitive, for SQL translation).
    pub fn has_aggregate_name(&self, name: &str) -> bool {
        let plain = name.rsplit('.').next().unwrap_or(name);
        self.security
            .aggregates
            .values()
            .any(|agg| agg.name.eq_ignore_ascii_case(plain))
    }

    /// The procedure that `name` names.
    pub fn procedure(&self, name: &Name) -> Option<&ProcedureSchema> {
        match name.schema_name() {
            Some(schema) => self.procedure_in(schema, &name.value),
            None => self.procedure_in(DEFAULT_SCHEMA, &name.value),
        }
    }

    /// The procedure called `name` of `schema`.
    pub fn procedure_in(&self, schema: &str, name: &str) -> Option<&ProcedureSchema> {
        self.security.procedures.get(&object_key(schema, name))
    }

    /// The trigger that `name` names.
    pub fn trigger(&self, name: &Name) -> Option<&TriggerSchema> {
        match name.schema_name() {
            Some(schema) => self.trigger_in(schema, &name.value),
            None => self.trigger_in(DEFAULT_SCHEMA, &name.value),
        }
    }

    /// The trigger called `name` of `schema`.
    pub fn trigger_in(&self, schema: &str, name: &str) -> Option<&TriggerSchema> {
        self.security.triggers.get(&object_key(schema, name))
    }

    /// The triggers that fire for `event` on `collection` in `tenant`'s
    /// namespace, in name order.
    pub fn triggers_for(
        &self,
        collection: &CollectionSchema,
        event: TriggerEvent,
        timing: TriggerTiming,
        tenant: Option<u64>,
    ) -> Vec<TriggerSchema> {
        self.security
            .triggers
            .values()
            .filter(|trigger| {
                trigger.event == event
                    && trigger.timing == timing
                    && trigger.collection_schema == collection.schema
                    && trigger.collection == collection.name
                    && trigger.tenant == tenant
            })
            .cloned()
            .collect()
    }

    /// The sequence that `name` names, and the value that it holds next.
    pub fn sequence(&self, name: &Name) -> Option<u64> {
        let schema = name.schema_name().unwrap_or(DEFAULT_SCHEMA);
        self.security
            .sequences
            .get(&object_key(schema, &name.value))
            .copied()
    }

    /// The named composite type that `name` resolves to.
    pub fn composite_type(&self, name: &Name) -> Option<&CompositeTypeSchema> {
        let schema = name.schema_name().unwrap_or(DEFAULT_SCHEMA);
        self.composite_type_in(schema, &name.value)
    }

    /// The named composite type of one schema.
    pub fn composite_type_in(&self, schema: &str, name: &str) -> Option<&CompositeTypeSchema> {
        self.types.get(&object_key(schema, name))
    }

    /// Every named composite type, in schema and name order.
    pub fn composite_types(&self) -> impl Iterator<Item = &CompositeTypeSchema> {
        self.types.values()
    }

    /// Create a named composite type.
    pub fn create_composite_type(
        &self,
        name: &Name,
        fields: &[TypeFieldDefinition],
        source: &str,
    ) -> SpydResult<CatalogChange> {
        let schema = self.schema_of(name, source)?;
        let key = object_key(&schema, &name.value);
        if self.types.contains_key(&key) {
            return Err(semantic_error(
                source,
                name.span,
                format!("the type `{}` exists already", name.display()),
            ));
        }
        let builtin = TypeName {
            name: name.clone(),
            arguments: Vec::new(),
            array_depth: 0,
            fields: Vec::new(),
            span: name.span,
        };
        if resolve_scalar_type(&builtin, source).is_ok()
            || matches!(
                name.value.to_ascii_lowercase().as_str(),
                "row" | "enum" | "array"
            )
        {
            return Err(semantic_error(
                source,
                name.span,
                format!("`{}` is a built-in type name", name.value),
            ));
        }
        if fields.is_empty() {
            return Err(semantic_error(
                source,
                name.span,
                "a composite type needs at least one field",
            ));
        }
        let fields = resolve_composite_fields(self, fields, source)?;
        let composite = CompositeTypeSchema {
            schema: schema.clone(),
            name: name.value.clone(),
            fields,
        };
        let mut catalog = self.clone();
        catalog.types.insert(key, composite);
        Ok(CatalogChange {
            catalog: catalog.clone(),
            operations: vec![catalog.header_entry()?],
        })
    }

    /// Drop a named composite type that no column or other type uses.
    pub fn drop_composite_type(
        &self,
        name: &Name,
        if_exists: bool,
        source: &str,
    ) -> SpydResult<Option<CatalogChange>> {
        let schema = self.schema_of(name, source)?;
        let key = object_key(&schema, &name.value);
        let Some(composite) = self.types.get(&key).cloned() else {
            if if_exists {
                return Ok(None);
            }
            return Err(semantic_error(
                source,
                name.span,
                format!("there is no type `{}`", name.display()),
            ));
        };
        let target = composite.qualified_name();
        if let Some(user) = self.composite_type_user(&target, &key) {
            return Err(semantic_error(
                source,
                name.span,
                format!("the type `{target}` is used by {user}; drop it first"),
            ));
        }
        let mut catalog = self.clone();
        catalog.types.remove(&key);
        Ok(Some(CatalogChange {
            catalog: catalog.clone(),
            operations: vec![catalog.header_entry()?],
        }))
    }

    /// The first collection, type, procedure, or stored view that names the
    /// composite type `target`, excluding the type itself.
    fn composite_type_user(&self, target: &str, own_key: &str) -> Option<String> {
        for collection in self.collections() {
            if collection
                .fields
                .iter()
                .any(|field| type_uses_composite(&field.data_type, target))
            {
                return Some(format!("the collection `{}`", collection.qualified_name()));
            }
        }
        for (key, composite) in &self.types {
            if key == own_key {
                continue;
            }
            if composite
                .fields
                .iter()
                .any(|field| type_uses_composite(&field.data_type, target))
            {
                return Some(format!("the type `{}`", composite.qualified_name()));
            }
        }
        for procedure in self.security.procedures.values() {
            let used = procedure
                .parameters
                .iter()
                .any(|parameter| type_uses_composite(&parameter.data_type, target))
                || procedure
                    .columns
                    .iter()
                    .any(|column| type_uses_composite(&column.data_type, target));
            if used {
                return Some(format!(
                    "the procedure `{}`",
                    display_name(&procedure.schema, &procedure.name)
                ));
            }
        }
        for view in self.security.views.values() {
            let used = view.storage.as_ref().is_some_and(|storage| {
                storage
                    .columns
                    .iter()
                    .any(|column| type_uses_composite(&column.data_type, target))
            });
            if used {
                return Some(format!(
                    "the view `{}`",
                    display_name(&view.schema, &view.name)
                ));
            }
        }
        None
    }

    /// Create a sequence whose next value is one.
    pub fn create_sequence(&self, name: &Name, source: &str) -> SpydResult<CatalogChange> {
        let schema = self.schema_of(name, source)?;
        let key = object_key(&schema, &name.value);
        if self.security.sequences.contains_key(&key) || self.security.procedures.contains_key(&key)
        {
            return Err(semantic_error(
                source,
                name.span,
                format!("the sequence `{}` exists already", name.display()),
            ));
        }
        let mut catalog = self.clone();
        catalog.security.sequences.insert(key, 1);
        Ok(CatalogChange {
            catalog: catalog.clone(),
            operations: vec![catalog.security_entry()?],
        })
    }

    /// Set the current value of an existing sequence.
    ///
    /// The value is the one that the next `nextval` returns. A dump stores it
    /// so that restoring a sequence continues the original numbering instead of
    /// starting again at one.
    pub fn set_sequence_value(
        &self,
        schema: &str,
        name: &str,
        value: u64,
    ) -> SpydResult<CatalogChange> {
        let key = object_key(schema, name);
        if !self.security.sequences.contains_key(&key) {
            return Err(SpydError::InvalidArgument(format!(
                "there is no sequence `{}`",
                display_name(schema, name)
            )));
        }
        let mut catalog = self.clone();
        catalog.security.sequences.insert(key, value);
        Ok(CatalogChange {
            catalog: catalog.clone(),
            operations: vec![catalog.security_entry()?],
        })
    }

    /// Drop a sequence.
    pub fn drop_sequence(
        &self,
        name: &Name,
        if_exists: bool,
        source: &str,
    ) -> SpydResult<Option<CatalogChange>> {
        let schema = self.schema_of(name, source)?;
        let key = object_key(&schema, &name.value);
        if !self.security.sequences.contains_key(&key) {
            if if_exists {
                return Ok(None);
            }
            return Err(semantic_error(
                source,
                name.span,
                format!("there is no sequence `{}`", name.display()),
            ));
        }
        let mut catalog = self.clone();
        catalog.security.sequences.remove(&key);
        Ok(Some(CatalogChange {
            catalog: catalog.clone(),
            operations: vec![catalog.security_entry()?],
        }))
    }

    /// Allocate the next sequence value atomically in the catalog.
    pub fn next_sequence(&self, name: &Name, source: &str) -> SpydResult<(CatalogChange, u64)> {
        let schema = self.schema_of(name, source)?;
        let key = object_key(&schema, &name.value);
        let value = *self.security.sequences.get(&key).ok_or_else(|| {
            semantic_error(
                source,
                name.span,
                format!("there is no sequence `{}`", name.display()),
            )
        })?;
        let next = value.checked_add(1).ok_or_else(|| {
            semantic_error(
                source,
                name.span,
                format!("the sequence `{}` is exhausted", name.display()),
            )
        })?;
        let mut catalog = self.clone();
        catalog.security.sequences.insert(key, next);
        Ok((
            CatalogChange {
                catalog: catalog.clone(),
                operations: vec![catalog.security_entry()?],
            },
            value,
        ))
    }

    /// Create a legacy 0-argument scalar expression function.
    pub fn create_function(
        &self,
        name: &Name,
        source_text: &str,
        source: &str,
    ) -> SpydResult<CatalogChange> {
        self.create_function_full(
            name,
            Vec::new(),
            None,
            FunctionReturnKind::Scalar,
            FunctionLanguage::Spydql,
            source_text,
            None,
            None,
            false,
            source,
        )
    }

    /// Create (or replace) a typed scalar, procedural, table-valued, or WASM function.
    #[allow(clippy::too_many_arguments)]
    pub fn create_function_full(
        &self,
        name: &Name,
        parameters: Vec<ProcedureParameter>,
        return_type: Option<DataType>,
        return_kind: FunctionReturnKind,
        language: FunctionLanguage,
        source_text: &str,
        wasm_bytes: Option<Vec<u8>>,
        wasm_export: Option<String>,
        or_replace: bool,
        source: &str,
    ) -> SpydResult<CatalogChange> {
        let schema = self.schema_of(name, source)?;
        let obj_key = object_key(&schema, &name.value);
        if self.collection_in(&schema, &name.value).is_some()
            || self.security.views.contains_key(&obj_key)
            || self.security.procedures.contains_key(&obj_key)
            || self.security.sequences.contains_key(&obj_key)
            || self.security.aggregates.contains_key(&obj_key)
        {
            return Err(semantic_error(
                source,
                name.span,
                format!("the function `{}` exists already", name.display()),
            ));
        }
        for (position, parameter) in parameters.iter().enumerate() {
            if parameter.name.is_empty() {
                return Err(semantic_error(
                    source,
                    name.span,
                    "a function parameter has no name",
                ));
            }
            if parameter.mode != ParameterMode::In {
                return Err(semantic_error(
                    source,
                    name.span,
                    format!(
                        "function parameter `{}` cannot use `OUT` or `INOUT`; use `create procedure` for output parameters",
                        parameter.name
                    ),
                ));
            }
            if parameters[..position]
                .iter()
                .any(|earlier| earlier.name == parameter.name)
            {
                return Err(semantic_error(
                    source,
                    name.span,
                    format!("the parameter `{}` appears twice", parameter.name),
                ));
            }
        }
        if let FunctionReturnKind::Table(ref columns) = return_kind {
            check_stored_columns(columns, source, name.span)?;
        }
        let param_types: Vec<DataType> = parameters.iter().map(|p| p.data_type.clone()).collect();
        let sig_key = function_signature_key(&schema, &name.value, &param_types);
        if !or_replace && self.security.functions.contains_key(&sig_key) {
            return Err(semantic_error(
                source,
                name.span,
                format!("the function `{}` exists already", name.display()),
            ));
        }
        let mut catalog = self.clone();
        catalog.security.functions.insert(
            sig_key,
            FunctionSchema {
                schema,
                name: name.value.clone(),
                parameters,
                return_type,
                return_kind,
                language,
                source: source_text.to_owned(),
                wasm_bytes,
                wasm_export,
            },
        );
        Ok(CatalogChange {
            catalog: catalog.clone(),
            operations: vec![catalog.security_entry()?],
        })
    }

    /// Drop a function without an explicit parameter signature (succeeds if unambiguous).
    pub fn drop_function(
        &self,
        name: &Name,
        if_exists: bool,
        source: &str,
    ) -> SpydResult<Option<CatalogChange>> {
        self.drop_function_overload(name, None, if_exists, source)
    }

    /// Drop a function overload by name and optional parameter type list.
    pub fn drop_function_overload(
        &self,
        name: &Name,
        param_types: Option<&[DataType]>,
        if_exists: bool,
        source: &str,
    ) -> SpydResult<Option<CatalogChange>> {
        let schema = self.schema_of(name, source)?;
        let key_to_remove = if let Some(types) = param_types {
            let key = function_signature_key(&schema, &name.value, types);
            if !self.security.functions.contains_key(&key) {
                if if_exists {
                    return Ok(None);
                }
                let tags: Vec<String> = types.iter().map(canonical_type_tag).collect();
                return Err(semantic_error(
                    source,
                    name.span,
                    format!(
                        "there is no function `{}({})`",
                        name.display(),
                        tags.join(", ")
                    ),
                ));
            }
            key
        } else {
            let matches: Vec<(String, String)> = self
                .security
                .functions
                .iter()
                .filter(|(_, f)| f.schema == schema && f.name == name.value)
                .map(|(k, f)| (k.clone(), f.signature_display()))
                .collect();
            if matches.is_empty() {
                if if_exists {
                    return Ok(None);
                }
                return Err(semantic_error(
                    source,
                    name.span,
                    format!("there is no function `{}`", name.display()),
                ));
            }
            if matches.len() > 1 {
                let sigs: Vec<&str> = matches.iter().map(|(_, s)| s.as_str()).collect();
                return Err(semantic_error(
                    source,
                    name.span,
                    format!(
                        "function name `{}` is not unique ({}); specify parameter types to drop one overload",
                        name.display(),
                        sigs.join(", ")
                    ),
                ));
            }
            matches.into_iter().next().expect("checked non-empty").0
        };
        let mut catalog = self.clone();
        catalog.security.functions.remove(&key_to_remove);
        Ok(Some(CatalogChange {
            catalog: catalog.clone(),
            operations: vec![catalog.security_entry()?],
        }))
    }

    /// Create (or replace) a custom user-defined aggregate.
    #[allow(clippy::too_many_arguments)]
    pub fn create_aggregate(
        &self,
        name: &Name,
        input_type: DataType,
        state_type: DataType,
        return_type: DataType,
        init_source: &str,
        step_source: &str,
        combine_source: Option<String>,
        final_source: Option<String>,
        or_replace: bool,
        source: &str,
    ) -> SpydResult<CatalogChange> {
        let schema = self.schema_of(name, source)?;
        let key = object_key(&schema, &name.value);
        let conflict_other = self.collection_in(&schema, &name.value).is_some()
            || self.security.views.contains_key(&key)
            || self.has_function_named(&schema, &name.value)
            || self.security.procedures.contains_key(&key)
            || self.security.sequences.contains_key(&key);
        let conflict_agg = !or_replace && self.security.aggregates.contains_key(&key);
        if conflict_other || conflict_agg {
            return Err(semantic_error(
                source,
                name.span,
                format!("the aggregate `{}` exists already", name.display()),
            ));
        }
        let mut catalog = self.clone();
        catalog.security.aggregates.insert(
            key,
            AggregateSchema {
                schema,
                name: name.value.clone(),
                input_type,
                state_type,
                return_type,
                init_source: init_source.to_owned(),
                step_source: step_source.to_owned(),
                combine_source,
                final_source,
            },
        );
        Ok(CatalogChange {
            catalog: catalog.clone(),
            operations: vec![catalog.security_entry()?],
        })
    }

    /// Drop a custom user-defined aggregate.
    pub fn drop_aggregate(
        &self,
        name: &Name,
        if_exists: bool,
        source: &str,
    ) -> SpydResult<Option<CatalogChange>> {
        let schema = self.schema_of(name, source)?;
        let key = object_key(&schema, &name.value);
        if !self.security.aggregates.contains_key(&key) {
            if if_exists {
                return Ok(None);
            }
            return Err(semantic_error(
                source,
                name.span,
                format!("there is no aggregate `{}`", name.display()),
            ));
        }
        let mut catalog = self.clone();
        catalog.security.aggregates.remove(&key);
        Ok(Some(CatalogChange {
            catalog: catalog.clone(),
            operations: vec![catalog.security_entry()?],
        }))
    }

    /// Create (or replace) a persistent procedure.
    #[allow(clippy::too_many_arguments)]
    pub fn create_procedure(
        &self,
        name: &Name,
        parameters: Vec<ProcedureParameter>,
        source_text: &str,
        columns: Vec<StoredColumn>,
        owner: &str,
        security: ProcedureSecurity,
        definer: Option<ProcedureDefiner>,
        or_replace: bool,
        source: &str,
    ) -> SpydResult<CatalogChange> {
        let schema = self.schema_of(name, source)?;
        if security == ProcedureSecurity::Definer && definer.is_none() {
            return Err(semantic_error(
                source,
                name.span,
                "a definer procedure needs the context of the session that defines it",
            ));
        }
        if security == ProcedureSecurity::Invoker && definer.is_some() {
            return Err(semantic_error(
                source,
                name.span,
                "an invoker procedure cannot carry a definer context",
            ));
        }
        if let Some(definer) = &definer {
            if owner.is_empty() {
                return Err(semantic_error(
                    source,
                    name.span,
                    "a definer procedure needs an owner",
                ));
            }
            if !definer.system && definer.roles.is_empty() {
                return Err(semantic_error(
                    source,
                    name.span,
                    "a definer procedure needs at least one role",
                ));
            }
        }
        let key = object_key(&schema, &name.value);
        let conflict_other = self.collection_in(&schema, &name.value).is_some()
            || self.security.views.contains_key(&key)
            || self.has_function_named(&schema, &name.value)
            || self.security.aggregates.contains_key(&key)
            || self.security.sequences.contains_key(&key);
        let conflict_proc = !or_replace && self.security.procedures.contains_key(&key);
        if conflict_other || conflict_proc {
            return Err(semantic_error(
                source,
                name.span,
                format!("the procedure `{}` exists already", name.display()),
            ));
        }
        for (position, parameter) in parameters.iter().enumerate() {
            if parameter.name.is_empty() {
                return Err(semantic_error(
                    source,
                    name.span,
                    "a procedure parameter has no name",
                ));
            }
            if parameters[..position]
                .iter()
                .any(|earlier| earlier.name == parameter.name)
            {
                return Err(semantic_error(
                    source,
                    name.span,
                    format!("the parameter `{}` appears twice", parameter.name),
                ));
            }
        }
        if !columns.is_empty() {
            check_stored_columns(&columns, source, name.span)?;
        }
        let mut catalog = self.clone();
        catalog.security.procedures.insert(
            key,
            ProcedureSchema {
                schema,
                name: name.value.clone(),
                parameters,
                source: source_text.to_owned(),
                columns,
                owner: owner.to_owned(),
                security,
                definer,
            },
        );
        Ok(CatalogChange {
            catalog: catalog.clone(),
            operations: vec![catalog.security_entry()?],
        })
    }

    /// Drop a procedure. A procedure is a leaf object: no stored definition
    /// can call another one, so there is no dependent to refuse.
    pub fn drop_procedure(
        &self,
        name: &Name,
        if_exists: bool,
        source: &str,
    ) -> SpydResult<Option<CatalogChange>> {
        let schema = self.schema_of(name, source)?;
        let key = object_key(&schema, &name.value);
        if !self.security.procedures.contains_key(&key) {
            if if_exists {
                return Ok(None);
            }
            return Err(semantic_error(
                source,
                name.span,
                format!("there is no procedure `{}`", name.display()),
            ));
        }
        let mut catalog = self.clone();
        catalog.security.procedures.remove(&key);
        Ok(Some(CatalogChange {
            catalog: catalog.clone(),
            operations: vec![catalog.security_entry()?],
        }))
    }

    /// Create a trigger on a collection.
    #[allow(clippy::too_many_arguments)]
    pub fn create_trigger(
        &self,
        name: &Name,
        collection: &Name,
        event: TriggerEvent,
        timing: TriggerTiming,
        level: TriggerLevel,
        source_text: &str,
        owner: &str,
        tenant: Option<u64>,
        source: &str,
    ) -> SpydResult<CatalogChange> {
        let schema = self.schema_of(name, source)?;
        let key = object_key(&schema, &name.value);
        if self.security.triggers.contains_key(&key) {
            return Err(semantic_error(
                source,
                name.span,
                format!("the trigger `{}` exists already", name.display()),
            ));
        }
        let target = self
            .collection(collection)
            .ok_or_else(|| self.missing(collection, source))?;
        let mut catalog = self.clone();
        catalog.security.triggers.insert(
            key,
            TriggerSchema {
                schema,
                name: name.value.clone(),
                collection_schema: target.schema.clone(),
                collection: target.name.clone(),
                event,
                timing,
                source: source_text.to_owned(),
                level,
                owner: owner.to_owned(),
                tenant,
            },
        );
        Ok(CatalogChange {
            catalog: catalog.clone(),
            operations: vec![catalog.security_entry()?],
        })
    }

    /// Drop a trigger. `None` means that it does not exist and the statement
    /// said `if exists`.
    pub fn drop_trigger(
        &self,
        name: &Name,
        if_exists: bool,
        source: &str,
    ) -> SpydResult<Option<CatalogChange>> {
        let schema = self.schema_of(name, source)?;
        let key = object_key(&schema, &name.value);
        if !self.security.triggers.contains_key(&key) {
            if if_exists {
                return Ok(None);
            }
            return Err(semantic_error(
                source,
                name.span,
                format!("there is no trigger `{}`", name.display()),
            ));
        }
        let mut catalog = self.clone();
        catalog.security.triggers.remove(&key);
        Ok(Some(CatalogChange {
            catalog: catalog.clone(),
            operations: vec![catalog.security_entry()?],
        }))
    }

    /// Create a read-only view. The source is canonical SpydQL text.
    pub fn create_view(
        &self,
        name: &Name,
        source_text: &str,
        source: &str,
    ) -> SpydResult<CatalogChange> {
        let schema = self.schema_of(name, source)?;
        let key = object_key(&schema, &name.value);
        if self.collection_in(&schema, &name.value).is_some()
            || self.security.views.contains_key(&key)
            || self.has_function_named(&schema, &name.value)
            || self.security.aggregates.contains_key(&key)
            || self.security.procedures.contains_key(&key)
        {
            return Err(semantic_error(
                source,
                name.span,
                format!("the view `{}` exists already", name.display()),
            ));
        }
        let mut catalog = self.clone();
        catalog.security.views.insert(
            key,
            ViewSchema {
                schema,
                name: name.value.clone(),
                source: source_text.to_owned(),
                materialized: false,
                storage: None,
            },
        );
        Ok(CatalogChange {
            catalog: catalog.clone(),
            operations: vec![catalog.security_entry()?],
        })
    }

    /// Create a named change stream.
    ///
    /// The declaration is checked here: the collection it names must exist and
    /// the kinds must be ones the log records. The cursor starts at the log's
    /// current position, which is what makes a new stream tail the database
    /// rather than replay its history — a consumer that wants the history asks
    /// for it explicitly with `from beginning`.
    pub fn create_change_stream(
        &self,
        definition: &crate::ast::ChangeStreamDefinition,
        source: &str,
        start: u64,
    ) -> SpydResult<CatalogChange> {
        let schema = self.schema_of(&definition.name, source)?;
        let key = object_key(&schema, &definition.name.value);
        if self.security.change_streams.contains_key(&key) {
            return Err(semantic_error(
                source,
                definition.name.span,
                format!(
                    "the change stream `{}` exists already",
                    definition.name.display()
                ),
            ));
        }
        let collection = match &definition.collection {
            Some(name) => {
                let collection = self
                    .collection_in(&schema, &name.value)
                    .or_else(|| self.collection(name))
                    .ok_or_else(|| {
                        semantic_error(
                            source,
                            name.span,
                            format!("the collection `{}` does not exist", name.value),
                        )
                    })?;
                Some(collection.name.clone())
            }
            None => None,
        };
        let stream = ChangeStreamSchema {
            schema: schema.clone(),
            name: definition.name.value.clone(),
            collection,
            kinds: definition.kinds.clone(),
            filter: definition.filter.clone(),
            cursor: start,
            created_micros: crate::now_micros(),
        };
        stream
            .validate()
            .map_err(|why| semantic_error(source, definition.name.span, why))?;
        let mut catalog = self.clone();
        catalog.security.change_streams.insert(key, stream);
        Ok(CatalogChange {
            catalog: catalog.clone(),
            operations: vec![catalog.security_entry()?],
        })
    }

    /// The catalog with a stream's cursor advanced.
    ///
    /// The cursor is catalog state, so a consumer's position is committed with
    /// the same atomic write that records the acknowledgment: a crash either
    /// keeps the old cursor or the new one, never a position between them.
    pub fn ack_change_stream(
        &self,
        name: &Name,
        sequence: u64,
        source: &str,
    ) -> SpydResult<Option<CatalogChange>> {
        let schema = self.schema_of(name, source)?;
        let key = object_key(&schema, &name.value);
        let Some(stream) = self.security.change_streams.get(&key) else {
            return Ok(None);
        };
        if sequence < stream.cursor {
            return Err(semantic_error(
                source,
                name.span,
                format!(
                    "the change stream `{}` has read through {}, and {sequence} is behind it",
                    name.display(),
                    stream.cursor
                ),
            ));
        }
        if sequence == stream.cursor {
            return Ok(None);
        }
        let mut catalog = self.clone();
        let stream = catalog
            .security
            .change_streams
            .get_mut(&key)
            .expect("the stream was just read");
        stream.cursor = sequence;
        Ok(Some(CatalogChange {
            catalog: catalog.clone(),
            operations: vec![catalog.security_entry()?],
        }))
    }

    /// Create a data stream: a collection and its lifecycle.
    pub fn create_data_stream(
        &self,
        definition: &crate::ast::DataStreamDefinition,
        source: &str,
    ) -> SpydResult<Option<CatalogChange>> {
        let schema = self.schema_of(&definition.name, source)?;
        let key = object_key(&schema, &definition.name.value);
        if self.security.data_streams.contains_key(&key) {
            if definition.if_not_exists {
                return Ok(None);
            }
            return Err(semantic_error(
                source,
                definition.name.span,
                format!(
                    "the data stream `{}` exists already",
                    definition.name.display()
                ),
            ));
        }
        let collection = self
            .collection_in(&schema, &definition.collection.value)
            .or_else(|| self.collection(&definition.collection))
            .ok_or_else(|| {
                semantic_error(
                    source,
                    definition.collection.span,
                    format!(
                        "the collection `{}` does not exist",
                        definition.collection.value
                    ),
                )
            })?;
        // The time field must be a timestamp of the collection, checked here so
        // a policy over the wrong column is refused by the statement that wrote
        // it rather than by a tick that silently finds nothing.
        let Some(field) = collection.field(&definition.time_field.value) else {
            return Err(semantic_error(
                source,
                definition.time_field.span,
                format!(
                    "the collection `{}` has no field `{}`",
                    collection.name, definition.time_field.value
                ),
            ));
        };
        if !matches!(
            field.data_type,
            spyd_core::types::datum::DataType::Timestamp
        ) {
            return Err(semantic_error(
                source,
                definition.time_field.span,
                format!(
                    "the field `{}` of `{}` is not a timestamp, so a row's age is not defined",
                    definition.time_field.value, collection.name
                ),
            ));
        }
        let mut stages = Vec::with_capacity(definition.stages.len());
        for stage in &definition.stages {
            let Some(action) = crate::ilm::StageAction::parse(&stage.name.value) else {
                return Err(semantic_error(
                    source,
                    stage.name.span,
                    format!(
                        "`{}` is not a stage; a data stream has `hot`, `warm`, `cold` and \
                         `delete`",
                        stage.name.value
                    ),
                ));
            };
            stages.push(crate::ilm::Stage {
                name: stage.name.value.clone(),
                action,
                after_micros: stage.after.map(|micros| micros as i64),
            });
        }
        let stream = DataStreamSchema {
            schema: schema.clone(),
            name: definition.name.value.clone(),
            collection: collection.name.clone(),
            time_field: definition.time_field.value.clone(),
            stages,
            last_run_micros: 0,
            cursors: BTreeMap::new(),
            created_micros: crate::now_micros(),
        };
        stream
            .policy()
            .validate()
            .map_err(|why| semantic_error(source, definition.name.span, why))?;
        let mut catalog = self.clone();
        catalog.security.data_streams.insert(key, stream);
        Ok(Some(CatalogChange {
            catalog: catalog.clone(),
            operations: vec![catalog.security_entry()?],
        }))
    }

    /// Drop a data stream. The collection and its rows are left alone: the
    /// stream is the policy, not the data.
    pub fn drop_data_stream(
        &self,
        name: &Name,
        if_exists: bool,
        source: &str,
    ) -> SpydResult<Option<CatalogChange>> {
        let schema = self.schema_of(name, source)?;
        let key = object_key(&schema, &name.value);
        if !self.security.data_streams.contains_key(&key) {
            if if_exists {
                return Ok(None);
            }
            return Err(semantic_error(
                source,
                name.span,
                format!("the data stream `{}` does not exist", name.display()),
            ));
        }
        let mut catalog = self.clone();
        catalog.security.data_streams.remove(&key);
        Ok(Some(CatalogChange {
            catalog: catalog.clone(),
            operations: vec![catalog.security_entry()?],
        }))
    }

    /// A data stream by name.
    pub fn data_stream(&self, name: &Name, _path: &[String]) -> Option<&DataStreamSchema> {
        match name.schema_name() {
            Some(schema) => self.data_stream_in(schema, &name.value),
            None => self
                .data_stream_in(DEFAULT_SCHEMA, &name.value)
                .or_else(|| {
                    self.security
                        .data_streams
                        .values()
                        .find(|stream| stream.name.eq_ignore_ascii_case(&name.value))
                }),
        }
    }

    /// A data stream by schema and name.
    pub fn data_stream_in(&self, schema: &str, name: &str) -> Option<&DataStreamSchema> {
        self.security.data_streams.get(&object_key(schema, name))
    }

    /// Every data stream.
    pub fn data_streams(&self) -> impl Iterator<Item = &DataStreamSchema> {
        self.security.data_streams.values()
    }

    /// Record that a data stream's policy ran, so a report says how fresh it is.
    pub fn mark_data_stream_run(
        &self,
        name: &Name,
        at: i64,
        cursors: &BTreeMap<String, crate::MigrationCursor>,
        source: &str,
    ) -> SpydResult<Option<CatalogChange>> {
        let schema = self.schema_of(name, source)?;
        let key = object_key(&schema, &name.value);
        if !self.security.data_streams.contains_key(&key) {
            return Ok(None);
        }
        let mut catalog = self.clone();
        if let Some(stream) = catalog.security.data_streams.get_mut(&key) {
            stream.last_run_micros = at;
            stream.cursors = cursors.clone();
        }
        Ok(Some(CatalogChange {
            catalog: catalog.clone(),
            operations: vec![catalog.security_entry()?],
        }))
    }

    /// Create a stream job.
    pub fn create_stream_job(
        &self,
        job: crate::streamjob::StreamJobSchema,
        source: &str,
        span: crate::token::Span,
    ) -> SpydResult<Option<CatalogChange>> {
        let name = crate::ast::Name::new(job.name.clone(), span);
        let schema = self.schema_of(&name, source)?;
        let key = object_key(&schema, &job.name);
        if self.security.stream_jobs.contains_key(&key) {
            return Ok(None);
        }
        let mut job = job;
        job.schema = schema;
        job.validate()
            .map_err(|why| semantic_error(source, span, why))?;
        // The stream it reads must exist, so a job over a stream that was never
        // declared is refused by the declaration.
        let stream_name = crate::ast::Name::new(job.stream.clone(), span);
        if self.change_stream(&stream_name, &[]).is_none() {
            return Err(semantic_error(
                source,
                span,
                format!(
                    "the stream job `{}` reads `{}`, which is not a change stream",
                    job.name, job.stream
                ),
            ));
        }
        let Some(sink) = self.collection_str(&job.sink) else {
            return Err(semantic_error(
                source,
                span,
                format!(
                    "the stream job `{}` writes to `{}`, which does not exist",
                    job.name, job.sink
                ),
            ));
        };
        let Some(field) = sink.field(&job.key) else {
            return Err(semantic_error(
                source,
                span,
                format!(
                    "the stream job `{}` keys on `{}`, and `{}` has no such field",
                    job.name, job.key, job.sink
                ),
            ));
        };
        if !sink.primary_key.contains(&field.id) {
            return Err(semantic_error(
                source,
                span,
                format!(
                    "the stream job `{}` keys on `{}`, which is not part of the primary key of \
                     `{}`: a key that does not address a row makes a recomputation a duplicate",
                    job.name, job.key, job.sink
                ),
            ));
        }
        let mut catalog = self.clone();
        catalog.security.stream_jobs.insert(key, job);
        Ok(Some(CatalogChange {
            catalog: catalog.clone(),
            operations: vec![catalog.security_entry()?],
        }))
    }

    /// Drop a stream job.
    pub fn drop_stream_job(
        &self,
        name: &Name,
        if_exists: bool,
        source: &str,
    ) -> SpydResult<Option<CatalogChange>> {
        let schema = self.schema_of(name, source)?;
        let key = object_key(&schema, &name.value);
        if !self.security.stream_jobs.contains_key(&key) {
            if if_exists {
                return Ok(None);
            }
            return Err(semantic_error(
                source,
                name.span,
                format!("the stream job `{}` does not exist", name.display()),
            ));
        }
        let mut catalog = self.clone();
        catalog.security.stream_jobs.remove(&key);
        Ok(Some(CatalogChange {
            catalog: catalog.clone(),
            operations: vec![catalog.security_entry()?],
        }))
    }

    /// Every stream job.
    pub fn stream_jobs(&self) -> impl Iterator<Item = &crate::streamjob::StreamJobSchema> {
        self.security.stream_jobs.values()
    }

    /// A stream job by name.
    pub fn stream_job(
        &self,
        name: &Name,
        _path: &[String],
    ) -> Option<&crate::streamjob::StreamJobSchema> {
        match name.schema_name() {
            Some(schema) => self
                .security
                .stream_jobs
                .get(&object_key(schema, &name.value)),
            None => self
                .security
                .stream_jobs
                .get(&object_key(DEFAULT_SCHEMA, &name.value))
                .or_else(|| {
                    self.security
                        .stream_jobs
                        .values()
                        .find(|job| job.name.eq_ignore_ascii_case(&name.value))
                }),
        }
    }

    /// Record the outcome of a stream job's run.
    #[allow(clippy::too_many_arguments)]
    pub fn mark_stream_job_run(
        &self,
        name: &Name,
        at: i64,
        cursor: u64,
        watermark: i64,
        windows: u64,
        pending: &[crate::streamjob::PendingReading],
        error: Option<String>,
        source: &str,
    ) -> SpydResult<Option<CatalogChange>> {
        let _ = source;
        let key = match name.schema_name() {
            Some(schema) => object_key(schema, &name.value),
            None => {
                let default = object_key(DEFAULT_SCHEMA, &name.value);
                match self.security.stream_jobs.contains_key(&default) {
                    true => default,
                    false => match self
                        .security
                        .stream_jobs
                        .iter()
                        .find(|(_, job)| job.name.eq_ignore_ascii_case(&name.value))
                    {
                        Some((key, _)) => key.clone(),
                        None => return Ok(None),
                    },
                }
            }
        };
        if !self.security.stream_jobs.contains_key(&key) {
            return Ok(None);
        }
        let mut catalog = self.clone();
        if let Some(job) = catalog.security.stream_jobs.get_mut(&key) {
            job.last_run_micros = at;
            job.last_rows = windows;
            job.last_error = error;
            if cursor > job.cursor {
                job.cursor = cursor;
            }
            job.watermark = job.watermark.max(watermark);
            // The open windows' readings outlive the poll that read them, so a
            // late row joins a window instead of the window's count depending
            // on how the batch was cut.
            job.pending = pending.to_vec();
        }
        Ok(Some(CatalogChange {
            catalog: catalog.clone(),
            operations: vec![catalog.security_entry()?],
        }))
    }

    /// Create an ingestion pipeline.
    pub fn create_pipeline(
        &self,
        pipeline: crate::pipeline::PipelineSchema,
        source: &str,
        span: crate::token::Span,
    ) -> SpydResult<Option<CatalogChange>> {
        let name = crate::ast::Name::new(pipeline.name.clone(), span);
        let schema = self.schema_of(&name, source)?;
        let key = object_key(&schema, &pipeline.name);
        if self.security.pipelines.contains_key(&key) {
            return Ok(None);
        }
        let mut pipeline = pipeline;
        pipeline.schema = schema;
        pipeline
            .validate()
            .map_err(|why| semantic_error(source, span, why))?;
        // The sink and its key are checked when the pipeline is declared: a
        // sink that does not exist, or a key that does not address a row, is
        // the declaration's mistake and not the first poll's.
        let Some(sink) = self.collection_str(&pipeline.sink) else {
            return Err(semantic_error(
                source,
                span,
                format!(
                    "the pipeline `{}` writes to `{}`, which does not exist",
                    pipeline.name, pipeline.sink
                ),
            ));
        };
        let Some(field) = sink.field(&pipeline.key) else {
            return Err(semantic_error(
                source,
                span,
                format!(
                    "the pipeline `{}` keys on `{}`, and `{}` has no such field",
                    pipeline.name, pipeline.key, pipeline.sink
                ),
            ));
        };
        if !sink.primary_key.contains(&field.id) {
            return Err(semantic_error(
                source,
                span,
                format!(
                    "the pipeline `{}` keys on `{}`, which is not part of the primary key of \
                     `{}`: a key that does not address a row makes a replay a duplicate",
                    pipeline.name, pipeline.key, pipeline.sink
                ),
            ));
        }
        // A dead-letter collection must exist **and** have a text field to hold
        // the record, so a failure has somewhere to go when it happens rather
        // than when it is needed. The field is named rather than assumed: a
        // collection that cannot hold the record is a dead-letter that loses it.
        if let crate::pipeline::ErrorPolicy::DeadLetter(collection) = &pipeline.on_error {
            let Some(dead) = self.collection_str(collection) else {
                return Err(semantic_error(
                    source,
                    span,
                    format!(
                        "the pipeline `{}` dead-letters to `{collection}`, which does not exist",
                        pipeline.name
                    ),
                ));
            };
            let holds_text = dead.live_fields().any(|field| {
                matches!(
                    field.data_type,
                    spyd_core::types::datum::DataType::Text
                        | spyd_core::types::datum::DataType::String { .. }
                        | spyd_core::types::datum::DataType::Json
                )
            });
            if !holds_text {
                return Err(semantic_error(
                    source,
                    span,
                    format!(
                        "the pipeline `{}` dead-letters to `{collection}`, which has no `text` or \
                         `json` field to hold the record",
                        pipeline.name
                    ),
                ));
            }
        }
        let mut catalog = self.clone();
        catalog.security.pipelines.insert(key, pipeline);
        Ok(Some(CatalogChange {
            catalog: catalog.clone(),
            operations: vec![catalog.security_entry()?],
        }))
    }

    /// Drop a pipeline.
    pub fn drop_pipeline(
        &self,
        name: &Name,
        if_exists: bool,
        source: &str,
    ) -> SpydResult<Option<CatalogChange>> {
        let schema = self.schema_of(name, source)?;
        let key = object_key(&schema, &name.value);
        if !self.security.pipelines.contains_key(&key) {
            if if_exists {
                return Ok(None);
            }
            return Err(semantic_error(
                source,
                name.span,
                format!("the pipeline `{}` does not exist", name.display()),
            ));
        }
        let mut catalog = self.clone();
        catalog.security.pipelines.remove(&key);
        Ok(Some(CatalogChange {
            catalog: catalog.clone(),
            operations: vec![catalog.security_entry()?],
        }))
    }

    /// A pipeline by name.
    pub fn pipeline(
        &self,
        name: &Name,
        _path: &[String],
    ) -> Option<&crate::pipeline::PipelineSchema> {
        match name.schema_name() {
            Some(schema) => self
                .security
                .pipelines
                .get(&object_key(schema, &name.value)),
            None => self
                .security
                .pipelines
                .get(&object_key(DEFAULT_SCHEMA, &name.value))
                .or_else(|| {
                    self.security
                        .pipelines
                        .values()
                        .find(|pipeline| pipeline.name.eq_ignore_ascii_case(&name.value))
                }),
        }
    }

    /// Every pipeline.
    pub fn pipelines(&self) -> impl Iterator<Item = &crate::pipeline::PipelineSchema> {
        self.security.pipelines.values()
    }

    /// Record the outcome of a pipeline's poll.
    pub fn mark_pipeline_run(
        &self,
        name: &Name,
        at: i64,
        checkpoint: &BTreeMap<i32, u64>,
        rows: u64,
        error: Option<String>,
        source: &str,
    ) -> SpydResult<Option<CatalogChange>> {
        let _ = source;
        let key = match name.schema_name() {
            Some(schema) => object_key(schema, &name.value),
            None => {
                let default = object_key(DEFAULT_SCHEMA, &name.value);
                match self.security.pipelines.contains_key(&default) {
                    true => default,
                    false => match self
                        .security
                        .pipelines
                        .iter()
                        .find(|(_, pipeline)| pipeline.name.eq_ignore_ascii_case(&name.value))
                    {
                        Some((key, _)) => key.clone(),
                        None => return Ok(None),
                    },
                }
            }
        };
        if !self.security.pipelines.contains_key(&key) {
            return Ok(None);
        }
        let mut catalog = self.clone();
        if let Some(pipeline) = catalog.security.pipelines.get_mut(&key) {
            pipeline.last_run_micros = at;
            pipeline.last_rows = rows;
            pipeline.last_error = error;
            if !checkpoint.is_empty() {
                pipeline.checkpoint = checkpoint.clone();
            }
        }
        Ok(Some(CatalogChange {
            catalog: catalog.clone(),
            operations: vec![catalog.security_entry()?],
        }))
    }

    /// Register an archive as an external table over itself.
    ///
    /// An archive is read by the same path an external table is, so a query
    /// over it is planned, filtered and authorized exactly as a table's. This
    /// is the one place the declaration is made, rather than a second read path
    /// with its own rules.
    pub fn register_archive(
        &self,
        definition: &crate::ast::ArchiveDefinition,
        columns: Vec<(String, crate::catalog::DataType)>,
        source: &str,
    ) -> SpydResult<CatalogChange> {
        let schema = self.schema_of(&definition.name, source)?;
        let key = object_key(&schema, &definition.name.value);
        if self.security.external_tables.contains_key(&key) {
            return Err(semantic_error(
                source,
                definition.name.span,
                format!("the archive `{}` exists already", definition.name.display()),
            ));
        }
        let table = ExternalTableSchema {
            schema: schema.clone(),
            name: definition.name.value.clone(),
            using: "archive".to_owned(),
            location: definition.location.clone(),
            format: None,
            compression: None,
            columns,
            options: BTreeMap::new(),
            readable: true,
        };
        table
            .validate()
            .map_err(|why| semantic_error(source, definition.name.span, why))?;
        let mut catalog = self.clone();
        catalog.security.external_tables.insert(key, table);
        Ok(CatalogChange {
            catalog: catalog.clone(),
            operations: vec![catalog.security_entry()?],
        })
    }

    /// Create a transform.
    pub fn create_transform(
        &self,
        transform: crate::transform::TransformSchema,
        source: &str,
        span: crate::token::Span,
    ) -> SpydResult<Option<CatalogChange>> {
        let name = crate::ast::Name::new(transform.name.clone(), span);
        let schema = self.schema_of(&name, source)?;
        let key = object_key(&schema, &transform.name);
        if self.security.transforms.contains_key(&key) {
            return Ok(None);
        }
        let mut transform = transform;
        transform.schema = schema;
        transform
            .validate()
            .map_err(|why| semantic_error(source, span, why))?;
        // The key must address a row of the target: a key outside its primary
        // key makes a rerun a duplicate rather than an update, which is the
        // property the whole transform rests on. Checked here, so the mistake
        // is the declaration's rather than the first run's.
        let Some(target) = self.collection_str(&transform.target) else {
            return Err(semantic_error(
                source,
                span,
                format!(
                    "the transform `{}` writes to `{}`, which does not exist",
                    transform.name, transform.target
                ),
            ));
        };
        let Some(field) = target.field(&transform.key) else {
            return Err(semantic_error(
                source,
                span,
                format!(
                    "the transform `{}` keys on `{}`, and `{}` has no such field",
                    transform.name, transform.key, transform.target
                ),
            ));
        };
        if !target.primary_key.contains(&field.id) {
            return Err(semantic_error(
                source,
                span,
                format!(
                    "the transform `{}` keys on `{}`, which is not part of the primary key of \
                     `{}`: a key that does not address a row makes a rerun a duplicate rather \
                     than an update",
                    transform.name, transform.key, transform.target
                ),
            ));
        }
        let mut catalog = self.clone();
        catalog.security.transforms.insert(key, transform);
        Ok(Some(CatalogChange {
            catalog: catalog.clone(),
            operations: vec![catalog.security_entry()?],
        }))
    }

    /// Drop a transform.
    pub fn drop_transform(
        &self,
        name: &Name,
        if_exists: bool,
        source: &str,
    ) -> SpydResult<Option<CatalogChange>> {
        let schema = self.schema_of(name, source)?;
        let key = object_key(&schema, &name.value);
        if !self.security.transforms.contains_key(&key) {
            if if_exists {
                return Ok(None);
            }
            return Err(semantic_error(
                source,
                name.span,
                format!("the transform `{}` does not exist", name.display()),
            ));
        }
        let mut catalog = self.clone();
        catalog.security.transforms.remove(&key);
        Ok(Some(CatalogChange {
            catalog: catalog.clone(),
            operations: vec![catalog.security_entry()?],
        }))
    }

    /// A transform by name.
    pub fn transform(
        &self,
        name: &Name,
        _path: &[String],
    ) -> Option<&crate::transform::TransformSchema> {
        match name.schema_name() {
            Some(schema) => self.transform_in(schema, &name.value),
            None => self.transform_in(DEFAULT_SCHEMA, &name.value).or_else(|| {
                self.security
                    .transforms
                    .values()
                    .find(|transform| transform.name.eq_ignore_ascii_case(&name.value))
            }),
        }
    }

    /// A transform by schema and name.
    pub fn transform_in(
        &self,
        schema: &str,
        name: &str,
    ) -> Option<&crate::transform::TransformSchema> {
        self.security.transforms.get(&object_key(schema, name))
    }

    /// Every transform.
    pub fn transforms(&self) -> impl Iterator<Item = &crate::transform::TransformSchema> {
        self.security.transforms.values()
    }

    /// Record the outcome of a transform's run.
    ///
    /// This is called by the scheduler, which already knows the transform, so it
    /// resolves the key the same way the lookup does rather than re-deriving a
    /// schema: a failed run must be reportable even when the statement that
    /// caused it was about something else.
    pub fn mark_transform_run(
        &self,
        name: &Name,
        at: i64,
        rows: u64,
        error: Option<String>,
        source: &str,
    ) -> SpydResult<Option<CatalogChange>> {
        let _ = source;
        let key = match name.schema_name() {
            Some(schema) => object_key(schema, &name.value),
            None => {
                let default = object_key(DEFAULT_SCHEMA, &name.value);
                match self.security.transforms.contains_key(&default) {
                    true => default,
                    false => match self
                        .security
                        .transforms
                        .iter()
                        .find(|(_, transform)| transform.name.eq_ignore_ascii_case(&name.value))
                    {
                        Some((key, _)) => key.clone(),
                        None => return Ok(None),
                    },
                }
            }
        };
        if !self.security.transforms.contains_key(&key) {
            return Ok(None);
        }
        let mut catalog = self.clone();
        if let Some(transform) = catalog.security.transforms.get_mut(&key) {
            transform.last_run_micros = at;
            transform.last_rows = rows;
            transform.last_error = error;
        }
        Ok(Some(CatalogChange {
            catalog: catalog.clone(),
            operations: vec![catalog.security_entry()?],
        }))
    }

    /// Drop a change stream. `None` means it did not exist and the statement
    /// said `if exists`.
    pub fn drop_change_stream(
        &self,
        name: &Name,
        if_exists: bool,
        source: &str,
    ) -> SpydResult<Option<CatalogChange>> {
        let schema = self.schema_of(name, source)?;
        let key = object_key(&schema, &name.value);
        if !self.security.change_streams.contains_key(&key) {
            if if_exists {
                return Ok(None);
            }
            return Err(semantic_error(
                source,
                name.span,
                format!("the change stream `{}` does not exist", name.display()),
            ));
        }
        let mut catalog = self.clone();
        catalog.security.change_streams.remove(&key);
        Ok(Some(CatalogChange {
            catalog: catalog.clone(),
            operations: vec![catalog.security_entry()?],
        }))
    }

    /// A change stream by name.
    ///
    /// A qualified name looks in its own schema; an unqualified one is looked
    /// for in the default schema and then under its plain name, which is the
    /// same rule a collection follows. The search path's `$user` placeholder is
    /// not a schema and is never looked up as one.
    pub fn change_stream(&self, name: &Name, _path: &[String]) -> Option<&ChangeStreamSchema> {
        match name.schema_name() {
            Some(schema) => self.change_stream_in(schema, &name.value),
            None => self
                .change_stream_in(DEFAULT_SCHEMA, &name.value)
                .or_else(|| {
                    self.security
                        .change_streams
                        .values()
                        .find(|stream| stream.name.eq_ignore_ascii_case(&name.value))
                }),
        }
    }

    /// A change stream by schema and name.
    pub fn change_stream_in(&self, schema: &str, name: &str) -> Option<&ChangeStreamSchema> {
        self.security.change_streams.get(&object_key(schema, name))
    }

    /// Every change stream.
    pub fn change_streams(&self) -> impl Iterator<Item = &ChangeStreamSchema> {
        self.security.change_streams.values()
    }

    /// Create a table whose rows are read from outside the database.
    ///
    /// The declaration is checked here — the connector kind, the location shape
    /// and the columns — so a table that cannot be read is refused when it is
    /// created rather than when it is first queried.
    pub fn create_external_table(
        &self,
        definition: &crate::ast::ExternalTableDefinition,
        source: &str,
        connectors: &spyd_connect::Connectors,
        transports: &std::sync::Arc<spyd_connect::transport::TransportChain>,
        s3: Option<&spyd_connect::s3::S3Config>,
    ) -> SpydResult<Option<CatalogChange>> {
        let name = &definition.name;
        let schema_name = self.schema_of(name, source)?;
        let key = object_key(&schema_name, &name.value);
        if self.security.external_tables.contains_key(&key) {
            if definition.if_not_exists {
                return Ok(None);
            }
            return Err(semantic_error(
                source,
                name.span,
                format!(
                    "the external table `{}` exists already",
                    display_name(&schema_name, &name.value)
                ),
            ));
        }
        // A name is one namespace: a collection, a view and an external table
        // cannot share one, because a query that names it would be ambiguous.
        if self.collection_in(&schema_name, &name.value).is_some() {
            return Err(semantic_error(
                source,
                name.span,
                format!(
                    "the collection `{}` exists already",
                    display_name(&schema_name, &name.value)
                ),
            ));
        }
        if self
            .security
            .views
            .contains_key(&object_key(&schema_name, &name.value))
        {
            return Err(semantic_error(
                source,
                name.span,
                format!(
                    "the view `{}` exists already",
                    display_name(&schema_name, &name.value)
                ),
            ));
        }
        // The type a column was written as is resolved against this catalog,
        // which is what lets a declaration name a composite or an enum.
        let mut columns = Vec::with_capacity(definition.columns.len());
        for (column, data_type) in &definition.columns {
            columns.push((column.clone(), resolve_type(self, data_type, source)?));
        }
        let table = ExternalTableSchema {
            schema: schema_name,
            name: name.value.clone(),
            using: definition.using.clone(),
            location: definition.location.clone(),
            format: definition.format.clone(),
            compression: definition.compression.clone(),
            columns,
            options: definition.options.clone(),
            readable: true,
        };
        table
            .validate()
            .map_err(|why| semantic_error(source, name.span, why))?;
        // The declaration is proven readable before it is stored: a location
        // that does not resolve or a format that cannot be parsed is refused
        // now, rather than by the first person who queries the table.
        crate::exec::verify_external(&table, connectors, transports, s3)
            .map_err(|error| semantic_error(source, name.span, error.to_string()))?;
        let mut catalog = self.clone();
        catalog.security.external_tables.insert(key, table);
        Ok(Some(CatalogChange {
            catalog: catalog.clone(),
            operations: vec![catalog.security_entry()?],
        }))
    }

    /// Drop an external table. `None` means it did not exist and the statement
    /// said `if exists`.
    pub fn drop_external_table(
        &self,
        name: &Name,
        if_exists: bool,
        source: &str,
    ) -> SpydResult<Option<CatalogChange>> {
        let schema_name = self.schema_of(name, source)?;
        let key = object_key(&schema_name, &name.value);
        if !self.security.external_tables.contains_key(&key) {
            if if_exists {
                return Ok(None);
            }
            return Err(semantic_error(
                source,
                name.span,
                format!(
                    "the external table `{}` does not exist",
                    display_name(&schema_name, &name.value)
                ),
            ));
        }
        let mut catalog = self.clone();
        catalog.security.external_tables.remove(&key);
        Ok(Some(CatalogChange {
            catalog: catalog.clone(),
            operations: vec![catalog.security_entry()?],
        }))
    }

    /// Drop a read-only view. `None` means that it does not exist and the
    /// statement said `if exists`.
    pub fn drop_view(
        &self,
        name: &Name,
        if_exists: bool,
        source: &str,
    ) -> SpydResult<Option<CatalogChange>> {
        let schema = self.schema_of(name, source)?;
        let key = object_key(&schema, &name.value);
        if let Some(view) = self.security.views.get(&key)
            && view.materialized
        {
            return Err(semantic_error(
                source,
                name.span,
                format!(
                    "the view `{}` keeps its rows; drop it with `drop materialized view`",
                    name.display()
                ),
            ));
        }
        if !self.security.views.contains_key(&key) {
            if if_exists {
                return Ok(None);
            }
            return Err(semantic_error(
                source,
                name.span,
                format!("there is no view `{}`", name.display()),
            ));
        }
        let mut catalog = self.clone();
        catalog.security.views.remove(&key);
        Ok(Some(CatalogChange {
            catalog: catalog.clone(),
            operations: vec![catalog.security_entry()?],
        }))
    }

    /// Create a materialized view and hand out the identifier of its first
    /// build.
    ///
    /// The caller writes the rows of the build under the returned identifier
    /// and stores the change afterwards; the rows and the change belong in
    /// one atomic write when they fit in one batch.
    #[allow(clippy::too_many_arguments)]
    pub fn create_materialized_view(
        &self,
        name: &Name,
        source_text: &str,
        columns: Vec<StoredColumn>,
        tenant: Option<u64>,
        incremental: Option<IncrementalSource>,
        refresh_every_micros: Option<i64>,
        refreshed_at_micros: i64,
        source: &str,
    ) -> SpydResult<(CatalogChange, u32)> {
        let schema = self.schema_of(name, source)?;
        let key = object_key(&schema, &name.value);
        if self.collection_in(&schema, &name.value).is_some()
            || self.security.views.contains_key(&key)
            || self.has_function_named(&schema, &name.value)
            || self.security.aggregates.contains_key(&key)
            || self.security.procedures.contains_key(&key)
        {
            return Err(semantic_error(
                source,
                name.span,
                format!("the view `{}` exists already", name.display()),
            ));
        }
        check_stored_columns(&columns, source, name.span)?;
        let mut catalog = self.clone();
        let storage = catalog.allocate_collection_id(source, name.span)?;
        let mut builds = BTreeMap::new();
        builds.insert(
            build_key(tenant),
            Build {
                storage,
                generation: 1,
                stale: Vec::new(),
                append: None,
                refreshed_at_micros,
            },
        );
        catalog.security.views.insert(
            key,
            ViewSchema {
                schema,
                name: name.value.clone(),
                source: source_text.to_owned(),
                materialized: true,
                storage: Some(ViewStorage {
                    columns,
                    builds,
                    incremental,
                    refresh_every_micros,
                }),
            },
        );
        let operations = vec![catalog.security_entry()?, catalog.header_entry()?];
        Ok((
            CatalogChange {
                catalog: catalog.clone(),
                operations,
            },
            storage,
        ))
    }

    /// Start a refresh of a materialized view: hand out the identifier of the
    /// new build and mark the builds that it replaces stale.
    ///
    /// The caller writes the rows of the new build, then stores the change.
    /// Only after that do the returned stale identifiers become unreachable,
    /// so a build that fails before the change leaves the old build in place.
    /// A build of `tenant` that a refresh replaced earlier is returned again
    /// until its rows are retired.
    pub fn refresh_materialized_view(
        &self,
        name: &Name,
        tenant: Option<u64>,
        refreshed_at_micros: i64,
        source: &str,
    ) -> SpydResult<(CatalogChange, u32, Vec<u32>)> {
        let schema = self.schema_of(name, source)?;
        let key = object_key(&schema, &name.value);
        let view = self.security.views.get(&key).ok_or_else(|| {
            semantic_error(
                source,
                name.span,
                format!("there is no materialized view `{}`", name.display()),
            )
        })?;
        if !view.materialized {
            return Err(semantic_error(
                source,
                name.span,
                format!(
                    "the view `{}` keeps no rows; only a materialized view is refreshed",
                    name.display()
                ),
            ));
        }
        let mut catalog = self.clone();
        let storage = catalog.allocate_collection_id(source, name.span)?;
        let tenant_key = build_key(tenant);
        let view = catalog
            .security
            .views
            .get_mut(&key)
            .expect("the view was checked");
        let storage_def = view
            .storage
            .as_mut()
            .expect("a materialized view holds its columns");
        let (generation, stale) = match storage_def.builds.get(&tenant_key) {
            Some(build) => {
                let mut stale = build.stale.clone();
                stale.push(build.storage);
                (build.generation.saturating_add(1), stale)
            }
            None => (1, Vec::new()),
        };
        storage_def.builds.insert(
            tenant_key,
            Build {
                storage,
                generation,
                stale: stale.clone(),
                append: None,
                refreshed_at_micros,
            },
        );
        let operations = vec![catalog.security_entry()?, catalog.header_entry()?];
        Ok((
            CatalogChange {
                catalog: catalog.clone(),
                operations,
            },
            storage,
            stale,
        ))
    }

    /// Record what a build holds, once its rows are written.
    ///
    /// A full build records the number of rows it wrote, the greatest value of
    /// the watermark field of its source, and the counters of the source; a
    /// refresh that appended rows records the new numbers. `None` clears the
    /// state, for a build that every reader sees whole.
    ///
    /// `incremental` replaces the source that the view appends from when it is
    /// given, so that a view follows its collection across the new identifier
    /// that a truncate gives it; it is left alone when it is `None`, because a
    /// refresh that cannot append this time is no reason to forget that the
    /// view was asked to.
    ///
    /// The catalog change is built from this catalog, which already holds the
    /// build, so the caller applies the returned change in place of the one
    /// that created the build rather than after it.
    pub fn finish_build(
        &self,
        name: &Name,
        tenant: Option<u64>,
        append: Option<AppendState>,
        incremental: Option<IncrementalSource>,
        source: &str,
    ) -> SpydResult<CatalogChange> {
        let schema = self.schema_of(name, source)?;
        let key = object_key(&schema, &name.value);
        let mut catalog = self.clone();
        let view = catalog
            .security
            .views
            .get_mut(&key)
            .ok_or_else(|| {
                semantic_error(
                    source,
                    name.span,
                    format!("there is no materialized view `{}`", name.display()),
                )
            })?
            .storage
            .as_mut()
            .ok_or_else(|| {
                semantic_error(
                    source,
                    name.span,
                    format!("the view `{}` keeps no rows", name.display()),
                )
            })?;
        if let Some(incremental) = incremental {
            view.incremental = Some(incremental);
        }
        let build = view.builds.get_mut(&build_key(tenant)).ok_or_else(|| {
            semantic_error(
                source,
                name.span,
                format!(
                    "there is no build of `{}` for this namespace",
                    name.display()
                ),
            )
        })?;
        build.append = append;
        let operations = vec![catalog.security_entry()?, catalog.header_entry()?];
        Ok(CatalogChange {
            catalog: catalog.clone(),
            operations,
        })
    }

    /// Whether a materialized view appends the rows that `collection` adds in
    /// the namespace of `tenant`, so that every write to the collection has to
    /// say what it did.
    ///
    /// The counters answer one question for the refresh of an appending view:
    /// are the rows above the watermark still exactly the rows that the source
    /// added since the build? They say so only if nothing updated or deleted a
    /// row and every row that was added lies above the watermark, so the count
    /// of added rows has to be kept by the writer.
    pub fn tracks_append(&self, tenant: Option<u64>, collection: u32) -> bool {
        let key = build_key(tenant);
        self.security.views.values().any(|view| {
            view.storage.as_ref().is_some_and(|storage| {
                storage
                    .incremental
                    .as_ref()
                    .is_some_and(|incremental| incremental.collection == collection)
                    && storage
                        .builds
                        .get(&key)
                        .is_some_and(|build| build.append.is_some())
            })
        })
    }

    /// Forget the stale builds of a materialized view whose rows are retired.
    pub fn finish_materialized_reclaim(
        &self,
        name: &Name,
        tenant: Option<u64>,
        retired: &[u32],
        source: &str,
    ) -> SpydResult<Option<CatalogChange>> {
        let schema = self.schema_of(name, source)?;
        let key = object_key(&schema, &name.value);
        let Some(view) = self.security.views.get(&key) else {
            return Ok(None);
        };
        if !view.materialized {
            return Ok(None);
        }
        let mut catalog = self.clone();
        let Some(view) = catalog.security.views.get_mut(&key) else {
            return Ok(None);
        };
        let Some(storage) = view.storage.as_mut() else {
            return Ok(None);
        };
        let Some(build) = storage.builds.get_mut(&build_key(tenant)) else {
            return Ok(None);
        };
        let before = build.stale.len();
        build.stale.retain(|stale| !retired.contains(stale));
        if build.stale.len() == before {
            return Ok(None);
        }
        Ok(Some(CatalogChange {
            catalog: catalog.clone(),
            operations: vec![catalog.security_entry()?],
        }))
    }

    /// Drop a materialized view and return every build of it, of every
    /// tenant, whose rows must be retired.
    ///
    /// The builds are recorded in the header of the same change that removes
    /// the view, so a crash before the rows are retired is finished by the
    /// next open.
    #[allow(clippy::type_complexity)]
    pub fn drop_materialized_view(
        &self,
        name: &Name,
        if_exists: bool,
        source: &str,
    ) -> SpydResult<Option<(CatalogChange, Vec<(Option<u64>, u32)>)>> {
        let schema = self.schema_of(name, source)?;
        let key = object_key(&schema, &name.value);
        let Some(view) = self.security.views.get(&key) else {
            if if_exists {
                return Ok(None);
            }
            return Err(semantic_error(
                source,
                name.span,
                format!("there is no materialized view `{}`", name.display()),
            ));
        };
        if !view.materialized {
            return Err(semantic_error(
                source,
                name.span,
                format!(
                    "the view `{}` keeps no rows; drop it with `drop view`",
                    name.display()
                ),
            ));
        }
        let mut builds: Vec<(Option<u64>, u32)> = Vec::new();
        if let Some(storage) = &view.storage {
            for (tenant, build) in &storage.builds {
                let tenant = tenant_of_key(tenant);
                builds.push((tenant, build.storage));
                for stale in &build.stale {
                    builds.push((tenant, *stale));
                }
            }
        }
        let mut catalog = self.clone();
        catalog.security.views.remove(&key);
        for &(tenant, storage) in &builds {
            catalog
                .retired_builds
                .push(RetiredBuild { tenant, storage });
        }
        let operations = vec![catalog.security_entry()?, catalog.header_entry()?];
        Ok(Some((
            CatalogChange {
                catalog: catalog.clone(),
                operations,
            },
            builds,
        )))
    }

    /// Create the role of `definition`; `None` means that it exists and the
    /// statement said `if not exists`.
    pub fn create_role(
        &self,
        definition: &RoleDefinition,
        source: &str,
    ) -> SpydResult<Option<CatalogChange>> {
        let name = &definition.name;
        if !definition.replace && self.security.roles.contains_key(&name.value) {
            return Err(semantic_error(
                source,
                name.span,
                format!(
                    "the role `{}` exists already; use `create or replace role` to change it",
                    name.value
                ),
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
            let mut fields = BTreeMap::new();
            for (privilege, names) in &rule.fields {
                let privilege = privilege.to_ascii_lowercase();
                if !matches!(privilege.as_str(), "select" | "insert" | "update") {
                    return Err(semantic_error(
                        source,
                        rule.span,
                        "a field list is supported only for `select`, `insert`, or `update`",
                    ));
                }
                if object_kind != "collection" {
                    return Err(semantic_error(
                        source,
                        rule.span,
                        "a field list applies only to a collection",
                    ));
                }
                if names.is_empty() {
                    return Err(semantic_error(
                        source,
                        rule.span,
                        "a field list is not empty",
                    ));
                }
                fields.insert(
                    privilege,
                    names.iter().map(|name| name.value.clone()).collect(),
                );
            }
            rules.push(PrivilegeSchema {
                grant: rule.grant,
                privileges,
                fields,
                object_kind: object_kind.to_owned(),
                objects: rule
                    .objects
                    .iter()
                    .map(|object| object.value.clone())
                    .collect(),
            });
        }
        let role = RoleSchema {
            name: name.value.clone(),
            rules,
        };
        // Replacing a role must not take away the last way to manage security.
        if definition.replace
            && self
                .security
                .roles
                .get(&name.value)
                .is_some_and(role_manages_security)
            && !role_manages_security(&role)
            && !self.another_role_manages_security(&name.value)
        {
            return Err(semantic_error(
                source,
                name.span,
                format!(
                    "`{}` is the only role that can manage security; keep `manage` on \
                     `database(*)` in it, or give it to another role first",
                    name.value
                ),
            ));
        }
        let mut catalog = self.clone();
        catalog.security.roles.insert(name.value.clone(), role);
        catalog.security.touch();
        let mut operations = vec![catalog.security_entry()?];
        operations.push(catalog.header_entry()?);
        Ok(Some(CatalogChange {
            catalog,
            operations,
        }))
    }

    /// Whether a role other than `except` grants `manage` on the database.
    fn another_role_manages_security(&self, except: &str) -> bool {
        self.security
            .roles
            .values()
            .any(|role| role.name != except && role_manages_security(role))
    }

    /// Drop the role `name`. `None` means it does not exist and the statement
    /// said `if exists`. The last role that can manage security cannot be
    /// dropped, so security can always be administered.
    pub fn drop_role(
        &self,
        name: &Name,
        if_exists: bool,
        source: &str,
    ) -> SpydResult<Option<CatalogChange>> {
        let Some(role) = self.security.roles.get(&name.value) else {
            if if_exists {
                return Ok(None);
            }
            return Err(semantic_error(
                source,
                name.span,
                format!("the role `{}` does not exist", name.value),
            ));
        };
        if role_manages_security(role) && !self.another_role_manages_security(&name.value) {
            return Err(semantic_error(
                source,
                name.span,
                format!(
                    "`{}` is the only role that can manage security, so it cannot be dropped",
                    name.value
                ),
            ));
        }
        let mut catalog = self.clone();
        catalog.security.roles.remove(&name.value);
        catalog.security.touch();
        let operations = vec![catalog.security_entry()?, catalog.header_entry()?];
        Ok(Some(CatalogChange {
            catalog,
            operations,
        }))
    }

    /// Drop the row policy or rule policy `name`. `None` means it does not
    /// exist and the statement said `if exists`.
    pub fn drop_policy(
        &self,
        name: &Name,
        if_exists: bool,
        source: &str,
    ) -> SpydResult<Option<CatalogChange>> {
        let mut catalog = self.clone();
        let removed = catalog.security.policies.remove(&name.value).is_some()
            || catalog.security.rule_policies.remove(&name.value).is_some();
        catalog.security.touch();
        if !removed {
            if if_exists {
                return Ok(None);
            }
            return Err(semantic_error(
                source,
                name.span,
                format!("the policy `{}` does not exist", name.value),
            ));
        }
        let operations = vec![catalog.security_entry()?, catalog.header_entry()?];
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
    ) -> SpydResult<Option<CatalogChange>> {
        if self.security.rule_policies.contains_key(&policy.name.value) {
            return Err(semantic_error(
                source,
                policy.name.span,
                format!(
                    "the policy `{}` exists already as an access rule",
                    policy.name.value
                ),
            ));
        }
        if !policy.replace && self.security.policies.contains_key(&policy.name.value) {
            return Err(semantic_error(
                source,
                policy.name.span,
                format!(
                    "the policy `{}` exists already; use `create or replace policy` to change it",
                    policy.name.value
                ),
            ));
        }
        let Some(collection) = self.collection(&policy.collection) else {
            return Err(self.missing(&policy.collection, source));
        };
        let collection_schema = collection.schema.clone();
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
                collection_schema,
                collection: policy.collection.value.clone(),
                filter,
                deny,
                masks,
            },
        );
        catalog.security.touch();
        let mut operations = vec![catalog.security_entry()?];
        operations.push(catalog.header_entry()?);
        Ok(Some(CatalogChange {
            catalog,
            operations,
        }))
    }

    /// Create a rule policy that applies to every collection.
    pub fn create_rule_policy(
        &self,
        policy: &RulePolicy,
        source: &str,
    ) -> SpydResult<Option<CatalogChange>> {
        if self.security.policies.contains_key(&policy.name.value) {
            return Err(semantic_error(
                source,
                policy.name.span,
                format!(
                    "the policy `{}` exists already as a row policy",
                    policy.name.value
                ),
            ));
        }
        if !policy.replace && self.security.rule_policies.contains_key(&policy.name.value) {
            return Err(semantic_error(
                source,
                policy.name.span,
                format!(
                    "the policy `{}` exists already; use `create or replace policy` to change it",
                    policy.name.value
                ),
            ));
        }
        if policy.rules.is_empty() {
            return Err(semantic_error(
                source,
                policy.name.span,
                "a rule policy needs at least one `when ... then ...` rule",
            ));
        }
        let mut rules = Vec::with_capacity(policy.rules.len());
        for rule in &policy.rules {
            let Some(action) = RuleAction::parse(&rule.action.value) else {
                return Err(semantic_error(
                    source,
                    rule.action.span,
                    format!(
                        "the rule action `{}` is not available; a rule can `deny` a row or \
                         `audit` it",
                        rule.action.value
                    ),
                ));
            };
            let text = expression_text(source, rule.condition.span)?;
            crate::parse_expression(text)
                .map_err(|error| semantic_error(source, rule.condition.span, error.to_string()))?;
            rules.push(RuleSchema {
                condition: text.to_owned(),
                action: action.name().to_owned(),
            });
        }
        let log = match &policy.log {
            Some(expression) => {
                let text = expression_text(source, expression.span)?;
                crate::parse_expression(text)
                    .map_err(|error| semantic_error(source, expression.span, error.to_string()))?;
                refuse_row_in_log(source, expression.span, text)?;
                Some(text.to_owned())
            }
            None => None,
        };
        let mut catalog = self.clone();
        catalog.security.rule_policies.insert(
            policy.name.value.clone(),
            RulePolicySchema {
                name: policy.name.value.clone(),
                rules,
                log,
            },
        );
        catalog.security.touch();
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
    ) -> SpydResult<Option<CatalogChange>> {
        let name = &definition.name;
        let schema_name = self.schema_of(name, source)?;
        if self.collection_in(&schema_name, &name.value).is_some() {
            if definition.if_not_exists {
                return Ok(None);
            }
            return Err(semantic_error(
                source,
                name.span,
                format!(
                    "the collection `{}` exists already",
                    display_name(&schema_name, &name.value)
                ),
            ));
        }
        if let Some(existing) = self.confusable(&schema_name, &name.value) {
            return Err(semantic_error(
                source,
                name.span,
                format!(
                    "the collection `{existing}` exists, and `{}` differs from it only in case",
                    name.value
                ),
            ));
        }
        if self
            .security
            .procedures
            .contains_key(&object_key(&schema_name, &name.value))
        {
            return Err(semantic_error(
                source,
                name.span,
                format!("the procedure `{}` exists already", name.display()),
            ));
        }
        let mut catalog = self.clone();
        let id = catalog.allocate_collection_id(source, name.span)?;
        let schema =
            CollectionSchema::from_definition(definition, id, &schema_name, source, &catalog)?;
        let mut operations = vec![catalog.header_entry()?];
        operations.extend(schema.entries()?);
        catalog.insert_collection(Arc::new(schema));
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
    ) -> SpydResult<Option<CatalogChange>> {
        let Some(collection) = self.collection(name) else {
            if if_exists {
                return Ok(None);
            }
            return Err(self.missing(name, source));
        };
        self.check_not_referenced(collection, "drop", source, name.span)?;
        let mut catalog = self.clone();
        let mut operations = collection.removals();
        catalog.pending_reclaim = true;
        catalog.remove_collection(&collection.schema, &collection.name);
        let policies = catalog.security.policies.len();
        catalog.security.policies.retain(|_, policy| {
            policy.collection_schema != collection.schema || policy.collection != collection.name
        });
        let triggers = catalog.security.triggers.len();
        catalog.security.triggers.retain(|_, trigger| {
            trigger.collection_schema != collection.schema || trigger.collection != collection.name
        });
        if catalog.security.policies.len() != policies
            || catalog.security.triggers.len() != triggers
        {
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
    ) -> SpydResult<CatalogChange> {
        let schema = self
            .collection(name)
            .ok_or_else(|| self.missing(name, source))?;
        self.check_not_referenced(schema, "empty", source, name.span)?;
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
        catalog.insert_collection(Arc::new(moved));
        Ok(CatalogChange {
            catalog,
            operations,
        })
    }

    /// Install `schema`, a changed description of a collection that exists.
    pub fn replace_collection(&self, schema: CollectionSchema) -> SpydResult<CatalogChange> {
        let mut catalog = self.clone();
        let previous = catalog
            .collection_in(&schema.schema, &schema.name)
            .cloned()
            .ok_or_else(|| {
                SpydError::Internal(format!(
                    "the collection `{}` vanished",
                    schema.qualified_name()
                ))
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
        catalog.insert_collection(Arc::new(schema));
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
    ) -> SpydResult<CatalogChange> {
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
    pub fn clear_pending_reclaim(&self) -> SpydResult<CatalogChange> {
        let mut catalog = self.clone();
        catalog.pending_reclaim = false;
        let operations = vec![catalog.header_entry()?];
        Ok(CatalogChange {
            catalog,
            operations,
        })
    }

    /// The error that says that `name` names no collection of this catalog.
    fn missing(&self, name: &Name, source: &str) -> SpydError {
        let schema = name.schema_name().unwrap_or(DEFAULT_SCHEMA);
        if !self.schemas.contains(schema) {
            return semantic_error(
                source,
                name.span,
                format!(
                    "there is no schema `{schema}`, so it holds no collection `{}`",
                    name.value
                ),
            );
        }
        let hint = self
            .confusable(schema, &name.value)
            .map(|existing| format!("; did you mean `{existing}`?"))
            .unwrap_or_default();
        if name.schema_name().is_some() {
            return semantic_error(
                source,
                name.span,
                format!("there is no collection `{}.{}`{hint}", schema, name.value),
            );
        }
        // A collection of another schema is worth naming: an unqualified name
        // only resolves in the default schema.
        let elsewhere: Vec<String> = self
            .by_name
            .iter()
            .filter(|(other, _)| other.as_str() != schema)
            .filter_map(|(other, collections)| {
                if collections.contains_key(&name.value) {
                    Some(format!("{other}.{}", name.value))
                } else {
                    None
                }
            })
            .collect();
        let hint = if elsewhere.is_empty() {
            hint
        } else {
            format!(
                "; there is one in {}, written {}",
                if elsewhere.len() == 1 {
                    "another schema"
                } else {
                    "other schemas"
                },
                elsewhere
                    .iter()
                    .map(|name| format!("`{name}`"))
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        };
        semantic_error(
            source,
            name.span,
            format!("there is no collection `{}`{hint}", name.value),
        )
    }

    /// The error that says that a foreign key of `child` names no collection.
    fn missing_parent(&self, parent: &Name, child_schema: &str, child: &str) -> String {
        let schema = parent.schema_name().unwrap_or(DEFAULT_SCHEMA);
        if !self.schemas.contains(schema) {
            return format!(
                "there is no schema `{schema}`, so the foreign key of `{}` names no collection \
                 `{}` to reference",
                display_name(child_schema, child),
                parent.value
            );
        }
        let elsewhere: Vec<String> = self
            .by_name
            .iter()
            .filter(|(other, _)| other.as_str() != schema)
            .filter_map(|(other, collections)| {
                if collections.contains_key(&parent.value) {
                    Some(format!("{other}.{}", parent.value))
                } else {
                    None
                }
            })
            .collect();
        let hint = if elsewhere.is_empty() {
            String::new()
        } else {
            format!(
                "; the collection of that name is written {}",
                elsewhere
                    .iter()
                    .map(|name| format!("`{name}`"))
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        };
        format!(
            "there is no collection `{}` to reference{hint}",
            display_name(schema, &parent.value)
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
        if schema.field_by_id(id).is_some_and(FieldSchema::is_nocase) {
            return Err(
                "the primary key names a field whose collation is nocase, which a key cannot hold"
                    .to_owned(),
            );
        }
    }
    match schema.partition_format {
        PARTITION_FORMAT_LEGACY => {}
        format @ (PARTITION_FORMAT_HASH | PARTITION_FORMAT_RANGE | PARTITION_FORMAT_LIST) => {
            let Some(id) = schema.partition_by else {
                return Err(
                    "it is written in the partitioned format but names no partition field"
                        .to_owned(),
                );
            };
            let Some(field) = schema.field_by_id(id) else {
                return Err("the partition field is not one of its fields".to_owned());
            };
            if field.dropped {
                return Err("the partition field is dropped".to_owned());
            }
            if !schema.primary_key.contains(&id) {
                return Err(format!(
                    "the partition field `{}` is not part of the primary key",
                    field.name
                ));
            }
            if !field.data_type.is_orderable() || matches!(field.data_type, DataType::GeoPoint) {
                return Err(format!(
                    "the partition field `{}` is of type {}, which has no order",
                    field.name, field.data_type
                ));
            }
            if format == PARTITION_FORMAT_RANGE {
                if schema.partition_bounds.is_empty() {
                    return Err("a range partition has no boundaries".to_owned());
                }
                if schema.partition_bounds.windows(2).any(|pair| {
                    crate::types::compare(&pair[0], &pair[1]) != Some(std::cmp::Ordering::Less)
                }) {
                    return Err("the range partition boundaries are not increasing".to_owned());
                }
            }
            if format == PARTITION_FORMAT_LIST {
                if schema.partition_values.is_empty() {
                    return Err("a list partition has no values".to_owned());
                }
                for index in 0..schema.partition_values.len() {
                    for other in index + 1..schema.partition_values.len() {
                        if crate::types::compare(
                            &schema.partition_values[index],
                            &schema.partition_values[other],
                        ) == Some(std::cmp::Ordering::Equal)
                        {
                            return Err("a list partition has a repeated value".to_owned());
                        }
                    }
                }
            }
        }
        other => {
            return Err(format!(
                "it has partition format {other}, which this build does not read"
            ));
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
            // A full-text index lowercases every word before it stores it, so
            // the collation of the field does not change what it answers.
            if !index.kind.is_fulltext()
                && schema.field_by_id(id).is_some_and(FieldSchema::is_nocase)
            {
                return Err(format!(
                    "the index `{}` names a field whose collation is nocase, which an index cannot \
                     answer",
                    index.name
                ));
            }
        }
        if index.kind.is_fulltext() {
            if index.fields.is_empty() || index.fields.len() > MAX_KEY_FIELDS {
                return Err(format!(
                    "the full-text index `{}` does not read between 1 and {MAX_KEY_FIELDS} fields",
                    index.name
                ));
            }
            if index.unique {
                return Err(format!(
                    "the full-text index `{}` is unique, which a full-text index cannot be",
                    index.name
                ));
            }
            for &field_id in &index.fields {
                let field = schema
                    .field_by_id(field_id)
                    .expect("the field was checked above");
                if field.encrypted {
                    return Err(format!(
                        "the full-text index `{}` reads an encrypted field",
                        index.name
                    ));
                }
                if !matches!(field.data_type, DataType::String { .. } | DataType::Text) {
                    return Err(format!(
                        "the full-text index `{}` reads a field of type {}, which holds no words",
                        index.name, field.data_type
                    ));
                }
            }
        }
        if index.kind.is_vector() {
            if index.fields.len() != 1 {
                return Err(format!(
                    "the vector index `{}` does not read exactly one field",
                    index.name
                ));
            }
            if index.unique {
                return Err(format!(
                    "the vector index `{}` is unique, which a vector index cannot be",
                    index.name
                ));
            }
            let field = schema
                .field_by_id(index.fields[0])
                .expect("the field was checked above");
            if field.encrypted {
                return Err(format!(
                    "the vector index `{}` reads an encrypted field",
                    index.name
                ));
            }
            match &field.data_type {
                DataType::Vector { dimensions }
                    if *dimensions > 0
                        && *dimensions as usize <= crate::vector_index::MAX_DIMENSIONS => {}
                other => {
                    return Err(format!(
                        "the vector index `{}` reads a field of type {other}, which is not a \
                         vector of 1 to {} dimensions",
                        index.name,
                        crate::vector_index::MAX_DIMENSIONS
                    ));
                }
            }
        }
        if index.kind.is_geo() {
            if index.fields.len() != 1 {
                return Err(format!(
                    "the geo index `{}` does not read exactly one field",
                    index.name
                ));
            }
            if index.unique {
                return Err(format!(
                    "the geo index `{}` is unique, which a geo index cannot be",
                    index.name
                ));
            }
            let field = schema
                .field_by_id(index.fields[0])
                .expect("the field was checked above");
            if field.encrypted {
                return Err(format!(
                    "the geo index `{}` reads an encrypted field",
                    index.name
                ));
            }
            match &field.data_type {
                DataType::GeoPoint | DataType::GeoPolygon => {}
                other => {
                    return Err(format!(
                        "the geo index `{}` reads a field of type {other}, which holds no points",
                        index.name
                    ));
                }
            }
        }
        if index.kind.is_graph() {
            if index.fields.len() < 2 || index.fields.len() > 3 {
                return Err(format!(
                    "the graph index `{}` must name 2 or 3 fields",
                    index.name
                ));
            }
            if index.unique {
                return Err(format!(
                    "the graph index `{}` is unique, which a graph index cannot be",
                    index.name
                ));
            }
            if index.fields[0] == index.fields[1] {
                return Err(format!(
                    "the graph index `{}` names the same field twice for `from` and `to`",
                    index.name
                ));
            }
            for (slot, &field_id) in index.fields.iter().enumerate() {
                let field = schema
                    .field_by_id(field_id)
                    .expect("the field was checked above");
                if field.encrypted {
                    return Err(format!(
                        "the graph index `{}` reads an encrypted field",
                        index.name
                    ));
                }
                if slot < 2 && !is_graph_node_type(&field.data_type) {
                    return Err(format!(
                        "the graph index `{}` reads a field of type {} that cannot identify nodes",
                        index.name, field.data_type
                    ));
                }
                if slot == 2 && !is_graph_weight_type(&field.data_type) {
                    return Err(format!(
                        "the graph index `{}` reads a field of type {} that cannot weigh edges",
                        index.name, field.data_type
                    ));
                }
            }
        }
    }
    let mut foreign_names = HashSet::with_capacity(schema.foreign_keys.len());
    for foreign in &schema.foreign_keys {
        if !foreign_names.insert(foreign.name.as_str()) {
            return Err(format!(
                "two foreign keys share the name `{}`",
                foreign.name
            ));
        }
        if foreign.fields.is_empty() || foreign.fields.len() != foreign.parent_fields.len() {
            return Err(format!(
                "the foreign key `{}` does not name a field on each side",
                foreign.name
            ));
        }
        for &id in &foreign.fields {
            match schema.field_by_id(id) {
                Some(field) if !field.dropped => {}
                _ => {
                    return Err(format!(
                        "the foreign key `{}` names a field it does not have",
                        foreign.name
                    ));
                }
            }
        }
    }
    let mut exclusion_names = HashSet::with_capacity(schema.exclusion_constraints.len());
    for exclusion in &schema.exclusion_constraints {
        if !exclusion_names.insert(exclusion.name.as_str()) {
            return Err(format!(
                "two exclusion constraints share the name `{}`",
                exclusion.name
            ));
        }
        if exclusion.fields.is_empty() || exclusion.fields.len() > MAX_KEY_FIELDS {
            return Err(format!(
                "the exclusion constraint `{}` does not span a field",
                exclusion.name
            ));
        }
        if exclusion.operator != ExclusionOperator::Equal {
            return Err(format!(
                "the exclusion constraint `{}` names an operator that this build does not \
                 implement",
                exclusion.name
            ));
        }
        for &id in &exclusion.fields {
            match schema.field_by_id(id) {
                Some(field) if !field.dropped => {}
                _ => {
                    return Err(format!(
                        "the exclusion constraint `{}` names a field it does not have",
                        exclusion.name
                    ));
                }
            }
        }
        // A field in an encrypted envelope is compared through a blind index,
        // which is the only index that can answer equality without revealing
        // the value. A catalog that names a constraint without the index that
        // enforces it is refused rather than enforced against ciphertext.
        if exclusion
            .fields
            .iter()
            .filter_map(|id| schema.field_by_id(*id))
            .any(|field| field.encrypted)
            && !schema.indexes.iter().any(|index| {
                index.kind == IndexKind::Blind
                    && index.fields.len() == exclusion.fields.len()
                    && same_fields(&index.fields, &exclusion.fields)
            })
        {
            return Err(format!(
                "the exclusion constraint `{}` spans an encrypted field without a blind index",
                exclusion.name
            ));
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

    fn create(catalog: &Catalog, source: &str) -> SpydResult<CatalogChange> {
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
        let users = change.catalog.collection_str("users").unwrap();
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
        let message = error("create collection t { ts: timestamp primary, retention 90d }");
        assert!(
            message.contains("retention") && message.contains("phase"),
            "{message}"
        );
    }

    #[test]
    fn downsample_rules_require_a_timestamp_key_and_survive_a_reload() {
        let change = create(
            &Catalog::default(),
            "create collection metrics { ts: timestamp primary, cpu: f64, \
             downsample { after 7d : max per 1d, after 1d : avg per 1h } }",
        )
        .unwrap();
        let metrics = change.catalog.collection_str("metrics").unwrap();
        assert_eq!(
            metrics.downsample,
            vec![
                DownsampleSchema {
                    after_micros: 86_400_000_000,
                    function: "avg".into(),
                    per_micros: 3_600_000_000,
                },
                DownsampleSchema {
                    after_micros: 604_800_000_000,
                    function: "max".into(),
                    per_micros: 86_400_000_000,
                },
            ]
        );
        let mut store = BTreeMap::new();
        apply(&mut store, &change);
        assert_eq!(
            reload(&store).collection_str("metrics").unwrap().downsample,
            metrics.downsample
        );
        assert!(
            error("create collection t { id: u64 primary, downsample { after 1d : avg per 1h } }")
                .contains("timestamp")
        );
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
        let logs = change.catalog.collection_str("logs").unwrap();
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
            assert_eq!(
                loaded.collection_str(name),
                change.catalog.collection_str(name)
            );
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
            schema: None,
            span: Span::default(),
        };
        let dropped = change
            .catalog
            .drop_collection(&name, false, "a")
            .unwrap()
            .unwrap();
        apply(&mut store, &dropped);
        let catalog = reload(&store);
        assert!(catalog.collection_str("a").is_none());

        let change = create(&catalog, "create collection a { x: u8 }").unwrap();
        apply(&mut store, &change);
        assert_eq!(reload(&store).collection_str("a").unwrap().id, 2);

        let truncated = reload(&store)
            .truncate_collection(&name, "a", None)
            .unwrap();
        apply(&mut store, &truncated);
        let catalog = reload(&store);
        assert_eq!(catalog.collection_str("a").unwrap().id, 3);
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
            schema: None,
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
        let mut schema = CollectionSchema::clone(catalog.collection_str("users").unwrap());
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

    #[test]
    fn a_new_partition_by_collection_is_written_in_the_hash_format() {
        let change = create(
            &Catalog::default(),
            "create collection parts { id: u64 primary, region: u64 primary, value: i64, partition by (region) }",
        )
        .unwrap();
        let parts = change.catalog.collection_str("parts").unwrap();
        assert_eq!(parts.partition_format, PARTITION_FORMAT_HASH);
        assert_eq!(
            parts.partition_by,
            parts.field("region").map(|field| field.id)
        );
        // The field is in the key, so an index entry still names the partition
        // of the row that it points to.
        assert!(parts.primary_key.contains(&parts.partition_by.unwrap()));
    }

    #[test]
    fn a_collection_written_before_the_partition_format_loads_as_legacy() {
        let mut store = BTreeMap::new();
        let change = create(
            &Catalog::default(),
            "create collection parts { id: u64 primary, region: u64 primary, value: i64, partition by (region) }",
        )
        .unwrap();
        apply(&mut store, &change);
        let catalog = reload(&store);
        assert_eq!(
            catalog.collection_str("parts").unwrap().partition_format,
            PARTITION_FORMAT_HASH
        );

        // The same catalog as a build before the partition slice wrote it: the
        // description has no partition_format field.
        let key = collection_key(1, COLLECTION_ENTRY, 0);
        let value = store.get(&key).expect("the description").clone();
        let (&format, body) = value.split_first().expect("a catalog entry");
        let mut description: serde_json::Value = serde_json::from_slice(body).unwrap();
        description
            .as_object_mut()
            .expect("a description object")
            .remove("partition_format");
        let mut legacy = vec![format];
        serde_json::to_writer(&mut legacy, &description).unwrap();
        store.insert(key, legacy);

        let catalog = reload(&store);
        let parts = catalog.collection_str("parts").unwrap();
        assert_eq!(
            parts.partition_by,
            parts.field("region").map(|field| field.id)
        );
        assert_eq!(parts.partition_format, PARTITION_FORMAT_LEGACY);
    }

    #[test]
    fn a_partition_field_outside_the_primary_key_is_refused() {
        let message = error(
            "create collection parts { id: u64 primary, region: u64 not_null, partition by (region) }",
        );
        assert!(message.contains("part of the primary key"), "{message}");
    }
}
