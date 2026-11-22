//! The HNSW graph behind a vector index.
//!
//! A vector index keeps two structures under the prefix of the index:
//!
//! * the exact entries of its vectors, one for each row that holds one
//!   ([`crate::vector_index`]), and
//! * one hierarchical navigable small-world graph for each distance metric,
//!   which answers a nearest-neighbor query without scanning every entry.
//!
//! The exact entries stay the source of truth. A search reads the graph to
//! choose the rows that it inspects, then reads the entry of every row it
//! returns and computes the distance from the entry again. A graph that
//! names a row without an entry, or whose node of a row disagrees with it,
//! is refused as damage instead of answered approximately. When the graph
//! cannot be used at all (a collection written before the graph existed, a
//! graph that was removed, or a recall check that falls below the policy),
//! the query falls back to the exact scan of the entries, so a vector index
//! always answers correctly.
//!
//! # The graph
//!
//! A node is keyed by the primary key of its row, so a node and the entry of
//! the row share a key suffix. The node holds the vector, the level of the
//! node, and the neighbors of each level from zero to its own level. The
//! level of a new node comes from a hash of its primary key, so rebuilding
//! an index from the same rows inserts them in the same order at the same
//! levels; the nodes are linked with the usual `ef_construction` search and
//! each link is made in both directions, with the list of a node pruned to
//! its bound.
//!
//! ```text
//! meta key   = <index prefix> 0x03 <metric tag>
//! meta value = 0x01 <metric tag> <dimensions: u32> <m: u16>
//!                   <ef_construction: u16> <max level: u8> <entry: option>
//!                   <count: u64> <crc32c: u32>
//! node key   = <index prefix> 0x02 <metric tag> <primary key bytes>
//! node value = 0x01 <metric tag> <level: u8> <flags: u8>
//!                   <dimensions: u32> <vector>
//!                   { <level size: u16> { <primary length: u16> <primary> } }
//!                   <crc32c: u32>
//! ```
//!
//! Both structures live in the data namespace, so the store versions them
//! with the rows and a statement writes them in its own batch. A crash can
//! therefore leave the graph and the entries at the same version, and a
//! point-in-time restore reads the graph of the sequence it restores.
//!
//! # Deletes and updates
//!
//! A row that is deleted leaves a tombstone node: the node keeps its vector
//! and its links, so a search can still travel through it, but it is never a
//! result. An update that keeps the primary key rewrites the node in place
//! and reconnects it; an update that moves the key tombstones the old node
//! and inserts the new one. A tombstone is never handed out as an answer,
//! and the exact entries decide whether a row exists at all.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BinaryHeap, HashMap, HashSet};
use std::fmt::Display;

use sha2::{Digest, Sha256};
use sonic_core::error::QueryError;
use sonic_core::{SonicError, SonicResult};
use sonic_storage::{BatchOperation, MAX_ENTRY_PAYLOAD, MAX_KEY_SIZE};

use crate::catalog::IndexSchema;
use crate::exec::{Budget, RowCodec};
use crate::store::Store;
use crate::vector_index::{MAX_DIMENSIONS, VectorMetric, decode_vector, expected_dimensions};

/// The neighbors that a node keeps above level zero, and the default that a
/// new graph is built with.
pub const M: usize = 16;
/// The neighbors that a node keeps at level zero.
pub const M0: usize = 2 * M;
/// The candidate list of an insertion.
pub const EF_CONSTRUCTION: usize = 100;
/// The smallest candidate list of a query.
pub const EF_SEARCH_MIN: usize = 64;
/// The largest candidate list of a query.
pub const MAX_EF_SEARCH: usize = 512;
/// The largest level that a node may reach.
pub const MAX_LEVEL: u8 = 16;
/// The smallest recall at `k` that the graph may answer with. A graph below
/// the floor is not answered with: the exact entries are used instead.
pub const RECALL_FLOOR: f64 = 0.90;
/// The number of entries up to which every graph answer is measured against
/// the exact answer and replaced when it falls below [`RECALL_FLOOR`].
pub const RECALL_GUARD_ENTRIES: u64 = 2_048;
/// The largest number of graph nodes that one query may read.
pub const MAX_GRAPH_VISITS: usize = 250_000;

/// The tag of the node entries under the prefix of a vector index.
const NODE_TAG: u8 = 0x02;
/// The tag of the meta entry under the prefix of a vector index.
const META_TAG: u8 = 0x03;
/// The version of the encoding of a node.
const NODE_FORMAT: u8 = 1;
/// The version of the encoding of a graph meta entry.
const META_FORMAT: u8 = 1;

fn damaged(name: &str, what: impl Display) -> SonicError {
    SonicError::Corruption(format!(
        "the HNSW graph of the vector index `{name}` is damaged: {what}; drop the index and \
         create it again"
    ))
}

fn metric_tag(metric: VectorMetric) -> u8 {
    match metric {
        VectorMetric::L2 => 0,
        VectorMetric::Cosine => 1,
    }
}

fn metric_of_tag(tag: u8) -> SonicResult<VectorMetric> {
    match tag {
        0 => Ok(VectorMetric::L2),
        1 => Ok(VectorMetric::Cosine),
        other => Err(SonicError::Corruption(format!(
            "an HNSW graph names the distance metric {other}, which this build does not know"
        ))),
    }
}

/// The metrics that a vector index maintains a graph for.
pub const METRICS: [VectorMetric; 2] = [VectorMetric::L2, VectorMetric::Cosine];

/// The key of the graph meta of `metric` under `prefix`.
pub fn meta_key(prefix: &[u8], metric: VectorMetric) -> Vec<u8> {
    let mut key = Vec::with_capacity(prefix.len() + 2);
    key.extend_from_slice(prefix);
    key.push(META_TAG);
    key.push(metric_tag(metric));
    key
}

/// The prefix of the nodes of `metric`.
pub fn node_prefix(prefix: &[u8], metric: VectorMetric) -> Vec<u8> {
    let mut key = Vec::with_capacity(prefix.len() + 2);
    key.extend_from_slice(prefix);
    key.push(NODE_TAG);
    key.push(metric_tag(metric));
    key
}

/// The key of the node of `primary` in the graph of `metric`.
pub fn node_key(prefix: &[u8], metric: VectorMetric, primary: &[u8]) -> Vec<u8> {
    let mut key = node_prefix(prefix, metric);
    key.extend_from_slice(primary);
    key
}

/// The primary key that a node key names.
pub fn node_primary<'a>(key: &'a [u8], prefix: &[u8], metric: VectorMetric) -> Option<&'a [u8]> {
    let node = node_prefix(prefix, metric);
    let primary = key.strip_prefix(node.as_slice())?;
    (!primary.is_empty()).then_some(primary)
}

/// A row that the graph found, with its distance.
pub type Neighbor = (f64, Vec<u8>);

/// The parameters and the root of one graph.
#[derive(Debug, Clone, PartialEq)]
pub struct GraphMeta {
    pub dimensions: u32,
    pub m: u16,
    pub ef_construction: u16,
    pub metric: VectorMetric,
    pub count: u64,
    pub entry: Option<Vec<u8>>,
    pub max_level: u8,
}

impl GraphMeta {
    /// An empty graph of `dimensions` with the default parameters.
    pub fn empty(dimensions: u32, metric: VectorMetric) -> GraphMeta {
        GraphMeta {
            dimensions,
            m: M as u16,
            ef_construction: EF_CONSTRUCTION as u16,
            metric,
            count: 0,
            entry: None,
            max_level: 0,
        }
    }
}

/// One node of the graph.
#[derive(Debug, Clone, PartialEq)]
pub struct Node {
    pub metric: VectorMetric,
    pub level: u8,
    pub deleted: bool,
    pub vector: Vec<f32>,
    pub neighbors: Vec<Vec<Vec<u8>>>,
}

impl Node {
    fn new(metric: VectorMetric, level: u8, vector: Vec<f32>) -> Node {
        Node {
            metric,
            level,
            deleted: false,
            vector,
            neighbors: vec![Vec::new(); usize::from(level) + 1],
        }
    }

    /// The bytes that the node takes, for the memory budget.
    fn size(&self) -> usize {
        24 + self.vector.len() * 4
            + self
                .neighbors
                .iter()
                .flatten()
                .map(|primary| primary.len() + 2)
                .sum::<usize>()
    }
}

/// Append `value` as a little-endian `u16`, refusing a value that does not
/// fit.
fn put_u16(out: &mut Vec<u8>, value: usize, what: &str) -> SonicResult<()> {
    let value = u16::try_from(value).map_err(|_| {
        SonicError::InvalidArgument(format!("{what} does not fit one HNSW graph entry"))
    })?;
    out.extend_from_slice(&value.to_le_bytes());
    Ok(())
}

/// The value of the meta entry of `meta`.
pub fn encode_meta(meta: &GraphMeta) -> SonicResult<Vec<u8>> {
    if meta.dimensions == 0 || meta.dimensions as usize > MAX_DIMENSIONS {
        return Err(SonicError::InvalidArgument(
            "an HNSW graph cannot describe vectors of that width".to_owned(),
        ));
    }
    if meta.m == 0 || meta.ef_construction == 0 || meta.max_level > MAX_LEVEL {
        return Err(SonicError::InvalidArgument(
            "an HNSW graph has parameters that this build cannot write".to_owned(),
        ));
    }
    let mut out = Vec::with_capacity(24);
    out.push(META_FORMAT);
    out.push(metric_tag(meta.metric));
    out.extend_from_slice(&meta.dimensions.to_le_bytes());
    out.extend_from_slice(&meta.m.to_le_bytes());
    out.extend_from_slice(&meta.ef_construction.to_le_bytes());
    out.push(meta.max_level);
    match &meta.entry {
        Some(entry) => {
            if entry.is_empty() || entry.len() > MAX_KEY_SIZE {
                return Err(SonicError::InvalidArgument(
                    "an HNSW entry point is not a primary key".to_owned(),
                ));
            }
            out.push(1);
            put_u16(&mut out, entry.len(), "a primary key")?;
            out.extend_from_slice(entry);
        }
        None => out.push(0),
    }
    out.extend_from_slice(&meta.count.to_le_bytes());
    out.extend_from_slice(&crc32c::crc32c(&out).to_le_bytes());
    Ok(out)
}

/// The meta that `value` holds, checked against the metric and the width of
/// the field that the graph indexes.
pub fn decode_meta(value: &[u8], metric: VectorMetric, dimensions: u32) -> SonicResult<GraphMeta> {
    if value.len() < 4 {
        return Err(SonicError::Corruption(
            "the meta entry of an HNSW graph is empty".to_owned(),
        ));
    }
    let (body, checksum) = value.split_at(value.len() - 4);
    let checksum = u32::from_le_bytes(checksum.try_into().expect("four bytes"));
    if crc32c::crc32c(body) != checksum {
        return Err(SonicError::Corruption(
            "the checksum of the meta entry of an HNSW graph does not match".to_owned(),
        ));
    }
    let mut reader = Reader::new(body);
    if reader.byte()? != META_FORMAT {
        return Err(SonicError::Corruption(
            "the meta entry of an HNSW graph has a version that this build does not read"
                .to_owned(),
        ));
    }
    let stored_metric = metric_of_tag(reader.byte()?)?;
    if stored_metric != metric {
        return Err(SonicError::Corruption(
            "the meta entry of an HNSW graph names another metric".to_owned(),
        ));
    }
    let stored_dimensions = reader.u32()?;
    if stored_dimensions != dimensions {
        return Err(SonicError::Corruption(format!(
            "the HNSW graph holds vectors of {stored_dimensions} dimensions, and its field holds \
             {dimensions}"
        )));
    }
    let m = reader.u16()?;
    let ef_construction = reader.u16()?;
    if m == 0 || ef_construction == 0 {
        return Err(SonicError::Corruption(
            "the meta entry of an HNSW graph names zero parameters".to_owned(),
        ));
    }
    let max_level = reader.byte()?;
    if max_level > MAX_LEVEL {
        return Err(SonicError::Corruption(
            "the meta entry of an HNSW graph names a level that this build cannot hold".to_owned(),
        ));
    }
    let entry = match reader.byte()? {
        0 => None,
        1 => {
            let length = reader.u16()? as usize;
            Some(reader.take(length)?.to_vec())
        }
        _ => {
            return Err(SonicError::Corruption(
                "the meta entry of an HNSW graph names no root".to_owned(),
            ));
        }
    };
    let count = reader.u64()?;
    if reader.remaining() != 0 {
        return Err(SonicError::Corruption(
            "the meta entry of an HNSW graph holds more than its fields".to_owned(),
        ));
    }
    if (count == 0) != entry.is_none() {
        return Err(SonicError::Corruption(
            "the meta entry of an HNSW graph disagrees about whether it holds a node".to_owned(),
        ));
    }
    Ok(GraphMeta {
        dimensions,
        m,
        ef_construction,
        metric,
        count,
        entry,
        max_level,
    })
}

/// The value of the node entry of `node`.
pub fn encode_node(node: &Node) -> SonicResult<Vec<u8>> {
    if node.level > MAX_LEVEL {
        return Err(SonicError::InvalidArgument(
            "an HNSW node reaches a level that this build cannot hold".to_owned(),
        ));
    }
    if node.vector.is_empty() || node.vector.len() > MAX_DIMENSIONS {
        return Err(SonicError::InvalidArgument(
            "an HNSW node has a vector that an index cannot hold".to_owned(),
        ));
    }
    if node.neighbors.len() != usize::from(node.level) + 1 {
        return Err(SonicError::InvalidArgument(
            "an HNSW node does not hold the levels that it names".to_owned(),
        ));
    }
    let mut out = Vec::with_capacity(16 + node.vector.len() * 4 + 64);
    out.push(NODE_FORMAT);
    out.push(metric_tag(node.metric));
    out.push(node.level);
    out.push(u8::from(node.deleted));
    out.extend_from_slice(&(node.vector.len() as u32).to_le_bytes());
    for value in &node.vector {
        out.extend_from_slice(&value.to_le_bytes());
    }
    for (level, neighbors) in node.neighbors.iter().enumerate() {
        let bound = if level == 0 { M0 } else { M };
        if neighbors.len() > bound {
            return Err(SonicError::InvalidArgument(format!(
                "an HNSW node holds {} neighbors at level {level}, more than {bound}",
                neighbors.len()
            )));
        }
        put_u16(&mut out, neighbors.len(), "a neighbor list")?;
        for primary in neighbors {
            if primary.is_empty() || primary.len() > MAX_KEY_SIZE {
                return Err(SonicError::InvalidArgument(
                    "an HNSW node names a neighbor that is not a primary key".to_owned(),
                ));
            }
            put_u16(&mut out, primary.len(), "a primary key")?;
            out.extend_from_slice(primary);
        }
    }
    out.extend_from_slice(&crc32c::crc32c(&out).to_le_bytes());
    if out.len() > MAX_ENTRY_PAYLOAD {
        return Err(SonicError::InvalidArgument(
            "an HNSW node takes more than one storage entry may hold".to_owned(),
        ));
    }
    Ok(out)
}

/// The node that `value` holds, checked against the shape of the index.
pub fn decode_node(value: &[u8], metric: VectorMetric, dimensions: u32) -> SonicResult<Node> {
    if value.len() < 12 {
        return Err(SonicError::Corruption(
            "the node entry of an HNSW graph is empty".to_owned(),
        ));
    }
    let (body, checksum) = value.split_at(value.len() - 4);
    let checksum = u32::from_le_bytes(checksum.try_into().expect("four bytes"));
    if crc32c::crc32c(body) != checksum {
        return Err(SonicError::Corruption(
            "the checksum of a node entry of an HNSW graph does not match".to_owned(),
        ));
    }
    let mut reader = Reader::new(body);
    if reader.byte()? != NODE_FORMAT {
        return Err(SonicError::Corruption(
            "a node entry of an HNSW graph has a version that this build does not read".to_owned(),
        ));
    }
    let stored_metric = metric_of_tag(reader.byte()?)?;
    if stored_metric != metric {
        return Err(SonicError::Corruption(
            "a node entry of an HNSW graph belongs to another metric".to_owned(),
        ));
    }
    let level = reader.byte()?;
    if level > MAX_LEVEL {
        return Err(SonicError::Corruption(
            "a node entry of an HNSW graph reaches a level that this build cannot hold".to_owned(),
        ));
    }
    let deleted = match reader.byte()? {
        0 => false,
        1 => true,
        _ => {
            return Err(SonicError::Corruption(
                "a node entry of an HNSW graph has an unknown flag".to_owned(),
            ));
        }
    };
    let stored_dimensions = reader.u32()?;
    if stored_dimensions != dimensions || stored_dimensions == 0 {
        return Err(SonicError::Corruption(format!(
            "a node of the HNSW graph holds {stored_dimensions} dimensions, and its field holds \
             {dimensions}"
        )));
    }
    let mut vector = Vec::with_capacity(stored_dimensions as usize);
    for _ in 0..stored_dimensions {
        vector.push(f32::from_le_bytes(
            reader.take(4)?.try_into().expect("four bytes"),
        ));
    }
    let mut neighbors = Vec::with_capacity(usize::from(level) + 1);
    for at in 0..=level {
        let count = reader.u16()? as usize;
        let bound = if at == 0 { M0 } else { M };
        if count > bound {
            return Err(SonicError::Corruption(format!(
                "a node of the HNSW graph holds {count} neighbors at level {at}, more than {bound}"
            )));
        }
        let mut list = Vec::with_capacity(count);
        for _ in 0..count {
            let length = reader.u16()? as usize;
            if length == 0 {
                return Err(SonicError::Corruption(
                    "a node of the HNSW graph names an empty neighbor".to_owned(),
                ));
            }
            list.push(reader.take(length)?.to_vec());
        }
        neighbors.push(list);
    }
    if reader.remaining() != 0 {
        return Err(SonicError::Corruption(
            "a node entry of an HNSW graph holds more than its fields".to_owned(),
        ));
    }
    Ok(Node {
        metric,
        level,
        deleted,
        vector,
        neighbors,
    })
}

/// The meta of the graph of `metric`, or `None` when the index holds none.
pub fn meta_of(
    store: &dyn Store,
    codec: &RowCodec,
    index: &IndexSchema,
    metric: VectorMetric,
) -> SonicResult<Option<GraphMeta>> {
    let prefix = codec.index_prefix_of(index.id);
    let dimensions = expected_dimensions(codec, index)?;
    match store.get(&meta_key(&prefix, metric))? {
        Some(value) => decode_meta(&value, metric, dimensions)
            .map(Some)
            .map_err(|error| damaged(&index.name, error)),
        None => Ok(None),
    }
}

/// A small reader over an encoded value that never panics on damaged bytes.
struct Reader<'a> {
    input: &'a [u8],
}

impl<'a> Reader<'a> {
    fn new(input: &'a [u8]) -> Reader<'a> {
        Reader { input }
    }

    fn remaining(&self) -> usize {
        self.input.len()
    }

    fn take(&mut self, length: usize) -> SonicResult<&'a [u8]> {
        if self.input.len() < length {
            return Err(SonicError::Corruption(
                "an HNSW graph entry ends inside a field".to_owned(),
            ));
        }
        let (head, rest) = self.input.split_at(length);
        self.input = rest;
        Ok(head)
    }

    fn byte(&mut self) -> SonicResult<u8> {
        Ok(self.take(1)?[0])
    }

    fn u16(&mut self) -> SonicResult<u16> {
        Ok(u16::from_le_bytes(
            self.take(2)?.try_into().expect("two bytes"),
        ))
    }

    fn u32(&mut self) -> SonicResult<u32> {
        Ok(u32::from_le_bytes(
            self.take(4)?.try_into().expect("four bytes"),
        ))
    }

    fn u64(&mut self) -> SonicResult<u64> {
        Ok(u64::from_le_bytes(
            self.take(8)?.try_into().expect("eight bytes"),
        ))
    }
}

/// The order of candidates: nearest first, and the primary key breaks a tie
/// so that two runs of the same query agree.
#[derive(Debug, Clone)]
struct Scored {
    distance: f64,
    primary: Vec<u8>,
}

impl PartialEq for Scored {
    fn eq(&self, other: &Scored) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for Scored {}

impl PartialOrd for Scored {
    fn partial_cmp(&self, other: &Scored) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Scored {
    fn cmp(&self, other: &Scored) -> Ordering {
        self.distance
            .total_cmp(&other.distance)
            .then_with(|| self.primary.cmp(&other.primary))
    }
}

/// A node that a search has read, with its vector, so that the selection of
/// neighbors does not read it again.
#[derive(Debug, Clone)]
struct Visited {
    distance: f64,
    primary: Vec<u8>,
    vector: Vec<f32>,
}

/// One graph of one metric, opened over a store.
///
/// A table opened for a write does not carry a budget and does not charge
/// visits; a table opened for a query carries the budget of the statement,
/// charges every node it reads, and stops at [`MAX_GRAPH_VISITS`].
pub struct Table<'a> {
    name: String,
    prefix: Vec<u8>,
    metric: VectorMetric,
    dimensions: u32,
    meta: GraphMeta,
    store: Option<&'a dyn Store>,
    budget: Option<&'a Budget>,
    pending: BTreeMap<Vec<u8>, Node>,
    cache: HashMap<Vec<u8>, Node>,
    visits: usize,
    saw_nan: bool,
}

impl<'a> Table<'a> {
    /// Open the graph of `metric` of `index`, or `None` when the index holds
    /// no graph for it.
    pub fn load(
        store: &'a dyn Store,
        codec: &RowCodec,
        index: &IndexSchema,
        metric: VectorMetric,
    ) -> SonicResult<Option<Table<'a>>> {
        let dimensions = expected_dimensions(codec, index)?;
        let prefix = codec.index_prefix_of(index.id);
        let Some(value) = store.get(&meta_key(&prefix, metric))? else {
            return Ok(None);
        };
        let meta =
            decode_meta(&value, metric, dimensions).map_err(|error| damaged(&index.name, error))?;
        Ok(Some(Table {
            name: index.name.clone(),
            prefix,
            metric,
            dimensions,
            meta,
            store: Some(store),
            budget: None,
            pending: BTreeMap::new(),
            cache: HashMap::new(),
            visits: 0,
            saw_nan: false,
        }))
    }

    /// Open the graph of `metric` for a query, with the budget of the
    /// statement.
    pub fn search_table(
        store: &'a dyn Store,
        codec: &RowCodec,
        index: &IndexSchema,
        metric: VectorMetric,
        budget: &'a Budget,
    ) -> SonicResult<Option<Table<'a>>> {
        let mut table = Table::load(store, codec, index, metric)?;
        if let Some(table) = &mut table {
            table.budget = Some(budget);
        }
        Ok(table)
    }

    /// An empty graph of `dimensions` that no store backs. It is used to
    /// build an index from the rows that already exist.
    pub fn empty(prefix: Vec<u8>, dimensions: u32, metric: VectorMetric) -> Table<'static> {
        Table {
            name: String::new(),
            prefix,
            metric,
            dimensions,
            meta: GraphMeta::empty(dimensions, metric),
            store: None,
            budget: None,
            pending: BTreeMap::new(),
            cache: HashMap::new(),
            visits: 0,
            saw_nan: false,
        }
    }

    /// The parameters of the graph that this table opened.
    pub fn meta(&self) -> &GraphMeta {
        &self.meta
    }

    /// The metric of the graph.
    pub fn metric(&self) -> VectorMetric {
        self.metric
    }

    /// The nodes that this table has changed, in a stable order.
    pub fn operations(&self) -> SonicResult<Vec<BatchOperation>> {
        let mut operations = Vec::with_capacity(self.pending.len() + 1);
        let value = encode_meta(&self.meta).map_err(|error| damaged(&self.name, error))?;
        check_entry(
            &meta_key(&self.prefix, self.metric),
            &value,
            "the meta of an HNSW graph",
        )?;
        operations.push(BatchOperation::Put {
            key: meta_key(&self.prefix, self.metric),
            value,
        });
        for (primary, node) in &self.pending {
            let key = node_key(&self.prefix, self.metric, primary);
            let value = encode_node(node).map_err(|error| damaged(&self.name, error))?;
            check_entry(&key, &value, "a node of an HNSW graph")?;
            operations.push(BatchOperation::Put { key, value });
        }
        Ok(operations)
    }

    /// Whether this table holds a graph at all.
    pub fn holds_graph(&self) -> bool {
        self.meta.count > 0 || self.meta.entry.is_some()
    }

    // -------------------------------------------------------------- nodes

    fn node(&mut self, primary: &[u8]) -> SonicResult<Option<Node>> {
        if let Some(node) = self.cache.get(primary) {
            return Ok(Some(node.clone()));
        }
        if let Some(node) = self.pending.get(primary) {
            self.cache.insert(primary.to_vec(), node.clone());
            return Ok(Some(node.clone()));
        }
        let Some(store) = self.store else {
            return Ok(None);
        };
        if let Some(budget) = self.budget {
            budget.check_deadline()?;
            self.visits = self.visits.saturating_add(1);
            if self.visits > MAX_GRAPH_VISITS {
                return Err(QueryError::ResourceBudgetExceeded(format!(
                    "the nearest-neighbor search read more than the {MAX_GRAPH_VISITS} graph nodes \
                     that one query may read"
                ))
                .into());
            }
        }
        let key = node_key(&self.prefix, self.metric, primary);
        let Some(value) = store.get(&key)? else {
            return Ok(None);
        };
        let node = decode_node(&value, self.metric, self.dimensions)
            .map_err(|error| damaged(&self.name, error))?;
        if node.vector.iter().any(|value| value.is_nan()) {
            self.saw_nan = true;
        }
        if let Some(budget) = self.budget {
            budget.take(node.size().saturating_add(primary.len()))?;
        }
        self.cache.insert(primary.to_vec(), node.clone());
        Ok(Some(node))
    }

    fn required(&mut self, primary: &[u8]) -> SonicResult<Node> {
        self.node(primary)?.ok_or_else(|| {
            damaged(
                &self.name,
                format!("it names the node {primary:?}, which the store does not hold"),
            )
        })
    }

    fn put(&mut self, primary: Vec<u8>, node: Node) {
        self.cache.insert(primary.clone(), node.clone());
        self.pending.insert(primary, node);
    }

    fn distance(&self, a: &[f32], b: &[f32]) -> f64 {
        self.metric.distance(a, b)
    }

    // ---------------------------------------------------------- insertion

    /// Insert `vector` as the node of `primary`, or replace the node that the
    /// primary already has.
    pub fn insert(&mut self, primary: &[u8], vector: Vec<f32>) -> SonicResult<()> {
        if vector.len() != self.dimensions as usize {
            return Err(QueryError::TypeError(format!(
                "a vector of {} dimensions cannot be written to the HNSW graph of `{}`, which \
                 holds {} dimensions",
                vector.len(),
                self.name,
                self.dimensions
            ))
            .into());
        }
        if vector.iter().any(|value| value.is_nan()) {
            self.saw_nan = true;
        }
        let existing = self.node(primary)?;
        let (level, was_live) = match &existing {
            Some(node) => (node.level, !node.deleted),
            None => (level_for(primary, self.metric), false),
        };
        // A node that existed keeps its level: another node may point to it
        // at that level, and lowering it would make that link invalid.
        let mut node = Node::new(self.metric, level, vector.clone());
        if existing.is_none() {
            // A reverse link is written before the node that it names is
            // connected. Store the empty node first, so that pruning a
            // neighbor's list can read it; the finished node replaces it at
            // the end of the insert.
            self.put(primary.to_vec(), node.clone());
        }
        if self.meta.entry.is_none() || self.meta.count == 0 {
            self.meta.entry = Some(primary.to_vec());
            self.meta.max_level = level;
            self.meta.count = 1;
            self.put(primary.to_vec(), node);
            return Ok(());
        }
        let mut entry = self
            .meta
            .entry
            .clone()
            .expect("the graph of a non-zero count has an entry");
        let entry_level = self.meta.max_level;

        // Greedy descent to the level of the new node.
        let mut layer = entry_level;
        while layer > level {
            entry = self.greedy(&vector, &entry, layer)?;
            layer -= 1;
        }

        // Connect the new node at every level it reaches.
        let lowest = level.min(entry_level);
        for at in (0..=lowest).rev() {
            let candidates =
                self.search_layer(&vector, &entry, EF_CONSTRUCTION, at, Some(primary))?;
            let selected = self.select(&candidates, M, primary);
            node.neighbors[usize::from(at)] = selected.clone();
            for neighbor in &selected {
                self.connect(neighbor, primary, at)?;
            }
            if let Some(first) = candidates.first() {
                entry = first.primary.clone();
            }
        }
        if level > self.meta.max_level {
            self.meta.entry = Some(primary.to_vec());
            self.meta.max_level = level;
        }
        if !was_live {
            self.meta.count = self.meta.count.saturating_add(1);
        }
        self.put(primary.to_vec(), node);
        Ok(())
    }

    /// Tombstone the node of `primary`, keeping its links so that a search
    /// can still travel through it.
    pub fn delete(&mut self, primary: &[u8]) -> SonicResult<()> {
        let Some(mut node) = self.node(primary)? else {
            return Err(damaged(
                &self.name,
                format!("a row with the primary key {primary:?} has no graph node"),
            ));
        };
        if node.deleted {
            return Ok(());
        }
        node.deleted = true;
        self.put(primary.to_vec(), node);
        self.meta.count = self.meta.count.saturating_sub(1);
        // The entry stays, even at a count of zero: the tombstone still
        // routes a later insert through the part of the graph that exists.
        Ok(())
    }

    fn greedy(&mut self, query: &[f32], start: &[u8], level: u8) -> SonicResult<Vec<u8>> {
        let node = self.required(start)?;
        if node.level < level {
            return Err(damaged(
                &self.name,
                format!(
                    "the node {:?} has level {} but the graph searched level {level}",
                    start, node.level
                ),
            ));
        }
        let mut current = start.to_vec();
        let mut distance = self.distance(query, &node.vector);
        loop {
            let node = self.required(&current)?;
            let mut best = current.clone();
            let mut best_distance = distance;
            for neighbor in &node.neighbors[usize::from(level)] {
                let other = self.required(neighbor)?;
                let candidate = self.distance(query, &other.vector);
                if candidate < best_distance
                    || (candidate == best_distance && neighbor.as_slice() < best.as_slice())
                {
                    best = neighbor.clone();
                    best_distance = candidate;
                }
            }
            if best == current {
                return Ok(current);
            }
            current = best;
            distance = best_distance;
        }
    }

    /// The `ef` closest nodes to `query` at `level`, nearest first. Deleted
    /// nodes are travelled through but never returned.
    fn search_layer(
        &mut self,
        query: &[f32],
        entry: &[u8],
        ef: usize,
        level: u8,
        exclude: Option<&[u8]>,
    ) -> SonicResult<Vec<Visited>> {
        let ef = ef.max(1);
        let entry_node = self.required(entry)?;
        if entry_node.level < level {
            return Err(damaged(
                &self.name,
                format!(
                    "the entry node {entry:?} has level {} but the graph searched level {level}",
                    entry_node.level
                ),
            ));
        }
        let mut visited: HashSet<Vec<u8>> = HashSet::new();
        visited.insert(entry.to_vec());
        let mut candidates: BinaryHeap<std::cmp::Reverse<Scored>> = BinaryHeap::new();
        let mut results: BinaryHeap<Scored> = BinaryHeap::new();
        let entry_distance = self.distance(query, &entry_node.vector);
        let entry_score = Scored {
            distance: entry_distance,
            primary: entry.to_vec(),
        };
        let excluded = exclude.is_some_and(|exclude| exclude == entry);
        if !excluded {
            candidates.push(std::cmp::Reverse(entry_score.clone()));
            if !entry_node.deleted {
                results.push(entry_score);
            }
        }
        while let Some(std::cmp::Reverse(current)) = candidates.pop() {
            if results.len() >= ef
                && let Some(farthest) = results.peek()
                && current > *farthest
            {
                break;
            }
            let node = self.required(&current.primary)?;
            for neighbor in node.neighbors[usize::from(level)].clone() {
                if !visited.insert(neighbor.clone()) {
                    continue;
                }
                if exclude.is_some_and(|exclude| exclude == neighbor.as_slice()) {
                    continue;
                }
                let other = self.required(&neighbor)?;
                let distance = self.distance(query, &other.vector);
                let farther_than_results = results.len() >= ef
                    && results
                        .peek()
                        .is_some_and(|farthest| distance > farthest.distance);
                if !farther_than_results {
                    let score = Scored {
                        distance,
                        primary: neighbor,
                    };
                    candidates.push(std::cmp::Reverse(score.clone()));
                    if !other.deleted {
                        results.push(score);
                        if results.len() > ef {
                            results.pop();
                        }
                    }
                }
            }
        }
        let mut ordered: Vec<Scored> = results.into_vec();
        ordered.sort_unstable();
        let mut visited = Vec::with_capacity(ordered.len());
        for score in ordered {
            let node = self.required(&score.primary)?;
            visited.push(Visited {
                distance: score.distance,
                primary: score.primary,
                vector: node.vector,
            });
        }
        Ok(visited)
    }

    /// Choose up to `m` neighbors among `candidates`, nearest first, and
    /// prefer a diverse set: a candidate that is closer to an already chosen
    /// neighbor than to the query is skipped. The remaining places are
    /// filled with the nearest candidates, so a sparse region still links.
    fn select(&self, candidates: &[Visited], m: usize, exclude: &[u8]) -> Vec<Vec<u8>> {
        if m == 0 {
            return Vec::new();
        }
        let mut selected: Vec<&Visited> = Vec::with_capacity(m.min(candidates.len()));
        for candidate in candidates {
            if selected.len() >= m {
                break;
            }
            if candidate.primary == exclude {
                continue;
            }
            if selected
                .iter()
                .any(|chosen| chosen.primary == candidate.primary)
            {
                continue;
            }
            let close_to_another = selected.iter().any(|chosen| {
                self.distance(&candidate.vector, &chosen.vector) < candidate.distance
            });
            if !close_to_another {
                selected.push(candidate);
            }
        }
        if selected.len() < m {
            for candidate in candidates {
                if selected.len() >= m {
                    break;
                }
                if candidate.primary == exclude
                    || selected
                        .iter()
                        .any(|chosen| chosen.primary == candidate.primary)
                {
                    continue;
                }
                selected.push(candidate);
            }
        }
        selected
            .into_iter()
            .map(|candidate| candidate.primary.clone())
            .collect()
    }

    /// Add the reverse link of a new node to `neighbor`, pruning the list of
    /// the neighbor to its bound.
    fn connect(&mut self, neighbor: &[u8], new: &[u8], level: u8) -> SonicResult<()> {
        if neighbor == new {
            return Ok(());
        }
        let Some(mut node) = self.node(neighbor)? else {
            return Err(damaged(
                &self.name,
                format!("it links the node {neighbor:?}, which the store does not hold"),
            ));
        };
        if usize::from(level) >= node.neighbors.len() {
            return Err(damaged(
                &self.name,
                format!(
                    "it links the node {neighbor:?} at level {level}, and the node reaches a \
                     lower level"
                ),
            ));
        }
        let mut list = node.neighbors[usize::from(level)].clone();
        if list.iter().any(|existing| existing == new) {
            return Ok(());
        }
        list.push(new.to_vec());
        let bound = if level == 0 { M0 } else { M };
        if list.len() > bound {
            let vector = node.vector.clone();
            let mut scored = Vec::with_capacity(list.len());
            for other in &list {
                let other_node = self.required(other)?;
                scored.push((self.distance(&vector, &other_node.vector), other.clone()));
            }
            scored.sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
            list = scored
                .into_iter()
                .take(bound)
                .map(|(_, primary)| primary)
                .collect();
        }
        node.neighbors[usize::from(level)] = list;
        self.put(neighbor.to_vec(), node);
        Ok(())
    }

    // ------------------------------------------------------------- search

    /// The exact candidates of `query` in the graph, nearest first. `None`
    /// means that the graph cannot answer and the entries have to be
    /// scanned.
    pub fn search(&mut self, query: &[f32], k: usize) -> SonicResult<Option<Vec<Neighbor>>> {
        if query.len() != self.dimensions as usize {
            return Err(QueryError::TypeError(format!(
                "the query vector has {} dimensions, and the HNSW graph holds {}",
                query.len(),
                self.dimensions
            ))
            .into());
        }
        if query.iter().any(|value| value.is_nan()) {
            return Ok(None);
        }
        if self.meta.count == 0 {
            // An empty graph must have no entry. A graph that says it holds
            // no node while entries exist lost its nodes.
            if self.meta.entry.is_some() {
                return Err(damaged(
                    &self.name,
                    "its meta entry holds an entry point but no node",
                ));
            }
            if self.flat_count()? > 0 {
                return Err(damaged(
                    &self.name,
                    "it holds no graph node while the index holds exact entries",
                ));
            }
            return Ok(Some(Vec::new()));
        }
        let Some(entry) = self.meta.entry.clone() else {
            return Err(damaged(
                &self.name,
                "its meta entry holds nodes but no entry point",
            ));
        };
        if self.meta.max_level > MAX_LEVEL {
            return Err(damaged(
                &self.name,
                "its entry point reaches a level that this build cannot hold",
            ));
        }
        // The entry node must exist. It may be a tombstone: it is still the
        // root through which the rest of the graph is reached.
        let entry_node = self.required(&entry)?;
        if entry_node.level != self.meta.max_level {
            return Err(damaged(
                &self.name,
                format!(
                    "its entry node has level {} but the meta entry says {}",
                    entry_node.level, self.meta.max_level
                ),
            ));
        }
        let ef = ef_search(k);
        let mut current = entry.clone();
        let mut level = self.meta.max_level;
        while level > 0 {
            current = self.greedy(query, &current, level)?;
            level -= 1;
        }
        let candidates = self.search_layer(query, &current, ef, 0, None)?;
        if self.saw_nan {
            // The exact scan orders NaN distances by their bits; a graph
            // comparison cannot be trusted to agree with it.
            return Ok(None);
        }
        let mut rows: Vec<(f64, Vec<u8>)> = candidates
            .into_iter()
            .map(|candidate| (candidate.distance, candidate.primary))
            .collect();
        rows.truncate(k);
        // Every answer is checked against the exact entry of the row: a node
        // that a delete or a crash left behind must not become a result, and
        // the distance must be the one that the exact scan computes.
        for (distance, primary) in &rows {
            let entry_key = entry_vector_key(&self.prefix, primary);
            let Some(value) = self
                .store
                .expect("a search table has a store")
                .get(&entry_key)?
            else {
                return Err(damaged(
                    &self.name,
                    format!("it returns the row {primary:?}, which holds no exact entry"),
                ));
            };
            let vector = decode_vector(&value).map_err(|error| damaged(&self.name, error))?;
            if vector.len() != query.len() {
                return Err(damaged(
                    &self.name,
                    format!("the exact entry of {primary:?} has the wrong width"),
                ));
            }
            let exact = self.distance(query, &vector);
            if exact.total_cmp(distance) != Ordering::Equal {
                return Err(damaged(
                    &self.name,
                    format!("the distance of the row {primary:?} disagrees with its exact entry"),
                ));
            }
            if exact.is_nan() {
                return Ok(None);
            }
        }
        if rows.len() < k.min(self.meta.count as usize) {
            // The graph lost the path to a node. The exact scan is the only
            // answer that can be trusted to hold every nearer row.
            return Ok(None);
        }
        Ok(Some(rows))
    }

    /// The number of exact entries, read only when a zero count has to be
    /// confirmed.
    fn flat_count(&self) -> SonicResult<usize> {
        let Some(store) = self.store else {
            return Ok(0);
        };
        let prefix = entries_prefix_from(&self.prefix);
        let end = crate::catalog::prefix_end(&prefix);
        let batch = store.scan_batch(&prefix, end.as_deref(), 1)?;
        Ok(batch.entries.len())
    }
}

fn entries_prefix_from(index_prefix: &[u8]) -> Vec<u8> {
    let mut prefix = index_prefix.to_vec();
    prefix.push(0x01);
    prefix
}

fn entry_vector_key(index_prefix: &[u8], primary: &[u8]) -> Vec<u8> {
    let mut key = entries_prefix_from(index_prefix);
    key.extend_from_slice(primary);
    key
}

fn check_entry(key: &[u8], value: &[u8], what: &str) -> SonicResult<()> {
    if key.len() > MAX_KEY_SIZE {
        return Err(SonicError::InvalidArgument(format!(
            "the key of {what} takes {} bytes, more than a key may",
            key.len()
        )));
    }
    if key.first() == Some(&crate::catalog::DATA_NAMESPACE) {
        if value.len() > crate::versioned::MAX_CHUNKED_VALUE {
            return Err(SonicError::InvalidArgument(format!(
                "{what} takes {} bytes, more than one version may store",
                value.len()
            )));
        }
    } else if key.len() + value.len() > MAX_ENTRY_PAYLOAD {
        return Err(SonicError::InvalidArgument(format!(
            "{what} takes {} bytes, more than one entry may hold",
            key.len() + value.len()
        )));
    }
    Ok(())
}

/// The candidate list of a query for `k` rows.
pub fn ef_search(k: usize) -> usize {
    k.saturating_mul(2).clamp(EF_SEARCH_MIN, MAX_EF_SEARCH)
}

/// The level of a new node, from a hash of its primary key, its index, and
/// its metric. The same row therefore lands at the same level on every
/// rebuild, and the levels are bounded.
pub fn level_for(primary: &[u8], metric: VectorMetric) -> u8 {
    let mut digest = Sha256::new();
    digest.update(b"sonicdb-hnsw-level-v1");
    digest.update([metric_tag(metric)]);
    digest.update(primary);
    let bytes = digest.finalize();
    let bits = u64::from_le_bytes(bytes[..8].try_into().expect("eight bytes"));
    // A uniform number in (0, 1), from the high 53 bits, which an f64
    // represents exactly.
    let unit = ((bits >> 11) as f64 + 1.0) / ((1u64 << 53) as f64 + 1.0);
    let scale = 1.0 / (M as f64).ln();
    let level = (-unit.ln() * scale).floor();
    if !level.is_finite() {
        return 0;
    }
    level.clamp(0.0, f64::from(MAX_LEVEL)) as u8
}

/// Everything that one statement changed in the graphs of one collection.
#[derive(Default)]
pub struct GraphUpdates<'a> {
    tables: BTreeMap<(u16, u8), Table<'a>>,
    /// The (index, metric) pairs that hold no graph, so that the entries of
    /// a collection written before the graph existed are not read again for
    /// every row of the statement.
    disabled: HashSet<(u16, u8)>,
}

impl<'a> GraphUpdates<'a> {
    /// Whether no graph has been touched.
    pub fn is_empty(&self) -> bool {
        self.tables.is_empty()
    }

    fn table(
        &mut self,
        store: &'a dyn Store,
        codec: &RowCodec,
        index: &IndexSchema,
        metric: VectorMetric,
    ) -> SonicResult<Option<&mut Table<'a>>> {
        let key = (index.id, metric_tag(metric));
        if self.disabled.contains(&key) {
            return Ok(None);
        }
        if !self.tables.contains_key(&key) {
            let table = match Table::load(store, codec, index, metric)? {
                Some(table) => table,
                None => {
                    // A collection that predates the graph, or a collection
                    // whose graph was removed, keeps its exact entries only.
                    // An index with no entry at all is new, so it starts an
                    // empty graph now.
                    let prefix = codec.index_prefix_of(index.id);
                    let dimensions = expected_dimensions(codec, index)?;
                    let end = crate::catalog::prefix_end(&entries_prefix_from(&prefix));
                    let entries =
                        store.scan_batch(&entries_prefix_from(&prefix), end.as_deref(), 1)?;
                    if entries.entries.is_empty() {
                        Table::empty(prefix, dimensions, metric)
                    } else {
                        log::warn!(
                            "the vector index `{}` holds entries but no HNSW graph; its writes \
                             keep the exact entries only until it is rebuilt",
                            index.name
                        );
                        self.disabled.insert(key);
                        return Ok(None);
                    }
                }
            };
            self.tables.insert(key, table);
        }
        Ok(self.tables.get_mut(&key))
    }

    /// Insert or replace the node of `primary` in every graph of `index`.
    pub fn upsert(
        &mut self,
        store: &'a dyn Store,
        codec: &RowCodec,
        index: &IndexSchema,
        primary: &[u8],
        vector: &[f32],
    ) -> SonicResult<()> {
        for metric in METRICS {
            if let Some(table) = self.table(store, codec, index, metric)? {
                table.insert(primary, vector.to_vec())?;
            }
        }
        Ok(())
    }

    /// Tombstone the node of `primary` in every graph of `index`.
    pub fn delete(
        &mut self,
        store: &'a dyn Store,
        codec: &RowCodec,
        index: &IndexSchema,
        primary: &[u8],
    ) -> SonicResult<()> {
        for metric in METRICS {
            if let Some(table) = self.table(store, codec, index, metric)? {
                table.delete(primary)?;
            }
        }
        Ok(())
    }

    /// The operations that store every change of the statement.
    pub fn operations(&self) -> SonicResult<Vec<BatchOperation>> {
        let mut operations = Vec::new();
        for table in self.tables.values() {
            operations.extend(table.operations()?);
        }
        Ok(operations)
    }

    /// The graphs that this statement holds, for diagnostics and tests.
    pub fn tables(&self) -> impl Iterator<Item = &Table<'a>> {
        self.tables.values()
    }
}

/// Build the graph of one metric from a set of nodes that do not exist in a
/// store yet.
pub struct Builder {
    table: Table<'static>,
}

impl Builder {
    /// A builder of an empty graph of `dimensions`.
    pub fn new(prefix: Vec<u8>, dimensions: u32, metric: VectorMetric) -> Builder {
        Builder {
            table: Table::empty(prefix, dimensions, metric),
        }
    }

    /// Insert one node. The nodes are inserted in the order in which they
    /// are given, so a build is deterministic.
    pub fn insert(&mut self, primary: Vec<u8>, vector: Vec<f32>) -> SonicResult<()> {
        self.table.insert(&primary, vector)
    }

    /// The parameters and the nodes of the graph that was built.
    pub fn finish(self) -> SonicResult<(GraphMeta, Vec<BatchOperation>)> {
        let meta = self.table.meta.clone();
        Ok((meta, self.table.operations()?))
    }
}

/// The distance of a vector from a query under `metric`, or `None` when a
/// NaN makes the comparison unusable.
pub fn distance(metric: VectorMetric, a: &[f32], b: &[f32]) -> Option<f64> {
    let distance = metric.distance(a, b);
    (!distance.is_nan()).then_some(distance)
}

/// The recall of `graph` against `exact`, both lists of primary keys in
/// ascending distance.
pub fn recall(graph: &[(f64, Vec<u8>)], exact: &[(f64, Vec<u8>)], k: usize) -> f64 {
    let wanted: HashSet<&[u8]> = exact
        .iter()
        .take(k)
        .map(|(_, primary)| primary.as_slice())
        .collect();
    if wanted.is_empty() {
        return 1.0;
    }
    let found = graph
        .iter()
        .take(k)
        .filter(|(_, primary)| wanted.contains(primary.as_slice()))
        .count();
    found as f64 / wanted.len() as f64
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(primary: &[u8], vector: &[f32], level: u8) -> Node {
        let mut node = Node::new(VectorMetric::L2, level, vector.to_vec());
        node.neighbors[0] = vec![primary.to_vec()];
        node
    }

    #[test]
    fn a_node_round_trips_with_its_neighbors() {
        let mut value = node(&[7, 9], &[1.0, -2.0, 0.5], 1);
        value.neighbors[1] = vec![vec![3]];
        let encoded = encode_node(&value).unwrap();
        assert_eq!(decode_node(&encoded, VectorMetric::L2, 3).unwrap(), value);
    }

    #[test]
    fn a_damaged_node_is_refused() {
        let value = encode_node(&node(&[1], &[1.0, 2.0], 0)).unwrap();
        for length in 0..value.len() {
            assert!(decode_node(&value[..length], VectorMetric::L2, 2).is_err());
        }
        for index in 0..value.len() {
            for flip in [0x01u8, 0x80, 0xFF] {
                let mut damaged = value.clone();
                damaged[index] ^= flip;
                let _ = decode_node(&damaged, VectorMetric::L2, 2);
            }
        }
        assert!(decode_node(&value, VectorMetric::L2, 3).is_err());
        assert!(decode_node(&value, VectorMetric::Cosine, 2).is_err());
    }

    #[test]
    fn the_meta_round_trips() {
        let mut meta = GraphMeta::empty(4, VectorMetric::Cosine);
        assert!(decode_meta(&encode_meta(&meta).unwrap(), VectorMetric::Cosine, 4).is_ok());
        meta.count = 1;
        meta.entry = Some(vec![1, 2, 3]);
        meta.max_level = 2;
        let encoded = encode_meta(&meta).unwrap();
        assert_eq!(
            decode_meta(&encoded, VectorMetric::Cosine, 4).unwrap(),
            meta
        );
        let mut damaged = encoded.clone();
        damaged[0] = META_FORMAT + 1;
        assert!(decode_meta(&damaged, VectorMetric::Cosine, 4).is_err());
        assert!(decode_meta(&encoded, VectorMetric::L2, 4).is_err());
        assert!(decode_meta(&encoded, VectorMetric::Cosine, 5).is_err());
    }

    #[test]
    fn the_levels_are_bounded_and_repeatable() {
        let mut counts = [0usize; 17];
        for index in 0..20_000u64 {
            let primary = index.to_le_bytes();
            let level = level_for(&primary, VectorMetric::L2);
            assert!(level <= MAX_LEVEL);
            assert_eq!(level, level_for(&primary, VectorMetric::L2));
            counts[usize::from(level)] += 1;
        }
        assert!(counts[0] > counts[1], "{counts:?}");
        assert!(counts[1] > counts[2], "{counts:?}");
        assert!(counts[16] < 100, "{counts:?}");
    }

    #[test]
    fn the_candidate_list_follows_k_and_the_bound() {
        assert_eq!(ef_search(1), EF_SEARCH_MIN);
        assert_eq!(ef_search(10), EF_SEARCH_MIN);
        assert_eq!(ef_search(100), 200);
        assert_eq!(ef_search(usize::MAX), MAX_EF_SEARCH);
    }

    #[test]
    fn recall_counts_the_exact_rows_that_were_found() {
        let exact = vec![(0.1, vec![1u8]), (0.2, vec![2]), (0.3, vec![3])];
        assert_eq!(recall(&exact[..2], &exact, 3), 2.0 / 3.0);
        assert_eq!(recall(&exact, &exact, 3), 1.0);
        assert_eq!(recall(&[], &exact, 3), 0.0);
    }
}
