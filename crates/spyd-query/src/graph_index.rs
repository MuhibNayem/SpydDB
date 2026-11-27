//! A persistent bidirectional index over the edges of a graph.
//!
//! A graph is a collection whose rows are edges, which buys it every property
//! the table has (`MVCC`, `SSI`, replication, backup, PITR, RBAC, and tenant
//! scoping). Storing adjacency entries beside the rows inside `DATA_NAMESPACE`
//! lets graph traversals, `degree`, `shortest_path`, and `MATCH` patterns read
//! only the incident edges of visited nodes (`O(deg(v))` per node via prefix
//! `scan_batch`) rather than scanning the entire edge collection (`O(|E|)`).
//!
//! Both physical persistence (`IndexKind::Graph`, maintained transactionally on
//! every write and backfilled on `CREATE INDEX ... USING graph`) and the
//! in-memory [`GraphIndex`] fallback (used when no graph index covers the
//! columns or when row-level security / masking requires per-row filtering)
//! share the same deterministic ordering and negative-weight fail-closed checks.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, VecDeque};
use std::sync::Arc;

use spyd_core::types::datum::Value;
use spyd_core::{SpydError, SpydResult};

use crate::catalog::{IndexSchema, prefix_end};
use crate::exec::{Budget, RowCodec};
use crate::ml::{Edge, Graph, GraphDirection, GraphLimits, HeapState, Key};
use crate::store::Store;

/// Direction marker byte for outgoing adjacency entries (`from -> to`).
pub(crate) const DIR_OUT: u8 = 0x01;
/// Direction marker byte for incoming reverse-adjacency entries (`to -> from`).
pub(crate) const DIR_IN: u8 = 0x02;
const ENTRY_VERSION: u8 = 0x01;

const VAL_U8: u8 = 1;
const VAL_U16: u8 = 2;
const VAL_U32: u8 = 3;
const VAL_U64: u8 = 4;
const VAL_I8: u8 = 5;
const VAL_I16: u8 = 6;
const VAL_I32: u8 = 7;
const VAL_I64: u8 = 8;
const VAL_STRING: u8 = 9;
const VAL_TEXT: u8 = 10;
const VAL_UUID: u8 = 11;

fn corrupt(message: impl Into<String>) -> SpydError {
    SpydError::Corruption(message.into())
}

/// One node's outgoing and incoming incident edges.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct NodeEdges {
    /// The nodes this one points to, with edge weights, in write order.
    pub outgoing: Vec<(Key, f64)>,
    /// The nodes pointing into this one, with edge weights, in write order.
    pub incoming_edges: Vec<(Key, f64)>,
    /// How many edges name this node as their target.
    pub incoming: usize,
}

impl NodeEdges {
    /// The nodes this node names on outgoing edges.
    pub fn children(&self) -> impl Iterator<Item = &Key> {
        self.outgoing.iter().map(|(key, _)| key)
    }

    fn neighbors(&self, direction: GraphDirection) -> Vec<(&Key, f64)> {
        match direction {
            GraphDirection::Outgoing => self.outgoing.iter().map(|(k, w)| (k, *w)).collect(),
            GraphDirection::Incoming => self.incoming_edges.iter().map(|(k, w)| (k, *w)).collect(),
            GraphDirection::Both => self
                .outgoing
                .iter()
                .chain(self.incoming_edges.iter())
                .map(|(k, w)| (k, *w))
                .collect(),
        }
    }
}

/// The adjacency of every node of one graph, by node key.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct GraphIndex {
    /// The adjacency, in node-key order so a walk is deterministic. Each node
    /// keeps the typed value it names so results preserve exact types.
    nodes: BTreeMap<Key, (Value, NodeEdges)>,
    /// The number of edges the index was built from.
    edges: usize,
    /// The write counter of the collection when the index was built.
    epoch: u64,
}

impl GraphIndex {
    /// Build the index from the edges of a collection.
    pub fn build(edges: &[Edge], epoch: u64) -> SpydResult<GraphIndex> {
        let mut index = GraphIndex {
            nodes: BTreeMap::new(),
            edges: 0,
            epoch,
        };
        for edge in edges {
            index.insert(edge)?;
        }
        Ok(index)
    }

    /// Add one edge to the index.
    pub fn insert(&mut self, edge: &Edge) -> SpydResult<()> {
        if !edge.weight.is_finite() {
            return Err(SpydError::InvalidArgument(
                "an edge weight must be finite".to_owned(),
            ));
        }
        let from = crate::ml::key_of(&edge.from)?;
        let to = crate::ml::key_of(&edge.to)?;
        self.nodes
            .entry(from.clone())
            .or_insert_with(|| (edge.from.clone(), NodeEdges::default()))
            .1
            .outgoing
            .push((to.clone(), edge.weight));
        let to_entry = self
            .nodes
            .entry(to)
            .or_insert_with(|| (edge.to.clone(), NodeEdges::default()));
        to_entry.1.incoming_edges.push((from, edge.weight));
        to_entry.1.incoming += 1;
        self.edges += 1;
        Ok(())
    }

    /// The edges the index holds.
    pub fn edges(&self) -> usize {
        self.edges
    }

    /// The nodes the index knows: every endpoint of every edge.
    pub fn nodes(&self) -> usize {
        self.nodes.len()
    }

    /// The write counter the index was built at.
    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    /// One node's adjacency, or `None` when no edge names it.
    pub fn node(&self, value: &Value) -> SpydResult<Option<&NodeEdges>> {
        let key = crate::ml::key_of(value)?;
        Ok(self.nodes.get(&key).map(|(_, edges)| edges))
    }

    /// The original typed node `Value` associated with encoded key `key`, if present.
    pub fn node_value(&self, key: &Key) -> Option<&Value> {
        self.nodes.get(key).map(|(value, _)| value)
    }

    /// In-degree, out-degree, and total degree of `value`.
    pub fn degree_breakdown(&self, value: &Value) -> SpydResult<(usize, usize, usize)> {
        let key = crate::ml::key_of(value)?;
        Ok(self.nodes.get(&key).map_or((0, 0, 0), |(_, node)| {
            (
                node.incoming,
                node.outgoing.len(),
                node.incoming + node.outgoing.len(),
            )
        }))
    }

    /// How many edges name a node, in either direction.
    pub fn degree(&self, value: &Value) -> SpydResult<usize> {
        Ok(self.degree_breakdown(value)?.2)
    }

    /// The nodes reachable from `start` within `hops` outgoing edges.
    pub fn reachable_values(&self, start: &Value, hops: usize) -> SpydResult<Vec<(Value, usize)>> {
        self.reachable_values_with(
            start,
            hops,
            GraphDirection::Outgoing,
            GraphLimits::default(),
        )
    }

    /// Reachable typed node values with explicit direction and bounds.
    pub fn reachable_values_with(
        &self,
        start: &Value,
        hops: usize,
        direction: GraphDirection,
        limits: GraphLimits,
    ) -> SpydResult<Vec<(Value, usize)>> {
        let mut walks = Vec::new();
        for (key, depth) in self.reachable_with(start, hops, direction, limits)? {
            let value = self
                .nodes
                .get(&key)
                .map(|(value, _)| value.clone())
                .unwrap_or(Value::Null);
            walks.push((value, depth));
        }
        Ok(walks)
    }

    pub fn reachable(&self, start: &Value, hops: usize) -> SpydResult<Vec<(Key, usize)>> {
        self.reachable_with(
            start,
            hops,
            GraphDirection::Outgoing,
            GraphLimits::default(),
        )
    }

    /// Breadth-first reachability with explicit direction and limits.
    pub fn reachable_with(
        &self,
        start: &Value,
        hops: usize,
        direction: GraphDirection,
        limits: GraphLimits,
    ) -> SpydResult<Vec<(Key, usize)>> {
        let start = crate::ml::key_of(start)?;
        if hops > limits.max_hops {
            return Err(SpydError::InvalidArgument(format!(
                "a graph traversal takes at most {} hops, and this takes {hops}",
                limits.max_hops
            )));
        }
        let mut seen: BTreeMap<Key, usize> = BTreeMap::new();
        seen.insert(start.clone(), 0);
        let mut queue = VecDeque::from([(start.clone(), 0usize)]);
        let mut answer: Vec<(Key, usize)> = Vec::new();
        while let Some((node, depth)) = queue.pop_front() {
            if depth > 0 {
                answer.push((node.clone(), depth));
            }
            if depth == hops {
                continue;
            }
            let Some((_, adjacent)) = self.nodes.get(&node) else {
                continue;
            };
            for (child, _) in adjacent.neighbors(direction) {
                if !seen.contains_key(child) {
                    if seen.len() > limits.max_visited {
                        return Err(SpydError::InvalidArgument(format!(
                            "the traversal visits more than {} nodes",
                            limits.max_visited
                        )));
                    }
                    seen.insert(child.clone(), depth + 1);
                    queue.push_back((child.clone(), depth + 1));
                }
            }
        }
        answer.sort_by(|left, right| (&left.1, &left.0).cmp(&(&right.1, &right.0)));
        Ok(answer)
    }

    /// The shortest path from `start` to `target`, using O((V + E) log V) binary
    /// min-heap Dijkstra with deterministic key tiebreaks.
    pub fn shortest_path(
        &self,
        start: &Value,
        target: &Value,
        maximum_hops: usize,
    ) -> SpydResult<Option<(Vec<Key>, f64)>> {
        self.shortest_path_with(
            start,
            target,
            maximum_hops,
            GraphDirection::Outgoing,
            GraphLimits::default(),
        )
    }

    /// Shortest weighted path with explicit direction and limits.
    pub fn shortest_path_with(
        &self,
        start: &Value,
        target: &Value,
        maximum_hops: usize,
        direction: GraphDirection,
        limits: GraphLimits,
    ) -> SpydResult<Option<(Vec<Key>, f64)>> {
        let start = crate::ml::key_of(start)?;
        let target = crate::ml::key_of(target)?;
        if maximum_hops > limits.max_hops {
            return Err(SpydError::InvalidArgument(format!(
                "a shortest path takes at most {} hops, and this takes {maximum_hops}",
                limits.max_hops
            )));
        }
        let mut best: BTreeMap<Key, (f64, usize, Option<Key>)> = BTreeMap::new();
        best.insert(start.clone(), (0.0, 0, None));
        let mut frontier: BinaryHeap<Reverse<HeapState>> = BinaryHeap::new();
        frontier.push(Reverse(HeapState::new(0.0, start.clone(), 0)));
        while let Some(Reverse(state)) = frontier.pop() {
            let cost = state.cost();
            let node = state.key;
            let depth = state.depth;
            if let Some(&(known, _, _)) = best.get(&node)
                && cost > known
            {
                continue;
            }
            if node == target {
                break;
            }
            if depth == maximum_hops {
                continue;
            }
            let Some((_, children)) = self.nodes.get(&node) else {
                continue;
            };
            for (child, weight) in children.neighbors(direction) {
                if !weight.is_finite() || weight < 0.0 {
                    return Err(SpydError::InvalidArgument(
                        "shortest_path requires non-negative finite edge weights".to_owned(),
                    ));
                }
                let next = cost + weight;
                let entry = best.get(child);
                if entry.is_none_or(|(known, _, _)| next < *known) {
                    if entry.is_none() && best.len() >= limits.max_visited {
                        return Err(SpydError::InvalidArgument(format!(
                            "the shortest path search visits more than {} nodes",
                            limits.max_visited
                        )));
                    }
                    best.insert(child.clone(), (next, depth + 1, Some(node.clone())));
                    frontier.push(Reverse(HeapState::new(next, child.clone(), depth + 1)));
                }
            }
        }
        let Some((cost, _, _)) = best.get(&target) else {
            return Ok(None);
        };
        let mut path = Vec::new();
        let mut node = target.clone();
        loop {
            path.push(node.clone());
            match best.get(&node).and_then(|(_, _, parent)| parent.clone()) {
                Some(parent) => node = parent,
                None => break,
            }
        }
        path.reverse();
        Ok(Some((path, *cost)))
    }

    /// Shortest weighted path returning typed node values instead of raw keys.
    pub fn shortest_path_values_with(
        &self,
        start: &Value,
        target: &Value,
        maximum_hops: usize,
        direction: GraphDirection,
        limits: GraphLimits,
    ) -> SpydResult<Option<(Vec<Value>, f64)>> {
        let Some((keys, cost)) =
            self.shortest_path_with(start, target, maximum_hops, direction, limits)?
        else {
            return Ok(None);
        };
        let values = keys
            .into_iter()
            .enumerate()
            .map(|(idx, key)| {
                if idx == 0 {
                    self.node_value(&key)
                        .cloned()
                        .unwrap_or_else(|| start.clone())
                } else {
                    self.node_value(&key)
                        .cloned()
                        .unwrap_or_else(|| target.clone())
                }
            })
            .collect();
        Ok(Some((values, cost)))
    }

    /// The graph the index describes, for a caller that wants the whole
    /// adjacency in memory.
    pub fn graph(&self) -> SpydResult<Graph> {
        let mut edges = Vec::with_capacity(self.edges);
        let values: BTreeMap<&Key, &Value> = self
            .nodes
            .iter()
            .map(|(key, (value, _))| (key, value))
            .collect();
        for node in self.nodes.values() {
            for (to, weight) in &node.1.outgoing {
                edges.push(Edge {
                    from: node.0.clone(),
                    to: values
                        .get(to)
                        .map(|value| (*value).clone())
                        .unwrap_or(Value::Null),
                    weight: *weight,
                });
            }
        }
        Graph::from_edges(edges)
    }
}

// ------------------------------------------------------------ persistent adjacency

fn encode_graph_value(out: &mut Vec<u8>, value: &Value) -> SpydResult<()> {
    match value {
        Value::U8(v) => {
            out.push(VAL_U8);
            out.push(*v);
        }
        Value::U16(v) => {
            out.push(VAL_U16);
            out.extend_from_slice(&v.to_be_bytes());
        }
        Value::U32(v) => {
            out.push(VAL_U32);
            out.extend_from_slice(&v.to_be_bytes());
        }
        Value::U64(v) => {
            out.push(VAL_U64);
            out.extend_from_slice(&v.to_be_bytes());
        }
        Value::I8(v) => {
            out.push(VAL_I8);
            out.push(*v as u8);
        }
        Value::I16(v) => {
            out.push(VAL_I16);
            out.extend_from_slice(&v.to_be_bytes());
        }
        Value::I32(v) => {
            out.push(VAL_I32);
            out.extend_from_slice(&v.to_be_bytes());
        }
        Value::I64(v) => {
            out.push(VAL_I64);
            out.extend_from_slice(&v.to_be_bytes());
        }
        Value::String(s) => {
            let bytes = s.as_bytes();
            let len = u32::try_from(bytes.len())
                .map_err(|_| SpydError::InvalidArgument("graph node string too long".into()))?;
            out.push(VAL_STRING);
            out.extend_from_slice(&len.to_le_bytes());
            out.extend_from_slice(bytes);
        }
        Value::Text(s) => {
            let bytes = s.as_bytes();
            let len = u32::try_from(bytes.len())
                .map_err(|_| SpydError::InvalidArgument("graph node text too long".into()))?;
            out.push(VAL_TEXT);
            out.extend_from_slice(&len.to_le_bytes());
            out.extend_from_slice(bytes);
        }
        Value::Uuid(bytes) => {
            out.push(VAL_UUID);
            out.extend_from_slice(bytes);
        }
        other => {
            return Err(SpydError::InvalidArgument(format!(
                "unsupported graph node value: {}",
                crate::types::display(other)
            )));
        }
    }
    Ok(())
}

fn read_bytes<'a>(input: &mut &'a [u8], len: usize, label: &str) -> SpydResult<&'a [u8]> {
    if input.len() < len {
        return Err(corrupt(format!("{label} is truncated")));
    }
    let (head, tail) = input.split_at(len);
    *input = tail;
    Ok(head)
}

fn read_u16_be(input: &mut &[u8], label: &str) -> SpydResult<u16> {
    let bytes = read_bytes(input, 2, label)?;
    Ok(u16::from_be_bytes([bytes[0], bytes[1]]))
}

fn read_u32_le(input: &mut &[u8], label: &str) -> SpydResult<u32> {
    let bytes = read_bytes(input, 4, label)?;
    Ok(u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
}

fn decode_graph_value(bytes: &[u8]) -> SpydResult<Value> {
    let mut input = bytes;
    let tag = read_bytes(&mut input, 1, "graph node value")?[0];
    let value = match tag {
        VAL_U8 => Value::U8(read_bytes(&mut input, 1, "graph u8")?[0]),
        VAL_U16 => {
            let b = read_bytes(&mut input, 2, "graph u16")?;
            Value::U16(u16::from_be_bytes([b[0], b[1]]))
        }
        VAL_U32 => {
            let b = read_bytes(&mut input, 4, "graph u32")?;
            Value::U32(u32::from_be_bytes([b[0], b[1], b[2], b[3]]))
        }
        VAL_U64 => {
            let b = read_bytes(&mut input, 8, "graph u64")?;
            Value::U64(u64::from_be_bytes(b.try_into().expect("8 bytes")))
        }
        VAL_I8 => Value::I8(read_bytes(&mut input, 1, "graph i8")?[0] as i8),
        VAL_I16 => {
            let b = read_bytes(&mut input, 2, "graph i16")?;
            Value::I16(i16::from_be_bytes([b[0], b[1]]))
        }
        VAL_I32 => {
            let b = read_bytes(&mut input, 4, "graph i32")?;
            Value::I32(i32::from_be_bytes([b[0], b[1], b[2], b[3]]))
        }
        VAL_I64 => {
            let b = read_bytes(&mut input, 8, "graph i64")?;
            Value::I64(i64::from_be_bytes(b.try_into().expect("8 bytes")))
        }
        VAL_STRING => {
            let len = read_u32_le(&mut input, "graph string length")? as usize;
            let raw = read_bytes(&mut input, len, "graph string body")?;
            let text = std::str::from_utf8(raw)
                .map_err(|_| corrupt("graph string body is not valid utf-8"))?;
            Value::String(Arc::from(text))
        }
        VAL_TEXT => {
            let len = read_u32_le(&mut input, "graph text length")? as usize;
            let raw = read_bytes(&mut input, len, "graph text body")?;
            let text = std::str::from_utf8(raw)
                .map_err(|_| corrupt("graph text body is not valid utf-8"))?;
            Value::Text(Arc::from(text))
        }
        VAL_UUID => {
            let b = read_bytes(&mut input, 16, "graph uuid")?;
            Value::Uuid(b.try_into().expect("16 bytes"))
        }
        other => {
            return Err(corrupt(format!("unknown graph node value tag {other}")));
        }
    };
    if !input.is_empty() {
        return Err(corrupt("graph node value has trailing bytes"));
    }
    Ok(value)
}

fn node_scan_prefix(index_prefix: &[u8], dir: u8, node_key: &[u8]) -> SpydResult<Vec<u8>> {
    let key_len = u16::try_from(node_key.len())
        .map_err(|_| SpydError::InvalidArgument("graph node key exceeds 64 KiB".into()))?;
    let mut key = Vec::with_capacity(index_prefix.len() + 3 + node_key.len());
    key.extend_from_slice(index_prefix);
    key.push(dir);
    key.extend_from_slice(&key_len.to_be_bytes());
    key.extend_from_slice(node_key);
    Ok(key)
}

#[derive(Clone, Copy)]
struct PersistentEndpoint<'a> {
    key: &'a [u8],
    value: &'a Value,
}

fn encode_persistent_entry(
    index_prefix: &[u8],
    dir: u8,
    self_ep: PersistentEndpoint<'_>,
    nbr_ep: PersistentEndpoint<'_>,
    weight: f64,
    primary_key: &[u8],
) -> SpydResult<(Vec<u8>, Vec<u8>)> {
    let mut key = node_scan_prefix(index_prefix, dir, self_ep.key)?;
    key.extend_from_slice(primary_key);

    let nbr_key_len = u16::try_from(nbr_ep.key.len())
        .map_err(|_| SpydError::InvalidArgument("graph neighbor key exceeds 64 KiB".into()))?;
    let mut nbr_val_enc = Vec::new();
    encode_graph_value(&mut nbr_val_enc, nbr_ep.value)?;
    let nbr_val_len = u32::try_from(nbr_val_enc.len())
        .map_err(|_| SpydError::InvalidArgument("graph neighbor value too large".into()))?;

    let mut self_val_enc = Vec::new();
    encode_graph_value(&mut self_val_enc, self_ep.value)?;
    let self_val_len = u32::try_from(self_val_enc.len())
        .map_err(|_| SpydError::InvalidArgument("graph self value too large".into()))?;

    let mut value = Vec::with_capacity(
        1 + 8 + 2 + nbr_ep.key.len() + 4 + nbr_val_enc.len() + 4 + self_val_enc.len(),
    );
    value.push(ENTRY_VERSION);
    value.extend_from_slice(&weight.to_le_bytes());
    value.extend_from_slice(&nbr_key_len.to_be_bytes());
    value.extend_from_slice(nbr_ep.key);
    value.extend_from_slice(&nbr_val_len.to_le_bytes());
    value.extend_from_slice(&nbr_val_enc);
    value.extend_from_slice(&self_val_len.to_le_bytes());
    value.extend_from_slice(&self_val_enc);
    Ok((key, value))
}

fn decode_persistent_entry(
    index_prefix: &[u8],
    dir: u8,
    key: &[u8],
    raw_value: &[u8],
) -> SpydResult<PersistentNeighbor> {
    let min_key = index_prefix.len() + 3;
    if key.len() < min_key || !key.starts_with(index_prefix) || key[index_prefix.len()] != dir {
        return Err(corrupt("graph index key has wrong prefix or direction"));
    }
    let self_key_len =
        u16::from_be_bytes([key[index_prefix.len() + 1], key[index_prefix.len() + 2]]) as usize;
    if key.len() < min_key + self_key_len {
        return Err(corrupt("graph index key is truncated"));
    }
    let primary_key_suffix = key[min_key + self_key_len..].to_vec();

    let mut input = raw_value;
    let version = read_bytes(&mut input, 1, "graph index entry version")?[0];
    if version != ENTRY_VERSION {
        return Err(corrupt(format!(
            "unsupported graph index entry version {version}"
        )));
    }
    let wbytes = read_bytes(&mut input, 8, "graph index entry weight")?;
    let weight = f64::from_le_bytes(wbytes.try_into().expect("8 bytes"));
    if !weight.is_finite() {
        return Err(corrupt("graph index entry carries non-finite weight"));
    }
    let nbr_key_len = read_u16_be(&mut input, "graph neighbor key length")? as usize;
    let neighbor_key = read_bytes(&mut input, nbr_key_len, "graph neighbor key")?.to_vec();
    let nbr_val_len = read_u32_le(&mut input, "graph neighbor value length")? as usize;
    let nbr_val_raw = read_bytes(&mut input, nbr_val_len, "graph neighbor value")?;
    let neighbor_value = decode_graph_value(nbr_val_raw)?;
    let self_val_len = read_u32_le(&mut input, "graph self value length")? as usize;
    let self_val_raw = read_bytes(&mut input, self_val_len, "graph self value")?;
    let self_value = decode_graph_value(self_val_raw)?;
    if !input.is_empty() {
        return Err(corrupt("graph index entry has trailing bytes"));
    }

    Ok(PersistentNeighbor {
        neighbor_key,
        neighbor_value,
        self_value,
        weight,
        primary_key_suffix,
        is_outgoing: dir == DIR_OUT,
    })
}

/// Encode forward (`DIR_OUT`) and reverse (`DIR_IN`) adjacency index entries for one edge row.
pub(crate) fn entries_for_row(
    codec: &RowCodec,
    index: &IndexSchema,
    row: &[Value],
) -> SpydResult<Vec<(Vec<u8>, Vec<u8>)>> {
    if index.fields.len() < 2 {
        return Err(SpydError::Internal(
            "graph index requires at least from and to fields".to_owned(),
        ));
    }
    let from_pos = codec.position(index.fields[0]);
    let to_pos = codec.position(index.fields[1]);
    let from = &row[from_pos];
    let to = &row[to_pos];
    if matches!(from, Value::Null) || matches!(to, Value::Null) {
        return Ok(Vec::new());
    }
    let weight = match index.fields.get(2) {
        Some(weight_id) => {
            let val = &row[codec.position(*weight_id)];
            if matches!(val, Value::Null) {
                1.0
            } else {
                crate::ml::weight_of(val)?
            }
        }
        None => 1.0,
    };
    if !weight.is_finite() {
        return Err(SpydError::InvalidArgument(
            "a graph edge weight must be finite".to_owned(),
        ));
    }

    let from_key = crate::ml::key_of(from)?;
    let to_key = crate::ml::key_of(to)?;
    let mut primary = Vec::new();
    codec.encode_primary(&mut primary, row)?;
    let index_prefix = codec.index_prefix_of(index.id);

    let from_ep = PersistentEndpoint {
        key: &from_key,
        value: from,
    };
    let to_ep = PersistentEndpoint {
        key: &to_key,
        value: to,
    };
    let forward =
        encode_persistent_entry(&index_prefix, DIR_OUT, from_ep, to_ep, weight, &primary)?;
    let reverse = encode_persistent_entry(&index_prefix, DIR_IN, to_ep, from_ep, weight, &primary)?;
    Ok(vec![forward, reverse])
}

/// One decoded incident edge returned from [`PersistentGraphReader`].
#[derive(Debug, Clone)]
pub(crate) struct PersistentNeighbor {
    pub neighbor_key: Key,
    pub neighbor_value: Value,
    pub self_value: Value,
    pub weight: f64,
    pub primary_key_suffix: Vec<u8>,
    pub is_outgoing: bool,
}

/// Prefix-scanning reader over a persisted `IndexKind::Graph` B-tree index.
pub(crate) struct PersistentGraphReader<'a> {
    store: &'a dyn Store,
    index_prefix: Vec<u8>,
}

impl<'a> PersistentGraphReader<'a> {
    pub fn new(store: &'a dyn Store, codec: &RowCodec, index: &IndexSchema) -> Self {
        Self {
            store,
            index_prefix: codec.index_prefix_of(index.id),
        }
    }

    fn scan_direction(
        &self,
        dir: u8,
        node_key: &[u8],
        budget: &Budget,
    ) -> SpydResult<Vec<PersistentNeighbor>> {
        let prefix = node_scan_prefix(&self.index_prefix, dir, node_key)?;
        let end = prefix_end(&prefix);
        let mut start = prefix;
        let mut out = Vec::new();
        loop {
            budget.check_deadline()?;
            let batch = self.store.scan_batch(&start, end.as_deref(), 256)?;
            for (k, v) in &batch.entries {
                out.push(decode_persistent_entry(&self.index_prefix, dir, k, v)?);
            }
            match batch.resume {
                Some(next) => start = next,
                None => break,
            }
        }
        Ok(out)
    }

    fn count_direction(&self, dir: u8, node_key: &[u8], budget: &Budget) -> SpydResult<usize> {
        let prefix = node_scan_prefix(&self.index_prefix, dir, node_key)?;
        let end = prefix_end(&prefix);
        let mut start = prefix;
        let mut count = 0usize;
        loop {
            budget.check_deadline()?;
            let batch = self.store.scan_keys_batch(&start, end.as_deref(), 512)?;
            count += batch.keys.len();
            match batch.resume {
                Some(next) => start = next,
                None => break,
            }
        }
        Ok(count)
    }

    /// Read incident edges of `node_key` according to `direction` in `O(deg(v))`.
    pub fn neighbors_by_key(
        &self,
        node_key: &[u8],
        direction: GraphDirection,
        budget: &Budget,
    ) -> SpydResult<Vec<PersistentNeighbor>> {
        match direction {
            GraphDirection::Outgoing => self.scan_direction(DIR_OUT, node_key, budget),
            GraphDirection::Incoming => self.scan_direction(DIR_IN, node_key, budget),
            GraphDirection::Both => {
                let mut out = self.scan_direction(DIR_OUT, node_key, budget)?;
                out.extend(self.scan_direction(DIR_IN, node_key, budget)?);
                Ok(out)
            }
        }
    }

    /// Compute `(in_degree, out_degree, total_degree)` for `node` using `scan_keys_batch`.
    pub fn degree_breakdown(
        &self,
        node: &Value,
        budget: &Budget,
    ) -> SpydResult<(usize, usize, usize)> {
        let key = crate::ml::key_of(node)?;
        let inc = self.count_direction(DIR_IN, &key, budget)?;
        let out = self.count_direction(DIR_OUT, &key, budget)?;
        Ok((inc, out, inc + out))
    }

    /// Breadth-first reachability reading only incident edges of visited nodes.
    pub fn reachable_values(
        &self,
        start: &Value,
        hops: usize,
        direction: GraphDirection,
        limits: GraphLimits,
        budget: &Budget,
    ) -> SpydResult<Vec<(Value, usize)>> {
        if hops > limits.max_hops {
            return Err(SpydError::InvalidArgument(format!(
                "a graph traversal takes at most {} hops, and this takes {hops}",
                limits.max_hops
            )));
        }
        let start_key = crate::ml::key_of(start)?;
        let mut seen: BTreeMap<Key, usize> = BTreeMap::new();
        seen.insert(start_key.clone(), 0);
        let mut values: BTreeMap<Key, Value> = BTreeMap::new();
        values.insert(start_key.clone(), start.clone());
        let mut queue = VecDeque::from([(start_key, 0usize)]);
        let mut answer: Vec<(Key, usize)> = Vec::new();
        while let Some((node, depth)) = queue.pop_front() {
            budget.check_deadline()?;
            if depth > 0 {
                answer.push((node.clone(), depth));
            }
            if depth == hops {
                continue;
            }
            for neighbor in self.neighbors_by_key(&node, direction, budget)? {
                if !seen.contains_key(&neighbor.neighbor_key) {
                    if seen.len() > limits.max_visited {
                        return Err(SpydError::InvalidArgument(format!(
                            "the traversal visits more than {} nodes",
                            limits.max_visited
                        )));
                    }
                    seen.insert(neighbor.neighbor_key.clone(), depth + 1);
                    values
                        .entry(neighbor.neighbor_key.clone())
                        .or_insert(neighbor.neighbor_value);
                    queue.push_back((neighbor.neighbor_key, depth + 1));
                }
            }
        }
        answer.sort_by(|left, right| (&left.1, &left.0).cmp(&(&right.1, &right.0)));
        Ok(answer
            .into_iter()
            .map(|(k, d)| (values.get(&k).cloned().unwrap_or(Value::Null), d))
            .collect())
    }

    /// Min-heap Dijkstra reading only expanded nodes' incident edges.
    pub fn shortest_path_values(
        &self,
        start: &Value,
        target: &Value,
        maximum_hops: usize,
        direction: GraphDirection,
        limits: GraphLimits,
        budget: &Budget,
    ) -> SpydResult<Option<(Vec<Value>, f64)>> {
        if maximum_hops > limits.max_hops {
            return Err(SpydError::InvalidArgument(format!(
                "a shortest path takes at most {} hops, and this takes {maximum_hops}",
                limits.max_hops
            )));
        }
        let start_key = crate::ml::key_of(start)?;
        let target_key = crate::ml::key_of(target)?;
        let mut best: BTreeMap<Key, (f64, usize, Option<Key>)> = BTreeMap::new();
        best.insert(start_key.clone(), (0.0, 0, None));
        let mut values: BTreeMap<Key, Value> = BTreeMap::new();
        values.insert(start_key.clone(), start.clone());
        values
            .entry(target_key.clone())
            .or_insert_with(|| target.clone());
        let mut frontier: BinaryHeap<Reverse<HeapState>> = BinaryHeap::new();
        frontier.push(Reverse(HeapState::new(0.0, start_key.clone(), 0)));
        while let Some(Reverse(state)) = frontier.pop() {
            budget.check_deadline()?;
            let cost = state.cost();
            let node = state.key;
            let depth = state.depth;
            if let Some(&(known, _, _)) = best.get(&node)
                && cost > known
            {
                continue;
            }
            if node == target_key {
                break;
            }
            if depth == maximum_hops {
                continue;
            }
            for neighbor in self.neighbors_by_key(&node, direction, budget)? {
                if !neighbor.weight.is_finite() || neighbor.weight < 0.0 {
                    return Err(SpydError::InvalidArgument(
                        "shortest_path requires non-negative finite edge weights".to_owned(),
                    ));
                }
                let next = cost + neighbor.weight;
                let entry = best.get(&neighbor.neighbor_key);
                if entry.is_none_or(|(known, _, _)| next < *known) {
                    if entry.is_none() && best.len() >= limits.max_visited {
                        return Err(SpydError::InvalidArgument(format!(
                            "the shortest path search visits more than {} nodes",
                            limits.max_visited
                        )));
                    }
                    values
                        .entry(neighbor.neighbor_key.clone())
                        .or_insert(neighbor.neighbor_value);
                    best.insert(
                        neighbor.neighbor_key.clone(),
                        (next, depth + 1, Some(node.clone())),
                    );
                    frontier.push(Reverse(HeapState::new(
                        next,
                        neighbor.neighbor_key,
                        depth + 1,
                    )));
                }
            }
        }
        let Some((cost, _, _)) = best.get(&target_key) else {
            return Ok(None);
        };
        let mut path = Vec::new();
        let mut node = target_key;
        loop {
            path.push(values.get(&node).cloned().unwrap_or(Value::Null));
            match best.get(&node).and_then(|(_, _, parent)| parent.clone()) {
                Some(parent) => node = parent,
                None => break,
            }
        }
        path.reverse();
        Ok(Some((path, *cost)))
    }

    /// Scan every directed edge (`DIR_OUT` entries only) to feed global algorithms
    /// without decoding wide non-graph payload columns.
    pub fn scan_all_edges(&self, budget: &Budget) -> SpydResult<Vec<Edge>> {
        let mut prefix = Vec::with_capacity(self.index_prefix.len() + 1);
        prefix.extend_from_slice(&self.index_prefix);
        prefix.push(DIR_OUT);
        let end = prefix_end(&prefix);
        let mut start = prefix;
        let mut edges = Vec::new();
        loop {
            budget.check_deadline()?;
            let batch = self.store.scan_batch(&start, end.as_deref(), 512)?;
            for (k, v) in &batch.entries {
                let entry = decode_persistent_entry(&self.index_prefix, DIR_OUT, k, v)?;
                edges.push(Edge {
                    from: entry.self_value,
                    to: entry.neighbor_value,
                    weight: entry.weight,
                });
            }
            match batch.resume {
                Some(next) => start = next,
                None => break,
            }
        }
        Ok(edges)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn persistent_entry_round_trips_and_rejects_corruption() {
        let prefix = vec![0x01, 0x00, 0x00, 0x00, 0x05, 0x00, 0x02];
        let from = Value::Text(Arc::from("alice"));
        let to = Value::U64(42);
        let fk = crate::ml::key_of(&from).unwrap();
        let tk = crate::ml::key_of(&to).unwrap();
        let (k, v) = encode_persistent_entry(
            &prefix,
            DIR_OUT,
            PersistentEndpoint {
                key: &fk,
                value: &from,
            },
            PersistentEndpoint {
                key: &tk,
                value: &to,
            },
            3.5,
            b"pk1",
        )
        .unwrap();
        let decoded = decode_persistent_entry(&prefix, DIR_OUT, &k, &v).unwrap();
        assert_eq!(decoded.self_value, from);
        assert_eq!(decoded.neighbor_value, to);
        assert_eq!(decoded.weight, 3.5);
        assert_eq!(decoded.primary_key_suffix, b"pk1");
        assert!(decoded.is_outgoing);

        // Wrong direction rejected.
        assert!(decode_persistent_entry(&prefix, DIR_IN, &k, &v).is_err());
        // Truncated values fail closed.
        for cut in 0..v.len() {
            assert!(decode_persistent_entry(&prefix, DIR_OUT, &k, &v[..cut]).is_err());
        }
        // Trailing byte fails closed.
        let mut extended = v.clone();
        extended.push(0);
        assert!(decode_persistent_entry(&prefix, DIR_OUT, &k, &extended).is_err());
    }
}
