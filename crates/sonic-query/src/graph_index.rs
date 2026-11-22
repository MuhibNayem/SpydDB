//! A persistent index over the edges of a graph.
//!
//! A graph is a collection whose rows are edges, which buys it every property
//! the table has. What it did not buy was an index: every traversal built the
//! whole adjacency in memory first, so answering "which nodes are within two
//! hops of 1" read every edge in the collection, and `degree(1)` — a question
//! about one node — read every edge too.
//!
//! This index stores the adjacency the way a graph database does: one entry per
//! node, holding that node's outgoing edges. A traversal then reads the
//! neighbours of the nodes it visits and nothing else, so a walk of `k` nodes
//! costs the edges those nodes hold rather than the edges of the collection.
//!
//! The index is **derived**, never authoritative. It is keyed by the collection
//! and the edge columns, so a row that named a different field or a different
//! collection addresses different entries, and an index that a writer has not
//! caught up with is *detected* rather than trusted: [`GraphIndex::epoch`]
//! records the write counter the index was built at, and a reader that finds
//! them unequal rebuilds from the rows. That is the same contract the columnar
//! zone maps use, and it is what makes the index safe to add to an existing
//! collection.

use std::collections::BTreeMap;

use sonic_core::types::datum::Value;
use sonic_core::{SonicError, SonicResult};

use crate::ml::{Edge, Graph, Key};

/// One node's outgoing edges.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct NodeEdges {
    /// The nodes this one names, with the weight of each edge, in the order the
    /// rows were written.
    pub outgoing: Vec<(Key, f64)>,
    /// How many edges name this node, which `degree` reports beside the
    /// outgoing ones.
    pub incoming: usize,
}

impl NodeEdges {
    /// The nodes this node names.
    pub fn children(&self) -> impl Iterator<Item = &Key> {
        self.outgoing.iter().map(|(key, _)| key)
    }
}

/// The adjacency of every node of one graph, by node key.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct GraphIndex {
    /// The adjacency, in node-key order so a walk is deterministic. Each node
    /// keeps the value it names, so a node can be reported without decoding
    /// its key: the encoding of a key carries no type tag.
    nodes: BTreeMap<Key, (Value, NodeEdges)>,
    /// The number of edges the index was built from.
    edges: usize,
    /// The write counter of the collection when the index was built.
    ///
    /// A reader compares it with the counter now: a mismatch means a write has
    /// landed since, and the index is rebuilt rather than trusted. That is what
    /// lets the index live beside the data without becoming a second source of
    /// truth.
    epoch: u64,
}

impl GraphIndex {
    /// Build the index from the edges of a collection.
    pub fn build(edges: &[Edge], epoch: u64) -> SonicResult<GraphIndex> {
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
    pub fn insert(&mut self, edge: &Edge) -> SonicResult<()> {
        if !edge.weight.is_finite() {
            return Err(SonicError::InvalidArgument(
                "an edge weight must be finite".to_owned(),
            ));
        }
        let from = crate::ml::key_of(&edge.from)?;
        let to = crate::ml::key_of(&edge.to)?;
        self.nodes
            .entry(from)
            .or_insert_with(|| (edge.from.clone(), NodeEdges::default()))
            .1
            .outgoing
            .push((to.clone(), edge.weight));
        self.nodes
            .entry(to)
            .or_insert_with(|| (edge.to.clone(), NodeEdges::default()))
            .1
            .incoming += 1;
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
    pub fn node(&self, value: &Value) -> SonicResult<Option<&NodeEdges>> {
        let key = crate::ml::key_of(value)?;
        Ok(self.nodes.get(&key).map(|(_, edges)| edges))
    }

    /// How many edges name a node, in either direction.
    pub fn degree(&self, value: &Value) -> SonicResult<usize> {
        let key = crate::ml::key_of(value)?;
        Ok(self
            .nodes
            .get(&key)
            .map_or(0, |(_, node)| node.outgoing.len() + node.incoming))
    }

    /// The nodes reachable from `start` within `hops` hops, with their depth.
    ///
    /// This is the same breadth-first walk [`Graph::reachable`] performs, over
    /// the index rather than over a graph materialised from every edge: a node
    /// the walk visits costs the edges that node holds, so a walk of `k` nodes
    /// reads the edges of those `k` nodes instead of the edges of the whole
    /// collection.
    pub fn reachable_values(&self, start: &Value, hops: usize) -> SonicResult<Vec<(Value, usize)>> {
        let mut walks = Vec::new();
        for (key, depth) in self.reachable(start, hops)? {
            let value = self
                .nodes
                .get(&key)
                .map(|(value, _)| value.clone())
                .unwrap_or(Value::Null);
            walks.push((value, depth));
        }
        Ok(walks)
    }

    pub fn reachable(&self, start: &Value, hops: usize) -> SonicResult<Vec<(Key, usize)>> {
        let start = crate::ml::key_of(start)?;
        if hops > crate::ml::MAX_HOPS {
            return Err(SonicError::InvalidArgument(format!(
                "a graph traversal takes at most {} hops, and this takes {hops}",
                crate::ml::MAX_HOPS
            )));
        }
        let mut seen: BTreeMap<Key, usize> = BTreeMap::new();
        seen.insert(start.clone(), 0);
        let mut queue = std::collections::VecDeque::from([(start.clone(), 0usize)]);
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
            for child in adjacent.children() {
                if !seen.contains_key(child) {
                    if seen.len() > crate::ml::MAX_VISITED {
                        return Err(SonicError::InvalidArgument(format!(
                            "the traversal visits more than {} nodes",
                            crate::ml::MAX_VISITED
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

    /// The shortest path from `start` to `target`, as the nodes in order and
    /// the total weight, or `None` when no path exists.
    ///
    /// Dijkstra's search with a key tiebreak, so two equal-weight paths answer
    /// the same one on every run. It is the search [`Graph::shortest_path`]
    /// performs, over this index: a node the search expands costs the edges
    /// that node holds, so the walk reads the edges of the nodes it reaches
    /// rather than every edge of the collection.
    pub fn shortest_path(
        &self,
        start: &Value,
        target: &Value,
        maximum_hops: usize,
    ) -> SonicResult<Option<(Vec<Key>, f64)>> {
        let start = crate::ml::key_of(start)?;
        let target = crate::ml::key_of(target)?;
        if maximum_hops > crate::ml::MAX_HOPS {
            return Err(SonicError::InvalidArgument(format!(
                "a shortest path takes at most {} hops, and this takes {maximum_hops}",
                crate::ml::MAX_HOPS
            )));
        }
        let mut best: BTreeMap<Key, (f64, usize, Option<Key>)> = BTreeMap::new();
        best.insert(start.clone(), (0.0, 0, None));
        let mut frontier: Vec<(Key, f64, usize)> = vec![(start.clone(), 0.0, 0)];
        while let Some(position) = frontier
            .iter()
            .enumerate()
            .min_by(|(_, left), (_, right)| {
                left.1
                    .total_cmp(&right.1)
                    .then_with(|| left.0.cmp(&right.0))
            })
            .map(|(index, _)| index)
        {
            let (node, cost, depth) = frontier.swap_remove(position);
            if node == target {
                break;
            }
            if depth == maximum_hops {
                continue;
            }
            let Some((_, children)) = self.nodes.get(&node) else {
                continue;
            };
            for (child, weight) in &children.outgoing {
                let next = cost + weight;
                let entry = best.get(child);
                if entry.is_none_or(|(known, _, _)| next < *known) {
                    best.insert(child.clone(), (next, depth + 1, Some(node.clone())));
                    frontier.push((child.clone(), next, depth + 1));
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

    /// The graph the index describes, for a caller that wants the whole
    /// adjacency in memory.
    pub fn graph(&self) -> SonicResult<Graph> {
        let mut edges = Vec::with_capacity(self.edges);
        // The node's own value is kept beside its edges, so an edge is rebuilt
        // from the values rather than from the keys.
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
