//! A serialization graph for snapshot transactions.
//!
//! A transaction records the keys and ranges it reads and the keys it writes.
//! At commit the graph receives the rw-antidependencies between that
//! transaction and every transaction that is still active or that committed
//! after its snapshot:
//!
//! - a reader must serialize before a later writer of a key it read;
//! - a writer must serialize before a later reader of its old value.
//!
//! Edges through active transactions are retained but do not make the
//! committing transaction fail: the active transaction can still roll back.
//! Once that transaction commits, the graph sees the completed cycle and
//! aborts it. A committed graph is therefore always acyclic, and every
//! committed snapshot transaction has a serialization order. Range reads
//! include keys that did not exist yet, so a phantom insert is an
//! antidependency just like a changed row.
//!
//! The graph is an in-memory coordinator. The version store still checks
//! every read and write key against the committed sequence; that check is the
//! durable backstop for a process that restarts. Autocommit writes take the
//! same overlay and graph path as explicit transactions.

use std::collections::{HashMap, HashSet};

use parking_lot::Mutex;
use sonic_core::error::QueryError;
use sonic_core::{SonicError, SonicResult};

#[derive(Clone, Debug)]
struct Node {
    snapshot: u64,
    commit: Option<u64>,
    reads: HashSet<Vec<u8>>,
    ranges: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    writes: HashSet<Vec<u8>>,
}

impl Node {
    fn reads_key(&self, key: &[u8]) -> bool {
        self.reads.contains(key)
            || self.ranges.iter().any(|(start, end)| {
                key >= start.as_slice() && end.as_ref().is_none_or(|end| key < end.as_slice())
            })
    }

    fn reads_any(&self, writes: &HashSet<Vec<u8>>) -> bool {
        writes.iter().any(|key| self.reads_key(key))
    }
}

#[derive(Default)]
struct Graph {
    nodes: HashMap<u64, Node>,
    edges: HashMap<u64, HashSet<u64>>,
}

/// The transaction graph of one database.
#[derive(Default)]
pub(crate) struct SerializationGraph {
    graph: Mutex<Graph>,
}

impl SerializationGraph {
    /// Register a transaction that is taking its snapshot.
    pub(crate) fn begin(&self, id: u64, snapshot: u64) {
        let mut graph = self.graph.lock();
        let active = graph.nodes.values().any(|node| node.commit.is_none());
        if !active {
            graph.nodes.clear();
            graph.edges.clear();
        }
        graph.nodes.insert(
            id,
            Node {
                snapshot,
                commit: None,
                reads: HashSet::new(),
                ranges: Vec::new(),
                writes: HashSet::new(),
            },
        );
    }

    /// Record a point read of a data key.
    pub(crate) fn read(&self, id: u64, key: &[u8]) {
        if let Some(node) = self.graph.lock().nodes.get_mut(&id) {
            node.reads.insert(key.to_vec());
        }
    }

    /// Record a range read. The range is the half-open key interval that the
    /// scan asked the store for, so an insertion that would have appeared in
    /// the scan is covered even though its key was not returned.
    pub(crate) fn read_range(&self, id: u64, start: &[u8], end: Option<&[u8]>) {
        if let Some(node) = self.graph.lock().nodes.get_mut(&id) {
            let range = (start.to_vec(), end.map(Vec::from));
            if !node.ranges.contains(&range) {
                node.ranges.push(range);
            }
        }
    }

    /// Record a write of a data key.
    pub(crate) fn write(&self, id: u64, key: &[u8]) {
        if let Some(node) = self.graph.lock().nodes.get_mut(&id) {
            node.writes.insert(key.to_vec());
        }
    }

    /// The set of keys that a transaction has written so far.
    pub(crate) fn writes(&self, id: u64) -> HashSet<Vec<u8>> {
        self.graph
            .lock()
            .nodes
            .get(&id)
            .map(|node| node.writes.clone())
            .unwrap_or_default()
    }

    /// Restore the write set of a transaction to a savepoint.
    pub(crate) fn restore_writes(&self, id: u64, writes: HashSet<Vec<u8>>) {
        if let Some(node) = self.graph.lock().nodes.get_mut(&id) {
            node.writes = writes;
        }
    }

    /// Forget a transaction that rolled back or was dropped.
    pub(crate) fn abort(&self, id: u64) {
        let mut graph = self.graph.lock();
        graph.nodes.remove(&id);
        graph.edges.remove(&id);
        for outgoing in graph.edges.values_mut() {
            outgoing.remove(&id);
        }
        let active = graph.nodes.values().any(|node| node.commit.is_none());
        if !active {
            graph.nodes.clear();
            graph.edges.clear();
        }
    }

    /// Check the committing transaction for a cycle, then run `commit` while
    /// the graph is locked. `commit` returns the durable commit sequence that
    /// the node is registered with.
    pub(crate) fn commit(
        &self,
        id: u64,
        commit: impl FnOnce() -> SonicResult<u64>,
    ) -> SonicResult<()> {
        let mut graph = self.graph.lock();
        let Some(node) = graph.nodes.get(&id).cloned() else {
            return Err(SonicError::Internal(
                "a transaction is missing from the serialization graph".to_owned(),
            ));
        };
        let mut proposed: Vec<(u64, u64)> = Vec::new();
        for (other_id, other) in &graph.nodes {
            if *other_id == id {
                continue;
            }
            // The other transaction read a key that this transaction writes:
            // it must come first.
            if other.reads_any(&node.writes) {
                proposed.push((*other_id, id));
            }
            // This transaction read a key that the other transaction writes.
            if node.reads_any(&other.writes) {
                if other.commit.is_some_and(|commit| commit <= node.snapshot) {
                    proposed.push((*other_id, id));
                } else {
                    proposed.push((id, *other_id));
                }
            }
        }
        let mut edges = graph.edges.clone();
        for (from, to) in &proposed {
            edges.entry(*from).or_default().insert(*to);
        }
        let allowed: HashSet<u64> = graph
            .nodes
            .iter()
            .filter_map(|(node_id, node)| {
                (node.commit.is_some() || *node_id == id).then_some(*node_id)
            })
            .collect();
        if reaches(&edges, id, &allowed) {
            graph.nodes.remove(&id);
            graph.edges = edges;
            for outgoing in graph.edges.values_mut() {
                outgoing.remove(&id);
            }
            return Err(QueryError::SerializationConflict(
                "the serialization graph would contain a cycle after its snapshot; retry the transaction"
                    .to_owned(),
            )
            .into());
        }
        let sequence = match commit() {
            Ok(sequence) => sequence,
            Err(error) => {
                graph.nodes.remove(&id);
                graph.edges = edges;
                for outgoing in graph.edges.values_mut() {
                    outgoing.remove(&id);
                }
                return Err(error);
            }
        };
        graph.edges = edges;
        if let Some(node) = graph.nodes.get_mut(&id) {
            node.commit = Some(sequence);
        }
        let active = graph.nodes.values().any(|node| node.commit.is_none());
        if !active {
            graph.nodes.clear();
            graph.edges.clear();
        }
        Ok(())
    }
}

fn reaches(edges: &HashMap<u64, HashSet<u64>>, start: u64, allowed: &HashSet<u64>) -> bool {
    let mut seen = HashSet::new();
    let mut stack = vec![start];
    while let Some(node) = stack.pop() {
        let Some(outgoing) = edges.get(&node) else {
            continue;
        };
        for next in outgoing {
            if *next == start {
                return true;
            }
            if allowed.contains(next) && seen.insert(*next) {
                stack.push(*next);
            }
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_committed_cycle_is_rejected() {
        let graph = SerializationGraph::default();
        graph.begin(1, 1);
        graph.begin(2, 1);
        graph.read(1, b"x");
        graph.write(1, b"y");
        graph.read(2, b"y");
        graph.write(2, b"x");
        graph.commit(1, || Ok(2)).unwrap();
        let error = graph.commit(2, || Ok(3)).unwrap_err();
        assert!(error.to_string().contains("cycle"), "{error}");
    }

    #[test]
    fn a_phantom_is_covered_by_a_range_read() {
        let graph = SerializationGraph::default();
        graph.begin(1, 1);
        graph.begin(2, 1);
        graph.read_range(1, b"a", Some(b"z"));
        graph.write(2, b"m");
        graph.commit(1, || Ok(2)).unwrap();
        let outcome = graph.commit(2, || Ok(3));
        assert!(outcome.is_ok(), "{outcome:?}");
    }

    #[test]
    fn a_rolled_back_node_does_not_block_the_other_side() {
        let graph = SerializationGraph::default();
        graph.begin(1, 1);
        graph.begin(2, 1);
        graph.read(1, b"x");
        graph.write(1, b"y");
        graph.read(2, b"y");
        graph.write(2, b"x");
        graph.abort(1);
        assert!(graph.commit(2, || Ok(2)).is_ok());
    }
}
