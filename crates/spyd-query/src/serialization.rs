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
use spyd_core::error::QueryError;
use spyd_core::{SpydError, SpydResult};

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
        collect_garbage(&mut graph);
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
    #[cfg(test)]
    pub(crate) fn read(&self, id: u64, key: &[u8]) {
        if let Some(node) = self.graph.lock().nodes.get_mut(&id) {
            node.reads.insert(key.to_vec());
        }
    }

    /// Record a range read. The range is the half-open key interval that the
    /// scan asked the store for, so an insertion that would have appeared in
    /// the scan is covered even though its key was not returned.
    #[cfg(test)]
    pub(crate) fn read_range(&self, id: u64, start: &[u8], end: Option<&[u8]>) {
        if let Some(node) = self.graph.lock().nodes.get_mut(&id) {
            let range = (start.to_vec(), end.map(Vec::from));
            if !node.ranges.contains(&range) {
                node.ranges.push(range);
            }
        }
    }

    /// Record a write of a data key.
    #[cfg(test)]
    pub(crate) fn write(&self, id: u64, key: &[u8]) {
        if let Some(node) = self.graph.lock().nodes.get_mut(&id) {
            node.writes.insert(key.to_vec());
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
        collect_garbage(&mut graph);
    }

    /// Check the committing transaction for a cycle using already-recorded
    /// read/write sets, then run `commit` while the graph is locked.
    #[cfg(test)]
    pub(crate) fn commit(
        &self,
        id: u64,
        commit: impl FnOnce() -> SpydResult<u64>,
    ) -> SpydResult<()> {
        self.commit_with_sets(id, HashSet::new(), Vec::new(), HashSet::new(), commit)
    }

    /// Merge the transaction's local read/range/write sets into the graph,
    /// check for an rw-antidependency cycle, and run `commit` under the
    /// serialization lock.
    pub(crate) fn commit_with_sets(
        &self,
        id: u64,
        reads: HashSet<Vec<u8>>,
        ranges: Vec<(Vec<u8>, Option<Vec<u8>>)>,
        writes: HashSet<Vec<u8>>,
        commit: impl FnOnce() -> SpydResult<u64>,
    ) -> SpydResult<()> {
        let mut graph = self.graph.lock();
        let Some(mut node) = graph.nodes.get(&id).cloned() else {
            return Err(SpydError::Internal(
                "a transaction is missing from the serialization graph".to_owned(),
            ));
        };
        node.reads.extend(reads);
        for range in ranges {
            if !node.ranges.contains(&range) {
                node.ranges.push(range);
            }
        }
        node.writes.extend(writes);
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
            graph.edges.remove(&id);
            for outgoing in graph.edges.values_mut() {
                outgoing.remove(&id);
            }
            collect_garbage(&mut graph);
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
                graph.edges.remove(&id);
                for outgoing in graph.edges.values_mut() {
                    outgoing.remove(&id);
                }
                collect_garbage(&mut graph);
                return Err(error);
            }
        };
        graph.edges = edges;
        node.commit = Some(sequence);
        graph.nodes.insert(id, node);
        collect_garbage(&mut graph);
        Ok(())
    }
}

/// Prune committed nodes that can no longer be reached in any future cycle.
fn collect_garbage(graph: &mut Graph) {
    let Some(min_active) = graph
        .nodes
        .values()
        .filter(|node| node.commit.is_none())
        .map(|node| node.snapshot)
        .min()
    else {
        graph.nodes.clear();
        graph.edges.clear();
        return;
    };
    loop {
        let mut has_incoming: HashSet<u64> = HashSet::new();
        for targets in graph.edges.values() {
            has_incoming.extend(targets.iter().copied());
        }
        let removable: Vec<u64> = graph
            .nodes
            .iter()
            .filter_map(|(&id, node)| {
                let committed_before_oldest = node.commit.is_some_and(|commit| commit <= min_active);
                (committed_before_oldest && !has_incoming.contains(&id)).then_some(id)
            })
            .collect();
        if removable.is_empty() {
            break;
        }
        for id in removable {
            graph.nodes.remove(&id);
            graph.edges.remove(&id);
        }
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
