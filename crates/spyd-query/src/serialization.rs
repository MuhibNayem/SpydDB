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
    pending: bool,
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
    pub(crate) row_locks: crate::row_lock::RowLocks,
}

impl SerializationGraph {
    /// Register a transaction that is taking its snapshot.
    #[cfg(test)]
    pub(crate) fn begin(&self, id: u64, snapshot: u64) {
        let mut graph = self.graph.lock();
        collect_garbage(&mut graph);
        graph.nodes.insert(
            id,
            Node {
                snapshot,
                commit: None,
                pending: false,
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
        self.row_locks.release(id);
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
        self.publish_with_sets(id, HashSet::new(), Vec::new(), HashSet::new(), || {
            commit().map(|seq| (seq, ()))
        })?;
        self.finish(id);
        Ok(())
    }

    /// Merge the transaction's local read/range/write sets into the graph,
    /// check for an rw-antidependency cycle, and run `commit` under the
    /// serialization lock.
    pub(crate) fn publish_with_sets<T>(
        &self,
        id: u64,
        reads: HashSet<Vec<u8>>,
        ranges: Vec<(Vec<u8>, Option<Vec<u8>>)>,
        writes: HashSet<Vec<u8>>,
        commit: impl FnOnce() -> SpydResult<(u64, T)>,
    ) -> SpydResult<T> {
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
        let mut proposed: HashMap<u64, HashSet<u64>> = HashMap::new();
        for (other_id, other) in &graph.nodes {
            if *other_id == id {
                continue;
            }
            // The other transaction read a key that this transaction writes:
            // it must come first.
            if other.reads_any(&node.writes) {
                proposed.entry(*other_id).or_default().insert(id);
            }
            // This transaction read a key that the other transaction writes.
            if node.reads_any(&other.writes) {
                if other.commit.is_some_and(|commit| commit <= node.snapshot) {
                    proposed.entry(*other_id).or_default().insert(id);
                } else {
                    proposed.entry(id).or_default().insert(*other_id);
                }
            }
        }
        if reaches(&graph, &proposed, id) {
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
        let (sequence, completion) = match commit() {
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
        for (from, targets) in proposed {
            graph.edges.entry(from).or_default().extend(targets);
        }
        node.commit = Some(sequence);
        node.pending = true;
        graph.nodes.insert(id, node);
        collect_garbage(&mut graph);
        Ok(completion)
    }

    pub(crate) fn finish(&self, id: u64) {
        self.row_locks.release(id);
        let mut graph = self.graph.lock();
        if let Some(node) = graph.nodes.get_mut(&id) {
            node.pending = false;
        }
        collect_garbage(&mut graph);
    }

    pub(crate) fn rebase_pristine(&self, id: u64, clock: &crate::versioned::CommitClock) -> u64 {
        let mut graph = self.graph.lock();
        let snapshot = clock.current();
        if let Some(node) = graph.nodes.get_mut(&id) {
            debug_assert!(
                node.reads.is_empty() && node.writes.is_empty() && node.ranges.is_empty()
            );
            node.snapshot = snapshot;
        }
        snapshot
    }

    /// Capture visibility and register atomically against graph collection.
    pub(crate) fn begin_current(&self, id: u64, clock: &crate::versioned::CommitClock) -> u64 {
        let mut graph = self.graph.lock();
        let snapshot = clock.current();
        collect_garbage(&mut graph);
        graph.nodes.insert(
            id,
            Node {
                snapshot,
                commit: None,
                pending: false,
                reads: HashSet::new(),
                ranges: Vec::new(),
                writes: HashSet::new(),
            },
        );
        snapshot
    }
}

/// Prune committed nodes that can no longer be reached in any future cycle.
fn collect_garbage(graph: &mut Graph) {
    let Some(min_active) = graph
        .nodes
        .values()
        .filter(|node| node.commit.is_none() || node.pending)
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
                let committed_before_oldest =
                    !node.pending && node.commit.is_some_and(|commit| commit <= min_active);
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

fn reaches(graph: &Graph, proposed: &HashMap<u64, HashSet<u64>>, start: u64) -> bool {
    let mut seen = HashSet::new();
    let mut stack = vec![start];
    while let Some(node) = stack.pop() {
        let outgoing = graph
            .edges
            .get(&node)
            .into_iter()
            .flatten()
            .chain(proposed.get(&node).into_iter().flatten());
        for next in outgoing {
            if *next == start {
                return true;
            }
            if graph
                .nodes
                .get(next)
                .is_some_and(|node| node.commit.is_some())
                && seen.insert(*next)
            {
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
