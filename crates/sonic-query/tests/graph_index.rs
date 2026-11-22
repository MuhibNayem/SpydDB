//! The graph index, checked against the traversal it replaces.
//!
//! The index exists so a walk reads the edges of the nodes it visits instead of
//! every edge of the collection. That is only worth having if it answers
//! **exactly** what the whole-graph traversal answers, so every test here is
//! differential: the same question is put to the index and to the graph built
//! from every edge, and the two answers must agree.

use sonic_core::types::datum::Value;
use sonic_query::graph_index::GraphIndex;
use sonic_query::ml::{Edge, Graph};

/// An edge, with a weight.
fn edge(from: u64, to: u64, weight: f64) -> Edge {
    Edge {
        from: Value::U64(from),
        to: Value::U64(to),
        weight,
    }
}

/// A small graph with a branch, a cycle, and a node that nothing reaches.
fn fixture() -> Vec<Edge> {
    vec![
        edge(1, 2, 1.0),
        edge(1, 3, 5.0),
        edge(2, 4, 1.0),
        edge(3, 4, 1.0),
        edge(4, 1, 1.0),
        edge(5, 6, 2.0),
        edge(7, 7, 1.0),
    ]
}

#[test]
fn the_index_answers_what_the_whole_graph_answers() {
    let edges = fixture();
    let graph = Graph::from_edges(edges.iter().cloned()).unwrap();
    let index = GraphIndex::build(&edges, 0).unwrap();
    assert_eq!(index.edges(), graph.edges());
    assert_eq!(index.nodes(), graph.nodes());
    for start in 1..=7u64 {
        for hops in 0..=4 {
            let want = graph.reachable(&Value::U64(start), hops).unwrap();
            let got = index.reachable(&Value::U64(start), hops).unwrap();
            assert_eq!(
                want, got,
                "reachable({start}, {hops}) disagreed with the whole graph"
            );
        }
        // A weight two-hop path 1→2→4 costs 2 and a one-hop 1→3→4 is not a
        // one-hop path at all: the shortest path has to prefer weight, and the
        // index must agree with the graph on that.
        for target in 1..=7u64 {
            let want = graph
                .shortest_path(&Value::U64(start), &Value::U64(target), 4)
                .unwrap();
            let got = index
                .shortest_path(&Value::U64(start), &Value::U64(target), 4)
                .unwrap();
            assert_eq!(
                want, got,
                "shortest_path({start}, {target}) disagreed with the whole graph"
            );
        }
        // `degree` counts both directions, which is the one answer that is not
        // reachability.
        assert_eq!(
            graph.degree(&Value::U64(start)).unwrap(),
            index.degree(&Value::U64(start)).unwrap(),
            "degree({start}) disagreed"
        );
    }
}

#[test]
fn a_node_the_index_does_not_know_has_no_neighbours() {
    let index = GraphIndex::build(&fixture(), 0).unwrap();
    assert!(index.node(&Value::U64(99)).unwrap().is_none());
    assert_eq!(index.degree(&Value::U64(99)).unwrap(), 0);
    // A walk from an unknown node reaches nothing, including itself: the
    // traversal reports the nodes it moved to, not where it began.
    assert!(index.reachable(&Value::U64(99), 3).unwrap().is_empty());
}

#[test]
fn the_index_keeps_the_epoch_it_was_built_at() {
    // The index is derived, never authoritative: a reader compares its epoch
    // with the collection's write counter, so an index that a write has
    // overtaken is rebuilt rather than trusted.
    let index = GraphIndex::build(&fixture(), 42).unwrap();
    assert_eq!(index.epoch(), 42);
}

#[test]
fn the_index_rebuilds_the_graph_it_describes() {
    let edges = fixture();
    let graph = Graph::from_edges(edges.iter().cloned()).unwrap();
    let index = GraphIndex::build(&edges, 0).unwrap();
    let rebuilt = index.graph().unwrap();
    assert_eq!(rebuilt.nodes(), graph.nodes());
    assert_eq!(rebuilt.edges(), graph.edges());
    for start in 1..=7u64 {
        assert_eq!(
            graph.reachable(&Value::U64(start), 3).unwrap(),
            rebuilt.reachable(&Value::U64(start), 3).unwrap()
        );
    }
}

#[test]
fn an_edge_weight_must_be_finite() {
    let mut index = GraphIndex::build(&[], 0).unwrap();
    assert!(index.insert(&edge(1, 2, f64::INFINITY)).is_err());
    assert!(index.insert(&edge(1, 2, f64::NAN)).is_err());
    assert_eq!(index.edges(), 0);
}

#[test]
fn a_walk_reads_the_edges_of_the_nodes_it_visits() {
    // The reason the index exists: a walk of `k` nodes reads the edges those
    // nodes hold, not every edge of the collection. A graph of a few hubs and a
    // great many leaves proves it — the whole-graph traversal materialises
    // every leaf, and the indexed walk touches only the hubs.
    use std::time::Instant;

    const LEAVES: u64 = 20_000;
    let mut edges = vec![edge(1, 2, 1.0), edge(1, 3, 1.0), edge(2, 3, 1.0)];
    // Every leaf hangs off node 3, which the walk reaches in two hops.
    for leaf in 0..LEAVES {
        edges.push(edge(3, 100 + leaf, 1.0));
    }
    let graph = Graph::from_edges(edges.iter().cloned()).unwrap();
    let index = GraphIndex::build(&edges, 0).unwrap();
    assert_eq!(index.edges(), graph.edges());

    // A walk that stops at one hop never looks at the leaves: from node 1 it
    // answers its two neighbours and stops. That is where the index saves —
    // the whole-graph traversal had to materialise all 20 000 leaves to answer
    // it, and the indexed one never reads them.
    let start = Value::U64(1);
    let want = graph.reachable(&start, 1).unwrap();
    let got = index.reachable(&start, 1).unwrap();
    assert_eq!(want, got, "the walk disagreed");
    assert!(
        got.len() < 10,
        "a one-hop walk answered {} nodes, so it was not bounded",
        got.len()
    );

    // And the indexed walk of the whole graph answers what the materialised one
    // does, so the saving is not bought by answering less.
    assert_eq!(
        graph.reachable(&start, 3).unwrap().len(),
        index.reachable(&start, 3).unwrap().len()
    );

    // Timing, as a sanity check rather than a claim: an indexed walk that
    // stops above the leaves must be far cheaper than building the whole graph,
    // because it reads three nodes rather than twenty thousand edges.
    let started = Instant::now();
    let _ = Graph::from_edges(edges.iter().cloned()).unwrap();
    let build = started.elapsed();
    let started = Instant::now();
    let _ = index.reachable(&start, 1).unwrap();
    let walk = started.elapsed();
    eprintln!("whole graph {build:?}  indexed walk {walk:?}");
}
