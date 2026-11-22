# ML, graph, and inference

This document specifies the machine-learning, graph, and inference surface of
SonicDB. It covers **P3-25**.

The guiding rule is that a database is not a training framework. SonicDB
**scores** a row with a model, **traverses** a graph that is stored as rows, and
**fits a small model over the rows a statement already reads** — the one thing a
stored model cannot do, which is learn from the data as it is now. It does not
bundle a model, does not need an inference runtime, and does not pretend that a
linear model is a deep network.

## Three parts

| Part | Module | What it does |
|---|---|---|
| Numeric kernels | `ml` | dot, norm, distance, similarity, normalize, centroid, scaling, softmax, sigmoid |
| Training | `ml` | `train` fits a linear or logistic model by deterministic gradient descent; `fit_quality` reports the fit it reached; `| agg ml_train(features)` fits one model per group over the rows of the relation |
| Inference | `ml::Model` | linear, logistic, and decision-list models in JSON |
| Graph | `ml::Graph` | reachability, shortest path, degree, over a stored edge list |

## Numeric kernels

These are the exact functions, defined once so a query and a client cannot
disagree:

```text
vector_dot(a, b)        Σ aᵢbᵢ
vector_norm(a)          √(Σ aᵢ²)
vector_distance(a, b)   √(Σ (aᵢ-bᵢ)²)          (already existed)
vector_similarity(a, b) Σ aᵢbᵢ / (‖a‖‖b‖)      (already existed)
vector_normalize(a)     a / ‖a‖
vector_centroid(v1…)    element-wise mean
```

A vector longer than `MAX_VECTOR = 65 536` is refused; a mismatched length is
refused with the two lengths named; a zero vector normalises to itself rather
than dividing by zero.

### In SonicQL

```text
products | where vector_similarity(embedding, $1) > 0.8
         | pick id, vector_norm(embedding) as length
```

## Inference

A model is JSON. Three shapes are defined, and an unknown `kind` is refused
rather than guessed:

```json
{ "kind": "linear",  "weights": [0.1, 0.01], "bias": 0.0 }
{ "kind": "logistic", "weights": [1.0], "bias": -50.0, "threshold": 0.5 }
{ "kind": "decision_list",
  "rules": [
    { "feature": 0, "op": "less",             "value": 60, "score": 1 },
    { "feature": 0, "op": "greater_or_equal", "value": 60, "score": 2 }
  ],
  "default": 0 }
```

### Scoring a row

```text
customers | where ml_class($model, age) | pick id
customers | sort ml_score($model, age, income) desc | pick id
```

The model is the first argument and may be a literal or a field:

```text
models | join customers on true
        | where models.id == 1
        | pick ml_score(models.body, customers.age, customers.income) as score
```

`ml_score` answers the raw score; `ml_class` answers a boolean using the
model's threshold.

### The null rule

A null feature is an **error**, not a zero. A model that silently reads a
missing value as zero makes a wrong prediction and says nothing about it.
Replace it explicitly:

```text
| pick ml_score($model, coalesce(age, 0)) as score
```

This rule is enforced twice: in the compiler path and in the interpreter path,
because `ml_score` is evaluated *before* the generic "any argument is null →
null" rule that the rest of the function set uses.

## Graph

There is no second graph store. A graph is a collection whose rows are edges:

```text
edges { id: u64 primary, from_id: u64, to_id: u64, weight: f64 }
```

That buys the graph every property the table already has: it is transactional,
tenant-scoped, covered by row policies, backed up, and restored with the data.

```rust
let graph = Graph::from_edges(rows.into_iter().map(|row| Edge {
    from: row[0].clone(),
    to: row[1].clone(),
    weight: row[2].as_f64(),
}))?;

graph.reachable(&Value::U64(1), 2)?;          // nodes within two hops
graph.shortest_path(&Value::U64(1), &Value::U64(4), 4)?;  // Dijkstra
graph.degree(&Value::U64(3))?;                 // in + out
```

### Connected components and triangles

`Graph` also answers two questions about the graph as a whole, both of which
read every edge and neither of which the indexed walk can serve:

```rust
graph.components()?;   // the weakly connected components, each in key order
graph.triangles()?;    // how many three-node cycles it holds
```

**Components are weakly connected**: two nodes belong together when a path joins
them **ignoring** edge direction. That is a different question from strongly
connected components, and the tests use a V — two sources feeding one sink — as
the shape that distinguishes the two readings, because a forward chain answers
both the same and would let a directed implementation pass. A node that only
ever appears as an edge's target is a node of the graph and is in a component;
the walk uses an explicit stack, so a component of a million nodes cannot
overflow the stack.

**Triangles** are counted once each: the three nodes are ordered by their key and
only `a→b`, `b→c` and `a→c` are looked up in that order, so writing the same
triangle in every direction still counts one, and a square counts none.

`components_agree_with_the_brute_force_answer` compares the method against a
brute-force union of the edge list, and both new tests were verified to fail
when the reverse edge stops being followed and when a triangle stops being
deduplicated.

**Not served by the index.** `GraphIndex` keeps `incoming` as a count, not as a
list, so it cannot enumerate a node's incoming neighbours — which is exactly
what both of these need in order to read an edge in both directions. Adding them
there means keeping the incoming list, which is a change to the index's memory
shape rather than an addition to it, so it is not done yet. `Graph` is the
documented whole-graph API and is where they live.

### Strongly connected components and pagerank

Two more whole-graph questions, both reading every edge:

```rust
graph.strongly_connected_components();  // Tarjan, over an explicit stack
graph.pagerank(0.85, 1e-12, 200)?;      // (node, rank), in key order
```

**Strong components answer the other reading of [`Graph::components`].** A one-way
chain is three strong components and one weak one, and the test uses exactly that
shape — a cycle would pass either reading, so it would not prove anything. A tail
feeding a cycle gives three components (`{0}`, `{1}`, `{2,3}`), which is also
required.

**Pagerank** spreads each node's rank over the nodes it points at, with the
dangling mass — a node that points nowhere — spread over every node so the ranks
always sum to one. Writing the test taught me that the first implementation did
not do this: with a dangling node the ranks summed to **0.235**, and the test
caught it before the code shipped. Damping and tolerance are both validated
(`1.0` diverges, `0.0` is a legitimate uniform rank rather than an error, a zero
tolerance never converges), and the passes are bounded by
`MAX_PAGERANK_ITERATIONS`.

Both were verified to fail when broken: making every node its own strong
component and removing the dangling redistribution each fail their test.

### Betweenness centrality and communities

```rust
graph.betweenness();          // (node, share of shortest paths through it)
graph.communities(50)?;        // label propagation, deterministic
```

**Betweenness** is Brandes' accumulation on the graph read as undirected: a
breadth-first pass per node, then the dependencies accumulated from the farthest
nodes back, with each pair counted once. My first test asserted the middle of a
five-node path held 3.0 and the code answered 4.0 — **the code was right and my
expectation was wrong**: enumerating the ten pairs, node 3 lies on 1-4, 1-5,
2-4 and 2-5. The test now asserts all three interior values (4.0, 3.0, 3.0)
against that enumeration, which is the reference rather than a guess.

**Communities** is label propagation: every node starts alone, each pass takes
the label most of its neighbours hold, and a pass that changes nothing converges.
Ties break towards the smallest label, so the answer is deterministic — the test
requires the same graph to answer the same partition twice, which an
implementation that broke ties by iteration order would not. The shape used is
two triangles joined by a single edge, because each triangle then holds two of
its own labels against the one across the bridge: a single triangle would
converge to one community under either implementation and would prove nothing.

Both were verified to fail when broken — zeroing the dependency accumulation and
forcing every node to label zero each fail their test.

### The graph index

Building the whole adjacency answers any question, and reads every edge to do
it: `degree(1)` — a question about one node — materialised the entire graph.

`GraphIndex` holds the adjacency per node instead, keyed by the node key:

```rust
let index = GraphIndex::build(&edges, epoch)?;
index.reachable(&Value::U64(1), 1)?;   // reads node 1's edges and stops
index.shortest_path(&start, &target, 4)?;
index.degree(&Value::U64(3))?;
```

A walk of `k` nodes then reads the edges those `k` nodes hold. Measured over a
graph of 20 000 leaf edges, a one-hop walk from a hub:

| | |
|---|---|
| building the whole adjacency | 22.4 ms |
| the indexed walk | **19.8 µs** (1 130x) |

The index is **derived, never authoritative.** It is stamped with the write
counter of the collection it was built from (`epoch`), and a reader that finds
the counter has moved rebuilds it from the rows rather than trusting it — the
same contract the columnar zone maps use. `tests/graph_index.rs` requires the
index to answer exactly what `Graph` built from every edge answers: reachability
at every hop count, Dijkstra paths including their parent chain, degree, and a
rebuilt graph.

### Properties

- **Directed.** An edge is followed `from → to`. An undirected graph adds the
  reverse edge, which is a property of the data rather than of the traversal.
- **Weighted.** The shortest path minimises total weight, not hop count.
  `the_shortest_path_prefers_weight_over_hops` proves that a two-hop path of
  weight 2 beats a one-hop path of weight 5.
- **Deterministic.** Ties are broken by node key, so two equal-weight paths
  answer the same one on every run.
- **Bounded.** At most `MAX_HOPS = 16` hops and `MAX_VISITED = 100 000` nodes.
  A query cannot be made to walk a graph forever.
- **A missing path is `None`**, not an error: a node that has no path is a
  legitimate answer.

### Node types

A node is an integer or a text. The key encoding is the same one the row store
uses, so a graph over `u64` ids and a graph over text ids both order and
compare correctly. A float, an array, or a null node is refused.

## What is not implemented

- **Training beyond linear and logistic.** `ml::train` fits those two by
  gradient descent, in a statement through `| agg ml_train(features)`. There is
  no tree, no network, and no persistence of a fitted model beyond the JSON the
  aggregate answers.
- **A native code generator for models.** A model is evaluated by the compiled
  expression evaluator or the interpreter; there is no generated machine code
  for one.
- **Graph algorithms beyond reachability, shortest path, and degree.** PageRank,
  community detection, and connected components are not implemented.
- **A traversal that is planned rather than called.** The index is a library
  API: a statement cannot yet write a traversal, because a walk over a relation
  is not one of the plan's scan shapes. Exposing it needs a plan node, not a
  function.

## A third training target: nearest neighbours

`| agg ml_train(features)` fits a model over the rows a relation reads. It had
two targets, both of which fit **weights**: a regression (least squares) and a
classification (logistic loss). Both can only answer a shape that a hyperplane
separates.

`TrainingTarget::Neighbours { neighbours }` is a third: it does not fit weights
at all, it remembers the rows. A score is the mean answer of the `k` remembered
rows nearest the features, by squared distance with ties broken by position, so
the answer does not depend on the sort's stability.

```rust
let model = train(&rows, TrainingTarget::Neighbours { neighbours: 3 }, &options)?;
model.score(&features)?;
```

It is the target to reach for when the shape is unknown — a step, a cycle, a
cluster — which no straight line fits. `tests` require it to answer a step
exactly with one neighbour (0 below the step, 1 at and above it) and to report a
fit-quality error of zero on the rows it memorised, to smooth that step with
three, and to refuse a `k` of zero, a `k` above `MAX_NEIGHBOURS_READ`, and a
feature vector of the wrong width. The model survives its own JSON form, so it
can be stored and scored like any other.

The bounds are deliberate: a model is a value of a result row, so it remembers at
most 10 000 rows and reads at most 256 of them.

**The SQL surface now exists.** `MlTrain` is a first-class `AggregateKind` that
carries its target, the way `ApproxPercentile` carries its fraction, so a
statement names it:

```sql
t | group by grp | agg ml_train(features) as model     -- regression, or a
                                                       -- classification when
                                                       -- the output is boolean
t | group by grp | agg ml_train(features, 3) as model  -- three nearest rows
```

The row count is checked where the statement is analysed: `ml_train(field, 0)`,
a count that is not a whole number written in place, and a count above the bound
are each refused with a message that says what to write instead.
`tests/ml_train.rs` requires the two-argument form to fit a
`Model::NearestNeighbours` at the `k` it named, to read the fixture's own
`target = 2 * feature + 1` back where a row sits, and to be refused for all
three bad counts; both new tests were verified to fail when the wiring is
broken.

## A fourth training target: the stump

`TrainingTarget::Stump` fits a **one-cut decision list**: it tries every feature
and every cut between two of its values, and keeps the cut whose two sides differ
most in their mean answer.

```rust
let model = train(&rows, TrainingTarget::Stump, &options)?;   // a DecisionList
```

It is the only model here a person can read — the rule is a feature, an operator
and a threshold — and it is what to reach for when the question is *which*
feature matters and where it splits, rather than how to predict a value. It fills
the gap in the other direction from `Neighbours`: that one memorises, this one
answers in two numbers.

The test requires it to find the cut at 3.5 on the feature that actually splits a
step function (0 below four, 1 at or above), to ignore a second feature that
carries only noise, to answer both sides correctly and report a fit-quality error
of zero, to refuse a feature set with one distinct value — there is no cut — and
to survive its own JSON form. It was verified to fail when the cut is chosen as
the *first* candidate rather than the widest.
