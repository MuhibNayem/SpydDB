//! ML, graph, and inference features through SonicQL.

use std::path::Path;

use sonic_core::config::{SonicConfig, WalDurability};
use sonic_core::types::datum::Value;
use sonic_query::Database;
use sonic_query::ml::{Edge, Graph, Model};
use tempfile::TempDir;

fn config(directory: &Path) -> SonicConfig {
    let mut config = SonicConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    config.wal.durability = WalDurability::Async;
    config.memtable.max_size_bytes = 256 * 1024;
    config.buffer_pool.pool_size_pages = 128;
    config
}

fn open(directory: &Path) -> Database {
    Database::open(&config(directory)).unwrap()
}

fn run(database: &Database, source: &str) -> sonic_query::QueryResult {
    database
        .execute(source)
        .unwrap_or_else(|error| panic!("{error}\nin: {source}"))
}

fn f64s(result: &sonic_query::QueryResult, column: &str) -> Vec<f64> {
    result
        .column(column)
        .unwrap()
        .into_iter()
        .map(|value| match value {
            Value::F64(value) => value,
            other => panic!("unexpected {other:?}"),
        })
        .collect()
}

/// A model as a SonicQL string literal: the quote of the literal is `"`, so
/// every inner quote is escaped.
fn literal(model: &str) -> String {
    format!("\"{}\"", model.replace('"', "\\\""))
}

fn customers(database: &Database) {
    run(
        database,
        "create collection customers { id: u64 primary, age: i64, income: i64, \
         churn: i64 }",
    );
    run(
        database,
        "customers | insert [
            { id: 1, age: 25, income: 40, churn: 0 },
            { id: 2, age: 45, income: 80, churn: 0 },
            { id: 3, age: 68, income: 30, churn: 1 }
        ]",
    );
}

#[test]
fn vector_kernels_run_in_a_pipeline() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection embeddings { id: u64 primary, a: vector(3), b: vector(3) }",
    );
    run(
        &database,
        "embeddings | insert { id: 1, a: [1.0, 2.0, 3.0], b: [4.0, 5.0, 6.0] }",
    );
    let result = run(
        &database,
        "embeddings | pick vector_dot(a, b) as dot, vector_norm(a) as norm",
    );
    assert_eq!(f64s(&result, "dot"), [32.0]);
    assert!((f64s(&result, "norm")[0] - 3.7416573867739413).abs() < 1e-12);
}

#[test]
fn vector_normalize_gives_a_unit_vector() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection embeddings { id: u64 primary, a: vector(2) }",
    );
    run(&database, "embeddings | insert { id: 1, a: [3.0, 4.0] }");
    let result = run(
        &database,
        "embeddings | pick vector_norm(vector_normalize(a)) as length",
    );
    assert!((f64s(&result, "length")[0] - 1.0).abs() < 1e-6);
}

#[test]
fn a_linear_model_scores_a_row() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    customers(&database);
    let model = r#"{"kind":"linear","weights":[0.1,0.01],"bias":0.0}"#;
    let source = format!(
        "customers | sort id | pick ml_score({}, age, income) as score",
        literal(model)
    );
    let result = run(&database, &source);
    let scores = f64s(&result, "score");
    assert!((scores[0] - 2.9).abs() < 1e-9);
    assert!((scores[1] - 5.3).abs() < 1e-9);
    assert!((scores[2] - 7.1).abs() < 1e-9);
}

#[test]
fn a_logistic_model_assigns_a_class() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    customers(&database);
    let model = r#"{"kind":"logistic","weights":[1.0],"bias":-50.0,"threshold":0.5}"#;
    let source = format!(
        "customers | sort id | pick ml_class({}, age) as class",
        literal(model)
    );
    let result = run(&database, &source);
    assert_eq!(
        result.column("class").unwrap(),
        [Value::Bool(false), Value::Bool(false), Value::Bool(true)]
    );
}

#[test]
fn a_model_filters_a_query() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    customers(&database);
    let model = r#"{"kind":"logistic","weights":[1.0],"bias":-50.0}"#;
    let source = format!(
        "customers | where ml_class({}, age) | pick id",
        literal(model)
    );
    let result = run(&database, &source);
    assert_eq!(result.column("id").unwrap(), [Value::U64(3)]);
}

#[test]
fn a_decision_list_orders_a_result() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    customers(&database);
    let model = r#"{"kind":"decision_list","rules":[{"feature":0,"op":"less","value":60,"score":1},{"feature":0,"op":"greater_or_equal","value":60,"score":2}],"default":0}"#;
    let source = format!(
        "customers | sort ml_score({}, age) desc, id | pick id",
        literal(model)
    );
    let result = run(&database, &source);
    assert_eq!(
        result.column("id").unwrap(),
        [Value::U64(3), Value::U64(1), Value::U64(2)]
    );
}

#[test]
fn a_model_read_from_a_collection_scores_a_row() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    customers(&database);
    run(
        &database,
        "create collection models { id: u64 primary, body: text }",
    );
    run(
        &database,
        r#"models | insert { id: 1, body: "{\"kind\":\"linear\",\"weights\":[0.1,0.01],\"bias\":0.0}" }"#,
    );
    let result = run(
        &database,
        "models | join customers on true | where models.id == 1 and customers.id == 3 \
         | pick ml_score(models.body, customers.age, customers.income) as score",
    );
    assert!((f64s(&result, "score")[0] - 7.1).abs() < 1e-9);
}

#[test]
fn a_null_feature_is_refused_by_a_model() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection customers { id: u64 primary, age: i64 }",
    );
    run(
        &database,
        "customers | insert [{ id: 1, age: 30 }, { id: 2, age: null }]",
    );
    let model = r#"{"kind":"linear","weights":[1.0],"bias":0.0}"#;
    let source = format!(
        "customers | pick ml_score({}, age) as score",
        literal(model)
    );
    let error = database
        .execute(&source)
        .expect_err("a null feature is refused");
    assert!(format!("{error}").contains("null"), "unexpected: {error}");
}

#[test]
fn a_raw_predictor_can_be_normalized_and_scaled() {
    let model = Model::parse(r#"{"kind":"linear","weights":[2.0,3.0],"bias":1.0}"#).unwrap();
    assert_eq!(model.score(&[1.0, 2.0]).unwrap(), 9.0);
    let scaled = sonic_query::ml::min_max_scale(&[1.0, 2.0, 3.0]);
    assert_eq!(scaled, [0.0, 0.5, 1.0]);
    let soft = sonic_query::ml::softmax(&[1.0, 2.0, 3.0]);
    assert!((soft.iter().sum::<f64>() - 1.0).abs() < 1e-12);
}

#[test]
fn a_graph_traversal_reads_a_stored_edge_list() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection edges { id: u64 primary, from_id: u64, to_id: u64, weight: f64 }",
    );
    run(
        &database,
        "edges | insert [
            { id: 1, from_id: 1, to_id: 2, weight: 1.0 },
            { id: 2, from_id: 2, to_id: 3, weight: 1.0 },
            { id: 3, from_id: 1, to_id: 3, weight: 5.0 },
            { id: 4, from_id: 3, to_id: 4, weight: 1.0 }
        ]",
    );
    let rows = run(&database, "edges | pick from_id, to_id, weight").rows;
    let edges: Vec<Edge> = rows
        .iter()
        .map(|row| Edge {
            from: row[0].clone(),
            to: row[1].clone(),
            weight: match row[2] {
                Value::F64(value) => value,
                ref other => panic!("unexpected {other:?}"),
            },
        })
        .collect();
    let graph = Graph::from_edges(edges).unwrap();
    assert_eq!(graph.nodes(), 4);
    assert_eq!(graph.edges(), 4);
    let reachable = graph.reachable(&Value::U64(1), 2).unwrap();
    assert_eq!(reachable.len(), 3, "the traversal reaches 2, 3 and 4");
    let (path, cost) = graph
        .shortest_path(&Value::U64(1), &Value::U64(4), 4)
        .unwrap()
        .unwrap();
    assert_eq!(cost, 3.0, "1 -> 2 -> 3 -> 4 is cheaper than through 5.0");
    assert_eq!(path.len(), 4);
}

#[test]
fn a_graph_respects_the_hop_and_visit_bounds() {
    let graph = Graph::from_edges([Edge {
        from: Value::U64(1),
        to: Value::U64(2),
        weight: 1.0,
    }])
    .unwrap();
    assert!(graph.reachable(&Value::U64(1), 100).is_err());
    assert!(
        graph
            .shortest_path(&Value::U64(1), &Value::U64(2), 100)
            .is_err()
    );
}

#[test]
fn a_centroid_of_a_stored_column_is_the_mean_vector() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection points { id: u64 primary, v: vector(2) }",
    );
    run(
        &database,
        "points | insert [{ id: 1, v: [1.0, 2.0] }, { id: 2, v: [3.0, 4.0] }]",
    );
    // The centroid is a function of the vectors that a query collected, not
    // an aggregate: it reads the array of vectors a group produced.
    let vectors: Vec<Vec<f32>> = run(&database, "points | sort id | pick v")
        .column("v")
        .unwrap()
        .into_iter()
        .map(|value| match value {
            Value::Vector(values) => values.to_vec(),
            other => panic!("unexpected {other:?}"),
        })
        .collect();
    let middle = sonic_query::ml::centroid(&vectors).unwrap();
    assert_eq!(middle, [2.0, 3.0]);
}

#[test]
fn a_graph_over_text_nodes_works_too() {
    let graph = Graph::from_edges([
        Edge {
            from: Value::Text("a".into()),
            to: Value::Text("b".into()),
            weight: 2.5,
        },
        Edge {
            from: Value::Text("b".into()),
            to: Value::Text("c".into()),
            weight: 2.5,
        },
    ])
    .unwrap();
    let (path, cost) = graph
        .shortest_path(&Value::Text("a".into()), &Value::Text("c".into()), 2)
        .unwrap()
        .unwrap();
    assert_eq!(cost, 5.0);
    assert_eq!(path.len(), 3);
}

/// Rows of `(target, features...)` generated from a known model, so a fit can
/// be required to recover it.
fn synthetic(weights: &[f64], bias: f64, rows: usize) -> Vec<Vec<f64>> {
    let mut out = Vec::with_capacity(rows);
    for index in 0..rows {
        // Deterministic features spread over the range a real column would
        // take, without a random generator.
        let features: Vec<f64> = weights
            .iter()
            .enumerate()
            .map(|(slot, _)| ((index * (slot + 3) + slot) % 17) as f64 / 4.0)
            .collect();
        let target = weights
            .iter()
            .zip(&features)
            .map(|(weight, feature)| weight * feature)
            .sum::<f64>()
            + bias;
        let mut row = vec![target];
        row.extend(features);
        out.push(row);
    }
    out
}

#[test]
fn a_linear_model_is_fitted_to_the_rows_it_learns_from() {
    // Training is the one thing a stored model cannot do. A fit that does not
    // move the weights would still answer every existing test, so this one
    // requires the model to recover a known relationship and to be measurably
    // better than the model it started from.
    use sonic_query::ml::{TrainingOptions, TrainingTarget, fit_quality, train};

    let rows = synthetic(&[3.0, -2.0, 0.5], 1.5, 200);
    let untrained = sonic_query::ml::Model::Linear {
        weights: vec![0.0; 3],
        bias: 0.0,
    };
    let before = fit_quality(&untrained, &rows, TrainingTarget::Regression).unwrap();
    let model = train(
        &rows,
        TrainingTarget::Regression,
        &TrainingOptions {
            epochs: 2_000,
            learning_rate: 0.05,
            l2: 0.0,
            threshold: 0.5,
        },
    )
    .unwrap();
    let after = fit_quality(&model, &rows, TrainingTarget::Regression).unwrap();
    assert!(
        after < before / 10.0,
        "the fit did not improve: {before} before, {after} after"
    );
    // And the weights it learned are the ones the rows were made from, to a
    // tolerance that a converged fit meets.
    let sonic_query::ml::Model::Linear { weights, bias } = &model else {
        panic!("a regression fit is linear");
    };
    for (learned, expected) in weights.iter().zip([3.0, -2.0, 0.5]) {
        assert!(
            (learned - expected).abs() < 0.2,
            "the fit learned {learned}, the rows were made with {expected}"
        );
    }
    assert!((bias - 1.5).abs() < 0.2, "the fit learned bias {bias}");
}

#[test]
fn a_logistic_model_learns_a_separable_class() {
    // A logistic fit is the same descent against the logistic loss. The rows
    // are separated by one feature, so a fit that learned anything classifies
    // every one of them and the threshold it reports decides them.
    use sonic_query::ml::{TrainingOptions, TrainingTarget, fit_quality, train};

    let mut rows = Vec::new();
    for index in 0..100 {
        let feature = index as f64 / 10.0;
        rows.push(vec![if feature > 5.0 { 1.0 } else { 0.0 }, feature]);
    }
    let model = train(
        &rows,
        TrainingTarget::Classification,
        &TrainingOptions {
            epochs: 5_000,
            learning_rate: 0.5,
            l2: 0.0,
            threshold: 0.5,
        },
    )
    .unwrap();
    let accuracy = fit_quality(&model, &rows, TrainingTarget::Classification).unwrap();
    assert!(
        accuracy > 0.99,
        "a separable class was classified at {accuracy}"
    );
}

#[test]
fn training_refuses_rows_it_cannot_learn_from() {
    // Every one of these would otherwise produce a model that answers numbers
    // with no meaning: a null target, a mixed width, a class that is not zero
    // or one, a divergent rate.
    use sonic_query::ml::{TrainingOptions, TrainingTarget, train};

    let options = TrainingOptions::default();
    for (name, rows, target) in [
        ("no rows", Vec::new(), TrainingTarget::Regression),
        (
            "a row with only a target",
            vec![vec![1.0]],
            TrainingTarget::Regression,
        ),
        (
            "rows of different widths",
            vec![vec![1.0, 2.0], vec![1.0, 2.0, 3.0]],
            TrainingTarget::Regression,
        ),
        (
            "a class that is not zero or one",
            vec![vec![0.5, 1.0]],
            TrainingTarget::Classification,
        ),
        (
            "a value that is not finite",
            vec![vec![f64::INFINITY, 1.0]],
            TrainingTarget::Regression,
        ),
    ] {
        assert!(
            train(&rows, target, &options).is_err(),
            "training accepted {name}"
        );
    }
    // A rate that cannot converge is refused by its value, not by a later
    // overflow.
    assert!(
        train(
            &synthetic(&[1.0], 0.0, 20),
            TrainingTarget::Regression,
            &TrainingOptions {
                learning_rate: 0.0,
                ..TrainingOptions::default()
            },
        )
        .is_err()
    );
}

#[test]
fn a_trained_model_is_reproducible_and_scoreable() {
    // The same rows and options must give the same weights, or a model trained
    // by a statement could not be stored and compared. And the model must be
    // usable by the scorer, which is what `ml_score` calls.
    use sonic_query::ml::{TrainingOptions, TrainingTarget, score_row, train};

    let rows = synthetic(&[1.5, -0.5], 0.25, 60);
    let options = TrainingOptions {
        epochs: 500,
        learning_rate: 0.1,
        l2: 0.01,
        threshold: 0.5,
    };
    let first = train(&rows, TrainingTarget::Regression, &options).unwrap();
    let second = train(&rows, TrainingTarget::Regression, &options).unwrap();
    assert_eq!(first, second, "two fits of the same rows disagreed");
    // The scorer reads the row's fields by position; positions 1 and 2 are the
    // features, because position 0 holds the target.
    let row = rows[0]
        .iter()
        .map(|value| sonic_core::types::datum::Value::F64(*value))
        .collect::<Vec<_>>();
    let score = score_row(&first, &row, &[1, 2]).unwrap();
    assert!(score.is_finite(), "a trained model scored {score}");
}

#[test]
fn closeness_answers_the_hand_computed_distance_of_a_path() {
    // A five-node path 1-2-3-4-5, read undirected. Distances from the middle
    // node 3 are 1,1,2,2: four reached, total 6, so the classical
    // `(reached / total) * reached` is (4/6)*4 = 2.666.., and from the end node
    // 1 they are 1,2,3,4: (4/10)*4 = 1.6. Ordering is the claim: a centre is
    // closer to everything than an end is, and a method that summed raw
    // distances the right way round would invert that.
    let graph = Graph::from_edges([
        Edge {
            from: Value::U64(1),
            to: Value::U64(2),
            weight: 1.0,
        },
        Edge {
            from: Value::U64(2),
            to: Value::U64(3),
            weight: 1.0,
        },
        Edge {
            from: Value::U64(3),
            to: Value::U64(4),
            weight: 1.0,
        },
        Edge {
            from: Value::U64(4),
            to: Value::U64(5),
            weight: 1.0,
        },
    ])
    .unwrap();
    let closeness: std::collections::BTreeMap<u64, f64> = graph
        .closeness()
        .into_iter()
        .map(|(key, value)| {
            // The key is the node's byte-order form; every node here is a
            // `u64` written the same way, so it is read back as one.
            // The key is a presence marker followed by the big-endian value.
            let node =
                u64::from_be_bytes(key[1..].try_into().expect("an encoded u64 is nine bytes"));
            (node, value)
        })
        .collect();
    assert_eq!(closeness.len(), 5, "every node answers once");

    // The claim is the *shape*, which is what a wrong formula breaks: centre
    // above ends, and symmetric nodes equal.
    let centre = closeness[&3];
    let near = closeness[&2];
    let end = closeness[&1];
    assert!(centre > near, "3 ({centre}) should exceed 2 ({near})");
    assert!(near > end, "2 ({near}) should exceed 1 ({end})");
    assert_eq!(end, closeness[&5], "a path is symmetric");
    assert_eq!(near, closeness[&4], "a path is symmetric");

    // And the middle node's exact value: four nodes reached at 1,1,2,2.
    let expected = (4.0 / 6.0) * 4.0;
    assert!(
        (centre - expected).abs() < 1e-9,
        "3 answered {centre}, the distances 1,1,2,2 give {expected}"
    );
    // The end node: 1,2,3,4.
    let expected = (4.0 / 10.0) * 4.0;
    assert!(
        (end - expected).abs() < 1e-9,
        "1 answered {end}, the distances 1,2,3,4 give {expected}"
    );
}

#[test]
fn modularity_prefers_the_structure_over_a_cut_through_it() {
    // Two triangles joined by a single edge, with every edge written once. A
    // community is named by an internal key, so the partition is built from the
    // keys `closeness` reports rather than by writing bytes a test should not
    // know.
    let graph = Graph::from_edges([
        Edge {
            from: Value::U64(1),
            to: Value::U64(2),
            weight: 1.0,
        },
        Edge {
            from: Value::U64(2),
            to: Value::U64(3),
            weight: 1.0,
        },
        Edge {
            from: Value::U64(3),
            to: Value::U64(1),
            weight: 1.0,
        },
        Edge {
            from: Value::U64(4),
            to: Value::U64(5),
            weight: 1.0,
        },
        Edge {
            from: Value::U64(5),
            to: Value::U64(6),
            weight: 1.0,
        },
        Edge {
            from: Value::U64(6),
            to: Value::U64(4),
            weight: 1.0,
        },
        Edge {
            from: Value::U64(3),
            to: Value::U64(4),
            weight: 1.0,
        },
    ])
    .unwrap();
    // `closeness` answers every node once, in key order, which is node order
    // for these keys.
    let keys: Vec<Vec<u8>> = graph.closeness().into_iter().map(|(key, _)| key).collect();
    assert_eq!(keys.len(), 6, "every node is named once");

    // The triangles themselves: {1,2,3} and {4,5,6}, which keep five of the
    // seven edges inside.
    let triangles = vec![keys[0..3].to_vec(), keys[3..6].to_vec()];
    let structure = graph.modularity(&triangles).unwrap();
    assert!(
        structure > 0.0,
        "the two triangles should beat chance, answered {structure}"
    );

    // A partition that cuts *through* both triangles: {1,2} / {5,6} / {3,4}.
    // Only the two remaining triangle edges and the bridge stay inside, so it
    // must score below the triangles. A formula that dropped the degree term
    // would reward the pairing for its size and could invert this.
    let cut = vec![
        vec![keys[0].clone(), keys[1].clone()],
        vec![keys[4].clone(), keys[5].clone()],
        vec![keys[2].clone(), keys[3].clone()],
    ];
    let crossed = graph.modularity(&cut).unwrap();
    assert!(
        crossed < structure,
        "a partition that cuts both triangles ({crossed}) should score below the triangles ({structure})"
    );

    // One community holding every node keeps every edge inside and must still
    // score below the real structure: that is exactly what the degree term is
    // for, because one community also has the largest possible degree.
    let whole: Vec<Vec<Vec<u8>>> = vec![keys.clone()];
    let together = graph.modularity(&whole).unwrap();
    assert!(
        together < structure,
        "one community of everything ({together}) should score below the triangles ({structure})"
    );
    // Its exact value: one community holding every edge inside answers zero,
    // because the inside share and the expected share are both one.
    assert!(together.abs() < 1e-12, "one community explained {together}");
}

#[test]
fn modularity_refuses_a_partition_that_leaves_a_node_out_or_names_one_twice() {
    let graph = Graph::from_edges([
        Edge {
            from: Value::U64(1),
            to: Value::U64(2),
            weight: 1.0,
        },
        Edge {
            from: Value::U64(2),
            to: Value::U64(3),
            weight: 1.0,
        },
    ])
    .unwrap();
    let found = graph.communities(32).unwrap();
    let all: Vec<Vec<u8>> = found.iter().flatten().cloned().collect();
    // A node the partition does not name is refused rather than scored as
    // zero, because a caller who left one out is asking a different question.
    assert!(graph.modularity(&[all[..all.len() - 1].to_vec()]).is_err());
    // Naming the same node in two communities is refused for the same reason.
    let key = all[0].clone();
    assert!(
        graph
            .modularity(&[vec![key.clone()], vec![key], all[1..].to_vec()])
            .is_err()
    );
}
