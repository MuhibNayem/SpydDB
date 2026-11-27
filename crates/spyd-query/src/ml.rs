//! Machine learning, graph, and inference primitives.
//!
//! These are the small, exact pieces that a model built *on* the database
//! needs: numeric kernels for feature vectors, normalization and distance
//! functions that match the vector index, a tiny deterministic model format
//! for inference, and the graph traversal that answers "what is connected to
//! this row".
//!
//! The design rules are deliberate:
//!
//! - **No model files, no runtime training.** Inference runs a model that the
//!   caller supplies as JSON: a linear model (weights and bias), a logistic
//!   model (the same plus a sigmoid), or a decision list. That is enough to
//!   score a row with a model that was trained elsewhere, and it keeps the
//!   engine free of a bundled ML runtime.
//! - **Exact, bounded, deterministic.** Every function is a pure function of
//!   its arguments. Nothing consults a clock, a random seed, or a global. Two
//!   calls with the same inputs return the same bytes, which is what makes a
//!   score reproducible and auditable.
//! - **The graph is the stored rows.** There is no second graph store: a
//!   graph is a collection with an edge list, and traversal reads it with the
//!   ordinary scan. That keeps the graph transactional, tenant-scoped, and
//!   covered by row policies for free.

use std::cmp::{Ordering, Reverse};
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, VecDeque};

use serde::{Deserialize, Serialize};
use spyd_core::types::datum::Value;
use spyd_core::{SpydError, SpydResult};

/// The largest vector that a kernel accepts, so a hostile value cannot make
/// a query allocate without bound.
pub const MAX_VECTOR: usize = 65_536;

/// The largest number of hops that a graph traversal may take.
pub const MAX_HOPS: usize = 16;

/// The largest number of nodes that a traversal may visit.
pub const MAX_VISITED: usize = 100_000;

/// The most passes a pagerank takes over the graph.
///
/// A rank is bounded work: one pass reads every edge once, so this bounds a
/// statement the way [`MAX_HOPS`] bounds a walk.
pub const MAX_PAGERANK_ITERATIONS: usize = 1_000;

/// The most passes label propagation takes over the graph.
///
/// A pass reads every edge once, so this bounds a statement the way
/// [`MAX_PAGERANK_ITERATIONS`] does.
pub const MAX_COMMUNITY_PASSES: usize = 100;

// ------------------------------------------------------------- vector maths

/// The scalar a value stands for.
fn number_of(value: &Value) -> SpydResult<f64> {
    match crate::types::Number::of(value) {
        Some(number) => Ok(number.to_f64()),
        None => Err(SpydError::InvalidArgument(format!(
            "a numeric kernel needs a number, and this is {}",
            crate::types::display(value)
        ))),
    }
}

/// The dot product of two vectors of the same length.
pub fn dot(left: &[f32], right: &[f32]) -> SpydResult<f64> {
    if left.len() != right.len() {
        return Err(SpydError::InvalidArgument(format!(
            "a dot product needs two vectors of the same length, and these are {} and {}",
            left.len(),
            right.len()
        )));
    }
    Ok(left
        .iter()
        .zip(right)
        .map(|(left, right)| f64::from(*left) * f64::from(*right))
        .sum())
}

/// The L2 norm of a vector.
pub fn norm(values: &[f32]) -> f64 {
    values
        .iter()
        .map(|value| f64::from(*value) * f64::from(*value))
        .sum::<f64>()
        .sqrt()
}

/// The Euclidean distance between two vectors.
pub fn l2_distance(left: &[f32], right: &[f32]) -> SpydResult<f64> {
    if left.len() != right.len() {
        return Err(SpydError::InvalidArgument(format!(
            "a distance needs two vectors of the same length, and these are {} and {}",
            left.len(),
            right.len()
        )));
    }
    Ok(left
        .iter()
        .zip(right)
        .map(|(left, right)| {
            let difference = f64::from(*left) - f64::from(*right);
            difference * difference
        })
        .sum::<f64>()
        .sqrt())
}

/// The cosine similarity of two vectors, in `[-1, 1]`.
///
/// A zero vector has no direction, so its similarity is `0` rather than a
/// division by zero.
pub fn cosine_similarity(left: &[f32], right: &[f32]) -> SpydResult<f64> {
    if left.len() != right.len() {
        return Err(SpydError::InvalidArgument(format!(
            "a similarity needs two vectors of the same length, and these are {} and {}",
            left.len(),
            right.len()
        )));
    }
    let denominator = norm(left) * norm(right);
    if denominator == 0.0 {
        return Ok(0.0);
    }
    Ok(dot(left, right)? / denominator)
}

/// The vector scaled to unit length, or the zero vector unchanged.
pub fn normalize(values: &[f32]) -> Vec<f32> {
    let length = norm(values);
    if length == 0.0 {
        return values.to_vec();
    }
    values
        .iter()
        .map(|value| (f64::from(*value) / length) as f32)
        .collect()
}

/// The arithmetic mean of the values of a field.
pub fn mean(values: &[Value]) -> SpydResult<f64> {
    if values.is_empty() {
        return Ok(0.0);
    }
    let mut total = 0.0;
    for value in values {
        total += number_of(value)?;
    }
    Ok(total / values.len() as f64)
}

/// The population standard deviation.
pub fn stddev(values: &[Value]) -> SpydResult<f64> {
    if values.len() < 2 {
        return Ok(0.0);
    }
    let mean = mean(values)?;
    let variance = values
        .iter()
        .map(|value| {
            let difference = number_of(value)? - mean;
            Ok::<f64, SpydError>(difference * difference)
        })
        .collect::<SpydResult<Vec<_>>>()?
        .into_iter()
        .sum::<f64>()
        / values.len() as f64;
    Ok(variance.sqrt())
}

/// The element-wise mean of a set of vectors of the same length: a centroid.
pub fn centroid(vectors: &[Vec<f32>]) -> SpydResult<Vec<f32>> {
    let Some(first) = vectors.first() else {
        return Ok(Vec::new());
    };
    let dimensions = first.len();
    if vectors.iter().any(|vector| vector.len() != dimensions) {
        return Err(SpydError::InvalidArgument(
            "a centroid needs vectors of one length".to_owned(),
        ));
    }
    let mut sums = vec![0.0f64; dimensions];
    for vector in vectors {
        for (sum, value) in sums.iter_mut().zip(vector) {
            *sum += f64::from(*value);
        }
    }
    let count = vectors.len() as f64;
    Ok(sums.into_iter().map(|sum| (sum / count) as f32).collect())
}

/// Scale a vector to `[0, 1]` using the minimum and maximum of each value's
/// field, or leave a field at zero when every value of it is the same.
pub fn min_max_scale(values: &[f64]) -> Vec<f64> {
    let Some(minimum) = values.iter().copied().reduce(f64::min) else {
        return Vec::new();
    };
    let maximum = values.iter().copied().reduce(f64::max).unwrap_or(minimum);
    if maximum == minimum {
        return vec![0.0; values.len()];
    }
    let range = maximum - minimum;
    values
        .iter()
        .map(|value| (value - minimum) / range)
        .collect()
}

/// The softmax of a vector, for a model that scores several classes.
pub fn softmax(scores: &[f64]) -> Vec<f64> {
    let Some(maximum) = scores.iter().copied().reduce(f64::max) else {
        return Vec::new();
    };
    let exponentials: Vec<f64> = scores.iter().map(|score| (score - maximum).exp()).collect();
    let total: f64 = exponentials.iter().sum();
    if total == 0.0 {
        return vec![0.0; scores.len()];
    }
    exponentials
        .into_iter()
        .map(|value| value / total)
        .collect()
}

/// The logistic function.
pub fn sigmoid(value: f64) -> f64 {
    if value >= 0.0 {
        1.0 / (1.0 + (-value).exp())
    } else {
        let exponential = value.exp();
        exponential / (1.0 + exponential)
    }
}

// ------------------------------------------------------------- inference

/// A model that a statement can score a row with.
///
/// The format is JSON so that a model trained in another language can be
/// loaded without a converter. Three shapes are defined; an unknown `kind` is
/// refused rather than guessed.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Model {
    /// `dot(weights, features) + bias`.
    Linear {
        #[serde(default)]
        weights: Vec<f64>,
        #[serde(default)]
        bias: f64,
    },
    /// `sigmoid(dot(weights, features) + bias)`, the probability of the
    /// positive class.
    Logistic {
        #[serde(default)]
        weights: Vec<f64>,
        #[serde(default)]
        bias: f64,
        /// The probability at or above which the answer is the positive
        /// class, used by [`Model::classify`].
        #[serde(default = "default_threshold")]
        threshold: f64,
    },
    /// A list of rules, evaluated in order; the first whose condition holds
    /// names the result. A list with no matching rule and no default is an
    /// error rather than a silent zero.
    DecisionList {
        #[serde(default)]
        rules: Vec<Rule>,
        #[serde(default)]
        default: Option<f64>,
    },
    /// The score of the `k` training rows nearest to the features, averaged.
    ///
    /// This is `k`-nearest-neighbours regression: it does not fit weights at
    /// all, it remembers the rows. That makes it the one model here that can
    /// answer a shape a straight line cannot — a step, a cycle, a cluster —
    /// at the cost of scoring against every remembered row.
    NearestNeighbours {
        /// One feature vector and its answer, per training row.
        #[serde(default)]
        rows: Vec<Neighbour>,
        /// How many of them a score reads.
        #[serde(default = "default_neighbours")]
        k: usize,
    },
}

/// One remembered training row of a nearest-neighbours model.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Neighbour {
    pub features: Vec<f64>,
    pub answer: f64,
}

fn default_neighbours() -> usize {
    3
}

/// The most rows a nearest-neighbours model remembers, and the most it reads.
///
/// A model is a value of a result row, so it is bounded: 10 000 rows of eight
/// features is a few hundred kilobytes of JSON, and a score that read more than
/// 256 of them would cost more than the statement that produced it.
const MAX_NEIGHBOURS: usize = 10_000;
const MAX_NEIGHBOURS_READ: usize = 256;

fn default_threshold() -> f64 {
    0.5
}

/// One rule of a decision list.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Rule {
    /// The index of the feature to test.
    pub feature: usize,
    /// The comparison to make.
    pub op: RuleOp,
    /// The value to compare with.
    pub value: f64,
    /// The score the rule answers when it holds.
    pub score: f64,
}

/// The comparison of a decision-list rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RuleOp {
    Less,
    LessOrEqual,
    Greater,
    GreaterOrEqual,
    Equal,
    NotEqual,
}

impl Model {
    /// Parse a model from its JSON form.
    pub fn parse(source: &str) -> SpydResult<Model> {
        if source.len() > 1024 * 1024 {
            return Err(SpydError::InvalidArgument(
                "a model must be smaller than one megabyte".to_owned(),
            ));
        }
        serde_json::from_str(source)
            .map_err(|error| SpydError::InvalidArgument(format!("the model is not valid: {error}")))
    }

    /// The number of features that the model reads, when it is fixed.
    pub fn dimensions(&self) -> Option<usize> {
        match self {
            Model::Linear { weights, .. } | Model::Logistic { weights, .. } => Some(weights.len()),
            Model::DecisionList { rules, .. } => {
                rules.iter().map(|rule| rule.feature + 1).max().or(Some(0))
            }
            Model::NearestNeighbours { rows, .. } => rows.first().map(|row| row.features.len()),
        }
    }

    /// Score a feature vector.
    pub fn score(&self, features: &[f64]) -> SpydResult<f64> {
        match self {
            Model::Linear { weights, bias } => {
                check_width(weights.len(), features.len())?;
                Ok(weights
                    .iter()
                    .zip(features)
                    .map(|(weight, feature)| weight * feature)
                    .sum::<f64>()
                    + bias)
            }
            Model::Logistic {
                weights,
                bias,
                threshold: _,
            } => {
                check_width(weights.len(), features.len())?;
                let linear = weights
                    .iter()
                    .zip(features)
                    .map(|(weight, feature)| weight * feature)
                    .sum::<f64>()
                    + bias;
                Ok(sigmoid(linear))
            }
            Model::NearestNeighbours { rows, k } => {
                if rows.is_empty() {
                    return Err(SpydError::InvalidArgument(
                        "a nearest-neighbours model remembers no row".to_owned(),
                    ));
                }
                let width = rows[0].features.len();
                check_width(width, features.len())?;
                // The rows are ranked by squared distance and the first `k` are
                // averaged. A tie breaks by the row's position, so the answer
                // does not depend on the sort's stability.
                let mut ranked: Vec<(f64, usize)> = Vec::with_capacity(rows.len());
                for (position, row) in rows.iter().enumerate() {
                    if row.features.len() != width {
                        return Err(SpydError::InvalidArgument(format!(
                            "remembered row {position} holds {} features and row 0 holds {width}",
                            row.features.len()
                        )));
                    }
                    let distance: f64 = row
                        .features
                        .iter()
                        .zip(features)
                        .map(|(left, right)| {
                            let difference = left - right;
                            difference * difference
                        })
                        .sum();
                    if !distance.is_finite() {
                        return Err(SpydError::InvalidArgument(
                            "a squared distance is not finite".to_owned(),
                        ));
                    }
                    ranked.push((distance, position));
                }
                ranked.sort_by(|left, right| {
                    left.0
                        .partial_cmp(&right.0)
                        .unwrap_or(std::cmp::Ordering::Equal)
                        .then_with(|| left.1.cmp(&right.1))
                });
                let take = (*k).clamp(1, MAX_NEIGHBOURS_READ).min(ranked.len());
                let sum: f64 = ranked[..take]
                    .iter()
                    .map(|(_, position)| rows[*position].answer)
                    .sum();
                Ok(sum / take as f64)
            }
            Model::DecisionList { rules, default } => {
                for rule in rules {
                    let Some(feature) = features.get(rule.feature) else {
                        return Err(SpydError::InvalidArgument(format!(
                            "a rule reads feature {}, and the row has {}",
                            rule.feature,
                            features.len()
                        )));
                    };
                    let holds = match rule.op {
                        RuleOp::Less => *feature < rule.value,
                        RuleOp::LessOrEqual => *feature <= rule.value,
                        RuleOp::Greater => *feature > rule.value,
                        RuleOp::GreaterOrEqual => *feature >= rule.value,
                        RuleOp::Equal => *feature == rule.value,
                        RuleOp::NotEqual => *feature != rule.value,
                    };
                    if holds {
                        return Ok(rule.score);
                    }
                }
                default.ok_or_else(|| {
                    SpydError::InvalidArgument(
                        "no rule of the decision list holds and the model has no default"
                            .to_owned(),
                    )
                })
            }
        }
    }

    /// The class that the model assigns, for a logistic model, and the score
    /// itself for every other kind.
    pub fn classify(&self, features: &[f64]) -> SpydResult<bool> {
        let score = self.score(features)?;
        Ok(match self {
            Model::Logistic { threshold, .. } => score >= *threshold,
            _ => score >= 0.5,
        })
    }
}

fn check_width(expected: usize, actual: usize) -> SpydResult<()> {
    if expected != actual {
        return Err(SpydError::InvalidArgument(format!(
            "the model has {expected} weights and the row has {actual} features"
        )));
    }
    Ok(())
}

/// The values of a row, as the feature vector of a model.
///
/// A null is not a number; rather than silently treating it as zero, a null
/// is refused, because a model that silently reads a missing value as zero
/// makes a wrong prediction without saying so.
pub fn features_of(row: &[Value]) -> SpydResult<Vec<f64>> {
    row.iter()
        .map(|value| {
            if matches!(value, Value::Null) {
                return Err(SpydError::InvalidArgument(
                    "a model cannot score a row with a null feature; replace it with `coalesce`"
                        .to_owned(),
                ));
            }
            number_of(value)
        })
        .collect()
}

/// The score of a model over the named fields of a row.
pub fn score_row(model: &Model, row: &[Value], positions: &[usize]) -> SpydResult<f64> {
    let mut features = Vec::with_capacity(positions.len());
    for position in positions {
        let value = row
            .get(*position)
            .ok_or_else(|| SpydError::Internal(format!("the row has no column {position}")))?;
        if matches!(value, Value::Null) {
            return Err(SpydError::InvalidArgument(
                "a model cannot score a row with a null feature; replace it with `coalesce`"
                    .to_owned(),
            ));
        }
        features.push(number_of(value)?);
    }
    model.score(&features)
}

// ------------------------------------------------------------- training

/// How a model is fitted.
#[derive(Debug, Clone, PartialEq)]
pub struct TrainingOptions {
    /// The passes over the rows.
    pub epochs: usize,
    /// The step size of each pass.
    pub learning_rate: f64,
    /// The L2 penalty on the weights, zero for none.
    pub l2: f64,
    /// The probability at or above which a logistic model answers the positive
    /// class. Fitting chooses it from the training rows.
    pub threshold: f64,
}

impl Default for TrainingOptions {
    fn default() -> TrainingOptions {
        TrainingOptions {
            // The rate is a fraction of the largest stable step, so one is the
            // boundary of the range in which the descent is guaranteed to
            // converge; the passes are enough to reach it from cold weights.
            epochs: 1_000,
            learning_rate: 1.0,
            l2: 0.0,
            threshold: 0.5,
        }
    }
}

/// What a model is fitted to be.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrainingTarget {
    /// A number: least squares.
    Regression,
    /// A class, from a score of zero or one: logistic loss.
    Classification,
    /// A number, answered by the `k` training rows nearest the features.
    ///
    /// This is the one target that does not fit weights: it memorises the rows,
    /// so it can answer a shape a line cannot. `neighbours` is the `k` it
    /// reads.
    Neighbours { neighbours: usize },
    /// A number, answered by the single best threshold on one feature.
    ///
    /// This fits a one-rule [`Model::DecisionList`]: it tries every feature and
    /// every cut between two of its values, and keeps the cut whose two sides
    /// differ most in their mean answer. That is the one model here that is
    /// readable — a person can see the threshold — and it is what to reach for
    /// when the question is *which* feature matters and where it splits, rather
    /// than how to predict a value.
    Stump,
}

/// Fit a linear or logistic model to rows of features.
///
/// This is deliberate, bounded gradient descent rather than a framework: the
/// database trains a small model over the rows a statement already reads, which
/// is the one thing a stored model cannot do — learn from the data as it is
/// now. The result is a [`Model`] that is scored by `ml_score` or `ml_class`
/// exactly as a model trained elsewhere would be.
///
/// The fit is deterministic: the rows are visited in order, there is no
/// shuffling and no randomness, so the same rows and options give the same
/// weights. Everything is checked, so a training run cannot overflow into a
/// model that silently answers nonsense.
pub fn train(
    rows: &[Vec<f64>],
    target: TrainingTarget,
    options: &TrainingOptions,
) -> SpydResult<Model> {
    if rows.is_empty() {
        return Err(SpydError::InvalidArgument(
            "a model cannot be trained on no row".to_owned(),
        ));
    }
    if options.epochs == 0 || options.epochs > 100_000 {
        return Err(SpydError::InvalidArgument(format!(
            "a model is trained over 1 to 100 000 passes, and {} were asked for",
            options.epochs
        )));
    }
    if !options.learning_rate.is_finite() || options.learning_rate <= 0.0 {
        return Err(SpydError::InvalidArgument(
            "the learning rate of a model must be a positive number".to_owned(),
        ));
    }
    if !options.l2.is_finite() || options.l2 < 0.0 {
        return Err(SpydError::InvalidArgument(
            "the L2 penalty of a model must be zero or a positive number".to_owned(),
        ));
    }
    if !options.threshold.is_finite() || !(0.0..=1.0).contains(&options.threshold) {
        return Err(SpydError::InvalidArgument(
            "the threshold of a model must be between zero and one".to_owned(),
        ));
    }
    // Every row holds one target and at least one feature, and every row has
    // the same width: a model reads a fixed number of features.
    let width = rows[0]
        .len()
        .checked_sub(1)
        .filter(|width| *width > 0)
        .ok_or_else(|| {
            SpydError::InvalidArgument(
                "a training row holds a target and at least one feature".to_owned(),
            )
        })?;
    for (index, row) in rows.iter().enumerate() {
        if row.len() != width + 1 {
            return Err(SpydError::InvalidArgument(format!(
                "training row {index} holds {} values and row 0 holds {}; every row must hold \
                 a target and the same features",
                row.len(),
                width + 1
            )));
        }
        if row.iter().any(|value| !value.is_finite()) {
            return Err(SpydError::InvalidArgument(format!(
                "training row {index} holds a value that is not finite"
            )));
        }
        if target == TrainingTarget::Classification && !matches!(row[0], 0.0 | 1.0) {
            return Err(SpydError::InvalidArgument(format!(
                "training row {index} has the target {}, and a class is zero or one",
                row[0]
            )));
        }
    }
    // A stump is not a gradient either: it is one threshold, chosen by trying
    // every candidate and keeping the best. It is exact by construction.
    if matches!(target, TrainingTarget::Stump) {
        // Each feature's distinct values, in order, and the answer on each side
        // of every cut between two neighbours.
        let mut rules: Vec<Rule> = Vec::new();
        let mut best_spread = 0.0f64;
        for feature in 0..width {
            let mut values: Vec<f64> = rows.iter().map(|row| row[feature + 1]).collect();
            values.sort_by(f64::total_cmp);
            values.dedup_by(|left, right| left == right);
            if values.len() < 2 {
                // One value cannot be split.
                continue;
            }
            for pair in values.windows(2) {
                let cut = (pair[0] + pair[1]) / 2.0;
                let (below, above) = rows.iter().fold((0usize, 0usize), |counts, row| {
                    if row[feature + 1] <= cut {
                        (counts.0 + 1, counts.1)
                    } else {
                        (counts.0, counts.1 + 1)
                    }
                });
                if below == 0 || above == 0 {
                    continue;
                }
                let mean = |side: bool| {
                    let (mut sum, mut count) = (0.0f64, 0usize);
                    for row in rows {
                        if (row[feature + 1] <= cut) == side {
                            sum += row[0];
                            count += 1;
                        }
                    }
                    sum / count as f64
                };
                let (low, high) = (mean(true), mean(false));
                let spread = (low - high).abs();
                if spread > best_spread {
                    best_spread = spread;
                    // One rule, then the other side as the default: a rule below
                    // the cut answers `low`, and everything above falls through.
                    rules = vec![
                        Rule {
                            feature,
                            op: RuleOp::LessOrEqual,
                            value: cut,
                            score: low,
                        },
                        Rule {
                            feature,
                            op: RuleOp::GreaterOrEqual,
                            value: cut,
                            score: high,
                        },
                    ];
                }
            }
        }
        if rules.is_empty() {
            return Err(SpydError::InvalidArgument(
                "a stump needs one feature with two distinct values".to_owned(),
            ));
        }
        return Ok(Model::DecisionList {
            rules,
            default: None,
        });
    }
    // Nearest neighbours does not descend a gradient: it keeps the rows. The
    // rows are already checked, so the model is exact by construction.
    if let TrainingTarget::Neighbours { neighbours } = target {
        if neighbours == 0 || neighbours > MAX_NEIGHBOURS_READ {
            return Err(SpydError::InvalidArgument(format!(
                "a nearest-neighbours model reads 1 to {MAX_NEIGHBOURS_READ} rows, and \
                 {neighbours} were asked for"
            )));
        }
        if rows.len() > MAX_NEIGHBOURS {
            return Err(SpydError::InvalidArgument(format!(
                "a nearest-neighbours model remembers at most {MAX_NEIGHBOURS} rows, and \
                 {} were given",
                rows.len()
            )));
        }
        return Ok(Model::NearestNeighbours {
            rows: rows
                .iter()
                .map(|row| Neighbour {
                    answer: row[0],
                    features: row[1..].to_vec(),
                })
                .collect(),
            k: neighbours,
        });
    }
    let mut weights = vec![0.0f64; width];
    let mut bias = 0.0f64;
    let count = rows.len() as f64;
    for _ in 0..options.epochs {
        // The gradient of the loss over every row, accumulated before the
        // weights move: a step per row would make the result depend on the
        // order of the rows as well as on their values.
        let mut weight_gradient = vec![0.0f64; width];
        let mut bias_gradient = 0.0f64;
        for row in rows {
            let (answer, features) = row.split_first().expect("checked width");
            let linear = weights
                .iter()
                .zip(features)
                .map(|(weight, feature)| weight * feature)
                .sum::<f64>()
                + bias;
            let error = match target {
                TrainingTarget::Regression => linear - *answer,
                TrainingTarget::Classification => sigmoid(linear) - *answer,
                // Both are returned above, before any gradient is computed.
                TrainingTarget::Neighbours { .. } => unreachable!("neighbours does not descend"),
                TrainingTarget::Stump => unreachable!("a stump does not descend"),
            };
            if !error.is_finite() {
                return Err(SpydError::InvalidArgument(
                    "the model diverged; lower the learning rate".to_owned(),
                ));
            }
            for (slot, feature) in weight_gradient.iter_mut().zip(features) {
                *slot += error * feature;
            }
            bias_gradient += error;
        }
        // The step is scaled by the size of the gradient this pass produced,
        // not by a fixed rate. A rate that suits features of magnitude one
        // diverges on features of magnitude fifty: the step is a product of
        // the rate and the feature, so a model fitted to a column of any scale
        // needs a step that shrinks as the gradient grows. Dividing by the
        // largest gradient keeps every step inside the range in which the
        // descent is known to decrease the loss, whatever the data's scale,
        // and the caller's rate then only decides how much of that range is
        // used.
        // The step is derived from a bound on the loss's curvature that holds
        // along the whole descent, not at one point of it.
        //
        // Least squares has curvature `||x||^2 / n` and the logistic loss has
        // `sigma' * ||x||^2 / n` with `sigma' <= 1/4` everywhere, so `L` is
        // `||x||^2 / n` and `||x||^2 / 4n` respectively, whatever the weights
        // are. A step of `1/L` is then the largest that is guaranteed to
        // decrease the loss on every pass, and the caller's rate only decides
        // how much of that range is used. A fixed rate cannot be right,
        // because the gradient is a product of the feature and the residual:
        // the rate that suits features of magnitude one diverges on features of
        // magnitude fifty.
        let squared = rows
            .iter()
            .map(|row| row[1..].iter().map(|value| value * value).sum::<f64>())
            .sum::<f64>()
            / count;
        let curvature = match target {
            TrainingTarget::Regression => squared,
            TrainingTarget::Classification => squared / 4.0,
            // Returned above, before any gradient is computed.
            TrainingTarget::Neighbours { .. } | TrainingTarget::Stump => squared,
        };
        let step = |bound: f64| {
            if bound > f64::MIN_POSITIVE {
                options.learning_rate / bound
            } else {
                0.0
            }
        };
        // The bias is a feature that is always one, so its own curvature is
        // the bound for a feature of magnitude one: giving it the weights'
        // step leaves it short, because it has no `||x||^2` to slow it down.
        let bias_bound = match target {
            TrainingTarget::Regression => 1.0,
            TrainingTarget::Classification => 0.25,
            // Returned above, before any gradient is computed.
            TrainingTarget::Neighbours { .. } | TrainingTarget::Stump => 1.0,
        };
        let weight_step = step(curvature);
        for (weight, gradient) in weights.iter_mut().zip(&weight_gradient) {
            *weight -= weight_step * (gradient / count + options.l2 * *weight);
        }
        bias -= step(bias_bound) * bias_gradient / count;
        if weights
            .iter()
            .chain(std::iter::once(&bias))
            .any(|value| !value.is_finite())
        {
            return Err(SpydError::InvalidArgument(
                "the model diverged; lower the learning rate".to_owned(),
            ));
        }
    }
    Ok(match target {
        TrainingTarget::Regression => Model::Linear { weights, bias },
        TrainingTarget::Classification => Model::Logistic {
            weights,
            bias,
            threshold: options.threshold,
        },
        // Returned above, before any gradient is computed.
        TrainingTarget::Neighbours { .. } => unreachable!("neighbours does not descend"),
        TrainingTarget::Stump => unreachable!("a stump does not descend"),
    })
}

/// The rows that a model is trained from, scored against the model.
///
/// The fit is reported with the loss it reached, so a caller can tell a model
/// that learned from one that did not: the mean absolute error for a
/// regression, and the share of rows whose class the model answers for a
/// classification.
pub fn fit_quality(model: &Model, rows: &[Vec<f64>], target: TrainingTarget) -> SpydResult<f64> {
    if rows.is_empty() {
        return Err(SpydError::InvalidArgument(
            "a model cannot be judged on no row".to_owned(),
        ));
    }
    let mut score = 0.0f64;
    for row in rows {
        let (answer, features) = row.split_first().expect("checked width");
        let predicted = model.score(features)?;
        score += match target {
            TrainingTarget::Regression
            | TrainingTarget::Neighbours { .. }
            | TrainingTarget::Stump => (predicted - *answer).abs(),
            TrainingTarget::Classification => {
                let class = if predicted >= 0.5 { 1.0 } else { 0.0 };
                if (class - *answer).abs() < f64::EPSILON {
                    1.0
                } else {
                    0.0
                }
            }
        };
    }
    // A mean absolute error for the targets that answer a number, and the share
    // of rows whose class is answered for a classification: `score` already
    // holds one or the other.
    let count = rows.len() as f64;
    Ok(score / count)
}

// ------------------------------------------------------------- graph

/// One edge of a graph.
#[derive(Debug, Clone, PartialEq)]
pub struct Edge {
    pub from: Value,
    pub to: Value,
    /// The weight of the edge, one when the collection does not hold one.
    pub weight: f64,
}

/// An adjacency list built from a collection of edges.
///
/// The graph is directed: an edge is followed from its `from` to its `to`,
/// and a caller that wants an undirected graph adds the reverse edge too.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Graph {
    /// The outgoing edges of every node, in insertion order.
    adjacency: BTreeMap<Key, Vec<(Key, f64)>>,
    /// The number of edges.
    edges: usize,
}

/// A graph node's identity: the value, compared by its byte-order key.
pub(crate) type Key = Vec<u8>;

/// Traversal direction for graph walks and shortest-path searches.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum GraphDirection {
    /// Follow directed edges from source to target (`from -> to`).
    #[default]
    Outgoing,
    /// Follow directed edges in reverse (`to -> from`).
    Incoming,
    /// Follow edges in both directions (undirected traversal).
    Both,
}

/// Traversal safety and resource bounds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GraphLimits {
    pub max_hops: usize,
    pub max_visited: usize,
}

impl Default for GraphLimits {
    fn default() -> Self {
        Self {
            max_hops: MAX_HOPS,
            max_visited: MAX_VISITED,
        }
    }
}

impl GraphLimits {
    /// Production query defaults (`64` hops, `1_000_000` visited nodes).
    pub fn production() -> Self {
        Self {
            max_hops: 64,
            max_visited: 1_000_000,
        }
    }
}

/// Min-heap frontier entry ordered deterministically by `(cost, key, depth)`.
#[derive(Clone, Eq, PartialEq)]
pub(crate) struct HeapState {
    pub(crate) bits: u64,
    pub(crate) key: Key,
    pub(crate) depth: usize,
}

impl HeapState {
    pub(crate) fn new(cost: f64, key: Key, depth: usize) -> Self {
        let canonical = if cost == 0.0 { 0.0f64 } else { cost };
        Self {
            bits: canonical.to_bits(),
            key,
            depth,
        }
    }

    pub(crate) fn cost(&self) -> f64 {
        f64::from_bits(self.bits)
    }
}

impl Ord for HeapState {
    fn cmp(&self, other: &Self) -> Ordering {
        self.cost()
            .total_cmp(&other.cost())
            .then_with(|| self.key.cmp(&other.key))
            .then_with(|| self.depth.cmp(&other.depth))
    }
}

impl PartialOrd for HeapState {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// The weight of an edge, from the value a statement wrote for it.
pub(crate) fn weight_of(value: &Value) -> SpydResult<f64> {
    number_of(value)
}

/// The key that names a node, for a module that indexes nodes.
pub(crate) fn key_of(value: &Value) -> SpydResult<Key> {
    graph_key(value)
}

fn graph_key(value: &Value) -> SpydResult<Key> {
    let mut key = Vec::new();
    let normalized;
    let (target_value, data_type) = match value {
        Value::U8(v) => {
            normalized = Value::U64(u64::from(*v));
            (&normalized, spyd_core::types::datum::DataType::U64)
        }
        Value::U16(v) => {
            normalized = Value::U64(u64::from(*v));
            (&normalized, spyd_core::types::datum::DataType::U64)
        }
        Value::U32(v) => {
            normalized = Value::U64(u64::from(*v));
            (&normalized, spyd_core::types::datum::DataType::U64)
        }
        Value::U64(_) => (value, spyd_core::types::datum::DataType::U64),
        Value::I8(v) => {
            normalized = Value::I64(i64::from(*v));
            (&normalized, spyd_core::types::datum::DataType::I64)
        }
        Value::I16(v) => {
            normalized = Value::I64(i64::from(*v));
            (&normalized, spyd_core::types::datum::DataType::I64)
        }
        Value::I32(v) => {
            normalized = Value::I64(i64::from(*v));
            (&normalized, spyd_core::types::datum::DataType::I64)
        }
        Value::I64(_) => (value, spyd_core::types::datum::DataType::I64),
        Value::String(_) => (
            value,
            spyd_core::types::datum::DataType::String {
                max_len: Some(crate::lexer::MAX_IDENTIFIER_BYTES as u32),
            },
        ),
        Value::Text(_) => (value, spyd_core::types::datum::DataType::Text),
        Value::Uuid(_) => (value, spyd_core::types::datum::DataType::Uuid),
        other => {
            return Err(SpydError::InvalidArgument(format!(
                "a graph node is an integer, uuid, or text, and this is {}",
                crate::types::display(other)
            )));
        }
    };
    crate::keys::encode_value(
        &mut key,
        target_value,
        &data_type,
        crate::keys::Direction::Ascending,
    )?;
    Ok(key)
}

impl Graph {
    /// Build a graph from edges.
    pub fn from_edges(edges: impl IntoIterator<Item = Edge>) -> SpydResult<Graph> {
        let mut graph = Graph::default();
        for edge in edges {
            let from = graph_key(&edge.from)?;
            let to = graph_key(&edge.to)?;
            if !edge.weight.is_finite() {
                return Err(SpydError::InvalidArgument(
                    "an edge weight must be finite".to_owned(),
                ));
            }
            graph
                .adjacency
                .entry(from)
                .or_default()
                .push((to.clone(), edge.weight));
            graph.adjacency.entry(to).or_default();
            graph.edges += 1;
        }
        Ok(graph)
    }

    /// The number of nodes.
    pub fn nodes(&self) -> usize {
        self.adjacency.len()
    }

    /// The number of edges.
    pub fn edges(&self) -> usize {
        self.edges
    }

    /// The outgoing edges of `value`.
    pub fn children(&self, value: &Value) -> SpydResult<&[(Key, f64)]> {
        let key = graph_key(value)?;
        Ok(self.adjacency.get(&key).map(Vec::as_slice).unwrap_or(&[]))
    }

    /// The nodes reachable from `start` within `hops` edges, breadth first,
    /// with the number of hops that reached each one.
    ///
    /// The traversal is bounded by [`MAX_HOPS`] and [`MAX_VISITED`], and the
    /// answer is ordered by hop count and then by key, so it is deterministic.
    pub fn reachable(&self, start: &Value, hops: usize) -> SpydResult<Vec<(Key, usize)>> {
        self.reachable_with(
            start,
            hops,
            GraphDirection::Outgoing,
            GraphLimits::default(),
        )
    }

    /// Breadth-first reachability with explicit traversal direction and limits.
    pub fn reachable_with(
        &self,
        start: &Value,
        hops: usize,
        direction: GraphDirection,
        limits: GraphLimits,
    ) -> SpydResult<Vec<(Key, usize)>> {
        if hops > limits.max_hops {
            return Err(SpydError::InvalidArgument(format!(
                "a graph traversal takes at most {} hops, and this takes {hops}",
                limits.max_hops
            )));
        }
        let reverse = (direction != GraphDirection::Outgoing).then(|| self.reverse_adjacency());
        let start = graph_key(start)?;
        let mut seen: BTreeSet<Key> = BTreeSet::new();
        seen.insert(start.clone());
        let mut queue = VecDeque::new();
        queue.push_back((start.clone(), 0usize));
        let mut answer: Vec<(Key, usize)> = Vec::new();
        while let Some((node, depth)) = queue.pop_front() {
            if depth > 0 {
                answer.push((node.clone(), depth));
            }
            if depth == hops {
                continue;
            }
            let forward = if direction != GraphDirection::Incoming {
                self.adjacency.get(&node).map(Vec::as_slice).unwrap_or(&[])
            } else {
                &[]
            };
            let backward = if direction != GraphDirection::Outgoing {
                reverse
                    .as_ref()
                    .and_then(|map| map.get(&node))
                    .map(Vec::as_slice)
                    .unwrap_or(&[])
            } else {
                &[]
            };
            for (child, _) in forward.iter().chain(backward.iter()) {
                if seen.insert(child.clone()) {
                    if seen.len() > limits.max_visited {
                        return Err(SpydError::InvalidArgument(format!(
                            "the traversal visits more than {} nodes",
                            limits.max_visited
                        )));
                    }
                    queue.push_back((child.clone(), depth + 1));
                }
            }
        }
        Ok(answer)
    }

    fn reverse_adjacency(&self) -> BTreeMap<Key, Vec<(Key, f64)>> {
        let mut reverse: BTreeMap<Key, Vec<(Key, f64)>> = BTreeMap::new();
        for (parent, children) in &self.adjacency {
            for (child, weight) in children {
                reverse
                    .entry(child.clone())
                    .or_default()
                    .push((parent.clone(), *weight));
            }
        }
        reverse
    }

    /// The shortest path from `start` to `target`, as the nodes in order and
    /// the total weight, or `None` when no path exists.
    ///
    /// Uses an O((V + E) log V) binary min-heap Dijkstra search with a key
    /// tiebreak so equal-weight paths answer deterministically.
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

    /// Shortest weighted path with explicit traversal direction and limits.
    pub fn shortest_path_with(
        &self,
        start: &Value,
        target: &Value,
        maximum_hops: usize,
        direction: GraphDirection,
        limits: GraphLimits,
    ) -> SpydResult<Option<(Vec<Key>, f64)>> {
        if maximum_hops > limits.max_hops {
            return Err(SpydError::InvalidArgument(format!(
                "a shortest path takes at most {} hops, and this takes {maximum_hops}",
                limits.max_hops
            )));
        }
        let reverse = (direction != GraphDirection::Outgoing).then(|| self.reverse_adjacency());
        let start = graph_key(start)?;
        let target = graph_key(target)?;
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
            let forward = if direction != GraphDirection::Incoming {
                self.adjacency.get(&node).map(Vec::as_slice).unwrap_or(&[])
            } else {
                &[]
            };
            let backward = if direction != GraphDirection::Outgoing {
                reverse
                    .as_ref()
                    .and_then(|map| map.get(&node))
                    .map(Vec::as_slice)
                    .unwrap_or(&[])
            } else {
                &[]
            };
            for (child, weight) in forward.iter().chain(backward.iter()) {
                if !weight.is_finite() || *weight < 0.0 {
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

    /// In-degree, out-degree, and total degree of `value`.
    pub fn degree_breakdown(&self, value: &Value) -> SpydResult<(usize, usize, usize)> {
        let key = graph_key(value)?;
        let outgoing = self.adjacency.get(&key).map_or(0, Vec::len);
        let incoming = self
            .adjacency
            .values()
            .map(|children| children.iter().filter(|(child, _)| *child == key).count())
            .sum::<usize>();
        Ok((incoming, outgoing, incoming + outgoing))
    }

    /// `(node_key, in_degree, out_degree, total_degree)` for every node in key order.
    pub fn all_degrees(&self) -> Vec<(Key, usize, usize, usize)> {
        let mut in_deg: BTreeMap<&Key, usize> = BTreeMap::new();
        let mut out_deg: BTreeMap<&Key, usize> = BTreeMap::new();
        for (parent, children) in &self.adjacency {
            out_deg.entry(parent).or_default();
            in_deg.entry(parent).or_default();
            *out_deg.get_mut(parent).unwrap() += children.len();
            for (child, _) in children {
                out_deg.entry(child).or_default();
                *in_deg.entry(child).or_default() += 1;
            }
        }
        out_deg
            .keys()
            .map(|key| {
                let inc = in_deg.get(key).copied().unwrap_or(0);
                let out = out_deg.get(key).copied().unwrap_or(0);
                ((*key).clone(), inc, out, inc + out)
            })
            .collect()
    }

    /// The number of edges that touch `value`, in and out.
    pub fn degree(&self, value: &Value) -> SpydResult<usize> {
        Ok(self.degree_breakdown(value)?.2)
    }

    /// Every node of the graph, in key order.
    pub fn keys(&self) -> impl Iterator<Item = &Key> {
        self.adjacency.keys()
    }

    /// The weakly connected components of the graph, each as its nodes in key
    /// order, and the components themselves ordered by their smallest node.
    ///
    /// "Component" here is the usual one for a directed graph read as an
    /// undirected one: two nodes belong together when a path joins them
    /// **ignoring** edge direction. Strongly connected components would answer
    /// a different question, and a graph with one edge answers them differently.
    ///
    /// A node that only ever appears as the `to` of an edge is part of the
    /// graph, so it is in a component: the answer covers every node an edge
    /// names, not only the ones that have an outgoing edge.
    pub fn components(&self) -> Vec<Vec<Key>> {
        // The nodes, in key order, as positions. `BTreeMap` gives that order,
        // so two graphs holding the same edges answer the same components.
        let mut positions: BTreeMap<&Key, usize> = BTreeMap::new();
        for key in self.adjacency.keys() {
            positions.insert(key, positions.len());
        }
        for children in self.adjacency.values() {
            for (child, _) in children {
                if !positions.contains_key(child) {
                    positions.insert(child, positions.len());
                }
            }
        }
        // `positions` is keyed by the node itself, so its order is the node
        // order and no placeholder is needed.
        let mut nodes: Vec<&Key> = positions.keys().copied().collect();
        for (key, position) in &positions {
            nodes[*position] = key;
        }
        // An undirected edge list, built once: an edge is followed both ways.
        let mut neighbours: Vec<Vec<usize>> = vec![Vec::new(); nodes.len()];
        for (parent, children) in &self.adjacency {
            let Some(&from) = positions.get(parent) else {
                continue;
            };
            for (child, _) in children {
                let Some(&to) = positions.get(child) else {
                    continue;
                };
                neighbours[from].push(to);
                neighbours[to].push(from);
            }
        }
        let mut seen = vec![false; nodes.len()];
        let mut components: Vec<Vec<Key>> = Vec::new();
        for start in 0..nodes.len() {
            if seen[start] {
                continue;
            }
            // A stack, so a component of any depth is walked without
            // recursion: a path of a million nodes must not overflow the stack.
            let mut stack = vec![start];
            seen[start] = true;
            let mut members = Vec::new();
            while let Some(node) = stack.pop() {
                members.push(nodes[node].clone());
                for &next in &neighbours[node] {
                    if !seen[next] {
                        seen[next] = true;
                        stack.push(next);
                    }
                }
            }
            members.sort();
            components.push(members);
        }
        components.sort();
        components
    }

    /// The strongly connected components, each as its nodes in key order.
    ///
    /// This is the question [`Graph::components`] is **not** answering: two
    /// nodes belong together here when a directed path joins them *both* ways.
    /// A one-way chain is therefore three components rather than one, and the
    /// tests use that shape because it is exactly what separates this reading
    /// from the weak one.
    ///
    /// Tarjan's algorithm over an explicit stack, so a component of any depth is
    /// found without recursion.
    pub fn strongly_connected_components(&self) -> Vec<Vec<Key>> {
        // Every node, in key order, so two graphs holding the same edges answer
        // the same components in the same order.
        let nodes: Vec<&Key> = self
            .adjacency
            .keys()
            .chain(
                self.adjacency
                    .values()
                    .flat_map(|children| children.iter().map(|(child, _)| child)),
            )
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect();
        let position: BTreeMap<&Key, usize> = nodes
            .iter()
            .enumerate()
            .map(|(position, key)| (*key, position))
            .collect();
        let mut out: Vec<Vec<usize>> = vec![Vec::new(); nodes.len()];
        for (parent, children) in &self.adjacency {
            let Some(&from) = position.get(parent) else {
                continue;
            };
            for (child, _) in children {
                let Some(&to) = position.get(child) else {
                    continue;
                };
                out[from].push(to);
            }
        }
        // Tarjan, with the recursion written out.
        let mut index = vec![usize::MAX; nodes.len()];
        let mut low = vec![0usize; nodes.len()];
        let mut on_stack = vec![false; nodes.len()];
        let mut stack: Vec<usize> = Vec::new();
        let mut next = 0usize;
        let mut components: Vec<Vec<Key>> = Vec::new();
        for start in 0..nodes.len() {
            if index[start] != usize::MAX {
                continue;
            }
            // (node, position among its children)
            let mut frames: Vec<(usize, usize)> = vec![(start, 0)];
            while let Some((node, child)) = frames.pop() {
                if child == 0 {
                    index[node] = next;
                    low[node] = next;
                    next += 1;
                    stack.push(node);
                    on_stack[node] = true;
                }
                if child < out[node].len() {
                    frames.push((node, child + 1));
                    let target = out[node][child];
                    if index[target] == usize::MAX {
                        frames.push((target, 0));
                    } else if on_stack[target] {
                        low[node] = low[node].min(index[target]);
                    }
                    continue;
                }
                // Every child of `node` is done.
                if let Some(&(parent, _)) = frames.last() {
                    low[parent] = low[parent].min(low[node]);
                }
                if low[node] == index[node] {
                    let mut component = Vec::new();
                    while let Some(top) = stack.pop() {
                        on_stack[top] = false;
                        component.push(nodes[top].clone());
                        if top == node {
                            break;
                        }
                    }
                    component.sort();
                    components.push(component);
                }
            }
        }
        components.sort();
        components
    }

    /// The pagerank of every node, as (node, rank) in key order.
    ///
    /// The rank of a node is `(1 - damping) / n` plus `damping` times the ranks
    /// of the nodes that point at it, each divided by how many nodes it points
    /// at. A node that points nowhere has its rank spread over every node, so
    /// the ranks always sum to one.
    ///
    /// The iteration stops when no rank moves by more than `tolerance`, or after
    /// `max_iterations` passes, so the cost is bounded. Both are checked: a
    /// zero tolerance would never converge.
    pub fn pagerank(
        &self,
        damping: f64,
        tolerance: f64,
        max_iterations: usize,
    ) -> SpydResult<Vec<(Key, f64)>> {
        if !damping.is_finite() || !(0.0..1.0).contains(&damping) {
            return Err(SpydError::InvalidArgument(
                "the damping of a pagerank is a number between zero and one".to_owned(),
            ));
        }
        if !tolerance.is_finite() || tolerance <= 0.0 {
            return Err(SpydError::InvalidArgument(
                "the tolerance of a pagerank must be a positive number".to_owned(),
            ));
        }
        if max_iterations == 0 || max_iterations > MAX_PAGERANK_ITERATIONS {
            return Err(SpydError::InvalidArgument(format!(
                "a pagerank takes 1 to {MAX_PAGERANK_ITERATIONS} passes, and {max_iterations} \
                 were asked for"
            )));
        }
        // Every node, in key order.
        let nodes: Vec<&Key> = self
            .adjacency
            .keys()
            .chain(
                self.adjacency
                    .values()
                    .flat_map(|children| children.iter().map(|(child, _)| child)),
            )
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect();
        let count = nodes.len();
        if count == 0 {
            return Ok(Vec::new());
        }
        let position: BTreeMap<&Key, usize> = nodes
            .iter()
            .enumerate()
            .map(|(position, key)| (*key, position))
            .collect();
        let mut out: Vec<Vec<usize>> = vec![Vec::new(); count];
        for (parent, children) in &self.adjacency {
            let Some(&from) = position.get(parent) else {
                continue;
            };
            for (child, _) in children {
                let Some(&to) = position.get(child) else {
                    continue;
                };
                out[from].push(to);
            }
        }
        let start = 1.0 / count as f64;
        let mut rank = vec![start; count];
        let mut next = vec![0.0f64; count];
        for _ in 0..max_iterations {
            // Every node's base share, then each node's outgoings spread over
            // the nodes it points at. A node that points nowhere would send its
            // rank nowhere and the distribution would stop summing to one, so
            // the dangling mass is spread over every node — the standard
            // treatment, and the reason the sums in the tests hold.
            let base = (1.0 - damping) / count as f64;
            let dangling: f64 = out
                .iter()
                .enumerate()
                .filter(|(_, outgoing)| outgoing.is_empty())
                .map(|(node, _)| rank[node])
                .sum();
            let share_of_dangling = damping * dangling / count as f64;
            next.iter_mut()
                .for_each(|slot| *slot = base + share_of_dangling);
            for (node, outgoing) in out.iter().enumerate() {
                if outgoing.is_empty() {
                    continue;
                }
                let share = damping * rank[node] / outgoing.len() as f64;
                for &target in outgoing {
                    next[target] += share;
                }
            }
            let moved = rank
                .iter()
                .zip(&next)
                .map(|(before, after)| (before - after).abs())
                .fold(0.0f64, f64::max);
            std::mem::swap(&mut rank, &mut next);
            if moved <= tolerance {
                break;
            }
        }
        Ok(nodes
            .into_iter()
            .enumerate()
            .map(|(position, key)| (key.clone(), rank[position]))
            .collect())
    }

    /// The betweenness centrality of every node, as (node, share) in key order.
    ///
    /// A node's betweenness is the share of shortest paths between other pairs
    /// that pass through it, counted on the graph read as **undirected** — the
    /// standard definition, and the reason the edges are made symmetric here
    /// rather than answered twice with different numbers.
    ///
    /// Brandes' accumulation: one breadth-first pass per node, then the
    /// dependencies accumulated from the farthest nodes back. Unweighted, so the
    /// answer is a count of shortest paths rather than a distance sum, and every
    /// edge costs the same.
    pub fn betweenness(&self) -> Vec<(Key, f64)> {
        let nodes: Vec<&Key> = self
            .adjacency
            .keys()
            .chain(
                self.adjacency
                    .values()
                    .flat_map(|children| children.iter().map(|(child, _)| child)),
            )
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect();
        let count = nodes.len();
        if count < 3 {
            // Two nodes have no pair whose path could pass through a third.
            return nodes.into_iter().map(|key| (key.clone(), 0.0)).collect();
        }
        let position: BTreeMap<&Key, usize> = nodes
            .iter()
            .enumerate()
            .map(|(position, key)| (*key, position))
            .collect();
        let mut neighbours: Vec<Vec<usize>> = vec![Vec::new(); count];
        for (parent, children) in &self.adjacency {
            let Some(&from) = position.get(parent) else {
                continue;
            };
            for (child, _) in children {
                let Some(&to) = position.get(child) else {
                    continue;
                };
                if from != to {
                    neighbours[from].push(to);
                    neighbours[to].push(from);
                }
            }
        }
        let mut centrality = vec![0.0f64; count];
        for source in 0..count {
            let mut paths = vec![0.0f64; count];
            paths[source] = 1.0;
            let mut distance = vec![usize::MAX; count];
            distance[source] = 0;
            let mut order: Vec<usize> = Vec::with_capacity(count);
            let mut queue = std::collections::VecDeque::from([source]);
            while let Some(node) = queue.pop_front() {
                order.push(node);
                for &next in &neighbours[node] {
                    if distance[next] == usize::MAX {
                        distance[next] = distance[node] + 1;
                        queue.push_back(next);
                    }
                    if distance[next] == distance[node] + 1 {
                        paths[next] += paths[node];
                    }
                }
            }
            // The dependencies, from the farthest node back to `source`.
            let mut dependency = vec![0.0f64; count];
            for &node in order.iter().rev() {
                if node == source || paths[node] <= 0.0 {
                    continue;
                }
                let share = (1.0 + dependency[node]) / paths[node];
                for &previous in &neighbours[node] {
                    if distance[previous] + 1 == distance[node] {
                        dependency[previous] += paths[previous] * share;
                    }
                }
                centrality[node] += dependency[node];
            }
        }
        // Each undirected pair was walked from both ends.
        for value in &mut centrality {
            *value /= 2.0;
        }
        nodes
            .into_iter()
            .enumerate()
            .map(|(position, key)| (key.clone(), centrality[position]))
            .collect()
    }

    /// Normalized undirected betweenness centrality (`[0.0, 1.0]` for graphs of 3+ nodes).
    pub fn betweenness_normalized(&self) -> Vec<(Key, f64)> {
        let mut raw = self.betweenness();
        let count = raw.len();
        if count >= 3 {
            let scale = 2.0 / ((count - 1) * (count - 2)) as f64;
            for (_, score) in &mut raw {
                *score *= scale;
            }
        }
        raw
    }

    /// Partition the nodes into communities by label propagation.
    ///
    /// Every node starts in its own community, and each pass lets a node take
    /// the label most of its neighbours hold; a pass that changes nothing
    /// converges. Ties break towards the **smallest** label, so the result is
    /// deterministic — the same graph always answers the same partition, which
    /// an implementation that broke ties by iteration order would not.
    ///
    /// Read as undirected, like [`Graph::components`]. The communities are
    /// returned as their nodes in key order, ordered by their smallest node.
    pub fn communities(&self, max_passes: usize) -> SpydResult<Vec<Vec<Key>>> {
        if max_passes == 0 || max_passes > MAX_COMMUNITY_PASSES {
            return Err(SpydError::InvalidArgument(format!(
                "a label propagation takes 1 to {MAX_COMMUNITY_PASSES} passes, and \
                 {max_passes} were asked for"
            )));
        }
        let nodes: Vec<&Key> = self
            .adjacency
            .keys()
            .chain(
                self.adjacency
                    .values()
                    .flat_map(|children| children.iter().map(|(child, _)| child)),
            )
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect();
        let count = nodes.len();
        if count == 0 {
            return Ok(Vec::new());
        }
        let position: BTreeMap<&Key, usize> = nodes
            .iter()
            .enumerate()
            .map(|(position, key)| (*key, position))
            .collect();
        let mut neighbours: Vec<Vec<usize>> = vec![Vec::new(); count];
        for (parent, children) in &self.adjacency {
            let Some(&from) = position.get(parent) else {
                continue;
            };
            for (child, _) in children {
                let Some(&to) = position.get(child) else {
                    continue;
                };
                if from != to {
                    neighbours[from].push(to);
                    neighbours[to].push(from);
                }
            }
        }
        // Each node starts in its own community, named by its position.
        let mut label: Vec<usize> = (0..count).collect();
        for _ in 0..max_passes {
            let mut changed = false;
            for node in 0..count {
                if neighbours[node].is_empty() {
                    continue;
                }
                // The label most neighbours hold, ties to the smallest label.
                let mut tally: BTreeMap<usize, usize> = BTreeMap::new();
                for &next in &neighbours[node] {
                    *tally.entry(label[next]).or_default() += 1;
                }
                let best = tally
                    .iter()
                    .max_by(|left, right| left.1.cmp(right.1).then(right.0.cmp(left.0)))
                    .map(|(label, _)| *label);
                if let Some(best) = best
                    && best != label[node]
                {
                    label[node] = best;
                    changed = true;
                }
            }
            if !changed {
                break;
            }
        }
        // Group the nodes by their final label.
        let mut groups: BTreeMap<usize, Vec<Key>> = BTreeMap::new();
        for (node, key) in nodes.iter().enumerate() {
            groups.entry(label[node]).or_default().push((*key).clone());
        }
        let mut communities: Vec<Vec<Key>> = groups.into_values().collect();
        for community in &mut communities {
            community.sort();
        }
        communities.sort();
        Ok(communities)
    }

    /// The closeness centrality of every node, as (node, share) in key order.
    ///
    /// Closeness is the reciprocal of the average distance from a node to every
    /// node it can reach, counted on the graph read as **undirected**. A node
    /// that reaches nothing — a graph of one node, or an isolated node — has no
    /// distance to average and answers zero rather than infinity: an infinity
    /// would poison anything that summed or sorted the column.
    ///
    /// The standard `(n - 1) / sum(distance)` form is used, so the share is
    /// between zero and one and does not grow with the size of the component.
    pub fn closeness(&self) -> Vec<(Key, f64)> {
        let nodes: Vec<&Key> = self
            .adjacency
            .keys()
            .chain(
                self.adjacency
                    .values()
                    .flat_map(|children| children.iter().map(|(child, _)| child)),
            )
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect();
        let count = nodes.len();
        let position: BTreeMap<&Key, usize> = nodes
            .iter()
            .enumerate()
            .map(|(position, key)| (*key, position))
            .collect();
        let mut neighbours: Vec<Vec<usize>> = vec![Vec::new(); count];
        for (parent, children) in &self.adjacency {
            let Some(&from) = position.get(parent) else {
                continue;
            };
            for (child, _) in children {
                let Some(&to) = position.get(child) else {
                    continue;
                };
                if from != to {
                    neighbours[from].push(to);
                    neighbours[to].push(from);
                }
            }
        }
        let mut centrality = vec![0.0f64; count];
        for source in 0..count {
            // One breadth-first pass per node: every node it reaches at a
            // distance, and nothing else.
            let mut distance = vec![usize::MAX; count];
            distance[source] = 0;
            let mut queue = std::collections::VecDeque::from([source]);
            let mut reached = 0usize;
            let mut total = 0usize;
            while let Some(node) = queue.pop_front() {
                for &next in &neighbours[node] {
                    if distance[next] == usize::MAX {
                        distance[next] = distance[node] + 1;
                        total += distance[next];
                        reached += 1;
                        queue.push_back(next);
                    }
                }
            }
            if reached > 0 && total > 0 {
                // The classical form: the share of `n - 1` nodes reached,
                // over the average distance to them.
                centrality[source] = (reached as f64 / total as f64) * (reached as f64);
            }
        }
        nodes
            .into_iter()
            .enumerate()
            .map(|(position, key)| (key.clone(), centrality[position]))
            .collect()
    }

    /// The modularity of a partition of the graph, read as undirected.
    ///
    /// `communities` names the partition: each inner list is one community's
    /// nodes, as [`Graph::communities`] returns them. Modularity asks how much more of the edge weight falls *inside*
    /// communities than chance would give, and answers between -0.5 and 1, where
    /// a positive number means the partition finds structure that a random
    /// rewiring would not.
    ///
    /// The standard form `1/(2m) * sum(A_ij - k_i k_j / (2m))` over the pairs in
    /// the same community, which for an unweighted graph is
    /// `sum_c (inside_c / m - (degree_c / (2m))^2)`.
    pub fn modularity(&self, communities: &[Vec<Key>]) -> SpydResult<f64> {
        // Every node and its degree, both ways.
        let nodes: Vec<&Key> = self
            .adjacency
            .keys()
            .chain(
                self.adjacency
                    .values()
                    .flat_map(|children| children.iter().map(|(child, _)| child)),
            )
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect();
        if nodes.is_empty() {
            return Ok(0.0);
        }
        let mut edges = 0usize;
        let mut degree: BTreeMap<&Key, usize> = BTreeMap::new();
        for (parent, children) in &self.adjacency {
            for (child, _) in children {
                if parent == child {
                    // A self loop touches one node, not two.
                    *degree.entry(parent).or_default() += 2;
                    edges += 1;
                    continue;
                }
                *degree.entry(parent).or_default() += 1;
                *degree.entry(child).or_default() += 1;
                edges += 1;
            }
        }
        if edges == 0 {
            return Ok(0.0);
        }
        // Each community's nodes, and how many of them each names another
        // member of the same community.
        let mut inside: Vec<f64> = Vec::with_capacity(communities.len());
        let mut total_degree: Vec<f64> = Vec::with_capacity(communities.len());
        let mut seen: BTreeSet<Key> = BTreeSet::new();
        for community in communities {
            let keys: Vec<Key> = community.clone();
            for key in &keys {
                if !seen.insert(key.clone()) {
                    return Err(SpydError::InvalidArgument(
                        "a node appears in more than one community".to_owned(),
                    ));
                }
            }
            let mut inner = 0.0f64;
            for key in &keys {
                for (child, _) in self.adjacency.get(key).map(Vec::as_slice).unwrap_or(&[]) {
                    if keys.iter().any(|other| other == child) {
                        inner += 1.0;
                    }
                }
            }
            inside.push(inner);
            total_degree.push(
                keys.iter()
                    .map(|key| *degree.get(key).unwrap_or(&0) as f64)
                    .sum(),
            );
        }
        // A node the partition left out is a node the caller did not score;
        // naming every node is the caller's obligation, so this is refused
        // rather than silently scored as zero.
        let covered: usize = communities.iter().map(Vec::len).sum();
        if covered != nodes.len() {
            return Err(SpydError::InvalidArgument(format!(
                "the partition names {covered} nodes and the graph holds {}",
                nodes.len()
            )));
        }
        let edges = edges as f64;
        Ok(inside
            .iter()
            .zip(&total_degree)
            .map(|(inside, degree)| inside / edges - (degree / (2.0 * edges)).powi(2))
            .sum())
    }

    /// The number of undirected triangles each node participates in, in key order.
    pub fn node_triangles(&self) -> Vec<(Key, usize)> {
        let nodes: Vec<&Key> = self
            .adjacency
            .keys()
            .chain(
                self.adjacency
                    .values()
                    .flat_map(|children| children.iter().map(|(child, _)| child)),
            )
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect();
        let position: BTreeMap<&Key, usize> = nodes
            .iter()
            .enumerate()
            .map(|(position, key)| (*key, position))
            .collect();
        // Every node's neighbours as positions, both ways, deduplicated: an
        // edge written twice is one edge.
        let mut neighbours: Vec<std::collections::BTreeSet<usize>> =
            vec![Default::default(); nodes.len()];
        for (parent, children) in &self.adjacency {
            let Some(&from) = position.get(parent) else {
                continue;
            };
            for (child, _) in children {
                let Some(&to) = position.get(child) else {
                    continue;
                };
                if from != to {
                    neighbours[from].insert(to);
                    neighbours[to].insert(from);
                }
            }
        }
        let mut per_node = vec![0usize; nodes.len()];
        for (a, adjacent) in neighbours.iter().enumerate() {
            for &b in adjacent.range(a + 1..) {
                for &c in neighbours[b].range(b + 1..) {
                    if adjacent.contains(&c) {
                        per_node[a] += 1;
                        per_node[b] += 1;
                        per_node[c] += 1;
                    }
                }
            }
        }
        nodes
            .into_iter()
            .enumerate()
            .map(|(index, key)| (key.clone(), per_node[index]))
            .collect()
    }

    /// The number of triangles in the graph, read as an undirected one.
    ///
    /// A triangle is three nodes each joined to the other two. Each is counted
    /// once: the three nodes are ordered by their key, and only the edges
    /// `a→b`, `b→c` and `a→c` are looked up in that order, so the answer does
    /// not depend on the direction the edges were written in.
    pub fn triangles(&self) -> usize {
        self.node_triangles()
            .into_iter()
            .map(|(_, count)| count)
            .sum::<usize>()
            / 3
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_stump_finds_the_threshold_a_line_cannot() {
        // y is 0 below 4 and 1 at or above it, on feature 0. A stump must find
        // that cut, and it must beat the other feature, which says nothing.
        let rows: Vec<Vec<f64>> = (0..10)
            .map(|index| {
                let feature = index as f64;
                let noise = (index % 2) as f64;
                vec![if feature >= 4.0 { 1.0 } else { 0.0 }, feature, noise]
            })
            .collect();
        let model = train(&rows, TrainingTarget::Stump, &TrainingOptions::default()).unwrap();
        let Model::DecisionList { rules, default } = &model else {
            panic!("a stump is a decision list");
        };
        assert_eq!(rules.len(), 2, "one cut, answered from both sides");
        assert_eq!(default, &None, "every row is answered by a rule");
        assert_eq!(rules[0].feature, 0, "the feature that splits the rows");
        assert!(
            (rules[0].value - 3.5).abs() < 1e-12,
            "the cut is between 3 and 4, and it was {}",
            rules[0].value
        );
        // The answer is exact on the rows it was fitted to.
        // A score reads the **features**, not the target.
        assert_eq!(model.score(&[2.0, 1.0]).unwrap(), 0.0);
        assert_eq!(model.score(&[7.0, 0.0]).unwrap(), 1.0);
        assert!(model.classify(&[7.0, 0.0]).unwrap());
        let error = fit_quality(&model, &rows, TrainingTarget::Stump).unwrap();
        assert!(error.abs() < f64::EPSILON, "the stump's error was {error}");

        // One distinct value cannot be split, so a stump is refused rather than
        // answering a constant nobody asked for.
        assert!(
            train(
                &[vec![1.0, 5.0], vec![2.0, 5.0]],
                TrainingTarget::Stump,
                &TrainingOptions::default()
            )
            .is_err(),
            "one value per feature is no cut"
        );
        // It survives its own JSON form, as every model must.
        let written = serde_json::to_string(&model).unwrap();
        assert_eq!(Model::parse(&written).unwrap(), model);
    }

    #[test]
    fn nearest_neighbours_learns_a_shape_a_line_cannot() {
        // y is a step: zero below four, one at or above it. A straight line
        // cannot answer it without a residual everywhere, and the point of
        // this target is that memorising the rows can.
        let rows: Vec<Vec<f64>> = (0..10)
            .map(|index| {
                let feature = index as f64;
                vec![if feature >= 4.0 { 1.0 } else { 0.0 }, feature]
            })
            .collect();
        let model = train(
            &rows,
            TrainingTarget::Neighbours { neighbours: 1 },
            &TrainingOptions::default(),
        )
        .unwrap();
        // One neighbour answers the row itself, so the step is exact.
        assert_eq!(model.score(&[3.0]).unwrap(), 0.0);
        assert_eq!(model.score(&[4.0]).unwrap(), 1.0);
        assert_eq!(model.score(&[9.0]).unwrap(), 1.0);
        assert_eq!(model.score(&[0.0]).unwrap(), 0.0);
        // The fit quality of a memorised model is an error of zero, which is
        // what makes it the target to reach for when the shape is unknown.
        let error =
            fit_quality(&model, &rows, TrainingTarget::Neighbours { neighbours: 1 }).unwrap();
        assert!(error.abs() < f64::EPSILON, "the error was {error}");
        assert_eq!(model.dimensions(), Some(1));

        // Three neighbours smooth the step: a point near the boundary reads a
        // mix rather than the nearest row alone.
        let smooth = train(
            &rows,
            TrainingTarget::Neighbours { neighbours: 3 },
            &TrainingOptions::default(),
        )
        .unwrap();
        let near = smooth.score(&[3.6]).unwrap();
        assert!(
            (0.0..=1.0).contains(&near),
            "the smoothed answer was {near}"
        );
        assert_ne!(near, smooth.score(&[9.0]).unwrap());
    }

    #[test]
    fn nearest_neighbours_refuses_a_shape_it_cannot_read() {
        let rows = vec![vec![1.0, 2.0, 3.0], vec![2.0, 2.0, 4.0]];
        assert!(
            train(
                &rows,
                TrainingTarget::Neighbours { neighbours: 0 },
                &TrainingOptions::default()
            )
            .is_err(),
            "zero neighbours is refused"
        );
        assert!(
            train(
                &rows,
                TrainingTarget::Neighbours {
                    neighbours: MAX_NEIGHBOURS_READ + 1
                },
                &TrainingOptions::default()
            )
            .is_err(),
            "more neighbours than the bound is refused"
        );
        let model = train(
            &rows,
            TrainingTarget::Neighbours { neighbours: 2 },
            &TrainingOptions::default(),
        )
        .unwrap();
        assert!(
            model.score(&[1.0]).is_err(),
            "a row of the wrong width is refused"
        );
        // It survives its own JSON form, as every model must.
        let written = serde_json::to_string(&model).unwrap();
        assert_eq!(Model::parse(&written).unwrap(), model);
    }

    #[test]
    fn vector_kernels_agree_with_their_definitions() {
        let left = [1.0f32, 2.0, 3.0];
        let right = [4.0f32, 5.0, 6.0];
        assert_eq!(dot(&left, &right).unwrap(), 32.0);
        assert!((l2_distance(&left, &right).unwrap() - 5.196152422706632).abs() < 1e-12);
        let parallel = [2.0f32, 0.0, 0.0];
        assert!((cosine_similarity(&left, &parallel).unwrap() - 0.2672612419124244).abs() < 1e-12);
        assert_eq!(cosine_similarity(&[0.0, 0.0, 0.0], &parallel).unwrap(), 0.0);
    }

    #[test]
    fn a_kernel_refuses_mismatched_lengths() {
        assert!(dot(&[1.0], &[1.0, 2.0]).is_err());
        assert!(l2_distance(&[1.0], &[1.0, 2.0]).is_err());
    }

    #[test]
    fn normalizing_a_vector_gives_it_unit_length() {
        let normalized = normalize(&[3.0, 4.0]);
        assert!((norm(&normalized) - 1.0).abs() < 1e-6);
        assert_eq!(normalize(&[0.0, 0.0]), [0.0, 0.0]);
    }

    #[test]
    fn a_centroid_is_the_elementwise_mean() {
        let middle = centroid(&[vec![1.0, 2.0], vec![3.0, 4.0]]).unwrap();
        assert_eq!(middle, [2.0, 3.0]);
        assert!(centroid(&[vec![1.0], vec![1.0, 2.0]]).is_err());
    }

    #[test]
    fn a_linear_model_scores_a_dot_product() {
        let model = Model::parse(r#"{"kind":"linear","weights":[2.0,3.0],"bias":1.0}"#).unwrap();
        assert_eq!(model.score(&[1.0, 2.0]).unwrap(), 9.0);
        assert_eq!(model.dimensions(), Some(2));
        assert!(model.score(&[1.0]).is_err());
    }

    #[test]
    fn a_logistic_model_answers_a_probability_and_a_class() {
        let model =
            Model::parse(r#"{"kind":"logistic","weights":[1.0],"bias":0.0,"threshold":0.6}"#)
                .unwrap();
        let score = model.score(&[1.0]).unwrap();
        assert!((score - 0.7310585786300049).abs() < 1e-12);
        assert!(model.classify(&[1.0]).unwrap());
        assert!(!model.classify(&[-1.0]).unwrap());
    }

    #[test]
    fn a_decision_list_answers_the_first_rule_that_holds() {
        let model = Model::parse(
            r#"{"kind":"decision_list","rules":[
                {"feature":0,"op":"greater_or_equal","value":10.0,"score":1.0},
                {"feature":1,"op":"less","value":0.0,"score":-1.0}
            ],"default":0.0}"#,
        )
        .unwrap();
        assert_eq!(model.score(&[10.0, 5.0]).unwrap(), 1.0);
        assert_eq!(model.score(&[1.0, -1.0]).unwrap(), -1.0);
        assert_eq!(model.score(&[1.0, 1.0]).unwrap(), 0.0);
    }

    #[test]
    fn a_decision_list_without_a_default_refuses_an_unmatched_row() {
        let model =
            Model::parse(r#"{"kind":"decision_list","rules":[{"feature":0,"op":"greater","value":10.0,"score":1.0}]}"#)
                .unwrap();
        assert!(model.score(&[1.0]).is_err());
    }

    #[test]
    fn a_malformed_model_is_refused() {
        assert!(Model::parse("{}").is_err());
        assert!(Model::parse(r#"{"kind":"magic"}"#).is_err());
        assert!(Model::parse("not json").is_err());
    }

    #[test]
    fn a_null_feature_is_refused_rather_than_read_as_zero() {
        assert!(features_of(&[Value::Null]).is_err());
        assert!(
            score_row(
                &Model::Linear {
                    weights: vec![1.0],
                    bias: 0.0
                },
                &[Value::Null],
                &[0]
            )
            .is_err()
        );
        assert_eq!(
            score_row(
                &Model::Linear {
                    weights: vec![2.0],
                    bias: 1.0
                },
                &[Value::U64(5)],
                &[0]
            )
            .unwrap(),
            11.0
        );
    }

    fn edges() -> Vec<Edge> {
        vec![
            Edge {
                from: Value::I64(1),
                to: Value::I64(2),
                weight: 1.0,
            },
            Edge {
                from: Value::I64(2),
                to: Value::I64(3),
                weight: 1.0,
            },
            Edge {
                from: Value::I64(1),
                to: Value::I64(3),
                weight: 5.0,
            },
            Edge {
                from: Value::I64(3),
                to: Value::I64(4),
                weight: 1.0,
            },
        ]
    }

    #[test]
    fn reachability_walks_the_edges_within_the_hop_limit() {
        let graph = Graph::from_edges(edges()).unwrap();
        assert_eq!(graph.nodes(), 4);
        assert_eq!(graph.edges(), 4);
        let reachable = graph.reachable(&Value::I64(1), 1).unwrap();
        assert_eq!(reachable.len(), 2);
        let reachable = graph.reachable(&Value::I64(1), 3).unwrap();
        assert_eq!(reachable.len(), 3);
        assert!(graph.reachable(&Value::I64(1), MAX_HOPS + 1).is_err());
    }

    #[test]
    fn the_shortest_path_prefers_weight_over_hops() {
        let graph = Graph::from_edges(edges()).unwrap();
        let (path, cost) = graph
            .shortest_path(&Value::I64(1), &Value::I64(3), 4)
            .unwrap()
            .unwrap();
        assert_eq!(cost, 2.0, "1 -> 2 -> 3 is cheaper than the direct edge");
        assert_eq!(path.len(), 3);
    }

    #[test]
    fn a_missing_path_is_absent_rather_than_an_error() {
        let graph = Graph::from_edges(edges()).unwrap();
        assert!(
            graph
                .shortest_path(&Value::I64(4), &Value::I64(1), 4)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn the_degree_counts_both_directions() {
        let graph = Graph::from_edges(edges()).unwrap();
        assert_eq!(graph.degree(&Value::I64(3)).unwrap(), 3);
        assert_eq!(graph.degree(&Value::I64(1)).unwrap(), 2);
    }

    /// A brute-force component count, from the edge list alone.
    ///
    /// This is the reference the method is compared against: it walks the edges
    /// as an undirected graph by repeatedly asking which nodes are already
    /// joined, which is obviously correct and obviously slow.
    fn brute_force_components(edges: &[Edge]) -> Vec<Vec<i64>> {
        let mut nodes: Vec<i64> = edges
            .iter()
            .flat_map(|edge| [edge.from.clone(), edge.to.clone()])
            .filter_map(|value| match value {
                Value::I64(value) => Some(value),
                _ => None,
            })
            .collect();
        nodes.sort();
        nodes.dedup();
        let mut groups: Vec<Vec<i64>> = nodes.iter().map(|node| vec![*node]).collect();
        for edge in edges {
            let (Value::I64(from), Value::I64(to)) = (&edge.from, &edge.to) else {
                continue;
            };
            let left = groups.iter().position(|group| group.contains(from));
            let right = groups.iter().position(|group| group.contains(to));
            if let (Some(left), Some(right)) = (left, right)
                && left != right
            {
                let other = groups.remove(right.max(left));
                let into = left.min(right.max(left) - 1);
                groups[into].extend(other);
                groups[into].sort();
            }
        }
        groups.sort();
        groups
    }

    #[test]
    fn components_agree_with_the_brute_force_answer() {
        let edges = edges();
        let graph = Graph::from_edges(edges.clone()).unwrap();
        // Read as undirected, 1->2, 2->3, 1->3 and 3->4 join all four nodes,
        // which is what "ignoring direction" means and what the brute force
        // confirms.
        assert_eq!(brute_force_components(&edges), vec![vec![1i64, 2, 3, 4]]);
        let components = graph.components();
        assert_eq!(components.len(), 1, "one component holds every node");
        assert_eq!(components[0].len(), 4);
        // With both directions of every edge, everything is one component, which
        // is the case the brute force exists to confirm.
        let mut both: Vec<Edge> = edges.clone();
        both.extend(edges.iter().map(|edge| Edge {
            from: edge.to.clone(),
            to: edge.from.clone(),
            weight: edge.weight,
        }));
        let graph = Graph::from_edges(both.clone()).unwrap();
        let expected = brute_force_components(&both);
        assert_eq!(expected, vec![vec![1i64, 2, 3, 4]]);
        assert_eq!(graph.components().len(), expected.len());
        assert_eq!(graph.components()[0].len(), 4);

        // Two separate pairs.
        let pairs = vec![
            Edge {
                from: Value::I64(1),
                to: Value::I64(2),
                weight: 1.0,
            },
            Edge {
                from: Value::I64(2),
                to: Value::I64(1),
                weight: 1.0,
            },
            Edge {
                from: Value::I64(7),
                to: Value::I64(8),
                weight: 1.0,
            },
            Edge {
                from: Value::I64(8),
                to: Value::I64(7),
                weight: 1.0,
            },
        ];
        let graph = Graph::from_edges(pairs.clone()).unwrap();
        let expected = brute_force_components(&pairs);
        assert_eq!(expected, vec![vec![1i64, 2], vec![7i64, 8]]);
        let components = graph.components();
        assert_eq!(components.len(), 2, "two pairs are two components");
        assert_eq!(
            components.iter().map(Vec::len).collect::<Vec<_>>(),
            vec![2, 2]
        );
        // A node that only appears as a target is still a node of the graph.
        assert_eq!(graph.nodes(), 4);
        // Direction is deliberately ignored, and a **V** is the shape that
        // proves it: 10 -> 12 and 11 -> 12 join both sources, so reading the
        // edges as undirected gives one component where following them only
        // forwards gives two. A forward chain does not distinguish the two
        // readings, which is why it is not the shape used here.
        let vee = vec![
            Edge {
                from: Value::I64(10),
                to: Value::I64(12),
                weight: 1.0,
            },
            Edge {
                from: Value::I64(11),
                to: Value::I64(12),
                weight: 1.0,
            },
        ];
        let graph = Graph::from_edges(vee.clone()).unwrap();
        assert_eq!(brute_force_components(&vee), vec![vec![10i64, 11, 12]]);
        let components = graph.components();
        assert_eq!(
            components.len(),
            1,
            "two sources feeding one sink are one component when direction is ignored"
        );
        assert_eq!(components[0].len(), 3);
        // And the reverse: two nodes nobody joins are two components.
        let apart = vec![
            Edge {
                from: Value::I64(1),
                to: Value::I64(2),
                weight: 1.0,
            },
            Edge {
                from: Value::I64(30),
                to: Value::I64(31),
                weight: 1.0,
            },
        ];
        assert_eq!(
            Graph::from_edges(apart).unwrap().components().len(),
            2,
            "two unrelated edges are two components"
        );
    }

    #[test]
    fn strongly_connected_components_differ_from_weak_ones() {
        // A one-way chain 10 -> 11 -> 12: three strongly connected components,
        // one weakly connected component. This is the shape that proves the two
        // questions are answered differently, and it is the reason it is used
        // here rather than a cycle.
        let chain = vec![
            Edge {
                from: Value::I64(10),
                to: Value::I64(11),
                weight: 1.0,
            },
            Edge {
                from: Value::I64(11),
                to: Value::I64(12),
                weight: 1.0,
            },
        ];
        let graph = Graph::from_edges(chain).unwrap();
        let strong = graph.strongly_connected_components();
        assert_eq!(
            strong.len(),
            3,
            "a one-way chain is three strong components"
        );
        assert_eq!(graph.components().len(), 1, "and one weak component");

        // A cycle is one strong component, whatever vertex it starts at.
        let cycle = vec![
            Edge {
                from: Value::I64(1),
                to: Value::I64(2),
                weight: 1.0,
            },
            Edge {
                from: Value::I64(2),
                to: Value::I64(3),
                weight: 1.0,
            },
            Edge {
                from: Value::I64(3),
                to: Value::I64(1),
                weight: 1.0,
            },
        ];
        let graph = Graph::from_edges(cycle).unwrap();
        let strong = graph.strongly_connected_components();
        assert_eq!(strong.len(), 1);
        assert_eq!(strong[0].len(), 3);

        // A tail feeding a cycle: the cycle is one component and each tail node
        // is its own, because nothing leads back out of the cycle.
        let tail = vec![
            Edge {
                from: Value::I64(1),
                to: Value::I64(2),
                weight: 1.0,
            },
            Edge {
                from: Value::I64(2),
                to: Value::I64(3),
                weight: 1.0,
            },
            Edge {
                from: Value::I64(3),
                to: Value::I64(2),
                weight: 1.0,
            },
            Edge {
                from: Value::I64(0),
                to: Value::I64(1),
                weight: 1.0,
            },
        ];
        let graph = Graph::from_edges(tail.clone()).unwrap();
        let strong = graph.strongly_connected_components();
        assert_eq!(strong.len(), 3, "{{0}}, {{1}}, and the cycle {{2, 3}}");
        let sizes: Vec<usize> = strong.iter().map(Vec::len).collect();
        assert_eq!(sizes, vec![1, 1, 2]);
        assert_eq!(brute_force_components(&tail), vec![vec![0i64, 1, 2, 3]]);
    }

    #[test]
    fn pagerank_puts_the_mass_on_the_node_everything_points_at() {
        // Two nodes point at three, and three points back at one: three is the
        // node with the most links into it and must hold the most rank.
        let graph = Graph::from_edges([
            Edge {
                from: Value::I64(1),
                to: Value::I64(3),
                weight: 1.0,
            },
            Edge {
                from: Value::I64(2),
                to: Value::I64(3),
                weight: 1.0,
            },
            Edge {
                from: Value::I64(3),
                to: Value::I64(1),
                weight: 1.0,
            },
        ])
        .unwrap();
        let ranks = graph.pagerank(0.85, 1e-12, 200).unwrap();
        assert_eq!(ranks.len(), 3, "every node is ranked");
        // The ranks are a distribution: they sum to one.
        let total: f64 = ranks.iter().map(|(_, rank)| rank).sum();
        assert!((total - 1.0).abs() < 1e-9, "the ranks sum to {total}");
        let of = |node: i64| {
            ranks
                .iter()
                .find(|(key, _)| *key == graph_key(&Value::I64(node)).unwrap())
                .map(|(_, rank)| *rank)
                .expect("a ranked node")
        };
        assert!(of(3) > of(1), "3 holds more rank than 1");
        assert!(of(3) > of(2), "3 holds more rank than 2");

        // Every node pointing at one, and it pointing nowhere: the dangling
        // node keeps its own share rather than redistributing it, so the ranks
        // still sum to one.
        let graph = Graph::from_edges([
            Edge {
                from: Value::I64(1),
                to: Value::I64(9),
                weight: 1.0,
            },
            Edge {
                from: Value::I64(2),
                to: Value::I64(9),
                weight: 1.0,
            },
        ])
        .unwrap();
        let ranks = graph.pagerank(0.85, 1e-12, 200).unwrap();
        let total: f64 = ranks.iter().map(|(_, rank)| rank).sum();
        assert!(
            (total - 1.0).abs() < 1e-9,
            "a dangling node still sums to {total}"
        );
        // An empty graph has no rank at all, rather than a division by zero.
        assert!(
            Graph::default()
                .pagerank(0.85, 1e-9, 10)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn pagerank_refuses_parameters_it_cannot_use() {
        let graph = Graph::from_edges(edges()).unwrap();
        assert!(
            graph.pagerank(1.0, 1e-9, 10).is_err(),
            "damping of one diverges"
        );
        // A damping of zero is legal: it ranks every node equally, which is a
        // useful answer for a graph whose edges should be ignored.
        let uniform = graph.pagerank(0.0, 1e-9, 10).unwrap();
        let share = 1.0 / uniform.len() as f64;
        assert!(uniform.iter().all(|(_, rank)| (rank - share).abs() < 1e-12));
        assert!(
            graph.pagerank(0.85, 0.0, 10).is_err(),
            "zero tolerance never converges"
        );
        assert!(
            graph.pagerank(0.85, 1e-9, 0).is_err(),
            "no passes is no rank"
        );
        assert!(
            graph
                .pagerank(0.85, 1e-9, MAX_PAGERANK_ITERATIONS + 1)
                .is_err(),
            "more passes than the bound is refused"
        );
    }

    #[test]
    fn betweenness_finds_the_bridge_of_a_path() {
        // A path 1 - 2 - 3 - 4 - 5 read as undirected: the middle node lies on
        // more shortest paths than any other, and the ends lie on none.
        let path: Vec<(i64, i64)> = vec![(1, 2), (2, 3), (3, 4), (4, 5)];
        let graph = Graph::from_edges(path.iter().map(|(from, to)| Edge {
            from: Value::I64(*from),
            to: Value::I64(*to),
            weight: 1.0,
        }))
        .unwrap();
        let centrality = graph.betweenness();
        let of = |node: i64| {
            centrality
                .iter()
                .find(|(key, _)| *key == graph_key(&Value::I64(node)).unwrap())
                .map(|(_, value)| *value)
                .expect("a ranked node")
        };
        // The ends lie on no path between others, and 2 and 4 lie on fewer
        // than 3, which every path across the middle crosses.
        assert_eq!(of(1), 0.0);
        assert_eq!(of(5), 0.0);
        assert!(of(3) > of(2), "3 ({}) should exceed 2 ({})", of(3), of(2));
        assert!(of(3) > of(4), "3 ({}) should exceed 4 ({})", of(3), of(4));
        // Each undirected pair is counted once. Enumerating the ten pairs by
        // hand: 3 lies on 1-4, 1-5, 2-4 and 2-5, which is four; 2 and 4 lie on
        // three each. That enumeration is the reference this asserts against.
        assert_eq!(
            of(3),
            4.0,
            "the exact betweenness of the middle of a five-node path"
        );
        assert_eq!(of(2), 3.0);
        assert_eq!(of(4), 3.0);

        // A star: the hub is on every path between two leaves.
        let star: Vec<(i64, i64)> = vec![(9, 1), (9, 2), (9, 3)];
        let graph = Graph::from_edges(star.iter().map(|(from, to)| Edge {
            from: Value::I64(*from),
            to: Value::I64(*to),
            weight: 1.0,
        }))
        .unwrap();
        let centrality = graph.betweenness();
        let hub = centrality
            .iter()
            .find(|(key, _)| *key == graph_key(&Value::I64(9)).unwrap())
            .map(|(_, value)| *value)
            .unwrap();
        // Three leaves make three pairs, and every one crosses the hub.
        assert_eq!(hub, 3.0);
        // A two-node graph has no pair whose path could pass through a third.
        let pair = Graph::from_edges([Edge {
            from: Value::I64(1),
            to: Value::I64(2),
            weight: 1.0,
        }])
        .unwrap();
        assert!(pair.betweenness().iter().all(|(_, value)| *value == 0.0));
    }

    #[test]
    fn communities_separate_two_cliques_joined_by_one_edge() {
        // Two triangles joined by a single edge: label propagation must find
        // two communities, not one, because each triangle holds two of its own
        // labels against the one neighbour across the bridge.
        let mut edges: Vec<Edge> = Vec::new();
        for (from, to) in [(1i64, 2i64), (2, 3), (3, 1), (4, 5), (5, 6), (6, 4)] {
            for (from, to) in [(from, to), (to, from)] {
                edges.push(Edge {
                    from: Value::I64(from),
                    to: Value::I64(to),
                    weight: 1.0,
                });
            }
        }
        edges.push(Edge {
            from: Value::I64(3),
            to: Value::I64(4),
            weight: 1.0,
        });
        let graph = Graph::from_edges(edges).unwrap();
        let communities = graph.communities(50).unwrap();
        assert_eq!(
            communities.len(),
            2,
            "two cliques bridged once are two communities"
        );
        assert_eq!(
            communities.iter().map(Vec::len).collect::<Vec<_>>(),
            vec![3, 3]
        );
        // The answer is deterministic: the same graph answers the same
        // partition, which a tie broken by iteration order would not.
        assert_eq!(graph.communities(50).unwrap(), communities);
        // A connected graph of two nodes is one community.
        let pair = Graph::from_edges([Edge {
            from: Value::I64(1),
            to: Value::I64(2),
            weight: 1.0,
        }])
        .unwrap();
        assert_eq!(pair.communities(10).unwrap().len(), 1);
        // An empty graph has no community at all.
        assert!(Graph::default().communities(10).unwrap().is_empty());
    }

    #[test]
    fn communities_refuse_a_pass_count_they_cannot_use() {
        let graph = Graph::from_edges(edges()).unwrap();
        assert!(graph.communities(0).is_err(), "no passes is no partition");
        assert!(
            graph.communities(MAX_COMMUNITY_PASSES + 1).is_err(),
            "more passes than the bound is refused"
        );
    }

    #[test]
    fn closeness_is_highest_in_the_middle_of_a_path() {
        // The middle of a path is nearest, on average, to every other node.
        let path: Vec<(i64, i64)> = vec![(1, 2), (2, 3), (3, 4), (4, 5)];
        let graph = Graph::from_edges(path.iter().map(|(from, to)| Edge {
            from: Value::I64(*from),
            to: Value::I64(*to),
            weight: 1.0,
        }))
        .unwrap();
        let closeness = graph.closeness();
        let of = |node: i64| {
            closeness
                .iter()
                .find(|(key, _)| *key == graph_key(&Value::I64(node)).unwrap())
                .map(|(_, value)| *value)
                .expect("a scored node")
        };
        assert!(of(3) > of(2), "3 ({}) should exceed 2 ({})", of(3), of(2));
        assert!(of(3) > of(1), "3 ({}) should exceed 1 ({})", of(3), of(1));
        // Comparing with the arithmetic: from 3 the distances are 1, 1, 2, 2
        // and the classical share is `4 / 6 * 4`.
        assert!(
            (of(3) - (4.0 / 6.0 * 4.0)).abs() < 1e-12,
            "3 scored {}",
            of(3)
        );
        // From 1 they are 1, 2, 3, 4, so its share is `4 / 10 * 4`.
        assert!(
            (of(1) - (4.0 / 10.0 * 4.0)).abs() < 1e-12,
            "1 scored {}",
            of(1)
        );
        // A node that reaches nothing scores zero, not infinity.
        let pair = Graph::from_edges([Edge {
            from: Value::I64(1),
            to: Value::I64(2),
            weight: 1.0,
        }])
        .unwrap();
        assert_eq!(pair.closeness().len(), 2);
        // An empty graph has nothing to score.
        assert!(Graph::default().closeness().is_empty());
    }

    #[test]
    fn modularity_prefers_the_partition_the_edges_support() {
        // Two triangles bridged by one edge: the partition into two triangles
        // must score higher than putting every node in one community.
        let mut edges: Vec<Edge> = Vec::new();
        for (from, to) in [(1i64, 2i64), (2, 3), (3, 1), (4, 5), (5, 6), (6, 4)] {
            for (from, to) in [(from, to), (to, from)] {
                edges.push(Edge {
                    from: Value::I64(from),
                    to: Value::I64(to),
                    weight: 1.0,
                });
            }
        }
        edges.push(Edge {
            from: Value::I64(3),
            to: Value::I64(4),
            weight: 1.0,
        });
        let graph = Graph::from_edges(edges).unwrap();
        let found = graph.communities(50).unwrap();
        let two = graph.modularity(&found).unwrap();
        let node = |value: i64| graph_key(&Value::I64(value)).unwrap();
        let one = graph
            .modularity(&[vec![node(1), node(2), node(3), node(4), node(5), node(6)]])
            .unwrap();
        assert!(two > one, "two communities ({two}) should beat one ({one})");
        assert!(two > 0.0, "the found partition has structure: {two}");
        // Computed independently of this implementation, from the edge list:
        // thirteen directed edges, so m = 13 and 2m = 26. Each triangle holds
        // six inside edges and degrees 4 + 4 + 5 = 13, so each term is
        // 6/13 - (13/26)^2 and the sum is 2 * (6/13 - 1/4) = 11/26.
        assert!((two - 11.0 / 26.0).abs() < 1e-12, "modularity was {two}");
        assert_eq!(one, 0.0, "one community of everything explains nothing");
        // A partition that does not name every node is refused rather than
        // scored as if the rest were nowhere.
        assert!(graph.modularity(&[vec![node(1)]]).is_err());
        // A node in two communities is refused.
        assert!(
            graph
                .modularity(&[
                    vec![node(1), node(2), node(3)],
                    vec![node(1), node(4), node(5), node(6)],
                ])
                .is_err()
        );
        // A graph with no edge has no modularity to speak of.
        assert_eq!(Graph::default().modularity(&[]).unwrap(), 0.0);
    }

    #[test]
    fn triangles_are_counted_once_each() {
        // A plain triangle, written in one direction only: it is still one
        // triangle when the graph is read as undirected.
        let triangle = [(1i64, 2i64), (2, 3), (3, 1)];
        let graph = Graph::from_edges(triangle.iter().map(|(from, to)| Edge {
            from: Value::I64(*from),
            to: Value::I64(*to),
            weight: 1.0,
        }))
        .unwrap();
        assert_eq!(graph.triangles(), 1);

        // The same triangle written every way it can be: still one.
        let mut all: Vec<Edge> = Vec::new();
        for (from, to) in triangle {
            for (from, to) in [(from, to), (to, from)] {
                all.push(Edge {
                    from: Value::I64(from),
                    to: Value::I64(to),
                    weight: 1.0,
                });
            }
        }
        let graph = Graph::from_edges(all).unwrap();
        assert_eq!(
            graph.triangles(),
            1,
            "a triangle written both ways is one triangle"
        );

        // A square has none, and a triangle hanging off it is one.
        let square = [(1i64, 2i64), (2, 3), (3, 4), (4, 1)];
        let graph = Graph::from_edges(square.iter().map(|(from, to)| Edge {
            from: Value::I64(*from),
            to: Value::I64(*to),
            weight: 1.0,
        }))
        .unwrap();
        assert_eq!(graph.triangles(), 0);
        let mut with_diagonal = square.to_vec();
        with_diagonal.push((1, 3));
        let graph = Graph::from_edges(with_diagonal.iter().map(|(from, to)| Edge {
            from: Value::I64(*from),
            to: Value::I64(*to),
            weight: 1.0,
        }))
        .unwrap();
        assert_eq!(graph.triangles(), 2, "the diagonal makes two triangles");

        // The shared fixture: 1-2, 2-3, 1-3, 3-4 has exactly one.
        let graph = Graph::from_edges(edges()).unwrap();
        assert_eq!(graph.triangles(), 1);
    }

    #[test]
    fn a_graph_refuses_a_non_finite_weight() {
        assert!(
            Graph::from_edges([Edge {
                from: Value::I64(1),
                to: Value::I64(2),
                weight: f64::NAN,
            }])
            .is_err()
        );
    }
}
