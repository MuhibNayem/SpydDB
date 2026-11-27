//! Plans: what a query does, step by step, after analysis.
//!
//! A plan is a tree whose leaves read collections and whose inner nodes
//! filter, compute, order, and limit the rows that flow up to the root. The
//! optimizer rewrites it before it runs: conditions move down onto the
//! collection that they read, a scan chooses the primary key or an index
//! when a condition names a range of it, an order that the scan already
//! delivers is not sorted again, and a sort under a limit keeps only the rows
//! that the limit lets through.
//!
//! A scan always keeps its whole condition and checks every row against it,
//! even when an index narrowed what it reads. The range that an index scan
//! reads therefore only has to hold every matching row, never exactly the
//! matching rows, and using an index can never change the answer.

use std::fmt::{self, Write as _};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};

use spyd_core::types::datum::Value;

pub use crate::ast::{JoinKind, SetOperator};
use crate::catalog::{CollectionSchema, IndexSchema, RuleAction};
use crate::collation::Collation;
use crate::expr::{CompareOp, Expr, Function};
use crate::types::Type;
use crate::vector_index::VectorMetric;

/// A column of the rows that a plan produces.
#[derive(Debug, Clone, PartialEq)]
pub struct Column {
    pub name: String,
    /// The collection or alias that the column belongs to, if any.
    pub qualifier: Option<String>,
    pub ty: Type,
    /// Whether the column came from an encrypted field, directly or through
    /// an expression. Such a column has equality access only.
    pub encrypted: bool,
    /// How the text values of the column compare. A column of a field carries
    /// the collation of the field; a computed column is `binary`. The
    /// operators that compare whole rows, such as `distinct` and the set
    /// operations, read it to build the key of a row.
    pub collation: Collation,
}

/// A key of a sort.
#[derive(Debug, Clone)]
pub struct SortKey {
    pub expr: Expr,
    pub descending: bool,
    /// Whether nulls come first. By default they sort as the smallest value:
    /// first when ascending, last when descending.
    pub nulls_first: bool,
    /// How the text values of the key compare: the collation of the column
    /// that the key reads, or `binary` for a computed key.
    pub collation: Collation,
}

impl SortKey {
    /// The order of two computed keys of this sort.
    pub fn compare(&self, a: &Value, b: &Value) -> std::cmp::Ordering {
        crate::types::sort_order_with(self.collation, a, b)
    }
}

/// Mode of a single-field full-text index probe.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FullTextKind {
    /// Rich query (`match(field, query)`).
    Match,
    /// Minimum-should-match query (`should_match(field, query, min)`).
    ShouldMatch,
    /// Phrase / proximity query (`phrase_match(field, phrase [, slop])`).
    PhraseMatch,
    /// Typo-tolerant fuzzy query (`fuzzy_match(field, query [, max_dist])`).
    FuzzyMatch,
    /// Elasticsearch-style partial query (`partial_match(field, query)`).
    PartialMatch,
}

/// One boosted field inside [`Access::MultiFullText`].
#[derive(Debug, Clone)]
pub struct MultiFullTextField {
    pub position: usize,
    pub field_id: u16,
    pub boost: Expr,
    pub index: IndexSchema,
    pub field_ordinal: Option<u8>,
}

/// The rows of a collection that a scan reads.
#[derive(Debug, Clone)]
pub enum Access {
    /// Every row.
    Full,
    /// The rows whose primary key falls in a range.
    Primary(KeyRange),
    /// The rows that the entries of an index in a range point to.
    Index { index: IndexSchema, range: KeyRange },
    /// The rows that satisfy `query` in a field of a full-text index. `rank`
    /// names the order in which the scan delivers them when a sort asks for
    /// the score; `Some(true)` is descending.
    FullText {
        index: IndexSchema,
        field_ordinal: Option<u8>,
        query: Expr,
        extra: Option<Expr>,
        kind: FullTextKind,
        rank: Option<bool>,
    },
    /// Multi-field weighted full-text probe (`multi_match` / `multi_score`).
    MultiFullText {
        fields: Vec<MultiFullTextField>,
        query: Expr,
        rank: Option<bool>,
    },
    /// The `k` rows of the collection that are nearest to `query` in the
    /// vector field at `field`, in ascending distance, with ties broken by
    /// the primary key. `index` is the vector index to read, or `None` when
    /// the rows must be scanned: the collection has no vector index, or a row
    /// policy or a mask forbids reading one before the session has seen the
    /// row. The scan delivers the rows in this order and never sorts them
    /// again.
    Vector {
        index: Option<IndexSchema>,
        field: usize,
        query: Expr,
        k: Expr,
        metric: VectorMetric,
    },
    /// The rows that a geo index answers for, found through the field at
    /// `field`. `index` is the geo index to read, or `None` for the scan of
    /// the whole collection that a nearest-neighbor query needs when the
    /// collection holds no geo index or a row policy or a mask forbids
    /// reading one before the session has seen the row. A box and a circle
    /// keep the condition of the scan, which checks every row that they name;
    /// `geo_near` is an order of the whole collection, so it is the condition
    /// itself and the scan delivers its rows in the order of the distances.
    Geo {
        index: Option<IndexSchema>,
        field: usize,
        query: GeoQuery,
    },
    /// The first rows of an index, in the order that the index stores them.
    ///
    /// This is an index scan that is allowed to stop: a `sort` over the index
    /// fields, under a `take`, reads the index in its own order and stops
    /// after the rows the limit asks for. `wanted` is the number of rows to
    /// read, counted with the filter of the scan.
    Ordered {
        index: IndexSchema,
        range: KeyRange,
        wanted: Expr,
    },
    /// The rows that every one of the accesses names, intersected by primary
    /// key in one scan.
    Intersect { accesses: Vec<Access> },
}

/// The geo condition that a scan reads through an index.
#[derive(Debug, Clone)]
pub enum GeoQuery {
    /// The points inside a polygon: `geo_contains(field, lat, lng)`.
    Contains { lat: Expr, lng: Expr },
    /// The points inside a box: `geo_within(field, lat_min, lng_min, lat_max,
    /// lng_max)`.
    Within {
        lat_min: Expr,
        lng_min: Expr,
        lat_max: Expr,
        lng_max: Expr,
    },
    /// The points within a distance, in metres, of a centre.
    Radius { lat: Expr, lng: Expr, metres: Expr },
    /// The `k` points nearest to a centre, in ascending distance with ties
    /// broken by the primary key.
    Near { lat: Expr, lng: Expr, k: Expr },
}

/// A range of a key: equal values for its first fields, then optionally a
/// range of the next one. Its values are expressions, computed when the scan
/// opens, so that a parameter takes the value bound to it at that time.
#[derive(Debug, Clone, Default)]
pub struct KeyRange {
    pub equal: Vec<Expr>,
    /// A literal prefix of the next text field, from a `like` that starts
    /// with characters rather than a wildcard.
    pub prefix: Option<String>,
    pub low: Option<(Expr, bool)>,
    pub high: Option<(Expr, bool)>,
}

impl KeyRange {
    /// How selective the range is, for choosing between ranges: the number
    /// of fields it fixes, then whether it bounds the next one.
    pub fn score(&self) -> (usize, usize) {
        (
            self.equal.len() + usize::from(self.prefix.is_some()),
            usize::from(self.low.is_some()) + usize::from(self.high.is_some()),
        )
    }
}

/// A scan of a collection.
#[derive(Debug, Clone)]
pub struct Scan {
    pub collection: Arc<CollectionSchema>,
    /// The fields that the rows of the scan hold, in the order of the
    /// collection: every live field.
    pub columns: Vec<Column>,
    pub field_ids: Vec<u16>,
    pub access: Access,
    /// The condition that every row of the scan has to satisfy.
    pub filter: Option<Expr>,
    /// The row-level security predicate. It is evaluated before `filter`, so
    /// a user condition never observes a row that the session may not see.
    pub security_filter: Option<Expr>,
    /// Field masks, by column position, evaluated after the security filter
    /// and before the user predicate.
    pub masks: Vec<(usize, Expr)>,
    /// Whether the scan reads a collection with read-time downsampling, whose
    /// rules roll an old row up into a bucket. Such a scan delivers the
    /// rollups, so it keeps the row path and keeps its order.
    pub downsample: bool,
    /// The rule-policy decisions that the scan records: the `audit` rules that
    /// apply to the collection, and the rules of a policy that asked for its
    /// decisions to be logged. A rule here never changes which rows the scan
    /// returns; it counts the rows that its condition matched. The scan
    /// evaluates it on the row as it was read, before a mask replaces a value
    /// and before the user predicate sees it, so the count belongs to the
    /// policy rather than to the query that a session happened to write.
    pub audit_rules: Vec<AuditRule>,
    /// Which columns a row needs at all; the others stay null and are never
    /// decoded.
    pub needed: Vec<bool>,
    /// The index that the statement requires the scan to use, if any.
    pub hint_index: Option<String>,
    /// The materialized view whose stored rows this scan reads, if it reads
    /// one. The rows are laid out as the rows of a collection, so the scan
    /// reads them exactly as it reads a collection; the marker says that the
    /// rows belong to a build of a view rather than to a collection of the
    /// catalog, which the plan's description shows.
    pub materialized: Option<MaterializedScan>,
}

impl Scan {
    /// Whether the scan reads every row and decides it, rather than narrowing
    /// the rows with an index or a column block statistic.
    ///
    /// A row policy hides or masks a value, so a scan that carries one reads
    /// the row before it decides: the probes of an index would reveal whether
    /// a row that the session may not see exists. A rule decision is counted
    /// for every row the scan reads, so it needs the same full read: an
    /// access path that skips rows would undercount the decision.
    pub fn reads_every_row(&self) -> bool {
        self.security_filter.is_some() || !self.masks.is_empty() || !self.audit_rules.is_empty()
    }
}

/// A rule-policy decision that a scan of the plan records.
#[derive(Debug, Clone)]
pub struct AuditRule {
    /// The policy, the collection, the action, and the rows matched so far.
    pub decision: PolicyDecision,
    /// The condition of the rule, evaluated with `session` and `row` bound:
    /// the same expression that the security filter evaluates for a `deny`
    /// rule.
    pub condition: Expr,
    /// The `log:` condition of the policy, if it has one. The scan evaluates
    /// it once; when it does not hold, the scan records nothing.
    pub log: Option<Expr>,
}

/// One policy decision that a statement records, and the rows it has matched.
#[derive(Debug, Clone)]
pub struct PolicyDecision {
    /// The policy that declared the rule.
    pub policy: String,
    /// The collection whose rows the rule decided about, as it is written.
    pub collection: String,
    /// What the rule does with a row whose condition holds.
    pub action: RuleAction,
    /// The rows that the condition has matched, counted while the statement
    /// runs. The counter is shared by every clone of the plan, so the database
    /// reads it once the statement is done and writes one record for it.
    pub matched: Arc<AtomicU64>,
}

impl PolicyDecision {
    /// A decision by `policy` about the rows of `collection`, with a counter
    /// that starts at zero.
    pub fn new(policy: &str, collection: &str, action: RuleAction) -> PolicyDecision {
        PolicyDecision {
            policy: policy.to_owned(),
            collection: collection.to_owned(),
            action,
            matched: Arc::new(AtomicU64::new(0)),
        }
    }

    /// The rows that the decision has matched since the counter was last
    /// taken, and reset the counter.
    ///
    /// A prepared statement runs its plan again, so the count of one run is
    /// taken out of the counter rather than added to the last one.
    pub fn take_matched(&self) -> u64 {
        self.matched.swap(0, AtomicOrdering::Relaxed)
    }
}

/// The materialized view that a scan reads the stored rows of.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MaterializedScan {
    /// The view as it is written: `schema.view`, or `view` when it lives in
    /// the default schema.
    pub view: String,
    /// The identifier of the stored rows.
    pub storage: u32,
    /// The number of the build that the rows belong to, counted from one.
    pub generation: u64,
}

/// An aggregate function.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggregateFunction {
    /// The number of rows, or of the values that are not null.
    Count,
    Sum,
    Avg,
    Min,
    Max,
}

/// What a grouping computes for every group.
///
/// The exact functions have their own type because a window computes them over
/// a frame as well; a grouping adds the approximate functions, whose answers
/// are estimates with a documented and bounded error instead of an exact pass
/// over every value.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum AggregateKind {
    /// An exact aggregate function.
    Exact(AggregateFunction),
    /// The approximate number of distinct values that are not null.
    ApproxCountDistinct,
    /// The approximate value at a fraction of the group, where the fraction is
    /// in `0.0..=1.0`.
    ApproxPercentile { fraction: f64 },
    /// Fit a model to the rows of the group and answer its JSON form.
    ///
    /// `neighbours` names the training target: `Some(k)` fits a
    /// nearest-neighbours model that reads `k` rows, and `None` keeps the
    /// default, which is a regression for a numeric output and a classification
    /// for a boolean one.
    MlTrain { neighbours: Option<usize> },
    /// User-defined aggregate registered via `CREATE AGGREGATE`.
    UserDefined,
}

impl AggregateKind {
    /// How the function is written in a statement, for a message.
    pub fn name(self) -> &'static str {
        match self {
            AggregateKind::Exact(AggregateFunction::Count) => "count",
            AggregateKind::Exact(AggregateFunction::Sum) => "sum",
            AggregateKind::Exact(AggregateFunction::Avg) => "avg",
            AggregateKind::Exact(AggregateFunction::Min) => "min",
            AggregateKind::Exact(AggregateFunction::Max) => "max",
            AggregateKind::ApproxCountDistinct => "approx_count_distinct",
            AggregateKind::ApproxPercentile { .. } => "approx_percentile",
            AggregateKind::MlTrain { .. } => "ml_train",
            AggregateKind::UserDefined => "user_aggregate",
        }
    }

    /// The exact function, when this is one.
    pub fn exact(self) -> Option<AggregateFunction> {
        match self {
            AggregateKind::Exact(function) => Some(function),
            _ => None,
        }
    }
}

/// One aggregate that a grouping computes for every group.
#[derive(Debug, Clone)]
pub struct Aggregate {
    pub kind: AggregateKind,
    /// The value that it aggregates; `None` for `count()`, which counts rows.
    pub argument: Option<Expr>,
    /// Whether every value counts once.
    pub distinct: bool,
    /// The type of the result, which decides how sums are added: exactly in
    /// integers or decimals, or as floats.
    pub output: spyd_core::types::datum::DataType,
    /// Compiled expressions for `AggregateKind::UserDefined`.
    pub user_defined: Option<std::sync::Arc<crate::udf_exec::CompiledUserAggregate>>,
}

/// What a window function computes for a row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WindowKind {
    RowNumber,
    Rank,
    DenseRank,
    /// The value of a row before this one, or after it.
    Lag,
    Lead,
    FirstValue,
    LastValue,
    Aggregate(AggregateFunction),
}

/// Where a frame of a window starts or ends, relative to the row.
///
/// The distance of a bounded edge is an expression so that a parameter can
/// set it. It is evaluated once for the statement, against no row.
#[derive(Debug, Clone)]
pub enum FrameEdge {
    UnboundedPreceding,
    Preceding(Expr),
    CurrentRow,
    Following(Expr),
    UnboundedFollowing,
}

/// The rows of its partition that a window function sees for a row.
#[derive(Debug, Clone)]
pub struct Frame {
    /// Whether the edges count rows, or move through the order value and
    /// include the peers of the row: the rows that the order of the window
    /// cannot tell from it.
    pub rows: bool,
    pub start: FrameEdge,
    pub end: FrameEdge,
}

/// A window function.
#[derive(Debug, Clone)]
pub struct WindowFunction {
    pub kind: WindowKind,
    /// The value it reads, and for lag and lead the distance and the value
    /// for a row that is not there.
    pub arguments: Vec<Expr>,
    pub partition: Vec<Expr>,
    pub order: Vec<SortKey>,
    pub frame: Frame,
    /// For an aggregate, how it adds.
    pub output: spyd_core::types::datum::DataType,
}

/// The most grouping sets that one grouping may produce.
///
/// A grouping holds the aggregates of every set that it produces, so the sets
/// multiply the memory that the grouping needs: `cube` of `n` keys produces
/// `2^n` sets, and two `rollup` items multiply. The bound turns an accidental
/// explosion into an error that names the grouping, before it runs. It is
/// high enough for the shapes that an analytical query writes by hand, and
/// low enough that a query cannot ask for a grouping whose sets alone exhaust
/// the memory of the statement.
pub const MAX_GROUPING_SETS: usize = 64;

/// Which keys a grouping groups by.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GroupingSets {
    /// Every key at once: one row per distinct combination of all of the
    /// keys, or one row for the whole input when there are none.
    All,
    /// One grouping after another, each by the keys at the given positions of
    /// the grouping. A key that a set leaves out reads null in the rows of
    /// that set. A set that holds no key produces one row for the whole input
    /// even when it is empty, and a set that repeats produces its rows again.
    Sets(Vec<Vec<usize>>),
}

impl GroupingSets {
    /// How many groupings the grouping produces.
    pub fn len(&self) -> usize {
        match self {
            GroupingSets::All => 1,
            GroupingSets::Sets(sets) => sets.len(),
        }
    }

    /// Whether a grouping produces no row at all.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// One base relation locked by a `Plan::LockRows` node.
#[derive(Debug, Clone)]
pub struct RowLockTarget {
    pub collection: Arc<CollectionSchema>,
    pub key_fields: Vec<usize>,
    pub mode: crate::LockMode,
    pub policy: crate::LockPolicy,
}

/// A query plan.
#[derive(Debug, Clone)]
pub enum Plan {
    Scan(Box<Scan>),
    /// Rows known in advance, such as statistics.
    Values {
        columns: Vec<Column>,
        rows: Vec<Vec<Value>>,
    },
    /// A table whose rows are read from outside the database.
    ///
    /// The declaration is resolved at plan time — the location, the columns and
    /// the connector kind — and the rows are read when the operator opens, so a
    /// file that changed or a topic that advanced is seen without a refresh.
    External {
        /// The columns, as the declaration gave them.
        columns: Vec<Column>,
        /// The declaration to read.
        table: Box<crate::catalog::ExternalTableSchema>,
    },
    /// A table-valued function source evaluated dynamically with runtime arguments.
    TableFunction {
        name: String,
        columns: Vec<Column>,
        arguments: Vec<Expr>,
        body: std::sync::Arc<crate::udf_exec::TableFunctionBody>,
    },
    LockRows {
        input: Box<Plan>,
        targets: Vec<RowLockTarget>,
    },
    Filter {
        input: Box<Plan>,
        condition: Expr,
    },
    Project {
        input: Box<Plan>,
        expressions: Vec<Expr>,
        columns: Vec<Column>,
    },
    Sort {
        input: Box<Plan>,
        keys: Vec<SortKey>,
        /// Only this many rows of the order are wanted, so the sort keeps no
        /// more than that.
        limit: Option<Expr>,
    },
    Limit {
        input: Box<Plan>,
        skip: Option<Expr>,
        take: Option<Expr>,
    },
    Distinct {
        input: Box<Plan>,
    },
    /// The number of input rows, as one row with one column.
    Count {
        input: Box<Plan>,
        column: Column,
    },
    /// One row for every group of input rows that share their keys, with
    /// the keys and then the aggregates. Without keys, one row for the whole
    /// input, even when it is empty.
    ///
    /// `sets` decides which of the keys each group is grouped by. A grouping
    /// of one set that holds every key is the ordinary grouping above, which
    /// is what [`GroupingSets::All`] records.
    Aggregate {
        input: Box<Plan>,
        group: Vec<Expr>,
        sets: GroupingSets,
        aggregates: Vec<Aggregate>,
        columns: Vec<Column>,
    },
    /// Every input row, with the value of every window function for it.
    Window {
        input: Box<Plan>,
        functions: Vec<WindowFunction>,
        columns: Vec<Column>,
    },
    /// The nodes a walk reaches, one row per node.
    ///
    /// The walk starts from `start` (when present) or from the nodes that `input`
    /// names in `from`, following edges in `direction` up to `hops` times. When
    /// `graph_index` is attached, execution uses [`crate::graph_index::PersistentGraphReader`]
    /// directly without scanning the edge table.
    Walk {
        input: Box<Plan>,
        edges: Box<Plan>,
        from: usize,
        to: usize,
        weight: Option<usize>,
        direction: crate::ml::GraphDirection,
        start: Option<Expr>,
        hops: Expr,
        graph_index: Option<(Arc<CollectionSchema>, IndexSchema)>,
        columns: Vec<Column>,
    },
    /// Graph algorithms over an edge relation (`shortest_path`, `graph_degree`,
    /// `pagerank`, `components`, `strongly_connected_components`, `graph_communities`,
    /// `graph_betweenness`, `graph_closeness`, `graph_triangles`).
    GraphAlgo {
        input: Box<Plan>,
        edges: Box<Plan>,
        from: usize,
        to: usize,
        algo: BoundGraphAlgo,
        graph_index: Option<(Arc<CollectionSchema>, IndexSchema)>,
        columns: Vec<Column>,
    },
    /// One row for every element of an array, with the element appended.
    Unnest {
        input: Box<Plan>,
        expression: Expr,
        column: Column,
        columns: Vec<Column>,
    },
    /// The rows of two inputs, matched by a condition over a row of the left
    /// followed by a row of the right.
    Join {
        left: Box<Plan>,
        right: Box<Plan>,
        kind: JoinKind,
        condition: Option<Expr>,
        /// Pairs of a value of the left row and one of the right row that
        /// the condition requires to be equal, by which rows are matched
        /// through a hash table, with the collation that the equality
        /// compares under. The right one reads the right row alone.
        equal: Vec<(Expr, Expr, Collation)>,
        columns: Vec<Column>,
    },
    /// The rows of both inputs, or those that both hold, or those of the
    /// left that the right does not hold.
    SetOperation {
        left: Box<Plan>,
        right: Box<Plan>,
        operator: SetOperator,
    },
    /// The rows that the previous iteration of the recursive definition
    /// `recursive` produced. The analyzer writes it into the recursive term;
    /// the executor replaces it with those rows before it opens the term, so
    /// a plan that reaches the executor with a work table still in it is a
    /// bug rather than a query.
    WorkingTable {
        recursive: u32,
        columns: Vec<Column>,
    },
    /// The fixed point of a recursive common table expression.
    ///
    /// `base` produces the rows the recursion starts from, and `step` is run
    /// again for every round of rows, reading them through its
    /// [`Plan::WorkingTable`]. `distinct` reports whether the definition was
    /// written with `union`, which drops a row that an earlier round already
    /// produced, rather than with `union all`.
    Recursive {
        /// The name of the definition, for diagnostics.
        name: String,
        /// The work table that `step` reads.
        working: u32,
        base: Box<Plan>,
        step: Box<Plan>,
        distinct: bool,
        columns: Vec<Column>,
    },
}

/// Analyzed specification for a [`Plan::GraphAlgo`] node.
#[derive(Debug, Clone)]
pub enum BoundGraphAlgo {
    ShortestPath {
        direction: crate::ml::GraphDirection,
        start: Option<Expr>,
        target: Expr,
        max_hops: Option<Expr>,
        weight: Option<usize>,
    },
    Degree {
        node: Option<Expr>,
    },
    PageRank {
        damping: Option<Expr>,
        tolerance: Option<Expr>,
        iterations: Option<Expr>,
    },
    Components,
    StronglyConnectedComponents,
    Communities {
        iterations: Option<Expr>,
    },
    Betweenness {
        normalized: Option<Expr>,
    },
    Closeness,
    Triangles,
}

impl BoundGraphAlgo {
    pub(crate) fn label(&self) -> &'static str {
        match self {
            BoundGraphAlgo::ShortestPath { .. } => "shortest_path",
            BoundGraphAlgo::Degree { .. } => "graph_degree",
            BoundGraphAlgo::PageRank { .. } => "pagerank",
            BoundGraphAlgo::Components => "components",
            BoundGraphAlgo::StronglyConnectedComponents => "strongly_connected_components",
            BoundGraphAlgo::Communities { .. } => "graph_communities",
            BoundGraphAlgo::Betweenness { .. } => "graph_betweenness",
            BoundGraphAlgo::Closeness => "graph_closeness",
            BoundGraphAlgo::Triangles => "graph_triangles",
        }
    }

    pub(crate) fn weight_column(&self) -> Option<usize> {
        match self {
            BoundGraphAlgo::ShortestPath { weight, .. } => *weight,
            _ => None,
        }
    }

    pub(crate) fn visit_exprs(&self, visit: &mut impl FnMut(&Expr)) {
        match self {
            BoundGraphAlgo::ShortestPath {
                start,
                target,
                max_hops,
                ..
            } => {
                if let Some(e) = start {
                    visit(e);
                }
                visit(target);
                if let Some(e) = max_hops {
                    visit(e);
                }
            }
            BoundGraphAlgo::Degree { node } => {
                if let Some(e) = node {
                    visit(e);
                }
            }
            BoundGraphAlgo::PageRank {
                damping,
                tolerance,
                iterations,
            } => {
                if let Some(e) = damping {
                    visit(e);
                }
                if let Some(e) = tolerance {
                    visit(e);
                }
                if let Some(e) = iterations {
                    visit(e);
                }
            }
            BoundGraphAlgo::Communities { iterations } => {
                if let Some(e) = iterations {
                    visit(e);
                }
            }
            BoundGraphAlgo::Betweenness { normalized } => {
                if let Some(e) = normalized {
                    visit(e);
                }
            }
            BoundGraphAlgo::Components
            | BoundGraphAlgo::StronglyConnectedComponents
            | BoundGraphAlgo::Closeness
            | BoundGraphAlgo::Triangles => {}
        }
    }

    pub(crate) fn visit_exprs_mut(&mut self, visit: &mut impl FnMut(&mut Expr)) {
        match self {
            BoundGraphAlgo::ShortestPath {
                start,
                target,
                max_hops,
                ..
            } => {
                if let Some(e) = start {
                    visit(e);
                }
                visit(target);
                if let Some(e) = max_hops {
                    visit(e);
                }
            }
            BoundGraphAlgo::Degree { node } => {
                if let Some(e) = node {
                    visit(e);
                }
            }
            BoundGraphAlgo::PageRank {
                damping,
                tolerance,
                iterations,
            } => {
                if let Some(e) = damping {
                    visit(e);
                }
                if let Some(e) = tolerance {
                    visit(e);
                }
                if let Some(e) = iterations {
                    visit(e);
                }
            }
            BoundGraphAlgo::Communities { iterations } => {
                if let Some(e) = iterations {
                    visit(e);
                }
            }
            BoundGraphAlgo::Betweenness { normalized } => {
                if let Some(e) = normalized {
                    visit(e);
                }
            }
            BoundGraphAlgo::Components
            | BoundGraphAlgo::StronglyConnectedComponents
            | BoundGraphAlgo::Closeness
            | BoundGraphAlgo::Triangles => {}
        }
    }
}

impl Plan {
    /// The columns of the rows that the plan produces.
    pub fn columns(&self) -> &[Column] {
        match self {
            Plan::Scan(scan) => &scan.columns,
            Plan::Values { columns, .. }
            | Plan::External { columns, .. }
            | Plan::TableFunction { columns, .. }
            | Plan::Project { columns, .. }
            | Plan::Aggregate { columns, .. }
            | Plan::Join { columns, .. }
            | Plan::Window { columns, .. }
            | Plan::Unnest { columns, .. }
            | Plan::Walk { columns, .. }
            | Plan::GraphAlgo { columns, .. }
            | Plan::WorkingTable { columns, .. }
            | Plan::Recursive { columns, .. } => columns,
            Plan::SetOperation { left, .. } => left.columns(),
            Plan::LockRows { input, .. }
            | Plan::Filter { input, .. }
            | Plan::Sort { input, .. }
            | Plan::Limit { input, .. }
            | Plan::Distinct { input } => input.columns(),
            Plan::Count { column, .. } => std::slice::from_ref(column),
        }
    }

    /// Whether any scan of the plan reads a collection with downsampling.
    ///
    /// A downsampled collection turns an old row into a rollup, so the rows a
    /// scan delivers are not the rows that were stored: a plan that rewrites an
    /// answer from the stored bytes must keep the row path for such a
    /// collection.
    pub fn reads_downsampled_collection(&self) -> bool {
        let mut found = false;
        self.visit_scans(&mut |scan| {
            if scan.downsample {
                found = true;
            }
        });
        found
    }

    /// Whether the plan reads a table outside the database.
    ///
    /// Such a plan must not be answered from a result cache: the rows it reads
    /// are not versioned by this database, so a file that changed or a topic
    /// that advanced would be answered with the rows of an earlier statement.
    pub fn reads_external(&self) -> bool {
        let mut found = false;
        self.visit_external(&mut || found = true);
        found
    }

    /// Call `visit` for every external table the plan reads.
    fn visit_external(&self, visit: &mut impl FnMut()) {
        match self {
            Plan::External { .. } | Plan::TableFunction { .. } => visit(),
            Plan::Scan(_) | Plan::Values { .. } | Plan::WorkingTable { .. } => {}
            Plan::LockRows { input, .. }
            | Plan::Filter { input, .. }
            | Plan::Project { input, .. }
            | Plan::Sort { input, .. }
            | Plan::Limit { input, .. }
            | Plan::Distinct { input }
            | Plan::Count { input, .. }
            | Plan::Aggregate { input, .. }
            | Plan::Window { input, .. }
            | Plan::Unnest { input, .. } => input.visit_external(visit),
            Plan::Walk { input, edges, .. } | Plan::GraphAlgo { input, edges, .. } => {
                input.visit_external(visit);
                edges.visit_external(visit);
            }
            _ => {}
        }
    }

    /// How many work tables of the recursive definition `recursive` the plan
    /// reads. The analyzer counts them to refuse a recursive term that reads
    /// its own rows more than once, or not at all.
    pub fn work_tables(&self, recursive: u32) -> usize {
        match self {
            Plan::WorkingTable { recursive: id, .. } => usize::from(*id == recursive),
            Plan::Scan(_)
            | Plan::Values { .. }
            | Plan::External { .. }
            | Plan::TableFunction { .. } => 0,
            Plan::LockRows { input, .. }
            | Plan::Filter { input, .. }
            | Plan::Project { input, .. }
            | Plan::Sort { input, .. }
            | Plan::Limit { input, .. }
            | Plan::Distinct { input }
            | Plan::Count { input, .. }
            | Plan::Aggregate { input, .. }
            | Plan::Window { input, .. }
            | Plan::Unnest { input, .. } => input.work_tables(recursive),
            Plan::Walk { input, edges, .. } | Plan::GraphAlgo { input, edges, .. } => {
                input.work_tables(recursive) + edges.work_tables(recursive)
            }
            Plan::Join { left, right, .. } | Plan::SetOperation { left, right, .. } => {
                left.work_tables(recursive) + right.work_tables(recursive)
            }
            Plan::Recursive { base, step, .. } => {
                base.work_tables(recursive) + step.work_tables(recursive)
            }
        }
    }

    /// Call `visit` on every scan of the plan, in the order the plan runs
    /// them.
    pub fn visit_scans(&self, visit: &mut impl FnMut(&Scan)) {
        match self {
            Plan::Scan(scan) => visit(scan),
            Plan::Values { .. }
            | Plan::WorkingTable { .. }
            | Plan::External { .. }
            | Plan::TableFunction { .. } => {}
            Plan::LockRows { input, .. }
            | Plan::Filter { input, .. }
            | Plan::Project { input, .. }
            | Plan::Sort { input, .. }
            | Plan::Limit { input, .. }
            | Plan::Distinct { input }
            | Plan::Count { input, .. }
            | Plan::Aggregate { input, .. }
            | Plan::Window { input, .. }
            | Plan::Unnest { input, .. } => input.visit_scans(visit),
            Plan::Walk { input, edges, .. } | Plan::GraphAlgo { input, edges, .. } => {
                input.visit_scans(visit);
                edges.visit_scans(visit);
            }
            Plan::Join { left, right, .. } | Plan::SetOperation { left, right, .. } => {
                left.visit_scans(visit);
                right.visit_scans(visit);
            }
            Plan::Recursive { base, step, .. } => {
                base.visit_scans(visit);
                step.visit_scans(visit);
            }
        }
    }

    /// The policy decisions that running the plan records: one for every
    /// audit rule of every scan.
    ///
    /// The decisions share their counters with the plan, so the caller reads
    /// the matched rows after the statement has run.
    pub fn policy_decisions(&self) -> Vec<PolicyDecision> {
        let mut decisions = Vec::new();
        self.visit_scans(&mut |scan| {
            for rule in &scan.audit_rules {
                decisions.push(rule.decision.clone());
            }
        });
        decisions
    }

    /// Whether running the plan records a policy decision.
    pub fn records_policy_decisions(&self) -> bool {
        let mut found = false;
        self.visit_scans(&mut |scan| {
            found |= !scan.audit_rules.is_empty();
        });
        found
    }

    /// Rewrite the plan into the one that runs.
    pub fn optimize(self) -> Plan {
        self.optimize_with(None)
    }

    /// Rewrite the plan into the one that runs, choosing an access path with
    /// the statistics of the collections it reads.
    ///
    /// `statistics` is [`crate::cost::Statistics`], gathered once for the
    /// statement by [`crate::cost::gather_for_plan`]. `None` keeps the
    /// shape-based choice, which is what a plan optimized in isolation gets.
    pub fn optimize_with(self, statistics: Option<&crate::cost::Statistics>) -> Plan {
        let plan = decorrelate(self);
        let plan = push_filters(plan);
        let mut plan = choose_access(plan, statistics);
        plan = attach_graph_indexes(plan);
        plan = rank_fulltext_sorts(plan);
        plan = drop_delivered_sorts(plan);
        plan = limit_sorts(plan);
        plan = ordered_index_scan(plan);
        let width = plan.columns().len();
        mark_needed(&mut plan, (0..width).collect());
        plan
    }

    /// Turn off every rewrite that changes how rows are found, for checking
    /// that the rewrites never change an answer.
    pub fn optimize_without_access_paths(self) -> Plan {
        let mut plan = self;
        let width = plan.columns().len();
        mark_needed(&mut plan, (0..width).collect());
        plan
    }
}

/// Inspect whether `edges` is an unobstructed single-collection scan carrying
/// a ready `IndexKind::Graph` covering `(from, to[, weight])`. Returns `None`
/// whenever RLS, masks, audit rules, or user filters apply so execution safely
/// falls back to the row-filtered scan.
fn find_usable_graph_index(
    edges: &Plan,
    from: usize,
    to: usize,
    weight: Option<usize>,
) -> Option<(Arc<CollectionSchema>, IndexSchema)> {
    let Plan::Scan(scan) = edges else {
        return None;
    };
    if scan.filter.is_some() || scan.materialized.is_some() || scan.reads_every_row() {
        return None;
    }
    let from_fid = *scan.field_ids.get(from)?;
    let to_fid = *scan.field_ids.get(to)?;
    let weight_fid = match weight {
        Some(pos) => Some(*scan.field_ids.get(pos)?),
        None => None,
    };
    scan.collection
        .indexes
        .iter()
        .find(|index| {
            !index.building
                && index.kind.is_graph()
                && index.fields.len() >= 2
                && index.fields[0] == from_fid
                && index.fields[1] == to_fid
                && weight_fid.is_none_or(|wf| index.fields.get(2) == Some(&wf))
        })
        .cloned()
        .map(|index| (Arc::clone(&scan.collection), index))
}

fn attach_graph_indexes(plan: Plan) -> Plan {
    match plan {
        Plan::Walk {
            input,
            edges,
            from,
            to,
            weight,
            direction,
            start,
            hops,
            columns,
            ..
        } => {
            let input = Box::new(attach_graph_indexes(*input));
            let edges = Box::new(attach_graph_indexes(*edges));
            let graph_index = find_usable_graph_index(&edges, from, to, weight);
            Plan::Walk {
                input,
                edges,
                from,
                to,
                weight,
                direction,
                start,
                hops,
                graph_index,
                columns,
            }
        }
        Plan::GraphAlgo {
            input,
            edges,
            from,
            to,
            algo,
            columns,
            ..
        } => {
            let input = Box::new(attach_graph_indexes(*input));
            let edges = Box::new(attach_graph_indexes(*edges));
            let graph_index = find_usable_graph_index(&edges, from, to, algo.weight_column());
            Plan::GraphAlgo {
                input,
                edges,
                from,
                to,
                algo,
                graph_index,
                columns,
            }
        }
        other => map_inputs(other, attach_graph_indexes),
    }
}

// ------------------------------------------------------------- pushdown

/// Move every filter as far down as it can go without changing what it
/// keeps: into the scan under it, under a sort, and under a projection that
/// only renames or reorders the columns it reads. A filter never moves under
/// a limit, a distinct, or a count, which would change which rows it sees.
fn push_filters(plan: Plan) -> Plan {
    match plan {
        // A walk reads the whole edge relation, because a traversal from a node
        // may follow any edge and the graph cannot be known from part of it. A
        // filter written below a walk would leave it answering from an
        // incomplete graph, so the filter is lifted above the walk instead:
        // it then selects the nodes the walk answers for, which is what the
        // statement asked, and the relation it read is untouched.
        Plan::Walk {
            input,
            edges,
            from,
            to,
            weight,
            direction,
            start,
            hops,
            graph_index,
            columns,
        } => Plan::Walk {
            input: Box::new(push_filters(*input)),
            edges: Box::new(push_filters_outside(*edges)),
            from,
            to,
            weight,
            direction,
            start,
            hops,
            graph_index,
            columns,
        },
        Plan::GraphAlgo {
            input,
            edges,
            from,
            to,
            algo,
            graph_index,
            columns,
        } => Plan::GraphAlgo {
            input: Box::new(push_filters(*input)),
            edges: Box::new(push_filters_outside(*edges)),
            from,
            to,
            algo,
            graph_index,
            columns,
        },
        Plan::Filter { input, condition } => {
            let input = push_filters(*input);
            push_filter_into(input, condition)
        }
        other => map_inputs(other, push_filters),
    }
}

/// The plan below `plan` with its filters removed.
///
/// A walk follows the whole edge relation, so the plan it reads its edges from
/// is the one a statement wrote with the filters taken out: the rows a filter
/// keeps are the nodes the walk answers for, not the edges it may follow.
pub(crate) fn unfiltered(plan: &Plan) -> Plan {
    match plan {
        Plan::Filter { input, .. } => unfiltered(input),
        Plan::Project {
            input,
            expressions,
            columns,
        } => Plan::Project {
            input: Box::new(unfiltered(input)),
            expressions: expressions.clone(),
            columns: columns.clone(),
        },
        other => other.clone(),
    }
}

/// Rewrite a walk's input without moving a filter into it.
///
/// Everything else still optimises — a nested walk is rewritten, a join is
/// rewritten — but the filter of a plan that reaches the walk's scan is
/// dropped rather than pushed, because the walk needs every edge.
fn push_filters_outside(plan: Plan) -> Plan {
    match plan {
        Plan::Filter { input, .. } => {
            // The filter above a walk's input is redundant: the walk builds its
            // graph from the whole relation. Its condition is kept as a filter
            // over the walk's own answer, which the caller places.
            push_filters_outside(*input)
        }
        Plan::Walk {
            input,
            edges,
            from,
            to,
            weight,
            direction,
            start,
            hops,
            graph_index,
            columns,
        } => Plan::Walk {
            input: Box::new(push_filters_outside(*input)),
            edges: Box::new(push_filters_outside(*edges)),
            from,
            to,
            weight,
            direction,
            start,
            hops,
            graph_index,
            columns,
        },
        Plan::GraphAlgo {
            input,
            edges,
            from,
            to,
            algo,
            graph_index,
            columns,
        } => Plan::GraphAlgo {
            input: Box::new(push_filters_outside(*input)),
            edges: Box::new(push_filters_outside(*edges)),
            from,
            to,
            algo,
            graph_index,
            columns,
        },
        other => map_inputs(other, push_filters_outside),
    }
}

fn push_filter_into(input: Plan, condition: Expr) -> Plan {
    match input {
        Plan::Scan(mut scan) => {
            scan.filter = Some(match scan.filter.take() {
                Some(existing) => conjoin(existing, condition),
                None => condition,
            });
            Plan::Scan(scan)
        }
        Plan::Filter {
            input,
            condition: existing,
        } => push_filter_into(*input, conjoin(existing, condition)),
        Plan::Sort { input, keys, limit } if limit.is_none() => Plan::Sort {
            input: Box::new(push_filter_into(*input, condition)),
            keys,
            limit,
        },
        Plan::Project {
            input,
            expressions,
            columns,
        } if renames_only(&expressions, &condition) => {
            let mut pushed = condition;
            pushed.remap_columns(&|position| match &expressions[position] {
                Expr::Column { position, .. } => *position,
                _ => unreachable!("checked by renames_only"),
            });
            Plan::Project {
                input: Box::new(push_filter_into(*input, pushed)),
                expressions,
                columns,
            }
        }
        Plan::Join {
            left,
            right,
            kind,
            condition: on,
            equal,
            columns,
        } => {
            // A condition on one side moves into that side when the join
            // never fills the side with nulls: the left of an inner, a left,
            // a semi, or an anti join, and the right of an inner join.
            let width = left.columns().len();
            let (mut to_left, mut to_right, mut kept) = (Vec::new(), Vec::new(), Vec::new());
            for conjunct in split_conjuncts(condition) {
                let mut read = Vec::new();
                conjunct.columns(&mut read);
                let left_only = read.iter().all(|&position| position < width);
                let right_only = !read.is_empty() && read.iter().all(|&position| position >= width);
                if left_only
                    && matches!(
                        kind,
                        JoinKind::Inner | JoinKind::Left | JoinKind::Semi | JoinKind::Anti
                    )
                    && !read.is_empty()
                {
                    to_left.push(conjunct);
                } else if right_only && kind == JoinKind::Inner {
                    let mut shifted = conjunct;
                    shifted.remap_columns(&|position| position - width);
                    to_right.push(shifted);
                } else {
                    kept.push(conjunct);
                }
            }
            let left = match join_conjuncts(to_left) {
                Some(pushed) => push_filter_into(*left, pushed),
                None => *left,
            };
            let right = match join_conjuncts(to_right) {
                Some(pushed) => push_filter_into(*right, pushed),
                None => *right,
            };
            let join = Plan::Join {
                left: Box::new(left),
                right: Box::new(right),
                kind,
                condition: on,
                equal,
                columns,
            };
            match join_conjuncts(kept) {
                Some(rest) => Plan::Filter {
                    input: Box::new(join),
                    condition: rest,
                },
                None => join,
            }
        }
        other => Plan::Filter {
            input: Box::new(other),
            condition,
        },
    }
}

fn split_conjuncts(condition: Expr) -> Vec<Expr> {
    match condition {
        Expr::And(operands) => operands,
        other => vec![other],
    }
}

fn join_conjuncts(mut conjuncts: Vec<Expr>) -> Option<Expr> {
    match conjuncts.len() {
        0 => None,
        1 => conjuncts.pop(),
        _ => Some(Expr::And(conjuncts)),
    }
}

/// Whether every column that `condition` reads is a plain column of the
/// projection's input.
fn renames_only(expressions: &[Expr], condition: &Expr) -> bool {
    let mut read = Vec::new();
    condition.columns(&mut read);
    read.iter()
        .all(|&position| matches!(expressions.get(position), Some(Expr::Column { .. })))
}

fn conjoin(a: Expr, b: Expr) -> Expr {
    let mut operands = Vec::new();
    for expr in [a, b] {
        match expr {
            Expr::And(inner) => operands.extend(inner),
            other => operands.push(other),
        }
    }
    Expr::And(operands)
}

impl Plan {
    /// Drop masking from every scan. The write path reads rows to find the
    /// rows to change; a mask is a read projection and must never become a
    /// stored value.
    pub(crate) fn without_masks(self) -> Plan {
        match self {
            Plan::Scan(mut scan) => {
                scan.masks.clear();
                Plan::Scan(scan)
            }
            other => map_inputs(other, Plan::without_masks),
        }
    }

    /// Clear the downsampling flag of every scan.
    ///
    /// A scan with downsampling turns an old row into a rollup, so its rows are
    /// not the rows that were stored. A plan that rewrites an answer from the
    /// stored bytes asks for the stored rows, and this is how it says so.
    pub(crate) fn without_downsample(self) -> Plan {
        match self {
            Plan::Scan(mut scan) => {
                scan.downsample = false;
                Plan::Scan(scan)
            }
            other => map_inputs(other, Plan::without_downsample),
        }
    }
}

type Correlation = (Expr, Expr, Collation);
type ScalarAggregate = (Plan, Vec<Correlation>, (usize, Collation), bool);

struct Membership {
    right: Plan,
    equal: Vec<Correlation>,
    inner: Expr,
    collation: Collation,
    non_null: bool,
}

fn decorrelate(plan: Plan) -> Plan {
    match plan {
        Plan::Filter {
            input,
            condition:
                Expr::Exists {
                    plan: subquery,
                    id,
                    correlated: true,
                },
        } => {
            let input = decorrelate(*input);
            let original = subquery.clone();
            if let Some((right, equal)) = simple_correlation((*subquery).clone()) {
                let columns = input.columns().to_vec();
                Plan::Join {
                    left: Box::new(input),
                    right: Box::new(right),
                    kind: JoinKind::Semi,
                    condition: None,
                    equal,
                    columns,
                }
            } else if let Some((right, condition)) = correlated_condition(*subquery) {
                // An `exists` whose correlation is a condition rather than an
                // equality is still a semi join: the subquery's plan becomes
                // the right side, and its condition — with the outer row bound
                // as a column of the left — becomes the join's condition.
                let left_width = input.columns().len();
                let mut condition = condition;
                // A reference one level out is the row of the query that names
                // the subquery, which is the left row of this join.
                condition.visit_mut(&mut |expression| {
                    if let Expr::OuterColumn {
                        level: 1,
                        position,
                        collation,
                    } = expression
                        && *position < left_width
                    {
                        *expression = Expr::Column {
                            position: *position,
                            collation: *collation,
                        };
                    }
                });
                let mut columns = input.columns().to_vec();
                columns.extend(right.columns().iter().cloned());
                Plan::Join {
                    left: Box::new(input),
                    right: Box::new(right),
                    kind: JoinKind::Semi,
                    condition: Some(condition),
                    equal: Vec::new(),
                    columns,
                }
            } else {
                Plan::Filter {
                    input: Box::new(input),
                    condition: Expr::Exists {
                        plan: original,
                        id,
                        correlated: true,
                    },
                }
            }
        }
        Plan::Filter {
            input,
            condition:
                Expr::InSubquery {
                    operand,
                    set,
                    negated: false,
                    id,
                    correlated: true,
                    collation,
                },
        } => {
            let input = decorrelate(*input);
            let original = set.clone();
            if let Some(Membership {
                right,
                mut equal,
                inner,
                collation: correlation_collation,
                ..
            }) = simple_membership(*set)
            {
                equal.push((*operand, inner, correlation_collation));
                let columns = input.columns().to_vec();
                Plan::Join {
                    left: Box::new(input),
                    right: Box::new(right),
                    kind: JoinKind::Semi,
                    condition: None,
                    equal,
                    columns,
                }
            } else {
                Plan::Filter {
                    input: Box::new(input),
                    condition: Expr::InSubquery {
                        operand,
                        set: original,
                        negated: false,
                        id,
                        correlated: true,
                        collation,
                    },
                }
            }
        }
        Plan::Filter {
            input,
            condition:
                Expr::InSubquery {
                    operand,
                    set,
                    negated: true,
                    id,
                    correlated: true,
                    collation,
                },
        } => {
            let input = decorrelate(*input);
            let original = set.clone();
            if let Some(Membership {
                right,
                mut equal,
                inner,
                collation: correlation_collation,
                non_null: true,
            }) = simple_membership(*set)
            {
                equal.push((*operand.clone(), inner, correlation_collation));
                let columns = input.columns().to_vec();
                let join = Plan::Join {
                    left: Box::new(input),
                    right: Box::new(right),
                    kind: JoinKind::Anti,
                    condition: None,
                    equal,
                    columns,
                };
                Plan::Filter {
                    input: Box::new(join),
                    condition: Expr::IsNull {
                        operand,
                        negated: true,
                    },
                }
            } else {
                Plan::Filter {
                    input: Box::new(input),
                    condition: Expr::InSubquery {
                        operand,
                        set: original,
                        negated: true,
                        id,
                        correlated: true,
                        collation,
                    },
                }
            }
        }
        Plan::Filter {
            input,
            condition: Expr::Not(inner),
        } => {
            let input = decorrelate(*input);
            match *inner {
                Expr::Exists {
                    plan: subquery,
                    id,
                    correlated: true,
                } => {
                    let original = subquery.clone();
                    if let Some((right, equal)) = simple_correlation(*subquery) {
                        let columns = input.columns().to_vec();
                        Plan::Join {
                            left: Box::new(input),
                            right: Box::new(right),
                            kind: JoinKind::Anti,
                            condition: None,
                            equal,
                            columns,
                        }
                    } else {
                        Plan::Filter {
                            input: Box::new(input),
                            condition: Expr::Not(Box::new(Expr::Exists {
                                plan: original,
                                id,
                                correlated: true,
                            })),
                        }
                    }
                }
                other => Plan::Filter {
                    input: Box::new(input),
                    condition: Expr::Not(Box::new(other)),
                },
            }
        }
        Plan::Project {
            input,
            mut expressions,
            columns,
        } => {
            let mut input = decorrelate(*input);
            for expression in &mut expressions {
                replace_scalars(expression, &mut input);
            }
            Plan::Project {
                input: Box::new(input),
                expressions,
                columns,
            }
        }
        Plan::Filter {
            input,
            mut condition,
        } => {
            let mut input = decorrelate(*input);
            replace_scalars(&mut condition, &mut input);
            Plan::Filter {
                input: Box::new(input),
                condition,
            }
        }
        other => map_inputs(other, decorrelate),
    }
}

/// Whether an expression still holds a correlated scalar anywhere inside it.
fn expression_still_correlated(expression: &Expr) -> bool {
    let mut found = false;
    expression.visit(&mut |inner| {
        // The scalar is correlated itself, whatever its own plan holds: it
        // reads a row of the query that names it, so a join above it would
        // dissolve that row.
        if let Expr::Scalar {
            correlated: true, ..
        } = inner
        {
            found = true;
        }
    });
    found
}

/// Whether a plan still holds a correlated scalar anywhere inside it.
///
/// A correlated scalar names the row of the query that created it. One that the
/// rewriter could not turn into a join has to keep the frame it reads, so the
/// plan above it must not dissolve that frame.
fn plan_still_correlated(plan: &Plan) -> bool {
    match plan {
        Plan::Scan(_) | Plan::Values { .. } | Plan::WorkingTable { .. } | Plan::External { .. } => {
            false
        }
        Plan::TableFunction { arguments, .. } => arguments.iter().any(expression_still_correlated),
        Plan::Filter { input, condition } => {
            expression_still_correlated(condition) || plan_still_correlated(input)
        }
        Plan::Project {
            input, expressions, ..
        } => expressions.iter().any(expression_still_correlated) || plan_still_correlated(input),
        Plan::Sort { input, keys, .. } => {
            keys.iter()
                .any(|key| expression_still_correlated(&key.expr))
                || plan_still_correlated(input)
        }
        Plan::Limit { input, skip, take } => {
            skip.as_ref().is_some_and(expression_still_correlated)
                || take.as_ref().is_some_and(expression_still_correlated)
                || plan_still_correlated(input)
        }
        Plan::LockRows { input, .. }
        | Plan::Distinct { input }
        | Plan::Count { input, .. }
        | Plan::Window { input, .. }
        | Plan::Unnest { input, .. } => plan_still_correlated(input),
        Plan::Aggregate {
            input, aggregates, ..
        } => {
            aggregates.iter().any(|aggregate| {
                aggregate
                    .argument
                    .as_ref()
                    .is_some_and(expression_still_correlated)
            }) || plan_still_correlated(input)
        }
        Plan::Join {
            left,
            right,
            condition,
            ..
        } => {
            condition.as_ref().is_some_and(expression_still_correlated)
                || plan_still_correlated(left)
                || plan_still_correlated(right)
        }
        Plan::SetOperation { left, right, .. } => {
            plan_still_correlated(left) || plan_still_correlated(right)
        }
        Plan::Recursive { base, step, .. } => {
            plan_still_correlated(base) || plan_still_correlated(step)
        }
        Plan::Walk {
            input,
            edges,
            start,
            hops,
            ..
        } => {
            start.as_ref().is_some_and(expression_still_correlated)
                || expression_still_correlated(hops)
                || plan_still_correlated(input)
                || plan_still_correlated(edges)
        }
        Plan::GraphAlgo {
            input, edges, algo, ..
        } => {
            let mut corr = false;
            algo.visit_exprs(&mut |e| {
                if expression_still_correlated(e) {
                    corr = true;
                }
            });
            corr || plan_still_correlated(input) || plan_still_correlated(edges)
        }
    }
}

/// Move every outer reference two or more levels out one level closer.
///
/// A correlated scalar inside `plan` names the row of the query that named it.
/// When that query is rewritten into a join, its row is no longer a frame the
/// expression walks out to — it is the row the join is building — so a
/// reference that stepped over it now steps one less.
fn shift_outer_levels(plan: &mut Plan, from: usize) {
    let shift = |expression: &mut Expr| {
        expression.visit_mut(&mut |inner| {
            if let Expr::OuterColumn { level, .. } = inner
                && *level >= from
            {
                *level -= 1;
            }
            // A scalar holds a whole plan, and its expressions are walked
            // there rather than here, so the visit continues into it.
            if let Expr::Scalar { plan, .. } = inner {
                shift_outer_levels(plan, from);
            }
        });
    };
    match plan {
        Plan::Filter { input, condition } => {
            shift(condition);
            shift_outer_levels(input, from);
        }
        Plan::Project {
            input, expressions, ..
        } => {
            for expression in expressions {
                shift(expression);
            }
            shift_outer_levels(input, from);
        }
        Plan::Sort { input, keys, .. } => {
            for key in keys {
                shift(&mut key.expr);
            }
            shift_outer_levels(input, from);
        }
        Plan::Limit { input, skip, take } => {
            if let Some(skip) = skip {
                shift(skip);
            }
            if let Some(take) = take {
                shift(take);
            }
            shift_outer_levels(input, from);
        }
        Plan::Aggregate {
            input, aggregates, ..
        } => {
            for aggregate in aggregates {
                if let Some(argument) = &mut aggregate.argument {
                    shift(argument);
                }
            }
            shift_outer_levels(input, from);
        }
        Plan::LockRows { input, .. }
        | Plan::Distinct { input }
        | Plan::Count { input, .. }
        | Plan::Window { input, .. }
        | Plan::Unnest { input, .. } => shift_outer_levels(input, from),
        Plan::Join {
            left,
            right,
            condition,
            ..
        } => {
            if let Some(condition) = condition {
                shift(condition);
            }
            shift_outer_levels(left, from);
            shift_outer_levels(right, from);
        }
        Plan::SetOperation { left, right, .. } => {
            shift_outer_levels(left, from);
            shift_outer_levels(right, from);
        }
        Plan::Recursive { base, step, .. } => {
            shift_outer_levels(base, from);
            shift_outer_levels(step, from);
        }
        Plan::Walk {
            input,
            edges,
            start,
            hops,
            ..
        } => {
            if let Some(start) = start {
                shift(start);
            }
            shift(hops);
            shift_outer_levels(input, from);
            shift_outer_levels(edges, from);
        }
        Plan::GraphAlgo {
            input, edges, algo, ..
        } => {
            algo.visit_exprs_mut(&mut |e| shift(e));
            shift_outer_levels(input, from);
            shift_outer_levels(edges, from);
        }
        Plan::Scan(_) | Plan::Values { .. } | Plan::External { .. } | Plan::WorkingTable { .. } => {
        }
        Plan::TableFunction { arguments, .. } => {
            for argument in arguments {
                shift(argument);
            }
        }
    }
}

fn replace_scalars(expression: &mut Expr, input: &mut Plan) {
    expression.visit_mut(&mut |expression| {
        replace_scalar_aggregate(expression, input);
    });
}

fn replace_scalar_aggregate(expression: &mut Expr, input: &mut Plan) {
    let Expr::Scalar {
        plan,
        correlated: true,
        ..
    } = expression
    else {
        return;
    };
    // A subquery that itself contains a correlated scalar is left to the
    // subquery engine, which binds every frame it names. Rewriting it here
    // would dissolve the row its inner scalar reads.
    if plan_still_correlated(plan) {
        return;
    }
    // The subquery is decorrelated before its shape is matched, so a correlated
    // scalar written inside it is already a join inside it.
    **plan = decorrelate((**plan).clone());
    let Some((right, correlations, (result, collation), is_count)) =
        scalar_aggregate((**plan).clone())
    else {
        return;
    };

    let left_width = input.columns().len();
    let mut equal = Vec::with_capacity(correlations.len());
    for (index, (outer, inner, correlation_collation)) in correlations.into_iter().enumerate() {
        let Expr::Column {
            collation: inner_collation,
            ..
        } = inner
        else {
            return;
        };
        equal.push((
            outer,
            Expr::Column {
                position: index,
                collation: inner_collation,
            },
            correlation_collation,
        ));
    }
    // The scalar written inside this subquery reads **this** subquery's row,
    // which the join is building: its level-1 reference becomes a column of the
    // right side, so it must not shift. Only a reference that stepped over
    // that row — two or more levels out — moves one frame closer, because the
    // outer row is now the join rather than an enclosing query.
    let mut right = right;
    shift_outer_levels(&mut right, 2);
    let mut columns = input.columns().to_vec();
    columns.extend(right.columns().iter().cloned());
    let left = std::mem::replace(
        input,
        Plan::Values {
            columns: Vec::new(),
            rows: Vec::new(),
        },
    );
    *input = Plan::Join {
        left: Box::new(left),
        right: Box::new(right),
        kind: JoinKind::Left,
        condition: None,
        equal,
        columns,
    };
    let column = Expr::Column {
        position: left_width + result,
        collation,
    };
    *expression = if is_count {
        Expr::Call {
            function: crate::expr::Function::Coalesce,
            arguments: vec![column, Expr::Literal(Value::U64(0))],
        }
    } else {
        column
    };
}

fn scalar_aggregate(plan: Plan) -> Option<ScalarAggregate> {
    // A correlated scalar subquery is `project → aggregate`, and a filter
    // written inside it sits between the two. Looking through that filter is
    // what lets a subquery with a condition of its own decorrelate: without it
    // the shape is not recognised and the inner read is left correlated, which
    // then fails when the outer plan no longer carries the frame it names.
    let plan = match plan {
        Plan::Project {
            input,
            expressions,
            columns,
        } => match *input {
            Plan::Filter { input, condition } => Plan::Project {
                input: Box::new(Plan::Filter {
                    input,
                    condition: condition.clone(),
                }),
                expressions,
                columns,
            },
            other => Plan::Project {
                input: Box::new(other),
                expressions,
                columns,
            },
        },
        other => other,
    };
    if let Plan::Count { input, column } = plan {
        return scalar_count(*input, column);
    }
    let Plan::Project {
        input, expressions, ..
    } = plan
    else {
        return None;
    };
    let [
        Expr::Column {
            position: projected,
            collation,
        },
    ] = expressions.as_slice()
    else {
        return None;
    };
    let (input, aggregates, columns, is_count) = match *input {
        Plan::Aggregate {
            input,
            group,
            sets,
            aggregates,
            columns,
        } => {
            if !group.is_empty() || !matches!(sets, GroupingSets::All) || aggregates.is_empty() {
                return None;
            }
            let is_count = aggregates.get(*projected).is_some_and(|aggregate| {
                aggregate.kind == AggregateKind::Exact(AggregateFunction::Count)
            });
            (input, aggregates, columns, is_count)
        }
        Plan::Count { input, column } => {
            if *projected != 0 {
                return None;
            }
            (
                input,
                vec![Aggregate {
                    kind: AggregateKind::Exact(AggregateFunction::Count),
                    argument: None,
                    distinct: false,
                    output: spyd_core::types::datum::DataType::U64,
                    user_defined: None,
                }],
                vec![column],
                true,
            )
        }
        _ => return None,
    };
    let (right, correlations) = simple_correlation(*input)?;
    let mut group_expressions = Vec::with_capacity(correlations.len());
    let mut group_columns = Vec::with_capacity(correlations.len());
    for (_, inner, _) in &correlations {
        let Expr::Column { position, .. } = inner else {
            return None;
        };
        group_expressions.push(inner.clone());
        group_columns.push(right.columns().get(*position)?.clone());
    }
    let group_count = group_expressions.len();
    let mut output_columns = group_columns;
    output_columns.extend(columns);
    let right = Plan::Aggregate {
        input: Box::new(right),
        group: group_expressions,
        sets: GroupingSets::All,
        aggregates,
        columns: output_columns,
    };
    Some((
        right,
        correlations,
        (group_count.checked_add(*projected)?, *collation),
        is_count,
    ))
}

fn scalar_count(input: Plan, column: Column) -> Option<ScalarAggregate> {
    let (right, correlations) = simple_correlation(input)?;
    let mut group_expressions = Vec::with_capacity(correlations.len());
    let mut group_columns = Vec::with_capacity(correlations.len());
    for (_, inner, _) in &correlations {
        let Expr::Column { position, .. } = inner else {
            return None;
        };
        group_expressions.push(inner.clone());
        group_columns.push(right.columns().get(*position)?.clone());
    }
    let group_count = group_expressions.len();
    let mut output_columns = group_columns;
    output_columns.push(column.clone());
    let right = Plan::Aggregate {
        input: Box::new(right),
        group: group_expressions,
        sets: GroupingSets::All,
        aggregates: vec![Aggregate {
            kind: AggregateKind::Exact(AggregateFunction::Count),
            argument: None,
            distinct: false,
            output: spyd_core::types::datum::DataType::U64,
            user_defined: None,
        }],
        columns: output_columns,
    };
    Some((right, correlations, (group_count, column.collation), true))
}

fn simple_membership(plan: Plan) -> Option<Membership> {
    match plan {
        Plan::Project {
            input, expressions, ..
        } if expressions.len() == 1 => {
            let Expr::Column {
                position: projected,
                collation,
            } = &expressions[0]
            else {
                return None;
            };
            let non_null = scan_column_not_null(&input, *projected);
            let (right, equal) = simple_correlation(*input)?;
            Some(Membership {
                right,
                equal,
                inner: Expr::Column {
                    position: *projected,
                    collation: *collation,
                },
                collation: *collation,
                non_null,
            })
        }
        other => {
            let (right, equal) = simple_correlation(other)?;
            let (_, inner, collation) = equal.last()?.clone();
            Some(Membership {
                right,
                equal,
                inner,
                collation,
                non_null: false,
            })
        }
    }
}

fn scan_column_not_null(plan: &Plan, position: usize) -> bool {
    match plan {
        Plan::Scan(scan) => scan
            .field_ids
            .get(position)
            .and_then(|id| {
                scan.collection
                    .fields
                    .iter()
                    .find(|field| field.id == *id && !field.dropped)
            })
            .is_some_and(|field| !field.nullable),
        Plan::Filter { input, .. } => scan_column_not_null(input, position),
        _ => false,
    }
}

/// A correlated condition that is not a simple equality.
///
/// The subquery's plan and the condition of its filter, with the correlation
/// still expressed as an outer reference. A semi join over the two answers the
/// same rows as the correlated `exists`: a left row survives when some right
/// row satisfies the condition with the left row bound.
fn correlated_condition(plan: Plan) -> Option<(Plan, Expr)> {
    let Plan::Filter { input, condition } = plan else {
        return None;
    };
    if !condition_reads_outer(&condition, 1) {
        return None;
    }
    Some((*input, condition))
}

/// Whether `condition` reads a row `level` queries out.
fn condition_reads_outer(condition: &Expr, level: usize) -> bool {
    let mut found = false;
    condition.visit(&mut |expression| {
        if let Expr::OuterColumn { level: outer, .. } = expression
            && *outer == level
        {
            found = true;
        }
    });
    found
}

fn simple_correlation(plan: Plan) -> Option<(Plan, Vec<Correlation>)> {
    let Plan::Filter { input, condition } = plan else {
        return None;
    };
    // The subquery's own input may be a plan rather than a bare scan — an
    // aggregate over a filter, for instance. A semi join over it is still the
    // same rewrite, so any input that is not itself a correlation is accepted.
    if matches!(
        input.as_ref(),
        Plan::Join { .. } | Plan::SetOperation { .. }
    ) {
        return None;
    }
    let mut correlations = Vec::new();
    let mut rest = Vec::new();
    for conjunct in conjuncts(&condition) {
        if let Expr::Compare {
            op: CompareOp::Equal,
            left,
            right,
            collation,
        } = conjunct
        {
            let pair = match (left.as_ref(), right.as_ref()) {
                (
                    Expr::OuterColumn {
                        level: 1,
                        position,
                        collation: outer_collation,
                    },
                    Expr::Column {
                        position: inner,
                        collation: inner_collation,
                    },
                ) => Some((
                    Expr::Column {
                        position: *position,
                        collation: *outer_collation,
                    },
                    Expr::Column {
                        position: *inner,
                        collation: *inner_collation,
                    },
                    *collation,
                )),
                (
                    Expr::Column {
                        position: inner,
                        collation: inner_collation,
                    },
                    Expr::OuterColumn {
                        level: 1,
                        position,
                        collation: outer_collation,
                    },
                ) => Some((
                    Expr::Column {
                        position: *position,
                        collation: *outer_collation,
                    },
                    Expr::Column {
                        position: *inner,
                        collation: *inner_collation,
                    },
                    *collation,
                )),
                _ => None,
            };
            if let Some(pair) = pair {
                correlations.push(pair);
                continue;
            }
        }
        rest.push(conjunct.clone());
    }
    if correlations.is_empty() || rest.iter().any(has_outer_column) {
        return None;
    }
    let right = if rest.is_empty() {
        *input
    } else {
        Plan::Filter {
            input,
            condition: if rest.len() == 1 {
                rest.remove(0)
            } else {
                Expr::And(rest)
            },
        }
    };
    Some((right, correlations))
}

fn has_outer_column(expr: &Expr) -> bool {
    let mut found = false;
    expr.visit(&mut |inner| {
        if matches!(inner, Expr::OuterColumn { .. }) {
            found = true;
        }
    });
    found
}

fn map_inputs<F: Fn(Plan) -> Plan + Copy>(plan: Plan, rewrite: F) -> Plan {
    match plan {
        Plan::Scan(_)
        | Plan::Values { .. }
        | Plan::External { .. }
        | Plan::TableFunction { .. } => plan,
        Plan::LockRows { input, targets } => Plan::LockRows {
            input: Box::new(rewrite(*input)),
            targets,
        },
        Plan::Filter { input, condition } => Plan::Filter {
            input: Box::new(rewrite(*input)),
            condition,
        },
        Plan::Project {
            input,
            expressions,
            columns,
        } => Plan::Project {
            input: Box::new(rewrite(*input)),
            expressions,
            columns,
        },
        Plan::Walk {
            input,
            edges,
            from,
            to,
            weight,
            direction,
            start,
            hops,
            graph_index,
            columns,
        } => Plan::Walk {
            input: Box::new(rewrite(*input)),
            edges: Box::new(rewrite(*edges)),
            from,
            to,
            weight,
            direction,
            start,
            hops,
            graph_index,
            columns,
        },
        Plan::GraphAlgo {
            input,
            edges,
            from,
            to,
            algo,
            graph_index,
            columns,
        } => Plan::GraphAlgo {
            input: Box::new(rewrite(*input)),
            edges: Box::new(rewrite(*edges)),
            from,
            to,
            algo,
            graph_index,
            columns,
        },
        Plan::Unnest {
            input,
            expression,
            column,
            columns,
        } => Plan::Unnest {
            input: Box::new(rewrite(*input)),
            expression,
            column,
            columns,
        },
        Plan::Sort { input, keys, limit } => Plan::Sort {
            input: Box::new(rewrite(*input)),
            keys,
            limit,
        },
        Plan::Limit { input, skip, take } => Plan::Limit {
            input: Box::new(rewrite(*input)),
            skip,
            take,
        },
        Plan::Distinct { input } => Plan::Distinct {
            input: Box::new(rewrite(*input)),
        },
        Plan::Count { input, column } => Plan::Count {
            input: Box::new(rewrite(*input)),
            column,
        },
        Plan::Aggregate {
            input,
            group,
            sets,
            aggregates,
            columns,
        } => Plan::Aggregate {
            input: Box::new(rewrite(*input)),
            group,
            sets,
            aggregates,
            columns,
        },
        Plan::Window {
            input,
            functions,
            columns,
        } => Plan::Window {
            input: Box::new(rewrite(*input)),
            functions,
            columns,
        },
        Plan::Join {
            left,
            right,
            kind,
            condition,
            equal,
            columns,
        } => Plan::Join {
            left: Box::new(rewrite(*left)),
            right: Box::new(rewrite(*right)),
            kind,
            condition,
            equal,
            columns,
        },
        Plan::SetOperation {
            left,
            right,
            operator,
        } => Plan::SetOperation {
            left: Box::new(rewrite(*left)),
            right: Box::new(rewrite(*right)),
            operator,
        },
        Plan::WorkingTable { .. } => plan,
        Plan::Recursive {
            name,
            working,
            base,
            step,
            distinct,
            columns,
        } => Plan::Recursive {
            name,
            working,
            base: Box::new(rewrite(*base)),
            step: Box::new(rewrite(*step)),
            distinct,
            columns,
        },
    }
}

// ---------------------------------------------------------- access paths

/// A condition on one column of a scan: `column op value`, where the value
/// reads no column.
struct Bound<'a> {
    column: usize,
    op: CompareOp,
    value: &'a Expr,
}

fn conjuncts(filter: &Expr) -> Vec<&Expr> {
    match filter {
        Expr::And(operands) => operands.iter().collect(),
        other => vec![other],
    }
}

fn bounds_of(filter: &Expr) -> (Vec<Bound<'_>>, Vec<(usize, String)>) {
    let mut bounds = Vec::new();
    let mut prefixes = Vec::new();
    for conjunct in conjuncts(filter) {
        match conjunct {
            Expr::Like {
                operand,
                compiled: Some(pattern),
                negated: false,
                ..
            } => {
                if let Expr::Column {
                    position: column,
                    collation,
                } = operand.as_ref()
                    && !collation.is_nocase()
                    && let Some(prefix) = pattern.literal_prefix()
                {
                    prefixes.push((*column, prefix));
                }
            }
            Expr::Compare {
                op,
                left,
                right,
                collation,
            } if *op != CompareOp::NotEqual => {
                // A comparison under a collation that the key encoding does
                // not have cannot narrow a range: the bytes of the key sort
                // differently from the values, so the scan reads every row and
                // the condition decides. Such a field cannot be indexed in the
                // first place, and the guard keeps a key of the collection
                // from answering a comparison that it cannot answer.
                if collation.is_nocase() {
                    continue;
                }
                match (left.as_ref(), right.as_ref()) {
                    (
                        Expr::Column {
                            position: column, ..
                        },
                        value,
                    ) if !value.reads_row() => bounds.push(Bound {
                        column: *column,
                        op: *op,
                        value,
                    }),
                    (
                        value,
                        Expr::Column {
                            position: column, ..
                        },
                    ) if !value.reads_row() => bounds.push(Bound {
                        column: *column,
                        op: op.flipped(),
                        value,
                    }),
                    _ => {}
                }
            }
            Expr::Between {
                operand,
                low,
                high,
                negated: false,
                ..
            } => {
                if let Expr::Column {
                    position: column,
                    collation,
                } = operand.as_ref()
                    && !collation.is_nocase()
                    && !low.reads_row()
                    && !high.reads_row()
                {
                    bounds.push(Bound {
                        column: *column,
                        op: CompareOp::GreaterEqual,
                        value: low,
                    });
                    bounds.push(Bound {
                        column: *column,
                        op: CompareOp::LessEqual,
                        value: high,
                    });
                }
            }
            _ => {}
        }
    }
    (bounds, prefixes)
}

/// The range of a key over the columns `key` that the bounds describe.
fn range_for(key: &[usize], bounds: &[Bound<'_>], prefixes: &[(usize, String)]) -> KeyRange {
    let mut range = KeyRange::default();
    for &column in key {
        if let Some(bound) = bounds
            .iter()
            .find(|bound| bound.column == column && bound.op == CompareOp::Equal)
        {
            range.equal.push(bound.value.clone());
            continue;
        }
        if let Some((_, prefix)) = prefixes
            .iter()
            .find(|(prefix_column, _)| *prefix_column == column)
        {
            range.prefix = Some(prefix.clone());
            break;
        }
        for bound in bounds.iter().filter(|bound| bound.column == column) {
            match bound.op {
                CompareOp::Greater | CompareOp::GreaterEqual if range.low.is_none() => {
                    range.low = Some((bound.value.clone(), bound.op == CompareOp::GreaterEqual));
                }
                CompareOp::Less | CompareOp::LessEqual if range.high.is_none() => {
                    range.high = Some((bound.value.clone(), bound.op == CompareOp::LessEqual));
                }
                _ => {}
            }
        }
        break;
    }
    range
}

/// Let every scan read through the primary key or the index whose range
/// its condition narrows the most.
fn vector_access(scan: &mut Scan) -> Option<Access> {
    let Expr::Call {
        function: Function::Nearest,
        arguments,
    } = scan.filter.as_ref()?
    else {
        return None;
    };
    let [Expr::Column { position, .. }, query, k, rest @ ..] = arguments.as_slice() else {
        return None;
    };
    let field = *position;
    let field_id = *scan.field_ids.get(field)?;
    let metric = match rest.first().and_then(|argument| match argument {
        Expr::Literal(Value::String(text) | Value::Text(text)) => Some(text.as_ref()),
        _ => None,
    }) {
        Some(word) => VectorMetric::parse(word)?,
        None => VectorMetric::L2,
    };
    let index = if !scan.reads_every_row() {
        scan.collection
            .indexes
            .iter()
            .find(|index| index.kind.is_vector() && index.fields.as_slice() == [field_id])
            .cloned()
    } else {
        None
    };
    Some(Access::Vector {
        index,
        field,
        query: query.clone(),
        k: k.clone(),
        metric,
    })
}

fn geo_access(scan: &mut Scan) -> Option<Access> {
    let Expr::Call {
        function,
        arguments,
    } = scan.filter.as_ref()?
    else {
        return None;
    };
    let (query, field, _clear) = match function {
        Function::GeoWithin => {
            let [
                Expr::Column { position, .. },
                lat_min,
                lng_min,
                lat_max,
                lng_max,
            ] = arguments.as_slice()
            else {
                return None;
            };
            (
                GeoQuery::Within {
                    lat_min: lat_min.clone(),
                    lng_min: lng_min.clone(),
                    lat_max: lat_max.clone(),
                    lng_max: lng_max.clone(),
                },
                *position,
                false,
            )
        }
        Function::GeoRadius => {
            let [Expr::Column { position, .. }, lat, lng, metres] = arguments.as_slice() else {
                return None;
            };
            (
                GeoQuery::Radius {
                    lat: lat.clone(),
                    lng: lng.clone(),
                    metres: metres.clone(),
                },
                *position,
                false,
            )
        }
        Function::GeoNear => {
            let [Expr::Column { position, .. }, lat, lng, k] = arguments.as_slice() else {
                return None;
            };
            (
                GeoQuery::Near {
                    lat: lat.clone(),
                    lng: lng.clone(),
                    k: k.clone(),
                },
                *position,
                true,
            )
        }
        Function::GeoContains => {
            let [Expr::Column { position, .. }, lat, lng] = arguments.as_slice() else {
                return None;
            };
            (
                GeoQuery::Contains {
                    lat: lat.clone(),
                    lng: lng.clone(),
                },
                *position,
                false,
            )
        }
        _ => return None,
    };
    let field_id = *scan.field_ids.get(field)?;
    // A polygon field is indexed by covers, which answer only `geo_contains`;
    // a point field by its point, which answers every other geo query.
    let polygon = scan
        .collection
        .field_by_id(field_id)
        .is_some_and(|field| field.data_type == spyd_core::types::datum::DataType::GeoPolygon);
    if polygon != matches!(query, GeoQuery::Contains { .. }) {
        return None;
    }
    let index = if !scan.reads_every_row() {
        scan.collection
            .indexes
            .iter()
            .find(|index| index.kind.is_geo() && index.fields.as_slice() == [field_id])
            .cloned()
    } else {
        None
    };
    if matches!(query, GeoQuery::Near { .. }) && index.is_none() {
        return None;
    }
    Some(Access::Geo {
        index,
        field,
        query,
    })
}

fn owned_conjuncts(expr: &Expr) -> Vec<Expr> {
    match expr {
        Expr::And(parts) => parts.iter().flat_map(owned_conjuncts).collect(),
        other => vec![other.clone()],
    }
}

fn model_function(expr: &Expr) -> bool {
    let mut found = false;
    expr.visit(&mut |inner| {
        if let Expr::Call { function, .. } = inner {
            found |= matches!(
                function,
                Function::Match
                    | Function::ShouldMatch
                    | Function::FuzzyMatch
                    | Function::PhraseMatch
                    | Function::MultiMatch
                    | Function::PartialMatch
                    | Function::Nearest
                    | Function::GeoWithin
                    | Function::GeoRadius
                    | Function::GeoNear
            );
        }
    });
    found
}

fn intersect_access(scan: &mut Scan) -> Option<Access> {
    if scan.reads_every_row() {
        return None;
    }
    let parts = owned_conjuncts(&scan.filter.clone()?);
    if parts.len() < 2 {
        return None;
    }
    let mut accesses = Vec::new();
    let mut remaining = Vec::new();
    for part in parts {
        let mut probe = scan.clone();
        probe.filter = Some(part.clone());
        if let Some(access) = vector_access(&mut probe) {
            accesses.push(access);
            continue;
        }
        probe.filter = Some(part.clone());
        if let Some(access) = geo_access(&mut probe) {
            accesses.push(access);
            continue;
        }
        probe.filter = Some(part.clone());
        if let Some(access) = fulltext_access(&probe) {
            accesses.push(access);
        } else if model_function(&part) {
            return None;
        } else {
            remaining.push(part);
        }
    }
    if accesses.len() < 2 {
        return None;
    }
    scan.filter = match remaining.len() {
        0 => None,
        1 => Some(remaining.remove(0)),
        _ => Some(Expr::And(remaining)),
    };
    Some(Access::Intersect { accesses })
}

fn choose_access(plan: Plan, statistics: Option<&crate::cost::Statistics>) -> Plan {
    match plan {
        Plan::Scan(mut scan) => {
            if let Some(access) = intersect_access(&mut scan) {
                scan.access = access;
                return Plan::Scan(scan);
            }
            // `nearest` is an order of the whole collection, not a condition
            // that a row can decide alone, so it becomes the access path and
            // leaves the condition. With a row policy or a mask the access
            // path scans the rows instead of probing the index, so that a
            // hidden row is never read and the probes reveal nothing.
            if let Some(access) = vector_access(&mut scan) {
                scan.access = access;
                scan.filter = None;
                return Plan::Scan(scan);
            }
            // `geo_near` is an order as well; `geo_within` and `geo_radius`
            // narrow a scan through the cells of a geo index, and
            // `geo_contains` through the covers of a polygon index.
            if let Some(access) = geo_access(&mut scan) {
                let clear = matches!(
                    access,
                    Access::Geo {
                        query: GeoQuery::Near { .. },
                        ..
                    }
                );
                scan.access = access;
                if clear {
                    scan.filter = None;
                }
                return Plan::Scan(scan);
            }
            // A user predicate must not choose the access path of a scan that
            // also carries a security predicate or records a policy decision:
            // the probes themselves would reveal which keys exist, and an
            // access path that skips a row would leave a decision uncounted.
            if scan.reads_every_row() {
                scan.access = Access::Full;
                return Plan::Scan(scan);
            }
            // A mask replaces the value of a column before the user predicate
            // sees it. Reading the column through an index would answer a
            // question about the value behind the mask, and the rows that the
            // index returns would reveal it. A scan reads the row, masks it,
            // and decides, so the index stays out of a masked scan.
            let fulltext = if scan.masks.is_empty() {
                fulltext_access(&scan)
            } else {
                None
            };
            if let Some(filter) = &scan.filter {
                let (bounds, prefixes) = bounds_of(filter);
                let position = |field: &u16| scan.field_ids.iter().position(|id| id == field);
                let primary: Option<Vec<usize>> =
                    scan.collection.primary_key.iter().map(position).collect();
                let mut best: Option<((usize, usize, bool), Access)> = None;
                // Every path the condition permits, for the statistics to
                // weigh against each other. The shape-based choice below stays
                // the decision when there are no statistics; this list is what
                // replaces it when there are.
                let mut candidates: Vec<Access> = Vec::new();
                if let Some(key) = primary {
                    let range = range_for(&key, &bounds, &prefixes);
                    let score = range.score();
                    if score != (0, 0) {
                        let point = range.equal.len() == key.len();
                        candidates.push(Access::Primary(range.clone()));
                        best = Some(((score.0, score.1, point), Access::Primary(range)));
                    }
                }
                for index in scan
                    .collection
                    .indexes
                    .iter()
                    .filter(|index| !index.building && index.kind.is_keyed())
                {
                    let Some(key) = index
                        .fields
                        .iter()
                        .map(position)
                        .collect::<Option<Vec<usize>>>()
                    else {
                        continue;
                    };
                    let range = range_for(&key, &bounds, &prefixes);
                    let score = range.score();
                    if score == (0, 0) {
                        continue;
                    }
                    if index.kind == crate::catalog::IndexKind::Blind
                        && (range.equal.len() != key.len()
                            || range.prefix.is_some()
                            || range.low.is_some()
                            || range.high.is_some())
                    {
                        continue;
                    }
                    let point = index.unique && range.equal.len() == key.len();
                    let candidate = (score.0, score.1, point);
                    let access = Access::Index {
                        index: index.clone(),
                        range,
                    };
                    candidates.push(access.clone());
                    // The primary key wins a tie: it reads the row directly.
                    if best
                        .as_ref()
                        .is_none_or(|(current, _)| candidate > *current)
                    {
                        best = Some((candidate, access));
                    }
                }
                // A key index over a column store is a list of pointers into
                // segments, and a range of them lands in rows scattered through
                // every segment. Reading those rows decodes a segment for each
                // of them; walking the segments once decodes each of them once
                // and filters them. Measured on 200 000 rows, a range of 20 000
                // through the index cost 98 ms against 19 ms for the walk, so
                // on such a collection a **range** index is not chosen: only a
                // lookup that fixes the whole key, which reads one pointer.
                if let Some((score, access)) = &best
                    && matches!(access, Access::Index { .. })
                    && !score.2
                    && scan.collection.can_scan_segments()
                {
                    best = None;
                }
                // A full-text index answers its predicate with the rows that
                // hold every term, which is usually far fewer than a range
                // answers. A lookup that fixes a whole unique key still wins:
                // it reads one row.
                let point = best.as_ref().is_some_and(|(score, _)| score.2);
                match (fulltext, best) {
                    (Some(_), Some((_, other))) if point => scan.access = other,
                    (Some(access), _) => scan.access = access,
                    (None, Some((_, access))) => scan.access = access,
                    (None, None) => {}
                }
                // The shape of the condition named the candidates; the
                // statistics choose between them. A range a key covers is a
                // lookup, and a range it barely narrows is a scan: the same
                // statement shape sits on both sides of that line, so only
                // arithmetic over the stored bounds can tell them apart.
                //
                // `stats.rows` of zero is a collection with no segment
                // statistics at all — a row store, or an empty one — and there
                // is nothing to decide with: every path would measure as free
                // and the shape-based choice would be discarded for the wrong
                // reason. The comparison therefore requires statistics that
                // were actually read.
                if let Some(stats) = statistics
                    .and_then(|stats| stats.get(&scan.collection.id).map(|one| one.as_ref()))
                    && stats.rows > 0
                {
                    // A full-text index is not compared here: its cost is a
                    // property of the query's terms, which no segment bound
                    // describes, and its own choice above already prefers it
                    // unless a unique point lookup wins.
                    if !matches!(
                        scan.access,
                        Access::FullText { .. } | Access::MultiFullText { .. }
                    ) {
                        let mut cheapest = scan.access.clone();
                        let mut cheapest_work = crate::cost::cost_of(&cheapest, &scan, stats).work;
                        for candidate in candidates.iter().chain(std::iter::once(&Access::Full)) {
                            let work = crate::cost::cost_of(candidate, &scan, stats).work;
                            if work < cheapest_work {
                                cheapest = candidate.clone();
                                cheapest_work = work;
                            }
                        }
                        scan.access = cheapest;
                    }
                }
            } else if let Some(access) = fulltext {
                scan.access = access;
            }
            Plan::Scan(scan)
        }
        other => map_inputs(other, |plan| choose_access(plan, statistics)),
    }
}

pub(crate) fn find_fulltext_index(
    collection: &CollectionSchema,
    field_id: u16,
) -> Option<(IndexSchema, Option<u8>)> {
    if let Some(index) = collection.indexes.iter().find(|index| {
        !index.building && index.kind.is_fulltext() && index.fields.as_slice() == [field_id]
    }) {
        return Some((index.clone(), None));
    }
    collection.indexes.iter().find_map(|index| {
        if !index.building && index.kind.is_fulltext() && index.fields.len() > 1 {
            index
                .fields
                .iter()
                .position(|&id| id == field_id)
                .and_then(|ord| u8::try_from(ord).ok())
                .map(|ord| (index.clone(), Some(ord)))
        } else {
            None
        }
    })
}

/// The full-text index that answers a full-text predicate of `scan` when the
/// referenced column(s) are plaintext and covered by full-text index(es).
fn fulltext_access(scan: &Scan) -> Option<Access> {
    let filter = scan.filter.as_ref()?;
    for conjunct in conjuncts(filter) {
        let Expr::Call {
            function,
            arguments,
        } = conjunct
        else {
            continue;
        };
        match function {
            crate::expr::Function::Match
            | crate::expr::Function::ShouldMatch
            | crate::expr::Function::PhraseMatch
            | crate::expr::Function::FuzzyMatch
            | crate::expr::Function::PartialMatch => {
                let kind = match function {
                    crate::expr::Function::Match => FullTextKind::Match,
                    crate::expr::Function::ShouldMatch => FullTextKind::ShouldMatch,
                    crate::expr::Function::PhraseMatch => FullTextKind::PhraseMatch,
                    crate::expr::Function::FuzzyMatch => FullTextKind::FuzzyMatch,
                    crate::expr::Function::PartialMatch => FullTextKind::PartialMatch,
                    _ => unreachable!(),
                };
                let Some(Expr::Column { position, .. }) = arguments.first() else {
                    continue;
                };
                let Some(query) = arguments.get(1) else {
                    continue;
                };
                let extra = arguments.get(2).cloned();
                if query.reads_row() || extra.as_ref().is_some_and(Expr::reads_row) {
                    continue;
                }
                let Some(&field) = scan.field_ids.get(*position) else {
                    continue;
                };
                if scan
                    .collection
                    .field_by_id(field)
                    .is_none_or(|f| f.encrypted)
                {
                    continue;
                }
                let Some((index, field_ordinal)) = find_fulltext_index(&scan.collection, field)
                else {
                    continue;
                };
                return Some(Access::FullText {
                    index,
                    field_ordinal,
                    query: query.clone(),
                    extra,
                    kind,
                    rank: None,
                });
            }
            crate::expr::Function::MultiMatch => {
                let Some(query) = arguments.first() else {
                    continue;
                };
                if query.reads_row() || arguments.len() < 3 || (arguments.len() - 1) % 2 != 0 {
                    continue;
                }
                let mut fields = Vec::with_capacity((arguments.len() - 1) / 2);
                let mut all_indexed = true;
                for pair in arguments[1..].chunks_exact(2) {
                    let Expr::Column { position, .. } = &pair[0] else {
                        all_indexed = false;
                        break;
                    };
                    let boost = &pair[1];
                    if boost.reads_row() {
                        all_indexed = false;
                        break;
                    }
                    let Some(&field_id) = scan.field_ids.get(*position) else {
                        all_indexed = false;
                        break;
                    };
                    if scan
                        .collection
                        .field_by_id(field_id)
                        .is_none_or(|f| f.encrypted)
                    {
                        all_indexed = false;
                        break;
                    }
                    let Some((index, field_ordinal)) =
                        find_fulltext_index(&scan.collection, field_id)
                    else {
                        all_indexed = false;
                        break;
                    };
                    fields.push(MultiFullTextField {
                        position: *position,
                        field_id,
                        boost: boost.clone(),
                        index,
                        field_ordinal,
                    });
                }
                if !all_indexed || fields.is_empty() {
                    continue;
                }
                return Some(Access::MultiFullText {
                    fields,
                    query: query.clone(),
                    rank: None,
                });
            }
            _ => continue,
        }
    }
    None
}

/// Rank the scan under a sort whose only key is the score of the same
/// full-text match, and drop the sort: the scan delivers the rows in the
/// order that the sort would have put them in.
fn rank_fulltext_sorts(plan: Plan) -> Plan {
    match plan {
        Plan::Sort { input, keys, limit } => {
            let input = rank_fulltext_sorts(*input);
            match input {
                Plan::Scan(mut scan) => {
                    if let Some(descending) = fulltext_rank(&scan, &keys) {
                        match &mut scan.access {
                            Access::FullText { rank, .. } | Access::MultiFullText { rank, .. } => {
                                *rank = Some(descending);
                            }
                            _ => {}
                        }
                        let scan = Plan::Scan(scan);
                        return match limit {
                            Some(take) => Plan::Limit {
                                input: Box::new(scan),
                                skip: None,
                                take: Some(take),
                            },
                            None => scan,
                        };
                    }
                    Plan::Sort {
                        input: Box::new(Plan::Scan(scan)),
                        keys,
                        limit,
                    }
                }
                other => Plan::Sort {
                    input: Box::new(other),
                    keys,
                    limit,
                },
            }
        }
        other => map_inputs(other, rank_fulltext_sorts),
    }
}

/// The order in which the score of `keys` asks for the full-text scan of
/// `scan`, when the key names the same field(s) and the same query.
fn fulltext_rank(scan: &Scan, keys: &[SortKey]) -> Option<bool> {
    let [key] = keys else {
        return None;
    };
    let Expr::Call {
        function,
        arguments,
    } = &key.expr
    else {
        return None;
    };
    match (&scan.access, function) {
        (
            Access::FullText {
                index,
                field_ordinal,
                query,
                kind,
                rank: None,
                ..
            },
            crate::expr::Function::Score | crate::expr::Function::PartialScore,
        ) if matches!(
            (kind, function),
            (
                FullTextKind::PartialMatch,
                crate::expr::Function::PartialScore
            ) | (
                FullTextKind::Match
                    | FullTextKind::ShouldMatch
                    | FullTextKind::PhraseMatch
                    | FullTextKind::FuzzyMatch,
                crate::expr::Function::Score
            )
        ) =>
        {
            let [Expr::Column { position, .. }, scored] = arguments.as_slice() else {
                return None;
            };
            let indexed_field = match field_ordinal {
                Some(ord) => index.fields.get(*ord as usize),
                None => index.fields.first(),
            };
            if scan.field_ids.get(*position) != indexed_field {
                return None;
            }
            if !same_expr(scored, query) {
                return None;
            }
            Some(key.descending)
        }
        (
            Access::MultiFullText {
                fields,
                query,
                rank: None,
            },
            crate::expr::Function::MultiScore,
        ) => {
            if arguments.len() != 1 + fields.len() * 2 || !same_expr(&arguments[0], query) {
                return None;
            }
            for (field, pair) in fields.iter().zip(arguments[1..].chunks_exact(2)) {
                let Expr::Column { position, .. } = &pair[0] else {
                    return None;
                };
                if *position != field.position || !same_expr(&pair[1], &field.boost) {
                    return None;
                }
            }
            Some(key.descending)
        }
        _ => None,
    }
}

/// Whether two expressions compute the same value without reading a row.
fn same_expr(left: &Expr, right: &Expr) -> bool {
    match (left, right) {
        (Expr::Literal(left), Expr::Literal(right)) => left == right,
        (Expr::Parameter(left), Expr::Parameter(right)) => left == right,
        (
            Expr::Column {
                position: left,
                collation: left_collation,
            },
            Expr::Column {
                position: right,
                collation: right_collation,
            },
        ) => left == right && left_collation == right_collation,
        _ => false,
    }
}

/// Drop a sort that asks for the order in which the scan under it already
/// delivers its rows: ascending by a prefix of the primary key.
fn drop_delivered_sorts(plan: Plan) -> Plan {
    match plan {
        Plan::Sort { input, keys, limit } => {
            let input = drop_delivered_sorts(*input);
            if delivers(&input, &keys) {
                match limit {
                    Some(take) => Plan::Limit {
                        input: Box::new(input),
                        skip: None,
                        take: Some(take),
                    },
                    None => input,
                }
            } else {
                Plan::Sort {
                    input: Box::new(input),
                    keys,
                    limit,
                }
            }
        }
        other => map_inputs(other, drop_delivered_sorts),
    }
}

fn delivers(input: &Plan, keys: &[SortKey]) -> bool {
    let scan = match input {
        Plan::Scan(scan) => scan,
        _ => return false,
    };
    if matches!(
        scan.access,
        Access::Index { .. } | Access::FullText { .. } | Access::MultiFullText { .. }
    ) || keys.len() > scan.collection.primary_key.len()
    {
        return false;
    }
    // A full scan of a columnar collection walks segments in the order in
    // which they were written, not the order of the primary key.
    if matches!(scan.access, Access::Full) && scan.collection.uses_column_store() {
        return false;
    }
    // A partitioned collection stores each row under its partition, so a scan
    // of it walks the partitions in turn: that is not the order of the primary
    // key, whatever the key is.
    if scan.collection.partition_format != crate::catalog::PARTITION_FORMAT_LEGACY {
        return false;
    }
    keys.iter().zip(&scan.collection.primary_key).all(|(key, field)| {
        // Primary key fields are never null, so the place of nulls is moot,
        // and the key of the store is the order that the scan delivers. A key
        // that folds case would not be the order of the bytes, so it is never
        // delivered by a scan.
        !key.descending
            && !key.collation.is_nocase()
            && matches!(&key.expr, Expr::Column { position, .. } if scan.field_ids.get(*position) == Some(field))
    })
}

/// Let a sort under a limit keep only the rows that the limit lets through.
/// The most keys of a sort that an ordered index scan answers in index order.
const MAX_ORDERED_KEYS: usize = 4;

/// Answer a sort under a limit from an index in its own order.
///
/// A `sort ... take n` over the fields of an index reads the first `n` entries
/// of that index and stops, which is what makes a top-k query cost `n` index
/// reads instead of a scan of the table and a sort of it. The directions of the
/// index decide the order, so an index whose fields are stored descending
/// answers `sort -field take n` from a forward scan.
fn ordered_index_scan(plan: Plan) -> Plan {
    match plan {
        Plan::Sort {
            input,
            keys,
            limit: Some(wanted),
        } => {
            let input = ordered_index_scan(*input);
            match ordered_scan_for(&input, &keys, wanted.clone()) {
                Some(scan) => scan,
                None => Plan::Sort {
                    input: Box::new(input),
                    keys,
                    limit: Some(wanted),
                },
            }
        }
        other => map_inputs(other, ordered_index_scan),
    }
}

/// The scan that answers `keys` in index order, when an index can.
fn ordered_scan_for(input: &Plan, keys: &[SortKey], wanted: Expr) -> Option<Plan> {
    let Plan::Scan(scan) = input else {
        return None;
    };
    if !matches!(scan.access, Access::Full)
        || scan.hint_index.is_some()
        || scan.materialized.is_some()
        || !scan.collection.downsample.is_empty()
        || keys.is_empty()
        || keys.len() > MAX_ORDERED_KEYS
        || !keys.iter().all(|key| key.collation.is_key_capable())
    {
        return None;
    }
    // The sort has to name the index's fields in the index's own order, and
    // every key has to ask for the direction the index stores.
    let mut best: Option<(IndexSchema, Vec<SortKey>)> = None;
    for index in &scan.collection.indexes {
        if index.kind.is_fulltext()
            || index.kind.is_vector()
            || index.kind.is_geo()
            || index.kind.is_graph()
        {
            continue;
        }
        if keys.len() > index.fields.len() {
            continue;
        }
        let mut matched = Vec::with_capacity(keys.len());
        let mut usable = true;
        for (slot, key) in keys.iter().enumerate() {
            let Expr::Column { position, .. } = &key.expr else {
                usable = false;
                break;
            };
            if scan.field_ids.get(*position) != Some(&index.fields[slot]) {
                usable = false;
                break;
            }
            let descending = matches!(index.direction(slot), crate::keys::Direction::Descending);
            if key.descending != descending {
                usable = false;
                break;
            }
            matched.push(key.clone());
        }
        if usable
            && best
                .as_ref()
                .is_none_or(|(current, _)| index.fields.len() > current.fields.len())
        {
            best = Some((index.clone(), matched));
        }
    }
    let (index, _) = best?;
    let mut scan = scan.clone();
    scan.access = Access::Ordered {
        index,
        range: KeyRange::default(),
        wanted,
    };
    Some(Plan::Scan(scan))
}

fn limit_sorts(plan: Plan) -> Plan {
    match plan {
        Plan::Limit { input, skip, take } => {
            let input = limit_sorts(*input);
            match (input, &take) {
                (
                    Plan::Sort {
                        input,
                        keys,
                        limit: None,
                    },
                    Some(take),
                ) => {
                    let wanted = match &skip {
                        Some(skip) => Expr::Arithmetic {
                            op: crate::expr::ArithmeticOp::Add,
                            kind: crate::expr::Arithmetic::Signed,
                            left: Box::new(skip.clone()),
                            right: Box::new(take.clone()),
                        },
                        None => take.clone(),
                    };
                    Plan::Limit {
                        input: Box::new(Plan::Sort {
                            input,
                            keys,
                            limit: Some(wanted),
                        }),
                        skip,
                        take: Some(take.clone()),
                    }
                }
                (input, _) => Plan::Limit {
                    input: Box::new(input),
                    skip,
                    take,
                },
            }
        }
        other => map_inputs(other, limit_sorts),
    }
}

/// Record in every scan which of its columns the plan above it reads.
fn mark_needed(plan: &mut Plan, used: Vec<usize>) {
    match plan {
        Plan::External { .. } | Plan::TableFunction { .. } => {}
        Plan::Scan(scan) => {
            let mut needed = vec![false; scan.columns.len()];
            for position in used {
                if let Some(slot) = needed.get_mut(position) {
                    *slot = true;
                }
            }
            // A downsampled scan rolls an old row up into a bucket, which reads
            // the timestamp of the row and every column a rule aggregates,
            // whatever the pipeline above asks for. Marking only the columns it
            // asked for would leave the rollup without its own inputs, so the
            // scan keeps every column for such a collection.
            if scan.downsample {
                needed.fill(true);
            }
            if let Some(filter) = &scan.filter {
                let mut read = Vec::new();
                filter.columns(&mut read);
                for position in read {
                    needed[position] = true;
                }
            }
            if let Some(filter) = &scan.security_filter {
                let mut read = Vec::new();
                filter.columns(&mut read);
                for position in read {
                    needed[position] = true;
                }
            }
            for (_, mask) in &scan.masks {
                let mut read = Vec::new();
                mask.columns(&mut read);
                for position in read {
                    needed[position] = true;
                }
            }
            for rule in &scan.audit_rules {
                let mut read = Vec::new();
                rule.condition.columns(&mut read);
                for position in read {
                    needed[position] = true;
                }
            }
            scan.needed = needed;
        }
        Plan::Values { .. } => {}
        Plan::Filter { input, condition } => {
            let mut used = used;
            condition.columns(&mut used);
            mark_needed(input, used);
        }
        Plan::Project {
            input, expressions, ..
        } => {
            let mut read = Vec::new();
            for (position, expression) in expressions.iter().enumerate() {
                if used.contains(&position) {
                    expression.columns(&mut read);
                }
            }
            mark_needed(input, read);
        }
        Plan::Sort { input, keys, .. } => {
            let mut used = used;
            for key in keys.iter() {
                key.expr.columns(&mut used);
            }
            mark_needed(input, used);
        }
        Plan::LockRows { input, targets } => {
            let mut used = used;
            for target in targets {
                used.extend(target.key_fields.iter().copied());
            }
            mark_needed(input, used);
        }
        Plan::Limit { input, .. } => mark_needed(input, used),
        Plan::Distinct { input } => {
            let width = input.columns().len();
            mark_needed(input, (0..width).collect());
        }
        // A count reads no column, only the number of rows.
        Plan::Count { input, .. } => mark_needed(input, Vec::new()),
        Plan::Join {
            left,
            right,
            condition,
            equal,
            ..
        } => {
            let width = left.columns().len();
            let mut read = used;
            if let Some(condition) = condition {
                condition.columns(&mut read);
            }
            let (mut on_left, on_right): (Vec<usize>, Vec<usize>) =
                read.into_iter().partition(|&position| position < width);
            let mut on_right = on_right
                .into_iter()
                .map(|position| position - width)
                .collect::<Vec<_>>();
            for (a, b, _) in equal.iter() {
                a.columns(&mut on_left);
                b.columns(&mut on_right);
            }
            mark_needed(left, on_left);
            mark_needed(right, on_right);
        }
        Plan::Walk {
            input,
            edges,
            from,
            to,
            weight,
            start,
            hops,
            ..
        } => {
            let mut in_read: Vec<usize> = used
                .into_iter()
                .filter(|&position| position < input.columns().len())
                .collect();
            if let Some(expr) = start {
                expr.columns(&mut in_read);
            } else {
                in_read.push(*from);
            }
            hops.columns(&mut in_read);
            mark_needed(input, in_read);
            let mut edge_read = vec![*from, *to];
            if let Some(w) = weight {
                edge_read.push(*w);
            }
            mark_needed(edges, edge_read);
        }
        Plan::GraphAlgo {
            input,
            edges,
            from,
            to,
            algo,
            ..
        } => {
            let mut in_read = Vec::new();
            algo.visit_exprs(&mut |e| e.columns(&mut in_read));
            mark_needed(input, in_read);
            let mut edge_read = vec![*from, *to];
            if let Some(w) = algo.weight_column() {
                edge_read.push(w);
            }
            mark_needed(edges, edge_read);
        }
        Plan::Unnest {
            input, expression, ..
        } => {
            let width = input.columns().len();
            let mut read: Vec<usize> = used
                .into_iter()
                .filter(|&position| position < width)
                .collect();
            expression.columns(&mut read);
            mark_needed(input, read);
        }
        Plan::Window {
            input, functions, ..
        } => {
            let width = input.columns().len();
            let mut read: Vec<usize> = used
                .into_iter()
                .filter(|&position| position < width)
                .collect();
            for function in functions.iter() {
                for expr in function.arguments.iter().chain(&function.partition) {
                    expr.columns(&mut read);
                }
                for key in &function.order {
                    key.expr.columns(&mut read);
                }
            }
            mark_needed(input, read);
        }
        // A set operation compares whole rows.
        Plan::SetOperation { left, right, .. } => {
            let width = left.columns().len();
            mark_needed(left, (0..width).collect());
            mark_needed(right, (0..width).collect());
        }
        // A round produces every column of the base term, and the term that
        // follows reads every column that it produces, whatever the plan
        // above the definition asks for: the rows of a round are the work
        // table of the next one. The work table itself reads no collection.
        Plan::Recursive { base, step, .. } => {
            let width = base.columns().len();
            mark_needed(base, (0..width).collect());
            let width = step.columns().len();
            mark_needed(step, (0..width).collect());
        }
        Plan::WorkingTable { .. } => {}
        Plan::Aggregate {
            input,
            group,
            aggregates,
            ..
        } => {
            let mut read = Vec::new();
            for key in group.iter() {
                key.columns(&mut read);
            }
            for aggregate in aggregates.iter() {
                if let Some(argument) = &aggregate.argument {
                    argument.columns(&mut read);
                }
            }
            // Every key of the grouping is read, whichever sets group by it:
            // the keys are computed once for a row, before the sets split it.
            mark_needed(input, read);
        }
    }
}

// --------------------------------------------------------------- display

impl fmt::Display for Plan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut text = String::new();
        describe(self, 0, &mut text);
        f.write_str(text.trim_end())
    }
}

fn describe(plan: &Plan, depth: usize, out: &mut String) {
    let indent = "  ".repeat(depth);
    let names = |columns: &[Column]| {
        columns
            .iter()
            .map(|column| column.name.as_str())
            .collect::<Vec<_>>()
            .join(", ")
    };
    match plan {
        Plan::External { table, columns } => {
            out.push_str(&format!(
                "{indent}external {} ({} column(s)) using {} from {}\n",
                table.display(),
                columns.len(),
                table.using,
                table.location
            ));
        }
        Plan::TableFunction { name, columns, .. } => {
            out.push_str(&format!(
                "{indent}table_function {name} ({} column(s))\n",
                columns.len()
            ));
        }
        Plan::Scan(scan) => {
            let access = match &scan.access {
                Access::Full => "every row".to_owned(),
                Access::Primary(range) => format!("primary key, {}", describe_range(range)),
                Access::Index { index, range } => {
                    format!("index {}, {}", index.name, describe_range(range))
                }
                Access::Ordered { index, .. } => {
                    format!("ordered index {}, first rows", index.name)
                }
                Access::Intersect { accesses } => {
                    format!("intersect {} accesses", accesses.len())
                }
                Access::Geo {
                    index,
                    field,
                    query,
                } => {
                    let name = index.as_ref().map_or("scan", |index| index.name.as_str());
                    let kind = match query {
                        GeoQuery::Contains { .. } => "contains",
                        GeoQuery::Within { .. } => "within",
                        GeoQuery::Radius { .. } => "radius",
                        GeoQuery::Near { .. } => "near",
                    };
                    format!("geo {name}, field {field}, {kind}")
                }
                Access::Vector {
                    index,
                    field,
                    k,
                    metric,
                    ..
                } => {
                    let name = index.as_ref().map_or("scan", |index| index.name.as_str());
                    format!(
                        "vector {name}, field {field}, metric {}, k {k:?}",
                        metric.as_str()
                    )
                }
                Access::FullText {
                    index,
                    field_ordinal,
                    query,
                    rank,
                    ..
                } => {
                    let query = match query {
                        Expr::Literal(Value::String(text) | Value::Text(text)) => {
                            format!(" for \"{text}\"")
                        }
                        _ => String::new(),
                    };
                    let field_tag = field_ordinal
                        .map(|ord| format!(" field #{ord}"))
                        .unwrap_or_default();
                    let order = match rank {
                        Some(true) => ", ranked high to low",
                        Some(false) => ", ranked low to high",
                        None => "",
                    };
                    format!("full-text index {}{field_tag}{query}{order}", index.name)
                }
                Access::MultiFullText {
                    fields,
                    query,
                    rank,
                } => {
                    let query = match query {
                        Expr::Literal(Value::String(text) | Value::Text(text)) => {
                            format!(" for \"{text}\"")
                        }
                        _ => String::new(),
                    };
                    let order = match rank {
                        Some(true) => ", ranked high to low",
                        Some(false) => ", ranked low to high",
                        None => "",
                    };
                    format!(
                        "multi-field full-text ({} fields){query}{order}",
                        fields.len()
                    )
                }
            };
            let _ = writeln!(
                out,
                "{indent}scan {} by {access}",
                match &scan.materialized {
                    Some(materialized) => format!(
                        "materialized view {} build {}",
                        materialized.view, materialized.generation
                    ),
                    None => scan.collection.name.clone(),
                }
            );
            if let Some(partitions) = describe_partitions(scan) {
                let _ = writeln!(out, "{indent}  partitions {partitions}");
            }
            if scan.filter.is_some() {
                let _ = writeln!(out, "{indent}  checking every row against the condition");
            }
            let read: Vec<&str> = scan
                .columns
                .iter()
                .zip(&scan.needed)
                .filter(|(_, needed)| **needed)
                .map(|(column, _)| column.name.as_str())
                .collect();
            if read.len() < scan.columns.len() {
                let _ = writeln!(
                    out,
                    "{indent}  reading {}",
                    if read.is_empty() {
                        "no field".to_owned()
                    } else {
                        read.join(", ")
                    }
                );
            }
        }
        Plan::Values { rows, .. } => {
            let _ = writeln!(out, "{indent}values, {} rows", rows.len());
        }
        Plan::LockRows { input, targets } => {
            let summary: Vec<String> = targets
                .iter()
                .map(|t| format!("{} {:?} {:?}", t.collection.name, t.mode, t.policy))
                .collect();
            let _ = writeln!(out, "{indent}lock rows ({})", summary.join(", "));
            describe(input, depth + 1, out);
        }
        Plan::Filter { input, .. } => {
            let _ = writeln!(out, "{indent}filter");
            describe(input, depth + 1, out);
        }
        Plan::Project { input, columns, .. } => {
            let _ = writeln!(out, "{indent}compute {}", names(columns));
            describe(input, depth + 1, out);
        }
        Plan::Sort { input, keys, limit } => {
            let kind = if limit.is_some() { "top rows" } else { "sort" };
            let _ = writeln!(out, "{indent}{kind} by {} keys", keys.len());
            describe(input, depth + 1, out);
        }
        Plan::Limit { input, skip, take } => {
            let mut parts = Vec::new();
            if skip.is_some() {
                parts.push("skip");
            }
            if take.is_some() {
                parts.push("take");
            }
            let _ = writeln!(out, "{indent}{}", parts.join(" and "));
            describe(input, depth + 1, out);
        }
        Plan::Distinct { input } => {
            let _ = writeln!(out, "{indent}distinct");
            describe(input, depth + 1, out);
        }
        Plan::Count { input, .. } => {
            let _ = writeln!(out, "{indent}count");
            describe(input, depth + 1, out);
        }
        Plan::Join {
            left,
            right,
            kind,
            equal,
            ..
        } => {
            let merge = !equal.is_empty()
                && merge_join_is_ordered(left, equal, true)
                && merge_join_is_ordered(right, equal, false);
            let how = if equal.is_empty() {
                "nested loop"
            } else if merge {
                "merge"
            } else {
                "hash"
            };
            let _ = writeln!(
                out,
                "{indent}{} join by {how}",
                format!("{kind:?}").to_lowercase()
            );
            describe(left, depth + 1, out);
            describe(right, depth + 1, out);
        }
        Plan::Unnest { input, column, .. } => {
            let _ = writeln!(out, "{indent}unnest -> {}", column.name);
            describe(input, depth + 1, out);
        }
        Plan::Walk {
            input,
            edges,
            from,
            to,
            graph_index,
            ..
        } => {
            let columns = edges.columns();
            let start = columns.get(*from).map(|c| c.name.as_str()).unwrap_or("?");
            let end = columns.get(*to).map(|c| c.name.as_str()).unwrap_or("?");
            let mode = if graph_index.is_some() {
                " (graph index)"
            } else {
                ""
            };
            let _ = writeln!(out, "{indent}walk{mode} {start} -> {end}");
            describe(input, depth + 1, out);
        }
        Plan::GraphAlgo {
            input,
            edges,
            from,
            to,
            algo,
            graph_index,
            ..
        } => {
            let columns = edges.columns();
            let start = columns.get(*from).map(|c| c.name.as_str()).unwrap_or("?");
            let end = columns.get(*to).map(|c| c.name.as_str()).unwrap_or("?");
            let indexed = graph_index.is_some()
                && matches!(
                    algo,
                    BoundGraphAlgo::ShortestPath { .. } | BoundGraphAlgo::Degree { .. }
                );
            let mode = if indexed { " (graph index)" } else { "" };
            let _ = writeln!(out, "{indent}{}{} {start} -> {end}", algo.label(), mode);
            describe(input, depth + 1, out);
        }
        Plan::Window {
            input, functions, ..
        } => {
            let _ = writeln!(out, "{indent}window {} functions", functions.len());
            describe(input, depth + 1, out);
        }
        Plan::SetOperation {
            left,
            right,
            operator,
        } => {
            let _ = writeln!(out, "{indent}{}", format!("{operator:?}").to_lowercase());
            describe(left, depth + 1, out);
            describe(right, depth + 1, out);
        }
        Plan::WorkingTable { .. } => {
            let _ = writeln!(out, "{indent}the rows of the previous round");
        }
        Plan::Recursive {
            name,
            base,
            step,
            distinct,
            ..
        } => {
            let _ = writeln!(
                out,
                "{indent}recursive `{name}` ({})",
                if *distinct { "union" } else { "union all" }
            );
            describe(base, depth + 1, out);
            describe(step, depth + 1, out);
        }
        Plan::Aggregate {
            input,
            group,
            sets,
            aggregates,
            ..
        } => {
            let _ = writeln!(
                out,
                "{indent}aggregate {} values by {} keys{}",
                aggregates.len(),
                group.len(),
                match sets {
                    GroupingSets::All => String::new(),
                    GroupingSets::Sets(sets) => format!(" in {} grouping sets", sets.len()),
                }
            );
            describe(input, depth + 1, out);
        }
    }
}

fn describe_partitions(scan: &Scan) -> Option<String> {
    let range = scan.collection.partition_format == crate::catalog::PARTITION_FORMAT_RANGE;
    let list = scan.collection.partition_format == crate::catalog::PARTITION_FORMAT_LIST;
    if !range && !list && scan.collection.partition_format != crate::catalog::PARTITION_FORMAT_HASH
    {
        return None;
    }
    let field = scan.collection.partition_by?;
    let position = scan.field_ids.iter().position(|id| *id == field)?;
    let Type::Data(data_type) = &scan.columns[position].ty else {
        return None;
    };
    let total = if range {
        scan.collection.partition_bounds.len() as u32 + 1
    } else if list {
        scan.collection.partition_values.len() as u32 + 1
    } else {
        crate::partition::PARTITION_BUCKETS
    };
    let mut buckets = std::collections::BTreeSet::new();
    if matches!(scan.access, Access::Primary(_))
        && let Some(filter) = &scan.filter
    {
        for conjunct in conjuncts(filter) {
            let values = match conjunct {
                Expr::Compare {
                    op: CompareOp::Equal,
                    left,
                    right,
                    ..
                } => match (&**left, &**right) {
                    (
                        Expr::Column {
                            position: column, ..
                        },
                        Expr::Literal(value),
                    ) if *column == position => {
                        vec![value.clone()]
                    }
                    (
                        Expr::Literal(value),
                        Expr::Column {
                            position: column, ..
                        },
                    ) if *column == position => {
                        vec![value.clone()]
                    }
                    _ => Vec::new(),
                },
                Expr::InList {
                    operand,
                    list,
                    negated: false,
                    ..
                } => match &**operand {
                    Expr::Column {
                        position: column, ..
                    } if *column == position => list
                        .iter()
                        .filter_map(|item| match item {
                            Expr::Literal(value) => Some(value.clone()),
                            _ => None,
                        })
                        .collect(),
                    _ => Vec::new(),
                },
                _ => Vec::new(),
            };
            for value in values {
                let Ok(value) = crate::types::coerce(&value, data_type) else {
                    continue;
                };
                if range {
                    buckets.insert(crate::partition::range_partition_of(
                        &value,
                        &scan.collection.partition_bounds,
                    ));
                } else if list {
                    buckets.insert(crate::partition::list_partition_of(
                        &value,
                        &scan.collection.partition_values,
                    ));
                } else {
                    let mut bytes = Vec::new();
                    if crate::keys::encode_value(
                        &mut bytes,
                        &value,
                        data_type,
                        crate::keys::Direction::Ascending,
                    )
                    .is_ok()
                    {
                        buckets.insert(crate::partition::partition_of(
                            &bytes,
                            crate::partition::PARTITION_BUCKETS,
                        ));
                    }
                }
            }
        }
    }
    if buckets.is_empty() {
        Some(format!("{total}/{total}"))
    } else {
        Some(format!("{}/{}", buckets.len(), total))
    }
}

pub(crate) fn merge_join_is_ordered(
    plan: &Plan,
    equal: &[(Expr, Expr, Collation)],
    left: bool,
) -> bool {
    let ordered_keys: Vec<SortKey> = equal
        .iter()
        .map(|(on_left, on_right, collation)| SortKey {
            expr: if left {
                on_left.clone()
            } else {
                on_right.clone()
            },
            descending: false,
            nulls_first: false,
            collation: *collation,
        })
        .collect();
    if delivers(plan, &ordered_keys) {
        return true;
    }
    let Plan::Sort { keys, .. } = plan else {
        return false;
    };
    keys.len() >= equal.len()
        && keys
            .iter()
            .take(equal.len())
            .zip(equal)
            .all(|(key, (on_left, on_right, collation))| {
                !key.descending
                    && key.collation == *collation
                    && format!("{:?}", key.expr)
                        == format!("{:?}", if left { on_left } else { on_right })
            })
}

fn describe_range(range: &KeyRange) -> String {
    let mut parts = Vec::new();
    if !range.equal.is_empty() {
        parts.push(format!("{} fields equal", range.equal.len()));
    }
    if let Some(prefix) = &range.prefix {
        parts.push(format!("a prefix of {} bytes", prefix.len()));
    }
    if range.low.is_some() || range.high.is_some() {
        parts.push("a range".to_owned());
    }
    parts.join(" and ")
}
