//! Expressions after analysis, and their evaluation.
//!
//! The analyzer resolves every name to a position in the row, every operator
//! to the kind of arithmetic it performs, and every function to its
//! implementation, so evaluation never guesses: it reads values and applies
//! what the analyzer decided. Null propagates as SpydQL defines it: an
//! operator or a function of a null is null, `and` is false as soon as one
//! side is false, `or` is true as soon as one side is true, and a filter keeps
//! a row only when its condition is true.
//!
//! Nothing that a query computes panics: arithmetic is checked, a division by
//! zero is an error, and `like` matches in time proportional to the text and
//! the pattern, however the pattern is written.

use std::cmp::Ordering;
use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;

use chrono::{DateTime, Datelike, TimeZone, Timelike, Utc};
use spyd_core::error::QueryError;
use spyd_core::types::datum::{DataType, Value};
use spyd_core::types::range::{RangeBound, RangeKind, RangeValue};
use spyd_core::{SpydError, SpydResult};

use crate::collation::Collation;
use crate::keys::rescale;
use crate::plan::Plan;
use crate::types::{
    Number, coerce, compare_with, display, equals_with, format_decimal, group_key_with, to_json,
    value_type,
};

/// What an expression needs besides the row: the values bound to the
/// parameters, the time at which the statement started, which every
/// `now()` of the statement returns, and the rows of the queries that enclose
/// the row being computed.
#[derive(Clone, Copy)]
pub struct Context<'a> {
    pub parameters: &'a [Value],
    pub now: i64,
    /// A key derived for deterministic tokenization masks. It is absent in
    /// paths that evaluate expressions outside a database statement.
    pub token_key: Option<[u8; 32]>,
    /// The tenant namespace included in tokenization input.
    pub tenant: Option<u64>,
    /// The rows of the queries that enclose the one being evaluated,
    /// outermost first. A correlated subquery reads them from the end: level
    /// one is the row of the query that names the subquery. The rows are
    /// pushed by [`Subqueries`] when it runs a correlated plan, so an operator
    /// that evaluates an expression never has to know that it is inside one.
    pub outer: &'a [&'a [Value]],
    /// How to run a subquery that reads a row of an enclosing query. It is
    /// absent while a statement holds no such subquery, and in the paths that
    /// evaluate an expression outside a statement, such as the default of a
    /// field.
    pub subqueries: Option<&'a dyn Subqueries>,
}

impl<'a> Context<'a> {
    /// A context for an expression that runs no subquery of its own.
    pub const fn new(parameters: &'a [Value], now: i64) -> Context<'a> {
        Context {
            parameters,
            now,
            token_key: None,
            tenant: None,
            outer: &[],
            subqueries: None,
        }
    }

    /// A copy of this context that carries no enclosing row and no subquery
    /// engine, for an expression that is known to be resolved.
    ///
    /// A thread that evaluates a scan filter needs this: the subquery engine
    /// is not `Sync`, and a scan filter cannot reach it, because every
    /// correlated subquery in a plan has already been rewritten into a join.
    /// The row of the enclosing query `level` queries out, one being the
    /// query that names the subquery being computed.
    pub fn outer_row(&self, level: usize) -> Option<&'a [Value]> {
        let index = self.outer.len().checked_sub(level)?;
        self.outer.get(index).copied()
    }
}

impl fmt::Debug for Context<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Context")
            .field("parameters", &self.parameters.len())
            .field("now", &self.now)
            .field("outer", &self.outer.len())
            .finish_non_exhaustive()
    }
}

/// Runs the plan of a subquery that reads a row of an enclosing query.
///
/// Such a subquery cannot be resolved before the outer plan runs, because its
/// value changes with the row that it reads. The analyzer therefore keeps the
/// plan inside the expression, and every evaluation goes through this trait,
/// which bounds the work and remembers what it computed for a row.
pub trait Subqueries {
    /// Whether `plan` has a row, for the row `row` of the enclosing query.
    fn exists(&self, id: u32, plan: &Plan, outer: &[&[Value]], row: &[Value]) -> SpydResult<bool>;

    /// The only value that `plan` returns, or null when it returns no row.
    fn value(&self, id: u32, plan: &Plan, outer: &[&[Value]], row: &[Value]) -> SpydResult<Value>;

    /// Whether `operand` is one of the values of `plan`, with the null
    /// semantics of `in`: a null on either side makes the answer unknown. The
    /// comparison uses `collation`, so that a nocase operand finds every
    /// value that differs from it only in case.
    #[allow(clippy::too_many_arguments)]
    fn membership(
        &self,
        id: u32,
        plan: &Plan,
        outer: &[&[Value]],
        row: &[Value],
        operand: &Value,
        negated: bool,
        collation: Collation,
    ) -> SpydResult<Value>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompareOp {
    Equal,
    NotEqual,
    Less,
    LessEqual,
    Greater,
    GreaterEqual,
}

impl CompareOp {
    pub(crate) fn holds(self, order: Ordering) -> bool {
        match self {
            CompareOp::Equal => order == Ordering::Equal,
            CompareOp::NotEqual => order != Ordering::Equal,
            CompareOp::Less => order == Ordering::Less,
            CompareOp::LessEqual => order != Ordering::Greater,
            CompareOp::Greater => order == Ordering::Greater,
            CompareOp::GreaterEqual => order != Ordering::Less,
        }
    }

    /// The operator that holds when the operands are swapped.
    pub fn flipped(self) -> CompareOp {
        match self {
            CompareOp::Less => CompareOp::Greater,
            CompareOp::LessEqual => CompareOp::GreaterEqual,
            CompareOp::Greater => CompareOp::Less,
            CompareOp::GreaterEqual => CompareOp::LessEqual,
            other => other,
        }
    }

    pub fn symbol(self) -> &'static str {
        match self {
            CompareOp::Equal => "==",
            CompareOp::NotEqual => "!=",
            CompareOp::Less => "<",
            CompareOp::LessEqual => "<=",
            CompareOp::Greater => ">",
            CompareOp::GreaterEqual => ">=",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArithmeticOp {
    Add,
    Subtract,
    Multiply,
    Divide,
    Remainder,
}

impl ArithmeticOp {
    pub fn symbol(self) -> &'static str {
        match self {
            ArithmeticOp::Add => "+",
            ArithmeticOp::Subtract => "-",
            ArithmeticOp::Multiply => "*",
            ArithmeticOp::Divide => "/",
            ArithmeticOp::Remainder => "%",
        }
    }
}

/// The arithmetic that an operator performs, decided by the analyzer from
/// the types of its operands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Arithmetic {
    /// Signed integers, with an `i64` result.
    Signed,
    /// Unsigned integers, with a `u64` result.
    Unsigned,
    /// Floats, with an `f64` result.
    Float,
    /// Decimals, with a result of the given scale.
    Decimal { scale: u8 },
}

/// The largest scale that the result of a decimal division takes.
pub const DIVISION_SCALE: u8 = 12;

/// A function that the analyzer resolved.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Function {
    Now,
    Lower,
    Upper,
    Length,
    Trim,
    TrimStart,
    TrimEnd,
    Substring,
    Left,
    Right,
    Concat,
    Replace,
    StartsWith,
    EndsWith,
    Contains,
    Domain,
    /// Deterministic keyed pseudonymization for masking.
    Tokenize,
    Abs,
    /// Apply signed deltas in order, requiring each intermediate balance to fit.
    BalanceDelta,
    Round,
    Floor,
    Ceil,
    Sqrt,
    Power,
    Greatest,
    Least,
    Coalesce,
    NullIf,
    /// The start of the unit of time that holds the instant.
    Truncate(TimeUnit),
    /// The start of the interval-width bucket that holds the instant.
    TimeBucket,
    /// A field of an instant, such as its hour of the day.
    Extract(TimeField),
    /// A JSON value at a dot-separated path.
    JsonGet,
    /// A JSON value rendered as text.
    JsonText,
    /// Euclidean distance between two vectors.
    VectorDistance,
    /// Cosine similarity between two vectors.
    VectorSimilarity,
    /// Great-circle distance between two geo points, in metres.
    GeoDistance,
    /// Whether a geo point is inside a latitude and longitude box.
    GeoWithin,
    /// Whether a polygon contains a latitude and longitude point.
    GeoContains,
    /// Whether a geo point is within a distance, in metres, of a centre.
    GeoRadius,
    /// Whether a row is among the `k` rows of a collection nearest to a point.
    /// The scan that reads a geo index, or the whole collection, decides it; a
    /// call that no scan turned into its access path is an error rather than a
    /// condition that a row could evaluate alone.
    GeoNear,
    /// Number of elements in an array.
    ArrayLength,
    /// Whether an array holds a value.
    ArrayContains,
    /// The range with the given bounds, of the given kind: `int8range(1, 10)`.
    RangeMake(RangeKind),
    /// Whether a range holds a value: `range_contains(range, value)`.
    RangeContains,
    /// Whether two ranges of one kind share a value: `range_overlaps(a, b)`.
    RangeOverlaps,
    /// The lower bound of a range, or null when it has none.
    RangeLower,
    /// The upper bound of a range, or null when it has none.
    RangeUpper,
    /// Whether a range holds no value.
    RangeEmpty,
    /// The value of an hstore key.
    HstoreGet,
    /// Whether an hstore holds a key.
    HstoreHasKey,
    /// The keys of an hstore.
    HstoreKeys,
    /// The values of an hstore.
    HstoreValues,
    /// Whether a text contains a token.
    ContainsToken,
    /// Whether every term of a query appears in a text.
    Match,
    /// The BM25 score of a row for a full-text query. It is computed by the
    /// scan that reads the index, and it can only order that scan.
    Score,
    /// Whether a row is among the nearest rows of a collection to a vector.
    /// The scan that reads a vector index, or the whole collection, decides
    /// it; a call that no scan turned into its access path is an error
    /// rather than a condition that a row could evaluate alone.
    Nearest,
    /// `highlight(text, query)` marks the terms of `query` in `text` with
    /// `<em>`, for a search result that shows why it matched.
    Highlight,
    /// `highlight(text, query, before, after)` marks them with the given
    /// markup.
    HighlightWith,
    /// `snippet(text, query, characters)` returns the part of `text` around
    /// the first match, cut to `characters`.
    Snippet,
    /// `vector_dot(a, b)`: the dot product of two vectors.
    VectorDot,
    /// `vector_norm(a)`: the L2 norm of a vector.
    VectorNorm,
    /// `vector_normalize(a)`: the vector scaled to unit length.
    VectorNormalize,
    /// `vector_centroid(a, b, ...)`: the element-wise mean of the vectors.
    VectorCentroid,
    /// `ml_score(json, field, ...)`: the score of a model in its JSON form
    /// over the named fields of the row.
    MlScore,
    /// `ml_class(json, field, ...)`: the class a logistic model assigns.
    MlClass,
    /// `should_match(text, query, min_should_match)` requires at least `min_should_match`
    /// positive clauses of `query` to match.
    ShouldMatch,
    /// `multi_match(query, field1, boost1, ...)` searches across weighted text fields.
    MultiMatch,
    /// `multi_score(query, field1, boost1, ...)` scores across weighted text fields.
    MultiScore,
    /// `fuzzy_match(text, query [, max_distance])` matches with typo tolerance.
    FuzzyMatch,
    /// `phrase_match(text, phrase [, slop])` matches ordered/slop phrases.
    PhraseMatch,
    /// `highlight_natural(text, query)` marks natural/fuzzy/prefix/phrase matches with `<em>`.
    HighlightNatural,
    /// `highlight_natural(text, query, before, after)` marks natural matches with custom tags.
    HighlightNaturalWith,
    /// `snippet_natural(text, query, characters)` cuts a contextual window around natural matches.
    SnippetNatural,
    /// `highlight_partial(text, query)` marks exact/stem/prefix/substring/wildcard hits with `<em>`.
    HighlightPartial,
    /// `highlight_partial(text, query, before, after)` marks partial matches with custom tags.
    HighlightPartialWith,
    /// `snippet_partial(text, query, characters)` cuts a contextual window around partial matches.
    SnippetPartial,
    /// `synonym_match(text, query, rules)` matches using `a => b, c` synonym expansion rules.
    SynonymMatch,
    /// `rrf(rank1, rank2 [, k])`: Reciprocal Rank Fusion over two candidate ranks.
    Rrf,
    /// `hybrid_score(text_score, vector_sim [, alpha])`: normalized weighted hybrid fusion score.
    HybridScore,
    /// `partial_match(text, query)` matches exact/stem, edge-prefix, substring infix, and wildcards.
    PartialMatch,
    /// `partial_score(text, query)` computes tiered relevance across exact/stem, prefix, and infix.
    PartialScore,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimeUnit {
    Second,
    Minute,
    Hour,
    Day,
    Week,
    Month,
    Year,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimeField {
    Year,
    Month,
    Day,
    Hour,
    Minute,
    Second,
    DayOfWeek,
    DayOfYear,
    Epoch,
}

/// An analyzed expression.
#[derive(Debug, Clone)]
pub enum Expr {
    Literal(Value),
    /// The value at a position of the input row, and the collation of the
    /// column that it reads. The position alone does not say how a text
    /// compares, and every comparison, sort, and group key of the row needs
    /// it, so the expression carries it from the catalog to the executor.
    Column {
        position: usize,
        collation: Collation,
    },
    /// The value at a position of a row of an enclosing query: `level` rows
    /// out, one being the row of the query that names the subquery that reads
    /// it. A statement that holds no correlated subquery never produces one.
    OuterColumn {
        level: usize,
        position: usize,
        collation: Collation,
    },
    /// The value bound to a parameter, by its position among the parameters.
    Parameter(usize),
    Not(Box<Expr>),
    Negate(Box<Expr>, Arithmetic),
    And(Vec<Expr>),
    Or(Vec<Expr>),
    Compare {
        op: CompareOp,
        left: Box<Expr>,
        right: Box<Expr>,
        /// How two texts compare: the collation of the columns that the
        /// comparison reads, and `binary` when it reads none.
        collation: Collation,
    },
    Arithmetic {
        op: ArithmeticOp,
        kind: Arithmetic,
        left: Box<Expr>,
        right: Box<Expr>,
    },
    /// An instant moved by an interval of microseconds.
    Shift {
        instant: Box<Expr>,
        interval: Box<Expr>,
        subtract: bool,
        /// Whether the instant is a date, which stays a date.
        date: bool,
    },
    /// The interval between two instants, in microseconds.
    Between2Instants {
        left: Box<Expr>,
        right: Box<Expr>,
    },
    IsNull {
        operand: Box<Expr>,
        negated: bool,
    },
    InList {
        operand: Box<Expr>,
        list: Vec<Expr>,
        negated: bool,
        collation: Collation,
    },
    Between {
        operand: Box<Expr>,
        low: Box<Expr>,
        high: Box<Expr>,
        negated: bool,
        collation: Collation,
    },
    Like {
        operand: Box<Expr>,
        pattern: Box<Expr>,
        negated: bool,
        /// The pattern, compiled once when it is a constant.
        compiled: Option<Arc<LikePattern>>,
    },
    Call {
        function: Function,
        arguments: Vec<Expr>,
    },
    Cast {
        operand: Box<Expr>,
        target: DataType,
    },
    /// `<expr> collate binary|nocase`: the value of the operand, with the
    /// collation that comparisons, sorts, and group keys use.
    Collate {
        operand: Box<Expr>,
        collation: Collation,
    },
    Case {
        operand: Option<Box<Expr>>,
        branches: Vec<(Expr, Expr)>,
        otherwise: Option<Box<Expr>>,
        /// How the subject of a simple `case` compares with each branch.
        collation: Collation,
    },
    Array(Vec<Expr>),
    Object(Vec<(String, Expr)>),
    /// A member or an element of a document.
    Member {
        operand: Box<Expr>,
        member: Member,
    },
    /// `operand [not] in (<subquery>)`, before the subquery is resolved.
    InSubquery {
        operand: Box<Expr>,
        set: Box<Plan>,
        negated: bool,
        /// Which subquery this is, so that the values computed for a row of
        /// the enclosing query can be remembered.
        id: u32,
        /// Whether the subquery reads a row of an enclosing query. Such a
        /// subquery is run for every outer row; the others are resolved once,
        /// before the statement runs.
        correlated: bool,
        collation: Collation,
    },
    /// The values of a resolved `in` subquery, as keys that compare like the
    /// values that `group_key` stores.
    InValues {
        operand: Box<Expr>,
        values: Arc<HashSet<Vec<u8>>>,
        has_null: bool,
        negated: bool,
        collation: Collation,
    },
    /// The values of a resolved `in` subquery that did not fit in the query
    /// memory budget and live in a bucketed spill file.
    InSpilled {
        operand: Box<Expr>,
        keys: Arc<crate::subquery::SpilledSet>,
        has_null: bool,
        negated: bool,
        collation: Collation,
    },
    /// `exists (<subquery>)`, before the subquery is resolved.
    Exists {
        plan: Box<Plan>,
        id: u32,
        correlated: bool,
    },
    /// `(<subquery>)` as a value, before the subquery is resolved.
    Scalar {
        plan: Box<Plan>,
        id: u32,
        correlated: bool,
    },
    /// Call to a typed/procedural/WebAssembly user-defined scalar function.
    UserScalarCall {
        name: String,
        body: Arc<crate::udf_exec::UserScalarBody>,
        arguments: Vec<Expr>,
    },
}

#[derive(Debug, Clone)]
pub enum Member {
    Key(String),
    Index(Box<Expr>),
}

fn error(message: impl Into<String>) -> SpydError {
    QueryError::TypeError(message.into()).into()
}

fn overflow(op: &str) -> SpydError {
    error(format!("the result of `{op}` is out of range"))
}

impl Expr {
    /// The collation of the values that the expression returns.
    ///
    /// A column has the collation of the field that it reads, and every other
    /// expression is `binary`: a computed value, such as `lower(name)`, is a
    /// new text rather than a value of the field, and comparing it does not
    /// fold a case that the function did not fold itself.
    pub fn collation(&self) -> Collation {
        match self {
            Expr::Column { collation, .. }
            | Expr::OuterColumn { collation, .. }
            | Expr::Collate { collation, .. } => *collation,
            _ => Collation::Binary,
        }
    }

    /// Whether the expression reads neither the row nor a parameter, so
    /// that it can be computed once.
    pub fn is_constant(&self) -> bool {
        let mut constant = true;
        self.visit(&mut |expr| {
            if matches!(
                expr,
                Expr::Column { .. }
                    | Expr::OuterColumn { .. }
                    | Expr::Parameter(_)
                    | Expr::InSubquery { .. }
                    | Expr::Exists { .. }
                    | Expr::Scalar { .. }
                    | Expr::UserScalarCall { .. }
            ) {
                constant = false;
            }
        });
        constant
    }

    /// Whether the expression reads the row.
    pub fn reads_row(&self) -> bool {
        let mut reads = false;
        self.visit(&mut |expr| {
            if matches!(expr, Expr::Column { .. } | Expr::OuterColumn { .. }) {
                reads = true;
            }
        });
        reads
    }

    /// The positions of the row that the expression reads.
    pub fn columns(&self, out: &mut Vec<usize>) {
        self.visit(&mut |expr| {
            if let Expr::Column { position, .. } = expr
                && !out.contains(position)
            {
                out.push(*position);
            }
        });
    }

    /// Call `visit` on this expression and every expression inside it.
    pub fn visit(&self, visit: &mut impl FnMut(&Expr)) {
        visit(self);
        match self {
            Expr::Literal(_)
            | Expr::Column { .. }
            | Expr::OuterColumn { .. }
            | Expr::Parameter(_) => {}
            Expr::Not(operand) | Expr::Negate(operand, _) => operand.visit(visit),
            Expr::And(operands) | Expr::Or(operands) | Expr::Array(operands) => {
                operands.iter().for_each(|operand| operand.visit(visit));
            }
            Expr::Call { arguments, .. } | Expr::UserScalarCall { arguments, .. } => {
                arguments.iter().for_each(|argument| argument.visit(visit))
            }
            Expr::Compare { left, right, .. }
            | Expr::Arithmetic { left, right, .. }
            | Expr::Between2Instants { left, right } => {
                left.visit(visit);
                right.visit(visit);
            }
            Expr::Shift {
                instant, interval, ..
            } => {
                instant.visit(visit);
                interval.visit(visit);
            }
            Expr::IsNull { operand, .. } | Expr::Cast { operand, .. } => operand.visit(visit),
            Expr::Collate { operand, .. } => operand.visit(visit),
            Expr::InSubquery { operand, .. }
            | Expr::InValues { operand, .. }
            | Expr::InSpilled { operand, .. } => operand.visit(visit),
            Expr::Exists { .. } | Expr::Scalar { .. } => {}
            Expr::InList { operand, list, .. } => {
                operand.visit(visit);
                list.iter().for_each(|item| item.visit(visit));
            }
            Expr::Between {
                operand, low, high, ..
            } => {
                operand.visit(visit);
                low.visit(visit);
                high.visit(visit);
            }
            Expr::Like {
                operand, pattern, ..
            } => {
                operand.visit(visit);
                pattern.visit(visit);
            }
            Expr::Case {
                operand,
                branches,
                otherwise,
                ..
            } => {
                if let Some(operand) = operand {
                    operand.visit(visit);
                }
                for (condition, result) in branches {
                    condition.visit(visit);
                    result.visit(visit);
                }
                if let Some(otherwise) = otherwise {
                    otherwise.visit(visit);
                }
            }
            Expr::Object(entries) => entries.iter().for_each(|(_, value)| value.visit(visit)),
            Expr::Member { operand, member } => {
                operand.visit(visit);
                if let Member::Index(index) = member {
                    index.visit(visit);
                }
            }
        }
    }

    /// Replace every column position with the one that `map` gives for it.
    ///
    /// The collation of a column is a property of the field that it reads, so
    /// it does not change when the position does.
    pub fn remap_columns(&mut self, map: &impl Fn(usize) -> usize) {
        self.visit_mut(&mut |expr| {
            if let Expr::Column { position, .. } = expr {
                *position = map(*position);
            }
        });
    }

    pub(crate) fn visit_mut(&mut self, visit: &mut impl FnMut(&mut Expr)) {
        visit(self);
        self.visit_children_mut(visit);
    }

    /// The expressions directly inside this one.
    pub(crate) fn children_mut(&mut self) -> Vec<&mut Expr> {
        let mut children: Vec<&mut Expr> = Vec::new();
        match self {
            Expr::Literal(_)
            | Expr::Column { .. }
            | Expr::OuterColumn { .. }
            | Expr::Parameter(_)
            | Expr::Exists { .. }
            | Expr::Scalar { .. } => {}
            Expr::Not(operand) | Expr::Negate(operand, _) => children.push(operand),
            Expr::And(operands) | Expr::Or(operands) | Expr::Array(operands) => {
                children.extend(operands.iter_mut())
            }
            Expr::Call { arguments, .. } | Expr::UserScalarCall { arguments, .. } => {
                children.extend(arguments.iter_mut())
            }
            Expr::Compare { left, right, .. }
            | Expr::Arithmetic { left, right, .. }
            | Expr::Between2Instants { left, right } => {
                children.push(left);
                children.push(right);
            }
            Expr::Shift {
                instant, interval, ..
            } => {
                children.push(instant);
                children.push(interval);
            }
            Expr::IsNull { operand, .. } | Expr::Cast { operand, .. } => children.push(operand),
            Expr::Collate { operand, .. } => children.push(operand),
            Expr::InSubquery { operand, .. }
            | Expr::InValues { operand, .. }
            | Expr::InSpilled { operand, .. } => children.push(operand),
            Expr::InList { operand, list, .. } => {
                children.push(operand);
                children.extend(list.iter_mut());
            }
            Expr::Between {
                operand, low, high, ..
            } => {
                children.push(operand);
                children.push(low);
                children.push(high);
            }
            Expr::Like {
                operand, pattern, ..
            } => {
                children.push(operand);
                children.push(pattern);
            }
            Expr::Case {
                operand,
                branches,
                otherwise,
                ..
            } => {
                if let Some(operand) = operand {
                    children.push(operand);
                }
                for (condition, result) in branches {
                    children.push(condition);
                    children.push(result);
                }
                if let Some(otherwise) = otherwise {
                    children.push(otherwise);
                }
            }
            Expr::Object(entries) => children.extend(entries.iter_mut().map(|(_, value)| value)),
            Expr::Member { operand, member } => {
                children.push(operand);
                if let Member::Index(index) = member {
                    children.push(index);
                }
            }
        }
        children
    }

    /// Call `visit` on the expressions directly inside this one, without
    /// visiting this expression itself.
    pub(crate) fn visit_children_mut(&mut self, visit: &mut impl FnMut(&mut Expr)) {
        match self {
            Expr::Literal(_)
            | Expr::Column { .. }
            | Expr::OuterColumn { .. }
            | Expr::Parameter(_) => {}
            Expr::Not(operand) | Expr::Negate(operand, _) => operand.visit_mut(visit),
            Expr::And(operands) | Expr::Or(operands) | Expr::Array(operands) => {
                operands
                    .iter_mut()
                    .for_each(|operand| operand.visit_mut(visit));
            }
            Expr::Call { arguments, .. } | Expr::UserScalarCall { arguments, .. } => {
                arguments
                    .iter_mut()
                    .for_each(|argument| argument.visit_mut(visit));
            }
            Expr::Compare { left, right, .. }
            | Expr::Arithmetic { left, right, .. }
            | Expr::Between2Instants { left, right } => {
                left.visit_mut(visit);
                right.visit_mut(visit);
            }
            Expr::Shift {
                instant, interval, ..
            } => {
                instant.visit_mut(visit);
                interval.visit_mut(visit);
            }
            Expr::IsNull { operand, .. } | Expr::Cast { operand, .. } => operand.visit_mut(visit),
            Expr::Collate { operand, .. } => operand.visit_mut(visit),
            Expr::InSubquery { operand, .. }
            | Expr::InValues { operand, .. }
            | Expr::InSpilled { operand, .. } => operand.visit_mut(visit),
            Expr::Exists { .. } | Expr::Scalar { .. } => {}
            Expr::InList { operand, list, .. } => {
                operand.visit_mut(visit);
                list.iter_mut().for_each(|item| item.visit_mut(visit));
            }
            Expr::Between {
                operand, low, high, ..
            } => {
                operand.visit_mut(visit);
                low.visit_mut(visit);
                high.visit_mut(visit);
            }
            Expr::Like {
                operand, pattern, ..
            } => {
                operand.visit_mut(visit);
                pattern.visit_mut(visit);
            }
            Expr::Case {
                operand,
                branches,
                otherwise,
                ..
            } => {
                if let Some(operand) = operand {
                    operand.visit_mut(visit);
                }
                for (condition, result) in branches {
                    condition.visit_mut(visit);
                    result.visit_mut(visit);
                }
                if let Some(otherwise) = otherwise {
                    otherwise.visit_mut(visit);
                }
            }
            Expr::Object(entries) => entries
                .iter_mut()
                .for_each(|(_, value)| value.visit_mut(visit)),
            Expr::Member { operand, member } => {
                operand.visit_mut(visit);
                if let Member::Index(index) = member {
                    index.visit_mut(visit);
                }
            }
        }
    }

    /// Whether the condition holds for `row`: true, and not false or null.
    ///
    /// A value that is neither true, false, nor null is an error rather than a
    /// false condition. A parameter whose value the analyzer could not type
    /// would otherwise make a filter silently match nothing, which looks like
    /// an empty result and hides the mistake.
    pub fn holds(&self, row: &[Value], context: &Context<'_>) -> SpydResult<bool> {
        match self.eval(row, context)? {
            Value::Bool(value) => Ok(value),
            Value::Null => Ok(false),
            other => Err(error(format!(
                "a condition is true or false, found {}",
                value_type(&other)
            ))),
        }
    }

    /// The value of the expression for `row`.
    pub fn eval(&self, row: &[Value], context: &Context<'_>) -> SpydResult<Value> {
        Ok(match self {
            Expr::Literal(value) => value.clone(),
            Expr::Column { position, .. } => row
                .get(*position)
                .cloned()
                .ok_or_else(|| SpydError::Internal(format!("the row has no column {position}")))?,
            Expr::OuterColumn {
                level, position, ..
            } => context
                .outer_row(*level)
                .and_then(|row| row.get(*position))
                .cloned()
                .ok_or_else(|| {
                    SpydError::Internal(format!(
                        "a correlated subquery read column {position} of a row {level} queries \
                         out, which is not there"
                    ))
                })?,
            Expr::Parameter(index) => context
                .parameters
                .get(*index)
                .cloned()
                .ok_or_else(|| SpydError::Internal(format!("parameter {index} is not bound")))?,
            Expr::Not(operand) => match operand.eval(row, context)? {
                Value::Bool(value) => Value::Bool(!value),
                Value::Null => Value::Null,
                other => {
                    return Err(error(format!(
                        "`not` needs a bool, found {}",
                        display(&other)
                    )));
                }
            },
            Expr::Negate(operand, kind) => negate_value(&operand.eval(row, context)?, *kind)?,
            Expr::And(operands) => {
                let mut unknown = false;
                for operand in operands {
                    match operand.eval(row, context)? {
                        Value::Bool(false) => return Ok(Value::Bool(false)),
                        Value::Bool(true) => {}
                        Value::Null => unknown = true,
                        other => {
                            return Err(error(format!(
                                "`and` needs bools, found {}",
                                value_type(&other)
                            )));
                        }
                    }
                }
                if unknown {
                    Value::Null
                } else {
                    Value::Bool(true)
                }
            }
            Expr::Or(operands) => {
                let mut unknown = false;
                for operand in operands {
                    match operand.eval(row, context)? {
                        Value::Bool(true) => return Ok(Value::Bool(true)),
                        Value::Bool(false) => {}
                        Value::Null => unknown = true,
                        other => {
                            return Err(error(format!(
                                "`or` needs bools, found {}",
                                value_type(&other)
                            )));
                        }
                    }
                }
                if unknown {
                    Value::Null
                } else {
                    Value::Bool(false)
                }
            }
            Expr::Compare {
                op,
                left,
                right,
                collation,
            } => {
                let (left, right) = (left.eval(row, context)?, right.eval(row, context)?);
                match compare_with(*collation, &left, &right) {
                    Some(order) => Value::Bool(op.holds(order)),
                    None => Value::Null,
                }
            }
            Expr::Arithmetic {
                op,
                kind,
                left,
                right,
            } => arithmetic(
                *op,
                *kind,
                &left.eval(row, context)?,
                &right.eval(row, context)?,
            )?,
            Expr::Shift {
                instant,
                interval,
                subtract,
                date,
            } => {
                let (instant, interval) =
                    (instant.eval(row, context)?, interval.eval(row, context)?);
                shift(&instant, &interval, *subtract, *date)?
            }
            Expr::Between2Instants { left, right } => {
                match (
                    instant_of(&left.eval(row, context)?),
                    instant_of(&right.eval(row, context)?),
                ) {
                    (Some(a), Some(b)) => {
                        Value::I64(a.checked_sub(b).ok_or_else(|| overflow("-"))?)
                    }
                    _ => Value::Null,
                }
            }
            Expr::IsNull { operand, negated } => {
                Value::Bool(matches!(operand.eval(row, context)?, Value::Null) != *negated)
            }
            Expr::InList {
                operand,
                list,
                negated,
                collation,
            } => {
                let value = operand.eval(row, context)?;
                if let Value::Null = value {
                    return Ok(Value::Null);
                }
                let mut unknown = false;
                let mut found = false;
                for item in list {
                    match equals_with(*collation, &value, &item.eval(row, context)?) {
                        Some(true) => {
                            found = true;
                            break;
                        }
                        Some(false) => {}
                        None => unknown = true,
                    }
                }
                if found {
                    Value::Bool(!negated)
                } else if unknown {
                    Value::Null
                } else {
                    Value::Bool(*negated)
                }
            }
            Expr::Between {
                operand,
                low,
                high,
                negated,
                collation,
            } => {
                let value = operand.eval(row, context)?;
                let low = compare_with(*collation, &value, &low.eval(row, context)?)
                    .map(|order| order != Ordering::Less);
                let high = compare_with(*collation, &value, &high.eval(row, context)?)
                    .map(|order| order != Ordering::Greater);
                let inside = match (low, high) {
                    (Some(false), _) | (_, Some(false)) => Some(false),
                    (Some(true), Some(true)) => Some(true),
                    _ => None,
                };
                match inside {
                    Some(inside) => Value::Bool(inside != *negated),
                    None => Value::Null,
                }
            }
            Expr::Like {
                operand,
                pattern,
                negated,
                compiled,
            } => {
                let value = operand.eval(row, context)?;
                let Some(text) = text_of(&value) else {
                    return if value.is_null() {
                        Ok(Value::Null)
                    } else {
                        Err(error(format!(
                            "`like` matches strings, found {}",
                            value_type(&value)
                        )))
                    };
                };
                let matched = match compiled {
                    Some(compiled) => compiled.matches(text),
                    None => match pattern.eval(row, context)? {
                        Value::Null => return Ok(Value::Null),
                        pattern => {
                            let pattern = text_of(&pattern).ok_or_else(|| {
                                error(format!(
                                    "the pattern of `like` is a string, found {}",
                                    value_type(&pattern)
                                ))
                            })?;
                            LikePattern::compile(pattern).matches(text)
                        }
                    },
                };
                Value::Bool(matched != *negated)
            }
            Expr::Call {
                function,
                arguments,
            } => {
                let mut values = Vec::with_capacity(arguments.len());
                let mut collation = Collation::Binary;
                for argument in arguments {
                    collation = collation.combine(argument.collation());
                    values.push(argument.eval(row, context)?);
                }
                call(*function, arguments, &values, collation, context)?
            }
            Expr::Cast { operand, target } => cast(&operand.eval(row, context)?, target)?,
            Expr::Collate { operand, .. } => operand.eval(row, context)?,
            Expr::Case {
                operand,
                branches,
                otherwise,
                collation,
            } => {
                let subject = match operand {
                    Some(operand) => Some(operand.eval(row, context)?),
                    None => None,
                };
                for (condition, result) in branches {
                    let chosen = match &subject {
                        Some(subject) => {
                            equals_with(*collation, subject, &condition.eval(row, context)?)
                                == Some(true)
                        }
                        None => condition.holds(row, context)?,
                    };
                    if chosen {
                        return result.eval(row, context);
                    }
                }
                match otherwise {
                    Some(otherwise) => otherwise.eval(row, context)?,
                    None => Value::Null,
                }
            }
            Expr::Array(items) => {
                let mut array = Vec::with_capacity(items.len());
                for item in items {
                    array.push(to_json(&item.eval(row, context)?));
                }
                Value::Json(serde_json::Value::Array(array))
            }
            Expr::Object(entries) => {
                let mut object = serde_json::Map::with_capacity(entries.len());
                for (key, value) in entries {
                    object.insert(key.clone(), to_json(&value.eval(row, context)?));
                }
                Value::Json(serde_json::Value::Object(object))
            }
            Expr::Member { operand, member } => {
                let operand = operand.eval(row, context)?;
                if let (Value::Array(items), Member::Index(index)) = (&operand, member) {
                    let index = index.eval(row, context)?;
                    let index = match Number::of(&index) {
                        Some(Number::Integer(index)) if index >= 1 => usize::try_from(index).ok(),
                        _ => None,
                    };
                    return Ok(index
                        .and_then(|index| items.get(index - 1).cloned())
                        .unwrap_or(Value::Null));
                }
                let document = match operand {
                    Value::Json(document) => document,
                    _ => return Ok(Value::Null),
                };
                let found = match member {
                    Member::Key(key) => document.get(key),
                    Member::Index(index) => match index.eval(row, context)? {
                        Value::String(key) | Value::Text(key) => document.get(key.as_ref()),
                        other => match Number::of(&other) {
                            Some(Number::Integer(index)) if index >= 0 => usize::try_from(index)
                                .ok()
                                .and_then(|index| document.get(index)),
                            _ => None,
                        },
                    },
                };
                match found {
                    None | Some(serde_json::Value::Null) => Value::Null,
                    Some(serde_json::Value::Bool(value)) => Value::Bool(*value),
                    Some(serde_json::Value::String(text)) => Value::Text(Arc::from(text.as_str())),
                    Some(serde_json::Value::Number(number)) => match number.as_i64() {
                        Some(integer) => Value::I64(integer),
                        None => number.as_f64().map_or(Value::Null, Value::F64),
                    },
                    Some(other) => Value::Json(other.clone()),
                }
            }
            Expr::InValues {
                operand,
                values,
                has_null,
                negated,
                collation,
            } => {
                let value = operand.eval(row, context)?;
                if value.is_null() {
                    return Ok(Value::Null);
                }
                let mut key = Vec::new();
                group_key_with(&mut key, &value, *collation);
                if values.contains(&key) {
                    Value::Bool(!*negated)
                } else if *has_null {
                    Value::Null
                } else {
                    Value::Bool(*negated)
                }
            }
            Expr::InSpilled {
                operand,
                keys,
                has_null,
                negated,
                collation,
            } => {
                let value = operand.eval(row, context)?;
                if value.is_null() {
                    return Ok(Value::Null);
                }
                let mut key = Vec::new();
                group_key_with(&mut key, &value, *collation);
                if keys.contains(&key)? {
                    Value::Bool(!*negated)
                } else if *has_null {
                    Value::Null
                } else {
                    Value::Bool(*negated)
                }
            }
            Expr::InSubquery {
                operand,
                set,
                negated,
                id,
                collation,
                ..
            } => {
                let value = operand.eval(row, context)?;
                let subqueries = context.subqueries.ok_or_else(|| {
                    SpydError::Internal(
                        "a subquery reached evaluation without a statement to run it in".to_owned(),
                    )
                })?;
                subqueries.membership(*id, set, context.outer, row, &value, *negated, *collation)?
            }
            Expr::Exists { plan, id, .. } => {
                let subqueries = context.subqueries.ok_or_else(|| {
                    SpydError::Internal(
                        "a subquery reached evaluation without a statement to run it in".to_owned(),
                    )
                })?;
                Value::Bool(subqueries.exists(*id, plan, context.outer, row)?)
            }
            Expr::Scalar { plan, id, .. } => {
                let subqueries = context.subqueries.ok_or_else(|| {
                    SpydError::Internal(
                        "a subquery reached evaluation without a statement to run it in".to_owned(),
                    )
                })?;
                subqueries.value(*id, plan, context.outer, row)?
            }
            Expr::UserScalarCall {
                body, arguments, ..
            } => {
                let mut arg_values = Vec::with_capacity(arguments.len());
                for arg in arguments {
                    arg_values.push(arg.eval(row, context)?);
                }
                crate::udf_exec::eval_user_scalar(body, &arg_values, context.now)?
            }
        })
    }
}

// ------------------------------------------------------------- arithmetic

pub(crate) fn negate_value(value: &Value, kind: Arithmetic) -> SpydResult<Value> {
    if let Value::Null = value {
        return Ok(Value::Null);
    }
    arithmetic(ArithmeticOp::Subtract, kind, &Value::I64(0), value)
}

fn integer_of(number: Number) -> Option<i128> {
    match number {
        Number::Integer(integer) => Some(integer),
        _ => None,
    }
}

/// Apply `op` with the arithmetic `kind` that the analyzer chose.
pub(crate) fn arithmetic(
    op: ArithmeticOp,
    kind: Arithmetic,
    left: &Value,
    right: &Value,
) -> SpydResult<Value> {
    if left.is_null() || right.is_null() {
        return Ok(Value::Null);
    }
    let (Some(a), Some(b)) = (Number::of(left), Number::of(right)) else {
        return Err(error(format!(
            "`{}` needs numbers, found {} and {}",
            op.symbol(),
            value_type(left),
            value_type(right)
        )));
    };
    let symbol = op.symbol();
    match kind {
        Arithmetic::Signed | Arithmetic::Unsigned => {
            let (a, b) = (
                integer_of(a).ok_or_else(|| overflow(symbol))?,
                integer_of(b).ok_or_else(|| overflow(symbol))?,
            );
            let result = match op {
                ArithmeticOp::Add => a.checked_add(b),
                ArithmeticOp::Subtract => a.checked_sub(b),
                ArithmeticOp::Multiply => a.checked_mul(b),
                ArithmeticOp::Divide | ArithmeticOp::Remainder if b == 0 => {
                    return Err(error("division by zero"));
                }
                ArithmeticOp::Divide => a.checked_div(b),
                ArithmeticOp::Remainder => a.checked_rem(b),
            }
            .ok_or_else(|| overflow(symbol))?;
            if kind == Arithmetic::Unsigned {
                u64::try_from(result)
                    .map(Value::U64)
                    .map_err(|_| overflow(symbol))
            } else {
                i64::try_from(result)
                    .map(Value::I64)
                    .map_err(|_| overflow(symbol))
            }
        }
        Arithmetic::Float => {
            let (a, b) = (a.to_f64(), b.to_f64());
            let result = match op {
                ArithmeticOp::Add => a + b,
                ArithmeticOp::Subtract => a - b,
                ArithmeticOp::Multiply => a * b,
                ArithmeticOp::Divide | ArithmeticOp::Remainder if b == 0.0 => {
                    return Err(error("division by zero"));
                }
                ArithmeticOp::Divide => a / b,
                ArithmeticOp::Remainder => a % b,
            };
            Ok(Value::F64(result))
        }
        Arithmetic::Decimal { scale } => {
            let (am, ascale) = decimal_parts(a).ok_or_else(|| overflow(symbol))?;
            let (bm, bscale) = decimal_parts(b).ok_or_else(|| overflow(symbol))?;
            let lift = |mantissa: i128, from: u8, to: u8| -> SpydResult<i128> {
                if to >= from {
                    10i128
                        .checked_pow(u32::from(to - from))
                        .and_then(|factor| mantissa.checked_mul(factor))
                        .ok_or_else(|| overflow(symbol))
                } else {
                    Ok(round_division(mantissa, 10i128.pow(u32::from(from - to))))
                }
            };
            let mantissa = match op {
                ArithmeticOp::Add | ArithmeticOp::Subtract | ArithmeticOp::Remainder => {
                    let (x, y) = (lift(am, ascale, scale)?, lift(bm, bscale, scale)?);
                    match op {
                        ArithmeticOp::Add => x.checked_add(y),
                        ArithmeticOp::Subtract => x.checked_sub(y),
                        _ if y == 0 => return Err(error("division by zero")),
                        _ => x.checked_rem(y),
                    }
                    .ok_or_else(|| overflow(symbol))?
                }
                ArithmeticOp::Multiply => {
                    let product = am.checked_mul(bm).ok_or_else(|| overflow(symbol))?;
                    lift(product, ascale + bscale, scale)?
                }
                ArithmeticOp::Divide => {
                    if bm == 0 {
                        return Err(error("division by zero"));
                    }
                    // a / b at `scale` is a × 10^(scale + bscale - ascale) / b.
                    let exponent = i32::from(scale) + i32::from(bscale) - i32::from(ascale);
                    let numerator = if exponent >= 0 {
                        10i128
                            .checked_pow(exponent as u32)
                            .and_then(|factor| am.checked_mul(factor))
                            .ok_or_else(|| overflow(symbol))?
                    } else {
                        round_division(am, 10i128.pow((-exponent) as u32))
                    };
                    round_division(numerator, bm)
                }
            };
            Ok(Value::Decimal { mantissa, scale })
        }
    }
}

fn decimal_parts(number: Number) -> Option<(i128, u8)> {
    match number {
        Number::Integer(integer) => Some((integer, 0)),
        Number::Decimal { mantissa, scale } => Some((mantissa, scale)),
        Number::Float(_) => None,
    }
}

/// `a / b`, rounded half away from zero.
fn round_division(a: i128, b: i128) -> i128 {
    let quotient = a / b;
    let remainder = a % b;
    if remainder.unsigned_abs() * 2 >= b.unsigned_abs() {
        if (a < 0) == (b < 0) {
            quotient + 1
        } else {
            quotient - 1
        }
    } else {
        quotient
    }
}

// ------------------------------------------------------------------ time

const MICROSECONDS_PER_DAY: i64 = 86_400_000_000;

fn instant_of(value: &Value) -> Option<i64> {
    match value {
        Value::Timestamp(micros) => Some(*micros),
        Value::Date(days) => Some(i64::from(*days) * MICROSECONDS_PER_DAY),
        _ => None,
    }
}

fn shift(instant: &Value, interval: &Value, subtract: bool, date: bool) -> SpydResult<Value> {
    let (Some(at), Value::I64(micros)) = (instant_of(instant), interval) else {
        return Ok(Value::Null);
    };
    let moved = if subtract {
        at.checked_sub(*micros)
    } else {
        at.checked_add(*micros)
    }
    .ok_or_else(|| overflow(if subtract { "-" } else { "+" }))?;
    if date {
        i32::try_from(moved.div_euclid(MICROSECONDS_PER_DAY))
            .map(Value::Date)
            .map_err(|_| overflow("+"))
    } else {
        Ok(Value::Timestamp(moved))
    }
}

fn datetime_of(micros: i64) -> SpydResult<DateTime<Utc>> {
    DateTime::from_timestamp_micros(micros).ok_or_else(|| error("the timestamp is out of range"))
}

fn truncate(micros: i64, unit: TimeUnit) -> SpydResult<i64> {
    let fixed = |step: i64| micros.div_euclid(step) * step;
    Ok(match unit {
        TimeUnit::Second => fixed(1_000_000),
        TimeUnit::Minute => fixed(60_000_000),
        TimeUnit::Hour => fixed(3_600_000_000),
        TimeUnit::Day => fixed(MICROSECONDS_PER_DAY),
        TimeUnit::Week => {
            // Weeks start on Monday; the epoch was a Thursday.
            let shifted = micros + 3 * MICROSECONDS_PER_DAY;
            shifted.div_euclid(7 * MICROSECONDS_PER_DAY) * 7 * MICROSECONDS_PER_DAY
                - 3 * MICROSECONDS_PER_DAY
        }
        TimeUnit::Month | TimeUnit::Year => {
            let at = datetime_of(micros)?;
            let month = if unit == TimeUnit::Month {
                at.month()
            } else {
                1
            };
            Utc.with_ymd_and_hms(at.year(), month, 1, 0, 0, 0)
                .single()
                .ok_or_else(|| error("the timestamp is out of range"))?
                .timestamp_micros()
        }
    })
}

fn extract(micros: i64, field: TimeField) -> SpydResult<Value> {
    let at = datetime_of(micros)?;
    Ok(Value::I64(match field {
        TimeField::Year => i64::from(at.year()),
        TimeField::Month => i64::from(at.month()),
        TimeField::Day => i64::from(at.day()),
        TimeField::Hour => i64::from(at.hour()),
        TimeField::Minute => i64::from(at.minute()),
        TimeField::Second => i64::from(at.second()),
        TimeField::DayOfWeek => i64::from(at.weekday().number_from_monday()),
        TimeField::DayOfYear => i64::from(at.ordinal()),
        TimeField::Epoch => micros.div_euclid(1_000_000),
    }))
}

// ------------------------------------------------------------- functions

fn text_of(value: &Value) -> Option<&str> {
    match value {
        Value::String(text) | Value::Text(text) => Some(text),
        _ => None,
    }
}

/// The vector that a value holds.
fn vector(value: &Value) -> SpydResult<&[f32]> {
    match value {
        Value::Vector(values) => Ok(values),
        other => Err(error(format!(
            "a vector function needs a `vector` value, and this is {}",
            display(other)
        ))),
    }
}

fn text(value: String) -> Value {
    Value::Text(Arc::from(value))
}

/// The number of characters of `value` that `n` stands for, clamped to
/// what a string can hold.
fn count_of(value: &Value) -> Option<usize> {
    match Number::of(value)? {
        Number::Integer(integer) => Some(integer.clamp(0, i128::from(u32::MAX)) as usize),
        _ => None,
    }
}

/// The number that a geo argument holds, as the distance and the coordinates
/// of the geo functions take it.
fn number(value: &Value) -> SpydResult<f64> {
    Number::of(value)
        .map(Number::to_f64)
        .ok_or_else(|| error("a geo function needs numbers"))
}

/// The value of a bound of a range of `kind` that `value` names, or `None`
/// when the bound is null, which is unbounded.
fn range_bound(kind: RangeKind, value: &Value) -> SpydResult<Option<i128>> {
    match value {
        Value::Null => Ok(None),
        Value::String(text) | Value::Text(text) => kind.parse_bound(text).map(Some),
        value => {
            let coerced = crate::types::coerce(value, &kind.bound_type())?;
            kind.value_of(&coerced).map(Some).ok_or_else(|| {
                error("the value is not a value of the type of the bounds of the range")
            })
        }
    }
}

/// The value of the bound type of `kind` that `value` stands for.
fn range_bound_value(kind: RangeKind, value: &Value) -> SpydResult<i128> {
    range_bound(kind, value)?.ok_or_else(|| error("a range cannot hold a null value"))
}

fn call(
    function: Function,
    arguments: &[Expr],
    values: &[Value],
    collation: Collation,
    context: &Context<'_>,
) -> SpydResult<Value> {
    // Functions of several values that look past nulls.
    match function {
        Function::Now => return Ok(Value::Timestamp(context.now)),
        Function::BalanceDelta => return crate::delta::evaluate(values),
        Function::Coalesce => {
            return Ok(values
                .iter()
                .find(|value| !matches!(value, Value::Null))
                .cloned()
                .unwrap_or(Value::Null));
        }
        Function::NullIf => {
            return Ok(match equals_with(collation, &values[0], &values[1]) {
                Some(true) => Value::Null,
                _ => values[0].clone(),
            });
        }
        Function::Concat => {
            let mut joined = String::new();
            for value in values {
                if !matches!(value, Value::Null) {
                    joined.push_str(&display(value));
                }
            }
            return Ok(text(joined));
        }
        Function::MlScore | Function::MlClass => {
            if arguments.is_empty() {
                return Err(error("`ml_score` needs a model"));
            }
            let model_text = crate::fulltext::text_of(&values[0]).ok_or_else(|| {
                error("the first argument of `ml_score` must be the text of a model")
            })?;
            let model = crate::ml::Model::parse(model_text)?;
            let mut features = Vec::with_capacity(values.len().saturating_sub(1));
            for value in &values[1..] {
                if matches!(value, Value::Null) {
                    return Err(error(
                        "a model cannot score a row with a null feature; replace it with \
                         `coalesce`",
                    ));
                }
                features.push(Number::of(value).map(|number| number.to_f64()).ok_or_else(
                    || error("`ml_score` reads numbers, and one of its fields is not a number"),
                )?);
            }
            return Ok(if function == Function::MlClass {
                Value::Bool(model.classify(&features)?)
            } else {
                Value::F64(model.score(&features)?)
            });
        }
        Function::MultiMatch | Function::MultiScore => {
            if values.len() < 3 || !(values.len() - 1).is_multiple_of(2) {
                return Err(error(
                    "`multi_match` / `multi_score` requires `(query, field1, boost1, ...)`",
                ));
            }
            if matches!(values[0], Value::Null) {
                return Ok(if function == Function::MultiMatch {
                    Value::Bool(false)
                } else {
                    Value::F64(0.0)
                });
            }
            let query_str = text_of(&values[0])
                .ok_or_else(|| error("the first argument of `multi_match` must be text"))?;
            let Some(parsed) = crate::fulltext::parse_query(query_str)? else {
                return Ok(if function == Function::MultiMatch {
                    Value::Bool(false)
                } else {
                    Value::F64(0.0)
                });
            };
            let mut matched_any = false;
            let mut total_score = 0.0f64;
            for pair in values[1..].chunks_exact(2) {
                if matches!(pair[0], Value::Null) {
                    continue;
                }
                let field_text = text_of(&pair[0])
                    .ok_or_else(|| error("every field in `multi_match` must be text"))?;
                let boost = Number::of(&pair[1])
                    .map(Number::to_f64)
                    .ok_or_else(|| error("every boost weight in `multi_match` must be a number"))?;
                if !boost.is_finite() || boost <= 0.0 || boost > 1000.0 {
                    return Err(error("field boost weights must be finite and in (0, 1000]"));
                }
                let analyzed = crate::fulltext::analyze_rich(field_text);
                let (ok, s) = crate::fulltext::eval_rich_analyzed(&analyzed, &parsed);
                if ok {
                    matched_any = true;
                    total_score += s * boost;
                }
            }
            return Ok(if function == Function::MultiMatch {
                Value::Bool(matched_any)
            } else {
                Value::F64(total_score)
            });
        }
        Function::Rrf => {
            let k = match values.get(2) {
                Some(Value::Null) | None => 60.0,
                Some(v) => Number::of(v)
                    .map(Number::to_f64)
                    .ok_or_else(|| error("`rrf` smoothing constant `k` must be a number"))?,
            };
            if !k.is_finite() || k <= 0.0 {
                return Err(error("`rrf` smoothing constant `k` must be > 0"));
            }
            let mut sum = 0.0f64;
            for rank_val in &values[..2] {
                if matches!(rank_val, Value::Null) {
                    continue;
                }
                let r = Number::of(rank_val)
                    .map(Number::to_f64)
                    .ok_or_else(|| error("`rrf` rank arguments must be numbers"))?;
                if r.is_finite() && r >= 0.0 {
                    sum += 1.0 / (k + r);
                }
            }
            return Ok(Value::F64(sum));
        }
        Function::HybridScore => {
            let alpha = match values.get(2) {
                Some(Value::Null) | None => 0.5,
                Some(v) => Number::of(v)
                    .map(Number::to_f64)
                    .ok_or_else(|| error("`hybrid_score` weight `alpha` must be a number"))?,
            };
            if !alpha.is_finite() || !(0.0..=1.0).contains(&alpha) {
                return Err(error("`hybrid_score` weight `alpha` must be in [0.0, 1.0]"));
            }
            let text_score = if matches!(values[0], Value::Null) {
                0.0
            } else {
                Number::of(&values[0])
                    .map(Number::to_f64)
                    .ok_or_else(|| error("`hybrid_score` text score must be a number"))?
                    .max(0.0)
            };
            let vec_sim = if matches!(values[1], Value::Null) {
                0.0
            } else {
                Number::of(&values[1])
                    .map(Number::to_f64)
                    .ok_or_else(|| error("`hybrid_score` vector similarity must be a number"))?
            };
            let norm_text = text_score / (1.0 + text_score);
            return Ok(Value::F64(alpha * norm_text + (1.0 - alpha) * vec_sim));
        }
        _ => {}
    }
    if values.iter().any(|value| matches!(value, Value::Null)) {
        return Ok(Value::Null);
    }
    let first = &values[0];
    let string = || text_of(first).ok_or_else(|| error("the function needs a string"));
    Ok(match function {
        Function::Lower => text(string()?.to_lowercase()),
        Function::Upper => text(string()?.to_uppercase()),
        Function::Tokenize => {
            let key = context.token_key.as_ref().ok_or_else(|| {
                error("tokenize requires a configured keyring; enable column encryption first")
            })?;
            text(crate::encryption::tokenize_with_key(
                key,
                string()?.as_bytes(),
                context.tenant,
            ))
        }
        Function::Length => Value::I64(string()?.chars().count() as i64),
        Function::ArrayLength => match first {
            Value::Array(items) => Value::I64(items.len() as i64),
            _ => return Err(error("the function needs an array")),
        },
        Function::HstoreGet | Function::HstoreHasKey => {
            let Value::Json(serde_json::Value::Object(object)) = first else {
                return Err(error("the function needs an hstore"));
            };
            let key = text_of(&values[1]).ok_or_else(|| error("the key must be text"))?;
            if function == Function::HstoreHasKey {
                Value::Bool(object.contains_key(key))
            } else {
                match object.get(key) {
                    Some(serde_json::Value::String(value)) => {
                        Value::Text(Arc::from(value.as_str()))
                    }
                    Some(serde_json::Value::Null) | None => Value::Null,
                    _ => Value::Null,
                }
            }
        }
        Function::HstoreKeys | Function::HstoreValues => {
            let Value::Json(serde_json::Value::Object(object)) = first else {
                return Err(error("the function needs an hstore"));
            };
            let items = if function == Function::HstoreKeys {
                object
                    .keys()
                    .map(|key| Value::Text(Arc::from(key.as_str())))
                    .collect::<Vec<_>>()
            } else {
                object
                    .values()
                    .map(|value| match value {
                        serde_json::Value::String(text) => Value::Text(Arc::from(text.as_str())),
                        _ => Value::Null,
                    })
                    .collect::<Vec<_>>()
            };
            Value::Array(items.into())
        }
        Function::ArrayContains => match first {
            Value::Array(items) => Value::Bool(items.iter().any(|item| item == &values[1])),
            _ => return Err(error("the function needs an array")),
        },
        // A range is built from its two bounds and the bounds that say
        // whether each of them belongs to it. A null bound is unbounded.
        Function::RangeMake(kind) => {
            let (lower_inclusive, upper_inclusive) = match values.get(2) {
                None => (true, false),
                Some(value) => {
                    let text = text_of(value)
                        .ok_or_else(|| error("the bounds of a range are written as \"[)\""))?;
                    crate::types::parse_range_bounds(text)?
                }
            };
            let lower = range_bound(kind, &values[0])?.map(|value| RangeBound {
                value,
                inclusive: lower_inclusive,
            });
            let upper = range_bound(kind, &values[1])?.map(|value| RangeBound {
                value,
                inclusive: upper_inclusive,
            });
            let range = RangeValue::new(kind, lower, upper)?;
            Value::Range(Arc::new(range))
        }
        Function::RangeContains => match (first, values.get(1)) {
            (Value::Range(range), Some(value)) => {
                let value = range_bound_value(range.kind(), value)?;
                Value::Bool(range.contains(value))
            }
            _ => return Err(error("`range_contains` needs a range and a value")),
        },
        Function::RangeOverlaps => match (first, values.get(1)) {
            (Value::Range(left), Some(Value::Range(right))) => Value::Bool(left.overlaps(right)),
            _ => return Err(error("`range_overlaps` needs two ranges")),
        },
        Function::RangeLower => match first {
            Value::Range(range) => range.lower_value().unwrap_or(Value::Null),
            _ => return Err(error("`lower` of a range needs a range")),
        },
        Function::RangeUpper => match first {
            Value::Range(range) => range.upper_value().unwrap_or(Value::Null),
            _ => return Err(error("`upper` of a range needs a range")),
        },
        Function::RangeEmpty => match first {
            Value::Range(range) => Value::Bool(range.is_empty()),
            _ => return Err(error("`is_empty` needs a range")),
        },
        Function::Trim => text(string()?.trim().to_owned()),
        Function::TrimStart => text(string()?.trim_start().to_owned()),
        Function::TrimEnd => text(string()?.trim_end().to_owned()),
        Function::Substring => {
            // Positions count characters from one, as in SQL.
            let start = Number::of(&values[1]).and_then(integer_of).unwrap_or(1);
            let length = values.get(2).map(count_of);
            let skip = (start - 1).clamp(0, i128::from(u32::MAX)) as usize;
            let mut take = length.flatten().unwrap_or(usize::MAX);
            if start < 1 {
                // Characters before the first one are counted but empty.
                take = take.saturating_sub((1 - start).clamp(0, i128::from(u32::MAX)) as usize);
            }
            text(string()?.chars().skip(skip).take(take).collect())
        }
        Function::Left => text(
            string()?
                .chars()
                .take(count_of(&values[1]).unwrap_or(0))
                .collect(),
        ),
        Function::Right => {
            let characters: Vec<char> = string()?.chars().collect();
            let n = count_of(&values[1]).unwrap_or(0).min(characters.len());
            text(characters[characters.len() - n..].iter().collect())
        }
        Function::Replace => {
            let (from, to) = (
                text_of(&values[1]).ok_or_else(|| error("`replace` needs strings"))?,
                text_of(&values[2]).ok_or_else(|| error("`replace` needs strings"))?,
            );
            if from.is_empty() {
                first.clone()
            } else {
                text(string()?.replace(from, to))
            }
        }
        Function::StartsWith | Function::EndsWith | Function::Contains => {
            let needle = text_of(&values[1]).ok_or_else(|| error("the function needs strings"))?;
            let haystack = string()?;
            Value::Bool(match function {
                Function::StartsWith => haystack.starts_with(needle),
                Function::EndsWith => haystack.ends_with(needle),
                _ => haystack.contains(needle),
            })
        }
        Function::Domain => {
            let address = string()?;
            text(
                address
                    .rsplit_once('@')
                    .map_or("", |(_, domain)| domain)
                    .to_owned(),
            )
        }
        Function::Abs => match Number::of(first) {
            Some(Number::Integer(integer)) => {
                integer_value(integer.checked_abs().ok_or_else(|| overflow("abs"))?, first)?
            }
            Some(Number::Float(float)) => Value::F64(float.abs()),
            Some(Number::Decimal { mantissa, scale }) => Value::Decimal {
                mantissa: mantissa.checked_abs().ok_or_else(|| overflow("abs"))?,
                scale,
            },
            None => return Err(error("`abs` needs a number")),
        },
        Function::Round | Function::Floor | Function::Ceil => {
            let digits = values
                .get(1)
                .and_then(|value| Number::of(value).and_then(integer_of))
                .unwrap_or(0);
            round(first, digits, function)?
        }
        Function::Sqrt => {
            let value = Number::of(first)
                .ok_or_else(|| error("`sqrt` needs a number"))?
                .to_f64();
            if value < 0.0 {
                return Err(error("`sqrt` of a negative number"));
            }
            Value::F64(value.sqrt())
        }
        Function::Power => {
            let base = Number::of(first)
                .ok_or_else(|| error("`power` needs numbers"))?
                .to_f64();
            let exponent = Number::of(&values[1])
                .ok_or_else(|| error("`power` needs numbers"))?
                .to_f64();
            Value::F64(base.powf(exponent))
        }
        Function::Greatest | Function::Least => {
            let mut best = first.clone();
            for value in &values[1..] {
                let order = compare_with(collation, value, &best)
                    .ok_or_else(|| error("the values cannot be compared"))?;
                if (function == Function::Greatest && order == Ordering::Greater)
                    || (function == Function::Least && order == Ordering::Less)
                {
                    best = value.clone();
                }
            }
            best
        }
        Function::Truncate(unit) => {
            let micros =
                instant_of(first).ok_or_else(|| error("the function needs a timestamp"))?;
            Value::Timestamp(truncate(micros, unit)?)
        }
        Function::TimeBucket => {
            let micros =
                instant_of(first).ok_or_else(|| error("the function needs a timestamp"))?;
            let width = match values[1] {
                Value::I64(width) if width > 0 => width,
                _ => return Err(error("`time_bucket` needs a positive interval")),
            };
            Value::Timestamp(micros.div_euclid(width) * width)
        }
        Function::Extract(field) => {
            let micros =
                instant_of(first).ok_or_else(|| error("the function needs a timestamp"))?;
            extract(micros, field)?
        }
        Function::JsonGet | Function::JsonText => {
            let Value::Json(document) = first else {
                return Err(error("`json_get` needs a JSON value"));
            };
            let path = text_of(&values[1]).ok_or_else(|| error("`json_get` needs a path"))?;
            let Some(value) = json_path(document, path) else {
                return Ok(Value::Null);
            };
            if function == Function::JsonGet {
                Value::Json(value.clone())
            } else {
                match value {
                    serde_json::Value::String(value_text) => text(value_text.clone()),
                    serde_json::Value::Null => Value::Null,
                    other => text(other.to_string()),
                }
            }
        }
        Function::VectorDistance | Function::VectorSimilarity => {
            let (Value::Vector(left), Value::Vector(right)) = (first, &values[1]) else {
                return Err(error("the vector function needs two vectors"));
            };
            if left.len() != right.len() {
                return Err(error("the vectors have different dimensions"));
            }
            if function == Function::VectorDistance {
                let sum: f64 = left
                    .iter()
                    .zip(right.iter())
                    .map(|(a, b)| {
                        let delta = f64::from(*a) - f64::from(*b);
                        delta * delta
                    })
                    .sum();
                Value::F64(sum.sqrt())
            } else {
                let dot: f64 = left
                    .iter()
                    .zip(right.iter())
                    .map(|(a, b)| f64::from(*a) * f64::from(*b))
                    .sum();
                let left_norm: f64 = left.iter().map(|value| f64::from(*value).powi(2)).sum();
                let right_norm: f64 = right.iter().map(|value| f64::from(*value).powi(2)).sum();
                let denominator = left_norm.sqrt() * right_norm.sqrt();
                if denominator == 0.0 {
                    return Err(error("a zero vector has no cosine similarity"));
                }
                Value::F64(dot / denominator)
            }
        }
        Function::GeoDistance => {
            let (Value::GeoPoint { lat: a, lng: b }, Value::GeoPoint { lat: c, lng: d }) =
                (first, &values[1])
            else {
                return Err(error("`geo_distance` needs two geo points"));
            };
            // The same implementation as the geo index, so a scan and an index
            // scan order and filter rows identically.
            let (Some(from), Some(to)) = (
                crate::geo::Point::new(*a, *b),
                crate::geo::Point::new(*c, *d),
            ) else {
                return Err(error(
                    "`geo_distance` needs two points of the globe, with a latitude from -90 to 90 \
                     and a longitude from -180 to 180",
                ));
            };
            Value::F64(crate::geo::distance(from, to))
        }
        Function::GeoWithin => {
            let Some(point) = crate::geo::Point::of(first) else {
                return Err(error("`geo_within` needs a geo point"));
            };
            let bounds = crate::geo::Bounds::new(
                number(&values[1])?,
                number(&values[2])?,
                number(&values[3])?,
                number(&values[4])?,
            )
            .ok_or_else(|| {
                error(
                    "`geo_within` needs a box of the globe, as in geo_within(field, lat_min, \
                     lng_min, lat_max, lng_max), with latitudes from -90 to 90 in order and \
                     longitudes from -180 to 180",
                )
            })?;
            Value::Bool(bounds.contains(point))
        }
        Function::GeoContains => {
            let Some(polygon) = crate::geo::Polygon::of(first) else {
                return Err(error("`geo_contains` needs a geo_polygon"));
            };
            let Some(point) = crate::geo::Point::new(number(&values[1])?, number(&values[2])?)
            else {
                return Err(error("`geo_contains` needs a point on the globe"));
            };
            Value::Bool(polygon.contains(point))
        }
        Function::GeoRadius => {
            let Some(point) = crate::geo::Point::of(first) else {
                return Err(error("`geo_radius` needs a geo point"));
            };
            let centre = crate::geo::Point::new(number(&values[1])?, number(&values[2])?)
                .ok_or_else(|| error("`geo_radius` needs a centre on the globe"))?;
            let metres = number(&values[3])?;
            if !metres.is_finite() || metres < 0.0 {
                return Err(error(
                    "`geo_radius` needs a distance in metres, which cannot be negative",
                ));
            }
            Value::Bool(crate::geo::distance(centre, point) <= metres)
        }
        Function::GeoNear => {
            return Err(error(
                "`geo_near` chooses the rows of the whole collection, so it is one condition of \
                 `where`: write `where geo_near(field, $1, $2, 10)` with a constant point and a \
                 whole-number k, and combine other conditions with `and`",
            ));
        }
        Function::ContainsToken => {
            let haystack = string()?.to_lowercase();
            let needle = text_of(&values[1])
                .ok_or_else(|| error("`contains_token` needs two strings"))?
                .to_lowercase();
            let mut token = String::new();
            let mut found = false;
            for character in haystack.chars().chain(std::iter::once(' ')) {
                if character.is_alphanumeric() {
                    token.push(character);
                } else if !token.is_empty() {
                    if token == needle {
                        found = true;
                        break;
                    }
                    token.clear();
                }
            }
            Value::Bool(found)
        }
        Function::Match => {
            let haystack = string()?;
            let query = text_of(&values[1]).ok_or_else(|| error("`match` needs two strings"))?;
            Value::Bool(crate::fulltext::matches(haystack, query))
        }
        Function::ShouldMatch => {
            let haystack = string()?;
            let query =
                text_of(&values[1]).ok_or_else(|| error("`should_match` needs text arguments"))?;
            let min_match = match Number::of(&values[2]) {
                Some(Number::Integer(n)) if n >= 1 => {
                    usize::try_from(n).unwrap_or(crate::fulltext::MAX_QUERY_CLAUSES)
                }
                _ => {
                    return Err(error(
                        "`should_match` minimum match count must be a positive whole number",
                    ));
                }
            };
            Value::Bool(crate::fulltext::matches_with_min(
                haystack, query, min_match,
            )?)
        }
        Function::FuzzyMatch => {
            let haystack = string()?;
            let query =
                text_of(&values[1]).ok_or_else(|| error("`fuzzy_match` needs text arguments"))?;
            let max_dist = match values.get(2) {
                None => None,
                Some(v) => match Number::of(v) {
                    Some(Number::Integer(d)) if d >= 0 => {
                        Some(usize::try_from(d).unwrap_or(usize::MAX))
                    }
                    _ => {
                        return Err(error(
                            "`fuzzy_match` edit distance must be a non-negative whole number",
                        ));
                    }
                },
            };
            Value::Bool(crate::fulltext::matches_fuzzy(haystack, query, max_dist)?)
        }
        Function::PhraseMatch => {
            let haystack = string()?;
            let phrase =
                text_of(&values[1]).ok_or_else(|| error("`phrase_match` needs text arguments"))?;
            let slop = match values.get(2) {
                None => 0u32,
                Some(v) => match Number::of(v) {
                    Some(Number::Integer(s)) if s >= 0 => u32::try_from(s).unwrap_or(u32::MAX),
                    _ => return Err(error("`phrase_match` slop must be a non-negative integer")),
                },
            };
            Value::Bool(crate::fulltext::matches_phrase(haystack, phrase, slop)?)
        }
        Function::SynonymMatch => {
            let haystack = string()?;
            let query =
                text_of(&values[1]).ok_or_else(|| error("`synonym_match` needs text query"))?;
            let rules =
                text_of(&values[2]).ok_or_else(|| error("`synonym_match` needs synonym rules"))?;
            let synonyms = crate::search::Synonyms::parse(rules)?;
            let clauses = synonyms.clauses(query);
            Value::Bool(crate::search::matches_clauses(haystack, &clauses))
        }
        Function::Score => {
            let haystack = string()?;
            let query = text_of(&values[1]).ok_or_else(|| error("`score` needs two strings"))?;
            let score = match crate::fulltext::parse_query(query)? {
                Some(node) => crate::fulltext::score_text_query(haystack, &node),
                None => 0.0,
            };
            Value::F64(score)
        }
        Function::PartialMatch => {
            let haystack = string()?;
            let query =
                text_of(&values[1]).ok_or_else(|| error("`partial_match` needs two strings"))?;
            Value::Bool(crate::fulltext::matches_partial(haystack, query))
        }
        Function::PartialScore => {
            let haystack = string()?;
            let query =
                text_of(&values[1]).ok_or_else(|| error("`partial_score` needs two strings"))?;
            let score = match crate::fulltext::parse_partial_query(query)? {
                Some(node) => crate::fulltext::score_text_query(haystack, &node),
                None => 0.0,
            };
            Value::F64(score)
        }
        Function::VectorDot => {
            let left = vector(&values[0])?;
            let right = vector(&values[1])?;
            Value::F64(crate::ml::dot(left, right)?)
        }
        Function::VectorNorm => Value::F64(crate::ml::norm(vector(&values[0])?)),
        Function::VectorNormalize => {
            Value::Vector(Arc::from(crate::ml::normalize(vector(&values[0])?)))
        }
        Function::VectorCentroid => {
            let mut vectors = Vec::with_capacity(values.len());
            for value in values.iter() {
                vectors.push(vector(value)?.to_vec());
            }
            Value::Vector(Arc::from(crate::ml::centroid(&vectors)?))
        }
        Function::Highlight => {
            let haystack = string()?;
            let query =
                text_of(&values[1]).ok_or_else(|| error("`highlight` needs two strings"))?;
            text(crate::search::highlight(
                haystack,
                query,
                &crate::search::HighlightOptions::default(),
            )?)
        }
        Function::HighlightWith => {
            let haystack = string()?;
            let query =
                text_of(&values[1]).ok_or_else(|| error("`highlight` needs two strings"))?;
            let before =
                text_of(&values[2]).ok_or_else(|| error("`highlight` needs markup strings"))?;
            let after =
                text_of(&values[3]).ok_or_else(|| error("`highlight` needs markup strings"))?;
            text(crate::search::highlight(
                haystack,
                query,
                &crate::search::HighlightOptions::tags(before, after),
            )?)
        }
        Function::Snippet => {
            let haystack = string()?;
            let query = text_of(&values[1]).ok_or_else(|| error("`snippet` needs two strings"))?;
            let characters = match Number::of(&values[2]) {
                Some(Number::Integer(characters)) if characters >= 0 => {
                    usize::try_from(characters).unwrap_or(usize::MAX)
                }
                _ => return Err(error("`snippet` needs a whole number of characters")),
            };
            text(crate::search::snippet(haystack, query, characters)?)
        }
        Function::HighlightNatural => {
            let haystack = string()?;
            let query = text_of(&values[1])
                .ok_or_else(|| error("`highlight_natural` needs two strings"))?;
            text(crate::search::highlight_natural(
                haystack,
                query,
                &crate::search::HighlightOptions::default(),
            )?)
        }
        Function::HighlightNaturalWith => {
            let haystack = string()?;
            let query = text_of(&values[1])
                .ok_or_else(|| error("`highlight_natural` needs two strings"))?;
            let before = text_of(&values[2])
                .ok_or_else(|| error("`highlight_natural` needs markup strings"))?;
            let after = text_of(&values[3])
                .ok_or_else(|| error("`highlight_natural` needs markup strings"))?;
            text(crate::search::highlight_natural(
                haystack,
                query,
                &crate::search::HighlightOptions::tags(before, after),
            )?)
        }
        Function::SnippetNatural => {
            let haystack = string()?;
            let query =
                text_of(&values[1]).ok_or_else(|| error("`snippet_natural` needs two strings"))?;
            let characters = match Number::of(&values[2]) {
                Some(Number::Integer(characters)) if characters >= 0 => {
                    usize::try_from(characters).unwrap_or(usize::MAX)
                }
                _ => {
                    return Err(error(
                        "`snippet_natural` needs a whole number of characters",
                    ));
                }
            };
            text(crate::search::snippet_natural(haystack, query, characters)?)
        }
        Function::HighlightPartial => {
            let haystack = string()?;
            let query = text_of(&values[1])
                .ok_or_else(|| error("`highlight_partial` needs two strings"))?;
            text(crate::search::highlight_partial(
                haystack,
                query,
                &crate::search::HighlightOptions::default(),
            )?)
        }
        Function::HighlightPartialWith => {
            let haystack = string()?;
            let query = text_of(&values[1])
                .ok_or_else(|| error("`highlight_partial` needs two strings"))?;
            let before = text_of(&values[2])
                .ok_or_else(|| error("`highlight_partial` needs markup strings"))?;
            let after = text_of(&values[3])
                .ok_or_else(|| error("`highlight_partial` needs markup strings"))?;
            text(crate::search::highlight_partial(
                haystack,
                query,
                &crate::search::HighlightOptions::tags(before, after),
            )?)
        }
        Function::SnippetPartial => {
            let haystack = string()?;
            let query =
                text_of(&values[1]).ok_or_else(|| error("`snippet_partial` needs two strings"))?;
            let characters = match Number::of(&values[2]) {
                Some(Number::Integer(characters)) if characters >= 0 => {
                    usize::try_from(characters).unwrap_or(usize::MAX)
                }
                _ => {
                    return Err(error(
                        "`snippet_partial` needs a whole number of characters",
                    ));
                }
            };
            text(crate::search::snippet_partial(haystack, query, characters)?)
        }
        Function::MlScore
        | Function::MlClass
        | Function::MultiMatch
        | Function::MultiScore
        | Function::Rrf
        | Function::HybridScore => {
            unreachable!("evaluated before the null rule")
        }
        Function::Nearest => {
            return Err(error(
                "`nearest` chooses the rows of the whole collection, so it is the whole condition \
                 of `where`: write `where nearest(field, $1, 10)`, with a constant query vector \
                 and a whole-number k, and combine other conditions with `and` rather than `or`",
            ));
        }
        Function::Now
        | Function::Coalesce
        | Function::NullIf
        | Function::Concat
        | Function::BalanceDelta => {
            unreachable!("handled above")
        }
    })
}

fn json_path<'a>(document: &'a serde_json::Value, path: &str) -> Option<&'a serde_json::Value> {
    let mut current = document;
    for part in path.split('.').filter(|part| !part.is_empty()) {
        current = match current {
            serde_json::Value::Object(object) => object.get(part)?,
            serde_json::Value::Array(array) => array.get(part.parse::<usize>().ok()?)?,
            _ => return None,
        };
    }
    Some(current)
}

/// An integer as the type of `like`, signed or unsigned.
fn integer_value(integer: i128, like: &Value) -> SpydResult<Value> {
    if matches!(
        like,
        Value::U8(_) | Value::U16(_) | Value::U32(_) | Value::U64(_)
    ) {
        u64::try_from(integer)
            .map(Value::U64)
            .map_err(|_| overflow("abs"))
    } else {
        i64::try_from(integer)
            .map(Value::I64)
            .map_err(|_| overflow("abs"))
    }
}

fn round(value: &Value, digits: i128, function: Function) -> SpydResult<Value> {
    let digits = digits.clamp(-38, 38) as i32;
    match Number::of(value).ok_or_else(|| error("rounding needs a number"))? {
        Number::Integer(_) if digits >= 0 => Ok(value.clone()),
        Number::Float(float) => {
            let factor = 10f64.powi(digits);
            let scaled = float * factor;
            let rounded = match function {
                Function::Floor => scaled.floor(),
                Function::Ceil => scaled.ceil(),
                _ => scaled.round(),
            };
            Ok(Value::F64(rounded / factor))
        }
        number => {
            let (mantissa, scale) = decimal_parts(number).expect("not a float");
            let target = digits.max(0) as u8;
            if i32::from(scale) <= digits {
                return Ok(value.clone());
            }
            let factor = 10i128
                .checked_pow(u32::try_from(i32::from(scale) - digits).unwrap_or(u32::MAX))
                .ok_or_else(|| overflow("round"))?;
            let quotient = mantissa.div_euclid(factor);
            let remainder = mantissa.rem_euclid(factor);
            let whole = match function {
                Function::Floor => quotient,
                Function::Ceil => quotient + i128::from(remainder != 0),
                _ => round_division(mantissa, factor),
            };
            // A negative number of digits rounds to tens, hundreds, ...
            let mantissa = if digits < 0 {
                whole
                    .checked_mul(10i128.pow(digits.unsigned_abs()))
                    .ok_or_else(|| overflow("round"))?
            } else {
                whole
            };
            if matches!(number, Number::Integer(_)) {
                integer_value(mantissa, value)
            } else {
                Ok(Value::Decimal {
                    mantissa,
                    scale: target,
                })
            }
        }
    }
}

/// Convert `value` to `target`, as `cast(value as target)` does.
pub fn cast(value: &Value, target: &DataType) -> SpydResult<Value> {
    match (value, target) {
        (Value::Null, _) => Ok(Value::Null),
        (_, DataType::String { .. } | DataType::Text) if text_of(value).is_none() => {
            let shown = match value {
                Value::Decimal { mantissa, scale } => format_decimal(*mantissa, *scale),
                other => display(other),
            };
            coerce(&text(shown), target)
        }
        (Value::String(source) | Value::Text(source), target)
            if crate::types::is_numeric_type(target) =>
        {
            let trimmed = source.trim();
            let number = if let Ok(integer) = trimmed.parse::<i128>() {
                Value::Decimal {
                    mantissa: integer,
                    scale: 0,
                }
            } else if let Some(decimal) = parse_decimal(trimmed) {
                decimal
            } else if let Ok(float) = trimmed.parse::<f64>() {
                Value::F64(float)
            } else {
                return Err(error(format!("\"{source}\" is not a number")));
            };
            // The number is cast in turn, so that it rounds as a cast does.
            cast(&number, target)
        }
        (Value::String(source) | Value::Text(source), DataType::Bool) => {
            match source.trim().to_ascii_lowercase().as_str() {
                "true" => Ok(Value::Bool(true)),
                "false" => Ok(Value::Bool(false)),
                _ => Err(error(format!("\"{source}\" is not a bool"))),
            }
        }
        (Value::String(source) | Value::Text(source), DataType::Json) => {
            serde_json::from_str(source)
                .map(Value::Json)
                .map_err(|_| error("the string is not a JSON document"))
        }
        (Value::Bool(flag), target) if crate::types::is_integer_type(target) => {
            coerce(&Value::I64(i64::from(*flag)), target)
        }
        (Value::Timestamp(micros), target) if crate::types::is_integer_type(target) => {
            coerce(&Value::I64(*micros), target)
        }
        (_, target) if crate::types::is_integer_type(target) => match Number::of(value) {
            // A cast to an integer rounds, where a write would refuse.
            Some(Number::Float(float)) if float.is_finite() => {
                coerce(&Value::F64(float.round()), target)
            }
            Some(Number::Decimal { mantissa, scale }) => {
                let whole = round_division(mantissa, 10i128.pow(u32::from(scale)));
                coerce(
                    &Value::Decimal {
                        mantissa: whole,
                        scale: 0,
                    },
                    target,
                )
            }
            _ => coerce(value, target),
        },
        (_, DataType::Decimal { precision, scale }) => match Number::of(value) {
            Some(Number::Decimal {
                mantissa,
                scale: from,
            }) if from > *scale => {
                let rounded = round_division(mantissa, 10i128.pow(u32::from(from - scale)));
                Ok(Value::Decimal {
                    mantissa: rescale(rounded, *scale, *scale, *precision)?,
                    scale: *scale,
                })
            }
            _ => coerce(value, target),
        },
        _ => coerce(value, target),
    }
}

/// A decimal written as digits with one point, such as `-12.50`.
pub fn parse_decimal(text: &str) -> Option<Value> {
    let (negative, digits) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text.strip_prefix('+').unwrap_or(text)),
    };
    let (whole, fraction) = digits.split_once('.')?;
    if whole.is_empty() && fraction.is_empty()
        || !whole
            .bytes()
            .chain(fraction.bytes())
            .all(|byte| byte.is_ascii_digit())
        || fraction.len() > 38
    {
        return None;
    }
    let mantissa: i128 = format!("{whole}{fraction}").parse().ok()?;
    Some(Value::Decimal {
        mantissa: if negative { -mantissa } else { mantissa },
        scale: fraction.len() as u8,
    })
}

// ------------------------------------------------------------------ like

/// A compiled `like` pattern: `%` matches any run of characters, `_` one
/// character, and `\` makes the next character literal.
///
/// The pattern is cut at its `%` signs into segments. The first segment has
/// to match at the start and the last one at the end, and every segment in
/// between is matched at its leftmost position after the one before it,
/// which is correct for `%` and never backtracks, so a match takes time
/// proportional to the text times the pattern at worst.
#[derive(Debug, Clone, PartialEq)]
pub struct LikePattern {
    segments: Vec<Vec<Option<char>>>,
}

impl LikePattern {
    pub fn compile(pattern: &str) -> LikePattern {
        let mut segments = vec![Vec::new()];
        let mut characters = pattern.chars();
        while let Some(character) = characters.next() {
            match character {
                '%' => segments.push(Vec::new()),
                '_' => segments.last_mut().expect("a segment").push(None),
                '\\' => {
                    let literal = characters.next().unwrap_or('\\');
                    segments.last_mut().expect("a segment").push(Some(literal));
                }
                other => segments.last_mut().expect("a segment").push(Some(other)),
            }
        }
        LikePattern { segments }
    }

    pub fn matches(&self, text: &str) -> bool {
        let text: Vec<char> = text.chars().collect();
        let fits = |segment: &[Option<char>], at: usize| {
            at + segment.len() <= text.len()
                && segment
                    .iter()
                    .zip(&text[at..])
                    .all(|(expected, actual)| expected.is_none_or(|expected| expected == *actual))
        };
        if self.segments.len() == 1 {
            return text.len() == self.segments[0].len() && fits(&self.segments[0], 0);
        }
        let first = &self.segments[0];
        let last = self.segments.last().expect("a segment");
        if !fits(first, 0) || first.len() + last.len() > text.len() {
            return false;
        }
        let tail = text.len() - last.len();
        if !fits(last, tail) {
            return false;
        }
        let mut at = first.len();
        for segment in &self.segments[1..self.segments.len() - 1] {
            if segment.is_empty() {
                continue;
            }
            let found = (at..=tail.saturating_sub(segment.len()))
                .find(|&start| start + segment.len() <= tail && fits(segment, start));
            match found {
                Some(start) => at = start + segment.len(),
                None => return false,
            }
        }
        at <= tail
    }

    /// The text that every match starts with, for an index range.
    pub fn literal_prefix(&self) -> Option<String> {
        let prefix: String = self.segments[0]
            .iter()
            .map_while(|character| *character)
            .collect();
        (!prefix.is_empty()).then_some(prefix)
    }
}

/// Microseconds in a duration written in nanoseconds, as the lexer reads
/// `7d`; a duration finer than a microsecond is refused.
pub fn micros_of_duration(nanoseconds: u64) -> SpydResult<i64> {
    if !nanoseconds.is_multiple_of(1_000) {
        return Err(error(
            "a duration is counted in whole microseconds at the finest",
        ));
    }
    i64::try_from(nanoseconds / 1_000).map_err(|_| error("the duration is too long"))
}

#[cfg(test)]
mod tests {
    use super::*;

    const CONTEXT: Context<'static> = Context::new(&[], 1_793_059_200_000_000);

    fn literal(value: Value) -> Box<Expr> {
        Box::new(Expr::Literal(value))
    }

    fn eval(expr: Expr) -> SpydResult<Value> {
        expr.eval(&[], &CONTEXT)
    }

    #[test]
    fn logic_has_three_values() {
        let t = || Expr::Literal(Value::Bool(true));
        let f = || Expr::Literal(Value::Bool(false));
        let n = || Expr::Literal(Value::Null);
        assert_eq!(eval(Expr::And(vec![t(), n()])).unwrap(), Value::Null);
        assert_eq!(eval(Expr::And(vec![f(), n()])).unwrap(), Value::Bool(false));
        assert_eq!(eval(Expr::Or(vec![t(), n()])).unwrap(), Value::Bool(true));
        assert_eq!(eval(Expr::Or(vec![f(), n()])).unwrap(), Value::Null);
        assert_eq!(eval(Expr::Not(Box::new(n()))).unwrap(), Value::Null);
        let list = Expr::InList {
            operand: literal(Value::I64(3)),
            list: vec![Expr::Literal(Value::I64(1)), Expr::Literal(Value::Null)],
            negated: true,
            collation: Collation::Binary,
        };
        assert_eq!(eval(list).unwrap(), Value::Null);
    }

    #[test]
    fn arithmetic_is_checked_and_exact() {
        let op = |op, kind, a, b| arithmetic(op, kind, &a, &b);
        assert!(
            op(
                ArithmeticOp::Add,
                Arithmetic::Signed,
                Value::I64(i64::MAX),
                Value::I64(1)
            )
            .is_err()
        );
        assert!(
            op(
                ArithmeticOp::Divide,
                Arithmetic::Signed,
                Value::I64(i64::MIN),
                Value::I64(-1)
            )
            .is_err()
        );
        assert!(
            op(
                ArithmeticOp::Remainder,
                Arithmetic::Signed,
                Value::I64(1),
                Value::I64(0)
            )
            .is_err()
        );
        assert!(
            op(
                ArithmeticOp::Divide,
                Arithmetic::Float,
                Value::F64(1.0),
                Value::F64(0.0)
            )
            .is_err()
        );
        assert!(
            op(
                ArithmeticOp::Subtract,
                Arithmetic::Unsigned,
                Value::U8(1),
                Value::U8(2)
            )
            .is_err()
        );
        assert_eq!(
            op(
                ArithmeticOp::Divide,
                Arithmetic::Signed,
                Value::I64(7),
                Value::I64(-2)
            )
            .unwrap(),
            Value::I64(-3)
        );
        assert_eq!(
            op(
                ArithmeticOp::Subtract,
                Arithmetic::Decimal { scale: 2 },
                Value::Decimal {
                    mantissa: 10_000,
                    scale: 2
                },
                Value::Decimal {
                    mantissa: 10_000,
                    scale: 2
                },
            )
            .unwrap(),
            Value::Decimal {
                mantissa: 0,
                scale: 2
            }
        );
        assert_eq!(
            op(
                ArithmeticOp::Divide,
                Arithmetic::Decimal { scale: 4 },
                Value::Decimal {
                    mantissa: 1,
                    scale: 0
                },
                Value::Decimal {
                    mantissa: 3,
                    scale: 0
                },
            )
            .unwrap(),
            Value::Decimal {
                mantissa: 3_333,
                scale: 4
            }
        );
        assert_eq!(
            op(
                ArithmeticOp::Add,
                Arithmetic::Signed,
                Value::Null,
                Value::I64(1)
            )
            .unwrap(),
            Value::Null
        );
    }

    #[test]
    fn a_duration_moves_a_timestamp_by_its_microseconds() {
        // `now() - 7d`: the lexer counts the duration in nanoseconds, a
        // timestamp counts microseconds.
        let seven_days = micros_of_duration(7 * 86_400 * 1_000_000_000).unwrap();
        let expr = Expr::Shift {
            instant: Box::new(Expr::Call {
                function: Function::Now,
                arguments: vec![],
            }),
            interval: literal(Value::I64(seven_days)),
            subtract: true,
            date: false,
        };
        assert_eq!(
            eval(expr).unwrap(),
            Value::Timestamp(CONTEXT.now - 7 * MICROSECONDS_PER_DAY)
        );
        assert!(micros_of_duration(1).is_err());
    }

    #[test]
    fn time_buckets_and_fields() {
        // 2026-10-27T13:45:30Z, a Tuesday.
        let at = CONTEXT.now + (13 * 3600 + 45 * 60 + 30) * 1_000_000;
        let bucket = |unit| truncate(at, unit).unwrap();
        assert_eq!(bucket(TimeUnit::Hour), CONTEXT.now + 13 * 3_600_000_000);
        assert_eq!(bucket(TimeUnit::Day), CONTEXT.now);
        assert_eq!(bucket(TimeUnit::Week), CONTEXT.now - MICROSECONDS_PER_DAY);
        assert_eq!(
            bucket(TimeUnit::Month),
            CONTEXT.now - 26 * MICROSECONDS_PER_DAY
        );
        assert_eq!(extract(at, TimeField::DayOfWeek).unwrap(), Value::I64(2));
        assert_eq!(extract(at, TimeField::Hour).unwrap(), Value::I64(13));
        // An instant before the epoch truncates down, not toward zero.
        assert_eq!(truncate(-1, TimeUnit::Day).unwrap(), -MICROSECONDS_PER_DAY);
    }

    #[test]
    fn like_matches_without_backtracking_blowup() {
        let cases = [
            ("a%", "abc", true),
            ("%c", "abc", true),
            ("a_c", "abc", true),
            ("a_c", "ac", false),
            ("%b%", "abc", true),
            ("%", "", true),
            ("", "", true),
            ("a", "ab", false),
            ("%a%b%c%", "xaybzc", true),
            ("%a%b%c%", "xcybza", false),
            ("100\\%", "100%", true),
            ("100\\%", "1000", false),
            ("é_", "éa", true),
            ("%aa", "aaa", true),
            ("aa%aa", "aaa", false),
        ];
        for (pattern, text, expected) in cases {
            assert_eq!(
                LikePattern::compile(pattern).matches(text),
                expected,
                "{pattern} {text}"
            );
        }
        let text = "a".repeat(20_000);
        let pattern = format!("{}b", "%a".repeat(50));
        let started = std::time::Instant::now();
        assert!(!LikePattern::compile(&pattern).matches(&text));
        assert!(started.elapsed() < std::time::Duration::from_secs(2));
        assert_eq!(
            LikePattern::compile("ab%c").literal_prefix().as_deref(),
            Some("ab")
        );
        assert_eq!(LikePattern::compile("%c").literal_prefix(), None);
    }

    #[test]
    fn string_functions_count_characters() {
        let s = |text: &str| Value::Text(Arc::from(text));
        let call = |function, values: &[Value]| {
            call(function, &[], values, Collation::Binary, &CONTEXT).unwrap()
        };
        assert_eq!(call(Function::Length, &[s("héllo")]), Value::I64(5));
        assert_eq!(
            call(Function::Right, &[s("123-45-6789"), Value::I64(4)]),
            s("6789")
        );
        assert_eq!(
            call(
                Function::Substring,
                &[s("abcdef"), Value::I64(2), Value::I64(3)]
            ),
            s("bcd")
        );
        assert_eq!(
            call(
                Function::Substring,
                &[s("abcdef"), Value::I64(0), Value::I64(2)]
            ),
            s("a")
        );
        assert_eq!(
            call(Function::Domain, &[s("alice@example.com")]),
            s("example.com")
        );
        assert_eq!(
            call(Function::Concat, &[s("a"), Value::Null, Value::I64(1)]),
            s("a1")
        );
        assert_eq!(
            call(Function::Coalesce, &[Value::Null, Value::I64(2)]),
            Value::I64(2)
        );
        assert_eq!(call(Function::Upper, &[Value::Null]), Value::Null);
    }

    #[test]
    fn rounding_and_casts() {
        let call = |function, values: &[Value]| {
            call(function, &[], values, Collation::Binary, &CONTEXT).unwrap()
        };
        assert_eq!(
            call(
                Function::Round,
                &[
                    Value::Decimal {
                        mantissa: 12_345,
                        scale: 3
                    },
                    Value::I64(2)
                ]
            ),
            Value::Decimal {
                mantissa: 1_235,
                scale: 2
            }
        );
        assert_eq!(
            call(
                Function::Floor,
                &[Value::Decimal {
                    mantissa: -15,
                    scale: 1
                }]
            ),
            Value::Decimal {
                mantissa: -2,
                scale: 0
            }
        );
        assert_eq!(
            call(Function::Round, &[Value::I64(1_234), Value::I64(-2)]),
            Value::I64(1_200)
        );
        assert_eq!(call(Function::Abs, &[Value::I64(-3)]), Value::I64(3));
        assert!(
            super::call(
                Function::Abs,
                &[],
                &[Value::I64(i64::MIN)],
                Collation::Binary,
                &CONTEXT
            )
            .is_err()
        );
        assert_eq!(
            cast(&Value::Text(Arc::from(" 42 ")), &DataType::I32).unwrap(),
            Value::I32(42)
        );
        assert_eq!(
            cast(&Value::F64(2.6), &DataType::I32).unwrap(),
            Value::I32(3)
        );
        assert_eq!(
            cast(
                &Value::Decimal {
                    mantissa: 1_234,
                    scale: 2
                },
                &DataType::String { max_len: None }
            )
            .unwrap(),
            Value::String(Arc::from("12.34"))
        );
        assert_eq!(
            cast(
                &Value::Text(Arc::from("1.005")),
                &DataType::Decimal {
                    precision: 5,
                    scale: 2
                }
            )
            .unwrap(),
            Value::Decimal {
                mantissa: 101,
                scale: 2
            }
        );
        assert!(cast(&Value::Text(Arc::from("abc")), &DataType::I32).is_err());
    }
}
