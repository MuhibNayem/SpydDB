//! The syntax tree of SpydQL.
//!
//! The tree records what a statement says, not whether it makes sense: the
//! analyzer resolves the names against the catalog and checks the types.
//! Every node carries the span of the text it came from, so that an error at
//! any stage can point at the part of the query that caused it.

use crate::token::{Parameter, Span};

use std::collections::BTreeMap;

/// A sequence of statements.
#[derive(Debug, Clone, PartialEq)]
pub struct Script {
    pub statements: Vec<Statement>,
}

/// A name, such as a collection or a field.
///
/// A name that is written `schema.name` carries the schema that it names.
/// An unqualified name is resolved in the default schema of the database, so
/// `orders` and `public.orders` name the same collection.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Name {
    pub value: String,
    pub span: Span,
    /// The schema part of a name that is written `schema.name`.
    pub schema: Option<Box<Name>>,
}

impl Name {
    /// An unqualified name.
    pub fn new(value: impl Into<String>, span: Span) -> Name {
        Name {
            value: value.into(),
            span,
            schema: None,
        }
    }

    /// A name that is written `schema.name`.
    pub fn qualified(schema: Name, value: impl Into<String>, span: Span) -> Name {
        Name {
            value: value.into(),
            span,
            schema: Some(Box::new(schema)),
        }
    }

    /// The schema that the name is written with, if it has one.
    pub fn schema_name(&self) -> Option<&str> {
        self.schema.as_deref().map(|schema| schema.value.as_str())
    }

    /// The name as it is written, `schema.name` or `name`.
    pub fn display(&self) -> String {
        match &self.schema {
            Some(schema) => format!("{}.{}", schema.value, self.value),
            None => self.value.clone(),
        }
    }
}

/// A statement and its span.
#[derive(Debug, Clone, PartialEq)]
pub struct Statement {
    pub kind: StatementKind,
    pub span: Span,
}

/// What a statement does.
#[derive(Debug, Clone, PartialEq)]
pub enum StatementKind {
    /// A pipeline that reads or writes a collection.
    Query(Query),
    /// `explain [analyze] <query>`.
    Explain { analyze: bool, query: Query },
    /// `create schema [if not exists] name`.
    CreateSchema { name: Name, if_not_exists: bool },
    /// `drop schema [if exists] name [cascade | restrict]`.
    DropSchema {
        name: Name,
        if_exists: bool,
        cascade: bool,
    },
    /// `create collection name { ... }`.
    CreateCollection(CollectionDefinition),
    /// `create external table name (columns) using kind location [format] [options]`.
    CreateExternalTable(ExternalTableDefinition),
    /// `drop external table [if exists] name`.
    DropExternalTable { name: Name, if_exists: bool },
    /// `alter collection name { add ..., drop ..., rename ... }`.
    AlterCollection(AlterCollection),
    /// `drop collection [if exists] name`.
    DropCollection { name: Name, if_exists: bool },
    /// `truncate collection name`.
    TruncateCollection { name: Name },
    /// `maintain`: run the version collector and compaction pass now.
    Maintain,
    /// `create index name on collection (fields) [using kind]`.
    CreateIndex {
        collection: Name,
        index: IndexDefinition,
    },
    /// `drop index [if exists] name on collection`.
    DropIndex {
        name: Name,
        collection: Name,
        if_exists: bool,
    },
    /// `reindex index name on collection`.
    ReindexIndex { name: Name, collection: Name },
    /// `reindex collection name`.
    ReindexCollection { name: Name },
    /// `create view name as <query>`.
    CreateView { name: Name, source: String },
    /// `create materialized view name as <query>`.
    ///
    /// A materialized view keeps the rows that its pipeline produces, stores
    /// them, and answers a read of its name with those rows until a
    /// `refresh materialized view` builds them again. The source is the
    /// canonical text of the pipeline, so the definition reads back exactly as
    /// it was analyzed when it is rebuilt.
    CreateMaterializedView {
        name: Name,
        source: String,
        /// `incremental on <field>`: append the rows above this field instead
        /// of rebuilding the view.
        incremental: Option<Name>,
    },
    /// `refresh materialized view name [full]`: build the rows again and swap
    /// them in, or append the rows that an incremental view has not taken.
    RefreshMaterializedView { name: Name, full: bool },
    /// `drop materialized view [if exists] name`.
    DropMaterializedView { name: Name, if_exists: bool },
    /// `create [or replace] function name[(params...)] [-> ret | table(...)] [language lang] [entry 'fn'] as <body|expr>`.
    CreateFunction {
        name: Name,
        parameters: Vec<ProcedureParameterDefinition>,
        return_def: FunctionReturnDef,
        language: crate::catalog::FunctionLanguage,
        wasm_export: Option<String>,
        or_replace: bool,
        source: String,
    },
    /// `create [or replace] aggregate name(input_type) state state_type [-> ret_type] init <expr> step <expr> [combine <expr>] [final <expr>]`.
    CreateAggregate {
        name: Name,
        input_type: TypeName,
        state_type: TypeName,
        return_type: Option<TypeName>,
        init_source: String,
        step_source: String,
        combine_source: Option<String>,
        final_source: Option<String>,
        or_replace: bool,
    },
    /// `create procedure name(name: type, ...) [security definer|invoker] as
    /// [let variable = expression; ...]
    /// (<query> | repeat <count> { <query> } |
    ///  for <name> in (<source>) { <query> } |
    ///  while <condition> { set <name> = <expression>; ... <query> } |
    ///  transaction { <query>; ... })
    ///
    /// A procedure is a persistent pipeline. Its body may declare scalar
    /// variables, which are evaluated in declaration order and are named by
    /// `$name` like the parameters. A repeat runs its pipeline once per
    /// iteration and concatenates the rows; `$iteration` is the 1-based
    /// counter. A for loop runs its pipeline once per row of a one-column
    /// source, in source order, and names the row with its loop variable. A
    /// while body may change its variables with `set` before the query. A
    /// transaction block runs its statements in order, atomically; the last
    /// statement is a read whose rows are the result. Parameters are `$1`,
    /// `$2`, ... or `$name`; `call` binds the arguments by position and runs
    /// the body under the declared security context.
    CreateProcedure {
        name: Name,
        parameters: Vec<ProcedureParameterDefinition>,
        security: ProcedureSecurity,
        or_replace: bool,
        source: String,
    },
    /// `call name(argument, ...)`.
    CallProcedure {
        name: Name,
        arguments: Vec<Expression>,
    },
    /// `drop procedure [if exists] name`.
    DropProcedure { name: Name, if_exists: bool },
    /// `create type name as { field: type, ... }`.
    CreateType {
        name: Name,
        fields: Vec<TypeFieldDefinition>,
    },
    /// `drop type [if exists] name`.
    DropType { name: Name, if_exists: bool },
    /// `create trigger name [before|after] insert|update|delete on collection
    /// [for each row] as <body>`.
    ///
    /// The body is a write pipeline, or, for a row-level before insert or
    /// before update trigger, `new | set { ... }` to change the pending row.
    /// It runs under the calling session's tenant and security context.
    CreateTrigger {
        name: Name,
        collection: Name,
        action: TriggerAction,
        timing: TriggerTiming,
        /// Whether the trigger fires once per changed row rather than once
        /// per statement.
        for_each_row: bool,
        source: String,
    },
    /// `drop trigger [if exists] name`.
    DropTrigger { name: Name, if_exists: bool },
    /// `create sequence name`.
    CreateSequence { name: Name },
    /// `drop sequence [if exists] name`.
    DropSequence { name: Name, if_exists: bool },
    /// `nextval name`.
    NextVal { name: Name },
    /// `drop view [if exists] name`.
    DropView { name: Name, if_exists: bool },
    /// `drop function [if exists] name [(type, ...)]`.
    DropFunction {
        name: Name,
        parameter_types: Option<Vec<TypeName>>,
        if_exists: bool,
    },
    /// `drop aggregate [if exists] name`.
    DropAggregate { name: Name, if_exists: bool },
    /// `merge into target using source on <condition> when ... then ...`.
    Merge(Box<Merge>),
    /// `create continuous agg name from source { | ... }`.
    CreateContinuousAggregate(ContinuousAggregate),
    /// `create change stream name on collection [where predicate]`.
    CreateChangeStream(ChangeStreamDefinition),
    /// `read change stream name [limit n]`.
    ReadChangeStream { name: Name, limit: Option<u64> },
    /// `ack change stream name sequence`.
    AckChangeStream { name: Name, sequence: u64 },
    /// `drop change stream name [if exists]`.
    DropChangeStream { name: Name, if_exists: bool },
    /// `create data stream name on collection stages { ... }`.
    CreateDataStream(DataStreamDefinition),
    /// `drop data stream name [if exists]`.
    DropDataStream { name: Name, if_exists: bool },
    /// `create transform name from <pipeline> into <collection> key <field>
    /// mode <upsert|replace> every <duration>`.
    CreateTransform(TransformDefinition),
    /// `run transform name`.
    RunTransform { name: Name },
    /// `create archive name from <collection> to <location> where <predicate>`.
    CreateArchive(ArchiveDefinition),
    /// `drop archive name [if exists]`.
    DropArchive { name: Name, if_exists: bool },
    /// `create pipeline name from <kind> "<location>" options (...) ...`.
    CreatePipeline(PipelineDefinition),
    /// `run pipeline name`.
    RunPipeline { name: Name },
    /// `drop pipeline name [if exists]`.
    DropPipeline { name: Name, if_exists: bool },
    /// `create stream job name from stream <s> window <kind> <len> [slide <len>]
    /// by <field> agg ... into <sink> key <field> [allowed lateness <d>] every <d>`.
    CreateStreamJob(StreamJobDefinition),
    /// `run stream job name`.
    RunStreamJob { name: Name },
    /// `drop stream job name [if exists]`.
    DropStreamJob { name: Name, if_exists: bool },
    /// `drop transform name [if exists]`.
    DropTransform { name: Name, if_exists: bool },
    /// `create [or replace] role name { grant ... deny ... }`.
    CreateRole(RoleDefinition),
    /// `drop role [if exists] name`.
    DropRole { name: Name, if_exists: bool },
    /// `drop policy [if exists] name`: a row policy or a rule policy.
    DropPolicy { name: Name, if_exists: bool },
    /// `create policy name { when ... then ... }`.
    CreateRulePolicy(RulePolicy),
    /// `policy name on collection { filter: ... mask ... }`.
    Policy(CollectionPolicy),
    /// `audit on collection { track: ... }`.
    Audit(AuditDefinition),
    /// Cross-collection global full-text search:
    /// `search <query> [in (...)] [boost (...)] [min_match <n>] [take <n>] [skip <n>]`.
    GlobalSearch(Box<GlobalSearchStatement>),
    /// Cross-collection autocomplete suggestion:
    /// `suggest <prefix> [in (...)] [take <n>]`.
    Suggest(SuggestStatement),
    /// Cypher/GQL property-graph pattern query: `[explain] match (...) ... return ...`.
    GraphMatch(Box<crate::graph_match::GraphMatchStatement>),
    /// `begin`.
    Begin,
    /// `commit`.
    Commit,
    /// `rollback`.
    Rollback,
}

/// Collection target (explicit name or wildcard glob) in `search`/`suggest`.
#[derive(Debug, Clone, PartialEq)]
pub struct SearchTarget {
    /// Concrete schema prefix if written `schema.pattern`.
    pub schema: Option<String>,
    /// Collection name or `*` glob pattern.
    pub pattern: String,
    /// Whether `pattern` contains a wildcard `*`.
    pub is_wildcard: bool,
    pub span: Span,
}

/// Weighted field boost inside `search ... boost (title: 3.0, body: 1.0)`.
#[derive(Debug, Clone, PartialEq)]
pub struct SearchFieldBoost {
    pub field: Name,
    pub weight: Expression,
}

/// `search <query> [in (...)] [boost (...)] [min_match <expr>] [take <expr>] [skip <expr>]`.
#[derive(Debug, Clone, PartialEq)]
pub struct GlobalSearchStatement {
    pub query: Expression,
    pub targets: Vec<SearchTarget>,
    pub boosts: Vec<SearchFieldBoost>,
    pub min_match: Option<Expression>,
    pub take: Option<Expression>,
    pub skip: Option<Expression>,
    pub span: Span,
}

/// `suggest <prefix> [in (...)] [take <expr>]`.
#[derive(Debug, Clone, PartialEq)]
pub struct SuggestStatement {
    pub prefix: Expression,
    pub targets: Vec<SearchTarget>,
    pub take: Option<Expression>,
    pub span: Span,
}

/// A pipeline: a source and the operations that its rows flow through.
#[derive(Debug, Clone, PartialEq)]
pub struct Query {
    /// The common table expressions that the pipeline may name, in the order
    /// in which they are written. They are visible to the pipeline and to
    /// every pipeline inside it, and each one sees the ones before it.
    pub ctes: Vec<Cte>,
    pub source: Source,
    pub operations: Vec<Operation>,
    pub span: Span,
}

impl Query {
    pub(crate) fn has_row_locks(&self) -> bool {
        self.operations
            .iter()
            .any(|operation| matches!(operation.kind, OperationKind::LockRows(_)))
    }

    pub(crate) fn lock_clauses(&self) -> Vec<&RowLockClause> {
        self.operations
            .iter()
            .filter_map(|operation| match &operation.kind {
                OperationKind::LockRows(clauses) => Some(clauses.iter()),
                _ => None,
            })
            .flatten()
            .collect()
    }

    /// A pipeline without common table expressions.
    pub fn pipeline(source: Source, operations: Vec<Operation>, span: Span) -> Query {
        Query {
            ctes: Vec::new(),
            source,
            operations,
            span,
        }
    }
}

/// A common table expression: `with name as (<query>)`.
///
/// A CTE names a pipeline that the statement may read more than once. It is
/// resolved where it is named, so it reads the collections, the row policies,
/// and the parameters of the statement that names it.
///
/// A definition of a `with recursive` block may read its own name on the
/// right of its last `union` or `union all`, as in
/// `with recursive t as (<base> | union all (t | ...))`. The base term is the
/// rows the recursion starts from, and the recursive term is evaluated again
/// for every round of rows until it adds none.
#[derive(Debug, Clone, PartialEq)]
pub struct Cte {
    pub name: Name,
    /// Whether the block was written `with recursive`, which lets this
    /// definition read its own name in its recursive term.
    pub recursive: bool,
    pub query: Box<Query>,
    pub span: Span,
}

/// Return signature of a user-defined function.
#[derive(Debug, Clone, PartialEq)]
pub enum FunctionReturnDef {
    Scalar(Option<TypeName>),
    Table(Vec<TypeFieldDefinition>),
}

/// Where the rows of a pipeline come from.
#[derive(Debug, Clone, PartialEq)]
pub enum Source {
    /// A collection.
    Collection(Name),
    /// The `system` source of diagnostics.
    System(Span),
    /// A pipeline in parentheses.
    Subquery(Box<Query>),
    /// A table-valued function call: `my_tvf(arg1, arg2)`.
    TableFunction {
        name: Name,
        arguments: Vec<Expression>,
        span: Span,
    },
}

/// An operation of a pipeline and its span.
#[derive(Debug, Clone, PartialEq)]
pub struct Operation {
    pub kind: OperationKind,
    pub span: Span,
}

/// An expression with an optional `as` name.
#[derive(Debug, Clone, PartialEq)]
pub struct Projection {
    pub expression: Expression,
    pub alias: Option<Name>,
}

/// One item of a grouping: a key that every grouping set holds, or a modifier
/// that expands into several grouping sets.
///
/// The items of one `group by` are written once each and combine into the
/// grouping sets that the grouping produces: every set holds the keys of
/// every item, with one of the alternatives that the item offers. An item
/// that names a single key therefore adds it to every set.
#[derive(Debug, Clone, PartialEq)]
#[allow(clippy::large_enum_variant)]
pub enum GroupingItem {
    /// `a`: every grouping set holds the key.
    Key(Projection),
    /// `rollup (a, b)`: the prefixes `(a, b)`, `(a)`, and `()`.
    Rollup(Vec<Projection>),
    /// `cube (a, b)`: the four combinations `(a, b)`, `(a)`, `(b)`, and `()`.
    Cube(Vec<Projection>),
    /// `grouping sets ((a, b), (a), ())`: exactly these sets.
    Sets(Vec<Vec<Projection>>),
}

impl GroupingItem {
    /// Every key that the item names, in the order in which it is written.
    /// A key that several items or sets name appears once per naming.
    pub fn keys(&self) -> Vec<&Projection> {
        match self {
            GroupingItem::Key(key) => vec![key],
            GroupingItem::Rollup(keys) | GroupingItem::Cube(keys) => keys.iter().collect(),
            GroupingItem::Sets(sets) => sets.iter().flatten().collect(),
        }
    }

    /// Where the item is written, for an error that names it.
    pub fn span(&self) -> Span {
        match self {
            GroupingItem::Key(key) => key.expression.span,
            GroupingItem::Rollup(keys) | GroupingItem::Cube(keys) => {
                match (keys.first(), keys.last()) {
                    (Some(first), Some(last)) => first.expression.span.to(last.expression.span),
                    _ => Span::default(),
                }
            }
            GroupingItem::Sets(sets) => sets
                .iter()
                .flatten()
                .next()
                .map_or_else(Span::default, |first| first.expression.span),
        }
    }
}

/// A key of a sort.
#[derive(Debug, Clone, PartialEq)]
pub struct SortKey {
    pub expression: Expression,
    pub descending: bool,
    /// Where the nulls go; `None` takes the default of the order.
    pub nulls: Option<NullsOrder>,
}

/// Where the nulls of a sort go.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NullsOrder {
    First,
    Last,
}

/// How a join combines its two sides.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinKind {
    Inner,
    Left,
    Right,
    Full,
    Cross,
    /// The rows of the left side that have a match.
    Semi,
    /// The rows of the left side that have no match.
    Anti,
}

/// How a set operation combines two pipelines.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SetOperator {
    Union,
    UnionAll,
    Intersect,
    IntersectAll,
    Except,
    ExceptAll,
}

/// The consistency level of a statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConsistencyLevel {
    Serializable,
    Snapshot,
    ReadCommitted,
    ReadYourWrites,
    Eventual,
}

/// An assignment of a `set` operation, `field: value`.
#[derive(Debug, Clone, PartialEq)]
pub struct Assignment {
    pub field: Name,
    pub value: Expression,
}

/// One row-locking clause (`update`/`share`, optional target relations, wait policy).
#[derive(Debug, Clone, PartialEq)]
pub struct RowLockClause {
    pub mode: crate::LockMode,
    pub policy: crate::LockPolicy,
    /// Target relation aliases/names from `of ...`; empty locks every base relation.
    pub targets: Vec<Name>,
}

/// What an operation does.
#[derive(Debug, Clone, PartialEq)]
pub enum OperationKind {
    /// Lock selected base rows before applying a result limit.
    LockRows(Vec<RowLockClause>),
    /// `where <predicate>`.
    Where(Expression),
    /// `pick <expr> [as name], ...`: keep only these.
    Pick(Vec<Projection>),
    /// `extend <expr> as name, ...`: add computed fields.
    Extend(Vec<Projection>),
    /// `omit field, ...`: drop fields.
    Omit(Vec<Name>),
    /// `rename old as new, ...`.
    Rename(Vec<(Name, Name)>),
    /// `sort [-]<expr> [asc|desc] [nulls first|last], ...`.
    Sort(Vec<SortKey>),
    /// `take <count>`.
    Take(Expression),
    /// `skip <count>`.
    Skip(Expression),
    /// `distinct [<expr>, ...]`; without expressions the whole row.
    Distinct(Vec<Expression>),
    /// `get field=value, ...`: a lookup by key.
    Get(Vec<(Name, Expression)>),
    /// `group by <item>, ...`: the keys that the rows are grouped by, or the
    /// modifiers that expand into several groupings.
    Group(Vec<GroupingItem>),
    /// `agg <aggregate> [as name], ... [by <item>, ...]`.
    Aggregate {
        aggregates: Vec<Projection>,
        by: Vec<GroupingItem>,
    },
    /// `count`: the number of rows.
    Count,
    /// `join <source> [as alias] on <predicate>`.
    Join {
        kind: JoinKind,
        source: Source,
        alias: Option<Name>,
        condition: Option<Expression>,
    },
    /// `union [all] | intersect | except <source>`.
    SetOperation {
        operator: SetOperator,
        source: Source,
    },
    /// `window <expr> over (...) as name, ...`.
    Window(Vec<Projection>),
    /// `unnest <array> as name`: one row per element.
    Unnest { expression: Expression, alias: Name },
    /// `walk [out|in|both] [from <expr>] <hops> over <field>, <field> [weight <field>]`:
    /// reachable nodes from start node(s) within `hops`.
    Walk {
        /// Traversal direction (`out`, `in`, or `both`).
        direction: crate::ml::GraphDirection,
        /// Optional explicit start expression; defaults to `from` column of input rows.
        start: Option<Expression>,
        /// The number of hops to follow, which bounds the walk.
        hops: Expression,
        /// The field naming where an edge starts, in the edge relation.
        from: Name,
        /// The field naming where an edge ends, in the edge relation.
        to: Name,
        /// The field holding an edge's weight, when the walk is weighted.
        weight: Option<Name>,
    },
    /// Graph algorithms (`shortest_path`, `graph_degree`, `pagerank`, `components`,
    /// `strongly_connected_components`, `graph_communities`, `graph_betweenness`,
    /// `graph_closeness`, `graph_triangles`).
    GraphAlgo {
        kind: GraphAlgoKind,
        from: Name,
        to: Name,
    },
    /// `insert { ... }` or `insert [ { ... }, ... ]`, optionally with
    /// `if not exists` to skip rows whose keys are already present.
    Insert {
        rows: Vec<Expression>,
        if_not_exists: bool,
    },
    /// `upsert on field, ... { ... }`.
    Upsert {
        on: Vec<Name>,
        rows: Vec<Expression>,
    },
    /// `set { field: value, ... }`.
    Set(Vec<Assignment>),
    /// `delete`.
    Delete,
    /// `returning <expr> [as name], ...` after a mutation.
    Returning(Vec<Projection>),
    /// `consistency <level>`.
    Consistency(ConsistencyLevel),
    /// `hint <expr>, ...`: advice for the planner.
    Hint(Vec<Expression>),
    /// `refresh every <duration>` in a continuous aggregate.
    Refresh(Expression),
    /// `stats <target> ...` on the `system` source.
    Stats(Vec<Name>),
    /// `queries <state>` on the `system` source.
    Queries(Name),
}

/// Variant of [`OperationKind::GraphAlgo`].
#[derive(Debug, Clone, PartialEq)]
pub enum GraphAlgoKind {
    ShortestPath {
        direction: crate::ml::GraphDirection,
        start: Option<Expression>,
        target: Expression,
        max_hops: Option<Expression>,
        weight: Option<Name>,
    },
    Degree {
        node: Option<Expression>,
    },
    PageRank {
        damping: Option<Expression>,
        tolerance: Option<Expression>,
        iterations: Option<Expression>,
    },
    Components,
    StronglyConnectedComponents,
    Communities {
        iterations: Option<Expression>,
    },
    Betweenness {
        normalized: Option<Expression>,
    },
    Closeness,
    Triangles,
}

/// An expression and its span.
#[derive(Debug, Clone, PartialEq)]
pub struct Expression {
    pub kind: ExpressionKind,
    pub span: Span,
}

/// A literal value.
#[derive(Debug, Clone, PartialEq)]
pub enum Literal {
    Null,
    Bool(bool),
    Integer(u64),
    /// A number with a fraction or an exponent, as written.
    Number(String),
    String(String),
    /// A duration, in nanoseconds.
    Duration(u64),
}

/// A unary operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnaryOperator {
    Negate,
    Not,
}

/// A binary operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinaryOperator {
    Equal,
    NotEqual,
    Less,
    LessEqual,
    Greater,
    GreaterEqual,
    Add,
    Subtract,
    Multiply,
    Divide,
    Remainder,
}

/// The window of a window function.
#[derive(Debug, Clone, PartialEq)]
pub struct WindowSpecification {
    pub partition_by: Vec<Expression>,
    pub sort_by: Vec<SortKey>,
    pub frame: Option<WindowFrame>,
}

/// Which rows of the partition a window function sees.
#[derive(Debug, Clone, PartialEq)]
pub struct WindowFrame {
    pub unit: FrameUnit,
    pub start: FrameBound,
    pub end: FrameBound,
}

/// How a frame counts its bounds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameUnit {
    Rows,
    Range,
}

/// A bound of a window frame.
#[derive(Debug, Clone, PartialEq)]
pub enum FrameBound {
    UnboundedPreceding,
    Preceding(Box<Expression>),
    CurrentRow,
    Following(Box<Expression>),
    UnboundedFollowing,
}

/// A type as written, such as `string(255)` or `enum("a", "b")`.
#[derive(Debug, Clone, PartialEq)]
pub struct TypeName {
    pub name: Name,
    pub arguments: Vec<Expression>,
    /// How many `[]` brackets follow the base type.
    pub array_depth: u8,
    pub fields: Vec<TypeFieldDefinition>,
    pub span: Span,
}

/// One field of an inline composite type.
#[derive(Debug, Clone, PartialEq)]
pub struct TypeFieldDefinition {
    pub name: Name,
    pub data_type: TypeName,
    pub span: Span,
}

/// The event that creates, changes, or removes a row for a trigger.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TriggerAction {
    Insert,
    Update,
    Delete,
}

/// When a trigger fires relative to its statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TriggerTiming {
    Before,
    After,
}

/// What an expression is.
#[derive(Debug, Clone, PartialEq)]
pub enum ExpressionKind {
    Literal(Literal),
    /// A bound parameter.
    Parameter(Parameter),
    /// A field, possibly qualified: `name`, `users.name`, `row.owner_id`.
    Field(Vec<Name>),
    Unary {
        operator: UnaryOperator,
        operand: Box<Expression>,
    },
    /// Operands joined by `and`: at least two, none of them an `and`.
    And(Vec<Expression>),
    /// Operands joined by `or`: at least two, none of them an `or`.
    Or(Vec<Expression>),
    Binary {
        operator: BinaryOperator,
        left: Box<Expression>,
        right: Box<Expression>,
    },
    /// `<expr> is [not] null`.
    IsNull {
        operand: Box<Expression>,
        negated: bool,
    },
    /// `<expr> [not] in [<expr>, ...]`.
    InList {
        operand: Box<Expression>,
        list: Vec<Expression>,
        negated: bool,
    },
    /// `<expr> [not] in <expr>`, where the right side is a list valued
    /// expression or a subquery.
    InExpression {
        operand: Box<Expression>,
        set: Box<Expression>,
        negated: bool,
    },
    /// `<expr> [not] between <low> and <high>`.
    Between {
        operand: Box<Expression>,
        low: Box<Expression>,
        high: Box<Expression>,
        negated: bool,
    },
    /// `<expr> [not] like <pattern>`.
    Like {
        operand: Box<Expression>,
        pattern: Box<Expression>,
        negated: bool,
    },
    /// A function call: `name(args)`, `count(distinct x)`, `count(*)`, and a
    /// window function with `over (...)`.
    Call {
        name: Name,
        arguments: Vec<Expression>,
        distinct: bool,
        star: bool,
        over: Option<WindowSpecification>,
    },
    /// `cast(<expr> as <type>)`.
    Cast {
        operand: Box<Expression>,
        target: TypeName,
    },
    /// `<expr> collate binary|nocase`.
    Collate {
        operand: Box<Expression>,
        collation: crate::collation::Collation,
    },
    /// `case [<operand>] when ... then ... [else ...] end`.
    Case {
        operand: Option<Box<Expression>>,
        branches: Vec<(Expression, Expression)>,
        otherwise: Option<Box<Expression>>,
    },
    /// `[a, b, c]`.
    Array(Vec<Expression>),
    /// `{ field: value, ... }`.
    Object(Vec<(Name, Expression)>),
    /// `<expr>[<index>]`.
    Index {
        operand: Box<Expression>,
        index: Box<Expression>,
    },
    /// `exists (<query>)`.
    Exists(Box<Query>),
    /// `(<query>)` used as a value.
    Subquery(Box<Query>),
}

/// A table whose rows are read from outside this database.
#[derive(Debug, Clone, PartialEq)]
pub struct ExternalTableDefinition {
    /// Its name.
    pub name: Name,
    /// Whether an existing table of the same name is left alone.
    pub if_not_exists: bool,
    /// What reads it: `file`, `s3`, `http`, `kafka` or `lake`.
    pub using: String,
    /// The location string, as written.
    pub location: String,
    /// The columns, with the type each was written as. The type is resolved
    /// when the table is created, because a catalogue name is not a type until
    /// the catalogue is known.
    pub columns: Vec<(String, TypeName)>,
    /// The format, when one was named.
    pub format: Option<String>,
    /// The compression, when one was named.
    pub compression: Option<String>,
    /// Options the connector reads, as `key = 'value'` pairs.
    pub options: std::collections::BTreeMap<String, String>,
}

/// The definition of a collection.
#[derive(Debug, Clone, PartialEq)]
pub struct CollectionDefinition {
    pub name: Name,
    pub if_not_exists: bool,
    pub items: Vec<CollectionItem>,
}

/// An item of a collection definition.
#[derive(Debug, Clone, PartialEq)]
pub enum CollectionItem {
    Field(FieldDefinition),
    Index(IndexDefinition),
    /// `store row|column for (fields)`.
    Store {
        layout: StoreLayout,
        fields: Vec<Name>,
        span: Span,
    },
    /// `foreign key (fields) references collection (fields)`.
    ForeignKey(ForeignKeyDefinition),
    /// `exclude (field with =, ...)`.
    Exclusion(ExclusionDefinition),
    /// `partition by (field)`.
    Partition(Vec<Name>),
    /// `partition by range (field) (boundary, ...)`.
    PartitionRange {
        field: Name,
        boundaries: Vec<Expression>,
    },
    /// `partition by list (field) (value, ...)`.
    PartitionList {
        field: Name,
        values: Vec<Expression>,
    },
    /// `retention <duration>`.
    Retention(Expression),
    /// `downsample { after <age> : <function> per <interval>, ... }`.
    Downsample(Vec<DownsampleRule>),
    /// `timeseries (ts, bucket 1h)`.
    TimeSeries {
        field: Name,
        bucket: Expression,
    },
    /// `schemaless`: a field the collection does not declare is kept in a JSON
    /// document rather than refused.
    Schemaless(Span),
}

/// Where a group of fields is stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoreLayout {
    Row,
    Column,
}

/// A rule of a downsample block.
#[derive(Debug, Clone, PartialEq)]
pub struct DownsampleRule {
    pub after: Expression,
    pub function: Name,
    pub per: Expression,
    pub span: Span,
}

/// The definition of a field.
#[derive(Debug, Clone, PartialEq)]
pub struct FieldDefinition {
    pub name: Name,
    pub data_type: TypeName,
    pub constraints: Vec<FieldConstraint>,
    pub span: Span,
}

/// The definition of a parameter of a procedure or function.
#[derive(Debug, Clone, PartialEq)]
pub struct ProcedureParameterDefinition {
    pub mode: crate::catalog::ParameterMode,
    pub name: Name,
    pub data_type: TypeName,
    pub span: Span,
}

/// One statement inside a procedural block (`create procedure ... as { ... }`
/// or `transaction { ... }`).
#[derive(Debug, Clone, PartialEq)]
pub enum ProcedureStatement {
    Let {
        name: Name,
        data_type: Option<TypeName>,
        expression: Expression,
        span: Span,
    },
    Set {
        variable: Name,
        expression: Expression,
        span: Span,
    },
    Query(Query),
    SelectInto {
        variables: Vec<Name>,
        query: Query,
        strict: bool,
        span: Span,
    },
    Return {
        expression: Option<Expression>,
        span: Span,
    },
    ReturnNext {
        expressions: Vec<Expression>,
        span: Span,
    },
    ReturnQuery {
        query: Query,
        span: Span,
    },
    If {
        branches: Vec<(Expression, Vec<ProcedureStatement>)>,
        otherwise: Option<Vec<ProcedureStatement>>,
        span: Span,
    },
    Case {
        subject: Option<Expression>,
        branches: Vec<(Expression, Vec<ProcedureStatement>)>,
        otherwise: Option<Vec<ProcedureStatement>>,
        span: Span,
    },
    While {
        condition: Expression,
        body: Vec<ProcedureStatement>,
        span: Span,
    },
    Repeat {
        count: Expression,
        body: Vec<ProcedureStatement>,
        span: Span,
    },
    ForQuery {
        variable: Name,
        source: Query,
        body: Vec<ProcedureStatement>,
        span: Span,
    },
    DeclareCursor {
        name: Name,
        query: Query,
        span: Span,
    },
    ForCursor {
        variable: Name,
        cursor: Name,
        body: Vec<ProcedureStatement>,
        span: Span,
    },
    FetchCursor {
        cursor: Name,
        variable: Name,
        span: Span,
    },
    CloseCursor {
        cursor: Name,
        span: Span,
    },
    TryCatch {
        try_body: Vec<ProcedureStatement>,
        error_variable: Option<Name>,
        catch_body: Vec<ProcedureStatement>,
        span: Span,
    },
    Savepoint {
        name: Name,
        span: Span,
    },
    RollbackToSavepoint {
        name: Name,
        span: Span,
    },
    ReleaseSavepoint {
        name: Name,
        span: Span,
    },
    Call {
        name: Name,
        arguments: Vec<Expression>,
        span: Span,
    },
    Raise {
        message: Expression,
        span: Span,
    },
    Break(Span),
    Continue(Span),
    Transaction {
        statements: Vec<ProcedureStatement>,
        span: Span,
    },
}

/// The body of a procedure: zero or more scalar variables, then a pipeline,
/// loop, transaction, or full procedural statement block.
#[derive(Debug, Clone, PartialEq)]
pub struct ProcedureBody {
    pub variables: Vec<ProcedureVariableDefinition>,
    pub kind: ProcedureBodyKind,
    pub span: Span,
}

/// The result-producing part of a procedure body.
#[derive(Debug, Clone, PartialEq)]
pub enum ProcedureBodyKind {
    /// A read-only pipeline.
    Query(Query),
    /// `repeat <count> { <query> }`: run the pipeline once per iteration and
    /// concatenate the rows. `$iteration` is the 1-based counter.
    Repeat {
        count: Expression,
        query: Query,
        span: Span,
    },
    /// `for <name> in (<source>) { <query> }`: run the body once for every row
    /// of a one-column source, in source order, and concatenate its rows. The
    /// row value is named `$<name>`.
    For {
        variable: Name,
        source: Query,
        body: Query,
        span: Span,
    },
    /// `while <condition> { set <name> = <value>; ... <query> }`: run the
    /// assignments and body query while the condition holds, concatenating the
    /// rows the body returns.
    While {
        condition: Expression,
        assignments: Vec<ProcedureAssignmentDefinition>,
        query: Query,
        span: Span,
    },
    /// `transaction { <stmt>; ... }`: run the statements in order, atomically.
    Transaction {
        statements: Vec<ProcedureStatement>,
        span: Span,
    },
    /// Full procedural block `{ <stmt>; ... }`.
    Block {
        statements: Vec<ProcedureStatement>,
        span: Span,
    },
}

impl ProcedureBodyKind {
    pub fn span(&self) -> Span {
        match self {
            ProcedureBodyKind::Query(query) => query.span,
            ProcedureBodyKind::Repeat { span, .. }
            | ProcedureBodyKind::For { span, .. }
            | ProcedureBodyKind::While { span, .. }
            | ProcedureBodyKind::Transaction { span, .. }
            | ProcedureBodyKind::Block { span, .. } => *span,
        }
    }
}

/// A `set` inside a procedure's `while` body.
#[derive(Debug, Clone, PartialEq)]
pub struct ProcedureAssignmentDefinition {
    pub variable: Name,
    pub expression: Expression,
    pub span: Span,
}

/// A scalar variable declared in a procedure body.
#[derive(Debug, Clone, PartialEq)]
pub struct ProcedureVariableDefinition {
    pub name: Name,
    pub expression: Expression,
    pub span: Span,
}

/// Whose security context a procedure body runs under.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ProcedureSecurity {
    /// The caller's security context.
    #[default]
    Invoker,
    /// The context of the session that defined the procedure.
    Definer,
}

/// A constraint of a field.
#[derive(Debug, Clone, PartialEq)]
pub enum FieldConstraint {
    Primary(Span),
    AutoIncrement(Span),
    NotNull(Span),
    Nullable(Span),
    Unique(Span),
    Encrypted(Span),
    Default(Expression),
    Check(Expression),
    /// `collation binary` or `collation nocase`: how the text values of the
    /// field compare. The parser refuses a name that is not a collation, so
    /// the constraint always carries one.
    Collation {
        collation: crate::collation::Collation,
        span: Span,
    },
}

/// The definition of an index.
#[derive(Debug, Clone, PartialEq)]
pub struct IndexDefinition {
    pub name: Name,
    pub fields: Vec<Name>,
    /// The direction of every field inside the index key, in the order of
    /// `fields`. A descending field is stored in reverse, so a forward scan
    /// of the index delivers `order by field desc` without a sort.
    pub directions: Vec<crate::keys::Direction>,
    pub using: Option<Name>,
    pub unique: bool,
    pub span: Span,
}

/// A change of a collection.
#[derive(Debug, Clone, PartialEq)]
pub struct AlterCollection {
    pub name: Name,
    pub changes: Vec<CollectionChange>,
}

/// One change of an `alter collection`.
#[derive(Debug, Clone, PartialEq)]
pub enum CollectionChange {
    AddField(FieldDefinition),
    DropField(Name),
    RenameField { from: Name, to: Name },
    AddIndex(IndexDefinition),
    DropIndex(Name),
    AddForeignKey(ForeignKeyDefinition),
    DropForeignKey(Name),
    AddExclusion(ExclusionDefinition),
    DropExclusion(Name),
}

/// A foreign key: the local fields of a collection hold the values of a key
/// of another collection.
///
/// The constraint is enforced with `restrict`: a child row may only hold the
/// values of a parent row that exists, and a parent row that a child row
/// names cannot be deleted or changed.
#[derive(Debug, Clone, PartialEq)]
pub struct ForeignKeyDefinition {
    /// The name of the constraint, when the definition gives one. A
    /// collection that does not name its constraints receives a name from
    /// the fields that the constraint spans.
    pub name: Option<Name>,
    /// The fields of the collection whose definition holds the constraint, in
    /// the same order as `parent_fields`.
    pub fields: Vec<Name>,
    /// The collection that the local fields reference.
    pub parent: Name,
    /// The fields of the parent that the local fields hold the values of, in
    /// the order of the key that they name. An empty list names the primary
    /// key of the parent.
    pub parent_fields: Vec<Name>,
    pub span: Span,
}

/// An exclusion constraint: no two rows of a collection agree on the fields
/// that it spans.
///
/// Only equality is implemented, so the constraint is written
/// `exclude (field with =, ...)` and promises that no two rows hold the same
/// values in those fields. A row that holds a null in one of them promises
/// nothing, which is the standard behavior of an exclusion constraint over a
/// nullable column and the same rule that a unique index follows. Range and
/// overlap operators (`<`, `<=`, `>`, `>=`, `&&`) are refused where the
/// definition is parsed, rather than accepted and enforced as something that
/// they are not.
#[derive(Debug, Clone, PartialEq)]
pub struct ExclusionDefinition {
    /// The name of the constraint, when the definition gives one. A
    /// collection that does not name its constraints receives a name from
    /// the fields that the constraint spans.
    pub name: Option<Name>,
    /// The fields that the constraint spans, in the order written.
    pub fields: Vec<Name>,
    pub span: Span,
}

/// `merge into target using source on <condition> when ... then ...`.
///
/// A merge reads the rows of a source and the rows of a target that the
/// condition matches, and changes both kinds in one statement: a target row
/// that one source row matches is updated, and a source row that no target
/// row matches is inserted. The statement is refused when more than one
/// source row matches one target row, because the row to update with would
/// then depend on the order in which the source is read.
#[derive(Debug, Clone, PartialEq)]
pub struct Merge {
    /// The common table expressions that the source reads, in order. Each one
    /// sees the definitions written before it, as everywhere else.
    pub ctes: Vec<Cte>,
    /// The collection whose rows the statement changes.
    pub target: Name,
    /// A name by which the condition and the assignments may address the
    /// fields of the target, other than the name of the collection.
    pub target_alias: Option<Name>,
    /// The rows that the statement matches the target against.
    pub source: Source,
    /// A name by which the condition and the assignments may address the
    /// fields of the source.
    pub source_alias: Option<Name>,
    /// The condition under which a row of the source matches a row of the
    /// target.
    pub condition: Expression,
    /// The assignments of `when matched then update set { ... }`, or `None`
    /// when the statement does not update the rows that it matches.
    pub matched: Option<Vec<Assignment>>,
    /// The fields of `when not matched then insert { ... }`, or `None` when
    /// the statement does not insert the rows that match nothing.
    pub not_matched: Option<Vec<(Name, Expression)>>,
    /// The fields that `| returning` asks for. An empty list returns nothing.
    pub returning: Vec<Projection>,
    pub span: Span,
}

/// `create stream job name from stream <s> window ...`.
///
/// A stream job groups a change stream's rows into windows by their event time
/// and writes an aggregate per window. The window is declared, because whether
/// a row belongs to `[10:00, 10:01)` is a question about the row rather than
/// about when the engine saw it.
#[derive(Debug, Clone, PartialEq)]
pub struct StreamJobDefinition {
    pub name: Name,
    /// The change stream it reads.
    pub stream: Name,
    /// The window kind: `tumbling` or `hopping`.
    pub window: String,
    /// The window's length, in microseconds.
    pub window_micros: u64,
    /// How often a window starts, in microseconds.
    pub slide_micros: u64,
    /// The timestamp field whose value places a row in a window.
    pub time_field: Name,
    /// The aggregate body, as a pipeline `agg` expression list.
    pub aggregates: String,
    /// How late a row may arrive, in microseconds.
    pub allowed_lateness_micros: u64,
    /// The collection the window rows go into.
    pub sink: Name,
    /// The sink field that addresses a window row.
    pub key: Name,
    /// How often it runs, in microseconds.
    pub every_micros: u64,
    pub if_not_exists: bool,
    pub span: Span,
}

/// `create pipeline name from <kind> "<location>" ...`.
///
/// A pipeline is a source, an optional transform, and a sink, declared once and
/// run on a schedule. It is what a person writes when rows must keep arriving
/// without an application polling for them.
#[derive(Debug, Clone, PartialEq)]
pub struct PipelineDefinition {
    pub name: Name,
    /// The connector kind, such as `kafka`.
    pub source_kind: String,
    /// The connector's location or name.
    pub source_location: String,
    /// The connector's options, such as a topic and a group.
    pub options: std::collections::BTreeMap<String, String>,
    /// The transformation, as a pipeline body over the record's fields.
    pub transform: Option<String>,
    /// The collection the rows go into.
    pub sink: Name,
    /// The sink field that addresses a row.
    pub key: Name,
    /// `stop`, `retry`, or `dead letter <collection>`.
    pub on_error: Option<String>,
    /// The collection a dead-letter policy writes to.
    pub dead_letter: Option<Name>,
    /// How often it polls, in microseconds.
    pub every_micros: u64,
    pub if_not_exists: bool,
    pub span: Span,
}

/// `create archive name from <collection> to <location> [where <predicate>]`.
///
/// An archive is a copy of a collection's rows in an object store, kept there
/// and queried in place: nothing is restored to read it. It is a table, so a
/// query over it is an ordinary query and a filter is the engine's own.
#[derive(Debug, Clone, PartialEq)]
pub struct ArchiveDefinition {
    pub name: Name,
    /// The collection whose rows it holds.
    pub collection: Name,
    /// The prefix in the object store.
    pub location: String,
    /// A predicate that selects the rows to archive, as written.
    pub filter: Option<String>,
    pub if_not_exists: bool,
    pub span: Span,
}

/// `create transform name from <pipeline> into <collection> ...`.
///
/// A transform is a pipeline that runs on a schedule and writes its result into
/// a collection. The target is a collection rather than a view because the
/// caller names its key: that is what makes a rerun an update and not a
/// duplicate.
#[derive(Debug, Clone, PartialEq)]
pub struct TransformDefinition {
    pub name: Name,
    /// The pipeline that produces the rows, as written.
    pub source: String,
    /// The collection the rows are written to.
    pub target: Name,
    /// The target field that addresses a row.
    pub key: Name,
    /// `upsert` or `replace`.
    pub mode: String,
    /// How often it runs, in microseconds.
    pub every_micros: u64,
    pub if_not_exists: bool,
    pub span: Span,
}

/// `create data stream name on collection stages { hot, warm after 7d, ... }`.
///
/// A data stream is a collection plus the policy that says how its rows age:
/// when they move to compressed storage and when they are removed. The
/// collection is the storage; the stream is the lifecycle.
#[derive(Debug, Clone, PartialEq)]
pub struct DataStreamDefinition {
    pub name: Name,
    /// The collection it manages.
    pub collection: Name,
    /// The timestamp field whose age decides a stage.
    pub time_field: Name,
    /// The stages, in the order the declaration wrote them.
    pub stages: Vec<DataStreamStage>,
    /// Whether an existing stream of the same name is left alone.
    pub if_not_exists: bool,
    pub span: Span,
}

/// One stage of a data stream's policy.
#[derive(Debug, Clone, PartialEq)]
pub struct DataStreamStage {
    /// `hot`, `warm`, `cold` or `delete`.
    pub name: Name,
    /// How old a row must be, when the stage names an age.
    pub after: Option<u64>,
}

/// `create change stream name on collection [where predicate]`.
///
/// A change stream is a named, durable cursor over the database's logical
/// change log, narrowed to one collection and, when it says, to the changes a
/// predicate accepts. It is the interface a CDC consumer reads: the cursor is
/// in the catalog, so a consumer that stops resumes where it stopped rather
/// than replaying the collection's history.
#[derive(Debug, Clone, PartialEq)]
pub struct ChangeStreamDefinition {
    pub name: Name,
    /// The collection whose changes it carries, or every collection when the
    /// declaration names none.
    pub collection: Option<Name>,
    /// The kinds it accepts: `insert`, `update`, `delete`, or a subset.
    pub kinds: Vec<String>,
    /// A predicate over the change, as the declaration wrote it.
    ///
    /// The columns bound are the change's own: `kind`, `collection`,
    /// `sequence`, `time`, and `before`/`after` as their fields' names. The
    /// text is kept rather than the parsed expression because the catalog
    /// stores the declaration, and re-analyzing it at read time is what keeps a
    /// stored stream consistent with the schema it was declared against.
    pub filter: Option<String>,
    pub span: Span,
}

/// `create continuous agg name from source { | ... }`.
#[derive(Debug, Clone, PartialEq)]
pub struct ContinuousAggregate {
    pub name: Name,
    pub source: Name,
    pub operations: Vec<Operation>,
    /// The source pipeline as written, without the `refresh every` operation.
    pub query: String,
}

/// `create role name { ... }`.
#[derive(Debug, Clone, PartialEq)]
pub struct RoleDefinition {
    pub name: Name,
    pub rules: Vec<PrivilegeRule>,
    /// `create or replace role`: replace a role of the same name.
    pub replace: bool,
}

/// `grant|deny privilege, ... on kind(targets)`.
#[derive(Debug, Clone, PartialEq)]
pub struct PrivilegeRule {
    pub grant: bool,
    pub privileges: Vec<Name>,
    /// The fields that a privilege applies to, by privilege name. A
    /// privilege without an entry applies to the whole collection.
    pub fields: BTreeMap<String, Vec<Name>>,
    pub object_kind: Name,
    pub objects: Vec<Name>,
    pub span: Span,
}

/// `create policy name { when ... then ... log: ... }`.
#[derive(Debug, Clone, PartialEq)]
pub struct RulePolicy {
    pub name: Name,
    pub rules: Vec<PolicyRule>,
    pub log: Option<Expression>,
    /// `create or replace policy`: replace a rule policy of the same name.
    pub replace: bool,
}

/// `when <condition> then <action>`.
#[derive(Debug, Clone, PartialEq)]
pub struct PolicyRule {
    pub condition: Expression,
    pub action: Name,
    pub span: Span,
}

/// `policy name on collection { ... }`.
#[derive(Debug, Clone, PartialEq)]
pub struct CollectionPolicy {
    pub name: Name,
    pub collection: Name,
    pub items: Vec<PolicyItem>,
    /// `create or replace policy name on collection`: replace a row policy
    /// of the same name.
    pub replace: bool,
}

/// An item of a collection policy.
#[derive(Debug, Clone, PartialEq)]
pub enum PolicyItem {
    /// `filter: <predicate>`: the rows that a session may see.
    Filter(Expression),
    /// `mask field: <expr> [for <roles>]`.
    Mask {
        field: Name,
        expression: Expression,
        roles: Option<Expression>,
        span: Span,
    },
    /// `encrypt field with <key>`.
    Encrypt {
        field: Name,
        key: Expression,
        span: Span,
    },
    /// `deny where <predicate>`.
    Deny(Expression),
    /// `audit: <scope>`.
    Audit(Vec<Name>),
}

/// `audit on collection { ... }`.
#[derive(Debug, Clone, PartialEq)]
pub struct AuditDefinition {
    pub collection: Name,
    pub track: Vec<Name>,
    pub retention: Option<Retention>,
    pub tamper_proof: Option<Expression>,
}

/// A retention period, such as `7 years` or `90d`.
#[derive(Debug, Clone, PartialEq)]
pub enum Retention {
    Duration(Expression),
    Calendar { count: u64, unit: Name },
}

impl Expression {
    /// The expressions directly inside this one, for walking. A subquery is a
    /// query of its own and is not entered.
    pub fn children(&self) -> Vec<&Expression> {
        let mut children: Vec<&Expression> = Vec::new();
        match &self.kind {
            ExpressionKind::Literal(_)
            | ExpressionKind::Parameter(_)
            | ExpressionKind::Field(_)
            | ExpressionKind::Exists(_)
            | ExpressionKind::Subquery(_) => {}
            ExpressionKind::Unary { operand, .. }
            | ExpressionKind::IsNull { operand, .. }
            | ExpressionKind::Cast { operand, .. }
            | ExpressionKind::Collate { operand, .. } => children.push(operand),
            ExpressionKind::And(operands)
            | ExpressionKind::Or(operands)
            | ExpressionKind::Array(operands) => children.extend(operands.iter()),
            ExpressionKind::Binary { left, right, .. } => {
                children.push(left);
                children.push(right);
            }
            ExpressionKind::InList { operand, list, .. } => {
                children.push(operand);
                children.extend(list.iter());
            }
            ExpressionKind::InExpression { operand, set, .. } => {
                children.push(operand);
                children.push(set);
            }
            ExpressionKind::Between {
                operand, low, high, ..
            } => {
                children.push(operand);
                children.push(low);
                children.push(high);
            }
            ExpressionKind::Like {
                operand, pattern, ..
            } => {
                children.push(operand);
                children.push(pattern);
            }
            ExpressionKind::Call { arguments, .. } => children.extend(arguments.iter()),
            ExpressionKind::Case {
                operand,
                branches,
                otherwise,
            } => {
                if let Some(operand) = operand {
                    children.push(operand);
                }
                for (when, then) in branches {
                    children.push(when);
                    children.push(then);
                }
                if let Some(otherwise) = otherwise {
                    children.push(otherwise);
                }
            }
            ExpressionKind::Object(entries) => {
                for (_, value) in entries {
                    children.push(value);
                }
            }
            ExpressionKind::Index { operand, index } => {
                children.push(operand);
                children.push(index);
            }
        }
        children
    }

    /// The expressions directly inside this one, for rewriting. A subquery
    /// is a query of its own and is not entered.
    pub fn children_mut(&mut self) -> Vec<&mut Expression> {
        let mut children: Vec<&mut Expression> = Vec::new();
        match &mut self.kind {
            ExpressionKind::Literal(_)
            | ExpressionKind::Parameter(_)
            | ExpressionKind::Field(_)
            | ExpressionKind::Exists(_)
            | ExpressionKind::Subquery(_) => {}
            ExpressionKind::Unary { operand, .. }
            | ExpressionKind::IsNull { operand, .. }
            | ExpressionKind::Cast { operand, .. }
            | ExpressionKind::Collate { operand, .. } => children.push(operand),
            ExpressionKind::And(operands)
            | ExpressionKind::Or(operands)
            | ExpressionKind::Array(operands) => children.extend(operands.iter_mut()),
            ExpressionKind::Binary { left, right, .. } => {
                children.push(left);
                children.push(right);
            }
            ExpressionKind::InList { operand, list, .. } => {
                children.push(operand);
                children.extend(list.iter_mut());
            }
            ExpressionKind::InExpression { operand, set, .. } => {
                children.push(operand);
                children.push(set);
            }
            ExpressionKind::Between {
                operand, low, high, ..
            } => {
                children.push(operand);
                children.push(low);
                children.push(high);
            }
            ExpressionKind::Like {
                operand, pattern, ..
            } => {
                children.push(operand);
                children.push(pattern);
            }
            ExpressionKind::Call {
                arguments, over, ..
            } => {
                children.extend(arguments.iter_mut());
                if let Some(over) = over {
                    children.extend(over.partition_by.iter_mut());
                    children.extend(over.sort_by.iter_mut().map(|key| &mut key.expression));
                    if let Some(frame) = &mut over.frame {
                        for bound in [&mut frame.start, &mut frame.end] {
                            if let FrameBound::Preceding(offset) | FrameBound::Following(offset) =
                                bound
                            {
                                children.push(offset);
                            }
                        }
                    }
                }
            }
            ExpressionKind::Case {
                operand,
                branches,
                otherwise,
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
            ExpressionKind::Object(entries) => {
                children.extend(entries.iter_mut().map(|(_, value)| value))
            }
            ExpressionKind::Index { operand, index } => {
                children.push(operand);
                children.push(index);
            }
        }
        children
    }
}
