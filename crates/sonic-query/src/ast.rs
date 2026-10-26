//! The syntax tree of SonicQL.
//!
//! The tree records what a statement says, not whether it makes sense: the
//! analyzer resolves the names against the catalog and checks the types.
//! Every node carries the span of the text it came from, so that an error at
//! any stage can point at the part of the query that caused it.

use crate::token::{Parameter, Span};

/// A sequence of statements.
#[derive(Debug, Clone, PartialEq)]
pub struct Script {
    pub statements: Vec<Statement>,
}

/// A name, such as a collection or a field.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Name {
    pub value: String,
    pub span: Span,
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
    /// `create collection name { ... }`.
    CreateCollection(CollectionDefinition),
    /// `alter collection name { add ..., drop ..., rename ... }`.
    AlterCollection(AlterCollection),
    /// `drop collection [if exists] name`.
    DropCollection { name: Name, if_exists: bool },
    /// `truncate collection name`.
    TruncateCollection { name: Name },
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
    /// `create continuous agg name from source { | ... }`.
    CreateContinuousAggregate(ContinuousAggregate),
    /// `create role name { grant ... deny ... }`.
    CreateRole(RoleDefinition),
    /// `create policy name { when ... then ... }`.
    CreateRulePolicy(RulePolicy),
    /// `policy name on collection { filter: ... mask ... }`.
    Policy(CollectionPolicy),
    /// `audit on collection { track: ... }`.
    Audit(AuditDefinition),
    /// `begin`.
    Begin,
    /// `commit`.
    Commit,
    /// `rollback`.
    Rollback,
}

/// A pipeline: a source and the operations that its rows flow through.
#[derive(Debug, Clone, PartialEq)]
pub struct Query {
    pub source: Source,
    pub operations: Vec<Operation>,
    pub span: Span,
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
    Except,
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

/// What an operation does.
#[derive(Debug, Clone, PartialEq)]
pub enum OperationKind {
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
    /// `group by <expr> [as name], ...`.
    Group(Vec<Projection>),
    /// `agg <aggregate> [as name], ... [by <expr> [as name], ...]`.
    Aggregate {
        aggregates: Vec<Projection>,
        by: Vec<Projection>,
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
    /// `insert { ... }` or `insert [ { ... }, ... ]`.
    Insert(Vec<Expression>),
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
    pub span: Span,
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
    /// `retention <duration>`.
    Retention(Expression),
    /// `downsample { after <age> : <function> per <interval>, ... }`.
    Downsample(Vec<DownsampleRule>),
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
}

/// The definition of an index.
#[derive(Debug, Clone, PartialEq)]
pub struct IndexDefinition {
    pub name: Name,
    pub fields: Vec<Name>,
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
}

/// `create continuous agg name from source { | ... }`.
#[derive(Debug, Clone, PartialEq)]
pub struct ContinuousAggregate {
    pub name: Name,
    pub source: Name,
    pub operations: Vec<Operation>,
}

/// `create role name { ... }`.
#[derive(Debug, Clone, PartialEq)]
pub struct RoleDefinition {
    pub name: Name,
    pub rules: Vec<PrivilegeRule>,
}

/// `grant|deny privilege, ... on kind(targets)`.
#[derive(Debug, Clone, PartialEq)]
pub struct PrivilegeRule {
    pub grant: bool,
    pub privileges: Vec<Name>,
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
            | ExpressionKind::Cast { operand, .. } => children.push(operand),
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
