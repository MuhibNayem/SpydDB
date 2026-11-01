//! The analyzer: from a syntax tree to a plan.
//!
//! Analysis resolves every name against the catalog and the columns that the
//! pipeline has built so far, gives every expression its type, refuses what
//! cannot mean anything, such as a string compared with a number, and turns
//! literals into values of the column they meet, so that `status == "active"`
//! compares the position of an enum variant and `created > "2026-01-01"`
//! compares a timestamp. Every error names the place in the query where it
//! arises, and an unknown name suggests the nearest one that exists.

use std::cell::Cell;
use std::collections::HashMap;
use std::sync::Arc;

use sonic_core::SonicResult;
use sonic_core::types::datum::{DataType, Value};

use crate::ast::{
    self, BinaryOperator, CollectionDefinition, ConsistencyLevel, Expression, ExpressionKind,
    IndexDefinition, Literal, Name, Operation, OperationKind, Query, Source, Statement,
    StatementKind, UnaryOperator,
};
use crate::catalog::{Catalog, CollectionSchema, resolve_type};
use crate::diagnostic::{not_available, semantic_error};
use crate::expr::{
    Arithmetic, ArithmeticOp, CompareOp, DIVISION_SCALE, Expr, Function, LikePattern, Member,
    TimeField, TimeUnit, micros_of_duration, parse_decimal,
};
use crate::plan::{
    Access, Column, Frame, FrameEdge, Plan, Scan, SortKey, WindowFunction, WindowKind,
};
use crate::security::Session;
use crate::token::{Parameter, Span};
use crate::types::{
    Type, coerce, common_numeric_type, comparable, is_integer_type, is_numeric_type,
};

/// The parameters of a statement, in the order of their positions.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Parameters {
    /// Named parameters by name, in order of first appearance.
    pub named: Vec<String>,
    /// The highest positional parameter, `$1` being 1.
    pub positional: usize,
    /// The type that a parameter meets, by position, when it is compared
    /// with a field whose values a text does not compare with: an enum, a
    /// timestamp, or a date. A value bound to it is converted, so that
    /// `status == $1` finds the rows of the variant named by `$1`.
    pub types: Vec<Option<DataType>>,
}

impl Parameters {
    /// Number of values that the statement needs bound.
    pub fn count(&self) -> usize {
        self.named.len().max(self.positional)
    }
}

/// A statement, analyzed.
#[derive(Debug, Clone)]
pub enum Bound {
    Query(Plan),
    Explain {
        analyze: bool,
        statement: Box<Bound>,
    },
    Insert(Insert),
    Update(Update),
    Delete(Delete),
    CreateCollection(CollectionDefinition),
    DropCollection {
        name: Name,
        if_exists: bool,
    },
    TruncateCollection {
        name: Name,
    },
    CreateIndex {
        collection: Name,
        index: IndexDefinition,
    },
    /// A report on the database itself.
    System(SystemReport),
    AlterCollection(crate::ast::AlterCollection),
    DropIndex {
        name: Name,
        collection: Name,
        if_exists: bool,
    },
    CreateRole(crate::ast::RoleDefinition),
    CreatePolicy(crate::ast::CollectionPolicy),
}

/// What `system | ...` reports on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SystemReport {
    BufferPool,
    Wal,
    Storage,
    Collection(String),
    Collections,
    Queries,
}

/// What a write returns: expressions over the row it wrote.
#[derive(Debug, Clone)]
pub struct Returning {
    pub expressions: Vec<Expr>,
    pub columns: Vec<Column>,
}

/// An insert, or with `upsert` set, an insert that updates the row that
/// already holds the same key.
#[derive(Debug, Clone)]
pub struct Insert {
    pub collection: Arc<CollectionSchema>,
    pub rows: Vec<RowSource>,
    /// For an upsert, the positions of the fields that identify the row.
    pub upsert: Option<Vec<usize>>,
    pub returning: Option<Returning>,
}

/// Where the rows of an insert come from.
#[derive(Debug, Clone)]
pub enum RowSource {
    /// A value for every live field, in the order of the collection: `None`
    /// where the row leaves the field to its default.
    Fields(Vec<Option<Expr>>),
    /// A parameter, bound to a document that holds one row, or to an array
    /// of such documents.
    Parameter(usize),
}

/// An update of the rows that a plan reads.
#[derive(Debug, Clone)]
pub struct Update {
    pub collection: Arc<CollectionSchema>,
    /// The rows to update, with every field of the collection.
    pub target: Plan,
    /// New values, by position, computed from the row as it was.
    pub assignments: Vec<(usize, Expr)>,
    pub returning: Option<Returning>,
}

/// A delete of the rows that a plan reads.
#[derive(Debug, Clone)]
pub struct Delete {
    pub collection: Arc<CollectionSchema>,
    pub target: Plan,
    pub returning: Option<Returning>,
}

/// Analyze `statement`, written in `source`, against `catalog`.
pub fn analyze(
    statement: &Statement,
    catalog: &Catalog,
    source: &str,
) -> SonicResult<(Bound, Parameters)> {
    analyze_with(statement, catalog, source, None)
}

/// Analyze a statement for a session, applying its row policies to every
/// collection that it reads.
pub fn analyze_as(
    statement: &Statement,
    catalog: &Catalog,
    source: &str,
    session: &Session,
) -> SonicResult<(Bound, Parameters)> {
    analyze_with(statement, catalog, source, Some(session))
}

fn analyze_with(
    statement: &Statement,
    catalog: &Catalog,
    source: &str,
    session: Option<&Session>,
) -> SonicResult<(Bound, Parameters)> {
    let mut analyzer = Analyzer {
        catalog,
        source,
        session,
        policy_session: None,
        parameters: Parameters::default(),
        prefer_left: None,
        output_serial: Cell::new(0),
    };
    let bound = analyzer.statement(statement)?;
    Ok((bound, analyzer.parameters))
}

/// Analyze a policy expression against a collection for `session`.
///
/// Policy expressions may use `row.<field>` for a column and `session.user`,
/// `session.user_id`, `session.role`, `session.roles`, or `session.tenant`.
/// The session values become literals at compile time; the row members stay
/// column references.
pub fn analyze_policy_expression(
    catalog: &Catalog,
    collection: &CollectionSchema,
    policy: &str,
    text: &str,
    session: &Session,
) -> SonicResult<Expr> {
    compile_policy_expression(catalog, collection, policy, text, session, true)
}

/// Compile a masking expression. Unlike a policy predicate, a mask has the
/// type of the field it replaces.
pub fn analyze_mask_expression(
    catalog: &Catalog,
    collection: &CollectionSchema,
    policy: &str,
    text: &str,
    session: &Session,
) -> SonicResult<Expr> {
    compile_policy_expression(catalog, collection, policy, text, session, false)
}

fn compile_policy_expression(
    catalog: &Catalog,
    collection: &CollectionSchema,
    policy: &str,
    text: &str,
    session: &Session,
    condition: bool,
) -> SonicResult<Expr> {
    let columns: Vec<Column> = collection
        .live_fields()
        .map(|field| Column {
            name: field.name.clone(),
            qualifier: Some(collection.name.clone()),
            ty: Type::Data(field.data_type.clone()),
            encrypted: field.encrypted,
        })
        .collect();
    let expression = crate::parse_expression(text)?;
    let mut analyzer = Analyzer {
        catalog,
        source: text,
        session: None,
        policy_session: Some(session),
        parameters: Parameters::default(),
        prefer_left: None,
        output_serial: Cell::new(0),
    };
    let typed = analyzer.expression(&expression, &columns)?;
    if analyzer.parameters.count() > 0 {
        return Err(semantic_error(
            text,
            Span::new(0, 0),
            format!("the policy `{policy}` may not use a parameter"),
        ));
    }
    if condition && !matches!(typed.ty, Type::Null | Type::Data(DataType::Bool)) {
        return Err(semantic_error(
            text,
            Span::new(0, 0),
            format!(
                "the policy `{policy}` is a condition and has type {}, not true or false",
                typed.ty.name()
            ),
        ));
    }
    Ok(typed.expr)
}

struct Analyzer<'a> {
    catalog: &'a Catalog,
    source: &'a str,
    session: Option<&'a Session>,
    /// The session whose values `session.*` resolves to while a policy is
    /// compiled. It is separate from `session` so that ordinary statements
    /// cannot read session fields.
    policy_session: Option<&'a Session>,
    parameters: Parameters,
    /// While the condition of a join is analyzed, the number of columns of
    /// its left side: a name that both sides have means the left one.
    prefer_left: Option<usize>,
    /// The last number handed to an unaliased computed field. It is a cell so
    /// that naming a projection does not need a mutable borrow of the whole
    /// analyzer while the plan is being built.
    output_serial: Cell<usize>,
}

/// An expression with its type.
struct Typed {
    expr: Expr,
    ty: Type,
}

impl Typed {
    fn new(expr: Expr, ty: Type) -> Typed {
        Typed { expr, ty }
    }
}

impl<'a> Analyzer<'a> {
    fn error(&self, span: Span, message: impl Into<String>) -> sonic_core::SonicError {
        semantic_error(self.source, span, message)
    }

    fn statement(&mut self, statement: &Statement) -> SonicResult<Bound> {
        match &statement.kind {
            StatementKind::Query(query) => self.query_statement(query),
            StatementKind::Explain { analyze, query } => Ok(Bound::Explain {
                analyze: *analyze,
                statement: Box::new(self.query_statement(query)?),
            }),
            StatementKind::CreateCollection(definition) => {
                Ok(Bound::CreateCollection(definition.clone()))
            }
            StatementKind::DropCollection { name, if_exists } => Ok(Bound::DropCollection {
                name: name.clone(),
                if_exists: *if_exists,
            }),
            StatementKind::TruncateCollection { name } => {
                Ok(Bound::TruncateCollection { name: name.clone() })
            }
            StatementKind::CreateIndex { collection, index } => Ok(Bound::CreateIndex {
                collection: collection.clone(),
                index: index.clone(),
            }),
            StatementKind::AlterCollection(alter) => Ok(Bound::AlterCollection(alter.clone())),
            StatementKind::DropIndex {
                name,
                collection,
                if_exists,
            } => Ok(Bound::DropIndex {
                name: name.clone(),
                collection: collection.clone(),
                if_exists: *if_exists,
            }),
            StatementKind::CreateContinuousAggregate(aggregate) => Err(not_available(
                self.source,
                aggregate.name.span,
                "a continuous aggregate",
                7,
            )),
            StatementKind::CreateRole(role) => Ok(Bound::CreateRole(role.clone())),
            StatementKind::CreateRulePolicy(policy) => Err(not_available(
                self.source,
                policy.name.span,
                "a rule policy",
                4,
            )),
            StatementKind::Policy(policy) => Ok(Bound::CreatePolicy(policy.clone())),
            StatementKind::Audit(audit) => Err(not_available(
                self.source,
                audit.collection.span,
                "an audit trail",
                4,
            )),
            StatementKind::Begin | StatementKind::Commit | StatementKind::Rollback => Err(
                not_available(self.source, statement.span, "a transaction", 5),
            ),
        }
    }

    // ------------------------------------------------------------ queries

    fn query_statement(&mut self, query: &Query) -> SonicResult<Bound> {
        if let Source::System(span) = &query.source {
            return self.system(query, *span);
        }
        // A write is the last operation of its pipeline, apart from what it
        // returns and the consistency it asks for.
        let write = query.operations.iter().position(|operation| {
            matches!(
                operation.kind,
                OperationKind::Insert(_)
                    | OperationKind::Upsert { .. }
                    | OperationKind::Set(_)
                    | OperationKind::Delete
            )
        });
        let Some(write) = write else {
            let plan = self.pipeline(query)?;
            return Ok(Bound::Query(plan));
        };
        self.write_statement(query, write)
    }

    fn system(&self, query: &Query, span: Span) -> SonicResult<Bound> {
        let [operation, rest @ ..] = query.operations.as_slice() else {
            return Err(self.error(
                span,
                "`system` reports through `stats` or `queries`, as in system | stats wal",
            ));
        };
        if let Some(extra) = rest.first() {
            return Err(self.error(extra.span, "a report of `system` ends the pipeline"));
        }
        let report = match &operation.kind {
            OperationKind::Stats(targets) => match targets.as_slice() {
                [target] if target.value == "buffer_pool" => SystemReport::BufferPool,
                [target] if target.value == "wal" => SystemReport::Wal,
                [target] if target.value == "storage" => SystemReport::Storage,
                [target] if target.value == "collections" => SystemReport::Collections,
                [kind, name] if kind.value == "collection" => {
                    if self.catalog.collection(&name.value).is_none() {
                        return Err(self.error(
                            name.span,
                            format!("there is no collection `{}`", name.value),
                        ));
                    }
                    SystemReport::Collection(name.value.clone())
                }
                _ => {
                    return Err(self.error(
                        operation.span,
                        "the reports are buffer_pool, wal, storage, collections, and collection <name>",
                    ));
                }
            },
            OperationKind::Queries(state) if state.value == "active" => SystemReport::Queries,
            OperationKind::Queries(state) => {
                return Err(self.error(
                    state.span,
                    "the queries that can be listed are the `active` ones",
                ));
            }
            _ => {
                return Err(self.error(
                    operation.span,
                    "`system` reports through `stats` or `queries`",
                ));
            }
        };
        Ok(Bound::System(report))
    }

    /// The plan of a pipeline that only reads.
    fn pipeline(&mut self, query: &Query) -> SonicResult<Plan> {
        let mut plan = self.source_plan(&query.source)?;
        let mut operations = query.operations.iter().peekable();
        while let Some(operation) = operations.next() {
            // `group by` names the keys of the `agg` that follows it.
            if let OperationKind::Group(keys) = &operation.kind
                && let Some(next) = operations.peek()
                && let OperationKind::Aggregate { aggregates, by } = &next.kind
            {
                if let Some(extra) = by.first() {
                    return Err(self.error(
                        extra.expression.span,
                        "the keys are named once: by `group by`, or by `agg ... by`",
                    ));
                }
                let span = operation.span.to(next.span);
                operations.next();
                plan = self.aggregate(plan, keys, aggregates, span)?;
                continue;
            }
            plan = self.operation(plan, operation)?;
        }
        Ok(plan)
    }

    fn join(
        &mut self,
        left: Plan,
        kind: crate::ast::JoinKind,
        source: &Source,
        alias: Option<&Name>,
        condition: Option<&Expression>,
        span: Span,
    ) -> SonicResult<Plan> {
        use crate::ast::JoinKind;
        let right = self.source_plan(source)?;
        let mut right_columns = right.columns().to_vec();
        if let Some(alias) = alias {
            for column in &mut right_columns {
                column.qualifier = Some(alias.value.clone());
            }
        }
        let width = left.columns().len();
        let qualifiers = |columns: &[Column]| -> Vec<String> {
            let mut names: Vec<String> = columns
                .iter()
                .filter_map(|column| column.qualifier.clone())
                .collect();
            names.dedup();
            names
        };
        let (left_names, right_names) = (qualifiers(left.columns()), qualifiers(&right_columns));
        if let Some(shared) = right_names.iter().find(|name| left_names.contains(name)) {
            return Err(self.error(
                span,
                format!("both sides of the join are `{shared}`; name the joined side with `as`"),
            ));
        }
        let mut combined = left.columns().to_vec();
        combined.extend(right_columns.iter().cloned());
        let right = match right {
            // The alias renames the qualifier of the right side's fields.
            plan if alias.is_some() => Plan::Project {
                expressions: (0..right_columns.len()).map(Expr::Column).collect(),
                input: Box::new(plan),
                columns: right_columns,
            },
            plan => plan,
        };

        let condition = match (kind, condition) {
            (JoinKind::Cross, _) | (_, None) => None,
            (_, Some(condition)) => {
                self.prefer_left = Some(width);
                let bound = self.condition(condition, &combined);
                self.prefer_left = None;
                Some(bound?)
            }
        };
        let mut equal = Vec::new();
        if let Some(condition) = &condition {
            let conjuncts: Vec<&Expr> = match condition {
                Expr::And(operands) => operands.iter().collect(),
                other => vec![other],
            };
            for conjunct in conjuncts {
                let Expr::Compare {
                    op: CompareOp::Equal,
                    left: a,
                    right: b,
                } = conjunct
                else {
                    continue;
                };
                let side = |expr: &Expr| {
                    let mut read = Vec::new();
                    expr.columns(&mut read);
                    if read.is_empty() {
                        None
                    } else if read.iter().all(|&position| position < width) {
                        Some(true)
                    } else if read.iter().all(|&position| position >= width) {
                        Some(false)
                    } else {
                        None
                    }
                };
                let (on_left, on_right) = match (side(a), side(b)) {
                    (Some(true), Some(false)) => (a.as_ref().clone(), b.as_ref().clone()),
                    (Some(false), Some(true)) => (b.as_ref().clone(), a.as_ref().clone()),
                    _ => continue,
                };
                let mut on_right = on_right;
                on_right.remap_columns(&|position| position - width);
                equal.push((on_left, on_right));
            }
        }
        let columns = match kind {
            JoinKind::Semi | JoinKind::Anti => left.columns().to_vec(),
            _ => combined,
        };
        Ok(Plan::Join {
            left: Box::new(left),
            right: Box::new(right),
            kind,
            condition,
            equal,
            columns,
        })
    }

    /// Group the rows by `keys` and compute `aggregates` for every group.
    fn aggregate(
        &mut self,
        plan: Plan,
        keys: &[ast::Projection],
        aggregates: &[ast::Projection],
        span: Span,
    ) -> SonicResult<Plan> {
        let input = plan.columns().to_vec();
        let mut group = Vec::with_capacity(keys.len());
        let mut scope = Vec::with_capacity(keys.len());
        for key in keys {
            let typed = self.expression(&key.expression, &input)?;
            let qualifier = match (&typed.expr, &key.alias) {
                (Expr::Column(position), None) => input[*position].qualifier.clone(),
                _ => None,
            };
            scope.push(Column {
                name: self.output_name(key, &input),
                qualifier,
                encrypted: uses_encrypted(&typed.expr, &input),
                ty: typed.ty,
            });
            group.push(typed.expr);
        }
        self.unique_names(&scope, span)?;

        // Every aggregate call becomes a hidden column of the grouping, and
        // the expression around it is computed over the groups.
        let mut lifted: Vec<crate::plan::Aggregate> = Vec::new();
        let mut hidden: Vec<Column> = Vec::new();
        let mut rewritten = Vec::with_capacity(aggregates.len());
        for projection in aggregates {
            let mut expression = projection.expression.clone();
            self.lift_aggregates(&mut expression, &input, &mut lifted, &mut hidden, false)?;
            rewritten.push((projection, expression));
        }
        let mut columns = scope.clone();
        columns.extend(hidden.iter().cloned());
        let grouped = Plan::Aggregate {
            input: Box::new(plan),
            group,
            aggregates: lifted,
            columns: columns.clone(),
        };

        let mut expressions: Vec<Expr> = (0..scope.len()).map(Expr::Column).collect();
        let mut out = scope;
        for (projection, expression) in rewritten {
            let typed = self.expression(&expression, &columns).map_err(|error| {
                match &error {
                    sonic_core::SonicError::Query(sonic_core::error::QueryError::TypeError(message))
                        if message.contains("there is no field") =>
                    {
                        self.error(
                            projection.expression.span,
                            "a field in `agg` is one of the keys, or inside an aggregate such as sum(...)",
                        )
                    }
                    _ => error,
                }
            })?;
            out.push(Column {
                name: self.output_name(projection, &input),
                qualifier: None,
                encrypted: uses_encrypted(&typed.expr, &input),
                ty: typed.ty,
            });
            expressions.push(typed.expr);
        }
        self.unique_names(&out, span)?;
        Ok(Plan::Project {
            input: Box::new(grouped),
            expressions,
            columns: out,
        })
    }

    /// Replace every aggregate call in `expression` with a reference to a
    /// hidden column that the grouping computes.
    fn lift_aggregates(
        &mut self,
        expression: &mut Expression,
        input: &[Column],
        lifted: &mut Vec<crate::plan::Aggregate>,
        hidden: &mut Vec<Column>,
        inside: bool,
    ) -> SonicResult<()> {
        if let ExpressionKind::Call {
            name,
            arguments,
            distinct,
            star,
            over: None,
        } = &expression.kind
        {
            let word = name.value.to_ascii_lowercase();
            let function = match word.as_str() {
                "count" => Some(crate::plan::AggregateFunction::Count),
                "sum" => Some(crate::plan::AggregateFunction::Sum),
                "avg" => Some(crate::plan::AggregateFunction::Avg),
                "min" => Some(crate::plan::AggregateFunction::Min),
                "max" => Some(crate::plan::AggregateFunction::Max),
                _ => None,
            };
            if let Some(function) = function {
                if inside {
                    return Err(self.error(
                        expression.span,
                        "an aggregate cannot hold another aggregate",
                    ));
                }
                let (aggregate, ty) = self.aggregate_call(
                    function,
                    &word,
                    arguments,
                    *distinct,
                    *star,
                    input,
                    expression.span,
                )?;
                let column = format!("\u{0}aggregate{}", lifted.len());
                lifted.push(aggregate);
                hidden.push(Column {
                    name: column.clone(),
                    qualifier: None,
                    encrypted: false,
                    ty,
                });
                expression.kind = ExpressionKind::Field(vec![Name {
                    value: column,
                    span: expression.span,
                }]);
                return Ok(());
            }
        }
        for child in expression.children_mut() {
            self.lift_aggregates(child, input, lifted, hidden, inside)?;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn aggregate_call(
        &mut self,
        function: crate::plan::AggregateFunction,
        word: &str,
        arguments: &[Expression],
        distinct: bool,
        star: bool,
        input: &[Column],
        span: Span,
    ) -> SonicResult<(crate::plan::Aggregate, Type)> {
        use crate::plan::AggregateFunction as F;
        if star && function != F::Count {
            return Err(self.error(
                span,
                format!("`{word}(*)` means nothing; count(*) counts rows"),
            ));
        }
        let argument = match (function, arguments) {
            (F::Count, []) => None,
            (_, [argument]) => {
                // An aggregate inside an aggregate's argument is refused.
                let mut argument = argument.clone();
                let (mut scratch, mut columns) = (Vec::new(), Vec::new());
                self.lift_aggregates(&mut argument, input, &mut scratch, &mut columns, true)?;
                Some(self.expression(&argument, input)?)
            }
            _ => return Err(self.error(span, format!("`{word}` takes one value"))),
        };
        if matches!(function, F::Min | F::Max | F::Sum | F::Avg)
            && argument
                .as_ref()
                .is_some_and(|argument| uses_encrypted(&argument.expr, input))
        {
            return Err(self.error(
                span,
                "an encrypted field can be counted for equality but not ordered or summed",
            ));
        }
        if distinct && argument.is_none() {
            return Err(self.error(span, "count(distinct ...) counts the values of something"));
        }
        let (output, ty) = match function {
            F::Count => (DataType::U64, Type::Data(DataType::U64)),
            F::Min | F::Max => {
                let ty = argument.as_ref().expect("one argument").ty.clone();
                if matches!(
                    ty,
                    Type::Data(
                        DataType::Json
                            | DataType::Vector { .. }
                            | DataType::GeoPoint
                            | DataType::GeoPolygon
                    )
                ) {
                    return Err(
                        self.error(span, format!("values of type {} have no order", ty.name()))
                    );
                }
                (ty.data_type(), ty)
            }
            F::Sum | F::Avg => {
                let ty = argument.as_ref().expect("one argument").ty.clone();
                let output = match (&ty, function) {
                    (Type::Null, _) => DataType::I64,
                    (Type::Interval, F::Sum) => DataType::I64,
                    (Type::Data(DataType::F32 | DataType::F64), _) => DataType::F64,
                    (Type::Data(DataType::Decimal { scale, .. }), F::Sum) => DataType::Decimal {
                        precision: 38,
                        scale: *scale,
                    },
                    (Type::Data(DataType::Decimal { scale, .. }), _) => DataType::Decimal {
                        precision: 38,
                        scale: (*scale).max(6),
                    },
                    (Type::Data(data_type), F::Avg) if is_integer_type(data_type) => DataType::F64,
                    (
                        Type::Data(DataType::U8 | DataType::U16 | DataType::U32 | DataType::U64),
                        _,
                    ) => DataType::U64,
                    (Type::Data(data_type), _) if is_integer_type(data_type) => DataType::I64,
                    _ => {
                        return Err(self.error(
                            span,
                            format!("`{word}` adds numbers, and this is {}", ty.name()),
                        ));
                    }
                };
                let result = if ty == Type::Interval && function == F::Sum {
                    Type::Interval
                } else {
                    Type::Data(output.clone())
                };
                (output, result)
            }
        };
        Ok((
            crate::plan::Aggregate {
                function,
                argument: argument.map(|typed| typed.expr),
                distinct,
                output,
            },
            ty,
        ))
    }

    /// Turn `window` projections into a window plan.
    fn window(
        &mut self,
        plan: Plan,
        projections: &[ast::Projection],
        span: Span,
    ) -> SonicResult<Plan> {
        let input = plan.columns().to_vec();
        let mut functions = Vec::with_capacity(projections.len());
        let mut columns = input.clone();

        for projection in projections {
            let Some(alias) = &projection.alias else {
                return Err(self.error(
                    projection.expression.span,
                    "a window field needs a name; add `as <name>`",
                ));
            };
            let ExpressionKind::Call {
                name,
                arguments,
                distinct,
                star,
                over: Some(specification),
            } = &projection.expression.kind
            else {
                return Err(self.error(
                    projection.expression.span,
                    "`window` holds a function `over (...)`, such as `row_number() over (...)`",
                ));
            };

            let mut partition = Vec::with_capacity(specification.partition_by.len());
            for expression in &specification.partition_by {
                let typed = self.expression(expression, &input)?;
                if uses_encrypted(&typed.expr, &input) {
                    return Err(self.error(
                        expression.span,
                        "an encrypted field cannot partition a window; its order is hidden",
                    ));
                }
                partition.push(typed.expr);
            }

            let mut order = Vec::with_capacity(specification.sort_by.len());
            let mut order_types = Vec::with_capacity(specification.sort_by.len());
            for key in &specification.sort_by {
                let typed = self.expression(&key.expression, &input)?;
                if uses_encrypted(&typed.expr, &input) {
                    return Err(self.error(
                        key.expression.span,
                        "an encrypted field has no order to sort a window by",
                    ));
                }
                if matches!(
                    typed.ty,
                    Type::Data(DataType::Json | DataType::Vector { .. } | DataType::GeoPolygon)
                ) {
                    return Err(self.error(
                        key.expression.span,
                        format!(
                            "a value of type {} has no order to sort by",
                            typed.ty.name()
                        ),
                    ));
                }
                let nulls_first = match key.nulls {
                    Some(ast::NullsOrder::First) => true,
                    Some(ast::NullsOrder::Last) => false,
                    None => !key.descending,
                };
                order_types.push(typed.ty.clone());
                order.push(SortKey {
                    expr: typed.expr,
                    descending: key.descending,
                    nulls_first,
                });
            }

            let frame =
                self.window_frame(specification.frame.as_ref(), &order, &order_types, span)?;
            let word = name.value.to_ascii_lowercase();
            let (kind, arguments, output) =
                self.window_function(&word, name, arguments, *distinct, *star, &input, span)?;
            if arguments
                .iter()
                .any(|argument| uses_encrypted(argument, &input))
            {
                return Err(self.error(
                    projection.expression.span,
                    "a window function cannot read an encrypted field",
                ));
            }

            columns.push(Column {
                name: alias.value.clone(),
                qualifier: None,
                encrypted: false,
                ty: Type::Data(output.clone()),
            });
            functions.push(WindowFunction {
                kind,
                arguments,
                partition,
                order,
                frame,
                output,
            });
        }

        self.unique_names(&columns, span)?;
        Ok(Plan::Window {
            input: Box::new(plan),
            functions,
            columns,
        })
    }

    /// Analyze one function of a `window` operation.
    #[allow(clippy::too_many_arguments)]
    fn window_function(
        &mut self,
        word: &str,
        name: &Name,
        arguments: &[Expression],
        distinct: bool,
        star: bool,
        input: &[Column],
        span: Span,
    ) -> SonicResult<(WindowKind, Vec<Expr>, DataType)> {
        if distinct {
            return Err(self.error(
                span,
                format!("`{word}` over a window does not take `distinct`"),
            ));
        }

        match word {
            "row_number" | "rank" | "dense_rank" => {
                if star || !arguments.is_empty() {
                    return Err(self.error(
                        span,
                        format!("`{word}` over a window takes no arguments"),
                    ));
                }
                let kind = match word {
                    "row_number" => WindowKind::RowNumber,
                    "rank" => WindowKind::Rank,
                    _ => WindowKind::DenseRank,
                };
                Ok((kind, Vec::new(), DataType::U64))
            }
            "lag" | "lead" => {
                if star || arguments.is_empty() || arguments.len() > 3 {
                    return Err(self.error(
                        span,
                        format!("`{word}` over a window takes a value, an optional offset, and an optional default"),
                    ));
                }
                let value = self.expression(&arguments[0], input)?;
                let mut ty = value.ty.clone();
                let offset = match arguments.get(1) {
                    Some(offset) => {
                        // The distance is one value for the whole window, not
                        // one value per row: a row reference here would make
                        // the frame depend on the row that it is applied to.
                        let typed = self.expression(offset, &[])?;
                        self.expect_integer(&typed, offset.span)?;
                        typed.expr
                    }
                    None => Expr::Literal(Value::I64(1)),
                };
                let default = match arguments.get(2) {
                    Some(default) => {
                        let typed = self.expression(default, input)?;
                        if !comparable(&ty, &typed.ty) {
                            return Err(self.error(
                                default.span,
                                format!(
                                    "the default of `{word}` is {} and its value is {}",
                                    typed.ty.name(),
                                    ty.name()
                                ),
                            ));
                        }
                        ty = self.unify(ty, &typed.ty, default.span)?;
                        coerce_result(typed.expr, &typed.ty, &ty)
                    }
                    None => Expr::Literal(Value::Null),
                };
                let value = coerce_result(value.expr, &value.ty, &ty);
                let kind = if word == "lag" {
                    WindowKind::Lag
                } else {
                    WindowKind::Lead
                };
                Ok((kind, vec![value, offset, default], ty.data_type()))
            }
            "first_value" | "last_value" => {
                if star || arguments.len() != 1 {
                    return Err(self.error(
                        span,
                        format!("`{word}` over a window takes one value"),
                    ));
                }
                let typed = self.expression(&arguments[0], input)?;
                let kind = if word == "first_value" {
                    WindowKind::FirstValue
                } else {
                    WindowKind::LastValue
                };
                Ok((kind, vec![typed.expr], typed.ty.data_type()))
            }
            "count" | "sum" | "avg" | "min" | "max" => {
                let function = match word {
                    "count" => crate::plan::AggregateFunction::Count,
                    "sum" => crate::plan::AggregateFunction::Sum,
                    "avg" => crate::plan::AggregateFunction::Avg,
                    "min" => crate::plan::AggregateFunction::Min,
                    _ => crate::plan::AggregateFunction::Max,
                };
                let (aggregate, _) = self.aggregate_call(
                    function, word, arguments, false, star, input, span,
                )?;
                let arguments = aggregate.argument.into_iter().collect();
                Ok((
                    WindowKind::Aggregate(function),
                    arguments,
                    aggregate.output,
                ))
            }
            _ => Err(self.error(
                name.span,
                format!(
                    "there is no window function `{}`; the functions are row_number, rank, dense_rank, \
                     lag, lead, first_value, last_value, count, sum, avg, min, and max",
                    name.value
                ),
            )),
        }
    }

    /// Convert the frame of a window, or choose the default frame.
    fn window_frame(
        &mut self,
        frame: Option<&ast::WindowFrame>,
        order: &[SortKey],
        order_types: &[Type],
        span: Span,
    ) -> SonicResult<Frame> {
        let Some(frame) = frame else {
            return Ok(if order.is_empty() {
                Frame {
                    rows: true,
                    start: FrameEdge::UnboundedPreceding,
                    end: FrameEdge::UnboundedFollowing,
                }
            } else {
                // SQL's default frame includes the peers of the current row.
                Frame {
                    rows: false,
                    start: FrameEdge::UnboundedPreceding,
                    end: FrameEdge::CurrentRow,
                }
            });
        };
        let rows = frame.unit == ast::FrameUnit::Rows;
        let bounded = matches!(
            (&frame.start, &frame.end),
            (
                ast::FrameBound::Preceding(_) | ast::FrameBound::Following(_),
                _
            ) | (
                _,
                ast::FrameBound::Preceding(_) | ast::FrameBound::Following(_)
            )
        );
        if !rows && bounded && order.len() != 1 {
            return Err(self.error(
                span,
                "a range frame with an offset needs exactly one field to order by",
            ));
        }
        let range_order = (!rows).then(|| order_types.first()).flatten();
        Ok(Frame {
            rows,
            start: self.window_edge(&frame.start, rows, range_order)?,
            end: self.window_edge(&frame.end, rows, range_order)?,
        })
    }

    fn window_edge(
        &mut self,
        bound: &ast::FrameBound,
        rows: bool,
        range_order: Option<&Type>,
    ) -> SonicResult<FrameEdge> {
        Ok(match bound {
            ast::FrameBound::UnboundedPreceding => FrameEdge::UnboundedPreceding,
            ast::FrameBound::CurrentRow => FrameEdge::CurrentRow,
            ast::FrameBound::UnboundedFollowing => FrameEdge::UnboundedFollowing,
            ast::FrameBound::Preceding(offset) | ast::FrameBound::Following(offset) => {
                let typed = self.expression(offset, &[])?;
                if rows {
                    self.expect_integer(&typed, offset.span)?;
                } else {
                    let order = range_order.ok_or_else(|| {
                        self.error(
                            offset.span,
                            "a range frame with an offset needs a field to order by",
                        )
                    })?;
                    if !matches!(typed.ty, Type::Null) && !range_offset_compatible(order, &typed.ty)
                    {
                        return Err(self.error(
                            offset.span,
                            format!(
                                "a range frame of {} cannot be moved by {}; use a number for a \
                                 numeric order, an interval for a timestamp, or a whole number \
                                 of days for a date",
                                order.name(),
                                typed.ty.name()
                            ),
                        ));
                    }
                }
                if matches!(bound, ast::FrameBound::Preceding(_)) {
                    FrameEdge::Preceding(typed.expr)
                } else {
                    FrameEdge::Following(typed.expr)
                }
            }
        })
    }

    /// Attach the row policies that apply to `session` to a scan.
    fn secure_scan(&mut self, plan: Plan) -> SonicResult<Plan> {
        let Some(session) = self.session else {
            return Ok(plan);
        };
        if session.is_system() {
            return Ok(plan);
        }
        let mut scan = match plan {
            Plan::Scan(scan) => scan,
            other => return Ok(other),
        };
        let policies: Vec<_> = self
            .catalog
            .policies_for(&scan.collection.name)
            .cloned()
            .collect();
        if policies.is_empty() {
            return Ok(Plan::Scan(scan));
        }

        let mut include = None;
        let mut exclude = None;
        let mut masks = Vec::new();
        for policy in policies {
            for mask in &policy.masks {
                if !mask.roles.is_empty()
                    && !mask.roles.iter().any(|role| session.roles().contains(role))
                {
                    continue;
                }
                let field = scan
                    .collection
                    .field(&mask.field)
                    .expect("a persisted policy names a field that exists");
                let position = field_position(&scan.collection, field.id);
                let expression = analyze_mask_expression(
                    self.catalog,
                    &scan.collection,
                    &policy.name,
                    &mask.expression,
                    self.session
                        .expect("a policy is compiled only for a session"),
                )?;
                masks.push((position, expression));
            }
            if let Some(text) = &policy.filter {
                let expression = self.policy_expression(&scan, &policy.name, text)?;
                include = Some(match include {
                    Some(previous) => Expr::And(vec![previous, expression]),
                    None => expression,
                });
            }
            if let Some(text) = &policy.deny {
                let expression = self.policy_expression(&scan, &policy.name, text)?;
                exclude = Some(match exclude {
                    Some(previous) => Expr::Or(vec![previous, expression]),
                    None => expression,
                });
            }
        }
        let mut filter = include;
        if let Some(exclude) = exclude {
            let exclude = Expr::Not(Box::new(exclude));
            filter = Some(match filter {
                Some(previous) => Expr::And(vec![previous, exclude]),
                None => exclude,
            });
        }
        scan.security_filter = filter;
        scan.masks = masks;
        // The user predicate must not choose an access path whose probes
        // reveal whether a row exists outside the policy.
        scan.access = Access::Full;
        Ok(Plan::Scan(scan))
    }

    /// Reject any predicate that uses an encrypted column for anything other
    /// than a direct equality check.
    ///
    /// The ciphertext has no useful order, and a full scan that decrypts every
    /// candidate to evaluate a range leaks both the value and the access
    /// pattern. Equality is the only operation a blind index can serve.
    fn check_encrypted_predicate(
        &self,
        expression: &Expr,
        columns: &[Column],
        span: Span,
    ) -> SonicResult<()> {
        match expression {
            Expr::And(parts) | Expr::Or(parts) => {
                for part in parts {
                    self.check_encrypted_predicate(part, columns, span)?;
                }
            }
            Expr::Not(inner) => self.check_encrypted_predicate(inner, columns, span)?,
            Expr::Compare {
                op: crate::expr::CompareOp::Equal,
                left,
                right,
            } => {
                let left_encrypted = uses_encrypted(left, columns);
                let right_encrypted = uses_encrypted(right, columns);
                if left_encrypted || right_encrypted {
                    let plain_column = |expression: &Expr| {
                        matches!(expression, Expr::Column(_))
                            && !uses_encrypted(expression, columns)
                    };
                    let direct = |expression: &Expr| matches!(expression, Expr::Column(_));
                    if !((direct(left) && (plain_column(right) || !right_encrypted))
                        || (direct(right) && (plain_column(left) || !left_encrypted)))
                    {
                        return Err(self.error(
                            span,
                            "an encrypted field can only be compared for equality with a \
                             non-encrypted expression",
                        ));
                    }
                }
            }
            _ if uses_encrypted(expression, columns) => {
                return Err(self.error(
                    span,
                    "an encrypted field supports equality only; range, prefix, null, and \
                     computed predicates are refused",
                ));
            }
            _ => {}
        }
        Ok(())
    }

    fn policy_expression(&self, scan: &Scan, policy: &str, text: &str) -> SonicResult<Expr> {
        let session = self
            .session
            .expect("a policy is compiled only for a session");
        analyze_policy_expression(self.catalog, &scan.collection, policy, text, session)
    }

    fn source_plan(&mut self, source: &Source) -> SonicResult<Plan> {
        match source {
            Source::Collection(name) => {
                let collection = self.collection(name)?;
                self.secure_scan(scan_of(collection))
            }
            Source::Subquery(query) => self.pipeline(query),
            Source::System(span) => Err(self.error(
                *span,
                "`system` reports through `stats` or `queries`, as in system | stats wal",
            )),
        }
    }

    fn collection(&self, name: &Name) -> SonicResult<Arc<CollectionSchema>> {
        if let Some(collection) = self.catalog.collection(&name.value) {
            return Ok(Arc::clone(collection));
        }
        let names: Vec<&str> = self
            .catalog
            .collections()
            .map(|collection| collection.name.as_str())
            .collect();
        Err(self.error(
            name.span,
            format!(
                "there is no collection `{}`{}",
                name.value,
                suggestion(&name.value, names.iter().copied())
            ),
        ))
    }

    fn operation(&mut self, plan: Plan, operation: &Operation) -> SonicResult<Plan> {
        let span = operation.span;
        Ok(match &operation.kind {
            OperationKind::Where(condition) => {
                let condition = self.condition(condition, plan.columns())?;
                self.check_encrypted_predicate(&condition, plan.columns(), operation.span)?;
                Plan::Filter {
                    input: Box::new(plan),
                    condition,
                }
            }
            OperationKind::Get(keys) => self.get(plan, keys, span)?,
            OperationKind::Pick(projections) => {
                let columns = plan.columns().to_vec();
                let mut expressions = Vec::new();
                let mut out = Vec::new();
                for projection in projections {
                    let typed = self.expression(&projection.expression, &columns)?;
                    let name = self.output_name(projection, &columns);
                    let qualifier = match &typed.expr {
                        Expr::Column(position) if projection.alias.is_none() => {
                            columns[*position].qualifier.clone()
                        }
                        _ => None,
                    };
                    out.push(Column {
                        name,
                        qualifier,
                        encrypted: uses_encrypted(&typed.expr, &columns),
                        ty: typed.ty,
                    });
                    expressions.push(typed.expr);
                }
                self.unique_names(&out, span)?;
                Plan::Project {
                    input: Box::new(plan),
                    expressions,
                    columns: out,
                }
            }
            OperationKind::Extend(projections) => {
                let columns = plan.columns().to_vec();
                let mut expressions: Vec<Expr> = (0..columns.len()).map(Expr::Column).collect();
                let mut out = columns.clone();
                for projection in projections {
                    let typed = self.expression(&projection.expression, &columns)?;
                    let name = projection
                        .alias
                        .as_ref()
                        .map(|alias| alias.value.clone())
                        .unwrap_or_default();
                    // A computed field replaces a field of the same name.
                    match out.iter().position(|column| column.name == name) {
                        Some(existing) => {
                            out[existing] = Column {
                                name,
                                qualifier: None,
                                encrypted: uses_encrypted(&typed.expr, &columns),
                                ty: typed.ty,
                            };
                            expressions[existing] = typed.expr;
                        }
                        None => {
                            out.push(Column {
                                name,
                                qualifier: None,
                                encrypted: uses_encrypted(&typed.expr, &columns),
                                ty: typed.ty,
                            });
                            expressions.push(typed.expr);
                        }
                    }
                }
                Plan::Project {
                    input: Box::new(plan),
                    expressions,
                    columns: out,
                }
            }
            OperationKind::Omit(names) => {
                let columns = plan.columns().to_vec();
                let mut omitted = Vec::new();
                for name in names {
                    omitted.push(self.resolve_column(std::slice::from_ref(name), &columns)?);
                }
                let kept: Vec<usize> = (0..columns.len())
                    .filter(|position| !omitted.contains(position))
                    .collect();
                if kept.is_empty() {
                    return Err(self.error(span, "`omit` would leave no field"));
                }
                Plan::Project {
                    input: Box::new(plan),
                    expressions: kept
                        .iter()
                        .map(|&position| Expr::Column(position))
                        .collect(),
                    columns: kept
                        .iter()
                        .map(|&position| columns[position].clone())
                        .collect(),
                }
            }
            OperationKind::Rename(renames) => {
                let mut columns = plan.columns().to_vec();
                for (from, to) in renames {
                    let position = self.resolve_column(std::slice::from_ref(from), &columns)?;
                    columns[position].name = to.value.clone();
                    columns[position].qualifier = None;
                }
                self.unique_names(&columns, span)?;
                Plan::Project {
                    expressions: (0..columns.len()).map(Expr::Column).collect(),
                    input: Box::new(plan),
                    columns,
                }
            }
            OperationKind::Sort(keys) => {
                let columns = plan.columns().to_vec();
                let mut sort_keys = Vec::with_capacity(keys.len());
                for key in keys {
                    let typed = self.expression(&key.expression, &columns)?;
                    if uses_encrypted(&typed.expr, &columns) {
                        return Err(self.error(
                            key.expression.span,
                            "an encrypted field has no order to sort by; use equality on a blind \
                             index, or decrypt the field outside the database",
                        ));
                    }
                    if matches!(
                        typed.ty,
                        Type::Data(DataType::Json | DataType::Vector { .. } | DataType::GeoPolygon)
                    ) {
                        return Err(self.error(
                            key.expression.span,
                            format!(
                                "a value of type {} has no order to sort by",
                                typed.ty.name()
                            ),
                        ));
                    }
                    let nulls_first = match key.nulls {
                        Some(ast::NullsOrder::First) => true,
                        Some(ast::NullsOrder::Last) => false,
                        None => !key.descending,
                    };
                    sort_keys.push(SortKey {
                        expr: typed.expr,
                        descending: key.descending,
                        nulls_first,
                    });
                }
                Plan::Sort {
                    input: Box::new(plan),
                    keys: sort_keys,
                    limit: None,
                }
            }
            OperationKind::Take(count) => Plan::Limit {
                skip: None,
                take: Some(self.count(count)?),
                input: Box::new(plan),
            },
            OperationKind::Skip(count) => Plan::Limit {
                skip: Some(self.count(count)?),
                take: None,
                input: Box::new(plan),
            },
            OperationKind::Distinct(expressions) => {
                let plan = if expressions.is_empty() {
                    plan
                } else {
                    let columns = plan.columns().to_vec();
                    let mut projected = Vec::new();
                    let mut out = Vec::new();
                    for expression in expressions {
                        let typed = self.expression(expression, &columns)?;
                        let projection = ast::Projection {
                            expression: expression.clone(),
                            alias: None,
                        };
                        out.push(Column {
                            name: self.output_name(&projection, &columns),
                            qualifier: None,
                            encrypted: uses_encrypted(&typed.expr, &columns),
                            ty: typed.ty,
                        });
                        projected.push(typed.expr);
                    }
                    self.unique_names(&out, span)?;
                    Plan::Project {
                        input: Box::new(plan),
                        expressions: projected,
                        columns: out,
                    }
                };
                Plan::Distinct {
                    input: Box::new(plan),
                }
            }
            OperationKind::Count => Plan::Count {
                input: Box::new(plan),
                column: Column {
                    name: "count".to_owned(),
                    qualifier: None,
                    encrypted: false,
                    ty: Type::Data(DataType::U64),
                },
            },
            OperationKind::Hint(hints) => {
                self.check_hints(&plan, hints)?;
                plan
            }
            OperationKind::Consistency(level) => {
                self.consistency(*level, span)?;
                plan
            }
            OperationKind::Group(keys) => self.aggregate(plan, keys, &[], span)?,
            OperationKind::Aggregate { aggregates, by } => {
                self.aggregate(plan, by, aggregates, span)?
            }
            OperationKind::Join {
                kind,
                source,
                alias,
                condition,
            } => self.join(
                plan,
                *kind,
                source,
                alias.as_ref(),
                condition.as_ref(),
                span,
            )?,
            OperationKind::SetOperation { operator, source } => {
                let right = self.source_plan(source)?;
                let (left_columns, right_columns) = (plan.columns(), right.columns());
                if left_columns.len() != right_columns.len() {
                    return Err(self.error(
                        span,
                        format!(
                            "the two sides have {} and {} fields; pick the same fields on both",
                            left_columns.len(),
                            right_columns.len()
                        ),
                    ));
                }
                let mut targets = Vec::with_capacity(left_columns.len());
                for (a, b) in left_columns.iter().zip(right_columns) {
                    if !comparable(&a.ty, &b.ty) {
                        return Err(self.error(
                            span,
                            format!(
                                "`{}` is {} on one side and {} on the other",
                                a.name,
                                a.ty.name(),
                                b.ty.name()
                            ),
                        ));
                    }
                    targets.push(self.unify(a.ty.clone(), &b.ty, span)?);
                }

                // Both sides produce the same type for every column, so a row
                // of the left cannot enter a group key as an integer while the
                // row of the right enters it as a float.
                let left = coerce_plan(plan, &targets);
                let right = coerce_plan(right, &targets);
                Plan::SetOperation {
                    left: Box::new(left),
                    right: Box::new(right),
                    operator: *operator,
                }
            }
            OperationKind::Window(projections) => self.window(plan, projections, span)?,
            OperationKind::Stats(_) | OperationKind::Queries(_) => {
                return Err(self.error(span, "`stats` and `queries` read from `system`"));
            }
            OperationKind::Refresh(_) => {
                return Err(self.error(span, "`refresh` belongs to a continuous aggregate"));
            }
            OperationKind::Returning(_) => {
                return Err(self.error(span, "`returning` follows a write"));
            }
            OperationKind::Insert(_)
            | OperationKind::Upsert { .. }
            | OperationKind::Set(_)
            | OperationKind::Delete => unreachable!("writes are analyzed apart"),
        })
    }

    fn consistency(&self, level: ConsistencyLevel, span: Span) -> SonicResult<()> {
        match level {
            // A single node shows a write to every read that starts after the
            // write returned, which is all that these two promise.
            ConsistencyLevel::Eventual | ConsistencyLevel::ReadYourWrites => Ok(()),
            ConsistencyLevel::Serializable => Err(not_available(
                self.source,
                span,
                "serializable consistency",
                5,
            )),
            ConsistencyLevel::Snapshot => {
                Err(not_available(self.source, span, "snapshot consistency", 5))
            }
            ConsistencyLevel::ReadCommitted => Err(not_available(
                self.source,
                span,
                "read-committed consistency",
                5,
            )),
        }
    }

    fn check_hints(&self, plan: &Plan, hints: &[Expression]) -> SonicResult<()> {
        for hint in hints {
            let ExpressionKind::Call {
                name, arguments, ..
            } = &hint.kind
            else {
                continue;
            };
            if name.value.eq_ignore_ascii_case("index") {
                let Some(collection) = scanned_collection(plan) else {
                    return Err(self.error(hint.span, "an index hint needs a collection to read"));
                };
                for argument in arguments {
                    let ExpressionKind::Field(path) = &argument.kind else {
                        return Err(self.error(argument.span, "an index hint names an index"));
                    };
                    let index = &path[path.len() - 1];
                    if collection.index(&index.value).is_none() {
                        return Err(self.error(
                            index.span,
                            format!(
                                "the collection `{}` has no index `{}`",
                                collection.name, index.value
                            ),
                        ));
                    }
                }
            }
        }
        Ok(())
    }

    /// `get id=42`: the row whose primary key has the given values.
    fn get(&mut self, plan: Plan, keys: &[(Name, Expression)], span: Span) -> SonicResult<Plan> {
        let Some(collection) = scanned_collection(&plan).cloned() else {
            return Err(self.error(span, "`get` reads a collection by its primary key"));
        };
        let columns = plan.columns().to_vec();
        let mut named = Vec::new();
        let mut conditions = Vec::new();
        for (field, value) in keys {
            let position = self.resolve_column(std::slice::from_ref(field), &columns)?;
            named.push(position);
            let column = Typed::new(Expr::Column(position), columns[position].ty.clone());
            let value = self.expression(value, &columns)?;
            conditions.push(self.comparison(CompareOp::Equal, column, value, span)?.expr);
        }
        let key: Vec<usize> = collection
            .primary_key
            .iter()
            .map(|id| field_position(&collection, *id))
            .collect();
        let mut sorted = named.clone();
        sorted.sort_unstable();
        let mut expected = key.clone();
        expected.sort_unstable();
        if sorted != expected {
            let names: Vec<&str> = key
                .iter()
                .map(|&position| columns[position].name.as_str())
                .collect();
            return Err(self.error(
                span,
                format!(
                    "`get` names the whole primary key of `{}`: {}",
                    collection.name,
                    names.join(", ")
                ),
            ));
        }
        let condition = if conditions.len() == 1 {
            conditions.pop().expect("one condition")
        } else {
            Expr::And(conditions)
        };
        Ok(Plan::Filter {
            input: Box::new(plan),
            condition,
        })
    }

    fn count(&mut self, expression: &Expression) -> SonicResult<Expr> {
        let typed = self.expression(expression, &[])?;
        let integral = matches!(&typed.ty, Type::Data(data_type) if is_integer_type(data_type))
            || matches!(typed.expr, Expr::Parameter(_));
        if !integral {
            return Err(self.error(expression.span, "the number of rows is a whole number"));
        }
        if let Expr::Literal(Value::I64(count)) = &typed.expr
            && *count < 0
        {
            return Err(self.error(expression.span, "the number of rows cannot be negative"));
        }
        Ok(typed.expr)
    }

    fn output_name(&self, projection: &ast::Projection, _columns: &[Column]) -> String {
        if let Some(alias) = &projection.alias {
            return alias.value.clone();
        }
        match &projection.expression.kind {
            ExpressionKind::Field(path) => path[path.len() - 1].value.clone(),
            ExpressionKind::Call { name, .. } => name.value.to_ascii_lowercase(),
            _ => {
                let serial = self.output_serial.get() + 1;
                self.output_serial.set(serial);
                format!("column{serial}")
            }
        }
    }

    fn unique_names(&self, columns: &[Column], span: Span) -> SonicResult<()> {
        for (index, column) in columns.iter().enumerate() {
            if columns[..index]
                .iter()
                .any(|other| other.name == column.name)
            {
                return Err(self.error(
                    span,
                    format!(
                        "two fields are named `{}`; name one of them with `as`",
                        column.name
                    ),
                ));
            }
        }
        Ok(())
    }

    // ------------------------------------------------------------- writes

    fn write_statement(&mut self, query: &Query, write: usize) -> SonicResult<Bound> {
        let Source::Collection(name) = &query.source else {
            return Err(self.error(
                query.span,
                "a write changes a collection, named at the start",
            ));
        };
        let collection = self.collection(name)?;
        let operation = &query.operations[write];

        // What may come before the write, and what after it.
        let before = &query.operations[..write];
        let mut returning = None;
        for after in &query.operations[write + 1..] {
            match &after.kind {
                OperationKind::Returning(projections) => {
                    if returning.is_some() {
                        return Err(self.error(after.span, "a write returns once"));
                    }
                    returning = Some(self.returning(&collection, projections, after.span)?);
                }
                OperationKind::Consistency(level) => self.consistency(*level, after.span)?,
                _ => {
                    return Err(self.error(
                        after.span,
                        "only `returning` and `consistency` may follow a write",
                    ));
                }
            }
        }

        match &operation.kind {
            OperationKind::Insert(rows) | OperationKind::Upsert { rows, .. } => {
                if let Some(first) = before.first() {
                    return Err(self.error(
                        first.span,
                        "an insert writes rows of its own; it follows the collection directly",
                    ));
                }
                let upsert = match &operation.kind {
                    OperationKind::Upsert { on, .. } => {
                        Some(self.upsert_key(&collection, on, operation.span)?)
                    }
                    _ => None,
                };
                let rows = self.rows(&collection, rows)?;
                Ok(Bound::Insert(Insert {
                    collection,
                    rows,
                    upsert,
                    returning,
                }))
            }
            OperationKind::Set(assignments) => {
                let target = self.write_target(&collection, before)?;
                let columns = target.columns().to_vec();
                let mut changes: Vec<(usize, Expr)> = Vec::new();
                for assignment in assignments {
                    let position =
                        self.resolve_column(std::slice::from_ref(&assignment.field), &columns)?;
                    if changes.iter().any(|(existing, _)| *existing == position) {
                        return Err(self.error(
                            assignment.field.span,
                            format!("`{}` is set twice", assignment.field.value),
                        ));
                    }
                    let field = collection
                        .field(&columns[position].name)
                        .expect("a field of the collection");
                    let value = self.expression(&assignment.value, &columns)?;
                    let value = self.assignable(value, &field.data_type, assignment.value.span)?;
                    changes.push((position, value));
                }
                Ok(Bound::Update(Update {
                    collection,
                    target,
                    assignments: changes,
                    returning,
                }))
            }
            OperationKind::Delete => {
                let target = self.write_target(&collection, before)?;
                Ok(Bound::Delete(Delete {
                    collection,
                    target,
                    returning,
                }))
            }
            _ => unreachable!("the write was found by its kind"),
        }
    }

    /// The rows that an update or a delete changes: the collection, read
    /// through the operations that only choose rows.
    fn write_target(
        &mut self,
        collection: &Arc<CollectionSchema>,
        before: &[Operation],
    ) -> SonicResult<Plan> {
        let mut plan = self.secure_scan(scan_of(Arc::clone(collection)))?;
        for operation in before {
            match operation.kind {
                OperationKind::Where(_)
                | OperationKind::Get(_)
                | OperationKind::Sort(_)
                | OperationKind::Take(_)
                | OperationKind::Skip(_)
                | OperationKind::Hint(_) => plan = self.operation(plan, operation)?,
                _ => {
                    return Err(self.error(
                        operation.span,
                        "before a write, a pipeline may only choose rows: where, get, sort, take, skip",
                    ));
                }
            }
        }
        Ok(plan)
    }

    fn upsert_key(
        &self,
        collection: &CollectionSchema,
        on: &[Name],
        span: Span,
    ) -> SonicResult<Vec<usize>> {
        let mut ids = Vec::new();
        for name in on {
            let field = collection.field(&name.value).ok_or_else(|| {
                self.error(
                    name.span,
                    format!("`{}` has no field `{}`", collection.name, name.value),
                )
            })?;
            ids.push(field.id);
        }
        let mut sorted = ids.clone();
        sorted.sort_unstable();
        let same = |fields: &[u16]| {
            let mut fields = fields.to_vec();
            fields.sort_unstable();
            fields == sorted
        };
        let identifies = same(&collection.primary_key)
            || collection
                .indexes
                .iter()
                .any(|index| index.unique && same(&index.fields));
        if !identifies {
            return Err(self.error(
                span,
                format!(
                    "an upsert finds its row by the primary key or a unique index; `{}` has none on {}",
                    collection.name,
                    on.iter().map(|name| format!("`{}`", name.value)).collect::<Vec<_>>().join(", ")
                ),
            ));
        }
        Ok(ids
            .iter()
            .map(|id| field_position(collection, *id))
            .collect())
    }

    fn rows(
        &mut self,
        collection: &CollectionSchema,
        rows: &[Expression],
    ) -> SonicResult<Vec<RowSource>> {
        let fields: Vec<_> = collection.live_fields().collect();
        let mut bound = Vec::with_capacity(rows.len());
        for row in rows {
            let mut values: Vec<Option<Expr>> = vec![None; fields.len()];
            match &row.kind {
                ExpressionKind::Object(entries) => {
                    for (name, value) in entries {
                        let position = fields
                            .iter()
                            .position(|field| field.name == name.value)
                            .ok_or_else(|| {
                                self.error(
                                    name.span,
                                    format!(
                                        "`{}` has no field `{}`{}",
                                        collection.name,
                                        name.value,
                                        suggestion(
                                            &name.value,
                                            fields.iter().map(|field| field.name.as_str())
                                        )
                                    ),
                                )
                            })?;
                        let typed = self.expression(value, &[])?;
                        values[position] = Some(self.assignable(
                            typed,
                            &fields[position].data_type,
                            value.span,
                        )?);
                    }
                }
                ExpressionKind::Parameter(parameter) => {
                    let index = self.parameter(parameter, row.span)?;
                    bound.push(RowSource::Parameter(index));
                    continue;
                }
                _ => return Err(self.error(row.span, "a row is written as { field: value, ... }")),
            }
            bound.push(RowSource::Fields(values));
        }
        Ok(bound)
    }

    /// Check that a value can be written to a field of `target`, converting a
    /// constant now so that a mistake is reported where it was written.
    fn assignable(&self, typed: Typed, target: &DataType, span: Span) -> SonicResult<Expr> {
        if let Expr::Literal(value) = &typed.expr {
            let value = coerce(value, target).map_err(|error| self.error(span, plain(&error)))?;
            return Ok(Expr::Literal(value));
        }
        let fits = match &typed.ty {
            Type::Null => true,
            Type::Interval => is_integer_type(target),
            Type::Data(source) => assignable_type(source, target),
        };
        if !fits {
            return Err(self.error(
                span,
                format!(
                    "a value of type {} cannot be stored as {target}",
                    typed.ty.name()
                ),
            ));
        }
        Ok(typed.expr)
    }

    fn returning(
        &mut self,
        collection: &Arc<CollectionSchema>,
        projections: &[ast::Projection],
        span: Span,
    ) -> SonicResult<Returning> {
        let columns = scan_of(Arc::clone(collection)).columns().to_vec();
        let mut expressions = Vec::new();
        let mut out = Vec::new();
        for projection in projections {
            let typed = self.expression(&projection.expression, &columns)?;
            out.push(Column {
                name: self.output_name(projection, &columns),
                qualifier: None,
                encrypted: uses_encrypted(&typed.expr, &columns),
                ty: typed.ty,
            });
            expressions.push(typed.expr);
        }
        self.unique_names(&out, span)?;
        Ok(Returning {
            expressions,
            columns: out,
        })
    }

    // -------------------------------------------------------- expressions

    fn condition(&mut self, expression: &Expression, columns: &[Column]) -> SonicResult<Expr> {
        let typed = self.expression(expression, columns)?;
        if !matches!(typed.ty, Type::Null | Type::Data(DataType::Bool)) {
            return Err(self.error(
                expression.span,
                format!(
                    "a condition is true or false, and this is {}",
                    typed.ty.name()
                ),
            ));
        }
        Ok(typed.expr)
    }

    fn resolve_column(&self, path: &[Name], columns: &[Column]) -> SonicResult<usize> {
        let (qualifier, name) = match path {
            [name] => (None, name),
            [qualifier, name] => (Some(qualifier), name),
            _ => {
                return Err(self.error(path[0].span, "a field is named by one or two names"));
            }
        };
        let matches: Vec<usize> = columns
            .iter()
            .enumerate()
            .filter(|(_, column)| {
                column.name == name.value
                    && qualifier.is_none_or(|qualifier| {
                        column.qualifier.as_deref() == Some(qualifier.value.as_str())
                    })
            })
            .map(|(position, _)| position)
            .collect();
        let preferred: Vec<usize> = match self.prefer_left {
            Some(width) if matches.len() > 1 => matches
                .iter()
                .copied()
                .filter(|&position| position < width)
                .collect(),
            _ => Vec::new(),
        };
        if let [position] = preferred.as_slice() {
            return Ok(*position);
        }
        match matches.as_slice() {
            [position] => Ok(*position),
            [] => Err(self.error(
                name.span,
                format!(
                    "there is no field `{}`{}",
                    name.value,
                    suggestion(
                        &name.value,
                        columns.iter().map(|column| column.name.as_str())
                    )
                ),
            )),
            _ => Err(self.error(
                name.span,
                format!(
                    "`{}` is ambiguous; qualify it with its collection",
                    name.value
                ),
            )),
        }
    }

    fn session_field(&self, path: &[Name], span: Span, session: &Session) -> SonicResult<Typed> {
        let [_, field] = path else {
            return Err(self.error(span, "a session field is `session.<name>`"));
        };
        Ok(match field.value.as_str() {
            "user" => Typed::new(
                Expr::Literal(Value::Text(session.user().into())),
                Type::Data(DataType::Text),
            ),
            "user_id" => Typed::new(
                Expr::Literal(session.user_id().map_or(Value::Null, Value::U64)),
                Type::Data(DataType::U64),
            ),
            "tenant" | "tenant_id" => Typed::new(
                Expr::Literal(session.tenant().map_or(Value::Null, Value::U64)),
                Type::Data(DataType::U64),
            ),
            "role" => Typed::new(
                Expr::Literal(
                    session
                        .roles()
                        .first()
                        .map_or(Value::Null, |role| Value::Text(role.as_str().into())),
                ),
                Type::Data(DataType::Text),
            ),
            "roles" => Typed::new(
                Expr::Literal(Value::Json(serde_json::Value::Array(
                    session
                        .roles()
                        .iter()
                        .map(|role| serde_json::Value::String(role.clone()))
                        .collect(),
                ))),
                Type::Data(DataType::Json),
            ),
            name => {
                let Some(value) = session.attribute(name) else {
                    return Err(self.error(
                        span,
                        format!(
                            "there is no session field `{name}`; the fields are user, user_id, tenant, role, roles, and configured ABAC attributes"
                        ),
                    ));
                };
                let data_type = match value {
                    Value::Bool(_) => DataType::Bool,
                    Value::U8(_) => DataType::U8,
                    Value::U16(_) => DataType::U16,
                    Value::U32(_) => DataType::U32,
                    Value::U64(_) => DataType::U64,
                    Value::I8(_) => DataType::I8,
                    Value::I16(_) => DataType::I16,
                    Value::I32(_) => DataType::I32,
                    Value::I64(_) => DataType::I64,
                    Value::F32(_) => DataType::F32,
                    Value::F64(_) => DataType::F64,
                    Value::Decimal { scale, .. } => DataType::Decimal {
                        precision: 38,
                        scale: *scale,
                    },
                    Value::Timestamp(_) => DataType::Timestamp,
                    Value::Date(_) => DataType::Date,
                    Value::Json(_) => DataType::Json,
                    Value::Bytes(_) => DataType::Bytes,
                    Value::Vector(_) => DataType::Vector { dimensions: 0 },
                    _ => DataType::Text,
                };
                Typed::new(Expr::Literal(value.clone()), Type::Data(data_type))
            }
        })
    }

    /// A field: a column, or a member of a document column.
    fn field(&self, path: &[Name], columns: &[Column], span: Span) -> SonicResult<Typed> {
        if let Some(session) = self.policy_session
            && let Some(first) = path.first()
        {
            if first.value == "session" {
                return self.session_field(path, span, session);
            }
            if first.value == "row" && path.len() >= 2 {
                let position = self.resolve_column(&path[1..2], columns)?;
                return Ok(Typed::new(
                    Expr::Column(position),
                    columns[position].ty.clone(),
                ));
            }
        }
        // The longest prefix that names a column wins; the rest of the path
        // walks into a document.
        for length in (1..=path.len().min(2)).rev() {
            if let Ok(position) = self.resolve_column(&path[..length], columns) {
                let mut typed = Typed::new(Expr::Column(position), columns[position].ty.clone());
                for member in &path[length..] {
                    if !matches!(typed.ty, Type::Data(DataType::Json)) {
                        return Err(self.error(
                            member.span,
                            format!(
                                "`{}` is not a document and has no member `{}`",
                                path[length - 1].value,
                                member.value
                            ),
                        ));
                    }
                    typed = Typed::new(
                        Expr::Member {
                            operand: Box::new(typed.expr),
                            member: Member::Key(member.value.clone()),
                        },
                        Type::Data(DataType::Json),
                    );
                }
                return Ok(typed);
            }
        }
        if let [first, ..] = path
            && matches!(first.value.as_str(), "session" | "row")
        {
            return Err(not_available(
                self.source,
                span,
                "`session` and `row`, which policies read,",
                4,
            ));
        }
        // Report the error of the plain name.
        let position = self.resolve_column(&path[..1], columns)?;
        Ok(Typed::new(
            Expr::Column(position),
            columns[position].ty.clone(),
        ))
    }

    fn expression(&mut self, expression: &Expression, columns: &[Column]) -> SonicResult<Typed> {
        let span = expression.span;
        Ok(match &expression.kind {
            ExpressionKind::Literal(literal) => self.literal(literal, span)?,
            ExpressionKind::Parameter(parameter) => {
                let index = self.parameter(parameter, span)?;
                Typed::new(Expr::Parameter(index), Type::Null)
            }
            ExpressionKind::Field(path) => self.field(path, columns, span)?,
            ExpressionKind::Unary { operator, operand } => {
                let typed = self.expression(operand, columns)?;
                match operator {
                    UnaryOperator::Not => {
                        self.expect_bool(&typed, operand.span)?;
                        Typed::new(Expr::Not(Box::new(typed.expr)), Type::bool())
                    }
                    UnaryOperator::Negate => {
                        let kind = match &typed.ty {
                            Type::Interval => Arithmetic::Signed,
                            Type::Null => Arithmetic::Signed,
                            Type::Data(data_type) if is_numeric_type(data_type) => {
                                arithmetic_kind(data_type, &DataType::I64, ArithmeticOp::Subtract)
                                    .map(|(kind, _)| match kind {
                                        Arithmetic::Unsigned => Arithmetic::Signed,
                                        other => other,
                                    })
                                    .unwrap_or(Arithmetic::Signed)
                            }
                            _ => {
                                return Err(self.error(
                                    span,
                                    format!("{} cannot be negated", typed.ty.name()),
                                ));
                            }
                        };
                        // A negated constant is folded, so that `-5` is a value.
                        let ty = match (&typed.ty, kind) {
                            (Type::Interval, _) => Type::Interval,
                            (_, Arithmetic::Float) => Type::Data(DataType::F64),
                            (_, Arithmetic::Decimal { scale }) => Type::Data(DataType::Decimal {
                                precision: 38,
                                scale,
                            }),
                            _ => Type::Data(DataType::I64),
                        };
                        let negated = Expr::Negate(Box::new(typed.expr), kind);
                        self.fold(negated, ty, span)?
                    }
                }
            }
            ExpressionKind::And(operands) | ExpressionKind::Or(operands) => {
                let mut bound = Vec::with_capacity(operands.len());
                for operand in operands {
                    let typed = self.expression(operand, columns)?;
                    self.expect_bool(&typed, operand.span)?;
                    bound.push(typed.expr);
                }
                let expr = if matches!(expression.kind, ExpressionKind::And(_)) {
                    Expr::And(bound)
                } else {
                    Expr::Or(bound)
                };
                Typed::new(expr, Type::bool())
            }
            ExpressionKind::Binary {
                operator,
                left,
                right,
            } => {
                let (a, b) = (
                    self.expression(left, columns)?,
                    self.expression(right, columns)?,
                );
                match operator {
                    BinaryOperator::Equal => self.comparison(CompareOp::Equal, a, b, span)?,
                    BinaryOperator::NotEqual => self.comparison(CompareOp::NotEqual, a, b, span)?,
                    BinaryOperator::Less => self.comparison(CompareOp::Less, a, b, span)?,
                    BinaryOperator::LessEqual => {
                        self.comparison(CompareOp::LessEqual, a, b, span)?
                    }
                    BinaryOperator::Greater => self.comparison(CompareOp::Greater, a, b, span)?,
                    BinaryOperator::GreaterEqual => {
                        self.comparison(CompareOp::GreaterEqual, a, b, span)?
                    }
                    BinaryOperator::Add => self.arithmetic(ArithmeticOp::Add, a, b, span)?,
                    BinaryOperator::Subtract => {
                        self.arithmetic(ArithmeticOp::Subtract, a, b, span)?
                    }
                    BinaryOperator::Multiply => {
                        self.arithmetic(ArithmeticOp::Multiply, a, b, span)?
                    }
                    BinaryOperator::Divide => self.arithmetic(ArithmeticOp::Divide, a, b, span)?,
                    BinaryOperator::Remainder => {
                        self.arithmetic(ArithmeticOp::Remainder, a, b, span)?
                    }
                }
            }
            ExpressionKind::IsNull { operand, negated } => {
                let typed = self.expression(operand, columns)?;
                Typed::new(
                    Expr::IsNull {
                        operand: Box::new(typed.expr),
                        negated: *negated,
                    },
                    Type::bool(),
                )
            }
            ExpressionKind::InList {
                operand,
                list,
                negated,
            } => {
                let subject = self.expression(operand, columns)?;
                let mut items = Vec::with_capacity(list.len());
                for item in list {
                    let typed = self.expression(item, columns)?;
                    let (_, item) = self.meet(&subject, typed, item.span)?;
                    items.push(item.expr);
                }
                Typed::new(
                    Expr::InList {
                        operand: Box::new(subject.expr),
                        list: items,
                        negated: *negated,
                    },
                    Type::bool(),
                )
            }
            ExpressionKind::InExpression {
                operand,
                set,
                negated,
            } => {
                let subject = self.expression(operand, columns)?;
                let ExpressionKind::Subquery(query) = &set.kind else {
                    return Err(self.error(set.span, "`in` takes a list of values or a subquery"));
                };
                let plan = self.pipeline(query)?;
                let set_columns = plan.columns();
                let [set_column] = set_columns else {
                    return Err(self.error(
                        set.span,
                        format!(
                            "the subquery of `in` has {} fields; it has to have one",
                            set_columns.len()
                        ),
                    ));
                };
                if !comparable(&subject.ty, &set_column.ty) {
                    return Err(self.error(
                        set.span,
                        format!(
                            "`in` compares {} with a subquery of {}",
                            subject.ty.name(),
                            set_column.ty.name()
                        ),
                    ));
                }
                let set_typed = Typed::new(Expr::Literal(Value::Null), set_column.ty.clone());
                let (_, subject) = self.meet(&set_typed, subject, set.span)?;
                Typed::new(
                    Expr::InSubquery {
                        operand: Box::new(subject.expr),
                        set: Box::new(plan),
                        negated: *negated,
                    },
                    Type::bool(),
                )
            }
            ExpressionKind::Between {
                operand,
                low,
                high,
                negated,
            } => {
                let subject = self.expression(operand, columns)?;
                let low_typed = self.expression(low, columns)?;
                let high_typed = self.expression(high, columns)?;
                let (_, low_typed) = self.meet(&subject, low_typed, low.span)?;
                let (_, high_typed) = self.meet(&subject, high_typed, high.span)?;
                Typed::new(
                    Expr::Between {
                        operand: Box::new(subject.expr),
                        low: Box::new(low_typed.expr),
                        high: Box::new(high_typed.expr),
                        negated: *negated,
                    },
                    Type::bool(),
                )
            }
            ExpressionKind::Like {
                operand,
                pattern,
                negated,
            } => {
                let subject = self.expression(operand, columns)?;
                let pattern_typed = self.expression(pattern, columns)?;
                for (typed, span) in [(&subject, operand.span), (&pattern_typed, pattern.span)] {
                    if !(typed.ty.is_textual() || matches!(typed.ty, Type::Null)) {
                        return Err(self.error(
                            span,
                            format!("`like` matches strings, and this is {}", typed.ty.name()),
                        ));
                    }
                }
                let compiled = match &pattern_typed.expr {
                    Expr::Literal(Value::String(text) | Value::Text(text)) => {
                        Some(Arc::new(LikePattern::compile(text)))
                    }
                    _ => None,
                };
                Typed::new(
                    Expr::Like {
                        operand: Box::new(subject.expr),
                        pattern: Box::new(pattern_typed.expr),
                        negated: *negated,
                        compiled,
                    },
                    Type::bool(),
                )
            }
            ExpressionKind::Call {
                name,
                arguments,
                distinct,
                star,
                over,
            } => {
                if over.is_some() {
                    return Err(self.error(span, "a function `over` a window belongs in `window`"));
                }
                self.call(name, arguments, *distinct, *star, columns, span)?
            }
            ExpressionKind::Cast { operand, target } => {
                let typed = self.expression(operand, columns)?;
                let target = resolve_type(target, self.source)?;
                let expr = Expr::Cast {
                    operand: Box::new(typed.expr),
                    target: target.clone(),
                };
                self.fold(expr, Type::Data(target), span)?
            }
            ExpressionKind::Case {
                operand,
                branches,
                otherwise,
            } => {
                let subject = match operand {
                    Some(operand) => Some(self.expression(operand, columns)?),
                    None => None,
                };
                let mut bound = Vec::with_capacity(branches.len());
                let mut result_type = Type::Null;
                for (condition, result) in branches {
                    let condition = match &subject {
                        Some(subject) => {
                            let typed = self.expression(condition, columns)?;
                            self.meet(subject, typed, condition.span)?.1.expr
                        }
                        None => self.condition(condition, columns)?,
                    };
                    let result_typed = self.expression(result, columns)?;
                    result_type = self.unify(result_type, &result_typed.ty, result.span)?;
                    bound.push((condition, result_typed));
                }
                let otherwise = match otherwise {
                    Some(otherwise) => {
                        let typed = self.expression(otherwise, columns)?;
                        result_type = self.unify(result_type, &typed.ty, otherwise.span)?;
                        Some(typed)
                    }
                    None => None,
                };

                // Every branch produces the type that the branches unify to,
                // so a value can never enter a group key as an integer in one
                // row and as a float in another. The cast is what makes the
                // grouping of a computed expression agree with equality.
                let branches = bound
                    .into_iter()
                    .map(|(condition, result)| {
                        let expression = coerce_result(result.expr, &result.ty, &result_type);
                        (condition, expression)
                    })
                    .collect();
                let otherwise = otherwise
                    .map(|typed| Box::new(coerce_result(typed.expr, &typed.ty, &result_type)));

                Typed::new(
                    Expr::Case {
                        operand: subject.map(|subject| Box::new(subject.expr)),
                        branches,
                        otherwise,
                    },
                    result_type,
                )
            }
            ExpressionKind::Array(items) => {
                let mut bound = Vec::with_capacity(items.len());
                for item in items {
                    bound.push(self.expression(item, columns)?.expr);
                }
                Typed::new(Expr::Array(bound), Type::Data(DataType::Json))
            }
            ExpressionKind::Object(entries) => {
                let mut bound = Vec::with_capacity(entries.len());
                for (name, value) in entries {
                    bound.push((name.value.clone(), self.expression(value, columns)?.expr));
                }
                Typed::new(Expr::Object(bound), Type::Data(DataType::Json))
            }
            ExpressionKind::Index { operand, index } => {
                let typed = self.expression(operand, columns)?;
                if !matches!(typed.ty, Type::Data(DataType::Json) | Type::Null) {
                    return Err(self.error(
                        operand.span,
                        format!(
                            "only a document can be indexed, and this is {}",
                            typed.ty.name()
                        ),
                    ));
                }
                let index = self.expression(index, columns)?;
                Typed::new(
                    Expr::Member {
                        operand: Box::new(typed.expr),
                        member: Member::Index(Box::new(index.expr)),
                    },
                    Type::Data(DataType::Json),
                )
            }
            ExpressionKind::Exists(query) => {
                let plan = self.pipeline(query)?;
                Typed::new(Expr::Exists(Box::new(plan)), Type::bool())
            }
            ExpressionKind::Subquery(query) => {
                let plan = self.pipeline(query)?;
                let columns = plan.columns();
                if columns.len() != 1 {
                    return Err(self.error(
                        query.span,
                        format!(
                            "the subquery has {} fields; a value subquery has to have one",
                            columns.len()
                        ),
                    ));
                }
                let ty = columns[0].ty.clone();
                Typed::new(Expr::Scalar(Box::new(plan)), ty)
            }
        })
    }

    fn literal(&self, literal: &Literal, span: Span) -> SonicResult<Typed> {
        Ok(match literal {
            Literal::Null => Typed::new(Expr::Literal(Value::Null), Type::Null),
            Literal::Bool(value) => Typed::new(Expr::Literal(Value::Bool(*value)), Type::bool()),
            Literal::Integer(value) => match i64::try_from(*value) {
                Ok(value) => {
                    Typed::new(Expr::Literal(Value::I64(value)), Type::Data(DataType::I64))
                }
                Err(_) => Typed::new(Expr::Literal(Value::U64(*value)), Type::Data(DataType::U64)),
            },
            Literal::Number(text) => match parse_decimal(text) {
                // A number with a point is exact, so that money stays money.
                Some(Value::Decimal { mantissa, scale }) if scale <= 38 => Typed::new(
                    Expr::Literal(Value::Decimal { mantissa, scale }),
                    Type::Data(DataType::Decimal {
                        precision: 38,
                        scale,
                    }),
                ),
                _ => {
                    let value: f64 = text
                        .parse()
                        .map_err(|_| self.error(span, format!("`{text}` is not a number")))?;
                    if !value.is_finite() {
                        return Err(self.error(span, format!("`{text}` is too large")));
                    }
                    Typed::new(Expr::Literal(Value::F64(value)), Type::Data(DataType::F64))
                }
            },
            Literal::String(text) => Typed::new(
                Expr::Literal(Value::Text(Arc::from(text.as_str()))),
                Type::Data(DataType::Text),
            ),
            Literal::Duration(nanoseconds) => {
                let micros = micros_of_duration(*nanoseconds)
                    .map_err(|error| self.error(span, plain(&error)))?;
                Typed::new(Expr::Literal(Value::I64(micros)), Type::Interval)
            }
        })
    }

    fn parameter(&mut self, parameter: &Parameter, span: Span) -> SonicResult<usize> {
        match parameter {
            Parameter::Positional(position) => {
                if !self.parameters.named.is_empty() {
                    return Err(self.error(
                        span,
                        "a statement uses named parameters or numbered ones, not both",
                    ));
                }
                let position = *position as usize;
                self.parameters.positional = self.parameters.positional.max(position);
                Ok(position - 1)
            }
            Parameter::Named(name) => {
                if self.parameters.positional > 0 {
                    return Err(self.error(
                        span,
                        "a statement uses named parameters or numbered ones, not both",
                    ));
                }
                if let Some(index) = self
                    .parameters
                    .named
                    .iter()
                    .position(|existing| existing == name)
                {
                    return Ok(index);
                }
                self.parameters.named.push(name.clone());
                Ok(self.parameters.named.len() - 1)
            }
        }
    }

    fn expect_bool(&self, typed: &Typed, span: Span) -> SonicResult<()> {
        if matches!(typed.ty, Type::Null | Type::Data(DataType::Bool)) {
            Ok(())
        } else {
            Err(self.error(
                span,
                format!("expected true or false, and this is {}", typed.ty.name()),
            ))
        }
    }

    /// Compute a constant expression now, reporting its error here.
    fn fold(&self, expr: Expr, ty: Type, span: Span) -> SonicResult<Typed> {
        if expr.is_constant() && !contains_now(&expr) {
            let context = crate::expr::Context {
                parameters: &[],
                now: 0,
            };
            let value = expr
                .eval(&[], &context)
                .map_err(|error| self.error(span, plain(&error)))?;
            return Ok(Typed::new(Expr::Literal(value), ty));
        }
        Ok(Typed::new(expr, ty))
    }

    /// Make `other` meet `subject` in a comparison: a string literal becomes
    /// a value of the enum, timestamp, or date that it is compared with, and a
    /// parameter takes the type of the column that it is compared with.
    ///
    /// A parameter that keeps the type of the value that the caller passed
    /// would compare a number with the text of a number, and the row would
    /// silently not match. The parameter therefore takes the type of the
    /// column, and its value is converted to that type before the statement
    /// runs. A value that cannot be converted is refused with the name of the
    /// parameter, instead of matching nothing.
    fn meet(&mut self, subject: &Typed, other: Typed, span: Span) -> SonicResult<(Typed, Typed)> {
        if let (Expr::Parameter(index), Type::Data(data_type)) = (&other.expr, &subject.ty) {
            if self.parameters.types.len() <= *index {
                self.parameters.types.resize(*index + 1, None);
            }
            if let Some(recorded) = &self.parameters.types[*index]
                && recorded != data_type
            {
                return Err(self.error(
                    span,
                    format!(
                        "the parameter ${} is compared with a column of the type {} and with one \
                         of the type {}",
                        index + 1,
                        recorded,
                        data_type
                    ),
                ));
            }
            self.parameters.types[*index].get_or_insert_with(|| data_type.clone());
            let other = Typed::new(other.expr, subject.ty.clone());
            return Ok((Typed::new(subject.expr.clone(), subject.ty.clone()), other));
        }
        let converted = |typed: &Typed, target: &Type| -> SonicResult<Option<Typed>> {
            let (Expr::Literal(value @ (Value::Text(_) | Value::String(_))), Type::Data(data_type)) =
                (&typed.expr, target)
            else {
                return Ok(None);
            };
            if !matches!(
                data_type,
                DataType::Enum { .. } | DataType::Timestamp | DataType::Date
            ) {
                return Ok(None);
            }
            let value =
                coerce(value, data_type).map_err(|error| self.error(span, plain(&error)))?;
            Ok(Some(Typed::new(Expr::Literal(value), target.clone())))
        };
        let other = converted(&other, &subject.ty)?.unwrap_or(other);
        if !comparable(&subject.ty, &other.ty) {
            return Err(self.error(
                span,
                format!(
                    "a value of type {} cannot be compared with one of type {}",
                    subject.ty.name(),
                    other.ty.name()
                ),
            ));
        }
        Ok((Typed::new(subject.expr.clone(), subject.ty.clone()), other))
    }

    fn comparison(
        &mut self,
        op: CompareOp,
        left: Typed,
        right: Typed,
        span: Span,
    ) -> SonicResult<Typed> {
        // Either side may be the column that a literal has to meet.
        let right = match self.meet(&left, right, span) {
            Ok((_, right)) => right,
            Err(error) => return Err(error),
        };
        let (_, left) = self.meet(&right, left, span)?;
        let ordered = !matches!(op, CompareOp::Equal | CompareOp::NotEqual);
        if ordered {
            for typed in [&left, &right] {
                if matches!(
                    typed.ty,
                    Type::Data(
                        DataType::Json
                            | DataType::Vector { .. }
                            | DataType::GeoPoint
                            | DataType::GeoPolygon
                    )
                ) {
                    return Err(self.error(
                        span,
                        format!("values of type {} have no order", typed.ty.name()),
                    ));
                }
            }
        }
        let expr = Expr::Compare {
            op,
            left: Box::new(left.expr),
            right: Box::new(right.expr),
        };
        self.fold(expr, Type::bool(), span)
    }

    fn arithmetic(
        &self,
        op: ArithmeticOp,
        left: Typed,
        right: Typed,
        span: Span,
    ) -> SonicResult<Typed> {
        let mismatch = || {
            self.error(
                span,
                format!(
                    "`{}` does not combine {} and {}",
                    op.symbol(),
                    left.ty.name(),
                    right.ty.name()
                ),
            )
        };
        let instant = |ty: &Type| matches!(ty, Type::Data(DataType::Timestamp | DataType::Date));
        // Strings join with `+`.
        if op == ArithmeticOp::Add
            && (left.ty.is_textual() || right.ty.is_textual())
            && (left.ty.is_textual() || matches!(left.ty, Type::Null))
            && (right.ty.is_textual() || matches!(right.ty, Type::Null))
        {
            let expr = Expr::Call {
                function: Function::Concat,
                arguments: vec![left.expr, right.expr],
            };
            return self.fold(expr, Type::Data(DataType::Text), span);
        }
        // Time: an instant moves by an interval, and two instants are an
        // interval apart.
        if instant(&left.ty)
            && matches!(right.ty, Type::Interval | Type::Null)
            && matches!(op, ArithmeticOp::Add | ArithmeticOp::Subtract)
        {
            let date = left.ty == Type::Data(DataType::Date);
            return Ok(Typed::new(
                Expr::Shift {
                    instant: Box::new(left.expr),
                    interval: Box::new(right.expr),
                    subtract: op == ArithmeticOp::Subtract,
                    date,
                },
                left.ty,
            ));
        }
        if left.ty == Type::Interval && instant(&right.ty) && op == ArithmeticOp::Add {
            let date = right.ty == Type::Data(DataType::Date);
            return Ok(Typed::new(
                Expr::Shift {
                    instant: Box::new(right.expr),
                    interval: Box::new(left.expr),
                    subtract: false,
                    date,
                },
                right.ty,
            ));
        }
        if instant(&left.ty) && instant(&right.ty) && op == ArithmeticOp::Subtract {
            return Ok(Typed::new(
                Expr::Between2Instants {
                    left: Box::new(left.expr),
                    right: Box::new(right.expr),
                },
                Type::Interval,
            ));
        }
        // Intervals add to intervals, and scale by integers.
        let interval = |ty: &Type| *ty == Type::Interval;
        if interval(&left.ty) || interval(&right.ty) {
            let integer = |ty: &Type| {
                matches!(ty, Type::Data(data_type) if is_integer_type(data_type))
                    || matches!(ty, Type::Null)
            };
            let allowed = match op {
                ArithmeticOp::Add | ArithmeticOp::Subtract => {
                    (interval(&left.ty) || matches!(left.ty, Type::Null))
                        && (interval(&right.ty) || matches!(right.ty, Type::Null))
                }
                ArithmeticOp::Multiply => {
                    (interval(&left.ty) && integer(&right.ty))
                        || (integer(&left.ty) && interval(&right.ty))
                }
                ArithmeticOp::Divide => interval(&left.ty) && integer(&right.ty),
                ArithmeticOp::Remainder => false,
            };
            if !allowed {
                return Err(mismatch());
            }
            let expr = Expr::Arithmetic {
                op,
                kind: Arithmetic::Signed,
                left: Box::new(left.expr),
                right: Box::new(right.expr),
            };
            return self.fold(expr, Type::Interval, span);
        }
        let numeric = |ty: &Type| match ty {
            Type::Null => Some(None),
            Type::Data(data_type) if is_numeric_type(data_type) => Some(Some(data_type.clone())),
            _ => None,
        };
        let (Some(a), Some(b)) = (numeric(&left.ty), numeric(&right.ty)) else {
            return Err(mismatch());
        };
        // A parameter takes the type of the other side; two take i64.
        let a = a.or_else(|| b.clone()).unwrap_or(DataType::I64);
        let b = b.unwrap_or_else(|| a.clone());
        let (kind, ty) = arithmetic_kind(&a, &b, op).ok_or_else(mismatch)?;
        let expr = Expr::Arithmetic {
            op,
            kind,
            left: Box::new(left.expr),
            right: Box::new(right.expr),
        };
        self.fold(expr, ty, span)
    }

    fn unify(&self, current: Type, next: &Type, span: Span) -> SonicResult<Type> {
        Ok(match (&current, next) {
            (Type::Null, _) => next.clone(),
            (_, Type::Null) => current,
            (a, b) if a == b => current,
            (a, b) if a.is_numeric() && b.is_numeric() => {
                let (Type::Data(a), Type::Data(b)) = (a, b) else {
                    unreachable!("a numeric type is a data type");
                };
                match common_numeric_type(a, b) {
                    Some(data_type) => Type::Data(data_type),
                    None => {
                        return Err(self.error(
                            span,
                            format!("{} and {a} do not mix without a cast; cast one of them", b),
                        ));
                    }
                }
            }
            (a, b) if a.is_textual() && b.is_textual() => Type::Data(DataType::Text),
            _ => {
                return Err(self.error(
                    span,
                    format!(
                        "the branches give {} and {}, which do not mix",
                        current.name(),
                        next.name()
                    ),
                ));
            }
        })
    }

    fn call(
        &mut self,
        name: &Name,
        arguments: &[Expression],
        distinct: bool,
        star: bool,
        columns: &[Column],
        span: Span,
    ) -> SonicResult<Typed> {
        let word = name.value.to_ascii_lowercase();
        if matches!(word.as_str(), "count" | "sum" | "avg" | "min" | "max") {
            return Err(self.error(
                span,
                format!("`{word}` adds up many rows; it belongs in `agg`, as in | agg {word}(...)"),
            ));
        }
        if matches!(word.as_str(), "rank" | "dense_rank" | "row_number") {
            return Err(self.error(span, format!("`{word}` belongs in `window`")));
        }
        if distinct || star {
            return Err(self.error(span, format!("`{word}` takes neither `distinct` nor `*`")));
        }

        // extract("hour", ts) and date_trunc("hour", ts) name their unit.
        if matches!(word.as_str(), "extract" | "date_trunc") {
            let [unit, operand] = arguments else {
                return Err(self.error(span, format!("`{word}` takes a unit and a timestamp")));
            };
            let ExpressionKind::Literal(Literal::String(unit_name)) = &unit.kind else {
                return Err(self.error(unit.span, "the unit is a string, such as \"hour\""));
            };
            let operand_typed = self.expression(operand, columns)?;
            self.expect_instant(&operand_typed, operand.span)?;
            let unit_name = unit_name.to_ascii_lowercase();
            let (function, ty) = if word == "extract" {
                let field = match unit_name.as_str() {
                    "year" => TimeField::Year,
                    "month" => TimeField::Month,
                    "day" => TimeField::Day,
                    "hour" => TimeField::Hour,
                    "minute" => TimeField::Minute,
                    "second" => TimeField::Second,
                    "day_of_week" | "dow" => TimeField::DayOfWeek,
                    "day_of_year" | "doy" => TimeField::DayOfYear,
                    "epoch" => TimeField::Epoch,
                    _ => {
                        return Err(self.error(unit.span, "the field is year, month, day, hour, minute, second, day_of_week, day_of_year, or epoch"));
                    }
                };
                (Function::Extract(field), Type::Data(DataType::I64))
            } else {
                let unit = time_unit(&unit_name).ok_or_else(|| {
                    self.error(
                        unit.span,
                        "the unit is second, minute, hour, day, week, month, or year",
                    )
                })?;
                (Function::Truncate(unit), Type::Data(DataType::Timestamp))
            };
            return Ok(Typed::new(
                Expr::Call {
                    function,
                    arguments: vec![operand_typed.expr],
                },
                ty,
            ));
        }

        let mut typed = Vec::with_capacity(arguments.len());
        for argument in arguments {
            typed.push(self.expression(argument, columns)?);
        }
        let arity = |low: usize, high: usize| -> SonicResult<()> {
            if (low..=high).contains(&typed.len()) {
                Ok(())
            } else if low == high {
                Err(self.error(
                    span,
                    format!(
                        "`{word}` takes {low} argument{}",
                        if low == 1 { "" } else { "s" }
                    ),
                ))
            } else if high == usize::MAX {
                Err(self.error(span, format!("`{word}` takes at least {low} arguments")))
            } else {
                Err(self.error(span, format!("`{word}` takes {low} to {high} arguments")))
            }
        };
        let text = Type::Data(DataType::Text);
        let (function, ty) = match word.as_str() {
            "now" => {
                arity(0, 0)?;
                (Function::Now, Type::Data(DataType::Timestamp))
            }
            "lower" | "upper" | "trim" | "ltrim" | "rtrim" | "domain" => {
                arity(1, 1)?;
                self.expect_text(&typed[0], arguments[0].span)?;
                let function = match word.as_str() {
                    "lower" => Function::Lower,
                    "upper" => Function::Upper,
                    "trim" => Function::Trim,
                    "ltrim" => Function::TrimStart,
                    "rtrim" => Function::TrimEnd,
                    _ => Function::Domain,
                };
                (function, text)
            }
            "length" | "len" => {
                arity(1, 1)?;
                self.expect_text(&typed[0], arguments[0].span)?;
                (Function::Length, Type::Data(DataType::I64))
            }
            "substring" | "substr" => {
                arity(2, 3)?;
                self.expect_text(&typed[0], arguments[0].span)?;
                for (argument, expression) in typed[1..].iter().zip(&arguments[1..]) {
                    self.expect_integer(argument, expression.span)?;
                }
                (Function::Substring, text)
            }
            "left" | "right" => {
                arity(2, 2)?;
                self.expect_text(&typed[0], arguments[0].span)?;
                self.expect_integer(&typed[1], arguments[1].span)?;
                (
                    if word == "left" {
                        Function::Left
                    } else {
                        Function::Right
                    },
                    text,
                )
            }
            "concat" => {
                arity(1, usize::MAX)?;
                (Function::Concat, text)
            }
            "replace" => {
                arity(3, 3)?;
                for (argument, expression) in typed.iter().zip(arguments) {
                    self.expect_text(argument, expression.span)?;
                }
                (Function::Replace, text)
            }
            "starts_with" | "ends_with" | "contains" => {
                arity(2, 2)?;
                for (argument, expression) in typed.iter().zip(arguments) {
                    self.expect_text(argument, expression.span)?;
                }
                let function = match word.as_str() {
                    "starts_with" => Function::StartsWith,
                    "ends_with" => Function::EndsWith,
                    _ => Function::Contains,
                };
                (function, Type::bool())
            }
            "abs" => {
                arity(1, 1)?;
                let ty = self.expect_number(&typed[0], arguments[0].span)?;
                (Function::Abs, widen(&ty))
            }
            "round" | "floor" | "ceil" => {
                arity(1, 2)?;
                let ty = self.expect_number(&typed[0], arguments[0].span)?;
                if let Some(digits) = typed.get(1) {
                    self.expect_integer(digits, arguments[1].span)?;
                }
                let digits = match typed.get(1).map(|digits| &digits.expr) {
                    Some(Expr::Literal(Value::I64(digits))) => Some(*digits),
                    Some(_) => None,
                    None => Some(0),
                };
                let ty = match (&ty, digits) {
                    (Type::Data(DataType::Decimal { .. }), Some(digits)) => {
                        Type::Data(DataType::Decimal {
                            precision: 38,
                            scale: digits.clamp(0, 38) as u8,
                        })
                    }
                    (other, _) => widen(other),
                };
                let function = match word.as_str() {
                    "round" => Function::Round,
                    "floor" => Function::Floor,
                    _ => Function::Ceil,
                };
                (function, ty)
            }
            "sqrt" => {
                arity(1, 1)?;
                self.expect_number(&typed[0], arguments[0].span)?;
                (Function::Sqrt, Type::Data(DataType::F64))
            }
            "power" | "pow" => {
                arity(2, 2)?;
                self.expect_number(&typed[0], arguments[0].span)?;
                self.expect_number(&typed[1], arguments[1].span)?;
                (Function::Power, Type::Data(DataType::F64))
            }
            "greatest" | "least" | "coalesce" => {
                arity(1, usize::MAX)?;
                let mut ty = Type::Null;
                for (argument, expression) in typed.iter().zip(arguments) {
                    if !comparable(&ty, &argument.ty) {
                        return Err(self.error(
                            expression.span,
                            format!("`{word}` mixes {} and {}", ty.name(), argument.ty.name()),
                        ));
                    }
                    ty = self.unify(ty, &argument.ty, expression.span)?;
                }
                let function = match word.as_str() {
                    "greatest" => Function::Greatest,
                    "least" => Function::Least,
                    _ => Function::Coalesce,
                };
                (function, ty)
            }
            "nullif" => {
                arity(2, 2)?;
                if !comparable(&typed[0].ty, &typed[1].ty) {
                    return Err(self.error(
                        arguments[0].span.to(arguments[1].span),
                        format!(
                            "`nullif` cannot compare {} and {}",
                            typed[0].ty.name(),
                            typed[1].ty.name()
                        ),
                    ));
                }
                (Function::NullIf, typed[0].ty.clone())
            }
            "second" | "minute" | "hour" | "day" | "week" | "month" | "year" => {
                arity(1, 1)?;
                self.expect_instant(&typed[0], arguments[0].span)?;
                let unit = time_unit(&word).expect("a unit");
                (Function::Truncate(unit), Type::Data(DataType::Timestamp))
            }
            _ => {
                let known = [
                    "now",
                    "lower",
                    "upper",
                    "trim",
                    "ltrim",
                    "rtrim",
                    "domain",
                    "length",
                    "substring",
                    "left",
                    "right",
                    "concat",
                    "replace",
                    "starts_with",
                    "ends_with",
                    "contains",
                    "abs",
                    "round",
                    "floor",
                    "ceil",
                    "sqrt",
                    "power",
                    "greatest",
                    "least",
                    "coalesce",
                    "nullif",
                    "second",
                    "minute",
                    "hour",
                    "day",
                    "week",
                    "month",
                    "year",
                    "extract",
                    "date_trunc",
                    "cast",
                ];
                return Err(self.error(
                    name.span,
                    format!(
                        "there is no function `{}`{}",
                        name.value,
                        suggestion(&word, known.into_iter())
                    ),
                ));
            }
        };
        // These three return one of their arguments, so every argument has to
        // carry the type the call promises. Otherwise a `coalesce` of an
        // integer and a float could return a value of either type, and a
        // grouping of the result would not agree with equality.
        let coerce_arguments = matches!(
            function,
            Function::Greatest | Function::Least | Function::Coalesce
        );
        let arguments = typed
            .into_iter()
            .map(|typed| {
                if coerce_arguments {
                    coerce_result(typed.expr, &typed.ty, &ty)
                } else {
                    typed.expr
                }
            })
            .collect();
        let expr = Expr::Call {
            function,
            arguments,
        };
        self.fold(expr, ty, span)
    }

    fn expect_text(&self, typed: &Typed, span: Span) -> SonicResult<()> {
        if typed.ty.is_textual() || matches!(typed.ty, Type::Null) {
            Ok(())
        } else {
            Err(self.error(
                span,
                format!("expected a string, and this is {}", typed.ty.name()),
            ))
        }
    }

    fn expect_integer(&self, typed: &Typed, span: Span) -> SonicResult<()> {
        match &typed.ty {
            Type::Null => Ok(()),
            Type::Data(data_type) if is_integer_type(data_type) => Ok(()),
            other => Err(self.error(
                span,
                format!("expected a whole number, and this is {}", other.name()),
            )),
        }
    }

    fn expect_number(&self, typed: &Typed, span: Span) -> SonicResult<Type> {
        if typed.ty.is_numeric() || matches!(typed.ty, Type::Null) {
            Ok(typed.ty.clone())
        } else {
            Err(self.error(
                span,
                format!("expected a number, and this is {}", typed.ty.name()),
            ))
        }
    }

    fn expect_instant(&self, typed: &Typed, span: Span) -> SonicResult<()> {
        match &typed.ty {
            Type::Null | Type::Data(DataType::Timestamp | DataType::Date) => Ok(()),
            other => Err(self.error(
                span,
                format!("expected a timestamp, and this is {}", other.name()),
            )),
        }
    }
}

// ---------------------------------------------------------------- helpers

/// Make `expr` produce a value of `target`, when the branches of a computed
/// expression agree on a type that the expression does not already have.
fn coerce_result(expr: Expr, from: &Type, target: &Type) -> Expr {
    let Type::Data(data_type) = target else {
        return expr;
    };
    if from == target {
        return expr;
    }
    Expr::Cast {
        operand: Box::new(expr),
        target: data_type.clone(),
    }
}

/// Add casts to a plan so that every column has the type that both sides of a
/// set operation agreed on.
fn coerce_plan(plan: Plan, targets: &[Type]) -> Plan {
    let columns = plan.columns();
    if columns.len() != targets.len() {
        return plan;
    }

    let mut changed = false;
    let mut expressions = Vec::with_capacity(columns.len());
    let mut out = Vec::with_capacity(columns.len());
    for (position, (column, target)) in columns.iter().zip(targets).enumerate() {
        let expression = if &column.ty != target && matches!(target, Type::Data(_)) {
            changed = true;
            Expr::Cast {
                operand: Box::new(Expr::Column(position)),
                target: target.data_type(),
            }
        } else {
            Expr::Column(position)
        };
        expressions.push(expression);
        out.push(Column {
            name: column.name.clone(),
            qualifier: column.qualifier.clone(),
            encrypted: column.encrypted,
            ty: target.clone(),
        });
    }

    if changed {
        Plan::Project {
            input: Box::new(plan),
            expressions,
            columns: out,
        }
    } else {
        plan
    }
}

/// The scan of every row of `collection`, with every live field.
pub fn scan_of(collection: Arc<CollectionSchema>) -> Plan {
    let fields: Vec<_> = collection.live_fields().cloned().collect();
    let columns = fields
        .iter()
        .map(|field| Column {
            name: field.name.clone(),
            qualifier: Some(collection.name.clone()),
            ty: Type::Data(field.data_type.clone()),
            encrypted: field.encrypted,
        })
        .collect::<Vec<_>>();
    let needed = vec![true; columns.len()];
    Plan::Scan(Box::new(Scan {
        field_ids: fields.iter().map(|field| field.id).collect(),
        columns,
        collection,
        access: Access::Full,
        filter: None,
        security_filter: None,
        masks: Vec::new(),
        needed,
    }))
}

/// Whether an expression reads a column that carries encrypted values.
///
/// The flag is a taint, not a type: a cast or a computed expression over an
/// encrypted field stays tainted, so ordering it cannot accidentally bypass
/// the equality-only rule.
fn uses_encrypted(expression: &Expr, columns: &[Column]) -> bool {
    let mut used = Vec::new();
    expression.columns(&mut used);
    used.into_iter()
        .any(|position| columns.get(position).is_some_and(|column| column.encrypted))
}

/// The position of field `id` among the live fields of `collection`.
pub fn field_position(collection: &CollectionSchema, id: u16) -> usize {
    collection
        .live_fields()
        .position(|field| field.id == id)
        .expect("a live field of the collection")
}

fn scanned_collection(plan: &Plan) -> Option<&Arc<CollectionSchema>> {
    match plan {
        Plan::Scan(scan) => Some(&scan.collection),
        Plan::Filter { input, .. } | Plan::Sort { input, .. } | Plan::Limit { input, .. } => {
            scanned_collection(input)
        }
        _ => None,
    }
}

fn contains_now(expr: &Expr) -> bool {
    let mut found = false;
    expr.visit(&mut |inner| {
        if matches!(
            inner,
            Expr::Call {
                function: Function::Now,
                ..
            }
        ) {
            found = true;
        }
    });
    found
}

fn time_unit(name: &str) -> Option<TimeUnit> {
    Some(match name {
        "second" => TimeUnit::Second,
        "minute" => TimeUnit::Minute,
        "hour" => TimeUnit::Hour,
        "day" => TimeUnit::Day,
        "week" => TimeUnit::Week,
        "month" => TimeUnit::Month,
        "year" => TimeUnit::Year,
        _ => return None,
    })
}

/// The type of a result computed from a number of type `ty`: integers widen
/// to 64 bits, floats to `f64`.
fn widen(ty: &Type) -> Type {
    match ty {
        Type::Data(data_type) if is_integer_type(data_type) => {
            if matches!(
                data_type,
                DataType::U8 | DataType::U16 | DataType::U32 | DataType::U64
            ) {
                Type::Data(DataType::U64)
            } else {
                Type::Data(DataType::I64)
            }
        }
        Type::Data(DataType::F32) => Type::Data(DataType::F64),
        other => other.clone(),
    }
}

/// Whether a range frame may move `order` by `offset`.
fn range_offset_compatible(order: &Type, offset: &Type) -> bool {
    match (order, offset) {
        (Type::Data(DataType::Timestamp), Type::Interval) => true,
        (Type::Data(DataType::Timestamp | DataType::Date), Type::Data(offset)) => {
            is_integer_type(offset)
        }
        (Type::Data(order), Type::Data(offset)) => {
            is_numeric_type(order) && is_numeric_type(offset)
        }
        _ => false,
    }
}

/// The arithmetic and the result type of `op` on numbers of two types.
fn arithmetic_kind(a: &DataType, b: &DataType, op: ArithmeticOp) -> Option<(Arithmetic, Type)> {
    let float = |data_type: &DataType| matches!(data_type, DataType::F32 | DataType::F64);
    let scale = |data_type: &DataType| match data_type {
        DataType::Decimal { scale, .. } => Some(*scale),
        _ if is_integer_type(data_type) => Some(0),
        _ => None,
    };
    if !is_numeric_type(a) || !is_numeric_type(b) {
        return None;
    }
    if float(a) || float(b) {
        return Some((Arithmetic::Float, Type::Data(DataType::F64)));
    }
    if matches!(a, DataType::Decimal { .. }) || matches!(b, DataType::Decimal { .. }) {
        let (sa, sb) = (scale(a)?, scale(b)?);
        let scale = match op {
            ArithmeticOp::Add | ArithmeticOp::Subtract | ArithmeticOp::Remainder => sa.max(sb),
            ArithmeticOp::Multiply => (sa + sb).min(38),
            ArithmeticOp::Divide => sa.max(sb).max(6).min(DIVISION_SCALE.max(sa)),
        };
        return Some((
            Arithmetic::Decimal { scale },
            Type::Data(DataType::Decimal {
                precision: 38,
                scale,
            }),
        ));
    }
    let unsigned = |data_type: &DataType| {
        matches!(
            data_type,
            DataType::U8 | DataType::U16 | DataType::U32 | DataType::U64
        )
    };
    if unsigned(a) && unsigned(b) && op != ArithmeticOp::Subtract {
        Some((Arithmetic::Unsigned, Type::Data(DataType::U64)))
    } else {
        Some((Arithmetic::Signed, Type::Data(DataType::I64)))
    }
}

/// Whether a value of type `source`, computed at run time, may be written to
/// a field of type `target`; the write checks the value itself.
fn assignable_type(source: &DataType, target: &DataType) -> bool {
    (is_numeric_type(source) && is_numeric_type(target))
        || matches!(
            (source, target),
            (
                DataType::String { .. } | DataType::Text,
                DataType::String { .. }
                    | DataType::Text
                    | DataType::Enum { .. }
                    | DataType::Timestamp
                    | DataType::Date
                    | DataType::Bytes
            ) | (DataType::Bool, DataType::Bool)
                | (DataType::Bytes, DataType::Bytes)
                | (
                    DataType::Timestamp | DataType::Date,
                    DataType::Timestamp | DataType::Date
                )
                | (_, DataType::Json)
                | (DataType::Json, DataType::Vector { .. })
                | (DataType::Vector { .. }, DataType::Vector { .. })
                | (DataType::GeoPoint, DataType::GeoPoint)
        )
        || matches!((source, target), (DataType::Enum { variants: a }, DataType::Enum { variants: b }) if a == b)
}

/// The message of an error without the prefix of its kind.
fn plain(error: &sonic_core::SonicError) -> String {
    match error {
        sonic_core::SonicError::Query(sonic_core::error::QueryError::TypeError(message)) => {
            message.clone()
        }
        other => other.to_string(),
    }
}

/// `; did you mean ...?` for the candidate nearest to `name`, if one is near.
fn suggestion<'n>(name: &str, candidates: impl Iterator<Item = &'n str>) -> String {
    let limit = (name.chars().count() / 3).max(1);
    candidates
        .map(|candidate| (edit_distance(name, candidate), candidate))
        .filter(|(distance, _)| *distance <= limit)
        .min()
        .map(|(_, candidate)| format!("; did you mean `{candidate}`?"))
        .unwrap_or_default()
}

fn edit_distance(a: &str, b: &str) -> usize {
    let (a, b): (Vec<char>, Vec<char>) = (
        a.to_lowercase().chars().collect(),
        b.to_lowercase().chars().collect(),
    );
    let mut previous: Vec<usize> = (0..=b.len()).collect();
    for (i, x) in a.iter().enumerate() {
        let mut current = vec![i + 1];
        for (j, y) in b.iter().enumerate() {
            let cost = usize::from(x != y);
            current.push(
                (previous[j] + cost)
                    .min(previous[j + 1] + 1)
                    .min(current[j] + 1),
            );
        }
        previous = current;
    }
    previous[b.len()]
}

/// The default of a field, stored as SonicQL text, as an expression to
/// compute for a row that leaves the field out.
pub fn default_expression(
    text: &str,
    data_type: &DataType,
    catalog: &Catalog,
) -> SonicResult<Expr> {
    let expression = crate::parser::parse_expression(text)?;
    let mut analyzer = Analyzer {
        catalog,
        source: text,
        session: None,
        policy_session: None,
        parameters: Parameters::default(),
        prefer_left: None,
        output_serial: Cell::new(0),
    };
    let typed = analyzer.expression(&expression, &[])?;
    if analyzer.parameters.count() > 0 {
        return Err(semantic_error(
            text,
            expression.span,
            "a default cannot take a parameter",
        ));
    }
    analyzer.assignable(typed, data_type, expression.span)
}

/// Bind the values of a call to the parameters of a statement.
pub fn bind(
    parameters: &Parameters,
    positional: &[Value],
    named: &HashMap<String, Value>,
) -> SonicResult<Vec<Value>> {
    let error = |message: String| -> sonic_core::SonicError {
        sonic_core::error::QueryError::TypeError(message).into()
    };
    if !parameters.named.is_empty() {
        if !positional.is_empty() {
            return Err(error("the statement takes named parameters".to_owned()));
        }
        let mut values = Vec::with_capacity(parameters.named.len());
        for name in &parameters.named {
            values.push(
                named
                    .get(name)
                    .cloned()
                    .ok_or_else(|| error(format!("no value is bound to ${name}")))?,
            );
        }
        if let Some(extra) = named.keys().find(|name| !parameters.named.contains(name)) {
            return Err(error(format!("the statement has no parameter ${extra}")));
        }
        return convert_parameters(parameters, values);
    }
    if !named.is_empty() {
        return Err(error("the statement takes numbered parameters".to_owned()));
    }
    if positional.len() != parameters.positional {
        return Err(error(format!(
            "the statement takes {} parameters, and {} were bound",
            parameters.positional,
            positional.len()
        )));
    }
    convert_parameters(parameters, positional.to_vec())
}

/// Convert the values of the parameters that meet a typed field.
fn convert_parameters(parameters: &Parameters, mut values: Vec<Value>) -> SonicResult<Vec<Value>> {
    for (index, data_type) in parameters.types.iter().enumerate() {
        let (Some(data_type), Some(value)) = (data_type, values.get_mut(index)) else {
            continue;
        };
        let name = match parameters.named.get(index) {
            Some(name) => format!("${name}"),
            None => format!("${}", index + 1),
        };
        *value = coerce(value, data_type).map_err(|error| -> sonic_core::SonicError {
            sonic_core::error::QueryError::TypeError(format!("parameter {name}: {}", plain(&error)))
                .into()
        })?;
    }
    Ok(values)
}
