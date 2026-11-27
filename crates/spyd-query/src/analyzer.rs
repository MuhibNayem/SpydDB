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

use spyd_core::types::datum::{DataType, Value};
use spyd_core::types::range::RangeKind;
use spyd_core::{SpydError, SpydResult};

use crate::ast::{
    self, BinaryOperator, CollectionDefinition, ConsistencyLevel, Expression, ExpressionKind,
    ExternalTableDefinition, IndexDefinition, Literal, Name, Operation, OperationKind,
    ProcedureSecurity as AstProcedureSecurity, Query, SetOperator, Source, Statement,
    StatementKind, TriggerAction, TriggerTiming as AstTriggerTiming, TypeFieldDefinition,
    UnaryOperator,
};
use crate::catalog::{
    Catalog, CollectionSchema, ProcedureParameter, ProcedureSecurity, RuleAction, StoredColumn,
    TriggerEvent, TriggerLevel, TriggerTiming, ViewSchema, resolve_type,
};
use crate::collation::Collation;
use crate::diagnostic::{not_available, semantic_error};
use crate::expr::{
    Arithmetic, ArithmeticOp, CompareOp, DIVISION_SCALE, Expr, Function, LikePattern, Member,
    TimeField, TimeUnit, micros_of_duration, parse_decimal,
};
use crate::plan::{
    Access, AuditRule, Column, Frame, FrameEdge, GroupingSets, MAX_GROUPING_SETS, MaterializedScan,
    Plan, PolicyDecision, Scan, SortKey, WindowFunction, WindowKind,
};
use crate::security::Session;
use crate::token::{Parameter, Span};
use crate::types::{
    Number, Type, coerce, common_numeric_type, comparable, is_integer_type, is_numeric_type,
};
use crate::vector_index::{MAX_K, VectorMetric};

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

/// Bound function metadata passed from semantic analysis to the catalog executor.
#[derive(Debug, Clone)]
pub struct BoundFunctionDef {
    pub name: Name,
    pub parameters: Vec<crate::catalog::ProcedureParameter>,
    pub return_type: Option<DataType>,
    pub return_kind: crate::catalog::FunctionReturnKind,
    pub language: crate::catalog::FunctionLanguage,
    pub source: String,
    pub wasm_bytes: Option<Vec<u8>>,
    pub wasm_export: Option<String>,
}

/// Bound custom aggregate metadata passed from semantic analysis to the catalog executor.
#[derive(Debug, Clone)]
pub struct BoundAggregateDef {
    pub name: Name,
    pub input_type: DataType,
    pub state_type: DataType,
    pub return_type: DataType,
    pub init_source: String,
    pub step_source: String,
    pub combine_source: Option<String>,
    pub final_source: Option<String>,
}

/// A statement, analyzed.
#[derive(Debug, Clone)]
#[allow(clippy::large_enum_variant)]
pub enum Bound {
    Query(Plan),
    Explain {
        analyze: bool,
        statement: Box<Bound>,
    },
    Insert(Insert),
    Update(Update),
    Delete(Delete),
    Merge(Merge),
    CreateSchema {
        name: Name,
        if_not_exists: bool,
    },
    DropSchema {
        name: Name,
        if_exists: bool,
        cascade: bool,
    },
    CreateCollection(CollectionDefinition),
    /// `create external table …`.
    CreateExternalTable(ExternalTableDefinition),
    /// `drop external table …`.
    DropExternalTable {
        name: Name,
        if_exists: bool,
    },
    /// `create change stream …`.
    CreateChangeStream(crate::ast::ChangeStreamDefinition),
    /// `read change stream …`.
    ReadChangeStream {
        name: Name,
        limit: Option<u64>,
    },
    /// `ack change stream …`.
    AckChangeStream {
        name: Name,
        sequence: u64,
    },
    /// `drop change stream …`.
    DropChangeStream {
        name: Name,
        if_exists: bool,
    },
    /// `create data stream …`.
    CreateDataStream(crate::ast::DataStreamDefinition),
    /// `drop data stream …`.
    DropDataStream {
        name: Name,
        if_exists: bool,
    },
    /// `create transform …`.
    CreateTransform(crate::ast::TransformDefinition),
    /// `run transform …`.
    RunTransform {
        name: Name,
    },
    /// `drop transform …`.
    DropTransform {
        name: Name,
        if_exists: bool,
    },
    /// `create archive …`.
    CreateArchive(crate::ast::ArchiveDefinition),
    /// `drop archive …`.
    DropArchive {
        name: Name,
        if_exists: bool,
    },
    /// `create pipeline …`.
    CreatePipeline(crate::ast::PipelineDefinition),
    /// `run pipeline …`.
    RunPipeline {
        name: Name,
    },
    /// `drop pipeline …`.
    DropPipeline {
        name: Name,
        if_exists: bool,
    },
    /// `create stream job …`.
    CreateStreamJob(crate::ast::StreamJobDefinition),
    /// `run stream job …`.
    RunStreamJob {
        name: Name,
    },
    /// `drop stream job …`.
    DropStreamJob {
        name: Name,
        if_exists: bool,
    },
    DropCollection {
        name: Name,
        if_exists: bool,
    },
    TruncateCollection {
        name: Name,
    },
    Maintain,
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
    ReindexIndex {
        name: Name,
        collection: Name,
    },
    ReindexCollection {
        name: Name,
    },
    CreateRole(crate::ast::RoleDefinition),
    DropRole {
        name: Name,
        if_exists: bool,
    },
    DropPolicy {
        name: Name,
        if_exists: bool,
    },
    CreatePolicy(crate::ast::CollectionPolicy),
    CreateRulePolicy(crate::ast::RulePolicy),
    CreateView {
        name: Name,
        source: String,
    },
    DropView {
        name: Name,
        if_exists: bool,
    },
    /// `create materialized view name [incremental on field] as <source>`:
    /// the view keeps the rows that `plan` produces, in the columns that are
    /// frozen with it.
    CreateMaterializedView {
        name: Name,
        /// The source pipeline, as it is written in the statement. A refresh
        /// analyzes it again.
        source: String,
        /// The source pipeline, analyzed once under the catalog of the
        /// statement. Its rows are what the build stores.
        plan: Plan,
        /// The columns of the stored rows: the names, types, and collations
        /// of the source, frozen when the view is created.
        columns: Vec<crate::catalog::StoredColumn>,
        /// The source that a refresh appends from, when the statement said
        /// `incremental on <field>` and its source is one that a row can be
        /// added to.
        incremental: Option<crate::catalog::IncrementalSource>,
        /// The interval of a continuous aggregate, in microseconds.
        refresh_every: Option<i64>,
    },
    /// `refresh materialized view name [full]`: build the rows of the source
    /// again and swap them in, or append the rows that the source added.
    RefreshMaterializedView {
        name: Name,
        /// The source pipeline of the view, analyzed under the catalog of the
        /// statement. The analyzer has already checked that its columns are
        /// the ones that the view froze.
        plan: Plan,
        /// Whether the statement asked for every row to be built again.
        full: bool,
    },
    DropMaterializedView {
        name: Name,
        if_exists: bool,
    },
    CreateFunction {
        function: BoundFunctionDef,
        or_replace: bool,
    },
    DropFunction {
        name: Name,
        parameter_types: Option<Vec<DataType>>,
        if_exists: bool,
    },
    CreateAggregate {
        aggregate: BoundAggregateDef,
        or_replace: bool,
    },
    DropAggregate {
        name: Name,
        if_exists: bool,
    },
    /// `create procedure name(...) [security definer|invoker] as
    /// [let variable = expression; ...]
    /// (<query> | repeat <count> { <query> } |
    ///  for <name> in (<source>) { <query> } |
    ///  while <condition> { set <name> = <expression>; ... <query> })`.
    CreateProcedure {
        name: Name,
        parameters: Vec<crate::catalog::ProcedureParameter>,
        source: String,
        security: ProcedureSecurity,
        or_replace: bool,
        /// The columns that the body produced when the procedure was defined.
        columns: Vec<StoredColumn>,
        /// The analyzed body, for the authorization of the definition.
        plan: Plan,
        /// The analyzed for-loop source, for the authorization of the
        /// definition.
        for_source: Option<Plan>,
        /// The analyzed transaction block, for the authorization of the
        /// definition.
        transaction: Option<ProcedureTransaction>,
        /// Full procedural statement block, when the body uses procedural
        /// control flow, cursors, try/catch, savepoints, or void transactions.
        block: Option<AnalyzedProcedureBlock>,
    },
    /// `call name(...)`: the body, analyzed under the procedure's security
    /// context, and the expressions that bind its parameters by position.
    CallProcedure {
        procedure: crate::catalog::ProcedureSchema,
        arguments: Vec<Expr>,
        plan: Plan,
        /// The parameters that the body references, in its own order.
        parameters: Parameters,
        /// The scalar variables of the body, in declaration order.
        variables: Vec<(String, Expr)>,
        /// The count of a `repeat` body, evaluated once per call.
        repeat: Option<Expr>,
        /// The source of a `for` body, evaluated once per call.
        for_loop: Option<ProcedureForLoop>,
        /// The condition and assignments of a `while` body.
        while_loop: Option<ProcedureWhileLoop>,
        /// An atomic multi-statement transaction body.
        transaction: Option<ProcedureTransaction>,
        /// Full procedural statement block, when the procedure uses block
        /// control flow, cursors, try/catch, savepoints, or void transactions.
        block: Option<AnalyzedProcedureBlock>,
    },
    DropProcedure {
        name: Name,
        if_exists: bool,
    },
    /// `create type name as { field: type, ... }`.
    CreateType {
        name: Name,
        fields: Vec<TypeFieldDefinition>,
    },
    /// `drop type [if exists] name`.
    DropType {
        name: Name,
        if_exists: bool,
    },
    /// `create trigger name [before|after] insert|update|delete on collection
    /// [for each row] as <body>`.
    CreateTrigger {
        name: Name,
        collection: Name,
        source: String,
        event: TriggerEvent,
        timing: TriggerTiming,
        level: TriggerLevel,
        /// The analyzed body, for the authorization of the definition.
        body: Box<TriggerBody>,
    },
    DropTrigger {
        name: Name,
        if_exists: bool,
    },
    CreateSequence {
        name: Name,
    },
    DropSequence {
        name: Name,
        if_exists: bool,
    },
    NextVal {
        name: Name,
    },
    GlobalSearch(BoundGlobalSearch),
    Suggest(BoundSuggest),
    GraphMatch(crate::graph_match::BoundGraphMatch),
}

/// One target collection selected for `search` or `suggest`, paired with its
/// security-enforced scan (RLS filter, masks, policy audit rules).
#[derive(Debug, Clone)]
pub struct AnalyzedSearchCollection {
    pub collection: Arc<CollectionSchema>,
    pub scan: Scan,
}

/// Analyzed cross-collection `search` statement.
#[derive(Debug, Clone)]
pub struct BoundGlobalSearch {
    pub query: Expr,
    pub explicit_targets: Vec<String>,
    pub collections: Vec<AnalyzedSearchCollection>,
    pub boosts: Vec<(String, Expr)>,
    pub min_match: Option<Expr>,
    pub take: Option<Expr>,
    pub skip: Option<Expr>,
}

/// Analyzed cross-collection `suggest` statement.
#[derive(Debug, Clone)]
pub struct BoundSuggest {
    pub prefix: Expr,
    pub explicit_targets: Vec<String>,
    pub collections: Vec<AnalyzedSearchCollection>,
    pub take: Option<Expr>,
}

/// What `system | ...` reports on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SystemReport {
    BufferPool,
    Wal,
    Storage,
    Collection {
        schema: String,
        name: String,
    },
    Collections,
    Collations,
    Partitions,
    Catalog,
    Security,
    Indexes,
    Access,
    All,
    Queries,
    /// The change streams and how far each has read.
    ChangeStreams,
    /// The data streams, their stages, and when each last ran.
    DataStreams,
    /// The transforms, their schedules, and the outcome of their last run.
    Transforms,
    /// The ingestion pipelines, their sinks, and their checkpoints.
    Pipelines,
    /// The stream jobs, their windows, and their watermarks.
    StreamJobs,
}

/// What a write returns: expressions over the row it wrote.
#[derive(Debug, Clone)]
pub struct Returning {
    pub expressions: Vec<Expr>,
    pub columns: Vec<Column>,
    /// Field masks that apply to the written row before the returning
    /// expressions observe it, by column position.
    pub masks: Vec<(usize, Expr)>,
}

/// An insert, or with `upsert` set, an insert that updates the row that
/// already holds the same key.
#[derive(Debug, Clone)]
pub struct Insert {
    pub collection: Arc<CollectionSchema>,
    pub rows: Vec<RowSource>,
    /// For an upsert, the positions of the fields that identify the row.
    pub upsert: Option<Vec<usize>>,
    /// Skip rows whose primary key or unique values already exist.
    pub if_not_exists: bool,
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

/// A merge: the rows of a source, the rows of a collection that they match,
/// and the change of both kinds of row, as one statement.
#[derive(Debug, Clone)]
pub struct Merge {
    pub collection: Arc<CollectionSchema>,
    /// The rows of the collection, read through the row policies of the
    /// session, whose rows the statement matches and updates.
    pub target: Plan,
    /// The rows that the target is matched against.
    pub source: Plan,
    /// The condition over a target row followed by a source row.
    pub condition: Expr,
    /// The equalities of the condition that pair a value of the target with
    /// one of the source, by which a target row finds its source rows, with
    /// the collation that each equality compares under.
    pub equal: Vec<(Expr, Expr, Collation)>,
    /// The new values of the matched rows, by position, computed from the
    /// target row followed by the row of the source that it matches.
    pub assignments: Vec<(usize, Expr)>,
    /// The values of the rows that match nothing, by position, computed from
    /// the row of the source: `None` where the row leaves the field to its
    /// default.
    pub insert: Option<Vec<Option<Expr>>>,
    pub returning: Option<Returning>,
    pub span: Span,
}

/// Analyze `statement`, written in `source`, against `catalog`.
pub fn analyze(
    statement: &Statement,
    catalog: &Catalog,
    source: &str,
) -> SpydResult<(Bound, Parameters)> {
    analyze_with(statement, catalog, source, None, None)
}

/// Analyze a statement for a session, applying its row policies to every
/// collection that it reads.
pub fn analyze_as(
    statement: &Statement,
    catalog: &Catalog,
    source: &str,
    session: &Session,
    tenant: Option<u64>,
) -> SpydResult<(Bound, Parameters)> {
    analyze_with(statement, catalog, source, Some(session), tenant)
}

fn analyze_with(
    statement: &Statement,
    catalog: &Catalog,
    source: &str,
    session: Option<&Session>,
    tenant: Option<u64>,
) -> SpydResult<(Bound, Parameters)> {
    let mut analyzer = Analyzer::new(
        catalog,
        source,
        session,
        None,
        tenant,
        None,
        TriggerScope::None,
    );
    let bound = analyzer.statement(statement)?;
    Ok((bound, analyzer.parameters))
}

/// A `for` loop over a one-column pipeline.
#[derive(Debug, Clone)]
pub struct ProcedureForLoop {
    pub variable: String,
    pub source: Plan,
}

/// A `set` inside a procedure's `while` body.
#[derive(Debug, Clone)]
pub struct ProcedureAssignment {
    pub variable: String,
    /// The variable's position in the body's positional parameter list.
    pub position: usize,
    pub data_type: DataType,
    pub expression: Expr,
}

/// A `while` loop with mutable procedure variables.
#[derive(Debug, Clone)]
pub struct ProcedureWhileLoop {
    pub condition: Expr,
    pub assignments: Vec<ProcedureAssignment>,
}

/// One statement of a procedure transaction block.
#[derive(Debug, Clone)]
pub enum ProcedureTransactionStatement {
    /// A read whose rows are discarded unless it is the last statement.
    Query(Box<Plan>),
    /// A data write; its affected count and returning rows are discarded
    /// unless it is the last statement.
    Write(Box<Bound>),
}

/// An atomic block of procedure statements.
#[derive(Debug, Clone)]
pub struct ProcedureTransaction {
    pub statements: Vec<ProcedureTransactionStatement>,
}

impl ProcedureTransaction {
    /// Whether the block changes any rows.
    pub fn has_writes(&self) -> bool {
        self.statements
            .iter()
            .any(|statement| matches!(statement, ProcedureTransactionStatement::Write(_)))
    }
}

/// An analyzed expression paired with its own variable/parameter table.
#[derive(Debug, Clone)]
pub struct AnalyzedExpr {
    pub expr: Expr,
    pub ty: DataType,
    pub parameters: Parameters,
}

/// Argument binding for a nested procedure `CALL`, recording `$var` write-back
/// targets for `OUT` and `INOUT` parameters.
#[derive(Debug, Clone)]
pub struct CallArgBinding {
    pub value: AnalyzedExpr,
    pub out_target: Option<String>,
}

/// One analyzed statement in a procedural block.
#[derive(Debug, Clone)]
pub enum AnalyzedProcStmt {
    Let {
        name: String,
        data_type: DataType,
        expression: AnalyzedExpr,
    },
    Set {
        variable: String,
        data_type: DataType,
        expression: AnalyzedExpr,
    },
    Query {
        bound: Box<Bound>,
        parameters: Parameters,
    },
    SelectInto {
        variables: Vec<(String, DataType)>,
        plan: Plan,
        parameters: Parameters,
        strict: bool,
    },
    Return {
        expression: Option<AnalyzedExpr>,
    },
    ReturnNext {
        expressions: Vec<AnalyzedExpr>,
    },
    ReturnQuery {
        plan: Plan,
        parameters: Parameters,
    },
    If {
        branches: Vec<(AnalyzedExpr, Vec<AnalyzedProcStmt>)>,
        otherwise: Option<Vec<AnalyzedProcStmt>>,
    },
    Case {
        subject: Option<(AnalyzedExpr, Collation)>,
        branches: Vec<(AnalyzedExpr, Vec<AnalyzedProcStmt>)>,
        otherwise: Option<Vec<AnalyzedProcStmt>>,
    },
    While {
        condition: AnalyzedExpr,
        body: Vec<AnalyzedProcStmt>,
    },
    Repeat {
        count: AnalyzedExpr,
        body: Vec<AnalyzedProcStmt>,
    },
    ForQuery {
        variable: String,
        data_type: DataType,
        source: Plan,
        parameters: Parameters,
        body: Vec<AnalyzedProcStmt>,
    },
    DeclareCursor {
        name: String,
        query: Plan,
        parameters: Parameters,
    },
    ForCursor {
        variable: String,
        cursor: String,
        columns: Vec<StoredColumn>,
        body: Vec<AnalyzedProcStmt>,
    },
    FetchCursor {
        cursor: String,
        variable: String,
        data_type: DataType,
        columns: Vec<StoredColumn>,
    },
    CloseCursor {
        cursor: String,
    },
    TryCatch {
        try_body: Vec<AnalyzedProcStmt>,
        error_variable: Option<String>,
        catch_body: Vec<AnalyzedProcStmt>,
    },
    Savepoint(String),
    RollbackToSavepoint(String),
    ReleaseSavepoint(String),
    Call {
        procedure: crate::catalog::ProcedureSchema,
        arguments: Vec<CallArgBinding>,
    },
    Raise {
        message: AnalyzedExpr,
    },
    Break,
    Continue,
    Transaction {
        statements: Vec<AnalyzedProcStmt>,
    },
}

/// Analyzed procedural statement block and variable layout.
#[derive(Debug, Clone)]
pub struct AnalyzedProcedureBlock {
    pub scope_names: Vec<String>,
    pub statements: Vec<AnalyzedProcStmt>,
    pub has_writes: bool,
}

impl AnalyzedProcedureBlock {
    pub fn has_writes(&self) -> bool {
        self.has_writes
    }
}

/// The analyzed body of a procedure.
pub(crate) struct ProcedureBodyAnalysis {
    pub plan: Plan,
    pub parameters: Parameters,
    pub variables: Vec<(String, Expr)>,
    /// The count of a `repeat` body, evaluated once per call.
    pub repeat: Option<Expr>,
    /// The source of a `for` body, evaluated once per call.
    pub for_loop: Option<ProcedureForLoop>,
    /// The condition and assignments of a `while` body.
    pub while_loop: Option<ProcedureWhileLoop>,
    /// An atomic multi-statement transaction body.
    pub transaction: Option<ProcedureTransaction>,
    /// Full procedural block (control flow, cursors, try/catch, savepoints, void transactions).
    pub block: Option<AnalyzedProcedureBlock>,
}

fn empty_void_plan() -> Plan {
    Plan::Values {
        columns: Vec::new(),
        rows: Vec::new(),
    }
}

fn out_param_plan(parameters: &[ProcedureParameter]) -> Plan {
    let columns = parameters
        .iter()
        .filter(|p| {
            matches!(
                p.mode,
                crate::catalog::ParameterMode::Out | crate::catalog::ParameterMode::InOut
            )
        })
        .map(|p| Column {
            name: p.name.clone(),
            qualifier: None,
            ty: Type::Data(p.data_type.clone()),
            encrypted: false,
            collation: Collation::Binary,
        })
        .collect();
    Plan::Values {
        columns,
        rows: Vec::new(),
    }
}

/// Analyze the body of a procedure under `session`, with its parameters in
/// scope.
pub(crate) fn analyze_procedure_body(
    catalog: &Catalog,
    source_text: &str,
    session: Option<&Session>,
    tenant: Option<u64>,
    parameters: &[ProcedureParameter],
) -> SpydResult<ProcedureBodyAnalysis> {
    let body = crate::parser::parse_procedure_body(source_text)?;
    let mut combined = parameters.to_vec();
    let mut variable_positions: HashMap<String, (usize, DataType)> = HashMap::new();
    for variable in &body.variables {
        if combined
            .iter()
            .any(|known| known.name == variable.name.value)
        {
            return Err(semantic_error(
                source_text,
                variable.name.span,
                format!(
                    "the procedure variable `{}` is already a parameter or a variable",
                    variable.name.value
                ),
            ));
        }
        let data_type =
            procedure_variable_type(catalog, source_text, session, tenant, &combined, variable)?;
        let position = combined.len();
        variable_positions.insert(variable.name.value.clone(), (position, data_type.clone()));
        combined.push(ProcedureParameter {
            mode: crate::catalog::ParameterMode::In,
            name: variable.name.value.clone(),
            data_type,
        });
    }
    match &body.kind {
        crate::ast::ProcedureBodyKind::Query(_) => {}
        crate::ast::ProcedureBodyKind::Repeat { count, .. } => {
            procedure_count_type(catalog, source_text, session, tenant, &combined, count)?;
            if combined.iter().any(|known| known.name == "iteration") {
                return Err(semantic_error(
                    source_text,
                    body.kind.span(),
                    "the loop variable `$iteration` is already a parameter or a variable",
                ));
            }
            combined.push(ProcedureParameter {
                mode: crate::catalog::ParameterMode::In,
                name: "iteration".to_owned(),
                data_type: DataType::U64,
            });
        }
        crate::ast::ProcedureBodyKind::For {
            variable, source, ..
        } => {
            let data_type = procedure_for_source_type(
                catalog,
                source_text,
                session,
                tenant,
                &combined,
                source,
            )?;
            if combined.iter().any(|known| known.name == variable.value) {
                return Err(semantic_error(
                    source_text,
                    variable.span,
                    format!(
                        "the loop variable `${}` is already a parameter or a variable",
                        variable.value
                    ),
                ));
            }
            combined.push(ProcedureParameter {
                mode: crate::catalog::ParameterMode::In,
                name: variable.value.clone(),
                data_type,
            });
        }
        crate::ast::ProcedureBodyKind::While { .. }
        | crate::ast::ProcedureBodyKind::Transaction { .. }
        | crate::ast::ProcedureBodyKind::Block { .. } => {}
    }
    let mut analyzer = Analyzer::new(
        catalog,
        source_text,
        session,
        None,
        tenant,
        Some(&combined),
        TriggerScope::None,
    );
    let mut variables = Vec::with_capacity(body.variables.len());
    for variable in &body.variables {
        let typed = analyzer.expression(&variable.expression, &[])?;
        variables.push((variable.name.value.clone(), typed.expr));
    }
    let (plan, repeat, for_loop, while_loop, transaction, block) = match &body.kind {
        crate::ast::ProcedureBodyKind::Query(query) => (
            procedure_query_plan(&mut analyzer, query, source_text, "body of a procedure")?,
            None,
            None,
            None,
            None,
            None,
        ),
        crate::ast::ProcedureBodyKind::Repeat { count, query, .. } => {
            let count = analyzer.expression(count, &[])?.expr;
            let plan =
                procedure_query_plan(&mut analyzer, query, source_text, "body of a procedure")?;
            (plan, Some(count), None, None, None, None)
        }
        crate::ast::ProcedureBodyKind::For {
            variable,
            source,
            body: loop_body,
            ..
        } => {
            let source_plan =
                procedure_query_plan(&mut analyzer, source, source_text, "source of a for loop")?;
            let plan =
                procedure_query_plan(&mut analyzer, loop_body, source_text, "body of a procedure")?;
            (
                plan,
                None,
                Some(ProcedureForLoop {
                    variable: variable.value.clone(),
                    source: source_plan,
                }),
                None,
                None,
                None,
            )
        }
        crate::ast::ProcedureBodyKind::While {
            condition,
            assignments,
            query,
            ..
        } => {
            let typed = analyzer.expression(condition, &[])?;
            if contains_subquery(&typed.expr) {
                return Err(semantic_error(
                    source_text,
                    condition.span,
                    "the condition of a while cannot use a subquery",
                ));
            }
            analyzer.expect_bool(&typed, condition.span)?;
            let condition = typed.expr;
            let mut analyzed = Vec::with_capacity(assignments.len());
            for assignment in assignments {
                let name = &assignment.variable.value;
                let Some((position, data_type)) = variable_positions.get(name) else {
                    if combined.iter().any(|parameter| parameter.name == *name) {
                        return Err(semantic_error(
                            source_text,
                            assignment.variable.span,
                            format!(
                                "`{name}` is a parameter; a `set` target must be a procedure \
                                 variable"
                            ),
                        ));
                    }
                    return Err(semantic_error(
                        source_text,
                        assignment.variable.span,
                        format!("the procedure has no variable `{name}`"),
                    ));
                };
                let position = *position;
                let data_type = data_type.clone();
                let typed = analyzer.expression(&assignment.expression, &[])?;
                if contains_subquery(&typed.expr) {
                    return Err(semantic_error(
                        source_text,
                        assignment.expression.span,
                        "an assignment in a while cannot use a subquery",
                    ));
                }
                let expression =
                    analyzer.assignable(typed, &data_type, assignment.expression.span)?;
                analyzed.push(ProcedureAssignment {
                    variable: name.clone(),
                    position,
                    data_type,
                    expression,
                });
            }
            let plan =
                procedure_query_plan(&mut analyzer, query, source_text, "body of a procedure")?;
            (
                plan,
                None,
                None,
                Some(ProcedureWhileLoop {
                    condition,
                    assignments: analyzed,
                }),
                None,
                None,
            )
        }
        crate::ast::ProcedureBodyKind::Transaction { statements, .. } => {
            let simple_queries: Option<Vec<&Query>> = statements
                .iter()
                .map(|stmt| match stmt {
                    crate::ast::ProcedureStatement::Query(query) => Some(query),
                    _ => None,
                })
                .collect();
            if let Some(queries) = simple_queries {
                let mut analyzed = Vec::with_capacity(queries.len());
                let mut final_plan = None;
                for (index, query) in queries.iter().enumerate() {
                    let last = index + 1 == queries.len();
                    let bound = analyzer.query_statement(query)?;
                    match bound {
                        Bound::Query(plan) => {
                            if last {
                                final_plan = Some(plan.clone());
                            }
                            analyzed.push(ProcedureTransactionStatement::Query(Box::new(plan)));
                        }
                        Bound::Insert(_)
                        | Bound::Update(_)
                        | Bound::Delete(_)
                        | Bound::Merge(_) => {
                            analyzed.push(ProcedureTransactionStatement::Write(Box::new(bound)));
                        }
                        _ => {
                            return Err(semantic_error(
                                source_text,
                                query.span,
                                "a statement of a procedure transaction must read or write rows",
                            ));
                        }
                    }
                }
                if let Some(plan) = final_plan {
                    (
                        plan,
                        None,
                        None,
                        None,
                        Some(ProcedureTransaction {
                            statements: analyzed,
                        }),
                        None,
                    )
                } else {
                    // Write-only / void transaction block: route via procedural block executor.
                    let mut scope = combined.clone();
                    let mut cursors = HashMap::new();
                    let mut rep_plan = None;
                    let mut has_writes = false;
                    let analyzed_stmts = analyze_proc_stmts(
                        catalog,
                        source_text,
                        session,
                        tenant,
                        statements,
                        &mut scope,
                        &mut cursors,
                        &mut rep_plan,
                        &mut has_writes,
                    )?;
                    let plan = rep_plan.unwrap_or_else(|| out_param_plan(parameters));
                    (
                        plan,
                        None,
                        None,
                        None,
                        None,
                        Some(AnalyzedProcedureBlock {
                            scope_names: combined.iter().map(|p| p.name.clone()).collect(),
                            statements: vec![AnalyzedProcStmt::Transaction {
                                statements: analyzed_stmts,
                            }],
                            has_writes,
                        }),
                    )
                }
            } else {
                let mut scope = combined.clone();
                let mut cursors = HashMap::new();
                let mut rep_plan = None;
                let mut has_writes = false;
                let analyzed_stmts = analyze_proc_stmts(
                    catalog,
                    source_text,
                    session,
                    tenant,
                    statements,
                    &mut scope,
                    &mut cursors,
                    &mut rep_plan,
                    &mut has_writes,
                )?;
                let plan = rep_plan.unwrap_or_else(|| out_param_plan(parameters));
                (
                    plan,
                    None,
                    None,
                    None,
                    None,
                    Some(AnalyzedProcedureBlock {
                        scope_names: combined.iter().map(|p| p.name.clone()).collect(),
                        statements: vec![AnalyzedProcStmt::Transaction {
                            statements: analyzed_stmts,
                        }],
                        has_writes,
                    }),
                )
            }
        }
        crate::ast::ProcedureBodyKind::Block { statements, .. } => {
            let mut scope = combined.clone();
            let mut cursors = HashMap::new();
            let mut rep_plan = None;
            let mut has_writes = false;
            let analyzed_stmts = analyze_proc_stmts(
                catalog,
                source_text,
                session,
                tenant,
                statements,
                &mut scope,
                &mut cursors,
                &mut rep_plan,
                &mut has_writes,
            )?;
            let plan = rep_plan.unwrap_or_else(|| {
                let out_p = out_param_plan(parameters);
                if matches!(&out_p, Plan::Values { columns, .. } if columns.is_empty()) {
                    empty_void_plan()
                } else {
                    out_p
                }
            });
            (
                plan,
                None,
                None,
                None,
                None,
                Some(AnalyzedProcedureBlock {
                    scope_names: combined.iter().map(|p| p.name.clone()).collect(),
                    statements: analyzed_stmts,
                    has_writes,
                }),
            )
        }
    };
    Ok(ProcedureBodyAnalysis {
        plan,
        parameters: analyzer.parameters,
        variables,
        repeat,
        for_loop,
        while_loop,
        transaction,
        block,
    })
}

fn upsert_scope_var(
    scope: &mut Vec<ProcedureParameter>,
    name: &str,
    data_type: DataType,
    mode: crate::catalog::ParameterMode,
) {
    if let Some(existing) = scope.iter_mut().find(|p| p.name == name) {
        existing.data_type = data_type;
    } else {
        scope.push(ProcedureParameter {
            mode,
            name: name.to_owned(),
            data_type,
        });
    }
}

#[allow(clippy::too_many_arguments)]
fn analyze_proc_expr(
    catalog: &Catalog,
    source_text: &str,
    session: Option<&Session>,
    tenant: Option<u64>,
    scope: &[ProcedureParameter],
    cursors: &HashMap<String, Vec<StoredColumn>>,
    expression: &Expression,
) -> SpydResult<AnalyzedExpr> {
    let mut analyzer = Analyzer::new(
        catalog,
        source_text,
        session,
        None,
        tenant,
        Some(scope),
        TriggerScope::None,
    )
    .with_record_columns(cursors);
    let typed = analyzer.expression(expression, &[])?;
    let ty = match typed.ty {
        Type::Data(dt) => dt,
        Type::Null => DataType::Text,
        Type::Interval => DataType::I64,
    };
    Ok(AnalyzedExpr {
        expr: typed.expr,
        ty,
        parameters: analyzer.parameters,
    })
}

#[allow(clippy::too_many_arguments)]
fn analyze_proc_stmts(
    catalog: &Catalog,
    source_text: &str,
    session: Option<&Session>,
    tenant: Option<u64>,
    statements: &[crate::ast::ProcedureStatement],
    scope: &mut Vec<ProcedureParameter>,
    cursors: &mut HashMap<String, Vec<StoredColumn>>,
    rep_plan: &mut Option<Plan>,
    has_writes: &mut bool,
) -> SpydResult<Vec<AnalyzedProcStmt>> {
    use crate::ast::ProcedureStatement as PS;
    let mut out = Vec::with_capacity(statements.len());
    for stmt in statements {
        match stmt {
            PS::Let {
                name,
                data_type,
                expression,
                ..
            } => {
                let mut analyzer = Analyzer::new(
                    catalog,
                    source_text,
                    session,
                    None,
                    tenant,
                    Some(scope),
                    TriggerScope::None,
                )
                .with_record_columns(cursors);
                let typed = analyzer.expression(expression, &[])?;
                if contains_subquery(&typed.expr) {
                    return Err(semantic_error(
                        source_text,
                        expression.span,
                        "a procedure variable cannot use a subquery",
                    ));
                }
                let dt = if let Some(type_name) = data_type {
                    resolve_type(catalog, type_name, source_text)?
                } else {
                    match typed.ty {
                        Type::Data(ref dt) => dt.clone(),
                        Type::Null => {
                            return Err(semantic_error(
                                source_text,
                                expression.span,
                                format!(
                                    "the procedure variable `{}` has no type; declare its type \
                                     explicitly or initialize with a typed value",
                                    name.value
                                ),
                            ));
                        }
                        Type::Interval => DataType::I64,
                    }
                };
                let expr = analyzer.assignable(typed, &dt, expression.span)?;
                let parameters = analyzer.parameters;
                upsert_scope_var(
                    scope,
                    &name.value,
                    dt.clone(),
                    crate::catalog::ParameterMode::In,
                );
                out.push(AnalyzedProcStmt::Let {
                    name: name.value.clone(),
                    data_type: dt.clone(),
                    expression: AnalyzedExpr {
                        expr,
                        ty: dt,
                        parameters,
                    },
                });
            }
            PS::Set {
                variable,
                expression,
                ..
            } => {
                let Some(target) = scope.iter().find(|p| p.name == variable.value).cloned() else {
                    return Err(semantic_error(
                        source_text,
                        variable.span,
                        format!("the procedure has no variable `{}`", variable.value),
                    ));
                };
                let mut analyzer = Analyzer::new(
                    catalog,
                    source_text,
                    session,
                    None,
                    tenant,
                    Some(scope),
                    TriggerScope::None,
                )
                .with_record_columns(cursors);
                let typed = analyzer.expression(expression, &[])?;
                if contains_subquery(&typed.expr) {
                    return Err(semantic_error(
                        source_text,
                        expression.span,
                        "a variable assignment cannot use a subquery",
                    ));
                }
                let expr = analyzer.assignable(typed, &target.data_type, expression.span)?;
                out.push(AnalyzedProcStmt::Set {
                    variable: target.name,
                    data_type: target.data_type.clone(),
                    expression: AnalyzedExpr {
                        expr,
                        ty: target.data_type,
                        parameters: analyzer.parameters,
                    },
                });
            }
            PS::Query(query) => {
                let mut analyzer = Analyzer::new(
                    catalog,
                    source_text,
                    session,
                    None,
                    tenant,
                    Some(scope),
                    TriggerScope::None,
                )
                .with_record_columns(cursors);
                let bound = analyzer.query_statement(query)?;
                match &bound {
                    Bound::Query(plan) => {
                        *rep_plan = Some(plan.clone());
                    }
                    Bound::Insert(_) | Bound::Update(_) | Bound::Delete(_) | Bound::Merge(_) => {
                        *has_writes = true;
                    }
                    _ => {
                        return Err(semantic_error(
                            source_text,
                            query.span,
                            "a procedural statement must read or write rows",
                        ));
                    }
                }
                out.push(AnalyzedProcStmt::Query {
                    bound: Box::new(bound),
                    parameters: analyzer.parameters,
                });
            }
            PS::SelectInto {
                variables,
                query,
                strict,
                ..
            } => {
                let mut analyzer = Analyzer::new(
                    catalog,
                    source_text,
                    session,
                    None,
                    tenant,
                    Some(scope),
                    TriggerScope::None,
                )
                .with_record_columns(cursors);
                let plan =
                    procedure_query_plan(&mut analyzer, query, source_text, "select_into query")?;
                let cols = plan.columns();
                if cols.len() != variables.len() {
                    return Err(semantic_error(
                        source_text,
                        query.span,
                        format!(
                            "SELECT INTO lists {} target variable(s) but query returns {} column(s)",
                            variables.len(),
                            cols.len()
                        ),
                    ));
                }
                let mut resolved_vars = Vec::with_capacity(variables.len());
                for (var, col) in variables.iter().zip(cols) {
                    let Some(target) = scope.iter().find(|p| p.name == var.value) else {
                        return Err(semantic_error(
                            source_text,
                            var.span,
                            format!("undeclared variable `{}` in SELECT INTO", var.value),
                        ));
                    };
                    let _ = col;
                    resolved_vars.push((target.name.clone(), target.data_type.clone()));
                }
                out.push(AnalyzedProcStmt::SelectInto {
                    variables: resolved_vars,
                    plan,
                    parameters: analyzer.parameters,
                    strict: *strict,
                });
            }
            PS::Return { expression, .. } => {
                let analyzed = match expression {
                    Some(expr) => Some(analyze_proc_expr(
                        catalog,
                        source_text,
                        session,
                        tenant,
                        scope,
                        cursors,
                        expr,
                    )?),
                    None => None,
                };
                out.push(AnalyzedProcStmt::Return {
                    expression: analyzed,
                });
            }
            PS::ReturnNext { expressions, .. } => {
                let mut items = Vec::with_capacity(expressions.len());
                for expr in expressions {
                    items.push(analyze_proc_expr(
                        catalog,
                        source_text,
                        session,
                        tenant,
                        scope,
                        cursors,
                        expr,
                    )?);
                }
                out.push(AnalyzedProcStmt::ReturnNext { expressions: items });
            }
            PS::ReturnQuery { query, .. } => {
                let mut analyzer = Analyzer::new(
                    catalog,
                    source_text,
                    session,
                    None,
                    tenant,
                    Some(scope),
                    TriggerScope::None,
                )
                .with_record_columns(cursors);
                let plan = procedure_query_plan(&mut analyzer, query, source_text, "return query")?;
                *rep_plan = Some(plan.clone());
                out.push(AnalyzedProcStmt::ReturnQuery {
                    plan,
                    parameters: analyzer.parameters,
                });
            }
            PS::If {
                branches,
                otherwise,
                ..
            } => {
                let mut analyzed_branches = Vec::with_capacity(branches.len());
                for (cond, body) in branches {
                    let mut cond_analyzer = Analyzer::new(
                        catalog,
                        source_text,
                        session,
                        None,
                        tenant,
                        Some(scope),
                        TriggerScope::None,
                    )
                    .with_record_columns(cursors);
                    let typed = cond_analyzer.expression(cond, &[])?;
                    cond_analyzer.expect_bool(&typed, cond.span)?;
                    let c_expr = AnalyzedExpr {
                        expr: typed.expr,
                        ty: DataType::Bool,
                        parameters: cond_analyzer.parameters,
                    };
                    let mut branch_scope = scope.clone();
                    let a_body = analyze_proc_stmts(
                        catalog,
                        source_text,
                        session,
                        tenant,
                        body,
                        &mut branch_scope,
                        cursors,
                        rep_plan,
                        has_writes,
                    )?;
                    analyzed_branches.push((c_expr, a_body));
                }
                let a_else = match otherwise {
                    Some(body) => {
                        let mut else_scope = scope.clone();
                        Some(analyze_proc_stmts(
                            catalog,
                            source_text,
                            session,
                            tenant,
                            body,
                            &mut else_scope,
                            cursors,
                            rep_plan,
                            has_writes,
                        )?)
                    }
                    None => None,
                };
                out.push(AnalyzedProcStmt::If {
                    branches: analyzed_branches,
                    otherwise: a_else,
                });
            }
            PS::Case {
                subject,
                branches,
                otherwise,
                ..
            } => {
                let analyzed_subject = match subject {
                    Some(expr) => {
                        let mut sa = Analyzer::new(
                            catalog,
                            source_text,
                            session,
                            None,
                            tenant,
                            Some(scope),
                            TriggerScope::None,
                        )
                        .with_record_columns(cursors);
                        let typed = sa.expression(expr, &[])?;
                        let collation = typed.expr.collation();
                        let ty = match typed.ty {
                            Type::Data(dt) => dt,
                            Type::Null => DataType::Text,
                            Type::Interval => DataType::I64,
                        };
                        Some((
                            AnalyzedExpr {
                                expr: typed.expr,
                                ty,
                                parameters: sa.parameters,
                            },
                            collation,
                        ))
                    }
                    None => None,
                };
                let mut analyzed_branches = Vec::with_capacity(branches.len());
                for (cond, body) in branches {
                    let mut ca = Analyzer::new(
                        catalog,
                        source_text,
                        session,
                        None,
                        tenant,
                        Some(scope),
                        TriggerScope::None,
                    );
                    let typed = ca.expression(cond, &[])?;
                    if analyzed_subject.is_none() {
                        ca.expect_bool(&typed, cond.span)?;
                    }
                    let ty = match typed.ty {
                        Type::Data(dt) => dt,
                        Type::Null => DataType::Text,
                        Type::Interval => DataType::I64,
                    };
                    let c_expr = AnalyzedExpr {
                        expr: typed.expr,
                        ty,
                        parameters: ca.parameters,
                    };
                    let mut branch_scope = scope.clone();
                    let a_body = analyze_proc_stmts(
                        catalog,
                        source_text,
                        session,
                        tenant,
                        body,
                        &mut branch_scope,
                        cursors,
                        rep_plan,
                        has_writes,
                    )?;
                    analyzed_branches.push((c_expr, a_body));
                }
                let a_else = match otherwise {
                    Some(body) => {
                        let mut else_scope = scope.clone();
                        Some(analyze_proc_stmts(
                            catalog,
                            source_text,
                            session,
                            tenant,
                            body,
                            &mut else_scope,
                            cursors,
                            rep_plan,
                            has_writes,
                        )?)
                    }
                    None => None,
                };
                out.push(AnalyzedProcStmt::Case {
                    subject: analyzed_subject,
                    branches: analyzed_branches,
                    otherwise: a_else,
                });
            }
            PS::While {
                condition, body, ..
            } => {
                let mut ca = Analyzer::new(
                    catalog,
                    source_text,
                    session,
                    None,
                    tenant,
                    Some(scope),
                    TriggerScope::None,
                )
                .with_record_columns(cursors);
                let typed = ca.expression(condition, &[])?;
                ca.expect_bool(&typed, condition.span)?;
                let c_expr = AnalyzedExpr {
                    expr: typed.expr,
                    ty: DataType::Bool,
                    parameters: ca.parameters,
                };
                let mut loop_scope = scope.clone();
                let a_body = analyze_proc_stmts(
                    catalog,
                    source_text,
                    session,
                    tenant,
                    body,
                    &mut loop_scope,
                    cursors,
                    rep_plan,
                    has_writes,
                )?;
                out.push(AnalyzedProcStmt::While {
                    condition: c_expr,
                    body: a_body,
                });
            }
            PS::Repeat { count, body, .. } => {
                procedure_count_type(catalog, source_text, session, tenant, scope, count)?;
                let count_expr = analyze_proc_expr(
                    catalog,
                    source_text,
                    session,
                    tenant,
                    scope,
                    cursors,
                    count,
                )?;
                let mut loop_scope = scope.clone();
                upsert_scope_var(
                    &mut loop_scope,
                    "iteration",
                    DataType::U64,
                    crate::catalog::ParameterMode::In,
                );
                let a_body = analyze_proc_stmts(
                    catalog,
                    source_text,
                    session,
                    tenant,
                    body,
                    &mut loop_scope,
                    cursors,
                    rep_plan,
                    has_writes,
                )?;
                out.push(AnalyzedProcStmt::Repeat {
                    count: count_expr,
                    body: a_body,
                });
            }
            PS::ForQuery {
                variable,
                source,
                body,
                ..
            } => {
                let mut sa = Analyzer::new(
                    catalog,
                    source_text,
                    session,
                    None,
                    tenant,
                    Some(scope),
                    TriggerScope::None,
                )
                .with_record_columns(cursors);
                let source_plan =
                    procedure_query_plan(&mut sa, source, source_text, "for loop source")?;
                let sa_params = sa.parameters;
                let cols = source_plan.columns();
                let stored_cols: Vec<StoredColumn> = cols
                    .iter()
                    .map(|c| StoredColumn {
                        name: c.name.clone(),
                        data_type: c.ty.data_type(),
                        collation: c.collation,
                    })
                    .collect();
                let var_dt = if cols.len() == 1 {
                    cols[0].ty.data_type()
                } else {
                    DataType::Json
                };
                let mut loop_scope = scope.clone();
                upsert_scope_var(
                    &mut loop_scope,
                    &variable.value,
                    var_dt.clone(),
                    crate::catalog::ParameterMode::In,
                );
                let var_key = format!("\0var:{}", variable.value);
                let prev_rec = if stored_cols.len() > 1 {
                    cursors.insert(var_key.clone(), stored_cols)
                } else {
                    cursors.remove(&var_key)
                };
                let a_body = analyze_proc_stmts(
                    catalog,
                    source_text,
                    session,
                    tenant,
                    body,
                    &mut loop_scope,
                    cursors,
                    rep_plan,
                    has_writes,
                );
                if let Some(prev) = prev_rec {
                    cursors.insert(var_key, prev);
                } else {
                    cursors.remove(&var_key);
                }
                let a_body = a_body?;
                out.push(AnalyzedProcStmt::ForQuery {
                    variable: variable.value.clone(),
                    data_type: var_dt,
                    source: source_plan,
                    parameters: sa_params,
                    body: a_body,
                });
            }
            PS::DeclareCursor { name, query, .. } => {
                let mut qa = Analyzer::new(
                    catalog,
                    source_text,
                    session,
                    None,
                    tenant,
                    Some(scope),
                    TriggerScope::None,
                )
                .with_record_columns(cursors);
                let plan = procedure_query_plan(&mut qa, query, source_text, "cursor query")?;
                let qa_params = qa.parameters;
                let cols: Vec<StoredColumn> = plan
                    .columns()
                    .iter()
                    .map(|c| StoredColumn {
                        name: c.name.clone(),
                        data_type: c.ty.data_type(),
                        collation: c.collation,
                    })
                    .collect();
                cursors.insert(name.value.clone(), cols);
                out.push(AnalyzedProcStmt::DeclareCursor {
                    name: name.value.clone(),
                    query: plan,
                    parameters: qa_params,
                });
            }
            PS::ForCursor {
                variable,
                cursor,
                body,
                ..
            } => {
                let Some(cols) = cursors.get(&cursor.value).cloned() else {
                    return Err(semantic_error(
                        source_text,
                        cursor.span,
                        format!("there is no declared cursor `{}`", cursor.value),
                    ));
                };
                let var_dt = if cols.len() == 1 {
                    cols[0].data_type.clone()
                } else {
                    DataType::Json
                };
                let mut loop_scope = scope.clone();
                upsert_scope_var(
                    &mut loop_scope,
                    &variable.value,
                    var_dt,
                    crate::catalog::ParameterMode::In,
                );
                let var_key = format!("\0var:{}", variable.value);
                let prev_rec = if cols.len() > 1 {
                    cursors.insert(var_key.clone(), cols.clone())
                } else {
                    cursors.remove(&var_key)
                };
                let a_body = analyze_proc_stmts(
                    catalog,
                    source_text,
                    session,
                    tenant,
                    body,
                    &mut loop_scope,
                    cursors,
                    rep_plan,
                    has_writes,
                );
                if let Some(prev) = prev_rec {
                    cursors.insert(var_key, prev);
                } else {
                    cursors.remove(&var_key);
                }
                let a_body = a_body?;
                out.push(AnalyzedProcStmt::ForCursor {
                    variable: variable.value.clone(),
                    cursor: cursor.value.clone(),
                    columns: cols,
                    body: a_body,
                });
            }
            PS::FetchCursor {
                cursor, variable, ..
            } => {
                let Some(cols) = cursors.get(&cursor.value).cloned() else {
                    return Err(semantic_error(
                        source_text,
                        cursor.span,
                        format!("there is no declared cursor `{}`", cursor.value),
                    ));
                };
                let var_dt = if cols.len() == 1 {
                    cols[0].data_type.clone()
                } else {
                    DataType::Json
                };
                upsert_scope_var(
                    scope,
                    &variable.value,
                    var_dt.clone(),
                    crate::catalog::ParameterMode::In,
                );
                let var_key = format!("\0var:{}", variable.value);
                if cols.len() > 1 {
                    cursors.insert(var_key, cols.clone());
                } else {
                    cursors.remove(&var_key);
                }
                out.push(AnalyzedProcStmt::FetchCursor {
                    cursor: cursor.value.clone(),
                    variable: variable.value.clone(),
                    data_type: var_dt,
                    columns: cols,
                });
            }
            PS::CloseCursor { cursor, .. } => {
                if !cursors.contains_key(&cursor.value) {
                    return Err(semantic_error(
                        source_text,
                        cursor.span,
                        format!("there is no declared cursor `{}`", cursor.value),
                    ));
                }
                out.push(AnalyzedProcStmt::CloseCursor {
                    cursor: cursor.value.clone(),
                });
            }
            PS::TryCatch {
                try_body,
                error_variable,
                catch_body,
                ..
            } => {
                let mut try_scope = scope.clone();
                let a_try = analyze_proc_stmts(
                    catalog,
                    source_text,
                    session,
                    tenant,
                    try_body,
                    &mut try_scope,
                    cursors,
                    rep_plan,
                    has_writes,
                )?;
                let mut catch_scope = scope.clone();
                let err_name = error_variable.as_ref().map(|n| n.value.clone());
                if let Some(ref en) = err_name {
                    upsert_scope_var(
                        &mut catch_scope,
                        en,
                        DataType::Text,
                        crate::catalog::ParameterMode::In,
                    );
                }
                let a_catch = analyze_proc_stmts(
                    catalog,
                    source_text,
                    session,
                    tenant,
                    catch_body,
                    &mut catch_scope,
                    cursors,
                    rep_plan,
                    has_writes,
                )?;
                out.push(AnalyzedProcStmt::TryCatch {
                    try_body: a_try,
                    error_variable: err_name,
                    catch_body: a_catch,
                });
            }
            PS::Savepoint { name, .. } => out.push(AnalyzedProcStmt::Savepoint(name.value.clone())),
            PS::RollbackToSavepoint { name, .. } => {
                out.push(AnalyzedProcStmt::RollbackToSavepoint(name.value.clone()))
            }
            PS::ReleaseSavepoint { name, .. } => {
                out.push(AnalyzedProcStmt::ReleaseSavepoint(name.value.clone()))
            }
            PS::Call {
                name, arguments, ..
            } => {
                let Some(target) = catalog.procedure(name).cloned() else {
                    return Err(semantic_error(
                        source_text,
                        name.span,
                        format!("there is no procedure `{}`", name.display()),
                    ));
                };
                let max_args = target.parameters.len();
                let min_args = target
                    .parameters
                    .iter()
                    .rposition(|p| p.mode != crate::catalog::ParameterMode::Out)
                    .map_or(0, |idx| idx + 1);
                if arguments.len() < min_args || arguments.len() > max_args {
                    return Err(semantic_error(
                        source_text,
                        name.span,
                        format!(
                            "the procedure `{}` expects {}..={} arguments, and this call gives {}",
                            name.display(),
                            min_args,
                            max_args,
                            arguments.len()
                        ),
                    ));
                }
                let mut bindings = Vec::with_capacity(target.parameters.len());
                for (pos, param) in target.parameters.iter().enumerate() {
                    if let Some(arg_expr) = arguments.get(pos) {
                        let out_target = if matches!(
                            param.mode,
                            crate::catalog::ParameterMode::Out
                                | crate::catalog::ParameterMode::InOut
                        ) {
                            match &arg_expr.kind {
                                ExpressionKind::Parameter(Parameter::Named(var_name)) => {
                                    Some(var_name.clone())
                                }
                                _ if param.mode == crate::catalog::ParameterMode::InOut => {
                                    return Err(semantic_error(
                                        source_text,
                                        arg_expr.span,
                                        format!(
                                            "INOUT parameter `{}` must receive a `$variable`",
                                            param.name
                                        ),
                                    ));
                                }
                                _ => None,
                            }
                        } else {
                            None
                        };
                        let val_expr = analyze_proc_expr(
                            catalog,
                            source_text,
                            session,
                            tenant,
                            scope,
                            cursors,
                            arg_expr,
                        )?;
                        let actual_ty = Type::Data(val_expr.ty.clone());
                        if !procedure_argument_fits(&actual_ty, &param.data_type) {
                            return Err(semantic_error(
                                source_text,
                                arg_expr.span,
                                format!(
                                    "argument {} of `{}` is {}, expected {}",
                                    pos + 1,
                                    name.display(),
                                    val_expr.ty,
                                    param.data_type
                                ),
                            ));
                        }
                        bindings.push(CallArgBinding {
                            value: val_expr,
                            out_target,
                        });
                    } else {
                        bindings.push(CallArgBinding {
                            value: AnalyzedExpr {
                                expr: Expr::Literal(Value::Null),
                                ty: param.data_type.clone(),
                                parameters: Parameters::default(),
                            },
                            out_target: None,
                        });
                    }
                }
                *has_writes = true;
                out.push(AnalyzedProcStmt::Call {
                    procedure: target,
                    arguments: bindings,
                });
            }
            PS::Raise { message, .. } => {
                let msg = analyze_proc_expr(
                    catalog,
                    source_text,
                    session,
                    tenant,
                    scope,
                    cursors,
                    message,
                )?;
                out.push(AnalyzedProcStmt::Raise { message: msg });
            }
            PS::Break(_) => out.push(AnalyzedProcStmt::Break),
            PS::Continue(_) => out.push(AnalyzedProcStmt::Continue),
            PS::Transaction { statements, .. } => {
                let inner = analyze_proc_stmts(
                    catalog,
                    source_text,
                    session,
                    tenant,
                    statements,
                    scope,
                    cursors,
                    rep_plan,
                    has_writes,
                )?;
                out.push(AnalyzedProcStmt::Transaction { statements: inner });
            }
        }
    }
    Ok(out)
}

/// Analyze a read-only pipeline of a procedure body.
fn procedure_query_plan(
    analyzer: &mut Analyzer<'_>,
    query: &Query,
    source_text: &str,
    what: &str,
) -> SpydResult<Plan> {
    let bound = analyzer.query_statement(query)?;
    let Bound::Query(plan) = bound else {
        return Err(semantic_error(
            source_text,
            query.span,
            format!("the {what} is a pipeline that only reads"),
        ));
    };
    Ok(plan)
}

/// Check that a for source produces one data column and return its type.
fn procedure_for_source_type(
    catalog: &Catalog,
    source_text: &str,
    session: Option<&Session>,
    tenant: Option<u64>,
    parameters: &[ProcedureParameter],
    source: &Query,
) -> SpydResult<DataType> {
    let mut analyzer = Analyzer::new(
        catalog,
        source_text,
        session,
        None,
        tenant,
        Some(parameters),
        TriggerScope::None,
    );
    let plan = procedure_query_plan(&mut analyzer, source, source_text, "source of a for loop")?;
    let columns = plan.columns();
    if columns.len() != 1 {
        return Err(semantic_error(
            source_text,
            source.span,
            format!(
                "the source of a for loop produces one column, and this one produces {}",
                columns.len()
            ),
        ));
    }
    match &columns[0].ty {
        Type::Data(data_type) => Ok(data_type.clone()),
        _ => Err(semantic_error(
            source_text,
            source.span,
            "the source of a for loop must produce a data type",
        )),
    }
}

/// Infer the data type of one procedure variable from its expression.
fn procedure_variable_type(
    catalog: &Catalog,
    source_text: &str,
    session: Option<&Session>,
    tenant: Option<u64>,
    parameters: &[ProcedureParameter],
    variable: &crate::ast::ProcedureVariableDefinition,
) -> SpydResult<DataType> {
    let mut analyzer = Analyzer::new(
        catalog,
        source_text,
        session,
        None,
        tenant,
        Some(parameters),
        TriggerScope::None,
    );
    let typed = analyzer.expression(&variable.expression, &[])?;
    if contains_subquery(&typed.expr) {
        return Err(semantic_error(
            source_text,
            variable.expression.span,
            "a procedure variable cannot use a subquery",
        ));
    }
    match typed.ty {
        Type::Data(data_type) => Ok(data_type),
        Type::Null => Err(semantic_error(
            source_text,
            variable.expression.span,
            format!(
                "the procedure variable `{}` has no type; give it a value of a data type",
                variable.name.value
            ),
        )),
        Type::Interval => Err(semantic_error(
            source_text,
            variable.expression.span,
            format!(
                "the procedure variable `{}` cannot hold an interval",
                variable.name.value
            ),
        )),
    }
}

/// Check that an expression can be the count of a `repeat`.
fn procedure_count_type(
    catalog: &Catalog,
    source_text: &str,
    session: Option<&Session>,
    tenant: Option<u64>,
    parameters: &[ProcedureParameter],
    expression: &Expression,
) -> SpydResult<()> {
    let mut analyzer = Analyzer::new(
        catalog,
        source_text,
        session,
        None,
        tenant,
        Some(parameters),
        TriggerScope::None,
    );
    let typed = analyzer.expression(expression, &[])?;
    if contains_subquery(&typed.expr) {
        return Err(semantic_error(
            source_text,
            expression.span,
            "the count of a repeat cannot use a subquery",
        ));
    }
    match typed.ty {
        Type::Data(data_type) if is_integer_type(&data_type) => Ok(()),
        _ => Err(semantic_error(
            source_text,
            expression.span,
            "the count of a repeat must be a whole number",
        )),
    }
}

/// A trigger body: either a write pipeline or a change to the pending row.
#[derive(Debug, Clone)]
pub enum TriggerBody {
    /// A pipeline that writes rows.
    Write(Box<Bound>),
    /// `new | set { field: expression, ... }`: the pending row of a
    /// row-level `before insert` or `before update` trigger.
    Set { assignments: Vec<(usize, Expr)> },
}

/// Analyze the body of a trigger under `session`.
///
/// A trigger body is a statement of its own. It is either a write pipeline,
/// or, for a row-level `before insert` or `before update` trigger, a change
/// to the pending row written as `new | set { ... }`. It may not use
/// statement parameters. A row-level body may name the pending row as
/// `new.<field>`; a statement-level body may not name `new`.
pub(crate) fn analyze_trigger_body(
    catalog: &Catalog,
    source_text: &str,
    session: Option<&Session>,
    tenant: Option<u64>,
    trigger_scope: TriggerScope<'_>,
) -> SpydResult<TriggerBody> {
    let statement = crate::parser::parse_statement(source_text)?;
    let StatementKind::Query(query) = statement.kind else {
        return Err(semantic_error(
            source_text,
            statement.span,
            "the body of a trigger is a pipeline",
        ));
    };
    if let Source::Collection(name) = &query.source
        && name.schema_name().is_none()
        && name.value == "new"
    {
        return analyze_trigger_new_body(
            catalog,
            source_text,
            session,
            tenant,
            trigger_scope,
            &query,
        );
    }
    let mut analyzer = Analyzer::new(
        catalog,
        source_text,
        session,
        None,
        tenant,
        None,
        trigger_scope,
    );
    let bound = analyzer.query_statement(&query)?;
    if analyzer.parameters.count() > 0 {
        return Err(semantic_error(
            source_text,
            query.span,
            "the body of a trigger cannot use parameters",
        ));
    }
    match &bound {
        Bound::Insert(_) | Bound::Update(_) | Bound::Delete(_) | Bound::Merge(_) => {
            Ok(TriggerBody::Write(Box::new(bound)))
        }
        _ => Err(semantic_error(
            source_text,
            query.span,
            "the body of a trigger must write rows or change `new`",
        )),
    }
}

/// Analyze `new | set { ... }`, the pending row of a BEFORE row trigger.
fn analyze_trigger_new_body(
    catalog: &Catalog,
    source_text: &str,
    session: Option<&Session>,
    tenant: Option<u64>,
    trigger_scope: TriggerScope<'_>,
    query: &Query,
) -> SpydResult<TriggerBody> {
    let collection = match trigger_scope {
        TriggerScope::Row {
            event: TriggerEvent::Insert | TriggerEvent::Update,
            collection,
        } => collection,
        TriggerScope::Row {
            event: TriggerEvent::Delete,
            ..
        } => {
            return Err(semantic_error(
                source_text,
                query.span,
                "a delete trigger has no `new` row to change",
            ));
        }
        TriggerScope::Statement => {
            return Err(semantic_error(
                source_text,
                query.span,
                "`new` is available only in a row-level trigger",
            ));
        }
        TriggerScope::None => {
            return Err(semantic_error(
                source_text,
                query.span,
                "`new` is available only in a trigger body",
            ));
        }
    };
    if !query.ctes.is_empty() {
        return Err(semantic_error(
            source_text,
            query.span,
            "a trigger body that changes `new` cannot use a `with` block",
        ));
    }
    let [operation] = query.operations.as_slice() else {
        return Err(semantic_error(
            source_text,
            query.span,
            "a trigger body that changes `new` is `new | set { ... }`",
        ));
    };
    let OperationKind::Set(given) = &operation.kind else {
        return Err(semantic_error(
            source_text,
            operation.span,
            "a trigger body that changes `new` is `new | set { ... }`",
        ));
    };
    let mut analyzer = Analyzer::new(
        catalog,
        source_text,
        session,
        None,
        tenant,
        None,
        trigger_scope,
    );
    let columns = scan_of(Arc::new((*collection).clone())).columns().to_vec();
    let mut assignments = Vec::with_capacity(given.len());
    for assignment in given {
        let position =
            analyzer.resolve_column(std::slice::from_ref(&assignment.field), &columns)?;
        if assignments
            .iter()
            .any(|(existing, _): &(usize, Expr)| *existing == position)
        {
            return Err(semantic_error(
                source_text,
                assignment.field.span,
                format!("`{}` is set twice", assignment.field.value),
            ));
        }
        let field = collection
            .field(&columns[position].name)
            .expect("a field of the collection");
        let value = analyzer.expression(&assignment.value, &columns)?;
        if contains_subquery(&value.expr) {
            return Err(semantic_error(
                source_text,
                assignment.value.span,
                "a trigger body that changes `new` cannot use a subquery",
            ));
        }
        let value = analyzer.assignable(value, &field.data_type, assignment.value.span)?;
        assignments.push((position, value));
    }
    if analyzer.parameters.count() > 0 {
        return Err(semantic_error(
            source_text,
            query.span,
            "the body of a trigger cannot use parameters",
        ));
    }
    Ok(TriggerBody::Set { assignments })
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
) -> SpydResult<Expr> {
    let columns = policy_columns(collection);
    compile_policy_expression(catalog, &columns, policy, text, session, true)
}

/// Compile a masking expression. Unlike a policy predicate, a mask has the
/// type of the field it replaces.
pub fn analyze_mask_expression(
    catalog: &Catalog,
    collection: &CollectionSchema,
    policy: &str,
    text: &str,
    session: &Session,
) -> SpydResult<Expr> {
    let columns = policy_columns(collection);
    compile_policy_expression(catalog, &columns, policy, text, session, false)
}

/// Compile the `log:` condition of a rule policy.
///
/// The log decides once, for the statement, whether the policy records its
/// decisions, so it is evaluated before any row has been read: it may read
/// the `session` attributes only. Compiling it with no column at all is what
/// enforces that, and the error says why a name is not in scope.
pub fn analyze_policy_log_expression(
    catalog: &Catalog,
    policy: &str,
    text: &str,
    session: &Session,
) -> SpydResult<Expr> {
    compile_policy_expression(catalog, &[], policy, text, session, true).map_err(|error| {
        if rule_context_is_missing(&error) {
            semantic_error(
                text,
                Span::new(0, 0),
                format!(
                    "the `log:` of the policy `{policy}` is evaluated once for a statement, \
                     where no row has been read; it may read `session` attributes only"
                ),
            )
        } else {
            error
        }
    })
}

/// The columns of a collection, as a policy expression reads them.
fn policy_columns(collection: &CollectionSchema) -> Vec<Column> {
    collection
        .live_fields()
        .map(|field| Column {
            name: field.name.clone(),
            qualifier: Some(collection.name.clone()),
            ty: Type::Data(field.data_type.clone()),
            encrypted: field.encrypted,
            collation: field.collation,
        })
        .collect()
}

fn compile_policy_expression(
    catalog: &Catalog,
    columns: &[Column],
    policy: &str,
    text: &str,
    session: &Session,
    condition: bool,
) -> SpydResult<Expr> {
    let expression = crate::parse_expression(text)?;
    let mut analyzer = Analyzer::new(
        catalog,
        text,
        None,
        Some(session),
        None,
        None,
        TriggerScope::None,
    );
    let typed = analyzer.expression(&expression, columns)?;
    if contains_subquery(&typed.expr) {
        return Err(semantic_error(
            text,
            expression.span,
            format!(
                "the policy `{policy}` may not use a subquery: a policy is checked while a row is \
                 read, where there is no statement to run one in"
            ),
        ));
    }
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

/// Which kind of trigger body is being analyzed.
#[derive(Debug, Clone, Copy)]
pub(crate) enum TriggerScope<'a> {
    /// An ordinary statement.
    None,
    /// A statement-level trigger: `new` and `old` are not in scope.
    Statement,
    /// A row-level trigger: `new` names the new row and `old` the old row of
    /// `collection`, as the event allows.
    Row {
        event: TriggerEvent,
        collection: &'a CollectionSchema,
    },
}

struct Analyzer<'a> {
    catalog: &'a Catalog,
    source: &'a str,
    session: Option<&'a Session>,
    /// The tenant namespace whose rows the statement reads and writes, if the
    /// database is multi-tenant.
    tenant: Option<u64>,
    /// The parameters of the procedure body being analyzed. `None` for an
    /// ordinary statement; `Some(&[])` for a procedure that takes none.
    procedure_parameters: Option<&'a [ProcedureParameter]>,
    record_columns: Option<&'a HashMap<String, Vec<StoredColumn>>>,
    /// The inserted row that `new.<field>` names in a row-level trigger body.
    trigger_scope: TriggerScope<'a>,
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
    /// Views currently being expanded, to refuse a recursive definition.
    view_stack: Vec<String>,
    function_stack: Vec<String>,
    /// The columns of the queries that enclose the one being analyzed,
    /// outermost first. A subquery that names one of them is correlated with
    /// the query that holds the row.
    outer_scopes: Vec<Vec<Column>>,
    /// The subqueries that are being analyzed, innermost last, so that a
    /// reference to an enclosing row is attributed to the subquery that it
    /// escapes.
    subquery_frames: Vec<SubqueryFrame>,
    /// The last number handed to a subquery of the statement.
    subquery_serial: Cell<u32>,
    /// The common table expressions that are visible, innermost block last.
    ctes: Vec<CteScope>,
    /// The depth of the `with` blocks that are being resolved.
    cte_depth: usize,
    /// The recursive definitions whose term is being analyzed, innermost
    /// last. A name that one of them defines reads the rows of the previous
    /// round instead of a collection.
    recursive: Vec<RecursiveFrame>,
    /// The number that the next recursive definition is given.
    recursive_serial: Cell<u32>,
    /// The definitions whose body is being analyzed, innermost last. A
    /// definition that reads its own name is reported as recursive, or as a
    /// missing `with recursive`, rather than as an unknown collection.
    defining: Vec<Defining>,
    /// Whether the statement changes rows. A correlated subquery is refused
    /// there, because the rows that it reads could change while it runs.
    writing: bool,
}

/// The work table of a recursive definition whose term is being analyzed.
struct RecursiveFrame {
    name: String,
    id: u32,
    /// The columns of the rows that the previous round produced.
    columns: Vec<Column>,
}

/// A common table expression whose body is being analyzed.
struct Defining {
    name: String,
    /// Whether the block was written `with recursive`.
    recursive: bool,
}

/// A subquery whose expressions are being analyzed.
struct SubqueryFrame {
    /// The number of enclosing scopes when the subquery was entered.
    base: usize,
    /// Whether a reference reads a row outside the subquery, which makes it
    /// correlated with the query that holds that row.
    escaped: bool,
}

/// The common table expressions of one `with` block.
struct CteScope {
    entries: Vec<CteEntry>,
    /// How many of the entries the analysis may read: a definition sees the
    /// ones written before it, and the pipeline sees them all.
    visible: usize,
}

struct CteEntry {
    name: String,
    /// The plan of the definition, computed once and used by every pipeline
    /// that reads the name.
    plan: Plan,
}

/// The deepest nesting of common table expressions that the analyzer
/// resolves. Each level is a `with` block inside the body of another one.
pub const MAX_CTE_DEPTH: usize = 32;

impl<'a> Analyzer<'a> {
    fn new(
        catalog: &'a Catalog,
        source: &'a str,
        session: Option<&'a Session>,
        policy_session: Option<&'a Session>,
        tenant: Option<u64>,
        procedure_parameters: Option<&'a [ProcedureParameter]>,
        trigger_scope: TriggerScope<'a>,
    ) -> Analyzer<'a> {
        Analyzer {
            catalog,
            source,
            session,
            tenant,
            procedure_parameters,
            record_columns: None,
            trigger_scope,
            policy_session,
            parameters: Parameters::default(),
            prefer_left: None,
            output_serial: Cell::new(0),
            view_stack: Vec::new(),
            function_stack: Vec::new(),
            outer_scopes: Vec::new(),
            subquery_frames: Vec::new(),
            subquery_serial: Cell::new(0),
            ctes: Vec::new(),
            cte_depth: 0,
            recursive: Vec::new(),
            recursive_serial: Cell::new(0),
            defining: Vec::new(),
            writing: false,
        }
    }

    fn with_record_columns(
        mut self,
        record_columns: &'a HashMap<String, Vec<StoredColumn>>,
    ) -> Self {
        self.record_columns = Some(record_columns);
        self
    }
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
    fn error(&self, span: Span, message: impl Into<String>) -> spyd_core::SpydError {
        semantic_error(self.source, span, message)
    }

    fn statement(&mut self, statement: &Statement) -> SpydResult<Bound> {
        match &statement.kind {
            StatementKind::CreateMaterializedView {
                name,
                source,
                incremental,
            } => self.create_materialized_view(name, source, incremental.as_ref()),
            StatementKind::RefreshMaterializedView { name, full } => {
                self.refresh_materialized_view(name, *full)
            }
            StatementKind::DropMaterializedView { name, if_exists } => {
                Ok(Bound::DropMaterializedView {
                    name: name.clone(),
                    if_exists: *if_exists,
                })
            }
            StatementKind::Query(query) => self.query_statement(query),
            StatementKind::Explain { analyze, query } => Ok(Bound::Explain {
                analyze: *analyze,
                statement: Box::new(self.query_statement(query)?),
            }),
            StatementKind::CreateSchema {
                name,
                if_not_exists,
            } => Ok(Bound::CreateSchema {
                name: name.clone(),
                if_not_exists: *if_not_exists,
            }),
            StatementKind::DropSchema {
                name,
                if_exists,
                cascade,
            } => Ok(Bound::DropSchema {
                name: name.clone(),
                if_exists: *if_exists,
                cascade: *cascade,
            }),
            StatementKind::CreateCollection(definition) => {
                Ok(Bound::CreateCollection(definition.clone()))
            }
            StatementKind::CreateExternalTable(definition) => {
                Ok(Bound::CreateExternalTable(definition.clone()))
            }
            StatementKind::CreateChangeStream(definition) => {
                // The declared predicate is analyzed against the change's own
                // columns, so a stream that names a field the change does not
                // carry is refused when it is created rather than when its
                // consumer first reads.
                if let Some(filter) = &definition.filter {
                    let parsed = crate::parser::parse_expression(filter)
                        .map_err(|error| self.error(definition.name.span, error.to_string()))?;
                    self.change_predicate(&parsed, definition.name.span)?;
                }
                Ok(Bound::CreateChangeStream(definition.clone()))
            }
            StatementKind::ReadChangeStream { name, limit } => Ok(Bound::ReadChangeStream {
                name: name.clone(),
                limit: *limit,
            }),
            StatementKind::AckChangeStream { name, sequence } => Ok(Bound::AckChangeStream {
                name: name.clone(),
                sequence: *sequence,
            }),
            StatementKind::DropChangeStream { name, if_exists } => Ok(Bound::DropChangeStream {
                name: name.clone(),
                if_exists: *if_exists,
            }),
            StatementKind::CreateDataStream(definition) => {
                Ok(Bound::CreateDataStream(definition.clone()))
            }
            StatementKind::DropDataStream { name, if_exists } => Ok(Bound::DropDataStream {
                name: name.clone(),
                if_exists: *if_exists,
            }),
            StatementKind::CreateTransform(definition) => {
                // The source is analyzed now, so a transform over a pipeline
                // that does not compile is refused by the declaration rather
                // than by its first scheduled run.
                let plan = self.materialized_source_plan(&definition.name, &definition.source)?;
                let _ = plan;
                Ok(Bound::CreateTransform(definition.clone()))
            }
            StatementKind::RunTransform { name } => Ok(Bound::RunTransform { name: name.clone() }),
            StatementKind::DropTransform { name, if_exists } => Ok(Bound::DropTransform {
                name: name.clone(),
                if_exists: *if_exists,
            }),
            StatementKind::CreateArchive(definition) => {
                Ok(Bound::CreateArchive(definition.clone()))
            }
            StatementKind::DropArchive { name, if_exists } => Ok(Bound::DropArchive {
                name: name.clone(),
                if_exists: *if_exists,
            }),
            StatementKind::CreatePipeline(definition) => {
                Ok(Bound::CreatePipeline(definition.clone()))
            }
            StatementKind::RunPipeline { name } => Ok(Bound::RunPipeline { name: name.clone() }),
            StatementKind::DropPipeline { name, if_exists } => Ok(Bound::DropPipeline {
                name: name.clone(),
                if_exists: *if_exists,
            }),
            StatementKind::CreateStreamJob(definition) => {
                Ok(Bound::CreateStreamJob(definition.clone()))
            }
            StatementKind::RunStreamJob { name } => Ok(Bound::RunStreamJob { name: name.clone() }),
            StatementKind::DropStreamJob { name, if_exists } => Ok(Bound::DropStreamJob {
                name: name.clone(),
                if_exists: *if_exists,
            }),
            StatementKind::DropExternalTable { name, if_exists } => Ok(Bound::DropExternalTable {
                name: name.clone(),
                if_exists: *if_exists,
            }),
            StatementKind::DropCollection { name, if_exists } => Ok(Bound::DropCollection {
                name: name.clone(),
                if_exists: *if_exists,
            }),
            StatementKind::TruncateCollection { name } => {
                Ok(Bound::TruncateCollection { name: name.clone() })
            }
            StatementKind::Maintain => Ok(Bound::Maintain),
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
            StatementKind::ReindexIndex { name, collection } => Ok(Bound::ReindexIndex {
                name: name.clone(),
                collection: collection.clone(),
            }),
            StatementKind::ReindexCollection { name } => {
                Ok(Bound::ReindexCollection { name: name.clone() })
            }
            StatementKind::CreateContinuousAggregate(aggregate) => {
                self.create_continuous_aggregate(aggregate)
            }
            StatementKind::CreateView { name, source } => Ok(Bound::CreateView {
                name: name.clone(),
                source: source.clone(),
            }),
            StatementKind::DropView { name, if_exists } => Ok(Bound::DropView {
                name: name.clone(),
                if_exists: *if_exists,
            }),
            StatementKind::CreateSequence { name } => {
                Ok(Bound::CreateSequence { name: name.clone() })
            }
            StatementKind::DropSequence { name, if_exists } => Ok(Bound::DropSequence {
                name: name.clone(),
                if_exists: *if_exists,
            }),
            StatementKind::NextVal { name } => Ok(Bound::NextVal { name: name.clone() }),
            StatementKind::CreateFunction {
                name,
                parameters,
                return_def,
                language,
                wasm_export,
                or_replace,
                source,
            } => self.create_function(
                name,
                parameters,
                return_def,
                *language,
                wasm_export.as_deref(),
                *or_replace,
                source,
            ),
            StatementKind::DropFunction {
                name,
                parameter_types,
                if_exists,
            } => self.drop_function(name, parameter_types.as_deref(), *if_exists),
            StatementKind::CreateAggregate {
                name,
                input_type,
                state_type,
                return_type,
                init_source,
                step_source,
                combine_source,
                final_source,
                or_replace,
            } => self.create_aggregate(
                name,
                input_type,
                state_type,
                return_type.as_ref(),
                init_source,
                step_source,
                combine_source.as_deref(),
                final_source.as_deref(),
                *or_replace,
            ),
            StatementKind::DropAggregate { name, if_exists } => Ok(Bound::DropAggregate {
                name: name.clone(),
                if_exists: *if_exists,
            }),
            StatementKind::CreateProcedure {
                name,
                parameters,
                security,
                or_replace,
                source,
            } => self.create_procedure(name, parameters, *security, *or_replace, source),
            StatementKind::CallProcedure { name, arguments } => {
                self.call_procedure(name, arguments)
            }
            StatementKind::DropProcedure { name, if_exists } => Ok(Bound::DropProcedure {
                name: name.clone(),
                if_exists: *if_exists,
            }),
            StatementKind::CreateType { name, fields } => Ok(Bound::CreateType {
                name: name.clone(),
                fields: fields.clone(),
            }),
            StatementKind::DropType { name, if_exists } => Ok(Bound::DropType {
                name: name.clone(),
                if_exists: *if_exists,
            }),
            StatementKind::CreateTrigger {
                name,
                collection,
                action,
                timing,
                for_each_row,
                source,
            } => self.create_trigger(name, collection, *action, *timing, *for_each_row, source),
            StatementKind::DropTrigger { name, if_exists } => Ok(Bound::DropTrigger {
                name: name.clone(),
                if_exists: *if_exists,
            }),
            StatementKind::Merge(merge) => self.merge_statement(merge),
            StatementKind::GlobalSearch(search) => self.global_search(search),
            StatementKind::Suggest(suggest) => self.suggest_statement(suggest),
            StatementKind::GraphMatch(gm) => self.graph_match_statement(gm),
            StatementKind::CreateRole(role) => Ok(Bound::CreateRole(role.clone())),
            StatementKind::DropRole { name, if_exists } => Ok(Bound::DropRole {
                name: name.clone(),
                if_exists: *if_exists,
            }),
            StatementKind::DropPolicy { name, if_exists } => Ok(Bound::DropPolicy {
                name: name.clone(),
                if_exists: *if_exists,
            }),
            StatementKind::CreateRulePolicy(policy) => Ok(Bound::CreateRulePolicy(policy.clone())),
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

    fn global_search(&mut self, stmt: &crate::ast::GlobalSearchStatement) -> SpydResult<Bound> {
        let query = self.expression(&stmt.query, &[])?;
        if !matches!(
            query.ty,
            Type::Null | Type::Data(DataType::String { .. } | DataType::Text)
        ) {
            return Err(self.error(stmt.query.span, "the `search` query must be text"));
        }
        let mut seen_boosts = std::collections::HashSet::new();
        let mut boosts = Vec::with_capacity(stmt.boosts.len());
        for entry in &stmt.boosts {
            if !seen_boosts.insert(entry.field.value.clone()) {
                return Err(self.error(
                    entry.field.span,
                    format!("duplicate field `{}` in `boost` clause", entry.field.value),
                ));
            }
            let w = self.expression(&entry.weight, &[])?;
            let valid_type = matches!(&w.ty, Type::Null)
                || matches!(&w.ty, Type::Data(dt) if is_numeric_type(dt));
            if !valid_type {
                return Err(self.error(
                    entry.weight.span,
                    format!("boost weight for `{}` must be a number", entry.field.value),
                ));
            }
            if let Expr::Literal(val) = &w.expr
                && let Some(num) = Number::of(val).map(Number::to_f64)
                && (!num.is_finite() || num <= 0.0 || num > 1000.0)
            {
                return Err(self.error(
                    entry.weight.span,
                    "field boost weights must be finite and in (0, 1000]",
                ));
            }
            boosts.push((entry.field.value.clone(), w.expr));
        }
        let mut check_int = |expr: &Option<Expression>, name: &str| -> SpydResult<Option<Expr>> {
            let Some(expr) = expr else {
                return Ok(None);
            };
            let typed = self.expression(expr, &[])?;
            let ok = matches!(&typed.ty, Type::Null)
                || matches!(&typed.ty, Type::Data(dt) if is_integer_type(dt));
            if !ok {
                return Err(self.error(expr.span, format!("`{name}` must be an integer")));
            }
            Ok(Some(typed.expr))
        };
        let min_match = check_int(&stmt.min_match, "min_match")?;
        let take = check_int(&stmt.take, "take")?;
        let skip = check_int(&stmt.skip, "skip")?;
        let (explicit_targets, collections) = self.resolve_search_targets(&stmt.targets)?;
        Ok(Bound::GlobalSearch(BoundGlobalSearch {
            query: query.expr,
            explicit_targets,
            collections,
            boosts,
            min_match,
            take,
            skip,
        }))
    }

    fn suggest_statement(&mut self, stmt: &crate::ast::SuggestStatement) -> SpydResult<Bound> {
        let prefix = self.expression(&stmt.prefix, &[])?;
        if !matches!(
            prefix.ty,
            Type::Null | Type::Data(DataType::String { .. } | DataType::Text)
        ) {
            return Err(self.error(stmt.prefix.span, "the `suggest` prefix must be text"));
        }
        let take = if let Some(expr) = &stmt.take {
            let typed = self.expression(expr, &[])?;
            let ok = matches!(&typed.ty, Type::Null)
                || matches!(&typed.ty, Type::Data(dt) if is_integer_type(dt));
            if !ok {
                return Err(self.error(expr.span, "`take` must be an integer"));
            }
            Some(typed.expr)
        } else {
            None
        };
        let (explicit_targets, collections) = self.resolve_search_targets(&stmt.targets)?;
        Ok(Bound::Suggest(BoundSuggest {
            prefix: prefix.expr,
            explicit_targets,
            collections,
            take,
        }))
    }

    fn resolve_search_targets(
        &mut self,
        targets: &[crate::ast::SearchTarget],
    ) -> SpydResult<(Vec<String>, Vec<AnalyzedSearchCollection>)> {
        let mut explicit_targets = Vec::new();
        let mut seen_ids = std::collections::HashSet::new();
        let mut chosen: Vec<Arc<CollectionSchema>> = Vec::new();
        if targets.is_empty() {
            for collection in self.catalog.collections() {
                if seen_ids.insert(collection.id) {
                    chosen.push(Arc::clone(collection));
                }
            }
        } else {
            for target in targets {
                if !target.is_wildcard {
                    let name = match &target.schema {
                        Some(schema) => Name::qualified(
                            Name::new(schema.clone(), target.span),
                            target.pattern.clone(),
                            target.span,
                        ),
                        None => Name::new(target.pattern.clone(), target.span),
                    };
                    let collection = self.collection(&name)?;
                    explicit_targets.push(collection.qualified_name());
                    if seen_ids.insert(collection.id) {
                        chosen.push(collection);
                    }
                } else {
                    match &target.schema {
                        Some(schema) => {
                            if !self.catalog.schema_exists(schema) {
                                return Err(self
                                    .error(target.span, format!("there is no schema `{schema}`")));
                            }
                            for collection in self.catalog.collections_in(schema) {
                                if glob_match(&target.pattern, &collection.name)
                                    && seen_ids.insert(collection.id)
                                {
                                    chosen.push(Arc::clone(collection));
                                }
                            }
                        }
                        None if target.pattern == "*" => {
                            for collection in self.catalog.collections() {
                                if seen_ids.insert(collection.id) {
                                    chosen.push(Arc::clone(collection));
                                }
                            }
                        }
                        None => {
                            for collection in
                                self.catalog.collections_in(crate::catalog::DEFAULT_SCHEMA)
                            {
                                if glob_match(&target.pattern, &collection.name)
                                    && seen_ids.insert(collection.id)
                                {
                                    chosen.push(Arc::clone(collection));
                                }
                            }
                        }
                    }
                }
            }
        }
        chosen.sort_by_key(|a| a.qualified_name());
        let mut secured = Vec::with_capacity(chosen.len());
        for collection in chosen {
            let Plan::Scan(scan) = self.secure_scan(scan_of(collection))? else {
                return Err(SpydError::Internal(
                    "expected a scan plan for collection".to_owned(),
                ));
            };
            secured.push(AnalyzedSearchCollection {
                collection: Arc::clone(&scan.collection),
                scan: *scan,
            });
        }
        Ok((explicit_targets, secured))
    }

    fn graph_match_statement(
        &mut self,
        stmt: &crate::graph_match::GraphMatchStatement,
    ) -> SpydResult<Bound> {
        let mut params = std::mem::take(&mut self.parameters);
        let result = crate::graph_match::analyze_match_statement(
            stmt,
            self.catalog,
            self.source,
            &mut params,
            &mut |target| {
                let coll = match target {
                    crate::graph_match::MatchCollectionRef::ByName(name) => {
                        self.collection(name)?
                    }
                    crate::graph_match::MatchCollectionRef::Known(coll) => coll,
                };
                let Plan::Scan(scan) = self.secure_scan(scan_of(Arc::clone(&coll)))? else {
                    return Err(SpydError::Internal(
                        "expected a scan plan for collection".to_owned(),
                    ));
                };
                Ok((coll, *scan))
            },
        );
        self.parameters = params;
        Ok(Bound::GraphMatch(result?))
    }
}

/// Glob match supporting `*` wildcards (matches any sequence of characters).
fn glob_match(pattern: &str, text: &str) -> bool {
    let p: Vec<char> = pattern.chars().collect();
    let t: Vec<char> = text.chars().collect();
    let (mut pi, mut ti) = (0usize, 0usize);
    let mut star_pi: Option<usize> = None;
    let mut match_ti = 0usize;
    while ti < t.len() {
        if pi < p.len() && p[pi] == t[ti] {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star_pi = Some(pi);
            match_ti = ti;
            pi += 1;
        } else if let Some(sp) = star_pi {
            pi = sp + 1;
            match_ti += 1;
            ti = match_ti;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }
    pi == p.len()
}

impl<'a> Analyzer<'a> {
    // ------------------------------------------------------------ queries

    // ------------------------------------------------------------ queries

    /// Analyze `create materialized view name [incremental on field] as
    /// <source>`.
    ///
    /// The source is a statement of its own, so it is parsed and analyzed
    /// with no scope of the statement that defines the view. The columns of
    /// its result are frozen with the view: a later read, or a refresh,
    /// stores and returns exactly these names, types, and collations.
    ///
    /// A view that names a watermark field appends the rows that its source
    /// adds instead of building every row again. The field has to be the key
    /// that the source's rows are found by, and the source has to be one
    /// collection that a row reaches on its own, so that the rows above the
    /// watermark are the rows that arrived: everything else is refused here
    /// rather than appended to by mistake.
    fn create_materialized_view(
        &mut self,
        name: &Name,
        source: &str,
        incremental: Option<&Name>,
    ) -> SpydResult<Bound> {
        let plan = self.materialized_source_plan(name, source)?;
        let columns: Vec<StoredColumn> = plan
            .columns()
            .iter()
            .map(|column| StoredColumn {
                name: column.name.clone(),
                data_type: column.ty.data_type(),
                collation: column.collation,
            })
            .collect();
        let incremental = match incremental {
            Some(field) => Some(self.incremental_source(name, &plan, field)?),
            None => None,
        };
        Ok(Bound::CreateMaterializedView {
            name: name.clone(),
            source: source.to_owned(),
            plan,
            columns,
            incremental,
            refresh_every: None,
        })
    }

    /// Analyze `create continuous agg name from source { | ... | refresh
    /// every <interval> }`.
    /// Check a change stream's predicate against the columns a change has.
    ///
    /// A change is not a row: its columns are `kind`, `collection`, `sequence`,
    /// `time`, `tenant`, `before` and `after`, and a predicate may only name
    /// those. Checking here is what refuses a typo when the stream is created
    /// rather than when its consumer reads.
    fn change_predicate(&mut self, predicate: &Expression, span: Span) -> SpydResult<()> {
        const COLUMNS: [&str; 7] = [
            "kind",
            "collection",
            "sequence",
            "time",
            "tenant",
            "before",
            "after",
        ];
        let mut unknown: Option<String> = None;
        // Every field a predicate names, wherever it appears, so a typo nested
        // inside an `and` is caught too.
        let mut stack = vec![predicate.clone()];
        while let Some(expression) = stack.pop() {
            if let ExpressionKind::Field(parts) = &expression.kind
                && let Some(first) = parts.first()
            {
                let name = first.value.to_ascii_lowercase();
                if !COLUMNS.contains(&name.as_str()) && unknown.is_none() {
                    unknown = Some(first.value.clone());
                }
            }
            stack.extend(expression.children().into_iter().cloned());
        }
        match unknown {
            Some(name) => Err(self.error(
                span,
                format!(
                    "a change has no field `{name}`; a change stream filters on `kind`, \
                     `collection`, `sequence`, `time`, `tenant`, `before` and `after`"
                ),
            )),
            None => Ok(()),
        }
    }

    fn create_continuous_aggregate(
        &mut self,
        aggregate: &crate::ast::ContinuousAggregate,
    ) -> SpydResult<Bound> {
        let plan = self.materialized_source_plan(&aggregate.name, &aggregate.query)?;
        if !plan_has_aggregate(&plan) {
            return Err(self.error(
                aggregate.name.span,
                "a continuous aggregate needs a grouping or aggregate operation",
            ));
        }
        let columns: Vec<StoredColumn> = plan
            .columns()
            .iter()
            .map(|column| StoredColumn {
                name: column.name.clone(),
                data_type: column.ty.data_type(),
                collation: column.collation,
            })
            .collect();
        let mut refresh_every = None;
        for operation in &aggregate.operations {
            if let OperationKind::Refresh(expression) = &operation.kind {
                if refresh_every.is_some() {
                    return Err(self.error(
                        operation.span,
                        "a continuous aggregate may have one `refresh every` operation",
                    ));
                }
                let typed = self.expression(expression, &[])?;
                let micros = match typed.expr {
                    Expr::Literal(Value::I64(micros))
                        if matches!(typed.ty, Type::Interval) && micros > 0 =>
                    {
                        micros
                    }
                    _ => {
                        return Err(self.error(
                            expression.span,
                            "`refresh every` needs a positive duration such as `1m` or `24h`",
                        ));
                    }
                };
                refresh_every = Some(micros);
            }
        }
        let Some(refresh_every) = refresh_every else {
            return Err(self.error(
                aggregate.name.span,
                "a continuous aggregate needs a `refresh every <duration>` operation",
            ));
        };
        Ok(Bound::CreateMaterializedView {
            name: aggregate.name.clone(),
            source: aggregate.query.clone(),
            plan,
            columns,
            incremental: None,
            refresh_every: Some(refresh_every),
        })
    }

    /// Check that a view can append the rows that its source adds, and name
    /// the source and the field that says which rows are new.
    ///
    /// The source is refused unless every row of it can be read on its own:
    /// one collection, a filter, and a projection. The field is refused
    /// unless it leads the primary key, so that the rows above a watermark
    /// are found by a range of the key rather than by reading the collection,
    /// and unless its values have an order that such a range follows.
    fn incremental_source(
        &self,
        name: &Name,
        plan: &Plan,
        field: &Name,
    ) -> SpydResult<crate::catalog::IncrementalSource> {
        let Some(scan) = crate::materialized::append_shape(plan) else {
            return Err(self.error(
                name.span,
                "the source of this view is more than a filter and a projection of one \
                 collection, so a refresh cannot take only the rows that it adds; leave out \
                 `incremental` and the view is built whole on every refresh",
            ));
        };
        if scan.materialized.is_some() {
            return Err(self.error(
                name.span,
                "the source of this view reads the stored rows of a materialized view, whose \
                 rows change only when it is refreshed, so a refresh cannot take only the rows \
                 that this view adds",
            ));
        }
        if scan.reads_every_row() {
            return Err(self.error(
                name.span,
                "a policy hides or masks the rows of the source of this view, so the rows that \
                 a refresh would append depend on the session that refreshes it; leave out \
                 `incremental` and the view is built whole on every refresh",
            ));
        }
        let collection = &scan.collection;
        let field_schema = collection.field(&field.value).ok_or_else(|| {
            self.error(
                field.span,
                format!(
                    "the collection `{}` has no field `{}`",
                    collection.qualified_name(),
                    field.value
                ),
            )
        })?;
        if collection.primary_key.first() != Some(&field_schema.id) {
            return Err(self.error(
                field.span,
                format!(
                    "`{}` is not the first field of the primary key of `{}`, so the rows above \
                     a watermark of it are found by reading the collection rather than by \
                     reading a range of its key",
                    field.value,
                    collection.qualified_name()
                ),
            ));
        }
        let Some(position) = scan.field_ids.iter().position(|id| *id == field_schema.id) else {
            return Err(self.error(
                field.span,
                format!("the source of this view does not read `{}`", field.value),
            ));
        };
        if scan.columns[position].encrypted {
            return Err(self.error(
                field.span,
                "the values of an encrypted field cannot be compared as a range, so they cannot \
                 say which rows a refresh has taken",
            ));
        }
        if !crate::keys::is_orderable_key(&field_schema.data_type) {
            return Err(self.error(
                field.span,
                format!(
                    "the values of `{}` are {}, which have no order that a range of keys \
                     follows; an integer, a decimal, a timestamp, or a date can be a watermark",
                    field.value, field_schema.data_type
                ),
            ));
        }
        if let Plan::Project { expressions, .. } = plan {
            for expression in expressions {
                let mut changes = false;
                expression.visit(&mut |inner| {
                    if matches!(
                        inner,
                        Expr::Call {
                            function: Function::Now,
                            ..
                        }
                    ) {
                        changes = true;
                    }
                });
                if changes {
                    return Err(self.error(
                        name.span,
                        "the source of this view computes a value from the time of the \
                         refresh, so the rows that it appended would differ from the rows that \
                         a whole build would produce; leave out `incremental` and the view is \
                         built whole on every refresh",
                    ));
                }
            }
        }
        Ok(crate::catalog::IncrementalSource {
            collection: collection.id,
            collection_name: collection.qualified_name(),
            field: field.value.clone(),
            field_id: field_schema.id,
            data_type: field_schema.data_type.clone(),
        })
    }

    /// Analyze `refresh materialized view name [full]`.
    ///
    /// The definition is stored as the text of its pipeline, so a refresh
    /// analyzes it again against the current catalog. The result must still
    /// have the columns that the view froze: a renamed, retyped, or
    /// recollated column would make the stored rows and the view disagree.
    fn refresh_materialized_view(&mut self, name: &Name, full: bool) -> SpydResult<Bound> {
        let Some(view) = self.catalog.view(name).cloned() else {
            return Err(self.error(
                name.span,
                format!("there is no materialized view `{}`", name.display()),
            ));
        };
        if !view.materialized {
            return Err(self.error(
                name.span,
                format!(
                    "the view `{}` keeps no rows; only a materialized view is refreshed",
                    name.display()
                ),
            ));
        }
        let plan = self.materialized_source_plan(name, &view.source)?;
        self.check_frozen_columns(name, "materialized view", view.columns(), &plan)?;
        Ok(Bound::RefreshMaterializedView {
            name: name.clone(),
            plan,
            full,
        })
    }

    /// Parse and analyze the pipeline that a materialized view stores.
    fn materialized_source_plan(&mut self, name: &Name, source: &str) -> SpydResult<Plan> {
        let statement = crate::parser::parse_statement(source)?;
        let StatementKind::Query(query) = statement.kind else {
            return Err(self.error(
                name.span,
                "the source of a materialized view is a pipeline that only reads",
            ));
        };
        let bound = self.query_statement(&query)?;
        let Bound::Query(plan) = bound else {
            return Err(self.error(
                name.span,
                "the source of a materialized view is a pipeline that only reads",
            ));
        };
        Ok(plan)
    }

    /// Check that a re-analyzed source produces the columns that an object
    /// froze.
    fn check_frozen_columns(
        &self,
        name: &Name,
        what: &str,
        frozen: &[StoredColumn],
        plan: &Plan,
    ) -> SpydResult<()> {
        let produced = plan.columns();
        if produced.len() != frozen.len() {
            return Err(self.error(
                name.span,
                format!(
                    "the source of the {what} `{}` produces {} columns, but it froze {}",
                    name.display(),
                    produced.len(),
                    frozen.len()
                ),
            ));
        }
        for (position, (produced, frozen)) in produced.iter().zip(frozen).enumerate() {
            let data_type = produced.ty.data_type();
            if produced.name == frozen.name
                && data_type == frozen.data_type
                && produced.collation == frozen.collation
            {
                continue;
            }
            return Err(self.error(
                name.span,
                format!(
                    "the source of the {what} `{}` produces `{}: {} collate {}` in column {}, \
                     but it froze `{}: {} collate {}`",
                    name.display(),
                    produced.name,
                    data_type,
                    produced.collation.as_str(),
                    position + 1,
                    frozen.name,
                    frozen.data_type,
                    frozen.collation.as_str()
                ),
            ));
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn create_function(
        &mut self,
        name: &Name,
        parameters: &[crate::ast::ProcedureParameterDefinition],
        return_def: &crate::ast::FunctionReturnDef,
        language: crate::catalog::FunctionLanguage,
        wasm_export: Option<&str>,
        or_replace: bool,
        source: &str,
    ) -> SpydResult<Bound> {
        let mut resolved_params: Vec<ProcedureParameter> = Vec::with_capacity(parameters.len());
        for parameter in parameters {
            if parameter.mode != crate::catalog::ParameterMode::In {
                return Err(self.error(
                    parameter.span,
                    format!(
                        "function parameter `{}` cannot use `OUT` or `INOUT`",
                        parameter.name.value
                    ),
                ));
            }
            if resolved_params
                .iter()
                .any(|known| known.name == parameter.name.value)
            {
                return Err(self.error(
                    parameter.name.span,
                    format!("the parameter `{}` appears twice", parameter.name.value),
                ));
            }
            let data_type = resolve_type(self.catalog, &parameter.data_type, self.source)?;
            resolved_params.push(ProcedureParameter {
                mode: crate::catalog::ParameterMode::In,
                name: parameter.name.value.clone(),
                data_type,
            });
        }
        let param_types: Vec<DataType> = resolved_params
            .iter()
            .map(|p| p.data_type.clone())
            .collect();

        match return_def {
            crate::ast::FunctionReturnDef::Table(cols) => {
                if language == crate::catalog::FunctionLanguage::Wasm {
                    return Err(self.error(
                        name.span,
                        "WebAssembly functions must return a scalar type, not TABLE(...)",
                    ));
                }
                if cols.is_empty() {
                    return Err(self.error(
                        name.span,
                        "table-valued function requires at least one output column",
                    ));
                }
                let mut stored_cols = Vec::with_capacity(cols.len());
                for col in cols {
                    if stored_cols
                        .iter()
                        .any(|c: &StoredColumn| c.name == col.name.value)
                    {
                        return Err(self.error(
                            col.name.span,
                            format!("duplicate output column `{}`", col.name.value),
                        ));
                    }
                    let data_type = resolve_type(self.catalog, &col.data_type, self.source)?;
                    stored_cols.push(StoredColumn {
                        name: col.name.value.clone(),
                        data_type,
                        collation: Collation::Binary,
                    });
                }
                let analyzed = analyze_procedure_body(
                    self.catalog,
                    source,
                    self.session,
                    self.tenant,
                    &resolved_params,
                )?;
                if analyzed.transaction.is_some() {
                    return Err(self.error(
                        name.span,
                        "table-valued functions cannot contain `transaction {}` blocks",
                    ));
                }
                if let Some(block) = &analyzed.block {
                    if block.has_writes {
                        return Err(
                            self.error(name.span, "table-valued functions must be read-only")
                        );
                    }
                    validate_udf_block_stmts(&block.statements, true, source, name.span)?;
                } else {
                    let produced = analyzed.plan.columns();
                    if produced.len() != stored_cols.len() {
                        return Err(self.error(
                            name.span,
                            format!(
                                "table-valued function `{}` query returns {} column(s), declared {}",
                                name.display(),
                                produced.len(),
                                stored_cols.len()
                            ),
                        ));
                    }
                }
                Ok(Bound::CreateFunction {
                    function: BoundFunctionDef {
                        name: name.clone(),
                        parameters: resolved_params,
                        return_type: None,
                        return_kind: crate::catalog::FunctionReturnKind::Table(stored_cols),
                        language,
                        source: source.to_owned(),
                        wasm_bytes: None,
                        wasm_export: None,
                    },
                    or_replace,
                })
            }
            crate::ast::FunctionReturnDef::Scalar(ret_opt) => {
                if language == crate::catalog::FunctionLanguage::Wasm {
                    let Some(ret_ast) = ret_opt else {
                        return Err(self.error(
                            name.span,
                            "WebAssembly functions must declare an explicit scalar return type (`-> type`)",
                        ));
                    };
                    let ret_ty = resolve_type(self.catalog, ret_ast, self.source)?;
                    let bytes = crate::wasm_udf::decode_wasm_payload(source)?;
                    let requested = wasm_export.unwrap_or(&name.value);
                    let resolved_export = crate::wasm_udf::validate_wasm_module(
                        &bytes,
                        requested,
                        &param_types,
                        &ret_ty,
                    )?;
                    return Ok(Bound::CreateFunction {
                        function: BoundFunctionDef {
                            name: name.clone(),
                            parameters: resolved_params,
                            return_type: Some(ret_ty),
                            return_kind: crate::catalog::FunctionReturnKind::Scalar,
                            language,
                            source: source.to_owned(),
                            wasm_bytes: Some(bytes),
                            wasm_export: Some(resolved_export),
                        },
                        or_replace,
                    });
                }
                let ret_ty_opt = ret_opt
                    .as_ref()
                    .map(|t| resolve_type(self.catalog, t, self.source))
                    .transpose()?;
                let return_type = if is_udf_block_source(source) {
                    let analyzed = analyze_procedure_body(
                        self.catalog,
                        source,
                        self.session,
                        self.tenant,
                        &resolved_params,
                    )?;
                    if analyzed.transaction.is_some() {
                        return Err(self.error(
                            name.span,
                            "scalar functions cannot contain `transaction {}` blocks",
                        ));
                    }
                    let Some(block) = &analyzed.block else {
                        return Err(self.error(
                            name.span,
                            "scalar function block must contain statements ending with `return`",
                        ));
                    };
                    if block.has_writes {
                        return Err(self.error(name.span, "scalar functions must be read-only"));
                    }
                    validate_udf_block_stmts(&block.statements, false, source, name.span)?;
                    match ret_ty_opt {
                        Some(dt) => Some(dt),
                        None => Some(first_return_type(&block.statements).ok_or_else(|| {
                            self.error(
                                name.span,
                                "procedural scalar function must declare `-> type` or contain `return <expr>`",
                            )
                        })?),
                    }
                } else if resolved_params.is_empty() && ret_ty_opt.is_none() {
                    // Legacy 0-argument expression function: allow referencing caller's columns.
                    let _ = crate::parser::parse_expression(source)?;
                    None
                } else {
                    let expr_ast = crate::parser::parse_expression(source)?;
                    let mut expr_analyzer = Analyzer::new(
                        self.catalog,
                        source,
                        self.session,
                        None,
                        self.tenant,
                        Some(&resolved_params),
                        TriggerScope::None,
                    );
                    let typed = expr_analyzer.expression(&expr_ast, &[])?;
                    if let Some(ref declared) = ret_ty_opt {
                        let _ = expr_analyzer.assignable(typed, declared, expr_ast.span)?;
                        Some(declared.clone())
                    } else {
                        Some(match typed.ty {
                            Type::Data(dt) => dt,
                            Type::Interval => DataType::I64,
                            Type::Null => DataType::Text,
                        })
                    }
                };
                Ok(Bound::CreateFunction {
                    function: BoundFunctionDef {
                        name: name.clone(),
                        parameters: resolved_params,
                        return_type,
                        return_kind: crate::catalog::FunctionReturnKind::Scalar,
                        language,
                        source: source.to_owned(),
                        wasm_bytes: None,
                        wasm_export: None,
                    },
                    or_replace,
                })
            }
        }
    }

    fn drop_function(
        &self,
        name: &Name,
        parameter_types: Option<&[crate::ast::TypeName]>,
        if_exists: bool,
    ) -> SpydResult<Bound> {
        let resolved_types = parameter_types
            .map(|types| {
                types
                    .iter()
                    .map(|t| resolve_type(self.catalog, t, self.source))
                    .collect::<SpydResult<Vec<DataType>>>()
            })
            .transpose()?;
        Ok(Bound::DropFunction {
            name: name.clone(),
            parameter_types: resolved_types,
            if_exists,
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn create_aggregate(
        &self,
        name: &Name,
        input_type: &crate::ast::TypeName,
        state_type: &crate::ast::TypeName,
        return_type: Option<&crate::ast::TypeName>,
        init_source: &str,
        step_source: &str,
        combine_source: Option<&str>,
        final_source: Option<&str>,
        or_replace: bool,
    ) -> SpydResult<Bound> {
        let input_dt = resolve_type(self.catalog, input_type, self.source)?;
        let state_dt = resolve_type(self.catalog, state_type, self.source)?;
        let return_dt = match return_type {
            Some(rt) => resolve_type(self.catalog, rt, self.source)?,
            None => state_dt.clone(),
        };
        let _ = compile_uda_expr(
            self.catalog,
            init_source,
            self.session,
            self.tenant,
            &[],
            &state_dt,
            name.span,
        )?;
        let step_params = [
            ProcedureParameter {
                mode: crate::catalog::ParameterMode::In,
                name: "state".to_owned(),
                data_type: state_dt.clone(),
            },
            ProcedureParameter {
                mode: crate::catalog::ParameterMode::In,
                name: "value".to_owned(),
                data_type: input_dt.clone(),
            },
        ];
        let _ = compile_uda_expr(
            self.catalog,
            step_source,
            self.session,
            self.tenant,
            &step_params,
            &state_dt,
            name.span,
        )?;
        if let Some(combine) = combine_source {
            let combine_params = [
                ProcedureParameter {
                    mode: crate::catalog::ParameterMode::In,
                    name: "left".to_owned(),
                    data_type: state_dt.clone(),
                },
                ProcedureParameter {
                    mode: crate::catalog::ParameterMode::In,
                    name: "right".to_owned(),
                    data_type: state_dt.clone(),
                },
            ];
            let _ = compile_uda_expr(
                self.catalog,
                combine,
                self.session,
                self.tenant,
                &combine_params,
                &state_dt,
                name.span,
            )?;
        }
        if let Some(final_src) = final_source {
            let final_params = [ProcedureParameter {
                mode: crate::catalog::ParameterMode::In,
                name: "state".to_owned(),
                data_type: state_dt.clone(),
            }];
            let _ = compile_uda_expr(
                self.catalog,
                final_src,
                self.session,
                self.tenant,
                &final_params,
                &return_dt,
                name.span,
            )?;
        }
        Ok(Bound::CreateAggregate {
            aggregate: BoundAggregateDef {
                name: name.clone(),
                input_type: input_dt,
                state_type: state_dt,
                return_type: return_dt,
                init_source: init_source.to_owned(),
                step_source: step_source.to_owned(),
                combine_source: combine_source.map(str::to_owned),
                final_source: final_source.map(str::to_owned),
            },
            or_replace,
        })
    }

    /// Analyze `create [or replace] procedure name(...) [security definer|invoker] as <source>`.
    fn create_procedure(
        &mut self,
        name: &Name,
        parameters: &[crate::ast::ProcedureParameterDefinition],
        security: AstProcedureSecurity,
        or_replace: bool,
        source: &str,
    ) -> SpydResult<Bound> {
        let security = match security {
            AstProcedureSecurity::Invoker => ProcedureSecurity::Invoker,
            AstProcedureSecurity::Definer => ProcedureSecurity::Definer,
        };
        let mut resolved: Vec<ProcedureParameter> = Vec::with_capacity(parameters.len());
        for parameter in parameters {
            if resolved
                .iter()
                .any(|known| known.name == parameter.name.value)
            {
                return Err(self.error(
                    parameter.name.span,
                    format!("the parameter `{}` appears twice", parameter.name.value),
                ));
            }
            let data_type = resolve_type(self.catalog, &parameter.data_type, self.source)?;
            resolved.push(ProcedureParameter {
                mode: parameter.mode,
                name: parameter.name.value.clone(),
                data_type,
            });
        }
        // Register the new procedure signature in a transient scratch catalog so
        // self-recursive `CALL self(...)` resolves cleanly during analysis.
        let scratch_catalog = if let Ok(change) = self.catalog.create_procedure(
            name,
            resolved.clone(),
            source,
            Vec::new(),
            "system",
            ProcedureSecurity::Invoker,
            None,
            true,
            self.source,
        ) {
            Some(change.catalog)
        } else {
            None
        };
        let analysis_catalog = scratch_catalog.as_ref().unwrap_or(self.catalog);
        let analyzed = analyze_procedure_body(
            analysis_catalog,
            source,
            self.session,
            self.tenant,
            &resolved,
        )?;
        let for_source = analyzed.for_loop.map(|for_loop| for_loop.source);
        let transaction = analyzed.transaction;
        let block = analyzed.block;
        let plan = analyzed.plan;
        let columns: Vec<StoredColumn> = plan
            .columns()
            .iter()
            .map(|column| StoredColumn {
                name: column.name.clone(),
                data_type: column.ty.data_type(),
                collation: column.collation,
            })
            .collect();
        Ok(Bound::CreateProcedure {
            name: name.clone(),
            parameters: resolved,
            source: source.to_owned(),
            security,
            or_replace,
            columns,
            plan,
            for_source,
            transaction,
            block,
        })
    }

    /// Analyze `call name(argument, ...)`.
    fn call_procedure(&mut self, name: &Name, arguments: &[Expression]) -> SpydResult<Bound> {
        let Some(procedure) = self.catalog.procedure(name).cloned() else {
            let schema = name.schema_name().unwrap_or(crate::catalog::DEFAULT_SCHEMA);
            let mut known: Vec<String> = self
                .catalog
                .security()
                .procedures
                .values()
                .filter(|procedure| procedure.schema == schema)
                .map(|procedure| procedure.name.clone())
                .collect();
            known.sort();
            return Err(self.error(
                name.span,
                format!(
                    "there is no procedure `{}`{}{}",
                    name.display(),
                    suggestion(&name.value, known.iter().map(String::as_str)),
                    self.schema_hint(schema)
                ),
            ));
        };
        let max_args = procedure.parameters.len();
        let min_args = procedure
            .parameters
            .iter()
            .rposition(|p| p.mode != crate::catalog::ParameterMode::Out)
            .map_or(0, |idx| idx + 1);
        if arguments.len() < min_args || arguments.len() > max_args {
            return Err(self.error(
                name.span,
                format!(
                    "the procedure `{}` takes {} argument(s), and this call gives {}",
                    name.display(),
                    procedure.parameters.len(),
                    arguments.len()
                ),
            ));
        }
        let mut bound = Vec::with_capacity(procedure.parameters.len());
        for (position, parameter) in procedure.parameters.iter().enumerate() {
            let Some(argument) = arguments.get(position) else {
                bound.push(Expr::Literal(Value::Null));
                continue;
            };
            let typed = self.expression(argument, &[])?;
            if contains_subquery(&typed.expr) {
                return Err(self.error(
                    argument.span,
                    "an argument of a procedure call cannot use a subquery",
                ));
            }
            if !procedure_argument_fits(&typed.ty, &parameter.data_type) {
                return Err(self.error(
                    argument.span,
                    format!(
                        "argument {} of the procedure `{}` is {}, and the parameter `{}` is {}",
                        position + 1,
                        name.display(),
                        typed.ty.name(),
                        parameter.name,
                        parameter.data_type
                    ),
                ));
            }
            bound.push(typed.expr);
        }
        let definer = if procedure.security == ProcedureSecurity::Definer {
            Some(crate::security::definer_session(&procedure, self.tenant)?)
        } else {
            None
        };
        let body_session = definer.as_ref().or(self.session);
        let ProcedureBodyAnalysis {
            plan,
            parameters,
            variables,
            repeat,
            for_loop,
            while_loop,
            transaction,
            block,
        } = analyze_procedure_body(
            self.catalog,
            &procedure.source,
            body_session,
            self.tenant,
            &procedure.parameters,
        )?;
        if block.is_none() {
            self.check_frozen_columns(name, "procedure", &procedure.columns, &plan)?;
        }
        Ok(Bound::CallProcedure {
            procedure,
            arguments: bound,
            plan,
            parameters,
            variables,
            repeat,
            for_loop,
            while_loop,
            transaction,
            block,
        })
    }

    /// Analyze `create trigger name after insert on collection as <source>`.
    ///
    /// A trigger that writes to the collection that fires it would fire
    /// itself, so that definition is refused here. Mutual recursion between
    /// triggers is bounded when the trigger runs.
    fn create_trigger(
        &mut self,
        name: &Name,
        collection: &Name,
        action: TriggerAction,
        timing: AstTriggerTiming,
        for_each_row: bool,
        source: &str,
    ) -> SpydResult<Bound> {
        let target = self.collection(collection)?;
        let event = match action {
            TriggerAction::Insert => TriggerEvent::Insert,
            TriggerAction::Update => TriggerEvent::Update,
            TriggerAction::Delete => TriggerEvent::Delete,
        };
        let timing = match timing {
            AstTriggerTiming::Before => TriggerTiming::Before,
            AstTriggerTiming::After => TriggerTiming::After,
        };
        let level = if for_each_row {
            TriggerLevel::Row
        } else {
            TriggerLevel::Statement
        };
        let trigger_scope = if for_each_row {
            TriggerScope::Row {
                event,
                collection: target.as_ref(),
            }
        } else {
            TriggerScope::Statement
        };
        let body = analyze_trigger_body(
            self.catalog,
            source,
            self.session,
            self.tenant,
            trigger_scope,
        )?;
        let body_collection = match &body {
            TriggerBody::Write(write) => match write.as_ref() {
                Bound::Insert(insert) => Some(&insert.collection),
                Bound::Update(update) => Some(&update.collection),
                Bound::Delete(delete) => Some(&delete.collection),
                Bound::Merge(merge) => Some(&merge.collection),
                _ => unreachable!("the trigger body was checked to write rows"),
            },
            TriggerBody::Set { .. } => None,
        };
        if let Some(body_collection) = body_collection
            && body_collection.id == target.id
        {
            return Err(self.error(
                collection.span,
                format!(
                    "the trigger `{}` cannot write to the collection that fires it",
                    name.display()
                ),
            ));
        }
        if matches!(&body, TriggerBody::Set { .. })
            && (timing != TriggerTiming::Before
                || level != TriggerLevel::Row
                || !matches!(event, TriggerEvent::Insert | TriggerEvent::Update))
        {
            return Err(self.error(
                collection.span,
                "a trigger body that changes `new` must be a `before insert` or \
                 `before update` row trigger",
            ));
        }
        Ok(Bound::CreateTrigger {
            name: name.clone(),
            collection: collection.clone(),
            source: source.to_owned(),
            event,
            timing,
            level,
            body: Box::new(body),
        })
    }

    fn query_statement(&mut self, query: &Query) -> SpydResult<Bound> {
        if let Source::System(span) = &query.source {
            return self.system(query, *span);
        }
        // A write is the last operation of its pipeline, apart from what it
        // returns and the consistency it asks for.
        let write = query.operations.iter().position(|operation| {
            matches!(
                operation.kind,
                OperationKind::Insert { .. }
                    | OperationKind::Upsert { .. }
                    | OperationKind::Set(_)
                    | OperationKind::Delete
            )
        });
        let Some(write) = write else {
            let plan = self.pipeline(query)?;
            return Ok(Bound::Query(plan));
        };
        self.within_ctes(&query.ctes, |analyzer| {
            analyzer.write_statement(query, write)
        })
    }

    fn system(&self, query: &Query, span: Span) -> SpydResult<Bound> {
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
                [target] if target.value == "collations" => SystemReport::Collations,
                [target] if target.value == "partitions" => SystemReport::Partitions,
                [target] if target.value == "catalog" => SystemReport::Catalog,
                [target] if target.value == "security" => SystemReport::Security,
                [target] if target.value == "indexes" => SystemReport::Indexes,
                [target] if target.value == "access" => SystemReport::Access,
                [target] if target.value == "change_streams" => SystemReport::ChangeStreams,
                [target] if target.value == "ilm" || target.value == "data_streams" => {
                    SystemReport::DataStreams
                }
                [target] if target.value == "transforms" => SystemReport::Transforms,
                [target] if target.value == "pipelines" => SystemReport::Pipelines,
                [target] if target.value == "stream_jobs" || target.value == "jobs" => {
                    SystemReport::StreamJobs
                }
                [target] if target.value == "all" => SystemReport::All,
                [kind, name] if kind.value == "collection" => {
                    let Some(collection) = self.catalog.collection(name) else {
                        return Err(self.error(
                            name.span,
                            format!("there is no collection `{}`", name.display()),
                        ));
                    };
                    SystemReport::Collection {
                        schema: collection.schema.clone(),
                        name: collection.name.clone(),
                    }
                }
                _ => {
                    return Err(self.error(
                        operation.span,
                        "the reports are buffer_pool, wal, storage, collections, collations, \
                         partitions, catalog, security, indexes, access, change_streams, ilm, transforms, pipelines, stream_jobs, all, \
                         and collection <name>",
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
    fn pipeline(&mut self, query: &Query) -> SpydResult<Plan> {
        self.within_ctes(&query.ctes, |analyzer| analyzer.pipeline_body(query))
    }

    /// Analyze `body` with the common table expressions of a `with` block in
    /// scope.
    fn within_ctes<T>(
        &mut self,
        ctes: &[ast::Cte],
        body: impl FnOnce(&mut Self) -> SpydResult<T>,
    ) -> SpydResult<T> {
        self.declare_ctes(ctes)?;
        let result = body(self);
        if !ctes.is_empty() {
            self.ctes.pop();
        }
        result
    }

    fn pipeline_body(&mut self, query: &Query) -> SpydResult<Plan> {
        let plan = self.source_plan(&query.source)?;
        self.operations(plan, &query.operations)
    }

    /// Apply the operations of a pipeline to the plan of its source.
    fn operations(&mut self, mut plan: Plan, operations: &[Operation]) -> SpydResult<Plan> {
        let mut operations = operations.iter().peekable();
        while let Some(operation) = operations.next() {
            // `group by` names the keys of the `agg` that follows it.
            if let OperationKind::Group(keys) = &operation.kind
                && let Some(next) = operations.peek()
                && let OperationKind::Aggregate { aggregates, by } = &next.kind
            {
                if let Some(extra) = by.first() {
                    return Err(self.error(
                        extra.span(),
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

    /// Make the common table expressions of a `with` block available to the
    /// pipeline that reads them.
    ///
    /// Each definition is analyzed before the block is complete, with only
    /// the definitions written before it in scope. A name that a definition
    /// does not see is therefore refused, whether it names the definition
    /// itself or one that is written later. Every definition is analyzed
    /// once, and its plan is used wherever the name is read.
    fn declare_ctes(&mut self, ctes: &[ast::Cte]) -> SpydResult<()> {
        if ctes.is_empty() {
            return Ok(());
        }
        for (index, cte) in ctes.iter().enumerate() {
            if ctes[..index]
                .iter()
                .any(|earlier| earlier.name.value == cte.name.value)
            {
                return Err(self.error(
                    cte.name.span,
                    format!(
                        "the common table expression `{}` is named twice; give each one its own \
                         name",
                        cte.name.value
                    ),
                ));
            }
        }
        if self.cte_depth >= MAX_CTE_DEPTH {
            return Err(self.error(
                ctes[0].name.span,
                format!(
                    "the common table expressions nest deeper than the {MAX_CTE_DEPTH} levels that \
                     they may"
                ),
            ));
        }
        self.cte_depth += 1;
        let result = self.define_ctes(ctes);
        self.cte_depth -= 1;
        result
    }

    fn define_ctes(&mut self, ctes: &[ast::Cte]) -> SpydResult<()> {
        // The scope holds every definition from the start, but a definition
        // only reads the ones before it, and the pipeline reads them all.
        self.ctes.push(CteScope {
            entries: Vec::with_capacity(ctes.len()),
            visible: 0,
        });
        let mut failure = None;
        for (index, cte) in ctes.iter().enumerate() {
            let depth = self.cte_depth;
            let outer = std::mem::take(&mut self.outer_scopes);
            let frame = std::mem::take(&mut self.subquery_frames);
            self.defining.push(Defining {
                name: cte.name.value.clone(),
                recursive: cte.recursive,
            });
            // A definition of a `with recursive` block is recursive only when
            // it reads its own name; the other definitions of the block, and
            // the ones that name a union of their own, are ordinary.
            let recursive = cte.recursive && reads_name(&cte.query, &cte.name.value);
            let plan = if recursive {
                self.recursive_cte(cte)
            } else {
                self.pipeline(&cte.query)
            };
            self.defining.pop();
            self.outer_scopes = outer;
            self.subquery_frames = frame;
            self.cte_depth = depth;
            match plan {
                Ok(plan) => {
                    let scope = self.ctes.last_mut().expect("the scope was pushed");
                    scope.entries.push(CteEntry {
                        name: cte.name.value.clone(),
                        plan,
                    });
                    scope.visible = index + 1;
                }
                Err(error) => {
                    failure = Some(error);
                    break;
                }
            }
        }
        match failure {
            Some(error) => {
                self.ctes.pop();
                Err(error)
            }
            None => {
                if let Some(scope) = self.ctes.last_mut() {
                    scope.visible = ctes.len();
                }
                Ok(())
            }
        }
    }

    /// The plan of the common table expression that `name` reads, when one
    /// of the visible blocks defines it.
    fn cte_plan(&self, name: &Name) -> SpydResult<Option<Plan>> {
        for scope in self.ctes.iter().rev() {
            if let Some(entry) = scope.entries[..scope.visible]
                .iter()
                .find(|entry| entry.name == name.value)
            {
                return Ok(Some(entry.plan.clone()));
            }
        }
        for scope in self.ctes.iter().rev() {
            if scope.entries.iter().any(|entry| entry.name == name.value) {
                return Err(self.error(
                    name.span,
                    format!(
                        "the common table expression `{}` is not visible here: a definition reads \
                         only the ones written before it, and not itself",
                        name.value
                    ),
                ));
            }
        }
        Ok(None)
    }

    /// The plan of a definition of a `with recursive` block.
    ///
    /// The shape that is supported is `base | union [all] (<name> | ...)`:
    /// the base term is the pipeline before the union, and the recursive term
    /// starts from the rows that the definition produced in the round before
    /// and may continue with any operation. The term reads those rows once,
    /// so the definition is a single fixed point rather than a join of one
    /// round with itself. `union` drops a row that an earlier round produced,
    /// which lets a definition that returns to a row it already has end, and
    /// `union all` keeps every row and relies on the term to stop.
    fn recursive_cte(&mut self, cte: &ast::Cte) -> SpydResult<Plan> {
        let query = cte.query.as_ref();
        let name = &cte.name.value;
        let Some(last) = query.operations.len().checked_sub(1) else {
            return Err(self.error(
                cte.span,
                format!(
                    "the recursive common table expression `{name}` has no `union`; it is written \
                     `with recursive {name} as (<base> | union all ({name} | ...))`"
                ),
            ));
        };
        let OperationKind::SetOperation { operator, source } = &query.operations[last].kind else {
            let continued = query.operations.iter().find(|operation| {
                matches!(
                    operation.kind,
                    OperationKind::SetOperation {
                        operator: SetOperator::Union | SetOperator::UnionAll,
                        ..
                    }
                )
            });
            if let Some(operation) = continued {
                return Err(self.error(
                    operation.span,
                    format!(
                        "the `union` that continues the recursion of `{name}` must be the last \
                         operation of its definition; apply further operations where `{name}` is \
                         read"
                    ),
                ));
            }
            return Err(self.error(
                cte.span,
                format!(
                    "the recursive common table expression `{name}` has no `union`; it is written \
                     `with recursive {name} as (<base> | union all ({name} | ...))`"
                ),
            ));
        };
        let distinct = match operator {
            SetOperator::UnionAll => false,
            SetOperator::Union => true,
            other => {
                return Err(self.error(
                    query.operations[last].span,
                    format!(
                        "a recursive common table expression adds its rows with `union` or `union \
                         all`, not `{}`",
                        set_operator_name(*other)
                    ),
                ));
            }
        };
        let base_query = Query {
            ctes: query.ctes.clone(),
            source: query.source.clone(),
            operations: query.operations[..last].to_vec(),
            span: query.span,
        };
        self.within_ctes(&query.ctes, |analyzer| {
            let base = analyzer.pipeline_body(&base_query)?;
            let columns = base.columns().to_vec();
            let id = analyzer.recursive_serial.get();
            analyzer.recursive_serial.set(id.saturating_add(1));
            let frame = RecursiveFrame {
                name: name.clone(),
                id,
                columns: columns.clone(),
            };
            let step = analyzer
                .with_recursive_frame(frame, |analyzer| analyzer.recursive_term(source, name))?;
            // The term reads the rows of the previous round once. A plan
            // that reads them twice would be a join of the round with
            // itself, which is not a fixed point.
            match step.work_tables(id) {
                0 => {
                    return Err(analyzer.error(
                        source_span(source),
                        format!(
                            "the term on the right of the `union` of `{name}` does not read \
                             `{name}`; that term continues the recursion, as in \
                             `union all ({name} | ...)`"
                        ),
                    ));
                }
                1 => {}
                references => {
                    return Err(analyzer.error(
                        source_span(source),
                        format!(
                            "the term on the right of the `union` of `{name}` reads `{name}` \
                             {references} times; the recursive term may read it once"
                        ),
                    ));
                }
            }
            if columns.len() != step.columns().len() {
                return Err(analyzer.error(
                    cte.span,
                    format!(
                        "the base term of `{name}` has {} fields and its recursive term has {}; \
                         pick the same fields on both",
                        columns.len(),
                        step.columns().len()
                    ),
                ));
            }
            for (left, right) in columns.iter().zip(step.columns()) {
                if !comparable(&left.ty, &right.ty) {
                    return Err(analyzer.error(
                        cte.span,
                        format!(
                            "`{}` is {} in the base term of `{name}` and {} in its recursive term",
                            left.name,
                            left.ty.name(),
                            right.ty.name()
                        ),
                    ));
                }
                // A round converts its rows to the types of the base term, so
                // the two have to be types that a cast can convert.
                if left.ty != right.ty && !matches!(left.ty, Type::Data(_)) {
                    return Err(analyzer.error(
                        cte.span,
                        format!(
                            "`{}` is {} in the base term of `{name}` and {} in its recursive \
                             term; cast one of them so that the two agree",
                            left.name,
                            left.ty.name(),
                            right.ty.name()
                        ),
                    ));
                }
            }
            // A round produces the types of the base term: those rows are
            // what the round after it reads.
            let targets: Vec<Type> = columns.iter().map(|column| column.ty.clone()).collect();
            let step = coerce_plan(step, &targets);
            Ok(Plan::Recursive {
                name: name.clone(),
                working: id,
                base: Box::new(base),
                step: Box::new(step),
                distinct,
                columns,
            })
        })
    }

    /// Analyze the recursive term of a definition: `name`, or `(name | ...)`.
    fn recursive_term(&mut self, source: &Source, name: &str) -> SpydResult<Plan> {
        match source {
            Source::Collection(collection) if collection.value == name => {
                let frame = self
                    .recursive
                    .last()
                    .expect("a recursive term is analyzed inside its frame");
                Ok(Plan::WorkingTable {
                    recursive: frame.id,
                    columns: frame.columns.clone(),
                })
            }
            Source::Subquery(query) => self.within_ctes(&query.ctes, |analyzer| {
                let input = analyzer.recursive_term(&query.source, name)?;
                analyzer.operations(input, &query.operations)
            }),
            other => Err(self.error(
                source_span(other),
                format!(
                    "the term on the right of the `union` of `{name}` must read `{name}` as its \
                     source, as in `union all ({name} | ...)`"
                ),
            )),
        }
    }

    /// Analyze `body` with the work table of `frame` in scope.
    fn with_recursive_frame<T>(
        &mut self,
        frame: RecursiveFrame,
        body: impl FnOnce(&mut Self) -> SpydResult<T>,
    ) -> SpydResult<T> {
        self.recursive.push(frame);
        let result = body(self);
        self.recursive.pop();
        result
    }

    fn join(
        &mut self,
        left: Plan,
        kind: crate::ast::JoinKind,
        source: &Source,
        alias: Option<&Name>,
        condition: Option<&Expression>,
        span: Span,
    ) -> SpydResult<Plan> {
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
                expressions: (0..right_columns.len())
                    .map(|position| column_ref(&right_columns, position))
                    .collect(),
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
            equal = equalities(condition, width);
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
    ///
    /// Every item of the grouping either names a key that every grouping set
    /// holds, or offers a choice of keys: `rollup`, `cube`, and `grouping
    /// sets`. The sets that the items combine into decide the rows that the
    /// grouping produces: one row per group of each set, with null in the
    /// keys that the set leaves out.
    fn aggregate(
        &mut self,
        plan: Plan,
        keys: &[ast::GroupingItem],
        aggregates: &[ast::Projection],
        span: Span,
    ) -> SpydResult<Plan> {
        let input = plan.columns().to_vec();
        let mut group: Vec<Expr> = Vec::new();
        let mut scope: Vec<Column> = Vec::new();
        let mut known: HashMap<String, usize> = HashMap::new();
        // The keys that every grouping set starts with: nothing, and then the
        // keys that the items of the grouping add, one item at a time.
        let mut sets: Vec<Vec<usize>> = vec![Vec::new()];
        for item in keys {
            let alternatives =
                self.grouping_alternatives(item, &input, &mut group, &mut scope, &mut known)?;
            let combined = match combine_grouping_sets(&sets, &alternatives) {
                Ok(combined) => combined,
                Err(count) => {
                    return Err(self.error(
                        item.span(),
                        format!(
                            "the grouping produces {count} grouping sets, more than the \
                             {MAX_GROUPING_SETS} that one grouping may have; group by fewer keys, \
                             and use `rollup` rather than `cube` where the prefixes are enough"
                        ),
                    ));
                }
            };
            sets = combined;
        }
        // One set that holds every key is the ordinary grouping, which runs
        // through the fast path of a single pass over the rows.
        let sets = if sets.len() == 1 && sets[0].len() == group.len() {
            GroupingSets::All
        } else {
            GroupingSets::Sets(sets)
        };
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
            sets,
            aggregates: lifted,
            columns: columns.clone(),
        };

        let mut expressions: Vec<Expr> = (0..scope.len())
            .map(|position| column_ref(&scope, position))
            .collect();
        let mut out = scope;
        for (projection, expression) in rewritten {
            let typed = self.expression(&expression, &columns).map_err(|error| {
                match &error {
                    spyd_core::SpydError::Query(spyd_core::error::QueryError::TypeError(message))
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
                collation: typed.expr.collation(),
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

    /// The grouping sets that one item of a grouping offers, as positions in
    /// the keys that the grouping holds at this point. An item that names one
    /// key offers one set holding it; the others offer a choice.
    fn grouping_alternatives(
        &mut self,
        item: &ast::GroupingItem,
        input: &[Column],
        group: &mut Vec<Expr>,
        scope: &mut Vec<Column>,
        known: &mut HashMap<String, usize>,
    ) -> SpydResult<Vec<Vec<usize>>> {
        match item {
            ast::GroupingItem::Key(key) => {
                let position = self.group_key_position(key, input, group, scope, known)?;
                Ok(vec![vec![position]])
            }
            ast::GroupingItem::Rollup(keys) => {
                let mut positions = Vec::with_capacity(keys.len());
                for key in keys {
                    positions.push(self.group_key_position(key, input, group, scope, known)?);
                }
                // `rollup` of n keys always fits: n + 1 sets, and every key of
                // the list is checked against the bound when it is read.
                let mut sets = Vec::with_capacity(positions.len() + 1);
                for length in (0..=positions.len()).rev() {
                    sets.push(positions[..length].to_vec());
                }
                Ok(sets)
            }
            ast::GroupingItem::Cube(keys) => {
                let count = 1u128 << keys.len().min(127);
                if keys.len() > 127 || count > MAX_GROUPING_SETS as u128 {
                    return Err(self.error(
                        item.span(),
                        format!(
                            "`cube` of {} keys produces {} grouping sets, more than the \
                             {MAX_GROUPING_SETS} that one grouping may have; group by fewer keys, \
                             or use `rollup` when the prefixes are enough",
                            keys.len(),
                            if keys.len() > 127 {
                                format!("2^{}", keys.len())
                            } else {
                                count.to_string()
                            }
                        ),
                    ));
                }
                let mut positions = Vec::with_capacity(keys.len());
                for key in keys {
                    positions.push(self.group_key_position(key, input, group, scope, known)?);
                }
                // The combinations are written from the one that holds every
                // key to the empty one, so that the last key varies fastest:
                // `cube (a, b)` produces `(a, b)`, `(a)`, `(b)`, and `()`.
                let mut sets = Vec::with_capacity(1 << positions.len());
                for mask in (0..1usize << positions.len()).rev() {
                    sets.push(
                        positions
                            .iter()
                            .enumerate()
                            .filter(|(index, _)| mask & (1 << index) != 0)
                            .map(|(_, position)| *position)
                            .collect(),
                    );
                }
                Ok(sets)
            }
            ast::GroupingItem::Sets(named) => {
                if named.len() > MAX_GROUPING_SETS {
                    return Err(self.error(
                        item.span(),
                        format!(
                            "`grouping sets` names {} sets, more than the {MAX_GROUPING_SETS} that \
                             one grouping may have; group the rows with fewer sets",
                            named.len()
                        ),
                    ));
                }
                let mut alternatives = Vec::with_capacity(named.len());
                for set in named {
                    let mut positions = Vec::with_capacity(set.len());
                    for key in set {
                        positions.push(self.group_key_position(key, input, group, scope, known)?);
                    }
                    alternatives.push(positions);
                }
                Ok(alternatives)
            }
        }
    }

    /// The position that `key` groups by, in the keys that the grouping holds.
    ///
    /// A key that is written again, because another grouping set of the same
    /// grouping names it, keeps the position that it already holds: it is one
    /// key, with one value in every row and one output column.
    fn group_key_position(
        &mut self,
        key: &ast::Projection,
        input: &[Column],
        group: &mut Vec<Expr>,
        scope: &mut Vec<Column>,
        known: &mut HashMap<String, usize>,
    ) -> SpydResult<usize> {
        let typed = self.expression(&key.expression, input)?;
        let identity = key_identity(&typed.expr);
        if let Some(position) = known.get(&identity) {
            return Ok(*position);
        }
        let qualifier = match (&typed.expr, &key.alias) {
            (Expr::Column { position, .. }, None) => input[*position].qualifier.clone(),
            _ => None,
        };
        let collation = typed.expr.collation();
        scope.push(Column {
            name: self.output_name(key, input),
            qualifier,
            encrypted: uses_encrypted(&typed.expr, input),
            collation,
            ty: typed.ty,
        });
        group.push(typed.expr);
        let position = group.len() - 1;
        known.insert(identity, position);
        Ok(position)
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
    ) -> SpydResult<()> {
        if let ExpressionKind::Call {
            name,
            arguments,
            distinct,
            star,
            over: None,
        } = &expression.kind
        {
            let word = name.value.to_ascii_lowercase();
            let kind = match word.as_str() {
                "count" => Some(crate::plan::AggregateKind::Exact(
                    crate::plan::AggregateFunction::Count,
                )),
                "sum" => Some(crate::plan::AggregateKind::Exact(
                    crate::plan::AggregateFunction::Sum,
                )),
                "avg" => Some(crate::plan::AggregateKind::Exact(
                    crate::plan::AggregateFunction::Avg,
                )),
                "min" => Some(crate::plan::AggregateKind::Exact(
                    crate::plan::AggregateFunction::Min,
                )),
                "max" => Some(crate::plan::AggregateKind::Exact(
                    crate::plan::AggregateFunction::Max,
                )),
                "ml_train" => Some(crate::plan::AggregateKind::MlTrain {
                    neighbours: self.neighbours_count(arguments, expression.span)?,
                }),
                "approx_count_distinct" => Some(crate::plan::AggregateKind::ApproxCountDistinct),
                "approx_percentile" => Some(crate::plan::AggregateKind::ApproxPercentile {
                    fraction: self.percentile_fraction(arguments, expression.span)?,
                }),
                _ => None,
            };
            if let Some(kind) = kind {
                if inside {
                    return Err(self.error(
                        expression.span,
                        "an aggregate cannot hold another aggregate",
                    ));
                }
                let (aggregate, ty) = self.aggregate_call(
                    kind,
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
                    collation: Collation::Binary,
                    ty,
                });
                expression.kind = ExpressionKind::Field(vec![Name::new(column, expression.span)]);
                return Ok(());
            }
            if let Some(uda_schema) = self.catalog.aggregate(name).cloned() {
                if inside {
                    return Err(self.error(
                        expression.span,
                        "an aggregate cannot hold another aggregate",
                    ));
                }
                let (aggregate, ty) = self.user_aggregate_call(
                    &uda_schema,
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
                    collation: Collation::Binary,
                    ty,
                });
                expression.kind = ExpressionKind::Field(vec![Name::new(column, expression.span)]);
                return Ok(());
            }
        }
        for child in expression.children_mut() {
            self.lift_aggregates(child, input, lifted, hidden, inside)?;
        }
        Ok(())
    }

    fn user_aggregate_call(
        &mut self,
        uda: &crate::catalog::AggregateSchema,
        arguments: &[Expression],
        distinct: bool,
        star: bool,
        input: &[Column],
        span: Span,
    ) -> SpydResult<(crate::plan::Aggregate, Type)> {
        if star {
            return Err(self.error(
                span,
                format!(
                    "`{}(*)` is not valid for a user-defined aggregate",
                    uda.name
                ),
            ));
        }
        let [arg_ast] = arguments else {
            return Err(self.error(
                span,
                format!("user aggregate `{}` takes 1 argument", uda.name),
            ));
        };
        let mut arg_copy = arg_ast.clone();
        let (mut scratch, mut columns) = (Vec::new(), Vec::new());
        self.lift_aggregates(&mut arg_copy, input, &mut scratch, &mut columns, true)?;
        let typed = self.expression(&arg_copy, input)?;
        if uses_encrypted(&typed.expr, input) {
            return Err(self.error(
                span,
                "an encrypted field cannot be passed to a user-defined aggregate",
            ));
        }
        let arg_expr = if matches!(typed.ty, Type::Null) {
            typed.expr
        } else {
            let arg_dt = typed.ty.data_type();
            if arg_dt == uda.input_type {
                typed.expr
            } else {
                self.assignable(typed, &uda.input_type, arg_ast.span)?
            }
        };

        let init = compile_uda_expr(
            self.catalog,
            &uda.init_source,
            self.session,
            self.tenant,
            &[],
            &uda.state_type,
            span,
        )?;
        let step_params = [
            ProcedureParameter {
                mode: crate::catalog::ParameterMode::In,
                name: "state".to_owned(),
                data_type: uda.state_type.clone(),
            },
            ProcedureParameter {
                mode: crate::catalog::ParameterMode::In,
                name: "value".to_owned(),
                data_type: uda.input_type.clone(),
            },
        ];
        let step = compile_uda_expr(
            self.catalog,
            &uda.step_source,
            self.session,
            self.tenant,
            &step_params,
            &uda.state_type,
            span,
        )?;
        let combine = uda
            .combine_source
            .as_ref()
            .map(|src| {
                let combine_params = [
                    ProcedureParameter {
                        mode: crate::catalog::ParameterMode::In,
                        name: "left".to_owned(),
                        data_type: uda.state_type.clone(),
                    },
                    ProcedureParameter {
                        mode: crate::catalog::ParameterMode::In,
                        name: "right".to_owned(),
                        data_type: uda.state_type.clone(),
                    },
                ];
                compile_uda_expr(
                    self.catalog,
                    src,
                    self.session,
                    self.tenant,
                    &combine_params,
                    &uda.state_type,
                    span,
                )
            })
            .transpose()?;
        let finalize = uda
            .final_source
            .as_ref()
            .map(|src| {
                let final_params = [ProcedureParameter {
                    mode: crate::catalog::ParameterMode::In,
                    name: "state".to_owned(),
                    data_type: uda.state_type.clone(),
                }];
                compile_uda_expr(
                    self.catalog,
                    src,
                    self.session,
                    self.tenant,
                    &final_params,
                    &uda.return_type,
                    span,
                )
            })
            .transpose()?;

        let compiled = Arc::new(crate::udf_exec::CompiledUserAggregate {
            name: uda.name.clone(),
            input_type: uda.input_type.clone(),
            state_type: uda.state_type.clone(),
            return_type: uda.return_type.clone(),
            init,
            step,
            combine,
            finalize,
        });
        Ok((
            crate::plan::Aggregate {
                kind: crate::plan::AggregateKind::UserDefined,
                argument: Some(arg_expr),
                distinct,
                output: uda.return_type.clone(),
                user_defined: Some(compiled),
            },
            Type::Data(uda.return_type.clone()),
        ))
    }

    #[allow(clippy::too_many_arguments)]
    fn aggregate_call(
        &mut self,
        kind: crate::plan::AggregateKind,
        word: &str,
        arguments: &[Expression],
        distinct: bool,
        star: bool,
        input: &[Column],
        span: Span,
    ) -> SpydResult<(crate::plan::Aggregate, Type)> {
        use crate::plan::AggregateFunction as F;
        use crate::plan::AggregateKind as K;
        if star && kind != K::Exact(F::Count) {
            return Err(self.error(
                span,
                format!("`{word}(*)` means nothing; count(*) counts rows"),
            ));
        }
        // An approximate percentile names its fraction beside its value, which
        // [`Analyzer::percentile_fraction`] has already read and checked, and a
        // fit names its `k` beside its field, which
        // [`Analyzer::neighbours_count`] has. Every other aggregate reads one
        // value, and `count()` reads none.
        let values = match kind {
            K::ApproxPercentile { .. } | K::MlTrain { .. } => arguments.get(..1).unwrap_or(&[]),
            _ => arguments,
        };
        let argument = match (kind, values) {
            (K::Exact(F::Count), []) => None,
            (_, [argument]) => {
                // An aggregate inside an aggregate's argument is refused.
                let mut argument = argument.clone();
                let (mut scratch, mut columns) = (Vec::new(), Vec::new());
                self.lift_aggregates(&mut argument, input, &mut scratch, &mut columns, true)?;
                Some(self.expression(&argument, input)?)
            }
            _ => return Err(self.error(span, format!("`{word}` takes one value"))),
        };
        if distinct && !matches!(kind, K::Exact(_)) {
            return Err(self.error(
                span,
                format!("`{word}` keeps one value of each already; drop `distinct`"),
            ));
        }
        if matches!(
            kind,
            K::Exact(F::Min | F::Max | F::Sum | F::Avg) | K::ApproxPercentile { .. }
        ) && argument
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
        let (output, ty) = match kind {
            K::Exact(F::Count) => (DataType::U64, Type::Data(DataType::U64)),
            // A model is fitted over a vector field — the target and then the
            // features — and answers its JSON form, as text.
            K::MlTrain { .. } => {
                let ty = argument.as_ref().expect("one field").ty.clone();
                if !matches!(ty, Type::Data(DataType::Vector { .. })) {
                    return Err(self.error(
                        span,
                        format!(
                            "`ml_train` fits a model to a vector field, and this is {}",
                            ty.name()
                        ),
                    ));
                }
                (DataType::Text, Type::Data(DataType::Text))
            }
            K::Exact(F::Min | F::Max) => {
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
            K::Exact(function @ (F::Sum | F::Avg)) => {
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
            // The sketch counts values, so its answer is a count whatever the
            // values are: no ordered or numeric input is needed, and an
            // encrypted field is fine, exactly as `count(distinct ...)` is.
            K::ApproxCountDistinct => (DataType::U64, Type::Data(DataType::U64)),
            K::ApproxPercentile { .. } => {
                let ty = argument.as_ref().expect("one argument").ty.clone();
                if !ty.is_numeric() && ty != Type::Null {
                    return Err(self.error(
                        span,
                        format!("`{word}` reads numbers, and this is {}", ty.name()),
                    ));
                }
                (DataType::F64, Type::Data(DataType::F64))
            }
            K::UserDefined => {
                unreachable!("user-defined aggregates route through Analyzer::user_aggregate_call")
            }
        };
        Ok((
            crate::plan::Aggregate {
                kind,
                argument: argument.map(|typed| typed.expr),
                distinct,
                output,
                user_defined: None,
            },
            ty,
        ))
    }

    /// The fraction of an approximate percentile, which is a number between 0
    /// and 1 written in the statement.
    ///
    /// The fraction decides where in the order the answer lies, so it is read
    /// once, when the statement is analyzed, rather than for every row: a
    /// parameter or a field would change it from group to group, and the
    /// digest of a group is built for one fraction.
    /// The `k` of `ml_train`, when the statement names one.
    ///
    /// `ml_train(field)` fits a regression, or a classification when the
    /// aggregate's output is boolean. `ml_train(field, k)` fits a
    /// nearest-neighbours model that reads `k` rows instead.
    fn neighbours_count(&self, arguments: &[Expression], span: Span) -> SpydResult<Option<usize>> {
        let [_, k] = arguments else {
            if arguments.len() > 1 {
                return Err(self.error(
                    span,
                    "`ml_train` takes a vector field and, optionally, how many rows a \
                     nearest-neighbours model reads",
                ));
            }
            return Ok(None);
        };
        let count = match &k.kind {
            ExpressionKind::Literal(Literal::Integer(value)) => *value,
            _ => {
                return Err(self.error(
                    k.span,
                    "the number of rows a nearest-neighbours model reads is a whole number \
                     written in place, so `ml_train(field, 3)` reads the three nearest rows",
                ));
            }
        };
        if count < 1 {
            return Err(self.error(k.span, "a nearest-neighbours model reads at least one row"));
        }
        Ok(Some(count as usize))
    }

    fn percentile_fraction(&self, arguments: &[Expression], span: Span) -> SpydResult<f64> {
        let [_, fraction] = arguments else {
            return Err(self.error(span, "`approx_percentile` takes a value and a fraction"));
        };
        let number = match &fraction.kind {
            ExpressionKind::Literal(Literal::Integer(value)) => *value as f64,
            ExpressionKind::Literal(Literal::Number(text)) => {
                text.parse::<f64>().map_err(|_| {
                    self.error(fraction.span, "the fraction is a number between 0 and 1")
                })?
            }
            _ => {
                return Err(self.error(
                    fraction.span,
                    "the fraction is a number between 0 and 1, written in place: 0 is the smallest \
                     value, 0.5 the median, and 1 the largest",
                ));
            }
        };
        if !(0.0..=1.0).contains(&number) {
            return Err(self.error(
                fraction.span,
                "the fraction is a number between 0 and 1: 0 is the smallest value, 0.5 the median, \
                 and 1 the largest",
            ));
        }
        Ok(number)
    }

    /// Turn `window` projections into a window plan.
    fn window(
        &mut self,
        plan: Plan,
        projections: &[ast::Projection],
        span: Span,
    ) -> SpydResult<Plan> {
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
                    collation: typed.expr.collation(),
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
                collation: Collation::Binary,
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
    ) -> SpydResult<(WindowKind, Vec<Expr>, DataType)> {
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
                    crate::plan::AggregateKind::Exact(function),
                    word,
                    arguments,
                    false,
                    star,
                    input,
                    span,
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
    ) -> SpydResult<Frame> {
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
    ) -> SpydResult<FrameEdge> {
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

    /// Compile the field masks that apply to `collection` for this session.
    fn policy_masks(&self, collection: &CollectionSchema) -> SpydResult<Vec<(usize, Expr)>> {
        let Some(session) = self.session else {
            return Ok(Vec::new());
        };
        if session.is_system() {
            return Ok(Vec::new());
        }
        let policies: Vec<_> = self.catalog.policies_for(collection).cloned().collect();
        let mut masks = Vec::new();
        for policy in policies {
            for mask in &policy.masks {
                if !mask.roles.is_empty()
                    && !mask.roles.iter().any(|role| session.roles().contains(role))
                {
                    continue;
                }
                let Some(field) = collection.field(&mask.field) else {
                    return Err(SpydError::Corruption(format!(
                        "the policy `{}` masks a field that `{}` does not have",
                        policy.name, collection.name
                    )));
                };
                let position = field_position(collection, field.id);
                let expression = analyze_mask_expression(
                    self.catalog,
                    collection,
                    &policy.name,
                    &mask.expression,
                    session,
                )?;
                masks.push((position, expression));
            }
        }
        Ok(masks)
    }

    /// Attach the row policies that apply to `session` to a scan.
    fn secure_scan(&mut self, plan: Plan) -> SpydResult<Plan> {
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
            .policies_for(&scan.collection)
            .cloned()
            .collect();
        let rules: Vec<_> = self.catalog.rule_policies().cloned().collect();
        if policies.is_empty() && rules.is_empty() {
            return Ok(Plan::Scan(scan));
        }

        let mut include = None;
        let mut exclude = None;
        let mut audit_rules = Vec::new();
        for policy in policies {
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
        let collection = scan.collection.qualified_name();
        for policy in &rules {
            // The `log:` decides once, for the statement, whether the policy
            // records what it decided. It is compiled with no column at all,
            // so a name that only a row has is refused here rather than
            // silently reading nothing.
            let log = match &policy.log {
                Some(text) => Some(analyze_policy_log_expression(
                    self.catalog,
                    &policy.name,
                    text,
                    session,
                )?),
                None => None,
            };
            for rule in &policy.rules {
                let Some(action) = RuleAction::parse(&rule.action) else {
                    return Err(SpydError::Corruption(format!(
                        "the policy `{}` has the rule action `{}`, which this build does not \
                         know",
                        policy.name, rule.action
                    )));
                };
                let expression = match self.policy_expression(&scan, &policy.name, &rule.condition)
                {
                    Ok(expression) => expression,
                    // A rule names the fields that it reads. A collection
                    // without one of them is not a collection that the rule
                    // can decide, so it is left alone rather than making the
                    // collection unreadable.
                    Err(error) if rule_context_is_missing(&error) => continue,
                    Err(error) => return Err(error),
                };
                if action == RuleAction::Deny {
                    // A policy that logs its decisions counts the rows that
                    // its `deny` rules matched as well, so the record says
                    // what the policy hid and not only that it ran. Without
                    // `log:` a denying policy writes nothing, as before.
                    if log.is_some() {
                        audit_rules.push(AuditRule {
                            decision: PolicyDecision::new(&policy.name, &collection, action),
                            condition: expression.clone(),
                            log: log.clone(),
                        });
                    }
                    exclude = Some(match exclude {
                        Some(previous) => Expr::Or(vec![previous, expression]),
                        None => expression,
                    });
                } else {
                    // An `audit` rule observes the row and keeps it, so it
                    // joins the decisions of the scan and never the filter.
                    audit_rules.push(AuditRule {
                        decision: PolicyDecision::new(&policy.name, &collection, action),
                        condition: expression,
                        log: log.clone(),
                    });
                }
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
        scan.audit_rules = audit_rules;
        scan.masks = self.policy_masks(&scan.collection)?;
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
    ) -> SpydResult<()> {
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
                ..
            } => {
                let left_encrypted = uses_encrypted(left, columns);
                let right_encrypted = uses_encrypted(right, columns);
                if left_encrypted || right_encrypted {
                    let plain_column = |expression: &Expr| {
                        matches!(expression, Expr::Column { .. })
                            && !uses_encrypted(expression, columns)
                    };
                    let direct = |expression: &Expr| matches!(expression, Expr::Column { .. });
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

    fn policy_expression(&self, scan: &Scan, policy: &str, text: &str) -> SpydResult<Expr> {
        let session = self
            .session
            .expect("a policy is compiled only for a session");
        analyze_policy_expression(self.catalog, &scan.collection, policy, text, session)
    }

    fn source_plan(&mut self, source: &Source) -> SpydResult<Plan> {
        match source {
            Source::Collection(name) => {
                // The term of a recursive definition reads the rows of the
                // previous round instead of a collection.
                if let Some(frame) = self
                    .recursive
                    .iter()
                    .rev()
                    .find(|frame| frame.name == name.value)
                {
                    if !self.subquery_frames.is_empty() {
                        return Err(self.error(
                            name.span,
                            format!(
                                "the recursive term of `{}` cannot read it inside a subquery; \
                                 read it directly, as in `union all ({} | ...)`",
                                name.value, name.value
                            ),
                        ));
                    }
                    return Ok(Plan::WorkingTable {
                        recursive: frame.id,
                        columns: frame.columns.clone(),
                    });
                }
                if let Some(plan) = self.cte_plan(name)? {
                    return Ok(plan);
                }
                if let Some(defining) = self
                    .defining
                    .iter()
                    .rev()
                    .find(|defining| defining.name == name.value)
                {
                    let message = if defining.recursive {
                        format!(
                            "the common table expression `{}` reads itself outside the term on the \
                             right of its last `union`; a recursive definition reads itself only \
                             there, as in `union all ({} | ...)`",
                            name.value, name.value
                        )
                    } else {
                        format!(
                            "the common table expression `{}` reads itself; a recursive definition \
                             is written `with recursive`, as in `with recursive {} as (<base> | \
                             union all ({} | ...))`",
                            name.value, name.value, name.value
                        )
                    };
                    return Err(self.error(name.span, message));
                }
                // An external table is read from outside the database, so it
                // resolves to a plan node that carries its declaration rather
                // than to a scan of stored rows.
                let search_path: Vec<String> = self
                    .session
                    .map(|session| session.search_path().to_vec())
                    .unwrap_or_default();
                if let Some(table) = self.catalog.external_table(name, &search_path).cloned() {
                    let columns: Vec<crate::plan::Column> = table
                        .columns
                        .iter()
                        .map(|(column, data_type)| crate::plan::Column {
                            name: column.clone(),
                            qualifier: Some(table.name.clone()),
                            ty: Type::Data(data_type.clone()),
                            encrypted: false,
                            collation: crate::collation::Collation::Binary,
                        })
                        .collect();
                    return Ok(Plan::External {
                        columns,
                        table: Box::new(table),
                    });
                }
                if let Some(view) = self.catalog.view(name).cloned() {
                    if view.materialized {
                        return self.materialized_scan(&view, name.span);
                    }
                    if self
                        .view_stack
                        .iter()
                        .any(|expanding| expanding == &view.display())
                    {
                        return Err(self.error(
                            name.span,
                            format!("the view `{}` refers to itself", name.value),
                        ));
                    }
                    let statement = crate::parser::parse_statement(&view.source)?;
                    let StatementKind::Query(query) = statement.kind else {
                        return Err(self.error(
                            name.span,
                            format!("the view `{}` does not hold a query", name.value),
                        ));
                    };
                    // A view is a statement of its own: it reads neither the
                    // names of the statement that expands it, nor the row of
                    // a query that encloses it.
                    let outer = std::mem::take(&mut self.outer_scopes);
                    let frames = std::mem::take(&mut self.subquery_frames);
                    let ctes = std::mem::take(&mut self.ctes);
                    let recursive = std::mem::take(&mut self.recursive);
                    let defining = std::mem::take(&mut self.defining);
                    let procedure_parameters = self.procedure_parameters.take();
                    let trigger_scope = self.trigger_scope;
                    self.trigger_scope = TriggerScope::None;
                    self.view_stack.push(name.value.clone());
                    let plan = self.pipeline(&query);
                    self.view_stack.pop();
                    self.outer_scopes = outer;
                    self.subquery_frames = frames;
                    self.ctes = ctes;
                    self.recursive = recursive;
                    self.defining = defining;
                    self.procedure_parameters = procedure_parameters;
                    self.trigger_scope = trigger_scope;
                    return plan;
                }
                let collection = self.collection(name)?;
                self.secure_scan(scan_of(collection))
            }
            Source::Subquery(query) => self.pipeline(query),
            Source::TableFunction {
                name,
                arguments,
                span,
            } => {
                let mut arg_typed = Vec::with_capacity(arguments.len());
                let mut arg_types = Vec::with_capacity(arguments.len());
                for arg in arguments {
                    let t = self.expression(arg, &[])?;
                    let opt_dt = match &t.ty {
                        Type::Null => None,
                        Type::Interval => Some(DataType::I64),
                        Type::Data(dt) => Some(dt.clone()),
                    };
                    arg_types.push(opt_dt);
                    arg_typed.push(t);
                }
                let Some(function) = self
                    .catalog
                    .resolve_function(name, &arg_types, self.source, *span)?
                    .cloned()
                else {
                    return Err(self.error(
                        *span,
                        format!("there is no table-valued function `{}`", name.display()),
                    ));
                };
                let crate::catalog::FunctionReturnKind::Table(ref declared_cols) =
                    function.return_kind
                else {
                    return Err(self.error(
                        *span,
                        format!(
                            "`{}` is a scalar function, not a table-valued function",
                            function.display()
                        ),
                    ));
                };
                let columns: Vec<Column> = declared_cols
                    .iter()
                    .map(|col| Column {
                        name: col.name.clone(),
                        qualifier: Some(function.name.clone()),
                        ty: Type::Data(col.data_type.clone()),
                        encrypted: false,
                        collation: col.collation,
                    })
                    .collect();
                let coerced_args: Vec<Expr> = arg_typed
                    .into_iter()
                    .zip(&function.parameters)
                    .map(|(typed, param)| match &typed.ty {
                        Type::Data(dt) if dt == &param.data_type => typed.expr,
                        _ => Expr::Cast {
                            operand: Box::new(typed.expr),
                            target: param.data_type.clone(),
                        },
                    })
                    .collect();
                let analyzed = analyze_procedure_body(
                    self.catalog,
                    &function.source,
                    self.session,
                    self.tenant,
                    &function.parameters,
                )?;
                let body = if let Some(block) = analyzed.block {
                    crate::udf_exec::TableFunctionBody::Block {
                        block,
                        parameters: function.parameters.clone(),
                        columns: columns.clone(),
                    }
                } else {
                    crate::udf_exec::TableFunctionBody::Query {
                        plan: Box::new(analyzed.plan),
                        parameters: analyzed.parameters,
                        declared_params: function
                            .parameters
                            .iter()
                            .map(|p| p.name.clone())
                            .collect(),
                        columns: columns.clone(),
                    }
                };
                Ok(Plan::TableFunction {
                    name: function.signature_display(),
                    columns,
                    arguments: coerced_args,
                    body: Arc::new(body),
                })
            }
            Source::System(span) => Err(self.error(
                *span,
                "`system` reports through `stats` or `queries`, as in system | stats wal",
            )),
        }
    }

    /// Read the stored rows of a materialized view.
    ///
    /// The rows are laid out as the rows of a collection: the frozen columns
    /// and then `#row`. The scan reads them as a collection, and a projection
    /// drops `#row` so the view answers with exactly the columns that were
    /// frozen when it was created.
    fn materialized_scan(&self, view: &ViewSchema, span: Span) -> SpydResult<Plan> {
        let Some(build) = view.build(self.tenant) else {
            let message = match self.tenant {
                Some(tenant) => format!(
                    "the materialized view `{}` has no build for tenant {tenant}",
                    view.display()
                ),
                None => format!(
                    "the materialized view `{}` has no build for this database",
                    view.display()
                ),
            };
            return Err(self.error(span, message));
        };
        let schema = Arc::new(view.row_schema(build));
        let mut scan = match scan_of(schema) {
            Plan::Scan(scan) => scan,
            _ => unreachable!("scan_of produces a scan"),
        };
        scan.materialized = Some(MaterializedScan {
            view: view.display(),
            storage: build.storage,
            generation: build.generation,
        });
        let columns: Vec<Column> = scan.columns[..view.columns().len()].to_vec();
        let expressions = (0..columns.len())
            .map(|position| column_ref(&columns, position))
            .collect();
        Ok(Plan::Project {
            input: Box::new(Plan::Scan(scan)),
            expressions,
            columns,
        })
    }

    fn collection(&self, name: &Name) -> SpydResult<Arc<CollectionSchema>> {
        if let Some(collection) = self.catalog.collection(name) {
            return Ok(Arc::clone(collection));
        }
        let schema = name.schema_name().unwrap_or(crate::catalog::DEFAULT_SCHEMA);
        let names: Vec<&str> = self
            .catalog
            .collections_in(schema)
            .map(|collection| collection.name.as_str())
            .collect();
        Err(self.error(
            name.span,
            format!(
                "there is no collection `{}`{}{}",
                name.display(),
                suggestion(&name.value, names.iter().copied()),
                self.schema_hint(schema)
            ),
        ))
    }

    fn operation(&mut self, plan: Plan, operation: &Operation) -> SpydResult<Plan> {
        let span = operation.span;
        Ok(match &operation.kind {
            OperationKind::Walk {
                direction,
                start,
                hops,
                from,
                to,
                weight,
            } => {
                let find = |name: &crate::ast::Name, what: &str| -> SpydResult<usize> {
                    plan.columns()
                        .iter()
                        .position(|column| column.name == name.value)
                        .ok_or_else(|| {
                            self.error(
                                name.span,
                                format!("`{what}` names a field, and there is no `{}`", name.value),
                            )
                        })
                };
                let (from, to) = (find(from, "walk")?, find(to, "walk")?);
                let weight = weight.as_ref().map(|w| find(w, "walk")).transpose()?;
                for position in [from, to] {
                    let Type::Data(dt) = &plan.columns()[position].ty else {
                        return Err(self.error(
                            span,
                            "a graph node is an integer, uuid, or text, and this is not".to_owned(),
                        ));
                    };
                    if !crate::catalog::is_graph_node_type(dt) {
                        return Err(self.error(
                            span,
                            format!(
                                "a graph node is an integer, uuid, or text, and `{}` is {dt}",
                                plan.columns()[position].name
                            ),
                        ));
                    }
                }
                if let Some(w) = weight {
                    match &plan.columns()[w].ty {
                        Type::Data(dt) if crate::catalog::is_graph_weight_type(dt) => {}
                        _ => {
                            return Err(
                                self.error(span, "an edge weight must be numeric".to_owned())
                            );
                        }
                    }
                }
                let node_ty = plan.columns()[from].ty.clone();
                let start = match start {
                    Some(expr) => {
                        let typed = self.expression(expr, plan.columns())?;
                        if !crate::types::comparable(&typed.ty, &node_ty) {
                            return Err(self.error(
                                expr.span,
                                format!(
                                    "`walk` start of type {} is incompatible with node type {}",
                                    typed.ty.name(),
                                    node_ty.name()
                                ),
                            ));
                        }
                        Some(typed.expr)
                    }
                    None => None,
                };
                let hops = self.expression(hops, &[])?;
                if !matches!(
                    hops.ty,
                    Type::Data(DataType::U64) | Type::Data(DataType::I64)
                ) {
                    return Err(self.error(span, "`walk` takes a number of hops".to_owned()));
                }
                let column = Column {
                    name: "node".to_owned(),
                    qualifier: None,
                    ty: node_ty,
                    encrypted: false,
                    collation: plan.columns()[from].collation,
                };
                let hop_column = Column {
                    name: "hops".to_owned(),
                    qualifier: None,
                    ty: Type::Data(DataType::U64),
                    encrypted: false,
                    collation: Collation::Binary,
                };
                let edges = crate::plan::unfiltered(&plan);
                Plan::Walk {
                    input: Box::new(plan),
                    edges: Box::new(edges),
                    from,
                    to,
                    weight,
                    direction: *direction,
                    start,
                    hops: hops.expr,
                    graph_index: None,
                    columns: vec![column, hop_column],
                }
            }
            OperationKind::GraphAlgo { kind, from, to } => {
                use crate::ast::GraphAlgoKind;
                use crate::plan::BoundGraphAlgo;

                let find = |name: &crate::ast::Name,
                            what: &str|
                 -> Result<usize, (crate::token::Span, String)> {
                    plan.columns()
                        .iter()
                        .position(|column| column.name == name.value)
                        .ok_or_else(|| {
                            (
                                name.span,
                                format!("`{what}` names a field, and there is no `{}`", name.value),
                            )
                        })
                };
                let op_label = match kind {
                    GraphAlgoKind::ShortestPath { .. } => "shortest_path",
                    GraphAlgoKind::Degree { .. } => "graph_degree",
                    GraphAlgoKind::PageRank { .. } => "pagerank",
                    GraphAlgoKind::Components => "components",
                    GraphAlgoKind::StronglyConnectedComponents => "strongly_connected_components",
                    GraphAlgoKind::Communities { .. } => "graph_communities",
                    GraphAlgoKind::Betweenness { .. } => "graph_betweenness",
                    GraphAlgoKind::Closeness => "graph_closeness",
                    GraphAlgoKind::Triangles => "graph_triangles",
                };
                let from = find(from, op_label).map_err(|(s, m)| self.error(s, m))?;
                let to = find(to, op_label).map_err(|(s, m)| self.error(s, m))?;
                for position in [from, to] {
                    let Type::Data(dt) = &plan.columns()[position].ty else {
                        return Err(self.error(
                            span,
                            "a graph node must be an integer, uuid, or text".to_owned(),
                        ));
                    };
                    if !crate::catalog::is_graph_node_type(dt) {
                        return Err(self.error(
                            span,
                            format!(
                                "`{}` ({dt}) cannot serve as a graph node",
                                plan.columns()[position].name
                            ),
                        ));
                    }
                }
                let node_col = |name: &str| Column {
                    name: name.to_owned(),
                    qualifier: None,
                    ty: plan.columns()[from].ty.clone(),
                    encrypted: false,
                    collation: plan.columns()[from].collation,
                };
                let typed_col = |name: &str, data_type: DataType| Column {
                    name: name.to_owned(),
                    qualifier: None,
                    ty: Type::Data(data_type),
                    encrypted: false,
                    collation: Collation::Binary,
                };
                let node_ty = plan.columns()[from].ty.clone();
                let (bound_algo, columns) = match kind {
                    GraphAlgoKind::ShortestPath {
                        direction,
                        start,
                        target,
                        max_hops,
                        weight,
                    } => {
                        let start = match start {
                            Some(e) => {
                                let t = self.expression(e, plan.columns())?;
                                if !crate::types::comparable(&t.ty, &node_ty) {
                                    return Err(self.error(
                                        e.span,
                                        format!(
                                            "`shortest_path` start {} is incompatible with {}",
                                            t.ty.name(),
                                            node_ty.name()
                                        ),
                                    ));
                                }
                                Some(t.expr)
                            }
                            None => None,
                        };
                        let target_t = self.expression(target, plan.columns())?;
                        if !crate::types::comparable(&target_t.ty, &node_ty) {
                            return Err(self.error(
                                target.span,
                                format!(
                                    "`shortest_path` target {} is incompatible with {}",
                                    target_t.ty.name(),
                                    node_ty.name()
                                ),
                            ));
                        }
                        let max_hops = match max_hops {
                            Some(e) => {
                                let t = self.expression(e, &[])?;
                                if !t.ty.is_numeric() {
                                    return Err(self.error(
                                        e.span,
                                        "`max_hops` must be an integer".to_owned(),
                                    ));
                                }
                                Some(t.expr)
                            }
                            None => None,
                        };
                        let weight = weight
                            .as_ref()
                            .map(|w| find(w, op_label).map_err(|(s, m)| self.error(s, m)))
                            .transpose()?;
                        if let Some(w) = weight {
                            match &plan.columns()[w].ty {
                                Type::Data(dt) if crate::catalog::is_graph_weight_type(dt) => {}
                                _ => {
                                    return Err(self
                                        .error(span, "an edge weight must be numeric".to_owned()));
                                }
                            }
                        }
                        let path_ty = DataType::Array {
                            element: Box::new(node_ty.data_type()),
                        };
                        (
                            BoundGraphAlgo::ShortestPath {
                                direction: *direction,
                                start,
                                target: target_t.expr,
                                max_hops,
                                weight,
                            },
                            vec![
                                node_col("start"),
                                node_col("target"),
                                typed_col("path", path_ty),
                                typed_col("cost", DataType::F64),
                                typed_col("hops", DataType::U64),
                            ],
                        )
                    }
                    GraphAlgoKind::Degree { node } => {
                        let node = match node {
                            Some(e) => {
                                let t = self.expression(e, plan.columns())?;
                                if !crate::types::comparable(&t.ty, &node_ty) {
                                    return Err(self.error(
                                        e.span,
                                        format!(
                                            "`graph_degree` target {} is incompatible with {}",
                                            t.ty.name(),
                                            node_ty.name()
                                        ),
                                    ));
                                }
                                Some(t.expr)
                            }
                            None => None,
                        };
                        (
                            BoundGraphAlgo::Degree { node },
                            vec![
                                node_col("node"),
                                typed_col("in_degree", DataType::U64),
                                typed_col("out_degree", DataType::U64),
                                typed_col("degree", DataType::U64),
                            ],
                        )
                    }
                    GraphAlgoKind::PageRank {
                        damping,
                        tolerance,
                        iterations,
                    } => {
                        let damping = match damping {
                            Some(e) => {
                                let t = self.expression(e, &[])?;
                                if !t.ty.is_numeric() {
                                    return Err(
                                        self.error(e.span, "`damping` must be numeric".to_owned())
                                    );
                                }
                                Some(t.expr)
                            }
                            None => None,
                        };
                        let tolerance = match tolerance {
                            Some(e) => {
                                let t = self.expression(e, &[])?;
                                if !t.ty.is_numeric() {
                                    return Err(self
                                        .error(e.span, "`tolerance` must be numeric".to_owned()));
                                }
                                Some(t.expr)
                            }
                            None => None,
                        };
                        let iterations = match iterations {
                            Some(e) => {
                                let t = self.expression(e, &[])?;
                                if !t.ty.is_numeric() {
                                    return Err(self.error(
                                        e.span,
                                        "`iterations` must be an integer".to_owned(),
                                    ));
                                }
                                Some(t.expr)
                            }
                            None => None,
                        };
                        (
                            BoundGraphAlgo::PageRank {
                                damping,
                                tolerance,
                                iterations,
                            },
                            vec![node_col("node"), typed_col("rank", DataType::F64)],
                        )
                    }
                    GraphAlgoKind::Components => (
                        BoundGraphAlgo::Components,
                        vec![node_col("node"), typed_col("component", DataType::U64)],
                    ),
                    GraphAlgoKind::StronglyConnectedComponents => (
                        BoundGraphAlgo::StronglyConnectedComponents,
                        vec![node_col("node"), typed_col("component", DataType::U64)],
                    ),
                    GraphAlgoKind::Communities { iterations } => {
                        let iterations = match iterations {
                            Some(e) => {
                                let t = self.expression(e, &[])?;
                                if !t.ty.is_numeric() {
                                    return Err(self.error(
                                        e.span,
                                        "`iterations` must be an integer".to_owned(),
                                    ));
                                }
                                Some(t.expr)
                            }
                            None => None,
                        };
                        (
                            BoundGraphAlgo::Communities { iterations },
                            vec![node_col("node"), typed_col("community", DataType::U64)],
                        )
                    }
                    GraphAlgoKind::Betweenness { normalized } => {
                        let normalized = match normalized {
                            Some(e) => {
                                let t = self.expression(e, &[])?;
                                if !matches!(t.ty, Type::Data(DataType::Bool)) {
                                    return Err(self.error(
                                        e.span,
                                        "`normalized` must be a boolean".to_owned(),
                                    ));
                                }
                                Some(t.expr)
                            }
                            None => None,
                        };
                        (
                            BoundGraphAlgo::Betweenness { normalized },
                            vec![node_col("node"), typed_col("score", DataType::F64)],
                        )
                    }
                    GraphAlgoKind::Closeness => (
                        BoundGraphAlgo::Closeness,
                        vec![node_col("node"), typed_col("score", DataType::F64)],
                    ),
                    GraphAlgoKind::Triangles => (
                        BoundGraphAlgo::Triangles,
                        vec![node_col("node"), typed_col("triangles", DataType::U64)],
                    ),
                };
                let edges = crate::plan::unfiltered(&plan);
                Plan::GraphAlgo {
                    input: Box::new(plan),
                    edges: Box::new(edges),
                    from,
                    to,
                    algo: bound_algo,
                    graph_index: None,
                    columns,
                }
            }
            OperationKind::Unnest { expression, alias } => {
                let typed = self.expression(expression, plan.columns())?;
                let element = match &typed.ty {
                    Type::Data(DataType::Array { element }) => (**element).clone(),
                    other => {
                        return Err(self.error(
                            expression.span,
                            format!("`unnest` needs an array, and this is {}", other.name()),
                        ));
                    }
                };
                let collation = Collation::Binary;
                let column = Column {
                    name: alias.value.clone(),
                    qualifier: None,
                    ty: Type::Data(element),
                    encrypted: false,
                    collation,
                };
                let mut columns = plan.columns().to_vec();
                columns.push(column.clone());
                Plan::Unnest {
                    input: Box::new(plan),
                    expression: typed.expr,
                    column,
                    columns,
                }
            }
            OperationKind::LockRows(clauses) => {
                if self.writing {
                    return Err(
                        self.error(span, "lock rows in a separate SELECT before updating them")
                    );
                }
                struct LockSource {
                    collection: Arc<crate::catalog::CollectionSchema>,
                    qualifier: String,
                    key_fields: Vec<usize>,
                    nullable: bool,
                    unsupported: Option<&'static str>,
                    masked_key: bool,
                }
                fn collect_lock_sources(
                    plan: &Plan,
                    offset: usize,
                    nullable: bool,
                    out: &mut Vec<LockSource>,
                ) -> Result<(), &'static str> {
                    use crate::ast::JoinKind;
                    match plan {
                        Plan::Scan(scan) => {
                            let qualifier = scan
                                .columns
                                .first()
                                .and_then(|c| c.qualifier.clone())
                                .unwrap_or_else(|| scan.collection.name.clone());
                            let raw_keys: Vec<usize> = scan
                                .collection
                                .primary_key
                                .iter()
                                .map(|id| {
                                    scan.field_ids
                                        .iter()
                                        .position(|field| field == id)
                                        .expect("base scan carries the full collection schema")
                                })
                                .collect();
                            let masked_key = scan
                                .masks
                                .iter()
                                .any(|(position, _)| raw_keys.contains(position));
                            let unsupported = if scan.materialized.is_some() {
                                Some("FOR UPDATE/SHARE cannot lock a materialized view")
                            } else if scan.downsample {
                                Some("FOR UPDATE/SHARE cannot lock a downsampled collection")
                            } else {
                                None
                            };
                            out.push(LockSource {
                                collection: scan.collection.clone(),
                                qualifier,
                                key_fields: raw_keys.into_iter().map(|p| offset + p).collect(),
                                nullable,
                                unsupported,
                                masked_key,
                            });
                            Ok(())
                        }
                        Plan::Filter { input, .. } | Plan::Sort { input, .. } => {
                            collect_lock_sources(input, offset, nullable, out)
                        }
                        Plan::Project {
                            input,
                            expressions,
                            columns,
                        } => {
                            let mut inner = Vec::new();
                            collect_lock_sources(input, 0, nullable, &mut inner)?;
                            for mut src in inner {
                                let mut mapped = Vec::with_capacity(src.key_fields.len());
                                let mut preserved = true;
                                for &k in &src.key_fields {
                                    if let Some(pos) = expressions.iter().position(|expr| {
                                        matches!(expr, Expr::Column { position, .. } if *position == k)
                                    }) {
                                        mapped.push(pos);
                                    } else {
                                        preserved = false;
                                        break;
                                    }
                                }
                                if preserved {
                                    if let Some(q) = mapped
                                        .first()
                                        .and_then(|&p| columns.get(p))
                                        .and_then(|c| c.qualifier.clone())
                                    {
                                        src.qualifier = q;
                                    }
                                    src.key_fields =
                                        mapped.into_iter().map(|p| offset + p).collect();
                                } else {
                                    src.unsupported = Some(
                                        "FOR UPDATE/SHARE requires primary-key columns to remain in scope",
                                    );
                                }
                                out.push(src);
                            }
                            Ok(())
                        }
                        Plan::Join {
                            kind, left, right, ..
                        } => {
                            let left_width = left.columns().len();
                            match kind {
                                JoinKind::Inner | JoinKind::Cross => {
                                    collect_lock_sources(left, offset, nullable, out)?;
                                    collect_lock_sources(right, offset + left_width, nullable, out)
                                }
                                JoinKind::Left => {
                                    collect_lock_sources(left, offset, nullable, out)?;
                                    collect_lock_sources(right, offset + left_width, true, out)
                                }
                                JoinKind::Right => {
                                    collect_lock_sources(left, offset, true, out)?;
                                    collect_lock_sources(right, offset + left_width, nullable, out)
                                }
                                JoinKind::Full => {
                                    collect_lock_sources(left, offset, true, out)?;
                                    collect_lock_sources(right, offset + left_width, true, out)
                                }
                                JoinKind::Semi | JoinKind::Anti => {
                                    collect_lock_sources(left, offset, nullable, out)
                                }
                            }
                        }
                        _ => Err("FOR UPDATE/SHARE requires one or more base collections"),
                    }
                }
                let mut sources = Vec::new();
                collect_lock_sources(&plan, 0, false, &mut sources)
                    .map_err(|msg| self.error(span, msg))?;
                if sources.is_empty() {
                    return Err(self.error(span, "FOR UPDATE/SHARE requires a base collection"));
                }
                let mut resolved: Vec<(usize, crate::LockMode, crate::LockPolicy)> = Vec::new();
                for clause in clauses {
                    let indices: Vec<usize> = if clause.targets.is_empty() {
                        (0..sources.len()).collect()
                    } else {
                        let mut matched = Vec::with_capacity(clause.targets.len());
                        for target in &clause.targets {
                            let mut hits: Vec<usize> = if target.schema_name().is_none() {
                                sources
                                    .iter()
                                    .enumerate()
                                    .filter(|(_, src)| src.qualifier == target.value)
                                    .map(|(i, _)| i)
                                    .collect()
                            } else {
                                Vec::new()
                            };
                            if hits.is_empty() {
                                hits = sources
                                    .iter()
                                    .enumerate()
                                    .filter(|(_, src)| {
                                        src.collection.name == target.value
                                            && target
                                                .schema_name()
                                                .is_none_or(|s| src.collection.schema == s)
                                    })
                                    .map(|(i, _)| i)
                                    .collect();
                            }
                            match hits.as_slice() {
                                [] => {
                                    return Err(self.error(
                                        target.span,
                                        format!(
                                            "relation `{}` in FOR UPDATE/SHARE OF is not in the query",
                                            target.display()
                                        ),
                                    ));
                                }
                                [idx] => matched.push(*idx),
                                _ => {
                                    return Err(self.error(
                                        target.span,
                                        format!(
                                            "relation `{}` in FOR UPDATE/SHARE OF is ambiguous; name its join alias",
                                            target.display()
                                        ),
                                    ));
                                }
                            }
                        }
                        matched
                    };
                    for idx in indices {
                        let src = &sources[idx];
                        if let Some(reason) = src.unsupported {
                            return Err(self.error(span, reason));
                        }
                        if src.nullable {
                            return Err(self.error(
                                span,
                                "FOR UPDATE/SHARE cannot be applied to the nullable side of an outer join",
                            ));
                        }
                        if src.masked_key {
                            return Err(self
                                .error(span, "FOR UPDATE/SHARE cannot use a masked primary key"));
                        }
                        if let Some(entry) = resolved.iter_mut().find(|(i, _, _)| *i == idx) {
                            if clause.mode == crate::LockMode::Exclusive {
                                entry.1 = crate::LockMode::Exclusive;
                            }
                            if entry.2 != clause.policy {
                                match (entry.2, clause.policy) {
                                    (crate::LockPolicy::NoWait, crate::LockPolicy::SkipLocked)
                                    | (crate::LockPolicy::SkipLocked, crate::LockPolicy::NoWait) => {
                                        return Err(self.error(
                                            span,
                                            format!(
                                                "conflicting NOWAIT and SKIP LOCKED policies on `{}`",
                                                src.qualifier
                                            ),
                                        ));
                                    }
                                    (crate::LockPolicy::Wait(_), other) => entry.2 = other,
                                    _ => {}
                                }
                            }
                        } else {
                            resolved.push((idx, clause.mode, clause.policy));
                        }
                    }
                }
                let mut targets = Vec::with_capacity(resolved.len());
                for (idx, mode, policy) in resolved {
                    let src = &sources[idx];
                    if let Some(session) = self.session
                        && !session.is_system()
                    {
                        let privilege = match mode {
                            crate::LockMode::Exclusive => "update",
                            crate::LockMode::Shared => "select",
                        };
                        crate::security::require_any_field(
                            self.catalog,
                            session,
                            privilege,
                            &src.collection,
                        )?;
                    }
                    targets.push(crate::plan::RowLockTarget {
                        collection: src.collection.clone(),
                        key_fields: src.key_fields.clone(),
                        mode,
                        policy,
                    });
                }
                Plan::LockRows {
                    input: Box::new(plan),
                    targets,
                }
            }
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
                        Expr::Column { position, .. } if projection.alias.is_none() => {
                            columns[*position].qualifier.clone()
                        }
                        _ => None,
                    };
                    out.push(Column {
                        name,
                        qualifier,
                        encrypted: uses_encrypted(&typed.expr, &columns),
                        collation: typed.expr.collation(),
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
                let mut expressions: Vec<Expr> = (0..columns.len())
                    .map(|position| column_ref(&columns, position))
                    .collect();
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
                                collation: typed.expr.collation(),
                                ty: typed.ty,
                            };
                            expressions[existing] = typed.expr;
                        }
                        None => {
                            out.push(Column {
                                name,
                                qualifier: None,
                                encrypted: uses_encrypted(&typed.expr, &columns),
                                collation: typed.expr.collation(),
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
                        .map(|&position| column_ref(&columns, position))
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
                    expressions: (0..columns.len())
                        .map(|position| column_ref(&columns, position))
                        .collect(),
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
                        collation: typed.expr.collation(),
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
                            collation: typed.expr.collation(),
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
                    collation: Collation::Binary,
                    ty: Type::Data(DataType::U64),
                },
            },
            OperationKind::Hint(hints) => {
                let mut plan = plan;
                self.check_hints(&mut plan, hints)?;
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
            OperationKind::Insert { .. }
            | OperationKind::Upsert { .. }
            | OperationKind::Set(_)
            | OperationKind::Delete => unreachable!("writes are analyzed apart"),
        })
    }

    fn consistency(&self, level: ConsistencyLevel, span: Span) -> SpydResult<()> {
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

    fn check_hints(&self, plan: &mut Plan, hints: &[Expression]) -> SpydResult<()> {
        for hint in hints {
            let ExpressionKind::Call {
                name, arguments, ..
            } = &hint.kind
            else {
                continue;
            };
            if name.value.eq_ignore_ascii_case("index") {
                let Some(collection) = scanned_collection(plan).cloned() else {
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
                    let mut target = &mut *plan;
                    while let Plan::Filter { input, .. } = target {
                        target = input;
                    }
                    if let Plan::Scan(scan) = target {
                        scan.hint_index = Some(index.value.clone());
                    } else {
                        return Err(self.error(
                            hint.span,
                            "an index hint needs a scan that can use the index",
                        ));
                    }
                }
            } else {
                return Err(self.error(
                    hint.span,
                    format!("the hint `{}` is not supported", name.value),
                ));
            }
        }
        Ok(())
    }

    /// `get id=42`: the row whose primary key has the given values.
    fn get(&mut self, plan: Plan, keys: &[(Name, Expression)], span: Span) -> SpydResult<Plan> {
        let Some(collection) = scanned_collection(&plan).cloned() else {
            return Err(self.error(span, "`get` reads a collection by its primary key"));
        };
        let columns = plan.columns().to_vec();
        let mut named = Vec::new();
        let mut conditions = Vec::new();
        for (field, value) in keys {
            let position = self.resolve_column(std::slice::from_ref(field), &columns)?;
            named.push(position);
            let column = Typed::new(column_ref(&columns, position), columns[position].ty.clone());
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

    fn count(&mut self, expression: &Expression) -> SpydResult<Expr> {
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

    fn unique_names(&self, columns: &[Column], span: Span) -> SpydResult<()> {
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

    fn write_statement(&mut self, query: &Query, write: usize) -> SpydResult<Bound> {
        // The statement changes rows, so a subquery that reads a row of it is
        // refused: the rows that the subquery reads could change while the
        // statement runs, and the answer would depend on the order of writes.
        let writing = self.writing;
        self.writing = true;
        let bound = self.write_statement_inner(query, write);
        self.writing = writing;
        bound
    }

    fn write_statement_inner(&mut self, query: &Query, write: usize) -> SpydResult<Bound> {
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
            OperationKind::Insert { rows, .. } | OperationKind::Upsert { rows, .. } => {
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
                let if_not_exists = matches!(
                    &operation.kind,
                    OperationKind::Insert {
                        if_not_exists: true,
                        ..
                    }
                );
                let rows = self.rows(&collection, rows)?;
                Ok(Bound::Insert(Insert {
                    collection,
                    rows,
                    upsert,
                    if_not_exists,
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
    ) -> SpydResult<Plan> {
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
    ) -> SpydResult<Vec<usize>> {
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
    ) -> SpydResult<Vec<RowSource>> {
        let fields: Vec<_> = collection.live_fields().collect();
        let mut bound = Vec::with_capacity(rows.len());
        for row in rows {
            let mut values: Vec<Option<Expr>> = vec![None; fields.len()];
            match &row.kind {
                ExpressionKind::Object(entries) => {
                    // A schemaless collection keeps the fields it does not
                    // declare in its document field, so a row literal that
                    // names one is collected rather than refused. The extra
                    // values have to be constants: the document is built where
                    // the row is analyzed, and an expression over the row
                    // would need a JSON constructor the language does not have.
                    let mut extra = serde_json::Map::new();
                    for (name, value) in entries {
                        let Some(position) =
                            fields.iter().position(|field| field.name == name.value)
                        else {
                            if !collection.schemaless {
                                return Err(self.error(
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
                                ));
                            }
                            let typed = self.expression(value, &[])?;
                            let constant = match typed.expr {
                                Expr::Literal(value) => value,
                                _ => {
                                    return Err(self.error(
                                        value.span,
                                        format!(
                                            "`{}` is not a field of `{}`, so its value goes into                                              the document and has to be a constant; bind the row                                              as a parameter to write a computed one",
                                            name.value, collection.name
                                        ),
                                    ));
                                }
                            };
                            extra.insert(name.value.clone(), crate::types::to_json(&constant));
                            continue;
                        };
                        let typed = self.expression(value, &[])?;
                        values[position] = Some(self.assignable(
                            typed,
                            &fields[position].data_type,
                            value.span,
                        )?);
                    }
                    if !extra.is_empty() {
                        let position = fields
                            .iter()
                            .position(|field| field.name == crate::catalog::DOCUMENT_FIELD)
                            .ok_or_else(|| {
                                self.error(
                                    row.span,
                                    format!(
                                        "`{}` is schemaless but has no `{}` field",
                                        collection.name,
                                        crate::catalog::DOCUMENT_FIELD
                                    ),
                                )
                            })?;
                        values[position] =
                            Some(Expr::Literal(Value::Json(serde_json::Value::Object(extra))));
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

    // -------------------------------------------------------------- merge

    /// Analyze `merge into target using source on <condition> when ...`.
    ///
    /// The statement is a write, so it is analyzed like one: a correlated
    /// subquery is refused, because the rows that it reads can change while
    /// the statement changes them.
    fn merge_statement(&mut self, merge: &ast::Merge) -> SpydResult<Bound> {
        let writing = self.writing;
        self.writing = true;
        let bound = self
            .within_ctes(&merge.ctes, |analyzer| analyzer.merge_body(merge))
            .map(Bound::Merge);
        self.writing = writing;
        bound
    }

    fn merge_body(&mut self, merge: &ast::Merge) -> SpydResult<Merge> {
        if self.catalog.view(&merge.target).is_some() {
            return Err(self.error(
                merge.target.span,
                format!(
                    "`{}` is a view, and a view is read-only; merge into the collection that it \
                     reads",
                    merge.target.display()
                ),
            ));
        }
        let collection = self.collection(&merge.target)?;

        // The names of the two sides. A side that is written `as name` answers
        // to that name instead of the one it was read from.
        let mut target_columns = scan_of(Arc::clone(&collection)).columns().to_vec();
        if let Some(alias) = &merge.target_alias {
            for column in &mut target_columns {
                column.qualifier = Some(alias.value.clone());
            }
        }
        let source = self.source_plan(&merge.source)?;
        let mut source_columns = source.columns().to_vec();
        // The rows of the source answer to the name that the statement gives
        // them: an alias when it has one, and otherwise the name that the
        // source was written by. A collection already answers to its name; a
        // view or a common table expression answers to the name of the
        // definition instead of the collections that it reads.
        match &merge.source_alias {
            Some(alias) => {
                for column in &mut source_columns {
                    column.qualifier = Some(alias.value.clone());
                }
            }
            None => {
                if let Source::Collection(name) = &merge.source {
                    for column in &mut source_columns {
                        column.qualifier = Some(name.value.clone());
                    }
                }
            }
        }
        let width = target_columns.len();
        let mut combined = target_columns.clone();
        combined.extend(source_columns.iter().cloned());

        // A name that both sides have means the row of the target, as it does
        // in the condition of a join; a value of the source is named with the
        // qualifier of the source.
        self.prefer_left = Some(width);
        let condition = self.condition(&merge.condition, &combined);
        self.prefer_left = None;
        let condition = condition?;
        let equal = equalities(&condition, width);

        let mut assignments: Vec<(usize, Expr)> = Vec::new();
        if let Some(changes) = &merge.matched {
            for assignment in changes {
                let position =
                    self.resolve_column(std::slice::from_ref(&assignment.field), &target_columns)?;
                if assignments
                    .iter()
                    .any(|(existing, _)| *existing == position)
                {
                    return Err(self.error(
                        assignment.field.span,
                        format!("`{}` is set twice", assignment.field.value),
                    ));
                }
                let field = collection
                    .field(&target_columns[position].name)
                    .expect("a field of the collection");
                self.prefer_left = Some(width);
                let value = self.expression(&assignment.value, &combined);
                self.prefer_left = None;
                let value = self.assignable(value?, &field.data_type, assignment.value.span)?;
                assignments.push((position, value));
            }
        }

        // A row that is inserted is a row of the source, so its values are
        // computed from the columns of the source alone: a field of the target
        // that is not named starts from its default, as in an insert.
        let insert = match &merge.not_matched {
            Some(entries) => {
                let fields: Vec<_> = collection.live_fields().collect();
                let mut values: Vec<Option<Expr>> = vec![None; target_columns.len()];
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
                    let typed = self.expression(value, &source_columns)?;
                    values[position] =
                        Some(self.assignable(typed, &fields[position].data_type, value.span)?);
                }
                Some(values)
            }
            None => None,
        };

        let returning = if merge.returning.is_empty() {
            None
        } else {
            Some(self.returning(&collection, &merge.returning, merge.span)?)
        };

        Ok(Merge {
            target: self.secure_scan(scan_of(Arc::clone(&collection)))?,
            collection,
            source,
            condition,
            equal,
            assignments,
            insert,
            returning,
            span: merge.span,
        })
    }

    /// Check that a value can be written to a field of `target`, converting a
    /// constant now so that a mistake is reported where it was written.
    fn assignable(&self, typed: Typed, target: &DataType, span: Span) -> SpydResult<Expr> {
        if let Expr::Literal(value) = &typed.expr {
            let value = coerce(value, target).map_err(|error| self.error(span, plain(&error)))?;
            return Ok(Expr::Literal(value));
        }
        let fits = match &typed.ty {
            Type::Null => true,
            Type::Interval => is_integer_type(target),
            Type::Data(source) => {
                assignable_type(source, target)
                    || (matches!(target, DataType::Array { .. })
                        && matches!(source, DataType::Json)
                        && matches!(
                            typed.expr,
                            Expr::Array(_)
                                | Expr::Literal(Value::Json(serde_json::Value::Array(_)))
                        ))
            }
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
    ) -> SpydResult<Returning> {
        let columns = scan_of(Arc::clone(collection)).columns().to_vec();
        let mut expressions = Vec::new();
        let mut out = Vec::new();
        for projection in projections {
            let typed = self.expression(&projection.expression, &columns)?;
            out.push(Column {
                name: self.output_name(projection, &columns),
                qualifier: None,
                encrypted: uses_encrypted(&typed.expr, &columns),
                collation: typed.expr.collation(),
                ty: typed.ty,
            });
            expressions.push(typed.expr);
        }
        self.unique_names(&out, span)?;
        Ok(Returning {
            expressions,
            columns: out,
            masks: self.policy_masks(collection)?,
        })
    }

    // -------------------------------------------------------- expressions

    fn condition(&mut self, expression: &Expression, columns: &[Column]) -> SpydResult<Expr> {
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

    fn resolve_column(&self, path: &[Name], columns: &[Column]) -> SpydResult<usize> {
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

    fn session_field(&self, path: &[Name], span: Span, session: &Session) -> SpydResult<Typed> {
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
    fn field(&mut self, path: &[Name], columns: &[Column], span: Span) -> SpydResult<Typed> {
        if let [first, rest @ ..] = path
            && matches!(first.value.as_str(), "new" | "old")
        {
            let binding = first.value.as_str();
            match self.trigger_scope {
                TriggerScope::None => {}
                TriggerScope::Statement => {
                    return Err(self.error(
                        span,
                        format!("`{binding}` is available only in a row-level trigger"),
                    ));
                }
                TriggerScope::Row { event, collection } => {
                    let width = collection.live_fields().count();
                    let (offset, allowed) = match (event, binding) {
                        (TriggerEvent::Insert, "new") => (0, true),
                        (TriggerEvent::Update, "old") => (0, true),
                        (TriggerEvent::Update, "new") => (width, true),
                        (TriggerEvent::Delete, "old") => (0, true),
                        (TriggerEvent::Insert, "old") | (TriggerEvent::Delete, "new") => (0, false),
                        _ => unreachable!("the trigger binding matches its event"),
                    };
                    if !allowed {
                        let message = match binding {
                            "old" => "`old` is not available in an insert trigger",
                            _ => "`new` is not available in a delete trigger",
                        };
                        return Err(self.error(span, message));
                    }
                    let shadows_column = self.resolve_column(&path[..1], columns).is_ok()
                        || (path.len() >= 2 && self.resolve_column(&path[..2], columns).is_ok());
                    if shadows_column {
                        return Err(self.error(
                            span,
                            format!(
                                "`{binding}` is ambiguous in this trigger body: it names a \
                                 trigger row and a field or collection in the pipeline"
                            ),
                        ));
                    }
                    let Some(name) = rest.first() else {
                        return Err(self.error(
                            span,
                            format!(
                                "`{binding}` is a row; name one of its fields, as in \
                                 `{binding}.id`"
                            ),
                        ));
                    };
                    let Some(field) = collection.field(&name.value) else {
                        return Err(self.error(
                            name.span,
                            format!(
                                "the collection `{}` has no field `{}`{}",
                                collection.qualified_name(),
                                name.value,
                                suggestion(
                                    &name.value,
                                    collection.live_fields().map(|field| field.name.as_str())
                                )
                            ),
                        ));
                    };
                    let position = offset
                        + collection
                            .live_fields()
                            .position(|candidate| candidate.id == field.id)
                            .expect("the field is live");
                    let typed = Typed::new(
                        Expr::Parameter(position),
                        Type::Data(field.data_type.clone()),
                    );
                    return self.member_of(typed, &rest[1..], &name.value);
                }
            }
        }
        if let Some(session) = self.policy_session
            && let Some(first) = path.first()
        {
            if first.value == "session" {
                return self.session_field(path, span, session);
            }
            if first.value == "row" && path.len() >= 2 {
                let position = self.resolve_column(&path[1..2], columns)?;
                return Ok(Typed::new(
                    column_ref(columns, position),
                    columns[position].ty.clone(),
                ));
            }
        }
        // The longest prefix that names a column wins; the rest of the path
        // walks into a document.
        for length in (1..=path.len().min(2)).rev() {
            if let Ok(position) = self.resolve_column(&path[..length], columns) {
                return self.member_of(
                    Typed::new(column_ref(columns, position), columns[position].ty.clone()),
                    &path[length..],
                    &path[length - 1].value,
                );
            }
        }
        // A name that this row does not have may belong to a row of an
        // enclosing query, which makes the subquery that reads it correlated.
        if let Some(typed) = self.outer_field(path)? {
            return Ok(typed);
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
            column_ref(columns, position),
            columns[position].ty.clone(),
        ))
    }

    /// Walk into the document members of `path` after a column named `base`.
    fn member_of(&self, mut typed: Typed, path: &[Name], base: &str) -> SpydResult<Typed> {
        for member in path {
            let (ty, field_type) = match &typed.ty {
                Type::Data(DataType::Json) => (Type::Data(DataType::Json), None),
                Type::Data(DataType::Composite { fields, .. }) => {
                    let field = fields
                        .iter()
                        .find(|field| field.name.as_ref() == member.value)
                        .ok_or_else(|| {
                            self.error(
                                member.span,
                                format!("the composite has no field `{}`", member.value),
                            )
                        })?;
                    (
                        Type::Data(field.data_type.clone()),
                        Some(field.data_type.clone()),
                    )
                }
                _ => {
                    return Err(self.error(
                        member.span,
                        format!(
                            "`{base}` is not a document and has no member `{}`",
                            member.value
                        ),
                    ));
                }
            };
            let expr = Expr::Member {
                operand: Box::new(typed.expr),
                member: Member::Key(member.value.clone()),
            };
            // A composite is stored as JSON, where an integer has no width.
            // A scalar member is coerced back to the field's declared type;
            // a nested composite, array, document, or point stays a JSON
            // container.
            let expr = match field_type {
                Some(target) if Self::composite_member_is_scalar(&target) => Expr::Cast {
                    operand: Box::new(expr),
                    target,
                },
                _ => expr,
            };
            typed = Typed::new(expr, ty);
        }
        Ok(typed)
    }

    /// Whether a composite member is stored as JSON data that must be
    /// coerced back to the field's declared type when it is read.
    fn composite_member_is_scalar(data_type: &DataType) -> bool {
        !matches!(
            data_type,
            DataType::Composite { .. }
                | DataType::Json
                | DataType::Hstore
                | DataType::GeoPoint
                | DataType::GeoPolygon
                | DataType::Range { .. }
        )
    }

    /// A field of a row of an enclosing query, when one of them has it.
    fn outer_field(&mut self, path: &[Name]) -> SpydResult<Option<Typed>> {
        let depth = self.outer_scopes.len();
        for index in (0..depth).rev() {
            for length in (1..=path.len().min(2)).rev() {
                let scope = &self.outer_scopes[index];
                let Ok(position) = self.resolve_column(&path[..length], scope) else {
                    continue;
                };
                let level = depth - index;
                let typed = Typed::new(
                    Expr::OuterColumn {
                        level,
                        position,
                        collation: scope[position].collation,
                    },
                    scope[position].ty.clone(),
                );
                let typed = self.member_of(typed, &path[length..], &path[length - 1].value)?;
                // Every subquery that the reference leaves becomes correlated.
                let current = self.outer_scopes.len();
                for frame in &mut self.subquery_frames {
                    if level >= current - frame.base {
                        frame.escaped = true;
                    }
                }
                return Ok(Some(typed));
            }
        }
        Ok(None)
    }

    /// Analyze a subquery that the row of `columns` encloses, and say whether
    /// it reads a row outside itself.
    fn subquery(&mut self, query: &ast::Query, columns: &[Column]) -> SpydResult<(Plan, bool)> {
        let base = self.outer_scopes.len();
        self.outer_scopes.push(columns.to_vec());
        self.subquery_frames.push(SubqueryFrame {
            base,
            escaped: false,
        });
        let plan = self.pipeline(query);
        let frame = self.subquery_frames.pop().expect("the frame was pushed");
        self.outer_scopes.pop();
        let plan = plan?;
        if frame.escaped && self.writing {
            return Err(self.error(
                query.span,
                "a correlated subquery cannot be used in a statement that changes rows: it reads \
                 the row it is computed for, and that row can change while the statement runs",
            ));
        }
        Ok((plan, frame.escaped))
    }

    /// The number that names the next subquery of the statement.
    fn next_subquery(&self) -> u32 {
        let serial = self.subquery_serial.get();
        self.subquery_serial.set(serial.wrapping_add(1));
        serial
    }

    fn expression(&mut self, expression: &Expression, columns: &[Column]) -> SpydResult<Typed> {
        let span = expression.span;
        Ok(match &expression.kind {
            ExpressionKind::Literal(literal) => self.literal(literal, span)?,
            ExpressionKind::Parameter(parameter) => {
                let index = self.parameter(parameter, span)?;
                let ty = self.procedure_parameter_type(parameter, span)?;
                Typed::new(Expr::Parameter(index), ty)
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
                let mut collation = subject.expr.collation();
                for item in list {
                    let typed = self.expression(item, columns)?;
                    let (_, item) = self.meet(&subject, typed, item.span)?;
                    collation = collation.combine(item.expr.collation());
                    items.push(item.expr);
                }
                Typed::new(
                    Expr::InList {
                        operand: Box::new(subject.expr),
                        list: items,
                        negated: *negated,
                        collation,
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
                let (plan, correlated) = self.subquery(query, columns)?;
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
                let id = self.next_subquery();
                Typed::new(
                    Expr::InSubquery {
                        collation: subject.expr.collation().combine(set_column.collation),
                        operand: Box::new(subject.expr),
                        set: Box::new(plan),
                        negated: *negated,
                        id,
                        correlated,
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
                let collation = subject
                    .expr
                    .collation()
                    .combine(low_typed.expr.collation())
                    .combine(high_typed.expr.collation());
                Typed::new(
                    Expr::Between {
                        operand: Box::new(subject.expr),
                        low: Box::new(low_typed.expr),
                        high: Box::new(high_typed.expr),
                        negated: *negated,
                        collation,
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
                let target = resolve_type(self.catalog, target, self.source)?;
                let expr = Expr::Cast {
                    operand: Box::new(typed.expr),
                    target: target.clone(),
                };
                self.fold(expr, Type::Data(target), span)?
            }
            ExpressionKind::Collate { operand, collation } => {
                let typed = self.expression(operand, columns)?;
                if !matches!(
                    &typed.ty,
                    Type::Data(DataType::Text | DataType::String { .. })
                ) {
                    return Err(self.error(
                        span,
                        format!(
                            "collate applies to text, and this expression is {}",
                            typed.ty.name()
                        ),
                    ));
                }
                let expr = Expr::Collate {
                    operand: Box::new(typed.expr),
                    collation: *collation,
                };
                Typed::new(expr, typed.ty)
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

                let collation = subject
                    .as_ref()
                    .map_or(Collation::Binary, |subject| subject.expr.collation());
                Typed::new(
                    Expr::Case {
                        operand: subject.map(|subject| Box::new(subject.expr)),
                        branches,
                        otherwise,
                        collation,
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
                if matches!(typed.ty, Type::Data(DataType::Json))
                    && let ExpressionKind::Literal(Literal::String(key)) = &index.kind
                    && let Some(param_name) = match &operand.kind {
                        ExpressionKind::Parameter(Parameter::Named(name)) => Some(name.as_str()),
                        ExpressionKind::Parameter(Parameter::Positional(pos)) => self
                            .procedure_parameters
                            .and_then(|params| params.get(pos.saturating_sub(1) as usize))
                            .map(|p| p.name.as_str()),
                        _ => None,
                    }
                    && let Some(cols) = self
                        .record_columns
                        .and_then(|map| map.get(&format!("\0var:{param_name}")))
                {
                    let Some(field) = cols.iter().find(|c| c.name == *key) else {
                        return Err(self.error(
                            index.span,
                            format!("the record variable `${param_name}` has no column `{key}`"),
                        ));
                    };
                    let index_expr = self.expression(index, columns)?;
                    let inner = Expr::Member {
                        operand: Box::new(typed.expr),
                        member: Member::Index(Box::new(index_expr.expr)),
                    };
                    let result_dt = field.data_type.clone();
                    let expr = if result_dt == DataType::Json {
                        inner
                    } else {
                        Expr::Cast {
                            operand: Box::new(inner),
                            target: result_dt.clone(),
                        }
                    };
                    return Ok(Typed::new(expr, Type::Data(result_dt)));
                }
                let result = match &typed.ty {
                    Type::Data(DataType::Json) => Type::Data(DataType::Json),
                    Type::Data(DataType::Array { element }) => Type::Data((**element).clone()),
                    Type::Data(DataType::Composite { fields, .. }) => {
                        let crate::ast::ExpressionKind::Literal(crate::ast::Literal::String(key)) =
                            &index.kind
                        else {
                            return Err(
                                self.error(index.span, "a composite is indexed by a field name")
                            );
                        };
                        let field = fields
                            .iter()
                            .find(|field| field.name.as_ref() == key.as_str())
                            .ok_or_else(|| {
                                self.error(
                                    index.span,
                                    format!("the composite has no field `{key}`"),
                                )
                            })?;
                        Type::Data(field.data_type.clone())
                    }
                    Type::Null => Type::Null,
                    other => {
                        return Err(self.error(
                            operand.span,
                            format!(
                                "only a document or an array can be indexed, and this is {}",
                                other.name()
                            ),
                        ));
                    }
                };
                let index = self.expression(index, columns)?;
                Typed::new(
                    Expr::Member {
                        operand: Box::new(typed.expr),
                        member: Member::Index(Box::new(index.expr)),
                    },
                    result,
                )
            }
            ExpressionKind::Exists(query) => {
                let (plan, correlated) = self.subquery(query, columns)?;
                let id = self.next_subquery();
                Typed::new(
                    Expr::Exists {
                        plan: Box::new(plan),
                        id,
                        correlated,
                    },
                    Type::bool(),
                )
            }
            ExpressionKind::Subquery(query) => {
                let (plan, correlated) = self.subquery(query, columns)?;
                let produced = plan.columns();
                if produced.len() != 1 {
                    return Err(self.error(
                        query.span,
                        format!(
                            "the subquery has {} fields; a value subquery has to have one",
                            produced.len()
                        ),
                    ));
                }
                let ty = produced[0].ty.clone();
                let id = self.next_subquery();
                Typed::new(
                    Expr::Scalar {
                        plan: Box::new(plan),
                        id,
                        correlated,
                    },
                    ty,
                )
            }
        })
    }

    fn literal(&self, literal: &Literal, span: Span) -> SpydResult<Typed> {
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

    fn parameter(&mut self, parameter: &Parameter, span: Span) -> SpydResult<usize> {
        match parameter {
            Parameter::Positional(position) => {
                if !self.parameters.named.is_empty() {
                    return Err(self.error(
                        span,
                        "a statement uses named parameters or numbered ones, not both",
                    ));
                }
                let position = *position as usize;
                if position == 0 {
                    return Err(self.error(span, "a parameter is numbered from one"));
                }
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

    /// The declared type of a procedure parameter that an expression names,
    /// or `null` outside a procedure body.
    fn procedure_parameter_type(&self, parameter: &Parameter, span: Span) -> SpydResult<Type> {
        let Some(parameters) = self.procedure_parameters else {
            return Ok(Type::Null);
        };
        match parameter {
            Parameter::Positional(position) => {
                let position = *position as usize;
                let Some(parameter) = position
                    .checked_sub(1)
                    .and_then(|position| parameters.get(position))
                else {
                    return Err(self.error(
                        span,
                        format!(
                            "the procedure body has {} parameter(s), and `${position}` names none",
                            parameters.len()
                        ),
                    ));
                };
                Ok(Type::Data(parameter.data_type.clone()))
            }
            Parameter::Named(name) => {
                let Some(parameter) = parameters.iter().find(|known| known.name == *name) else {
                    return Err(
                        self.error(span, format!("the procedure has no parameter `${name}`"))
                    );
                };
                Ok(Type::Data(parameter.data_type.clone()))
            }
        }
    }

    fn expect_bool(&self, typed: &Typed, span: Span) -> SpydResult<()> {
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
    fn fold(&self, expr: Expr, ty: Type, span: Span) -> SpydResult<Typed> {
        if expr.is_constant() && !contains_now(&expr) {
            let context = crate::expr::Context::new(&[], 0);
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
    fn meet(&mut self, subject: &Typed, other: Typed, span: Span) -> SpydResult<(Typed, Typed)> {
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
        let converted = |typed: &Typed, target: &Type| -> SpydResult<Option<Typed>> {
            let (Expr::Literal(value @ (Value::Text(_) | Value::String(_))), Type::Data(data_type)) =
                (&typed.expr, target)
            else {
                return Ok(None);
            };
            if !matches!(
                data_type,
                DataType::Enum { .. }
                    | DataType::Timestamp
                    | DataType::Date
                    | DataType::Uuid
                    | DataType::Inet
                    | DataType::Cidr
                    | DataType::Macaddr
                    | DataType::Bit { .. }
                    | DataType::VarBit { .. }
                    | DataType::Xml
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
    ) -> SpydResult<Typed> {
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
            collation: left.expr.collation().combine(right.expr.collation()),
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
    ) -> SpydResult<Typed> {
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

    fn unify(&self, current: Type, next: &Type, span: Span) -> SpydResult<Type> {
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

    /// Call the function that `name` defines, expanding its body where the
    /// call is written.
    ///
    /// A function of a schema is only callable by its qualified name, and a
    /// name that no schema holds is refused with the schemas that exist.
    fn user_function(
        &mut self,
        name: &Name,
        arguments: &[Expression],
        distinct: bool,
        star: bool,
        columns: &[Column],
        span: Span,
    ) -> SpydResult<Typed> {
        if distinct || star {
            return Err(self.error(
                span,
                format!("`{}` takes neither `distinct` nor `*`", name.display()),
            ));
        }
        let mut arg_typed = Vec::with_capacity(arguments.len());
        let mut arg_types = Vec::with_capacity(arguments.len());
        for arg in arguments {
            let t = self.expression(arg, columns)?;
            let opt_dt = match &t.ty {
                Type::Null => None,
                Type::Interval => Some(DataType::I64),
                Type::Data(dt) => Some(dt.clone()),
            };
            arg_types.push(opt_dt);
            arg_typed.push(t);
        }
        let Some(function) = self
            .catalog
            .resolve_function(name, &arg_types, self.source, span)?
            .cloned()
        else {
            let schema = name.schema_name().unwrap_or(crate::catalog::DEFAULT_SCHEMA);
            let mut known: Vec<String> = self
                .catalog
                .security()
                .functions
                .values()
                .filter(|function| function.schema == schema)
                .map(|function| function.name.clone())
                .collect();
            known.sort();
            known.dedup();
            return Err(self.error(
                span,
                format!(
                    "there is no function `{}`{}{}",
                    name.display(),
                    suggestion(&name.value, known.iter().map(String::as_str)),
                    self.schema_hint(schema)
                ),
            ));
        };
        if matches!(
            function.return_kind,
            crate::catalog::FunctionReturnKind::Table(_)
        ) {
            return Err(self.error(
                span,
                format!(
                    "table-valued function `{}` cannot be called in a scalar expression; use it as a pipeline source",
                    function.display()
                ),
            ));
        }
        let called = function.signature_display();
        if self.function_stack.iter().any(|known| known == &called) {
            return Err(self.error(span, format!("the function `{called}` refers to itself")));
        }

        // Preserve legacy 0-arg column-referencing expression function expansion.
        if function.parameters.is_empty()
            && function.return_type.is_none()
            && function.language != crate::catalog::FunctionLanguage::Wasm
            && !is_udf_block_source(&function.source)
        {
            let expression = crate::parser::parse_expression(&function.source)?;
            let procedure_parameters = self.procedure_parameters.take();
            let trigger_scope = self.trigger_scope;
            self.trigger_scope = TriggerScope::None;
            self.function_stack.push(called);
            let typed = self.expression(&expression, columns);
            self.function_stack.pop();
            self.procedure_parameters = procedure_parameters;
            self.trigger_scope = trigger_scope;
            return typed;
        }

        let return_type = function.return_type.clone().ok_or_else(|| {
            self.error(
                span,
                format!(
                    "scalar function `{}` has no return type",
                    function.display()
                ),
            )
        })?;
        let coerced_args: Vec<Expr> = arg_typed
            .into_iter()
            .zip(&function.parameters)
            .map(|(typed, param)| match &typed.ty {
                Type::Data(dt) if dt == &param.data_type => typed.expr,
                _ => Expr::Cast {
                    operand: Box::new(typed.expr),
                    target: param.data_type.clone(),
                },
            })
            .collect();

        let body = if function.language == crate::catalog::FunctionLanguage::Wasm {
            let bytes = function.wasm_bytes.as_ref().ok_or_else(|| {
                self.error(
                    span,
                    format!("WASM function `{}` has no bytecode", function.display()),
                )
            })?;
            let export = function
                .wasm_export
                .as_deref()
                .unwrap_or(&function.name)
                .to_owned();
            crate::udf_exec::UserScalarBody::Wasm {
                bytes: Arc::from(bytes.as_slice()),
                export,
                return_type: return_type.clone(),
            }
        } else if is_udf_block_source(&function.source) {
            self.function_stack.push(called.clone());
            let analyzed = analyze_procedure_body(
                self.catalog,
                &function.source,
                self.session,
                self.tenant,
                &function.parameters,
            );
            self.function_stack.pop();
            let analyzed = analyzed?;
            let block = analyzed.block.ok_or_else(|| {
                self.error(span, format!("function `{called}` has no executable block"))
            })?;
            crate::udf_exec::UserScalarBody::Block {
                block,
                parameters: function.parameters.clone(),
                return_type: return_type.clone(),
            }
        } else {
            let expr_ast = crate::parser::parse_expression(&function.source)?;
            let mut sub = Analyzer::new(
                self.catalog,
                &function.source,
                self.session,
                None,
                self.tenant,
                Some(&function.parameters),
                TriggerScope::None,
            );
            sub.function_stack = self.function_stack.clone();
            sub.function_stack.push(called);
            let mut typed = sub.expression(&expr_ast, &[])?;
            remap_expr_params(&mut typed.expr, &sub.parameters, &function.parameters);
            crate::udf_exec::UserScalarBody::Expr {
                expr: Box::new(typed.expr),
                param_count: function.parameters.len(),
                return_type: return_type.clone(),
            }
        };
        Ok(Typed::new(
            Expr::UserScalarCall {
                name: function.signature_display(),
                body: Arc::new(body),
                arguments: coerced_args,
            },
            Type::Data(return_type),
        ))
    }

    /// A note about a schema that the database does not hold, for an error
    /// that names an object of it.
    fn schema_hint(&self, schema: &str) -> String {
        if self.catalog.schema_exists(schema) {
            return String::new();
        }
        let known: Vec<&str> = self.catalog.schemas().collect();
        format!(
            "; there is no schema `{schema}`, and the database holds {}",
            known
                .iter()
                .map(|schema| format!("`{schema}`"))
                .collect::<Vec<_>>()
                .join(", ")
        )
    }

    fn call(
        &mut self,
        name: &Name,
        arguments: &[Expression],
        distinct: bool,
        star: bool,
        columns: &[Column],
        span: Span,
    ) -> SpydResult<Typed> {
        let word = name.value.to_ascii_lowercase();
        // A qualified call names a function of a schema, and nothing else: the
        // built-in functions live in no schema, and a schema that does not
        // hold the function is refused here rather than read as a built-in.
        if name.schema.is_some() {
            return self.user_function(name, arguments, distinct, star, columns, span);
        }
        if matches!(
            word.as_str(),
            "count" | "sum" | "avg" | "min" | "max" | "approx_count_distinct" | "approx_percentile"
        ) || self.catalog.aggregate(name).is_some()
        {
            return Err(self.error(
                span,
                format!("`{word}` adds up many rows; it belongs in `agg`, as in | agg {word}(...)"),
            ));
        }
        if matches!(word.as_str(), "rank" | "dense_rank" | "row_number") {
            return Err(self.error(span, format!("`{word}` belongs in `window`")));
        }
        // `GROUPING(key)` tells the row of a grouping set that leaves `key`
        // out from the row of a key that is null. The engine does not compute
        // it, and a made-up value would be a wrong answer rather than a
        // missing feature, so the call is refused before the grouping runs.
        // A user-defined function of the same name is still callable.
        if matches!(word.as_str(), "grouping" | "grouping_id")
            && self.catalog.functions_named(name).is_empty()
        {
            return Err(self.error(
                span,
                format!(
                    "`GROUPING(...)` is not supported: there is no function `{word}`, and a key \
                     that a grouping set leaves out reads null; tell the rows of the sets apart \
                     by their aggregates"
                ),
            ));
        }
        if distinct || star {
            return Err(self.error(span, format!("`{word}` takes neither `distinct` nor `*`")));
        }

        if word == "time_bucket" {
            let [operand, width] = arguments else {
                return Err(self.error(span, "`time_bucket` takes a timestamp and an interval"));
            };
            let operand_typed = self.expression(operand, columns)?;
            self.expect_instant(&operand_typed, operand.span)?;
            let width_typed = self.expression(width, columns)?;
            if !matches!(width_typed.ty, Type::Interval) {
                return Err(self.error(width.span, "the bucket width is an interval such as `1h`"));
            }
            return Ok(Typed::new(
                Expr::Call {
                    function: Function::TimeBucket,
                    arguments: vec![operand_typed.expr, width_typed.expr],
                },
                Type::Data(DataType::Timestamp),
            ));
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
        let arity = |low: usize, high: usize| -> SpydResult<()> {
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
            "tokenize" => {
                arity(1, 1)?;
                self.expect_text(&typed[0], arguments[0].span)?;
                (Function::Tokenize, text)
            }
            "lower" | "upper" | "trim" | "ltrim" | "rtrim" | "domain" => {
                arity(1, 1)?;
                // `lower` and `upper` name the bound of a range as well as the
                // case of a text; the type of the argument decides which one
                // the call is.
                if matches!(word.as_str(), "lower" | "upper")
                    && let Type::Data(DataType::Range { kind }) = &typed[0].ty
                {
                    let kind = *kind;
                    let function = if word == "lower" {
                        Function::RangeLower
                    } else {
                        Function::RangeUpper
                    };
                    (function, Type::Data(kind.bound_type()))
                } else {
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
            }
            "int4range" | "int8range" | "daterange" | "tsrange" => {
                arity(2, 3)?;
                let kind = RangeKind::from_name(&word).expect("a range type");
                for (argument, expression) in typed.iter().zip(arguments).take(2) {
                    self.expect_range_bound(kind, argument, expression.span)?;
                }
                if let Some(bounds) = typed.get(2) {
                    self.expect_text(bounds, arguments[2].span)?;
                    if let Expr::Literal(Value::String(bounds) | Value::Text(bounds)) = &bounds.expr
                    {
                        crate::types::parse_range_bounds(bounds)?;
                    }
                }
                (
                    Function::RangeMake(kind),
                    Type::Data(DataType::Range { kind }),
                )
            }
            "range_contains" => {
                arity(2, 2)?;
                let Type::Data(DataType::Range { kind }) = &typed[0].ty else {
                    return Err(self.error(
                        arguments[0].span,
                        "`range_contains` needs a range as its first argument",
                    ));
                };
                let kind = *kind;
                self.expect_range_bound(kind, &typed[1], arguments[1].span)?;
                (Function::RangeContains, Type::bool())
            }
            "range_overlaps" => {
                arity(2, 2)?;
                let Type::Data(DataType::Range { kind }) = &typed[0].ty else {
                    return Err(self.error(
                        arguments[0].span,
                        "`range_overlaps` needs two ranges of the same kind",
                    ));
                };
                let kind = *kind;
                match &typed[1].ty {
                    Type::Data(DataType::Range { kind: other }) if other == &kind => {}
                    other => {
                        return Err(self.error(
                            arguments[1].span,
                            format!(
                                "`range_overlaps` compares a {} with a range, and this is {}",
                                kind.name(),
                                other.name()
                            ),
                        ));
                    }
                }
                (Function::RangeOverlaps, Type::bool())
            }
            "is_empty" => {
                arity(1, 1)?;
                if !matches!(typed[0].ty, Type::Data(DataType::Range { .. })) {
                    return Err(self.error(arguments[0].span, "`is_empty` needs a range"));
                }
                (Function::RangeEmpty, Type::bool())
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
            "hstore_get" | "hstore_has_key" => {
                arity(2, 2)?;
                if !matches!(typed[0].ty, Type::Data(DataType::Hstore)) {
                    return Err(self.error(arguments[0].span, "`hstore_get` needs an hstore"));
                }
                self.expect_text(&typed[1], arguments[1].span)?;
                (
                    if word == "hstore_get" {
                        Function::HstoreGet
                    } else {
                        Function::HstoreHasKey
                    },
                    if word == "hstore_get" {
                        Type::Data(DataType::Text)
                    } else {
                        Type::bool()
                    },
                )
            }
            "hstore_keys" | "hstore_values" => {
                arity(1, 1)?;
                if !matches!(typed[0].ty, Type::Data(DataType::Hstore)) {
                    return Err(self.error(arguments[0].span, "`hstore_keys` needs an hstore"));
                }
                (
                    if word == "hstore_keys" {
                        Function::HstoreKeys
                    } else {
                        Function::HstoreValues
                    },
                    Type::Data(DataType::Array {
                        element: Box::new(DataType::Text),
                    }),
                )
            }
            "array_length" => {
                arity(1, 1)?;
                if !matches!(typed[0].ty, Type::Data(DataType::Array { .. })) {
                    return Err(self.error(arguments[0].span, "`array_length` needs an array"));
                }
                (Function::ArrayLength, Type::Data(DataType::I64))
            }
            "array_contains" => {
                arity(2, 2)?;
                let Type::Data(DataType::Array { element }) = &typed[0].ty else {
                    return Err(self.error(arguments[0].span, "`array_contains` needs an array"));
                };
                if !matches!(typed[1].ty, Type::Null) {
                    let Type::Data(source) = &typed[1].ty else {
                        return Err(self.error(
                            arguments[1].span,
                            format!("the value is not a value of the element type {element}"),
                        ));
                    };
                    if !assignable_type(source, element) {
                        return Err(self.error(
                            arguments[1].span,
                            format!("the value is not a value of the element type {element}"),
                        ));
                    }
                }
                (Function::ArrayContains, Type::bool())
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
            "balance_delta" => {
                arity(4, 1027)?;
                let signed = Typed::new(Expr::Literal(Value::I64(0)), Type::Data(DataType::I64));
                for (argument, expression) in typed.iter_mut().zip(arguments) {
                    self.expect_integer(argument, expression.span)?;
                    if let Expr::Parameter(index) = argument.expr {
                        let parameter = Typed::new(Expr::Parameter(index), argument.ty.clone());
                        *argument = self.meet(&signed, parameter, expression.span)?.1;
                    }
                }
                (Function::BalanceDelta, Type::Data(DataType::I64))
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
            "vector_distance" | "vector_similarity" => {
                arity(2, 2)?;
                for (argument, expression) in typed.iter().zip(arguments) {
                    if !matches!(argument.ty, Type::Data(DataType::Vector { .. })) {
                        return Err(self.error(expression.span, "the argument must be a vector"));
                    }
                }
                (
                    if word == "vector_distance" {
                        Function::VectorDistance
                    } else {
                        Function::VectorSimilarity
                    },
                    Type::Data(DataType::F64),
                )
            }
            "geo_distance" => {
                arity(2, 2)?;
                for (argument, expression) in typed.iter().zip(arguments) {
                    if !matches!(argument.ty, Type::Data(DataType::GeoPoint)) {
                        return Err(self.error(expression.span, "the argument must be a geo point"));
                    }
                }
                (Function::GeoDistance, Type::Data(DataType::F64))
            }
            "geo_within" => {
                arity(5, 5)?;
                self.expect_geo(&typed[0], arguments[0].span)?;
                for (argument, expression) in typed[1..].iter().zip(&arguments[1..]) {
                    self.expect_number(argument, expression.span)?;
                }
                (Function::GeoWithin, Type::bool())
            }
            "geo_contains" => {
                arity(3, 3)?;
                if !matches!(typed[0].ty, Type::Data(DataType::GeoPolygon)) {
                    return Err(self.error(arguments[0].span, "`geo_contains` needs a geo_polygon"));
                }
                self.expect_number(&typed[1], arguments[1].span)?;
                self.expect_number(&typed[2], arguments[2].span)?;
                (Function::GeoContains, Type::bool())
            }
            "geo_radius" => {
                arity(4, 4)?;
                self.expect_geo(&typed[0], arguments[0].span)?;
                for (argument, expression) in typed[1..].iter().zip(&arguments[1..]) {
                    self.expect_number(argument, expression.span)?;
                }
                (Function::GeoRadius, Type::bool())
            }
            "geo_near" => {
                arity(4, 4)?;
                let Expr::Column { position, .. } = &typed[0].expr else {
                    return Err(self.error(
                        arguments[0].span,
                        "`geo_near` reads one geo_point field, as in geo_near(location, $1, $2, 10)",
                    ));
                };
                let column = columns.get(*position).ok_or_else(|| {
                    self.error(
                        arguments[0].span,
                        "the first argument of `geo_near` names a field of the collection",
                    )
                })?;
                let Type::Data(DataType::GeoPoint) = &column.ty else {
                    return Err(self.error(
                        arguments[0].span,
                        format!(
                            "`geo_near` reads a geo_point field, and `{}` is {}",
                            column.name,
                            column.ty.name()
                        ),
                    ));
                };
                if column.encrypted {
                    return Err(self.error(
                        arguments[0].span,
                        format!(
                            "`{}` is encrypted, and a nearest-neighbor search would rank its \
                             coordinates in the clear; search a plaintext geo_point field",
                            column.name
                        ),
                    ));
                }
                self.expect_number(&typed[1], arguments[1].span)?;
                self.expect_number(&typed[2], arguments[2].span)?;
                self.expect_integer(&typed[3], arguments[3].span)?;
                if let Expr::Literal(value) = &typed[3].expr
                    && let Some(Number::Integer(k)) = Number::of(value)
                    && (k < 1 || k > crate::geo::MAX_K as i128)
                {
                    return Err(self.error(
                        arguments[3].span,
                        format!(
                            "`geo_near` takes between 1 and {} rows, and this is {k}",
                            crate::geo::MAX_K
                        ),
                    ));
                }
                (Function::GeoNear, Type::bool())
            }
            "contains_token" => {
                arity(2, 2)?;
                for (argument, expression) in typed.iter().zip(arguments) {
                    self.expect_text(argument, expression.span)?;
                }
                (Function::ContainsToken, Type::bool())
            }
            "match" | "search" => {
                arity(2, 2)?;
                self.expect_text(&typed[0], arguments[0].span)?;
                self.expect_text(&typed[1], arguments[1].span)?;
                (Function::Match, Type::bool())
            }
            "partial_match" => {
                arity(2, 2)?;
                self.expect_text(&typed[0], arguments[0].span)?;
                self.expect_text(&typed[1], arguments[1].span)?;
                (Function::PartialMatch, Type::bool())
            }
            "partial_score" => {
                arity(2, 2)?;
                self.expect_text(&typed[0], arguments[0].span)?;
                self.expect_text(&typed[1], arguments[1].span)?;
                (Function::PartialScore, Type::Data(DataType::F64))
            }
            "should_match" => {
                arity(3, 3)?;
                self.expect_text(&typed[0], arguments[0].span)?;
                self.expect_text(&typed[1], arguments[1].span)?;
                self.expect_integer(&typed[2], arguments[2].span)?;
                if let Expr::Literal(value) = &typed[2].expr
                    && let Some(Number::Integer(min_m)) = Number::of(value)
                    && min_m < 1
                {
                    return Err(self.error(
                        arguments[2].span,
                        "`should_match` minimum match count must be at least 1".to_owned(),
                    ));
                }
                (Function::ShouldMatch, Type::bool())
            }
            "multi_match" | "multi_score" => {
                arity(3, 1 + crate::catalog::MAX_KEY_FIELDS * 2)?;
                if (typed.len() - 1) % 2 != 0 {
                    return Err(self.error(
                        span,
                        format!(
                            "`{word}` takes `(query, field1, boost1, ...)` in field/boost pairs"
                        ),
                    ));
                }
                self.expect_text(&typed[0], arguments[0].span)?;
                for (chunk, expr_chunk) in typed[1..]
                    .chunks_exact(2)
                    .zip(arguments[1..].chunks_exact(2))
                {
                    self.expect_text(&chunk[0], expr_chunk[0].span)?;
                    self.expect_number(&chunk[1], expr_chunk[1].span)?;
                    if let Expr::Literal(value) = &chunk[1].expr
                        && let Some(n) = Number::of(value)
                    {
                        let b = n.to_f64();
                        if !b.is_finite() || b <= 0.0 || b > 1000.0 {
                            return Err(self.error(
                                expr_chunk[1].span,
                                "boost weight must be finite and in (0, 1000]".to_owned(),
                            ));
                        }
                    }
                }
                if word == "multi_match" {
                    (Function::MultiMatch, Type::bool())
                } else {
                    (Function::MultiScore, Type::Data(DataType::F64))
                }
            }
            "fuzzy_match" => {
                arity(2, 3)?;
                self.expect_text(&typed[0], arguments[0].span)?;
                self.expect_text(&typed[1], arguments[1].span)?;
                if let Some((arg, expr)) = typed.get(2).zip(arguments.get(2)) {
                    self.expect_integer(arg, expr.span)?;
                    if let Expr::Literal(value) = &arg.expr
                        && let Some(Number::Integer(d)) = Number::of(value)
                        && (d < 0 || d > crate::text_analysis::MAX_FUZZY_DISTANCE as i128)
                    {
                        return Err(self.error(
                            expr.span,
                            format!(
                                "`fuzzy_match` edit distance must be between 0 and {}",
                                crate::text_analysis::MAX_FUZZY_DISTANCE
                            ),
                        ));
                    }
                }
                (Function::FuzzyMatch, Type::bool())
            }
            "phrase_match" => {
                arity(2, 3)?;
                self.expect_text(&typed[0], arguments[0].span)?;
                self.expect_text(&typed[1], arguments[1].span)?;
                if let Some((arg, expr)) = typed.get(2).zip(arguments.get(2)) {
                    self.expect_integer(arg, expr.span)?;
                    if let Expr::Literal(value) = &arg.expr
                        && let Some(Number::Integer(s)) = Number::of(value)
                        && (s < 0 || s > i128::from(crate::fulltext::MAX_PHRASE_SLOP))
                    {
                        return Err(self.error(
                            expr.span,
                            format!(
                                "`phrase_match` slop must be between 0 and {}",
                                crate::fulltext::MAX_PHRASE_SLOP
                            ),
                        ));
                    }
                }
                (Function::PhraseMatch, Type::bool())
            }
            "synonym_match" => {
                arity(3, 3)?;
                for (argument, expression) in typed.iter().zip(arguments) {
                    self.expect_text(argument, expression.span)?;
                }
                (Function::SynonymMatch, Type::bool())
            }
            "rrf" => {
                arity(2, 3)?;
                self.expect_number(&typed[0], arguments[0].span)?;
                self.expect_number(&typed[1], arguments[1].span)?;
                if let Some((arg, expr)) = typed.get(2).zip(arguments.get(2)) {
                    self.expect_number(arg, expr.span)?;
                    if let Expr::Literal(value) = &arg.expr
                        && let Some(n) = Number::of(value)
                        && (!n.to_f64().is_finite() || n.to_f64() <= 0.0)
                    {
                        return Err(self.error(
                            expr.span,
                            "`rrf` smoothing constant `k` must be > 0".to_owned(),
                        ));
                    }
                }
                (Function::Rrf, Type::Data(DataType::F64))
            }
            "hybrid_score" => {
                arity(2, 3)?;
                self.expect_number(&typed[0], arguments[0].span)?;
                self.expect_number(&typed[1], arguments[1].span)?;
                if let Some((arg, expr)) = typed.get(2).zip(arguments.get(2)) {
                    self.expect_number(arg, expr.span)?;
                    if let Expr::Literal(value) = &arg.expr
                        && let Some(n) = Number::of(value)
                    {
                        let a = n.to_f64();
                        if !a.is_finite() || !(0.0..=1.0).contains(&a) {
                            return Err(self.error(
                                expr.span,
                                "`hybrid_score` alpha must be in [0.0, 1.0]".to_owned(),
                            ));
                        }
                    }
                }
                (Function::HybridScore, Type::Data(DataType::F64))
            }
            "score" => {
                arity(2, 2)?;
                self.expect_text(&typed[0], arguments[0].span)?;
                self.expect_text(&typed[1], arguments[1].span)?;
                (Function::Score, Type::Data(DataType::F64))
            }
            "highlight" => {
                arity(2, 4)?;
                for (argument, expression) in typed.iter().zip(arguments) {
                    self.expect_text(argument, expression.span)?;
                }
                let function = if typed.len() == 2 {
                    Function::Highlight
                } else if typed.len() == 4 {
                    Function::HighlightWith
                } else {
                    return Err(self.error(
                        arguments[0].span,
                        "`highlight` takes a text and a query, or a text, a query, and the two \
                         pieces of markup that open and close a match",
                    ));
                };
                (function, Type::Data(DataType::Text))
            }
            "highlight_natural" => {
                arity(2, 4)?;
                for (argument, expression) in typed.iter().zip(arguments) {
                    self.expect_text(argument, expression.span)?;
                }
                let function = if typed.len() == 2 {
                    Function::HighlightNatural
                } else if typed.len() == 4 {
                    Function::HighlightNaturalWith
                } else {
                    return Err(self.error(
                        arguments[0].span,
                        "`highlight_natural` takes a text and a query, or a text, a query, and \
                         opening/closing markup strings",
                    ));
                };
                (function, Type::Data(DataType::Text))
            }
            "snippet_natural" => {
                arity(3, 3)?;
                self.expect_text(&typed[0], arguments[0].span)?;
                self.expect_text(&typed[1], arguments[1].span)?;
                self.expect_integer(&typed[2], arguments[2].span)?;
                (Function::SnippetNatural, Type::Data(DataType::Text))
            }
            "highlight_partial" => {
                arity(2, 4)?;
                for (argument, expression) in typed.iter().zip(arguments) {
                    self.expect_text(argument, expression.span)?;
                }
                let function = if typed.len() == 2 {
                    Function::HighlightPartial
                } else if typed.len() == 4 {
                    Function::HighlightPartialWith
                } else {
                    return Err(self.error(
                        arguments[0].span,
                        "`highlight_partial` takes a text and a query, or a text, a query, and \
                         opening/closing markup strings",
                    ));
                };
                (function, Type::Data(DataType::Text))
            }
            "snippet_partial" => {
                arity(3, 3)?;
                self.expect_text(&typed[0], arguments[0].span)?;
                self.expect_text(&typed[1], arguments[1].span)?;
                self.expect_integer(&typed[2], arguments[2].span)?;
                (Function::SnippetPartial, Type::Data(DataType::Text))
            }
            "vector_dot" => {
                arity(2, 2)?;
                for (argument, expression) in typed.iter().zip(arguments) {
                    self.expect_vector(argument, expression.span)?;
                }
                (Function::VectorDot, Type::Data(DataType::F64))
            }
            "vector_norm" => {
                arity(1, 1)?;
                self.expect_vector(&typed[0], arguments[0].span)?;
                (Function::VectorNorm, Type::Data(DataType::F64))
            }
            "vector_normalize" => {
                arity(1, 1)?;
                self.expect_vector(&typed[0], arguments[0].span)?;
                let dimensions = match &typed[0].ty {
                    Type::Data(DataType::Vector { dimensions }) => *dimensions,
                    _ => unreachable!("expect_vector checked the type"),
                };
                (
                    Function::VectorNormalize,
                    Type::Data(DataType::Vector { dimensions }),
                )
            }
            "vector_centroid" => {
                arity(1, 64)?;
                for (argument, expression) in typed.iter().zip(arguments) {
                    self.expect_vector(argument, expression.span)?;
                }
                let dimensions = match &typed[0].ty {
                    Type::Data(DataType::Vector { dimensions }) => *dimensions,
                    _ => unreachable!("expect_vector checked the type"),
                };
                (
                    Function::VectorCentroid,
                    Type::Data(DataType::Vector { dimensions }),
                )
            }
            "ml_score" | "ml_class" => {
                if typed.len() < 2 {
                    return Err(self.error(
                        arguments[0].span,
                        "`ml_score` takes a model and at least one field, as in \
                         `ml_score(\"{...}\", age, income)`",
                    ));
                }
                // The model is the first argument and may be a literal or a
                // field that holds the model JSON. The features follow, and
                // every one of them is a number.
                self.expect_text(&typed[0], arguments[0].span)?;
                for (argument, expression) in typed.iter().zip(arguments).skip(1) {
                    self.expect_number(argument, expression.span)?;
                }
                if word == "ml_class" {
                    (Function::MlClass, Type::bool())
                } else {
                    (Function::MlScore, Type::Data(DataType::F64))
                }
            }
            "snippet" => {
                arity(3, 3)?;
                self.expect_text(&typed[0], arguments[0].span)?;
                self.expect_text(&typed[1], arguments[1].span)?;
                self.expect_integer(&typed[2], arguments[2].span)?;
                (Function::Snippet, Type::Data(DataType::Text))
            }
            "nearest" => {
                arity(3, 4)?;
                let Expr::Column { position, .. } = &typed[0].expr else {
                    return Err(self.error(
                        arguments[0].span,
                        "`nearest` reads one vector field, as in nearest(embedding, $1, 10)",
                    ));
                };
                let column = columns.get(*position).ok_or_else(|| {
                    self.error(
                        arguments[0].span,
                        "the first argument of `nearest` names a field of the collection",
                    )
                })?;
                let Type::Data(DataType::Vector { dimensions }) = &column.ty else {
                    return Err(self.error(
                        arguments[0].span,
                        format!(
                            "`nearest` reads a vector field, and `{}` is {}",
                            column.name,
                            column.ty.name()
                        ),
                    ));
                };
                let dimensions = *dimensions;
                if column.encrypted {
                    return Err(self.error(
                        arguments[0].span,
                        format!(
                            "`{}` is encrypted, and a nearest-neighbor search would rank its \
                             values in the clear; search a plaintext vector field",
                            column.name
                        ),
                    ));
                }
                match &typed[1].ty {
                    Type::Data(DataType::Vector { dimensions: given }) if *given != dimensions => {
                        return Err(self.error(
                            arguments[1].span,
                            format!(
                                "the query vector has {given} dimensions, but `{}` holds \
                                 vector({dimensions})",
                                column.name
                            ),
                        ));
                    }
                    Type::Data(DataType::Vector { .. } | DataType::Json) | Type::Null => {}
                    other => {
                        return Err(self.error(
                            arguments[1].span,
                            format!(
                                "the second argument of `nearest` is a vector, and this is {}",
                                other.name()
                            ),
                        ));
                    }
                }
                if let Expr::Literal(Value::Json(serde_json::Value::Array(items))) = &typed[1].expr
                {
                    if items.len() != dimensions as usize {
                        return Err(self.error(
                            arguments[1].span,
                            format!(
                                "the query vector has {} dimensions, but `{}` holds \
                                 vector({dimensions})",
                                items.len(),
                                column.name
                            ),
                        ));
                    }
                    if !items.iter().all(|item| item.as_f64().is_some()) {
                        return Err(self.error(
                            arguments[1].span,
                            "every value of the query vector is a number",
                        ));
                    }
                }
                self.expect_integer(&typed[2], arguments[2].span)?;
                if let Expr::Literal(value) = &typed[2].expr
                    && let Some(Number::Integer(k)) = Number::of(value)
                    && (k < 1 || k > MAX_K as i128)
                {
                    return Err(self.error(
                        arguments[2].span,
                        format!("`nearest` takes between 1 and {MAX_K} rows, and this is {k}"),
                    ));
                }
                if let Some(metric) = typed.get(3) {
                    let word = match &metric.expr {
                        Expr::Literal(Value::String(text) | Value::Text(text)) => text.to_string(),
                        _ => {
                            return Err(self.error(
                                arguments[3].span,
                                "the metric of `nearest` is the word \"l2\" or \"cosine\"",
                            ));
                        }
                    };
                    if VectorMetric::parse(&word).is_none() {
                        return Err(self.error(
                            arguments[3].span,
                            "the metric of `nearest` is \"l2\" or \"cosine\"",
                        ));
                    }
                }
                (Function::Nearest, Type::bool())
            }
            "json_get" | "json_text" => {
                arity(2, 2)?;
                if !matches!(typed[0].ty, Type::Data(DataType::Json)) {
                    return Err(self.error(arguments[0].span, "the first argument must be json"));
                }
                self.expect_text(&typed[1], arguments[1].span)?;
                (
                    if word == "json_get" {
                        Function::JsonGet
                    } else {
                        Function::JsonText
                    },
                    if word == "json_get" {
                        Type::Data(DataType::Json)
                    } else {
                        text.clone()
                    },
                )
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
            _ if !self.catalog.functions_named(name).is_empty() => {
                return self.user_function(name, arguments, distinct, star, columns, span);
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
                    "json_get",
                    "json_text",
                    "vector_distance",
                    "vector_similarity",
                    "geo_distance",
                    "geo_within",
                    "geo_radius",
                    "geo_near",
                    "contains_token",
                    "match",
                    "search",
                    "should_match",
                    "multi_match",
                    "multi_score",
                    "partial_match",
                    "partial_score",
                    "fuzzy_match",
                    "phrase_match",
                    "synonym_match",
                    "highlight",
                    "highlight_natural",
                    "highlight_partial",
                    "snippet",
                    "snippet_natural",
                    "snippet_partial",
                    "rrf",
                    "hybrid_score",
                    "score",
                    "nearest",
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
                    "int4range",
                    "int8range",
                    "daterange",
                    "tsrange",
                    "range_contains",
                    "range_overlaps",
                    "is_empty",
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

    fn expect_text(&self, typed: &Typed, span: Span) -> SpydResult<()> {
        if typed.ty.is_textual() || matches!(typed.ty, Type::Null) {
            Ok(())
        } else {
            Err(self.error(
                span,
                format!("expected a string, and this is {}", typed.ty.name()),
            ))
        }
    }

    fn expect_vector(&self, typed: &Typed, span: Span) -> SpydResult<()> {
        match &typed.ty {
            Type::Null => Ok(()),
            Type::Data(DataType::Vector { .. }) => Ok(()),
            other => Err(self.error(
                span,
                format!("expected a vector, and this is {}", other.name()),
            )),
        }
    }

    fn expect_integer(&self, typed: &Typed, span: Span) -> SpydResult<()> {
        match &typed.ty {
            Type::Null => Ok(()),
            Type::Data(data_type) if is_integer_type(data_type) => Ok(()),
            other => Err(self.error(
                span,
                format!("expected a whole number, and this is {}", other.name()),
            )),
        }
    }

    fn expect_number(&self, typed: &Typed, span: Span) -> SpydResult<Type> {
        if typed.ty.is_numeric() || matches!(typed.ty, Type::Null) {
            Ok(typed.ty.clone())
        } else {
            Err(self.error(
                span,
                format!("expected a number, and this is {}", typed.ty.name()),
            ))
        }
    }

    fn expect_instant(&self, typed: &Typed, span: Span) -> SpydResult<()> {
        match &typed.ty {
            Type::Null | Type::Data(DataType::Timestamp | DataType::Date) => Ok(()),
            other => Err(self.error(
                span,
                format!("expected a timestamp, and this is {}", other.name()),
            )),
        }
    }

    /// Check that a value may be a bound of a range of `kind`.
    ///
    /// The bounds of an integer range are whole numbers, the bounds of a date
    /// or a timestamp range are instants, and any bound may be written as the
    /// text of one, which is how `daterange("2026-01-01", ...)` reads.
    fn expect_range_bound(
        &self,
        kind: spyd_core::types::range::RangeKind,
        typed: &Typed,
        span: Span,
    ) -> SpydResult<()> {
        let fits = match &typed.ty {
            Type::Null => true,
            Type::Data(DataType::String { .. } | DataType::Text) => true,
            Type::Data(data_type) if kind == RangeKind::Int4 || kind == RangeKind::Int8 => {
                is_integer_type(data_type)
            }
            Type::Data(DataType::Timestamp | DataType::Date)
                if kind == RangeKind::Date || kind == RangeKind::Timestamp =>
            {
                true
            }
            _ => false,
        };
        if fits {
            Ok(())
        } else {
            Err(self.error(
                span,
                format!(
                    "the bounds of {} are values of {}, and this is {}",
                    kind.name(),
                    kind.bound_type(),
                    typed.ty.name()
                ),
            ))
        }
    }

    fn expect_geo(&self, typed: &Typed, span: Span) -> SpydResult<()> {
        match &typed.ty {
            Type::Null | Type::Data(DataType::GeoPoint) => Ok(()),
            Type::Data(DataType::GeoPolygon) => Err(self.error(
                span,
                "`geo_polygon` is not supported yet; the argument must be a geo_point",
            )),
            other => Err(self.error(
                span,
                format!("expected a geo point, and this is {}", other.name()),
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

/// The equalities of the condition of a join or a merge: pairs of a value
/// that reads only the left side and one that reads only the right side, with
/// the positions of the right side counted from the start of its own row.
///
/// They are what lets the two sides meet through a hash table instead of
/// comparing every row with every row. A condition without one is still
/// correct; it is compared row by row.
fn equalities(condition: &Expr, width: usize) -> Vec<(Expr, Expr, Collation)> {
    let conjuncts: Vec<&Expr> = match condition {
        Expr::And(operands) => operands.iter().collect(),
        other => vec![other],
    };
    let mut equal = Vec::new();
    for conjunct in conjuncts {
        let Expr::Compare {
            op: CompareOp::Equal,
            left: a,
            right: b,
            collation,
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
        equal.push((on_left, on_right, *collation));
    }
    equal
}

/// The expression that reads column `position` of `columns`, with the
/// collation that the column has.
///
/// Every reference to a column is built here, so that the collation of the
/// field reaches the expression that compares, sorts, groups, or joins it.
fn column_ref(columns: &[Column], position: usize) -> Expr {
    Expr::Column {
        position,
        collation: columns
            .get(position)
            .map_or(Collation::Binary, |column| column.collation),
    }
}

/// Analyze a standalone scalar expression string into `Expr` + `DataType`
/// (used for FROM-less SQL `SELECT my_udf(...)`).
pub(crate) fn analyze_scalar_expression(
    catalog: &Catalog,
    source_text: &str,
    session: Option<&Session>,
    tenant: Option<u64>,
) -> SpydResult<(Expr, DataType)> {
    let ast_expr = crate::parser::parse_expression(source_text)?;
    let mut analyzer = Analyzer::new(
        catalog,
        source_text,
        session,
        None,
        tenant,
        None,
        TriggerScope::None,
    );
    let typed = analyzer.expression(&ast_expr, &[])?;
    let dt = match typed.ty {
        Type::Data(dt) => dt,
        Type::Interval => DataType::I64,
        Type::Null => DataType::Text,
    };
    Ok((typed.expr, dt))
}

fn is_udf_block_source(source: &str) -> bool {
    let s = source.trim_start();
    if s.starts_with('{') {
        return true;
    }
    let lower = s.to_ascii_lowercase();
    ["let", "return", "while", "repeat", "for", "if"]
        .iter()
        .any(|kw| {
            lower.starts_with(kw)
                && lower
                    .as_bytes()
                    .get(kw.len())
                    .is_none_or(|b| !b.is_ascii_alphanumeric() && *b != b'_')
        })
}

fn validate_udf_block_stmts(
    stmts: &[AnalyzedProcStmt],
    allow_table_yield: bool,
    source: &str,
    span: Span,
) -> SpydResult<()> {
    for stmt in stmts {
        match stmt {
            AnalyzedProcStmt::Let { .. }
            | AnalyzedProcStmt::Set { .. }
            | AnalyzedProcStmt::Return { .. }
            | AnalyzedProcStmt::Raise { .. }
            | AnalyzedProcStmt::Break
            | AnalyzedProcStmt::Continue => {}
            AnalyzedProcStmt::If {
                branches,
                otherwise,
            } => {
                for (_, body) in branches {
                    validate_udf_block_stmts(body, allow_table_yield, source, span)?;
                }
                if let Some(body) = otherwise {
                    validate_udf_block_stmts(body, allow_table_yield, source, span)?;
                }
            }
            AnalyzedProcStmt::Case {
                branches,
                otherwise,
                ..
            } => {
                for (_, body) in branches {
                    validate_udf_block_stmts(body, allow_table_yield, source, span)?;
                }
                if let Some(body) = otherwise {
                    validate_udf_block_stmts(body, allow_table_yield, source, span)?;
                }
            }
            AnalyzedProcStmt::While { body, .. } | AnalyzedProcStmt::Repeat { body, .. } => {
                validate_udf_block_stmts(body, allow_table_yield, source, span)?;
            }
            AnalyzedProcStmt::ReturnNext { .. }
            | AnalyzedProcStmt::ReturnQuery { .. }
            | AnalyzedProcStmt::SelectInto { .. }
            | AnalyzedProcStmt::DeclareCursor { .. }
            | AnalyzedProcStmt::FetchCursor { .. }
            | AnalyzedProcStmt::CloseCursor { .. } => {
                if !allow_table_yield {
                    return Err(semantic_error(
                        source,
                        span,
                        "cursors, queries, and RETURN NEXT/QUERY are only allowed inside table-valued functions or procedures",
                    ));
                }
            }
            AnalyzedProcStmt::ForQuery { body, .. } | AnalyzedProcStmt::ForCursor { body, .. } => {
                if !allow_table_yield {
                    return Err(semantic_error(
                        source,
                        span,
                        "query/cursor loops are only allowed inside table-valued functions or procedures",
                    ));
                }
                validate_udf_block_stmts(body, allow_table_yield, source, span)?;
            }
            AnalyzedProcStmt::Query { .. }
            | AnalyzedProcStmt::TryCatch { .. }
            | AnalyzedProcStmt::Savepoint(_)
            | AnalyzedProcStmt::RollbackToSavepoint(_)
            | AnalyzedProcStmt::ReleaseSavepoint(_)
            | AnalyzedProcStmt::Call { .. }
            | AnalyzedProcStmt::Transaction { .. } => {
                return Err(semantic_error(
                    source,
                    span,
                    "writes, savepoints, transactions, and nested CALL statements are not allowed inside functions",
                ));
            }
        }
    }
    Ok(())
}

fn first_return_type(stmts: &[AnalyzedProcStmt]) -> Option<DataType> {
    for stmt in stmts {
        match stmt {
            AnalyzedProcStmt::Return {
                expression: Some(expr),
            } => return Some(expr.ty.clone()),
            AnalyzedProcStmt::If {
                branches,
                otherwise,
            }
            | AnalyzedProcStmt::Case {
                branches,
                otherwise,
                ..
            } => {
                for (_, body) in branches {
                    if let Some(dt) = first_return_type(body) {
                        return Some(dt);
                    }
                }
                if let Some(body) = otherwise
                    && let Some(dt) = first_return_type(body)
                {
                    return Some(dt);
                }
            }
            AnalyzedProcStmt::While { body, .. } | AnalyzedProcStmt::Repeat { body, .. } => {
                if let Some(dt) = first_return_type(body) {
                    return Some(dt);
                }
            }
            _ => {}
        }
    }
    None
}

fn remap_expr_params(expr: &mut Expr, collected: &Parameters, declared: &[ProcedureParameter]) {
    if collected.positional > 0 || collected.named.is_empty() {
        return;
    }
    let mapping: Vec<usize> = collected
        .named
        .iter()
        .map(|name| declared.iter().position(|p| p.name == *name).unwrap_or(0))
        .collect();
    expr.visit_mut(&mut |node| {
        if let Expr::Parameter(idx) = node
            && let Some(&mapped) = mapping.get(*idx)
        {
            *idx = mapped;
        }
    });
}

fn compile_uda_expr(
    catalog: &Catalog,
    expr_source: &str,
    session: Option<&Session>,
    tenant: Option<u64>,
    params: &[ProcedureParameter],
    expected: &DataType,
    span: Span,
) -> SpydResult<Expr> {
    let expr_ast = crate::parser::parse_expression(expr_source)?;
    let mut analyzer = Analyzer::new(
        catalog,
        expr_source,
        session,
        None,
        tenant,
        Some(params),
        TriggerScope::None,
    );
    let typed = analyzer.expression(&expr_ast, &[])?;
    let mut expr = analyzer.assignable(typed, expected, expr_ast.span)?;
    remap_expr_params(&mut expr, &analyzer.parameters, params);
    let _ = span;
    Ok(expr)
}

/// The span of the text that a source came from, for an error.
fn source_span(source: &Source) -> Span {
    match source {
        Source::Collection(name) => name.span,
        Source::Subquery(query) => query.span,
        Source::TableFunction { span, .. } => *span,
        Source::System(span) => *span,
    }
}

/// Whether a query reads a collection or a common table expression called
/// `name`, at any depth.
///
/// A definition of a `with recursive` block is recursive only when it reads
/// its own name, so the analyzer looks for the name before it decides how to
/// resolve the definition.
fn reads_name(query: &Query, name: &str) -> bool {
    source_reads_name(&query.source, name)
        || query
            .operations
            .iter()
            .any(|operation| operation_reads_name(operation, name))
}

fn source_reads_name(source: &Source, name: &str) -> bool {
    match source {
        Source::Collection(collection) => collection.value == name,
        Source::Subquery(query) => reads_name(query, name),
        Source::TableFunction { arguments, .. } => arguments
            .iter()
            .any(|argument| expression_reads_name(argument, name)),
        Source::System(_) => false,
    }
}

fn operation_reads_name(operation: &Operation, name: &str) -> bool {
    let projections = |projections: &[ast::Projection]| {
        projections
            .iter()
            .any(|projection| expression_reads_name(&projection.expression, name))
    };
    let groupings = |items: &[ast::GroupingItem]| {
        items.iter().any(|item| {
            item.keys()
                .iter()
                .any(|key| expression_reads_name(&key.expression, name))
        })
    };
    let expressions = |expressions: &[Expression]| {
        expressions
            .iter()
            .any(|expression| expression_reads_name(expression, name))
    };
    match &operation.kind {
        OperationKind::Where(expression)
        | OperationKind::Take(expression)
        | OperationKind::Skip(expression)
        | OperationKind::Refresh(expression)
        | OperationKind::Unnest { expression, .. } => expression_reads_name(expression, name),
        OperationKind::Walk { hops, start, .. } => {
            expression_reads_name(hops, name)
                || start
                    .as_ref()
                    .is_some_and(|e| expression_reads_name(e, name))
        }
        OperationKind::GraphAlgo { kind, from, to } => {
            use crate::ast::GraphAlgoKind;
            from.value == name
                || to.value == name
                || match kind {
                    GraphAlgoKind::ShortestPath {
                        start,
                        target,
                        max_hops,
                        weight,
                        ..
                    } => {
                        start
                            .as_ref()
                            .is_some_and(|e| expression_reads_name(e, name))
                            || expression_reads_name(target, name)
                            || max_hops
                                .as_ref()
                                .is_some_and(|e| expression_reads_name(e, name))
                            || weight.as_ref().is_some_and(|w| w.value == name)
                    }
                    GraphAlgoKind::Degree { node } => node
                        .as_ref()
                        .is_some_and(|e| expression_reads_name(e, name)),
                    GraphAlgoKind::PageRank {
                        damping,
                        tolerance,
                        iterations,
                    } => {
                        damping
                            .as_ref()
                            .is_some_and(|e| expression_reads_name(e, name))
                            || tolerance
                                .as_ref()
                                .is_some_and(|e| expression_reads_name(e, name))
                            || iterations
                                .as_ref()
                                .is_some_and(|e| expression_reads_name(e, name))
                    }
                    GraphAlgoKind::Communities { iterations } => iterations
                        .as_ref()
                        .is_some_and(|e| expression_reads_name(e, name)),
                    GraphAlgoKind::Betweenness { normalized } => normalized
                        .as_ref()
                        .is_some_and(|e| expression_reads_name(e, name)),
                    GraphAlgoKind::Components
                    | GraphAlgoKind::StronglyConnectedComponents
                    | GraphAlgoKind::Closeness
                    | GraphAlgoKind::Triangles => false,
                }
        }
        OperationKind::Pick(items)
        | OperationKind::Extend(items)
        | OperationKind::Window(items)
        | OperationKind::Returning(items) => projections(items),
        OperationKind::Group(items) => groupings(items),
        OperationKind::Aggregate { aggregates, by } => projections(aggregates) || groupings(by),
        OperationKind::Sort(keys) => keys
            .iter()
            .any(|key| expression_reads_name(&key.expression, name)),
        OperationKind::Distinct(items) | OperationKind::Hint(items) => expressions(items),
        OperationKind::Get(pairs) => pairs
            .iter()
            .any(|(_, expression)| expression_reads_name(expression, name)),
        OperationKind::Join {
            source, condition, ..
        } => {
            source_reads_name(source, name)
                || condition
                    .as_ref()
                    .is_some_and(|condition| expression_reads_name(condition, name))
        }
        OperationKind::SetOperation { source, .. } => source_reads_name(source, name),
        OperationKind::Insert { rows, .. } | OperationKind::Upsert { rows, .. } => {
            expressions(rows)
        }
        OperationKind::Set(assignments) => assignments
            .iter()
            .any(|assignment| expression_reads_name(&assignment.value, name)),
        OperationKind::Omit(_)
        | OperationKind::Rename(_)
        | OperationKind::Count
        | OperationKind::Delete
        | OperationKind::Consistency(_)
        | OperationKind::LockRows(_)
        | OperationKind::Stats(_)
        | OperationKind::Queries(_) => false,
    }
}

fn expression_reads_name(expression: &Expression, name: &str) -> bool {
    match &expression.kind {
        ExpressionKind::Exists(query) | ExpressionKind::Subquery(query) => reads_name(query, name),
        ExpressionKind::Literal(_) | ExpressionKind::Parameter(_) | ExpressionKind::Field(_) => {
            false
        }
        ExpressionKind::Unary { operand, .. }
        | ExpressionKind::IsNull { operand, .. }
        | ExpressionKind::Cast { operand, .. }
        | ExpressionKind::Collate { operand, .. } => expression_reads_name(operand, name),
        ExpressionKind::And(operands)
        | ExpressionKind::Or(operands)
        | ExpressionKind::Array(operands) => operands
            .iter()
            .any(|operand| expression_reads_name(operand, name)),
        ExpressionKind::Binary { left, right, .. } => {
            expression_reads_name(left, name) || expression_reads_name(right, name)
        }
        ExpressionKind::InList { operand, list, .. } => {
            expression_reads_name(operand, name)
                || list.iter().any(|item| expression_reads_name(item, name))
        }
        ExpressionKind::InExpression { operand, set, .. } => {
            expression_reads_name(operand, name) || expression_reads_name(set, name)
        }
        ExpressionKind::Between {
            operand, low, high, ..
        } => {
            expression_reads_name(operand, name)
                || expression_reads_name(low, name)
                || expression_reads_name(high, name)
        }
        ExpressionKind::Like {
            operand, pattern, ..
        } => expression_reads_name(operand, name) || expression_reads_name(pattern, name),
        ExpressionKind::Call {
            arguments, over, ..
        } => {
            arguments
                .iter()
                .any(|argument| expression_reads_name(argument, name))
                || over.as_ref().is_some_and(|over| {
                    over.partition_by
                        .iter()
                        .chain(over.sort_by.iter().map(|key| &key.expression))
                        .any(|expression| expression_reads_name(expression, name))
                        || over.frame.as_ref().is_some_and(|frame| {
                            [&frame.start, &frame.end]
                                .into_iter()
                                .any(|bound| match bound {
                                    ast::FrameBound::Preceding(offset)
                                    | ast::FrameBound::Following(offset) => {
                                        expression_reads_name(offset, name)
                                    }
                                    _ => false,
                                })
                        })
                })
        }
        ExpressionKind::Case {
            operand,
            branches,
            otherwise,
        } => {
            operand
                .as_ref()
                .is_some_and(|operand| expression_reads_name(operand, name))
                || branches.iter().any(|(condition, result)| {
                    expression_reads_name(condition, name) || expression_reads_name(result, name)
                })
                || otherwise
                    .as_ref()
                    .is_some_and(|otherwise| expression_reads_name(otherwise, name))
        }
        ExpressionKind::Object(entries) => entries
            .iter()
            .any(|(_, value)| expression_reads_name(value, name)),
        ExpressionKind::Index { operand, index } => {
            expression_reads_name(operand, name) || expression_reads_name(index, name)
        }
    }
}

/// The word that writes a set operation.
fn set_operator_name(operator: SetOperator) -> &'static str {
    match operator {
        SetOperator::Union => "union",
        SetOperator::UnionAll => "union all",
        SetOperator::Intersect => "intersect",
        SetOperator::IntersectAll => "intersect all",
        SetOperator::Except => "except",
        SetOperator::ExceptAll => "except all",
    }
}

/// Add casts to a plan so that every column has the type of the target that
/// the two sides of a set operation agreed on, or the type of the base term of
/// a recursive definition.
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
                operand: Box::new(column_ref(columns, position)),
                target: target.data_type(),
            }
        } else {
            column_ref(columns, position)
        };
        expressions.push(expression);
        out.push(Column {
            name: column.name.clone(),
            qualifier: column.qualifier.clone(),
            encrypted: column.encrypted,
            // A cast of a text to another text keeps its values, and with
            // them the collation of the column that it reads.
            collation: column.collation,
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
            collation: field.collation,
        })
        .collect::<Vec<_>>();
    let needed = vec![true; columns.len()];
    // The flag says whether this scan has a rollup to apply, not whether the
    // engine has the feature: a collection without rules reads its rows as they
    // were stored, and a plan over it may be cached.
    let downsample = !collection.downsample.is_empty();
    Plan::Scan(Box::new(Scan {
        field_ids: fields.iter().map(|field| field.id).collect(),
        columns,
        collection,
        access: Access::Full,
        filter: None,
        security_filter: None,
        masks: Vec::new(),
        audit_rules: Vec::new(),
        needed,
        hint_index: None,
        materialized: None,
        downsample,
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

/// The identity of an analyzed key of a grouping, so that a key that several
/// grouping sets name is grouped once and has one output column.
///
/// The analyzed tree is what decides the value of a key, and its debug form
/// records that tree exactly: `a` and `users.a` both analyze to the same
/// column, and so do two spellings of `a + 1`. Two forms that differ are
/// treated as different keys, which at worst names a second column of the
/// same value rather than merging two keys that differ.
fn key_identity(expression: &Expr) -> String {
    format!("{expression:?}")
}

/// Combine the sets that a grouping holds so far with the sets that one item
/// of it offers: every set so far crosses with every alternative of the item.
///
/// `Err(count)` is the number of sets that the combination would produce,
/// which is more than [`MAX_GROUPING_SETS`]: the caller refuses the grouping
/// before it runs, and names that count in the error. A product too large for
/// a `usize` is reported as `usize::MAX`.
fn combine_grouping_sets(
    current: &[Vec<usize>],
    alternatives: &[Vec<usize>],
) -> Result<Vec<Vec<usize>>, usize> {
    let count = current.len().saturating_mul(alternatives.len());
    if count > MAX_GROUPING_SETS {
        return Err(count);
    }
    let mut combined = Vec::with_capacity(count);
    for set in current {
        for alternative in alternatives {
            let mut union = set.clone();
            union.extend_from_slice(alternative);
            // A set that names a key twice groups by it once, and the keys of
            // a set are held in one order, so that two sets that hold the same
            // keys encode a group the same way. Repeated sets themselves are
            // kept: `grouping sets ((), ())` groups twice, and the rows of the
            // second grouping are produced again.
            union.sort_unstable();
            union.dedup();
            combined.push(union);
        }
    }
    Ok(combined)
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

/// Whether a rule policy failed because the collection it reached does not
/// have the row field that the rule reads. Such a rule applies only to the
/// collections that can evaluate it.
fn rule_context_is_missing(error: &SpydError) -> bool {
    matches!(
        error,
        SpydError::Query(spyd_core::error::QueryError::TypeError(message))
            if message.contains("no field")
    )
}

fn plan_has_aggregate(plan: &Plan) -> bool {
    match plan {
        Plan::Aggregate { .. } => true,
        Plan::Project { input, .. }
        | Plan::Filter { input, .. }
        | Plan::Sort { input, .. }
        | Plan::Limit { input, .. }
        | Plan::Distinct { input }
        | Plan::Count { input, .. }
        | Plan::Unnest { input, .. }
        | Plan::Window { input, .. } => plan_has_aggregate(input),
        _ => false,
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

/// Whether an argument of a procedure call may bind a parameter of the
/// declared type.
///
/// Numeric values may bind a narrower or wider numeric parameter, and text
/// may bind any string type; the exact value is checked when the call runs,
/// so an out-of-range number or an over-long string is refused there. A value
/// of another family, such as a string for a number, is refused here.
fn procedure_argument_fits(actual: &Type, declared: &DataType) -> bool {
    match actual {
        Type::Null => true,
        Type::Interval => matches!(declared, DataType::I64),
        Type::Data(actual) => {
            actual == declared
                || (is_numeric_type(actual) && is_numeric_type(declared))
                || (matches!(actual, DataType::String { .. } | DataType::Text)
                    && matches!(declared, DataType::String { .. } | DataType::Text))
        }
    }
}

/// Whether the expression holds a subquery, at any depth inside it.
fn contains_subquery(expr: &Expr) -> bool {
    let mut found = false;
    expr.visit(&mut |inner| {
        if matches!(
            inner,
            Expr::InSubquery { .. } | Expr::Exists { .. } | Expr::Scalar { .. }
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
                    | DataType::Uuid
                    | DataType::Inet
                    | DataType::Cidr
                    | DataType::Macaddr
                    | DataType::Bit { .. }
                    | DataType::VarBit { .. }
                    | DataType::Xml
            ) | (DataType::Bool, DataType::Bool)
                | (DataType::Bytes, DataType::Bytes)
                | (DataType::Uuid, DataType::Uuid)
                | (DataType::Inet, DataType::Inet)
                | (DataType::Cidr, DataType::Cidr)
                | (DataType::Macaddr, DataType::Macaddr)
                | (DataType::Xml, DataType::Xml)
                | (
                    DataType::Bit { .. } | DataType::VarBit { .. },
                    DataType::Bit { .. } | DataType::VarBit { .. }
                )
                | (
                    DataType::Timestamp | DataType::Date,
                    DataType::Timestamp | DataType::Date
                )
                | (_, DataType::Json)
                | (DataType::Json | DataType::Hstore, DataType::Hstore)
                | (DataType::Json, DataType::Composite { .. })
                | (DataType::Json, DataType::Vector { .. })
                | (DataType::Vector { .. }, DataType::Vector { .. })
                | (DataType::GeoPoint, DataType::GeoPoint)
        )
        || matches!((source, target), (DataType::Enum { variants: a }, DataType::Enum { variants: b }) if a == b)
}

/// The message of an error without the prefix of its kind.
fn plain(error: &spyd_core::SpydError) -> String {
    match error {
        spyd_core::SpydError::Query(spyd_core::error::QueryError::TypeError(message)) => {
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

/// The default of a field, stored as SpydQL text, as an expression to
/// compute for a row that leaves the field out.
pub fn default_expression(text: &str, data_type: &DataType, catalog: &Catalog) -> SpydResult<Expr> {
    let expression = crate::parser::parse_expression(text)?;
    let mut analyzer = Analyzer::new(catalog, text, None, None, None, None, TriggerScope::None);
    let typed = analyzer.expression(&expression, &[])?;
    if contains_subquery(&typed.expr) {
        return Err(semantic_error(
            text,
            expression.span,
            "a default is computed while a row is written, where there is no statement to run a \
             subquery in",
        ));
    }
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
) -> SpydResult<Vec<Value>> {
    let error = |message: String| -> spyd_core::SpydError {
        spyd_core::error::QueryError::TypeError(message).into()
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
fn convert_parameters(parameters: &Parameters, mut values: Vec<Value>) -> SpydResult<Vec<Value>> {
    for (index, data_type) in parameters.types.iter().enumerate() {
        let (Some(data_type), Some(value)) = (data_type, values.get_mut(index)) else {
            continue;
        };
        let name = match parameters.named.get(index) {
            Some(name) => format!("${name}"),
            None => format!("${}", index + 1),
        };
        *value = coerce(value, data_type).map_err(|error| -> spyd_core::SpydError {
            spyd_core::error::QueryError::TypeError(format!("parameter {name}: {}", plain(&error)))
                .into()
        })?;
    }
    Ok(values)
}
