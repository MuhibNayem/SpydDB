//! PostgreSQL SQL compatibility for the pgwire listener.
//!
//! Standard clients send SQL, not SpydQL. This module parses PostgreSQL
//! syntax, translates common data statements into SpydQL, answers the
//! server/session queries every driver sends, and returns a PostgreSQL SQLSTATE
//! for anything it cannot translate safely.

use std::collections::{HashMap, HashSet};

use crate::catalog::{Catalog, DEFAULT_SCHEMA};
use crate::database::Database;
use crate::security::Session;
use spyd_core::types::datum::{DataType as SpydDataType, Value};
use sqlparser::ast::Value as SqlValue;
use sqlparser::ast::*;
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::Parser;

#[derive(Debug, Clone)]
pub struct SqlError {
    pub code: &'static str,
    pub message: String,
}

impl SqlError {
    pub fn new(code: &'static str, message: impl Into<String>) -> SqlError {
        SqlError {
            code,
            message: message.into(),
        }
    }

    pub fn unsupported(feature: impl std::fmt::Display) -> SqlError {
        SqlError::new(
            "0A000",
            format!("SpydDB does not support this PostgreSQL construct yet: {feature}"),
        )
    }
}

#[derive(Debug, Clone)]
pub struct SqlColumn {
    pub name: String,
    pub data_type: SpydDataType,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IsolationLevel {
    ReadUncommitted,
    ReadCommitted,
    RepeatableRead,
    Serializable,
    Snapshot,
}

impl IsolationLevel {
    pub fn as_str(self) -> &'static str {
        match self {
            IsolationLevel::ReadUncommitted => "read uncommitted",
            IsolationLevel::ReadCommitted => "read committed",
            IsolationLevel::RepeatableRead => "repeatable read",
            IsolationLevel::Serializable => "serializable",
            IsolationLevel::Snapshot => "snapshot",
        }
    }
}

impl From<TransactionIsolationLevel> for IsolationLevel {
    fn from(level: TransactionIsolationLevel) -> IsolationLevel {
        match level {
            TransactionIsolationLevel::ReadUncommitted => IsolationLevel::ReadUncommitted,
            TransactionIsolationLevel::ReadCommitted => IsolationLevel::ReadCommitted,
            TransactionIsolationLevel::RepeatableRead => IsolationLevel::RepeatableRead,
            TransactionIsolationLevel::Serializable => IsolationLevel::Serializable,
            TransactionIsolationLevel::Snapshot => IsolationLevel::Snapshot,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CopyFormat {
    Csv,
    Json,
    /// A Parquet file: the format a lake and an export both use.
    Parquet,
    /// An ORC file.
    Orc,
    /// An Avro object container file.
    Avro,
    /// An Arrow IPC file.
    Arrow,
    /// Newline-delimited Protobuf, which needs a schema a declaration supplies.
    Protobuf,
}

#[derive(Debug, Clone)]
pub struct CopyColumn {
    pub name: String,
    pub data_type: SpydDataType,
}

pub enum Command {
    Spyd(String),
    Catalog(String),
    Rows {
        columns: Vec<SqlColumn>,
        rows: Vec<Vec<Value>>,
        tag: String,
    },
    CopyOut {
        table: String,
        columns: Vec<CopyColumn>,
        format: CopyFormat,
        header: bool,
    },
    CopyOutFile {
        table: String,
        columns: Vec<CopyColumn>,
        path: String,
        format: CopyFormat,
        header: bool,
    },
    CopyOutQuery {
        source: String,
        format: CopyFormat,
        header: bool,
    },
    CopyIn {
        table: String,
        columns: Vec<CopyColumn>,
        format: CopyFormat,
        header: bool,
    },
    CopyInFile {
        table: String,
        columns: Vec<CopyColumn>,
        path: String,
        format: CopyFormat,
        header: bool,
    },
    DeclareCursor {
        name: String,
        source: String,
    },
    FetchCursor {
        name: String,
        count: usize,
    },
    CloseCursor {
        name: Option<String>,
    },
    Begin {
        isolation: Option<IsolationLevel>,
    },
    Commit,
    Rollback,
    Savepoint(String),
    RollbackToSavepoint(String),
    ReleaseSavepoint(String),
    Set,
    SetSearchPath(Vec<String>),
    SetTransaction {
        isolation: IsolationLevel,
        session: bool,
    },
    CreateDatabase {
        name: String,
        if_not_exists: bool,
    },
    DropDatabase {
        name: String,
        if_exists: bool,
    },
    Empty(&'static str),
}

pub fn translate(
    database: &Database,
    session: &Session,
    sql: &str,
) -> Result<Vec<Command>, SqlError> {
    database
        .synchronize_replication()
        .map_err(|error| SqlError::new("57P03", error.to_string()))?;
    let chunks = split_sql_statements(sql);
    let catalog = database.catalog();
    if chunks.iter().any(|c| is_pg_custom_ddl_stmt(c)) {
        let mut commands = Vec::with_capacity(chunks.len());
        let mut search_session = session.clone();
        for chunk in chunks {
            let trimmed = chunk.trim();
            if trimmed.is_empty() {
                continue;
            }
            if is_pg_create_procedure_stmt(trimmed) {
                let command = translate_create_procedure_sql(&search_session, &catalog, trimmed)?;
                commands.push(command);
                continue;
            }
            if is_pg_create_function_stmt(trimmed) {
                let command = translate_create_function_sql(&search_session, &catalog, trimmed)?;
                commands.push(command);
                continue;
            }
            if is_pg_create_aggregate_stmt(trimmed) {
                let command = translate_create_aggregate_sql(trimmed)?;
                commands.push(command);
                continue;
            }
            if is_pg_drop_function_or_aggregate_stmt(trimmed) {
                let command = translate_drop_function_or_aggregate_sql(trimmed)?;
                commands.push(command);
                continue;
            }
            let normalized_chunk = normalize_pg_lock_clauses(trimmed);
            match Parser::parse_sql(&PostgreSqlDialect {}, &normalized_chunk) {
                Ok(stmts) => {
                    for stmt in stmts {
                        let command = translate_statement(&search_session, &catalog, stmt)?;
                        apply_session_command(&mut search_session, &command);
                        commands.push(command);
                    }
                }
                Err(postgres_error) => match crate::parser::parse_statement(trimmed) {
                    Ok(_) => commands.push(Command::Spyd(trimmed.trim_end_matches(';').to_owned())),
                    Err(_) => {
                        return Err(SqlError::new(
                            "42601",
                            format!("syntax error: {postgres_error}"),
                        ));
                    }
                },
            }
        }
        if commands.is_empty() {
            commands.push(Command::Empty("EMPTY"));
        }
        return Ok(commands);
    }

    let normalized_sql = normalize_pg_lock_clauses(sql);
    let statements = match Parser::parse_sql(&PostgreSqlDialect {}, &normalized_sql) {
        Ok(statements) => statements,
        Err(postgres_error) => {
            // Not PostgreSQL. This database has its own language — the pipeline
            // syntax a query is written in — and a client over the wire may use
            // it, so it is tried before the statement is refused. A statement
            // that neither grammar accepts reports the pipeline parser's error,
            // because that is the one written for this database.
            return match crate::parser::parse_statement(sql) {
                Ok(_) => Ok(vec![Command::Spyd(
                    sql.trim().trim_end_matches(';').to_owned(),
                )]),
                Err(_) => Err(SqlError::new(
                    "42601",
                    format!("syntax error: {postgres_error}"),
                )),
            };
        }
    };
    let mut commands = Vec::with_capacity(statements.len());
    let mut search_session = session.clone();
    for statement in statements {
        let command = translate_statement(&search_session, &catalog, statement)?;
        apply_session_command(&mut search_session, &command);
        commands.push(command);
    }
    if commands.is_empty() {
        commands.push(Command::Empty("EMPTY"));
    }
    Ok(commands)
}

fn apply_session_command(search_session: &mut Session, command: &Command) {
    match command {
        Command::SetSearchPath(path) => {
            *search_session = search_session.clone().with_search_path(path.clone());
        }
        Command::Begin {
            isolation: Some(level),
        }
        | Command::SetTransaction {
            isolation: level,
            session: false,
        } => {
            *search_session = search_session
                .clone()
                .with_transaction_isolation(level.as_str());
        }
        Command::SetTransaction {
            isolation: level,
            session: true,
        } => {
            *search_session = search_session
                .clone()
                .with_default_transaction_isolation(level.as_str());
        }
        Command::Commit | Command::Rollback => {
            let default = search_session.default_transaction_isolation().to_owned();
            *search_session = search_session.clone().with_transaction_isolation(default);
        }
        _ => {}
    }
}

fn translate_statement(
    session: &Session,
    catalog: &Catalog,
    statement: Statement,
) -> Result<Command, SqlError> {
    match statement {
        Statement::Query(query) => translate_query(session, catalog, &query),
        Statement::Call(function) => translate_call(&function),
        Statement::DropProcedure {
            if_exists,
            proc_desc,
            ..
        } => {
            if proc_desc.len() != 1 {
                return Err(SqlError::unsupported(
                    "DROP PROCEDURE of several procedures",
                ));
            }
            let name = relation_name(&proc_desc[0].name)?;
            Ok(Command::Spyd(format!(
                "drop procedure {}{}",
                if if_exists { "if exists " } else { "" },
                name
            )))
        }
        Statement::Insert(insert) => translate_insert(session, catalog, &insert),
        Statement::Update(update) => translate_update(session, catalog, &update),
        Statement::Delete(delete) => translate_delete(session, catalog, &delete),
        Statement::CreateTable(create) => translate_create_table(session, catalog, &create),
        Statement::CreateIndex(create) => translate_create_index(session, catalog, &create),
        Statement::Drop {
            object_type,
            names,
            if_exists,
            cascade,
            restrict,
            purge,
            temporary,
            table,
        } => {
            if names.len() != 1 {
                return Err(SqlError::unsupported("DROP of several objects"));
            }
            let Some(name) = names.first() else {
                return Err(SqlError::new("42601", "DROP names no object"));
            };
            match object_type {
                ObjectType::Table => {
                    if purge || temporary || table.is_some() {
                        return Err(SqlError::unsupported("DROP TABLE options"));
                    }
                    let name = match resolve_relation(session, catalog, name) {
                        Ok(name) => name,
                        Err(_) if if_exists => return Ok(Command::Empty("DROP TABLE")),
                        Err(error) => return Err(error),
                    };
                    Ok(Command::Spyd(format!(
                        "drop collection {}{}",
                        if if_exists { "if exists " } else { "" },
                        name
                    )))
                }
                ObjectType::Schema => {
                    if purge || temporary || table.is_some() {
                        return Err(SqlError::unsupported("DROP SCHEMA options"));
                    }
                    let schema = schema_identifier(name)?;
                    let behavior = if cascade {
                        " cascade"
                    } else if restrict {
                        " restrict"
                    } else {
                        ""
                    };
                    Ok(Command::Spyd(format!(
                        "drop schema {}{}{}",
                        if if_exists { "if exists " } else { "" },
                        quote_ident(&schema),
                        behavior
                    )))
                }
                ObjectType::Index => Err(SqlError::new(
                    "0A000",
                    "dropping an index is not exposed by SpydDB yet",
                )),
                ObjectType::Database => {
                    if cascade || restrict || purge || temporary || table.is_some() {
                        return Err(SqlError::unsupported("DROP DATABASE options"));
                    }
                    let database = schema_identifier(name)?;
                    Ok(Command::DropDatabase {
                        name: database,
                        if_exists,
                    })
                }
                other => Err(SqlError::unsupported(format!("DROP {other}"))),
            }
        }
        Statement::Copy {
            source,
            to,
            target,
            options,
            legacy_options,
            values,
        } => translate_copy(
            session,
            catalog,
            source,
            to,
            target,
            options,
            legacy_options,
            values,
        ),
        Statement::AlterTable(alter) => translate_alter_table(session, catalog, &alter),
        Statement::Declare { stmts } => translate_declare(session, catalog, &stmts),
        Statement::Fetch {
            name,
            direction,
            into,
            ..
        } => translate_fetch(&name, direction, into),
        Statement::Close { cursor } => Ok(Command::CloseCursor {
            name: match cursor {
                CloseCursor::All => None,
                CloseCursor::Specific { name } => Some(name.value),
            },
        }),
        Statement::StartTransaction { modes, .. } => Ok(Command::Begin {
            isolation: transaction_isolation(&modes)?,
        }),
        Statement::Commit { .. } => Ok(Command::Commit),
        Statement::Rollback { savepoint, .. } => Ok(match savepoint {
            Some(name) => Command::RollbackToSavepoint(name.value),
            None => Command::Rollback,
        }),
        Statement::Set(set) => translate_set(&set),
        Statement::ShowVariable { variable } => {
            let name = variable
                .iter()
                .map(|part| part.value.as_str())
                .collect::<Vec<_>>()
                .join(".");
            Ok(show_variable(session, &name))
        }
        Statement::CreateSchema {
            schema_name,
            or_replace,
            if_not_exists,
            with,
            options,
            default_collate_spec,
            clone,
        } => {
            if or_replace
                || with.is_some()
                || options.as_ref().is_some_and(|options| !options.is_empty())
                || default_collate_spec.is_some()
                || clone.is_some()
            {
                return Err(SqlError::unsupported("CREATE SCHEMA options"));
            }
            let SchemaName::Simple(name) = schema_name else {
                return Err(SqlError::unsupported("schema authorization"));
            };
            let name = schema_identifier(&name)?;
            Ok(Command::Spyd(format!(
                "create schema {}{}",
                if if_not_exists { "if not exists " } else { "" },
                quote_ident(&name)
            )))
        }
        Statement::CreateDatabase {
            db_name,
            if_not_exists,
            location,
            managed_location,
            or_replace,
            transient,
            clone,
            data_retention_time_in_days,
            max_data_extension_time_in_days,
            external_volume,
            catalog,
            replace_invalid_characters,
            default_ddl_collation,
            storage_serialization_policy,
            comment,
            default_charset,
            default_collation,
            catalog_sync,
            catalog_sync_namespace_mode,
            catalog_sync_namespace_flatten_delimiter,
            with_tags,
            with_contacts,
        } => {
            if location.is_some()
                || managed_location.is_some()
                || or_replace
                || transient
                || clone.is_some()
                || data_retention_time_in_days.is_some()
                || max_data_extension_time_in_days.is_some()
                || external_volume.is_some()
                || catalog.is_some()
                || replace_invalid_characters.is_some()
                || default_ddl_collation.is_some()
                || storage_serialization_policy.is_some()
                || comment.is_some()
                || default_charset.is_some()
                || default_collation.is_some()
                || catalog_sync.is_some()
                || catalog_sync_namespace_mode.is_some()
                || catalog_sync_namespace_flatten_delimiter.is_some()
                || with_tags.is_some()
                || with_contacts.is_some()
            {
                return Err(SqlError::unsupported("CREATE DATABASE options"));
            }
            Ok(Command::CreateDatabase {
                name: schema_identifier(&db_name)?,
                if_not_exists,
            })
        }
        Statement::CreateExtension { .. } => Ok(Command::Empty("CREATE EXTENSION")),
        Statement::DropExtension { .. } => Ok(Command::Empty("DROP EXTENSION")),
        Statement::Discard { .. } => Ok(Command::Empty("DISCARD")),
        Statement::Deallocate { .. } => Ok(Command::Empty("DEALLOCATE")),
        Statement::Savepoint { name } => Ok(Command::Savepoint(name.value)),
        Statement::ReleaseSavepoint { name } => Ok(Command::ReleaseSavepoint(name.value)),
        other => Err(SqlError::unsupported(
            format!("{other}").chars().take(120).collect::<String>(),
        )),
    }
}

fn translate_query(
    session: &Session,
    catalog: &Catalog,
    query: &Query,
) -> Result<Command, SqlError> {
    translate_query_with_vars(session, catalog, query, &HashSet::new())
}

fn translate_query_with_vars(
    session: &Session,
    catalog: &Catalog,
    query: &Query,
    vars: &HashSet<String>,
) -> Result<Command, SqlError> {
    if query.with.is_some() || query.fetch.is_some() {
        return Err(SqlError::unsupported("WITH or FETCH"));
    }
    let has_locks = !query.locks.is_empty();
    let SetExpr::Select(select) = query.body.as_ref() else {
        return Err(SqlError::unsupported("set operations"));
    };
    if has_locks && (select.distinct.is_some() || select.having.is_some()) {
        return Err(SqlError::unsupported(
            "FOR UPDATE/SHARE with DISTINCT or HAVING",
        ));
    }
    if select.from.is_empty() {
        if has_locks {
            return Err(SqlError::unsupported(
                "FOR UPDATE/SHARE without a FROM clause",
            ));
        }
        return constant_select(session, catalog, select);
    }
    if select
        .from
        .iter()
        .any(|table| relation_is_catalog(&table.relation))
    {
        if has_locks {
            return Err(SqlError::unsupported("locking system catalogs"));
        }
        return Ok(Command::Catalog(query.to_string()));
    }

    let mut context = Context::with_vars(vars);
    let mut source = context.source(select, session, catalog)?;
    if let Some(selection) = &select.selection {
        source.push_str(" | where ");
        source.push_str(&context.expr(selection)?);
    }
    let group = match &select.group_by {
        GroupByExpr::Expressions(group, _) => group.as_slice(),
        GroupByExpr::All(_) => return Err(SqlError::unsupported("GROUP BY ALL")),
    };
    let aggregate = !group.is_empty()
        || select
            .projection
            .iter()
            .any(|item| item_expr(item).is_some_and(|expr| has_aggregate(expr, catalog)));
    // Keep source columns available to ORDER BY in a non-aggregate SELECT;
    // the final projection must not erase a non-selected sort expression.
    if has_locks && aggregate {
        return Err(SqlError::unsupported("FOR UPDATE/SHARE with aggregation"));
    }
    let deferred_projection =
        !aggregate && select.distinct.is_none() && (query.order_by.is_some() || has_locks);
    if aggregate {
        if !group.is_empty() {
            source.push_str(" | group by ");
            source.push_str(&context.expr_list(group)?);
        }
        source.push_str(" | agg ");
        let mut written = 0;
        for item in &select.projection {
            let Some(expr) = item_expr(item) else {
                return Err(SqlError::unsupported("wildcard beside an aggregate"));
            };
            if !has_aggregate(expr, catalog) {
                continue;
            }
            if written > 0 {
                source.push_str(", ");
            }
            source.push_str(&context.expr(expr)?);
            source.push_str(" as ");
            let alias = projection_alias(item).unwrap_or_else(|| aggregate_name(expr).to_owned());
            source.push_str(&quote_ident(&alias));
            written += 1;
        }
        if written == 0 {
            return Err(SqlError::unsupported(
                "aggregate query without an aggregate",
            ));
        }
        if let Some(having) = &select.having {
            source.push_str(" | where ");
            source.push_str(&context.expr(having)?);
        }
        if projection_order_needs_pick(select, catalog) {
            source.push_str(" | pick ");
            source.push_str(&context.projection_list(&select.projection)?);
        }
    } else if select.distinct.is_some() {
        source.push_str(" | distinct ");
        let mut expressions = Vec::new();
        for item in &select.projection {
            let Some(expr) = item_expr(item) else {
                return Err(SqlError::unsupported("SELECT DISTINCT *"));
            };
            expressions.push(expr.clone());
        }
        source.push_str(&context.expr_list(&expressions)?);
    } else if !deferred_projection
        && !matches!(
            select.projection.as_slice(),
            [SelectItem::Wildcard(_)] | [SelectItem::QualifiedWildcard(_, _)]
        )
    {
        source.push_str(" | pick ");
        source.push_str(&context.projection_list(&select.projection)?);
    }

    if let Some(order) = &query.order_by {
        let OrderByKind::Expressions(expressions) = &order.kind else {
            return Err(SqlError::unsupported("ORDER BY ALL"));
        };
        source.push_str(" | sort ");
        for (index, item) in expressions.iter().enumerate() {
            if index > 0 {
                source.push_str(", ");
            }
            if matches!(item.options.sort, Some(OrderBySort::Desc)) {
                source.push('-');
            }
            let expression = if deferred_projection {
                if let Expr::Identifier(name) = &item.expr {
                    let normalize = |ident: &Ident| {
                        if ident.quote_style.is_some() {
                            ident.value.clone()
                        } else {
                            ident.value.to_ascii_lowercase()
                        }
                    };
                    select
                        .projection
                        .iter()
                        .find_map(|projection| match projection {
                            SelectItem::ExprWithAlias { expr, alias }
                                if normalize(alias) == normalize(name) =>
                            {
                                Some(expr)
                            }
                            _ => None,
                        })
                        .unwrap_or(&item.expr)
                } else {
                    &item.expr
                }
            } else {
                &item.expr
            };
            source.push_str(&context.expr(expression)?);
        }
    }
    if !query.locks.is_empty() {
        source.push_str(" | lock_rows ");
        for (index, lock) in query.locks.iter().enumerate() {
            if index > 0 {
                source.push_str(", ");
            }
            match lock.lock_type {
                LockType::Update => source.push_str("update"),
                LockType::Share => source.push_str("share"),
            }
            if let Some(target) = &lock.of {
                let spyd_target = context.resolve_lock_target(target)?;
                source.push_str(" of ");
                source.push_str(&quote_ident(&spyd_target));
            }
            match lock.nonblock {
                Some(NonBlock::Nowait) => source.push_str(" nowait"),
                Some(NonBlock::SkipLocked) => source.push_str(" skip_locked"),
                None => {}
            }
        }
    }
    if deferred_projection
        && !matches!(
            select.projection.as_slice(),
            [SelectItem::Wildcard(_)] | [SelectItem::QualifiedWildcard(_, _)]
        )
    {
        source.push_str(" | pick ");
        source.push_str(&context.projection_list(&select.projection)?);
    }
    let (offset, limit) = match &query.limit_clause {
        Some(LimitClause::LimitOffset { limit, offset, .. }) => {
            (offset.as_ref().map(|offset| &offset.value), limit.as_ref())
        }
        Some(LimitClause::OffsetCommaLimit { offset, limit }) => (Some(offset), Some(limit)),
        None => (None, None),
    };
    if let Some(offset) = offset {
        source.push_str(" | skip ");
        source.push_str(&context.expr(offset)?);
    }
    if let Some(limit) = limit {
        source.push_str(" | take ");
        source.push_str(&context.expr(limit)?);
    }
    Ok(Command::Spyd(source))
}

fn item_expr(item: &SelectItem) -> Option<&Expr> {
    match item {
        SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => Some(expr),
        _ => None,
    }
}

fn projection_alias(item: &SelectItem) -> Option<String> {
    match item {
        SelectItem::ExprWithAlias { alias, .. } => Some(alias.value.clone()),
        _ => None,
    }
}

fn aggregate_name(expr: &Expr) -> String {
    if let Expr::Function(function) = expr {
        object_name(&function.name).to_ascii_lowercase()
    } else {
        "column".to_owned()
    }
}

fn has_aggregate(expr: &Expr, catalog: &Catalog) -> bool {
    let mut found = false;
    walk_expr(expr, &mut |expr| {
        if let Expr::Function(function) = expr {
            let fn_name = object_name(&function.name).to_ascii_lowercase();
            if matches!(fn_name.as_str(), "count" | "sum" | "avg" | "min" | "max")
                || catalog.has_aggregate_name(&fn_name)
            {
                found = true;
            }
        }
    });
    found
}

fn walk_expr(expr: &Expr, visit: &mut impl FnMut(&Expr)) {
    visit(expr);
    match expr {
        Expr::BinaryOp { left, right, .. } => {
            walk_expr(left, visit);
            walk_expr(right, visit);
        }
        Expr::UnaryOp { expr, .. } | Expr::Nested(expr) | Expr::Cast { expr, .. } => {
            walk_expr(expr, visit)
        }
        Expr::IsNull(expr) | Expr::IsNotNull(expr) | Expr::IsTrue(expr) | Expr::IsFalse(expr) => {
            walk_expr(expr, visit)
        }
        Expr::InList { expr, list, .. } => {
            walk_expr(expr, visit);
            for item in list {
                walk_expr(item, visit);
            }
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            walk_expr(expr, visit);
            walk_expr(low, visit);
            walk_expr(high, visit);
        }
        Expr::Like { expr, pattern, .. } | Expr::ILike { expr, pattern, .. } => {
            walk_expr(expr, visit);
            walk_expr(pattern, visit);
        }
        Expr::Function(function) => {
            for arg in function_args(&function.args) {
                if let Some(expr) = arg_expr(arg) {
                    walk_expr(expr, visit);
                }
            }
        }
        Expr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            if let Some(operand) = operand {
                walk_expr(operand, visit);
            }
            for arm in conditions {
                walk_expr(&arm.condition, visit);
                walk_expr(&arm.result, visit);
            }
            if let Some(expr) = else_result {
                walk_expr(expr, visit);
            }
        }
        Expr::Tuple(items) => {
            for item in items {
                walk_expr(item, visit);
            }
        }
        _ => {}
    }
}

fn function_args(arguments: &FunctionArguments) -> &[FunctionArg] {
    match arguments {
        FunctionArguments::List(list) => &list.args,
        _ => &[],
    }
}

fn arg_expr(arg: &FunctionArg) -> Option<&Expr> {
    match arg {
        FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => Some(expr),
        _ => None,
    }
}

fn projection_order_needs_pick(select: &Select, catalog: &Catalog) -> bool {
    let group = match &select.group_by {
        GroupByExpr::Expressions(group, _) => group,
        GroupByExpr::All(_) => return true,
    };
    select.projection.iter().any(|item| {
        item_expr(item).is_some_and(|expr| {
            !has_aggregate(expr, catalog)
                && !group
                    .iter()
                    .any(|group| group.to_string() == expr.to_string())
        })
    })
}

struct SqlLockTarget {
    visible_name: String,
    schema: Option<String>,
    spydql_qualifier: String,
}

struct Context {
    aliases: HashMap<String, String>,
    base_alias: Option<String>,
    base_qualifier: Option<String>,
    lock_targets: Vec<SqlLockTarget>,
    joins: bool,
    vars: HashSet<String>,
}

impl Context {
    fn new() -> Context {
        Context {
            aliases: HashMap::new(),
            base_alias: None,
            base_qualifier: None,
            lock_targets: Vec::new(),
            joins: false,
            vars: HashSet::new(),
        }
    }

    fn with_vars(vars: &HashSet<String>) -> Context {
        Context {
            aliases: HashMap::new(),
            base_alias: None,
            base_qualifier: None,
            lock_targets: Vec::new(),
            joins: false,
            vars: vars.clone(),
        }
    }

    fn resolve_lock_target(&self, name: &ObjectName) -> Result<String, SqlError> {
        let hits: Vec<&SqlLockTarget> = match name.0.as_slice() {
            [part] => {
                let Some(ident) = part.as_ident() else {
                    return Err(SqlError::unsupported("this FOR UPDATE/SHARE target"));
                };
                self.lock_targets
                    .iter()
                    .filter(|target| target.visible_name == ident.value)
                    .collect()
            }
            [schema, table] => {
                let (Some(schema_ident), Some(table_ident)) = (schema.as_ident(), table.as_ident())
                else {
                    return Err(SqlError::unsupported("this FOR UPDATE/SHARE target"));
                };
                self.lock_targets
                    .iter()
                    .filter(|target| {
                        target.visible_name == table_ident.value
                            && target.schema.as_deref() == Some(schema_ident.value.as_str())
                    })
                    .collect()
            }
            _ => return Err(SqlError::unsupported("this FOR UPDATE/SHARE target")),
        };
        match hits.as_slice() {
            [] => Err(SqlError::new(
                "42P01",
                format!(
                    "relation `{}` in FOR UPDATE/SHARE clause not found in FROM clause",
                    object_name(name)
                ),
            )),
            [only] => Ok(only.spydql_qualifier.clone()),
            _ => Err(SqlError::new(
                "42712",
                format!(
                    "table name `{}` in FOR UPDATE/SHARE clause is ambiguous",
                    object_name(name)
                ),
            )),
        }
    }

    fn table_factor_source(
        &mut self,
        factor: &TableFactor,
        session: &Session,
        catalog: &Catalog,
        unsupported_msg: &'static str,
    ) -> Result<(String, Option<String>, String), SqlError> {
        match factor {
            TableFactor::Table {
                name,
                alias,
                args: None,
                ..
            } => {
                let relation = resolve_relation(session, catalog, name)?;
                let alias_name = alias.as_ref().map(|a| a.name.value.clone());
                let fallback_name = object_name(name);
                Ok((relation, alias_name, fallback_name))
            }
            TableFactor::Table {
                name,
                alias,
                args: Some(tf_args),
                ..
            } => {
                let fn_name = object_name(name);
                if let Some(pipeline) =
                    self.translate_graph_tvf(&fn_name, &tf_args.args, session, catalog)?
                {
                    let alias_name = alias.as_ref().map(|a| a.name.value.clone());
                    return Ok((pipeline, alias_name, fn_name));
                }
                let formatted = self.format_tvf_call(&fn_name, &tf_args.args)?;
                let alias_name = alias.as_ref().map(|a| a.name.value.clone());
                Ok((formatted, alias_name, fn_name))
            }
            TableFactor::Function {
                name, args, alias, ..
            } => {
                let fn_name = object_name(name);
                if let Some(pipeline) =
                    self.translate_graph_tvf(&fn_name, args, session, catalog)?
                {
                    let alias_name = alias.as_ref().map(|a| a.name.value.clone());
                    return Ok((pipeline, alias_name, fn_name));
                }
                let formatted = self.format_tvf_call(&fn_name, args)?;
                let alias_name = alias.as_ref().map(|a| a.name.value.clone());
                Ok((formatted, alias_name, fn_name))
            }
            _ => Err(SqlError::unsupported(unsupported_msg)),
        }
    }

    fn translate_graph_tvf(
        &mut self,
        fn_name: &str,
        args: &[FunctionArg],
        session: &Session,
        catalog: &Catalog,
    ) -> Result<Option<String>, SqlError> {
        let lower = fn_name.to_ascii_lowercase();
        if !matches!(
            lower.as_str(),
            "graph_walk"
                | "graph_shortest_path"
                | "graph_degree"
                | "graph_pagerank"
                | "graph_components"
                | "graph_scc"
        ) {
            return Ok(None);
        }
        let mut exprs = Vec::with_capacity(args.len());
        for arg in args {
            match arg {
                FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => exprs.push(expr),
                _ => {
                    return Err(SqlError::unsupported(
                        "named or wildcard arguments in graph table function",
                    ));
                }
            }
        }
        if exprs.is_empty() {
            return Err(SqlError::new(
                "42883",
                format!("{lower}() requires an edge table name argument"),
            ));
        }
        let table_raw = tvf_string_or_ident(exprs[0]).ok_or_else(|| {
            SqlError::new(
                "42804",
                format!("{lower}() first argument must be an edge table name"),
            )
        })?;
        let (schema_name, coll) = resolve_graph_collection(session, catalog, &table_raw)?;
        let rel = qualified_relation(&schema_name, &coll.name);

        let discover_cols = || -> Result<(String, String, Option<String>), SqlError> {
            if let Some(index) = coll
                .indexes
                .iter()
                .find(|idx| !idx.building && idx.kind.is_graph())
                .or_else(|| coll.indexes.iter().find(|idx| idx.kind.is_graph()))
                && index.fields.len() >= 2
                && let (Some(f), Some(t)) = (
                    coll.field_by_id(index.fields[0]),
                    coll.field_by_id(index.fields[1]),
                )
            {
                let w = index
                    .fields
                    .get(2)
                    .and_then(|id| coll.field_by_id(*id))
                    .map(|field| field.name.clone());
                return Ok((f.name.clone(), t.name.clone(), w));
            }
            for (fc, tc) in [
                ("from", "to"),
                ("from_id", "to_id"),
                ("src", "dst"),
                ("source", "target"),
            ] {
                if coll.field(fc).is_some() && coll.field(tc).is_some() {
                    let w = coll.field("weight").map(|f| f.name.clone());
                    return Ok((fc.to_owned(), tc.to_owned(), w));
                }
            }
            Err(SqlError::new(
                "42703",
                format!(
                    "{lower}(): could not infer edge columns for `{}`; specify them explicitly \
                     or create an index `USING graph (from_col, to_col)`",
                    coll.name
                ),
            ))
        };

        let col_arg = |expr: &Expr, what: &str| -> Result<String, SqlError> {
            tvf_string_or_ident(expr).ok_or_else(|| {
                SqlError::new("42804", format!("{lower}(): expected {what} column name"))
            })
        };
        let dir_arg = |expr: &Expr| -> Result<&'static str, SqlError> {
            let raw = tvf_string_or_ident(expr).ok_or_else(|| {
                SqlError::new("42804", format!("{lower}(): direction must be text"))
            })?;
            match raw.to_ascii_lowercase().as_str() {
                "out" | "outgoing" => Ok("out"),
                "in" | "incoming" => Ok("in"),
                "both" | "undirected" => Ok("both"),
                other => Err(SqlError::new(
                    "22023",
                    format!("{lower}(): unknown direction `{other}`; use 'out', 'in', or 'both'"),
                )),
            }
        };

        let pipeline = match lower.as_str() {
            "graph_walk" => {
                if exprs.len() < 3 || exprs.len() > 6 || exprs.len() == 5 {
                    return Err(SqlError::new(
                        "42883",
                        "graph_walk expects (table, start, hops [, direction [, from_col, to_col]])",
                    ));
                }
                let start = self.expr(exprs[1])?;
                let hops = self.expr(exprs[2])?;
                let dir = if exprs.len() >= 4 {
                    dir_arg(exprs[3])?
                } else {
                    "out"
                };
                let (from_c, to_c) = if exprs.len() == 6 {
                    (col_arg(exprs[4], "from")?, col_arg(exprs[5], "to")?)
                } else {
                    let (f, t, _) = discover_cols()?;
                    (f, t)
                };
                format!(
                    "({rel} | walk {dir} from ({start}) {hops} over {}, {})",
                    quote_ident(&from_c),
                    quote_ident(&to_c)
                )
            }
            "graph_shortest_path" => {
                if exprs.len() < 3 || exprs.len() > 8 || exprs.len() == 6 {
                    return Err(SqlError::new(
                        "42883",
                        "graph_shortest_path expects (table, start, target [, max_hops [, direction [, from_col, to_col [, weight_col]]]])",
                    ));
                }
                let start = self.expr(exprs[1])?;
                let target = self.expr(exprs[2])?;
                let max_hops = if exprs.len() >= 4 {
                    format!(" max_hops ({})", self.expr(exprs[3])?)
                } else {
                    String::new()
                };
                let dir = if exprs.len() >= 5 {
                    dir_arg(exprs[4])?
                } else {
                    "out"
                };
                let (from_c, to_c, weight_c) = if exprs.len() >= 7 {
                    (
                        col_arg(exprs[5], "from")?,
                        col_arg(exprs[6], "to")?,
                        exprs.get(7).map(|e| col_arg(e, "weight")).transpose()?,
                    )
                } else {
                    discover_cols()?
                };
                let weight_clause = weight_c
                    .map(|w| format!(" weight {}", quote_ident(&w)))
                    .unwrap_or_default();
                format!(
                    "({rel} | shortest_path {dir} from ({start}) to ({target}){max_hops} over {}, {}{weight_clause})",
                    quote_ident(&from_c),
                    quote_ident(&to_c)
                )
            }
            "graph_degree" => {
                let (from_c, to_c) = match exprs.len() {
                    1 => {
                        let (f, t, _) = discover_cols()?;
                        (f, t)
                    }
                    3 => (col_arg(exprs[1], "from")?, col_arg(exprs[2], "to")?),
                    _ => {
                        return Err(SqlError::new(
                            "42883",
                            "graph_degree expects (table [, from_col, to_col])",
                        ));
                    }
                };
                format!(
                    "({rel} | graph_degree over {}, {})",
                    quote_ident(&from_c),
                    quote_ident(&to_c)
                )
            }
            "graph_pagerank" => {
                let (damping, from_c, to_c) = match exprs.len() {
                    1 => {
                        let (f, t, _) = discover_cols()?;
                        (String::new(), f, t)
                    }
                    2 => {
                        let d = self.expr(exprs[1])?;
                        let (f, t, _) = discover_cols()?;
                        (format!(" damping ({d})"), f, t)
                    }
                    3 => (
                        String::new(),
                        col_arg(exprs[1], "from")?,
                        col_arg(exprs[2], "to")?,
                    ),
                    4 => {
                        let d = self.expr(exprs[1])?;
                        (
                            format!(" damping ({d})"),
                            col_arg(exprs[2], "from")?,
                            col_arg(exprs[3], "to")?,
                        )
                    }
                    _ => {
                        return Err(SqlError::new(
                            "42883",
                            "graph_pagerank expects (table [, damping [, from_col, to_col]])",
                        ));
                    }
                };
                format!(
                    "({rel} | pagerank{damping} over {}, {})",
                    quote_ident(&from_c),
                    quote_ident(&to_c)
                )
            }
            "graph_components" | "graph_scc" => {
                let (from_c, to_c) = match exprs.len() {
                    1 => {
                        let (f, t, _) = discover_cols()?;
                        (f, t)
                    }
                    3 => (col_arg(exprs[1], "from")?, col_arg(exprs[2], "to")?),
                    _ => {
                        return Err(SqlError::new(
                            "42883",
                            format!("{lower} expects (table [, from_col, to_col])"),
                        ));
                    }
                };
                let op = if lower == "graph_components" {
                    "components"
                } else {
                    "strongly_connected_components"
                };
                format!(
                    "({rel} | {op} over {}, {})",
                    quote_ident(&from_c),
                    quote_ident(&to_c)
                )
            }
            _ => return Ok(None),
        };
        Ok(Some(pipeline))
    }

    fn format_tvf_call(&mut self, fn_name: &str, args: &[FunctionArg]) -> Result<String, SqlError> {
        let mut rendered = Vec::with_capacity(args.len());
        for arg in args {
            match arg {
                FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => {
                    rendered.push(self.expr(expr)?);
                }
                _ => return Err(SqlError::unsupported("this table function argument")),
            }
        }
        Ok(format!("{fn_name}({})", rendered.join(", ")))
    }

    fn source(
        &mut self,
        select: &Select,
        session: &Session,
        catalog: &Catalog,
    ) -> Result<String, SqlError> {
        if select.from.len() != 1 {
            return Err(SqlError::unsupported("comma-separated FROM"));
        }
        let table = &select.from[0];
        let (base, base_alias_opt, fallback_name) = self.table_factor_source(
            &table.relation,
            session,
            catalog,
            "derived tables and non-function FROM sources",
        )?;
        let base_is_table = matches!(table.relation, TableFactor::Table { args: None, .. });
        let base_schema = if base_is_table {
            base.split_once('.')
                .map(|(schema, _)| schema.trim_matches('`').to_owned())
        } else {
            None
        };
        let mut source = base.clone();
        if let Some(alias) = base_alias_opt {
            self.base_alias = Some(alias.clone());
            if base_is_table {
                self.base_qualifier = Some(fallback_name.clone());
                self.aliases.insert(alias.clone(), fallback_name.clone());
            } else {
                self.aliases.insert(alias.clone(), alias.clone());
            }
            self.lock_targets.push(SqlLockTarget {
                visible_name: alias,
                schema: None,
                spydql_qualifier: fallback_name,
            });
        } else {
            if base_is_table {
                self.base_qualifier = Some(fallback_name.clone());
            }
            self.aliases
                .insert(fallback_name.clone(), fallback_name.clone());
            self.lock_targets.push(SqlLockTarget {
                visible_name: fallback_name.clone(),
                schema: base_schema,
                spydql_qualifier: fallback_name,
            });
        }
        self.joins = !table.joins.is_empty();
        for join in &table.joins {
            let (keyword, constraint) = match &join.join_operator {
                JoinOperator::Join(c) | JoinOperator::Inner(c) => ("join", c),
                JoinOperator::Left(c) | JoinOperator::LeftOuter(c) => ("left_join", c),
                JoinOperator::Right(c) | JoinOperator::RightOuter(c) => ("right_join", c),
                JoinOperator::FullOuter(c) => ("full_join", c),
                JoinOperator::CrossJoin(c) => ("cross_join", c),
                JoinOperator::Semi(c) | JoinOperator::LeftSemi(c) => ("semi_join", c),
                JoinOperator::Anti(c) | JoinOperator::LeftAnti(c) => ("anti_join", c),
                _ => return Err(SqlError::unsupported("this JOIN kind")),
            };
            let (joined, alias_name, join_fallback) = self.table_factor_source(
                &join.relation,
                session,
                catalog,
                "a non-table join relation",
            )?;
            let join_is_table = matches!(join.relation, TableFactor::Table { args: None, .. });
            let join_schema = if join_is_table {
                joined
                    .split_once('.')
                    .map(|(schema, _)| schema.trim_matches('`').to_owned())
            } else {
                None
            };
            source.push_str(" | ");
            source.push_str(keyword);
            source.push(' ');
            source.push_str(&joined);
            if let Some(alias) = &alias_name {
                self.aliases.insert(alias.clone(), alias.clone());
                self.lock_targets.push(SqlLockTarget {
                    visible_name: alias.clone(),
                    schema: None,
                    spydql_qualifier: alias.clone(),
                });
                source.push_str(" as ");
                source.push_str(&quote_ident(alias));
            } else {
                self.aliases
                    .insert(join_fallback.clone(), join_fallback.clone());
                self.lock_targets.push(SqlLockTarget {
                    visible_name: join_fallback.clone(),
                    schema: join_schema,
                    spydql_qualifier: join_fallback,
                });
            }
            match constraint {
                JoinConstraint::On(expr) => {
                    source.push_str(" on ");
                    source.push_str(&self.expr(expr)?);
                }
                JoinConstraint::Using(columns) => {
                    source.push_str(" on ");
                    for (index, column) in columns.iter().enumerate() {
                        if index > 0 {
                            source.push_str(" and ");
                        }
                        let column = object_name(column);
                        let left = self
                            .base_qualifier
                            .as_deref()
                            .or(self.base_alias.as_deref())
                            .unwrap_or(&base);
                        source.push_str(&quote_ident(&column));
                        source.push_str(" == ");
                        source.push_str(&quote_ident(left));
                        source.push('.');
                        source.push_str(&quote_ident(&column));
                    }
                }
                JoinConstraint::Natural => {
                    return Err(SqlError::unsupported("NATURAL JOIN"));
                }
                JoinConstraint::None => {}
            }
        }
        Ok(source)
    }

    fn projection_list(&mut self, items: &[SelectItem]) -> Result<String, SqlError> {
        let mut out = String::new();
        for (index, item) in items.iter().enumerate() {
            if index > 0 {
                out.push_str(", ");
            }
            let expr = item_expr(item)
                .ok_or_else(|| SqlError::unsupported("wildcard in this projection"))?;
            out.push_str(&self.expr(expr)?);
            if let Some(alias) = projection_alias(item) {
                out.push_str(" as ");
                out.push_str(&quote_ident(&alias));
            }
        }
        Ok(out)
    }

    fn expr_list(&mut self, expressions: &[Expr]) -> Result<String, SqlError> {
        let mut out = String::new();
        for (index, expr) in expressions.iter().enumerate() {
            if index > 0 {
                out.push_str(", ");
            }
            out.push_str(&self.expr(expr)?);
        }
        Ok(out)
    }

    fn expr(&mut self, expr: &Expr) -> Result<String, SqlError> {
        match expr {
            Expr::Identifier(identifier) => {
                if self.vars.contains(&identifier.value.to_ascii_lowercase()) {
                    Ok(format!("${}", identifier.value))
                } else {
                    Ok(quote_ident(&identifier.value))
                }
            }
            Expr::CompoundIdentifier(parts) => Ok(self.compound(parts)),
            Expr::Value(value) => literal(&value.value),
            Expr::Nested(inner) => Ok(format!("({})", self.expr(inner)?)),
            Expr::UnaryOp { op, expr } => match op {
                UnaryOperator::Not => Ok(format!("not ({})", self.expr(expr)?)),
                UnaryOperator::Minus => Ok(format!("-({})", self.expr(expr)?)),
                UnaryOperator::Plus => self.expr(expr),
                _ => Err(SqlError::unsupported(format!("unary {op}"))),
            },
            Expr::BinaryOp { left, op, right } => {
                let left = self.expr(left)?;
                let right = self.expr(right)?;
                if matches!(op, BinaryOperator::StringConcat) {
                    return Ok(format!("concat({left}, {right})"));
                }
                let operator = match op {
                    BinaryOperator::Eq => "==",
                    BinaryOperator::NotEq => "!=",
                    BinaryOperator::Lt => "<",
                    BinaryOperator::LtEq => "<=",
                    BinaryOperator::Gt => ">",
                    BinaryOperator::GtEq => ">=",
                    BinaryOperator::Plus => "+",
                    BinaryOperator::Minus => "-",
                    BinaryOperator::Multiply => "*",
                    BinaryOperator::Divide => "/",
                    BinaryOperator::Modulo => "%",
                    BinaryOperator::And => "and",
                    BinaryOperator::Or => "or",
                    other => return Err(SqlError::unsupported(format!("operator {other}"))),
                };
                Ok(format!("({left} {operator} {right})"))
            }
            Expr::IsNull(inner) => Ok(format!("({} is null)", self.expr(inner)?)),
            Expr::IsNotNull(inner) => Ok(format!("({} is not null)", self.expr(inner)?)),
            Expr::IsTrue(inner) => Ok(format!("({} == true)", self.expr(inner)?)),
            Expr::IsFalse(inner) => Ok(format!("({} == false)", self.expr(inner)?)),
            Expr::InList {
                expr,
                list,
                negated,
            } => {
                let mut out = format!(
                    "({} {}in [",
                    self.expr(expr)?,
                    if *negated { "not " } else { "" }
                );
                for (index, item) in list.iter().enumerate() {
                    if index > 0 {
                        out.push_str(", ");
                    }
                    out.push_str(&self.expr(item)?);
                }
                out.push_str("])");
                Ok(out)
            }
            Expr::Between {
                expr,
                negated,
                low,
                high,
            } => Ok(format!(
                "({} {}between {} and {})",
                self.expr(expr)?,
                if *negated { "not " } else { "" },
                self.expr(low)?,
                self.expr(high)?
            )),
            Expr::Like {
                expr,
                pattern,
                negated,
                ..
            } => Ok(format!(
                "({} {}like {})",
                self.expr(expr)?,
                if *negated { "not " } else { "" },
                self.expr(pattern)?
            )),
            Expr::ILike {
                expr,
                pattern,
                negated,
                ..
            } => Ok(format!(
                "(lower({}) {}like lower({}))",
                self.expr(expr)?,
                if *negated { "not " } else { "" },
                self.expr(pattern)?
            )),
            Expr::Cast {
                expr, data_type, ..
            } => Ok(format!(
                "cast({} as {})",
                self.expr(expr)?,
                spyd_type(data_type)?
            )),
            Expr::Function(function) => self.function(function),
            Expr::Case {
                operand,
                conditions,
                else_result,
                ..
            } => {
                let subj = operand.as_ref().map(|op| self.expr(op)).transpose()?;
                let mut out = String::from("case");
                for arm in conditions {
                    out.push_str(" when ");
                    if let Some(ref s) = subj {
                        out.push_str(&format!("({s} == {})", self.expr(&arm.condition)?));
                    } else {
                        out.push_str(&self.expr(&arm.condition)?);
                    }
                    out.push_str(" then ");
                    out.push_str(&self.expr(&arm.result)?);
                }
                if let Some(otherwise) = else_result {
                    out.push_str(" else ");
                    out.push_str(&self.expr(otherwise)?);
                }
                out.push_str(" end");
                Ok(out)
            }
            Expr::Substring {
                expr,
                substring_from,
                substring_for,
                ..
            } => {
                let start = substring_from
                    .as_ref()
                    .map(|expr| self.expr(expr))
                    .transpose()?
                    .unwrap_or_else(|| "1".to_owned());
                let mut out = format!("substring({}, {start}", self.expr(expr)?);
                if let Some(length) = substring_for {
                    out.push_str(", ");
                    out.push_str(&self.expr(length)?);
                }
                out.push(')');
                Ok(out)
            }
            other => Err(SqlError::unsupported(other)),
        }
    }

    fn function(&mut self, function: &Function) -> Result<String, SqlError> {
        let name = object_name(&function.name)
            .to_ascii_lowercase()
            .trim_start_matches("pg_catalog.")
            .to_owned();
        if matches!(
            name.as_str(),
            "now" | "current_timestamp" | "current_date" | "current_time"
        ) {
            return Ok("now()".to_owned());
        }
        let mut args = Vec::new();
        for arg in function_args(&function.args) {
            match arg {
                FunctionArg::Unnamed(FunctionArgExpr::Wildcard) => args.push("*".to_owned()),
                FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => args.push(self.expr(expr)?),
                _ => return Err(SqlError::unsupported("this function argument")),
            }
        }
        Ok(format!("{name}({})", args.join(", ")))
    }

    fn compound(&self, parts: &[Ident]) -> String {
        let Some(last) = parts.last() else {
            return String::new();
        };
        if parts.len() == 1 {
            if self.vars.contains(&last.value.to_ascii_lowercase()) {
                return format!("${}", last.value);
            }
            return quote_ident(&last.value);
        }
        if self.vars.contains(&parts[0].value.to_ascii_lowercase()) {
            let mut out = format!("${}", parts[0].value);
            for part in &parts[1..] {
                out.push('[');
                out.push_str(&quote_string(&part.value));
                out.push(']');
            }
            return out;
        }
        let qualifier = &parts[parts.len() - 2].value;
        if !self.joins {
            return quote_ident(&last.value);
        }
        if self.base_alias.as_deref() == Some(qualifier.as_str()) {
            if let Some(base_q) = &self.base_qualifier {
                return format!("{}.{}", quote_ident(base_q), quote_ident(&last.value));
            }
            return quote_ident(&last.value);
        }
        if let Some(target) = self.aliases.get(qualifier) {
            return format!("{}.{}", quote_ident(target), quote_ident(&last.value));
        }
        quote_ident(&last.value)
    }
}

fn literal(value: &SqlValue) -> Result<String, SqlError> {
    match value {
        SqlValue::Null => Ok("null".to_owned()),
        SqlValue::Boolean(value) => Ok(value.to_string()),
        SqlValue::Number(value, _) => Ok(value.clone()),
        SqlValue::SingleQuotedString(value)
        | SqlValue::TripleSingleQuotedString(value)
        | SqlValue::EscapedStringLiteral(value)
        | SqlValue::NationalStringLiteral(value)
        | SqlValue::DoubleQuotedString(value)
        | SqlValue::SingleQuotedByteStringLiteral(value)
        | SqlValue::DoubleQuotedByteStringLiteral(value)
        | SqlValue::TripleSingleQuotedByteStringLiteral(value)
        | SqlValue::TripleDoubleQuotedByteStringLiteral(value)
        | SqlValue::SingleQuotedRawStringLiteral(value)
        | SqlValue::DoubleQuotedRawStringLiteral(value)
        | SqlValue::TripleSingleQuotedRawStringLiteral(value)
        | SqlValue::TripleDoubleQuotedRawStringLiteral(value)
        | SqlValue::UnicodeStringLiteral(value)
        | SqlValue::HexStringLiteral(value) => Ok(quote_string(value)),
        SqlValue::Placeholder(value) => Ok(value.clone()),
        other => Err(SqlError::unsupported(format!("literal {other}"))),
    }
}

fn quote_ident(name: &str) -> String {
    if !name.is_empty()
        && name.chars().all(|character| {
            character.is_ascii_alphanumeric() || character == '_' || character == '$'
        })
        && !name
            .chars()
            .next()
            .is_some_and(|character| character.is_ascii_digit())
    {
        name.to_owned()
    } else {
        format!("`{}`", name.replace('`', "``"))
    }
}

fn quote_string(value: &str) -> String {
    let mut out = String::with_capacity(value.len() + 2);
    out.push('"');
    for character in value.chars() {
        match character {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\0' => out.push_str("\\0"),
            other => out.push(other),
        }
    }
    out.push('"');
    out
}

fn object_name(name: &ObjectName) -> String {
    name.0
        .last()
        .and_then(|part| part.as_ident())
        .map(|identifier| identifier.value.clone())
        .unwrap_or_default()
}

/// The collection that a one- or two-part relation name resolves to.
fn catalog_collection<'a>(
    catalog: &'a Catalog,
    session: &Session,
    name: &ObjectName,
) -> Option<&'a crate::catalog::CollectionSchema> {
    match name.0.as_slice() {
        [part] => {
            let table = part.as_ident()?.value.as_str();
            for schema in effective_search_path(session, catalog) {
                if let Some(collection) = catalog.collection_in(&schema, table) {
                    return Some(collection.as_ref());
                }
            }
            None
        }
        [schema, table] => catalog
            .collection_in(
                schema.as_ident()?.value.as_str(),
                table.as_ident()?.value.as_str(),
            )
            .map(AsRef::as_ref),
        _ => None,
    }
}

/// The schemas of `session` that exist, with `$user` expanded.
fn effective_search_path(session: &Session, catalog: &Catalog) -> Vec<String> {
    let mut path = Vec::new();
    for schema in session.search_path() {
        let schema = if schema == "$user" {
            session.user()
        } else {
            schema.as_str()
        };
        if catalog.schema_exists(schema) && !path.iter().any(|known: &String| known == schema) {
            path.push(schema.to_owned());
        }
    }
    path
}

/// The first schema of the session search path, as `current_schema()` reports.
fn current_schema(session: &Session, catalog: &Catalog) -> String {
    effective_search_path(session, catalog)
        .into_iter()
        .next()
        .unwrap_or_else(|| DEFAULT_SCHEMA.to_owned())
}

fn qualified_relation(schema: &str, table: &str) -> String {
    format!("{}.{}", quote_ident(schema), quote_ident(table))
}

fn tvf_string_or_ident(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Value(v) => match &v.value {
            SqlValue::SingleQuotedString(s) | SqlValue::DoubleQuotedString(s) => Some(s.clone()),
            _ => None,
        },
        Expr::Identifier(ident) => Some(ident.value.clone()),
        Expr::CompoundIdentifier(parts) => Some(
            parts
                .iter()
                .map(|p| p.value.as_str())
                .collect::<Vec<_>>()
                .join("."),
        ),
        _ => None,
    }
}

fn resolve_graph_collection<'a>(
    session: &Session,
    catalog: &'a Catalog,
    raw: &str,
) -> Result<(String, &'a crate::catalog::CollectionSchema), SqlError> {
    if let Some((schema, table)) = raw.split_once('.') {
        let coll = catalog
            .collection_in(schema, table)
            .ok_or_else(|| SqlError::new("42P01", format!("relation `{raw}` does not exist")))?;
        return Ok((schema.to_owned(), coll.as_ref()));
    }
    for schema in effective_search_path(session, catalog) {
        if let Some(coll) = catalog.collection_in(&schema, raw) {
            return Ok((schema, coll.as_ref()));
        }
    }
    Err(SqlError::new(
        "42P01",
        format!("relation `{raw}` does not exist"),
    ))
}

/// Resolve an unqualified relation through the session search path.
fn resolve_relation(
    session: &Session,
    catalog: &Catalog,
    name: &ObjectName,
) -> Result<String, SqlError> {
    match name.0.as_slice() {
        [part] => {
            let table = part
                .as_ident()
                .ok_or_else(|| SqlError::unsupported("a relation name"))?
                .value
                .as_str();
            for schema in effective_search_path(session, catalog) {
                if catalog.collection_in(&schema, table).is_some() {
                    return Ok(qualified_relation(&schema, table));
                }
            }
            Err(SqlError::new(
                "42P01",
                format!("relation `{table}` does not exist"),
            ))
        }
        [schema, table] => Ok(qualified_relation(
            &schema
                .as_ident()
                .ok_or_else(|| SqlError::unsupported("a relation name"))?
                .value,
            &table
                .as_ident()
                .ok_or_else(|| SqlError::unsupported("a relation name"))?
                .value,
        )),
        _ => Err(SqlError::unsupported("a three-part relation name")),
    }
}

/// Resolve the relation that a `CREATE TABLE` writes: a schema-qualified name
/// is kept, and an unqualified one goes to the current schema.
fn creation_relation(
    session: &Session,
    catalog: &Catalog,
    name: &ObjectName,
) -> Result<String, SqlError> {
    match name.0.as_slice() {
        [part] => Ok(qualified_relation(
            &current_schema(session, catalog),
            &part
                .as_ident()
                .ok_or_else(|| SqlError::unsupported("a relation name"))?
                .value,
        )),
        _ => relation_name(name),
    }
}

fn format_search_path(path: &[String]) -> String {
    path.iter()
        .map(|schema| {
            if schema == "$user" {
                "\"$user\"".to_owned()
            } else {
                quote_ident(schema)
            }
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// The isolation level named by transaction modes, if any.
fn transaction_isolation(modes: &[TransactionMode]) -> Result<Option<IsolationLevel>, SqlError> {
    let mut isolation = None;
    for mode in modes {
        match mode {
            TransactionMode::IsolationLevel(level) => {
                if isolation.is_some() {
                    return Err(SqlError::new(
                        "42601",
                        "a transaction names its isolation level more than once",
                    ));
                }
                isolation = Some(IsolationLevel::from(*level));
            }
            TransactionMode::AccessMode(TransactionAccessMode::ReadWrite) => {}
            TransactionMode::AccessMode(TransactionAccessMode::ReadOnly) => {
                return Err(SqlError::unsupported("read-only transactions"));
            }
        }
    }
    Ok(isolation)
}

/// Translate `SET search_path`.
fn translate_set(set: &Set) -> Result<Command, SqlError> {
    if let Set::SetTransaction {
        modes,
        snapshot,
        session,
    } = set
    {
        if snapshot.is_some() {
            return Err(SqlError::unsupported("transaction snapshot identifiers"));
        }
        let Some(isolation) = transaction_isolation(modes)? else {
            return Err(SqlError::new(
                "42601",
                "SET TRANSACTION needs an isolation level",
            ));
        };
        return Ok(Command::SetTransaction {
            isolation,
            session: *session,
        });
    }
    let Set::SingleAssignment {
        variable, values, ..
    } = set
    else {
        return Ok(Command::Set);
    };
    if !object_name(variable).eq_ignore_ascii_case("search_path") {
        return Ok(Command::Set);
    }
    let mut path = Vec::with_capacity(values.len());
    for value in values {
        let schema = match value {
            Expr::Identifier(identifier) => identifier.value.clone(),
            Expr::Value(value) => match &value.value {
                SqlValue::SingleQuotedString(value)
                | SqlValue::TripleSingleQuotedString(value)
                | SqlValue::EscapedStringLiteral(value)
                | SqlValue::NationalStringLiteral(value)
                | SqlValue::DoubleQuotedString(value) => value.clone(),
                other => {
                    return Err(SqlError::unsupported(format!(
                        "a search-path entry {other}"
                    )));
                }
            },
            other => {
                return Err(SqlError::unsupported(format!(
                    "a search-path entry {other}"
                )));
            }
        };
        if schema.eq_ignore_ascii_case("default") {
            return Ok(Command::SetSearchPath(vec![
                "$user".to_owned(),
                "public".to_owned(),
            ]));
        }
        path.push(schema);
    }
    Ok(Command::SetSearchPath(path))
}

/// The name of a schema in a `CREATE SCHEMA` or `DROP SCHEMA`.
fn schema_identifier(name: &ObjectName) -> Result<String, SqlError> {
    let [part] = name.0.as_slice() else {
        return Err(SqlError::unsupported("a qualified schema name"));
    };
    let Some(identifier) = part.as_ident() else {
        return Err(SqlError::unsupported("a schema name"));
    };
    Ok(identifier.value.clone())
}

/// The name of a relation in a table statement, with its schema when written.
///
/// A one-part name is left unqualified, so it keeps the default-schema
/// behavior; a two-part name keeps both identifiers and is quoted one part at
/// a time. PostgreSQL has no third namespace here.
fn relation_name(name: &ObjectName) -> Result<String, SqlError> {
    if name.0.len() > 2 {
        return Err(SqlError::unsupported("a three-part relation name"));
    }
    let mut parts = Vec::with_capacity(name.0.len());
    for part in &name.0 {
        let Some(identifier) = part.as_ident() else {
            return Err(SqlError::unsupported("a relation name"));
        };
        parts.push(quote_ident(&identifier.value));
    }
    if parts.is_empty() {
        return Err(SqlError::new("42601", "a relation name is empty"));
    }
    Ok(parts.join("."))
}

/// Whether a relation is one of the catalog views a driver reads.
///
/// The schema is part of the answer: `information_schema.columns` is a catalog
/// relation and a collection called `columns` in `public` is not.
fn relation_is_catalog(relation: &TableFactor) -> bool {
    // A driver does not always select from a catalog relation at the top
    // level: SQLAlchemy's reflection joins `pg_attribute` to a **derived
    // table** over `pg_constraint` and `pg_index`, so a check that only looked
    // at the outer `from` sent that query to the pipeline translator, which
    // answered "derived tables and table functions are not supported". The
    // question is whether the query reads the catalog at all, wherever the
    // relation appears.
    if let TableFactor::Derived { subquery, .. } = relation {
        let SetExpr::Select(inner) = subquery.body.as_ref() else {
            return false;
        };
        return inner.from.iter().any(|table| {
            relation_is_catalog(&table.relation)
                || table
                    .joins
                    .iter()
                    .any(|join| relation_is_catalog(&join.relation))
        });
    }
    let TableFactor::Table { name, .. } = relation else {
        return false;
    };
    let qualified = qualified_name(name);
    qualified.starts_with("information_schema.")
        || qualified.starts_with("pg_catalog.")
        || qualified
            .rsplit('.')
            .next()
            .is_some_and(|last| last.starts_with("pg_"))
}

/// The whole relation name, joined by dots, so a schema-qualified catalog
/// relation is recognised: `object_name` keeps only its last part.
fn qualified_name(name: &ObjectName) -> String {
    name.0
        .iter()
        .filter_map(|part| part.as_ident())
        .map(|identifier| identifier.value.clone())
        .collect::<Vec<_>>()
        .join(".")
}

/// Result description for a catalog query, known before execution so Parse
/// and Describe can answer without running the query.
pub fn catalog_columns(sql: &str) -> Vec<SqlColumn> {
    let Ok(statements) = Parser::parse_sql(&PostgreSqlDialect {}, sql) else {
        return Vec::new();
    };
    let Some(Statement::Query(query)) = statements.first() else {
        return Vec::new();
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        return Vec::new();
    };
    catalog_columns_for(select)
}

pub fn catalog_rows(
    database: &Database,
    session: &Session,
    sql: &str,
    parameters: &[Value],
) -> Result<Command, SqlError> {
    database
        .synchronize_replication()
        .map_err(|error| SqlError::new("57P03", error.to_string()))?;
    let statements = Parser::parse_sql(&PostgreSqlDialect {}, sql)
        .map_err(|error| SqlError::new("42601", format!("syntax error: {error}")))?;
    let Some(Statement::Query(query)) = statements.first() else {
        return Err(SqlError::new("42601", "catalog query is not a SELECT"));
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        return Err(SqlError::new(
            "0A000",
            "catalog set operations are not supported",
        ));
    };
    let catalog = database.catalog();
    let tables: Vec<String> = select_tables(select)
        .into_iter()
        .map(|table| table.to_ascii_lowercase())
        .collect();
    let filter = parameter_collection(parameters, &catalog, session);
    let outer_derived = select
        .from
        .first()
        .is_some_and(|table| matches!(table.relation, TableFactor::Derived { .. }));
    let wants_views = parameters.iter().any(|value| {
        matches!(value, Value::Text(value) | Value::String(value) if value.as_ref() == "v")
    }) && !parameters.iter().any(|value| {
        matches!(value, Value::Text(value) | Value::String(value) if value.as_ref() == "r" || value.as_ref() == "p")
    });
    let qualified: Vec<String> = select
        .from
        .iter()
        .filter_map(|table| match &table.relation {
            TableFactor::Table { name, .. } => Some(qualified_name(name).to_ascii_lowercase()),
            _ => None,
        })
        .collect();
    let (columns, rows) = if qualified
        .iter()
        .any(|table| table.ends_with("information_schema.tables"))
    {
        information_schema_tables(&catalog, session, select)
    } else if qualified
        .iter()
        .any(|table| table.ends_with("information_schema.columns"))
    {
        information_schema_columns(&catalog, session, select)
    } else if qualified
        .iter()
        .any(|table| table.ends_with("information_schema.schemata"))
    {
        information_schema_schemata(&catalog, session, select)
    } else if qualified
        .iter()
        .any(|table| table.ends_with("information_schema.key_column_usage"))
    {
        information_schema_keys(&catalog, session, select)
    } else if outer_derived
        && tables
            .iter()
            .any(|table| table == "pg_constraint" || table == "pg_index")
    {
        primary_key_rows(&catalog, session, select, parameters)
    } else if tables.iter().any(|table| table == "pg_attribute") {
        attribute_rows(&catalog, session, select, filter.as_deref())
    } else if tables.iter().any(|table| table == "pg_type") {
        type_rows(&catalog, select, parameters)
    } else if tables.iter().any(|table| table == "pg_namespace")
        && !tables.iter().any(|table| table == "pg_class")
    {
        namespace_rows(select)
    } else if wants_views {
        (catalog_columns_for(select), Vec::new())
    } else if tables.iter().any(|table| table == "pg_class") {
        class_rows(&catalog, session, select, filter.as_deref())
    } else if tables.iter().any(|table| table == "pg_settings") {
        settings_rows(session, select)
    } else if tables.iter().any(|table| table == "pg_database") {
        database_rows(session, select)
    } else if tables.iter().any(|table| table == "pg_roles") {
        role_rows(session, &catalog, select)
    } else if tables.iter().any(|table| table == "pg_proc") {
        procedure_rows(select)
    } else {
        (catalog_columns_for(select), Vec::new())
    };
    // An aggregate over a catalog relation counts what it listed: a driver
    // asks `SELECT count(*) FROM information_schema.tables` and a projection
    // would answer one null per row rather than the count.
    if let Some(aggregate) = aggregate_over_catalog(select, &columns, &rows) {
        return Ok(aggregate);
    }
    Ok(Command::Rows {
        columns,
        rows,
        tag: "SELECT".to_owned(),
    })
}

/// Answer an aggregate over the rows a catalog relation produced.
///
/// Only the shapes a driver asks are modelled — `count(*)`, `count(col)`,
/// `min`, `max`, `sum` — because anything more would be a second query engine
/// over the catalog views.
fn aggregate_over_catalog(
    select: &Select,
    rows_columns: &[SqlColumn],
    rows: &[Vec<Value>],
) -> Option<Command> {
    if select.projection.len() != 1 {
        return None;
    }
    let SelectItem::UnnamedExpr(expr) = &select.projection[0] else {
        return None;
    };
    let Expr::Function(function) = expr else {
        return None;
    };
    if function.over.is_some() || !function.filter.is_none() {
        return None;
    }
    let name = qualified_name(&function.name).to_ascii_lowercase();
    let name = name.rsplit('.').next().unwrap_or(&name).to_owned();
    let args = function_args(&function.args);
    let argument = match args {
        [] => None,
        [FunctionArg::Unnamed(FunctionArgExpr::Wildcard)] => None,
        [FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Identifier(identifier)))] => rows_columns
            .iter()
            .position(|column| column.name.eq_ignore_ascii_case(&identifier.value)),
        _ => return None,
    };
    let value = match name.as_str() {
        "count" => Value::U64(match argument {
            None => rows.len() as u64,
            Some(position) => rows
                .iter()
                .filter(|row| row.get(position).is_some_and(|value| !value.is_null()))
                .count() as u64,
        }),
        "min" | "max" => {
            let position = argument?;
            let mut best: Option<Value> = None;
            for row in rows {
                let Some(value) = row.get(position) else {
                    continue;
                };
                if value.is_null() {
                    continue;
                }
                let better = match &best {
                    None => true,
                    Some(current) => match crate::types::compare(value, current) {
                        Some(ordering) if name == "min" => ordering.is_lt(),
                        Some(ordering) => ordering.is_gt(),
                        None => false,
                    },
                };
                if better {
                    best = Some(value.clone());
                }
            }
            best.unwrap_or(Value::Null)
        }
        _ => return None,
    };
    let column_name = match &select.projection[0] {
        SelectItem::UnnamedExpr(_) => name,
        SelectItem::ExprWithAlias { alias, .. } => alias.value.clone(),
        _ => return None,
    };
    Some(Command::Rows {
        columns: vec![SqlColumn {
            name: column_name,
            data_type: SpydDataType::U64,
        }],
        rows: vec![vec![value]],
        tag: "SELECT".to_owned(),
    })
}

fn select_tables(select: &Select) -> Vec<String> {
    let mut tables = Vec::new();
    for table in &select.from {
        collect_table(&table.relation, &mut tables);
        for join in &table.joins {
            collect_table(&join.relation, &mut tables);
        }
    }
    if let Some(selection) = &select.selection {
        collect_subquery_tables(selection, &mut tables);
    }
    for table in &select.from {
        if let TableFactor::Derived { subquery, .. } = &table.relation
            && let SetExpr::Select(inner) = subquery.body.as_ref()
        {
            for table in &inner.from {
                collect_table(&table.relation, &mut tables);
                for join in &table.joins {
                    collect_table(&join.relation, &mut tables);
                }
            }
        }
    }
    tables
}

fn collect_table(factor: &TableFactor, out: &mut Vec<String>) {
    match factor {
        TableFactor::Table { name, .. } => out.push(object_name(name)),
        TableFactor::Derived { subquery, .. } => {
            if let SetExpr::Select(select) = subquery.body.as_ref() {
                for table in &select.from {
                    collect_table(&table.relation, out);
                    for join in &table.joins {
                        collect_table(&join.relation, out);
                    }
                }
            }
        }
        _ => {}
    }
}

fn collect_subquery_tables(expr: &Expr, out: &mut Vec<String>) {
    walk_expr(expr, &mut |expr| {
        if let Expr::Subquery(query) = expr
            && let SetExpr::Select(select) = query.body.as_ref()
        {
            for table in &select.from {
                collect_table(&table.relation, out);
            }
        }
    });
}

fn parameter_collection(
    parameters: &[Value],
    catalog: &Catalog,
    session: &Session,
) -> Option<String> {
    parameters.iter().find_map(|value| match value {
        Value::Text(value) | Value::String(value) => {
            let name = value.to_string();
            catalog
                .collection_str(&name)
                .filter(|collection| crate::security::may_select_collection(catalog, session, collection))
                .map(|_| name)
        }
        _ => None,
    })
}

fn catalog_columns_for(select: &Select) -> Vec<SqlColumn> {
    let mut columns = Vec::new();
    for item in &select.projection {
        let Some(expr) = item_expr(item) else {
            continue;
        };
        let name = projection_alias(item).unwrap_or_else(|| match expr {
            Expr::Identifier(identifier) => identifier.value.clone(),
            Expr::CompoundIdentifier(parts) => parts
                .last()
                .map(|part| part.value.clone())
                .unwrap_or_else(|| "?column?".to_owned()),
            Expr::Function(function) => object_name(&function.name),
            _ => "?column?".to_owned(),
        });
        let data_type = match name.as_str() {
            "not_null"
            | "relhasindex"
            | "attnotnull"
            | "typbyval"
            | "typispreferred"
            | "typisdefined"
            | "typnotnull"
            | "indnullsnotdistinct" => SpydDataType::Bool,
            "oid" | "array_oid" | "relnamespace" | "attrelid" | "attnum" | "atttypid"
            | "typnamespace" | "typrelid" | "typelem" | "typarray" | "conrelid" | "conindid"
            | "confrelid" | "indexrelid" | "indrelid" => SpydDataType::U32,
            "indnkeyatts" | "typlen" => SpydDataType::I16,
            "reltuples" => SpydDataType::F32,
            _ => SpydDataType::Text,
        };
        columns.push(SqlColumn { name, data_type });
    }
    columns
}

fn primary_key_rows(
    catalog: &Catalog,
    session: &Session,
    select: &Select,
    parameters: &[Value],
) -> (Vec<SqlColumn>, Vec<Vec<Value>>) {
    let columns = catalog_columns_for(select);
    if columns.iter().any(|column| column.name == "elements") {
        return (columns, Vec::new());
    }
    let wanted = parameters.iter().rev().find_map(|value| {
        let id = match value {
            Value::U8(value) => Some(u64::from(*value)),
            Value::U16(value) => Some(u64::from(*value)),
            Value::U32(value) => Some(u64::from(*value)),
            Value::U64(value) => Some(*value),
            Value::I8(value) => u64::try_from(*value).ok(),
            Value::I16(value) => u64::try_from(*value).ok(),
            Value::I32(value) => u64::try_from(*value).ok(),
            Value::I64(value) => u64::try_from(*value).ok(),
            Value::Text(value) | Value::String(value) => value.parse().ok(),
            _ => None,
        }?;
        catalog
            .collections()
            .any(|collection| {
                u64::from(collection.id) == id
                    && crate::security::may_select_collection(catalog, session, collection)
            })
            .then_some(id)
    });
    let mut rows = Vec::new();
    for collection in catalog.collections() {
        if !crate::security::may_select_collection(catalog, session, collection) {
            continue;
        }
        if let Some(wanted) = wanted
            && u64::from(collection.id) != wanted
        {
            continue;
        }
        let mut keys = Vec::new();
        for id in &collection.primary_key {
            if let Some(field) = collection.field_by_id(*id)
                && crate::security::may_select_collection_field(
                    catalog,
                    session,
                    collection,
                    &field.name,
                )
            {
                keys.push(field.name.clone());
            }
        }
        if keys.is_empty() {
            continue;
        }
        let mut values = HashMap::new();
        values.insert("conrelid".to_owned(), Value::U32(collection.id));
        values.insert(
            "cols".to_owned(),
            Value::Text(format!("{{{}}}", keys.join(",")).into()),
        );
        values.insert(
            "conname".to_owned(),
            Value::Text(format!("{}_pkey", collection.name).into()),
        );
        values.insert("description".to_owned(), Value::Null);
        values.insert("indnkeyatts".to_owned(), Value::I16(keys.len() as i16));
        values.insert("indnullsnotdistinct".to_owned(), Value::Bool(false));
        rows.push(project_row(&columns, &values));
    }
    (columns, rows)
}

fn class_rows(
    catalog: &Catalog,
    session: &Session,
    select: &Select,
    filter: Option<&str>,
) -> (Vec<SqlColumn>, Vec<Vec<Value>>) {
    let columns = catalog_columns_for(select);
    let want_names = filter
        .map(|name| vec![name.to_owned()])
        .or_else(|| catalog_filter_set(select, "relname"));
    let mut rows = Vec::new();
    for collection in catalog.collections() {
        if !crate::security::may_select_collection(catalog, session, collection) {
            continue;
        }
        if want_names
            .as_ref()
            .is_some_and(|names| !names.iter().any(|name| collection.name.eq_ignore_ascii_case(name)))
        {
            continue;
        }
        let visible_fields = collection
            .live_fields()
            .filter(|field| {
                crate::security::may_select_collection_field(
                    catalog,
                    session,
                    collection,
                    &field.name,
                )
            })
            .count();
        let has_visible_index = collection.indexes.iter().any(|index| {
            !index.fields.is_empty()
                && index.fields.iter().all(|id| {
                    collection.field_by_id(*id).is_some_and(|field| {
                        !field.dropped
                            && crate::security::may_select_collection_field(
                                catalog,
                                session,
                                collection,
                                &field.name,
                            )
                    })
                })
        });
        let values = class_values(collection, visible_fields, has_visible_index);
        rows.push(project_row(&columns, &values));
    }
    (columns, rows)
}

/// `information_schema.tables`, which a JDBC driver reads to list a schema.
///
/// The standard's own column names are what a driver selects, so the map is
/// keyed by them: `table_catalog`, `table_schema`, `table_name`, `table_type`.
fn information_schema_tables(
    catalog: &Catalog,
    session: &Session,
    select: &Select,
) -> (Vec<SqlColumn>, Vec<Vec<Value>>) {
    let columns = catalog_columns_for(select);
    let want_table = catalog_filter(select, "table_name");
    let want_schema = catalog_filter(select, "table_schema");
    let mut rows = Vec::new();
    for collection in catalog.collections() {
        if !crate::security::may_select_collection(catalog, session, collection) {
            continue;
        }
        if want_table
            .as_deref()
            .is_some_and(|name| !collection.name.eq_ignore_ascii_case(name))
        {
            continue;
        }
        if want_schema
            .as_deref()
            .is_some_and(|name| !collection.schema.eq_ignore_ascii_case(name))
        {
            continue;
        }
        let mut values = HashMap::new();
        values.insert(
            "table_catalog".to_owned(),
            Value::Text(session.database_name().into()),
        );
        values.insert(
            "table_schema".to_owned(),
            Value::Text(collection.schema.clone().into()),
        );
        values.insert(
            "table_name".to_owned(),
            Value::Text(collection.name.clone().into()),
        );
        values.insert("table_type".to_owned(), Value::Text("BASE TABLE".into()));
        rows.push(project_row(&columns, &values));
    }
    // A view is a table a caller can read, and JDBC reports it as one.
    for view in catalog.views() {
        if !crate::security::may_select_view(catalog, session, view) {
            continue;
        }
        if want_table
            .as_deref()
            .is_some_and(|name| !view.name.eq_ignore_ascii_case(name))
        {
            continue;
        }
        if want_schema
            .as_deref()
            .is_some_and(|name| !view.schema.eq_ignore_ascii_case(name))
        {
            continue;
        }
        let mut values = HashMap::new();
        values.insert(
            "table_catalog".to_owned(),
            Value::Text(session.database_name().into()),
        );
        values.insert(
            "table_schema".to_owned(),
            Value::Text(view.schema.clone().into()),
        );
        values.insert(
            "table_name".to_owned(),
            Value::Text(view.name.clone().into()),
        );
        values.insert("table_type".to_owned(), Value::Text("VIEW".into()));
        rows.push(project_row(&columns, &values));
    }
    (columns, rows)
}

/// `information_schema.columns`, one row per field.
fn information_schema_columns(
    catalog: &Catalog,
    session: &Session,
    select: &Select,
) -> (Vec<SqlColumn>, Vec<Vec<Value>>) {
    let columns = catalog_columns_for(select);
    let want_table = catalog_filter(select, "table_name");
    let want_schema = catalog_filter(select, "table_schema");
    let mut rows = Vec::new();
    for collection in catalog.collections() {
        if !crate::security::may_select_collection(catalog, session, collection) {
            continue;
        }
        if want_table
            .as_deref()
            .is_some_and(|name| !collection.name.eq_ignore_ascii_case(name))
        {
            continue;
        }
        if want_schema
            .as_deref()
            .is_some_and(|name| !collection.schema.eq_ignore_ascii_case(name))
        {
            continue;
        }
        for (ordinal, field) in collection.live_fields().enumerate() {
            if !crate::security::may_select_collection_field(
                catalog,
                session,
                collection,
                &field.name,
            ) {
                continue;
            }
            let mut values = HashMap::new();
            values.insert(
                "table_catalog".to_owned(),
                Value::Text(session.database_name().into()),
            );
            values.insert(
                "table_schema".to_owned(),
                Value::Text(collection.schema.clone().into()),
            );
            values.insert(
                "table_name".to_owned(),
                Value::Text(collection.name.clone().into()),
            );
            values.insert(
                "column_name".to_owned(),
                Value::Text(field.name.clone().into()),
            );
            values.insert(
                "data_type".to_owned(),
                Value::Text(pg_type_name(&field.data_type).into()),
            );
            values.insert("is_nullable".to_owned(), Value::Text("YES".into()));
            values.insert("ordinal_position".to_owned(), Value::U64(ordinal as u64 + 1));
            rows.push(project_row(&columns, &values));
        }
    }
    (columns, rows)
}

/// `information_schema.schemata`: the schemas a session may read.
fn information_schema_schemata(
    catalog: &Catalog,
    session: &Session,
    select: &Select,
) -> (Vec<SqlColumn>, Vec<Vec<Value>>) {
    let columns = catalog_columns_for(select);
    let want_schema = catalog_filter(select, "schema_name");
    let can_manage = session.is_system() || crate::security::authorize_manage(catalog, session).is_ok();
    let mut visible_schemas = HashSet::new();
    if !can_manage {
        visible_schemas.insert(DEFAULT_SCHEMA.to_owned());
        for collection in catalog.collections() {
            if crate::security::may_select_collection(catalog, session, collection) {
                visible_schemas.insert(collection.schema.clone());
            }
        }
        for view in catalog.views() {
            if crate::security::may_select_view(catalog, session, view) {
                visible_schemas.insert(view.schema.clone());
            }
        }
    }
    let mut rows = Vec::new();
    for schema in catalog.schemas() {
        if !can_manage && !visible_schemas.contains(schema) {
            continue;
        }
        if want_schema
            .as_deref()
            .is_some_and(|name| !schema.eq_ignore_ascii_case(name))
        {
            continue;
        }
        let mut values = HashMap::new();
        values.insert(
            "catalog_name".to_owned(),
            Value::Text(session.database_name().into()),
        );
        values.insert("schema_name".to_owned(), Value::Text(schema.into()));
        rows.push(project_row(&columns, &values));
    }
    (columns, rows)
}

/// `information_schema.key_column_usage`: the fields of a primary key.
fn information_schema_keys(
    catalog: &Catalog,
    session: &Session,
    select: &Select,
) -> (Vec<SqlColumn>, Vec<Vec<Value>>) {
    let columns = catalog_columns_for(select);
    let want_table = catalog_filter(select, "table_name");
    let want_schema = catalog_filter(select, "table_schema");
    let mut rows = Vec::new();
    for collection in catalog.collections() {
        if !crate::security::may_select_collection(catalog, session, collection) {
            continue;
        }
        if want_table
            .as_deref()
            .is_some_and(|name| !collection.name.eq_ignore_ascii_case(name))
        {
            continue;
        }
        if want_schema
            .as_deref()
            .is_some_and(|name| !collection.schema.eq_ignore_ascii_case(name))
        {
            continue;
        }
        for (order, position) in collection.primary_key.iter().enumerate() {
            let Some(field) = collection.field_by_id(*position) else {
                continue;
            };
            if !crate::security::may_select_collection_field(
                catalog,
                session,
                collection,
                &field.name,
            ) {
                continue;
            }
            let mut values = HashMap::new();
            values.insert(
                "table_catalog".to_owned(),
                Value::Text(session.database_name().into()),
            );
            values.insert(
                "table_schema".to_owned(),
                Value::Text(collection.schema.clone().into()),
            );
            values.insert(
                "table_name".to_owned(),
                Value::Text(collection.name.clone().into()),
            );
            values.insert(
                "column_name".to_owned(),
                Value::Text(field.name.clone().into()),
            );
            values.insert("ordinal_position".to_owned(), Value::U64(order as u64 + 1));
            rows.push(project_row(&columns, &values));
        }
    }
    (columns, rows)
}

/// The `table_name` or `table_schema` a catalog query filters on.
///
/// A driver asks `information_schema.columns` for one table's columns, so the
/// view has to apply the filter: answering every table's columns gives a mapper
/// the wrong width, which is what it was doing.
fn catalog_filter(select: &Select, column: &str) -> Option<String> {
    catalog_filter_set(select, column)?.into_iter().next()
}

/// Every name a catalog query filters `column` to, in the order written.
///
/// A driver does not always ask for one name. psycopg reads `pg_type` with
/// `WHERE typname IN ('hstore', '_hstore', …)`, and a filter that understood
/// only `=` answered all twenty-five types instead of the two it asked about —
/// which made SQLAlchemy fail with "found 25 different types named hstore".
fn catalog_filter_set(select: &Select, column: &str) -> Option<Vec<String>> {
    let selection = select.selection.as_ref()?;
    let mut found = Vec::new();
    walk_selection(selection, column, &mut found);
    (!found.is_empty()).then_some(found)
}

/// Whether `side` names the catalog column being filtered.
fn names_column(side: &Expr, column: &str) -> bool {
    match side {
        Expr::Identifier(identifier) => identifier.value.eq_ignore_ascii_case(column),
        Expr::CompoundIdentifier(parts) => parts
            .last()
            .is_some_and(|identifier| identifier.value.eq_ignore_ascii_case(column)),
        _ => false,
    }
}

/// A text literal's value, or `None` when the expression is not one.
fn text_literal(expression: &Expr) -> Option<String> {
    match expression {
        Expr::Value(value) => match &value.value {
            SqlValue::SingleQuotedString(text) | SqlValue::DoubleQuotedString(text) => {
                Some(text.clone())
            }
            _ => None,
        },
        _ => None,
    }
}

/// The names in `= ANY (ARRAY['a', 'b'])`, which is one way a driver asks for
/// several at once.
fn array_names(expression: &Expr) -> Vec<String> {
    match expression {
        Expr::Array(array) => array.elem.iter().filter_map(text_literal).collect(),
        _ => Vec::new(),
    }
}

/// Collect every name a selection filters `column` to.
fn walk_selection(expression: &Expr, column: &str, out: &mut Vec<String>) {
    match expression {
        Expr::BinaryOp { left, op, right } => {
            if matches!(op, BinaryOperator::And) {
                walk_selection(left, column, out);
                walk_selection(right, column, out);
                return;
            }
            // `= ANY (ARRAY['a', 'b'])` and its mirror.
            if matches!(op, BinaryOperator::Eq) {
                let names = if names_column(left, column) {
                    array_names(right)
                } else if names_column(right, column) {
                    array_names(left)
                } else {
                    Vec::new()
                };
                if !names.is_empty() {
                    out.extend(names);
                    return;
                }
            }
            // `column = 'a'`. A pattern without a wildcard is the exact name,
            // which is what `LIKE` written by a driver amounts to as well.
            let value = if names_column(left, column) {
                text_literal(right)
            } else if names_column(right, column) {
                text_literal(left)
            } else {
                None
            };
            if let Some(value) = value {
                out.push(value.trim_matches('%').to_owned());
            }
        }
        // `column IN ('a', 'b')`, which is how a driver asks for several types.
        Expr::InList {
            expr,
            list,
            negated: false,
            ..
        } => {
            if !names_column(expr, column) {
                return;
            }
            out.extend(list.iter().filter_map(text_literal));
        }
        // `LIKE` is its own expression, not a binary operator, so a filter a
        // driver writes as `table_name LIKE 'x'` was never seen at all.
        Expr::Like { expr, pattern, .. } => {
            if !names_column(expr, column) {
                return;
            }
            if let Some(text) = text_literal(pattern) {
                // A pattern with no wildcard is the exact name; one with a
                // leading or trailing wildcard narrows to what it can.
                out.push(text.trim_matches('%').to_owned());
            }
        }
        Expr::Nested(inner) => walk_selection(inner, column, out),
        _ => {}
    }
}

fn class_values(
    collection: &crate::catalog::CollectionSchema,
    visible_fields: usize,
    has_visible_index: bool,
) -> HashMap<String, Value> {
    let mut values = HashMap::new();
    values.insert(
        "relname".to_owned(),
        Value::Text(collection.name.clone().into()),
    );
    values.insert("oid".to_owned(), Value::U32(collection.id));
    values.insert("relnamespace".to_owned(), Value::U32(2200));
    values.insert("relkind".to_owned(), Value::Text("r".into()));
    values.insert("relpersistence".to_owned(), Value::Text("p".into()));
    values.insert("relowner".to_owned(), Value::U32(10));
    values.insert("relhasindex".to_owned(), Value::Bool(has_visible_index));
    values.insert("reltuples".to_owned(), Value::F32(-1.0));
    values.insert("relnatts".to_owned(), Value::I16(visible_fields as i16));
    values
}

fn attribute_rows(
    catalog: &Catalog,
    session: &Session,
    select: &Select,
    filter: Option<&str>,
) -> (Vec<SqlColumn>, Vec<Vec<Value>>) {
    let columns = catalog_columns_for(select);
    let want_names = filter
        .map(|name| vec![name.to_owned()])
        .or_else(|| catalog_filter_set(select, "relname"))
        .or_else(|| catalog_filter_set(select, "table_name"));
    let mut rows = Vec::new();
    for collection in catalog.collections() {
        if !crate::security::may_select_collection(catalog, session, collection) {
            continue;
        }
        if want_names
            .as_ref()
            .is_some_and(|names| !names.iter().any(|name| collection.name.eq_ignore_ascii_case(name)))
        {
            continue;
        }
        for (index, field) in collection.live_fields().enumerate() {
            if !crate::security::may_select_collection_field(
                catalog,
                session,
                collection,
                &field.name,
            ) {
                continue;
            }
            let mut values = HashMap::new();
            values.insert("name".to_owned(), Value::Text(field.name.clone().into()));
            values.insert("attname".to_owned(), Value::Text(field.name.clone().into()));
            values.insert(
                "table_name".to_owned(),
                Value::Text(collection.name.clone().into()),
            );
            values.insert(
                "relname".to_owned(),
                Value::Text(collection.name.clone().into()),
            );
            values.insert(
                "format_type".to_owned(),
                Value::Text(pg_type_name(&field.data_type).into()),
            );
            values.insert("not_null".to_owned(), Value::Bool(!field.nullable));
            values.insert("attnum".to_owned(), Value::I16((index + 1) as i16));
            values.insert("attrelid".to_owned(), Value::U32(collection.id));
            values.insert("attnotnull".to_owned(), Value::Bool(!field.nullable));
            values.insert("atthasdef".to_owned(), Value::Bool(field.default.is_some()));
            values.insert("attidentity".to_owned(), Value::Text("".into()));
            values.insert("attgenerated".to_owned(), Value::Text("".into()));
            values.insert("attisdropped".to_owned(), Value::Bool(false));
            values.insert("attcollation".to_owned(), Value::U32(0));
            rows.push(project_row(&columns, &values));
        }
    }
    (columns, rows)
}

fn namespace_rows(select: &Select) -> (Vec<SqlColumn>, Vec<Vec<Value>>) {
    let columns = catalog_columns_for(select);
    let namespaces = [
        ("public", 2200u32),
        ("pg_catalog", 11u32),
        ("information_schema", 12u32),
    ];
    let rows = namespaces
        .iter()
        .map(|(name, oid)| {
            let mut values = HashMap::new();
            values.insert("nspname".to_owned(), Value::Text((*name).into()));
            values.insert("oid".to_owned(), Value::U32(*oid));
            values.insert("nspowner".to_owned(), Value::U32(10));
            project_row(&columns, &values)
        })
        .collect();
    (columns, rows)
}

/// `pg_type`: the types this server has, which `SQLGetTypeInfo` reads.
///
/// A driver asks for this list before it reads a column, so that it knows which
/// of its own types a value will arrive as. It answers from
/// [`crate::type_catalog`], which is also what the wire protocol tags a column
/// with, so the identifier a client reads here is the one it will see on a
/// result column rather than a second table that agrees until it is edited.
/// The type name a `pg_type` filter names through `to_regtype($n)`.
///
/// A driver does not always write `typname = 'x'`. psycopg writes
/// `WHERE t.oid = to_regtype($1)` and binds the name, so the filter is a
/// function over a parameter rather than a comparison against a literal — and
/// a reader that only looked at literals answered every type instead of the one
/// asked about. This resolves the parameter and answers the name it holds.
///
/// `$1::regtype` is the older spelling of the same question, and a bare
/// `'x'::regtype` is the literal form.
fn regtype_of(selection: Option<&Expr>, parameters: &[Value]) -> Option<String> {
    let selection = selection?;
    let mut found = None;
    walk_regtype(selection, parameters, &mut found);
    found
}

fn walk_regtype(expression: &Expr, parameters: &[Value], out: &mut Option<String>) {
    match expression {
        Expr::BinaryOp { left, op, right } => {
            if matches!(op, BinaryOperator::And) {
                walk_regtype(left, parameters, out);
                walk_regtype(right, parameters, out);
                return;
            }
            if matches!(op, BinaryOperator::Eq) {
                if let Some(name) = regtype_operand(right, parameters) {
                    *out = Some(name);
                } else if let Some(name) = regtype_operand(left, parameters) {
                    *out = Some(name);
                }
            }
        }
        Expr::Nested(inner) => walk_regtype(inner, parameters, out),
        _ => {}
    }
}

/// The type name an operand asks `regtype` for, when it asks at all.
fn regtype_operand(expression: &Expr, parameters: &[Value]) -> Option<String> {
    match expression {
        // `to_regtype($1)` and `to_regtype('x')`.
        Expr::Function(function) => {
            let name = object_name(&function.name)
                .to_ascii_lowercase()
                .trim_start_matches("pg_catalog.")
                .to_owned();
            if !matches!(name.as_str(), "to_regtype" | "regtype" | "to_regclass") {
                return None;
            }
            let argument = function_args(&function.args).first().and_then(arg_expr)?;
            text_operand(argument, parameters)
        }
        // `$1::regtype` and `'x'::regtype`.
        Expr::Cast {
            expr, data_type, ..
        } => {
            let target = data_type.to_string().to_ascii_lowercase();
            if target != "regtype" && target != "regclass" {
                return None;
            }
            text_operand(expr, parameters)
        }
        _ => None,
    }
}

/// A literal's text or a bound parameter's text.
fn text_operand(expression: &Expr, parameters: &[Value]) -> Option<String> {
    match expression {
        Expr::Value(value) => match &value.value {
            SqlValue::SingleQuotedString(text) | SqlValue::DoubleQuotedString(text) => {
                Some(text.clone())
            }
            // `to_regtype($1)`: the parser keeps the placeholder's own text,
            // which is `$1` for one and `?` for a driver that numbers them
            // positionally.
            SqlValue::Placeholder(placeholder) => parameter_text(placeholder, parameters),
            _ => None,
        },
        _ => None,
    }
}

/// The text of the parameter a placeholder names.
fn parameter_text(placeholder: &str, parameters: &[Value]) -> Option<String> {
    let index = placeholder
        .trim_start_matches(['$', '?', ':'])
        .parse::<usize>()
        .ok()?;
    // `$1` is the first parameter; `?` is the driver's positional form, which
    // psycopg sends as `$n` after its own rewriting.
    let value = parameters.get(index.checked_sub(1)?)?;
    match value {
        Value::Text(text) | Value::String(text) => Some(text.to_string()),
        _ => None,
    }
}

fn type_rows(
    catalog: &Catalog,
    select: &Select,
    parameters: &[Value],
) -> (Vec<SqlColumn>, Vec<Vec<Value>>) {
    let _ = catalog;
    let columns = catalog_columns_for(select);
    // A driver asks for one type or for all of them, and it asks in one of two
    // ways. A literal filter names `typname`; psycopg filters by
    // `t.oid = to_regtype($1)`, where the name is a **bound parameter** — and a
    // filter that only read literals answered all twenty-five types instead of
    // the one asked about, which made SQLAlchemy fail with "found 25 different
    // types named hstore".
    let mut wanted = catalog_filter_set(select, "typname").unwrap_or_default();
    if let Some(name) = regtype_of(select.selection.as_ref(), parameters) {
        wanted.push(name);
    }
    let mut rows = Vec::new();
    for entry in crate::type_catalog::TYPES {
        // A type with no identifier is one a client cannot be told about: its
        // values are always sent as `text`, so `text` is the honest answer.
        if entry.oid == 0 {
            continue;
        }
        if !wanted.is_empty()
            && !wanted
                .iter()
                .any(|wanted| entry.name.eq_ignore_ascii_case(wanted))
        {
            continue;
        }
        let mut values = HashMap::new();
        values.insert("oid".to_owned(), Value::U32(entry.oid));
        values.insert("typname".to_owned(), Value::Text(entry.name.into()));
        values.insert("typlen".to_owned(), Value::I16(entry.size));
        values.insert("typtype".to_owned(), Value::Text("b".into()));
        values.insert("typbasetype".to_owned(), Value::U32(0));
        values.insert("typarray".to_owned(), Value::U32(entry.array_oid));
        values.insert("typelem".to_owned(), Value::U32(0));
        values.insert("typnamespace".to_owned(), Value::U32(11));
        values.insert("typrelid".to_owned(), Value::U32(0));
        values.insert("typnotnull".to_owned(), Value::Bool(false));
        values.insert("typisdefined".to_owned(), Value::Bool(true));
        values.insert("typbyval".to_owned(), Value::Bool(entry.size != -1));
        values.insert("typispreferred".to_owned(), Value::Bool(false));
        values.insert(
            "typcategory".to_owned(),
            Value::Text(type_category(entry.name).into()),
        );
        values.insert("typdelim".to_owned(), Value::Text(",".into()));
        // The names a driver aliases them to. psycopg writes
        // `typname AS name, typarray AS array_oid, oid::regtype::text AS
        // regtype, typdelim AS delimiter` and reads the aliases, so a row that
        // filled only the originals answered nulls and psycopg could not build
        // its type record from them.
        values.insert("name".to_owned(), Value::Text(entry.name.into()));
        values.insert("array_oid".to_owned(), Value::U32(entry.array_oid));
        values.insert("regtype".to_owned(), Value::Text(entry.name.into()));
        values.insert("delimiter".to_owned(), Value::Text(",".into()));
        values.insert("typalign".to_owned(), Value::Text("i".into()));
        values.insert("typstorage".to_owned(), Value::Text("p".into()));
        rows.push(project_row(&columns, &values));
    }
    (columns, rows)
}

/// PostgreSQL's one-letter category of a type, which a client sorts its type
/// list by: `B` boolean, `N` numeric, `S` string, `D` date/time, `U` user,
/// `A` array, `R` range.
fn type_category(name: &str) -> &'static str {
    match name {
        "boolean" => "B",
        "bigint" | "integer" | "smallint" | "numeric" | "real" | "double precision" => "N",
        "text" | "bytea" | "uuid" | "jsonb" | "inet" | "cidr" | "macaddr" | "xml" | "hstore"
        | "vector" | "geometry" => "S",
        "date" | "time" | "timestamp" | "timestamptz" => "D",
        "bit" | "varbit" => "V",
        "int4range" | "int8range" | "daterange" | "tsrange" => "R",
        _ => "U",
    }
}

fn project_row(columns: &[SqlColumn], values: &HashMap<String, Value>) -> Vec<Value> {
    columns
        .iter()
        .map(|column| values.get(&column.name).cloned().unwrap_or(Value::Null))
        .collect()
}

/// Every setting a client may read, and its value for `session`.
///
/// One table, because three surfaces answer from it: `SHOW name`,
/// `current_setting('name')`, and the `pg_settings` relation. A setting added
/// here is readable from all three, and a value cannot be changed in one place
/// and left stale in another.
fn settings_of(session: &Session) -> Vec<(&'static str, String)> {
    vec![
        ("server_version", "16.0".to_owned()),
        ("server_encoding", "UTF8".to_owned()),
        ("client_encoding", "UTF8".to_owned()),
        ("TimeZone", "UTC".to_owned()),
        ("standard_conforming_strings", "on".to_owned()),
        ("integer_datetimes", "on".to_owned()),
        (
            "is_superuser",
            if session.is_system() { "on" } else { "off" }.to_owned(),
        ),
        (
            "transaction_isolation",
            session.transaction_isolation().to_owned(),
        ),
        (
            "default_transaction_isolation",
            session.default_transaction_isolation().to_owned(),
        ),
        ("search_path", format_search_path(session.search_path())),
        ("application_name", String::new()),
    ]
}

/// One setting's value, in the form `SHOW` and `current_setting` answer.
fn setting_value(session: &Session, name: &str) -> Option<String> {
    settings_of(session)
        .into_iter()
        .find(|(key, _)| key.eq_ignore_ascii_case(name))
        .map(|(_, value)| value)
}

/// `pg_settings`: one row per setting, in the shape a driver reads.
///
/// A driver asks this to learn `server_version` and `TimeZone` before it sends
/// a statement, and it reads `name` and `setting`; the other columns are filled
/// so a client that selects `*` reads values rather than nulls.
fn settings_rows(session: &Session, select: &Select) -> (Vec<SqlColumn>, Vec<Vec<Value>>) {
    let columns = catalog_columns_for(select);
    let rows = settings_of(session)
        .into_iter()
        .map(|(name, value)| {
            let mut values = HashMap::new();
            values.insert("name".to_owned(), Value::Text(name.into()));
            values.insert("setting".to_owned(), Value::Text(value.as_str().into()));
            values.insert("unit".to_owned(), Value::Null);
            values.insert(
                "category".to_owned(),
                Value::Text("Client Connection Defaults".into()),
            );
            values.insert("short_desc".to_owned(), Value::Text(name.into()));
            values.insert("context".to_owned(), Value::Text("user".into()));
            values.insert("vartype".to_owned(), Value::Text("string".into()));
            values.insert("source".to_owned(), Value::Text("default".into()));
            values.insert("boot_val".to_owned(), Value::Text(value.as_str().into()));
            values.insert("reset_val".to_owned(), Value::Text(value.as_str().into()));
            project_row(&columns, &values)
        })
        .collect();
    (columns, rows)
}

/// `pg_database`: the database this session is connected to.
///
/// One row, because a pgwire session names one database at startup and the
/// other databases of this server are reached by connecting to them, not by a
/// query. A client that lists databases to build a picker gets the one that
/// exists for it rather than an error.
fn database_rows(session: &Session, select: &Select) -> (Vec<SqlColumn>, Vec<Vec<Value>>) {
    let columns = catalog_columns_for(select);
    let mut values = HashMap::new();
    let name = session.database_name();
    values.insert("datname".to_owned(), Value::Text(name.into()));
    // An identifier derived from the name, so two databases of one server
    // differ and the same database reads the same identifier twice.
    let oid = name.bytes().fold(0u32, |hash, byte| {
        hash.wrapping_mul(31).wrapping_add(u32::from(byte))
    });
    values.insert("oid".to_owned(), Value::U32(oid));
    values.insert("datdba".to_owned(), Value::U32(10));
    values.insert("encoding".to_owned(), Value::I32(6));
    values.insert("datcollate".to_owned(), Value::Text("C".into()));
    values.insert("datctype".to_owned(), Value::Text("C".into()));
    values.insert("datistemplate".to_owned(), Value::Bool(false));
    values.insert("datallowconn".to_owned(), Value::Bool(true));
    values.insert("datconnlimit".to_owned(), Value::I32(-1));
    values.insert("datacl".to_owned(), Value::Null);
    let rows = vec![project_row(&columns, &values)];
    (columns, rows)
}

/// `pg_roles`: the roles visible to `session`, plus the session's principal.
fn role_rows(
    session: &Session,
    catalog: &Catalog,
    select: &Select,
) -> (Vec<SqlColumn>, Vec<Vec<Value>>) {
    let columns = catalog_columns_for(select);
    let want_names = catalog_filter_set(select, "rolname");
    let can_manage =
        session.is_system() || crate::security::authorize_manage(catalog, session).is_ok();
    let mut names: Vec<String> = if can_manage {
        catalog.security().roles.keys().cloned().collect()
    } else {
        let mut own = Vec::new();
        for role in session.roles() {
            if catalog.security().roles.contains_key(role) && !own.contains(role) {
                own.push(role.clone());
            }
        }
        own
    };
    if !names.iter().any(|name| name == session.user()) {
        names.push(session.user().to_owned());
    }
    if let Some(want) = want_names {
        names.retain(|name| want.iter().any(|candidate| name == candidate));
    }
    let rows = names
        .into_iter()
        .map(|name| {
            let mut values = HashMap::new();
            values.insert("rolname".to_owned(), Value::Text(name.as_str().into()));
            values.insert("rolsuper".to_owned(), Value::Bool(false));
            values.insert("rolinherit".to_owned(), Value::Bool(true));
            values.insert("rolcreaterole".to_owned(), Value::Bool(false));
            values.insert("rolcreatedb".to_owned(), Value::Bool(false));
            values.insert("rolcanlogin".to_owned(), Value::Bool(true));
            values.insert("rolconnlimit".to_owned(), Value::I32(-1));
            values.insert("rolvaliduntil".to_owned(), Value::Null);
            values.insert("oid".to_owned(), Value::U32(0));
            project_row(&columns, &values)
        })
        .collect();
    (columns, rows)
}

/// `pg_proc`: the routines the catalog can execute.
fn procedure_rows(select: &Select) -> (Vec<SqlColumn>, Vec<Vec<Value>>) {
    let columns = catalog_columns_for(select);
    (columns, Vec::new())
}

/// The name a driver reads for a column's type.
///
/// It comes from the same table [`SQLGetTypeInfo`] answers from, so a value a
/// client fetched as `bigint` is one the type list calls a `SQL_BIGINT` rather
/// than a type a tool has to guess at.
///
/// [`SQLGetTypeInfo`]: crate::type_catalog
fn pg_type_name(data_type: &SpydDataType) -> &'static str {
    crate::type_catalog::entry(data_type).name
}

fn constant_select(
    session: &Session,
    catalog: &Catalog,
    select: &Select,
) -> Result<Command, SqlError> {
    let mut columns = Vec::new();
    let mut row = Vec::new();
    let mut context = Context::new();
    let now = crate::now_micros();
    for item in &select.projection {
        let expr = item_expr(item).ok_or_else(|| SqlError::unsupported("SELECT * without FROM"))?;
        let name = projection_alias(item).unwrap_or_else(|| match expr {
            Expr::Identifier(identifier) => identifier.value.clone(),
            Expr::Function(function) => object_name(&function.name),
            _ => "?column?".to_owned(),
        });
        let value = match constant_value(session, catalog, expr) {
            Ok(v) => v,
            Err(err) if err.code == "0A000" => {
                let spyd_expr = context.expr(expr)?;
                let (analyzed, dt) = crate::analyzer::analyze_scalar_expression(
                    catalog,
                    &spyd_expr,
                    Some(session),
                    session.tenant(),
                )
                .map_err(|err| SqlError::new("42883", err.to_string()))?;
                let val = analyzed
                    .eval(&[], &crate::expr::Context::new(&[], now))
                    .map_err(|err| SqlError::new("22000", err.to_string()))?;
                let _ = dt;
                val
            }
            Err(err) => return Err(err),
        };
        columns.push(SqlColumn {
            name,
            data_type: value_type(&value),
        });
        row.push(value);
    }
    Ok(Command::Rows {
        columns,
        rows: vec![row],
        tag: "SELECT 1".to_owned(),
    })
}

fn constant_value(session: &Session, catalog: &Catalog, expr: &Expr) -> Result<Value, SqlError> {
    match expr {
        Expr::Value(value) => match &value.value {
            SqlValue::Null => Ok(Value::Null),
            SqlValue::Boolean(value) => Ok(Value::Bool(*value)),
            SqlValue::Number(value, _) => {
                if let Ok(value) = value.parse::<i64>() {
                    Ok(Value::I64(value))
                } else if let Ok(value) = value.parse::<f64>() {
                    Ok(Value::F64(value))
                } else {
                    Err(SqlError::new("22P02", "invalid numeric literal"))
                }
            }
            SqlValue::SingleQuotedString(value)
            | SqlValue::TripleSingleQuotedString(value)
            | SqlValue::EscapedStringLiteral(value)
            | SqlValue::NationalStringLiteral(value)
            | SqlValue::DoubleQuotedString(value) => Ok(Value::Text(value.as_str().into())),
            other => Err(SqlError::unsupported(format!("constant {other}"))),
        },
        Expr::Identifier(identifier) => match identifier.value.to_ascii_lowercase().as_str() {
            "current_user" | "session_user" | "user" => Ok(Value::Text(session.user().into())),
            "current_database" => Ok(Value::Text(session.database_name().into())),
            "current_schema" => Ok(Value::Text(current_schema(session, catalog).into())),
            _ => Err(SqlError::unsupported("this identifier without FROM")),
        },
        Expr::Function(function) => {
            let name = object_name(&function.name)
                .to_ascii_lowercase()
                .trim_start_matches("pg_catalog.")
                .to_owned();
            let argument = function_args(&function.args)
                .first()
                .and_then(arg_expr)
                .and_then(|expr| constant_value(session, catalog, expr).ok());
            match name.as_str() {
                "version" => Ok(Value::Text(
                    concat!("PostgreSQL 16.0 (SpydDB ", env!("CARGO_PKG_VERSION"), ")").into(),
                )),
                "current_database" => Ok(Value::Text(session.database_name().into())),
                "current_schema" => Ok(Value::Text(current_schema(session, catalog).into())),
                "current_user" | "session_user" => Ok(Value::Text(session.user().into())),
                "pg_backend_pid" => Ok(Value::I64(1)),
                "pg_is_in_recovery" => Ok(Value::Bool(false)),
                "current_setting" => {
                    let key = argument
                        .and_then(|value| match value {
                            Value::Text(value) | Value::String(value) => Some(value.to_string()),
                            _ => None,
                        })
                        .unwrap_or_default();
                    // A setting that does not exist is an error rather than the
                    // empty string: a client that asks for one and reads `""`
                    // cannot tell it from a setting whose value is empty.
                    match setting_value(session, &key) {
                        Some(value) => Ok(Value::Text(value.into())),
                        None => Err(SqlError::new(
                            "42704",
                            format!("unrecognized configuration parameter `{key}`"),
                        )),
                    }
                }
                "pg_typeof" => Ok(Value::Text("unknown".into())),
                other => Err(SqlError::unsupported(format!("function {other}()"))),
            }
        }
        Expr::Cast {
            expr, data_type, ..
        } => {
            let value = constant_value(session, catalog, expr)?;
            cast_value(value, &spyd_type(data_type)?)
        }
        Expr::Nested(inner) => constant_value(session, catalog, inner),
        _ => Err(SqlError::unsupported("this constant expression")),
    }
}

fn cast_value(value: Value, target: &str) -> Result<Value, SqlError> {
    if target == "uuid" {
        let text = match value {
            Value::Text(value) | Value::String(value) => value,
            other => {
                return Err(SqlError::new(
                    "42846",
                    format!("cannot cast {other:?} to uuid"),
                ));
            }
        };
        return spyd_core::types::uuid::parse(&text)
            .map(Value::Uuid)
            .ok_or_else(|| SqlError::new("22P02", "invalid input syntax for type uuid"));
    }
    if matches!(target, "inet" | "cidr" | "macaddr" | "xml") {
        let (Value::Text(text) | Value::String(text)) = value else {
            return Err(SqlError::new(
                "42846",
                format!("cannot cast a value to {target}"),
            ));
        };
        return match target {
            "inet" => spyd_core::types::network::Inet::parse(&text)
                .map(Value::Inet)
                .ok_or_else(|| SqlError::new("22P02", "invalid input syntax for type inet")),
            "cidr" => spyd_core::types::network::Cidr::parse(&text)
                .map(Value::Cidr)
                .ok_or_else(|| SqlError::new("22P02", "invalid input syntax for type cidr")),
            "macaddr" => spyd_core::types::network::Macaddr::parse(&text)
                .map(Value::Macaddr)
                .ok_or_else(|| SqlError::new("22P02", "invalid input syntax for type macaddr")),
            _ => spyd_core::types::xml::Xml::parse(&text)
                .map(Value::Xml)
                .map_err(|error| SqlError::new("2200N", format!("invalid XML: {error}"))),
        };
    }
    if let Some(length) = target
        .strip_prefix("bit(")
        .and_then(|rest| rest.strip_suffix(')'))
    {
        let (Value::Text(text) | Value::String(text)) = value else {
            return Err(SqlError::new(
                "42846",
                format!("cannot cast a value to {target}"),
            ));
        };
        let bits = spyd_core::types::bits::BitString::parse(&text)
            .ok_or_else(|| SqlError::new("22P02", "invalid input syntax for type bit"))?;
        let wanted: u32 = length
            .parse()
            .map_err(|_| SqlError::new("42704", "the length of a bit is a whole number"))?;
        if bits.len() != wanted {
            return Err(SqlError::new(
                "22026",
                format!(
                    "bit string length {} does not match type {target}",
                    bits.len()
                ),
            ));
        }
        return Ok(Value::Bit(bits));
    }
    if target == "varbit" || target.starts_with("varbit(") {
        let (Value::Text(text) | Value::String(text)) = value else {
            return Err(SqlError::new(
                "42846",
                format!("cannot cast a value to {target}"),
            ));
        };
        let bits = spyd_core::types::bits::BitString::parse(&text)
            .ok_or_else(|| SqlError::new("22P02", "invalid input syntax for type bit varying"))?;
        if let Some(limit) = target
            .strip_prefix("varbit(")
            .and_then(|rest| rest.strip_suffix(')'))
            .and_then(|limit| limit.parse::<u32>().ok())
            && bits.len() > limit
        {
            return Err(SqlError::new(
                "22026",
                format!("bit string length {} exceeds type {target}", bits.len()),
            ));
        }
        return Ok(Value::Bit(bits));
    }
    if target.starts_with('i') || target.starts_with('u') {
        return match value {
            Value::Text(value) | Value::String(value) => value
                .parse::<i64>()
                .map(Value::I64)
                .map_err(|_| SqlError::new("22P02", "invalid integer")),
            other => Ok(other),
        };
    }
    Ok(value)
}

fn value_type(value: &Value) -> SpydDataType {
    match value {
        Value::Null => SpydDataType::Text,
        Value::Composite(_) => SpydDataType::Text,
        Value::Bool(_) => SpydDataType::Bool,
        Value::U8(_) => SpydDataType::U8,
        Value::U16(_) => SpydDataType::U16,
        Value::U32(_) => SpydDataType::U32,
        Value::U64(_) => SpydDataType::U64,
        Value::I8(_) => SpydDataType::I8,
        Value::I16(_) => SpydDataType::I16,
        Value::I32(_) => SpydDataType::I32,
        Value::I64(_) => SpydDataType::I64,
        Value::F32(_) => SpydDataType::F32,
        Value::F64(_) => SpydDataType::F64,
        Value::Decimal { .. } => SpydDataType::Decimal {
            precision: 38,
            scale: 0,
        },
        Value::String(_) | Value::Text(_) => SpydDataType::Text,
        Value::Bytes(_) => SpydDataType::Bytes,
        Value::Timestamp(_) => SpydDataType::Timestamp,
        Value::Date(_) => SpydDataType::Date,
        Value::Uuid(_) => SpydDataType::Uuid,
        Value::Json(_) => SpydDataType::Json,
        Value::Vector(_) => SpydDataType::Vector { dimensions: 0 },
        Value::GeoPoint { .. } => SpydDataType::GeoPoint,
        Value::Enum(_) => SpydDataType::I64,
        Value::Inet(_) => SpydDataType::Inet,
        Value::Cidr(_) => SpydDataType::Cidr,
        Value::Macaddr(_) => SpydDataType::Macaddr,
        Value::Bit(bits) => SpydDataType::Bit { length: bits.len() },
        Value::Xml(_) => SpydDataType::Xml,
        Value::Range(range) => SpydDataType::Range { kind: range.kind() },
        // The element type of a value is the type of its first element that
        // is not null; a value does not carry the type of its column.
        Value::Array(items) => SpydDataType::Array {
            element: Box::new(
                items
                    .iter()
                    .find(|item| !item.is_null())
                    .map_or(SpydDataType::Text, value_type),
            ),
        },
    }
}

fn show_variable(session: &Session, name: &str) -> Command {
    // `SHOW TIME ZONE` is two words, and the parser names a variable by its
    // parts joined with `.`, so it arrives as `TIME.ZONE`. A name with a space
    // is accepted as well, because a caller that builds the statement itself
    // writes the words the way the standard spells them.
    let normalised = name.replace('.', " ");
    let key = if normalised.eq_ignore_ascii_case("time zone") {
        "TimeZone"
    } else {
        name
    };
    let value = setting_value(session, key).unwrap_or_default();
    Command::Rows {
        columns: vec![SqlColumn {
            name: name.to_owned(),
            data_type: SpydDataType::Text,
        }],
        rows: vec![vec![Value::Text(value.into())]],
        tag: "SHOW".to_owned(),
    }
}

#[allow(clippy::too_many_arguments)]
fn translate_declare(
    session: &Session,
    catalog: &Catalog,
    declarations: &[Declare],
) -> Result<Command, SqlError> {
    let [declaration] = declarations else {
        return Err(SqlError::unsupported("a DECLARE of several cursors"));
    };
    if declaration.declare_type != Some(DeclareType::Cursor) {
        return Err(SqlError::unsupported("DECLARE without CURSOR"));
    }
    let [name] = declaration.names.as_slice() else {
        return Err(SqlError::new("42601", "a cursor has one name"));
    };
    if declaration.data_type.is_some()
        || declaration.assignment.is_some()
        || declaration.binary == Some(true)
        || declaration.sensitive == Some(true)
        || declaration.scroll == Some(true)
        || declaration.hold == Some(true)
    {
        return Err(SqlError::unsupported("DECLARE CURSOR options"));
    }
    let Some(query) = &declaration.for_query else {
        return Err(SqlError::new(
            "42601",
            "DECLARE CURSOR needs a query after FOR",
        ));
    };
    let command = translate_query(session, catalog, query)?;
    let Command::Spyd(source) = command else {
        return Err(SqlError::unsupported("a cursor over a catalog-only query"));
    };
    Ok(Command::DeclareCursor {
        name: name.value.clone(),
        source,
    })
}

fn translate_fetch(
    name: &Ident,
    direction: FetchDirection,
    into: Option<ObjectName>,
) -> Result<Command, SqlError> {
    if into.is_some() {
        return Err(SqlError::unsupported("FETCH INTO"));
    }
    let count = match direction {
        FetchDirection::Next => 1,
        FetchDirection::Count { limit } => copy_fetch_count(&limit)?,
        FetchDirection::All | FetchDirection::ForwardAll => usize::MAX,
        FetchDirection::Forward { limit: None } => usize::MAX,
        FetchDirection::Forward { limit: Some(limit) } => copy_fetch_count(&limit)?,
        FetchDirection::Prior
        | FetchDirection::First
        | FetchDirection::Last
        | FetchDirection::Absolute { .. }
        | FetchDirection::Relative { .. }
        | FetchDirection::Backward { .. }
        | FetchDirection::BackwardAll => {
            return Err(SqlError::unsupported("a non-forward FETCH"));
        }
    };
    Ok(Command::FetchCursor {
        name: name.value.clone(),
        count,
    })
}

fn copy_fetch_count(limit: &ValueWithSpan) -> Result<usize, SqlError> {
    limit
        .value
        .to_string()
        .parse::<usize>()
        .map_err(|_| SqlError::new("22023", "FETCH needs a non-negative row count"))
}

#[allow(clippy::too_many_arguments)]
fn translate_copy(
    session: &Session,
    catalog: &Catalog,
    source: CopySource,
    to: bool,
    target: CopyTarget,
    options: Vec<CopyOption>,
    legacy_options: Vec<CopyLegacyOption>,
    values: Vec<Option<String>>,
) -> Result<Command, SqlError> {
    if !values.is_empty() {
        return Err(SqlError::unsupported("COPY VALUES"));
    }
    let (format, header) = copy_options(options, legacy_options)?;
    match source {
        CopySource::Table {
            table_name,
            columns,
        } => {
            let path = match target {
                CopyTarget::Stdout if !to => {
                    return Err(SqlError::new(
                        "42601",
                        "COPY TO writes STDOUT, and COPY FROM reads STDIN",
                    ));
                }
                CopyTarget::Stdin if to => {
                    return Err(SqlError::new(
                        "42601",
                        "COPY TO writes STDOUT, and COPY FROM reads STDIN",
                    ));
                }
                CopyTarget::File { filename } => Some(filename),
                CopyTarget::Program { .. } => {
                    return Err(SqlError::unsupported("COPY to or from a program"));
                }
                CopyTarget::Stdin | CopyTarget::Stdout => None,
            };
            let collection =
                catalog_collection(catalog, session, &table_name).ok_or_else(|| {
                    SqlError::new("42P01", format!("relation `{table_name}` does not exist"))
                })?;
            let table = resolve_relation(session, catalog, &table_name)?;
            let fields = if columns.is_empty() {
                collection.live_fields().collect::<Vec<_>>()
            } else {
                let mut selected = Vec::with_capacity(columns.len());
                for column in &columns {
                    let field = collection.field(&column.value).ok_or_else(|| {
                        SqlError::new(
                            "42703",
                            format!(
                                "column `{}` of relation `{table_name}` does not exist",
                                column.value
                            ),
                        )
                    })?;
                    selected.push(field);
                }
                selected
            };
            let columns = fields
                .into_iter()
                .map(|field| CopyColumn {
                    name: field.name.clone(),
                    data_type: field.data_type.clone(),
                })
                .collect();
            Ok(match (to, path) {
                (true, Some(path)) => Command::CopyOutFile {
                    table,
                    columns,
                    path,
                    format,
                    header,
                },
                (false, Some(path)) => Command::CopyInFile {
                    table,
                    columns,
                    path,
                    format,
                    header,
                },
                (true, None) => Command::CopyOut {
                    table,
                    columns,
                    format,
                    header,
                },
                (false, None) => Command::CopyIn {
                    table,
                    columns,
                    format,
                    header,
                },
            })
        }
        CopySource::Query(query) => {
            if !to {
                return Err(SqlError::new("42601", "COPY of a query writes TO STDOUT"));
            }
            match target {
                CopyTarget::Stdout => {}
                CopyTarget::Stdin => {
                    return Err(SqlError::new("42601", "COPY of a query writes TO STDOUT"));
                }
                CopyTarget::File { .. } => {
                    return Err(SqlError::unsupported("COPY to or from a file"));
                }
                CopyTarget::Program { .. } => {
                    return Err(SqlError::unsupported("COPY to or from a program"));
                }
            }
            match translate_query(session, catalog, &query)? {
                Command::Spyd(source) => Ok(Command::CopyOutQuery {
                    source,
                    format,
                    header,
                }),
                _ => Err(SqlError::unsupported("COPY of a catalog query")),
            }
        }
    }
}

fn copy_options(
    options: Vec<CopyOption>,
    legacy_options: Vec<CopyLegacyOption>,
) -> Result<(CopyFormat, bool), SqlError> {
    let mut format = CopyFormat::Csv;
    let mut header = false;
    for option in options {
        match option {
            CopyOption::Format(name) => {
                format = match name.value.to_ascii_lowercase().as_str() {
                    "csv" => CopyFormat::Csv,
                    "json" => CopyFormat::Json,
                    "parquet" => CopyFormat::Parquet,
                    "orc" => CopyFormat::Orc,
                    "avro" => CopyFormat::Avro,
                    "arrow" => CopyFormat::Arrow,
                    "protobuf" | "proto" => CopyFormat::Protobuf,
                    other => {
                        return Err(SqlError::unsupported(format!(
                            "COPY format `{other}`; use csv, json, parquet, orc, avro, arrow or \
                             protobuf"
                        )));
                    }
                };
            }
            CopyOption::Header(value) => header = value,
            other => return Err(SqlError::unsupported(format!("COPY option {other}"))),
        }
    }
    for option in legacy_options {
        match option {
            CopyLegacyOption::Csv(csv_options) => {
                format = CopyFormat::Csv;
                for option in csv_options {
                    match option {
                        CopyLegacyCsvOption::Header => header = true,
                        other => {
                            return Err(SqlError::unsupported(format!("COPY CSV option {other}")));
                        }
                    }
                }
            }
            CopyLegacyOption::Header => header = true,
            other => return Err(SqlError::unsupported(format!("COPY option {other}"))),
        }
    }
    Ok((format, header))
}

fn translate_insert(
    session: &Session,
    catalog: &Catalog,
    insert: &Insert,
) -> Result<Command, SqlError> {
    translate_insert_with_vars(session, catalog, insert, &HashSet::new())
}

fn translate_insert_with_vars(
    session: &Session,
    catalog: &Catalog,
    insert: &Insert,
    vars: &HashSet<String>,
) -> Result<Command, SqlError> {
    let TableObject::TableName(name) = &insert.table else {
        return Err(SqlError::unsupported("INSERT into a non-table"));
    };
    let table = resolve_relation(session, catalog, name)?;
    let Some(source) = &insert.source else {
        return Err(SqlError::unsupported("INSERT without VALUES"));
    };
    let SetExpr::Values(values) = source.body.as_ref() else {
        return Err(SqlError::unsupported("INSERT ... SELECT"));
    };
    if values.rows.is_empty() {
        return Ok(Command::Empty("INSERT 0 0"));
    }
    let mut rows = Vec::new();
    for row in &values.rows {
        let mut fields = Vec::new();
        if insert.columns.is_empty() {
            let collection = catalog_collection(catalog, session, name).ok_or_else(|| {
                SqlError::new("42P01", format!("relation `{table}` does not exist"))
            })?;
            for (value, field) in row.content.iter().zip(collection.live_fields()) {
                fields.push(format!(
                    "{}: {}",
                    quote_ident(&field.name),
                    insert_value_with_vars(value, vars)?
                ));
            }
        } else {
            for (column, value) in insert.columns.iter().zip(row.content.iter()) {
                fields.push(format!(
                    "{}: {}",
                    quote_ident(&object_name(column)),
                    insert_value_with_vars(value, vars)?
                ));
            }
        }
        rows.push(format!("{{ {} }}", fields.join(", ")));
    }
    let mut source = format!("{} | insert [{}]", table, rows.join(", "));
    if let Some(returning) = &insert.returning {
        source.push_str(" | returning ");
        source.push_str(&returning_list(returning)?);
    }
    Ok(Command::Spyd(source))
}

fn insert_value(expr: &Expr) -> Result<String, SqlError> {
    insert_value_with_vars(expr, &HashSet::new())
}

fn insert_value_with_vars(expr: &Expr, vars: &HashSet<String>) -> Result<String, SqlError> {
    if !vars.is_empty() {
        return Context::with_vars(vars).expr(expr);
    }
    match expr {
        Expr::Value(value) => literal(&value.value),
        Expr::Cast {
            expr, data_type, ..
        } => Ok(format!(
            "cast({} as {})",
            insert_value_with_vars(expr, vars)?,
            spyd_type(data_type)?
        )),
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
        } => Ok(format!("-{}", insert_value_with_vars(expr, vars)?)),
        other => Err(SqlError::unsupported(format!("insert value {other}"))),
    }
}

fn returning_list(items: &[SelectItem]) -> Result<String, SqlError> {
    let mut out = String::new();
    for (index, item) in items.iter().enumerate() {
        if index > 0 {
            out.push_str(", ");
        }
        let expr = item_expr(item).ok_or_else(|| SqlError::unsupported("RETURNING *"))?;
        match expr {
            Expr::Identifier(identifier) => out.push_str(&quote_ident(&identifier.value)),
            Expr::CompoundIdentifier(parts) => {
                if let Some(part) = parts.last() {
                    out.push_str(&quote_ident(&part.value));
                }
            }
            other => return Err(SqlError::unsupported(format!("RETURNING {other}"))),
        }
        if let Some(alias) = projection_alias(item) {
            out.push_str(" as ");
            out.push_str(&quote_ident(&alias));
        }
    }
    Ok(out)
}

fn translate_update(
    session: &Session,
    catalog: &Catalog,
    update: &Update,
) -> Result<Command, SqlError> {
    translate_update_with_vars(session, catalog, update, &HashSet::new())
}

fn translate_update_with_vars(
    session: &Session,
    catalog: &Catalog,
    update: &Update,
    vars: &HashSet<String>,
) -> Result<Command, SqlError> {
    let TableFactor::Table { name, .. } = &update.table.relation else {
        return Err(SqlError::unsupported("UPDATE of a non-table"));
    };
    if !update.table.joins.is_empty() || update.from.is_some() {
        return Err(SqlError::unsupported("UPDATE ... FROM"));
    }
    let table = resolve_relation(session, catalog, name)?;
    let mut source = table.clone();
    if let Some(selection) = &update.selection {
        source.push_str(" | where ");
        source.push_str(&expression_for_with_vars(&table, catalog, selection, vars)?);
    }
    source.push_str(" | set { ");
    for (index, assignment) in update.assignments.iter().enumerate() {
        if index > 0 {
            source.push_str(", ");
        }
        let AssignmentTarget::ColumnName(name) = &assignment.target else {
            return Err(SqlError::unsupported("tuple assignment"));
        };
        source.push_str(&quote_ident(&object_name(name)));
        source.push_str(": ");
        source.push_str(&expression_for_with_vars(
            &table,
            catalog,
            &assignment.value,
            vars,
        )?);
    }
    source.push_str(" }");
    if let Some(returning) = &update.returning {
        source.push_str(" | returning ");
        source.push_str(&returning_list(returning)?);
    }
    Ok(Command::Spyd(source))
}

fn translate_delete(
    session: &Session,
    catalog: &Catalog,
    delete: &Delete,
) -> Result<Command, SqlError> {
    translate_delete_with_vars(session, catalog, delete, &HashSet::new())
}

fn translate_delete_with_vars(
    session: &Session,
    catalog: &Catalog,
    delete: &Delete,
    vars: &HashSet<String>,
) -> Result<Command, SqlError> {
    let tables = match &delete.from {
        FromTable::WithFromKeyword(tables) | FromTable::WithoutKeyword(tables) => tables,
    };
    if tables.len() != 1 {
        return Err(SqlError::unsupported("DELETE from several tables"));
    }
    let TableFactor::Table { name, .. } = &tables[0].relation else {
        return Err(SqlError::unsupported("DELETE from a non-table"));
    };
    if !tables[0].joins.is_empty() {
        return Err(SqlError::unsupported("DELETE with a join"));
    }
    let table = resolve_relation(session, catalog, name)?;
    let mut source = table.clone();
    if let Some(selection) = &delete.selection {
        source.push_str(" | where ");
        source.push_str(&expression_for_with_vars(&table, catalog, selection, vars)?);
    }
    source.push_str(" | delete");
    if let Some(returning) = &delete.returning {
        source.push_str(" | returning ");
        source.push_str(&returning_list(returning)?);
    }
    Ok(Command::Spyd(source))
}

fn expression_for_with_vars(
    table: &str,
    _catalog: &Catalog,
    expr: &Expr,
    vars: &HashSet<String>,
) -> Result<String, SqlError> {
    let mut context = Context::with_vars(vars);
    context.aliases.insert(table.to_owned(), table.to_owned());
    context.expr(expr)
}

fn translate_create_table(
    session: &Session,
    catalog: &Catalog,
    create: &CreateTable,
) -> Result<Command, SqlError> {
    let name = creation_relation(session, catalog, &create.name)?;
    let mut fields = Vec::new();
    for column in &create.columns {
        let mut field = format!(
            "{}: {}",
            quote_ident(&column.name.value),
            spyd_type(&column.data_type)?
        );
        for option in &column.options {
            match &option.option {
                ColumnOption::NotNull => field.push_str(" not_null"),
                ColumnOption::Null => {}
                ColumnOption::Default(expr) => {
                    field.push_str(" default ");
                    field.push_str(&insert_value(expr)?);
                }
                ColumnOption::Unique(_) => field.push_str(" unique"),
                ColumnOption::PrimaryKey(_) => field.push_str(" primary"),
                ColumnOption::DialectSpecific(_) | ColumnOption::Identity(_) => {
                    field.push_str(" auto_increment")
                }
                ColumnOption::Comment(_) => {}
                other => {
                    return Err(SqlError::unsupported(format!("column option {other}")));
                }
            }
        }
        fields.push(field);
    }
    Ok(Command::Spyd(format!(
        "create collection {}{} {{ {} }}",
        if create.if_not_exists {
            "if not exists "
        } else {
            ""
        },
        name,
        fields.join(", ")
    )))
}
fn translate_create_index(
    session: &Session,
    catalog: &Catalog,
    create: &CreateIndex,
) -> Result<Command, SqlError> {
    let table = resolve_relation(session, catalog, &create.table_name)?;
    let name = create
        .name
        .as_ref()
        .map(object_name)
        .unwrap_or_else(|| format!("{}_index", object_name(&create.table_name)));
    let mut columns = Vec::new();
    for column in &create.columns {
        let Expr::Identifier(identifier) = &column.column.expr else {
            return Err(SqlError::unsupported("an expression index"));
        };
        columns.push(identifier.value.clone());
    }
    if create.unique {
        return Err(SqlError::unsupported("CREATE UNIQUE INDEX"));
    }
    Ok(Command::Spyd(format!(
        "create index {} on {} ({}){}",
        quote_ident(&name),
        table,
        columns
            .iter()
            .map(|column| quote_ident(column))
            .collect::<Vec<_>>()
            .join(", "),
        create
            .using
            .as_ref()
            .map(|using| format!(" using {}", using.to_string().to_ascii_lowercase()))
            .unwrap_or_default()
    )))
}

fn translate_alter_table(
    session: &Session,
    catalog: &Catalog,
    alter: &AlterTable,
) -> Result<Command, SqlError> {
    let name = resolve_relation(session, catalog, &alter.name)?;
    if alter.operations.len() != 1 {
        return Err(SqlError::unsupported("several ALTER TABLE actions"));
    }
    match &alter.operations[0] {
        AlterTableOperation::AddColumn { column_def, .. } => {
            let field = format!(
                "{}: {}",
                quote_ident(&column_def.name.value),
                spyd_type(&column_def.data_type)?
            );
            Ok(Command::Spyd(format!(
                "alter collection {} {{ add {} }}",
                name, field
            )))
        }
        operation => Err(SqlError::unsupported(format!("ALTER TABLE {operation}"))),
    }
}

pub(crate) fn translate_with_vars(
    catalog: &Catalog,
    session: &Session,
    sql: &str,
    vars: &HashSet<String>,
) -> Result<String, SqlError> {
    let normalized = normalize_pg_lock_clauses(sql);
    let mut stmts = Parser::parse_sql(&PostgreSqlDialect {}, &normalized)
        .map_err(|error| SqlError::new("42601", format!("syntax error: {error}")))?;
    if stmts.len() != 1 {
        return Err(SqlError::new(
            "42601",
            "expected a single SQL statement inside procedural block",
        ));
    }
    let stmt = stmts.remove(0);
    let cmd = match stmt {
        Statement::Query(query) => translate_query_with_vars(session, catalog, &query, vars)?,
        Statement::Insert(insert) => translate_insert_with_vars(session, catalog, &insert, vars)?,
        Statement::Update(update) => translate_update_with_vars(session, catalog, &update, vars)?,
        Statement::Delete(delete) => translate_delete_with_vars(session, catalog, &delete, vars)?,
        other => translate_statement(session, catalog, other)?,
    };
    match cmd {
        Command::Spyd(spyd) => Ok(spyd),
        _ => Err(SqlError::unsupported(
            "statement cannot be translated into a procedural SpydQL operation",
        )),
    }
}

pub(crate) fn translate_expr_with_vars(
    expr_sql: &str,
    vars: &HashSet<String>,
) -> Result<String, SqlError> {
    let wrapped = format!("SELECT {expr_sql}");
    let stmts = Parser::parse_sql(&PostgreSqlDialect {}, &wrapped)
        .map_err(|error| SqlError::new("42601", format!("expression syntax error: {error}")))?;
    let Some(Statement::Query(query)) = stmts.into_iter().next() else {
        return Err(SqlError::new("42601", "expected an SQL expression"));
    };
    let SetExpr::Select(select) = *query.body else {
        return Err(SqlError::new("42601", "expected a scalar SQL expression"));
    };
    let [item] = select.projection.as_slice() else {
        return Err(SqlError::new("42601", "expected one SQL expression"));
    };
    let Some(expr) = item_expr(item) else {
        return Err(SqlError::unsupported("wildcard expression"));
    };
    Context::with_vars(vars).expr(expr)
}

fn translate_call(function: &Function) -> Result<Command, SqlError> {
    let name = relation_name(&function.name)?;
    let mut ctx = Context::new();
    let mut args = Vec::new();
    for arg in function_args(&function.args) {
        match arg {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(expr))
            | FunctionArg::Named {
                arg: FunctionArgExpr::Expr(expr),
                ..
            } => args.push(ctx.expr(expr)?),
            _ => return Err(SqlError::unsupported("this CALL argument")),
        }
    }
    Ok(Command::Spyd(format!("call {name}({})", args.join(", "))))
}

fn split_sql_statements(sql: &str) -> Vec<&str> {
    let bytes = sql.as_bytes();
    let mut out = Vec::new();
    let mut start = 0usize;
    let mut i = 0usize;
    let mut paren = 0usize;
    let mut brace = 0usize;
    while i < bytes.len() {
        match bytes[i] {
            b'\'' => {
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'\'' {
                        if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                            i += 2;
                            continue;
                        }
                        i += 1;
                        break;
                    }
                    i += 1;
                }
            }
            b'"' => {
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'"' {
                        i += 1;
                        break;
                    }
                    i += 1;
                }
            }
            b'-' if i + 1 < bytes.len() && bytes[i + 1] == b'-' => {
                i += 2;
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if i + 1 < bytes.len() && bytes[i + 1] == b'*' => {
                if let Some(end) = sql[i + 2..].find("*/") {
                    i = i + 2 + end + 2;
                } else {
                    i = bytes.len();
                }
            }
            b'$' => {
                if let Some((_, close_pos)) = crate::plpgsql::scan_dollar_quote(sql, i) {
                    i = close_pos;
                } else {
                    i += 1;
                }
            }
            b'(' => {
                paren += 1;
                i += 1;
            }
            b')' => {
                paren = paren.saturating_sub(1);
                i += 1;
            }
            b'{' => {
                brace += 1;
                i += 1;
            }
            b'}' => {
                brace = brace.saturating_sub(1);
                i += 1;
            }
            b';' if paren == 0 && brace == 0 => {
                out.push(&sql[start..i]);
                i += 1;
                start = i;
            }
            _ => i += 1,
        }
    }
    if start <= sql.len() && !sql[start..].trim().is_empty() {
        out.push(&sql[start..]);
    }
    out
}

fn parse_create_header(raw: &str, keyword: &str) -> Option<(bool, usize)> {
    let trimmed_offset = raw.len() - raw.trim_start().len();
    let s = &raw[trimmed_offset..];
    let lower = s.to_ascii_lowercase();
    if !crate::plpgsql::starts_with_word(&lower, "create") {
        return None;
    }
    let after_create = s["create".len()..].trim_start();
    let after_create_off = raw.len() - after_create.len();
    let after_lower = after_create.to_ascii_lowercase();
    if crate::plpgsql::starts_with_word(&after_lower, "or") {
        let after_or = after_create["or".len()..].trim_start();
        let after_or_lower = after_or.to_ascii_lowercase();
        if crate::plpgsql::starts_with_word(&after_or_lower, "replace") {
            let after_rep = after_or["replace".len()..].trim_start();
            let rep_lower = after_rep.to_ascii_lowercase();
            if crate::plpgsql::starts_with_word(&rep_lower, keyword) {
                let after_kw = after_rep[keyword.len()..].trim_start();
                return Some((true, raw.len() - after_kw.len()));
            }
        }
        return None;
    }
    if crate::plpgsql::starts_with_word(&after_lower, keyword) {
        let after_kw = after_create[keyword.len()..].trim_start();
        let _ = after_create_off;
        return Some((false, raw.len() - after_kw.len()));
    }
    None
}

fn find_matching_paren(s: &str, open_idx: usize) -> Option<usize> {
    let bytes = s.as_bytes();
    if bytes.get(open_idx) != Some(&b'(') {
        return None;
    }
    let mut depth = 0usize;
    let mut i = open_idx;
    while i < bytes.len() {
        match bytes[i] {
            b'\'' => {
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'\'' {
                        if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                            i += 2;
                            continue;
                        }
                        i += 1;
                        break;
                    }
                    i += 1;
                }
            }
            b'"' => {
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'"' {
                        i += 1;
                        break;
                    }
                    i += 1;
                }
            }
            b'(' => {
                depth += 1;
                i += 1;
            }
            b')' => {
                depth -= 1;
                if depth == 0 {
                    return Some(i);
                }
                i += 1;
            }
            _ => i += 1,
        }
    }
    None
}

fn is_pg_create_procedure_stmt(raw: &str) -> bool {
    let Some((_, name_start)) = parse_create_header(raw, "procedure") else {
        return false;
    };
    let after_kw = &raw[name_start..];
    let Some(open_p) = after_kw.find('(') else {
        return false;
    };
    let Some(close_p) = find_matching_paren(after_kw, open_p) else {
        return false;
    };
    let params = after_kw[open_p + 1..close_p].trim();
    let tail = after_kw[close_p + 1..].trim();
    if !params.is_empty() && !params.contains(':') {
        return true;
    }
    if tail.contains("$$") {
        return true;
    }
    let lower_tail = tail.to_ascii_lowercase();
    lower_tail.contains("language ")
        || lower_tail.starts_with("as '")
        || lower_tail.contains(" as '")
        || lower_tail.contains(" as $")
}

fn parse_pg_param_list(raw_params: &str) -> Result<(Vec<String>, Vec<String>), SqlError> {
    if raw_params.trim().is_empty() {
        return Ok((Vec::new(), Vec::new()));
    }
    let mut param_names = Vec::new();
    let mut spyd_params = Vec::new();
    for entry in crate::plpgsql::split_top_level_commas(raw_params) {
        let mut s = entry.trim();
        if s.is_empty() {
            continue;
        }
        // Strip optional `DEFAULT ...` or `= ...`
        if let Some(eq) = s.find('=') {
            s = s[..eq].trim();
        } else if let Some(def_pos) = s.to_ascii_lowercase().find(" default ") {
            s = s[..def_pos].trim();
        }
        let tokens: Vec<&str> = s.split_whitespace().collect();
        if tokens.len() < 2 {
            return Err(SqlError::new(
                "42601",
                format!("expected parameter name and type in `{entry}`"),
            ));
        }
        let (mode, name, ty_tokens) = if tokens[0].eq_ignore_ascii_case("in") {
            ("in ", tokens[1], &tokens[2..])
        } else if tokens[0].eq_ignore_ascii_case("out") {
            ("out ", tokens[1], &tokens[2..])
        } else if tokens[0].eq_ignore_ascii_case("inout") {
            ("inout ", tokens[1], &tokens[2..])
        } else {
            ("", tokens[0], &tokens[1..])
        };
        if ty_tokens.is_empty() {
            return Err(SqlError::new(
                "42601",
                format!("missing type for parameter `{name}`"),
            ));
        }
        let clean_name = name.trim_matches('"');
        let spyd_ty = crate::plpgsql::pg_type_name_to_spyd(&ty_tokens.join(" "))?;
        param_names.push(clean_name.to_owned());
        spyd_params.push(format!("{mode}{clean_name}: {spyd_ty}"));
    }
    Ok((param_names, spyd_params))
}

type PgRoutineClauses = (Option<&'static str>, Option<String>, Option<String>);

fn parse_pg_routine_clauses(tail: &str) -> Result<PgRoutineClauses, SqlError> {
    let bytes = tail.as_bytes();
    let mut i = 0usize;
    let mut security: Option<&'static str> = None;
    let mut language: Option<String> = None;
    let mut body: Option<String> = None;
    while i < bytes.len() {
        if bytes[i].is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if bytes[i] == b'-' && i + 1 < bytes.len() && bytes[i + 1] == b'-' {
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if bytes[i].is_ascii_alphabetic() || bytes[i] == b'_' {
            let start = i;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            let word = &tail[start..i];
            if word.eq_ignore_ascii_case("security") {
                while i < bytes.len() && bytes[i].is_ascii_whitespace() {
                    i += 1;
                }
                let next_start = i;
                while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                let next = &tail[next_start..i];
                if next.eq_ignore_ascii_case("definer") {
                    security = Some("security definer ");
                } else if next.eq_ignore_ascii_case("invoker") {
                    security = Some("security invoker ");
                } else {
                    return Err(SqlError::unsupported(format!("SECURITY {next}")));
                }
                continue;
            }
            if word.eq_ignore_ascii_case("language") {
                while i < bytes.len() && bytes[i].is_ascii_whitespace() {
                    i += 1;
                }
                let next_start = i;
                while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                language = Some(tail[next_start..i].to_ascii_lowercase());
                continue;
            }
            if word.eq_ignore_ascii_case("as") {
                while i < bytes.len() && bytes[i].is_ascii_whitespace() {
                    i += 1;
                }
                if bytes.get(i) == Some(&b'$')
                    && let Some((tag_len, close_pos)) = crate::plpgsql::scan_dollar_quote(tail, i)
                {
                    let inner = &tail[i + tag_len..close_pos - tag_len];
                    body = Some(inner.to_owned());
                    i = close_pos;
                    continue;
                }
                if bytes.get(i) == Some(&b'\'') {
                    i += 1;
                    let mut out = String::new();
                    while i < bytes.len() {
                        if bytes[i] == b'\'' {
                            if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                                out.push('\'');
                                i += 2;
                                continue;
                            }
                            i += 1;
                            break;
                        }
                        let ch = tail[i..].chars().next().unwrap();
                        out.push(ch);
                        i += ch.len_utf8();
                    }
                    body = Some(out);
                    continue;
                }
                return Err(SqlError::new(
                    "42601",
                    "expected dollar-quoted $$...$$ or single-quoted body after AS",
                ));
            }
            continue;
        }
        i += 1;
    }
    Ok((security, language, body))
}

fn translate_create_procedure_sql(
    session: &Session,
    catalog: &Catalog,
    raw: &str,
) -> Result<Command, SqlError> {
    let Some((or_replace, name_start)) = parse_create_header(raw, "procedure") else {
        return Err(SqlError::new("42601", "invalid CREATE PROCEDURE header"));
    };
    let after_kw = &raw[name_start..];
    let open_p = after_kw
        .find('(')
        .ok_or_else(|| SqlError::new("42601", "CREATE PROCEDURE missing parameter list"))?;
    let proc_name_raw = after_kw[..open_p].trim();
    let proc_name = proc_name_raw
        .split('.')
        .map(|part| quote_ident(part.trim().trim_matches('"')))
        .collect::<Vec<_>>()
        .join(".");
    let close_p = find_matching_paren(after_kw, open_p)
        .ok_or_else(|| SqlError::new("42601", "unterminated CREATE PROCEDURE parameter list"))?;
    let (param_names, spyd_params) = parse_pg_param_list(&after_kw[open_p + 1..close_p])?;
    let (security, language, body_opt) = parse_pg_routine_clauses(&after_kw[close_p + 1..])?;
    let body = body_opt
        .ok_or_else(|| SqlError::new("42601", "CREATE PROCEDURE requires an AS $$...$$ body"))?;
    let lang = language.unwrap_or_else(|| {
        let lower = body.trim_start().to_ascii_lowercase();
        if crate::plpgsql::starts_with_word(&lower, "begin")
            || crate::plpgsql::starts_with_word(&lower, "declare")
            || lower.starts_with("<<")
        {
            "plpgsql".to_owned()
        } else {
            "sql".to_owned()
        }
    });
    let compiled_body = match lang.as_str() {
        "plpgsql" => crate::plpgsql::compile_plpgsql_block(&body, &param_names, catalog, session)?,
        "sql" => {
            let vars: HashSet<String> =
                param_names.iter().map(|p| p.to_ascii_lowercase()).collect();
            let mut stmts_spyd = Vec::new();
            for chunk in split_sql_statements(&body) {
                let c = chunk.trim();
                if c.is_empty() {
                    continue;
                }
                stmts_spyd.push(translate_with_vars(catalog, session, c, &vars)?);
            }
            format!("{{ {} }}", stmts_spyd.join("; "))
        }
        other => {
            return Err(SqlError::unsupported(format!(
                "CREATE PROCEDURE LANGUAGE {other}"
            )));
        }
    };
    let spyd_ddl = format!(
        "create {}procedure {}({}) {}as {}",
        if or_replace { "or replace " } else { "" },
        proc_name,
        spyd_params.join(", "),
        security.unwrap_or(""),
        compiled_body
    );
    Ok(Command::Spyd(spyd_ddl))
}

fn is_pg_custom_ddl_stmt(raw: &str) -> bool {
    is_pg_create_procedure_stmt(raw)
        || is_pg_create_function_stmt(raw)
        || is_pg_create_aggregate_stmt(raw)
        || is_pg_drop_function_or_aggregate_stmt(raw)
}

fn is_pg_create_function_stmt(raw: &str) -> bool {
    let Some((_, name_start)) = parse_create_header(raw, "function") else {
        return false;
    };
    let after_kw = &raw[name_start..];
    let Some(open_p) = after_kw.find('(') else {
        return false;
    };
    let before_p = after_kw[..open_p].to_ascii_lowercase();
    if before_p.contains(" as") || before_p.contains("->") {
        return false;
    }
    let Some(close_p) = find_matching_paren(after_kw, open_p) else {
        return false;
    };
    let params = &after_kw[open_p + 1..close_p];
    let tail = &after_kw[close_p + 1..];
    if params.contains(':') || tail.contains("->") {
        return false;
    }
    let lower_tail = tail.to_ascii_lowercase();
    crate::plpgsql::starts_with_word(lower_tail.trim_start(), "returns")
        || lower_tail.contains(" returns ")
        || tail.contains("$$")
        || lower_tail.contains("language ")
}

fn is_pg_create_aggregate_stmt(raw: &str) -> bool {
    let Some((_, name_start)) = parse_create_header(raw, "aggregate") else {
        return false;
    };
    let after_kw = &raw[name_start..];
    let Some(open_p) = after_kw.find('(') else {
        return false;
    };
    let Some(close_p) = find_matching_paren(after_kw, open_p) else {
        return false;
    };
    after_kw[close_p + 1..].trim_start().starts_with('(')
}

fn is_pg_drop_function_or_aggregate_stmt(raw: &str) -> bool {
    let trimmed = raw.trim_start();
    let lower = trimmed.to_ascii_lowercase();
    if !crate::plpgsql::starts_with_word(&lower, "drop") {
        return false;
    }
    let rest = trimmed["drop".len()..].trim_start();
    let rest_lower = rest.to_ascii_lowercase();
    crate::plpgsql::starts_with_word(&rest_lower, "function")
        || crate::plpgsql::starts_with_word(&rest_lower, "aggregate")
}

fn format_qualified_spyd_name(raw: &str) -> String {
    raw.split('.')
        .map(|part| quote_ident(part.trim().trim_matches('"')))
        .collect::<Vec<_>>()
        .join(".")
}

fn translate_pg_function_return_clause(tail: &str) -> Result<(bool, String, String), SqlError> {
    let trimmed = tail.trim_start();
    let lower = trimmed.to_ascii_lowercase();
    if !crate::plpgsql::starts_with_word(&lower, "returns") {
        return Err(SqlError::new(
            "42601",
            "CREATE FUNCTION requires a RETURNS clause",
        ));
    }
    let after_ret = trimmed["returns".len()..].trim_start();
    let after_ret_lower = after_ret.to_ascii_lowercase();
    if crate::plpgsql::starts_with_word(&after_ret_lower, "table")
        && let Some(open_p) = after_ret["table".len()..].find('(')
        && after_ret["table".len().."table".len() + open_p]
            .trim()
            .is_empty()
    {
        let abs_open = "table".len() + open_p;
        let abs_close = find_matching_paren(after_ret, abs_open)
            .ok_or_else(|| SqlError::new("42601", "unterminated RETURNS TABLE(...) clause"))?;
        let inner = &after_ret[abs_open + 1..abs_close];
        let mut cols = Vec::new();
        for entry in crate::plpgsql::split_top_level_commas(inner) {
            let parts: Vec<&str> = entry.split_whitespace().collect();
            if parts.len() < 2 {
                return Err(SqlError::new(
                    "42601",
                    format!("expected column name and type in `{entry}`"),
                ));
            }
            let col_name = quote_ident(parts[0].trim_matches('"'));
            let spyd_ty = crate::plpgsql::pg_type_name_to_spyd(&parts[1..].join(" "))?;
            cols.push(format!("{col_name}: {spyd_ty}"));
        }
        return Ok((
            true,
            format!("table({})", cols.join(", ")),
            after_ret[abs_close + 1..].to_owned(),
        ));
    }

    // Consume return type tokens up to LANGUAGE, AS, ENTRY, EXPORT, SECURITY, IMMUTABLE, STABLE, VOLATILE, STRICT, etc.
    let bytes = after_ret.as_bytes();
    let mut i = 0usize;
    let mut end = after_ret.len();
    let mut paren = 0usize;
    while i < bytes.len() {
        match bytes[i] {
            b'(' => {
                paren += 1;
                i += 1;
            }
            b')' => {
                paren = paren.saturating_sub(1);
                i += 1;
            }
            b if paren == 0 && (b.is_ascii_alphabetic() || b == b'_') => {
                let start = i;
                while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                let word = &after_ret[start..i];
                if matches!(
                    word.to_ascii_lowercase().as_str(),
                    "language"
                        | "as"
                        | "entry"
                        | "export"
                        | "security"
                        | "immutable"
                        | "stable"
                        | "volatile"
                        | "strict"
                        | "called"
                        | "parallel"
                ) {
                    end = start;
                    break;
                }
            }
            _ => i += 1,
        }
    }
    let raw_ret_ty = after_ret[..end].trim();
    if raw_ret_ty.is_empty() {
        return Err(SqlError::new("42601", "expected return type after RETURNS"));
    }
    let spyd_ret = crate::plpgsql::pg_type_name_to_spyd(raw_ret_ty)?;
    Ok((false, spyd_ret, after_ret[end..].to_owned()))
}

fn extract_wasm_entry_clause(clauses: &str) -> (Option<String>, String) {
    let bytes = clauses.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'\'' {
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    i += 1;
                    if bytes.get(i) != Some(&b'\'') {
                        break;
                    }
                }
                i += 1;
            }
            continue;
        }
        if bytes[i] == b'$'
            && let Some((_, end)) = crate::plpgsql::scan_dollar_quote(clauses, i)
        {
            i = end;
            continue;
        }
        if bytes[i].is_ascii_alphabetic() || bytes[i] == b'_' {
            let start = i;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            let word = &clauses[start..i];
            if word.eq_ignore_ascii_case("entry") || word.eq_ignore_ascii_case("export") {
                let mut j = i;
                while j < bytes.len() && bytes[j].is_ascii_whitespace() {
                    j += 1;
                }
                if bytes.get(j) == Some(&b'\'') {
                    j += 1;
                    let val_start = j;
                    while j < bytes.len() && bytes[j] != b'\'' {
                        j += 1;
                    }
                    let sym = clauses[val_start..j].to_owned();
                    let close_pos = if j < bytes.len() { j + 1 } else { j };
                    let cleaned = format!("{} {}", &clauses[..start], &clauses[close_pos..]);
                    return (Some(sym), cleaned);
                }
            }
            continue;
        }
        i += 1;
    }
    (None, clauses.to_owned())
}

fn translate_create_function_sql(
    session: &Session,
    catalog: &Catalog,
    raw: &str,
) -> Result<Command, SqlError> {
    let Some((or_replace, name_start)) = parse_create_header(raw, "function") else {
        return Err(SqlError::new("42601", "invalid CREATE FUNCTION header"));
    };
    let after_kw = &raw[name_start..];
    let open_p = after_kw
        .find('(')
        .ok_or_else(|| SqlError::new("42601", "CREATE FUNCTION missing parameter list"))?;
    let fn_name = format_qualified_spyd_name(after_kw[..open_p].trim());
    let close_p = find_matching_paren(after_kw, open_p)
        .ok_or_else(|| SqlError::new("42601", "unterminated CREATE FUNCTION parameter list"))?;
    let (param_names, spyd_params) = parse_pg_param_list(&after_kw[open_p + 1..close_p])?;
    let (is_table, ret_spyd, remaining_tail) =
        translate_pg_function_return_clause(&after_kw[close_p + 1..])?;
    let (entry_opt, clean_tail) = extract_wasm_entry_clause(&remaining_tail);
    let (_security, language, body_opt) = parse_pg_routine_clauses(&clean_tail)?;
    let body = body_opt
        .ok_or_else(|| SqlError::new("42601", "CREATE FUNCTION requires an AS $$...$$ body"))?;
    let lang = language.unwrap_or_else(|| {
        let lower = body.trim_start().to_ascii_lowercase();
        if crate::plpgsql::starts_with_word(&lower, "begin")
            || crate::plpgsql::starts_with_word(&lower, "declare")
            || lower.starts_with("<<")
        {
            "plpgsql".to_owned()
        } else {
            "sql".to_owned()
        }
    });

    let compiled = match lang.as_str() {
        "plpgsql" => crate::plpgsql::compile_plpgsql_block(&body, &param_names, catalog, session)?,
        "sql" => {
            let vars: HashSet<String> =
                param_names.iter().map(|p| p.to_ascii_lowercase()).collect();
            let trimmed_body = body.trim().trim_end_matches(';').trim();
            if is_table {
                translate_with_vars(catalog, session, trimmed_body, &vars)?
            } else if let Ok(mut stmts) = Parser::parse_sql(&PostgreSqlDialect {}, trimmed_body)
                && stmts.len() == 1
                && let Statement::Query(query) = stmts.remove(0)
                && let SetExpr::Select(select) = query.body.as_ref()
                && select.from.is_empty()
                && select.selection.is_none()
                && select.projection.len() == 1
                && let Some(expr) = item_expr(&select.projection[0])
            {
                Context::with_vars(&vars).expr(expr)?
            } else {
                let expr_src = trimmed_body
                    .strip_prefix("RETURN ")
                    .or_else(|| trimmed_body.strip_prefix("return "))
                    .unwrap_or(trimmed_body);
                translate_expr_with_vars(expr_src, &vars)?
            }
        }
        "wasm" => {
            let entry_clause = entry_opt
                .as_ref()
                .map_or_else(String::new, |sym| format!(" entry {}", quote_string(sym)));
            let ddl = format!(
                "create {}function {}({}) -> {} language wasm{} as {}",
                if or_replace { "or replace " } else { "" },
                fn_name,
                spyd_params.join(", "),
                ret_spyd,
                entry_clause,
                quote_string(body.trim())
            );
            return Ok(Command::Spyd(ddl));
        }
        other => {
            return Err(SqlError::unsupported(format!(
                "CREATE FUNCTION LANGUAGE {other}"
            )));
        }
    };

    let spyd_ddl = format!(
        "create {}function {}({}) -> {} as {}",
        if or_replace { "or replace " } else { "" },
        fn_name,
        spyd_params.join(", "),
        ret_spyd,
        compiled
    );
    Ok(Command::Spyd(spyd_ddl))
}

fn translate_agg_fn_ref(
    raw_val: &str,
    default_args: &str,
    var_names: &[&str],
) -> Result<String, SqlError> {
    let trimmed = raw_val.trim();
    let unquoted = if trimmed.starts_with('\'') && trimmed.ends_with('\'') && trimmed.len() >= 2 {
        &trimmed[1..trimmed.len() - 1]
    } else {
        trimmed
    };
    let is_bare_fn = !unquoted.is_empty()
        && unquoted
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.');
    if is_bare_fn {
        return Ok(format!("{unquoted}({default_args})"));
    }
    let vars: HashSet<String> = var_names.iter().map(|s| (*s).to_owned()).collect();
    translate_expr_with_vars(unquoted, &vars)
}

fn translate_create_aggregate_sql(raw: &str) -> Result<Command, SqlError> {
    let Some((or_replace, name_start)) = parse_create_header(raw, "aggregate") else {
        return Err(SqlError::new("42601", "invalid CREATE AGGREGATE header"));
    };
    let after_kw = &raw[name_start..];
    let open_p = after_kw
        .find('(')
        .ok_or_else(|| SqlError::new("42601", "CREATE AGGREGATE missing input type"))?;
    let agg_name = format_qualified_spyd_name(after_kw[..open_p].trim());
    let close_p = find_matching_paren(after_kw, open_p)
        .ok_or_else(|| SqlError::new("42601", "unterminated aggregate input type"))?;
    let in_spyd = crate::plpgsql::pg_type_name_to_spyd(&after_kw[open_p + 1..close_p])?;

    let tail = after_kw[close_p + 1..].trim();
    let body_open = tail
        .find('(')
        .ok_or_else(|| SqlError::new("42601", "CREATE AGGREGATE missing options `(...)`"))?;
    let body_close = find_matching_paren(tail, body_open)
        .ok_or_else(|| SqlError::new("42601", "unterminated CREATE AGGREGATE options"))?;
    let inner = &tail[body_open + 1..body_close];

    let mut stype: Option<String> = None;
    let mut rettype: Option<String> = None;
    let mut initcond: Option<String> = None;
    let mut sfunc: Option<String> = None;
    let mut combinefunc: Option<String> = None;
    let mut finalfunc: Option<String> = None;

    for pair in crate::plpgsql::split_top_level_commas(inner) {
        let Some((k, v)) = pair.split_once('=') else {
            return Err(SqlError::new(
                "42601",
                format!("invalid CREATE AGGREGATE option `{pair}`"),
            ));
        };
        let key = k.trim().to_ascii_lowercase();
        let val = v.trim();
        match key.as_str() {
            "stype" | "state" => stype = Some(crate::plpgsql::pg_type_name_to_spyd(val)?),
            "rettype" | "returns" => rettype = Some(crate::plpgsql::pg_type_name_to_spyd(val)?),
            "initcond" | "init" => initcond = Some(val.to_owned()),
            "sfunc" | "step" => {
                sfunc = Some(translate_agg_fn_ref(
                    val,
                    "$state, $value",
                    &["state", "value"],
                )?)
            }
            "combinefunc" | "combine" => {
                combinefunc = Some(translate_agg_fn_ref(
                    val,
                    "$left, $right",
                    &["left", "right"],
                )?)
            }
            "finalfunc" | "final" => {
                finalfunc = Some(translate_agg_fn_ref(val, "$state", &["state"])?)
            }
            other => {
                return Err(SqlError::unsupported(format!(
                    "CREATE AGGREGATE option `{other}`"
                )));
            }
        }
    }
    let st_spyd =
        stype.ok_or_else(|| SqlError::new("42601", "CREATE AGGREGATE requires STYPE = <type>"))?;
    let step_spyd =
        sfunc.ok_or_else(|| SqlError::new("42601", "CREATE AGGREGATE requires SFUNC = <expr>"))?;
    let init_spyd = match initcond {
        Some(raw_init) => {
            let stripped = if raw_init.starts_with('\'')
                && raw_init.ends_with('\'')
                && raw_init.len() >= 2
                && st_spyd != "text"
                && st_spyd != "string"
            {
                &raw_init[1..raw_init.len() - 1]
            } else {
                raw_init.as_str()
            };
            translate_expr_with_vars(stripped, &HashSet::new())?
        }
        None => "null".to_owned(),
    };

    let mut ddl = format!(
        "create {}aggregate {}({}) state {}",
        if or_replace { "or replace " } else { "" },
        agg_name,
        in_spyd,
        st_spyd
    );
    if let Some(rt) = rettype {
        ddl.push_str(&format!(" -> {rt}"));
    }
    ddl.push_str(&format!(" init {init_spyd} step {step_spyd}"));
    if let Some(combine) = combinefunc {
        ddl.push_str(&format!(" combine {combine}"));
    }
    if let Some(fin) = finalfunc {
        ddl.push_str(&format!(" final {fin}"));
    }
    Ok(Command::Spyd(ddl))
}

fn translate_drop_function_or_aggregate_sql(raw: &str) -> Result<Command, SqlError> {
    let trimmed = raw.trim().trim_end_matches(';').trim();
    let after_drop = trimmed["drop".len()..].trim_start();
    let after_drop_lower = after_drop.to_ascii_lowercase();
    let (kind, rest) = if crate::plpgsql::starts_with_word(&after_drop_lower, "function") {
        ("function", after_drop["function".len()..].trim_start())
    } else {
        ("aggregate", after_drop["aggregate".len()..].trim_start())
    };
    let rest_lower = rest.to_ascii_lowercase();
    let (if_exists, name_and_sig) = if crate::plpgsql::starts_with_word(&rest_lower, "if") {
        let after_if = rest["if".len()..].trim_start();
        let after_if_lower = after_if.to_ascii_lowercase();
        if crate::plpgsql::starts_with_word(&after_if_lower, "exists") {
            (true, after_if["exists".len()..].trim_start())
        } else {
            (false, rest)
        }
    } else {
        (false, rest)
    };
    let (raw_name, spyd_sig) = if let Some(open_p) = name_and_sig.find('(') {
        let close_p = find_matching_paren(name_and_sig, open_p)
            .ok_or_else(|| SqlError::new("42601", "unterminated parameter list in DROP"))?;
        let inner = name_and_sig[open_p + 1..close_p].trim();
        let sig = if kind == "function" {
            let mut tys = Vec::new();
            if !inner.is_empty() {
                for entry in crate::plpgsql::split_top_level_commas(inner) {
                    let e = entry.trim();
                    let spyd_ty = if let Ok(ty) = crate::plpgsql::pg_type_name_to_spyd(e) {
                        ty
                    } else {
                        let tokens: Vec<&str> = e.split_whitespace().collect();
                        if tokens.len() >= 2 {
                            let start_idx = if tokens[0].eq_ignore_ascii_case("in") {
                                2
                            } else {
                                1
                            };
                            if start_idx < tokens.len() {
                                crate::plpgsql::pg_type_name_to_spyd(
                                    &tokens[start_idx..].join(" "),
                                )?
                            } else {
                                return Err(SqlError::unsupported(format!("type `{e}`")));
                            }
                        } else {
                            return Err(SqlError::unsupported(format!("type `{e}`")));
                        }
                    };
                    tys.push(spyd_ty);
                }
            }
            Some(format!("({})", tys.join(", ")))
        } else {
            None
        };
        (name_and_sig[..open_p].trim(), sig)
    } else {
        (name_and_sig.trim(), None)
    };
    let obj_name = format_qualified_spyd_name(raw_name);
    let mut ddl = format!(
        "drop {kind} {}{obj_name}",
        if if_exists { "if exists " } else { "" }
    );
    if let Some(sig) = spyd_sig {
        ddl.push_str(&sig);
    }
    Ok(Command::Spyd(ddl))
}

fn spyd_type(data_type: &DataType) -> Result<String, SqlError> {
    Ok(match data_type {
        DataType::Bool | DataType::Boolean => "bool".to_owned(),
        DataType::TinyInt(_) | DataType::TinyIntUnsigned(_) | DataType::UTinyInt => "i8".to_owned(),
        DataType::SmallInt(_)
        | DataType::SmallIntUnsigned(_)
        | DataType::Int2(_)
        | DataType::Int2Unsigned(_)
        | DataType::USmallInt => "i16".to_owned(),
        DataType::Int(_)
        | DataType::Integer(_)
        | DataType::Int4(_)
        | DataType::Int4Unsigned(_)
        | DataType::MediumInt(_) => "i32".to_owned(),
        DataType::BigInt(_)
        | DataType::BigIntUnsigned(_)
        | DataType::Int8(_)
        | DataType::UBigInt => "i64".to_owned(),
        DataType::UInt8 => "u8".to_owned(),
        DataType::UInt16 => "u16".to_owned(),
        DataType::UInt32 => "u32".to_owned(),
        DataType::UInt64 => "u64".to_owned(),
        DataType::Int16 => "i16".to_owned(),
        DataType::Int32 => "i32".to_owned(),
        DataType::Int64 => "i64".to_owned(),
        DataType::Real | DataType::Float(_) | DataType::Float4 => "f32".to_owned(),
        DataType::Double(_) | DataType::Float8 | DataType::DoublePrecision => "f64".to_owned(),
        DataType::Numeric(_) | DataType::Decimal(_) | DataType::Dec(_) => {
            "decimal(38, 9)".to_owned()
        }
        DataType::Text | DataType::String(_) | DataType::Clob(_) => "text".to_owned(),
        DataType::Varchar(_) | DataType::Char(_) | DataType::Character(_) => "string".to_owned(),
        DataType::Bytea | DataType::Binary(_) | DataType::Varbinary(_) => "bytes".to_owned(),
        DataType::Date => "date".to_owned(),
        DataType::Timestamp(_, _) | DataType::Datetime(_) => "timestamp".to_owned(),
        DataType::JSON | DataType::JSONB => "json".to_owned(),
        DataType::Uuid => "uuid".to_owned(),
        DataType::Bit(size) => match size {
            Some(length) => format!("bit({length})"),
            None => "bit(1)".to_owned(),
        },
        DataType::BitVarying(size) => match size {
            Some(length) => format!("varbit({length})"),
            None => "varbit".to_owned(),
        },
        DataType::Custom(name, _) => {
            let name = object_name(name).to_ascii_lowercase();
            match name.as_str() {
                "serial" | "bigserial" | "serial4" | "serial8" => "u64 auto_increment".to_owned(),
                "jsonb" => "json".to_owned(),
                "uuid" => "uuid".to_owned(),
                "inet" => "inet".to_owned(),
                "cidr" => "cidr".to_owned(),
                "macaddr" | "macaddr8" => "macaddr".to_owned(),
                "xml" => "xml".to_owned(),
                other => return Err(SqlError::unsupported(format!("type `{other}`"))),
            }
        }
        other => return Err(SqlError::unsupported(format!("type {other}"))),
    })
}

/// Normalize PostgreSQL row-locking clauses that `sqlparser` does not parse
/// directly (`FOR NO KEY UPDATE`, `FOR KEY SHARE`, and multi-table
/// `OF t1, t2 [, ...]`) into equivalent single-target `FOR UPDATE` / `FOR SHARE`
/// clauses while leaving string literals, quoted identifiers, dollar quotes,
/// and comments untouched.
fn normalize_pg_lock_clauses(sql: &str) -> String {
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len());
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        // Escape string E'...'
        if (b == b'e' || b == b'E')
            && bytes.get(i + 1) == Some(&b'\'')
            && (i == 0 || !is_ident_cont(bytes[i - 1]))
        {
            let start = i;
            i += 2;
            while i < bytes.len() {
                if bytes[i] == b'\\' {
                    i = (i + 2).min(bytes.len());
                    continue;
                }
                if bytes[i] == b'\'' {
                    i += 1;
                    if bytes.get(i) == Some(&b'\'') {
                        i += 1;
                        continue;
                    }
                    break;
                }
                i += 1;
            }
            out.push_str(&sql[start..i]);
            continue;
        }
        // Single-quoted string literal
        if b == b'\'' {
            let start = i;
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    i += 1;
                    if bytes.get(i) == Some(&b'\'') {
                        i += 1;
                        continue;
                    }
                    break;
                }
                i += 1;
            }
            out.push_str(&sql[start..i]);
            continue;
        }
        // Double-quoted identifier
        if b == b'"' {
            let start = i;
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'"' {
                    i += 1;
                    if bytes.get(i) == Some(&b'"') {
                        i += 1;
                        continue;
                    }
                    break;
                }
                i += 1;
            }
            out.push_str(&sql[start..i]);
            continue;
        }
        // Dollar-quoted string
        if b == b'$'
            && let Some((_, end)) = crate::plpgsql::scan_dollar_quote(sql, i)
        {
            out.push_str(&sql[i..end]);
            i = end;
            continue;
        }
        // Line comment
        if b == b'-' && bytes.get(i + 1) == Some(&b'-') {
            let start = i;
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            out.push_str(&sql[start..i]);
            continue;
        }
        // Block comment (nested)
        if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
            let start = i;
            i = skip_block_comment(bytes, i);
            out.push_str(&sql[start..i]);
            continue;
        }
        // Potential keyword
        if is_ident_start(b) {
            let prev_blocks = i > 0 && (is_ident_cont(bytes[i - 1]) || bytes[i - 1] == b'.');
            let start = i;
            i += 1;
            while i < bytes.len() && is_ident_cont(bytes[i]) {
                i += 1;
            }
            let word = &sql[start..i];
            if !prev_blocks
                && word.eq_ignore_ascii_case("for")
                && let Some((replacement, end)) = rewrite_pg_lock_clause(sql, start, i)
            {
                out.push_str(&replacement);
                i = end;
                continue;
            }
            out.push_str(word);
            continue;
        }
        let ch = sql[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn is_ident_start(b: u8) -> bool {
    b.is_ascii_alphabetic() || b == b'_'
}

fn is_ident_cont(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'$'
}

fn skip_block_comment(bytes: &[u8], mut i: usize) -> usize {
    let mut depth = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
            depth += 1;
            i += 2;
        } else if bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/') {
            depth -= 1;
            i += 2;
            if depth == 0 {
                break;
            }
        } else {
            i += 1;
        }
    }
    i
}

fn skip_ws_and_comments(bytes: &[u8], mut i: usize) -> usize {
    while i < bytes.len() {
        if bytes[i].is_ascii_whitespace() {
            i += 1;
        } else if bytes[i] == b'-' && bytes.get(i + 1) == Some(&b'-') {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
        } else if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
            i = skip_block_comment(bytes, i);
        } else {
            break;
        }
    }
    i
}

fn read_word(sql: &str, i: usize) -> Option<(&str, usize)> {
    let bytes = sql.as_bytes();
    if i >= bytes.len() || !is_ident_start(bytes[i]) {
        return None;
    }
    let mut end = i + 1;
    while end < bytes.len() && is_ident_cont(bytes[end]) {
        end += 1;
    }
    Some((&sql[i..end], end))
}

fn read_ident_part(sql: &str, i: usize) -> Option<(&str, usize)> {
    let bytes = sql.as_bytes();
    if i >= bytes.len() {
        return None;
    }
    if bytes[i] == b'"' {
        let mut end = i + 1;
        while end < bytes.len() {
            if bytes[end] == b'"' {
                end += 1;
                if bytes.get(end) == Some(&b'"') {
                    end += 1;
                    continue;
                }
                return Some((&sql[i..end], end));
            }
            end += 1;
        }
        return None;
    }
    read_word(sql, i)
}

fn read_lock_object_name(sql: &str, i: usize) -> Option<(String, usize)> {
    let bytes = sql.as_bytes();
    let (first, mut pos) = read_ident_part(sql, i)?;
    let mut name = first.to_owned();
    for _ in 0..2 {
        let dot = skip_ws_and_comments(bytes, pos);
        if bytes.get(dot) != Some(&b'.') {
            break;
        }
        let next_start = skip_ws_and_comments(bytes, dot + 1);
        let (part, next_end) = read_ident_part(sql, next_start)?;
        name.push('.');
        name.push_str(part);
        pos = next_end;
    }
    Some((name, pos))
}

fn rewrite_pg_lock_clause(
    sql: &str,
    for_start: usize,
    after_for: usize,
) -> Option<(String, usize)> {
    let bytes = sql.as_bytes();
    let p1 = skip_ws_and_comments(bytes, after_for);
    let (w1, e1) = read_word(sql, p1)?;
    let (mode, normalized_mode, mut pos) = if w1.eq_ignore_ascii_case("update") {
        ("UPDATE", false, e1)
    } else if w1.eq_ignore_ascii_case("share") {
        ("SHARE", false, e1)
    } else if w1.eq_ignore_ascii_case("no") {
        let p2 = skip_ws_and_comments(bytes, e1);
        let (w2, e2) = read_word(sql, p2)?;
        if !w2.eq_ignore_ascii_case("key") {
            return None;
        }
        let p3 = skip_ws_and_comments(bytes, e2);
        let (w3, e3) = read_word(sql, p3)?;
        if !w3.eq_ignore_ascii_case("update") {
            return None;
        }
        ("UPDATE", true, e3)
    } else if w1.eq_ignore_ascii_case("key") {
        let p2 = skip_ws_and_comments(bytes, e1);
        let (w2, e2) = read_word(sql, p2)?;
        if !w2.eq_ignore_ascii_case("share") {
            return None;
        }
        ("SHARE", true, e2)
    } else {
        return None;
    };

    let mut targets = Vec::new();
    let p_of = skip_ws_and_comments(bytes, pos);
    if let Some((w_of, after_of)) = read_word(sql, p_of)
        && w_of.eq_ignore_ascii_case("of")
    {
        let first_start = skip_ws_and_comments(bytes, after_of);
        let (first, mut cur) = read_lock_object_name(sql, first_start)?;
        targets.push(first);
        loop {
            let comma = skip_ws_and_comments(bytes, cur);
            if bytes.get(comma) != Some(&b',') {
                break;
            }
            let next_start = skip_ws_and_comments(bytes, comma + 1);
            let (next, next_end) = read_lock_object_name(sql, next_start)?;
            targets.push(next);
            cur = next_end;
        }
        pos = cur;
    }

    let mut nonblock: Option<&'static str> = None;
    let p_nb = skip_ws_and_comments(bytes, pos);
    if let Some((w_nb, after_nb)) = read_word(sql, p_nb) {
        if w_nb.eq_ignore_ascii_case("nowait") {
            nonblock = Some("NOWAIT");
            pos = after_nb;
        } else if w_nb.eq_ignore_ascii_case("skip") {
            let p_locked = skip_ws_and_comments(bytes, after_nb);
            if let Some((w_locked, after_locked)) = read_word(sql, p_locked)
                && w_locked.eq_ignore_ascii_case("locked")
            {
                nonblock = Some("SKIP LOCKED");
                pos = after_locked;
            }
        }
    }

    if !normalized_mode && targets.len() <= 1 {
        return Some((sql[for_start..pos].to_owned(), pos));
    }

    let mut rendered = String::new();
    if targets.is_empty() {
        rendered.push_str("FOR ");
        rendered.push_str(mode);
        if let Some(nb) = nonblock {
            rendered.push(' ');
            rendered.push_str(nb);
        }
    } else {
        for (idx, target) in targets.iter().enumerate() {
            if idx > 0 {
                rendered.push(' ');
            }
            rendered.push_str("FOR ");
            rendered.push_str(mode);
            rendered.push_str(" OF ");
            rendered.push_str(target);
            if let Some(nb) = nonblock {
                rendered.push(' ');
                rendered.push_str(nb);
            }
        }
    }
    Some((rendered, pos))
}

#[cfg(test)]
mod lock_clause_tests {
    use super::normalize_pg_lock_clauses;

    #[test]
    fn normalizes_pg_lock_strengths_and_multi_table_of_safely() {
        assert_eq!(
            normalize_pg_lock_clauses("SELECT * FROM t FOR NO KEY UPDATE SKIP LOCKED"),
            "SELECT * FROM t FOR UPDATE SKIP LOCKED"
        );
        assert_eq!(
            normalize_pg_lock_clauses("SELECT * FROM t FOR KEY SHARE NOWAIT"),
            "SELECT * FROM t FOR SHARE NOWAIT"
        );
        assert_eq!(
            normalize_pg_lock_clauses(
                "SELECT o.id FROM orders o JOIN customers c ON o.c = c.id FOR UPDATE OF o, c SKIP LOCKED"
            ),
            "SELECT o.id FROM orders o JOIN customers c ON o.c = c.id FOR UPDATE OF o SKIP LOCKED FOR UPDATE OF c SKIP LOCKED"
        );
        assert_eq!(
            normalize_pg_lock_clauses(
                "SELECT 'FOR NO KEY UPDATE OF a, b', \"FOR KEY SHARE\" FROM t /* FOR KEY SHARE */ FOR NO KEY UPDATE OF \"o\", public.c FOR KEY SHARE OF items NOWAIT"
            ),
            "SELECT 'FOR NO KEY UPDATE OF a, b', \"FOR KEY SHARE\" FROM t /* FOR KEY SHARE */ FOR UPDATE OF \"o\" FOR UPDATE OF public.c FOR SHARE OF items NOWAIT"
        );
        assert_eq!(
            normalize_pg_lock_clauses("SELECT substring(name FROM 1 FOR 3) FROM t"),
            "SELECT substring(name FROM 1 FOR 3) FROM t"
        );
    }
}
