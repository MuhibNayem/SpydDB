//! Sessions, privileges, and row policies.
//!
//! The catalog is the source of truth for both a role's grants and a
//! collection's policies. A session names roles; the engine resolves them on
//! every statement, so a role that is dropped or narrowed takes effect without
//! a restart. Privileges are deny-by-default and a matching deny always wins
//! over a grant.
//!
//! The embedded API keeps a backwards-compatible system session for callers
//! that open a database directly. A host that serves untrusted callers must
//! use [`Database::execute_as`](crate::Database::execute_as) so that every
//! statement carries a principal. Authorization errors are
//! `PermissionDenied`, never a silently empty result.

use std::collections::BTreeMap;

use sonic_core::error::QueryError;
use sonic_core::types::datum::Value;
use sonic_core::{SonicError, SonicResult};

use crate::analyzer::Bound;
use crate::catalog::Catalog;
use crate::expr::Expr;
use crate::plan::Plan;

/// The principal that a statement runs for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Session {
    user: String,
    user_id: Option<u64>,
    roles: Vec<String>,
    tenant: Option<u64>,
    attributes: BTreeMap<String, Value>,
    system: bool,
}

impl Session {
    /// A session for `user` with the named roles.
    pub fn new(
        user: impl Into<String>,
        roles: impl IntoIterator<Item = impl Into<String>>,
    ) -> Session {
        Session {
            user: user.into(),
            user_id: None,
            roles: roles.into_iter().map(Into::into).collect(),
            tenant: None,
            attributes: BTreeMap::new(),
            system: false,
        }
    }

    /// Attach an application-defined ABAC attribute.
    pub fn with_attribute(mut self, name: impl Into<String>, value: Value) -> Session {
        self.attributes.insert(name.into(), value);
        self
    }

    /// Read an application-defined ABAC attribute.
    pub fn attribute(&self, name: &str) -> Option<&Value> {
        self.attributes.get(name)
    }

    /// Attach the application's numeric identifier for this principal.
    pub fn with_user_id(mut self, user_id: u64) -> Session {
        self.user_id = Some(user_id);
        self
    }

    /// The unrestricted system session used by the direct `Database` API.
    ///
    /// A service that accepts commands from another party must not reuse it;
    /// it must construct a role-bearing session and call `execute_as`.
    pub fn system() -> Session {
        Session {
            user: "system".to_owned(),
            user_id: None,
            roles: Vec::new(),
            tenant: None,
            attributes: BTreeMap::new(),
            system: true,
        }
    }

    /// Attach a tenant identifier to the session.
    pub fn with_tenant(mut self, tenant: u64) -> Session {
        self.tenant = Some(tenant);
        self
    }

    pub fn user(&self) -> &str {
        &self.user
    }

    pub fn user_id(&self) -> Option<u64> {
        self.user_id
    }

    pub fn roles(&self) -> &[String] {
        &self.roles
    }

    pub fn tenant(&self) -> Option<u64> {
        self.tenant
    }

    pub fn is_system(&self) -> bool {
        self.system
    }
}

/// Check that `session` may run `bound` against `catalog`.
pub fn authorize(catalog: &Catalog, session: &Session, bound: &Bound) -> SonicResult<()> {
    if session.system {
        return Ok(());
    }
    if session.roles.is_empty() {
        return Err(denied(format!(
            "the session for `{}` has no roles",
            session.user
        )));
    }
    for role in &session.roles {
        if !catalog.security().roles.contains_key(role) {
            return Err(denied(format!(
                "the session for `{}` names the role `{role}`, which does not exist",
                session.user
            )));
        }
    }
    match bound {
        Bound::Query(plan) => authorize_plan(catalog, session, plan),
        Bound::Explain { statement, .. } => authorize(catalog, session, statement),
        Bound::Insert(insert) => {
            require(
                catalog,
                session,
                "insert",
                "collection",
                &insert.collection.name,
            )?;
            authorize_returning(catalog, session, insert.returning.as_ref())
        }
        Bound::Update(update) => {
            require(
                catalog,
                session,
                "update",
                "collection",
                &update.collection.name,
            )?;
            authorize_plan(catalog, session, &update.target)?;
            authorize_returning(catalog, session, update.returning.as_ref())
        }
        Bound::Delete(delete) => {
            require(
                catalog,
                session,
                "delete",
                "collection",
                &delete.collection.name,
            )?;
            authorize_plan(catalog, session, &delete.target)?;
            authorize_returning(catalog, session, delete.returning.as_ref())
        }
        Bound::CreateCollection(definition) => require(
            catalog,
            session,
            "create",
            "collection",
            &definition.name.value,
        ),
        Bound::DropCollection { name, .. } => {
            require(catalog, session, "drop", "collection", &name.value)
        }
        Bound::TruncateCollection { name } => {
            require(catalog, session, "truncate", "collection", &name.value)
        }
        Bound::CreateIndex { collection, .. } => {
            require(catalog, session, "create", "collection", &collection.value)
        }
        Bound::DropIndex { collection, .. } => {
            require(catalog, session, "drop", "collection", &collection.value)
        }
        Bound::AlterCollection(alter) => {
            require(catalog, session, "alter", "collection", &alter.name.value)
        }
        Bound::System(report) => require(
            catalog,
            session,
            "system",
            "system",
            &format!("{report:?}").to_ascii_lowercase(),
        ),
        Bound::CreateRole(_) | Bound::CreatePolicy(_) => {
            require(catalog, session, "manage", "database", "security")
        }
    }
}

fn authorize_plan(catalog: &Catalog, session: &Session, plan: &Plan) -> SonicResult<()> {
    let mut collections = Vec::new();
    plan_collections(plan, &mut collections);
    for collection in collections {
        require(catalog, session, "select", "collection", &collection)?;
    }
    Ok(())
}

fn authorize_returning(
    catalog: &Catalog,
    session: &Session,
    returning: Option<&crate::analyzer::Returning>,
) -> SonicResult<()> {
    let Some(returning) = returning else {
        return Ok(());
    };
    for expression in &returning.expressions {
        let mut collections = Vec::new();
        expression_collections(expression, &mut collections);
        for collection in collections {
            require(catalog, session, "select", "collection", &collection)?;
        }
    }
    Ok(())
}

fn require(
    catalog: &Catalog,
    session: &Session,
    privilege: &str,
    kind: &str,
    target: &str,
) -> SonicResult<()> {
    if allowed(catalog, session, privilege, kind, target) {
        Ok(())
    } else {
        Err(denied(format!(
            "`{}` needs the `{privilege}` privilege on {kind} `{target}`",
            session.user
        )))
    }
}

fn allowed(
    catalog: &Catalog,
    session: &Session,
    privilege: &str,
    kind: &str,
    target: &str,
) -> bool {
    let mut granted = false;
    for role_name in &session.roles {
        let Some(role) = catalog.security().roles.get(role_name) else {
            continue;
        };
        for rule in &role.rules {
            let privilege_matches = rule.privileges.iter().any(|candidate| {
                candidate == "all"
                    || candidate == privilege
                    || (candidate == "read" && privilege == "select")
                    || (candidate == "write" && matches!(privilege, "insert" | "update" | "delete"))
            });
            if !privilege_matches {
                continue;
            }
            let kind_matches = rule.object_kind == "all"
                || rule.object_kind == kind
                || (rule.object_kind == "database" && kind == "collection");
            if !kind_matches {
                continue;
            }
            let target_matches = rule
                .objects
                .iter()
                .any(|object| object == "*" || object == target);
            if !target_matches {
                continue;
            }
            if !rule.grant {
                return false;
            }
            granted = true;
        }
    }
    granted
}

fn denied(message: String) -> SonicError {
    QueryError::PermissionDenied(message).into()
}

fn plan_collections(plan: &Plan, out: &mut Vec<String>) {
    match plan {
        Plan::Scan(scan) => {
            out.push(scan.collection.name.clone());
            if let Some(filter) = &scan.filter {
                expression_collections(filter, out);
            }
            if let Some(filter) = &scan.security_filter {
                expression_collections(filter, out);
            }
        }
        Plan::Values { .. } => {}
        Plan::Filter { input, condition } => {
            plan_collections(input, out);
            expression_collections(condition, out);
        }
        Plan::Project {
            input, expressions, ..
        } => {
            plan_collections(input, out);
            for expression in expressions {
                expression_collections(expression, out);
            }
        }
        Plan::Sort { input, keys, limit } => {
            plan_collections(input, out);
            for key in keys {
                expression_collections(&key.expr, out);
            }
            if let Some(limit) = limit {
                expression_collections(limit, out);
            }
        }
        Plan::Limit { input, skip, take } => {
            plan_collections(input, out);
            for expression in [skip, take].into_iter().flatten() {
                expression_collections(expression, out);
            }
        }
        Plan::Distinct { input } | Plan::Count { input, .. } => plan_collections(input, out),
        Plan::Aggregate {
            input,
            group,
            aggregates,
            ..
        } => {
            plan_collections(input, out);
            for expression in group {
                expression_collections(expression, out);
            }
            for aggregate in aggregates {
                if let Some(argument) = &aggregate.argument {
                    expression_collections(argument, out);
                }
            }
        }
        Plan::Window {
            input, functions, ..
        } => {
            plan_collections(input, out);
            for function in functions {
                for expression in function.arguments.iter().chain(&function.partition) {
                    expression_collections(expression, out);
                }
                for key in &function.order {
                    expression_collections(&key.expr, out);
                }
                for edge in [&function.frame.start, &function.frame.end] {
                    match edge {
                        crate::plan::FrameEdge::Preceding(offset)
                        | crate::plan::FrameEdge::Following(offset) => {
                            expression_collections(offset, out)
                        }
                        _ => {}
                    }
                }
            }
        }
        Plan::Join {
            left,
            right,
            condition,
            equal,
            ..
        } => {
            plan_collections(left, out);
            plan_collections(right, out);
            if let Some(condition) = condition {
                expression_collections(condition, out);
            }
            for (left, right) in equal {
                expression_collections(left, out);
                expression_collections(right, out);
            }
        }
        Plan::SetOperation { left, right, .. } => {
            plan_collections(left, out);
            plan_collections(right, out);
        }
    }
}

fn expression_collections(expression: &Expr, out: &mut Vec<String>) {
    expression.visit(&mut |expression| match expression {
        Expr::InSubquery { set, .. } | Expr::Exists(set) | Expr::Scalar(set) => {
            plan_collections(set, out)
        }
        _ => {}
    });
}
