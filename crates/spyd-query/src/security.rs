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

use sha2::{Digest, Sha256};
use spyd_core::error::QueryError;
use spyd_core::types::datum::Value;
use spyd_core::{SpydError, SpydResult};

use crate::analyzer::{
    AnalyzedProcStmt, AnalyzedProcedureBlock, Bound, ProcedureTransaction,
    ProcedureTransactionStatement, TriggerBody,
};
use crate::catalog::{Catalog, ProcedureSchema, ProcedureSecurity};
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
    search_path: Vec<String>,
    database_name: String,
    transaction_isolation: String,
    default_transaction_isolation: String,
    system: bool,
}

/// The schema search path of a new session.
fn default_search_path() -> Vec<String> {
    vec!["$user".to_owned(), "public".to_owned()]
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
            search_path: default_search_path(),
            database_name: "spyddb".to_owned(),
            transaction_isolation: "serializable".to_owned(),
            default_transaction_isolation: "serializable".to_owned(),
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

    /// Every application-defined ABAC attribute of the session.
    pub fn attributes(&self) -> &BTreeMap<String, Value> {
        &self.attributes
    }

    /// Replace the schema search path of this session.
    pub fn with_search_path(
        mut self,
        path: impl IntoIterator<Item = impl Into<String>>,
    ) -> Session {
        self.search_path = path.into_iter().map(Into::into).collect();
        self
    }

    /// The schema search path, with `$user` left for the resolver to expand.
    pub fn search_path(&self) -> &[String] {
        &self.search_path
    }

    /// Set the database name that SQL metadata reports.
    pub fn with_database_name(mut self, name: impl Into<String>) -> Session {
        self.database_name = name.into();
        self
    }

    /// The database name that SQL metadata reports.
    pub fn database_name(&self) -> &str {
        &self.database_name
    }

    /// The isolation level reported for the current or next transaction.
    pub fn with_transaction_isolation(mut self, level: impl Into<String>) -> Session {
        self.transaction_isolation = level.into();
        self
    }

    /// The isolation level reported for the current or next transaction.
    pub fn transaction_isolation(&self) -> &str {
        &self.transaction_isolation
    }

    /// The default isolation level of the session.
    pub fn with_default_transaction_isolation(mut self, level: impl Into<String>) -> Session {
        let level = level.into();
        self.transaction_isolation = level.clone();
        self.default_transaction_isolation = level;
        self
    }

    /// The default isolation level of the session.
    pub fn default_transaction_isolation(&self) -> &str {
        &self.default_transaction_isolation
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
            search_path: default_search_path(),
            database_name: "spyddb".to_owned(),
            transaction_isolation: "serializable".to_owned(),
            default_transaction_isolation: "serializable".to_owned(),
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

    /// A stable digest of every session value that can change authorization.
    ///
    /// A prepared plan embeds row policies and masks compiled from the session,
    /// so a plan may only be reused by a session with the same principal,
    /// numeric identities, roles, tenant, and ABAC attributes. Role and policy
    /// changes are covered separately by the catalog generation.
    pub fn security_fingerprint(&self) -> String {
        let mut hasher = Sha256::new();
        hasher.update(self.user.as_bytes());
        hasher.update([0]);
        hasher.update([self.user_id.is_some() as u8]);
        hasher.update(self.user_id.unwrap_or(0).to_le_bytes());
        hasher.update([self.tenant.is_some() as u8]);
        hasher.update(self.tenant.unwrap_or(0).to_le_bytes());
        hasher.update([self.system as u8]);
        let mut roles = self.roles.clone();
        roles.sort();
        for role in roles {
            hasher.update(role.as_bytes());
            hasher.update([0]);
        }
        for (name, value) in &self.attributes {
            hasher.update(name.as_bytes());
            hasher.update([0]);
            hasher.update(serde_json::to_vec(value).unwrap_or_default());
            hasher.update([0]);
        }
        let digest = hasher.finalize();
        let mut out = String::with_capacity(digest.len() * 2);
        for byte in digest {
            use std::fmt::Write as _;
            let _ = write!(&mut out, "{byte:02x}");
        }
        out
    }
}

/// The session that a definer procedure runs under, with the caller's tenant.
pub(crate) fn definer_session(
    procedure: &ProcedureSchema,
    tenant: Option<u64>,
) -> SpydResult<Session> {
    let Some(definer) = &procedure.definer else {
        return Err(denied(format!(
            "the definer context of the procedure `{}` is missing",
            procedure.display()
        )));
    };
    let mut session = if definer.system {
        Session::system()
    } else {
        let mut session = Session::new(procedure.owner.clone(), definer.roles.clone());
        if let Some(user_id) = definer.user_id {
            session = session.with_user_id(user_id);
        }
        for (name, value) in &definer.attributes {
            session = session.with_attribute(name.clone(), value.clone());
        }
        session
    };
    if let Some(tenant) = tenant {
        session = session.with_tenant(tenant);
    }
    Ok(session)
}

fn session_roles_valid(catalog: &Catalog, session: &Session) -> bool {
    session.system
        || (!session.roles.is_empty()
            && session
                .roles
                .iter()
                .all(|role| catalog.security().roles.contains_key(role)))
}

fn validate_session_roles(catalog: &Catalog, session: &Session) -> SpydResult<()> {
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
    Ok(())
}

/// Whether `session` may select from `collection`.
///
/// The catalog endpoint uses this to show only the collections a principal
/// may read, so schema discovery cannot leak another tenant's namespace.
pub fn may_select(catalog: &Catalog, session: &Session, collection: &str) -> bool {
    session.is_system()
        || (session_roles_valid(catalog, session)
            && allowed(catalog, session, "select", "collection", collection))
}

/// Whether `session` may discover `collection` in catalog listings.
///
/// Matches either collection-wide `select` or any readable field on the
/// collection, checking both unqualified and schema-qualified names.
pub fn may_select_collection(
    catalog: &Catalog,
    session: &Session,
    collection: &crate::catalog::CollectionSchema,
) -> bool {
    if session.is_system() {
        return true;
    }
    if !session_roles_valid(catalog, session) {
        return false;
    }
    let qualified = collection.qualified_name();
    let targets = [collection.name.as_str(), qualified.as_str()];
    allowed_for(catalog, session, "select", "collection", &targets)
        || collection
            .live_fields()
            .any(|field| field_allowed_for(catalog, session, "select", &targets, &field.name))
}

/// Whether `session` has `select` permission on `field` of `collection`.
pub fn may_select_collection_field(
    catalog: &Catalog,
    session: &Session,
    collection: &crate::catalog::CollectionSchema,
    field: &str,
) -> bool {
    if session.is_system() {
        return true;
    }
    if !session_roles_valid(catalog, session) {
        return false;
    }
    let qualified = collection.qualified_name();
    let targets = [collection.name.as_str(), qualified.as_str()];
    field_allowed_for(catalog, session, "select", &targets, field)
}

/// Whether `session` may discover `view` in catalog listings.
pub fn may_select_view(
    catalog: &Catalog,
    session: &Session,
    view: &crate::catalog::ViewSchema,
) -> bool {
    if session.is_system() {
        return true;
    }
    if !session_roles_valid(catalog, session) {
        return false;
    }
    let display = view.display();
    let targets = [view.name.as_str(), display.as_str()];
    allowed_for(catalog, session, "select", "collection", &targets)
}

/// Check that `session` may `LISTEN` to `channel`.
pub fn authorize_listen(catalog: &Catalog, session: &Session, channel: &str) -> SpydResult<()> {
    if session.system {
        return Ok(());
    }
    validate_session_roles(catalog, session)?;
    require(catalog, session, "listen", "channel", channel)
}

/// Check that `session` may `NOTIFY` `channel`.
pub fn authorize_notify(catalog: &Catalog, session: &Session, channel: &str) -> SpydResult<()> {
    if session.system {
        return Ok(());
    }
    validate_session_roles(catalog, session)?;
    require(catalog, session, "notify", "channel", channel)
}

/// Check that `session` may perform administrative cluster/database control
/// actions (such as distributed two-phase commit coordination).
pub fn authorize_manage(catalog: &Catalog, session: &Session) -> SpydResult<()> {
    if session.system {
        return Ok(());
    }
    validate_session_roles(catalog, session)?;
    require(catalog, session, "manage", "database", "security")
}

/// Check that `session` may run `bound` against `catalog`.
pub fn authorize(catalog: &Catalog, session: &Session, bound: &Bound) -> SpydResult<()> {
    if session.system {
        return Ok(());
    }
    validate_session_roles(catalog, session)?;
    match bound {
        Bound::CreateMaterializedView { plan, .. }
        | Bound::RefreshMaterializedView { plan, .. } => {
            require(catalog, session, "manage", "database", "security")?;
            authorize_plan(catalog, session, plan)
        }
        Bound::DropMaterializedView { .. } => {
            require(catalog, session, "manage", "database", "security")
        }
        // A change stream carries the rows of a collection, including the ones
        // a session may not read. Declaring one and reading one are therefore
        // a management privilege, and acknowledging one is a write to the
        // catalog for the same reason.
        Bound::CreateChangeStream(_)
        | Bound::DropChangeStream { .. }
        | Bound::CreateDataStream(_)
        | Bound::DropDataStream { .. }
        | Bound::CreateTransform(_)
        | Bound::DropTransform { .. }
        | Bound::CreateArchive(_)
        | Bound::DropArchive { .. }
        | Bound::CreatePipeline(_)
        | Bound::DropPipeline { .. }
        | Bound::CreateStreamJob(_)
        | Bound::DropStreamJob { .. } => {
            require(catalog, session, "manage", "database", "security")
        }
        Bound::ReadChangeStream { .. }
        | Bound::AckChangeStream { .. }
        | Bound::RunTransform { .. }
        | Bound::RunPipeline { .. }
        | Bound::RunStreamJob { .. } => {
            require(catalog, session, "system", "system", "change_stream")
        }
        Bound::CreateProcedure {
            plan,
            for_source,
            transaction,
            block,
            ..
        } => {
            require(catalog, session, "manage", "database", "security")?;
            authorize_plan(catalog, session, plan)?;
            if let Some(source) = for_source {
                authorize_plan(catalog, session, source)?;
            }
            if let Some(transaction) = transaction {
                authorize_procedure_transaction(catalog, session, transaction)?;
            }
            if let Some(block) = block {
                authorize_procedure_block(catalog, session, block)?;
            }
            Ok(())
        }
        Bound::CallProcedure {
            procedure,
            plan,
            for_loop,
            transaction,
            block,
            ..
        } => {
            if procedure.security == ProcedureSecurity::Definer {
                let definer = definer_session(procedure, session.tenant())?;
                authorize(catalog, &definer, &Bound::Query(plan.clone()))?;
                if let Some(for_loop) = for_loop {
                    authorize(catalog, &definer, &Bound::Query(for_loop.source.clone()))?;
                }
                if let Some(transaction) = transaction {
                    authorize_procedure_transaction(catalog, &definer, transaction)?;
                }
                if let Some(block) = block {
                    authorize_procedure_block(catalog, &definer, block)?;
                }
                Ok(())
            } else {
                authorize_plan(catalog, session, plan)?;
                if let Some(for_loop) = for_loop {
                    authorize_plan(catalog, session, &for_loop.source)?;
                }
                if let Some(transaction) = transaction {
                    authorize_procedure_transaction(catalog, session, transaction)?;
                }
                if let Some(block) = block {
                    authorize_procedure_block(catalog, session, block)?;
                }
                Ok(())
            }
        }
        Bound::DropProcedure { .. } => require(catalog, session, "manage", "database", "security"),
        Bound::CreateTrigger { body, .. } => {
            require(catalog, session, "manage", "database", "security")?;
            authorize_trigger_body(catalog, session, body)
        }
        Bound::DropTrigger { .. } => require(catalog, session, "manage", "database", "security"),
        Bound::Query(plan) => authorize_plan(catalog, session, plan),
        Bound::Explain { statement, .. } => authorize(catalog, session, statement),
        Bound::Insert(insert) => {
            authorize_insert(catalog, session, insert)?;
            authorize_returning(
                catalog,
                session,
                &insert.collection,
                insert.returning.as_ref(),
            )
        }
        Bound::Update(update) => {
            authorize_update(catalog, session, &update.collection, &update.assignments)?;
            authorize_update_target(catalog, session, &update.target)?;
            authorize_returning(
                catalog,
                session,
                &update.collection,
                update.returning.as_ref(),
            )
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
            authorize_returning(
                catalog,
                session,
                &delete.collection,
                delete.returning.as_ref(),
            )
        }
        Bound::Merge(merge) => {
            if let Some(values) = &merge.insert {
                authorize_insert_values(
                    catalog,
                    session,
                    &merge.collection,
                    std::iter::once(values.as_slice()),
                )?;
            }
            if !merge.assignments.is_empty() {
                authorize_update(catalog, session, &merge.collection, &merge.assignments)?;
            }
            authorize_plan(catalog, session, &merge.target)?;
            authorize_plan(catalog, session, &merge.source)?;
            authorize_returning(
                catalog,
                session,
                &merge.collection,
                merge.returning.as_ref(),
            )
        }
        Bound::CreateCollection(definition) => require(
            catalog,
            session,
            "create",
            "collection",
            &definition.name.value,
        ),
        // An external table reads bytes from outside the database, so creating
        // one is the same privilege as creating a collection: it names a location
        // the server will fetch on behalf of whoever queries it.
        Bound::CreateExternalTable(definition) => require(
            catalog,
            session,
            "create",
            "collection",
            &definition.name.value,
        ),
        Bound::DropExternalTable { name, .. } => {
            require(catalog, session, "drop", "collection", &name.value)
        }
        Bound::DropCollection { name, .. } => {
            require(catalog, session, "drop", "collection", &name.value)
        }
        Bound::TruncateCollection { name } => {
            require(catalog, session, "truncate", "collection", &name.value)
        }
        Bound::Maintain => require(catalog, session, "manage", "database", "security"),
        Bound::CreateIndex { collection, .. } => {
            require(catalog, session, "create", "collection", &collection.value)
        }
        Bound::DropIndex { collection, .. } => {
            require(catalog, session, "drop", "collection", &collection.value)
        }
        Bound::ReindexIndex { collection, .. } | Bound::ReindexCollection { name: collection } => {
            require(catalog, session, "alter", "collection", &collection.value)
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
        Bound::CreateSchema { .. }
        | Bound::DropSchema { .. }
        | Bound::CreateType { .. }
        | Bound::DropType { .. }
        | Bound::CreateView { .. }
        | Bound::DropView { .. }
        | Bound::CreateFunction { .. }
        | Bound::DropFunction { .. }
        | Bound::CreateAggregate { .. }
        | Bound::DropAggregate { .. }
        | Bound::CreateSequence { .. }
        | Bound::DropSequence { .. }
        | Bound::NextVal { .. } => require(catalog, session, "manage", "database", "security"),
        Bound::GlobalSearch(search) => authorize_global_targets(
            catalog,
            session,
            &search.explicit_targets,
            search.collections.iter().map(|c| c.collection.as_ref()),
        ),
        Bound::Suggest(suggest) => authorize_global_targets(
            catalog,
            session,
            &suggest.explicit_targets,
            suggest.collections.iter().map(|c| c.collection.as_ref()),
        ),
        Bound::GraphMatch(m) => authorize_graph_match(catalog, session, m),
        Bound::CreateRole(_)
        | Bound::DropRole { .. }
        | Bound::DropPolicy { .. }
        | Bound::CreatePolicy(_)
        | Bound::CreateRulePolicy(_) => require(catalog, session, "manage", "database", "security"),
    }
}

/// Authorize property-graph `MATCH` node and edge accesses (collection + field-level `select`).
fn authorize_graph_match(
    catalog: &Catalog,
    session: &Session,
    m: &crate::graph_match::BoundGraphMatch,
) -> SpydResult<()> {
    if session.is_system() {
        return Ok(());
    }
    let mut node_fields: Vec<Vec<String>> = vec![Vec::new(); m.nodes.len()];
    let mut edge_fields: Vec<Vec<String>> = vec![Vec::new(); m.edges.len()];

    fn push_unique(list: &mut Vec<String>, name: &str) {
        if !list.iter().any(|existing| existing == name) {
            list.push(name.to_owned());
        }
    }

    fn collect_expr_fields(
        expr: &crate::graph_match::BoundExpr,
        m: &crate::graph_match::BoundGraphMatch,
        node_fields: &mut [Vec<String>],
        edge_fields: &mut [Vec<String>],
    ) {
        use crate::graph_match::BoundExpr;
        match expr {
            BoundExpr::NodeProp {
                node_idx,
                field_pos,
                ..
            } => {
                if let (Some(node), Some(target)) =
                    (m.nodes.get(*node_idx), node_fields.get_mut(*node_idx))
                    && let Some(col) = node.scan.columns.get(*field_pos)
                {
                    push_unique(target, &col.name);
                }
            }
            BoundExpr::NodeSelf {
                node_idx,
                pk_positions,
            } => {
                if let (Some(node), Some(target)) =
                    (m.nodes.get(*node_idx), node_fields.get_mut(*node_idx))
                {
                    for &pos in pk_positions {
                        if let Some(col) = node.scan.columns.get(pos) {
                            push_unique(target, &col.name);
                        }
                    }
                }
            }
            BoundExpr::EdgeProp {
                edge_idx,
                field_pos,
            } => {
                if let (Some(edge), Some(target)) =
                    (m.edges.get(*edge_idx), edge_fields.get_mut(*edge_idx))
                    && let Some(col) = edge.scan.columns.get(*field_pos)
                {
                    push_unique(target, &col.name);
                }
            }
            BoundExpr::PathNodes { path_idx } => {
                if let Some(path) = m.paths.get(*path_idx) {
                    for &node_idx in &path.node_indices {
                        if let (Some(node), Some(target)) =
                            (m.nodes.get(node_idx), node_fields.get_mut(node_idx))
                        {
                            for &pos in &node.pk_positions {
                                if let Some(col) = node.scan.columns.get(pos) {
                                    push_unique(target, &col.name);
                                }
                            }
                        }
                    }
                }
            }
            BoundExpr::Unary { expr, .. } | BoundExpr::IsNull { expr, .. } => {
                collect_expr_fields(expr, m, node_fields, edge_fields);
            }
            BoundExpr::Binary { left, right, .. } => {
                collect_expr_fields(left, m, node_fields, edge_fields);
                collect_expr_fields(right, m, node_fields, edge_fields);
            }
            BoundExpr::InList { expr, list, .. } => {
                collect_expr_fields(expr, m, node_fields, edge_fields);
                for item in list {
                    collect_expr_fields(item, m, node_fields, edge_fields);
                }
            }
            BoundExpr::ScalarCall { args, .. } => {
                for arg in args {
                    collect_expr_fields(arg, m, node_fields, edge_fields);
                }
            }
            BoundExpr::Agg { arg: Some(arg), .. } => {
                collect_expr_fields(arg, m, node_fields, edge_fields);
            }
            BoundExpr::Literal(_)
            | BoundExpr::Param { .. }
            | BoundExpr::EdgeHops { .. }
            | BoundExpr::PathLength { .. }
            | BoundExpr::Agg { arg: None, .. } => {}
        }
    }

    for node in &m.nodes {
        for expr in &node.local_preds {
            collect_expr_fields(expr, m, &mut node_fields, &mut edge_fields);
        }
    }
    for edge in &m.edges {
        for expr in &edge.local_preds {
            collect_expr_fields(expr, m, &mut node_fields, &mut edge_fields);
        }
    }
    for expr in &m.where_predicates {
        collect_expr_fields(expr, m, &mut node_fields, &mut edge_fields);
    }
    for item in &m.return_items {
        collect_expr_fields(&item.expr, m, &mut node_fields, &mut edge_fields);
    }
    for (expr, _) in &m.order_by {
        collect_expr_fields(expr, m, &mut node_fields, &mut edge_fields);
    }
    if let Some(skip) = &m.skip {
        collect_expr_fields(skip, m, &mut node_fields, &mut edge_fields);
    }
    if let Some(limit) = &m.limit {
        collect_expr_fields(limit, m, &mut node_fields, &mut edge_fields);
    }

    for (node, mut needed) in m.nodes.iter().zip(node_fields) {
        for &pos in &node.pk_positions {
            if let Some(col) = node.scan.columns.get(pos) {
                push_unique(&mut needed, &col.name);
            }
        }
        let scan_fields = ScanFields {
            collection: node.collection.name.clone(),
            needed,
            columns: node.scan.columns.iter().map(|c| c.name.clone()).collect(),
            filtered: Vec::new(),
        };
        require_scan_select(catalog, session, &scan_fields)?;
    }

    for (edge, mut needed) in m.edges.iter().zip(edge_fields) {
        for pos in [edge.from_pos, edge.to_pos] {
            if let Some(col) = edge.scan.columns.get(pos) {
                push_unique(&mut needed, &col.name);
            }
        }
        if edge.needs_full_row
            && let Some(weight_pos) = edge.weight_pos
            && let Some(col) = edge.scan.columns.get(weight_pos)
        {
            push_unique(&mut needed, &col.name);
        }
        let scan_fields = ScanFields {
            collection: edge.collection.name.clone(),
            needed,
            columns: edge.scan.columns.iter().map(|c| c.name.clone()).collect(),
            filtered: Vec::new(),
        };
        require_scan_select(catalog, session, &scan_fields)?;
    }

    Ok(())
}

/// Authorize `search` / `suggest` requests against explicit and global targets.
fn authorize_global_targets<'a>(
    catalog: &Catalog,
    session: &Session,
    explicit_targets: &[String],
    collections: impl Iterator<Item = &'a crate::catalog::CollectionSchema>,
) -> SpydResult<()> {
    if session.is_system() {
        return Ok(());
    }
    let list: Vec<&crate::catalog::CollectionSchema> = collections.collect();
    for target in explicit_targets {
        let coll = list
            .iter()
            .find(|c| c.qualified_name() == *target || c.name == *target);
        let permitted = match coll {
            Some(c) => c
                .fields
                .iter()
                .any(|f| field_allowed(catalog, session, "select", &c.name, &f.name)),
            None => allowed(catalog, session, "select", "collection", target),
        };
        if !permitted {
            return Err(denied(format!(
                "`{}` needs the `select` privilege on collection `{target}`",
                session.user
            )));
        }
    }
    if explicit_targets.is_empty() && !list.is_empty() {
        let any_readable = list.iter().any(|c| {
            c.fields
                .iter()
                .any(|f| field_allowed(catalog, session, "select", &c.name, &f.name))
        });
        if !any_readable {
            return Err(denied(format!(
                "`{}` needs the `select` privilege on at least one collection",
                session.user
            )));
        }
    }
    Ok(())
}

/// Whether `session` has `select` permission on `field` of `collection`.
pub fn may_select_field(
    catalog: &Catalog,
    session: &Session,
    collection: &str,
    field: &str,
) -> bool {
    session.is_system()
        || (session_roles_valid(catalog, session)
            && field_allowed(catalog, session, "select", collection, field))
}

/// Authorize the body of a trigger under `session`.
pub(crate) fn authorize_trigger_body(
    catalog: &Catalog,
    session: &Session,
    body: &TriggerBody,
) -> SpydResult<()> {
    match body {
        TriggerBody::Write(bound) => authorize(catalog, session, bound),
        TriggerBody::Set { .. } => Ok(()),
    }
}

/// Authorize every statement of a procedure transaction block.
fn authorize_procedure_transaction(
    catalog: &Catalog,
    session: &Session,
    transaction: &ProcedureTransaction,
) -> SpydResult<()> {
    for statement in &transaction.statements {
        match statement {
            ProcedureTransactionStatement::Query(plan) => {
                authorize_plan(catalog, session, plan)?;
            }
            ProcedureTransactionStatement::Write(bound) => {
                authorize(catalog, session, bound)?;
            }
        }
    }
    Ok(())
}

fn authorize_procedure_block(
    catalog: &Catalog,
    session: &Session,
    block: &AnalyzedProcedureBlock,
) -> SpydResult<()> {
    authorize_procedure_stmts(catalog, session, &block.statements)
}

fn authorize_procedure_stmts(
    catalog: &Catalog,
    session: &Session,
    stmts: &[AnalyzedProcStmt],
) -> SpydResult<()> {
    for stmt in stmts {
        match stmt {
            AnalyzedProcStmt::Query { bound, .. } => authorize(catalog, session, bound)?,
            AnalyzedProcStmt::SelectInto { plan, .. }
            | AnalyzedProcStmt::ReturnQuery { plan, .. }
            | AnalyzedProcStmt::DeclareCursor { query: plan, .. } => {
                authorize_plan(catalog, session, plan)?
            }
            AnalyzedProcStmt::ForQuery { source, body, .. } => {
                authorize_plan(catalog, session, source)?;
                authorize_procedure_stmts(catalog, session, body)?;
            }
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
                    authorize_procedure_stmts(catalog, session, body)?;
                }
                if let Some(body) = otherwise {
                    authorize_procedure_stmts(catalog, session, body)?;
                }
            }
            AnalyzedProcStmt::While { body, .. }
            | AnalyzedProcStmt::Repeat { body, .. }
            | AnalyzedProcStmt::ForCursor { body, .. } => {
                authorize_procedure_stmts(catalog, session, body)?;
            }
            AnalyzedProcStmt::TryCatch {
                try_body,
                catch_body,
                ..
            } => {
                authorize_procedure_stmts(catalog, session, try_body)?;
                authorize_procedure_stmts(catalog, session, catch_body)?;
            }
            AnalyzedProcStmt::Transaction { statements } => {
                authorize_procedure_stmts(catalog, session, statements)?;
            }
            AnalyzedProcStmt::Let { .. }
            | AnalyzedProcStmt::Set { .. }
            | AnalyzedProcStmt::Return { .. }
            | AnalyzedProcStmt::ReturnNext { .. }
            | AnalyzedProcStmt::FetchCursor { .. }
            | AnalyzedProcStmt::CloseCursor { .. }
            | AnalyzedProcStmt::Savepoint(_)
            | AnalyzedProcStmt::RollbackToSavepoint(_)
            | AnalyzedProcStmt::ReleaseSavepoint(_)
            | AnalyzedProcStmt::Call { .. }
            | AnalyzedProcStmt::Raise { .. }
            | AnalyzedProcStmt::Break
            | AnalyzedProcStmt::Continue => {}
        }
    }
    Ok(())
}

fn authorize_plan(catalog: &Catalog, session: &Session, plan: &Plan) -> SpydResult<()> {
    let optimized = plan.clone().optimize();
    let mut scans = Vec::new();
    plan_scans(&optimized, &mut scans);
    for scan in scans {
        require_scan_select(catalog, session, &scan)?;
    }
    Ok(())
}

/// Require `select` on every field that a scan decodes.
///
/// A collection-wide grant covers every field. A field grant covers only the
/// fields it names, and a `count(*)` scan that decodes no field still needs a
/// grant on at least one field of the collection.
fn require_scan_select(catalog: &Catalog, session: &Session, scan: &ScanFields) -> SpydResult<()> {
    let collection = &scan.collection;
    if scan.needed.is_empty() {
        if scan
            .columns
            .iter()
            .any(|column| field_allowed(catalog, session, "select", collection, column))
        {
            return Ok(());
        }
        return Err(denied(format!(
            "`{}` needs the `select` privilege on collection `{collection}`",
            session.user
        )));
    }
    for field in &scan.needed {
        if !field_allowed(catalog, session, "select", collection, field) {
            return Err(denied(format!(
                "`{}` needs the `select` privilege on field `{collection}.{field}`",
                session.user
            )));
        }
    }
    Ok(())
}

fn authorize_insert(
    catalog: &Catalog,
    session: &Session,
    insert: &crate::analyzer::Insert,
) -> SpydResult<()> {
    let fields: Vec<_> = insert.collection.live_fields().collect();
    let mut checked = false;
    let mut update_checked = false;
    for row in &insert.rows {
        match row {
            crate::analyzer::RowSource::Fields(values) => {
                for (position, value) in values.iter().enumerate() {
                    if value.is_none() {
                        continue;
                    }
                    let Some(field) = fields.get(position) else {
                        continue;
                    };
                    checked = true;
                    require_field(
                        catalog,
                        session,
                        "insert",
                        &insert.collection.name,
                        &field.name,
                    )?;
                    if insert.upsert.is_some() {
                        update_checked = true;
                        require_field(
                            catalog,
                            session,
                            "update",
                            &insert.collection.name,
                            &field.name,
                        )?;
                    }
                }
            }
            crate::analyzer::RowSource::Parameter(_) => {
                for field in &fields {
                    checked = true;
                    require_field(
                        catalog,
                        session,
                        "insert",
                        &insert.collection.name,
                        &field.name,
                    )?;
                    if insert.upsert.is_some() {
                        update_checked = true;
                        require_field(
                            catalog,
                            session,
                            "update",
                            &insert.collection.name,
                            &field.name,
                        )?;
                    }
                }
            }
        }
    }
    if checked {
        if insert.upsert.is_some() && !update_checked {
            require_any_field(catalog, session, "update", &insert.collection)?;
        }
        Ok(())
    } else {
        require_any_field(catalog, session, "insert", &insert.collection)
    }
}

fn authorize_insert_values<'a>(
    catalog: &Catalog,
    session: &Session,
    collection: &crate::catalog::CollectionSchema,
    rows: impl IntoIterator<Item = &'a [Option<Expr>]>,
) -> SpydResult<()> {
    let fields: Vec<_> = collection.live_fields().collect();
    let mut checked = false;
    for values in rows {
        for (position, value) in values.iter().enumerate() {
            if value.is_none() {
                continue;
            }
            let Some(field) = fields.get(position) else {
                continue;
            };
            checked = true;
            require_field(catalog, session, "insert", &collection.name, &field.name)?;
        }
    }
    if checked {
        Ok(())
    } else {
        require_any_field(catalog, session, "insert", collection)
    }
}

fn authorize_update(
    catalog: &Catalog,
    session: &Session,
    collection: &crate::catalog::CollectionSchema,
    assignments: &[(usize, Expr)],
) -> SpydResult<()> {
    let fields: Vec<_> = collection.live_fields().collect();
    let mut checked = false;
    for (position, expression) in assignments {
        let Some(field) = fields.get(*position) else {
            continue;
        };
        checked = true;
        require_field(catalog, session, "update", &collection.name, &field.name)?;
        let mut read_positions = Vec::new();
        expression.visit(&mut |expression| {
            if let Expr::Column { position, .. } = expression {
                read_positions.push(*position);
            }
        });
        for read_position in read_positions {
            let Some(field) = fields.get(read_position) else {
                continue;
            };
            require_field(catalog, session, "select", &collection.name, &field.name)?;
        }
    }
    if checked {
        Ok(())
    } else {
        require_any_field(catalog, session, "update", collection)
    }
}

/// Check the fields that an update's target predicate reads.
///
/// The target of an update carries every field of the row for the writer, so
/// its `needed` flags cannot distinguish a predicate field from an output
/// field. Only the filter's fields need `select`; the fields being assigned
/// are checked against `update` instead.
fn authorize_update_target(catalog: &Catalog, session: &Session, target: &Plan) -> SpydResult<()> {
    let optimized = target.clone().optimize();
    let mut scans = Vec::new();
    plan_scans(&optimized, &mut scans);
    for scan in scans {
        for field in &scan.filtered {
            require_field(catalog, session, "select", &scan.collection, field)?;
        }
    }
    Ok(())
}

fn require_field(
    catalog: &Catalog,
    session: &Session,
    privilege: &str,
    collection: &str,
    field: &str,
) -> SpydResult<()> {
    if field_allowed(catalog, session, privilege, collection, field) {
        Ok(())
    } else {
        Err(denied(format!(
            "`{}` needs the `{privilege}` privilege on field `{collection}.{field}`",
            session.user
        )))
    }
}

pub(crate) fn require_any_field(
    catalog: &Catalog,
    session: &Session,
    privilege: &str,
    collection: &crate::catalog::CollectionSchema,
) -> SpydResult<()> {
    if collection
        .live_fields()
        .any(|field| field_allowed(catalog, session, privilege, &collection.name, &field.name))
    {
        Ok(())
    } else {
        Err(denied(format!(
            "`{}` needs the `{privilege}` privilege on collection `{}`",
            session.user, collection.name
        )))
    }
}

fn authorize_returning(
    catalog: &Catalog,
    session: &Session,
    collection: &crate::catalog::CollectionSchema,
    returning: Option<&crate::analyzer::Returning>,
) -> SpydResult<()> {
    let Some(returning) = returning else {
        return Ok(());
    };
    for expression in &returning.expressions {
        let mut collections = Vec::new();
        expression_collections(expression, &mut collections);
        for collection in collections {
            require(catalog, session, "select", "collection", &collection)?;
        }
        let mut positions = Vec::new();
        expression.visit(&mut |expression| {
            if let Expr::Column { position, .. } = expression {
                positions.push(*position);
            }
        });
        for position in positions {
            let Some(field) = collection.live_fields().nth(position) else {
                continue;
            };
            if !field_allowed(catalog, session, "select", &collection.name, &field.name) {
                return Err(denied(format!(
                    "`{}` needs the `select` privilege on field `{}.{}`",
                    session.user, collection.name, field.name
                )));
            }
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
) -> SpydResult<()> {
    if allowed(catalog, session, privilege, kind, target) {
        Ok(())
    } else {
        Err(denied(format!(
            "`{}` needs the `{privilege}` privilege on {kind} `{target}`",
            session.user
        )))
    }
}

pub(crate) fn allowed(
    catalog: &Catalog,
    session: &Session,
    privilege: &str,
    kind: &str,
    target: &str,
) -> bool {
    allowed_for(catalog, session, privilege, kind, &[target])
}

pub(crate) fn allowed_for(
    catalog: &Catalog,
    session: &Session,
    privilege: &str,
    kind: &str,
    targets: &[&str],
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
                    || (candidate == "read" && matches!(privilege, "select" | "listen"))
                    || (candidate == "write"
                        && matches!(privilege, "insert" | "update" | "delete" | "notify"))
            });
            if !privilege_matches {
                continue;
            }
            if rule
                .fields
                .get(privilege)
                .is_some_and(|fields| !fields.is_empty())
            {
                continue;
            }
            let kind_matches = rule.object_kind == "all"
                || rule.object_kind == kind
                || (rule.object_kind == "database" && matches!(kind, "collection" | "channel"));
            if !kind_matches {
                continue;
            }
            let target_matches = rule
                .objects
                .iter()
                .any(|object| object == "*" || targets.contains(&object.as_str()));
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

/// Whether `session` may read one field of `collection`.
///
/// A collection-wide `select` grant covers every field. A `select(field,
/// ...)` grant covers only the fields it names; a matching deny still wins,
/// whether it denies the field or the whole collection.
pub(crate) fn field_allowed(
    catalog: &Catalog,
    session: &Session,
    privilege: &str,
    collection: &str,
    field: &str,
) -> bool {
    field_allowed_for(catalog, session, privilege, &[collection], field)
}

pub(crate) fn field_allowed_for(
    catalog: &Catalog,
    session: &Session,
    privilege: &str,
    targets: &[&str],
    field: &str,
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
                    || (privilege == "select" && candidate == "read")
                    || (matches!(privilege, "insert" | "update" | "delete") && candidate == "write")
            });
            if !privilege_matches {
                continue;
            }
            let kind_matches = rule.object_kind == "all"
                || rule.object_kind == "collection"
                || rule.object_kind == "database";
            if !kind_matches {
                continue;
            }
            let target_matches = rule
                .objects
                .iter()
                .any(|object| object == "*" || targets.contains(&object.as_str()));
            if !target_matches {
                continue;
            }
            let field_matches = rule
                .fields
                .get(privilege)
                .is_none_or(|fields| fields.iter().any(|candidate| candidate == field));
            if !field_matches {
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

fn denied(message: String) -> SpydError {
    QueryError::PermissionDenied(message).into()
}

struct ScanFields {
    collection: String,
    needed: Vec<String>,
    columns: Vec<String>,
    filtered: Vec<String>,
}

fn plan_scans(plan: &Plan, out: &mut Vec<ScanFields>) {
    match plan {
        Plan::External { .. } => {}
        Plan::TableFunction { arguments, .. } => {
            for argument in arguments {
                expression_scans(argument, out);
            }
        }
        Plan::Scan(scan) => {
            let mut filtered = Vec::new();
            if let Some(filter) = &scan.filter {
                let mut positions = Vec::new();
                filter.visit(&mut |expression| {
                    if let Expr::Column { position, .. } = expression {
                        positions.push(*position);
                    }
                });
                filtered = positions
                    .into_iter()
                    .filter_map(|position| {
                        scan.columns.get(position).map(|column| column.name.clone())
                    })
                    .collect();
            }
            out.push(ScanFields {
                collection: scan.collection.name.clone(),
                needed: scan
                    .needed
                    .iter()
                    .enumerate()
                    .filter(|(_, needed)| **needed)
                    .filter_map(|(position, _)| {
                        scan.columns.get(position).map(|column| column.name.clone())
                    })
                    .collect(),
                columns: scan
                    .columns
                    .iter()
                    .map(|column| column.name.clone())
                    .collect(),
                filtered,
            });
            if let Some(filter) = &scan.filter {
                expression_scans(filter, out);
            }
            if let Some(filter) = &scan.security_filter {
                expression_scans(filter, out);
            }
        }
        Plan::Values { .. } => {}
        Plan::LockRows { input, .. } => plan_scans(input, out),
        Plan::Filter { input, condition } => {
            plan_scans(input, out);
            expression_scans(condition, out);
        }
        Plan::Unnest {
            input, expression, ..
        } => {
            plan_scans(input, out);
            expression_scans(expression, out);
        }
        Plan::Walk {
            input,
            edges,
            start,
            hops,
            ..
        } => {
            plan_scans(input, out);
            plan_scans(edges, out);
            if let Some(start) = start {
                expression_scans(start, out);
            }
            expression_scans(hops, out);
        }
        Plan::GraphAlgo {
            input, edges, algo, ..
        } => {
            plan_scans(input, out);
            plan_scans(edges, out);
            algo.visit_exprs(&mut |expr| expression_scans(expr, out));
        }
        Plan::Project {
            input, expressions, ..
        } => {
            plan_scans(input, out);
            for expression in expressions {
                expression_scans(expression, out);
            }
        }
        Plan::Sort { input, keys, limit } => {
            plan_scans(input, out);
            for key in keys {
                expression_scans(&key.expr, out);
            }
            if let Some(limit) = limit {
                expression_scans(limit, out);
            }
        }
        Plan::Limit { input, skip, take } => {
            plan_scans(input, out);
            for expression in [skip, take].into_iter().flatten() {
                expression_scans(expression, out);
            }
        }
        Plan::Distinct { input } | Plan::Count { input, .. } => plan_scans(input, out),
        Plan::Aggregate {
            input,
            group,
            aggregates,
            ..
        } => {
            plan_scans(input, out);
            for expression in group {
                expression_scans(expression, out);
            }
            for aggregate in aggregates {
                if let Some(argument) = &aggregate.argument {
                    expression_scans(argument, out);
                }
            }
        }
        Plan::Window {
            input, functions, ..
        } => {
            plan_scans(input, out);
            for function in functions {
                for expression in function.arguments.iter().chain(&function.partition) {
                    expression_scans(expression, out);
                }
                for key in &function.order {
                    expression_scans(&key.expr, out);
                }
                for edge in [&function.frame.start, &function.frame.end] {
                    match edge {
                        crate::plan::FrameEdge::Preceding(offset)
                        | crate::plan::FrameEdge::Following(offset) => {
                            expression_scans(offset, out)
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
            plan_scans(left, out);
            plan_scans(right, out);
            if let Some(condition) = condition {
                expression_scans(condition, out);
            }
            for (left, right, _) in equal {
                expression_scans(left, out);
                expression_scans(right, out);
            }
        }
        Plan::SetOperation { left, right, .. } => {
            plan_scans(left, out);
            plan_scans(right, out);
        }
        Plan::WorkingTable { .. } => {}
        Plan::Recursive { base, step, .. } => {
            plan_scans(base, out);
            plan_scans(step, out);
        }
    }
}

fn expression_scans(expression: &Expr, out: &mut Vec<ScanFields>) {
    expression.visit(&mut |expression| match expression {
        Expr::InSubquery { set, .. }
        | Expr::Exists { plan: set, .. }
        | Expr::Scalar { plan: set, .. } => plan_scans(set, out),
        _ => {}
    });
}

fn plan_collections(plan: &Plan, out: &mut Vec<String>) {
    match plan {
        Plan::External { .. } => {}
        Plan::TableFunction { arguments, .. } => {
            for argument in arguments {
                expression_collections(argument, out);
            }
        }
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
        Plan::LockRows { input, .. } => plan_collections(input, out),
        Plan::Filter { input, condition } => {
            plan_collections(input, out);
            expression_collections(condition, out);
        }
        Plan::Unnest {
            input, expression, ..
        } => {
            plan_collections(input, out);
            expression_collections(expression, out);
        }
        Plan::Walk {
            input,
            edges,
            start,
            hops,
            ..
        } => {
            plan_collections(input, out);
            plan_collections(edges, out);
            if let Some(start) = start {
                expression_collections(start, out);
            }
            expression_collections(hops, out);
        }
        Plan::GraphAlgo {
            input, edges, algo, ..
        } => {
            plan_collections(input, out);
            plan_collections(edges, out);
            algo.visit_exprs(&mut |expr| expression_collections(expr, out));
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
            for (left, right, _) in equal {
                expression_collections(left, out);
                expression_collections(right, out);
            }
        }
        Plan::SetOperation { left, right, .. } => {
            plan_collections(left, out);
            plan_collections(right, out);
        }
        Plan::WorkingTable { .. } => {}
        Plan::Recursive { base, step, .. } => {
            plan_collections(base, out);
            plan_collections(step, out);
        }
    }
}

fn expression_collections(expression: &Expr, out: &mut Vec<String>) {
    expression.visit(&mut |expression| match expression {
        Expr::InSubquery { set, .. }
        | Expr::Exists { plan: set, .. }
        | Expr::Scalar { plan: set, .. } => plan_collections(set, out),
        _ => {}
    });
}
