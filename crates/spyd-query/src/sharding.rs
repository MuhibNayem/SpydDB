//! Durable horizontal shard catalog, routing, predicate pruning, live split/rebalance
//! planning, and cross-cluster metadata (`SHARD_NAMESPACE = 0x04`).

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;
use spyd_core::{SpydError, SpydResult};
use spyd_storage::StorageEngine;

use crate::ast::{
    BinaryOperator, Expression, ExpressionKind, Literal, OperationKind, Source, StatementKind,
    UnaryOperator,
};
use crate::parse_statement;
use crate::token::Parameter;

/// Storage namespace dedicated to shard topology, shard ranges, CCS links, and CCR cursors.
pub const SHARD_NAMESPACE: u8 = 0x04;

const SHARD_CATALOG_KEY: &[u8] = &[SHARD_NAMESPACE, 0x01];
const SHARD_MAGIC: &[u8; 8] = b"SPYDSHD1";
const SHARD_FORMAT_VERSION: u32 = 1;
const MAX_SHARDS_PER_COLLECTION: usize = 256;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum NodeRole {
    Coordinator,
    Data,
    #[default]
    Hybrid,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum NodeStatus {
    #[default]
    Healthy,
    Draining,
    Unreachable,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ClusterNode {
    pub node_id: String,
    pub http_url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wire_addr: Option<String>,
    #[serde(default)]
    pub role: NodeRole,
    #[serde(default)]
    pub status: NodeStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub zone: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth_token: Option<String>,
    #[serde(default)]
    pub joined_us: i64,
    /// The HTTP URLs of every server in this node's Raft replica set, when
    /// the node is a replicated group rather than one server. A call goes to
    /// whichever member currently leads; `http_url` is tried first.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub members: Vec<String>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ShardStrategy {
    Hash,
    Range,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ShardDescriptor {
    pub shard_id: u32,
    /// The node that owns this shard. A node is one server or a whole Raft
    /// replica set; replication of the shard's rows is that replica set's
    /// job, so there are no separate replica copies to keep in step.
    pub primary_node: String,
    #[serde(default)]
    pub hash_start: u64,
    #[serde(default = "default_hash_end")]
    pub hash_end: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub range_start: Option<JsonValue>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub range_end: Option<JsonValue>,
    #[serde(default = "default_shard_state")]
    pub state: String,
    #[serde(default)]
    pub estimated_rows: u64,
}

fn default_hash_end() -> u64 {
    u64::MAX
}

fn default_shard_state() -> String {
    "active".to_owned()
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ShardedCollection {
    pub collection: String,
    pub shard_key: String,
    pub strategy: ShardStrategy,
    pub shards: Vec<ShardDescriptor>,
    #[serde(default)]
    pub created_us: i64,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum ConflictPolicy {
    #[default]
    Lww,
    SourceWins,
    TargetWins,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum MigrationPhase {
    #[default]
    DualWrite,
    Fencing,
    Committed,
    CleanupComplete,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub struct ShardMigration {
    pub migration_id: String,
    pub collection: String,
    pub kind: String,
    #[serde(default)]
    pub source_shards: Vec<u32>,
    #[serde(default)]
    pub target_shards: Vec<u32>,
    #[serde(default)]
    pub phase: MigrationPhase,
    #[serde(default)]
    pub stream_name: String,
    #[serde(default)]
    pub started_us: i64,
    #[serde(default)]
    pub updated_us: i64,
    #[serde(default)]
    pub copied_rows: u64,
}

fn default_ccr_auto_create() -> bool {
    true
}

/// Which credential the hub uses when an operator browses a linked cluster.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum LinkAuthMode {
    /// Forward the operator's own bearer token, so the remote cluster applies
    /// that person's roles, row policies, and audit identity.
    #[default]
    CallerToken,
    /// Use the link's own credential; only cluster administrators may browse.
    LinkToken,
}

/// What a linked cluster is, shown as a safety label in the Studio.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum ClusterEnvironment {
    #[default]
    Production,
    Staging,
    Development,
    Local,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ClusterLink {
    pub name: String,
    pub seed_urls: Vec<String>,
    #[serde(default)]
    pub auth_token: String,
    #[serde(default)]
    pub created_us: i64,
    /// A least-privilege credential for the fleet stream; falls back to
    /// `auth_token` when empty. Never returned by any view.
    #[serde(default)]
    pub telemetry_token: String,
    #[serde(default)]
    pub auth_mode: LinkAuthMode,
    #[serde(default)]
    pub environment: ClusterEnvironment,
    /// PEM of a private CA that signs the linked cluster's certificates.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ca_cert_pem: Option<String>,
    /// SHA-256 of the linked cluster's leaf certificate, 64 hex characters.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub certificate_pin: Option<String>,
    /// Trust the pinned certificate alone (self-signed peers).
    #[serde(default)]
    pub pin_only: bool,
    /// Share roles and policies with the linked cluster. Opt-in; the linked
    /// cluster must also have its own node opted in to accept them.
    #[serde(default)]
    pub sync_security: bool,
    /// For a cluster that dials in (reverse-dial fleet publishing): the user
    /// that cluster authenticates as. Only that identity may publish under
    /// this link's name. A link may have no seeds when this is set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inbound_user: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct CcrSubscription {
    pub name: String,
    pub link_name: String,
    pub remote_collection: String,
    pub local_collection: String,
    pub remote_stream: String,
    #[serde(default)]
    pub cursor: u64,
    #[serde(default)]
    pub last_sync_us: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    #[serde(default)]
    pub docs_replicated: u64,
    #[serde(default = "default_ccr_auto_create")]
    pub auto_create_schema: bool,
    #[serde(default)]
    pub conflict_policy: ConflictPolicy,
    #[serde(default)]
    pub bidirectional: bool,
    #[serde(default)]
    pub conflicts_resolved: u64,
    #[serde(default)]
    pub origin_cluster_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ShardCatalog {
    pub version: u32,
    #[serde(default = "default_local_node_id")]
    pub local_node_id: String,
    #[serde(default)]
    pub generation: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coordinator_leader: Option<String>,
    #[serde(default)]
    pub nodes: BTreeMap<String, ClusterNode>,
    #[serde(default)]
    pub collections: BTreeMap<String, ShardedCollection>,
    #[serde(default)]
    pub links: BTreeMap<String, ClusterLink>,
    #[serde(default)]
    pub ccr_subscriptions: BTreeMap<String, CcrSubscription>,
    #[serde(default)]
    pub active_migrations: BTreeMap<String, ShardMigration>,
    /// Nodes that share roles and policies: a security change on one of
    /// them reaches the others before it is acknowledged. Opt-in per node.
    #[serde(default)]
    pub security_sync_nodes: BTreeSet<String>,
}

fn default_local_node_id() -> String {
    "node-local".to_owned()
}

impl Default for ShardCatalog {
    fn default() -> Self {
        Self {
            version: SHARD_FORMAT_VERSION,
            local_node_id: default_local_node_id(),
            generation: 0,
            coordinator_leader: None,
            nodes: BTreeMap::new(),
            collections: BTreeMap::new(),
            links: BTreeMap::new(),
            ccr_subscriptions: BTreeMap::new(),
            active_migrations: BTreeMap::new(),
            security_sync_nodes: BTreeSet::new(),
        }
    }
}

/// Normalizes `public.orders` and `Orders` to `orders`.
pub fn normalize_collection_name(name: &str) -> String {
    let trimmed = name.trim();
    let stripped = trimmed
        .strip_prefix("public.")
        .or_else(|| trimmed.strip_prefix("PUBLIC."))
        .unwrap_or(trimmed);
    stripped.to_ascii_lowercase()
}

/// Validates a node or cluster identifier.
pub fn validate_cluster_ident(id: &str, label: &str) -> SpydResult<()> {
    if id.is_empty() || id.len() > 64 {
        return Err(SpydError::InvalidArgument(format!(
            "{label} must be 1..=64 characters"
        )));
    }
    if !id
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.')
    {
        return Err(SpydError::InvalidArgument(format!(
            "{label} contains invalid characters: `{id}`"
        )));
    }
    Ok(())
}

/// Validates and normalizes an HTTP(S) base URL.
pub fn normalize_http_url(url: &str) -> SpydResult<String> {
    let trimmed = url.trim().trim_end_matches('/');
    if !trimmed.starts_with("http://") && !trimmed.starts_with("https://") {
        return Err(SpydError::InvalidArgument(format!(
            "cluster URL must start with http:// or https://: `{url}`"
        )));
    }
    let after_scheme = trimmed
        .split_once("://")
        .map(|(_, rest)| rest)
        .unwrap_or("");
    if after_scheme.is_empty() || after_scheme.contains(char::is_whitespace) {
        return Err(SpydError::InvalidArgument(format!(
            "invalid cluster URL `{url}`"
        )));
    }
    Ok(trimmed.to_owned())
}

impl ShardCatalog {
    /// Loads the shard catalog from `StorageEngine`, verifying magic, version, CRC32C, and invariants.
    pub fn load(engine: &StorageEngine) -> SpydResult<Self> {
        let Some(raw) = engine.get(SHARD_CATALOG_KEY)? else {
            return Ok(Self::default());
        };
        Self::decode_envelope(&raw)
    }

    /// Validates, wraps in a CRC32C-checked envelope, and writes the catalog to `StorageEngine`.
    pub fn save(&self, engine: &StorageEngine) -> SpydResult<()> {
        let raw = self.encode_envelope()?;
        engine.put(SHARD_CATALOG_KEY, &raw)
    }

    pub fn encode_envelope(&self) -> SpydResult<Vec<u8>> {
        self.validate()?;
        let payload = serde_json::to_vec(self)
            .map_err(|e| SpydError::Internal(format!("shard catalog serialize failed: {e}")))?;
        let crc = crc32c::crc32c(&payload);
        let mut out = Vec::with_capacity(16 + payload.len());
        out.extend_from_slice(SHARD_MAGIC);
        out.extend_from_slice(&SHARD_FORMAT_VERSION.to_be_bytes());
        out.extend_from_slice(&crc.to_be_bytes());
        out.extend_from_slice(&payload);
        Ok(out)
    }

    pub fn decode_envelope(raw: &[u8]) -> SpydResult<Self> {
        if raw.len() < 16 {
            return Err(SpydError::Corruption(
                "truncated shard catalog envelope".to_owned(),
            ));
        }
        if &raw[0..8] != SHARD_MAGIC {
            return Err(SpydError::Corruption(
                "invalid shard catalog magic header".to_owned(),
            ));
        }
        let version = u32::from_be_bytes(raw[8..12].try_into().unwrap());
        if version != SHARD_FORMAT_VERSION {
            return Err(SpydError::Corruption(format!(
                "unsupported shard catalog version {version}"
            )));
        }
        let expected_crc = u32::from_be_bytes(raw[12..16].try_into().unwrap());
        let payload = &raw[16..];
        let actual_crc = crc32c::crc32c(payload);
        if actual_crc != expected_crc {
            return Err(SpydError::Corruption(format!(
                "shard catalog CRC32C mismatch: expected {expected_crc:#010x}, got {actual_crc:#010x}"
            )));
        }
        let catalog: Self = serde_json::from_slice(payload)
            .map_err(|e| SpydError::Corruption(format!("corrupt shard catalog JSON: {e}")))?;
        catalog.validate()?;
        Ok(catalog)
    }

    /// Validates cluster invariants: fail-closed on missing nodes, overlapping ranges, or gaps.
    pub fn validate(&self) -> SpydResult<()> {
        if self.version != SHARD_FORMAT_VERSION {
            return Err(SpydError::Corruption(format!(
                "invalid shard catalog version {}",
                self.version
            )));
        }
        validate_cluster_ident(&self.local_node_id, "local_node_id")?;
        for (key, node) in &self.nodes {
            validate_cluster_ident(key, "node_id")?;
            if key != &node.node_id {
                return Err(SpydError::InvalidArgument(
                    "node map key does not match ClusterNode.node_id".to_owned(),
                ));
            }
            normalize_http_url(&node.http_url)?;
        }
        for (col_key, col) in &self.collections {
            if col.collection.trim().is_empty() || col.shard_key.trim().is_empty() {
                return Err(SpydError::InvalidArgument(
                    "sharded collection and shard_key must be non-empty".to_owned(),
                ));
            }
            if normalize_collection_name(&col.collection) != *col_key {
                return Err(SpydError::InvalidArgument(format!(
                    "collection key `{col_key}` is not normalized"
                )));
            }
            if col.shards.is_empty() || col.shards.len() > MAX_SHARDS_PER_COLLECTION {
                return Err(SpydError::InvalidArgument(
                    "shard count must be between 1 and 256".to_owned(),
                ));
            }
            let mut seen_ids = BTreeSet::new();
            for s in &col.shards {
                if !seen_ids.insert(s.shard_id) {
                    return Err(SpydError::InvalidArgument(format!(
                        "duplicate shard_id {} in collection `{col_key}`",
                        s.shard_id
                    )));
                }
                if !self.nodes.contains_key(&s.primary_node) {
                    return Err(SpydError::InvalidArgument(format!(
                        "shard {} references unknown primary_node `{}`",
                        s.shard_id, s.primary_node
                    )));
                }
            }
            match col.strategy {
                ShardStrategy::Hash => {
                    let mut sorted: Vec<&ShardDescriptor> = col.shards.iter().collect();
                    sorted.sort_by_key(|s| s.hash_start);
                    if sorted[0].hash_start != 0 {
                        return Err(SpydError::InvalidArgument(
                            "hash shards must start at 0".to_owned(),
                        ));
                    }
                    for pair in sorted.windows(2) {
                        if pair[0].hash_end >= pair[1].hash_start
                            || pair[0].hash_end.checked_add(1) != Some(pair[1].hash_start)
                        {
                            return Err(SpydError::InvalidArgument(
                                "hash shard ring must be contiguous without overlap".to_owned(),
                            ));
                        }
                    }
                    if sorted.last().unwrap().hash_end != u64::MAX {
                        return Err(SpydError::InvalidArgument(
                            "hash shards must end at u64::MAX".to_owned(),
                        ));
                    }
                }
                ShardStrategy::Range => {
                    for s in &col.shards {
                        if let (Some(a), Some(b)) = (&s.range_start, &s.range_end)
                            && compare_shard_keys(a, b) != Some(Ordering::Less)
                        {
                            return Err(SpydError::InvalidArgument(format!(
                                "shard {} has invalid range bounds",
                                s.shard_id
                            )));
                        }
                    }
                    let mut sorted: Vec<&ShardDescriptor> = col.shards.iter().collect();
                    sorted.sort_by(|a, b| match (&a.range_start, &b.range_start) {
                        (None, None) => Ordering::Equal,
                        (None, Some(_)) => Ordering::Less,
                        (Some(_), None) => Ordering::Greater,
                        (Some(x), Some(y)) => compare_shard_keys(x, y).unwrap_or(Ordering::Equal),
                    });
                    if sorted[0].range_start.is_some() {
                        return Err(SpydError::InvalidArgument(
                            "first range shard must have unbounded lower bound (null)".to_owned(),
                        ));
                    }
                    for pair in sorted.windows(2) {
                        if pair[0].range_end.is_none() || pair[0].range_end != pair[1].range_start {
                            return Err(SpydError::InvalidArgument(
                                "range shards must be contiguous without gaps or overlaps"
                                    .to_owned(),
                            ));
                        }
                    }
                    if sorted.last().unwrap().range_end.is_some() {
                        return Err(SpydError::InvalidArgument(
                            "last range shard must have unbounded upper bound (null)".to_owned(),
                        ));
                    }
                }
            }
        }
        for (link_key, link) in &self.links {
            validate_cluster_ident(link_key, "link name")?;
            if link_key != &link.name || (link.seed_urls.is_empty() && link.inbound_user.is_none())
            {
                return Err(SpydError::InvalidArgument(format!(
                    "cluster link `{link_key}` must specify non-empty seed_urls or an inbound_user"
                )));
            }
            for u in &link.seed_urls {
                normalize_http_url(u)?;
            }
        }
        for (sub_key, sub) in &self.ccr_subscriptions {
            validate_cluster_ident(sub_key, "ccr subscription name")?;
            if sub_key != &sub.name || !self.links.contains_key(&sub.link_name) {
                return Err(SpydError::InvalidArgument(format!(
                    "CCR subscription `{sub_key}` references missing link `{}`",
                    sub.link_name
                )));
            }
        }
        Ok(())
    }

    pub fn collection(&self, name: &str) -> Option<&ShardedCollection> {
        self.collections.get(&normalize_collection_name(name))
    }

    pub fn collection_mut(&mut self, name: &str) -> Option<&mut ShardedCollection> {
        self.collections.get_mut(&normalize_collection_name(name))
    }
}

/// Deterministic FNV-1a 64-bit hash over canonical JSON shard-key representations.
pub fn canonical_hash_value(val: &JsonValue) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    let feed = |h: &mut u64, bytes: &[u8]| {
        for &b in bytes {
            *h ^= u64::from(b);
            *h = h.wrapping_mul(0x0000_0100_0000_01b3);
        }
    };
    match val {
        JsonValue::Null => feed(&mut hash, &[0]),
        JsonValue::Bool(b) => feed(&mut hash, &[1, u8::from(*b)]),
        JsonValue::Number(n) => {
            if let Some(i) = n.as_i64() {
                feed(&mut hash, &[2]);
                feed(&mut hash, &i.to_be_bytes());
            } else if let Some(u) = n.as_u64() {
                feed(&mut hash, &[3]);
                feed(&mut hash, &u.to_be_bytes());
            } else {
                let f = n.as_f64().unwrap_or(0.0);
                let canon = if f == 0.0 { 0.0f64 } else { f };
                feed(&mut hash, &[4]);
                feed(&mut hash, &canon.to_bits().to_be_bytes());
            }
        }
        JsonValue::String(s) => {
            feed(&mut hash, &[5]);
            feed(&mut hash, s.as_bytes());
        }
        other => {
            feed(&mut hash, &[6]);
            if let Ok(bytes) = serde_json::to_vec(other) {
                feed(&mut hash, &bytes);
            }
        }
    }
    hash
}

/// Compares two shard keys (numerically if both numbers, else UTF-8 strings).
pub fn compare_shard_keys(a: &JsonValue, b: &JsonValue) -> Option<Ordering> {
    match (a, b) {
        (JsonValue::Number(na), JsonValue::Number(nb)) => {
            if let (Some(ia), Some(ib)) = (na.as_i64(), nb.as_i64()) {
                return Some(ia.cmp(&ib));
            }
            if let (Some(ua), Some(ub)) = (na.as_u64(), nb.as_u64()) {
                return Some(ua.cmp(&ub));
            }
            let fa = na.as_f64()?;
            let fb = nb.as_f64()?;
            fa.partial_cmp(&fb)
        }
        (JsonValue::String(sa), JsonValue::String(sb)) => Some(sa.cmp(sb)),
        (JsonValue::Bool(ba), JsonValue::Bool(bb)) => Some(ba.cmp(bb)),
        _ => None,
    }
}

/// Builds balanced initial shards for `Hash` or `Range` strategies.
pub fn create_initial_shards(
    strategy: ShardStrategy,
    shard_count: usize,
    node_ids: &[String],
    split_points: Vec<JsonValue>,
) -> SpydResult<Vec<ShardDescriptor>> {
    if shard_count == 0 || shard_count > MAX_SHARDS_PER_COLLECTION {
        return Err(SpydError::InvalidArgument(
            "shard_count must be between 1 and 256".to_owned(),
        ));
    }
    if node_ids.is_empty() {
        return Err(SpydError::InvalidArgument(
            "at least one cluster node is required to place shards".to_owned(),
        ));
    }
    let assign_node = |idx: usize| -> String { node_ids[idx % node_ids.len()].clone() };

    match strategy {
        ShardStrategy::Hash => {
            let total = (u64::MAX as u128) + 1;
            let n = shard_count as u128;
            let step = total / n;
            let mut shards = Vec::with_capacity(shard_count);
            for i in 0..shard_count {
                let start = (i as u128 * step) as u64;
                let end = if i + 1 == shard_count {
                    u64::MAX
                } else {
                    (((i as u128 + 1) * step) - 1) as u64
                };
                shards.push(ShardDescriptor {
                    shard_id: i as u32,
                    primary_node: assign_node(i),
                    hash_start: start,
                    hash_end: end,
                    range_start: None,
                    range_end: None,
                    state: "active".to_owned(),
                    estimated_rows: 0,
                });
            }
            Ok(shards)
        }
        ShardStrategy::Range => {
            if split_points.len() + 1 != shard_count {
                return Err(SpydError::InvalidArgument(format!(
                    "range sharding with {shard_count} shards requires {} sorted split_points",
                    shard_count - 1
                )));
            }
            for pair in split_points.windows(2) {
                if compare_shard_keys(&pair[0], &pair[1]) != Some(Ordering::Less) {
                    return Err(SpydError::InvalidArgument(
                        "range split_points must be strictly increasing".to_owned(),
                    ));
                }
            }
            let mut shards = Vec::with_capacity(shard_count);
            for i in 0..shard_count {
                let range_start = if i == 0 {
                    None
                } else {
                    Some(split_points[i - 1].clone())
                };
                let range_end = if i + 1 == shard_count {
                    None
                } else {
                    Some(split_points[i].clone())
                };
                shards.push(ShardDescriptor {
                    shard_id: i as u32,
                    primary_node: assign_node(i),
                    hash_start: 0,
                    hash_end: u64::MAX,
                    range_start,
                    range_end,
                    state: "active".to_owned(),
                    estimated_rows: 0,
                });
            }
            Ok(shards)
        }
    }
}

impl ShardedCollection {
    /// Routes a single shard-key value to its owning `ShardDescriptor`.
    pub fn route_value(&self, val: &JsonValue) -> Option<&ShardDescriptor> {
        match self.strategy {
            ShardStrategy::Hash => {
                let h = canonical_hash_value(val);
                self.shards
                    .iter()
                    .find(|s| s.hash_start <= h && h <= s.hash_end)
            }
            ShardStrategy::Range => self.shards.iter().find(|s| {
                let ge_start = s.range_start.as_ref().is_none_or(|lo| {
                    matches!(
                        compare_shard_keys(val, lo),
                        Some(Ordering::Greater | Ordering::Equal)
                    )
                });
                let lt_end = s
                    .range_end
                    .as_ref()
                    .is_none_or(|hi| matches!(compare_shard_keys(val, hi), Some(Ordering::Less)));
                ge_start && lt_end
            }),
        }
    }

    /// Extracts `self.shard_key` from a JSON row object and routes to its owner shard.
    pub fn route_row(&self, row: &JsonValue) -> Option<&ShardDescriptor> {
        let val = row.get(&self.shard_key)?;
        if val.is_null() {
            return None;
        }
        self.route_value(val)
    }

    /// Returns all shard IDs in canonical order.
    pub fn all_shard_ids(&self) -> Vec<u32> {
        self.shards.iter().map(|s| s.shard_id).collect()
    }
}

/// Parses `sql` and narrows the target shard IDs for `collection` based on `where` predicates.
/// Always fails safe: returns all shards if any predicate is complex, `!=`, or non-restrictive.
pub fn prune_shards(collection: &ShardedCollection, sql: &str, params: &[JsonValue]) -> Vec<u32> {
    let all: BTreeSet<u32> = collection.shards.iter().map(|s| s.shard_id).collect();
    let Ok(stmt) = parse_statement(sql) else {
        return all.into_iter().collect();
    };
    let StatementKind::Query(query) = stmt.kind else {
        return all.into_iter().collect();
    };
    if !query.ctes.is_empty() {
        return all.into_iter().collect();
    }
    if let Source::Collection(name) = &query.source {
        let target = normalize_collection_name(&name.display());
        if target != normalize_collection_name(&collection.collection) {
            return all.into_iter().collect();
        }
    } else {
        return all.into_iter().collect();
    }

    let mut current = all.clone();
    for op in &query.operations {
        match &op.kind {
            OperationKind::Where(expr) => {
                if let Some(narrowed) = eval_expr_shards(collection, expr, params) {
                    current = current.intersection(&narrowed).copied().collect();
                }
            }
            OperationKind::Join { .. } | OperationKind::SetOperation { .. } => {
                return all.into_iter().collect();
            }
            _ => {}
        }
    }
    current.into_iter().collect()
}

fn eval_expr_shards(
    col: &ShardedCollection,
    expr: &Expression,
    params: &[JsonValue],
) -> Option<BTreeSet<u32>> {
    match &expr.kind {
        ExpressionKind::And(items) => {
            let mut acc: Option<BTreeSet<u32>> = None;
            for item in items {
                if let Some(sub) = eval_expr_shards(col, item, params) {
                    acc = Some(match acc {
                        None => sub,
                        Some(prev) => prev.intersection(&sub).copied().collect(),
                    });
                }
            }
            acc
        }
        ExpressionKind::Or(items) => {
            let mut union = BTreeSet::new();
            for item in items {
                let sub = eval_expr_shards(col, item, params)?;
                union.extend(sub);
            }
            Some(union)
        }
        ExpressionKind::InList {
            operand,
            list,
            negated: false,
        } => {
            if !is_shard_key_field(operand, &col.shard_key) {
                return None;
            }
            let mut out = BTreeSet::new();
            for item in list {
                let val = resolve_const_expr(item, params)?;
                if let Some(s) = col.route_value(&val) {
                    out.insert(s.shard_id);
                }
            }
            Some(out)
        }
        ExpressionKind::Between {
            operand,
            low,
            high,
            negated: false,
        } => {
            if col.strategy != ShardStrategy::Range || !is_shard_key_field(operand, &col.shard_key)
            {
                return None;
            }
            let lo = resolve_const_expr(low, params)?;
            let hi = resolve_const_expr(high, params)?;
            Some(range_overlap_shards(
                col,
                Some((&lo, true)),
                Some((&hi, true)),
            ))
        }
        ExpressionKind::Binary {
            operator,
            left,
            right,
        } => {
            let (val_expr, op) = if is_shard_key_field(left, &col.shard_key) {
                (right.as_ref(), *operator)
            } else if is_shard_key_field(right, &col.shard_key) {
                (left.as_ref(), flip_op(*operator))
            } else {
                return None;
            };
            let val = resolve_const_expr(val_expr, params)?;
            match op {
                BinaryOperator::Equal => {
                    let mut set = BTreeSet::new();
                    if let Some(s) = col.route_value(&val) {
                        set.insert(s.shard_id);
                    }
                    Some(set)
                }
                BinaryOperator::Less if col.strategy == ShardStrategy::Range => {
                    Some(range_overlap_shards(col, None, Some((&val, false))))
                }
                BinaryOperator::LessEqual if col.strategy == ShardStrategy::Range => {
                    Some(range_overlap_shards(col, None, Some((&val, true))))
                }
                BinaryOperator::Greater if col.strategy == ShardStrategy::Range => {
                    Some(range_overlap_shards(col, Some((&val, false)), None))
                }
                BinaryOperator::GreaterEqual if col.strategy == ShardStrategy::Range => {
                    Some(range_overlap_shards(col, Some((&val, true)), None))
                }
                _ => None,
            }
        }
        _ => None,
    }
}

fn range_overlap_shards(
    col: &ShardedCollection,
    q_low: Option<(&JsonValue, bool)>,
    q_high: Option<(&JsonValue, bool)>,
) -> BTreeSet<u32> {
    let mut out = BTreeSet::new();
    for s in &col.shards {
        // Shard covers [s.range_start, s.range_end).
        let overlap_low = match (s.range_start.as_ref(), q_high) {
            (Some(s_lo), Some((q_hi, q_hi_inc))) => match compare_shard_keys(s_lo, q_hi) {
                Some(Ordering::Less) => true,
                Some(Ordering::Equal) => q_hi_inc,
                _ => false,
            },
            _ => true,
        };
        let overlap_high = match (s.range_end.as_ref(), q_low) {
            (Some(s_hi), Some((q_lo, _q_lo_inc))) => {
                matches!(compare_shard_keys(q_lo, s_hi), Some(Ordering::Less))
            }
            _ => true,
        };
        if overlap_low && overlap_high {
            out.insert(s.shard_id);
        }
    }
    out
}

fn flip_op(op: BinaryOperator) -> BinaryOperator {
    match op {
        BinaryOperator::Less => BinaryOperator::Greater,
        BinaryOperator::LessEqual => BinaryOperator::GreaterEqual,
        BinaryOperator::Greater => BinaryOperator::Less,
        BinaryOperator::GreaterEqual => BinaryOperator::LessEqual,
        other => other,
    }
}

fn is_shard_key_field(expr: &Expression, shard_key: &str) -> bool {
    match &expr.kind {
        ExpressionKind::Field(parts) => parts
            .last()
            .is_some_and(|n| n.value.eq_ignore_ascii_case(shard_key)),
        _ => false,
    }
}

fn resolve_const_expr(expr: &Expression, params: &[JsonValue]) -> Option<JsonValue> {
    match &expr.kind {
        ExpressionKind::Literal(lit) => literal_to_json(lit),
        ExpressionKind::Unary {
            operator: UnaryOperator::Negate,
            operand,
        } => {
            if let ExpressionKind::Literal(Literal::Integer(u)) = &operand.kind {
                i64::try_from(*u)
                    .ok()
                    .and_then(|i| i.checked_neg())
                    .map(|neg| JsonValue::Number(neg.into()))
            } else {
                None
            }
        }
        ExpressionKind::Parameter(Parameter::Positional(idx)) => {
            if *idx == 0 {
                return None;
            }
            params.get((*idx - 1) as usize).cloned()
        }
        _ => None,
    }
}

fn literal_to_json(lit: &Literal) -> Option<JsonValue> {
    match lit {
        Literal::Null => Some(JsonValue::Null),
        Literal::Bool(b) => Some(JsonValue::Bool(*b)),
        Literal::Integer(u) => i64::try_from(*u)
            .map(|i| JsonValue::Number(i.into()))
            .or_else(|_| Ok::<JsonValue, ()>(JsonValue::Number((*u).into())))
            .ok(),
        Literal::Number(s) => {
            if let Ok(i) = s.parse::<i64>() {
                Some(JsonValue::Number(i.into()))
            } else if let Ok(f) = s.parse::<f64>() {
                serde_json::Number::from_f64(f).map(JsonValue::Number)
            } else {
                None
            }
        }
        Literal::String(s) => Some(JsonValue::String(s.clone())),
        Literal::Duration(ns) => Some(JsonValue::Number((*ns).into())),
    }
}

#[derive(Debug, Clone)]
pub struct SplitPlan {
    pub updated_left_shard: ShardDescriptor,
    pub new_right_shard: ShardDescriptor,
}

#[derive(Debug, Clone)]
pub struct RebalancePlan {
    pub old_primary: String,
    pub updated_shard: ShardDescriptor,
}

impl ShardCatalog {
    /// Plans a live shard split without mutating `self` until data copy succeeds.
    pub fn plan_split_shard(
        &self,
        collection: &str,
        shard_id: u32,
        split_point: Option<JsonValue>,
        target_node: Option<&str>,
    ) -> SpydResult<SplitPlan> {
        let col = self.collection(collection).ok_or_else(|| {
            SpydError::InvalidArgument(format!("sharded collection `{collection}` does not exist"))
        })?;
        let orig = col
            .shards
            .iter()
            .find(|s| s.shard_id == shard_id)
            .cloned()
            .ok_or_else(|| {
                SpydError::InvalidArgument(format!(
                    "shard {shard_id} not found on collection `{collection}`"
                ))
            })?;
        if col.shards.len() >= MAX_SHARDS_PER_COLLECTION {
            return Err(SpydError::InvalidArgument(
                "maximum shard count reached for collection".to_owned(),
            ));
        }

        let new_id = col
            .shards
            .iter()
            .map(|s| s.shard_id)
            .max()
            .unwrap_or(0)
            .saturating_add(1);

        let chosen_node = if let Some(t) = target_node {
            if !self.nodes.contains_key(t) {
                return Err(SpydError::InvalidArgument(format!(
                    "target_node `{t}` does not exist"
                )));
            }
            t.to_owned()
        } else {
            self.nodes
                .values()
                .find(|n| n.node_id != orig.primary_node && n.status == NodeStatus::Healthy)
                .map(|n| n.node_id.clone())
                .unwrap_or_else(|| orig.primary_node.clone())
        };

        let mut left = orig.clone();
        let mut right = ShardDescriptor {
            shard_id: new_id,
            primary_node: chosen_node,
            hash_start: orig.hash_start,
            hash_end: orig.hash_end,
            range_start: orig.range_start.clone(),
            range_end: orig.range_end.clone(),
            state: "active".to_owned(),
            estimated_rows: orig.estimated_rows / 2,
        };
        left.estimated_rows = orig.estimated_rows.saturating_sub(right.estimated_rows);

        match col.strategy {
            ShardStrategy::Hash => {
                if orig.hash_start >= orig.hash_end {
                    return Err(SpydError::InvalidArgument(
                        "hash shard cannot be split further".to_owned(),
                    ));
                }
                let mid = orig.hash_start + (orig.hash_end - orig.hash_start) / 2;
                left.hash_end = mid;
                right.hash_start = mid + 1;
            }
            ShardStrategy::Range => {
                let sp = split_point.ok_or_else(|| {
                    SpydError::InvalidArgument(
                        "range shard split requires explicit `split_point`".to_owned(),
                    )
                })?;
                if let Some(lo) = &orig.range_start
                    && compare_shard_keys(&sp, lo) != Some(Ordering::Greater)
                {
                    return Err(SpydError::InvalidArgument(
                        "split_point must be strictly greater than shard range_start".to_owned(),
                    ));
                }
                if let Some(hi) = &orig.range_end
                    && compare_shard_keys(&sp, hi) != Some(Ordering::Less)
                {
                    return Err(SpydError::InvalidArgument(
                        "split_point must be strictly less than shard range_end".to_owned(),
                    ));
                }
                left.range_end = Some(sp.clone());
                right.range_start = Some(sp);
            }
        }

        Ok(SplitPlan {
            updated_left_shard: left,
            new_right_shard: right,
        })
    }

    /// Commits a previously planned shard split into the in-memory catalog and validates invariants.
    pub fn apply_split_plan(&mut self, collection: &str, plan: SplitPlan) -> SpydResult<()> {
        {
            let col = self.collection_mut(collection).ok_or_else(|| {
                SpydError::InvalidArgument(format!("sharded collection `{collection}` not found"))
            })?;
            let Some(slot) = col
                .shards
                .iter_mut()
                .find(|s| s.shard_id == plan.updated_left_shard.shard_id)
            else {
                return Err(SpydError::InvalidArgument(
                    "original shard vanished during split".to_owned(),
                ));
            };
            *slot = plan.updated_left_shard;
            col.shards.push(plan.new_right_shard);
        }
        self.validate()
    }

    /// Plans a live shard primary relocation to `to_node`.
    pub fn plan_rebalance(
        &self,
        collection: &str,
        shard_id: u32,
        to_node: &str,
    ) -> SpydResult<RebalancePlan> {
        let Some(target) = self.nodes.get(to_node) else {
            return Err(SpydError::InvalidArgument(format!(
                "target node `{to_node}` is not in cluster topology"
            )));
        };
        if target.status == NodeStatus::Unreachable {
            return Err(SpydError::InvalidArgument(format!(
                "target node `{to_node}` is unreachable"
            )));
        }
        let col = self.collection(collection).ok_or_else(|| {
            SpydError::InvalidArgument(format!("sharded collection `{collection}` not found"))
        })?;
        let orig = col
            .shards
            .iter()
            .find(|s| s.shard_id == shard_id)
            .cloned()
            .ok_or_else(|| SpydError::InvalidArgument(format!("shard {shard_id} not found")))?;
        if orig.primary_node == to_node {
            return Err(SpydError::InvalidArgument(format!(
                "shard {shard_id} is already hosted primarily on `{to_node}`"
            )));
        }
        let old_primary = orig.primary_node.clone();
        let mut updated = orig;
        updated.primary_node = to_node.to_owned();
        Ok(RebalancePlan {
            old_primary,
            updated_shard: updated,
        })
    }

    /// Commits a rebalance plan into the in-memory catalog.
    pub fn apply_rebalance_plan(
        &mut self,
        collection: &str,
        plan: RebalancePlan,
    ) -> SpydResult<()> {
        {
            let col = self.collection_mut(collection).ok_or_else(|| {
                SpydError::InvalidArgument(format!("sharded collection `{collection}` not found"))
            })?;
            let slot = col
                .shards
                .iter_mut()
                .find(|s| s.shard_id == plan.updated_shard.shard_id)
                .ok_or_else(|| SpydError::InvalidArgument("shard vanished".to_owned()))?;
            *slot = plan.updated_shard;
        }
        self.validate()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tempfile::TempDir;

    fn sample_catalog(strategy: ShardStrategy) -> ShardCatalog {
        let mut cat = ShardCatalog::default();
        for (i, id) in ["node-1", "node-2", "node-3"].iter().enumerate() {
            cat.nodes.insert(
                (*id).to_owned(),
                ClusterNode {
                    node_id: (*id).to_owned(),
                    http_url: format!("http://127.0.0.1:{}", 18080 + i),
                    wire_addr: None,
                    role: NodeRole::Hybrid,
                    status: NodeStatus::Healthy,
                    zone: None,
                    auth_token: None,
                    joined_us: 100,
                    members: Vec::new(),
                },
            );
        }
        let split_points = match strategy {
            ShardStrategy::Hash => Vec::new(),
            ShardStrategy::Range => vec![json!(1000), json!(2000)],
        };
        let shards = create_initial_shards(
            strategy,
            3,
            &[
                "node-1".to_owned(),
                "node-2".to_owned(),
                "node-3".to_owned(),
            ],
            split_points,
        )
        .unwrap();
        cat.collections.insert(
            "orders".to_owned(),
            ShardedCollection {
                collection: "orders".to_owned(),
                shard_key: "tenant_id".to_owned(),
                strategy,
                shards,
                created_us: 100,
            },
        );
        cat
    }

    #[test]
    fn storage_roundtrip_and_crc_tamper_rejection() {
        let dir = TempDir::new().unwrap();
        let mut cfg = spyd_core::config::SpydConfig::default();
        cfg.storage.data_dir = dir.path().to_path_buf();
        let engine = StorageEngine::open(&cfg).unwrap();
        let cat = sample_catalog(ShardStrategy::Hash);
        cat.save(&engine).unwrap();
        let loaded = ShardCatalog::load(&engine).unwrap();
        assert_eq!(cat, loaded);

        // Corrupt a byte in the stored envelope -> must fail closed with Corrupt.
        let mut raw = cat.encode_envelope().unwrap();
        let last = raw.len() - 1;
        raw[last] ^= 0xff;
        assert!(matches!(
            ShardCatalog::decode_envelope(&raw),
            Err(SpydError::Corruption(_))
        ));
    }

    #[test]
    fn hash_ring_coverage_routing_and_equality_pruning() {
        let cat = sample_catalog(ShardStrategy::Hash);
        let col = cat.collection("public.orders").unwrap();
        // Every value routes cleanly
        let s1 = col.route_value(&json!(42)).unwrap().shard_id;
        let s2 = col.route_value(&json!("acct-99")).unwrap().shard_id;
        assert!(s1 < 3 && s2 < 3);

        // Predicate pruning narrows equality & IN-list and parameterized $1 queries
        assert_eq!(
            prune_shards(col, "orders | where tenant_id == 42", &[]),
            vec![s1]
        );
        assert_eq!(
            prune_shards(
                col,
                "orders | where tenant_id == $1 | pick id",
                &[json!(42)]
            ),
            vec![s1]
        );
        let in_pruned = prune_shards(col, "orders | where tenant_id in [42, \"acct-99\"]", &[]);
        assert!(in_pruned.contains(&s1) && in_pruned.contains(&s2));
        // Negation falls back safely to all 3 shards
        assert_eq!(
            prune_shards(col, "orders | where tenant_id != 42", &[]).len(),
            3
        );
    }

    #[test]
    fn range_routing_pruning_split_and_rebalance() {
        let mut cat = sample_catalog(ShardStrategy::Range);
        let col = cat.collection("orders").unwrap().clone();
        assert_eq!(col.route_value(&json!(250)).unwrap().shard_id, 0);
        assert_eq!(col.route_value(&json!(1000)).unwrap().shard_id, 1);
        assert_eq!(col.route_value(&json!(2500)).unwrap().shard_id, 2);

        // Range pruning: >= 1500 hits shards 1 & 2, between 100 and 999 hits only shard 0
        assert_eq!(
            prune_shards(&col, "orders | where tenant_id >= 1500", &[]),
            vec![1, 2]
        );
        assert_eq!(
            prune_shards(&col, "orders | where tenant_id between 100 and 999", &[]),
            vec![0]
        );

        // Split shard 1 ([1000, 2000)) at 1500
        let sp = cat
            .plan_split_shard("orders", 1, Some(json!(1500)), Some("node-3"))
            .unwrap();
        cat.apply_split_plan("orders", sp).unwrap();
        let col2 = cat.collection("orders").unwrap();
        assert_eq!(col2.shards.len(), 4);
        assert_eq!(col2.route_value(&json!(1200)).unwrap().shard_id, 1);
        assert_eq!(col2.route_value(&json!(1600)).unwrap().shard_id, 3);
        assert_eq!(
            col2.route_value(&json!(1600)).unwrap().primary_node,
            "node-3"
        );

        // Rebalance shard 0 from node-1 to node-2
        let rb = cat.plan_rebalance("orders", 0, "node-2").unwrap();
        cat.apply_rebalance_plan("orders", rb).unwrap();
        assert_eq!(
            cat.collection("orders").unwrap().shards[0].primary_node,
            "node-2"
        );
    }
}
