//! Subcommands for every server API.
//!
//! Each command maps to one HTTP endpoint. Typed flags cover the common
//! fields; `--body` (inline JSON, `@file`, or `-` for standard input) supplies
//! or overrides the whole request for anything else, and `spyd api` reaches
//! any endpoint directly.

use std::path::PathBuf;

use clap::{Args, Subcommand};
use serde_json::{Map, Value as JsonValue, json};

use super::error::{CliError, CliResult};
use super::http::HttpEndpoint;

/// Inline JSON, `@path` to read a file, or `-` to read standard input.
pub fn read_json(source: &str) -> CliResult<JsonValue> {
    let text = if source == "-" {
        let mut text = String::new();
        std::io::Read::read_to_string(&mut std::io::stdin(), &mut text)?;
        text
    } else if let Some(path) = source.strip_prefix('@') {
        std::fs::read_to_string(path)
            .map_err(|error| CliError::Usage(format!("{path}: {error}")))?
    } else {
        source.to_owned()
    };
    serde_json::from_str(&text).map_err(|error| CliError::Usage(format!("not valid JSON: {error}")))
}

fn read_secret_env(variable: &Option<String>) -> CliResult<Option<String>> {
    match variable {
        Some(name) => std::env::var(name)
            .map(Some)
            .map_err(|_| CliError::Usage(format!("the environment variable `{name}` is not set"))),
        None => Ok(None),
    }
}

/// A request body: the typed fields, overlaid by `--body` when given.
fn body(fields: JsonValue, overlay: &Option<String>) -> CliResult<JsonValue> {
    let mut object = match fields {
        JsonValue::Object(object) => object,
        _ => Map::new(),
    };
    if let Some(source) = overlay {
        match read_json(source)? {
            JsonValue::Object(extra) => object.extend(extra),
            _ => return Err(CliError::Usage("--body must be a JSON object".to_owned())),
        }
    }
    object.retain(|_, value| !value.is_null());
    Ok(JsonValue::Object(object))
}

fn encode(text: &str) -> String {
    let mut out = String::new();
    for byte in text.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

fn query_string(pairs: &[(&str, Option<String>)]) -> String {
    let parts: Vec<String> = pairs
        .iter()
        .filter_map(|(name, value)| {
            value
                .as_ref()
                .map(|value| format!("{name}={}", encode(value)))
        })
        .collect();
    if parts.is_empty() {
        String::new()
    } else {
        format!("?{}", parts.join("&"))
    }
}

/// One API request a command resolved to.
pub struct Call {
    pub method: &'static str,
    pub path: String,
    pub body: Option<JsonValue>,
}

impl Call {
    fn get(path: impl Into<String>) -> Call {
        Call {
            method: "GET",
            path: path.into(),
            body: None,
        }
    }
    fn post(path: impl Into<String>, body: JsonValue) -> Call {
        Call {
            method: "POST",
            path: path.into(),
            body: Some(body),
        }
    }
    fn post_empty(path: impl Into<String>) -> Call {
        Call {
            method: "POST",
            path: path.into(),
            body: None,
        }
    }
    fn delete(path: impl Into<String>) -> Call {
        Call {
            method: "DELETE",
            path: path.into(),
            body: None,
        }
    }

    /// Send it and answer the JSON body.
    pub fn send(&self, endpoint: &HttpEndpoint) -> CliResult<JsonValue> {
        endpoint
            .call(self.method, &self.path, self.body.as_ref())?
            .into_json()
    }
}

/// `--body` on commands that take a request.
#[derive(Args, Debug, Clone, Default)]
pub struct BodyArg {
    /// The request as JSON (inline, `@file`, or `-`), merged over the flags.
    #[arg(long, value_name = "JSON")]
    pub body: Option<String>,
}

// ------------------------------------------------------------------ cluster

#[derive(Subcommand, Debug, Clone)]
pub enum ClusterCommand {
    /// The nodes, sharded collections, links and migrations.
    Topology,
    /// Register, update, or remove cluster nodes.
    #[command(subcommand)]
    Node(NodeCommand),
    /// Create, split, and rebalance shards.
    #[command(subcommand)]
    Shard(ShardCommand),
    /// Insert rows routed by shard key.
    Insert {
        collection: String,
        /// The rows: a JSON array of objects (inline, `@file`, or `-`).
        #[arg(long)]
        rows: String,
        /// All shards or none, through a distributed transaction.
        #[arg(long)]
        atomic: bool,
    },
    /// Run a statement across shards (and linked clusters).
    Query {
        sql: String,
        /// Linked clusters to include, as `name` (repeatable).
        #[arg(long = "cluster")]
        clusters: Vec<String>,
    },
    /// The Raft groups this server takes part in.
    #[command(subcommand)]
    Raft(RaftCommand),
    /// Distributed transactions.
    #[command(subcommand)]
    Tx(TxCommand),
    /// Links to other clusters for cross-cluster search and replication.
    #[command(subcommand)]
    Link(LinkCommand),
    /// A collection's schema as a linked cluster sees it.
    Schema { collection: String },
    /// Cross-cluster replication.
    #[command(subcommand)]
    Ccr(CcrCommand),
    /// Disaster recovery between linked clusters.
    #[command(subcommand)]
    Dr(DrCommand),
    /// The shard catalog this node holds.
    Catalog,
}

#[derive(Subcommand, Debug, Clone)]
pub enum NodeCommand {
    /// Register or update a node (one server, or a Raft replica set).
    Add {
        node_id: String,
        /// The node's HTTP URL.
        url: String,
        /// The other servers of its Raft replica set (repeatable).
        #[arg(long = "member")]
        members: Vec<String>,
        /// `coordinator`, `data`, or `hybrid`.
        #[arg(long)]
        role: Option<String>,
        #[arg(long)]
        zone: Option<String>,
        /// The node's SpydWire address.
        #[arg(long)]
        wire: Option<String>,
        /// The environment variable holding the node's service credential.
        #[arg(long, value_name = "VAR")]
        token_env: Option<String>,
        /// This server is the node.
        #[arg(long)]
        local: bool,
        #[command(flatten)]
        body: BodyArg,
    },
    /// Remove a node.
    Remove { node_id: String },
}

#[derive(Subcommand, Debug, Clone)]
pub enum ShardCommand {
    /// Shard a collection across nodes.
    Create {
        collection: String,
        #[arg(long)]
        key: String,
        /// `hash` or `range`.
        #[arg(long, default_value = "hash")]
        strategy: String,
        #[arg(long, default_value_t = 1)]
        count: usize,
        /// Nodes to place shards on (repeatable); every node when omitted.
        #[arg(long = "node")]
        nodes: Vec<String>,
        /// Range split points as a JSON array.
        #[arg(long)]
        split_points: Option<String>,
        /// A statement run on every node first, such as `create collection ...`.
        #[arg(long)]
        ddl: Option<String>,
        #[command(flatten)]
        body: BodyArg,
    },
    /// Split a shard online.
    Split {
        collection: String,
        shard_id: u32,
        /// The split point as JSON (range shards).
        #[arg(long)]
        at: Option<String>,
        /// The node that takes the new shard.
        #[arg(long)]
        to: Option<String>,
    },
    /// Move a shard to another node online.
    Rebalance {
        collection: String,
        shard_id: u32,
        #[arg(long)]
        to: String,
    },
}

#[derive(Subcommand, Debug, Clone)]
pub enum RaftCommand {
    /// The groups, with term, leader, and indexes.
    List,
    /// Add a voter through the group's log.
    AddVoter { group_id: u64, node_id: u64 },
    /// Remove a voter through the group's log.
    RemoveVoter { group_id: u64, node_id: u64 },
    /// Hand leadership to another voter.
    Transfer { group_id: u64, node_id: u64 },
    /// Stand for election on this server.
    Campaign { group_id: u64 },
}

#[derive(Subcommand, Debug, Clone)]
pub enum TxCommand {
    /// Run a distributed transaction (the body names its operations).
    Run {
        #[command(flatten)]
        body: BodyArg,
    },
    /// Settle unfinished transactions now (the worker does it on its own).
    Recover {
        #[arg(long)]
        tx_id: Option<u64>,
    },
}

#[derive(Subcommand, Debug, Clone)]
pub enum LinkCommand {
    /// Link a remote cluster.
    Add {
        name: String,
        /// Seed URLs of the remote cluster (repeatable).
        #[arg(long = "seed", required = true)]
        seeds: Vec<String>,
        /// The environment variable holding the remote cluster's token.
        #[arg(long, value_name = "VAR")]
        token_env: Option<String>,
    },
    /// Remove a link.
    Remove { name: String },
}

#[derive(Subcommand, Debug, Clone)]
pub enum CcrCommand {
    /// The subscriptions and their cursors.
    List,
    /// Replicate a remote collection into a local one.
    Create {
        name: String,
        #[arg(long)]
        link: String,
        #[arg(long)]
        remote: String,
        #[arg(long)]
        local: String,
        /// Copy the rows that already exist first.
        #[arg(long)]
        bootstrap: bool,
        /// `lww`, `source_wins`, or `target_wins`.
        #[arg(long)]
        conflict_policy: Option<String>,
        #[arg(long)]
        bidirectional: bool,
        #[command(flatten)]
        body: BodyArg,
    },
    /// Pull changes now (all subscriptions, or one).
    Sync { name: Option<String> },
    /// The conflicts that resolution recorded.
    Conflicts,
}

#[derive(Subcommand, Debug, Clone)]
pub enum DrCommand {
    /// Check reachability, WAL lag, and replication catch-up without changing anything.
    Drill(DrArgs),
    /// Fail over to the standby site.
    Failover(DrArgs),
    /// Fail back to the original primary.
    Failback(DrArgs),
}

#[derive(Args, Debug, Clone)]
pub struct DrArgs {
    #[arg(long)]
    link: Option<String>,
    #[arg(long)]
    node: Option<String>,
    #[arg(long)]
    lease_ttl_ms: Option<u64>,
    #[arg(long)]
    force: bool,
}

impl DrArgs {
    fn body(&self) -> JsonValue {
        json!({
            "link_name": self.link,
            "node_id": self.node,
            "lease_ttl_ms": self.lease_ttl_ms,
            "force": self.force,
        })
    }
}

impl ClusterCommand {
    pub fn call(&self) -> CliResult<Call> {
        Ok(match self {
            ClusterCommand::Topology => Call::get("/v1/cluster/topology"),
            ClusterCommand::Catalog => Call::get("/v1/cluster/catalog/sync"),
            ClusterCommand::Node(NodeCommand::Add {
                node_id,
                url,
                members,
                role,
                zone,
                wire,
                token_env,
                local,
                body: overlay,
            }) => Call::post(
                "/v1/cluster/nodes",
                body(
                    json!({
                        "node_id": node_id,
                        "http_url": url,
                        "members": members,
                        "role": role,
                        "zone": zone,
                        "wire_addr": wire,
                        "auth_token": read_secret_env(token_env)?,
                        "is_local": local,
                    }),
                    &overlay.body,
                )?,
            ),
            ClusterCommand::Node(NodeCommand::Remove { node_id }) => {
                Call::delete(format!("/v1/cluster/nodes/{}", encode(node_id)))
            }
            ClusterCommand::Shard(ShardCommand::Create {
                collection,
                key,
                strategy,
                count,
                nodes,
                split_points,
                ddl,
                body: overlay,
            }) => Call::post(
                "/v1/cluster/shards",
                body(
                    json!({
                        "collection": collection,
                        "shard_key": key,
                        "strategy": strategy,
                        "shard_count": count,
                        "nodes": nodes,
                        "split_points": split_points.as_deref().map(read_json).transpose()?,
                        "ddl": ddl,
                    }),
                    &overlay.body,
                )?,
            ),
            ClusterCommand::Shard(ShardCommand::Split {
                collection,
                shard_id,
                at,
                to,
            }) => Call::post(
                "/v1/cluster/shards/split",
                body(
                    json!({
                        "collection": collection,
                        "shard_id": shard_id,
                        "split_point": at.as_deref().map(read_json).transpose()?,
                        "target_node": to,
                    }),
                    &None,
                )?,
            ),
            ClusterCommand::Shard(ShardCommand::Rebalance {
                collection,
                shard_id,
                to,
            }) => Call::post(
                "/v1/cluster/shards/rebalance",
                json!({ "collection": collection, "shard_id": shard_id, "to_node": to }),
            ),
            ClusterCommand::Insert {
                collection,
                rows,
                atomic,
            } => Call::post(
                "/v1/cluster/insert",
                json!({ "collection": collection, "rows": read_json(rows)?, "atomic": atomic }),
            ),
            ClusterCommand::Query { sql, clusters } => Call::post(
                "/v1/cluster/query",
                json!({ "sql": sql, "clusters": clusters }),
            ),
            ClusterCommand::Raft(command) => match command {
                RaftCommand::List => Call::get("/v1/cluster/raft/groups"),
                RaftCommand::AddVoter { group_id, node_id } => Call::post(
                    "/v1/cluster/raft/groups",
                    json!({ "action": "add_voter", "group_id": group_id, "node_id": node_id }),
                ),
                RaftCommand::RemoveVoter { group_id, node_id } => Call::post(
                    "/v1/cluster/raft/groups",
                    json!({ "action": "remove_voter", "group_id": group_id, "node_id": node_id }),
                ),
                RaftCommand::Transfer { group_id, node_id } => Call::post(
                    "/v1/cluster/raft/groups",
                    json!({ "action": "transfer_leadership", "group_id": group_id, "node_id": node_id }),
                ),
                RaftCommand::Campaign { group_id } => Call::post(
                    "/v1/cluster/raft/groups",
                    json!({ "action": "campaign", "group_id": group_id }),
                ),
            },
            ClusterCommand::Tx(TxCommand::Run { body: overlay }) => {
                if overlay.body.is_none() {
                    return Err(CliError::Usage(
                        "`cluster tx run` needs --body with the transaction's operations"
                            .to_owned(),
                    ));
                }
                Call::post("/v1/cluster/tx", body(json!({}), &overlay.body)?)
            }
            ClusterCommand::Tx(TxCommand::Recover { tx_id }) => Call::post(
                "/v1/cluster/tx/recover",
                body(json!({ "tx_id": tx_id }), &None)?,
            ),
            ClusterCommand::Link(LinkCommand::Add {
                name,
                seeds,
                token_env,
            }) => Call::post(
                "/v1/cluster/links",
                json!({
                    "name": name,
                    "seed_urls": seeds,
                    "auth_token": read_secret_env(token_env)?.unwrap_or_default(),
                }),
            ),
            ClusterCommand::Link(LinkCommand::Remove { name }) => {
                Call::delete(format!("/v1/cluster/links/{}", encode(name)))
            }
            ClusterCommand::Schema { collection } => {
                Call::get(format!("/v1/cluster/schema/{}", encode(collection)))
            }
            ClusterCommand::Ccr(command) => match command {
                CcrCommand::List => Call::get("/v1/cluster/ccr"),
                CcrCommand::Conflicts => Call::get("/v1/cluster/ccr/conflicts"),
                CcrCommand::Sync { name } => Call::post(
                    "/v1/cluster/ccr/sync",
                    body(json!({ "name": name }), &None)?,
                ),
                CcrCommand::Create {
                    name,
                    link,
                    remote,
                    local,
                    bootstrap,
                    conflict_policy,
                    bidirectional,
                    body: overlay,
                } => Call::post(
                    "/v1/cluster/ccr",
                    body(
                        json!({
                            "name": name,
                            "link_name": link,
                            "remote_collection": remote,
                            "local_collection": local,
                            "bootstrap_existing": bootstrap,
                            "conflict_policy": conflict_policy,
                            "bidirectional": bidirectional,
                        }),
                        &overlay.body,
                    )?,
                ),
            },
            ClusterCommand::Dr(command) => match command {
                DrCommand::Drill(args) => {
                    Call::post("/v1/cluster/dr/drill", body(args.body(), &None)?)
                }
                DrCommand::Failover(args) => {
                    Call::post("/v1/cluster/dr/failover", body(args.body(), &None)?)
                }
                DrCommand::Failback(args) => {
                    Call::post("/v1/cluster/dr/failback", body(args.body(), &None)?)
                }
            },
        })
    }
}

// -------------------------------------------------------------- replication

#[derive(Subcommand, Debug, Clone)]
pub enum ReplicationCommand {
    /// Role, epoch, lease, and follower progress.
    Status,
    /// Follow a primary by streaming its WAL.
    Follow {
        primary_url: String,
        #[arg(long, value_name = "VAR")]
        token_env: Option<String>,
        #[arg(long)]
        interval_ms: Option<u64>,
    },
    /// Fence this node at an epoch, so it refuses writes.
    Fence {
        epoch: u64,
        #[arg(long)]
        by: Option<String>,
    },
    /// Promote this node to primary.
    Promote {
        #[arg(long)]
        primary_url: Option<String>,
        #[arg(long)]
        node: Option<String>,
        #[arg(long, value_name = "VAR")]
        token_env: Option<String>,
        #[arg(long)]
        lease_ttl_ms: Option<u64>,
    },
    /// Renew the primary lease.
    RenewLease {
        #[arg(long)]
        lease_ttl_ms: u64,
        #[arg(long)]
        node: Option<String>,
    },
}

impl ReplicationCommand {
    pub fn call(&self) -> CliResult<Call> {
        Ok(match self {
            ReplicationCommand::Status => Call::get("/v1/replication/status"),
            ReplicationCommand::Follow {
                primary_url,
                token_env,
                interval_ms,
            } => Call::post(
                "/v1/replication/follow",
                body(
                    json!({
                        "primary_url": primary_url,
                        "auth_token": read_secret_env(token_env)?,
                        "interval_ms": interval_ms,
                    }),
                    &None,
                )?,
            ),
            ReplicationCommand::Fence { epoch, by } => Call::post(
                "/v1/replication/fence",
                body(json!({ "epoch": epoch, "fenced_by": by }), &None)?,
            ),
            ReplicationCommand::Promote {
                primary_url,
                node,
                token_env,
                lease_ttl_ms,
            } => Call::post(
                "/v1/replication/promote",
                body(
                    json!({
                        "primary_url": primary_url,
                        "node_id": node,
                        "auth_token": read_secret_env(token_env)?,
                        "lease_ttl_ms": lease_ttl_ms,
                    }),
                    &None,
                )?,
            ),
            ReplicationCommand::RenewLease { lease_ttl_ms, node } => Call::post(
                "/v1/replication/lease/renew",
                body(
                    json!({ "lease_ttl_ms": lease_ttl_ms, "node_id": node }),
                    &None,
                )?,
            ),
        })
    }
}

// ----------------------------------------------------------- alerts and SLOs

#[derive(Subcommand, Debug, Clone)]
pub enum AlertCommand {
    /// Notification channels (webhook, Slack, PagerDuty).
    #[command(subcommand)]
    Channel(ChannelCommand),
    /// Alert rules.
    #[command(subcommand)]
    Rule(RuleCommand),
    /// Evaluate every rule now.
    Evaluate,
    /// Recent alert state changes.
    Events,
}

#[derive(Subcommand, Debug, Clone)]
pub enum ChannelCommand {
    List,
    Create {
        name: String,
        /// `webhook`, `slack`, or `pagerduty`.
        #[arg(long)]
        kind: String,
        #[arg(long)]
        url: String,
        /// The environment variable holding the signing secret.
        #[arg(long, value_name = "VAR")]
        secret_env: Option<String>,
        /// The environment variable holding a PagerDuty routing key.
        #[arg(long, value_name = "VAR")]
        routing_key_env: Option<String>,
        #[arg(long)]
        disabled: bool,
        #[command(flatten)]
        body: BodyArg,
    },
    /// Send a test notification.
    Test {
        id: u64,
    },
    Delete {
        id: u64,
    },
}

#[derive(Subcommand, Debug, Clone)]
pub enum RuleCommand {
    List,
    Create(Box<RuleCreate>),
    /// Silence a rule for a while.
    Silence {
        id: u64,
        #[arg(long)]
        secs: u64,
    },
    Delete {
        id: u64,
    },
}

/// A new alert rule.
#[derive(Args, Debug, Clone)]
pub struct RuleCreate {
    name: String,
    /// `spydql_threshold`, `ml_anomaly`, or `slo_burn_rate`.
    #[arg(long)]
    kind: String,
    #[arg(long)]
    query: Option<String>,
    #[arg(long)]
    metric_column: Option<String>,
    /// `gt`, `gte`, `lt`, `lte`, `eq`, or `ne`.
    #[arg(long, default_value = "gt")]
    comparator: String,
    #[arg(long, default_value_t = 0.0)]
    threshold: f64,
    #[arg(long)]
    slo_id: Option<u64>,
    #[arg(long, default_value_t = 0)]
    for_secs: u64,
    #[arg(long, default_value_t = 60)]
    every_secs: u64,
    /// `info`, `warning`, or `critical`.
    #[arg(long, default_value = "warning")]
    severity: String,
    /// Channels to notify (repeatable).
    #[arg(long = "channel")]
    channels: Vec<u64>,
    #[command(flatten)]
    body: BodyArg,
}

#[derive(Subcommand, Debug, Clone)]
pub enum SloCommand {
    List,
    Create {
        name: String,
        #[arg(long)]
        service: String,
        /// `availability` or `latency`.
        #[arg(long)]
        sli: String,
        /// The objective, as a percentage (for example 99.9).
        #[arg(long)]
        objective: f64,
        #[arg(long)]
        latency_ms: Option<f64>,
        #[arg(long, default_value_t = 2_592_000)]
        window_secs: u64,
        #[arg(long)]
        good_query: Option<String>,
        #[arg(long)]
        total_query: Option<String>,
        #[command(flatten)]
        body: BodyArg,
    },
    Delete {
        id: u64,
    },
}

impl AlertCommand {
    pub fn call(&self) -> CliResult<Call> {
        Ok(match self {
            AlertCommand::Evaluate => Call::post_empty("/v1/alerts/evaluate"),
            AlertCommand::Events => Call::get("/v1/alerts/events"),
            AlertCommand::Channel(command) => match command {
                ChannelCommand::List => Call::get("/v1/alerts/channels"),
                ChannelCommand::Test { id } => {
                    Call::post_empty(format!("/v1/alerts/channels/{id}/test"))
                }
                ChannelCommand::Delete { id } => Call::delete(format!("/v1/alerts/channels/{id}")),
                ChannelCommand::Create {
                    name,
                    kind,
                    url,
                    secret_env,
                    routing_key_env,
                    disabled,
                    body: overlay,
                } => Call::post(
                    "/v1/alerts/channels",
                    body(
                        json!({
                            "name": name,
                            "kind": kind,
                            "target_url": url,
                            "secret": read_secret_env(secret_env)?,
                            "routing_key": read_secret_env(routing_key_env)?,
                            "enabled": !disabled,
                        }),
                        &overlay.body,
                    )?,
                ),
            },
            AlertCommand::Rule(command) => match command {
                RuleCommand::List => Call::get("/v1/alerts/rules"),
                RuleCommand::Delete { id } => Call::delete(format!("/v1/alerts/rules/{id}")),
                RuleCommand::Silence { id, secs } => Call::post(
                    format!("/v1/alerts/rules/{id}/silence"),
                    json!({ "duration_secs": secs }),
                ),
                RuleCommand::Create(rule) => Call::post(
                    "/v1/alerts/rules",
                    body(
                        json!({
                            "name": rule.name,
                            "rule_kind": rule.kind,
                            "query": rule.query,
                            "metric_column": rule.metric_column,
                            "comparator": rule.comparator,
                            "threshold": rule.threshold,
                            "slo_id": rule.slo_id,
                            "for_secs": rule.for_secs,
                            "eval_interval_secs": rule.every_secs,
                            "severity": rule.severity,
                            "channel_ids": rule.channels,
                            "enabled": true,
                        }),
                        &rule.body.body,
                    )?,
                ),
            },
        })
    }
}

impl SloCommand {
    pub fn call(&self) -> CliResult<Call> {
        Ok(match self {
            SloCommand::List => Call::get("/v1/slos"),
            SloCommand::Delete { id } => Call::delete(format!("/v1/slos/{id}")),
            SloCommand::Create {
                name,
                service,
                sli,
                objective,
                latency_ms,
                window_secs,
                good_query,
                total_query,
                body: overlay,
            } => Call::post(
                "/v1/slos",
                body(
                    json!({
                        "name": name,
                        "service": service,
                        "sli_kind": sli,
                        "objective_pct": objective,
                        "latency_threshold_ms": latency_ms,
                        "window_secs": window_secs,
                        "good_query": good_query,
                        "total_query": total_query,
                    }),
                    &overlay.body,
                )?,
            ),
        })
    }
}

// --------------------------------------------------------------------- APM

#[derive(Subcommand, Debug, Clone)]
pub enum ApmCommand {
    /// Services seen in traces, with rates and latencies.
    Services,
    /// Recent traces, or one trace's spans.
    Traces {
        /// A trace to show as a waterfall.
        trace_id: Option<String>,
        #[arg(long)]
        service: Option<String>,
        /// `ok` or `error`.
        #[arg(long)]
        status: Option<String>,
        #[arg(long)]
        min_ms: Option<u64>,
        #[arg(long)]
        limit: Option<u64>,
    },
    /// Calls between services.
    ServiceMap,
    /// Error groups.
    Errors,
    /// Set an error group's status (`open`, `resolved`, `ignored`).
    ErrorStatus { group: String, status: String },
    /// CPU and memory profiles.
    Profiles {
        #[arg(long)]
        service: Option<String>,
        #[arg(long)]
        trace_id: Option<String>,
    },
    /// Real-user monitoring events.
    Rum {
        #[arg(long)]
        service: Option<String>,
    },
    /// Tail-based sampling policy.
    #[command(subcommand)]
    Sampling(SamplingCommand),
    /// Synthetic HTTP/TCP monitors.
    #[command(subcommand)]
    Synthetics(SyntheticsCommand),
    /// Create the APM collections and their indexes.
    Bootstrap,
}

#[derive(Subcommand, Debug, Clone)]
pub enum SamplingCommand {
    Show,
    /// Replace the policy (JSON with enabled, keep_errors, min_latency_ms,
    /// baseline_rate, max_buffered_traces, decision_wait_ms).
    Set {
        #[arg(long, value_name = "JSON", required = true)]
        body: String,
    },
}

#[derive(Subcommand, Debug, Clone)]
pub enum SyntheticsCommand {
    List,
    Create {
        name: String,
        /// `http` or `tcp`.
        #[arg(long, default_value = "http")]
        kind: String,
        /// A URL (http) or `host:port` (tcp).
        #[arg(long)]
        target: String,
        #[arg(long, default_value = "GET")]
        method: String,
        #[arg(long)]
        expect_status: Option<u16>,
        #[arg(long)]
        expect_body: Option<String>,
        #[arg(long, default_value_t = 60)]
        every_secs: u64,
        #[arg(long, default_value_t = 5_000)]
        timeout_ms: u64,
    },
    /// Run monitors now (all, or one).
    Run {
        id: Option<u64>,
    },
    Delete {
        id: u64,
    },
}

impl ApmCommand {
    pub fn call(&self) -> CliResult<Call> {
        Ok(match self {
            ApmCommand::Services => Call::get("/v1/apm/services"),
            ApmCommand::ServiceMap => Call::get("/v1/apm/service-map"),
            ApmCommand::Errors => Call::get("/v1/apm/errors"),
            ApmCommand::Bootstrap => Call::post_empty("/v1/apm/bootstrap"),
            ApmCommand::Traces {
                trace_id: Some(id), ..
            } => Call::get(format!("/v1/apm/traces/{}", encode(id))),
            ApmCommand::Traces {
                trace_id: None,
                service,
                status,
                min_ms,
                limit,
            } => Call::get(format!(
                "/v1/apm/traces{}",
                query_string(&[
                    ("service", service.clone()),
                    ("status", status.clone()),
                    ("min_ms", min_ms.map(|value| value.to_string())),
                    ("limit", limit.map(|value| value.to_string())),
                ])
            )),
            ApmCommand::ErrorStatus { group, status } => Call::post(
                format!("/v1/apm/errors/{}/status", encode(group)),
                json!({ "status": status }),
            ),
            ApmCommand::Profiles { service, trace_id } => Call::get(format!(
                "/v1/apm/profiles{}",
                query_string(&[("service", service.clone()), ("trace_id", trace_id.clone())])
            )),
            ApmCommand::Rum { service } => Call::get(format!(
                "/v1/apm/rum{}",
                query_string(&[("service", service.clone())])
            )),
            ApmCommand::Sampling(SamplingCommand::Show) => Call::get("/v1/apm/sampling"),
            ApmCommand::Sampling(SamplingCommand::Set { body }) => Call {
                method: "PUT",
                path: "/v1/apm/sampling".to_owned(),
                body: Some(read_json(body)?),
            },
            ApmCommand::Synthetics(command) => match command {
                SyntheticsCommand::List => Call::get("/v1/apm/synthetics"),
                SyntheticsCommand::Delete { id } => {
                    Call::delete(format!("/v1/apm/synthetics/{id}"))
                }
                SyntheticsCommand::Run { id } => Call::post(
                    "/v1/apm/synthetics/run",
                    body(json!({ "monitor_id": id }), &None)?,
                ),
                SyntheticsCommand::Create {
                    name,
                    kind,
                    target,
                    method,
                    expect_status,
                    expect_body,
                    every_secs,
                    timeout_ms,
                } => Call::post(
                    "/v1/apm/synthetics",
                    body(
                        json!({
                            "name": name,
                            "kind": kind,
                            "target": target,
                            "method": method,
                            "expected_status": expect_status,
                            "assert_body_contains": expect_body,
                            "interval_secs": every_secs,
                            "timeout_ms": timeout_ms,
                            "enabled": true,
                        }),
                        &None,
                    )?,
                ),
            },
        })
    }
}

/// OTLP/HTTP ingest of a file, for testing pipelines or backfilling.
#[derive(Subcommand, Debug, Clone)]
pub enum OtlpCommand {
    /// Send traces (OTLP JSON or protobuf).
    Traces(OtlpFile),
    /// Send metrics.
    Metrics(OtlpFile),
    /// Send logs.
    Logs(OtlpFile),
    /// Send profiles.
    Profiles(OtlpFile),
    /// Send real-user monitoring events.
    Rum(OtlpFile),
}

#[derive(Args, Debug, Clone)]
pub struct OtlpFile {
    /// The payload file (`-` for standard input).
    pub file: PathBuf,
    /// Send as `application/x-protobuf` instead of JSON.
    #[arg(long)]
    pub protobuf: bool,
}

impl OtlpCommand {
    /// The path and file of the payload.
    pub fn target(&self) -> (&'static str, &OtlpFile) {
        match self {
            OtlpCommand::Traces(file) => ("/v1/traces", file),
            OtlpCommand::Metrics(file) => ("/v1/metrics", file),
            OtlpCommand::Logs(file) => ("/v1/logs", file),
            OtlpCommand::Profiles(file) => ("/v1/profiles", file),
            OtlpCommand::Rum(file) => ("/v1/apm/rum", file),
        }
    }
}

// --------------------------------------------------- backup, audit, and keys

#[derive(Subcommand, Debug, Clone)]
pub enum BackupCommand {
    /// Base backups and WAL archives in the server's backup root.
    List,
    /// Take an online base backup.
    Create { name: String },
    /// Prove a base backup restores.
    Verify { name: String },
    /// Copy a consistent prefix of the live WAL, for point-in-time restore.
    ArchiveWal { name: String },
    /// Restore into a new database the server then serves.
    Restore {
        backup: String,
        /// The new database's name.
        #[arg(long = "into")]
        database: String,
        /// Roll the backup forward through this WAL archive.
        #[arg(long)]
        wal: Option<String>,
        /// Restore to this commit sequence.
        #[arg(long)]
        lsn: Option<u64>,
        /// Restore to this time (microseconds since the epoch).
        #[arg(long)]
        time_us: Option<i64>,
    },
}

#[derive(Subcommand, Debug, Clone)]
pub enum KeyCommand {
    /// Rotate the column-encryption key and re-encrypt every value online.
    RotateColumn,
    /// Retire column keys no value needs.
    RetireColumn,
    /// Re-encrypt every page under a key file in the server's key root.
    RotateStorage { key_file: String },
    /// Retire storage keys no page or log record needs.
    RetireStorage,
}

impl BackupCommand {
    pub fn call(&self) -> CliResult<Call> {
        Ok(match self {
            BackupCommand::List => Call::get("/v1/admin/backups"),
            BackupCommand::Create { name } => {
                Call::post("/v1/admin/backups", json!({ "name": name }))
            }
            BackupCommand::Verify { name } => {
                Call::post("/v1/admin/backups/verify", json!({ "name": name }))
            }
            BackupCommand::ArchiveWal { name } => {
                Call::post("/v1/admin/wal/archive", json!({ "name": name }))
            }
            BackupCommand::Restore {
                backup,
                database,
                wal,
                lsn,
                time_us,
            } => Call::post(
                "/v1/admin/restore",
                body(
                    json!({
                        "backup": backup,
                        "wal_archive": wal,
                        "lsn": lsn,
                        "time_us": time_us,
                        "database": database,
                    }),
                    &None,
                )?,
            ),
        })
    }
}

impl KeyCommand {
    pub fn call(&self) -> CliResult<Call> {
        Ok(match self {
            KeyCommand::RotateColumn => Call::post_empty("/v1/admin/keys/column/rotate"),
            KeyCommand::RetireColumn => Call::post_empty("/v1/admin/keys/column/retire"),
            KeyCommand::RotateStorage { key_file } => Call::post(
                "/v1/admin/keys/storage/rotate",
                json!({ "key_file": key_file }),
            ),
            KeyCommand::RetireStorage => Call::post_empty("/v1/admin/keys/storage/retire"),
        })
    }
}

// --------------------------------------------------------- search, catalog

#[derive(Args, Debug, Clone)]
pub struct SearchArgs {
    /// The query, in the search syntax (phrases, wildcards, fuzziness).
    pub query: String,
    /// Collections to search (repeatable); every searchable one when omitted.
    #[arg(long = "collection", short = 'c')]
    pub collections: Vec<String>,
    /// A field weight as `field=weight` (repeatable).
    #[arg(long = "boost")]
    pub boosts: Vec<String>,
    #[arg(long)]
    pub min_match: Option<u64>,
    #[arg(long)]
    pub take: Option<u64>,
    #[arg(long)]
    pub skip: Option<u64>,
    /// Search every shard of a sharded collection.
    #[arg(long)]
    pub distributed: bool,
}

impl SearchArgs {
    pub fn call(&self) -> CliResult<Call> {
        let mut boost = Map::new();
        for pair in &self.boosts {
            let (field, weight) = pair
                .split_once('=')
                .ok_or_else(|| CliError::Usage(format!("`{pair}` is not field=weight")))?;
            let weight: f64 = weight
                .parse()
                .map_err(|_| CliError::Usage(format!("`{weight}` is not a weight")))?;
            boost.insert(field.to_owned(), json!(weight));
        }
        Ok(Call::post(
            "/v1/search",
            body(
                json!({
                    "query": self.query,
                    "collections": self.collections,
                    "boost": boost,
                    "min_match": self.min_match,
                    "take": self.take,
                    "skip": self.skip,
                    "distributed": self.distributed,
                }),
                &None,
            )?,
        ))
    }
}

#[derive(Args, Debug, Clone)]
pub struct SuggestArgs {
    pub prefix: String,
    #[arg(long = "collection", short = 'c')]
    pub collections: Vec<String>,
    #[arg(long)]
    pub take: Option<u64>,
}

impl SuggestArgs {
    pub fn call(&self) -> CliResult<Call> {
        Ok(Call::post(
            "/v1/suggest",
            body(
                json!({ "prefix": self.prefix, "collections": self.collections, "take": self.take }),
                &None,
            )?,
        ))
    }
}

#[derive(Subcommand, Debug, Clone)]
pub enum DatabaseCommand {
    /// The databases this server serves.
    List,
    /// Create a database (its roles are copied from the current one).
    Create { name: String },
    /// Drop a database and its files.
    Drop {
        name: String,
        /// Confirm without asking.
        #[arg(long)]
        yes: bool,
    },
}

impl DatabaseCommand {
    pub fn call(&self) -> CliResult<Call> {
        Ok(match self {
            DatabaseCommand::List => Call::get("/v1/admin/databases"),
            DatabaseCommand::Create { name } => {
                Call::post("/v1/admin/databases", json!({ "name": name }))
            }
            DatabaseCommand::Drop { name, .. } => {
                Call::delete(format!("/v1/admin/databases/{}", encode(name)))
            }
        })
    }
}

/// `spyd api METHOD PATH [--body JSON]`: any endpoint.
#[derive(Args, Debug, Clone)]
pub struct RawCall {
    /// GET, POST, PUT, or DELETE.
    pub method: String,
    /// The path, such as `/v1/stats`.
    pub path: String,
    #[command(flatten)]
    pub body: BodyArg,
}

impl RawCall {
    pub fn call(&self) -> CliResult<Call> {
        let method = match self.method.to_ascii_uppercase().as_str() {
            "GET" => "GET",
            "POST" => "POST",
            "PUT" => "PUT",
            "DELETE" => "DELETE",
            other => {
                return Err(CliError::Usage(format!(
                    "`{other}` is not GET, POST, PUT, or DELETE"
                )));
            }
        };
        if !self.path.starts_with('/') {
            return Err(CliError::Usage("the path starts with `/`".to_owned()));
        }
        Ok(Call {
            method,
            path: self.path.clone(),
            body: self.body.body.as_deref().map(read_json).transpose()?,
        })
    }
}
