//! Live network WAL streaming and split-brain fencing HTTP API.

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as B64;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::json;
use spyd_query::security::Session;
use spyd_query::{
    Database, FencingState, FollowerPolicy, ReplicaRole, StreamingReplicaFollower, WalStreamBatch,
    WalStreamFrame, WalStreamSource, fence_local_node, load_fencing_state, promote_replica_fenced,
    renew_primary_lease, save_fencing_state,
};

use crate::apm_api::parse_query_map;
use crate::cluster::{caller_bearer_token, require_cluster_admin};
use crate::http::{HttpContext, HttpRequest, HttpResponse, error_response, is_json};
use crate::outbound::send_http;

const STREAM_HTTP_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone)]
struct FollowTarget {
    primary_url: String,
    auth_token: Option<String>,
}

#[derive(Default)]
struct ReplicationManagerInner {
    follower: Option<StreamingReplicaFollower>,
    target: Option<FollowTarget>,
}

/// Manages the active streaming WAL follower and observed primary lease/epoch.
pub(crate) struct ReplicationManager {
    inner: Mutex<ReplicationManagerInner>,
    observed_primary_lease_until_us: Arc<AtomicI64>,
    observed_primary_epoch: Arc<AtomicU64>,
}

impl Default for ReplicationManager {
    fn default() -> Self {
        Self {
            inner: Mutex::new(ReplicationManagerInner::default()),
            observed_primary_lease_until_us: Arc::new(AtomicI64::new(0)),
            observed_primary_epoch: Arc::new(AtomicU64::new(0)),
        }
    }
}

impl ReplicationManager {
    pub(crate) fn stop_follower(&self) {
        let old = self.inner.lock().follower.take();
        drop(old);
    }

    pub(crate) fn observed_epoch(&self) -> u64 {
        self.observed_primary_epoch.load(Ordering::Acquire)
    }

    pub(crate) fn observed_lease_until_us(&self) -> i64 {
        self.observed_primary_lease_until_us.load(Ordering::Acquire)
    }

    pub(crate) fn follower_status(&self) -> Option<spyd_query::StreamingFollowerStatus> {
        self.inner
            .lock()
            .follower
            .as_ref()
            .map(StreamingReplicaFollower::status)
    }
}

impl Drop for ReplicationManager {
    fn drop(&mut self) {
        self.stop_follower();
    }
}

/// Reject mutating requests when the local primary has been fenced at a newer epoch.
pub(crate) fn ensure_not_fenced(
    database: &Database,
    request_id: &str,
) -> std::result::Result<(), HttpResponse> {
    match load_fencing_state(database.engine()) {
        Ok(state) if state.role == ReplicaRole::Fenced => Err(error_response(
            503,
            "primary_fenced",
            &format!(
                "primary is fenced at epoch {} (fenced_by: {})",
                state.fencing_epoch,
                state.fenced_by.as_deref().unwrap_or("unknown")
            ),
            Some(request_id),
            None,
        )),
        Ok(_) => Ok(()),
        Err(err) => Err(error_response(
            500,
            "fencing_state_error",
            &err.to_string(),
            Some(request_id),
            None,
        )),
    }
}

#[derive(Serialize, Deserialize)]
struct WireWalFrame {
    lsn: u64,
    crc32c: u32,
    record_b64: String,
}

#[derive(Serialize, Deserialize)]
struct WireWalStreamResponse {
    primary_head_lsn: u64,
    first_lsn: u64,
    last_lsn: u64,
    gap_exceeded: bool,
    fencing_epoch: u64,
    primary_lease_until_us: i64,
    frames: Vec<WireWalFrame>,
}

struct HttpWalStreamSource {
    primary_url: String,
    auth_token: Option<String>,
    observed_lease_until_us: Arc<AtomicI64>,
    observed_epoch: Arc<AtomicU64>,
}

impl WalStreamSource for HttpWalStreamSource {
    fn fetch_batch(
        &self,
        from_lsn_exclusive: u64,
        max_frames: usize,
        _max_bytes: usize,
    ) -> spyd_core::SpydResult<WalStreamBatch> {
        let base = self.primary_url.trim_end_matches('/');
        let url = format!(
            "{base}/v1/replication/wal/stream?from_lsn={from_lsn_exclusive}&max_frames={max_frames}&wait_ms=100"
        );
        let mut headers = Vec::new();
        let auth_hdr;
        if let Some(tok) = &self.auth_token {
            auth_hdr = format!("Bearer {tok}");
            headers.push(("Authorization", auth_hdr.as_str()));
        }
        let resp = send_http(&url, "GET", &headers, None, STREAM_HTTP_TIMEOUT)
            .map_err(|e| spyd_core::SpydError::Internal(format!("WAL stream GET `{url}`: {e}")))?;
        if resp.status >= 400 {
            let msg = String::from_utf8_lossy(&resp.body);
            return Err(spyd_core::SpydError::Internal(format!(
                "WAL stream status {}: {msg}",
                resp.status
            )));
        }
        let wire: WireWalStreamResponse = serde_json::from_slice(&resp.body)
            .map_err(|e| spyd_core::SpydError::Internal(format!("invalid WAL stream JSON: {e}")))?;
        self.observed_lease_until_us
            .store(wire.primary_lease_until_us, Ordering::Release);
        self.observed_epoch
            .fetch_max(wire.fencing_epoch, Ordering::AcqRel);
        let mut frames = Vec::with_capacity(wire.frames.len());
        for wf in wire.frames {
            let record_bytes = B64.decode(wf.record_b64.as_bytes()).map_err(|e| {
                spyd_core::SpydError::Corruption(format!("invalid WAL frame base64: {e}"))
            })?;
            frames.push(WalStreamFrame {
                lsn: wf.lsn,
                crc32c: wf.crc32c,
                record_bytes,
            });
        }
        Ok(WalStreamBatch {
            primary_head_lsn: wire.primary_head_lsn,
            first_lsn: wire.first_lsn,
            last_lsn: wire.last_lsn,
            gap_exceeded: wire.gap_exceeded,
            frames,
        })
    }
}

/// `GET /v1/replication/wal/stream?from_lsn=N&max_frames=M&wait_ms=W`
pub(crate) fn wal_stream(
    request: &HttpRequest,
    session: &Session,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(resp) = require_cluster_admin(session, request_id) {
        return resp;
    }
    let params = parse_query_map(&request.query);
    let from_lsn = params
        .get("from_lsn")
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0);
    let max_frames = params
        .get("max_frames")
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(512)
        .clamp(1, 4_096);
    let wait_ms = params
        .get("wait_ms")
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0)
        .min(5_000);

    let deadline = Instant::now() + Duration::from_millis(wait_ms);
    let batch = loop {
        match database.read_wal_frames(from_lsn, max_frames, 4 * 1024 * 1024) {
            Ok(b) => {
                if !b.frames.is_empty() || b.gap_exceeded || Instant::now() >= deadline {
                    break b;
                }
                std::thread::sleep(Duration::from_millis(20));
            }
            Err(e) => {
                return error_response(
                    500,
                    "wal_stream_failed",
                    &e.to_string(),
                    Some(request_id),
                    None,
                );
            }
        }
    };
    let fencing = match load_fencing_state(database.engine()) {
        Ok(f) => f,
        Err(e) => {
            return error_response(
                500,
                "fencing_state_error",
                &e.to_string(),
                Some(request_id),
                None,
            );
        }
    };
    let frames = batch
        .frames
        .into_iter()
        .map(|f| WireWalFrame {
            lsn: f.lsn,
            crc32c: f.crc32c,
            record_b64: B64.encode(&f.record_bytes),
        })
        .collect();
    HttpResponse::json_value(
        200,
        &WireWalStreamResponse {
            primary_head_lsn: batch.primary_head_lsn,
            first_lsn: batch.first_lsn,
            last_lsn: batch.last_lsn,
            gap_exceeded: batch.gap_exceeded,
            fencing_epoch: fencing.fencing_epoch,
            primary_lease_until_us: fencing.lease_until_us,
            frames,
        },
    )
}

/// `GET /v1/replication/status`
pub(crate) fn status(
    session: &Session,
    context: &HttpContext,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(resp) = require_cluster_admin(session, request_id) {
        return resp;
    }
    let fencing = match load_fencing_state(database.engine()) {
        Ok(f) => f,
        Err(e) => {
            return error_response(
                500,
                "fencing_state_error",
                &e.to_string(),
                Some(request_id),
                None,
            );
        }
    };
    let follower_status = context
        .replication_mgr
        .inner
        .lock()
        .follower
        .as_ref()
        .map(StreamingReplicaFollower::status);
    let observed_lease = context
        .replication_mgr
        .observed_primary_lease_until_us
        .load(Ordering::Acquire);
    let observed_epoch = context
        .replication_mgr
        .observed_primary_epoch
        .load(Ordering::Acquire);
    HttpResponse::json_value(
        200,
        &json!({
            "fencing": fencing,
            "local_head_lsn": database.last_lsn(),
            "replica_applied_lsn": database.replica_applied_lsn(),
            "observed_primary_lease_until_us": observed_lease,
            "observed_primary_epoch": observed_epoch,
            "follower": follower_status,
        }),
    )
}

#[derive(Deserialize)]
struct FollowInput {
    primary_url: String,
    #[serde(default)]
    auth_token: Option<String>,
    #[serde(default)]
    interval_ms: Option<u64>,
}

/// `POST /v1/replication/follow`
pub(crate) fn follow(
    request: &HttpRequest,
    session: &Session,
    context: &HttpContext,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(resp) = require_cluster_admin(session, request_id) {
        return resp;
    }
    if !is_json(request.header("content-type")) {
        return error_response(
            415,
            "unsupported_media_type",
            "the body must be application/json",
            Some(request_id),
            None,
        );
    }
    let input: FollowInput = match serde_json::from_slice(&request.body) {
        Ok(v) => v,
        Err(e) => {
            return error_response(400, "invalid_json", &e.to_string(), Some(request_id), None);
        }
    };
    if !input.primary_url.starts_with("http://") && !input.primary_url.starts_with("https://") {
        return error_response(
            400,
            "invalid_url",
            "primary_url must be http:// or https://",
            Some(request_id),
            None,
        );
    }
    let tok = input.auth_token.or_else(|| caller_bearer_token(request));
    let interval_ms = input.interval_ms.unwrap_or(50).clamp(10, 10_000);

    context.replication_mgr.stop_follower();
    let cur = load_fencing_state(database.engine()).unwrap_or_default();
    let standby_state = FencingState {
        role: ReplicaRole::Standby,
        fencing_epoch: cur.fencing_epoch.max(1),
        primary_node_id: input.primary_url.clone(),
        lease_until_us: cur.lease_until_us,
        fenced_by: None,
        updated_us: chrono::Utc::now().timestamp_micros(),
    };
    if let Err(e) = save_fencing_state(database.engine(), &standby_state) {
        return error_response(
            500,
            "fencing_state_error",
            &e.to_string(),
            Some(request_id),
            None,
        );
    }

    let source = Arc::new(HttpWalStreamSource {
        primary_url: input.primary_url.clone(),
        auth_token: tok.clone(),
        observed_lease_until_us: Arc::clone(
            &context.replication_mgr.observed_primary_lease_until_us,
        ),
        observed_epoch: Arc::clone(&context.replication_mgr.observed_primary_epoch),
    });
    let follower = match StreamingReplicaFollower::start(
        Arc::clone(database),
        input.primary_url.clone(),
        source,
        Duration::from_millis(interval_ms),
        FollowerPolicy::default(),
    ) {
        Ok(f) => f,
        Err(e) => {
            return error_response(
                500,
                "follow_start_failed",
                &e.to_string(),
                Some(request_id),
                None,
            );
        }
    };
    let st = follower.status();
    {
        let mut guard = context.replication_mgr.inner.lock();
        guard.follower = Some(follower);
        guard.target = Some(FollowTarget {
            primary_url: input.primary_url,
            auth_token: tok,
        });
    }
    HttpResponse::json_value(
        200,
        &json!({
            "following": true,
            "fencing": standby_state,
            "follower": st,
        }),
    )
}

#[derive(Deserialize)]
struct FenceInput {
    epoch: u64,
    #[serde(default)]
    fenced_by: Option<String>,
}

/// `POST /v1/replication/fence`
pub(crate) fn fence(
    request: &HttpRequest,
    session: &Session,
    context: &HttpContext,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(resp) = require_cluster_admin(session, request_id) {
        return resp;
    }
    if !is_json(request.header("content-type")) {
        return error_response(
            415,
            "unsupported_media_type",
            "the body must be application/json",
            Some(request_id),
            None,
        );
    }
    let input: FenceInput = match serde_json::from_slice(&request.body) {
        Ok(v) => v,
        Err(e) => {
            return error_response(400, "invalid_json", &e.to_string(), Some(request_id), None);
        }
    };
    context.replication_mgr.stop_follower();
    let by = input.fenced_by.unwrap_or_else(|| session.user().to_owned());
    match fence_local_node(database.engine(), input.epoch, &by) {
        Ok(state) => HttpResponse::json_value(200, &json!({ "fenced": true, "state": state })),
        Err(e) => {
            let msg = e.to_string();
            let (status, code) = if msg.contains("stale_epoch") {
                (409, "stale_epoch")
            } else {
                (500, "fence_failed")
            };
            error_response(status, code, &msg, Some(request_id), None)
        }
    }
}

#[derive(Deserialize, Default)]
struct PromoteInput {
    #[serde(default)]
    primary_url: Option<String>,
    #[serde(default)]
    node_id: Option<String>,
    #[serde(default)]
    auth_token: Option<String>,
    #[serde(default)]
    lease_ttl_ms: Option<u64>,
}

/// Remote fencing helper exposed for both replication promotion and cross-site DR failover.
pub(crate) fn remote_fence_url(
    target_base_url: &str,
    auth_token: Option<&str>,
    epoch: u64,
    fenced_by: &str,
) -> std::result::Result<(), String> {
    let url = format!(
        "{}/v1/replication/fence",
        target_base_url.trim_end_matches('/')
    );
    let payload = serde_json::to_vec(&json!({
        "epoch": epoch,
        "fenced_by": fenced_by,
    }))
    .map_err(|e| e.to_string())?;
    let mut headers = vec![("Content-Type", "application/json")];
    let auth_hdr;
    if let Some(tok) = auth_token {
        auth_hdr = format!("Bearer {tok}");
        headers.push(("Authorization", auth_hdr.as_str()));
    }
    let resp = send_http(
        &url,
        "POST",
        &headers,
        Some(&payload),
        Duration::from_secs(4),
    )?;
    if resp.status >= 400 {
        return Err(format!(
            "remote fence returned {}: {}",
            resp.status,
            String::from_utf8_lossy(&resp.body)
        ));
    }
    Ok(())
}

/// `POST /v1/replication/promote`
pub(crate) fn promote(
    request: &HttpRequest,
    session: &Session,
    context: &HttpContext,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(resp) = require_cluster_admin(session, request_id) {
        return resp;
    }
    let input: PromoteInput = if request.body.is_empty() {
        PromoteInput::default()
    } else {
        if !is_json(request.header("content-type")) {
            return error_response(
                415,
                "unsupported_media_type",
                "the body must be application/json",
                Some(request_id),
                None,
            );
        }
        match serde_json::from_slice(&request.body) {
            Ok(v) => v,
            Err(e) => {
                return error_response(400, "invalid_json", &e.to_string(), Some(request_id), None);
            }
        }
    };

    let saved_target = context.replication_mgr.inner.lock().target.clone();
    let primary_url = input
        .primary_url
        .or_else(|| saved_target.as_ref().map(|t| t.primary_url.clone()));
    let tok = input
        .auth_token
        .or_else(|| saved_target.as_ref().and_then(|t| t.auth_token.clone()))
        .or_else(|| caller_bearer_token(request));
    let new_primary_id = input
        .node_id
        .unwrap_or_else(|| "promoted-primary".to_owned());
    let lease_ttl_ms = input.lease_ttl_ms.unwrap_or(10_000).max(50);
    let observed_lease = context
        .replication_mgr
        .observed_primary_lease_until_us
        .load(Ordering::Acquire);
    let observed_epoch = context
        .replication_mgr
        .observed_primary_epoch
        .load(Ordering::Acquire);
    let observed_opt = (observed_lease > 0).then_some(observed_lease);

    let result = promote_replica_fenced(
        database.engine(),
        &new_primary_id,
        lease_ttl_ms,
        observed_epoch,
        observed_opt,
        |new_epoch| match primary_url.as_deref() {
            Some(url) => remote_fence_url(url, tok.as_deref(), new_epoch, &new_primary_id)
                .map_err(spyd_core::SpydError::Internal),
            None => Err(spyd_core::SpydError::Internal(
                "no primary_url configured for active fence".to_owned(),
            )),
        },
    );
    match result {
        Ok(state) => {
            context.replication_mgr.stop_follower();
            HttpResponse::json_value(200, &json!({ "promoted": true, "state": state }))
        }
        Err(e) => {
            let msg = e.to_string();
            let (status, code) = if msg.contains("split_brain_risk") {
                (409, "split_brain_risk")
            } else {
                (500, "promote_failed")
            };
            error_response(status, code, &msg, Some(request_id), None)
        }
    }
}

#[derive(Deserialize)]
struct LeaseRenewInput {
    #[serde(default)]
    node_id: Option<String>,
    lease_ttl_ms: u64,
}

/// `POST /v1/replication/lease/renew`
pub(crate) fn renew_lease(
    request: &HttpRequest,
    session: &Session,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(resp) = require_cluster_admin(session, request_id) {
        return resp;
    }
    if !is_json(request.header("content-type")) {
        return error_response(
            415,
            "unsupported_media_type",
            "the body must be application/json",
            Some(request_id),
            None,
        );
    }
    let input: LeaseRenewInput = match serde_json::from_slice(&request.body) {
        Ok(v) => v,
        Err(e) => {
            return error_response(400, "invalid_json", &e.to_string(), Some(request_id), None);
        }
    };
    let node_id = input.node_id.unwrap_or_else(|| "local".to_owned());
    match renew_primary_lease(database.engine(), &node_id, input.lease_ttl_ms.max(10)) {
        Ok(state) => HttpResponse::json_value(200, &json!({ "renewed": true, "state": state })),
        Err(e) => {
            let msg = e.to_string();
            let (status, code) = if msg.contains("primary_fenced") {
                (503, "primary_fenced")
            } else {
                (500, "lease_renew_failed")
            };
            error_response(status, code, &msg, Some(request_id), None)
        }
    }
}
