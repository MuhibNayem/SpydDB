//! `X-Spyd-Cluster`: browse a linked cluster through this server.
//!
//! The Studio talks only to its own server; a request with
//! `X-Spyd-Cluster: <link>` is forwarded to that link's seeds. Remote tokens
//! and private CA certificates stay on the server.
//!
//! * Only an exact list of Studio routes is forwarded. Sign-in, health,
//!   catalog replication, security apply, and streams never are.
//! * By default the caller's own bearer token is forwarded, so the remote
//!   cluster applies that person's roles, row policies, and audit identity.
//!   A link in `link_token` mode uses its own credential instead, and only
//!   cluster administrators may use it.
//! * The forwarded request carries `X-Spyd-Proxy-Hop: 1` and never the
//!   cluster header, so a request cannot be proxied twice; a request that
//!   arrives with both headers is refused.
//! * A remote `401` becomes `502 remote_cluster_unauthorized`, so a bad
//!   remote credential never signs the operator out of this server.
//! * At most `max_cluster_proxy_requests` run at once; more get `503`.

use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use serde_json::json;
use spyd_query::security::Session;
use spyd_query::sharding::{LinkAuthMode, ShardCatalog};

use crate::cluster::{caller_bearer_token, is_cluster_admin, link_outbound_options};
use crate::http::{HttpContext, HttpRequest, HttpResponse, error_response};

pub(crate) const CLUSTER_HEADER: &str = "x-spyd-cluster";
pub(crate) const HOP_HEADER: &str = "X-Spyd-Proxy-Hop";

/// Routes a Studio may reach on a linked cluster, as (method, path, prefix?).
/// Every prefix entry ends with `/` so it cannot match sibling path segments.
const ALLOWED: &[(&str, &str, bool)] = &[
    ("GET", "/v1/session", false),
    ("GET", "/v1/catalog", false),
    ("GET", "/v1/stats", false),
    ("POST", "/v1/query", false),
    ("POST", "/v1/search", false),
    ("POST", "/v1/suggest", false),
    ("POST", "/v1/cancel/", true),
    ("GET", "/v1/apm/", true),
    ("POST", "/v1/apm/errors/", true),
    ("POST", "/v1/apm/synthetics", false),
    ("POST", "/v1/apm/synthetics/", true),
    ("DELETE", "/v1/apm/synthetics/", true),
    ("GET", "/v1/alerts/", true),
    ("POST", "/v1/alerts/", true),
    ("PUT", "/v1/alerts/", true),
    ("DELETE", "/v1/alerts/", true),
    ("GET", "/v1/slos", false),
    ("GET", "/v1/slos/", true),
    ("GET", "/v1/replication/status", false),
    ("GET", "/v1/admin/databases", false),
    ("GET", "/v1/admin/backups", false),
    ("GET", "/v1/admin/audit/verify", false),
    ("GET", "/v1/admin/audit/events", false),
    ("GET", "/v1/admin/identities", false),
    ("GET", "/v1/cluster/topology", false),
    ("GET", "/v1/cluster/raft/groups", false),
    ("GET", "/v1/cluster/ccr", false),
    ("GET", "/v1/cluster/ccr/conflicts", false),
    ("GET", "/v1/cluster/security/sync", false),
    ("PUT", "/v1/cluster/security/sync", false),
];

fn allowed(method: &str, path: &str) -> bool {
    // A path with a dot segment, a doubled slash, a backslash, or encoded
    // dot/slash/NUL escapes is never forwarded, so the allowlist cannot be
    // stepped around even if an upstream normalizes percent-encoding.
    if path.contains("/../")
        || path.contains("/./")
        || path.contains("//")
        || path.contains('\\')
        || path.ends_with("/..")
        || path.ends_with("/.")
    {
        return false;
    }
    let lower = path.to_ascii_lowercase();
    if lower.contains("%2e")
        || lower.contains("%2f")
        || lower.contains("%5c")
        || lower.contains("%00")
    {
        return false;
    }
    ALLOWED.iter().any(|(m, p, prefix)| {
        *m == method
            && if *prefix {
                path.starts_with(p)
            } else {
                path == *p
            }
    })
}

/// Forward `request` to the linked cluster `cluster`.
pub(crate) fn forward(
    request: &HttpRequest,
    session: &Session,
    cluster: &str,
    context: &HttpContext,
    request_id: &str,
) -> HttpResponse {
    if request.header(HOP_HEADER).is_some() {
        return error_response(
            400,
            "proxy_loop_detected",
            "a proxied request cannot be proxied again",
            Some(request_id),
            None,
        );
    }
    if !allowed(&request.method, &request.path) {
        return error_response(
            403,
            "route_not_proxied",
            "this route is not available on a linked cluster",
            Some(request_id),
            None,
        );
    }
    let database = context.databases.default_database();
    let catalog = match ShardCatalog::load(database.engine()) {
        Ok(catalog) => catalog,
        Err(error) => {
            return error_response(
                500,
                "shard_catalog_error",
                &error.to_string(),
                Some(request_id),
                None,
            );
        }
    };
    let Some(link) = catalog.links.get(cluster) else {
        return error_response(
            404,
            "unknown_cluster",
            &format!("no linked cluster `{cluster}`"),
            Some(request_id),
            None,
        );
    };
    let bearer = match link.auth_mode {
        LinkAuthMode::CallerToken => match caller_bearer_token(request) {
            Some(token) => token,
            None => {
                return error_response(
                    401,
                    "unauthorized",
                    "a bearer token is required",
                    Some(request_id),
                    None,
                );
            }
        },
        LinkAuthMode::LinkToken => {
            if !is_cluster_admin(session) {
                return error_response(
                    403,
                    "forbidden",
                    "this cluster is browsed with its link credential, which needs cluster administration",
                    Some(request_id),
                    None,
                );
            }
            if link.auth_token.is_empty() {
                return error_response(
                    502,
                    "link_misconfigured",
                    "this link uses link_token mode but has no auth_token configured",
                    Some(request_id),
                    None,
                );
            }
            link.auth_token.clone()
        }
    };
    let options = match link_outbound_options(Some(&context.cluster_runtime), link) {
        Ok(options) => options,
        Err(message) => {
            return error_response(502, "link_misconfigured", &message, Some(request_id), None);
        }
    };

    // Bound concurrent forwarding so a slow remote cannot exhaust workers.
    let limit = context.configuration.read().max_cluster_proxy_requests;
    let inflight = &context.cluster_runtime.proxy_inflight;
    if inflight.fetch_add(1, Ordering::AcqRel) >= limit {
        inflight.fetch_sub(1, Ordering::AcqRel);
        return error_response(
            503,
            "proxy_busy",
            "too many requests to linked clusters right now",
            Some(request_id),
            None,
        );
    }
    struct Release<'a>(&'a std::sync::atomic::AtomicUsize);
    impl Drop for Release<'_> {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::AcqRel);
        }
    }
    let _release = Release(inflight);

    let authorization = format!("Bearer {bearer}");
    let mut headers: Vec<(&str, &str)> = vec![("Authorization", &authorization), (HOP_HEADER, "1")];
    if let Some(content_type) = request.header("content-type") {
        headers.push(("Content-Type", content_type));
    }
    if let Some(database) = request.header("x-spyd-database") {
        headers.push(("X-Spyd-Database", database));
    }
    let target = if request.query.is_empty() {
        request.path.clone()
    } else {
        format!("{}?{}", request.path, request.query)
    };
    let body = (!request.body.is_empty()).then_some(request.body.as_slice());
    let timeout = context
        .configuration
        .read()
        .http_request_timeout
        .min(Duration::from_secs(120));
    let deadline = Instant::now() + timeout;
    let seeds = context
        .cluster_runtime
        .seed_health
        .lock()
        .ordered_seeds(link);
    let mut last = String::from("the link has no seeds");
    for seed in seeds {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            last = "timed out reaching linked cluster".to_owned();
            break;
        }
        let url = format!("{}{}", seed.trim_end_matches('/'), target);
        match crate::outbound::send_http_with(
            &url,
            &request.method,
            &headers,
            body,
            remaining,
            &options,
        ) {
            Ok(response) => {
                context
                    .cluster_runtime
                    .seed_health
                    .lock()
                    .record_success(&link.name, &seed);
                tracing::info!(
                    user = %session.user(),
                    cluster = %cluster,
                    method = %request.method,
                    path = %request.path,
                    status = response.status,
                    "proxied a request to a linked cluster"
                );
                if response.status == 401 {
                    return HttpResponse::json_value(
                        502,
                        &json!({
                            "error": {
                                "code": "remote_cluster_unauthorized",
                                "message": format!("the linked cluster `{cluster}` did not accept the credential"),
                                "cluster": cluster,
                            },
                            "request_id": request_id,
                        }),
                    );
                }
                if response.status == 204 {
                    return HttpResponse::json(204, Vec::new());
                }
                let json = response
                    .content_type
                    .as_deref()
                    .is_none_or(|kind| kind.to_ascii_lowercase().starts_with("application/json"));
                if !json {
                    return error_response(
                        502,
                        "unexpected_content",
                        "the linked cluster answered with a non-JSON body",
                        Some(request_id),
                        None,
                    );
                }
                return HttpResponse::json(response.status, response.body);
            }
            Err(message) => {
                context.cluster_runtime.seed_health.lock().record_failure(
                    &link.name,
                    &seed,
                    message.clone(),
                );
                last = message;
            }
        }
    }
    error_response(
        502,
        "remote_cluster_unreachable",
        &format!("`{cluster}` could not be reached: {last}"),
        Some(request_id),
        None,
    )
}

#[cfg(test)]
mod tests {
    use super::allowed;

    #[test]
    fn only_listed_routes_are_forwarded() {
        assert!(allowed("POST", "/v1/query"));
        assert!(allowed("GET", "/v1/apm/services"));
        assert!(allowed("POST", "/v1/cancel/12"));
        assert!(allowed("GET", "/v1/slos"));
        assert!(allowed("GET", "/v1/slos/checkout"));
        assert!(allowed("POST", "/v1/apm/synthetics"));
        assert!(allowed("POST", "/v1/apm/synthetics/42/run"));
        for (method, path) in [
            ("POST", "/v1/auth/login"),
            ("GET", "/v1/health"),
            ("GET", "/v1/cluster/catalog/sync"),
            ("POST", "/v1/cluster/security/apply"),
            ("GET", "/v1/cluster/telemetry/stream"),
            ("GET", "/v1/cluster/fleet"),
            ("DELETE", "/v1/query"),
            ("GET", "/v1/apm/../cluster/catalog/sync"),
            ("GET", "/v1/apm/%2e%2e/cluster/catalog/sync"),
            ("GET", "/v1/apm/%2E%2E/cluster/catalog/sync"),
            ("GET", "/v1/apm/services%2f..%2fhealth"),
            ("GET", "/v1/apm/services%5c.."),
            ("GET", "/v1/apm/services\\.."),
            ("GET", "/v1/apm/."),
            ("GET", "/v1/apm//x"),
            ("GET", "/v1/slos-admin"),
            ("POST", "/v1/apm/synthetics-evil"),
            ("POST", "/v1/cluster/links"),
        ] {
            assert!(!allowed(method, path), "{method} {path}");
        }
    }
}
