//! End-to-end integration tests for Phase 3: SpydQL threshold rules (`ok -> pending
//! -> firing -> resolved`, `for_secs`, silencing), MAD/z-score ML anomaly detection,
//! multi-window SLO error budgets & burn-rate alerts, HMAC-SHA256 webhook signing,
//! Slack Block Kit formatting, PagerDuty Events v2 payloads, and secret redaction.

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use hmac::{Hmac, Mac};
use serde_json::{Value as JsonValue, json};
use sha2::Sha256;
use spyd_core::config::{NetworkConfig, SpydConfig};
use spyd_query::Database;
use spyd_server::{ClientIdentity, Server, ServerConfig, ServerHandle};
use tempfile::TempDir;

type HmacSha256 = Hmac<Sha256>;

fn engine(dir: &Path) -> SpydConfig {
    let mut cfg = SpydConfig::default();
    cfg.storage.data_dir = dir.join("store");
    cfg.network = NetworkConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        max_connections: 32,
        ..NetworkConfig::default()
    };
    cfg
}

fn start_server(dir: &Path) -> ServerHandle {
    let db = Database::open(&engine(dir)).unwrap();
    db.execute("create role admin { grant all on database(*) grant all on system(*) }")
        .unwrap();
    db.execute("create role viewer { grant select on database(*) }")
        .unwrap();
    let cfg = ServerConfig {
        http_bind: Some("127.0.0.1:0".to_owned()),
        tokens: vec![
            ClientIdentity {
                token: "admin-tok".to_owned(),
                user: "admin".to_owned(),
                roles: vec!["admin".to_owned()],
                tenant: None,
                attributes: Default::default(),
            },
            ClientIdentity {
                token: "viewer-tok".to_owned(),
                user: "viewer".to_owned(),
                roles: vec!["viewer".to_owned()],
                tenant: None,
                attributes: Default::default(),
            },
        ],
        ..ServerConfig::default()
    };
    Server::start(Arc::new(db), engine(dir), cfg).unwrap()
}

struct HttpResp {
    status: u16,
    body: Vec<u8>,
}

impl HttpResp {
    fn json(&self) -> JsonValue {
        serde_json::from_slice(&self.body).unwrap_or_else(|e| {
            panic!(
                "response status={} is not JSON ({e}): {}",
                self.status,
                String::from_utf8_lossy(&self.body)
            )
        })
    }
}

fn http_req(
    addr: SocketAddr,
    method: &str,
    path: &str,
    token: Option<&str>,
    body: Option<&JsonValue>,
) -> HttpResp {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let payload = body
        .map(|v| serde_json::to_vec(v).unwrap())
        .unwrap_or_default();
    let mut hdr = format!("{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n");
    if let Some(tok) = token {
        hdr.push_str(&format!("Authorization: Bearer {tok}\r\n"));
    }
    if body.is_some() {
        hdr.push_str("Content-Type: application/json\r\n");
        hdr.push_str(&format!("Content-Length: {}\r\n", payload.len()));
    }
    hdr.push_str("\r\n");
    stream.write_all(hdr.as_bytes()).unwrap();
    if !payload.is_empty() {
        stream.write_all(&payload).unwrap();
    }
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).unwrap();
    let sep = raw.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    let head = String::from_utf8_lossy(&raw[..sep]);
    let status = head
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse::<u16>()
        .unwrap();
    HttpResp {
        status,
        body: raw[sep + 4..].to_vec(),
    }
}

#[derive(Clone, Debug)]
struct CapturedReq {
    path: String,
    headers: HashMap<String, String>,
    raw_body: Vec<u8>,
}

impl CapturedReq {
    fn json(&self) -> JsonValue {
        serde_json::from_slice(&self.raw_body).unwrap()
    }
}

fn start_mock_receiver() -> (SocketAddr, Arc<Mutex<Vec<CapturedReq>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let captured = Arc::new(Mutex::new(Vec::new()));
    let store = Arc::clone(&captured);
    thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let mut stream = stream;
            let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
            let mut buf = Vec::new();
            let mut tmp = [0u8; 4096];
            loop {
                match stream.read(&mut tmp) {
                    Ok(0) => break,
                    Ok(n) => {
                        buf.extend_from_slice(&tmp[..n]);
                        if let Some(sep) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            let head = String::from_utf8_lossy(&buf[..sep]);
                            let cl = head
                                .lines()
                                .find_map(|l| {
                                    let (k, v) = l.split_once(':')?;
                                    if k.trim().eq_ignore_ascii_case("content-length") {
                                        v.trim().parse::<usize>().ok()
                                    } else {
                                        None
                                    }
                                })
                                .unwrap_or(0);
                            if buf.len() >= sep + 4 + cl {
                                break;
                            }
                        }
                    }
                    Err(_) => break,
                }
            }
            if let Some(sep) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                let head = String::from_utf8_lossy(&buf[..sep]);
                let first_line = head.lines().next().unwrap_or("");
                let path = first_line
                    .split_whitespace()
                    .nth(1)
                    .unwrap_or("/")
                    .to_owned();
                let mut headers = HashMap::new();
                for line in head.lines().skip(1) {
                    if let Some((k, v)) = line.split_once(':') {
                        headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_owned());
                    }
                }
                let raw_body = buf[sep + 4..].to_vec();
                store.lock().unwrap().push(CapturedReq {
                    path,
                    headers,
                    raw_body,
                });
            }
            let _ = stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok");
        }
    });
    (addr, captured)
}

#[test]
fn alerting_threshold_ml_slo_and_signed_connectors() {
    let dir = TempDir::new().unwrap();
    let srv = start_server(dir.path());
    let addr = srv.http_address().unwrap();
    let (mock_addr, captured) = start_mock_receiver();

    // 1. Auth guard + Channel secret redaction
    assert_eq!(
        http_req(addr, "GET", "/v1/alerts/channels", Some("viewer-tok"), None).status,
        403
    );

    let wh_id = http_req(
        addr,
        "POST",
        "/v1/alerts/channels",
        Some("admin-tok"),
        Some(&json!({
            "name": "ops-webhook",
            "kind": "webhook",
            "target_url": format!("http://{mock_addr}/webhook"),
            "secret": "whsec-test-123"
        })),
    )
    .json()["id"]
        .as_u64()
        .unwrap();

    let slack_id = http_req(
        addr,
        "POST",
        "/v1/alerts/channels",
        Some("admin-tok"),
        Some(&json!({
            "name": "ops-slack",
            "kind": "slack",
            "target_url": format!("http://{mock_addr}/slack")
        })),
    )
    .json()["id"]
        .as_u64()
        .unwrap();

    let pd_id = http_req(
        addr,
        "POST",
        "/v1/alerts/channels",
        Some("admin-tok"),
        Some(&json!({
            "name": "ops-pd",
            "kind": "pagerduty",
            "target_url": format!("http://{mock_addr}/pagerduty"),
            "routing_key": "pd-key-999"
        })),
    )
    .json()["id"]
        .as_u64()
        .unwrap();

    let ch_list = http_req(addr, "GET", "/v1/alerts/channels", Some("admin-tok"), None);
    assert_eq!(ch_list.status, 200);
    let ch_text = String::from_utf8_lossy(&ch_list.body);
    assert!(!ch_text.contains("whsec-test-123") && !ch_text.contains("pd-key-999"));
    assert_eq!(ch_list.json()["channels"][0]["has_secret"], true);
    assert_eq!(ch_list.json()["channels"][2]["has_routing_key"], true);

    // 2. Threshold rule lifecycle: ok -> pending (for_secs=1) -> firing -> resolved
    assert_eq!(
        http_req(
            addr,
            "POST",
            "/v1/query",
            Some("admin-tok"),
            Some(&json!({
                "sql": "create collection if not exists app_metrics { id: u64 primary auto_increment, metric: f64 not_null, ts: i64 not_null }"
            })),
        )
        .status,
        200
    );
    assert_eq!(
        http_req(
            addr,
            "POST",
            "/v1/query",
            Some("admin-tok"),
            Some(&json!({
                "sql": "app_metrics | insert { metric: 95.0, ts: 1 }"
            })),
        )
        .status,
        200
    );

    let rule_thresh_id = http_req(
        addr,
        "POST",
        "/v1/alerts/rules",
        Some("admin-tok"),
        Some(&json!({
            "name": "high-cpu",
            "rule_kind": "spydql_threshold",
            "query": "app_metrics | pick metric | take 1",
            "metric_column": "metric",
            "comparator": "gt",
            "threshold": 80.0,
            "for_secs": 1,
            "severity": "critical",
            "channel_ids": [wh_id, slack_id, pd_id]
        })),
    )
    .json()["id"]
        .as_u64()
        .unwrap();

    // First eval -> pending (0 deliveries)
    let ev1 = http_req(addr, "POST", "/v1/alerts/evaluate", Some("admin-tok"), None).json();
    assert_eq!(ev1["evaluated"][0]["state"], "pending");
    assert!(captured.lock().unwrap().is_empty());

    // Sleep past for_secs=1 -> firing + 3 deliveries
    thread::sleep(Duration::from_millis(1150));
    let ev2 = http_req(addr, "POST", "/v1/alerts/evaluate", Some("admin-tok"), None).json();
    assert_eq!(ev2["evaluated"][0]["state"], "firing");

    {
        let reqs = captured.lock().unwrap();
        assert_eq!(reqs.len(), 3);
        let wh = reqs.iter().find(|r| r.path == "/webhook").unwrap();
        let sig = wh
            .headers
            .get("x-spyddb-signature")
            .unwrap()
            .strip_prefix("sha256=")
            .unwrap();
        let mut mac = HmacSha256::new_from_slice(b"whsec-test-123").unwrap();
        mac.update(&wh.raw_body);
        let expected_sig: String = mac
            .finalize()
            .into_bytes()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        assert_eq!(sig, expected_sig);
        assert_eq!(wh.json()["state"], "firing");

        let sl = reqs.iter().find(|r| r.path == "/slack").unwrap();
        assert_eq!(sl.json()["blocks"][0]["type"], "header");

        let pd = reqs.iter().find(|r| r.path == "/pagerduty").unwrap();
        assert_eq!(pd.json()["event_action"], "trigger");
        assert_eq!(pd.json()["routing_key"], "pd-key-999");
        assert_eq!(
            pd.json()["dedup_key"],
            format!("spyddb-rule-{rule_thresh_id}")
        );
    }
    captured.lock().unwrap().clear();

    // Recover metric -> resolved + PagerDuty resolve payload
    assert_eq!(
        http_req(
            addr,
            "POST",
            "/v1/query",
            Some("admin-tok"),
            Some(&json!({ "sql": "app_metrics | where id == 1 | set { metric: 12.0 }" })),
        )
        .status,
        200
    );
    let ev3 = http_req(addr, "POST", "/v1/alerts/evaluate", Some("admin-tok"), None).json();
    assert_eq!(ev3["evaluated"][0]["state"], "resolved");
    {
        let reqs = captured.lock().unwrap();
        let pd = reqs.iter().find(|r| r.path == "/pagerduty").unwrap();
        assert_eq!(pd.json()["event_action"], "resolve");
    }
    captured.lock().unwrap().clear();

    // 3. Silencing suppresses firing
    let silence_rule = http_req(
        addr,
        "POST",
        "/v1/alerts/rules",
        Some("admin-tok"),
        Some(&json!({
            "name": "silenced-rule",
            "rule_kind": "spydql_threshold",
            "query": "app_metrics | pick metric | take 1",
            "metric_column": "metric",
            "comparator": "gt",
            "threshold": 1.0,
            "for_secs": 0,
            "channel_ids": [wh_id]
        })),
    )
    .json()["id"]
        .as_u64()
        .unwrap();
    assert_eq!(
        http_req(
            addr,
            "POST",
            &format!("/v1/alerts/rules/{silence_rule}/silence"),
            Some("admin-tok"),
            Some(&json!({ "duration_secs": 3600 })),
        )
        .status,
        200
    );
    let ev_sil = http_req(addr, "POST", "/v1/alerts/evaluate", Some("admin-tok"), None).json();
    let sil_entry = ev_sil["evaluated"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["rule_id"] == silence_rule)
        .unwrap();
    assert_eq!(sil_entry["silenced"], true);
    assert!(captured.lock().unwrap().is_empty());

    // 4. ML Anomaly Detection (MAD / z-score)
    assert_eq!(
        http_req(
            addr,
            "POST",
            "/v1/query",
            Some("admin-tok"),
            Some(&json!({
                "sql": "create collection if not exists lat_series { id: u64 primary auto_increment, ts: i64 not_null, val: f64 not_null }"
            })),
        )
        .status,
        200
    );
    for (i, v) in [10.0, 10.2, 9.9, 10.1, 10.0].iter().enumerate() {
        assert_eq!(
            http_req(
                addr,
                "POST",
                "/v1/query",
                Some("admin-tok"),
                Some(
                    &json!({ "sql": format!("lat_series | insert {{ ts: {}, val: {v} }}", i + 1) })
                ),
            )
            .status,
            200
        );
    }
    let ml_rule = http_req(
        addr,
        "POST",
        "/v1/alerts/rules",
        Some("admin-tok"),
        Some(&json!({
            "name": "latency-spike",
            "rule_kind": "ml_anomaly",
            "query": "lat_series | sort ts asc | pick val",
            "metric_column": "val",
            "zscore_threshold": 3.0,
            "for_secs": 0,
            "severity": "critical",
            "channel_ids": [wh_id]
        })),
    )
    .json()["id"]
        .as_u64()
        .unwrap();

    // Steady baseline stays ok
    let ev_steady = http_req(addr, "POST", "/v1/alerts/evaluate", Some("admin-tok"), None).json();
    let ml_steady = ev_steady["evaluated"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["rule_id"] == ml_rule)
        .unwrap();
    assert_eq!(ml_steady["state"], "ok");

    // Inject extreme anomaly spike -> fires!
    assert_eq!(
        http_req(
            addr,
            "POST",
            "/v1/query",
            Some("admin-tok"),
            Some(&json!({ "sql": "lat_series | insert { ts: 100, val: 250.0 }" })),
        )
        .status,
        200
    );
    let ev_spike = http_req(addr, "POST", "/v1/alerts/evaluate", Some("admin-tok"), None).json();
    let ml_spike = ev_spike["evaluated"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["rule_id"] == ml_rule)
        .unwrap();
    assert_eq!(ml_spike["state"], "firing");
    assert_eq!(ml_spike["breached"], true);

    // 5. SLO error budget & burn-rate alerting from live OTLP spans
    let now_ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64;
    let spans: Vec<JsonValue> = (0..20u64)
        .map(|i| {
            let status_code = if i < 4 { 2 } else { 1 };
            json!({
                "traceId": format!("{i:032x}"),
                "spanId": format!("{:016x}", i + 1),
                "name": "GET /pay",
                "kind": 2,
                "startTimeUnixNano": (now_ns - 5_000_000_000).to_string(),
                "endTimeUnixNano": (now_ns - 4_950_000_000).to_string(),
                "status": { "code": status_code, "message": if status_code == 2 { "err" } else { "" } }
            })
        })
        .collect();
    assert_eq!(
        http_req(
            addr,
            "POST",
            "/v1/traces",
            Some("admin-tok"),
            Some(&json!({
                "resourceSpans": [{
                    "resource": { "attributes": [{ "key": "service.name", "value": { "stringValue": "checkout-slo" } }] },
                    "scopeSpans": [{ "spans": spans }]
                }]
            })),
        )
        .status,
        200
    );

    let slo_id = http_req(
        addr,
        "POST",
        "/v1/slos",
        Some("admin-tok"),
        Some(&json!({
            "name": "checkout-availability",
            "service": "checkout-slo",
            "sli_kind": "availability",
            "objective_pct": 99.9,
            "window_secs": 3600,
            "fast_burn_threshold": 5.0,
            "slow_burn_threshold": 2.0
        })),
    )
    .json()["id"]
        .as_u64()
        .unwrap();

    let slos_j = http_req(addr, "GET", "/v1/slos", Some("admin-tok"), None).json();
    let st = &slos_j["slos"][0]["status"];
    assert_eq!(st["total_events"], 20);
    assert_eq!(st["good_events"], 16);
    assert!((st["sli_pct"].as_f64().unwrap() - 80.0).abs() < 1e-6);
    assert!(st["fast_burn_rate"].as_f64().unwrap() >= 5.0);

    let slo_rule = http_req(
        addr,
        "POST",
        "/v1/alerts/rules",
        Some("admin-tok"),
        Some(&json!({
            "name": "slo-burn-checkout",
            "rule_kind": "slo_burn_rate",
            "slo_id": slo_id,
            "for_secs": 0,
            "severity": "critical",
            "channel_ids": [wh_id]
        })),
    )
    .json()["id"]
        .as_u64()
        .unwrap();

    let ev_slo = http_req(addr, "POST", "/v1/alerts/evaluate", Some("admin-tok"), None).json();
    let slo_res = ev_slo["evaluated"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["rule_id"] == slo_rule)
        .unwrap();
    assert_eq!(slo_res["state"], "firing");

    // 6. Incident audit log contains events + test channel notification works
    let events_j = http_req(addr, "GET", "/v1/alerts/events", Some("admin-tok"), None).json();
    assert!(events_j["events"].as_array().unwrap().len() >= 4);
    let test_ch = http_req(
        addr,
        "POST",
        &format!("/v1/alerts/channels/{wh_id}/test"),
        Some("admin-tok"),
        None,
    );
    assert_eq!(test_ch.status, 200);
    assert!(
        test_ch.json()["delivery"]
            .as_str()
            .unwrap()
            .starts_with("delivered(")
    );
}
