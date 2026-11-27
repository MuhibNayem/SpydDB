//! Alerting & SLO Engine: SpydQL threshold rules, MAD/z-score ML anomaly detection,
//! multi-window SLO error budgets & burn-rate alerts, state machine (`ok -> pending ->
//! firing -> resolved`), silencing, and Webhook (HMAC-SHA256), Slack Block Kit, and
//! PagerDuty Events v2 delivery connectors.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use serde_json::{Value as JsonValue, json};
use sha2::Sha256;
use spyd_core::SpydResult;
use spyd_core::types::datum::Value;
use spyd_query::Database;
use spyd_query::security::Session;
use spyd_query::sharding::normalize_http_url;

use crate::apm_api::datum_to_json;
use crate::cluster::require_cluster_admin;
use crate::http::{HttpContext, HttpRequest, HttpResponse, error_response, is_json, query_error};
use crate::otlp_ingest::ensure_observability_schema;
use crate::outbound::send_http;

type HmacSha256 = Hmac<Sha256>;

const ALERTING_TABLES: &[&str] = &[
    "_spyd_alert_channels",
    "_spyd_slos",
    "_spyd_alert_rules",
    "_spyd_alert_events",
];

fn now_micros() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_micros() as i64)
}

fn txt(s: &str) -> Value {
    Value::Text(Arc::from(s))
}

fn opt_txt(s: Option<&str>) -> Value {
    match s.filter(|v| !v.is_empty()) {
        Some(v) => txt(v),
        None => Value::Null,
    }
}

fn val_str(v: Option<&Value>) -> String {
    match v {
        Some(Value::Text(s) | Value::String(s)) => s.to_string(),
        Some(other) => match datum_to_json(other) {
            JsonValue::String(s) => s,
            JsonValue::Null => String::new(),
            x => x.to_string(),
        },
        None => String::new(),
    }
}

fn val_opt_str(v: Option<&Value>) -> Option<String> {
    let s = val_str(v);
    if s.is_empty() { None } else { Some(s) }
}

fn val_u64(v: Option<&Value>) -> u64 {
    match v {
        Some(Value::U64(n)) => *n,
        Some(Value::U32(n)) => u64::from(*n),
        Some(Value::I64(n)) if *n >= 0 => *n as u64,
        Some(Value::F64(n)) if *n >= 0.0 => *n as u64,
        _ => 0,
    }
}

fn val_opt_u64(v: Option<&Value>) -> Option<u64> {
    match v {
        None | Some(Value::Null) => None,
        other => Some(val_u64(other)),
    }
}

fn val_i64(v: Option<&Value>) -> i64 {
    match v {
        Some(Value::I64(n) | Value::Timestamp(n)) => *n,
        Some(Value::U64(n)) => i64::try_from(*n).unwrap_or(i64::MAX),
        Some(Value::I32(n)) => i64::from(*n),
        _ => 0,
    }
}

fn val_opt_i64(v: Option<&Value>) -> Option<i64> {
    match v {
        None | Some(Value::Null) => None,
        other => Some(val_i64(other)),
    }
}

fn val_opt_f64(v: Option<&Value>) -> Option<f64> {
    match v {
        Some(Value::F64(f)) if f.is_finite() => Some(*f),
        Some(Value::F32(f)) if f.is_finite() => Some(f64::from(*f)),
        Some(Value::I64(n)) => Some(*n as f64),
        Some(Value::U64(n)) => Some(*n as f64),
        Some(Value::I32(n)) => Some(f64::from(*n)),
        Some(Value::U32(n)) => Some(f64::from(*n)),
        Some(Value::I16(n)) => Some(f64::from(*n)),
        Some(Value::U16(n)) => Some(f64::from(*n)),
        Some(Value::I8(n)) => Some(f64::from(*n)),
        Some(Value::U8(n)) => Some(f64::from(*n)),
        Some(Value::Decimal { mantissa, scale }) => {
            Some((*mantissa as f64) / 10f64.powi(i32::from(*scale)))
        }
        _ => None,
    }
}

fn val_bool(v: Option<&Value>) -> bool {
    matches!(v, Some(Value::Bool(true)))
}

fn val_json(v: Option<&Value>) -> JsonValue {
    match v {
        Some(Value::Json(j)) => j.clone(),
        Some(other) => datum_to_json(other),
        None => JsonValue::Null,
    }
}

fn hex_lower(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut s, "{b:02x}");
    }
    s
}

/// Idempotently creates the internal `_spyd_alert_*` and `_spyd_slos` collections.
pub fn ensure_alerting_schema(database: &Database, session: &Session) -> SpydResult<()> {
    {
        let catalog = database.catalog();
        if ALERTING_TABLES
            .iter()
            .all(|t| catalog.collection_in("public", t).is_some())
        {
            return Ok(());
        }
    }
    const DDLS: &[&str] = &[
        "create collection if not exists _spyd_alert_channels {
            id: u64 primary auto_increment,
            name: string(128) not_null,
            kind: string(32) not_null,
            target_url: text not_null,
            secret: text,
            routing_key: text,
            headers: json,
            enabled: bool not_null,
            created_us: i64 not_null
        }",
        "create collection if not exists _spyd_slos {
            id: u64 primary auto_increment,
            name: string(128) not_null,
            service: string(128) not_null,
            sli_kind: string(32) not_null,
            objective_pct: f64 not_null,
            latency_threshold_ms: f64,
            window_secs: u64 not_null,
            good_query: text,
            total_query: text,
            fast_burn_threshold: f64 not_null,
            slow_burn_threshold: f64 not_null,
            created_us: i64 not_null
        }",
        "create collection if not exists _spyd_alert_rules {
            id: u64 primary auto_increment,
            name: string(128) not_null,
            rule_kind: string(32) not_null,
            query: text,
            metric_column: string(128),
            comparator: string(16) not_null,
            threshold: f64 not_null,
            zscore_threshold: f64,
            slo_id: u64,
            for_secs: u64 not_null,
            eval_interval_secs: u64 not_null,
            severity: string(32) not_null,
            channel_ids: json not_null,
            silenced_until_us: i64,
            state: string(32) not_null,
            pending_since_us: i64,
            last_value: f64,
            last_eval_us: i64,
            enabled: bool not_null,
            created_us: i64 not_null
        }",
        "create collection if not exists _spyd_alert_events {
            id: u64 primary auto_increment,
            rule_id: u64 not_null,
            rule_name: string(128) not_null,
            severity: string(32) not_null,
            state: string(32) not_null,
            value: f64,
            threshold: f64,
            summary: text not_null,
            delivery_status: json not_null,
            ts_us: i64 not_null
        }",
    ];
    for ddl in DDLS {
        database.execute_as(session, ddl)?;
    }
    Ok(())
}

#[derive(Debug, Clone)]
struct ChannelRow {
    id: u64,
    name: String,
    kind: String,
    target_url: String,
    secret: Option<String>,
    routing_key: Option<String>,
    headers: JsonValue,
    enabled: bool,
    created_us: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SloStatus {
    pub total_events: u64,
    pub good_events: u64,
    pub bad_events: u64,
    pub sli_pct: f64,
    pub error_budget_total: f64,
    pub error_budget_remaining_pct: f64,
    pub fast_burn_rate: f64,
    pub slow_burn_rate: f64,
}

#[derive(Debug, Clone)]
struct SloRow {
    id: u64,
    name: String,
    service: String,
    sli_kind: String,
    objective_pct: f64,
    latency_threshold_ms: Option<f64>,
    window_secs: u64,
    good_query: Option<String>,
    total_query: Option<String>,
    fast_burn_threshold: f64,
    slow_burn_threshold: f64,
    created_us: i64,
}

#[derive(Debug, Clone)]
struct RuleRow {
    id: u64,
    name: String,
    rule_kind: String,
    query: Option<String>,
    metric_column: Option<String>,
    comparator: String,
    threshold: f64,
    zscore_threshold: Option<f64>,
    slo_id: Option<u64>,
    for_secs: u64,
    eval_interval_secs: u64,
    severity: String,
    channel_ids: Vec<u64>,
    silenced_until_us: Option<i64>,
    state: String,
    pending_since_us: Option<i64>,
    last_value: Option<f64>,
    last_eval_us: Option<i64>,
    enabled: bool,
    created_us: i64,
}

fn load_channels(database: &Database, session: &Session) -> SpydResult<Vec<ChannelRow>> {
    let res = database.execute_as(
        session,
        "_spyd_alert_channels | pick id, name, kind, target_url, secret, routing_key, headers, enabled, created_us | sort id asc",
    )?;
    Ok(res
        .rows
        .iter()
        .map(|r| ChannelRow {
            id: val_u64(r.first()),
            name: val_str(r.get(1)),
            kind: val_str(r.get(2)),
            target_url: val_str(r.get(3)),
            secret: val_opt_str(r.get(4)),
            routing_key: val_opt_str(r.get(5)),
            headers: val_json(r.get(6)),
            enabled: val_bool(r.get(7)),
            created_us: val_i64(r.get(8)),
        })
        .collect())
}

fn load_slos(database: &Database, session: &Session) -> SpydResult<Vec<SloRow>> {
    let res = database.execute_as(
        session,
        "_spyd_slos | pick id, name, service, sli_kind, objective_pct, latency_threshold_ms, window_secs, good_query, total_query, fast_burn_threshold, slow_burn_threshold, created_us | sort id asc",
    )?;
    Ok(res
        .rows
        .iter()
        .map(|r| SloRow {
            id: val_u64(r.first()),
            name: val_str(r.get(1)),
            service: val_str(r.get(2)),
            sli_kind: val_str(r.get(3)),
            objective_pct: val_opt_f64(r.get(4)).unwrap_or(99.9),
            latency_threshold_ms: val_opt_f64(r.get(5)),
            window_secs: val_u64(r.get(6)),
            good_query: val_opt_str(r.get(7)),
            total_query: val_opt_str(r.get(8)),
            fast_burn_threshold: val_opt_f64(r.get(9)).unwrap_or(14.4),
            slow_burn_threshold: val_opt_f64(r.get(10)).unwrap_or(6.0),
            created_us: val_i64(r.get(11)),
        })
        .collect())
}

fn load_rules(database: &Database, session: &Session) -> SpydResult<Vec<RuleRow>> {
    let res = database.execute_as(
        session,
        "_spyd_alert_rules | pick id, name, rule_kind, query, metric_column, comparator, threshold, zscore_threshold, slo_id, for_secs, eval_interval_secs, severity, channel_ids, silenced_until_us, state, pending_since_us, last_value, last_eval_us, enabled, created_us | sort id asc",
    )?;
    Ok(res
        .rows
        .iter()
        .map(|r| {
            let cids = val_json(r.get(12))
                .as_array()
                .map(|a| a.iter().filter_map(|x| x.as_u64()).collect())
                .unwrap_or_default();
            RuleRow {
                id: val_u64(r.first()),
                name: val_str(r.get(1)),
                rule_kind: val_str(r.get(2)),
                query: val_opt_str(r.get(3)),
                metric_column: val_opt_str(r.get(4)),
                comparator: val_str(r.get(5)),
                threshold: val_opt_f64(r.get(6)).unwrap_or(0.0),
                zscore_threshold: val_opt_f64(r.get(7)),
                slo_id: val_opt_u64(r.get(8)),
                for_secs: val_u64(r.get(9)),
                eval_interval_secs: val_u64(r.get(10)),
                severity: val_str(r.get(11)),
                channel_ids: cids,
                silenced_until_us: val_opt_i64(r.get(13)),
                state: val_str(r.get(14)),
                pending_since_us: val_opt_i64(r.get(15)),
                last_value: val_opt_f64(r.get(16)),
                last_eval_us: val_opt_i64(r.get(17)),
                enabled: val_bool(r.get(18)),
                created_us: val_i64(r.get(19)),
            }
        })
        .collect())
}

fn compare_metric(val: f64, cmp: &str, threshold: f64) -> bool {
    match cmp.trim().to_ascii_lowercase().as_str() {
        "gt" | ">" => val > threshold,
        "gte" | ">=" => val >= threshold,
        "lt" | "<" => val < threshold,
        "lte" | "<=" => val <= threshold,
        "eq" | "==" => (val - threshold).abs() <= 1e-9,
        _ => false,
    }
}

fn extract_numeric_column(res: &spyd_query::QueryResult, preferred: Option<&str>) -> Vec<f64> {
    let col_idx = if let Some(pref) = preferred.filter(|s| !s.is_empty()) {
        res.columns.iter().position(|c| c.name == pref)
    } else {
        res.rows.first().and_then(|row| {
            row.iter()
                .position(|cell| val_opt_f64(Some(cell)).is_some())
        })
    };
    let Some(idx) = col_idx else {
        return Vec::new();
    };
    res.rows
        .iter()
        .filter_map(|r| val_opt_f64(r.get(idx)))
        .collect()
}

fn median(sorted: &[f64]) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let mid = sorted.len() / 2;
    if sorted.len().is_multiple_of(2) {
        (sorted[mid - 1] + sorted[mid]) / 2.0
    } else {
        sorted[mid]
    }
}

fn compute_modified_zscore(series: &[f64]) -> Option<f64> {
    if series.len() < 3 {
        return None;
    }
    let baseline = &series[..series.len() - 1];
    let latest = *series.last()?;
    let mut sorted = baseline.to_vec();
    sorted.sort_by(f64::total_cmp);
    let med = median(&sorted);
    let mut devs: Vec<f64> = sorted.iter().map(|v| (v - med).abs()).collect();
    devs.sort_by(f64::total_cmp);
    let mad = median(&devs);
    let mad_scale = 1.4826 * mad;
    let denom = if mad_scale > 1e-12 {
        mad_scale
    } else {
        let mean = baseline.iter().sum::<f64>() / baseline.len() as f64;
        let var = baseline.iter().map(|v| (v - mean).powi(2)).sum::<f64>()
            / (baseline.len().saturating_sub(1).max(1) as f64);
        let std = var.sqrt();
        if std > 1e-12 { std } else { 0.0 }
    };
    if denom == 0.0 {
        if (latest - med).abs() > 1e-9 {
            Some(1000.0)
        } else {
            Some(0.0)
        }
    } else {
        Some((latest - med) / denom)
    }
}

fn eval_scalar_query(database: &Database, session: &Session, query: &str) -> SpydResult<u64> {
    let res = database.execute_as(session, query)?;
    let vals = extract_numeric_column(&res, None);
    Ok(vals
        .first()
        .copied()
        .map(|f| f.max(0.0).round() as u64)
        .unwrap_or(0))
}

fn compute_slo_status(
    database: &Database,
    session: &Session,
    slo: &SloRow,
) -> SpydResult<SloStatus> {
    ensure_observability_schema(database, session)?;
    let now = now_micros();
    let long_cutoff = now.saturating_sub((slo.window_secs as i64).saturating_mul(1_000_000));
    let fast_window_secs = (slo.window_secs / 12).clamp(60, 3600);
    let fast_cutoff = now.saturating_sub((fast_window_secs as i64).saturating_mul(1_000_000));

    let (total_events, good_events, fast_total, fast_good) = if let (Some(tq), Some(gq)) =
        (&slo.total_query, &slo.good_query)
    {
        let tot = eval_scalar_query(database, session, tq)?;
        let good = eval_scalar_query(database, session, gq)?.min(tot);
        (tot, good, tot, good)
    } else {
        let res = database.execute_with_as(
                session,
                "otel_traces | where service == $1 and start_time_us >= $2 | pick status, duration_ms, start_time_us",
                &[txt(&slo.service), Value::I64(long_cutoff)],
            )?;
        let mut tot = 0u64;
        let mut good = 0u64;
        let mut f_tot = 0u64;
        let mut f_good = 0u64;
        let lat_limit = slo.latency_threshold_ms.unwrap_or(500.0);
        for r in &res.rows {
            let status = val_str(r.first());
            let dur = val_opt_f64(r.get(1)).unwrap_or(0.0);
            let ts = val_i64(r.get(2));
            let is_good = if slo.sli_kind == "latency" {
                status != "ERROR" && dur <= lat_limit
            } else {
                status != "ERROR"
            };
            tot += 1;
            if is_good {
                good += 1;
            }
            if ts >= fast_cutoff {
                f_tot += 1;
                if is_good {
                    f_good += 1;
                }
            }
        }
        (tot, good, f_tot, f_good)
    };

    let err_budget_frac = ((100.0 - slo.objective_pct) / 100.0).max(1e-6);
    let bad_events = total_events.saturating_sub(good_events);
    let sli_pct = if total_events > 0 {
        (good_events as f64 / total_events as f64) * 100.0
    } else {
        100.0
    };
    let error_budget_total = (total_events as f64) * err_budget_frac;
    let error_budget_remaining_pct = if error_budget_total > 0.0 {
        ((error_budget_total - bad_events as f64) / error_budget_total) * 100.0
    } else {
        100.0
    };
    let slow_err_rate = if total_events > 0 {
        bad_events as f64 / total_events as f64
    } else {
        0.0
    };
    let fast_bad = fast_total.saturating_sub(fast_good);
    let fast_err_rate = if fast_total > 0 {
        fast_bad as f64 / fast_total as f64
    } else {
        slow_err_rate
    };
    let slow_burn_rate = slow_err_rate / err_budget_frac;
    let fast_burn_rate = fast_err_rate / err_budget_frac;

    Ok(SloStatus {
        total_events,
        good_events,
        bad_events,
        sli_pct,
        error_budget_total,
        error_budget_remaining_pct,
        fast_burn_rate,
        slow_burn_rate,
    })
}

struct DeliveryEvent<'a> {
    rule_id: u64,
    rule_name: &'a str,
    severity: &'a str,
    state: &'a str,
    value: Option<f64>,
    threshold: f64,
    summary: &'a str,
    ts_us: i64,
}

fn dispatch_channel(ch: &ChannelRow, ev: DeliveryEvent<'_>) -> String {
    let url = ch.target_url.trim();
    if !url.starts_with("http://") && !url.starts_with("https://") {
        return format!("invalid url `{url}`");
    }

    let body_json = match ch.kind.as_str() {
        "slack" => {
            let val_str = ev
                .value
                .map_or_else(|| "-".to_owned(), |v| format!("{v:.3}"));
            json!({
                "text": format!("[{}] {}: {}", ev.state.to_ascii_uppercase(), ev.rule_name, ev.summary),
                "blocks": [
                    {
                        "type": "header",
                        "text": {
                            "type": "plain_text",
                            "text": format!("[{}] {}", ev.state.to_ascii_uppercase(), ev.rule_name)
                        }
                    },
                    {
                        "type": "section",
                        "fields": [
                            { "type": "mrkdwn", "text": format!("*Severity:*\n{}", ev.severity) },
                            { "type": "mrkdwn", "text": format!("*State:*\n{}", ev.state) },
                            { "type": "mrkdwn", "text": format!("*Value:*\n{val_str}") },
                            { "type": "mrkdwn", "text": format!("*Threshold:*\n{:.3}", ev.threshold) }
                        ]
                    },
                    {
                        "type": "context",
                        "elements": [
                            { "type": "mrkdwn", "text": format!("SpydDB Alerting · {}", ev.summary) }
                        ]
                    }
                ]
            })
        }
        "pagerduty" => {
            let event_action = if ev.state == "resolved" {
                "resolve"
            } else {
                "trigger"
            };
            let pd_sev = match ev.severity {
                "critical" | "error" | "warning" | "info" => ev.severity,
                _ => "error",
            };
            json!({
                "routing_key": ch.routing_key.as_deref().unwrap_or(""),
                "event_action": event_action,
                "dedup_key": format!("spyddb-rule-{}", ev.rule_id),
                "payload": {
                    "summary": format!("{}: {}", ev.rule_name, ev.summary),
                    "severity": pd_sev,
                    "source": "spyddb",
                    "custom_details": {
                        "rule_id": ev.rule_id,
                        "rule_name": ev.rule_name,
                        "state": ev.state,
                        "value": ev.value,
                        "threshold": ev.threshold,
                        "ts_us": ev.ts_us
                    }
                }
            })
        }
        _ => {
            json!({
                "event": "spyd_alert",
                "rule_id": ev.rule_id,
                "rule_name": ev.rule_name,
                "severity": ev.severity,
                "state": ev.state,
                "value": ev.value,
                "threshold": ev.threshold,
                "summary": ev.summary,
                "timestamp_us": ev.ts_us
            })
        }
    };

    let raw_body = serde_json::to_vec(&body_json).unwrap_or_default();
    let mut header_pairs: Vec<(String, String)> =
        vec![("Content-Type".to_owned(), "application/json".to_owned())];
    if ch.kind == "webhook"
        && let Some(secret) = ch.secret.as_deref().filter(|s| !s.is_empty())
        && let Ok(mut mac) = HmacSha256::new_from_slice(secret.as_bytes())
    {
        mac.update(&raw_body);
        let sig = hex_lower(&mac.finalize().into_bytes());
        header_pairs.push(("X-SpydDB-Signature".to_owned(), format!("sha256={sig}")));
    }
    if let Some(obj) = ch.headers.as_object() {
        for (k, v) in obj {
            if let Some(vs) = v.as_str() {
                header_pairs.push((k.clone(), vs.to_owned()));
            }
        }
    }
    let header_refs: Vec<(&str, &str)> = header_pairs
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();

    match send_http(
        url,
        "POST",
        &header_refs,
        Some(&raw_body),
        Duration::from_secs(10),
    ) {
        Ok(resp) if resp.status < 400 => format!("delivered({})", resp.status),
        Ok(resp) => format!("http_error({})", resp.status),
        Err(err) => format!("failed({err})"),
    }
}

/// Evaluates all enabled alert rules, updates their state machines, logs events, and
/// dispatches notifications on state transitions (`firing`, `resolved`).
pub fn evaluate_all_rules(database: &Database, session: &Session) -> SpydResult<JsonValue> {
    ensure_alerting_schema(database, session)?;
    let rules = load_rules(database, session)?;
    let slos: HashMap<u64, SloRow> = load_slos(database, session)?
        .into_iter()
        .map(|s| (s.id, s))
        .collect();
    let channels: HashMap<u64, ChannelRow> = load_channels(database, session)?
        .into_iter()
        .map(|c| (c.id, c))
        .collect();

    let now = now_micros();
    let mut results = Vec::with_capacity(rules.len());

    for rule in rules {
        if !rule.enabled {
            continue;
        }
        let silenced = rule.silenced_until_us.is_some_and(|u| u > now);
        if silenced {
            database.execute_with_as(
                session,
                "_spyd_alert_rules | where id == $1 | set { last_eval_us: $2 }",
                &[Value::U64(rule.id), Value::I64(now)],
            )?;
            results.push(json!({
                "rule_id": rule.id,
                "name": rule.name,
                "state": rule.state,
                "silenced": true,
            }));
            continue;
        }

        let (measured_val, breached, summary): (Option<f64>, bool, String) = match rule
            .rule_kind
            .as_str()
        {
            "ml_anomaly" => {
                let q = rule.query.as_deref().unwrap_or("");
                match database.execute_as(session, q) {
                    Ok(res) => {
                        let vals = extract_numeric_column(&res, rule.metric_column.as_deref());
                        if let Some(z) = compute_modified_zscore(&vals) {
                            let z_thresh = rule.zscore_threshold.unwrap_or(3.0).abs();
                            let hit = z.abs() >= z_thresh;
                            let latest = vals.last().copied().unwrap_or(0.0);
                            (
                                Some(latest),
                                hit,
                                format!(
                                    "latest={latest:.3}, modified_z={z:.2} (threshold={z_thresh:.2})"
                                ),
                            )
                        } else {
                            (
                                vals.last().copied(),
                                false,
                                "insufficient baseline (<3 samples)".to_owned(),
                            )
                        }
                    }
                    Err(err) => (None, false, format!("query error: {err}")),
                }
            }
            "slo_burn_rate" => {
                if let Some(sid) = rule.slo_id
                    && let Some(slo) = slos.get(&sid)
                {
                    match compute_slo_status(database, session, slo) {
                        Ok(st) => {
                            let max_burn = st.fast_burn_rate.max(st.slow_burn_rate);
                            let hit = st.fast_burn_rate >= slo.fast_burn_threshold
                                || st.slow_burn_rate >= slo.slow_burn_threshold;
                            (
                                Some(max_burn),
                                hit,
                                format!(
                                    "SLO `{}` SLI={:.3}%, fast_burn={:.2}x (>{:.1}x), slow_burn={:.2}x (>{:.1}x)",
                                    slo.name,
                                    st.sli_pct,
                                    st.fast_burn_rate,
                                    slo.fast_burn_threshold,
                                    st.slow_burn_rate,
                                    slo.slow_burn_threshold
                                ),
                            )
                        }
                        Err(err) => (None, false, format!("SLO compute failed: {err}")),
                    }
                } else {
                    (None, false, "referenced slo_id missing".to_owned())
                }
            }
            _ => {
                // Default: spydql_threshold
                let q = rule.query.as_deref().unwrap_or("");
                match database.execute_as(session, q) {
                    Ok(res) => {
                        let vals = extract_numeric_column(&res, rule.metric_column.as_deref());
                        if let Some(v) = vals.first().copied() {
                            let hit = compare_metric(v, &rule.comparator, rule.threshold);
                            (
                                Some(v),
                                hit,
                                format!("value={v:.3} {} {:.3}", rule.comparator, rule.threshold),
                            )
                        } else {
                            (None, false, "no rows/metric column returned".to_owned())
                        }
                    }
                    Err(err) => (None, false, format!("query error: {err}")),
                }
            }
        };

        let mut next_state = rule.state.clone();
        let mut next_pending_since = rule.pending_since_us;
        let mut record_event = false;
        let mut notify_external = false;

        if breached {
            match rule.state.as_str() {
                "ok" | "resolved" => {
                    if rule.for_secs == 0 {
                        next_state = "firing".to_owned();
                        next_pending_since = Some(now);
                        record_event = true;
                        notify_external = true;
                    } else {
                        next_state = "pending".to_owned();
                        next_pending_since = Some(now);
                        record_event = true;
                    }
                }
                "pending" => {
                    let started = rule.pending_since_us.unwrap_or(now);
                    let elapsed = now.saturating_sub(started);
                    if elapsed >= (rule.for_secs as i64).saturating_mul(1_000_000) {
                        next_state = "firing".to_owned();
                        record_event = true;
                        notify_external = true;
                    }
                }
                "firing" => {}
                _ => {
                    next_state = "pending".to_owned();
                    next_pending_since = Some(now);
                }
            }
        } else {
            match rule.state.as_str() {
                "firing" => {
                    next_state = "resolved".to_owned();
                    next_pending_since = None;
                    record_event = true;
                    notify_external = true;
                }
                "pending" | "resolved" => {
                    next_state = "ok".to_owned();
                    next_pending_since = None;
                }
                _ => {}
            }
        }

        database.execute_with_as(
            session,
            "_spyd_alert_rules | where id == $1 | set { state: $2, pending_since_us: $3, last_value: $4, last_eval_us: $5 }",
            &[
                Value::U64(rule.id),
                txt(&next_state),
                next_pending_since.map(Value::I64).unwrap_or(Value::Null),
                measured_val.map(Value::F64).unwrap_or(Value::Null),
                Value::I64(now),
            ],
        )?;

        let mut delivery_map = serde_json::Map::new();
        if notify_external {
            for cid in &rule.channel_ids {
                if let Some(ch) = channels.get(cid)
                    && ch.enabled
                {
                    let status = dispatch_channel(
                        ch,
                        DeliveryEvent {
                            rule_id: rule.id,
                            rule_name: &rule.name,
                            severity: &rule.severity,
                            state: &next_state,
                            value: measured_val,
                            threshold: rule.threshold,
                            summary: &summary,
                            ts_us: now,
                        },
                    );
                    delivery_map.insert(ch.name.clone(), JsonValue::String(status));
                }
            }
        }

        if record_event {
            database.execute_with_as(
                session,
                "_spyd_alert_events | insert { rule_id: $1, rule_name: $2, severity: $3, state: $4, value: $5, threshold: $6, summary: $7, delivery_status: $8, ts_us: $9 }",
                &[
                    Value::U64(rule.id),
                    txt(&rule.name),
                    txt(&rule.severity),
                    txt(&next_state),
                    measured_val.map(Value::F64).unwrap_or(Value::Null),
                    Value::F64(rule.threshold),
                    txt(&summary),
                    Value::Json(JsonValue::Object(delivery_map.clone())),
                    Value::I64(now),
                ],
            )?;
        }

        results.push(json!({
            "rule_id": rule.id,
            "name": rule.name,
            "state": next_state,
            "breached": breached,
            "value": measured_val,
            "summary": summary,
            "deliveries": delivery_map,
        }));
    }

    Ok(json!({ "evaluated": results }))
}

/// `GET /v1/alerts/channels` (redacts secret & routing_key)
pub(crate) fn alerts_channels_list(
    session: &Session,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(resp) = require_cluster_admin(session, request_id) {
        return resp;
    }
    if let Err(err) = ensure_alerting_schema(database, session) {
        return query_error(&err, request_id, None);
    }
    let channels = match load_channels(database, session) {
        Ok(c) => c,
        Err(err) => return query_error(&err, request_id, None),
    };
    let out: Vec<JsonValue> = channels
        .into_iter()
        .map(|c| {
            json!({
                "id": c.id,
                "name": c.name,
                "kind": c.kind,
                "target_url": c.target_url,
                "has_secret": c.secret.is_some(),
                "has_routing_key": c.routing_key.is_some(),
                "headers": c.headers,
                "enabled": c.enabled,
                "created_us": c.created_us,
            })
        })
        .collect();
    HttpResponse::json_value(200, &json!({ "channels": out }))
}

#[derive(Deserialize)]
struct CreateChannelInput {
    name: String,
    kind: String,
    target_url: String,
    #[serde(default)]
    secret: Option<String>,
    #[serde(default)]
    routing_key: Option<String>,
    #[serde(default)]
    headers: Option<JsonValue>,
    #[serde(default = "default_true")]
    enabled: bool,
}

fn default_true() -> bool {
    true
}

/// `POST /v1/alerts/channels`
pub(crate) fn alerts_channels_create(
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
    let input: CreateChannelInput = match serde_json::from_slice(&request.body) {
        Ok(v) => v,
        Err(e) => {
            return error_response(400, "invalid_json", &e.to_string(), Some(request_id), None);
        }
    };
    if input.name.trim().is_empty()
        || !matches!(input.kind.as_str(), "webhook" | "slack" | "pagerduty")
    {
        return error_response(
            400,
            "invalid_channel",
            "name must be non-empty and kind must be `webhook`, `slack`, or `pagerduty`",
            Some(request_id),
            None,
        );
    }
    if normalize_http_url(&input.target_url).is_err() {
        return error_response(
            400,
            "invalid_url",
            "target_url must start with http:// or https://",
            Some(request_id),
            None,
        );
    }
    if let Err(err) = ensure_alerting_schema(database, session) {
        return query_error(&err, request_id, None);
    }
    let now = now_micros();
    let res = match database.execute_with_as(
        session,
        "_spyd_alert_channels | insert { name: $1, kind: $2, target_url: $3, secret: $4, routing_key: $5, headers: $6, enabled: $7, created_us: $8 } | returning id",
        &[
            txt(input.name.trim()),
            txt(&input.kind),
            txt(input.target_url.trim()),
            opt_txt(input.secret.as_deref()),
            opt_txt(input.routing_key.as_deref()),
            Value::Json(input.headers.unwrap_or_else(|| json!({}))),
            Value::Bool(input.enabled),
            Value::I64(now),
        ],
    ) {
        Ok(r) => r,
        Err(err) => return query_error(&err, request_id, None),
    };
    let id = res.rows.first().map(|r| val_u64(r.first())).unwrap_or(0);
    HttpResponse::json_value(
        201,
        &json!({ "id": id, "name": input.name.trim(), "kind": input.kind }),
    )
}

/// `DELETE /v1/alerts/channels/{id}`
pub(crate) fn alerts_channels_delete(
    id_str: &str,
    session: &Session,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(resp) = require_cluster_admin(session, request_id) {
        return resp;
    }
    let Ok(id) = id_str.parse::<u64>() else {
        return error_response(
            400,
            "invalid_id",
            "channel id must be a u64",
            Some(request_id),
            None,
        );
    };
    if let Err(err) = ensure_alerting_schema(database, session) {
        return query_error(&err, request_id, None);
    }
    match database.execute_with_as(
        session,
        "_spyd_alert_channels | where id == $1 | delete",
        &[Value::U64(id)],
    ) {
        Ok(r) => HttpResponse::json_value(200, &json!({ "deleted": r.affected > 0, "id": id })),
        Err(err) => query_error(&err, request_id, None),
    }
}

/// `POST /v1/alerts/channels/{id}/test`
pub(crate) fn alerts_channels_test(
    id_str: &str,
    session: &Session,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(resp) = require_cluster_admin(session, request_id) {
        return resp;
    }
    let Ok(id) = id_str.parse::<u64>() else {
        return error_response(
            400,
            "invalid_id",
            "channel id must be a u64",
            Some(request_id),
            None,
        );
    };
    if let Err(err) = ensure_alerting_schema(database, session) {
        return query_error(&err, request_id, None);
    }
    let channels = match load_channels(database, session) {
        Ok(c) => c,
        Err(err) => return query_error(&err, request_id, None),
    };
    let Some(ch) = channels.into_iter().find(|c| c.id == id) else {
        return error_response(
            404,
            "not_found",
            "channel not found",
            Some(request_id),
            None,
        );
    };
    let status = dispatch_channel(
        &ch,
        DeliveryEvent {
            rule_id: 0,
            rule_name: "SpydDB Test Notification",
            severity: "info",
            state: "firing",
            value: Some(1.0),
            threshold: 0.0,
            summary: "Test notification from SpydDB alerting engine",
            ts_us: now_micros(),
        },
    );
    HttpResponse::json_value(200, &json!({ "id": id, "delivery": status }))
}

/// `GET /v1/slos` (includes live computed burn rates and remaining error budget)
pub(crate) fn slos_list(
    session: &Session,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(resp) = require_cluster_admin(session, request_id) {
        return resp;
    }
    if let Err(err) = ensure_alerting_schema(database, session) {
        return query_error(&err, request_id, None);
    }
    let slos = match load_slos(database, session) {
        Ok(s) => s,
        Err(err) => return query_error(&err, request_id, None),
    };
    let mut out = Vec::with_capacity(slos.len());
    for slo in slos {
        let status = compute_slo_status(database, session, &slo).ok();
        out.push(json!({
            "id": slo.id,
            "name": slo.name,
            "service": slo.service,
            "sli_kind": slo.sli_kind,
            "objective_pct": slo.objective_pct,
            "latency_threshold_ms": slo.latency_threshold_ms,
            "window_secs": slo.window_secs,
            "good_query": slo.good_query,
            "total_query": slo.total_query,
            "fast_burn_threshold": slo.fast_burn_threshold,
            "slow_burn_threshold": slo.slow_burn_threshold,
            "created_us": slo.created_us,
            "status": status,
        }));
    }
    HttpResponse::json_value(200, &json!({ "slos": out }))
}

#[derive(Deserialize)]
struct CreateSloInput {
    name: String,
    service: String,
    #[serde(default = "default_sli_kind")]
    sli_kind: String,
    objective_pct: f64,
    #[serde(default)]
    latency_threshold_ms: Option<f64>,
    #[serde(default = "default_window_secs")]
    window_secs: u64,
    #[serde(default)]
    good_query: Option<String>,
    #[serde(default)]
    total_query: Option<String>,
    #[serde(default = "default_fast_burn")]
    fast_burn_threshold: f64,
    #[serde(default = "default_slow_burn")]
    slow_burn_threshold: f64,
}

fn default_sli_kind() -> String {
    "availability".to_owned()
}
fn default_window_secs() -> u64 {
    30 * 86400
}
fn default_fast_burn() -> f64 {
    14.4
}
fn default_slow_burn() -> f64 {
    6.0
}

/// `POST /v1/slos`
pub(crate) fn slos_create(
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
    let input: CreateSloInput = match serde_json::from_slice(&request.body) {
        Ok(v) => v,
        Err(e) => {
            return error_response(400, "invalid_json", &e.to_string(), Some(request_id), None);
        }
    };
    if input.name.trim().is_empty()
        || input.service.trim().is_empty()
        || !matches!(input.sli_kind.as_str(), "availability" | "latency")
        || !input.objective_pct.is_finite()
        || input.objective_pct <= 0.0
        || input.objective_pct >= 100.0
    {
        return error_response(
            400,
            "invalid_slo",
            "valid name, service, sli_kind (`availability`|`latency`), and 0 < objective_pct < 100 required",
            Some(request_id),
            None,
        );
    }
    if let Err(err) = ensure_alerting_schema(database, session) {
        return query_error(&err, request_id, None);
    }
    let now = now_micros();
    let res = match database.execute_with_as(
        session,
        "_spyd_slos | insert { name: $1, service: $2, sli_kind: $3, objective_pct: $4, latency_threshold_ms: $5, window_secs: $6, good_query: $7, total_query: $8, fast_burn_threshold: $9, slow_burn_threshold: $10, created_us: $11 } | returning id",
        &[
            txt(input.name.trim()),
            txt(input.service.trim()),
            txt(&input.sli_kind),
            Value::F64(input.objective_pct),
            input.latency_threshold_ms.map(Value::F64).unwrap_or(Value::Null),
            Value::U64(input.window_secs.max(60)),
            opt_txt(input.good_query.as_deref()),
            opt_txt(input.total_query.as_deref()),
            Value::F64(input.fast_burn_threshold),
            Value::F64(input.slow_burn_threshold),
            Value::I64(now),
        ],
    ) {
        Ok(r) => r,
        Err(err) => return query_error(&err, request_id, None),
    };
    let id = res.rows.first().map(|r| val_u64(r.first())).unwrap_or(0);
    HttpResponse::json_value(201, &json!({ "id": id, "name": input.name.trim() }))
}

/// `DELETE /v1/slos/{id}`
pub(crate) fn slos_delete(
    id_str: &str,
    session: &Session,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(resp) = require_cluster_admin(session, request_id) {
        return resp;
    }
    let Ok(id) = id_str.parse::<u64>() else {
        return error_response(
            400,
            "invalid_id",
            "SLO id must be a u64",
            Some(request_id),
            None,
        );
    };
    if let Err(err) = ensure_alerting_schema(database, session) {
        return query_error(&err, request_id, None);
    }
    match database.execute_with_as(
        session,
        "_spyd_slos | where id == $1 | delete",
        &[Value::U64(id)],
    ) {
        Ok(r) => HttpResponse::json_value(200, &json!({ "deleted": r.affected > 0, "id": id })),
        Err(err) => query_error(&err, request_id, None),
    }
}

/// `GET /v1/alerts/rules`
pub(crate) fn alerts_rules_list(
    session: &Session,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(resp) = require_cluster_admin(session, request_id) {
        return resp;
    }
    if let Err(err) = ensure_alerting_schema(database, session) {
        return query_error(&err, request_id, None);
    }
    let rules = match load_rules(database, session) {
        Ok(r) => r,
        Err(err) => return query_error(&err, request_id, None),
    };
    let out: Vec<JsonValue> = rules
        .into_iter()
        .map(|r| {
            json!({
                "id": r.id,
                "name": r.name,
                "rule_kind": r.rule_kind,
                "query": r.query,
                "metric_column": r.metric_column,
                "comparator": r.comparator,
                "threshold": r.threshold,
                "zscore_threshold": r.zscore_threshold,
                "slo_id": r.slo_id,
                "for_secs": r.for_secs,
                "eval_interval_secs": r.eval_interval_secs,
                "severity": r.severity,
                "channel_ids": r.channel_ids,
                "silenced_until_us": r.silenced_until_us,
                "state": r.state,
                "pending_since_us": r.pending_since_us,
                "last_value": r.last_value,
                "last_eval_us": r.last_eval_us,
                "enabled": r.enabled,
                "created_us": r.created_us,
            })
        })
        .collect();
    HttpResponse::json_value(200, &json!({ "rules": out }))
}

#[derive(Deserialize)]
struct CreateRuleInput {
    name: String,
    #[serde(default = "default_rule_kind")]
    rule_kind: String,
    #[serde(default)]
    query: Option<String>,
    #[serde(default)]
    metric_column: Option<String>,
    #[serde(default = "default_comparator")]
    comparator: String,
    #[serde(default)]
    threshold: f64,
    #[serde(default)]
    zscore_threshold: Option<f64>,
    #[serde(default)]
    slo_id: Option<u64>,
    #[serde(default)]
    for_secs: u64,
    #[serde(default = "default_eval_secs")]
    eval_interval_secs: u64,
    #[serde(default = "default_severity")]
    severity: String,
    #[serde(default)]
    channel_ids: Vec<u64>,
    #[serde(default = "default_true")]
    enabled: bool,
}

fn default_rule_kind() -> String {
    "spydql_threshold".to_owned()
}
fn default_comparator() -> String {
    "gt".to_owned()
}
fn default_eval_secs() -> u64 {
    60
}
fn default_severity() -> String {
    "warning".to_owned()
}

/// `POST /v1/alerts/rules`
pub(crate) fn alerts_rules_create(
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
    let input: CreateRuleInput = match serde_json::from_slice(&request.body) {
        Ok(v) => v,
        Err(e) => {
            return error_response(400, "invalid_json", &e.to_string(), Some(request_id), None);
        }
    };
    if input.name.trim().is_empty()
        || !matches!(
            input.rule_kind.as_str(),
            "spydql_threshold" | "ml_anomaly" | "slo_burn_rate"
        )
    {
        return error_response(
            400,
            "invalid_rule",
            "valid rule name and rule_kind required",
            Some(request_id),
            None,
        );
    }
    if let Err(err) = ensure_alerting_schema(database, session) {
        return query_error(&err, request_id, None);
    }
    let now = now_micros();
    let res = match database.execute_with_as(
        session,
        "_spyd_alert_rules | insert { name: $1, rule_kind: $2, query: $3, metric_column: $4, comparator: $5, threshold: $6, zscore_threshold: $7, slo_id: $8, for_secs: $9, eval_interval_secs: $10, severity: $11, channel_ids: $12, silenced_until_us: $13, state: $14, pending_since_us: $15, last_value: $16, last_eval_us: $17, enabled: $18, created_us: $19 } | returning id",
        &[
            txt(input.name.trim()),
            txt(&input.rule_kind),
            opt_txt(input.query.as_deref()),
            opt_txt(input.metric_column.as_deref()),
            txt(&input.comparator),
            Value::F64(input.threshold),
            input.zscore_threshold.map(Value::F64).unwrap_or(Value::Null),
            input.slo_id.map(Value::U64).unwrap_or(Value::Null),
            Value::U64(input.for_secs),
            Value::U64(input.eval_interval_secs.max(5)),
            txt(&input.severity),
            Value::Json(json!(input.channel_ids)),
            Value::Null,
            txt("ok"),
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Bool(input.enabled),
            Value::I64(now),
        ],
    ) {
        Ok(r) => r,
        Err(err) => return query_error(&err, request_id, None),
    };
    let id = res.rows.first().map(|r| val_u64(r.first())).unwrap_or(0);
    HttpResponse::json_value(
        201,
        &json!({ "id": id, "name": input.name.trim(), "state": "ok" }),
    )
}

/// `DELETE /v1/alerts/rules/{id}`
pub(crate) fn alerts_rules_delete(
    id_str: &str,
    session: &Session,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(resp) = require_cluster_admin(session, request_id) {
        return resp;
    }
    let Ok(id) = id_str.parse::<u64>() else {
        return error_response(
            400,
            "invalid_id",
            "rule id must be a u64",
            Some(request_id),
            None,
        );
    };
    if let Err(err) = ensure_alerting_schema(database, session) {
        return query_error(&err, request_id, None);
    }
    match database.execute_with_as(
        session,
        "_spyd_alert_rules | where id == $1 | delete",
        &[Value::U64(id)],
    ) {
        Ok(r) => HttpResponse::json_value(200, &json!({ "deleted": r.affected > 0, "id": id })),
        Err(err) => query_error(&err, request_id, None),
    }
}

#[derive(Deserialize)]
struct SilenceInput {
    #[serde(default = "default_silence_secs")]
    duration_secs: u64,
}

fn default_silence_secs() -> u64 {
    3600
}

/// `POST /v1/alerts/rules/{id}/silence`
pub(crate) fn alerts_rules_silence(
    id_str: &str,
    request: &HttpRequest,
    session: &Session,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(resp) = require_cluster_admin(session, request_id) {
        return resp;
    }
    let Ok(id) = id_str.parse::<u64>() else {
        return error_response(
            400,
            "invalid_id",
            "rule id must be a u64",
            Some(request_id),
            None,
        );
    };
    let input: SilenceInput = if request.body.is_empty() {
        SilenceInput {
            duration_secs: default_silence_secs(),
        }
    } else if !is_json(request.header("content-type")) {
        return error_response(
            415,
            "unsupported_media_type",
            "the body must be application/json",
            Some(request_id),
            None,
        );
    } else {
        match serde_json::from_slice(&request.body) {
            Ok(v) => v,
            Err(e) => {
                return error_response(400, "invalid_json", &e.to_string(), Some(request_id), None);
            }
        }
    };
    if let Err(err) = ensure_alerting_schema(database, session) {
        return query_error(&err, request_id, None);
    }
    let until = if input.duration_secs == 0 {
        None
    } else {
        Some(now_micros().saturating_add((input.duration_secs as i64).saturating_mul(1_000_000)))
    };
    match database.execute_with_as(
        session,
        "_spyd_alert_rules | where id == $1 | set { silenced_until_us: $2 }",
        &[Value::U64(id), until.map(Value::I64).unwrap_or(Value::Null)],
    ) {
        Ok(r) => HttpResponse::json_value(
            200,
            &json!({ "updated": r.affected > 0, "id": id, "silenced_until_us": until }),
        ),
        Err(err) => query_error(&err, request_id, None),
    }
}

/// `POST /v1/alerts/evaluate`
pub(crate) fn alerts_evaluate(
    session: &Session,
    context: &HttpContext,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(resp) = require_cluster_admin(session, request_id) {
        return resp;
    }
    let _g = context.alert_lock.lock();
    match evaluate_all_rules(database, session) {
        Ok(v) => HttpResponse::json_value(200, &v),
        Err(err) => query_error(&err, request_id, None),
    }
}

/// `GET /v1/alerts/events`
pub(crate) fn alerts_events_list(
    session: &Session,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(resp) = require_cluster_admin(session, request_id) {
        return resp;
    }
    if let Err(err) = ensure_alerting_schema(database, session) {
        return query_error(&err, request_id, None);
    }
    let res = match database.execute_as(
        session,
        "_spyd_alert_events | pick id, rule_id, rule_name, severity, state, value, threshold, summary, delivery_status, ts_us | sort ts_us desc | take 100",
    ) {
        Ok(r) => r,
        Err(err) => return query_error(&err, request_id, None),
    };
    let events: Vec<JsonValue> = res
        .rows
        .iter()
        .map(|r| {
            json!({
                "id": val_u64(r.first()),
                "rule_id": val_u64(r.get(1)),
                "rule_name": val_str(r.get(2)),
                "severity": val_str(r.get(3)),
                "state": val_str(r.get(4)),
                "value": val_opt_f64(r.get(5)),
                "threshold": val_opt_f64(r.get(6)),
                "summary": val_str(r.get(7)),
                "delivery_status": val_json(r.get(8)),
                "ts_us": val_i64(r.get(9)),
            })
        })
        .collect();
    HttpResponse::json_value(200, &json!({ "events": events }))
}
