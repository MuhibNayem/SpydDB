//! Production Synthetic Monitoring runner (HTTP/HTTPS & TCP probes) storing
//! run outcomes into `otel_synthetics_runs`.

use std::sync::Arc;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use spyd_core::types::datum::Value;
use spyd_core::{SpydError, SpydResult};
use spyd_query::Database;
use spyd_query::security::Session;

use crate::otlp_ingest::{ensure_observability_schema, value_f64, value_i64, value_str, value_u64};
use crate::outbound::{send_http, tcp_connect_probe};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyntheticMonitor {
    pub id: u64,
    pub name: String,
    pub kind: String,
    pub target: String,
    pub method: String,
    pub expected_status: Option<u16>,
    pub assert_body_contains: Option<String>,
    pub interval_secs: u64,
    pub timeout_ms: u64,
    pub enabled: bool,
    pub created_at_us: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyntheticRun {
    pub id: u64,
    pub monitor_id: u64,
    pub monitor_name: String,
    pub status: String,
    pub http_status: Option<u16>,
    pub latency_ms: f64,
    pub error: Option<String>,
    pub ts_us: i64,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateSyntheticInput {
    pub name: String,
    #[serde(default = "default_kind")]
    pub kind: String,
    pub target: String,
    #[serde(default = "default_method")]
    pub method: String,
    #[serde(default = "default_expected_status")]
    pub expected_status: Option<u16>,
    #[serde(default)]
    pub assert_body_contains: Option<String>,
    #[serde(default = "default_interval")]
    pub interval_secs: u64,
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
    #[serde(default = "default_enabled")]
    pub enabled: bool,
}

fn default_kind() -> String {
    "http".to_owned()
}
fn default_method() -> String {
    "GET".to_owned()
}
fn default_expected_status() -> Option<u16> {
    Some(200)
}
fn default_interval() -> u64 {
    60
}
fn default_timeout_ms() -> u64 {
    5_000
}
fn default_enabled() -> bool {
    true
}

fn txt(s: &str) -> Value {
    Value::Text(Arc::from(s))
}

fn opt_txt(s: Option<&str>) -> Value {
    match s {
        Some(v) if !v.is_empty() => txt(v),
        _ => Value::Null,
    }
}

pub fn list_monitors(database: &Database, session: &Session) -> SpydResult<Vec<SyntheticMonitor>> {
    ensure_observability_schema(database, session)?;
    let res = database.execute_as(
        session,
        "otel_synthetics_monitors | sort id desc | take 200",
    )?;
    Ok(res
        .rows
        .iter()
        .map(|row| SyntheticMonitor {
            id: value_u64(row.first()),
            name: value_str(row.get(1)).unwrap_or_default(),
            kind: value_str(row.get(2)).unwrap_or_else(|| "http".to_owned()),
            target: value_str(row.get(3)).unwrap_or_default(),
            method: value_str(row.get(4)).unwrap_or_else(|| "GET".to_owned()),
            expected_status: match row.get(5) {
                Some(Value::U16(s)) => Some(*s),
                Some(Value::U64(s)) => Some(*s as u16),
                Some(Value::I64(s)) => Some(*s as u16),
                _ => None,
            },
            assert_body_contains: value_str(row.get(6)),
            interval_secs: value_u64(row.get(7)),
            timeout_ms: value_u64(row.get(8)),
            enabled: matches!(row.get(9), Some(Value::Bool(true))),
            created_at_us: value_i64(row.get(10)),
        })
        .collect())
}

pub fn list_runs(
    database: &Database,
    session: &Session,
    limit: u64,
) -> SpydResult<Vec<SyntheticRun>> {
    ensure_observability_schema(database, session)?;
    let res = database.execute_as(
        session,
        &format!(
            "otel_synthetics_runs | sort ts_us desc | take {}",
            limit.clamp(1, 500)
        ),
    )?;
    Ok(res
        .rows
        .iter()
        .map(|row| SyntheticRun {
            id: value_u64(row.first()),
            monitor_id: value_u64(row.get(1)),
            monitor_name: value_str(row.get(2)).unwrap_or_default(),
            status: value_str(row.get(3)).unwrap_or_default(),
            http_status: match row.get(4) {
                Some(Value::U16(s)) => Some(*s),
                Some(Value::U64(s)) => Some(*s as u16),
                Some(Value::I64(s)) => Some(*s as u16),
                _ => None,
            },
            latency_ms: value_f64(row.get(5)),
            error: value_str(row.get(6)),
            ts_us: value_i64(row.get(7)),
        })
        .collect())
}

pub fn create_monitor(
    database: &Database,
    session: &Session,
    input: CreateSyntheticInput,
) -> SpydResult<u64> {
    if input.name.trim().is_empty() || input.target.trim().is_empty() {
        return Err(SpydError::InvalidArgument(
            "synthetic monitor requires non-empty `name` and `target`".to_owned(),
        ));
    }
    let kind = input.kind.trim().to_ascii_lowercase();
    if kind != "http" && kind != "tcp" {
        return Err(SpydError::InvalidArgument(
            "synthetic `kind` must be `http` or `tcp`".to_owned(),
        ));
    }
    if kind == "http" {
        crate::outbound::OutboundEndpoint::parse(input.target.trim())?;
    }
    let method = input.method.trim().to_ascii_uppercase();
    if !matches!(method.as_str(), "GET" | "HEAD" | "POST") {
        return Err(SpydError::InvalidArgument(
            "synthetic HTTP `method` must be GET, HEAD, or POST".to_owned(),
        ));
    }
    ensure_observability_schema(database, session)?;
    let now_us = chrono::Utc::now().timestamp_micros();
    let res = database.execute_with_as(
        session,
        "otel_synthetics_monitors | insert { name: $1, kind: $2, target: $3, method: $4, expected_status: $5, assert_body_contains: $6, interval_secs: $7, timeout_ms: $8, enabled: $9, created_at_us: $10 } | returning id",
        &[
            txt(input.name.trim()),
            txt(&kind),
            txt(input.target.trim()),
            txt(&method),
            input.expected_status.map(Value::U16).unwrap_or(Value::Null),
            opt_txt(input.assert_body_contains.as_deref()),
            Value::U64(input.interval_secs.clamp(5, 86_400)),
            Value::U64(input.timeout_ms.clamp(100, 30_000)),
            Value::Bool(input.enabled),
            Value::I64(now_us),
        ],
    )?;
    Ok(res.rows.first().map(|r| value_u64(r.first())).unwrap_or(0))
}

pub fn delete_monitor(database: &Database, session: &Session, id: u64) -> SpydResult<bool> {
    ensure_observability_schema(database, session)?;
    let res = database.execute_with_as(
        session,
        "otel_synthetics_monitors | where id == $1 | delete",
        &[Value::U64(id)],
    )?;
    let _ = database.execute_with_as(
        session,
        "otel_synthetics_runs | where monitor_id == $1 | delete",
        &[Value::U64(id)],
    );
    Ok(res.affected > 0)
}

/// Executes one monitor or all enabled monitors, persisting results in `otel_synthetics_runs`.
pub fn run_monitors(
    database: &Database,
    session: &Session,
    monitor_id: Option<u64>,
) -> SpydResult<Vec<SyntheticRun>> {
    let monitors = list_monitors(database, session)?;
    let mut results = Vec::new();
    for m in monitors {
        if let Some(target_id) = monitor_id {
            if m.id != target_id {
                continue;
            }
        } else if !m.enabled {
            continue;
        }
        let outcome = execute_single_probe(&m);
        let res = database.execute_with_as(
            session,
            "otel_synthetics_runs | insert { monitor_id: $1, monitor_name: $2, status: $3, http_status: $4, latency_ms: $5, error: $6, ts_us: $7 } | returning id",
            &[
                Value::U64(outcome.monitor_id),
                txt(&outcome.monitor_name),
                txt(&outcome.status),
                outcome.http_status.map(Value::U16).unwrap_or(Value::Null),
                Value::F64(outcome.latency_ms),
                opt_txt(outcome.error.as_deref()),
                Value::I64(outcome.ts_us),
            ],
        )?;
        let mut stored = outcome;
        stored.id = res.rows.first().map(|r| value_u64(r.first())).unwrap_or(0);
        results.push(stored);
    }
    Ok(results)
}

fn execute_single_probe(monitor: &SyntheticMonitor) -> SyntheticRun {
    let started = Instant::now();
    let ts_us = chrono::Utc::now().timestamp_micros();
    let timeout = Duration::from_millis(monitor.timeout_ms.clamp(100, 30_000));
    if monitor.kind == "tcp" {
        return match tcp_connect_probe(&monitor.target, timeout) {
            Ok(()) => SyntheticRun {
                id: 0,
                monitor_id: monitor.id,
                monitor_name: monitor.name.clone(),
                status: "ok".to_owned(),
                http_status: None,
                latency_ms: started.elapsed().as_secs_f64() * 1000.0,
                error: None,
                ts_us,
            },
            Err(err) => SyntheticRun {
                id: 0,
                monitor_id: monitor.id,
                monitor_name: monitor.name.clone(),
                status: "fail".to_owned(),
                http_status: None,
                latency_ms: started.elapsed().as_secs_f64() * 1000.0,
                error: Some(err),
                ts_us,
            },
        };
    }

    match send_http(&monitor.target, &monitor.method, &[], None, timeout) {
        Ok(resp) => {
            let latency_ms = started.elapsed().as_secs_f64() * 1000.0;
            if let Some(expected) = monitor.expected_status
                && resp.status != expected
            {
                return SyntheticRun {
                    id: 0,
                    monitor_id: monitor.id,
                    monitor_name: monitor.name.clone(),
                    status: "fail".to_owned(),
                    http_status: Some(resp.status),
                    latency_ms,
                    error: Some(format!("expected HTTP {expected}, got {}", resp.status)),
                    ts_us,
                };
            }
            if let Some(needle) = monitor
                .assert_body_contains
                .as_deref()
                .filter(|s| !s.is_empty())
            {
                let text = String::from_utf8_lossy(&resp.body);
                if !text.contains(needle) {
                    return SyntheticRun {
                        id: 0,
                        monitor_id: monitor.id,
                        monitor_name: monitor.name.clone(),
                        status: "fail".to_owned(),
                        http_status: Some(resp.status),
                        latency_ms,
                        error: Some(format!(
                            "response body missing expected substring `{needle}`"
                        )),
                        ts_us,
                    };
                }
            }
            SyntheticRun {
                id: 0,
                monitor_id: monitor.id,
                monitor_name: monitor.name.clone(),
                status: "ok".to_owned(),
                http_status: Some(resp.status),
                latency_ms,
                error: None,
                ts_us,
            }
        }
        Err(err) => SyntheticRun {
            id: 0,
            monitor_id: monitor.id,
            monitor_name: monitor.name.clone(),
            status: "fail".to_owned(),
            http_status: None,
            latency_ms: started.elapsed().as_secs_f64() * 1000.0,
            error: Some(err),
            ts_us,
        },
    }
}
