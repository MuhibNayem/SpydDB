# Embedded Web Studio

**Embedded Web Studio** is a complete Svelte 5 database workbench compiled directly inside the `spyd-server` binary under `/studio`. It requires no external Node server, sidecar container, or separate firewall port.

## Opening & Authenticating

Once `http_bind` is configured in `server.json`, navigate to:

- **TLS production / Staging:** `https://<host>:8080/studio`
- **Local loopback development:** `http://127.0.0.1:8080/studio`

### Supported Sign-In Methods

1. **Bearer Token / API Key:** Paste a configured static token or JWT from `tokens`.
2. **Username & Password (SCRAM):** Sign in with any credential configured in `scram`.
3. **SSO (OIDC / SAML):** Redirect through configured enterprise identity providers via `/v1/auth/*`.

Operators can choose whether the session credential persists across browser restarts (`localStorage`) or remains scoped strictly to the current browser tab (`sessionStorage`).

> **Security Isolation:** Every `/studio/*` route enforces a strict Content-Security-Policy (`default-src 'self'`, `script-src 'self'`, `style-src 'self'`, `frame-ancestors 'none'`) and fail-closed `404` responses on missing assets.

## Workspaces Overview

| Workspace | Route | Purpose |
|---|---|---|
| **Explore** | `/studio/data` | Browse collection rows, apply inline expression filters, toggle visible columns, inspect full JSON/document payloads, and create/edit/delete rows |
| **Schema** | `/studio/schema` | View collection columns, nullability, defaults, storage layouts (`Row` vs `Columnar`), indexes (`B-Tree`, `Unique`, `Fulltext`, `HNSW`, `R-Tree`, `Blind`), foreign keys, and views |
| **Search** | `/studio/search` | Query full-text BM25 indexes across all collections with highlighted matching terms, collection facet counts, and normalized relevance score bars |
| **Query** | `/studio/query` | Multi-tab CodeMirror SpydQL editor with syntax highlighting, positional parameters (`$1`, `$2`), execution timing, sortable results grid, JSON inspector, and CSV/JSON export |
| **Security** | `/studio/security` | Manage RBAC roles and permissions, row-level security (`filter` / `deny`), role-scoped field masks (`mask email as "***" for role(...)`), user role bindings, and live SHA-256 hash-chain audit verification |
| **Monitor** | `/studio/monitor` | Live polling telemetry for QPS throughput, failed query percentage, latency distribution buckets, WAL LSN position, buffer pool hit ratio, running queries, and Raft/cluster node status |
| **APM** | `/studio/apm` | Service RED metrics, interactive service dependency map, distributed trace search and waterfall span sheet, grouped error fingerprints, Web Vitals RUM metrics, CPU flamegraphs, and synthetic uptime checks |
| **Alerts** | `/studio/alerts` | Multi-window SLO burn-rate dashboards, `spydql_threshold` / `ml_anomaly` / `slo_burn_rate` rules, mute/silence windows, alert history, and Slack / PagerDuty / Webhook channels |

## RBAC Enforcement Inside Studio

Studio never bypasses engine authorization:

- All queries executed in **Explore**, **Schema**, **Search**, and **Query** respect the logged-in session's exact roles, row policies, ABAC attributes, and field masks.
- If an authenticated user lacks administrative security privileges, the **Security** workspace automatically switches into an audited read-only posture instead of showing broken mutation errors.

## Sea-Glass Light & Obsidian Dark Themes

Use the theme switch in the Studio sidebar at any time to toggle between calm **Sea-Glass Light** (low-glare frosted daylight palette) and **Obsidian Dark** (muted slate dark mode tuned for extended incident triage).
