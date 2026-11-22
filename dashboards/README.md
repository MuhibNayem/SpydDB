# SonicDB observability assets

- `sonicdb.json` is a Grafana dashboard for the Prometheus metrics endpoint.
- `sonicdb-alerts.yml` is a Prometheus rule file for availability, authentication,
  query and HTTP failures, query latency, cancellation, and frame rejection.

## Scrape configuration

Point Prometheus at the server's `/metrics` endpoint:

```yaml
scrape_configs:
  - job_name: sonicdb
    metrics_path: /metrics
    static_configs:
      - targets: ["127.0.0.1:9090"]
```

The job name must be `sonicdb` for the `SonicDBReadinessLost` rule. If the job
uses another name, update that rule to match.

## Rule loading

```yaml
rule_files:
  - /etc/prometheus/sonicdb-alerts.yml
```

Reload Prometheus after changing the file:

```sh
promtool check rules /etc/prometheus/sonicdb-alerts.yml
curl -X POST http://127.0.0.1:9090/-/reload
```

Each alert carries a `runbook` annotation that points to the metrics and
operating guidance in `docs/OPERATIONS.md`.
