# Operator drills

These drills were completed on 2026-11-03 against a Linux host and the debug
server build. They exercise the single-node operating surface documented in
[OPERATIONS.md](./OPERATIONS.md); they are not a claim of distributed failover.

## Readiness and graceful restart

Run:

```sh
scripts/operator_drills.sh
```

The script builds the debug server if needed, starts it on free loopback ports,
and uses a temporary data directory. It performs these steps:

1. probes `/healthz` and `/readyz`;
2. writes a collection and row through `POST /v1/query`;
3. sends `SIGTERM`;
4. waits for the process to exit;
5. restarts on the same data directory and reads the row back.

Measured output:

| Step | Result |
|---|---|
| First readiness | healthz after 131 ms; `/readyz` 200 |
| Liveness | `/healthz` 200 |
| Write | acknowledged |
| SIGTERM drain and exit | 137 ms |
| Restart | healthz after 127 ms |
| Recovery | row `survives` returned |

The readiness-503-during-drain behavior is covered separately by
`health_readiness_and_metrics_report_the_server_state` in
`crates/sonic-server/tests/server.rs`: it drains the listener, observes
`/readyz` 503, and observes `/healthz` 200.

### Defect found and fixed

The first drill exposed a 60-second process exit delay. The WAL archiver and
version collector slept for their full configured interval before noticing the
stop flag, and their handles then joined that sleep. Both loops now use
`park_timeout`/`unpark`, and the handles wake immediately on drop. The
regression test is:

```sh
cargo test -p sonic-query --test transactions \
  background_collectors_stop_without_waiting_for_their_interval -- --nocapture
```

## Backup and recovery

The isolated-host base-backup restore and exact-LSN WAL restore drills are
covered by:

```sh
cargo test -p sonic-query --test transactions \
  a_backup_restores_on_an_isolated_host_copy_with_its_rows -- --nocapture
cargo test -p sonic-query --test transactions \
  a_base_backup_and_wal_archive_restore_to_an_exact_lsn -- --nocapture
```

The isolated-host restore measured 59.96 ms and completed inside the 30-second
bound. The WAL drill restores a base backup plus archive to an exact LSN and
verifies the rows at that point.

## Upgrade and rollback

The automated format-marker upgrade and pre-upgrade-backup rollback rehearsal
is documented in [UPGRADE.md](./UPGRADE.md#automated-rehearsal) and completed
in 115.7 ms.

## Observability

The Prometheus rules are validated with:

```sh
python3 - <<'PY'
import yaml
with open("dashboards/sonicdb-alerts.yml") as handle:
    rules = [r for g in yaml.safe_load(handle)["groups"] for r in g["rules"]]
assert len(rules) == 7
print("validated", len(rules), "alert rules")
PY
```

The Grafana dashboard and alert rules are described in
[dashboards/README.md](../dashboards/README.md).

## Drill checklist

- [x] readiness and liveness probes
- [x] authenticated write
- [x] graceful SIGTERM drain and exit
- [x] restart on the same data with acknowledged row preserved
- [x] readiness 503 while draining
- [x] isolated-host backup restore
- [x] exact-LSN WAL restore
- [x] format-marker upgrade and backup rollback
- [x] Prometheus rule validation
