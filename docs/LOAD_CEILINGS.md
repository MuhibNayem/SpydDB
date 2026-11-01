# Load ceilings and acceptance measurements

A load ceiling is a measured property of a commit, host, and workload. Do not
copy a number from another machine into a production promise.

## Reproduce

```sh
cargo bench -p sonic-bench --bench micro --locked -- --test
cargo bench -p sonic-bench --bench acceptance --locked -- --records 1000000 --reads 200000
```

The acceptance harness writes one million records and performs two hundred
thousand point reads. It reports point-read latency and the final store size.
Run it on the release host with the production filesystem; a result from a
developer laptop is not a capacity claim.

## Published result template

| Commit | Host | Storage | Records | Reads | p50 | p99 | Store bytes | Date |
|---|---|---|---|---|---|---|---|---|
| `<sha>` | `<cpu, memory>` | `<filesystem>` | 1,000,000 | 200,000 | `<measured>` | `<measured>` | `<measured>` | `<date>` |

The repository does not yet claim a production load ceiling. A published
result must include the exact command, commit, and host; otherwise it is only a
smoke test.

## Current concrete bounds

- Query memory: `Limits::max_query_memory`.
- Result rows: `Limits::max_result_rows`.
- Write rows: `Limits::max_write_rows`.
- Server connections: `SonicConfig::network.max_connections`.
- Frame size: `ServerConfig::max_frame_bytes`.
- Tenant connection/query admission: `ServerConfig::tenant_quotas`.
- WAL segment, memtable, pool, and storage bounds: validated in
  `SonicConfig::validate`.
