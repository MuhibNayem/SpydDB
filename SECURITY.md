# Security policy

SonicDB is pre-production software. Do not expose it to untrusted networks
without TLS and a reviewed credential configuration.

## Reporting a vulnerability

Report suspected vulnerabilities privately to the maintainers through the
repository's private security-advisory channel. Do not open a public issue
before a fix or mitigation has been agreed. Include:

- the affected version or commit;
- a minimal reproduction;
- the impact and the assets at risk;
- whether the issue is reachable with token, SCRAM, mTLS, or system access.

The maintainers will acknowledge the report, reproduce it, and coordinate a
disclosure date. There is no bug-bounty or response-time guarantee yet.

## Supported security controls

The current tree implements deny-by-default RBAC, row policies, an immutable
hash-chained audit log, token authentication, SCRAM-SHA-256 verifiers, TLS
1.3, optional mTLS, query cancellation, per-peer authentication failure
limits, and per-tenant connection/query quotas.

The following are explicitly **not** implemented and must not be sold as
present: column encryption, blind indexes, field masking, ABAC, key rotation,
storage-level tenant quotas, independent penetration testing, and formal
compliance evidence. See `docs/THREAT_MODEL.md` for the current boundary.
