# Durable Raft storage core

**P1-17 is complete.** This core is activated from the server's own
configuration file, transfers state to a lagging follower by snapshot, and
changes membership through the log. What is *not* claimed is a deployed
multi-host service: the three-node run is three servers over real sockets within
one test process, not three machines.

`spyd-raft` connects raft-rs 0.7 to the physical SpydDB storage commit
boundary. It uses the existing engine and WAL rather than treating a
successful asynchronous archive refresh as a quorum commit. A `raft` section in
the server's configuration file — `id`, `cluster_id`, `voters`, `peer_bind`, the
peers with their certificate pins, this node's certificate and key, the verifying
CA, an optional bootstrap digest, and the tick and timeout — is validated when the
file is read and started **before the listener binds**, so every write from the
first client is committed through the cluster. A server without that section
remains standalone, or uses the separately documented asynchronous shipping API.

## Implemented path

1. `Node::start` receives a shared reference to a `StorageEngine`, validates the
   node/voter/cluster/bootstrap configuration, loads durable log state, and
   installs a `StorageReplication` gate.
2. Public `put`, `delete`, and `write_batch` calls on that engine submit their
   physical operations to the consensus worker. Application data, catalog
   records, version heads/history, and out-of-line chunks all cross this
   boundary when written through those APIs.
3. Raft log entries and HardState are persisted through the existing
   synchronous/group-commit WAL. Outbound messages wait until their required
   durable state is stored. Asynchronous WAL acknowledgement is refused.
4. A committed entry applies its operations and node-local applied index in
   one storage WAL batch. Replaying an already applied index is idempotent;
   skipping an index is refused. Only after local durable application does a
   successful write callback return to its caller.
5. ReadIndex requests perform a quorum round trip and wait for application
   through the returned index. A follower or isolated old leader cannot
   successfully complete the read barrier. This API is available at the
   engine boundary and is now used by database query entry/completion scopes,
   prepared execution, transactions, SQL metadata translation and frontend
   metadata/session guards.

A proposal timeout or leadership change can have an unknown outcome. A write
that was proposed can commit later even if its caller receives an error. Do
not blindly retry non-idempotent logical operations. `SpydError::Replication`
now carries `outcome_unknown`; a later barrier failure or multi-step failure
after successful physical writes preserves that uncertainty. HTTP returns 503
with `replication_unavailable` or `commit_outcome_unknown`; gRPC returns
Unavailable with the corresponding code. Pgwire preserves typed transaction
errors and uses SQLSTATE `57P03` or `08007`. The legacy SpydWire error frame
still carries error text; structured native error metadata remains work.

## Query/session integration

`Database::configure_replication` installs the storage service while the
database is exclusively owned. Normal query execution then:

- obtains a quorum barrier and drains earlier proposals through a captured log
  index, even when heartbeat traffic succeeds but append traffic is blocked;
- reloads the durable catalog, security policies, logical commit clock and
  retention floor on a new term or recovered commit state; clears cached
  reservations/results and increments the database replication epoch;
- carries a thread-bound planning term to physical write proposals, so an old
  plan cannot write after the same node loses and regains leadership;
- validates successful completion and preserves uncertain write outcomes;
- expires transactions from prior epochs, and binds prepared plans to both
  catalog generation and a unique database-instance identity.

Replicated database execution scopes serialize across threads for state
synchronization, but are reentrant for streaming callbacks. Transactions keep
snapshot semantics between calls. Standalone databases retain the existing
concurrent path. This is a correctness implementation, not a claim of parallel
cluster query scheduling or a measured throughput target.

Database restart defers unfinished-index/reclaim/materialized-build recovery
until an attached leader has a confirmed term. Checkpoint/GC and manual tiering
are leader-fenced. SQL translation/catalog queries synchronize state before
consulting metadata. Non-aggregate SQL ORDER BY now keeps non-selected source
columns until sorting and resolves selected output aliases before projecting.

Pgwire checks connection epochs before messages and idle notification delivery.
A leadership/session change closes the connection, discarding portals, cursors,
COPY state and the transaction actor. HTTP catalog metadata refuses followers;
ordinary HTTP/gRPC/SpydWire data operations use the guarded database paths.
Raw `Database::catalog`/`engine` access remains trusted local diagnostic access,
not a linearizable public query substitute.

The integration follows the persistence/advance contract in the upstream
[raft-rs API](https://docs.rs/raft/0.7.0/raft/) and
[RawNode reference](https://docs.rs/raft/0.7.0/raft/raw_node/struct.RawNode.html).

## Persistence and fencing

Consensus metadata occupies reserved node-local namespace `0x7B` in the same
storage engine. It therefore inherits page/WAL checksums, double-write
recovery, filesystem permissions, and storage encryption. No separate
plaintext Raft log file is created.

- Node/cluster/configuration binding: `0x7B, 0`.
- Atomic applied index: `0x7B, 1`.
- HardState, last log index, and static ConfState: `0x7B, 2..4`.
- Log entry headers: `0x7B, 0x10, index`.
- Immutable content-addressed log chunks: `0x7B, 0x11, SHA-256, chunk`.

Chunks are stored before publication. Entry headers, tail truncation, and
HardState publish together in one atomic WAL batch. A crash cannot expose a
new-term prefix followed by an obsolete tail because only part of that
metadata update reached the log. Replay verifies hashes, entry indexes,
commit bounds, and the applied index. Missing/damaged data refuses startup.

`ReplicaApply` is a trusted capability owned by the consensus worker. Its
metadata API cannot modify application namespaces, cluster binding, or the
applied index. Its application API cannot modify consensus metadata. Ordinary
replicated proposals cannot change node-local consensus records.

A cluster binding survives restart. Opening that store without its consensus
service refuses writes; there is no automatic fallback to standalone mode.
Changing cluster/node/static-voter/bootstrap identity is refused. A binding
probe that encounters page corruption fences writes while preserving the
engine's existing deferred read-corruption reporting behavior.

`Node` owns the worker lifecycle. `shutdown` or dropping it stops and joins the worker and
leaves the engine fenced. Reattachment requires reopening the engine with the
same configuration; it does not detach back to standalone writes.

## Bootstrap and transport

Every initial voter must have identical application bytes. By default a new
node accepts only an empty application store. `state_digest` can hash a
prepared seed image, and `NodeConfig::bootstrap_digest` explicitly names that
same seed for all voters. It remains part of cluster identity after restart.
This is not automatic snapshot/bootstrap distribution. A fresh, unrelated
nonempty store is never silently joined to a cluster.

Membership is static. Each message carries a fingerprint of the cluster,
initial image, and voter configuration. The mailbox checks this fingerprint,
source membership, destination, frame size, and queue capacity. The transport
trait requires bounded/non-blocking sends and authenticated peers. In addition
to the fault-injecting test transport, `spyd_raft::network` provides a real
bounded TCP/mutual-TLS transport. It is available through the library; the
standalone server still needs cluster activation configuration.

Mailboxes and pending client requests are bounded. Physical batch admission
reserves room for the applied-index record inside the 1 MiB WAL payload.
Metadata persistence batches use encoded bytes rather than an operation-count
assumption. Message frames are bounded; malformed batch frames are refused by
length, type, flags, and CRC checks.

## TCP/mutual-TLS transport

`NetworkTransport::bind(NetworkConfig, TlsIdentity)` binds the peer listener
and starts a dedicated two-thread async runtime. Construct it before
`Node::start`, pass an `Arc` clone as the node transport, then call
`transport.attach(node.mailbox())` before campaigning. Attach checks that the
local ID and all other peer IDs exactly match the static voter set.

Each node needs a distinct CA-signed leaf certificate and key. The local
`TlsIdentity` includes the complete chain, private key and trusted root store.
Every `Peer` contains its immutable ID, socket address, validated server DNS/IP
SAN and SHA-256 DER leaf-certificate pin. Certificates cannot share peer IDs or
pins, and the local certificate cannot authorize a remote voter. Both endpoints
require TLS 1.3 and ALPN `spyddb-raft/1`. The client checks the CA, server SAN
and expected pin; the server requires a valid client certificate and maps its
pin to an authorized voter. Early data is disabled. Pin changes currently
require coordinated restart; automatic credential rotation remains work.

Every encrypted frame contains the `SDBRAFT1` magic, big-endian payload size,
source/destination IDs, cluster fingerprint and protobuf Raft message. Header
and protobuf IDs must match the authenticated peer and local destination.
The fingerprint must match the attached mailbox before payload decoding.
Malformed, oversized, foreign-cluster or impersonated frames close the
connection. Snapshot frames remain refused until real snapshot installation
is implemented; accepting a placeholder would risk losing database state.

`send` never waits for a socket: it reserves a byte budget and uses a bounded
per-peer queue. One worker per destination reuses its TLS connection. Failed
frames are dropped for Raft to retransmit; the transport never independently
retries application writes. Defaults are 32 queued frames per peer, 2 MiB
maximum protobuf payload and separate 32 MiB aggregate incoming/outgoing
buffer budgets. Admission can fail below the frame ceiling if the byte budget
is exhausted. Incoming decode allocations are charged before protobuf
parsing; those permits stay attached to queued mailbox messages until the
consensus worker processes them. This also bounds amplification from tiny
repeated entries/unknown fields. These limits cover transport buffers and
queued decoding, not the database's separate retained-log budget.

Connections, queue sizes, frame sizes, budgets and timeouts have validated
upper bounds. The default connection cap is twice the number of remote peers
(minimum two), and the default deadline is two seconds for an entire handshake
or frame, so sending one byte at a time cannot renew it. The cap includes
unauthenticated handshakes. Shutdown aborts all socket tasks and joins the
runtime thread; stalled peers do not keep background workers alive. Counters
expose delivered/rejected frames/connections and failed outgoing frames.

`cargo test -p spyd-raft --test network` uses real loopback sockets, distinct
certificates and three durable stores. It covers commit/failover, stale-leader
refusal, a restarted node catching up, missing/unpinned client certificates,
server pin/SAN mismatch, spoofed header/body identities, malformed and
oversized frames, wrong configuration, connection/handshake/frame deadlines,
queue backpressure, decode-memory admission and prompt shutdown. These are
real network-library tests in one process, not a deployed cluster-service or
multi-process frontend qualification.

## What remains

Snapshots, log compaction, dynamic membership and server activation are
implemented and proved (see `Implementation and evidence` below). What is not:

- **A deployed multi-host cluster.** The three-node run is three servers over
  real sockets within one test process, not three machines. Everything such a
  deployment exercises — activation from a configuration file, quorum commits,
  snapshot transfer, membership change — is implemented; the run across separate
  hosts is not, and no production HA service is claimed.
- **Peer identity and credential rotation.** A peer is authorized by a
  certificate pin fixed at configuration; rotating one is a restart with a new
  configuration, not a live operation.
- **A replicated coordinator for distributed transactions.** The decision record
  is durable in the Raft log, so a participant finishes from its own copy when it
  recovers; nothing elects a replacement coordinator if the one driving a
  transaction dies. That is coordinator availability, not correctness.
- **Cluster-wide maintenance and key distribution.** `backup_to`, local
  `rotate_keyring` and `retire_old_keys` refuse a cluster-bound database until the
  coordination exists. Standalone behaviour is unchanged.
- **Structured native SpydWire error metadata** for an uncertain commit. The
  protocol reports a typed string; a driver cannot distinguish "this failed" from
  "this may have committed" without reading it.

The retained in-memory log keeps an admission budget (64 MiB by default) even
though compaction exists, because compaction is driven by snapshots and a cluster
whose followers never fall far behind never takes one. At the limit new proposals
are refused; follower persistence exhaustion stops that worker. This is not an
overall disk quota: overwritten or unpublished content-addressed chunks can remain
on disk. The storage engine's disk admission controls remain separate.

## Implementation and evidence

- **Server activation**: `RaftFiles` in the server's configuration, validated at
  load and started before the listener binds. Proved by
  `three_configured_nodes_form_one_cluster_and_commit_through_a_server_path`,
  which starts three nodes from three configuration files, requires a leader, and
  requires all three stores to have applied a replicated row.
- **Snapshots and durable compaction**: `DurableLog::snapshot` answers the
  applied state; `DurableLog::compact_log` records the durable `COMPACT` floor
  anchor `[0x7B, 5]` and prunes obsolete log entries while preserving restart
  safety. Proved by `compact_log_survives_restart_and_frees_retention_budget`,
  `a_snapshot_image_round_trips_and_refuses_damage`, and
  `installing_a_snapshot_replaces_the_state_at_its_index_and_compacts_the_log`.
- **Pipelined Raft, Multi-Raft (`SDBRAFT2`), concurrent read fastpath, and chaos qualification**:
  `Worker::run` coalesces up to 64 inbound `Propose` requests per tick;
  `NetworkTransport` multiplexes per-group mTLS frames using magic `SDBRAFT2`
  with deterministic `derive_group_cluster_id` domain separation;
  `MultiRaftEngine` isolates per-shard Raft groups so one shard partition does
  not stall unrelated groups; and `Database` uses recursive read locks for
  read-only queries alongside exclusive write locks. Qualified across faulted
  schedules (directional partitions, packet drops, out-of-order delivery, crash
  restarts, snapshot catch-up, Multi-Raft isolation, and concurrent load soak) in
  `crates/spyd-raft/tests/chaos_multiraft.rs` (5 tests).
- **Dynamic membership**: `Node::change_voter`, with the durable configuration
  winning on restart and four refusals by name. Proved by
  `a_membership_change_commits_and_the_durable_configuration_keeps_it` and
  `a_membership_change_that_would_break_the_cluster_is_refused`.

## Evidence and commands

```sh
ulimit -c 0
cargo test -p spyd-raft --all-features
cargo test -p spyd-storage
cargo test -p spyd-storage --lib replication::tests
cargo check --all-targets --all-features
cargo clippy --all-targets --all-features -- -D warnings
```

Tests use three real durable storage engines with a fault-injecting
in-process transport. They cover quorum writes, leader replacement, minority
write/read-barrier refusal, old-leader fencing, rejoin/catch-up, full restart,
bootstrap/configuration mismatch refusal, chunk corruption, encrypted log and
application data, frame validation, atomic tail replacement, ordered/idempotent
application, metadata namespace isolation, and asynchronous-durability refusal.

Two child-process cases abort all three nodes immediately before or after
committed state-machine application, reopen every store, and verify atomic
recovery and a second restart. These tests establish these bounded cases; they
are not network-service qualification or Jepsen certification.

Query-layer verification: `cargo test -p spyd-query --test raft_queries`
covers new-leader catalog/clock refresh, uncertainty draining while only append
traffic is blocked, old-leader/regained-leader fencing, auto-increment
reservations, prepared instance/epoch expiry, transaction snapshots, reentrant
streaming callbacks, database restart, maintenance gating, and RBAC/RLS/masks.
Frontend unit tests use a controlled durable commit/role adapter to test
metadata refusal, session epoch expiry, typed transaction errors and completion
barrier uncertainty. Existing loopback frontend tests remain separate; these
are not authenticated multi-process cluster-service qualification.
