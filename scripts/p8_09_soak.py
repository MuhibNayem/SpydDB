#!/usr/bin/env python3
"""The P8-09 long-running soak harness.

One ``sonic-server`` child, one data directory, and an evidence trail on disk:

* ``run.json``        the exact arguments and host facts of this run
* ``soak.jsonl``      append-only lifecycle and invariant events
* ``metrics.jsonl``   one sample per metrics interval
* ``checkpoints.jsonl`` one record per checkpoint/restart cycle
* ``state.json``      the resumable ledger (atomic replace)
* ``server.log``      the server's stdout and stderr, appended across restarts

The workload is deliberately boring so that failures are informative: every
writer owns an interleaved id range and inserts rows whose payload is a pure
function of the id, so any row can be verified from first principles. Readers
check that the row count never decreases, never exceeds the acknowledged count,
and that sampled rows still carry the correct payload.

A checkpoint quiesces every writer, closes the client sockets, stops the server
(either SIGTERM or SIGKILL), restarts it on the same data directory, and then
verifies the exact row ledger before releasing the workers. That is the
"checkpoint/restart cycle" the P8-09 entry asks for.

Run it through ``scripts/p8_09_soak.sh`` or directly:

    python3 scripts/p8_09_soak.py --duration 72h --workers 8 --readers 2 \
        --checkpoint-every 30m --keep-workdir always

Everything is bounded and cleanable: the harness owns its work directory, stops
its own server on every exit path, and removes the directory on a clean run
unless ``--keep-workdir always`` is given.
"""

from __future__ import annotations

import argparse
import json
import os
import random
import shutil
import signal
import sys
import threading
import time
import traceback
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))

import p8_09_common as common


# ---------------------------------------------------------------------------
# Options
# ---------------------------------------------------------------------------


@dataclass
class Options:
    duration: float = 3600.0
    workers: int = 4
    readers: int = 2
    ops_per_second: float = 25.0
    batch_size: int = 8
    read_ratio: float = 0.10
    payload_bytes: int = 64
    checkpoint_every: float = 600.0
    max_checkpoints: int = 0
    restart_mode: str = "term"
    metrics_interval: float = 5.0
    max_bytes_per_row: int = 2048
    baseline_bytes: int = 256 * 1024 * 1024
    min_free_bytes: int = 1024 * 1024 * 1024
    max_errors: int = 50
    max_retries: int = 5
    quiesce_timeout: float = 120.0
    scan_limit: int = 2_000_000
    audit_retention: int = 3600
    audit_segment_bytes: int = 4 * 1024 * 1024
    version_gc_interval: int = 30
    version_retention: int = 300
    collection: str = "p8_09_soak"
    token: str = "p8-09-soak-token"
    user: str = "p8soak"
    seed: int = 20260909
    workdir: str | None = None
    keep_workdir: str = "auto"
    resume: bool = False
    binary: Path = field(default_factory=common.default_binary)
    start_timeout: float = 60.0
    quiet: bool = False


# ---------------------------------------------------------------------------
# Workload shapes
# ---------------------------------------------------------------------------


def expected_payload(worker: int, seq: int, payload_bytes: int) -> str:
    prefix = f"w{worker:02d}-{seq:010d}"
    if payload_bytes <= len(prefix):
        return prefix[:payload_bytes]
    return prefix + ("x" * (payload_bytes - len(prefix)))


def id_for(worker: int, seq: int, workers: int) -> int:
    return worker + 1 + seq * workers


def shape_for(identifier: int, workers: int) -> tuple[int, int]:
    worker = (identifier - 1) % workers
    seq = (identifier - 1) // workers
    return worker, seq


# ---------------------------------------------------------------------------
# Ledger
# ---------------------------------------------------------------------------


class Ledger:
    """The authoritative record of what the harness has acknowledged."""

    def __init__(self, workers: int, per_writer: list[int] | None = None):
        self.workers = workers
        self._lock = threading.Lock()
        self.next_seq = list(per_writer) if per_writer else [0] * workers
        if len(self.next_seq) != workers:
            raise common.HarnessError(
                f"the state has {len(self.next_seq)} writers, not {workers}"
            )

    # -- mutations ----------------------------------------------------------

    def acknowledge(self, worker: int, seq: int) -> None:
        self.acknowledge_batch(worker, seq, 1)

    def acknowledge_batch(self, worker: int, seq: int, count: int) -> None:
        with self._lock:
            current = self.next_seq[worker]
            if seq != current:
                raise common.HarnessError(
                    f"writer {worker} acknowledged sequence {seq}, expected {current}"
                )
            if count < 1:
                raise common.HarnessError(
                    f"writer {worker} acknowledged {count} rows"
                )
            self.next_seq[worker] = seq + count

    def next_seq_for(self, worker: int) -> int:
        with self._lock:
            return self.next_seq[worker]

    # -- views --------------------------------------------------------------

    def acknowledged(self) -> int:
        with self._lock:
            return sum(self.next_seq)

    def highest_id(self) -> int:
        with self._lock:
            highest = 0
            for worker, count in enumerate(self.next_seq):
                if count:
                    candidate = id_for(worker, count - 1, self.workers)
                    highest = max(highest, candidate)
            return highest

    def per_writer(self) -> list[int]:
        with self._lock:
            return list(self.next_seq)

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "workers": self.workers,
                "per_writer": list(self.next_seq),
                "acknowledged": sum(self.next_seq),
                "highest_id": max(
                    (
                        id_for(worker, count - 1, self.workers)
                        for worker, count in enumerate(self.next_seq)
                        if count
                    ),
                    default=0,
                ),
            }


# ---------------------------------------------------------------------------
# Quiesce gate
# ---------------------------------------------------------------------------


class Gate:
    """Pause every worker, wait until each one is parked, then resume.

    The gate is epoch based so that a checkpoint immediately followed by the
    final pass cannot lose a worker between two close/open transitions: every
    worker reports once per epoch, and the supervisor waits for exactly one
    report from each party.
    """

    def __init__(self, parties: int, stop: threading.Event):
        self.parties = parties
        self.stop = stop
        self._condition = threading.Condition()
        self._closed = False
        self._epoch = 0
        self._reported = 0
        self._local = threading.local()

    def acquire(self, timeout: float) -> bool:
        """Supervisor: close the gate and wait until every worker is parked."""
        deadline = time.monotonic() + timeout
        with self._condition:
            self._closed = True
            self._epoch += 1
            self._reported = 0
            while self._reported < self.parties:
                if self.stop.is_set():
                    return False
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                self._condition.wait(min(remaining, 0.2))
            return True

    def release(self) -> None:
        with self._condition:
            self._closed = False
            self._condition.notify_all()

    def park(self) -> bool:
        """Worker: block while the gate is closed. False means stop now."""
        with self._condition:
            while self._closed:
                if self.stop.is_set():
                    return False
                if getattr(self._local, "epoch", -1) != self._epoch:
                    self._local.epoch = self._epoch
                    self._reported += 1
                    self._condition.notify_all()
                self._condition.wait(0.05)
            return not self.stop.is_set()


# ---------------------------------------------------------------------------
# Endpoints
# ---------------------------------------------------------------------------


class Endpoint:
    """One reconnecting SonicWire connection owned by one worker thread."""

    def __init__(self, host: str, port: int, token: str, timeout: float = 20.0):
        self.host = host
        self.port = port
        self.token = token
        self.timeout = timeout
        self.client: common.SonicWireClient | None = None
        self.connects = 0
        self.reconnects = 0

    def ensure(self) -> common.SonicWireClient:
        if self.client is not None:
            return self.client
        delay = 0.1
        last: Exception | None = None
        for attempt in range(8):
            try:
                client = common.SonicWireClient(
                    self.host, self.port, timeout=self.timeout, connect_timeout=5.0
                )
                client.authenticate(self.token)
            except (OSError, common.SonicWireError) as error:
                last = error
                time.sleep(min(delay, 2.0))
                delay *= 2
                continue
            self.client = client
            if self.connects:
                self.reconnects += 1
            self.connects += 1
            return client
        raise common.HarnessError(
            f"the endpoint could not connect after 8 attempts: {last}"
        )

    def close(self) -> None:
        if self.client is not None:
            self.client.close()
            self.client = None

    def one(self, sql: str) -> Any:
        rows = self.run(sql).get("rows", [])
        if not rows or not rows[0]:
            raise common.HarnessError(f"the query returned no row: {sql}")
        return rows[0][0]

    def rows(self, sql: str) -> list[list[Any]]:
        return list(self.run(sql).get("rows", []))

    def run(self, sql: str) -> dict[str, Any]:
        """Run one statement, reconnecting once on a transport failure."""
        for attempt in range(2):
            client = self.ensure()
            try:
                return client.query(sql)
            except common.QueryError:
                raise
            except (OSError, common.SonicWireError):
                self.close()
                if attempt == 1:
                    raise
        raise common.HarnessError("unreachable")


# ---------------------------------------------------------------------------
# Harness
# ---------------------------------------------------------------------------


class Harness:
    def __init__(self, options: Options):
        self.options = options
        self.run_id = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
        self.workdir = common.make_workdir("p8-09-soak-", options.workdir)
        self.created_workdir = options.workdir is None
        self.logs = self.workdir / "logs"
        self.logs.mkdir(parents=True, exist_ok=True)
        self.run_log = self.logs / "soak.jsonl"
        self.metrics_log = self.logs / "metrics.jsonl"
        self.checkpoint_log = self.logs / "checkpoints.jsonl"
        self.state_path = self.workdir / "state.json"
        self.run_path = self.workdir / "run.json"
        self.summary_path = self.workdir / "summary.json"
        self.stop = threading.Event()
        self.fatal: str | None = None
        self.signals = common.SignalFlag()
        self.report = common.Report("p8-09 soak")
        self.latency = {
            "insert": common.LatencyReservoir(),
            "read": common.LatencyReservoir(),
            "count": common.LatencyReservoir(),
        }
        self.errors: dict[str, int] = {}
        self.ops = {"insert": 0, "rows_inserted": 0, "read": 0, "count": 0, "retry": 0}
        self.checkpoints = 0
        self.restarts = 0
        self.started = time.monotonic()
        self.elapsed_offset = 0.0
        self._errors_lock = threading.Lock()
        self.teardown = False
        self._ops_lock = threading.Lock()
        self.ledger = Ledger(options.workers)
        self.gate = Gate(options.workers + options.readers, self.stop)
        self.endpoints: list[Endpoint] = []
        self.server: common.ServerProcess | None = None
        self._last_disk = 0
        self._last_expected = 0
        self._metrics_samples = 0
        self._resumed = False
        self._load_resume_state()

    # -- setup --------------------------------------------------------------

    def _load_resume_state(self) -> None:
        if not self.options.resume:
            return
        if not self.state_path.is_file():
            raise common.HarnessError(
                f"--resume needs {self.state_path}; no resumable state was found"
            )
        state = json.loads(self.state_path.read_text())
        if state.get("collection") != self.options.collection:
            raise common.HarnessError(
                f"the state belongs to collection {state.get('collection')!r}, "
                f"not {self.options.collection!r}"
            )
        if state.get("workers") != self.options.workers:
            raise common.HarnessError(
                f"the state belongs to {state.get('workers')} writers, "
                f"not {self.options.workers}"
            )
        self.ledger = Ledger(self.options.workers, list(state["per_writer"]))
        self.checkpoints = int(state.get("checkpoints", 0))
        self.restarts = int(state.get("restarts", 0))
        self.elapsed_offset = float(state.get("elapsed_seconds", 0.0))
        self._resumed = True
        self.event(
            "resume",
            per_writer=self.ledger.per_writer(),
            acknowledged=self.ledger.acknowledged(),
            checkpoints=self.checkpoints,
            elapsed_seconds=self.elapsed_offset,
        )

    def allowed_workdir_removal(self, exit_code: int) -> bool:
        policy = self.options.keep_workdir
        if policy == "always":
            return False
        if policy == "never":
            return True
        return exit_code == 0

    def write_run_metadata(self) -> None:
        payload = {
            "run_id": self.run_id,
            "started_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "pid": os.getpid(),
            "host": os.uname().nodename,
            "python": sys.version,
            "options": {
                key: (str(value) if isinstance(value, Path) else value)
                for key, value in asdict(self.options).items()
            },
            "workdir": str(self.workdir),
        }
        common.atomic_write_json(self.run_path, payload)

    def event(self, kind: str, **fields: Any) -> None:
        record = {
            "at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "elapsed_seconds": round(self.elapsed(), 3),
            "event": kind,
        }
        record.update(fields)
        common.append_jsonl(self.run_log, record)

    # -- accounting ---------------------------------------------------------

    def elapsed(self) -> float:
        return self.elapsed_offset + (time.monotonic() - self.started)

    def record_error(self, kind: str, message: str) -> None:
        if self.teardown:
            # Teardown closes sockets under the workers on purpose; those
            # transport failures are not evidence about the server.
            self.event("teardown_error", error_kind=kind, message=message[:400])
            return
        with self._errors_lock:
            self.errors[kind] = self.errors.get(kind, 0) + 1
            total = sum(self.errors.values())
        self.event("worker_error", error_kind=kind, message=message[:400], total=total)
        if total > self.options.max_errors and self.fatal is None:
            self.fatal = f"{total} worker errors exceeded --max-errors {self.options.max_errors}"
            self.stop.set()

    def count_op(self, kind: str, amount: int = 1) -> None:
        with self._ops_lock:
            self.ops[kind] += amount

    # -- server -------------------------------------------------------------

    def start_server(self, first: bool) -> None:
        assert self.server is not None
        self.server.start(timeout=self.options.start_timeout)
        if not first:
            self.restarts += 1
            self.event("server_restarted", start=self.server.starts)

    def verify_state(self, expected: int, highest: int, reason: str) -> None:
        """Verify the exact ledger after a restart (or at the end of the run)."""
        client = common.SonicWireClient(
            "127.0.0.1", self.server.configuration.port, timeout=60.0
        )
        try:
            client.authenticate(self.server.configuration.token)
            observed = client.count(self.options.collection)
            self.report.check(
                f"{reason}: row count is exactly the acknowledged ledger",
                observed == expected,
                f"observed {observed}, acknowledged {expected}",
            )
            if highest:
                row = client.rows(
                    f"{self.options.collection} | get id={highest} | pick id"
                )
                self.report.check(
                    f"{reason}: the highest acknowledged id {highest} is present",
                    bool(row) and common.row_integer(row[0][0]) == highest,
                    f"read back {row}",
                )
                beyond = client.count_where(
                    self.options.collection, f"id > {highest}"
                )
                self.report.check(
                    f"{reason}: no row exists above the acknowledged frontier",
                    beyond == 0,
                    f"{beyond} rows above id {highest}",
                )
            if expected <= self.options.scan_limit:
                mismatches = []
                for worker, count in enumerate(self.ledger.per_writer()):
                    if not count and expected == 0:
                        continue
                    observed_writer = client.count_where(
                        self.options.collection, f"worker == {worker}"
                    )
                    if observed_writer != count:
                        mismatches.append(
                            f"writer {worker}: observed {observed_writer}, "
                            f"acknowledged {count}"
                        )
                self.report.check(
                    f"{reason}: every writer's rows match its ledger",
                    not mismatches,
                    "; ".join(mismatches) or f"{self.options.workers} writers",
                )
            samples = self.sample_ids(expected, highest, limit=16)
            mismatches = []
            for identifier in samples:
                worker, seq = shape_for(identifier, self.options.workers)
                payload = expected_payload(worker, seq, self.options.payload_bytes)
                rows = client.rows(
                    f"{self.options.collection} | get id={identifier} "
                    "| pick worker, seq, payload"
                )
                if not rows:
                    mismatches.append(f"id {identifier} is missing")
                    continue
                got_worker = common.row_integer(rows[0][0])
                got_seq = common.row_integer(rows[0][1])
                got_payload = str(common.scalar(rows[0][2]))
                if (got_worker, got_seq, got_payload) != (worker, seq, payload):
                    mismatches.append(
                        f"id {identifier} is ({got_worker}, {got_seq}, "
                        f"{got_payload[:24]!r}), expected ({worker}, {seq}, "
                        f"{payload[:24]!r})"
                    )
            self.report.check(
                f"{reason}: sampled rows carry the payload derived from their id",
                not mismatches,
                "; ".join(mismatches) or f"{len(samples)} sampled ids",
            )
        finally:
            client.close()

    def sample_ids(self, expected: int, highest: int, limit: int) -> list[int]:
        """Deterministic plus random ids drawn from acknowledged ranges only.

        Ids are interleaved by writer, so an id below the global frontier is not
        necessarily inserted yet: the sample therefore draws from each writer's
        own acknowledged sequence range.
        """
        per_writer = self.ledger.per_writer()
        rng = random.Random(self.options.seed)
        populated = [worker for worker, count in enumerate(per_writer) if count]
        if not populated:
            return []
        ids = set()
        for worker in populated:
            ids.add(id_for(worker, 0, self.options.workers))
            ids.add(id_for(worker, per_writer[worker] - 1, self.options.workers))
        while len(ids) < limit:
            worker = populated[rng.randrange(len(populated))]
            ids.add(
                id_for(
                    worker,
                    rng.randrange(per_writer[worker]),
                    self.options.workers,
                )
            )
        return sorted(ids)

    # -- state --------------------------------------------------------------

    def write_state(self) -> None:
        expected = self.ledger.acknowledged()
        common.atomic_write_json(
            self.state_path,
            {
                "run_id": self.run_id,
                "collection": self.options.collection,
                "workers": self.options.workers,
                "per_writer": self.ledger.per_writer(),
                "acknowledged": expected,
                "highest_id": self.ledger.highest_id(),
                "checkpoints": self.checkpoints,
                "restarts": self.restarts,
                "elapsed_seconds": round(self.elapsed(), 3),
                "duration_seconds": self.options.duration,
                "data_dir": str(self.server.configuration.data_dir),
                "updated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            },
        )

    # -- lifecycle ----------------------------------------------------------

    def prepare(self) -> None:
        ports = common.free_ports(4)
        configuration = common.ServerConfig(
            data_dir=self.workdir / "data",
            token=self.options.token,
            user=self.options.user,
            port=ports[0],
            metrics_port=ports[1],
            http_port=ports[2],
            pgwire_port=ports[3],
            max_connections=max(64, self.options.workers + self.options.readers + 16),
            extra={
                "audit_retention_secs": self.options.audit_retention,
                "audit_segment_bytes": self.options.audit_segment_bytes,
                "audit_min_sealed_segments": 1,
                "version_gc_interval_secs": self.options.version_gc_interval,
                "version_retention_secs": self.options.version_retention,
            },
        )
        self.server = common.ServerProcess(
            common.require_binary(self.options.binary), self.workdir, configuration
        )
        self.write_run_metadata()

    def open_collection(self) -> None:
        assert self.server is not None
        client = common.SonicWireClient(
            "127.0.0.1", self.server.configuration.port, timeout=60.0
        )
        try:
            client.authenticate(self.options.token)
            payload_type = f"string({max(16, self.options.payload_bytes)})"
            client.query(
                f"create collection {self.options.collection} "
                f"{{ id: u64 primary, worker: u64, seq: u64, payload: {payload_type} }}"
            )
        finally:
            client.close()

    def verify_resume(self) -> None:
        expected = self.ledger.acknowledged()
        self.verify_state(expected, self.ledger.highest_id(), "resume")
        self.report.check(
            "resume: the stored ledger matches the rows on disk",
            self.report.failures == 0,
            f"{expected} acknowledged rows",
        )
        if self.report.failures:
            raise common.HarnessError("the resumed state does not match the data directory")

    def spawn_workers(self) -> list[threading.Thread]:
        assert self.server is not None
        threads: list[threading.Thread] = []
        for index in range(self.options.workers):
            endpoint = Endpoint(
                "127.0.0.1", self.server.configuration.port, self.options.token
            )
            self.endpoints.append(endpoint)
            threads.append(
                threading.Thread(
                    target=self.worker_entry,
                    args=(f"writer-{index}", self.writer_loop, index, endpoint),
                    name=f"soak-writer-{index}",
                    daemon=True,
                )
            )
        for index in range(self.options.readers):
            endpoint = Endpoint(
                "127.0.0.1", self.server.configuration.port, self.options.token
            )
            self.endpoints.append(endpoint)
            threads.append(
                threading.Thread(
                    target=self.worker_entry,
                    args=(f"reader-{index}", self.reader_loop, index, endpoint),
                    name=f"soak-reader-{index}",
                    daemon=True,
                )
            )
        for thread in threads:
            thread.start()
        return threads

    def close_endpoints(self) -> None:
        for endpoint in self.endpoints:
            endpoint.close()

    # -- workload -----------------------------------------------------------

    def worker_entry(self, name: str, target: Any, *arguments: Any) -> None:
        """Run one worker; a crash is a fatal harness event, never a silent exit."""
        try:
            target(*arguments)
        except BaseException as error:  # noqa: BLE001 - report every worker crash
            self.fatal = self.fatal or (
                f"{name} crashed: {type(error).__name__}: {error}"
            )
            self.event(
                "worker_crash",
                worker=name,
                message=f"{type(error).__name__}: {error}",
                trace=traceback.format_exc()[-2000:],
            )
            self.stop.set()

    def writer_loop(self, worker: int, endpoint: Endpoint) -> None:
        options = self.options
        rng = random.Random(options.seed + worker)
        next_deadline = time.monotonic()
        while not self.stop.is_set():
            if not self.gate.park():
                return
            try:
                seq = self.ledger.next_seq_for(worker)
                batch = options.batch_size
                rows = []
                for offset in range(batch):
                    row_seq = seq + offset
                    identifier = id_for(worker, row_seq, options.workers)
                    payload = expected_payload(worker, row_seq, options.payload_bytes)
                    rows.append((row_seq, identifier, payload))
                statement = (
                    f"{options.collection} | insert ["
                    + ", ".join(
                        f'{{ id: {identifier}, worker: {worker}, seq: {row_seq}, '
                        f'payload: "{payload}" }}'
                        for row_seq, identifier, payload in rows
                    )
                    + "]"
                )
                started = time.perf_counter()
                response = endpoint.run(statement)
                self.latency["insert"].record((time.perf_counter() - started) * 1000)
                affected = int(response.get("affected", 0))
                if affected != batch:
                    raise common.HarnessError(
                        f"a batch of {batch} rows starting at id "
                        f"{rows[0][1]} affected {affected} rows"
                    )
                self.ledger.acknowledge_batch(worker, seq, batch)
                self.count_op("insert")
                self.count_op("rows_inserted", batch)
            except common.QueryError as error:
                outcome = self.reconcile_batch(worker, seq, batch)
                if outcome == "converged":
                    self.ledger.acknowledge_batch(worker, seq, batch)
                    self.count_op("insert")
                    self.count_op("rows_inserted", batch)
                    self.count_op("retry", batch)
                elif outcome == "absent":
                    self.count_op("retry")
                else:
                    self.record_error("insert", f"writer {worker}: {error.message}")
            except (OSError, common.SonicWireError) as error:
                self.record_error("transport", f"writer {worker}: {error}")
            except common.HarnessError as error:
                self.record_error("invariant", f"writer {worker}: {error}")
            seq = self.ledger.next_seq_for(worker)
            if options.read_ratio > 0 and seq > 0 and rng.random() < options.read_ratio:
                self.read_some(worker, seq, endpoint, rng)
            if options.ops_per_second > 0:
                next_deadline += 1.0 / options.ops_per_second
                delay = next_deadline - time.monotonic()
                if delay > 0:
                    self.stop.wait(min(delay, 1.0))
                else:
                    next_deadline = time.monotonic()

    def reconcile_batch(self, worker: int, seq: int, batch: int) -> str:
        """Classify an ambiguous batch: converged, absent, or corrupt.

        ``sonic-server`` applies one statement atomically, so a batch is either
        fully present or fully absent. A mixture is an atomicity violation and
        is reported as ``corrupt`` so the supervisor fails the run.
        """
        try:
            client = self.endpoints[worker].ensure()
        except (OSError, common.HarnessError):
            return "unknown"
        present = 0
        for offset in range(batch):
            row_seq = seq + offset
            identifier = id_for(worker, row_seq, self.options.workers)
            payload = expected_payload(worker, row_seq, self.options.payload_bytes)
            try:
                rows = client.rows(
                    f"{self.options.collection} | get id={identifier} "
                    "| pick worker, seq, payload"
                )
            except (OSError, common.SonicWireError):
                return "unknown"
            if not rows:
                continue
            observed = (
                common.row_integer(rows[0][0]),
                common.row_integer(rows[0][1]),
                str(common.scalar(rows[0][2])),
            )
            if observed != (worker, row_seq, payload):
                return "corrupt"
            present += 1
        if present == batch:
            return "converged"
        if present == 0:
            return "absent"
        return "corrupt"

    def read_some(
        self, worker: int, seq: int, endpoint: Endpoint, rng: random.Random
    ) -> None:
        if seq <= 0:
            return
        target = rng.randrange(seq)
        identifier = id_for(worker, target, self.options.workers)
        payload = expected_payload(worker, target, self.options.payload_bytes)
        started = time.perf_counter()
        rows = endpoint.run(
            f"{self.options.collection} | get id={identifier} | pick worker, seq, payload"
        ).get("rows", [])
        self.latency["read"].record((time.perf_counter() - started) * 1000)
        if not rows:
            self.record_error("read", f"writer {worker}: id {identifier} is missing")
            return
        if (
            common.row_integer(rows[0][0]) != worker
            or common.row_integer(rows[0][1]) != target
            or str(common.scalar(rows[0][2])) != payload
        ):
            self.record_error(
                "read", f"writer {worker}: id {identifier} does not match its payload"
            )
            return
        self.count_op("read")

    def reader_loop(self, index: int, endpoint: Endpoint) -> None:
        options = self.options
        rng = random.Random(options.seed + 1000 + index)
        last_count = 0
        while not self.stop.is_set():
            if not self.gate.park():
                return
            try:
                started = time.perf_counter()
                observed = common.row_integer(
                    endpoint.one(f"{options.collection} | count")
                )
                # The ledger can only grow, so the count observed during the
                # statement must not exceed an acknowledgement taken after it.
                acknowledged_after = self.ledger.acknowledged()
                self.latency["count"].record((time.perf_counter() - started) * 1000)
                self.count_op("count")
                if observed < last_count:
                    self.record_error(
                        "count",
                        f"reader {index}: count fell from {last_count} to {observed}",
                    )
                elif observed > acknowledged_after:
                    self.record_error(
                        "count",
                        f"reader {index}: count {observed} exceeds the acknowledged "
                        f"{acknowledged_after}",
                    )
                last_count = max(last_count, observed)
                per_writer = self.ledger.per_writer()
                populated = [w for w, count in enumerate(per_writer) if count]
                if populated:
                    # Ids are interleaved by writer, so an id below the global
                    # frontier is only guaranteed to exist when its own writer
                    # has acknowledged that sequence.
                    worker = populated[rng.randrange(len(populated))]
                    seq = rng.randrange(per_writer[worker])
                    identifier = id_for(worker, seq, options.workers)
                    payload = expected_payload(worker, seq, options.payload_bytes)
                    started = time.perf_counter()
                    rows = endpoint.run(
                        f"{options.collection} | get id={identifier} "
                        "| pick worker, seq, payload"
                    ).get("rows", [])
                    self.latency["read"].record(
                        (time.perf_counter() - started) * 1000
                    )
                    self.count_op("read")
                    if not rows:
                        self.record_error(
                            "read", f"reader {index}: id {identifier} is missing"
                        )
                    elif str(common.scalar(rows[0][2])) != payload:
                        self.record_error(
                            "read",
                            f"reader {index}: id {identifier} has the wrong payload",
                        )
            except (OSError, common.SonicWireError) as error:
                self.record_error("transport", f"reader {index}: {error}")
            except common.HarnessError as error:
                self.record_error("invariant", f"reader {index}: {error}")
            self.stop.wait(0.05)

    # -- metrics ------------------------------------------------------------

    def sample_metrics(self) -> None:
        assert self.server is not None
        expected = self.ledger.acknowledged()
        metrics = self.server.metrics()
        data_bytes = self.server.data_dir_bytes()
        usage = shutil.disk_usage(self.workdir)
        snapshot = {
            "kind": "metrics",
            "at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "elapsed_seconds": round(self.elapsed(), 3),
            "acknowledged": expected,
            "highest_id": self.ledger.highest_id(),
            "per_writer": self.ledger.per_writer(),
            "ops": dict(self.ops),
            "errors": dict(self.errors),
            "checkpoints": self.checkpoints,
            "restarts": self.restarts,
            "latency": {
                name: reservoir.summary() for name, reservoir in self.latency.items()
            },
            "connects": sum(endpoint.connects for endpoint in self.endpoints),
            "reconnects": sum(endpoint.reconnects for endpoint in self.endpoints),
            "data_dir_bytes": data_bytes,
            "free_bytes": usage.free,
            "disk_bytes_per_row": (
                (data_bytes - self.options.baseline_bytes) / expected
                if expected and data_bytes > self.options.baseline_bytes
                else 0.0
            ),
            "server": {
                key: metrics[key]
                for key in (
                    "sonic_connections_total",
                    "sonic_active_connections",
                    "sonic_queries_total",
                    "sonic_queries_failed_total",
                    "sonic_frames_rejected_total",
                    "sonic_authentication_failures_total",
                    "sonic_bytes_in_total",
                    "sonic_bytes_out_total",
                )
                if key in metrics
            },
        }
        common.append_jsonl(self.metrics_log, snapshot)
        self._metrics_samples += 1
        self._last_disk = data_bytes
        self._last_expected = expected

        # Invariants that hold at every sample.
        if not self.server.alive():
            self.fatal = "the server exited outside a planned restart"
            self.stop.set()
            self.report.check("server is alive outside planned restarts", False, self.fatal)
            return
        limit = self.options.baseline_bytes + self.options.max_bytes_per_row * max(
            expected, 1
        )
        if data_bytes > limit:
            self.fatal = (
                f"the data directory is {data_bytes} bytes, above the "
                f"{limit}-byte disk invariant"
            )
            self.stop.set()
        if usage.free < self.options.min_free_bytes:
            self.fatal = (
                f"only {usage.free} bytes are free, below the "
                f"{self.options.min_free_bytes}-byte floor"
            )
            self.stop.set()

        if not self.options.quiet:
            print(
                f"[soak {common.format_duration(self.elapsed())}/"
                f"{common.format_duration(self.options.duration)}] "
                f"rows={expected} "
                f"ops={sum(self.ops.values())} "
                f"err={sum(self.errors.values())} "
                f"restarts={self.restarts} "
                f"disk={data_bytes / (1024 * 1024):.1f}MiB "
                f"free={usage.free / (1024**3):.1f}GiB "
                f"p95={self.latency['insert'].summary()['p95_ms']:.2f}ms",
                flush=True,
            )

    # -- checkpoint ---------------------------------------------------------

    def checkpoint(self, reason: str) -> bool:
        assert self.server is not None
        options = self.options
        started = time.monotonic()
        if not self.gate.acquire(options.quiesce_timeout):
            self.fatal = (
                f"the workers did not quiesce within {options.quiesce_timeout}s"
            )
            self.stop.set()
            return False
        expected = self.ledger.acknowledged()
        highest = self.ledger.highest_id()
        self.close_endpoints()
        state_before = self.ledger.snapshot()
        disk_before = self.server.data_dir_bytes()
        try:
            code = self.server.stop(mode=options.restart_mode, timeout=60.0)
        except common.HarnessError as error:
            self.fatal = f"the server did not stop cleanly: {error}"
            self.stop.set()
            self.gate.release()
            return False
        drain_seconds = round(time.monotonic() - started, 3)
        self.report.check(
            f"checkpoint {self.checkpoints + 1}: the server stopped via "
            f"SIG{options.restart_mode.upper()}",
            True,
            f"exit status {code}, {drain_seconds}s",
        )
        try:
            self.start_server(first=False)
        except common.HarnessError as error:
            self.fatal = f"the server did not restart: {error}"
            self.stop.set()
            self.gate.release()
            return False
        self.report.check(
            f"checkpoint {self.checkpoints + 1}: the server restarted and is ready",
            True,
            f"start {self.server.starts}",
        )
        failures_before = self.report.failures
        try:
            self.verify_state(expected, highest, f"checkpoint {self.checkpoints + 1}")
        except (OSError, common.HarnessError) as error:
            self.fatal = f"post-restart verification failed: {error}"
            self.stop.set()
            self.gate.release()
            return False
        disk_after = self.server.data_dir_bytes()
        record = {
            "record": "checkpoint",
            "at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "elapsed_seconds": round(self.elapsed(), 3),
            "reason": reason,
            "checkpoint": self.checkpoints + 1,
            "rows": expected,
            "highest_id": highest,
            "state": state_before,
            "restart_signal": options.restart_mode,
            "exit_status": code,
            "drain_seconds": drain_seconds,
            "stop_to_ready_seconds": round(time.monotonic() - started, 3),
            "data_dir_bytes_before": disk_before,
            "data_dir_bytes_after": disk_after,
            "verification_failures": self.report.failures - failures_before,
        }
        self.checkpoints += 1
        common.append_jsonl(self.checkpoint_log, record)
        self.event("checkpoint_complete", **record)
        self.write_state()
        self.gate.release()
        return self.fatal is None

    # -- supervisor ---------------------------------------------------------

    def run(self) -> int:
        options = self.options
        self.signals.install()
        self.prepare()
        assert self.server is not None
        self.event("run_start", options={
            key: (str(value) if isinstance(value, Path) else value)
            for key, value in asdict(options).items()
        })
        exit_code = 0
        threads: list[threading.Thread] = []
        try:
            self.start_server(first=True)
            self.report.check(
                "the server is ready on a fresh data directory",
                True,
                f"pid {self.server.pid()}",
            )
            if self._resumed:
                self.verify_resume()
            else:
                self.open_collection()
            self.write_state()
            threads = self.spawn_workers()
            print(
                f"[soak] run {self.run_id} in {self.workdir}: "
                f"{options.workers} writers, {options.readers} readers, "
                f"{options.duration}s requested, checkpoint every "
                f"{options.checkpoint_every}s ({options.restart_mode})",
                flush=True,
            )
            next_checkpoint = time.monotonic() + options.checkpoint_every
            next_metrics = time.monotonic() + options.metrics_interval
            while not self.stop.is_set() and not self.signals.requested:
                if self.fatal is not None:
                    break
                if self.elapsed() >= options.duration:
                    break
                if (
                    options.max_checkpoints
                    and self.checkpoints >= options.max_checkpoints
                ):
                    break
                now = time.monotonic()
                if now >= next_checkpoint:
                    self.checkpoint("interval")
                    next_checkpoint = time.monotonic() + options.checkpoint_every
                    next_metrics = next_checkpoint
                    continue
                if now >= next_metrics:
                    self.sample_metrics()
                    next_metrics = time.monotonic() + options.metrics_interval
                    continue
                # Wake at least twice a second so a SIGINT/SIGTERM is noticed
                # even when the metrics interval is long.
                self.stop.wait(
                    max(0.0, min(0.25, next_checkpoint - now, next_metrics - now))
                )
            # Final pass: quiesce, stop, restart, verify the whole ledger, and
            # leave the server stopped.
            self.finish(final=True)
        except Exception as error:  # noqa: BLE001 - the harness must report, not crash
            self.fatal = self.fatal or f"{type(error).__name__}: {error}"
            self.event("harness_exception", message=str(error), trace=traceback.format_exc()[-2000:])
        finally:
            self.teardown = True
            self.stop.set()
            self.gate.release()
            self.close_endpoints()
            for thread in threads:
                thread.join(timeout=15.0)
            if self.server is not None:
                try:
                    if self.server.alive():
                        self.server.stop(mode="term", timeout=60.0)
                except common.HarnessError:
                    self.server.kill()
            self.signals.restore()
            exit_code = self.finalize()
        return exit_code

    def finish(self, final: bool) -> None:
        if self.fatal is not None or self.server is None or not self.server.alive():
            return
        if not self.gate.acquire(self.options.quiesce_timeout):
            self.fatal = "the workers did not quiesce for the final checkpoint"
            return
        expected = self.ledger.acknowledged()
        highest = self.ledger.highest_id()
        self.close_endpoints()
        self.report.check(
            "final: every writer stopped cleanly before the last restart",
            not self.fatal,
            f"{expected} rows acknowledged",
        )
        try:
            self.server.stop(mode=self.options.restart_mode, timeout=60.0)
            self.start_server(first=False)
            self.verify_state(expected, highest, "final")
        except common.HarnessError as error:
            self.fatal = f"the final restart verification failed: {error}"
        self.write_state()

    # -- summary ------------------------------------------------------------

    def finalize(self) -> int:
        assert self.server is None or not self.server.alive()
        duration = self.elapsed()
        if self.fatal is not None:
            self.report.check(
                "harness completed without a fatal error", False, self.fatal
            )
        if self.errors:
            self.report.check(
                "no worker observed an unexpected error",
                False,
                json.dumps(self.errors, sort_keys=True),
            )
        bounded = (
            duration >= 0.9 * self.options.duration
            or (self.options.max_checkpoints and self.checkpoints >= self.options.max_checkpoints)
            or self.signals.requested
        )
        self.report.check(
            "the run reached its requested duration, checkpoint bound, or signal",
            bool(bounded),
            f"{common.format_duration(duration)} of "
            f"{common.format_duration(self.options.duration)}",
        )
        leftovers = common.sibling_processes(str(self.workdir))
        if leftovers:
            self.report.check(
                "no process still references the work directory",
                False,
                f"pids {leftovers}",
            )
        result = "passed"
        if self.fatal is not None or self.report.failures:
            result = "failed"
        if self.signals.requested and result == "passed":
            result = "interrupted"
        checks = list(self.report.checks)
        summary = {
            "run_id": self.run_id,
            "result": result,
            "fatal": self.fatal,
            "exit_code": self.signals.exit_code(),
            "duration_requested_seconds": self.options.duration,
            "elapsed_seconds": round(duration, 3),
            "workers": self.options.workers,
            "readers": self.options.readers,
            "checkpoints": self.checkpoints,
            "server_starts": self.server.starts if self.server else 0,
            "rows_acknowledged": self.ledger.acknowledged(),
            "highest_id": self.ledger.highest_id(),
            "ops": dict(self.ops),
            "errors": dict(self.errors),
            "latency": {
                name: reservoir.summary() for name, reservoir in self.latency.items()
            },
            "disk": {
                "data_dir_bytes": self._last_disk,
                "rows": self._last_expected,
                "bytes_per_row": (
                    self._last_disk / self._last_expected
                    if self._last_expected
                    else 0.0
                ),
            },
            "metrics_samples": self._metrics_samples,
            "workdir": str(self.workdir),
            "resumed": self._resumed,
            "checks": checks,
            "failures": self.report.failures,
            "leftover_processes": leftovers,
        }
        common.atomic_write_json(self.summary_path, summary)
        self.event("run_end", result=result, fatal=self.fatal, summary=summary)
        print(json.dumps(summary, indent=2, sort_keys=True), flush=True)

        exit_code = 0 if result == "passed" else 1
        if self.signals.requested and result != "failed":
            exit_code = self.signals.exit_code()
        if self.allowed_workdir_removal(exit_code):
            common.cleanup_paths([self.workdir])
            print(f"[soak] removed {self.workdir}", flush=True)
        else:
            print(f"[soak] kept {self.workdir}", flush=True)
        return exit_code


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def parse_args(argv: list[str]) -> Options:
    options = Options()
    parser = argparse.ArgumentParser(
        description="P8-09 long-running soak harness for sonic-server",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("--duration", default="1h", help="wall-clock duration, e.g. 30m, 72h")
    parser.add_argument("--workers", type=int, default=options.workers)
    parser.add_argument("--readers", type=int, default=options.readers)
    parser.add_argument(
        "--ops-per-second",
        type=float,
        default=options.ops_per_second,
        help="per-writer insert rate; 0 means unpaced",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=options.batch_size,
        help="rows per insert statement; one statement is one atomic transaction",
    )
    parser.add_argument("--read-ratio", type=float, default=options.read_ratio)
    parser.add_argument("--payload-bytes", type=int, default=options.payload_bytes)
    parser.add_argument(
        "--checkpoint-every",
        default="10m",
        help="interval between stop/restart verification cycles",
    )
    parser.add_argument(
        "--max-checkpoints",
        type=int,
        default=0,
        help="stop after N checkpoints; 0 means only the duration bounds the run",
    )
    parser.add_argument(
        "--restart-mode",
        choices=("term", "int", "kill"),
        default=options.restart_mode,
        help="signal used to stop the server during a checkpoint",
    )
    parser.add_argument("--metrics-interval", default="5s")
    parser.add_argument("--max-bytes-per-row", type=int, default=options.max_bytes_per_row)
    parser.add_argument("--baseline-bytes", type=int, default=options.baseline_bytes)
    parser.add_argument("--min-free-bytes", type=int, default=options.min_free_bytes)
    parser.add_argument("--max-errors", type=int, default=options.max_errors)
    parser.add_argument("--quiesce-timeout", default="120s")
    parser.add_argument("--scan-limit", type=int, default=options.scan_limit)
    parser.add_argument("--audit-retention", type=int, default=options.audit_retention)
    parser.add_argument("--audit-segment-bytes", type=int, default=options.audit_segment_bytes)
    parser.add_argument("--version-gc-interval", type=int, default=options.version_gc_interval)
    parser.add_argument("--version-retention", type=int, default=options.version_retention)
    parser.add_argument("--collection", default=options.collection)
    parser.add_argument("--seed", type=int, default=options.seed)
    parser.add_argument("--workdir", default=None, help="reuse an explicit work directory")
    parser.add_argument(
        "--keep-workdir",
        choices=("auto", "always", "never"),
        default=options.keep_workdir,
        help="auto keeps the work directory only when the run does not pass",
    )
    parser.add_argument("--resume", action="store_true", help="continue a stored run")
    parser.add_argument("--binary", default=str(options.binary))
    parser.add_argument("--quiet", action="store_true")
    arguments = parser.parse_args(argv)
    if arguments.workers < 1:
        parser.error("--workers must be at least 1")
    if arguments.readers < 0:
        parser.error("--readers must not be negative")
    if arguments.payload_bytes < 8:
        parser.error("--payload-bytes must be at least 8")
    if arguments.batch_size < 1:
        parser.error("--batch-size must be at least 1")
    return Options(
        duration=common.parse_duration(arguments.duration),
        workers=arguments.workers,
        readers=arguments.readers,
        ops_per_second=arguments.ops_per_second,
        batch_size=arguments.batch_size,
        read_ratio=arguments.read_ratio,
        payload_bytes=arguments.payload_bytes,
        checkpoint_every=common.parse_duration(arguments.checkpoint_every),
        max_checkpoints=arguments.max_checkpoints,
        restart_mode=arguments.restart_mode,
        metrics_interval=common.parse_duration(arguments.metrics_interval),
        max_bytes_per_row=arguments.max_bytes_per_row,
        baseline_bytes=arguments.baseline_bytes,
        min_free_bytes=arguments.min_free_bytes,
        max_errors=arguments.max_errors,
        quiesce_timeout=common.parse_duration(arguments.quiesce_timeout),
        scan_limit=arguments.scan_limit,
        audit_retention=arguments.audit_retention,
        audit_segment_bytes=arguments.audit_segment_bytes,
        version_gc_interval=arguments.version_gc_interval,
        version_retention=arguments.version_retention,
        collection=arguments.collection,
        seed=arguments.seed,
        workdir=arguments.workdir,
        keep_workdir=arguments.keep_workdir,
        resume=arguments.resume,
        binary=Path(arguments.binary),
        quiet=arguments.quiet,
    )


def main(argv: list[str] | None = None) -> int:
    options = parse_args(sys.argv[1:] if argv is None else argv)
    if options.checkpoint_every <= 0:
        common.die("--checkpoint-every must be positive")
    if options.duration < 0:
        common.die("--duration must not be negative")
    if options.batch_size < 1:
        common.die("--batch-size must be at least 1")
    if options.resume and options.workdir is None:
        common.die("--resume needs --workdir pointing at the previous run")
    try:
        harness = Harness(options)
    except common.HarnessError as error:
        common.die(str(error))
    return harness.run()


if __name__ == "__main__":
    raise SystemExit(main())
