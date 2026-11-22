#!/usr/bin/env python3
"""Reproducible benchmark report runner and verifier for SonicDB.

The harness prints one machine-readable document per run (``--json`` on the
``sonic-bench`` binaries). This script wraps such a run and produces a report
that records everything a reader needs to judge the number:

* the host facts (operating system, kernel, CPU, memory, storage, toolchain),
* the digest of the source tree and of the benchmark binary,
* the exact command line and the parameters,
* the raw counters and latency percentiles,
* the paths, sizes and digests of the captured artifacts,
* a result fingerprint, which is a deterministic property of the returned rows.

``verify`` re-derives the deterministic parts (source digest, binary digest,
parameters, fingerprint) and fails when a published report no longer describes
the current source or build. Timing values are never compared: they are a
property of the host and the moment, and the report says so explicitly.

Every workload is marked non-official in the report itself: no TPC-B, TPC-H,
ClickBench, or YCSB certification exists, no official driver or dataset was
used, and no cross-engine comparison was run.

The script uses the standard library only.

    scripts/bench_report.py run --workload ycsb_bench --output target/bench-reports/ycsb.json \
        -- --records 2000 --operations 2000 --read-percent 50
    scripts/bench_report.py verify --report docs/OMNI_BENCHMARK_REPORT.json
    scripts/bench_report.py compose --reports a.json b.json --out docs/OMNI_BENCHMARK_REPORT.md
    scripts/bench_report.py selftest
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import shutil
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Sequence

# ---------------------------------------------------------------------------
# Schema and workload declarations
# ---------------------------------------------------------------------------

REPORT_SCHEMA = "sonicdb-benchmark-report/1"
VERIFICATION_SCHEMA = "sonicdb-benchmark-verification/1"
RESULT_SCHEMA = "sonic-bench-result/1"
SOURCE_DIGEST_ALGORITHM = "sha256-tree-v1"

#: The workloads the runner knows how to build, run, and describe.
#:
#: ``benchmark`` is the identifier the binary itself prints, so a report cannot
#: silently describe a different workload than the one that ran.
WORKLOADS: dict[str, dict[str, str]] = {
    "ycsb_bench": {
        "benchmark": "ycsb_like",
        "label": "YCSB-like",
        "format": "ycsb-like",
        "reference": "YCSB core workload A shape (50/50 read/update), seeded",
    },
    "sql_bench": {
        "benchmark": "tpc_b_like",
        "label": "TPC-B-like",
        "format": "tpc-b-like",
        "reference": "TPC-B transaction shape: three balance reads, three updates, one insert, one commit",
    },
    "analytical_bench": {
        "benchmark": "analytical_like",
        "label": "Analytical",
        "format": "clickbench-like or tpc-h-like, selected by --suite",
        "reference": "Columnar scan, filter, aggregate, top-k, and distinct shapes",
    },
}

#: The declaration carried by every generated report.
NON_OFFICIAL_STATEMENT = (
    "This measurement was produced by SonicDB's own harness. It is not an "
    "official TPC-B, TPC-H, ClickBench, or YCSB result: no certification body "
    "reviewed the run, no official driver, dataset, or schema was used, and no "
    "cross-engine comparison was executed. It is reproducible smoke evidence "
    "for one source tree on one host, not a capacity or ranking claim."
)

#: Fields the verifier re-derives instead of trusting the report.
DETERMINISTIC_FIELDS = [
    "workload.parameters",
    "measurement.benchmark",
    "measurement.parameters",
    "measurement.fingerprint",
    "measurement.queries[].rows",
]

#: Fields the verifier never compares.
NON_DETERMINISTIC_FIELDS = [
    "generated_at",
    "measurement.counters.seconds",
    "measurement.counters.per_second",
    "measurement.latency",
    "measurement.store_bytes",
    "host.load_average",
]

DEFAULT_LIMITS = [
    "The numbers are smoke evidence from a debug build unless the report says "
    "otherwise; a capacity statement needs a release build on the reference "
    "host with the production filesystem.",
    "No official TPC, ClickBench, or YCSB certification exists for SonicDB, so "
    "the P8-12 row in `docs/OMNI_FEATURE_MATRIX.md` stays `PARTIAL`.",
    "No PostgreSQL, MongoDB, ClickHouse, CockroachDB, or Elasticsearch "
    "comparison was executed for this report, so no ranking is claimed.",
    "Timings move with the host, the scheduler, and the storage device; only "
    "the digests, parameters, and result fingerprints are verifiable facts.",
]

#: Directories that never belong to the source digest, even without git.
SKIPPED_DIRECTORIES = {".git", "target", "node_modules", "__pycache__", ".idea", ".vscode"}


# ---------------------------------------------------------------------------
# Small utilities
# ---------------------------------------------------------------------------


def utc_now() -> str:
    """The current UTC instant, in a stable, sortable form."""

    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha256_bytes(data: bytes) -> str:
    """The SHA-256 digest of ``data`` as lower-case hexadecimal."""

    return hashlib.sha256(data).hexdigest()


def sha256_file(path: Path) -> str:
    """The SHA-256 digest of a file, read in chunks."""

    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def normalize_path(value: str) -> str:
    """Normalize a workspace-relative path to POSIX form without a leading `./`."""

    text = value.replace(os.sep, "/")
    while text.startswith("./"):
        text = text[2:]
    return text


def workspace_root() -> Path:
    """The repository root, derived from this script's location."""

    return Path(__file__).resolve().parent.parent


def relative_to(root: Path, path: Path) -> str | None:
    """The workspace-relative POSIX form of ``path``, or ``None`` when outside."""

    try:
        return normalize_path(str(path.resolve().relative_to(root.resolve())))
    except ValueError:
        return None


def human_bytes(count: int) -> str:
    """Render a byte count with a binary unit."""

    value = float(count)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if value < 1024 or unit == "TiB":
            return f"{value:.1f} {unit}" if unit != "B" else f"{count} B"
        value /= 1024
    return f"{count} B"


def format_nanoseconds(nanoseconds: int | float) -> str:
    """Render a raw nanosecond count the way the human reports do."""

    value = float(nanoseconds)
    if value < 1_000:
        return f"{value:.0f} ns"
    if value < 1_000_000:
        return f"{value / 1_000:.2f} µs"
    return f"{value / 1_000_000:.2f} ms"


def md_cell(value: Any) -> str:
    """Render one Markdown table cell."""

    return str(value).replace("|", "\\|").replace("\n", " ")


def run_process(
    argv: Sequence[str],
    *,
    cwd: Path,
    timeout: float,
    stdin_data: bytes | None = None,
) -> tuple[int, bytes, bytes, float]:
    """Run a command and return its exit status, stdout, stderr, and seconds."""

    started = time.perf_counter()
    completed = subprocess.run(  # noqa: S603 - fixed, caller-selected argv
        list(argv),
        cwd=str(cwd),
        input=stdin_data,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=timeout,
        check=False,
    )
    return (
        completed.returncode,
        completed.stdout,
        completed.stderr,
        time.perf_counter() - started,
    )


def decode(data: bytes) -> str:
    """Decode captured output without ever raising."""

    return data.decode("utf-8", "replace")


# ---------------------------------------------------------------------------
# Source inventory and tree digest
# ---------------------------------------------------------------------------


def git_file_listing(root: Path) -> list[str] | None:
    """Every tracked or untracked-but-not-ignored file, or ``None`` without git."""

    try:
        completed = subprocess.run(  # noqa: S603 - fixed argv
            [
                "git",
                "-C",
                str(root),
                "ls-files",
                "-z",
                "-co",
                "--exclude-standard",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            timeout=120,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if completed.returncode != 0:
        return None
    return [
        entry.decode("utf-8", "surrogateescape")
        for entry in completed.stdout.split(b"\0")
        if entry
    ]


def walked_file_listing(root: Path) -> list[str]:
    """A best-effort listing used when git is unavailable."""

    listing: list[str] = []
    for base, directories, files in os.walk(root):
        directories[:] = sorted(name for name in directories if name not in SKIPPED_DIRECTORIES)
        for name in files:
            if name in {".DS_Store"}:
                continue
            listing.append(normalize_path(str(Path(base, name).relative_to(root))))
    return listing


def source_inventory(
    root: Path,
    exclusions: Iterable[str] = (),
    *,
    honor_git: bool = True,
) -> list[dict[str, Any]]:
    """Hash every source file that belongs to the tree digest.

    The listing comes from git when the checkout is a work tree, so build
    output, local databases, and editor state stay out of the digest exactly as
    `.gitignore` says. Paths are hashed in a fixed byte order and the entry set
    is content-addressed only: no timestamp, owner, or permission takes part.
    """

    excluded = {normalize_path(path) for path in exclusions if path}
    listing = git_file_listing(root) if honor_git else None
    if listing is None:
        listing = walked_file_listing(root)

    entries: list[dict[str, Any]] = []
    for relative in sorted(set(listing), key=lambda item: item.encode("utf-8", "surrogateescape")):
        relative = normalize_path(relative)
        if not relative:
            continue
        if relative in excluded:
            continue
        if any(relative.startswith(f"{prefix}/") for prefix in excluded):
            continue
        if relative.split("/", 1)[0] in SKIPPED_DIRECTORIES:
            continue
        full = root / relative
        if not full.is_file():
            continue
        data = full.read_bytes()
        entries.append(
            {
                "path": relative,
                "sha256": sha256_bytes(data),
                "bytes": len(data),
            }
        )
    return entries


def tree_digest(entries: Sequence[dict[str, Any]]) -> str:
    """The digest of a source inventory.

    The framing is explicit (`sonicdb-source-tree-v1`), every field is
    length-delimited by a NUL, and the entry order is the caller's — the
    inventory sorts by path, so the digest is stable across filesystems.
    """

    digest = hashlib.sha256()
    digest.update(b"sonicdb-source-tree-v1\n")
    for entry in entries:
        digest.update(entry["path"].encode("utf-8", "surrogateescape"))
        digest.update(b"\0")
        digest.update(entry["sha256"].encode("ascii"))
        digest.update(b"\0")
        digest.update(str(entry["bytes"]).encode("ascii"))
        digest.update(b"\n")
    return digest.hexdigest()


def git_state(root: Path) -> dict[str, Any]:
    """The commit and the dirty state, recorded as context, never as proof."""

    state: dict[str, Any] = {"head": None, "dirty": None, "dirty_entries": None}
    try:
        head = subprocess.run(  # noqa: S603 - fixed argv
            ["git", "-C", str(root), "rev-parse", "HEAD"],
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            timeout=60,
            check=False,
        )
        if head.returncode == 0:
            state["head"] = decode(head.stdout).strip()
        status = subprocess.run(  # noqa: S603 - fixed argv
            ["git", "-C", str(root), "status", "--porcelain", "--untracked-files=normal"],
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            timeout=60,
            check=False,
        )
        if status.returncode == 0:
            lines = [line for line in decode(status.stdout).splitlines() if line.strip()]
            state["dirty"] = bool(lines)
            state["dirty_entries"] = len(lines)
    except (OSError, subprocess.SubprocessError):
        return state
    return state


def source_section(root: Path, exclusions: Sequence[str]) -> dict[str, Any]:
    """The `source` block of a report."""

    entries = source_inventory(root, exclusions)
    section = {
        "digest_algorithm": SOURCE_DIGEST_ALGORITHM,
        "tree_sha256": tree_digest(entries),
        "file_count": len(entries),
        "files": [[entry["path"], entry["sha256"], entry["bytes"]] for entry in entries],
        "excluded_paths": sorted({normalize_path(path) for path in exclusions}),
        "git": git_state(root),
    }
    return section


# ---------------------------------------------------------------------------
# Host facts
# ---------------------------------------------------------------------------


def read_text(path: str) -> str:
    """Read a small system file, or return an empty string."""

    try:
        return Path(path).read_text(encoding="utf-8", errors="replace")
    except OSError:
        return ""


def cpu_information() -> tuple[str | None, int | None, int | None]:
    """The CPU model, the logical CPUs, and the physical cores when knowable."""

    text = read_text("/proc/cpuinfo")
    model = None
    socket = None
    cores: set[tuple[str, str]] = set()
    per_socket_cores = None
    physical_ids: set[str] = set()
    for line in text.splitlines():
        if ":" not in line:
            continue
        key, _, value = line.partition(":")
        key = key.strip()
        value = value.strip()
        if key == "model name" and model is None:
            model = value
        elif key == "physical id":
            socket = value
            physical_ids.add(value)
        elif key == "core id" and socket is not None:
            cores.add((socket, value))
        elif key == "cpu cores" and per_socket_cores is None:
            try:
                per_socket_cores = int(value)
            except ValueError:
                per_socket_cores = None
    logical = os.cpu_count()
    if cores:
        physical = len(cores)
    elif per_socket_cores:
        physical = per_socket_cores * max(len(physical_ids), 1)
    else:
        physical = None
    return model, logical, physical


def memory_bytes() -> int | None:
    """Total physical memory in bytes, from `/proc/meminfo`."""

    for line in read_text("/proc/meminfo").splitlines():
        if line.startswith("MemTotal:"):
            parts = line.split()
            if len(parts) >= 2:
                try:
                    return int(parts[1]) * 1024
                except ValueError:
                    return None
    return None


def mount_information(root: Path) -> tuple[str | None, str | None]:
    """The filesystem type and mount point that hold ``root``."""

    try:
        device = os.stat(root).st_dev
    except OSError:
        return None, None
    # A bind mount such as /var/snap/... shares the device of `/`, so the
    # candidate has to be an ancestor of the workspace as well as on the same
    # device; the longest such prefix is the mount that actually serves it.
    resolved = str(root.resolve())
    best: tuple[str, str] | None = None
    for line in read_text("/proc/mounts").splitlines():
        fields = line.split()
        if len(fields) < 3:
            continue
        mount_point = fields[1].replace("\\040", " ")
        if mount_point != "/" and not (resolved == mount_point or resolved.startswith(mount_point + "/")):
            continue
        try:
            if os.stat(mount_point).st_dev != device:
                continue
        except OSError:
            continue
        if best is None or len(mount_point) > len(best[0]):
            best = (mount_point, fields[2])
    return (best[1], best[0]) if best else (None, None)


def distribution_name() -> str | None:
    """The human name of the Linux distribution, when there is one."""

    for line in read_text("/etc/os-release").splitlines():
        if line.startswith("PRETTY_NAME="):
            return line.split("=", 1)[1].strip().strip('"')
    return None


def toolchain_versions(root: Path) -> dict[str, Any]:
    """The compiler and Cargo versions that built the binary."""

    versions: dict[str, Any] = {"rustc": None, "cargo": None, "host": None}
    for key, argv in (("rustc", ["rustc", "--version"]), ("cargo", ["cargo", "--version"])):
        try:
            completed = subprocess.run(  # noqa: S603 - fixed argv
                argv,
                cwd=str(root),
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                timeout=60,
                check=False,
            )
            if completed.returncode == 0:
                versions[key] = decode(completed.stdout).strip()
        except (OSError, subprocess.SubprocessError):
            pass
    try:
        completed = subprocess.run(  # noqa: S603 - fixed argv
            ["rustc", "-vV"],
            cwd=str(root),
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            timeout=60,
            check=False,
        )
        if completed.returncode == 0:
            for line in decode(completed.stdout).splitlines():
                if line.startswith("host: "):
                    versions["host"] = line.split("host: ", 1)[1].strip()
    except (OSError, subprocess.SubprocessError):
        pass
    return versions


def host_section(root: Path) -> dict[str, Any]:
    """The `host` block of a report."""

    uname = os.uname()
    model, logical, physical = cpu_information()
    filesystem, mount_point = mount_information(root)
    try:
        load = list(os.getloadavg())
    except OSError:
        load = None
    try:
        free = shutil.disk_usage(root).free
    except OSError:
        free = None
    return {
        "os": uname.sysname,
        "distribution": distribution_name(),
        "kernel": uname.release,
        "arch": uname.machine,
        "cpu_model": model,
        "logical_cpus": logical,
        "physical_cores": physical,
        "memory_bytes": memory_bytes(),
        "filesystem": filesystem,
        "mount_point": mount_point,
        "disk_free_bytes": free,
        "load_average": load,
        "python": platform.python_version(),
        "captured_at": utc_now(),
    }


# ---------------------------------------------------------------------------
# Running a workload and recording the report
# ---------------------------------------------------------------------------


def build_command(workload: str, profile: str) -> list[str]:
    """The Cargo invocation that produces the benchmark binary."""

    command = ["cargo", "build", "-p", "sonic-bench", "--bin", workload]
    if profile == "release":
        command.append("--release")
    return command


def binary_path(profile: str, workload: str) -> str:
    """The workspace-relative path of a built benchmark binary."""

    return f"target/{profile}/{workload}"


def ensure_binary(root: Path, workload: str, profile: str, *, allow_build: bool) -> tuple[Path, dict[str, Any]]:
    """Build the benchmark binary when needed and return it with its build record."""

    command = build_command(workload, profile)
    binary = root / binary_path(profile, workload)
    # "built" means this report owns the binary it measured. "reused" means the
    # binary existed beforehand, so its provenance is only the recorded digest.
    record: dict[str, Any] = {"command": command, "status": "reused"}
    if allow_build:
        status, stdout, stderr, seconds = run_process(command, cwd=root, timeout=3600)
        record["status"] = "built" if status == 0 else "failed"
        record["seconds"] = round(seconds, 3)
        if status != 0:
            raise RuntimeError(
                "the benchmark binary could not be built:\n"
                + decode(stderr)[-4000:]
                + decode(stdout)[-2000:]
            )
    elif not binary.is_file():
        raise RuntimeError(
            f"{binary} does not exist and --no-build was requested"
        )
    if not binary.is_file():
        raise RuntimeError(f"{binary} was not produced by the build")
    return binary, record


def write_artifact(root: Path, path: Path, data: bytes) -> dict[str, Any]:
    """Write one captured artifact and describe it with a portable path."""

    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    return {
        "path": relative_to(root, path) or str(path),
        "sha256": sha256_bytes(data),
        "bytes": len(data),
    }


def artifact_stamp(source_digest: str, workload: str) -> str:
    """A sortable artifact directory name that mentions the source digest."""

    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return f"{stamp}-{workload}-{source_digest[:12]}"


def parse_result_document(stdout: bytes, workload: str) -> dict[str, Any]:
    """Parse and validate the machine-readable document a binary printed."""

    text = decode(stdout).strip()
    if not text:
        raise RuntimeError("the benchmark printed no result document")
    lines = [line for line in text.splitlines() if line.strip()]
    if len(lines) != 1:
        raise RuntimeError(
            f"the benchmark printed {len(lines)} lines; expected exactly one JSON document"
        )
    try:
        document = json.loads(lines[0])
    except json.JSONDecodeError as error:
        raise RuntimeError(f"the result document is not valid JSON: {error}") from error
    if document.get("schema") != RESULT_SCHEMA:
        raise RuntimeError(
            f"the result document declares schema {document.get('schema')!r}, "
            f"but this runner knows {RESULT_SCHEMA!r}"
        )
    expected = WORKLOADS[workload]["benchmark"]
    if document.get("benchmark") != expected:
        raise RuntimeError(
            f"the result document describes {document.get('benchmark')!r}, "
            f"but {workload} is declared as {expected!r}"
        )
    if document.get("official") is not False:
        raise RuntimeError("the result document does not declare itself non-official")
    for key in ("parameters", "counters", "fingerprint"):
        if key not in document:
            raise RuntimeError(f"the result document is missing {key!r}")
    return document


def build_report(
    *,
    root: Path,
    workload: str,
    profile: str,
    binary: Path,
    build_record: dict[str, Any],
    command: Sequence[str],
    measurement: dict[str, Any],
    source: dict[str, Any],
    host: dict[str, Any],
    artifacts: list[dict[str, Any]],
    wall_seconds: float,
) -> dict[str, Any]:
    """Assemble the report document."""

    declaration = WORKLOADS[workload]
    binary_relative = relative_to(root, binary) or str(binary)
    return {
        "schema": REPORT_SCHEMA,
        "generated_at": utc_now(),
        "declaration": {
            "official": False,
            "certification": "none",
            "kind": "smoke",
            "cross_engine": False,
            "official_certification_external": True,
            "statement": NON_OFFICIAL_STATEMENT,
        },
        "workload": {
            "binary": workload,
            "benchmark": measurement["benchmark"],
            "label": measurement.get("label", declaration["label"]),
            "format": measurement.get("format", declaration["format"]),
            "reference": declaration["reference"],
            "declared_official": False,
            "command": list(command),
            "command_line": " ".join(command),
            "parameters": measurement["parameters"],
            "wall_seconds": round(wall_seconds, 6),
        },
        "build": {
            "profile": profile,
            "build_command": build_record["command"],
            "build_status": build_record["status"],
            "toolchain": toolchain_versions(root),
            "binary": {
                "path": binary_relative,
                "sha256": sha256_file(binary),
                "bytes": binary.stat().st_size,
            },
        },
        "source": source,
        "host": host,
        "measurement": measurement,
        "artifacts": artifacts,
        "determinism": {
            "algorithm": "fnv1a-64 over returned rows (see benches/src/fingerprint.rs)",
            "verified_fields": DETERMINISTIC_FIELDS,
            "not_verified_fields": NON_DETERMINISTIC_FIELDS,
            "fingerprint": measurement["fingerprint"],
            "reproduce": {
                "build": build_record["command"],
                "run": list(command),
            },
        },
    }


def command_run(args: argparse.Namespace, root: Path) -> int:
    """The `run` subcommand."""

    workload = args.workload
    bench_arguments = [argument for argument in args.bench_arguments if argument != "--"]
    if "--json" not in bench_arguments:
        bench_arguments = [*bench_arguments, "--json"]

    output = Path(args.output)
    if not output.is_absolute():
        output = root / output
    markdown = Path(args.markdown_out) if args.markdown_out else None
    if markdown is not None and not markdown.is_absolute():
        markdown = root / markdown

    binary, build_record = ensure_binary(root, workload, args.profile, allow_build=not args.no_build)

    exclusions: list[str] = []
    for value in args.exclude:
        candidate = Path(value)
        if candidate.is_absolute():
            resolved = relative_to(root, candidate)
            if resolved:
                exclusions.append(resolved)
        else:
            exclusions.append(normalize_path(value))
    if markdown is not None:
        resolved = relative_to(root, markdown)
        if resolved:
            exclusions.append(resolved)
    resolved = relative_to(root, output)
    if resolved:
        exclusions.append(resolved)
    source = source_section(root, sorted(set(exclusions)))

    directory = root / "target" / "bench-reports" / artifact_stamp(source["tree_sha256"], workload)
    directory.mkdir(parents=True, exist_ok=True)

    relative_binary = relative_to(root, binary) or str(binary)
    command = [relative_binary, *bench_arguments]
    status, stdout, stderr, wall_seconds = run_process(
        [str(binary), *bench_arguments], cwd=root, timeout=args.timeout
    )

    artifacts: list[dict[str, Any]] = []
    stdout_record = write_artifact(root, directory / "stdout.json", stdout)
    stdout_record["kind"] = "benchmark_stdout"
    artifacts.append(stdout_record)
    stderr_record = write_artifact(root, directory / "stderr.txt", stderr)
    stderr_record["kind"] = "benchmark_stderr"
    artifacts.append(stderr_record)
    if status != 0:
        print(
            f"bench_report: the benchmark exited with status {status}; "
            f"captured output is in {directory}",
            file=sys.stderr,
        )
        print(decode(stderr)[-4000:], file=sys.stderr)
        return 2

    try:
        measurement = parse_result_document(stdout, workload)
    except RuntimeError as error:
        print(f"bench_report: {error}", file=sys.stderr)
        return 2
    except subprocess.TimeoutExpired as error:
        print(f"bench_report: {error}", file=sys.stderr)
        return 2

    report = build_report(
        root=root,
        workload=workload,
        profile=args.profile,
        binary=binary,
        build_record=build_record,
        command=command,
        measurement=measurement,
        source=source,
        host=host_section(root),
        artifacts=artifacts,
        wall_seconds=wall_seconds,
    )

    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(report, indent=2, sort_keys=False) + "\n", encoding="utf-8")
    # Archive the published bytes next to the captured output. The copy is not
    # listed as an artifact of itself: a document cannot carry its own digest.
    directory.joinpath("report.json").write_bytes(output.read_bytes())

    if markdown is not None:
        markdown.parent.mkdir(parents=True, exist_ok=True)
        markdown.write_text(render_measurement(report, root), encoding="utf-8")

    if args.json:
        print(
            json.dumps(
                {
                    "report": str(output),
                    "workload": workload,
                    "fingerprint": measurement["fingerprint"],
                    "source_tree_sha256": source["tree_sha256"],
                    "binary_sha256": report["build"]["binary"]["sha256"],
                    "artifacts": [artifact["path"] for artifact in artifacts],
                },
                indent=2,
            )
        )
    else:
        counters = measurement["counters"]
        latency = measurement.get("latency")
        print(f"workload        {workload} ({measurement['label']}, non-official)")
        print(f"profile         {args.profile}")
        print(f"source digest   {source['tree_sha256']} ({source['file_count']} files)")
        print(f"binary digest   {report['build']['binary']['sha256']}")
        print(f"command         {' '.join(command)}")
        print(
            "throughput      "
            f"{counters['per_second']:.2f} {counters['unit']}/s over {counters['seconds']:.6f} s"
        )
        if isinstance(latency, dict):
            print(
                "latency         "
                f"p50 {format_nanoseconds(latency['p50_ns'])}  "
                f"p95 {format_nanoseconds(latency['p95_ns'])}  "
                f"p99 {format_nanoseconds(latency['p99_ns'])}"
            )
        print(f"fingerprint     {measurement['fingerprint']}")
        print(f"report          {relative_to(root, output) or output}")
        for artifact in artifacts:
            print(f"artifact        {artifact['kind']}: {artifact['path']}")
    return 0


# ---------------------------------------------------------------------------
# Markdown rendering
# ---------------------------------------------------------------------------


def render_summary_row(report: dict[str, Any]) -> str:
    """One row of the summary table."""

    measurement = report.get("measurement", {})
    counters = measurement.get("counters", {})
    latency = measurement.get("latency")
    if isinstance(latency, dict):
        tail = (
            f"p50 {format_nanoseconds(latency['p50_ns'])} / "
            f"p95 {format_nanoseconds(latency['p95_ns'])} / "
            f"p99 {format_nanoseconds(latency['p99_ns'])}"
        )
    else:
        queries = measurement.get("queries", [])
        if queries:
            p50 = sum(query["latency"]["p50_ns"] for query in queries) / len(queries)
            tail = f"p50 mean {format_nanoseconds(p50)} over {len(queries)} statements"
        else:
            tail = "not reported"
    scale = ", ".join(f"{name}={value}" for name, value in measurement.get("parameters", {}).items())
    throughput = (
        f"{counters.get('per_second', 0):.2f} {counters.get('unit', 'units')}/s"
        if counters
        else "not reported"
    )
    return (
        f"| {md_cell(report['workload']['label'])} "
        f"| {md_cell(report['workload']['format'])} "
        f"| {md_cell(scale)} "
        f"| {md_cell(throughput)} "
        f"| {md_cell(tail)} "
        f"| `{report['determinism']['fingerprint']}` |"
    )


def render_host(report: dict[str, Any]) -> str:
    """The host and build table."""

    host = report["host"]
    build = report["build"]
    source = report["source"]
    memory = host.get("memory_bytes")
    memory_text = human_bytes(memory) if memory else "not reported"
    rows = [
        ("Source tree digest", f"`{source['tree_sha256']}` ({SOURCE_DIGEST_ALGORITHM}, {source['file_count']} files)"),
        ("Git", f"`{source['git'].get('head') or 'unknown'}`" + (" (dirty working tree)" if source["git"].get("dirty") else "")),
        ("Binary", f"`{build['binary']['path']}` `{build['binary']['sha256']}` ({human_bytes(build['binary']['bytes'])})"),
        ("Profile", build["profile"]),
        (
            "Build status",
            "built by this run"
            if build.get("build_status") == "built"
            else f"{build.get('build_status', 'unknown')}: the binary was not rebuilt from this tree",
        ),
        ("Toolchain", f"{build['toolchain'].get('rustc') or 'unknown'}; {build['toolchain'].get('cargo') or 'unknown'}"),
        ("OS", f"{host.get('distribution') or host.get('os')} {host.get('kernel')} ({host.get('arch')})"),
        ("CPU", f"{host.get('cpu_model') or 'unknown'}, {host.get('physical_cores') or '?'} cores / {host.get('logical_cpus') or '?'} logical CPUs"),
        ("Memory", memory_text),
        ("Storage", f"{host.get('filesystem') or 'unknown'} on `{host.get('mount_point') or 'unknown'}`"),
    ]
    lines = ["| Field | Value |", "|---|---|"]
    lines.extend(f"| {md_cell(name)} | {md_cell(value)} |" for name, value in rows)
    return "\n".join(lines)


def render_artifacts(report: dict[str, Any], root: Path) -> str:
    """The artifact list of one measurement."""

    lines = ["| Artifact | Path | SHA-256 | Bytes |", "|---|---|---|---|"]
    for artifact in report.get("artifacts", []):
        shown = artifact["path"]
        lines.append(
            f"| {md_cell(artifact['kind'])} | `{md_cell(shown)}` | `{artifact['sha256']}` | {artifact['bytes']} |"
        )
    return "\n".join(lines)


def render_measurement(report: dict[str, Any], root: Path) -> str:
    """One measurement as a standalone Markdown section."""

    measurement = report["measurement"]
    counters = measurement["counters"]
    lines = [
        f"### {report['workload']['label']} (`{report['workload']['benchmark']}`)",
        "",
        "**Declared format:** "
        f"{report['workload']['format']} — {report['workload']['reference']}. "
        "**Not an official result.**",
        "",
        "| Parameter | Value |",
        "|---|---|",
    ]
    for name, value in measurement["parameters"].items():
        lines.append(f"| {md_cell(name)} | {md_cell(value)} |")
    lines.extend(
        [
            "",
            "| Measurement | Value |",
            "|---|---|",
            f"| Command | `{md_cell(report['workload']['command_line'])}` |",
            f"| Throughput | {counters['per_second']:.2f} {counters['unit']}/s over {counters['seconds']:.6f} s |",
        ]
    )
    latency = measurement.get("latency")
    if isinstance(latency, dict):
        lines.extend(
            [
                f"| p50 | {format_nanoseconds(latency['p50_ns'])} ({latency['p50_ns']} ns) |",
                f"| p95 | {format_nanoseconds(latency['p95_ns'])} ({latency['p95_ns']} ns) |",
                f"| p99 | {format_nanoseconds(latency['p99_ns'])} ({latency['p99_ns']} ns) |",
                f"| Samples | {latency['samples']} |",
            ]
        )
    if measurement.get("queries"):
        lines.append("| Statement rows | " + ", ".join(
            f"{query['name']}={query['rows']}" for query in measurement["queries"]
        ) + " |")
    lines.extend(
        [
            f"| Result fingerprint | `{measurement['fingerprint']}` |",
            "",
            "Raw result document:",
            "",
            "```json",
            json.dumps(measurement, indent=2, sort_keys=False),
            "```",
            "",
            "Artifacts:",
            "",
            render_artifacts(report, root),
            "",
        ]
    )
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# Verification
# ---------------------------------------------------------------------------


def check(name: str, status: str, detail: str) -> dict[str, str]:
    """One verification check."""

    return {"name": name, "status": status, "detail": detail}


def diff_inventory(
    recorded: Sequence[Sequence[Any]], current: Sequence[dict[str, Any]]
) -> tuple[list[str], list[str], list[str]]:
    """Compare a recorded inventory with a freshly computed one."""

    recorded_map = {entry[0]: entry[1] for entry in recorded}
    current_map = {entry["path"]: entry["sha256"] for entry in current}
    added = sorted(set(current_map) - set(recorded_map))
    removed = sorted(set(recorded_map) - set(current_map))
    changed = sorted(
        path for path in set(recorded_map) & set(current_map) if recorded_map[path] != current_map[path]
    )
    return added, removed, changed


def summarize_paths(paths: Sequence[str], limit: int = 5) -> str:
    """A short, deterministic rendering of a path list."""

    if not paths:
        return "none"
    head = ", ".join(f"`{path}`" for path in paths[:limit])
    if len(paths) > limit:
        head += f", and {len(paths) - limit} more"
    return head


def verify_report(
    report_path: Path,
    root: Path,
    *,
    rebuild: bool,
    rerun: bool,
    check_artifacts: bool,
    timeout: float,
) -> dict[str, Any]:
    """Check one report against the current source tree and build."""

    checks: list[dict[str, str]] = []
    try:
        report = json.loads(report_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        return {
            "schema": VERIFICATION_SCHEMA,
            "report": str(report_path),
            "ok": False,
            "checks": [check("readable", "fail", f"the report cannot be read: {error}")],
        }

    if report.get("schema") != REPORT_SCHEMA:
        checks.append(
            check("schema", "fail", f"unsupported report schema {report.get('schema')!r}")
        )
        return {
            "schema": VERIFICATION_SCHEMA,
            "report": str(report_path),
            "ok": False,
            "checks": checks,
        }
    checks.append(check("schema", "pass", REPORT_SCHEMA))

    declaration = report.get("declaration", {})
    measurement = report.get("measurement", {})
    declared_format = str(report.get("workload", {}).get("format", ""))
    declaration_problems = []
    if declaration.get("official") is not False:
        declaration_problems.append("declaration.official is not false")
    if declaration.get("certification") != "none":
        declaration_problems.append("declaration.certification is not 'none'")
    if not declaration.get("statement"):
        declaration_problems.append("declaration.statement is empty")
    if measurement.get("official") is not False:
        declaration_problems.append("measurement.official is not false")
    if not declared_format.endswith("-like") and "like" not in declared_format:
        declaration_problems.append(f"workload.format {declared_format!r} is not marked *-like")
    checks.append(
        check(
            "declaration",
            "fail" if declaration_problems else "pass",
            "; ".join(declaration_problems) if declaration_problems else "the report declares itself non-official",
        )
    )

    source = report.get("source", {})
    if source.get("digest_algorithm") != SOURCE_DIGEST_ALGORITHM:
        checks.append(
            check(
                "source_digest",
                "fail",
                f"unsupported digest algorithm {source.get('digest_algorithm')!r}",
            )
        )
        current_entries: list[dict[str, Any]] = []
    else:
        exclusions = list(source.get("excluded_paths", []))
        report_relative = relative_to(root, report_path)
        if report_relative:
            exclusions.append(report_relative)
        current_entries = source_inventory(root, exclusions)
        current_digest = tree_digest(current_entries)
        added, removed, changed = diff_inventory(source.get("files", []), current_entries)
        if current_digest == source.get("tree_sha256"):
            checks.append(
                check(
                    "source_digest",
                    "pass",
                    f"{current_digest} over {len(current_entries)} files",
                )
            )
        else:
            checks.append(
                check(
                    "source_digest",
                    "fail",
                    "the source tree changed since the report was produced "
                    f"(recorded {source.get('tree_sha256')}, current {current_digest}); "
                    f"added: {summarize_paths(added)}; removed: {summarize_paths(removed)}; "
                    f"changed: {summarize_paths(changed)}",
                )
            )
        checks.append(
            check(
                "source_inventory",
                "pass" if current_digest == source.get("tree_sha256") else "fail",
                f"{len(added)} added, {len(removed)} removed, {len(changed)} changed",
            )
        )

    build = report.get("build", {})
    binary_section = build.get("binary", {})
    binary_relative = binary_section.get("path", "")
    binary = root / binary_relative if binary_relative else None
    if binary is None or not binary_relative:
        checks.append(check("binary_digest", "fail", "the report does not name a binary"))
    else:
        built_note = ""
        if rebuild:
            command = build.get("build_command") or build_command(
                report.get("workload", {}).get("binary", ""), build.get("profile", "debug")
            )
            status, stdout, stderr, _ = run_process(command, cwd=root, timeout=3600)
            if status != 0:
                checks.append(
                    check(
                        "binary_digest",
                        "fail",
                        "the recorded build command failed: "
                        + (decode(stderr).strip().splitlines() or ["no output"])[-1],
                    )
                )
                binary_exists = False
            else:
                built_note = "rebuilt from the recorded command; "
                binary_exists = binary.is_file()
        else:
            binary_exists = binary.is_file()
        if binary_exists:
            current_digest = sha256_file(binary)
            if current_digest == binary_section.get("sha256"):
                checks.append(
                    check("binary_digest", "pass", f"{built_note}{binary_relative} {current_digest}")
                )
            else:
                checks.append(
                    check(
                        "binary_digest",
                        "fail",
                        f"{built_note}{binary_relative} hashes to {current_digest}, but the report "
                        f"recorded {binary_section.get('sha256')}; the source, the toolchain, or the "
                        "build flags differ from the published report",
                    )
                )
        elif binary is not None and not binary.is_file():
            checks.append(
                check("binary_digest", "fail", f"{binary_relative} does not exist")
            )

    if not rerun:
        checks.append(check("parameters", "skip", "--no-rerun"))
        checks.append(check("fingerprint", "skip", "--no-rerun"))
    else:
        command = report.get("workload", {}).get("command", [])
        if not command:
            checks.append(check("parameters", "fail", "the report records no command"))
            checks.append(check("fingerprint", "fail", "the report records no command"))
        else:
            argv = list(command)
            if "--json" not in argv:
                argv.append("--json")
            status, stdout, stderr, _ = run_process(argv, cwd=root, timeout=timeout)
            if status != 0:
                detail = (decode(stderr).strip().splitlines() or ["no output"])[-1]
                checks.append(check("parameters", "fail", f"the recorded command failed: {detail}"))
                checks.append(check("fingerprint", "fail", f"the recorded command failed: {detail}"))
            else:
                try:
                    fresh = parse_result_document(
                        stdout, report["workload"]["binary"]
                    )
                except RuntimeError as error:
                    checks.append(check("parameters", "fail", str(error)))
                    checks.append(check("fingerprint", "fail", str(error)))
                else:
                    recorded_parameters = measurement.get("parameters")
                    problems = []
                    if fresh["parameters"] != recorded_parameters:
                        problems.append(
                            f"parameters differ: recorded {recorded_parameters}, current {fresh['parameters']}"
                        )
                    if fresh["benchmark"] != measurement.get("benchmark"):
                        problems.append(
                            f"benchmark differs: recorded {measurement.get('benchmark')}, current {fresh['benchmark']}"
                        )
                    if fresh.get("format") != measurement.get("format"):
                        problems.append(
                            f"format differs: recorded {measurement.get('format')}, current {fresh.get('format')}"
                        )
                    checks.append(
                        check(
                            "parameters",
                            "fail" if problems else "pass",
                            "; ".join(problems) if problems else "the recorded command reproduces the recorded parameters",
                        )
                    )
                    recorded_rows = [query["rows"] for query in measurement.get("queries", [])]
                    fresh_rows = [query["rows"] for query in fresh.get("queries", [])]
                    fingerprint_problems = []
                    if fresh["fingerprint"] != measurement.get("fingerprint"):
                        fingerprint_problems.append(
                            "the result fingerprint changed "
                            f"(recorded {measurement.get('fingerprint')}, current {fresh['fingerprint']}): "
                            "the same parameters now return different rows"
                        )
                    if fresh_rows != recorded_rows:
                        fingerprint_problems.append(
                            f"statement row counts changed (recorded {recorded_rows}, current {fresh_rows})"
                        )
                    checks.append(
                        check(
                            "fingerprint",
                            "fail" if fingerprint_problems else "pass",
                            "; ".join(fingerprint_problems)
                            if fingerprint_problems
                            else f"{fresh['fingerprint']} reproduced",
                        )
                    )

    if not check_artifacts:
        checks.append(check("artifacts", "skip", "--skip-artifacts"))
    else:
        problems = []
        for artifact in report.get("artifacts", []):
            path = Path(artifact.get("path", ""))
            if not path.is_absolute():
                path = root / path
            if not path.is_file():
                problems.append(f"{artifact.get('kind')}: missing {path}")
                continue
            if sha256_file(path) != artifact.get("sha256"):
                problems.append(f"{artifact.get('kind')}: digest changed {path}")
        checks.append(
            check(
                "artifacts",
                "fail" if problems else "pass",
                "; ".join(problems) if problems else f"{len(report.get('artifacts', []))} artifacts intact",
            )
        )

    build_status = str(build.get("build_status", "unknown"))
    checks.append(
        check(
            "binary_provenance",
            "pass" if build_status == "built" else "warn",
            "the binary was built by this run"
            if build_status == "built"
            else f"the binary was {build_status}, not built by this run: its provenance is the "
            "recorded digest only, and only a rebuild proves it came from this tree",
        )
    )

    host = report.get("host", {})
    required_host = ["os", "kernel", "arch", "cpu_model", "logical_cpus", "memory_bytes"]
    missing = [name for name in required_host if host.get(name) in (None, "", 0)]
    checks.append(
        check(
            "host_recorded",
            "fail" if missing else "pass",
            f"missing {', '.join(missing)}" if missing else "every required host fact is recorded",
        )
    )
    current_host = host_section(root)
    drift = [
        name
        for name in ("kernel", "cpu_model", "logical_cpus", "memory_bytes", "filesystem", "mount_point")
        if host.get(name) != current_host.get(name)
    ]
    checks.append(
        check(
            "host_drift",
            "warn" if drift else "pass",
            (
                "the report was measured on a different host: "
                + ", ".join(
                    f"{name} {host.get(name)!r} -> {current_host.get(name)!r}" for name in drift
                )
            )
            if drift
            else "the recorded host facts match this host",
        )
    )

    ok = all(item["status"] in {"pass", "warn", "skip"} for item in checks)
    return {
        "schema": VERIFICATION_SCHEMA,
        "report": str(report_path),
        "ok": ok,
        "checks": checks,
    }


def print_verification(result: dict[str, Any]) -> None:
    """Print a verification result for a human."""

    symbols = {"pass": "PASS", "fail": "FAIL", "warn": "WARN", "skip": "SKIP"}
    print(f"report   {result['report']}")
    for item in result["checks"]:
        print(f"{symbols.get(item['status'], item['status']):>4}  {item['name']:<18} {item['detail']}")
    print(f"verdict  {'verified' if result['ok'] else 'NOT VERIFIED'}")


def command_verify(args: argparse.Namespace, root: Path) -> int:
    """The `verify` subcommand."""

    report_path = Path(args.report)
    if not report_path.is_absolute():
        report_path = root / report_path
    result = verify_report(
        report_path,
        root,
        rebuild=not args.no_rebuild,
        rerun=not args.no_rerun,
        check_artifacts=not args.skip_artifacts,
        timeout=args.timeout,
    )
    if args.json:
        print(json.dumps(result, indent=2))
    else:
        print_verification(result)
    return 0 if result["ok"] else 1


# ---------------------------------------------------------------------------
# Composing a published report
# ---------------------------------------------------------------------------


def consistency_notes(reports: Sequence[dict[str, Any]]) -> list[str]:
    """Differences between the reports that a reader has to know about."""

    notes: list[str] = []
    digests = {report["source"]["tree_sha256"] for report in reports}
    if len(digests) > 1:
        notes.append(
            "The reports were produced from different source trees: "
            + ", ".join(f"`{digest[:12]}`" for digest in sorted(digests))
            + "."
        )
    hosts = {(report["host"].get("kernel"), report["host"].get("cpu_model")) for report in reports}
    if len(hosts) > 1:
        notes.append("The reports were produced on different hosts; compare each row with its own host block.")
    profiles = {report["build"]["profile"] for report in reports}
    notes.append(
        "Build profile(s) in this document: " + ", ".join(sorted(profiles)) + "."
    )
    return notes


def render_document(
    reports: Sequence[dict[str, Any]],
    verifications: Sequence[dict[str, Any] | None],
    *,
    title: str,
    limits: Sequence[str],
    notes: Sequence[str],
    root: Path,
) -> str:
    """Render the published Markdown document."""

    lines: list[str] = [f"# {title}", ""]
    lines.extend(
        [
            "> **Not an official benchmark.** Every number in this document was produced by",
            "> SonicDB's own harness. None of it is an official TPC-B, TPC-H, ClickBench, or",
            "> YCSB result. No certification body reviewed the runs, no official driver,",
            "> dataset, or schema was used, and no cross-engine comparison was executed.",
            "> Treat the numbers as reproducible smoke evidence for the source tree named",
            "> below, not as a capacity or ranking claim.",
            "",
        ]
    )
    if notes:
        lines.extend(f"> **Provenance note.** {note}" for note in notes)
        lines.append("")
    lines.extend(
        [
            "## Summary",
            "",
            "| Workload | Declared format | Scale | Throughput | Latency | Result fingerprint |",
            "|---|---|---|---|---|---|",
        ]
    )
    for report in reports:
        lines.append(render_summary_row(report))
    lines.extend(["", "## Host and build", ""])
    lines.append(render_host(reports[0]))
    lines.extend(
        [
            "",
            "Every report records its own host block. When this document covers one session,",
            "the blocks are identical.",
            "",
            "## Method",
            "",
            "- `scripts/bench_report.py run` builds the workload binary, runs it once, and",
            "  captures the machine-readable result document, the raw stdout, and the raw",
            "  stderr as artifacts.",
            "- The source digest is a SHA-256 over every tracked or untracked file outside",
            "  `.gitignore`, framed as `sonicdb-source-tree-v1` and sorted by path. The",
            "  report records the per-file digests, so a mismatch names the changed files.",
            "- The binary digest is the SHA-256 of the executable that produced the numbers.",
            "- The parameters and the exact command line are recorded next to the results.",
            "- The result fingerprint is an FNV-1a 64 digest of every value the measured",
            "  statements returned. It is deterministic for one source tree, build, and",
            "  parameter set, which is what makes a published report re-checkable.",
            "- Timings are recorded raw and never compared: only digests, parameters, row",
            "  counts, and the fingerprint are verifiable facts.",
            "",
            "## Measurements",
            "",
        ]
    )
    for report in reports:
        lines.append(render_measurement(report, root))

    lines.extend(["## Verification at publication", "", "```sh"])
    for report in reports:
        lines.append(f"scripts/bench_report.py verify --report {report['_report_path']}")
    lines.extend(["```", ""])
    for report, verification in zip(reports, verifications):
        lines.append(f"### {report['workload']['label']} (`{report['workload']['benchmark']}`)")
        lines.append("")
        if verification is None:
            lines.extend(["Verification was skipped for this report.", ""])
            continue
        lines.append("| Check | Status | Detail |")
        lines.append("|---|---|---|")
        for item in verification["checks"]:
            lines.append(
                f"| {md_cell(item['name'])} | {md_cell(item['status'])} | {md_cell(item['detail'])} |"
            )
        verdict = "verified" if verification["ok"] else "**NOT VERIFIED**"
        lines.extend(["", f"Verdict: {verdict}.", ""])

    lines.extend(["## Reproduce", "", "Each measurement can be re-run from its recorded command:", ""])
    for report in reports:
        lines.extend(
            [
                f"### {report['workload']['label']}",
                "",
                "```sh",
                " ".join(report["build"]["build_command"]),
                report["workload"]["command_line"],
                "```",
                "",
            ]
        )
    lines.extend(["## Scope and open items", ""])
    lines.extend(f"- {limit}" for limit in limits)
    notes = consistency_notes(reports)
    if notes:
        lines.append("")
        lines.extend(f"> {note}" for note in notes)
    lines.append("")
    return "\n".join(lines)


def command_compose(args: argparse.Namespace, root: Path) -> int:
    """The `compose` subcommand."""

    reports: list[dict[str, Any]] = []
    verifications: list[dict[str, Any] | None] = []
    for value in args.reports:
        path = Path(value)
        if not path.is_absolute():
            path = root / path
        report = json.loads(path.read_text(encoding="utf-8"))
        report["_report_path"] = relative_to(root, path) or str(path)
        reports.append(report)
        if args.no_verify:
            verifications.append(None)
        else:
            result = verify_report(
                path,
                root,
                rebuild=False,
                rerun=not args.no_rerun,
                check_artifacts=True,
                timeout=args.timeout,
            )
            verifications.append(result)
            if not result["ok"] and not args.allow_unverified:
                print(
                    f"bench_report: {path} does not verify; refusing to publish it "
                    "(pass --allow-unverified to publish anyway)",
                    file=sys.stderr,
                )
                print_verification(result)
                return 1

    document = render_document(
        reports,
        verifications,
        title=args.title,
        limits=args.limit or DEFAULT_LIMITS,
        notes=args.note,
        root=root,
    )
    output = Path(args.out)
    if not output.is_absolute():
        output = root / output
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(document, encoding="utf-8")
    print(f"wrote {relative_to(root, output) or output} from {len(reports)} report(s)")
    return 0


# ---------------------------------------------------------------------------
# Self-test
# ---------------------------------------------------------------------------


def command_selftest(_args: argparse.Namespace, root: Path) -> int:
    """Deterministic checks of the digest and verification machinery."""

    failures: list[str] = []

    def expect(condition: bool, description: str) -> None:
        if not condition:
            failures.append(description)

    scratch = root / "target" / "bench-reports" / "selftest"
    if scratch.exists():
        shutil.rmtree(scratch)
    scratch.mkdir(parents=True, exist_ok=True)
    try:
        (scratch / "a.txt").write_text("alpha\n", encoding="utf-8")
        (scratch / "b.txt").write_text("beta\n", encoding="utf-8")
        (scratch / "sub").mkdir()
        (scratch / "sub" / "c.txt").write_text("gamma\n", encoding="utf-8")

        listing = sorted(
            [
                "a.txt",
                "b.txt",
                "sub/c.txt",
            ]
        )
        first = [
            {"path": path, "sha256": sha256_file(scratch / path), "bytes": (scratch / path).stat().st_size}
            for path in listing
        ]
        second = [
            {"path": path, "sha256": sha256_file(scratch / path), "bytes": (scratch / path).stat().st_size}
            for path in reversed(listing)
        ]
        expect(tree_digest(first) != tree_digest(second), "the digest depends on entry order")
        expect(tree_digest(first) == tree_digest(first), "the digest is not stable")
        golden = tree_digest(first)
        expect(len(golden) == 64, "the tree digest is not a SHA-256")

        (scratch / "b.txt").write_text("beta changed\n", encoding="utf-8")
        third = [
            {"path": path, "sha256": sha256_file(scratch / path), "bytes": (scratch / path).stat().st_size}
            for path in listing
        ]
        expect(tree_digest(third) != golden, "a content change does not change the digest")
        (scratch / "b.txt").write_text("beta\n", encoding="utf-8")
        reverted = [
            {"path": path, "sha256": sha256_file(scratch / path), "bytes": (scratch / path).stat().st_size}
            for path in listing
        ]
        expect(tree_digest(reverted) == golden, "a reverted change does not restore the digest")

        inventory = source_inventory(scratch, ["sub"], honor_git=False)
        expect([entry["path"] for entry in inventory] == ["a.txt", "b.txt"], "an exclusion does not exclude")
        expect(
            source_inventory(scratch, ["a.txt"], honor_git=False) != inventory,
            "a file exclusion does not exclude",
        )

        sample = {
            "schema": REPORT_SCHEMA,
            "declaration": {
                "official": False,
                "certification": "none",
                "statement": NON_OFFICIAL_STATEMENT,
            },
            "workload": {"format": "ycsb-like", "binary": "ycsb_bench"},
            "measurement": {"official": False},
            "source": {
                "digest_algorithm": SOURCE_DIGEST_ALGORITHM,
                "tree_sha256": "0" * 64,
                "files": [],
                "excluded_paths": [],
            },
            "build": {"binary": {"path": "target/debug/ycsb_bench", "sha256": "0" * 64}},
            "host": {
                "os": "Linux",
                "kernel": "x",
                "arch": "x86_64",
                "cpu_model": "x",
                "logical_cpus": 1,
                "memory_bytes": 1,
            },
            "artifacts": [],
        }
        sample_path = scratch / "sample.json"
        sample_path.write_text(json.dumps(sample), encoding="utf-8")
        result = verify_report(
            sample_path, root, rebuild=False, rerun=False, check_artifacts=False, timeout=60
        )
        statuses = {item["name"]: item["status"] for item in result["checks"]}
        expect(statuses.get("schema") == "pass", "a well-formed report fails the schema check")
        expect(
            statuses.get("declaration") == "pass",
            "a report that declares itself non-official fails the declaration check",
        )
        expect(statuses.get("source_digest") == "fail", "an empty source digest passes")
        expect(statuses.get("binary_digest") == "fail", "a stale binary digest passes")

        sample["declaration"]["official"] = True
        sample_path.write_text(json.dumps(sample), encoding="utf-8")
        result = verify_report(
            sample_path, root, rebuild=False, rerun=False, check_artifacts=False, timeout=60
        )
        statuses = {item["name"]: item["status"] for item in result["checks"]}
        expect(statuses.get("declaration") == "fail", "an official claim passes the declaration check")
    finally:
        shutil.rmtree(scratch, ignore_errors=True)

    if failures:
        print("selftest FAILED:")
        for failure in failures:
            print(f"  - {failure}")
        return 1
    print("selftest passed: digests are stable and the verifier rejects stale or official reports")
    return 0


# ---------------------------------------------------------------------------
# Command line
# ---------------------------------------------------------------------------


def build_parser() -> argparse.ArgumentParser:
    """The command-line surface."""

    parser = argparse.ArgumentParser(
        description="Reproducible benchmark report runner and verifier for SonicDB",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=(
            "Every workload is non-official. See docs/OMNI_BENCHMARK.md for the "
            "protocol and docs/OMNI_BENCHMARK_REPORT.md for a published report."
        ),
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    run_parser = subparsers.add_parser("run", help="run one workload and write a report")
    run_parser.add_argument("--workload", required=True, choices=sorted(WORKLOADS))
    run_parser.add_argument("--output", required=True, help="path of the report JSON to write")
    run_parser.add_argument("--profile", default="debug", choices=["debug", "release"])
    run_parser.add_argument("--no-build", action="store_true", help="require an existing binary")
    run_parser.add_argument(
        "--exclude",
        action="append",
        default=[],
        metavar="PATH",
        help="keep a workspace path out of the source digest (repeatable)",
    )
    run_parser.add_argument("--markdown-out", help="also write this measurement as Markdown")
    run_parser.add_argument("--timeout", type=float, default=1800.0)
    run_parser.add_argument("--json", action="store_true", help="print the summary as JSON")
    run_parser.add_argument(
        "bench_arguments",
        nargs=argparse.REMAINDER,
        help="arguments for the benchmark binary, after `--`",
    )

    verify_parser = subparsers.add_parser("verify", help="re-check a report against this tree and build")
    verify_parser.add_argument("--report", required=True)
    verify_parser.add_argument("--no-rebuild", action="store_true", help="do not run the recorded build")
    verify_parser.add_argument("--no-rerun", action="store_true", help="do not re-run the workload")
    verify_parser.add_argument("--skip-artifacts", action="store_true")
    verify_parser.add_argument("--timeout", type=float, default=1800.0)
    verify_parser.add_argument("--json", action="store_true")

    compose_parser = subparsers.add_parser("compose", help="publish several reports as one document")
    compose_parser.add_argument("--reports", nargs="+", required=True)
    compose_parser.add_argument("--out", required=True)
    compose_parser.add_argument("--title", default="Omni benchmark report: smoke measurements")
    compose_parser.add_argument("--no-verify", action="store_true")
    compose_parser.add_argument("--no-rerun", action="store_true")
    compose_parser.add_argument("--allow-unverified", action="store_true")
    compose_parser.add_argument("--limit", action="append", default=[])
    compose_parser.add_argument(
        "--note",
        action="append",
        default=[],
        help="publish-time provenance note, rendered under the declaration (repeatable)",
    )
    compose_parser.add_argument("--timeout", type=float, default=1800.0)

    subparsers.add_parser("selftest", help="check the digest and verification machinery")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """The entry point."""

    parser = build_parser()
    args = parser.parse_args(argv)
    root = workspace_root()
    try:
        if args.command == "run":
            return command_run(args, root)
        if args.command == "verify":
            return command_verify(args, root)
        if args.command == "compose":
            return command_compose(args, root)
        if args.command == "selftest":
            return command_selftest(args, root)
    except KeyboardInterrupt:
        print("bench_report: interrupted", file=sys.stderr)
        return 130
    except RuntimeError as error:
        print(f"bench_report: {error}", file=sys.stderr)
        return 2
    except subprocess.TimeoutExpired as error:
        print(f"bench_report: {error}", file=sys.stderr)
        return 2
    parser.error(f"unknown command {args.command}")
    return 2


if __name__ == "__main__":
    sys.exit(main())
