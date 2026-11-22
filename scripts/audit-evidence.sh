#!/bin/sh
# Build a verifiable audit-evidence bundle from a SonicDB audit directory.
#
# The verifier does not trust the database, its manifest reader, or the
# `audit` statement: it re-reads every byte of the manifest and every segment
# and recomputes `sha256(prev || payload)` for each record in plain Python.
# A missing, edited, reordered, or truncated sealed segment fails the run; a
# single torn final line is tolerated only in the active segment, because that
# line was never acknowledged as durable.
#
# The bundle is self-contained: the manifest and every segment are copied into
# `OUT/audit/`, so an assessor can verify it without the deployment. The copy
# is evidence of content, not of origin: a local manifest is tamper-evident,
# not tamper-proof. Anchor its checkpoint hash in an external record (see
# docs/COMPLIANCE.md).
#
# Usage:
#   scripts/audit-evidence.sh --audit-dir DIR --out DIR [--force]

set -eu

root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$root"

usage() {
    cat <<'EOF'
Build a verifiable audit-evidence bundle.

Usage: scripts/audit-evidence.sh --audit-dir DIR --out DIR [options]

  --audit-dir DIR   directory containing audit.manifest and its segments
                    (default ./sonic-data)
  --out DIR         bundle directory to create (required)
  --force           replace an existing bundle directory
  -h, --help        print this message

Exit status: 0 verified, 2 usage, 3 verification failure.
EOF
}

audit_dir="./sonic-data"
out=""
force=0

while [ "$#" -gt 0 ]; do
    case "$1" in
        --audit-dir)
            [ "$#" -ge 2 ] || { echo "audit-evidence: --audit-dir needs a directory" >&2; exit 2; }
            audit_dir=$2
            shift 2
            ;;
        --out)
            [ "$#" -ge 2 ] || { echo "audit-evidence: --out needs a directory" >&2; exit 2; }
            out=$2
            shift 2
            ;;
        --force)
            force=1
            shift
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            echo "audit-evidence: unknown argument: $1" >&2
            exit 2
            ;;
    esac
done

if [ -z "$out" ]; then
    echo "audit-evidence: --out DIR is required" >&2
    exit 2
fi

case "$audit_dir" in
    /*) ;;
    *) audit_dir="$root/$audit_dir" ;;
esac
case "$out" in
    /*) ;;
    *) out="$root/$out" ;;
esac

if [ ! -d "$audit_dir" ]; then
    echo "audit-evidence: audit directory does not exist: $audit_dir" >&2
    exit 3
fi
if [ ! -f "$audit_dir/audit.manifest" ]; then
    echo "audit-evidence: no audit.manifest in $audit_dir" >&2
    exit 3
fi

if [ -e "$out" ]; then
    if [ "$force" -ne 1 ]; then
        echo "audit-evidence: output exists, pass --force to replace it: $out" >&2
        exit 2
    fi
    rm -rf "$out"
fi

python3 - "$audit_dir" "$out" <<'PY'
import hashlib
import json
import os
import platform
import re
import shutil
import stat
import sys
from datetime import datetime, timezone

audit_dir, out_dir = sys.argv[1:3]

ZERO_HASH = "0" * 64
HEX64 = re.compile(r"^[0-9a-f]{64}$")
SEGMENT_NAME = re.compile(r"^audit-[0-9]+\.log$")
LEGACY_NAME = "audit.log"
HASH_BUFFER = 1 << 20
MAX_RECORD_BYTES = 4 * 1024 * 1024


class Failure(Exception):
    """A precise verification failure."""


def fail(where, message):
    raise Failure(f"{where}: {message}")


def _report(exc_type, exc, traceback):
    # A verification failure is an expected outcome, not a crash: print the
    # precise location and exit with a distinct status so a pipeline cannot
    # mistake it for a usage error.
    if issubclass(exc_type, Failure):
        print(f"audit-evidence: TAMPER OR CORRUPTION: {exc}", file=sys.stderr)
        sys.exit(3)
    sys.__excepthook__(exc_type, exc, traceback)


sys.excepthook = _report


def sha256_file(path):
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for block in iter(lambda: handle.read(HASH_BUFFER), b""):
            digest.update(block)
    return digest.hexdigest()


def is_regular(path):
    try:
        mode = os.stat(path, follow_symlinks=False).st_mode
    except FileNotFoundError:
        return False
    return stat.S_ISREG(mode)


def require_int(value, where, name, minimum=None):
    if isinstance(value, bool) or not isinstance(value, int):
        fail(where, f"{name} must be an integer")
    if minimum is not None and value < minimum:
        fail(where, f"{name} must be at least {minimum}, found {value}")
    return value


def require_str(value, where, name):
    if not isinstance(value, str):
        fail(where, f"{name} must be a string")
    return value


def utc(micros):
    if not micros:
        return "n/a"
    seconds, remainder = divmod(micros, 1_000_000)
    moment = datetime.fromtimestamp(seconds, tz=timezone.utc)
    return moment.strftime("%Y-%m-%dT%H:%M:%S") + f".{remainder:06d}Z"


# ---------------------------------------------------------------- manifest

manifest_path = os.path.join(audit_dir, "audit.manifest")
if not is_regular(manifest_path):
    fail("audit.manifest", "missing, or not a regular file")

with open(manifest_path, "rb") as handle:
    manifest_bytes = handle.read()
manifest_sha = hashlib.sha256(manifest_bytes).hexdigest()
try:
    manifest = json.loads(manifest_bytes)
except json.JSONDecodeError as error:
    fail("audit.manifest", f"invalid JSON: {error}")
if not isinstance(manifest, dict):
    fail("audit.manifest", "the document is not a JSON object")

for key in ("version", "chain_id", "checkpoint", "segments", "active"):
    if key not in manifest:
        fail("audit.manifest", f"missing field `{key}`")
if require_int(manifest["version"], "audit.manifest", "version") != 1:
    fail("audit.manifest", f"unsupported manifest version {manifest['version']}")
chain_id = require_str(manifest["chain_id"], "audit.manifest", "chain_id")
if not 1 <= len(chain_id) <= 128:
    fail("audit.manifest", "chain_id must be 1 to 128 characters")

checkpoint = manifest["checkpoint"]
if not isinstance(checkpoint, dict):
    fail("audit.manifest", "checkpoint is not an object")
checkpoint_sequence = require_int(checkpoint.get("sequence"), "audit.manifest", "checkpoint.sequence", 0)
checkpoint_hash = require_str(checkpoint.get("hash"), "audit.manifest", "checkpoint.hash")
if not HEX64.match(checkpoint_hash):
    fail("audit.manifest", "checkpoint.hash is not 64 lowercase hexadecimal characters")
if checkpoint_sequence == 0 and checkpoint_hash != ZERO_HASH:
    fail("audit.manifest", "checkpoint sequence 0 must carry the zero hash")
if checkpoint_sequence > 0 and checkpoint_hash == ZERO_HASH:
    fail("audit.manifest", "a non-zero checkpoint sequence must carry a real hash")

active = manifest["active"]
if not isinstance(active, dict):
    fail("audit.manifest", "active is not an object")
active_name = require_str(active.get("name"), "audit.manifest", "active.name")
active_first = require_int(active.get("first_sequence"), "audit.manifest", "active.first_sequence", 1)
active_bytes = require_int(active.get("bytes"), "audit.manifest", "active.bytes", 0)
active_first_time = require_int(active.get("first_time"), "audit.manifest", "active.first_time", 0)
if not (SEGMENT_NAME.match(active_name) or active_name == LEGACY_NAME):
    fail("audit.manifest", f"active.name is not a safe audit file name: {active_name!r}")

segments = manifest["segments"]
if not isinstance(segments, list):
    fail("audit.manifest", "segments is not a list")

expected_sequence = checkpoint_sequence + 1
expected_previous = checkpoint_hash
names = set()
sealed = []
for index, segment in enumerate(segments):
    where = f"audit.manifest segments[{index}]"
    if not isinstance(segment, dict):
        fail(where, "not an object")
    name = require_str(segment.get("name"), where, "name")
    if not SEGMENT_NAME.match(name):
        fail(where, f"unsafe segment name {name!r}")
    if name == active_name:
        fail(where, "the active segment is also listed as sealed")
    if name in names:
        fail(where, f"duplicate segment {name}")
    names.add(name)
    first = require_int(segment.get("first_sequence"), where, "first_sequence", 1)
    last = require_int(segment.get("last_sequence"), where, "last_sequence", 1)
    records = require_int(segment.get("records"), where, "records", 1)
    size = require_int(segment.get("bytes"), where, "bytes", 1)
    first_time = require_int(segment.get("first_time"), where, "first_time", 1)
    last_time = require_int(segment.get("last_time"), where, "last_time", 1)
    last_hash = require_str(segment.get("last_hash"), where, "last_hash")
    if not HEX64.match(last_hash):
        fail(where, "last_hash is not 64 lowercase hexadecimal characters")
    if first != expected_sequence:
        fail(
            where,
            f"first_sequence {first} does not continue the chain at {expected_sequence}"
            f" (previous segment or checkpoint ends at {expected_sequence - 1})",
        )
    if last < first or records != last - first + 1:
        fail(where, f"records {records} disagrees with sequences {first}..{last}")
    if last_time < first_time:
        fail(where, "last_time is before first_time")
    sealed.append(
        {
            "name": name,
            "first": first,
            "last": last,
            "records": records,
            "bytes": size,
            "first_time": first_time,
            "last_time": last_time,
            "last_hash": last_hash,
        }
    )
    expected_sequence = last + 1
    expected_previous = last_hash

if active_first != expected_sequence:
    fail(
        "audit.manifest",
        f"active.first_sequence {active_first} does not follow the sealed segments "
        f"and checkpoint at {expected_sequence}",
    )

# ------------------------------------------------------------- audit files

present = []
for entry in sorted(os.listdir(audit_dir)):
    if entry == "audit.manifest" or entry.startswith("audit.manifest.tmp"):
        continue
    if entry == LEGACY_NAME or SEGMENT_NAME.match(entry):
        present.append(entry)

referenced = {segment["name"] for segment in sealed} | {active_name}
nonempty_unreferenced = []
for name in present:
    if name in referenced:
        continue
    path = os.path.join(audit_dir, name)
    if not is_regular(path):
        fail(name, "unreferenced audit entry is not a regular file")
    if os.path.getsize(path) > 0:
        nonempty_unreferenced.append(name)
if nonempty_unreferenced:
    fail(
        "audit directory",
        "segments exist that the manifest does not name: "
        + ", ".join(sorted(nonempty_unreferenced))
        + " (a rotation that lost its manifest, or records the writer never committed); "
        "refusing to call the set complete",
    )


def read_records(path, name, expected_first, previous, allow_torn, minimum_bytes):
    """Recompute the chain for one file and return its verified facts."""
    try:
        handle = open(path, "rb")
    except FileNotFoundError:
        fail(name, "segment file is missing")
    with handle:
        size = os.fstat(handle.fileno()).st_size
        if size < minimum_bytes:
            fail(
                name,
                f"file is {size} bytes but the manifest requires at least {minimum_bytes}",
            )
        records = 0
        sequence = expected_first
        first_time = 0
        last_time = 0
        torn = False
        good_end = 0
        offset = 0
        for raw in handle:
            offset += len(raw)
            if len(raw) > MAX_RECORD_BYTES:
                fail(f"{name} record {records + 1}", "record is larger than the 4 MiB bound")
            if not raw.endswith(b"\n"):
                if not allow_torn:
                    fail(name, f"sealed segment has an incomplete record at byte {offset}")
                torn = True
                break
            line = raw[:-1]
            if line.endswith(b"\r"):
                line = line[:-1]
            where = f"{name} record {records + 1}"
            try:
                record = json.loads(line)
            except json.JSONDecodeError as error:
                fail(where, f"invalid JSON: {error}")
            if not isinstance(record, dict):
                fail(where, "the record is not a JSON object")
            for key in ("payload", "prev", "hash"):
                if key not in record:
                    fail(where, f"missing `{key}`")
            payload = record["payload"]
            stored_previous = record["prev"]
            stored_hash = record["hash"]
            if not isinstance(payload, str):
                fail(where, "payload must be a string holding the payload JSON")
            if not isinstance(stored_previous, str) or not HEX64.match(stored_previous):
                fail(where, "prev must be 64 lowercase hexadecimal characters")
            if not isinstance(stored_hash, str) or not HEX64.match(stored_hash):
                fail(where, "hash must be 64 lowercase hexadecimal characters")
            if stored_previous != previous:
                role = "checkpoint" if records == 0 else "previous record"
                fail(
                    where,
                    f"hash chain is broken: prev {stored_previous} does not join the "
                    f"{role} hash {previous}",
                )
            recomputed = hashlib.sha256(
                stored_previous.encode("ascii") + payload.encode("utf-8")
            ).hexdigest()
            if recomputed != stored_hash:
                fail(
                    where,
                    f"payload does not match its hash (recomputed {recomputed}, stored {stored_hash})",
                )
            try:
                body = json.loads(payload)
            except json.JSONDecodeError as error:
                fail(where, f"payload is not valid JSON: {error}")
            if not isinstance(body, dict):
                fail(where, "payload is not a JSON object")
            for key in (
                "seq",
                "time",
                "user",
                "user_id",
                "roles",
                "tenant",
                "action",
                "target",
                "outcome",
            ):
                if key not in body:
                    fail(where, f"payload is missing `{key}`")
            seq = body["seq"]
            if isinstance(seq, bool) or not isinstance(seq, int):
                fail(where, "payload seq is not an integer")
            if seq != sequence:
                fail(where, f"payload seq {seq} is not the expected {sequence}")
            time = body["time"]
            if isinstance(time, bool) or not isinstance(time, int) or time <= 0:
                fail(where, "payload time is not a positive integer of microseconds")
            if not isinstance(body["user"], str) or not body["user"]:
                fail(where, "payload user is not a non-empty string")
            if body["user_id"] is not None and (
                isinstance(body["user_id"], bool) or not isinstance(body["user_id"], int)
            ):
                fail(where, "payload user_id is neither null nor an integer")
            roles = body["roles"]
            if not isinstance(roles, list) or not all(isinstance(role, str) for role in roles):
                fail(where, "payload roles is not a list of strings")
            if body["tenant"] is not None and (
                isinstance(body["tenant"], bool) or not isinstance(body["tenant"], int)
            ):
                fail(where, "payload tenant is neither null nor an integer")
            for key in ("action", "target", "outcome"):
                if not isinstance(body[key], str):
                    fail(where, f"payload {key} is not a string")
            if records == 0:
                first_time = time
            elif time < last_time:
                fail(where, "payload time goes backwards")
            records += 1
            sequence += 1
            previous = stored_hash
            last_time = time
            good_end = offset

        if torn and good_end < minimum_bytes:
            fail(name, "the torn tail removed records the manifest requires")
    return {
        "name": name,
        "bytes": good_end if torn else size,
        "file_bytes": size,
        "records": records,
        "first": expected_first,
        "last": sequence - 1 if records else expected_first - 1,
        "first_time": first_time,
        "last_time": last_time,
        "last_hash": previous,
        "torn_tail": torn,
    }


verified_segments = []
previous = checkpoint_hash
for segment in sealed:
    name = segment["name"]
    path = os.path.join(audit_dir, name)
    if not is_regular(path):
        fail(name, "missing, or not a regular file")
    actual_size = os.path.getsize(path)
    if actual_size != segment["bytes"]:
        fail(name, f"file is {actual_size} bytes but the manifest records {segment['bytes']}")
    result = read_records(path, name, segment["first"], previous, False, segment["bytes"])
    for field, label in (
        ("records", "record count"),
        ("last", "last sequence"),
        ("last_hash", "last hash"),
        ("first_time", "first time"),
        ("last_time", "last time"),
    ):
        if result[field] != segment[field]:
            fail(name, f"verified {label} {result[field]} disagrees with the manifest {segment[field]}")
    result["sha256"] = sha256_file(path)
    result["sealed"] = True
    verified_segments.append(result)
    previous = segment["last_hash"]

active_path = os.path.join(audit_dir, active_name)
if not is_regular(active_path):
    fail(active_name, "the active segment is missing, or is not a regular file")
active_size = os.path.getsize(active_path)
if active_size < active_bytes:
    fail(
        active_name,
        f"file is {active_size} bytes but the manifest's last durable size is {active_bytes}; "
        "records the writer committed are gone",
    )

# The active segment is the only file the writer appends to, so it is the only
# one allowed to carry a torn tail. `active.bytes` is a durable lower bound: a
# live server may have written more since the last manifest update.
active_result = read_records(active_path, active_name, active_first, previous, True, active_bytes)
if (
    active_first_time != 0
    and active_result["records"] > 0
    and active_result["first_time"] != active_first_time
):
    fail(
        active_name,
        f"verified first time {active_result['first_time']} disagrees with the manifest {active_first_time}",
    )
active_result["sha256"] = sha256_file(active_path)
active_result["sealed"] = False
verified_segments.append(active_result)

# ------------------------------------------------------------- aggregation

records_total = sum(segment["records"] for segment in verified_segments)
if records_total == 0:
    first_sequence = 0
    last_sequence = 0
else:
    first_sequence = verified_segments[0]["first"]
    last_sequence = verified_segments[-1]["last"]


def merkle_root(digests):
    """Binary Merkle tree over raw segment digests, odd node promoted.

    Leaf = the 32 raw bytes of a segment's SHA-256. Parent = sha256(0x01 ||
    left || right). No leaf is duplicated, so the root commits to the exact
    ordered list of files without a padding convention that could be confused
    with a real leaf.
    """
    level = [bytes.fromhex(digest) for digest in digests]
    if not level:
        return None
    while len(level) > 1:
        next_level = []
        for index in range(0, len(level) - 1, 2):
            next_level.append(hashlib.sha256(b"\x01" + level[index] + level[index + 1]).digest())
        if len(level) % 2 == 1:
            next_level.append(level[-1])
        level = next_level
    return level[0].hex()


segment_digests = [segment["sha256"] for segment in verified_segments]
root_hash = merkle_root(segment_digests)
bundle_root = hashlib.sha256(
    manifest_sha.encode("ascii") + (root_hash or "").encode("ascii")
).hexdigest()

# ------------------------------------------------------------------- bundle

bundle_audit = os.path.join(out_dir, "audit")
os.makedirs(bundle_audit, mode=0o700, exist_ok=True)
shutil.copyfile(manifest_path, os.path.join(bundle_audit, "audit.manifest"))
for segment in verified_segments:
    destination = os.path.join(bundle_audit, segment["name"])
    shutil.copyfile(os.path.join(audit_dir, segment["name"]), destination)
    os.chmod(destination, 0o600)
os.chmod(os.path.join(bundle_audit, "audit.manifest"), 0o600)
os.chmod(bundle_audit, 0o700)

verified = {
    "format": "sonicdb.audit-evidence/1",
    "verification": {
        "result": "pass",
        "scheme": "sha256(prev_bytes || payload_bytes) per record; a record's prev is the previous record's hash",
        "checkpoint_join": "the first retained record names the manifest checkpoint hash as prev",
        "sequence_rule": "contiguous from checkpoint.sequence + 1 through the last retained record",
        "torn_tail": {
            "allowed": "active segment only",
            "found": any(segment["torn_tail"] for segment in verified_segments),
        },
        "payload_fields": [
            "seq",
            "time",
            "user",
            "user_id",
            "roles",
            "tenant",
            "action",
            "target",
            "outcome",
        ],
        "records": records_total,
    },
    "chain": {
        "id": chain_id,
        "checkpoint": {"sequence": checkpoint_sequence, "hash": checkpoint_hash},
        "first_sequence": first_sequence,
        "last_sequence": last_sequence,
        "records": records_total,
    },
    "manifest": {
        "name": "audit.manifest",
        "bytes": len(manifest_bytes),
        "sha256": manifest_sha,
    },
    "segments": [
        {
            "name": segment["name"],
            "sealed": segment["sealed"],
            "first": segment["first"],
            "last": segment["last"],
            "records": segment["records"],
            "bytes": segment["bytes"],
            "file_bytes": segment["file_bytes"],
            "sha256": segment["sha256"],
            "first_time": segment["first_time"],
            "last_time": segment["last_time"],
            "torn_tail": segment["torn_tail"],
        }
        for segment in verified_segments
    ],
    "merkle": {
        "algorithm": "sha256(0x01 || left || right) over segment SHA-256 leaves in chain order; an odd node is promoted",
        "leaves": len(segment_digests),
        "root": root_hash,
        "bundle_root_definition": "sha256(manifest_sha256_hex || merkle_root_hex)",
        "bundle_root": bundle_root,
    },
    "tools": [
        {"name": "scripts/audit-evidence.sh", "version": "1"},
        {"name": "python3", "version": platform.python_version()},
        {"name": "platform", "version": platform.platform()},
    ],
}

evidence_path = os.path.join(out_dir, "evidence.json")
with open(evidence_path, "w", encoding="utf-8", newline="\n") as handle:
    handle.write(json.dumps(verified, indent=2) + "\n")

# -------------------------------------------------------------- EVIDENCE.md


def escape(value):
    return str(value).replace("|", "\\|")


lines = [
    "# Audit evidence bundle",
    "",
    "This bundle is a self-contained copy of one SonicDB audit chain. The",
    "verifier re-read every byte and recomputed every record hash without",
    "using the database binary; it does not trust the server's manifest reader.",
    "",
    f"- **Verification:** pass, {records_total} records",
    f"- **Chain id:** `{escape(chain_id)}`",
    f"- **Sequence range:** {first_sequence} to {last_sequence}",
    f"- **Checkpoint:** sequence {checkpoint_sequence}, hash `{checkpoint_hash}`",
    f"- **Manifest sha256:** `{manifest_sha}`",
    f"- **Merkle root:** `{root_hash or 'n/a (no segments)'}`",
    f"- **Bundle root:** `{bundle_root}`",
    "- **Torn tail:** "
    + (
        "present and tolerated in the active segment"
        if verified["verification"]["torn_tail"]["found"]
        else "none"
    ),
    "",
    "## Segments",
    "",
    "| Segment | Sealed | First | Last | Records | Verified bytes | File bytes | First time (UTC) | Last time (UTC) | SHA-256 |",
    "| --- | --- | ---: | ---: | ---: | ---: | ---: | --- | --- | --- |",
]
for segment in verified_segments:
    lines.append(
        "| `{}` | {} | {} | {} | {} | {} | {} | {} | {} | `{}` |".format(
            escape(segment["name"]),
            "yes" if segment["sealed"] else "no (active)",
            segment["first"],
            segment["last"],
            segment["records"],
            segment["bytes"],
            segment["file_bytes"],
            utc(segment["first_time"]),
            utc(segment["last_time"]),
            segment["sha256"],
        )
    )

lines += [
    "",
    "## What was checked",
    "",
    "- every record line is a JSON object with a string `payload` and 64-hex `prev` and `hash`;",
    "- `sha256(prev || payload)` equals the stored `hash` for every record;",
    "- every record's `prev` equals the previous record's `hash`, and the first",
    "  retained record names the manifest checkpoint hash;",
    "- payload `seq` is contiguous, `time` is a positive integer that never goes",
    "  backwards, and the payload carries every required field;",
    "- each sealed segment's byte length, record count, first/last sequence,",
    "  time range and last hash equal the manifest;",
    "- the active segment carries at least the manifest's durable byte count and",
    "  at most one incomplete final line, which was never acknowledged;",
    "- no segment exists that the manifest does not name.",
    "",
    "`Verified bytes` counts the complete records that passed the chain check.",
    "`File bytes` counts everything on disk, so it also covers a tolerated torn",
    "tail. `SHA-256` is over the whole file, which is the copy in `audit/`;",
    "`sha256sum -c evidence.sha256` therefore checks exactly the bytes an",
    "assessor holds.",
    "",
    "## What this does not prove",
    "",
    "A local manifest is tamper-evident, not tamper-proof. An administrator who",
    "can rewrite the manifest and every segment can rewrite the checkpoint. To",
    "make the chain resist that, ship sealed segments to WORM/object storage and",
    "record the checkpoint hash and this bundle root in a separate system of",
    "record. See `docs/COMPLIANCE.md` for retention and chain of custody.",
    "",
    "## Reproduce",
    "",
    "```sh",
    "sha256sum -c evidence.sha256",
    "python3 -m json.tool evidence.json >/dev/null",
    "```",
    "",
    "Re-running `scripts/audit-evidence.sh` over the copied `audit/` directory",
    "produces a byte-identical `evidence.json` on the same host.",
    "",
]
evidence_md_path = os.path.join(out_dir, "EVIDENCE.md")
with open(evidence_md_path, "w", encoding="utf-8", newline="\n") as handle:
    handle.write("\n".join(lines))

# ---------------------------------------------------------- detached digests

digests = []
for directory, _, files in os.walk(out_dir):
    for name in files:
        path = os.path.join(directory, name)
        relative = os.path.relpath(path, out_dir).replace(os.sep, "/")
        if relative == "evidence.sha256":
            continue
        digests.append((relative, sha256_file(path)))
digests.sort()
for path in (evidence_path, evidence_md_path):
    os.chmod(path, 0o644)
with open(os.path.join(out_dir, "evidence.sha256"), "w", encoding="utf-8", newline="\n") as handle:
    for relative, digest in digests:
        handle.write(f"{digest}  {relative}\n")

print(
    f"audit-evidence: verified {records_total} records in {len(verified_segments)} segment(s), "
    f"chain {chain_id}, sequences {first_sequence}..{last_sequence}"
)
print(f"audit-evidence: merkle root {root_hash or 'n/a'}")
print(f"audit-evidence: bundle -> {out_dir}")
PY
