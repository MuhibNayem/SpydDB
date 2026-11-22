#!/bin/sh
# Generate a deterministic CycloneDX 1.5 software bill of materials.
#
# The inventory is derived only from the dependency resolution that
# `Cargo.lock` pins, read through `cargo metadata`. Nothing is downloaded and
# no compiler runs, so the SBOM can be produced on an air-gapped host that has
# the locked crates in its cargo cache.
#
# Outputs, written beside --out:
#   sbom.cdx.json   CycloneDX 1.5 JSON
#   sbom.txt        flat `name version license` inventory, sorted
#   sbom.sha256     `sha256sum -c` compatible checksums of the two files
#
# The JSON is byte-identical for identical metadata. There is no timestamp
# unless --timestamp is passed, because a timestamp is the one field that
# would make two runs over the same tree differ.
#
# Usage: scripts/sbom.sh [--out FILE] [--timestamp] [--metadata FILE]

set -eu

root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$root"

usage() {
    cat <<'EOF'
Generate a deterministic CycloneDX 1.5 SBOM from the locked dependency graph.

Usage: scripts/sbom.sh [options]

  --out FILE        CycloneDX JSON path (default target/compliance/sbom.cdx.json)
  --timestamp       add metadata.timestamp; breaks byte-identical reruns
  --metadata FILE   read an existing `cargo metadata` document instead of
                    invoking cargo (used to reproduce a past SBOM)
  -h, --help        print this message
EOF
}

out="target/compliance/sbom.cdx.json"
metadata_file=""
timestamp=0
temporary_metadata=0

while [ "$#" -gt 0 ]; do
    case "$1" in
        --out)
            [ "$#" -ge 2 ] || { echo "sbom: --out needs a file path" >&2; exit 2; }
            out=$2
            shift 2
            ;;
        --timestamp)
            timestamp=1
            shift
            ;;
        --metadata)
            [ "$#" -ge 2 ] || { echo "sbom: --metadata needs a file path" >&2; exit 2; }
            metadata_file=$2
            shift 2
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            echo "sbom: unknown argument: $1" >&2
            exit 2
            ;;
    esac
done

case "$out" in
    /*) ;;
    *) out="$root/$out" ;;
esac
out_dir=$(dirname "$out")
mkdir -p "$out_dir"

cleanup() {
    [ -z "${tmp_json:-}" ] || rm -f "$tmp_json"
    [ -z "${tmp_txt:-}" ] || rm -f "$tmp_txt"
    [ -z "${tmp_sha:-}" ] || rm -f "$tmp_sha"
    [ "$temporary_metadata" -eq 0 ] || [ -z "${metadata_file:-}" ] || rm -f "$metadata_file"
}
trap cleanup EXIT INT TERM

if [ -z "$metadata_file" ]; then
    metadata_file=$(mktemp "${TMPDIR:-/tmp}/sonicdb-metadata.XXXXXX")
    temporary_metadata=1
    # --locked refuses to invent a resolution the lockfile does not contain;
    # --offline refuses to touch the network. A stale lockfile is an error,
    # because an SBOM of a different resolution is worse than no SBOM.
    if ! cargo metadata --format-version 1 --locked --offline >"$metadata_file" 2>"$metadata_file.err"; then
        echo "sbom: cargo metadata failed; the SBOM must describe the locked resolution" >&2
        cat "$metadata_file.err" >&2
        rm -f "$metadata_file.err"
        exit 1
    fi
    rm -f "$metadata_file.err"
else
    case "$metadata_file" in
        /*) ;;
        *) metadata_file="$root/$metadata_file" ;;
    esac
    if [ ! -r "$metadata_file" ]; then
        echo "sbom: cannot read metadata file: $metadata_file" >&2
        exit 2
    fi
fi

tmp_json="$out_dir/.sbom.cdx.json.$$"
tmp_txt="$out_dir/.sbom.txt.$$"
tmp_sha="$out_dir/.sbom.sha256.$$"
txt="$out_dir/sbom.txt"

python3 - "$metadata_file" "$tmp_json" "$tmp_txt" "$timestamp" <<'PY'
import json
import re
import sys
from datetime import datetime, timezone

metadata_path, json_path, text_path, timestamp_flag = sys.argv[1:5]
with open(metadata_path, "rb") as handle:
    metadata = json.load(handle)

packages = metadata["packages"]
workspace = set(metadata["workspace_members"])
nodes = {node["id"]: node for node in metadata["resolve"]["nodes"]}

# purl segments keep the characters the cargo ecosystem uses verbatim (the `_`
# in crate names and the `+` in versions such as 0.11.1+wasi-snapshot-preview1)
# and percent-encode everything else, so the reference stays a valid URL.
UNRESERVED = set("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789._~+-")
HEX = "0123456789ABCDEF"


def encode(value):
    out = []
    for byte in value.encode("utf-8"):
        character = chr(byte)
        if character in UNRESERVED:
            out.append(character)
        else:
            out.append("%" + HEX[byte >> 4] + HEX[byte & 0xF])
    return "".join(out)


def purl(package):
    return "pkg:cargo/" + encode(package["name"]) + "@" + encode(package["version"])


def source_of(package):
    source = package.get("source")
    if source is None:
        return "workspace"
    if source.startswith("registry+"):
        return "crates.io"
    if source.startswith("git+"):
        return "git"
    return "other"


# Scope: "required" is the closure of normal dependency edges from the
# workspace members, which is what a normal build compiles. Dev and build
# edges are not shipped, so a package reachable only through them is
# "optional" even though the lockfile pins it.
required = set()
queue = [node for node in workspace if node in nodes]
seen = set(queue)
while queue:
    current = queue.pop()
    required.add(current)
    node = nodes.get(current)
    if node is None:
        continue
    for dependency in node["deps"]:
        kinds = dependency.get("dep_kinds") or [{"kind": None, "target": None}]
        if not any(kind.get("kind") is None for kind in kinds):
            continue
        target = dependency["pkg"]
        if target in seen:
            continue
        seen.add(target)
        queue.append(target)

# A declared license is an SPDX expression only if it is plain identifiers
# joined by the operators. The deprecated `MIT/Apache-2.0` slash form and
# free-text strings are carried as a licence name instead of being guessed
# into an expression; a crate that declares nothing is NOASSERTION, never a
# guessed licence.
SPDX_EXPRESSION = re.compile(
    r"^[A-Za-z0-9.+\-]+( (?:AND|OR|WITH) [A-Za-z0-9.+\-]+)*$"
)

components = []
for package in packages:
    ref = purl(package)
    declared = package.get("license")
    entry = {
        "type": "library",
        "bom-ref": ref,
        "name": package["name"],
        "version": package["version"],
        "purl": ref,
        "scope": "required" if package["id"] in required else "optional",
    }
    if declared and SPDX_EXPRESSION.match(declared):
        entry["licenses"] = [{"expression": declared}]
    elif declared:
        entry["licenses"] = [{"license": {"name": declared}}]
    else:
        entry["licenses"] = [{"license": {"name": "NOASSERTION"}}]
    properties = [
        {"name": "sonicdb:source", "value": source_of(package)},
        {"name": "sonicdb:license-declared", "value": declared or "NOASSERTION"},
        {
            "name": "sonicdb:workspace-member",
            "value": "true" if package["id"] in workspace else "false",
        },
    ]
    if not declared:
        properties.append({"name": "sonicdb:license-status", "value": "unknown"})
    entry["properties"] = properties
    components.append(entry)

components.sort(key=lambda component: (component["name"], component["version"], component["bom-ref"]))

refs = {package["id"]: purl(package) for package in packages}
dependencies = []
for package in packages:
    node = nodes.get(package["id"])
    depends_on = set()
    if node is not None:
        for dependency in node["deps"]:
            target = dependency["pkg"]
            if target in refs:
                depends_on.add(refs[target])
    dependencies.append({"ref": refs[package["id"]], "dependsOn": sorted(depends_on)})
dependencies.sort(key=lambda entry: entry["ref"])

versions = sorted({package["version"] for package in packages if package["id"] in workspace})
document = {
    "bomFormat": "CycloneDX",
    "specVersion": "1.5",
    "version": 1,
    "metadata": {
        "tools": {
            "components": [
                {"type": "application", "name": "scripts/sbom.sh", "version": "1"}
            ]
        },
        "component": {
            "type": "application",
            "bom-ref": "sonicdb-workspace",
            "name": "SonicDB",
            "version": versions[0] if len(versions) == 1 else "workspace",
        },
        "properties": [
            {
                "name": "sonicdb:inventory-source",
                "value": "Cargo.lock resolved by cargo metadata --locked --offline",
            },
            {"name": "sonicdb:package-count", "value": str(len(components))},
        ],
    },
    "components": components,
    "dependencies": dependencies,
}
if timestamp_flag == "1":
    document["metadata"]["timestamp"] = (
        datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")
    )

with open(json_path, "w", encoding="utf-8", newline="\n") as handle:
    handle.write(json.dumps(document, indent=2, ensure_ascii=True) + "\n")

lines = sorted(
    f"{package['name']} {package['version']} {package.get('license') or 'UNKNOWN'}"
    for package in packages
)
with open(text_path, "w", encoding="utf-8", newline="\n") as handle:
    handle.write("\n".join(lines) + "\n")
PY

# Re-parse the document with a second, independent invocation. A
# syntactically invalid SBOM must never be published.
if ! python3 -m json.tool "$tmp_json" >/dev/null; then
    echo "sbom: generated JSON is invalid" >&2
    exit 1
fi

mv "$tmp_json" "$out"
mv "$tmp_txt" "$txt"

python3 - "$out" "$txt" "$tmp_sha" <<'PY'
import hashlib
import os
import sys

json_path, text_path, checksum_path = sys.argv[1:4]
lines = []
for path in (json_path, text_path):
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            digest.update(block)
    lines.append(f"{digest.hexdigest()}  {os.path.basename(path)}")
with open(checksum_path, "w", encoding="utf-8", newline="\n") as handle:
    handle.write("\n".join(sorted(lines)) + "\n")
PY
mv "$tmp_sha" "$out_dir/sbom.sha256"

packages=$(python3 -c 'import json,sys; print(len(json.load(open(sys.argv[1]))["components"]))' "$out")
printf 'sbom: %s packages -> %s\n' "$packages" "$out"
printf 'sbom: inventory -> %s\n' "$txt"
printf 'sbom: checksums -> %s\n' "$out_dir/sbom.sha256"
