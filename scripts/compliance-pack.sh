#!/bin/sh
# Build the SonicDB compliance evidence pack.
#
# The pack is the artefact an assessor reads first: a software bill of
# materials, a licence-policy audit against `deny.toml`, the dependency
# advisory result, optional formatting and lint gates, and an optional audit
# chain evidence bundle, all listed in a checksummed manifest.
#
# Nothing here is a certification. Every step either produces reproducible
# evidence or records, in the summary, that it did not run. A skipped check is
# never reported as a pass.
#
# Usage:
#   scripts/compliance-pack.sh [--out DIR] [--full] [--audit-dir DIR]
#                              [--timestamp] [--force]

set -eu

root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$root"

usage() {
    cat <<'EOF'
Build the compliance evidence pack.

Usage: scripts/compliance-pack.sh [options]

  --out DIR         pack directory (default compliance-pack)
  --full            also run `cargo fmt --check` and
                    `cargo clippy --all-targets -- -D warnings`
  --audit-dir DIR   also verify an audit chain with audit-evidence.sh
  --timestamp       stamp the pack; breaks byte-identical reruns
  --force           replace an existing pack directory
  -h, --help        print this message

Exit status: 0 every check that ran passed, 1 a check failed,
2 usage, 3 an evidence input was unusable.
EOF
}

out="compliance-pack"
full=0
audit_dir=""
timestamp=0
force=0

while [ "$#" -gt 0 ]; do
    case "$1" in
        --out)
            [ "$#" -ge 2 ] || { echo "compliance-pack: --out needs a directory" >&2; exit 2; }
            out=$2
            shift 2
            ;;
        --full)
            full=1
            shift
            ;;
        --audit-dir)
            [ "$#" -ge 2 ] || { echo "compliance-pack: --audit-dir needs a directory" >&2; exit 2; }
            audit_dir=$2
            shift 2
            ;;
        --timestamp)
            timestamp=1
            shift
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
            echo "compliance-pack: unknown argument: $1" >&2
            exit 2
            ;;
    esac
done

case "$out" in
    /*) ;;
    *) out="$root/$out" ;;
esac
if [ -e "$out" ]; then
    if [ "$force" -ne 1 ]; then
        echo "compliance-pack: output exists, pass --force to replace it: $out" >&2
        exit 2
    fi
    rm -rf "$out"
fi
mkdir -p "$out/sbom" "$out/licenses" "$out/advisories" "$out/gates" "$out/inputs"

work=$(mktemp -d "${TMPDIR:-/tmp}/sonicdb-pack.XXXXXX")
trap 'rm -rf "$work"' EXIT INT TERM

# --------------------------------------------------------------- input facts

# A source tree with uncommitted changes still has a HEAD, but an assessor has
# to know that the evidence does not describe a published commit. Record both
# the commit and a dirty flag; never invent a version.
git_rev=$(git rev-parse HEAD 2>/dev/null || echo "unknown")
if git rev-parse --is-inside-work-tree >/dev/null 2>&1; then
    if [ -n "$(git status --porcelain --untracked-files=no 2>/dev/null)" ]; then
        git_dirty=true
    else
        git_dirty=false
    fi
else
    git_dirty=unknown
fi

cargo_version=$(cargo --version 2>/dev/null || echo "unavailable")
rustc_version=$(rustc --version 2>/dev/null || echo "unavailable")
python_version=$(python3 -c 'import platform; print("Python " + platform.python_version())' 2>/dev/null || echo "unavailable")

# These are the inputs whose bytes change the outputs. Hashing them lets an
# assessor prove that a rebuild used the same lockfile and policy file.
sha_of() {
    if [ -f "$1" ]; then
        python3 -c 'import hashlib,sys; print(hashlib.sha256(open(sys.argv[1],"rb").read()).hexdigest())' "$1"
    else
        echo "missing"
    fi
}
lock_sha=$(sha_of Cargo.lock)
deny_sha=$(sha_of deny.toml)

python3 - "$out/inputs/source.json" "$git_rev" "$git_dirty" "$cargo_version" "$rustc_version" "$python_version" "$lock_sha" "$deny_sha" "$timestamp" <<'PY'
import json
import sys
from datetime import datetime, timezone

path, rev, dirty, cargo, rustc, python, lock, deny, stamp = sys.argv[1:10]
document = {
    "format": "sonicdb.compliance-inputs/1",
    "commit": rev,
    "worktree_dirty": dirty == "true" if dirty in ("true", "false") else dirty,
    "toolchain": {"cargo": cargo, "rustc": rustc, "python": python},
    "inputs": {"Cargo.lock": lock, "deny.toml": deny},
    "notes": [
        "worktree_dirty=true means the tree that produced this pack is not the commit named above.",
        "The pack is deterministic only with the same lockfile, policy file, and toolchain.",
    ],
}
if stamp == "1":
    document["generated_at"] = (
        datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")
    )
with open(path, "w", encoding="utf-8", newline="\n") as handle:
    handle.write(json.dumps(document, indent=2, sort_keys=True) + "\n")
PY

# ------------------------------------------------------------------- SBOM

if ! scripts/sbom.sh --out "$out/sbom/sbom.cdx.json" >"$work/sbom.log" 2>&1; then
    cat "$work/sbom.log" >&2
    echo "compliance-pack: the SBOM could not be generated" >&2
    exit 3
fi
cat "$work/sbom.log"

# ---------------------------------------------------------- licence policy

# Pure Python, so the audit runs on a host with no cargo-deny installed. The
# semantics follow cargo-deny: an allow-list of SPDX identifiers, plus
# per-crate `exceptions` entries of the form
#   { crate = "name", allow = ["Apache-2.0 WITH LLVM-exception"] }
# A `WITH` clause is part of the licence identity, so a bare identifier in the
# allow-list does not permit `ident WITH exception`.
python3 - "$out/licenses/licenses.json" "$out/licenses/licenses.txt" <<'PY'
import json
import re
import subprocess
import sys
import tomllib

json_path, text_path = sys.argv[1:3]

with open("deny.toml", "rb") as handle:
    policy = tomllib.load(handle)
policy_licences = policy.get("licenses", {})
allow = set(policy_licences.get("allow", []))
# cargo-deny exception entries are {crate = "x", allow = [...]} tables, keyed
# by crate name. Older files sometimes use `name`; accept both.
exceptions = {}
for entry in policy_licences.get("exceptions", []) or []:
    if not isinstance(entry, dict):
        continue
    crate = entry.get("crate") or entry.get("name")
    if crate:
        exceptions[crate] = set(entry.get("allow", []))

metadata = json.loads(
    subprocess.run(
        ["cargo", "metadata", "--format-version", "1", "--locked", "--offline"],
        check=True,
        capture_output=True,
    ).stdout
)
workspace = set(metadata["workspace_members"])
by_package = {package["id"]: package for package in metadata["packages"]}

# Reverse edges name the workspace member that pulls a denied crate in, so a
# finding is actionable without re-running cargo tree by hand.
dependents = {}
for node in metadata["resolve"]["nodes"]:
    for dependency in node["deps"]:
        dependents.setdefault(dependency["pkg"], set()).add(node["id"])


def dependent_chain(package_id):
    """Workspace members that reach this package, within eight edges."""
    found = set()
    frontier = {package_id}
    for _ in range(8):
        next_frontier = set()
        for current in frontier:
            for parent in dependents.get(current, ()):
                if parent in workspace:
                    found.add(by_package[parent]["name"])
                else:
                    next_frontier.add(parent)
        if not next_frontier:
            break
        frontier = next_frontier
    return sorted(found)


TOKEN = re.compile(r"\(|\)|\bAND\b|\bOR\b|\bWITH\b|[^\s()]+")


class Licences:
    """SPDX expression evaluator over the allow-list."""

    def __init__(self, expression, extra):
        # The deprecated `MIT/Apache-2.0` slash form means OR. It has to be
        # normalised before lexing or it becomes one unknown identifier.
        self.tokens = TOKEN.findall(expression.replace("/", " OR "))
        self.extra = extra
        self.index = 0

    def peek(self):
        return self.tokens[self.index] if self.index < len(self.tokens) else None

    def take(self):
        token = self.peek()
        self.index += 1
        return token

    def parse(self):
        value = self.disjunction()
        if self.peek() is not None:
            raise ValueError("trailing tokens after a complete expression")
        return value

    def disjunction(self):
        value = self.conjunction()
        while self.peek() == "OR":
            self.take()
            right = self.conjunction()
            value = value or right
        return value

    def conjunction(self):
        value = self.atom()
        while self.peek() == "AND":
            self.take()
            right = self.atom()
            value = value and right
        return value

    def atom(self):
        token = self.peek()
        if token == "(":
            self.take()
            value = self.disjunction()
            if self.take() != ")":
                raise ValueError("unbalanced parenthesis")
            return value
        licence = self.take()
        if self.peek() == "WITH":
            self.take()
            exception = self.take()
            # The exception is not optional: `Apache-2.0 WITH LLVM-exception`
            # is a different licence from `Apache-2.0`.
            expression = f"{licence} WITH {exception}"
            return expression in allow or expression in self.extra
        return licence in allow


def merged_allow(name):
    return set(allow) | exceptions.get(name, set())


packages = []
denied = []
needs_exception = []
unparsed = []
for package in metadata["packages"]:
    expression = package.get("license") or ""
    record = {
        "name": package["name"],
        "version": package["version"],
        "declared": expression or None,
        "workspace_member": package["id"] in workspace,
    }
    if not expression:
        # A crate that declares nothing cannot be assessed from metadata. It is
        # a gap, never a pass.
        record["status"] = "unknown"
        record["detail"] = "no licence field; cargo metadata carries no licence text to check"
    else:
        try:
            allowed = Licences(expression, merged_allow(package["name"])).parse()
        except (ValueError, IndexError) as error:
            record["status"] = "unparsed"
            record["detail"] = f"not an SPDX expression ({error}); needs a human decision"
            unparsed.append(f"{package['name']} {package['version']}")
            allowed = None
        if allowed is True:
            record["status"] = "allowed"
        elif allowed is False:
            record["status"] = "denied"
            denied.append(f"{package['name']} {package['version']}")
            reach = dependent_chain(package["id"])
            detail = "not permitted by the deny.toml allow-list"
            if exceptions.get(package["name"]):
                detail += f" (crate exception allows only: {', '.join(sorted(exceptions[package['name']]))})"
            if "WITH" in expression:
                needs_exception.append(f"{package['name']} {package['version']}")
                detail += "; a WITH clause is part of the licence identity and needs its own allow entry"
            if reach:
                detail += "; reachable from " + ", ".join(reach)
            record["detail"] = detail
    packages.append(record)

packages.sort(key=lambda item: (item["name"], item["version"]))
counts = {
    "total": len(packages),
    "allowed": sum(1 for item in packages if item["status"] == "allowed"),
    "denied": sum(1 for item in packages if item["status"] == "denied"),
    "unknown": sum(1 for item in packages if item["status"] == "unknown"),
    "unparsed": sum(1 for item in packages if item["status"] == "unparsed"),
}
summary = {
    "format": "sonicdb.licence-audit/1",
    "policy": {
        "allow": sorted(allow),
        "exceptions": {name: sorted(values) for name, values in sorted(exceptions.items())},
        "source": "deny.toml [licenses]",
    },
    "packages": packages,
    "counts": counts,
    "findings": {
        "denied": sorted(denied),
        "requires_policy_exception": sorted(set(needs_exception)),
        "unparsed": sorted(unparsed),
    },
    "note": (
        "A denied entry means the declared licence is not in the allow-list. "
        "It does not by itself mean the licence is non-free; changing the "
        "policy or the dependency is a reviewed decision, not a script edit."
    ),
}
with open(json_path, "w", encoding="utf-8", newline="\n") as handle:
    handle.write(json.dumps(summary, indent=2, sort_keys=True) + "\n")

lines = ["# name version status declared-licence"]
for item in packages:
    lines.append(
        "{} {} {} {}".format(
            item["name"], item["version"], item["status"], item["declared"] or "NOASSERTION"
        )
    )
with open(text_path, "w", encoding="utf-8", newline="\n") as handle:
    handle.write("\n".join(lines) + "\n")

print(
    f"licences: {counts['allowed']}/{counts['total']} allowed, "
    f"{counts['denied']} denied, {counts['unknown']} unknown, {counts['unparsed']} unparsed"
)
PY

# ------------------------------------------------------ dependency advisories

advisory_status="not-run"
if command -v cargo-audit >/dev/null 2>&1; then
    if cargo audit --json >"$out/advisories/cargo-audit.json" 2>"$work/audit.err"; then
        advisory_status="pass"
    else
        advisory_status="fail"
        sed -n '1,40p' "$work/audit.err" >&2 || true
    fi
else
    cat >"$out/advisories/NOT-RUN.txt" <<'EOF'
cargo audit is not installed on this host.

This is not a pass. The dependency advisory check did not run, so this pack
contains no evidence that the locked dependency graph is free of known
vulnerabilities.

Install it and rebuild the pack:

    cargo install cargo-audit --locked
    scripts/compliance-pack.sh --force
EOF
fi
printf 'advisories: %s\n' "$advisory_status"

# ------------------------------------------------------------------- gates

fmt_status="not-run"
clippy_status="not-run"
if [ "$full" -eq 1 ]; then
    fmt_status="pass"
    if ! cargo fmt --all --check >"$out/gates/fmt.txt" 2>&1; then
        fmt_status="fail"
    fi
    # Clippy output is kept as a log and only its status reaches the summary:
    # diagnostics are large and their wording changes between compiler
    # releases, which would make the summary nondeterministic.
    clippy_status="pass"
    if ! cargo clippy --workspace --all-targets --locked -- -D warnings >"$out/gates/clippy.txt" 2>&1; then
        clippy_status="fail"
    fi
    printf 'gates: fmt %s, clippy %s\n' "$fmt_status" "$clippy_status"
else
    printf 'gates: not run (pass --full)\n'
fi

# ------------------------------------------------------------ audit evidence

audit_status="not-run"
if [ -n "$audit_dir" ]; then
    if scripts/audit-evidence.sh --audit-dir "$audit_dir" --out "$out/audit" --force; then
        audit_status="pass"
    else
        audit_status="fail"
    fi
    printf 'audit evidence: %s\n' "$audit_status"
else
    printf 'audit evidence: not run (pass --audit-dir)\n'
fi

# --------------------------------------------------------------- summary

python3 - "$out" "$advisory_status" "$fmt_status" "$clippy_status" "$audit_status" "$full" "$timestamp" "$git_rev" "$git_dirty" <<'PY'
import json
import os
import sys

out, advisory, fmt, clippy, audit, full, stamp, commit, dirty = sys.argv[1:10]

with open(os.path.join(out, "licenses", "licenses.json"), encoding="utf-8") as handle:
    licences = json.load(handle)
with open(os.path.join(out, "sbom", "sbom.cdx.json"), encoding="utf-8") as handle:
    sbom = json.load(handle)

counts = licences["counts"]
denied = licences["findings"]["denied"]
needs_exception = licences["findings"]["requires_policy_exception"]
unparsed = licences["findings"]["unparsed"]

# Each control is one row an assessor can check without reading the scripts.
# `status` is one of: pass, fail, evidence-missing, external.
controls = []


def control(identifier, name, status, evidence, note):
    controls.append(
        {
            "id": identifier,
            "control": name,
            "status": status,
            "evidence": evidence,
            "note": note,
        }
    )


licence_ok = not denied and not needs_exception and not unparsed and counts["unknown"] == 0
licence_note = f"{counts['allowed']}/{counts['total']} allowed"
if not licence_ok:
    findings = sorted(set(denied) | set(needs_exception) | set(unparsed))
    licence_note = "; ".join(findings) if findings else f"{counts['unknown']} with no declared licence"

control(
    "DEP-01",
    "Software bill of materials",
    "pass" if len(sbom["components"]) > 0 else "fail",
    "sbom/sbom.cdx.json, sbom/sbom.txt, sbom/sbom.sha256",
    f"{len(sbom['components'])} CycloneDX 1.5 components with scope and dependency edges",
)
control(
    "DEP-02",
    "Licence policy (deny.toml allow-list)",
    "pass" if licence_ok else "fail",
    "licenses/licenses.json, licenses/licenses.txt",
    licence_note,
)
control(
    "DEP-03",
    "Dependency advisories (RustSec)",
    {"pass": "pass", "fail": "fail", "not-run": "evidence-missing"}[advisory],
    "advisories/cargo-audit.json" if advisory != "not-run" else "advisories/NOT-RUN.txt",
    {
        "pass": "cargo audit reported no vulnerability",
        "fail": "cargo audit reported at least one finding",
        "not-run": "cargo audit is not installed; this is not a pass",
    }[advisory],
)
control(
    "DEV-01",
    "Formatting gate",
    {"pass": "pass", "fail": "fail", "not-run": "evidence-missing"}[fmt],
    "gates/fmt.txt" if full == "1" else "not requested",
    "cargo fmt --all --check" if full == "1" else "not run; rerun with --full",
)
control(
    "DEV-02",
    "Lint gate",
    {"pass": "pass", "fail": "fail", "not-run": "evidence-missing"}[clippy],
    "gates/clippy.txt" if full == "1" else "not requested",
    "cargo clippy --workspace --all-targets -- -D warnings"
    if full == "1"
    else "not run; rerun with --full",
)
control(
    "LOG-01",
    "Audit chain integrity",
    {"pass": "pass", "fail": "fail", "not-run": "evidence-missing"}[audit],
    "audit/evidence.json, audit/EVIDENCE.md, audit/evidence.sha256"
    if audit != "not-run"
    else "not requested",
    "independent recomputation of sha256(prev || payload) over every record"
    if audit != "not-run"
    else "not run; rerun with --audit-dir DIR",
)
control(
    "GOV-01",
    "Independent penetration test",
    "external",
    "docs/ASSESSMENT.md",
    "the executable procedure is in scope; the independent test is not performed by this pack",
)
control(
    "GOV-02",
    "ISO/IEC 27001 or SOC 2 certification",
    "external",
    "docs/COMPLIANCE.md",
    "the control mapping is in scope; an issued certificate is not",
)

statuses = [row["status"] for row in controls]
if "fail" in statuses:
    overall = "fail"
elif "evidence-missing" in statuses:
    overall = "partial"
else:
    overall = "pass"

summary = {
    "format": "sonicdb.compliance-pack/1",
    "overall": overall,
    "commit": commit,
    "worktree_dirty": dirty == "true" if dirty in ("true", "false") else dirty,
    "controls": controls,
    "counts": {
        "pass": statuses.count("pass"),
        "fail": statuses.count("fail"),
        "evidence_missing": statuses.count("evidence-missing"),
        "external": statuses.count("external"),
    },
}
with open(os.path.join(out, "SUMMARY.json"), "w", encoding="utf-8", newline="\n") as handle:
    handle.write(json.dumps(summary, indent=2, sort_keys=True) + "\n")

glyph = {"pass": "pass", "fail": "FAIL", "evidence-missing": "no evidence", "external": "external"}
lines = [
    "# Compliance pack summary",
    "",
    "This pack is a **self-assessment and evidence bundle**. It is not an",
    "independent audit, a penetration test, or a certification. See",
    "`docs/COMPLIANCE.md` for the control mapping and `docs/ASSESSMENT.md` for",
    "the procedure an external assessor runs.",
    "",
    f"- **Overall:** {overall}",
    f"- **Commit:** `{commit}`"
    + ("" if dirty != "true" else " (worktree has uncommitted changes)"),
    f"- **SBOM components:** {len(sbom['components'])}",
    "",
    "| ID | Control | Status | Evidence | Note |",
    "| --- | --- | --- | --- | --- |",
]
for row in controls:
    lines.append(
        "| {} | {} | {} | `{}` | {} |".format(
            row["id"],
            row["control"],
            glyph[row["status"]],
            row["evidence"],
            row["note"].replace("|", "\\|"),
        )
    )

lines += [
    "",
    "## What each status means",
    "",
    "- **pass** — the check ran on this host and found nothing to report.",
    "- **FAIL** — the check ran and found a finding. The finding is named above.",
    "- **no evidence** — the check did not run (tool absent or flag omitted).",
    "  This is never counted as a pass.",
    "- **external** — the control cannot be satisfied by this repository. An",
    "  independent firm or a certification body has to issue it.",
    "",
    "## Verify this pack",
    "",
    "```sh",
    "python3 -m json.tool MANIFEST.json >/dev/null",
    "python3 -m json.tool SUMMARY.json >/dev/null",
    "cd sbom && sha256sum -c sbom.sha256",
    "```",
    "",
    "`MANIFEST.json` lists every file in the pack with its SHA-256 and size.",
    "Verify the manifest itself against the value your release process recorded:",
    "a manifest cannot vouch for its own bytes.",
    "",
]
with open(os.path.join(out, "SUMMARY.md"), "w", encoding="utf-8", newline="\n") as handle:
    handle.write("\n".join(lines))

stamp_line = ""
if stamp == "1":
    from datetime import datetime, timezone

    stamp_line = (
        "\nThis pack was stamped at "
        + datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")
        + "; stamped packs are not byte-identical across runs.\n"
    )

reproduce = f"""# Reproduce this compliance pack

Every command below is offline. The only optional network use is `cargo audit`,
which reads the RustSec advisory database.

## Exact commands

```sh
# 1. Identify the tree.
git rev-parse HEAD
git status --porcelain

# 2. Tool versions used for this pack.
cargo --version
rustc --version
python3 --version

# 3. Rebuild the whole pack in one step.
scripts/compliance-pack.sh --force

# 4. With the code gates and an audit chain.
scripts/compliance-pack.sh --force --full --audit-dir /var/lib/sonic/data

# 5. Individually, if you want to inspect a step.
scripts/sbom.sh --out /tmp/sbom/sbom.cdx.json
scripts/audit-evidence.sh --audit-dir /var/lib/sonic/data --out /tmp/evidence
cargo metadata --format-version 1 --locked --offline
```

## Determinism

With the same `Cargo.lock`, the same `deny.toml`, the same toolchain and no
`--timestamp`, two runs produce byte-identical `sbom/`, `licenses/`,
`inputs/source.json` and `SUMMARY.md`. `advisories/` changes whenever the
RustSec database changes and `gates/` changes with the source tree; those are
inputs, not outputs. `MANIFEST.json` is byte-identical only when every file it
lists is.

## What is deliberately not reproducible

- `advisories/cargo-audit.json` depends on the advisory-database snapshot.
- `audit/` depends on the deployment's audit directory.
- Anything under `--timestamp`.

## Verify

```sh
python3 -m json.tool MANIFEST.json >/dev/null
python3 -c 'import hashlib,json,os; m=json.load(open("MANIFEST.json")); bad=[f["path"] for f in m["files"] if hashlib.sha256(open(f["path"],"rb").read()).hexdigest()!=f["sha256"] or os.path.getsize(f["path"])!=f["size"]]; print("manifest OK" if not bad else "MISMATCH: "+", ".join(bad)); raise SystemExit(1 if bad else 0)'
```
{stamp_line}"""
with open(os.path.join(out, "REPRODUCE.md"), "w", encoding="utf-8", newline="\n") as handle:
    handle.write(reproduce)
PY

# --------------------------------------------------------------- MANIFEST

python3 - "$out" <<'PY'
import hashlib
import json
import os
import sys

out = sys.argv[1]
files = []
for directory, _, names in os.walk(out):
    for name in names:
        path = os.path.join(directory, name)
        relative = os.path.relpath(path, out).replace(os.sep, "/")
        if relative == "MANIFEST.json":
            continue
        digest = hashlib.sha256()
        with open(path, "rb") as handle:
            for block in iter(lambda: handle.read(1 << 20), b""):
                digest.update(block)
        files.append(
            {"path": relative, "sha256": digest.hexdigest(), "size": os.path.getsize(path)}
        )
files.sort(key=lambda entry: entry["path"])
manifest = {
    "format": "sonicdb.compliance-manifest/1",
    "root": ".",
    "file_count": len(files),
    "total_bytes": sum(entry["size"] for entry in files),
    "files": files,
    "note": "A manifest cannot vouch for its own bytes. Record its SHA-256 in the release or ticketing system that consumes this pack.",
}
with open(os.path.join(out, "MANIFEST.json"), "w", encoding="utf-8", newline="\n") as handle:
    handle.write(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
print(f"compliance-pack: {len(files)} files, {manifest['total_bytes']} bytes -> {out}")
PY

# The exit status follows the checks that ran. A missing tool is reported as
# missing evidence, not as a failure of the code; a failed check is a failure.
python3 - "$out/SUMMARY.json" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as handle:
    summary = json.load(handle)
failing = [row["id"] for row in summary["controls"] if row["status"] == "fail"]
missing = [row["id"] for row in summary["controls"] if row["status"] == "evidence-missing"]
external = [row["id"] for row in summary["controls"] if row["status"] == "external"]
print(f"compliance-pack: overall {summary['overall']}")
if failing:
    print("compliance-pack: failed controls: " + ", ".join(failing), file=sys.stderr)
if missing:
    print("compliance-pack: no evidence for: " + ", ".join(missing) + " (not a pass)", file=sys.stderr)
if external:
    print("compliance-pack: external controls: " + ", ".join(external), file=sys.stderr)
sys.exit(1 if failing else 0)
PY
