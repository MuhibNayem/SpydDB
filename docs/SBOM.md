# Software bill of materials

`scripts/sbom.sh` produces a CycloneDX 1.5 inventory of the locked dependency
graph. It reads `Cargo.lock` through `cargo metadata --locked --offline`; it
does not fetch anything, run a compiler, or read the network.

## What the SBOM contains

`sbom.cdx.json` has one component for every package cargo resolved: all seven
workspace crates and every third-party crate, including the dev and build
dependencies that the lockfile pins but the shipped binary does not link.

Each component carries:

| Field | Meaning |
|---|---|
| `bom-ref`, `purl` | `pkg:cargo/<name>@<version>`, the package URL for this exact version |
| `name`, `version` | From `Cargo.lock`; the version is the resolved one, not a requirement |
| `scope` | `required` for the closure of normal dependency edges from the workspace members, `optional` for anything reachable only through dev or build edges |
| `licenses` | The crate's declared licence. An SPDX expression is written as `expression`; the deprecated slash form (`MIT/Apache-2.0`) and free text are written as a licence `name` rather than guessed into an expression; a crate that declares nothing is `NOASSERTION` |
| `properties` | `sonicdb:source` (`workspace`, `crates.io`, `git`, `other`), `sonicdb:license-declared`, `sonicdb:workspace-member`, and `sonicdb:license-status=unknown` when no licence is declared |

`dependencies` holds the resolved graph as `{ref, dependsOn[]}` edges with
every list sorted. `metadata.component` names the workspace, and
`metadata.properties` records the inventory source and package count.

Scope is a build fact, not a policy claim. A crate that is only a dev
dependency is still an inventory item, because a compromised test dependency
can compromise a release machine.

## Regenerate

```sh
scripts/sbom.sh                        # target/compliance/sbom.cdx.json
scripts/sbom.sh --out dist/sbom.cdx.json
scripts/sbom.sh --metadata saved-metadata.json   # reproduce a past run
```

The script writes three files beside the chosen `--out`:

| File | Content |
|---|---|
| `sbom.cdx.json` | CycloneDX 1.5 JSON |
| `sbom.txt` | Flat, sorted `name version license` inventory for a diff or a grep |
| `sbom.sha256` | `sha256sum -c` compatible digests of the other two |

It re-parses the JSON with `python3 -m json.tool` and exits non-zero if the
document is invalid, so a malformed SBOM is never published.

## Determinism

Two runs over the same `Cargo.lock` and the same toolchain produce
byte-identical `sbom.cdx.json` and `sbom.txt`. Everything is sorted: components
by `(name, version, bom-ref)`, dependency entries by `ref`, `dependsOn` and the
flat inventory lexicographically.

There is no timestamp in the document. `--timestamp` adds
`metadata.timestamp`, which is the one field that would otherwise differ
between runs, so a released SBOM should not use it. Nothing else records the
time, the host, or the working directory.

The lockfile hash that a consumer should record alongside the SBOM is
`sha256(Cargo.lock)`; `scripts/compliance-pack.sh` writes it into
`inputs/source.json`.

## Verify

```sh
cd target/compliance
sha256sum -c sbom.sha256
python3 -m json.tool sbom.cdx.json >/dev/null
```

A checksum only proves the file did not change after it was written. To prove
the SBOM describes the tree in front of you, regenerate it and compare:

```sh
scripts/sbom.sh --out /tmp/sbom-check/sbom.cdx.json
diff /tmp/sbom-check/sbom.cdx.json target/compliance/sbom.cdx.json
```

## Attach to a release

1. Regenerate on the release commit, without `--timestamp`.
2. Record `git rev-parse HEAD`, `sha256(Cargo.lock)` and `sha256(sbom.cdx.json)`
   in the release record.
3. Upload `sbom.cdx.json`, `sbom.txt` and `sbom.sha256` as release assets, or
   attach them to the container image as an attestation
   (`sbom.cdx.json` next to the image digest).
4. Have the consumer re-verify the digest from step 2 before trusting the
   component list.

The SBOM is evidence of what was resolved, not proof that the build was
reproducible, that no vulnerability exists, or that a licence is acceptable.
Licence policy is checked separately by `scripts/compliance-pack.sh` against
`deny.toml`; advisories are checked by `cargo audit` when it is installed.
See [COMPLIANCE.md](./COMPLIANCE.md) for the control mapping.
