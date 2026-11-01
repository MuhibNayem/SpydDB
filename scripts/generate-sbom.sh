#!/bin/sh
# Generate a compact SPDX 2.3 package inventory from the locked workspace.
set -eu
root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$root"
cargo metadata --locked --format-version 1 > target/sonicdb-cargo-metadata.json
jq '
  {
    spdxVersion: "SPDX-2.3",
    dataLicense: "CC0-1.0",
    SPDXID: "SPDXRef-DOCUMENT",
    name: "SonicDB workspace",
    documentNamespace: "https://sonicdb.invalid/spdx/workspace",
    creationInfo: {created: (now | todate), creators: ["Tool: scripts/generate-sbom.sh"]},
    packages: [
      .packages[]
      | {
          SPDXID: ("SPDXRef-Package-" + (.name | gsub("[^A-Za-z0-9.-]"; "-")) + "-" + .version),
          name: .name,
          versionInfo: .version,
          downloadLocation: "NOASSERTION",
          filesAnalyzed: false,
          licenseConcluded: (.license // "NOASSERTION"),
          licenseDeclared: (.license // "NOASSERTION"),
          externalRefs: [
            {
              referenceCategory: "PACKAGE-MANAGER",
              referenceType: "purl",
              referenceLocator: ("pkg:cargo/" + .name + "@" + .version)
            }
          ]
        }
    ]
  }
' target/sonicdb-cargo-metadata.json > target/sonicdb.spdx.json
printf 'Wrote %s\n' "$root/target/sonicdb.spdx.json"
