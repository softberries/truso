#!/usr/bin/env bash
# Generate src/generated/openapi.d.ts from the gateway's OpenAPI document (sdks/openapi.json).
# Usage: scripts/generate.sh [output file]
set -euo pipefail

package="$(cd "$(dirname "$0")/.." && pwd)"
output="${1:-$package/src/generated/openapi.d.ts}"
# The caller's relative path is relative to where they are, not to the package.
[[ "$output" = /* ]] || output="$PWD/$output"
cd "$package"

# The installed, pinned generator: no network, and no timestamp in what it writes.
node_modules/.bin/openapi-typescript ../openapi.json --output "$output"
