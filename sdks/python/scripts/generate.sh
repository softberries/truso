#!/usr/bin/env bash
# Generate src/truso/_models.py from the gateway's OpenAPI document (sdks/openapi.json).
# Usage: scripts/generate.sh [output file]
set -euo pipefail

package="$(cd "$(dirname "$0")/.." && pwd)"
output="${1:-$package/src/truso/_models.py}"
# The caller's relative path is relative to where they are, not to the package.
[[ "$output" = /* ]] || output="$PWD/$output"
cd "$package"

# The generator's formatter reads the line length from the pyproject.toml nearest to the
# output file. Generate beside one of our own, so the bytes do not depend on the destination.
work="$(mktemp -d)"
trap 'rm -f "$work/_models.py" "$work/pyproject.toml"; rmdir "$work"' EXIT
printf '[tool.datamodel-codegen]\nbuiltin-format-line-length = 100\n' >"$work/pyproject.toml"

uv run --frozen datamodel-codegen \
    --input ../openapi.json \
    --input-file-type openapi \
    --output-model-type pydantic_v2.BaseModel \
    --target-python-version 3.10 \
    --base-class truso._base.RedactedModel \
    --custom-template-dir scripts/templates \
    --use-subclass-enum \
    --formatters builtin \
    --disable-timestamp \
    --encoding utf-8 \
    --output "$work/_models.py"

cp "$work/_models.py" "$output"
