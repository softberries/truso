#!/bin/sh
# Checks the committed OpenAPI document with an external validator.
# Needs `uv`; the validator is fetched from PyPI. Exit 0 only if valid.
set -eu

here=$(cd "$(dirname "$0")" && pwd)

exec uvx --from 'openapi-spec-validator==0.9.0' openapi-spec-validator \
    --schema 3.1 --validation-errors all --subschema-errors all \
    "$here/openapi.json"
