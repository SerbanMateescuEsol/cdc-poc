#!/usr/bin/env bash
# Host helper — same job as the schema-init Compose service (CI-style registration).
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
export SCHEMA_REGISTRY_URL="${SCHEMA_REGISTRY_URL:-http://localhost:8081}"
export SCHEMA_FILE="${SCHEMA_FILE:-${ROOT}/schemas/CustomerChanged.avsc}"
export SCHEMA_SUBJECT="${SCHEMA_SUBJECT:-canonical.customer.changed-value}"
export SCHEMA_COMPATIBILITY="${SCHEMA_COMPATIBILITY:-BACKWARD}"

exec python3 "${ROOT}/scripts/register-schema.py"
