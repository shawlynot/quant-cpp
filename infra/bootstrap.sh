#!/usr/bin/env bash
# One-time (and re-runnable) local setup for the compose stack.
#
# Appends any missing generated secrets to .env. Existing values are never
# changed, and nothing secret is printed.
#
# S3 access is open for now: SeaweedFS runs with no identities, so any
# request may read or write any bucket. The collector's S3 key is still
# generated so clients sign requests the same way they would against a
# locked-down store; it is not enforced.
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
env_file="$repo_root/.env"

touch "$env_file"
chmod 600 "$env_file"

ensure_var() {
  local name="$1" bytes="$2"
  if ! grep -qE "^${name}=" "$env_file"; then
    printf '%s=%s\n' "$name" "$(openssl rand -hex "$bytes")" >>"$env_file"
    echo "added $name to .env"
  fi
}

for name in POSTGRES_USER POSTGRES_PASSWORD POSTGRES_DATABASE; do
  grep -qE "^${name}=" "$env_file" || {
    echo "error: $name missing from .env (see .env.example)" >&2
    exit 1
  }
done

ensure_var AIRFLOW_DB_PASSWORD 24
ensure_var AIRFLOW_JWT_SECRET 32
ensure_var COLLECTOR_S3_ACCESS_KEY 10
ensure_var COLLECTOR_S3_SECRET_KEY 24
