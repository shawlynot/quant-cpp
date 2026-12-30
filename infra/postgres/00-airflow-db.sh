#!/usr/bin/env bash
# Runs once, on first start of an empty Postgres volume.
# Airflow's metadata lives in its own database and role, separate from the
# CVP database that holds security_master.
set -euo pipefail

psql -v ON_ERROR_STOP=1 \
  --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
  -v airflow_pw="$AIRFLOW_DB_PASSWORD" <<'SQL'
CREATE ROLE airflow LOGIN PASSWORD :'airflow_pw';
CREATE DATABASE airflow OWNER airflow;
SQL
