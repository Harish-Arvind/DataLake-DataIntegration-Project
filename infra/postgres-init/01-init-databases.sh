#!/bin/bash
# Runs once, on first container startup (empty data directory).
# The postgres image already created $POSTGRES_DB (airflow_meta). Here we
# additionally create the curated-zone database and its schema.
set -euo pipefail

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "postgres" <<-SQL
    SELECT 'CREATE DATABASE "${CURATED_DB_NAME}"'
    WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = '${CURATED_DB_NAME}')\gexec
SQL

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$CURATED_DB_NAME" \
    -f /docker-entrypoint-initdb.d/02-curated-schema.sql
