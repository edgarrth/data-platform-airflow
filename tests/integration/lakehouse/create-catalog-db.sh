#!/usr/bin/env bash
set -Eeuo pipefail
export CATALOG_PASSWORD
CATALOG_PASSWORD="$(cat /run/secrets/jdbc)"
psql --username "$POSTGRES_USER" --dbname postgres --set ON_ERROR_STOP=1 <<'SQL'
\getenv password CATALOG_PASSWORD
CREATE ROLE polaris LOGIN PASSWORD :'password' NOSUPERUSER NOCREATEDB NOCREATEROLE;
CREATE DATABASE polaris OWNER polaris;
REVOKE ALL ON DATABASE polaris FROM PUBLIC;
\connect polaris
CREATE SCHEMA IF NOT EXISTS polaris_schema AUTHORIZATION polaris;
ALTER ROLE polaris IN DATABASE polaris SET search_path TO polaris_schema;
SQL
unset CATALOG_PASSWORD
