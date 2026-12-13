#!/usr/bin/env bash
set -Eeuo pipefail

# Este archivo se ejecuta sólo en el contenedor PostgreSQL efímero.
export APP_SECRET
APP_SECRET="$(cat /run/secrets/application)"
psql --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" --set ON_ERROR_STOP=1 <<'SQL'
\getenv password APP_SECRET
CREATE ROLE airflow LOGIN PASSWORD :'password' NOSUPERUSER NOCREATEDB NOCREATEROLE;
REVOKE ALL ON DATABASE airflow FROM PUBLIC;
GRANT CONNECT ON DATABASE airflow TO airflow;
GRANT CREATE, USAGE ON SCHEMA public TO airflow;
SQL
unset APP_SECRET
