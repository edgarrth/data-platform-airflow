#!/usr/bin/env bash
set -Eeuo pipefail
export OM_PASSWORD
OM_PASSWORD=$(< /run/secrets/om_db)
psql --set ON_ERROR_STOP=1 --username postgres --dbname postgres <<'SQL'
\getenv db_password OM_PASSWORD
CREATE ROLE openmetadata_user LOGIN PASSWORD :'db_password';
CREATE DATABASE openmetadata_db OWNER openmetadata_user;
REVOKE ALL ON DATABASE openmetadata_db FROM PUBLIC;
SQL
unset OM_PASSWORD
