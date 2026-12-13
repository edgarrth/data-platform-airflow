#!/usr/bin/env bash
set -Eeuo pipefail

# Los archivos se generan por ensayo y no forman parte de la imagen.
keys=/run/secrets
export AIRFLOW__CELERY__BROKER_URL AIRFLOW__CELERY__RESULT_BACKEND
export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN AIRFLOW__API_AUTH__JWT_SECRET
export AIRFLOW__API__SECRET_KEY AIRFLOW__CORE__FERNET_KEY
AIRFLOW__CELERY__BROKER_URL="redis://:$(<"$keys/broker")@redis:6379/0"
AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg2://airflow:$(<"$keys/application")@postgres-airflow:5432/airflow"
AIRFLOW__CELERY__RESULT_BACKEND="db+${AIRFLOW__DATABASE__SQL_ALCHEMY_CONN}"
AIRFLOW__CORE__FERNET_KEY="$(<"$keys/fernet")"
AIRFLOW__API_AUTH__JWT_SECRET="$(<"$keys/jwt")"
AIRFLOW__API__SECRET_KEY="$(<"$keys/api")"
if [[ -f "$keys/sftp_connection" ]]; then
    export AIRFLOW_CONN_SFTP_SOURCE
    AIRFLOW_CONN_SFTP_SOURCE="$(<"$keys/sftp_connection")"
fi
if [[ "${1:-}" == "init" ]]; then
    airflow db migrate
    exec /opt/edep/init/airflow-pools.sh
fi
exec airflow "$@"
