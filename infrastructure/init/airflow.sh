#!/usr/bin/env bash
set -Eeuo pipefail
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
for name in HTTP_CUSTOMER_FX PG_PLATFORM_CONTROL PG_SOURCE OBJECT_STORAGE SFTP_SETTLEMENTS; do
    if [[ -f "$keys/$name" ]]; then
        export "AIRFLOW_CONN_$name=$(<"$keys/$name")"
    fi
done
if [[ -r "$keys/kafka_reader" ]]; then
    export AIRFLOW_CONN_KAFKA_PIPELINE
    AIRFLOW_CONN_KAFKA_PIPELINE=$(python -c 'import json,pathlib
import os
print(json.dumps(dict(conn_type="kafka",extra={"bootstrap.servers":os.getenv("EDEP_KAFKA","kafka:9092"),"group.id":"edep-airflow-p31","enable.auto.commit":False,"auto.offset.reset":"earliest","security.protocol":"SASL_PLAINTEXT","sasl.mechanism":"PLAIN","sasl.username":"reader","sasl.password":pathlib.Path("/run/secrets/kafka_reader").read_text()})))')
fi
if [[ -r "$keys/mongo_poll" ]]; then
    export AIRFLOW_CONN_MONGO_SOURCE
    AIRFLOW_CONN_MONGO_SOURCE="mongodb://source_poll:$(<"$keys/mongo_poll")@mongo-source:27017/source_disputes"
fi
if [[ "$1" == "init" ]]; then
    airflow db migrate
    if ! airflow users list -o json | python -c 'import json,sys; sys.exit(not any(x["username"]=="admin" for x in json.load(sys.stdin)))'; then
        airflow users create --username admin --firstname Lab --lastname Admin --role Admin --email admin@lab.invalid --password "$(<"$keys/airflow_admin")"
    fi
    if ! airflow users list -o json | python -c 'import json,sys; sys.exit(not any(x["username"]=="observer" for x in json.load(sys.stdin)))'; then
        airflow users create --username observer --firstname Mesh --lastname Observer --role Viewer --email observer@lab.invalid --password "$(<"$keys/airflow_observer")"
    fi
    exec bash /opt/edep/init/airflow-pools.sh
fi
exec airflow "$@"
