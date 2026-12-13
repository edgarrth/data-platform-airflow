#!/usr/bin/env bash
set -Eeuo pipefail
for name in HTTP_CUSTOMER_FX PG_PLATFORM_CONTROL PG_SOURCE OBJECT_STORAGE SFTP_SETTLEMENTS; do
    if [[ -f "/run/secrets/$name" ]]; then
        export "AIRFLOW_CONN_$name=$(<"/run/secrets/$name")"
    fi
done
exec /bin/bash /opt/edep/runtime.sh "$@"
