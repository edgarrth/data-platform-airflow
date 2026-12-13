#!/usr/bin/env bash
set -Eeuo pipefail

if [[ $# -ne 0 ]]; then
    echo "Uso: $0" >&2
    exit 2
fi
dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../config/airflow" && pwd)"
snapshot="$(mktemp)"
trap 'rm -f -- "$snapshot"' EXIT

# Ejecutar en airflow-init después de las migraciones, con la configuración efectiva.
airflow pools import "$dir/pools.json"
airflow pools export "$snapshot"
python - "$dir/pools.json" "$snapshot" <<'PY'
import json
import sys
from pathlib import Path

expected, observed = (json.loads(Path(name).read_text()) for name in sys.argv[1:])
for name, policy in expected.items():
    for field in ("slots", "include_deferred"):
        if observed.get(name, {}).get(field) != policy[field]:
            raise SystemExit(f"Configuración de pool incompatible en {name}.{field}")
PY
for option in 'core parallelism' 'celery worker_concurrency'; do
    read -r section key <<< "$option"
    value="$(airflow config get-value "$section" "$key")"
    if [[ "$value" != "4" ]]; then
        echo "El valor efectivo de $section.$key debe ser 4 según D-72" >&2
        exit 1
    fi
done
