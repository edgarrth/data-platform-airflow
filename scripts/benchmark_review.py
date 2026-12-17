"""Entrega la comparación externa verificada al DAG P13 de Compose."""

import json
import subprocess
import sys
from pathlib import Path
from uuid import UUID

import httpx

from scripts.demo import Airflow, exercise
from scripts.status import COMPOSE

UPLOAD = """
import json,sys
from pe.axiz.pipelines.jobs.python.streaming.benchmark import save
from pe.axiz.pipelines.jobs.spark.runtime import control
with control() as db:
    save(db,sys.argv[1],json.load(sys.stdin))
"""


def main(experiment):
    experiment = str(UUID(experiment))
    path = Path("artifacts/reports/stream-benchmark") / (
        "comparison-" + UUID(experiment).hex + ".json"
    )
    if path.stat().st_size > 256 * 1024:
        raise ValueError("Informe fuera de presupuesto")
    subprocess.run(
        [*COMPOSE, "exec", "-T", "airflow-worker", "python", "-B", "-c", UPLOAD, experiment],
        input=path.read_bytes(),
        check=True,
        timeout=60,
    )
    with httpx.Client(base_url="http://127.0.0.1:8080", trust_env=False, timeout=20) as client:
        runs = exercise(
            Airflow(client),
            ["payments_replay"],
            2700,
            conf=dict(operation="benchmark", experiment=experiment),
        )
    print(json.dumps(runs))


if __name__ == "__main__":
    main(sys.argv[1])
