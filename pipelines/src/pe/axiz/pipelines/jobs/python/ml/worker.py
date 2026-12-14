"""Frontera del entorno de ML con el worker de Airflow."""

import json
import os
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory


def isolated(code, params):
    env = dict(
        PATH=os.environ["PATH"],
        HOME="/tmp",
        PYTHONPATH=os.pathsep.join(
            filter(None, ("/opt/edep/ml-deps", os.environ.get("EDEP_DRIVER_PATH")))
        ),
        OPENBLAS_NUM_THREADS="1",
        OMP_NUM_THREADS="1",
        MKL_NUM_THREADS="1",
    )
    with TemporaryDirectory() as folder:
        output = Path(folder) / "result.json"
        subprocess.run(
            [
                sys.executable,
                "-B",
                "-m",
                "pe.axiz.pipelines.jobs.python.ml.runner",
                code,
                str(output),
            ],
            env=env,
            check=True,
            timeout=1000,
            input=json.dumps(params),
            text=True,
        )
        return json.loads(output.read_text())
