"""Ejecución acotada de la aplicación técnica Standalone de G0."""

import json
import os
import signal
import subprocess
import sys
from pathlib import Path
from typing import Any


def probe_standalone() -> dict[str, Any]:
    """Ejecuta el proceso hijo sin propagar variables de conexión de Airflow."""
    env = {key: os.environ[key] for key in ("HOME", "PATH", "JAVA_HOME", "SPARK_HOME")}
    env["PYSPARK_DRIVER_PYTHON"] = sys.executable
    env["PYSPARK_PYTHON"] = "/usr/local/bin/python3"
    options = {
        "spark.driver.host": "airflow-worker",
        "spark.driver.bindAddress": "0.0.0.0",
        "spark.driver.port": "39001",
        "spark.blockManager.port": "39002",
        "spark.port.maxRetries": "0",
        "spark.cores.max": "2",
        "spark.executor.cores": "1",
        "spark.executor.memory": "1g",
        "spark.driver.memory": "1g",
        "spark.ui.showConsoleProgress": "false",
        "spark.sql.shuffle.partitions": "2",
        "spark.barrier.sync.timeout": "60s",
        "spark.scheduler.barrier.maxConcurrentTasksCheck.interval": "5s",
        "spark.scheduler.barrier.maxConcurrentTasksCheck.maxFailures": "6",
    }
    args = [
        str(Path(env["SPARK_HOME"]) / "bin/spark-submit"),
        "--master",
        "spark://spark-master:7077",
        "--deploy-mode",
        "client",
    ]
    for key, value in options.items():
        args.extend(["--conf", f"{key}={value}"])
    args.append("/opt/edep/jobs/standalone.py")
    with subprocess.Popen(
        args, env=env, start_new_session=True, text=True, stdout=subprocess.PIPE
    ) as child:
        try:
            stdout, _ = child.communicate(timeout=160)
        finally:
            if child.poll() is None:
                os.killpg(child.pid, signal.SIGTERM)
                try:
                    child.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    os.killpg(child.pid, signal.SIGKILL)
                    child.wait()
        if child.returncode:
            raise RuntimeError(f"spark-submit finalizó con código {child.returncode}")
    result = json.loads(stdout.strip().splitlines()[-1])
    if not isinstance(result, dict) or not result.get("application_id"):
        raise ValueError("No se obtuvo el identificador de Spark")
    return result
