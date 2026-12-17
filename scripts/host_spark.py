"""Verifica los callbacks desde dos ejecutores de Spark al driver local."""

import json
import subprocess

from scripts.evidence import ROOT, record
from scripts.host_network import inspect_services, snapshot
from scripts.host_runtime import STATE, command
from scripts.status import inspect_host


def main():
    inspect_host()
    table = json.loads((STATE / "running.json").read_text())["firewall"]
    rules = snapshot(table)
    args = [
        "/opt/spark/bin/spark-submit",
        "--master",
        "spark://spark-master:7077",
        "--driver-memory",
        "640m",
        "--executor-memory",
        "640m",
    ]
    for k, v in {
        "driver.host": "host.docker.internal",
        "driver.bindAddress": "0.0.0.0",
        "driver.port": 39001,
        "driver.blockManager.port": 39002,
        "port.maxRetries": 0,
        "ui.enabled": "false",
        "cores.max": 2,
        "executor.cores": 1,
    }.items():
        args.extend(["--conf", f"spark.{k}={v}"])
    args.append(str(ROOT / "tests/performance/spark/standalone.py"))
    cmd, env = command(inspect_services(), "airflow-worker", args)
    env.update(
        PYSPARK_PYTHON="/usr/local/bin/python3",
        SPARK_SUBMIT_OPTS="-Duser.home=/tmp",
        HADOOP_USER_NAME="airflow",
    )
    result = subprocess.check_output(cmd, env=env, timeout=150, text=True)
    (data,) = [json.loads(x) for x in result.splitlines() if x.startswith('{"application_id"')]
    if snapshot(table) != rules:
        raise RuntimeError("Cambió el filtro durante la prueba de Spark")
    print(record("host-spark", dict(status="PASS", **data)).relative_to(ROOT))


if __name__ == "__main__":
    main()
