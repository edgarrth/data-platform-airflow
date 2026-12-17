"""FT-16 y FT-17. Corta el driver de prueba antes del recibo y reconcilia con otro proceso."""

import json
import os
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from pe.axiz.pipelines.jobs.python.processing.plans import submit
from pe.axiz.pipelines.jobs.spark import lab, runtime

DRIVER = """
import sys
from uuid import UUID
from pe.axiz.pipelines.jobs.spark import lab
original=lab.checkpoint
def interrupt(db,run,process,phase,value=None):
    if phase=='committed':
        raise InterruptedError('FT_BEFORE_CONTROL')
    return original(db,run,process,phase,value)
lab.checkpoint=interrupt
try:
    lab.execute(sys.argv[1],UUID(sys.argv[2]))
except InterruptedError as e:
    if str(e)!='FT_BEFORE_CONTROL':
        raise
    sys.exit(42)
raise RuntimeError('Faltó el corte controlado')
"""


def trial(db, run, process, script):
    jars = (
        "/opt/edep/iceberg-spark.jar,/opt/edep/iceberg-aws.jar"
        if process == "P21"
        else ",".join(str(p) for p in sorted(Path("/opt/edep/delta").glob("*.jar")))
    )
    env = {k: os.environ[k] for k in ("HOME", "JAVA_HOME", "SPARK_HOME", "PATH")}
    env.update(
        PYSPARK_PYTHON="/usr/local/bin/python3",
        PYSPARK_DRIVER_PYTHON="/usr/local/bin/python3",
        SPARK_SUBMIT_OPTS="-Duser.home=/tmp",
        HADOOP_USER_NAME="airflow",
        LANG="C.UTF-8",
    )
    ports = []
    if "EDEP_DRIVER_HOST" in os.environ:
        env.update(
            EDEP_DRIVER_HOST=os.environ["EDEP_DRIVER_HOST"],
            PYTHONPATH=os.environ["EDEP_DRIVER_PATH"],
            PYSPARK_DRIVER_PYTHON=os.getenv("PYSPARK_DRIVER_PYTHON", "/usr/local/bin/python3"),
        )
        ports = [
            "--conf",
            "spark.driver.port=39001",
            "--conf",
            "spark.driver.blockManager.port=39002",
            "--conf",
            "spark.port.maxRetries=0",
        ]
    interrupted = subprocess.run(
        [
            "/opt/spark/bin/spark-submit",
            "--master",
            "spark://spark-master:7077",
            "--conf",
            "spark.jars.ivy=/tmp/ivy",
            *ports,
            "--jars",
            jars,
            str(script),
            process,
            str(run),
        ],
        env=env,
        timeout=900,
    )
    if (
        interrupted.returncode != 42
        or not lab.checkpoint(db, run, process, "initial")
        or lab.checkpoint(db, run, process, "committed")
    ):
        raise RuntimeError("Interrupción en un punto no previsto")
    if db.execute(
        "SELECT 1 FROM control.lab_experiment WHERE experiment=%s AND process=%s", (run, process)
    ).fetchone():
        raise ValueError("Publicación parcial tras interrumpir el driver")
    print("INTERRUPTED", process, run, flush=True)
    submit(str(run), operation=process)
    actual = db.execute(
        "SELECT result FROM control.lab_experiment WHERE experiment=%s AND process=%s",
        (run, process),
    ).fetchone()[0]
    plan = lab.checkpoint(db, run, process, "plan")
    if (
        not actual["reconciled"]
        or actual["before"] != plan["before"]
        or actual["after"] != plan["after"]
        or actual["current"] == actual["original"]
    ):
        raise ValueError("Reconciliación incompleta")
    print(
        "RECONCILED",
        process,
        run,
        actual["original"],
        actual["current"],
        actual["after"],
        flush=True,
    )
    return dict(
        exit_code=interrupted.returncode,
        initial=lab.checkpoint(db, run, process, "initial"),
        committed=lab.checkpoint(db, run, process, "committed"),
        result=actual,
        plan=plan,
    )


with TemporaryDirectory() as folder, runtime.control() as db:
    script = Path(folder) / "interruption.py"
    script.write_text(DRIVER)
    run = uuid4()
    results = {process: trial(db, run, process, script) for process in ("P21", "P22")}
    print(json.dumps(dict(experiment=str(run), results=results)))
