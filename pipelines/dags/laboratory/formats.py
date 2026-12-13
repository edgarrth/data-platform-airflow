"""P13 y P21-P25. Operaciones manuales, versiones comunes y procesos aislados."""

from datetime import timedelta
from uuid import NAMESPACE_URL, UUID, uuid5

import pendulum
from airflow.sdk import dag, get_current_context, task
from pe.axiz.pipelines.taxonomy import tags

PROCESSES = {
    "P13": "payments_replay",
    "P21": "iceberg_table_lifecycle",
    "P22": "delta_table_lifecycle",
    "P23": "duckdb_analytics_validation",
    "P24": "lakehouse_table_maintenance",
    "P25": "lakehouse_format_benchmark",
}


def register(process, name):
    spark = process in ("P13", "P21", "P22")

    @dag(
        dag_id=name,
        schedule=None,
        max_active_runs=1,
        catchup=False,
        start_date=pendulum.datetime(2026, 1, 1, tz="America/Lima"),
        tags=tags(process),
        default_args=dict(
            owner="payments_data",
            queue="python",
            pool="light_io",
            retries=1,
            retry_delay=timedelta(seconds=20),
            execution_timeout=timedelta(minutes=3),
        ),
    )
    def experiment():
        @task
        def freeze_lab_input():
            from pe.axiz.pipelines.jobs.python.processing.financial import latest
            from pe.axiz.pipelines.jobs.spark.runtime import control

            context = get_current_context()
            conf = context["dag_run"].conf or {}
            if set(conf) - {"experiment", "operation"} or conf.get("operation") not in (
                None,
                "replay" if process == "P13" else "dry_run",
            ):
                raise ValueError("Operación no admitida")
            if "experiment" in conf:
                return str(UUID(conf["experiment"]))
            if process == "P13":
                return str(uuid5(NAMESPACE_URL, context["run_id"]))
            with control() as db:
                return str(uuid5(NAMESPACE_URL, "lab:" + latest(db)["payments"]["plan"]))

        @task(
            pool="heavy_compute",
            queue="spark" if spark else "python",
            execution_timeout=timedelta(minutes=26),
        )
        def execute_isolated_session(run):
            import os
            import subprocess
            import sys

            from pe.axiz.pipelines.jobs.python.processing.plans import submit

            if spark:
                submit(run, operation=process)
            else:
                env = dict(
                    PATH=os.environ["PATH"],
                    HOME="/tmp",
                    PYTHONPATH="/opt/edep/lab-deps",
                    OPENBLAS_NUM_THREADS="1",
                    OMP_NUM_THREADS="1",
                )
                subprocess.run(
                    [
                        sys.executable,
                        "-B",
                        "-m",
                        "pe.axiz.pipelines.jobs.spark.readers",
                        process,
                        str(UUID(run)),
                    ],
                    env=env,
                    check=True,
                    timeout=900,
                )
            return run

        @task
        def verify_evidence(run):
            from pe.axiz.pipelines.jobs.python.processing.plans import digest
            from pe.axiz.pipelines.jobs.spark.runtime import control

            with control() as db:
                ref, result, sha = db.execute(
                    "SELECT input_ref,result,sha256 FROM control.lab_experiment WHERE experiment=%s AND process=%s",
                    (run, process),
                ).fetchone()
                if digest([ref, result]) != sha:
                    raise ValueError("Resultado divergente")
                return dict(experiment=run, process=process, checksum=sha.hex())

        verify_evidence(execute_isolated_session(freeze_lab_input()))

    return experiment()


for code, dag_name in PROCESSES.items():
    globals()[dag_name] = register(code, dag_name)
