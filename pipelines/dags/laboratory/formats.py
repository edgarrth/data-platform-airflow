"""P13 y P21-P25. Operaciones manuales, versiones comunes y procesos aislados."""

from datetime import timedelta
from uuid import NAMESPACE_URL, UUID, uuid5

import pendulum
from airflow.sdk import dag, get_current_context, task, task_group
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
            if (
                process == "P13"
                and conf.get("operation") == "benchmark"
                and set(conf) == {"experiment", "operation"}
            ):
                return str(UUID(conf["experiment"]))
            if (
                process == "P24"
                and conf.get("operation") == "compact"
                and set(conf) == {"experiment", "operation"}
            ):
                return str(UUID(conf["experiment"]))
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
                if source := os.environ.get("EDEP_DRIVER_PATH"):
                    env["PYTHONPATH"] = os.pathsep.join((source, env["PYTHONPATH"]))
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

        replay = verify_evidence(execute_isolated_session(freeze_lab_input()))
        if process == "P24":

            @task_group(group_id="compact")
            def compact(receipt):
                @task(pool="heavy_compute", queue="spark", execution_timeout=timedelta(minutes=26))
                def rewrite(ref, engine):
                    from airflow.sdk.exceptions import AirflowSkipException
                    from pe.axiz.pipelines.jobs.python.processing.plans import submit

                    if (get_current_context()["dag_run"].conf or {}).get("operation") != "compact":
                        raise AirflowSkipException("Sólo inventario y referencias protegidas")
                    submit(ref["experiment"], operation=engine)
                    return ref["experiment"]

                @task
                def verify_references(left, right):
                    from pe.axiz.pipelines.jobs.spark.maintenance import verify
                    from pe.axiz.pipelines.jobs.spark.runtime import control

                    if left != right:
                        raise ValueError("Experimentos distintos")
                    with control() as db:
                        return verify(db, UUID(left))

                return verify_references(
                    rewrite.override(task_id="iceberg")(receipt, "P24_ICEBERG"),
                    rewrite.override(task_id="delta_parquet")(receipt, "P24_DELTA"),
                )

            compact(replay)
        if process == "P13":

            @task_group(group_id="benchmark")
            def compare_engines(evidence):
                @task
                def batch_oracle(receipt):
                    from airflow.sdk.exceptions import AirflowSkipException
                    from pe.axiz.pipelines.jobs.python.streaming.benchmark import oracle

                    if (get_current_context()["dag_run"].conf or {}).get(
                        "operation"
                    ) != "benchmark":
                        raise AirflowSkipException("Replay independiente sin ensayo Kafka")
                    return dict(experiment=receipt["experiment"], corpus=oracle()[1])

                @task
                def verify_mode(ref, mode):
                    from pe.axiz.pipelines.jobs.python.streaming.benchmark import report, verify
                    from pe.axiz.pipelines.jobs.spark.runtime import control

                    with control() as db:
                        item = report(db, ref["experiment"])[mode]
                        return dict(mode=mode, sha256=verify(mode, item), corpus=item["sha256"])

                @task
                def compare(ref, receipts):
                    from pe.axiz.pipelines.jobs.python.streaming.benchmark import ENGINES

                    if {r["mode"] for r in receipts} != set(ENGINES.values()) or any(
                        r["corpus"] != ref["corpus"] for r in receipts
                    ):
                        raise ValueError("Cobertura de benchmark incompleta")
                    return dict(**ref, results={r["mode"]: r["sha256"] for r in receipts})

                @task
                def report(verified):
                    from pe.axiz.pipelines.jobs.python.streaming import benchmark
                    from pe.axiz.pipelines.jobs.spark.runtime import control

                    with control() as db:
                        data = benchmark.report(db, verified["experiment"])
                        if {k: benchmark.verify(k, v) for k, v in data.items()} != verified[
                            "results"
                        ]:
                            raise ValueError("El informe cambió")
                    return verified

                from pe.axiz.pipelines.jobs.python.streaming.benchmark import ENGINES

                ref = batch_oracle(evidence)
                return report(
                    compare(
                        ref,
                        [
                            verify_mode.override(task_id=name)(ref, mode)
                            for name, mode in ENGINES.items()
                        ],
                    )
                )

            compare_engines(replay)

    return experiment()


for code, dag_name in PROCESSES.items():
    globals()[dag_name] = register(code, dag_name)
