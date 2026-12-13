"""DAG técnico manual fuera del catálogo de negocio."""

from datetime import UTC, datetime, timedelta

from airflow.sdk import dag, task


@dag(
    dag_id="g0_spark_standalone",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    tags=["g0", "spark"],
)
def standalone():
    """Una aplicación finita ocupa el único slot de cómputo intensivo."""

    @task(
        pool="heavy_compute",
        queue="spark",
        execution_timeout=timedelta(seconds=210),
        retries=0,
        multiple_outputs=False,
    )
    def submit():
        import hashlib
        import json
        from pathlib import Path

        from airflow.sdk import get_current_context
        from pe.axiz.data_engineering.airflow.spark_submit import probe_standalone

        report = probe_standalone()
        run_id = get_current_context()["run_id"]
        key = hashlib.sha256(run_id.encode()).hexdigest()
        # El controlador externo retira la evidencia antes de destruir el worker.
        evidence = Path("/opt/airflow/logs/g0-reports")
        evidence.mkdir(exist_ok=True)
        with (evidence / f"{key}.json").open("x") as stream:
            json.dump({"run_id": run_id, "result": report}, stream)
        print(f"Aplicación Spark {report['application_id']}")
        return report

    submit()


standalone()
