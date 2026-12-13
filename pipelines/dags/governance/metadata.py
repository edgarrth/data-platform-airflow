"""Sincronización finita por API con lectura de vuelta independiente de la certificación."""

from datetime import timedelta

import pendulum
from airflow.sdk import dag, get_current_context, task
from pe.axiz.pipelines.taxonomy import tags

SPECS = (
    ("G01", "metadata_inventory", "*/10 * * * *", "ingest_inventory"),
    ("G02", "metadata_lineage_sync", "*/5 * * * *", "upsert_edges"),
    ("G03", "metadata_quality_sync", "*/5 * * * *", "publish_results"),
    ("G04", "metadata_governance_sync", "20 * * * *", "sync_contracts"),
)


def build(code, name, schedule, action):
    @dag(
        dag_id=name,
        schedule=schedule,
        start_date=pendulum.datetime(2026, 1, 1, tz="America/Lima"),
        max_active_runs=1,
        catchup=False,
        tags=tags(code),
        default_args=dict(
            owner="catalog",
            pool="light_io",
            queue="metadata",
            retries=1,
            retry_delay=timedelta(seconds=20),
            execution_timeout=timedelta(minutes=5),
        ),
    )
    def workflow():
        @task
        def resolve_entities():
            from pe.axiz.pipelines.jobs.python.governance.gate import resolve
            from pe.axiz.pipelines.jobs.python.ingestion.connections import db

            with db() as conn:
                return resolve(conn)

        @task(task_id=action, pool="heavy_compute" if code == "G03" else "light_io")
        def reconcile(ctx):
            from airflow.sdk.exceptions import AirflowSkipException
            from pe.axiz.pipelines.jobs.python.governance.gate import synchronize
            from pe.axiz.pipelines.jobs.python.ingestion.connections import db

            with db() as conn:
                if not ctx and code != "G01":
                    raise AirflowSkipException("No hay candidato listo")
                return synchronize(conn, code)

        @task
        def record_evidence(ctx, count):
            from pe.axiz.pipelines.jobs.python.governance.gate import record
            from pe.axiz.pipelines.jobs.python.ingestion.connections import db

            with db() as conn:
                return record(conn, code, ctx, count, get_current_context()["run_id"])

        cut = resolve_entities()
        record_evidence(cut, reconcile(cut))

    return workflow()


for spec in SPECS:
    globals()[spec[1]] = build(*spec)
