"""P26. Certificación explícita de la misma release reconciliada y gobernada."""

from datetime import timedelta

import pendulum
from airflow.sdk import Asset, dag, get_current_context, task
from pe.axiz.pipelines.taxonomy import tags

GOLD = Asset("gold.release.certified")


@dag(
    dag_id="gold_iceberg_publication",
    schedule=[Asset("gold.candidate.validated")],
    catchup=False,
    start_date=pendulum.datetime(2026, 1, 1, tz="America/Lima"),
    max_active_runs=1,
    tags=tags("P26"),
    default_args=dict(
        owner="payments_data",
        pool="light_io",
        queue="python",
        retries=1,
        retry_delay=timedelta(seconds=30),
        execution_timeout=timedelta(minutes=3),
    ),
)
def publication():
    @task
    def resolve_candidate():
        from pe.axiz.pipelines.jobs.python.ml.extension import skip_regular_for_history

        skip_regular_for_history()

        from pe.axiz.pipelines.jobs.python.governance.gate import resolve
        from pe.axiz.pipelines.jobs.python.ingestion.connections import db

        with db() as conn:
            candidate = resolve(conn)
            if not candidate:
                raise ValueError("Falta una versión con Silver coherente")
            return candidate

    @task.sensor(mode="reschedule", poke_interval=60, timeout=3600)
    def verify_quality_and_governance(candidate):
        from airflow.sdk.exceptions import AirflowSkipException
        from pe.axiz.pipelines.jobs.python.governance.gate import resolve, verified
        from pe.axiz.pipelines.jobs.python.ingestion.connections import db

        with db() as conn:
            if resolve(conn) != candidate:
                raise AirflowSkipException("El candidato fue sustituido por un corte posterior")
            return verified(conn, candidate)

    @task(pool="heavy_compute", queue="spark", execution_timeout=timedelta(minutes=25))
    def stage_postgres_projection(candidate):
        from pe.axiz.pipelines.jobs.python.processing.plans import submit

        submit(candidate["release"], stage=True)
        return candidate["release"]

    @task
    def reconcile_projection(key):
        from pe.axiz.pipelines.jobs.python.processing.activation import validate
        from pe.axiz.pipelines.jobs.spark.runtime import control, warehouse

        with control() as db, warehouse() as target:
            validate(db, target, key)
        return key

    @task
    def activate_gold_release(key):
        from pe.axiz.pipelines.jobs.python.processing.activation import activate
        from pe.axiz.pipelines.jobs.spark.runtime import control, warehouse

        with control() as db, warehouse() as target:
            return activate(db, target, key)

    @task
    def reconcile_delivery_registry(key):
        from pe.axiz.pipelines.jobs.python.processing.activation import reconcile
        from pe.axiz.pipelines.jobs.spark.runtime import control, warehouse

        with control() as db, warehouse() as target:
            return reconcile(db, target, key)

    @task(outlets=[GOLD])
    def emit_asset(key):
        get_current_context()["outlet_events"][GOLD].extra = {"release_id": key}
        return key

    from pe.axiz.pipelines.jobs.python.ml.extension import history as risk_history

    risk_history("P26")
    candidate = resolve_candidate()
    staged = stage_postgres_projection(candidate)
    verify_quality_and_governance(candidate) >> staged
    emit_asset(reconcile_delivery_registry(activate_gold_release(reconcile_projection(staged))))


publication()
