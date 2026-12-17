"""Publicación de Silver por versiones confirmadas. Ninguna fila financiera viaja por XCom."""

from datetime import timedelta
from functools import reduce
from operator import and_, or_

import pendulum
from airflow.sdk import Asset, dag, get_current_context, task, task_group
from pe.axiz.pipelines.taxonomy import tags

SPECS = (
    (
        "P09",
        "reference_data_processing",
        "references",
        (
            "bronze.master_data",
            "bronze.customer_fx",
            "bronze.customers.cdc_validated",
            "bronze.merchants.cdc_validated",
        ),
    ),
    (
        "P10",
        "authorizations_silver",
        "authorizations",
        ("bronze.authorizations.cdc_validated", "bronze.authorizations", "silver.references.ready"),
    ),
    (
        "P14",
        "payments_silver",
        "payments",
        ("bronze.payments.ready", "silver.references.ready", "silver.authorizations.ready"),
    ),
    (
        "P11",
        "settlements_silver",
        "settlements",
        ("silver.payments.ready", "bronze.settlements", "bronze.fees", "bronze.adjustments"),
    ),
    (
        "P27",
        "disputes_silver",
        "disputes",
        ("silver.payments.ready", "bronze.disputes", "bronze.disputes.cdc_validated"),
    ),
)


def build(code, identity, dataset, inputs):
    schedule = reduce(and_ if code == "P11" else or_, map(Asset, inputs))
    outlet = Asset(f"silver.{dataset}.ready")

    @dag(
        dag_id=identity,
        schedule=schedule,
        start_date=pendulum.datetime(2026, 1, 1, tz="America/Lima"),
        max_active_runs=1,
        catchup=False,
        tags=tags(code),
        default_args={
            "owner": "payments_data",
            "pool": "light_io",
            "queue": "python",
            "retries": 1,
            "retry_delay": timedelta(seconds=30),
            "execution_timeout": timedelta(minutes=3),
        },
    )
    def process():
        @task
        def check_inputs():
            from pe.axiz.pipelines.jobs.python.ml.extension import skip_regular_for_history

            if code in {"P09", "P27"}:
                skip_regular_for_history()

            from airflow.sdk.exceptions import AirflowSkipException
            from pe.axiz.pipelines.jobs.python.ingestion.connections import db
            from pe.axiz.pipelines.jobs.python.processing.plans import freeze

            with db() as conn:
                conf = get_current_context()["dag_run"].conf or {}
                plan = freeze(conn, dataset, conf.get("historical_request"))
            if not plan:
                raise AirflowSkipException("Falta una entrada o la versión ya se publicó")
            return plan

        @task_group
        def transform(plan):
            @task(queue="spark", pool="heavy_compute", execution_timeout=timedelta(minutes=25))
            def stage_and_merge(key):
                from pe.axiz.pipelines.jobs.python.processing.plans import submit

                submit(key)
                return key

            return stage_and_merge(plan)

        @task_group
        def publish(plan):
            @task
            def verify_commit(key):
                from pe.axiz.pipelines.jobs.python.ingestion.connections import db
                from pe.axiz.pipelines.jobs.python.processing.plans import digest
                from pe.axiz.pipelines.jobs.spark.runtime import warehouse

                with db() as conn, warehouse() as target:
                    row = conn.execute(
                        """SELECT snapshots,counts,checksum FROM control.silver_commit
                        JOIN control.silver_plan USING(plan_id) WHERE dataset=%s AND plan_id=%s""",
                        (dataset, key),
                    ).fetchone()
                    if not row or digest(row[0]) != row[2]:
                        raise ValueError("Sin snapshots confirmados")
                    actual = target.execute(
                        """SELECT dataset,snapshot_id,count(*) FROM silver_store.projection
                        WHERE publication_id=%s GROUP BY dataset,snapshot_id""",
                        (key,),
                    ).fetchall()
                    if {name: s for name, s, _ in actual} != row[0] or {
                        name: n for name, _, n in actual
                    } != row[1]:
                        raise ValueError("Proyección incompleta")
                return key

            @task(outlets=[outlet])
            def emit_asset(key):
                from airflow.sdk import get_current_context

                get_current_context()["outlet_events"][outlet].extra = {"plan_id": key}
                return key

            @task
            def confirm(key):
                from pe.axiz.pipelines.jobs.python.ingestion.connections import db

                with db() as conn:
                    conn.execute(
                        "UPDATE control.silver_commit SET emitted_at=coalesce(emitted_at,clock_timestamp()) WHERE plan_id=%s",
                        (key,),
                    )

            confirm(emit_asset(verify_commit(plan)))

        from pe.axiz.pipelines.jobs.python.ml.extension import history as risk_history

        if code in ("P09", "P27"):
            risk_history(code)
        publish(transform(check_inputs()))

    return process()


for spec in SPECS:
    globals()[spec[1]] = build(*spec)
