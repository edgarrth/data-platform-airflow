"""P17. Procesar todas las obligaciones de Gold, incluidas las agrupadas por el scheduler."""

from datetime import timedelta

import pendulum
from airflow.sdk import Asset, dag, task
from pe.axiz.pipelines.taxonomy import tags


@dag(
    dag_id="settlement_export",
    schedule=[Asset("gold.release.certified")],
    catchup=False,
    max_active_runs=1,
    start_date=pendulum.datetime(2026, 1, 1, tz="America/Lima"),
    tags=tags("P17"),
    default_args=dict(
        owner="payments_data",
        queue="python",
        pool="light_io",
        retries=1,
        retry_delay=timedelta(seconds=25),
        execution_timeout=timedelta(minutes=10),
    ),
)
def export():
    @task
    def resolve_pending_deliveries():
        from pe.axiz.pipelines.jobs.python.processing.delivery import (
            control,
            obligations,
            pending,
            reader,
        )

        with control() as db, reader() as target:
            return len(list(pending(db, obligations(db, target))))

    @task
    def transfer_and_verify_receipt():
        from pe.axiz.pipelines.jobs.python.processing.delivery import deliver

        return deliver()

    resolve_pending_deliveries() >> transfer_and_verify_receipt()


export()
