"""P30. Observación periódica y revalidación independiente con cuotas por ejecución."""

from datetime import timedelta

import pendulum
from airflow.sdk import Asset, AssetAlias, dag, get_current_context, task
from pe.axiz.pipelines.taxonomy import tags

ARRIVAL = AssetAlias("sftp_arrivals")


@dag(
    dag_id="sftp_arrival_discovery",
    schedule="*/1 * * * *",
    catchup=False,
    start_date=pendulum.datetime(2026, 1, 1, tz="America/Lima"),
    max_active_runs=2,
    max_active_tasks=2,
    tags=tags("P30"),
    doc_md="Descubre generaciones estables sin modificar el origen.",
    default_args={
        "owner": "payments_data",
        "pool": "control_plane",
        "queue": "control",
        "retries": 0,
        "execution_timeout": timedelta(seconds=45),
    },
)
def sftp_arrival_discovery():
    @task.branch(priority_weight=10, weight_rule="absolute")
    def observe_and_claim():
        from pe.axiz.pipelines.jobs.python.ingestion.sftp_runtime import scan

        ctx = get_current_context()

        def observed(dataset, at):
            ctx["ti"].xcom_push(key=f"observed_{dataset}", value={"observed_at": at})

        count, reserved = scan(ctx["run_id"], observed)
        branches = []
        if count:
            branches.append("emit_type_assets")
        if reserved:
            ctx["ti"].xcom_push(key="rehash_ids", value=reserved)
            branches.append("rehash_committed_files")
        if not branches:
            print("NO_NEW_DATA")
        return branches

    @task(outlets=[ARRIVAL])
    def emit_type_assets():
        from airflow.sdk.exceptions import AirflowSkipException
        from pe.axiz.pipelines.jobs.python.ingestion.sftp_control import pending_signals
        from pe.axiz.pipelines.jobs.python.ingestion.sftp_runtime import db

        count = 0
        with db() as conn:
            for dataset in ("settlements", "fees", "adjustments"):
                pending = pending_signals(conn, reserve=True, dataset=dataset)
                if pending:
                    count += pending
                    get_current_context()["outlet_events"][ARRIVAL].add(
                        Asset(f"sftp.{dataset}.ready"), extra={"candidates": pending}
                    )
        if not count:
            raise AirflowSkipException("Sin señales pendientes")
        return count

    @task(pool="light_io", queue="file_transfer", execution_timeout=timedelta(minutes=4))
    def rehash_committed_files():
        from pe.axiz.pipelines.jobs.python.ingestion.protected import rehash
        from pe.axiz.pipelines.jobs.python.ingestion.sftp_runtime import db, remote, route

        ctx = get_current_context()
        reserved = ctx["ti"].xcom_pull(task_ids="observe_and_claim", key="rehash_ids")
        with db() as conn, remote() as sftp:
            return rehash(conn, sftp, route(), ctx["run_id"], reserved)

    observe_and_claim() >> [emit_type_assets(), rehash_committed_files()]


sftp_arrival_discovery()
