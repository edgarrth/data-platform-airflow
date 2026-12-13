"""P02 y P03. Mismo protocolo durable de recepción y distintos contratos de archivo."""

import os
from datetime import timedelta

import pendulum
from airflow.sdk import Asset, dag, get_current_context, task
from airflow.timetables.assets import AssetOrTimeSchedule
from airflow.timetables.trigger import CronTriggerTimetable
from pe.axiz.pipelines.taxonomy import tags


def build(dataset, code, minute):
    asset = Asset(f"sftp.{dataset}.ready")
    cron = CronTriggerTimetable(f"{minute} 2 * * *", timezone="America/Lima")
    schedules = {
        "scheduled": cron,
        "event": [asset],
        "hybrid": AssetOrTimeSchedule(timetable=cron, assets=[asset]),
    }

    @dag(
        dag_id=f"{dataset}_sftp_ingestion",
        schedule=schedules[os.getenv("SFTP_ROUTE_POLICY", "hybrid")],
        start_date=pendulum.datetime(2026, 1, 1, tz="America/Lima"),
        catchup=False,
        max_active_runs=1,
        tags=tags(code),
        default_args={
            "owner": "payments_data",
            "pool": "light_io",
            "queue": "file_transfer",
            "execution_timeout": timedelta(minutes=4),
            "retries": 1,
            "retry_delay": timedelta(seconds=15),
        },
    )
    def receive():
        @task
        def resolve_window():
            return not bool(get_current_context().get("triggering_asset_events"))

        @task
        def discover_files(scheduled):
            from pe.axiz.pipelines.jobs.python.ingestion.connections import db
            from pe.axiz.pipelines.jobs.python.ingestion.sftp_control import candidates

            with db() as conn:
                return candidates(conn, scheduled=scheduled, dataset=dataset)

        @task
        def revalidate_stability(ids):
            from pe.axiz.pipelines.jobs.python.ingestion.sftp_runtime import db, remote, stable

            with db() as conn, remote() as client:
                return stable(conn, client, ids, dataset)

        @task
        def claim_candidates(ids):
            from pe.axiz.pipelines.jobs.python.ingestion.connections import db
            from pe.axiz.pipelines.jobs.python.ingestion.sftp_control import claim

            with db() as conn:
                return claim(conn, ids, get_current_context()["run_id"])

        @task(task_id="copy_file" if dataset == "fees" else "preserve_xlsx")
        def transfer(ref):
            from contextlib import closing

            from pe.axiz.pipelines.jobs.python.ingestion.original import preserve
            from pe.axiz.pipelines.jobs.python.ingestion.sftp_runtime import (
                db,
                remote,
                route,
                storage,
            )

            with db() as conn, remote() as client, closing(storage()) as s3:
                return preserve(conn, client, s3, route(dataset), ref)

        @task(task_id="verify_file" if dataset == "fees" else "verify_integrity")
        def verify(ref):
            from pe.axiz.pipelines.jobs.python.ingestion.sftp_runtime import verify_checksum

            return verify_checksum(ref)

        @task(task_id="validate_batch" if dataset == "fees" else "collect_raw_manifest")
        def collect(items):
            values = list(items)
            if len({r["candidate"] for r in values}) != len(values) or len(values) > 32:
                raise ValueError("Plan de archivos inválido")
            return values

        @task
        def commit_bronze(refs):
            from pe.axiz.pipelines.jobs.python.ingestion.protected import publish
            from pe.axiz.pipelines.jobs.python.ingestion.sftp_runtime import db, route

            with db() as conn:
                return publish(conn, route(dataset), refs)

        @task(outlets=[Asset(f"bronze.{dataset}")])
        def emit_asset(committed):
            from airflow.sdk.exceptions import AirflowSkipException

            if not committed:
                raise AirflowSkipException("NO_NEW_DATA")
            return committed

        planned = claim_candidates(revalidate_stability(discover_files(resolve_window())))
        emit_asset(commit_bronze(collect(verify.expand(ref=transfer.expand(ref=planned)))))

    return receive()


fees = build("fees", "P02", 5)
adjustments = build("adjustments", "P03", 10)
