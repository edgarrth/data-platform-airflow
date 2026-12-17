"""P06. Full con corte lógico común y delta por tabla, con un único commit."""

from datetime import timedelta

import pendulum
from airflow.sdk import Asset, dag, get_current_context, task, task_group
from airflow.timetables.interval import CronDataIntervalTimetable
from pe.axiz.pipelines.demo_schedules import cron
from pe.axiz.pipelines.taxonomy import tags

TABLES = ("customers", "cards", "merchants", "terminals")
BRONZE = Asset("bronze.master_data")


def config():
    from airflow.sdk import Connection

    source = Connection.get("pg_source")
    return dict(
        dbname=source.schema,
        user=source.login,
        password=source.password,
        host=source.host,
        port=source.port,
    )


@dag(
    dag_id="master_data_ingestion",
    start_date=pendulum.datetime(2026, 1, 1, tz="America/Lima"),
    schedule=CronDataIntervalTimetable(cron("5 * * * *", "*/2 * * * *"), timezone="America/Lima"),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=2,
    tags=tags("P06"),
    default_args={
        "owner": "reference_data",
        "pool": "light_io",
        "queue": "ingestion",
        "retries": 1,
        "retry_delay": timedelta(seconds=15),
        "execution_timeout": timedelta(minutes=4),
    },
)
def master_data_ingestion():
    @task
    def resolve_window():
        from pe.axiz.pipelines.jobs.python.ml.extension import skip_regular_for_history

        skip_regular_for_history()

        from pe.axiz.pipelines.jobs.python.ingestion.connections import db
        from pe.axiz.pipelines.jobs.python.ingestion.masters import resolve

        with db() as conn:
            return resolve(conn, config(), get_current_context()["run_id"])

    @task.branch
    def plan_tables(window):
        if window["committed"] or not window["version"]:
            return "extract_full_consistent"
        return ["extract." + table for table in TABLES]

    @task
    def read(window, table):
        from contextlib import closing

        from pe.axiz.pipelines.jobs.python.ingestion.connections import db, storage
        from pe.axiz.pipelines.jobs.python.ingestion.masters import extract

        if window["committed"]:
            return []
        with db() as conn, closing(storage()) as s3:
            return extract(conn, s3, config(), window, table)

    @task_group
    def extract(window):
        return [read.override(task_id=name)(window, name) for name in TABLES]

    @task_group
    def validate(window, full, deltas):
        @task(trigger_rule="none_failed_min_one_success")
        def collect_manifests(window):
            ti = get_current_context()["ti"]
            ids = (
                ["extract_full_consistent"]
                if window["committed"] or not window["version"]
                else ["extract." + name for name in TABLES]
            )
            refs = []
            for name in ids:
                values = ti.xcom_pull(task_ids=name)
                if not isinstance(values, list):
                    raise ValueError("Rama de maestros incompleta")
                refs.extend(values)
            return refs

        @task
        def check_raw_integrity(window, refs):
            from contextlib import closing

            from pe.axiz.pipelines.jobs.python.ingestion.connections import storage
            from pe.axiz.pipelines.jobs.python.ingestion.masters import verify

            if not window["committed"]:
                with closing(storage()) as s3:
                    verify(s3, window, refs)
            return refs

        merged = collect_manifests(window)
        for dependency in [full, *deltas]:
            dependency >> merged
        return check_raw_integrity(window, merged)

    @task_group
    def publish(window, refs):
        @task
        def commit_manifests_and_cursors(window, refs):
            from contextlib import closing

            from pe.axiz.pipelines.jobs.python.ingestion.connections import db, storage
            from pe.axiz.pipelines.jobs.python.ingestion.masters import publish

            with db() as conn, closing(storage()) as s3:
                return publish(conn, s3, window, refs)

        @task(outlets=[BRONZE])
        def emit_asset(window, receipt):
            from airflow.sdk.exceptions import AirflowSkipException
            from pe.axiz.pipelines.jobs.python.ingestion.bronze import committed
            from pe.axiz.pipelines.jobs.python.ingestion.connections import db

            with db() as conn:
                if committed(conn, window) != receipt:
                    raise ValueError("No se confirmó el lote de maestros")
            if not receipt["count"]:
                raise AirflowSkipException("NO_NEW_DATA")
            return receipt["batch_id"]

        emit_asset(window, commit_manifests_and_cursors(window, refs))

    from pe.axiz.pipelines.jobs.python.ml.extension import history as risk_history

    risk_history("P06")
    window = resolve_window()
    branch = plan_tables(window)
    full = read.override(task_id="extract_full_consistent", pool_slots=2)(window, None)
    deltas = extract(window)
    for dependency in [full, *deltas]:
        branch >> dependency
    publish(window, validate(window, full, deltas))


master_data_ingestion()
