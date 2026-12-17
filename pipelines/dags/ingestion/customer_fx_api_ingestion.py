"""P08. Extracción horaria de las referencias de clientes y tipos de cambio."""

from datetime import timedelta

import pendulum
from airflow.sdk import Asset, dag, task, task_group
from airflow.timetables.interval import CronDataIntervalTimetable
from pe.axiz.pipelines.demo_schedules import cron
from pe.axiz.pipelines.taxonomy import tags

BRONZE = Asset("bronze.customer_fx")


@dag(
    dag_id="customer_fx_api_ingestion",
    schedule=CronDataIntervalTimetable(cron("15 * * * *", "*/2 * * * *"), timezone="America/Lima"),
    start_date=pendulum.datetime(2026, 1, 1, tz="America/Lima"),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=2,
    tags=tags("P08"),
    doc_md="Congela una ventana, lee dos rutas y publica un único manifest después del commit SQL.",
    default_args={
        "owner": "reference_data",
        "retries": 1,
        "retry_delay": timedelta(seconds=30),
        "execution_timeout": timedelta(minutes=5),
        "queue": "ingestion",
        "pool": "light_io",
    },
)
def customer_fx_api_ingestion():
    @task(multiple_outputs=False)
    def run(operation, *args):
        from pe.axiz.pipelines.jobs.python.ingestion.runtime import execute

        return execute(operation, *args)

    @task_group(group_id="extract")
    def extract(window):
        return [run.override(task_id=name)(name, window) for name in ("fetch_profiles", "fetch_fx")]

    window = run.override(task_id="resolve_window")("resolve_window")
    refs = extract(window)
    verified = run.override(task_id="verify_responses")("verify_responses", window, refs)
    manifest = run.override(task_id="preserve_raw")("preserve_raw", window, refs, verified)
    publication = run.override(task_id="commit_bronze")("commit_bronze", window, manifest)
    run.override(task_id="emit_asset", outlets=[BRONZE])("emit_asset", window, publication)


customer_fx_api_ingestion()
