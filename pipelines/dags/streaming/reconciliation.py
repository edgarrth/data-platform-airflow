"""C02. Verifica procedencia de cada evento antes de habilitar el consumidor Silver."""

from datetime import timedelta

import pendulum
from airflow.sdk import Asset, AssetAlias, dag, get_current_context, task
from airflow.timetables.assets import AssetOrTimeSchedule
from airflow.timetables.trigger import CronTriggerTimetable
from pe.axiz.pipelines.taxonomy import tags

DATASETS = ("customers", "merchants", "authorizations", "disputes", "investigations")
INPUTS = [Asset(f"bronze.cdc.{name}.raw_committed") for name in DATASETS] + [
    Asset("bronze.authorizations"),
    Asset("bronze.master_data"),
    Asset("bronze.disputes"),
]
TRIGGER = INPUTS[0]
for source in INPUTS[1:]:
    TRIGGER = TRIGGER | source
ASSETS = AssetAlias("edep_cdc_validated")


@dag(
    dag_id="cdc_ingestion_reconciliation",
    schedule=AssetOrTimeSchedule(
        timetable=CronTriggerTimetable("40 3 * * *", timezone="America/Lima"), assets=TRIGGER
    ),
    start_date=pendulum.datetime(2026, 1, 1, tz="America/Lima"),
    catchup=False,
    max_active_runs=1,
    tags=tags("C02"),
    default_args={
        "owner": "streaming",
        "pool": "light_io",
        "queue": "ingestion",
        "retries": 1,
        "retry_delay": timedelta(seconds=15),
        "execution_timeout": timedelta(minutes=5),
    },
)
def reconciliation():
    @task
    def resolve_committed_inputs():
        from pe.axiz.pipelines.jobs.python.ingestion.connections import db
        from pe.axiz.pipelines.jobs.python.streaming.reconcile import windows

        with db() as conn:
            return windows(conn)

    @task
    def plan_dataset_windows(items):
        by_topic = {}
        for item in items:
            by_topic.setdefault(item["dataset"], []).append(item)
        return list(by_topic.values())

    @task
    def validate_envelope_and_positions(items):
        from contextlib import closing

        from pe.axiz.pipelines.jobs.python.ingestion.connections import db, storage
        from pe.axiz.pipelines.jobs.python.streaming.reconcile import reconcile

        with db() as conn, closing(storage()) as s3:
            return [reconcile(conn, s3, item, get_current_context()["run_id"]) for item in items]

    @task
    def quality_gate(groups):
        from pe.axiz.pipelines.jobs.python.ingestion.connections import db

        results = [item for group in groups for item in group]
        with db() as conn:
            for item in results:
                if not conn.execute(
                    """SELECT 1 FROM control.cdc_validation JOIN control.stream_window USING(window_id)
                    WHERE window_id=%s AND accepted+duplicates=record_count""",
                    (item["window_id"],),
                ).fetchone():
                    raise ValueError("Falta cobertura CDC")
        return results

    @task(outlets=[ASSETS])
    def emit_dataset_assets(items):
        from pe.axiz.pipelines.jobs.python.streaming.reconcile import CDC

        events = get_current_context()["outlet_events"]
        emitted = []
        for item in items:
            if item["existing"] or (item["comparison"] != "MATCH" and item["snapshot_records"]):
                continue
            name = CDC[item["dataset"]]
            events[ASSETS].add(
                Asset(f"bronze.{name}.cdc_validated"), extra={"window_id": item["window_id"]}
            )
            emitted.append(item["window_id"])
        return emitted

    @task
    def confirm_emission(ids):
        from pe.axiz.pipelines.jobs.python.ingestion.connections import db

        with db() as conn, conn.transaction():
            conn.execute(
                """UPDATE control.cdc_validation SET emitted_at=clock_timestamp()
              WHERE emitted_at IS NULL AND window_id=ANY(%s::uuid[])""",
                (ids,),
            )
        return len(ids)

    groups = plan_dataset_windows(resolve_committed_inputs())
    confirm_emission(
        emit_dataset_assets(quality_gate(validate_envelope_and_positions.expand(items=groups)))
    )


reconciliation()
