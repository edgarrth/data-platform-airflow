"""P31. Sólo avisos de ventanas, con grupo Kafka independiente de Structured Streaming."""

from datetime import timedelta

import pendulum
from airflow.providers.common.messaging.triggers.msg_queue import MessageQueueTrigger
from airflow.sdk import Asset, AssetAlias, AssetWatcher, dag, get_current_context, task, task_group
from pe.axiz.pipelines.taxonomy import tags

WATCH = Asset(
    "control.kafka.transport",
    watchers=[
        AssetWatcher(
            name="edep_transport",
            trigger=MessageQueueTrigger(
                scheme="kafka",
                topics=["data.pipeline.events.v1"],
                kafka_config_id="kafka_pipeline",
                apply_function="pe.axiz.pipelines.jobs.python.streaming.signals.accept",
                poll_timeout=2,
                poll_interval=2,
                commit_offset=True,
            ),
        )
    ],
)
BRONZE = AssetAlias("edep_bronze_windows")


@dag(
    dag_id="kafka_event_dispatch",
    schedule=[WATCH],
    start_date=pendulum.datetime(2026, 1, 1, tz="America/Lima"),
    catchup=False,
    max_active_runs=1,
    tags=tags("P31"),
    default_args={
        "owner": "streaming",
        "pool": "control_plane",
        "queue": "control",
        "retries": 1,
        "retry_delay": timedelta(seconds=10),
        "execution_timeout": timedelta(minutes=3),
    },
)
def dispatch():
    @task
    def resolve_trigger_event():
        from pe.axiz.pipelines.jobs.python.ingestion.connections import db
        from pe.axiz.pipelines.jobs.python.streaming.dispatch import pending

        if not get_current_context().get("triggering_asset_events"):
            raise ValueError("Se requiere un aviso de transporte")
        with db() as conn:
            return pending(conn)

    @task_group
    def window(item):
        @task(pool="light_io", queue="ingestion")
        def verify_committed_manifest(windows):
            from contextlib import closing

            from pe.axiz.pipelines.jobs.python.ingestion.connections import db, storage
            from pe.axiz.pipelines.jobs.python.streaming.dispatch import verify

            with db() as conn, closing(storage()) as s3:
                return verify(conn, s3, windows)

        @task
        def claim_event(windows):
            from pe.axiz.pipelines.jobs.python.ingestion.connections import db
            from pe.axiz.pipelines.jobs.python.streaming.dispatch import claim

            with db() as conn:
                return claim(conn, windows, get_current_context()["run_id"])

        @task.branch
        def branch_novelty(items):
            return "window.emit_bronze_asset" if items else "window.record_duplicate"

        @task
        def record_duplicate():
            return "DUPLICATE"

        @task(outlets=[BRONZE])
        def emit_bronze_asset(items):
            from pe.axiz.pipelines.jobs.python.ingestion.connections import db
            from pe.axiz.pipelines.jobs.python.streaming.dispatch import renew_claim

            context = get_current_context()
            with db() as conn:
                renew_claim(conn, items, context["run_id"])
            outlets = context["outlet_events"]
            for item in items:
                outlets[BRONZE].add(
                    Asset(item["asset"]),
                    extra={"window_id": item["window_id"], "generation": item["generation"]},
                )
            return items

        @task
        def confirm_delivery(items):
            from pe.axiz.pipelines.jobs.python.ingestion.connections import db
            from pe.axiz.pipelines.jobs.python.streaming.dispatch import acknowledge

            with db() as conn:
                return acknowledge(conn, items, get_current_context()["run_id"])

        items = claim_event(verify_committed_manifest(item))
        branch = branch_novelty(items)
        emitted = emit_bronze_asset(items)
        branch >> [emitted, record_duplicate()]
        confirm_delivery(emitted)

    window.expand(item=resolve_trigger_event())


dispatch()
