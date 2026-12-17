"""P04, P05 y P07 mantienen límites de fuente, reintentos y Assets separados."""

from datetime import timedelta

import pendulum
from airflow.sdk import Asset, Param, dag, get_current_context, task
from airflow.timetables.interval import CronDataIntervalTimetable
from pe.axiz.pipelines.demo_schedules import cron as demo_cron
from pe.axiz.pipelines.taxonomy import tags


def build(code, dag_id, dataset, mode, cron):
    defaults = {
        "owner": "payments",
        "pool": "light_io",
        "queue": "ingestion",
        "retries": 1,
        "retry_delay": timedelta(seconds=20),
        "execution_timeout": timedelta(minutes=6),
    }

    @dag(
        dag_id=dag_id,
        schedule=CronDataIntervalTimetable(demo_cron(cron, "*/2 * * * *"), timezone="America/Lima")
        if cron
        else None,
        start_date=pendulum.datetime(2026, 1, 1, tz="America/Lima"),
        catchup=False,
        max_active_runs=1,
        max_active_tasks=2,
        params={"load_mode": Param("incremental", enum=["full", "incremental", "snapshot"])}
        if code == "P07"
        else {},
        tags=tags(code),
        default_args=defaults,
    )
    def pipeline():
        @task(multiple_outputs=False)
        def resolve_window():
            from pe.axiz.pipelines.jobs.python.ml.extension import skip_regular_for_history

            if code == "P07":
                skip_regular_for_history()

            from pe.axiz.pipelines.jobs.python.ingestion.poll_runtime import resolve

            return resolve(dataset, mode, get_current_context())

        @task.branch
        def branch_run_type(window):
            return "verify_frozen_manifest" if window.get("historical") else "read_confirmed_cursor"

        @task(multiple_outputs=False)
        def read_checkpoint(window):
            if window.get("historical") or (
                not window.get("committed") and code == "P05" and not window.get("version")
            ):
                raise ValueError("No hay cursor ordinario confirmado")
            return window

        @task(multiple_outputs=False)
        def live(op, window, ref=None):
            from pe.axiz.pipelines.jobs.python.ingestion.poll_runtime import execute

            return execute(op, window, ref)

        @task(multiple_outputs=False)
        def history(op, window, ref=None):
            from pe.axiz.pipelines.jobs.python.ingestion.poll_runtime import historical

            return historical(op, window, ref)

        @task(outlets=[Asset("bronze." + dataset)])
        def emit_asset(window, receipt):
            from airflow.sdk.exceptions import AirflowSkipException
            from pe.axiz.pipelines.jobs.python.ingestion.poll_runtime import execute

            execute("confirm", window, receipt)
            if not receipt["count"]:
                raise AirflowSkipException("NO_NEW_DATA")
            return receipt["batch_id"]

        if code == "P07":
            from pe.axiz.pipelines.jobs.python.ml.extension import history as risk_history

            risk_history(code)
        window = resolve_window.override(
            task_id="claim_full_refresh" if code == "P04" else "resolve_window"
        )()
        if code == "P05":
            branch = branch_run_type(window)
            source = history.override(task_id="verify_frozen_manifest")("verify", window)
            branch >> source
            isolated = history.override(task_id="replay_isolated")("replay", window, source)
            history.override(task_id="record_replay_result")("record", window, isolated)
            cursor = read_checkpoint.override(task_id="read_confirmed_cursor")(window)
            branch >> cursor
        elif code == "P07":
            cursor = read_checkpoint(window)
        else:
            cursor = window
        label = {"P04": "extract_chunks", "P05": "extract_delta", "P07": "extract_documents"}[code]
        raw = live.override(task_id=label)("extract", cursor)
        checked = live.override(task_id="verify_snapshot" if code == "P04" else "verify_manifest")(
            "verify", cursor, raw
        )
        published = live.override(task_id="commit_bronze")("publish", cursor, checked)
        confirmed = live.override(
            task_id="confirm_initial_cursor" if code == "P04" else "confirm_checkpoint"
        )("confirm", cursor, published)
        emit_asset(cursor, confirmed)

    return pipeline()


auth_full = build("P04", "authorizations_full_load", "authorizations", "full", None)
auth_delta = build(
    "P05", "authorizations_incremental_load", "authorizations", "incremental", "*/15 * * * *"
)
disputes = build("P07", "disputes_ingestion", "disputes", "incremental", "10 * * * *")
