"""P18-P20 y O01. Separar planes, acciones y evidencia reproducible."""

from datetime import timedelta

import pendulum
from airflow.sdk import dag, get_current_context, task
from airflow.timetables.trigger import CronTriggerTimetable
from pe.axiz.pipelines.taxonomy import tags


def schedule(code, name, cron=None):
    return dag(
        dag_id=name,
        schedule=CronTriggerTimetable(cron, timezone="America/Lima") if cron else None,
        start_date=pendulum.datetime(2026, 1, 1, tz="America/Lima"),
        catchup=False,
        max_active_runs=1,
        tags=tags(code),
        default_args=dict(
            owner="platform_ops",
            pool="control_plane" if code == "O01" else "light_io",
            queue="control" if code == "O01" else "python",
            retries=1,
            retry_delay=timedelta(seconds=20),
            execution_timeout=timedelta(minutes=3),
        ),
    )


@schedule("P18", "historical_reprocessing")
def historical():
    @task
    def build_replay_plan():
        from pe.axiz.pipelines.jobs.python.operations.maintenance import plan
        from pe.axiz.pipelines.jobs.spark.runtime import control

        with control() as db:
            return plan(db, get_current_context()["dag_run"].conf or {})

    @task(execution_timeout=timedelta(minutes=20))
    def execute_and_verify(request):
        from pe.axiz.pipelines.jobs.python.operations.maintenance import replay
        from pe.axiz.pipelines.jobs.spark.runtime import control

        with control() as db:
            return replay(db, get_current_context()["run_id"], request)

    execute_and_verify(build_replay_plan())


@schedule("P19", "data_retention_maintenance", "30 4 * * *")
def retention():
    @task
    def inventory_and_protect():
        from pe.axiz.pipelines.jobs.python.operations.maintenance import inventory
        from pe.axiz.pipelines.jobs.spark.runtime import control

        with control() as db:
            return inventory(db)

    @task
    def apply_policy():
        from pe.axiz.pipelines.jobs.python.operations.maintenance import maintain
        from pe.axiz.pipelines.jobs.spark.runtime import control

        with control() as db:
            return maintain(
                db, get_current_context()["run_id"], get_current_context()["dag_run"].conf or {}
            )

    inventory_and_protect() >> apply_policy()


@schedule("P20", "pipeline_recovery", "*/10 * * * *")
def recovery():
    @task
    def reconcile_durable_state():
        from pe.axiz.pipelines.jobs.python.operations.maintenance import recover
        from pe.axiz.pipelines.jobs.spark.runtime import control

        with control() as db:
            return recover(db, get_current_context()["run_id"])

    @task
    def recover_delivery_receipts(result):
        from pe.axiz.pipelines.jobs.python.processing.delivery import deliver

        return deliver() if result["pending"] else 0

    recover_delivery_receipts(reconcile_durable_state())


@schedule("O01", "mesh_operations_control", "*/2 * * * *")
def operations():
    @task
    def reconcile_airflow_runs():
        from pe.axiz.pipelines.jobs.python.operations.mesh import observe
        from pe.axiz.pipelines.jobs.spark.runtime import control

        with control() as db:
            return observe(db, get_current_context()["run_id"])

    @task
    def evaluate_outstanding_alerts():
        from pe.axiz.pipelines.jobs.spark.runtime import control

        with control() as db:
            return db.execute(
                "SELECT count(*) FROM control.alert_event WHERE resolved_at IS NULL AND acknowledged_at IS NULL"
            ).fetchone()[0]

    @task
    def report(result, open_alerts):
        print("Malla de ejecución", result, "alertas abiertas", open_alerts)
        print("http://127.0.0.1:3000/d/edep-execution-timeline")

    runs = reconcile_airflow_runs()
    alerts = evaluate_outstanding_alerts()
    runs >> alerts
    report(runs, alerts)


historical()
retention()
recovery()
operations()
