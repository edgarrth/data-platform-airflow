"""F01. El worker ejecuta sólo órdenes finitas en el clúster de sesión."""

from datetime import timedelta

import pendulum
from airflow.sdk import dag, get_current_context, task, task_group
from pe.axiz.pipelines.taxonomy import tags


@dag(
    dag_id="flink_operational_release",
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="America/Lima"),
    catchup=False,
    max_active_runs=1,
    tags=tags("F01"),
    default_args={
        "owner": "streaming",
        "pool": "control_plane",
        "queue": "control",
        "retries": 1,
        "retry_delay": timedelta(seconds=15),
        "execution_timeout": timedelta(seconds=45),
    },
)
def operational_release():
    @task_group
    def preflight():
        @task
        def validate_request():
            from pe.axiz.pipelines.jobs.python.streaming.release import validate

            return validate(get_current_context()["dag_run"].conf)

        @task
        def acquire_job_lease(order):
            from pe.axiz.pipelines.jobs.python.ingestion.connections import db
            from pe.axiz.pipelines.jobs.python.streaming.release import acquire

            with db() as conn:
                return acquire(conn, order, get_current_context()["run_id"])

        @task
        def inspect_cluster_and_slots(op):
            from pe.axiz.pipelines.jobs.python.streaming.release import api

            overview = api("/overview")
            if not overview["taskmanagers"] or not overview["slots-total"]:
                raise ValueError("Flink sin capacidad")
            return op

        return inspect_cluster_and_slots(acquire_job_lease(validate_request()))

    @task_group
    def release(op):
        @task.branch
        def branch_action(order):
            return (
                "release."
                + {
                    "START": "submit_initial",
                    "RESTART": "stop_with_savepoint_then_restore",
                    "UPDATE_RELEASE": "stop_with_savepoint_then_restore",
                    "STOP_WITH_SAVEPOINT": "stop_authorized",
                    "ROLLBACK": "rollback_from_verified_savepoint",
                }[order["action"]]
            )

        @task(pool="light_io", queue="python", execution_timeout=timedelta(minutes=6))
        def issue(order):
            from pe.axiz.pipelines.jobs.python.ingestion.connections import db
            from pe.axiz.pipelines.jobs.python.streaming.release import apply

            with db() as conn:
                return apply(conn, order)

        @task(trigger_rule="none_failed_min_one_success")
        def wait_bounded_ack(*results):
            approved = [r for r in results if r]
            if len(approved) != 1:
                raise ValueError("ACK ambiguo")
            return approved[0]

        branch = branch_action(op)
        outputs = [
            issue.override(task_id=action)(op)
            for action in (
                "submit_initial",
                "stop_with_savepoint_then_restore",
                "stop_authorized",
                "rollback_from_verified_savepoint",
            )
        ]
        branch >> outputs
        return wait_bounded_ack(*outputs)

    @task_group
    def verification(op):
        @task(pool="light_io", queue="python", execution_timeout=timedelta(minutes=4))
        def verify_job_generation(order):
            from pe.axiz.pipelines.jobs.python.streaming.release import verify

            return verify(order)

        @task
        def persist_release_and_evidence(order):
            from pe.axiz.pipelines.jobs.python.ingestion.connections import db
            from pe.axiz.pipelines.jobs.python.streaming.release import persist

            with db() as conn:
                return persist(conn, order)

        return persist_release_and_evidence(verify_job_generation(op))

    verification(release(preflight()))


operational_release()
