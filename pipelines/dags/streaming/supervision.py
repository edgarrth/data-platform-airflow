"""P12 y C01. Supervisión breve en Airflow sin alterar el estado de los motores."""

from datetime import timedelta

import pendulum
from airflow.sdk import dag, task, task_group
from pe.axiz.pipelines.taxonomy import tags

DEFAULTS = dict(
    owner="streaming",
    queue="control",
    pool="control_plane",
    execution_timeout=timedelta(seconds=45),
    retries=1,
    retry_delay=timedelta(seconds=8),
)


def health(name):
    from pe.axiz.pipelines.jobs.python.ingestion.connections import db
    from pe.axiz.pipelines.jobs.python.streaming.health import inspect

    with db() as conn:
        return inspect(conn, name)


def check(results):
    failed = [row["component"] for row in results if not row["healthy"]]
    if failed:
        raise RuntimeError("Degradación de " + ",".join(failed))
    return len(results)


@dag(
    dag_id="payments_stream_supervision",
    schedule="*/2 * * * *",
    start_date=pendulum.datetime(2026, 1, 1, tz="America/Lima"),
    catchup=False,
    max_active_runs=1,
    tags=tags("P12"),
    default_args=DEFAULTS,
)
def supervision():
    @task_group
    def spark():
        @task
        def inspect_stream():
            return health("spark")

        return inspect_stream()

    @task_group
    def flink():
        @task
        def inspect_jobs():
            return health("flink")

        return inspect_jobs()

    @task
    def reconcile_and_record(results):
        from pe.axiz.pipelines.jobs.python.ingestion.connections import db
        from pe.axiz.pipelines.jobs.python.streaming.window_policy import WindowPolicy

        with db() as conn:
            closed = WindowPolicy.load().expire(conn)
        print("Ventanas Bronze vencidas reconciliadas", closed)
        return check(results)

    reconcile_and_record([spark(), flink()])


@dag(
    dag_id="cdc_connector_control",
    schedule="*/2 * * * *",
    start_date=pendulum.datetime(2026, 1, 1, tz="America/Lima"),
    catchup=False,
    max_active_runs=1,
    tags=tags("C01"),
    default_args=DEFAULTS,
)
def connectors():
    @task
    def inspect_connector(name):
        return health(name)

    @task
    def decide_and_record(results):
        return check(results)

    decide_and_record(inspect_connector.expand(name=["postgresql", "mongodb"]))


supervision()
connectors()
