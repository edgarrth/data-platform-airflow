"""P28 y P29. Preparación privada y publicación atómica del modelo."""

from datetime import timedelta

import pendulum
from airflow.sdk import Asset, dag, get_current_context, task
from pe.axiz.pipelines.taxonomy import tags

CANDIDATE = Asset("semantic.candidate.validated")
ACTIVE = Asset("semantic.release.certified")
ARGS = dict(
    start_date=pendulum.datetime(2026, 1, 1, tz="America/Lima"),
    catchup=False,
    max_active_runs=1,
    default_args=dict(
        owner="payments_data",
        pool="light_io",
        queue="python",
        retries=1,
        retry_delay=timedelta(seconds=30),
        execution_timeout=timedelta(minutes=5),
    ),
)


@dag(
    dag_id="semantic_model_build",
    schedule=[Asset("gold.release.certified")],
    tags=tags("P28"),
    **ARGS,
)
def model_build():
    @task
    def resolve_gold_release():
        from pe.axiz.pipelines.jobs.python.semantic.release import connection, identity

        with connection() as db:
            return identity(db)[0]

    @task
    def create_candidate_views(gold):
        from pe.axiz.pipelines.jobs.python.semantic.release import build, connection, identity

        with connection() as db, db.transaction():
            key = build(db)
            if identity(db)[0] != gold:
                raise ValueError("STALE_RELEASE")
            return key

    @task
    def run_verified_queries(key):
        from pe.axiz.pipelines.jobs.python.semantic.regression import exercise

        return exercise(key)

    @task
    def check_relationships_and_permissions(key):
        from pe.axiz.pipelines.jobs.python.semantic.release import checks, connection

        with connection() as db:
            return checks(db, key)

    @task(outlets=[CANDIDATE])
    def publish_candidate_manifest(key, metrics, tests):
        from pe.axiz.pipelines.jobs.python.semantic.catalog import inspect, release_views
        from pe.axiz.pipelines.jobs.python.semantic.release import certify, connection

        if not metrics:
            raise ValueError("Faltan pruebas semánticas")
        with connection() as db:
            certify(db, key, tests, inspect(key, publish=True, selection=release_views(db, key)))
        get_current_context()["outlet_events"][CANDIDATE].extra = {"release_id": key}
        return key

    key = create_candidate_views(resolve_gold_release())
    publish_candidate_manifest(
        key, run_verified_queries(key), check_relationships_and_permissions(key)
    )


@dag(
    dag_id="semantic_publication",
    schedule=[CANDIDATE],
    tags=tags("P29"),
    **ARGS,
)
def publication():
    @task
    def resolve_candidate():
        from pe.axiz.pipelines.jobs.python.semantic.release import connection, verify

        conf = get_current_context()["dag_run"].conf or {}
        if conf:
            from pe.axiz.pipelines.jobs.python.semantic.rollback import request

            return request(conf)[1]
        with connection() as db:
            return verify(db, validated=True)[0]

    @task
    def verify_freshness_and_metadata(key):
        from pe.axiz.pipelines.jobs.python.semantic.catalog import inspect, release_views
        from pe.axiz.pipelines.jobs.python.semantic.release import connection, verify

        conf = get_current_context()["dag_run"].conf or {}
        with connection() as db:
            if conf:
                current = conf["expected"]
                return inspect(current, active=True, selection=release_views(db, current))
            verify(db, key, True)
            return inspect(key, selection=release_views(db, key))

    @task
    def activate_semantic_release(key, refs):
        from pe.axiz.pipelines.jobs.python.semantic.release import activate, connection

        with connection() as db:
            ctx = get_current_context()
            if ctx["dag_run"].conf:
                from pe.axiz.pipelines.jobs.python.semantic.rollback import rollback

                return rollback(db, ctx["dag_run"].conf, ctx["run_id"], refs)
            return activate(db, key, refs)

    @task
    def synchronize_governance_outbox(key):
        from pe.axiz.pipelines.jobs.python.semantic.catalog import acknowledge
        from pe.axiz.pipelines.jobs.python.semantic.release import connection

        with connection() as db:
            return acknowledge(db, key)

    @task(outlets=[ACTIVE])
    def smoke_read_only(key):
        from pe.axiz.pipelines.jobs.python.semantic.regression import exercise

        counts = exercise(key, active=True)
        get_current_context()["outlet_events"][ACTIVE].extra = {"release_id": key}
        return counts

    key = resolve_candidate()
    smoke_read_only(
        synchronize_governance_outbox(
            activate_semantic_release(key, verify_freshness_and_metadata(key))
        )
    )


model_build()
publication()
